use crate::routing_common::timetable::{FormatError, ValidatedTimetableHeader, ZeroCopyTimetable};
use anyhow::{Context, Result};
use memmap2::{Mmap, MmapOptions};
use std::{fs::File, path::Path};

pub struct MappedTimetable {
    bytes: Mmap,
    validated_header: ValidatedTimetableHeader,
}

impl MappedTimetable {
    pub fn advise_residency(
        &self,
        advice: super::mmap_residency::StartupMmapAdvice,
    ) -> std::io::Result<usize> {
        advice.advise(&self.bytes)
    }

    pub fn open(path: &Path) -> Result<Self> {
        let file =
            File::open(path).with_context(|| format!("opening timetable {}", path.display()))?;
        let bytes = unsafe { MmapOptions::new().map(&file) }
            .with_context(|| format!("mapping timetable {}", path.display()))?;
        let validated_header = ZeroCopyTimetable::new(&bytes)
            .with_context(|| format!("validating timetable {}", path.display()))?
            .validated_header();
        Ok(Self {
            bytes,
            validated_header,
        })
    }

    /// Fast open for trusted, compiler-published timetable files.
    /// The strict open() remains the default for all other callers.
    pub fn open_fast(path: &Path) -> Result<Self> {
        let file =
            File::open(path).with_context(|| format!("opening timetable {}", path.display()))?;
        let bytes = unsafe { MmapOptions::new().map(&file) }
            .with_context(|| format!("mapping timetable {}", path.display()))?;
        let validated_header = ZeroCopyTimetable::new_fast(&bytes)
            .with_context(|| format!("checking timetable layout {}", path.display()))?
            .validated_header();
        Ok(Self {
            bytes,
            validated_header,
        })
    }

    /// Hash the pinned mmap, not the path (which may have been replaced).
    pub(crate) fn content_fingerprint(&self) -> [u8;32] {
        *blake3::hash(&self.bytes).as_bytes()
    }

    pub fn view(&self) -> std::result::Result<ZeroCopyTimetable<'_>, FormatError> {
        Ok(ZeroCopyTimetable::from_validated_header(
            &self.bytes,
            self.validated_header,
        ))
    }
}

/// Publish a timetable only after its streamed representation has been
/// flushed, synced and validated through the same mmap reader as Edelweiss.
/// A unique sibling avoids collisions between concurrent Gentian compilers.
pub fn publish(
    tt: &crate::routing_common::timetable::TimetableOwned,
    output: &Path,
) -> Result<u64> {
    publish_with_external_sections(tt, output, &[])
}

/// Atomically publish a timetable whose selected POD columns are backed by
/// immutable disk files. The existing reader and wire schema are unchanged.
pub fn publish_with_external_sections(
    tt: &crate::routing_common::timetable::TimetableOwned,
    output: &Path,
    external: &[crate::routing_common::timetable::ExternalTimetableSection<'_>],
) -> Result<u64> {
    use std::fs::{self, OpenOptions};
    use std::io::BufWriter;

    let dir = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let name = output
        .file_name()
        .context("timetable output has no file name")?;
    let name = name.to_string_lossy();

    let mut last_error = None;
    for _ in 0..8 {
        let temporary = dir.join(format!(".{name}.{}.building", uuid::Uuid::new_v4()));
        let file = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                last_error = Some(error);
                continue;
            }
            Err(error) => {
                return Err(error).with_context(|| format!("creating {}", temporary.display()));
            }
        };

        // Cleanup on every early return, including validation and rename failure.
        struct Cleanup(std::path::PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let cleanup = Cleanup(temporary.clone());

        let mut writer = BufWriter::new(file);
        let bytes = tt
            .write_to_with_external_sections(&mut writer, external)
            .with_context(|| format!("serializing {}", temporary.display()))?;
        let file = writer
            .into_inner()
            .map_err(|e| anyhow::anyhow!("flushing {}: {}", temporary.display(), e))?;
        file.sync_all()
            .with_context(|| format!("syncing {}", temporary.display()))?;
        drop(file);

        let mapped = MappedTimetable::open(&temporary)?;
        drop(mapped);
        fs::rename(&temporary, output)
            .with_context(|| format!("publishing {}", output.display()))?;
        #[cfg(unix)]
        File::open(dir)?
            .sync_all()
            .with_context(|| format!("syncing {}", dir.display()))?;
        drop(cleanup);
        return Ok(bytes);
    }
    Err(last_error
        .context("could not allocate a unique temporary timetable path")?
        .into())
}

fn publication_parent(output: &Path) -> &Path {
    output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn generation_pointer(output: &Path) -> Result<std::path::PathBuf> {
    let name = output
        .file_name()
        .context("timetable output has no file name")?;
    let mut pointer = std::ffi::OsString::from(".");
    pointer.push(name);
    pointer.push(".current");
    Ok(publication_parent(output).join(pointer))
}

/// Resolve once per reader. Legacy flat files remain supported, and a
/// concurrent first publication never modifies those legacy files.
pub fn resolve_published(output: &Path) -> Result<std::path::PathBuf> {
    let pointer = generation_pointer(output)?;
    match std::fs::symlink_metadata(&pointer) {
        Ok(_) => Ok(std::fs::canonicalize(&pointer)
            .with_context(|| format!("resolving generation {}", pointer.display()))?
            .join(
                output
                    .file_name()
                    .context("timetable output has no file name")?,
            )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(output.to_path_buf()),
        Err(e) => Err(e).with_context(|| format!("reading {}", pointer.display())),
    }
}

/// A complete compilation is private until one atomic directory-pointer rename.
/// Old generations are deliberately retained: readers may still be opening
/// companions or using their mmap. Garbage collection is an operator action.
#[cfg(unix)]
pub struct TimetableGeneration {
    directory: std::path::PathBuf,
    output: std::path::PathBuf,
    committed: bool,
}

#[cfg(unix)]
impl TimetableGeneration {
    pub fn new(output: &Path) -> Result<Self> {
        let parent = publication_parent(output);
        std::fs::create_dir_all(parent)?;
        let name = output
            .file_name()
            .context("timetable output has no file name")?;
        let mut directory_name = std::ffi::OsString::from(".");
        directory_name.push(name);
        directory_name.push(format!(".generation-{}", uuid::Uuid::new_v4()));
        let directory = parent.join(directory_name);
        std::fs::create_dir(&directory)?;
        Ok(Self {
            directory,
            output: output.to_path_buf(),
            committed: false,
        })
    }

    pub fn timetable_path(&self) -> std::path::PathBuf {
        self.directory
            .join(self.output.file_name().expect("validated output name"))
    }

    pub fn commit(mut self) -> Result<()> {
        use std::fs;
        use std::os::unix::fs::symlink;
        let timetable = self.timetable_path();
        let paths = [
            timetable.clone(),
            timetable.with_extension("platforms.json"),
            timetable.with_extension("routing-index.bin"),
            timetable.with_extension("rt-identities.bin"),
        ];
        for path in &paths {
            let file = File::open(path)
                .with_context(|| format!("opening generation member {}", path.display()))?;
            anyhow::ensure!(file.metadata()?.is_file(), "not a file: {}", path.display());
            file.sync_all()?;
        }
        File::open(&self.directory)?.sync_all()?;
        let parent = publication_parent(&self.output);
        let pointer = generation_pointer(&self.output)?;
        let temporary = parent.join(format!(".gentian-current-{}", uuid::Uuid::new_v4()));
        symlink(
            self.directory
                .file_name()
                .context("generation directory name")?,
            &temporary,
        )?;
        if let Err(error) = fs::rename(&temporary, &pointer) {
            let _ = fs::remove_file(&temporary);
            return Err(error).context("publishing timetable generation");
        }
        // The pointer is visible now, so never remove its target on an error.
        self.committed = true;
        File::open(parent)?.sync_all()?;
        // Fresh outputs retain the historical flat filenames for scripts.
        // Never replace existing legacy files: a reader that selected them
        // before the first pointer switch must still see the same generation.
        for path in &paths {
            let name = path.file_name().context("generation member name")?;
            let alias = parent.join(name);
            let target =
                Path::new(pointer.file_name().context("generation pointer name")?).join(name);
            if let Err(error) = symlink(&target, &alias) {
                if error.kind() != std::io::ErrorKind::AlreadyExists {
                    eprintln!(
                        "Gentian warning: could not create compatibility alias {}: {}",
                        alias.display(),
                        error
                    );
                }
            }
        }
        File::open(parent)?.sync_all()?;
        eprintln!(
            "Gentian: published complete timetable generation {}",
            self.directory.display()
        );
        Ok(())
    }
}

#[cfg(unix)]
impl Drop for TimetableGeneration {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_dir_all(&self.directory);
        }
    }
}

#[cfg(all(test, unix))]
mod generation_tests {
    use super::*;

    fn fill(generation: &TimetableGeneration, bytes: &[u8]) {
        let path = generation.timetable_path();
        for member in [
            path.clone(),
            path.with_extension("platforms.json"),
            path.with_extension("routing-index.bin"),
            path.with_extension("rt-identities.bin"),
        ] {
            std::fs::write(member, bytes).unwrap();
        }
    }

    #[test]
    fn readers_pin_a_complete_generation_and_failed_build_keeps_previous() {
        let root =
            std::env::temp_dir().join(format!("gentian-generation-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let output = root.join("europe.bin");
        std::fs::write(&output, b"legacy").unwrap();
        std::fs::write(output.with_extension("platforms.json"), b"legacy-platforms").unwrap();
        let legacy = resolve_published(&output).unwrap();
        let first = TimetableGeneration::new(&output).unwrap();
        fill(&first, b"first");
        assert_eq!(resolve_published(&output).unwrap(), legacy);
        first.commit().unwrap();
        let pinned = resolve_published(&output).unwrap();
        assert_eq!(std::fs::read(&legacy).unwrap(), b"legacy");
        assert_eq!(
            std::fs::read(legacy.with_extension("platforms.json")).unwrap(),
            b"legacy-platforms"
        );
        assert_eq!(std::fs::read(&pinned).unwrap(), b"first");
        let incomplete = TimetableGeneration::new(&output).unwrap();
        std::fs::write(incomplete.timetable_path(), b"incomplete").unwrap();
        assert!(incomplete.commit().is_err());
        assert_eq!(resolve_published(&output).unwrap(), pinned);
        let next = TimetableGeneration::new(&output).unwrap();
        fill(&next, b"next");
        assert_eq!(resolve_published(&output).unwrap(), pinned);
        next.commit().unwrap();
        let active = resolve_published(&output).unwrap();
        assert_ne!(active, pinned);
        for suffix in ["platforms.json", "routing-index.bin", "rt-identities.bin"] {
            assert_eq!(
                std::fs::read(pinned.with_extension(suffix)).unwrap(),
                b"first"
            );
            assert_eq!(
                std::fs::read(active.with_extension(suffix)).unwrap(),
                b"next"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn publishing_keeps_existing_file_on_serialization_failure() {
        let directory =
            std::env::temp_dir().join(format!("gentian-publish-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("routing.bin");
        let old = crate::routing_common::timetable::TimetableOwned::empty(20_000, 10);
        let old_size = publish(&old, &path).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), old_size);
        let old_bytes = std::fs::read(&path).unwrap();

        let invalid = crate::routing_common::timetable::TimetableOwned::empty(20_000, 513);
        assert!(publish(&invalid, &path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), old_bytes);

        let next = crate::routing_common::timetable::TimetableOwned::empty(20_010, 35);
        publish(&next, &path).unwrap();
        assert_eq!(
            MappedTimetable::open(&path)
                .unwrap()
                .view()
                .unwrap()
                .header()
                .day_count,
            35
        );
        let leftovers: Vec<_> = std::fs::read_dir(&directory).unwrap().collect();
        assert_eq!(leftovers.len(), 1, "scratch files must be removed");
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn fast_open_rejects_invalid_header_and_truncation() {
        let path = std::env::temp_dir().join(format!("gentian-fast-mmap-{}", uuid::Uuid::new_v4()));
        let tt = crate::routing_common::timetable::TimetableOwned::empty(20_000, 10);
        let original = tt.encode().unwrap();
        std::fs::write(&path, &original).unwrap();
        let mapped = MappedTimetable::open_fast(&path).unwrap();
        assert_eq!(mapped.view().unwrap().header().day_count, 10);
        drop(mapped);
        let mut bad_magic = original.clone();
        bad_magic[0] ^= 0xff;
        std::fs::write(&path, bad_magic).unwrap();
        assert!(MappedTimetable::open_fast(&path).is_err());
        std::fs::write(&path, &original[..original.len() / 2]).unwrap();
        assert!(MappedTimetable::open_fast(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cached_view_matches_checked_view() {
        let path = std::env::temp_dir().join(format!("gentian-mmap-{}", uuid::Uuid::new_v4()));
        let tt = crate::routing_common::timetable::TimetableOwned::empty(20_000, 10);
        std::fs::write(&path, tt.encode().unwrap()).unwrap();
        let mapped = MappedTimetable::open(&path).unwrap();
        let expected = ZeroCopyTimetable::new(&mapped.bytes).unwrap();
        for _ in 0..32 {
            let view = mapped.view().unwrap();
            assert_eq!(view.header().magic, expected.header().magic);
            assert_eq!(view.header().version, expected.header().version);
            assert_eq!(view.header().day_count, expected.header().day_count);
            assert_eq!(view.coordinates().len(), expected.coordinates().len());
            assert_eq!(
                view.route_transport_ranges().len(),
                expected.route_transport_ranges().len()
            );
        }
        drop(mapped);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn rejects_invalid_timetable_before_caching_header() {
        let path = std::env::temp_dir().join(format!("gentian-mmap-{}", uuid::Uuid::new_v4()));
        let mut encoded = crate::routing_common::timetable::TimetableOwned::empty(20_000, 10)
            .encode()
            .unwrap();
        encoded[0] ^= 0xff;
        std::fs::write(&path, encoded).unwrap();
        assert!(MappedTimetable::open(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn opens_a_mapped_timetable() {
        let path = std::env::temp_dir().join(format!("gentian-mmap-{}", std::process::id()));
        let tt = crate::routing_common::timetable::TimetableOwned::empty(20_000, 10);
        std::fs::write(&path, tt.encode().unwrap()).unwrap();
        let mapped = MappedTimetable::open(&path).unwrap();
        assert_eq!(mapped.view().unwrap().header().day_count, 10);
        #[cfg(target_os = "linux")]
        for advice in [
            super::super::mmap_residency::StartupMmapAdvice::Cold,
            super::super::mmap_residency::StartupMmapAdvice::Pageout,
        ] {
            assert!(mapped.advise_residency(advice).unwrap() > 0);
            let view = mapped.view().unwrap();
            assert_eq!(view.header().day_count, 10);
            assert_eq!(view.header().first_utc_day, 20_000);
        }
        drop(mapped);
        std::fs::remove_file(path).unwrap();
    }
}
