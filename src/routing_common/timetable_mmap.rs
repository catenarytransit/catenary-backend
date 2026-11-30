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
    publish_columns(tt, None, output)
}

/// Publish a v6 timetable while copying its four footpath columns from bounded
/// external assembly. Existing Edelweiss readers need no format change.
pub fn publish_with_footpaths(
    tt: &crate::routing_common::timetable::TimetableOwned,
    footpaths: &crate::routing_common::timetable::ExternalFootpathColumns<'_>,
    output: &Path,
) -> Result<u64> {
    publish_columns(tt, Some(footpaths), output)
}

fn publish_columns(
    tt: &crate::routing_common::timetable::TimetableOwned,
    footpaths: Option<&crate::routing_common::timetable::ExternalFootpathColumns<'_>>,
    output: &Path,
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
        let bytes = match footpaths {
            Some(columns) => tt.write_to_with_footpaths(&mut writer, columns),
            None => tt.write_to(&mut writer),
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_footpaths_preserve_v6_bytes_and_atomic_failure_behavior() {
        use crate::routing_common::timetable::{
            Coordinate, ExternalFootpathColumns, LocationIdx, PackedFootpath, TimetableOwned,
        };
        let directory =
            std::env::temp_dir().join(format!("gentian-external-publish-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&directory).unwrap();
        let mut tt = TimetableOwned::empty(20_000, 10);
        let source = tt.add_source("fixture", "feed", "attempt").unwrap();
        let text = tt.add_string("stop").unwrap();
        for _ in 0..3 {
            tt.coordinates.push(Coordinate {
                lat: 52.0,
                lon: 13.0,
            });
            tt.location_id.push(text);
            tt.location_name.push(text);
            tt.location_source.push(source);
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(0);
            tt.location_transfer_seconds.push(120);
            tt.location_routes_offsets.push(0);
        }
        let out_offsets = [0u32, 2, 3, 3];
        let in_offsets = [0u32, 0, 1, 3];
        let out = [
            PackedFootpath::new(LocationIdx(1), 10).unwrap(),
            PackedFootpath::new(LocationIdx(2), 30).unwrap(),
            PackedFootpath::new(LocationIdx(2), 20).unwrap(),
        ];
        let incoming = [
            PackedFootpath::new(LocationIdx(0), 10).unwrap(),
            PackedFootpath::new(LocationIdx(1), 20).unwrap(),
            PackedFootpath::new(LocationIdx(0), 30).unwrap(),
        ];
        let out_offsets_path = directory.join("out-offsets");
        let out_path = directory.join("out");
        let in_offsets_path = directory.join("in-offsets");
        let in_path = directory.join("in");
        for (path, bytes) in [
            (&out_offsets_path, bytemuck::cast_slice(&out_offsets)),
            (&out_path, bytemuck::cast_slice(&out)),
            (&in_offsets_path, bytemuck::cast_slice(&in_offsets)),
            (&in_path, bytemuck::cast_slice(&incoming)),
        ] {
            std::fs::write(path, bytes).unwrap();
        }
        let columns = ExternalFootpathColumns {
            outgoing_offsets: &out_offsets_path,
            outgoing: &out_path,
            incoming_offsets: &in_offsets_path,
            incoming: &in_path,
            location_count: 3,
            edge_count: 3,
        };
        let output = directory.join("routing.bin");
        publish_with_footpaths(&tt, &columns, &output).unwrap();
        let actual = std::fs::read(&output).unwrap();
        let mapped = MappedTimetable::open(&output).unwrap();
        assert_eq!(
            mapped.view().unwrap().footpaths_from(LocationIdx(0)),
            &out[..2]
        );
        assert_eq!(
            mapped.view().unwrap().footpaths_to(LocationIdx(2)),
            &incoming[1..]
        );
        drop(mapped);
        tt.footpaths_out_offsets = out_offsets.to_vec();
        tt.footpaths_out = out.to_vec();
        tt.footpaths_in_offsets = in_offsets.to_vec();
        tt.footpaths_in = incoming.to_vec();
        assert_eq!(
            actual,
            tt.encode().unwrap(),
            "resident and external v6 writers must be byte-identical"
        );
        tt.footpaths_out.clear();
        tt.footpaths_in.clear();
        tt.footpaths_out_offsets = vec![0];
        tt.footpaths_in_offsets = vec![0];
        // Correct lengths, invalid duration ordering: strict reader must reject
        // before rename, preserving the previous published timetable.
        std::fs::write(
            &in_path,
            bytemuck::cast_slice(&[incoming[0], incoming[2], incoming[1]]),
        )
        .unwrap();
        assert!(publish_with_footpaths(&tt, &columns, &output).is_err());
        assert_eq!(std::fs::read(&output).unwrap(), actual);
        std::fs::write(&out_path, [0u8; 7]).unwrap();
        assert!(publish_with_footpaths(&tt, &columns, &output).is_err());
        assert_eq!(std::fs::read(&output).unwrap(), actual);
        assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 5);
        std::fs::remove_dir_all(directory).unwrap();
    }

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
