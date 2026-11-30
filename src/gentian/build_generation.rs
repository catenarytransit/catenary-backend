//! Reserve a compiler output while all static-generation companions are built.
use anyhow::{Context, Result, ensure};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

pub struct Reservation {
    lock: PathBuf,
    _file: File,
}

impl Reservation {
    pub fn acquire(output: &Path, require_unused: bool) -> Result<Self> {
        let parent = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let lock = output.with_extension("gentian-build.lock");
        let file = OpenOptions::new().write(true).create_new(true).open(&lock)
            .with_context(|| format!("cannot reserve {}: another build is active, or a previous interrupted build left its lock", output.display()))?;
        let mut reservation = Self { lock, _file: file };
        writeln!(
            reservation._file,
            "pid={} build={}",
            std::process::id(),
            uuid::Uuid::new_v4()
        )?;
        reservation._file.sync_all()?;
        if require_unused {
            for path in [
                output.to_path_buf(),
                output.with_extension("rt-identities.bin"),
                output.with_extension("routing-index.bin"),
                output.with_extension("platforms.json"),
                output.with_extension("transfer-build.json"),
            ] {
                ensure!(
                    !path.try_exists()? && !path.is_symlink(),
                    "build requires an unused generation path; {} already exists",
                    path.display()
                );
            }
        }
        Ok(reservation)
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.lock);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_reservation_excludes_concurrent_builds_and_releases_on_failure() {
        let root =
            std::env::temp_dir().join(format!("gentian-reservation-{}", uuid::Uuid::new_v4()));
        let output = root.join("region.bin");
        let first = Reservation::acquire(&output, true).unwrap();
        assert!(Reservation::acquire(&output, false).is_err());
        drop(first);
        fs::write(&output, b"serving timetable").unwrap();
        assert!(Reservation::acquire(&output, true).is_err());
        assert!(!output.with_extension("gentian-build.lock").exists());
        assert_eq!(fs::read(&output).unwrap(), b"serving timetable");
        drop(Reservation::acquire(&output, false).unwrap());
        fs::remove_dir_all(root).unwrap();
    }
}
