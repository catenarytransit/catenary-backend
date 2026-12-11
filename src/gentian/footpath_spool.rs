//! Bounded-heap, disk-backed CSR for Gentian transfer compilation.
//!
//! Edges are eight-byte little-endian (target u32, seconds u32) records. This
//! private scratch format is not the published timetable format. Rows are
//! appended in source-location order; the on-disk payload is memory mapped
//! read-only for closure, without allocating a Vec<Vec<Edge>>.
use anyhow::{Context, Result, ensure};
use memmap2::{Mmap, MmapOptions};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
};

struct ScratchFile(PathBuf);

impl Drop for ScratchFile {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_file(&self.0) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!(
                    "Gentian: unable to clean footpath scratch file {}: {error}",
                    self.0.display()
                );
            }
        }
    }
}

pub(super) struct FootpathSpool {
    scratch: ScratchFile,
    writer: BufWriter<File>,
    offsets: Vec<u32>,
    locations: usize,
    count: u32,
}

pub(super) struct DiskFootpaths {
    // Drop the mapping before removing the scratch file.
    mapping: Option<Mmap>,
    scratch: ScratchFile,
    offsets: Vec<u32>,
    count: u32,
}

impl FootpathSpool {
    pub fn create(root: &Path, locations: usize) -> Result<Self> {
        ensure!(
            u32::try_from(locations).is_ok(),
            "too many footpath locations"
        );
        fs::create_dir_all(root)
            .with_context(|| format!("creating footpath scratch directory {}", root.display()))?;
        let path = root.join(format!("gentian-footpaths-{}.bin", uuid::Uuid::new_v4()));
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .with_context(|| format!("creating footpath scratch file {}", path.display()))?;
        Ok(Self {
            scratch: ScratchFile(path),
            writer: BufWriter::with_capacity(64 * 1024, file),
            offsets: vec![0],
            locations,
            count: 0,
        })
    }

    /// Append one sorted, deduplicated outgoing row.
    pub fn append(&mut self, row: &[(u32, u32)]) -> Result<()> {
        ensure!(
            self.offsets.len() - 1 < self.locations,
            "too many footpath rows"
        );
        ensure!(
            row.windows(2)
                .all(|pair| { (pair[0].1, pair[0].0) < (pair[1].1, pair[1].0) }),
            "footpath row must be sorted by duration then destination"
        );
        let count = self
            .count
            .checked_add(u32::try_from(row.len())?)
            .context("footpath index exceeds u32; aborting before out-of-memory growth")?;
        for &(to, seconds) in row {
            ensure!(
                (to as usize) < self.locations,
                "invalid footpath destination"
            );
            ensure!(seconds != 0, "nonpositive footpath duration");
            self.writer.write_all(&to.to_le_bytes())?;
            self.writer.write_all(&seconds.to_le_bytes())?;
        }
        self.count = count;
        self.offsets.push(count);
        Ok(())
    }

    pub fn finish(self) -> Result<DiskFootpaths> {
        let Self {
            scratch,
            writer,
            offsets,
            locations,
            count,
        } = self;
        ensure!(
            offsets.len() == locations + 1,
            "incomplete footpath scratch graph"
        );
        let mut file = writer.into_inner().map_err(|err| err.into_error())?;
        file.flush()?;
        let size = u64::from(count) * 8;
        ensure!(
            file.metadata()?.len() == size,
            "footpath scratch size mismatch"
        );
        // SAFETY: the file is fully written and never modified again while the
        // read-only mapping is alive. It is owned by ScratchFile until drop.
        let mapping = if size == 0 {
            None
        } else {
            Some(unsafe { MmapOptions::new().map(&file)? })
        };
        Ok(DiskFootpaths {
            mapping,
            scratch,
            offsets,
            count,
        })
    }
}

impl DiskFootpaths {
    pub fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    pub fn edge_count(&self) -> u32 {
        self.count
    }

    /// CSR offsets remain small (one u32 per location), unlike edge payloads.
    pub fn offsets(&self) -> &[u32] {
        &self.offsets
    }

    /// Iterator borrows the read-only file mapping; no edge collection is allocated.
    pub fn row(&self, source: usize) -> impl Iterator<Item = (u32, u32)> + '_ {
        let from = self.offsets[source] as usize * 8;
        let to = self.offsets[source + 1] as usize * 8;
        let bytes: &[u8] = match &self.mapping {
            Some(map) => &map[from..to],
            None => &[],
        };
        bytes.chunks_exact(8).map(|edge| {
            (
                u32::from_le_bytes(edge[0..4].try_into().expect("4-byte destination")),
                u32::from_le_bytes(edge[4..8].try_into().expect("4-byte duration")),
            )
        })
    }

    pub fn scratch_path(&self) -> &Path {
        &self.scratch.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spool_roundtrip_empty_and_directed_rows() {
        let root = std::env::temp_dir();
        let mut writer = FootpathSpool::create(&root, 3).unwrap();
        writer.append(&[(1, 3), (2, 8)]).unwrap();
        writer.append(&[]).unwrap();
        writer.append(&[(0, 7)]).unwrap();
        let file = writer.finish().unwrap();
        assert_eq!(file.len(), 3);
        assert_eq!(file.edge_count(), 3);
        assert_eq!(file.row(0).collect::<Vec<_>>(), vec![(1, 3), (2, 8)]);
        assert!(file.row(1).next().is_none());
        assert_eq!(file.row(2).collect::<Vec<_>>(), vec![(0, 7)]);
        let path = file.scratch_path().to_owned();
        assert!(path.exists());
        drop(file);
        assert!(!path.exists());

        let mut empty = FootpathSpool::create(&root, 2).unwrap();
        empty.append(&[]).unwrap();
        empty.append(&[]).unwrap();
        let empty = empty.finish().unwrap();
        assert_eq!(empty.edge_count(), 0);
        assert_eq!(empty.row(0).count(), 0);
    }

    #[test]
    fn malformed_rows_and_incomplete_graphs_fail() {
        let root = std::env::temp_dir();
        let mut writer = FootpathSpool::create(&root, 2).unwrap();
        assert!(writer.append(&[(1, 5), (1, 5)]).is_err());
        assert!(writer.append(&[(2, 5)]).is_err());
        assert!(writer.append(&[(1, 0)]).is_err());
        writer.append(&[(1, 5)]).unwrap();
        assert!(writer.finish().is_err());
    }
}
