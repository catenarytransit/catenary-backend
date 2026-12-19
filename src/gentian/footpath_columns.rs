//! External transpose of the immutable directed transfer CSR.
//!
//! Input: disk-backed outgoing CSR, already sorted within each origin.
//! Output: an incoming packed-footpath payload sorted by destination, duration,
//! and origin plus its small CSR offsets vector. All edge-wide sorting uses
//! fixed-size runs and a bounded k-way merge, not a regional Vec of edges.
use super::footpath_spool::DiskFootpaths;
use anyhow::{Context, Result, ensure};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

const RUN_RECORDS: usize = 262_144;
const MERGE_FAN_IN: usize = 16;
const BUFFER_BYTES: usize = 64 * 1024;

struct ScratchDirectory(PathBuf);

impl ScratchDirectory {
    fn create(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)?;
        let path = root.join(format!("gentian-incoming-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for ScratchDirectory {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!(
                    "Gentian: unable to clean incoming scratch {}: {error}",
                    self.0.display()
                );
            }
        }
    }
}

/// Keeps the immutable incoming payload alive through timetable publication.
pub(super) struct IncomingFootpaths {
    _scratch: ScratchDirectory,
    path: PathBuf,
    offsets: Vec<u32>,
    count: u32,
}

impl IncomingFootpaths {
    pub(super) fn remap(
        old: &catenary::routing_common::timetable::ZeroCopyTimetable<'_>,
        mapping: &super::footpath_reuse::LocationMapping,
        root: &Path,
    ) -> Result<Self> {
        use catenary::routing_common::timetable::LocationIdx;
        let scratch = ScratchDirectory::create(root)?;
        let path = scratch.0.join("remapped.bin");
        let mut writer = BufWriter::with_capacity(BUFFER_BYTES, File::create(&path)?);
        let mut offsets = vec![0];
        let mut count = 0u32;
        let mut row = Vec::new();
        for &i in &mapping.new_to_old {
            super::footpath_reuse::remap_row(old.footpaths_to(LocationIdx(i as u32)), mapping, &mut row);
            count = count.checked_add(u32::try_from(row.len())?).context("incoming CSR overflow")?;
            for &(target, seconds) in &row {
                writer.write_all(&target.to_le_bytes())?;
                writer.write_all(&seconds.to_le_bytes())?;
            }
            offsets.push(count);
        }
        writer.flush()?;
        Ok(Self { _scratch: scratch, path, offsets, count })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn offsets(&self) -> &[u32] {
        &self.offsets
    }

    pub fn count(&self) -> u32 {
        self.count
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ReverseEdge {
    to: u32,
    seconds: u32,
    from: u32,
}

impl ReverseEdge {
    fn write(self, out: &mut impl Write) -> Result<()> {
        out.write_all(&self.to.to_le_bytes())?;
        out.write_all(&self.seconds.to_le_bytes())?;
        out.write_all(&self.from.to_le_bytes())?;
        Ok(())
    }
}

fn read_edge(input: &mut impl Read) -> Result<Option<ReverseEdge>> {
    let mut first = [0u8; 1];
    if input.read(&mut first)? == 0 {
        return Ok(None);
    }
    let mut rest = [0u8; 11];
    input
        .read_exact(&mut rest)
        .context("truncated reverse footpath run")?;
    Ok(Some(ReverseEdge {
        to: u32::from_le_bytes([first[0], rest[0], rest[1], rest[2]]),
        seconds: u32::from_le_bytes(rest[3..7].try_into()?),
        from: u32::from_le_bytes(rest[7..11].try_into()?),
    }))
}

fn flush_run(
    scratch: &Path,
    serial: &mut usize,
    records: &mut Vec<ReverseEdge>,
    runs: &mut Vec<PathBuf>,
) -> Result<()> {
    if records.is_empty() {
        return Ok(());
    }
    records.sort_unstable();
    let path = scratch.join(format!("{:016x}.run", *serial));
    *serial += 1;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    let mut output = BufWriter::with_capacity(BUFFER_BYTES, file);
    for record in records.drain(..) {
        record.write(&mut output)?;
    }
    output.flush()?;
    runs.push(path);
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct HeapItem {
    edge: ReverseEdge,
    reader: usize,
}

/// Merge sorted run files with at most MERGE_FAN_IN open inputs.
fn merge_sorted(
    input_paths: &[PathBuf],
    mut consume: impl FnMut(ReverseEdge) -> Result<()>,
) -> Result<()> {
    let mut inputs: Vec<BufReader<File>> = input_paths
        .iter()
        .map(|p| File::open(p).map(|f| BufReader::with_capacity(BUFFER_BYTES, f)))
        .collect::<std::io::Result<_>>()?;
    let mut heap = BinaryHeap::<Reverse<HeapItem>>::new();
    for (reader, input) in inputs.iter_mut().enumerate() {
        if let Some(edge) = read_edge(input)? {
            heap.push(Reverse(HeapItem { edge, reader }));
        }
    }
    while let Some(Reverse(HeapItem { edge, reader })) = heap.pop() {
        consume(edge)?;
        if let Some(next) = read_edge(&mut inputs[reader])? {
            heap.push(Reverse(HeapItem { edge: next, reader }));
        }
    }
    Ok(())
}

/// External sort and transpose without allocating either regional packed
/// footpath array. Outgoing rows must be directed, unique and exclude self.
pub(super) fn transpose(outgoing: &DiskFootpaths, root: &Path) -> Result<IncomingFootpaths> {
    transpose_with_run_limit(outgoing, root, RUN_RECORDS)
}

fn transpose_with_run_limit(
    outgoing: &DiskFootpaths,
    root: &Path,
    run_records: usize,
) -> Result<IncomingFootpaths> {
    ensure!(
        run_records > 0,
        "external sort must hold at least one record"
    );
    let scratch = ScratchDirectory::create(root)?;
    let mut batch = Vec::<ReverseEdge>::with_capacity(run_records);
    let mut runs = Vec::<PathBuf>::new();
    let mut serial = 0usize;
    let mut observed = 0u32;
    for from in 0..outgoing.len() {
        let from_id = u32::try_from(from)?;
        for (to, seconds) in outgoing.row(from) {
            ensure!(
                (to as usize) < outgoing.len(),
                "footpath destination out of range"
            );
            ensure!(seconds > 0, "nonpositive footpath duration");
            ensure!(from_id != to, "closed footpath contains a self edge");
            observed = observed
                .checked_add(1)
                .context("footpath edge count overflow")?;
            batch.push(ReverseEdge {
                to,
                seconds,
                from: from_id,
            });
            if batch.len() >= run_records {
                flush_run(&scratch.0, &mut serial, &mut batch, &mut runs)?;
            }
        }
    }
    flush_run(&scratch.0, &mut serial, &mut batch, &mut runs)?;
    ensure!(
        observed == outgoing.edge_count(),
        "footpath edge count mismatch"
    );

    let mut pass = 0usize;
    while runs.len() > MERGE_FAN_IN {
        let previous = std::mem::take(&mut runs);
        for files in previous.chunks(MERGE_FAN_IN) {
            let path = scratch.0.join(format!("{:016x}.run", serial));
            serial += 1;
            {
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)?;
                let mut output = BufWriter::with_capacity(BUFFER_BYTES, file);
                merge_sorted(files, |edge| edge.write(&mut output))?;
                output.flush()?;
            }
            runs.push(path);
            for old in files {
                fs::remove_file(old)?;
            }
        }
        pass += 1;
        eprintln!(
            "Gentian incoming footpaths: external merge pass {pass}, {} runs",
            runs.len()
        );
    }

    let path = scratch.0.join("incoming-packed.bin");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    let mut output = BufWriter::with_capacity(BUFFER_BYTES, file);
    let mut offsets = Vec::with_capacity(outgoing.len() + 1);
    offsets.push(0);
    let mut written = 0u32;
    let mut previous: Option<ReverseEdge> = None;
    merge_sorted(&runs, |edge| {
        if let Some(prev) = previous {
            ensure!(
                prev < edge,
                "reverse footpath run has a duplicate or is out of order"
            );
        }
        previous = Some(edge);
        while offsets.len() <= edge.to as usize {
            offsets.push(written);
        }
        // PackedFootpath's u64 is target in low 32 bits, duration in high
        // 32 bits; emitting (from, seconds) is byte-for-byte identical on LE.
        output.write_all(&edge.from.to_le_bytes())?;
        output.write_all(&edge.seconds.to_le_bytes())?;
        written = written
            .checked_add(1)
            .context("incoming footpath index overflow")?;
        Ok(())
    })?;
    while offsets.len() <= outgoing.len() {
        offsets.push(written);
    }
    output.flush()?;
    drop(output);
    for run in &runs {
        fs::remove_file(run)?;
    }
    ensure!(
        written == observed,
        "incoming/outgoing transfer count differs"
    );
    ensure!(
        offsets.len() == outgoing.len() + 1,
        "invalid incoming offset count"
    );
    ensure!(
        fs::metadata(&path)?.len() == u64::from(written) * 8,
        "invalid incoming packed byte length"
    );
    Ok(IncomingFootpaths {
        _scratch: scratch,
        path,
        offsets,
        count: written,
    })
}

#[cfg(test)]
mod tests {
    use super::super::footpath_spool::FootpathSpool;
    use super::*;

    #[test]
    fn incoming_transpose_merges_multiple_generations_of_runs() {
        let root = std::env::temp_dir();
        let mut spool = FootpathSpool::create(&root, 6).unwrap();
        for from in 0..6u32 {
            let row = (0..6u32)
                .filter(|&to| to != from)
                .map(|to| (to, to + 1))
                .collect::<Vec<_>>();
            spool.append(&row).unwrap();
        }
        let outgoing = spool.finish().unwrap();
        // One edge per run forces the 16-way merge into a second pass.
        let incoming = transpose_with_run_limit(&outgoing, &root, 1).unwrap();
        assert_eq!(incoming.count(), 30);
        assert_eq!(incoming.offsets(), &[0, 5, 10, 15, 20, 25, 30]);
        let bytes = fs::read(incoming.path()).unwrap();
        let all = bytes
            .chunks_exact(8)
            .map(|edge| {
                (
                    u32::from_le_bytes(edge[0..4].try_into().unwrap()),
                    u32::from_le_bytes(edge[4..8].try_into().unwrap()),
                )
            })
            .collect::<Vec<_>>();
        for to in 0..6u32 {
            let expected = (0..6u32)
                .filter(|&from| from != to)
                .map(|from| (from, to + 1))
                .collect::<Vec<_>>();
            assert_eq!(&all[to as usize * 5..to as usize * 5 + 5], expected);
        }
    }

    #[test]
    fn incoming_transpose_handles_empty_and_directed_rows() {
        let root = std::env::temp_dir();
        let mut writer = FootpathSpool::create(&root, 4).unwrap();
        writer.append(&[(2, 4), (1, 10)]).unwrap();
        writer.append(&[(2, 3)]).unwrap();
        writer.append(&[(0, 8)]).unwrap();
        writer.append(&[]).unwrap();
        let out = writer.finish().unwrap();
        let incoming = transpose(&out, &root).unwrap();
        assert_eq!(incoming.offsets(), &[0, 1, 2, 4, 4]);
        assert_eq!(incoming.count(), 4);
        let bytes = fs::read(incoming.path()).unwrap();
        let edges: Vec<(u32, u32)> = bytes
            .chunks_exact(8)
            .map(|b| {
                (
                    u32::from_le_bytes(b[0..4].try_into().unwrap()),
                    u32::from_le_bytes(b[4..8].try_into().unwrap()),
                )
            })
            .collect();
        assert_eq!(edges, vec![(2, 8), (0, 10), (1, 3), (0, 4)]);

        let mut empty = FootpathSpool::create(&root, 2).unwrap();
        empty.append(&[]).unwrap();
        empty.append(&[]).unwrap();
        let out = empty.finish().unwrap();
        let incoming = transpose(&out, &root).unwrap();
        assert_eq!(incoming.offsets(), &[0, 0, 0]);
        assert_eq!(incoming.count(), 0);
        assert!(fs::read(incoming.path()).unwrap().is_empty());
    }
}
