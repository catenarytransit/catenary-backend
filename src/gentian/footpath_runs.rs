//! Bounded external assembly of directed, transitively closed footpaths.
//!
//! Only one origin's closure labels and fixed sort buffers are heap-resident.
//! The direct CSR is an immutable scratch mmap; its file-backed pages and the
//! OS page cache are deliberately reported separately from the heap budget.
use anyhow::{Context, Result, ensure};
use catenary::routing_common::timetable::{ExternalFootpathColumns, LocationIdx, PackedFootpath};
use memmap2::{Mmap, MmapOptions};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const FAN_IN: usize = 16;
const IO_BUFFER: usize = 4096;
const AUXILIARY_BYTES: usize = 128 * 1024;
const EDGE_BYTES: usize = 12;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
struct Edge {
    from: u32,
    to: u32,
    seconds: u32,
}

impl Edge {
    fn write(self, out: &mut impl Write) -> Result<()> {
        out.write_all(&self.from.to_le_bytes())?;
        out.write_all(&self.to.to_le_bytes())?;
        out.write_all(&self.seconds.to_le_bytes())?;
        Ok(())
    }

    fn read(input: &mut impl Read) -> Result<Option<Self>> {
        let mut bytes = [0; EDGE_BYTES];
        match input.read(&mut bytes[..1])? {
            0 => return Ok(None),
            1 => {}
            _ => unreachable!(),
        }
        input
            .read_exact(&mut bytes[1..])
            .context("truncated footpath run")?;
        Ok(Some(Self {
            from: u32::from_le_bytes(bytes[..4].try_into().unwrap()),
            to: u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
            seconds: u32::from_le_bytes(bytes[8..].try_into().unwrap()),
        }))
    }
}

#[derive(Clone, Copy)]
enum Order {
    Pair,
    Duration,
}

impl Order {
    fn key(self, e: Edge) -> (u32, u32, u32) {
        match self {
            Self::Pair => (e.from, e.to, e.seconds),
            Self::Duration => (e.from, e.seconds, e.to),
        }
    }

    fn duplicate(self, a: Edge, b: Edge) -> bool {
        match self {
            Self::Pair => (a.from, a.to) == (b.from, b.to),
            Self::Duration => a == b,
        }
    }
}

struct Scratch {
    dir: PathBuf,
    serial: AtomicU64,
}

impl Scratch {
    fn new(root: &Path) -> Result<Arc<Self>> {
        fs::create_dir_all(root)?;
        let dir = root.join(format!("gentian-footpaths-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir)?;
        Ok(Arc::new(Self {
            dir,
            serial: AtomicU64::new(0),
        }))
    }

    fn next(&self) -> u64 {
        self.serial.fetch_add(1, Ordering::Relaxed)
    }

    fn path(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{id:016x}.bin"))
    }

    fn writer(&self, id: u64) -> Result<BufWriter<File>> {
        Ok(BufWriter::with_capacity(
            IO_BUFFER,
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(self.path(id))?,
        ))
    }

    fn reader(&self, id: u64) -> Result<BufReader<File>> {
        Ok(BufReader::with_capacity(
            IO_BUFFER,
            File::open(self.path(id))?,
        ))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.dir) {
            eprintln!(
                "Gentian footpath scratch cleanup {}: {error}",
                self.dir.display()
            );
        }
    }
}

#[derive(Clone, Copy, Default, Debug, Serialize)]
pub struct FootpathStats {
    pub memory_limit_bytes: usize,
    pub direct_input_records: u64,
    pub direct_edges: u64,
    /// SHA-256 of deduplicated LE-u32 (from,to,seconds), ordered by that tuple.
    pub direct_edges_sha256: [u8; 32],
    pub closure_edges: u64,
    pub initial_runs: u64,
    pub merge_operations: u64,
    pub max_merge_inputs: usize,
    pub sort_buffer_capacity_bytes: usize,
    pub closure_workspace_charged_bytes: usize,
    pub auxiliary_reserved_bytes: usize,
    pub peak_accounted_heap_bytes: usize,
    pub direct_mapped_bytes: u64,
    pub max_reached_locations: usize,
    pub max_queue_length: usize,
}

struct Sorter {
    scratch: Arc<Scratch>,
    order: Order,
    records: Vec<Edge>,
    capacity: usize,
    // Leveled compaction bounds metadata and file descriptors. A level holds
    // fewer than FAN_IN runs, even after billions of streamed input records.
    levels: Vec<Vec<u64>>,
    stats: FootpathStats,
}

impl Sorter {
    fn new(scratch: Arc<Scratch>, order: Order, bytes: usize) -> Result<Self> {
        let capacity = bytes / size_of::<Edge>();
        ensure!(capacity > 0, "footpath sort buffer is too small");
        let mut records = Vec::new();
        records.try_reserve_exact(capacity)?;
        ensure!(
            records.capacity() * size_of::<Edge>() <= bytes,
            "sort allocation exceeds configured footpath buffer"
        );
        Ok(Self {
            scratch,
            order,
            records,
            capacity,
            levels: Vec::new(),
            stats: FootpathStats::default(),
        })
    }

    fn push(&mut self, edge: Edge) -> Result<()> {
        if self.records.len() == self.capacity {
            self.spill()?;
        }
        self.records.push(edge);
        Ok(())
    }

    fn spill(&mut self) -> Result<()> {
        if self.records.is_empty() {
            return Ok(());
        }
        let order = self.order;
        self.records.sort_unstable_by_key(|&e| order.key(e));
        let id = self.scratch.next();
        let mut out = self.scratch.writer(id)?;
        let mut previous = None;
        for &edge in &self.records {
            if previous.is_none_or(|p| !order.duplicate(p, edge)) {
                edge.write(&mut out)?;
                previous = Some(edge);
            }
        }
        out.flush()?;
        drop(out);
        self.records.clear();
        self.stats.initial_runs += 1;
        self.add_run(id, 0)
    }

    fn add_run(&mut self, mut id: u64, mut level: usize) -> Result<()> {
        loop {
            if self.levels.len() <= level {
                self.levels.push(Vec::with_capacity(FAN_IN));
            }
            self.levels[level].push(id);
            if self.levels[level].len() < FAN_IN {
                return Ok(());
            }
            let inputs = std::mem::take(&mut self.levels[level]);
            id = self.merge(&inputs)?;
            level += 1;
        }
    }

    fn merge(&mut self, inputs: &[u64]) -> Result<u64> {
        ensure!(
            !inputs.is_empty() && inputs.len() <= FAN_IN,
            "invalid footpath merge fan-in"
        );
        let id = self.scratch.next();
        let mut out = self.scratch.writer(id)?;
        let mut readers = inputs
            .iter()
            .map(|&x| self.scratch.reader(x))
            .collect::<Result<Vec<_>>>()?;
        let mut heap = BinaryHeap::with_capacity(inputs.len());
        for (index, input) in readers.iter_mut().enumerate() {
            if let Some(edge) = Edge::read(input)? {
                heap.push(Reverse((self.order.key(edge), index, edge)));
            }
        }
        let mut previous = None;
        while let Some(Reverse((_, index, edge))) = heap.pop() {
            if previous.is_none_or(|p| !self.order.duplicate(p, edge)) {
                edge.write(&mut out)?;
                previous = Some(edge);
            }
            if let Some(next) = Edge::read(&mut readers[index])? {
                heap.push(Reverse((self.order.key(next), index, next)));
            }
        }
        out.flush()?;
        drop(out);
        drop(readers);
        for &input in inputs {
            fs::remove_file(self.scratch.path(input))?;
        }
        self.stats.merge_operations += 1;
        self.stats.max_merge_inputs = self.stats.max_merge_inputs.max(inputs.len());
        Ok(id)
    }

    fn finish(mut self) -> Result<(u64, FootpathStats)> {
        self.spill()?;
        drop(std::mem::take(&mut self.records));
        let mut runs: Vec<_> = std::mem::take(&mut self.levels)
            .into_iter()
            .flatten()
            .collect();
        if runs.is_empty() {
            let id = self.scratch.next();
            self.scratch.writer(id)?.flush()?;
            return Ok((id, self.stats));
        }
        while runs.len() > 1 {
            let mut next = Vec::new();
            for group in runs.chunks(FAN_IN) {
                next.push(if group.len() == 1 {
                    group[0]
                } else {
                    self.merge(group)?
                });
            }
            runs = next;
        }
        Ok((runs[0], self.stats))
    }
}

fn build_csr(
    scratch: &Scratch,
    sorted: u64,
    locations: usize,
    mut digest: Option<&mut Sha256>,
) -> Result<(u64, u64, u64)> {
    let offsets_id = scratch.next();
    let edges_id = scratch.next();
    let mut offsets = scratch.writer(offsets_id)?;
    let mut edges = scratch.writer(edges_id)?;
    let mut input = scratch.reader(sorted)?;
    let mut next_row = 0;
    let mut count = 0u32;
    while let Some(edge) = Edge::read(&mut input)? {
        ensure!(
            (edge.from as usize) < locations && (edge.to as usize) < locations,
            "footpath location index out of range"
        );
        while next_row <= edge.from as usize {
            offsets.write_all(&count.to_le_bytes())?;
            next_row += 1;
        }
        let packed = PackedFootpath::new(LocationIdx(edge.to), edge.seconds)?;
        if let Some(hash) = digest.as_deref_mut() {
            hash.update(edge.from.to_le_bytes());
            hash.update(edge.to.to_le_bytes());
            hash.update(edge.seconds.to_le_bytes());
        }
        edges.write_all(&packed.0.to_le_bytes())?;
        count = count
            .checked_add(1)
            .context("footpaths exceed v6 CSR index capacity")?;
    }
    while next_row <= locations {
        offsets.write_all(&count.to_le_bytes())?;
        next_row += 1;
    }
    offsets.flush()?;
    edges.flush()?;
    drop(input);
    fs::remove_file(scratch.path(sorted))?;
    Ok((offsets_id, edges_id, u64::from(count)))
}

struct DirectCsr {
    offsets: Mmap,
    edges: Option<Mmap>,
}

impl DirectCsr {
    fn open(scratch: &Scratch, offsets: u64, edges: u64) -> Result<Self> {
        ensure!(
            cfg!(target_endian = "little"),
            "external footpaths require little endian v6 host"
        );
        let offsets = unsafe { MmapOptions::new().map(&File::open(scratch.path(offsets))?)? };
        let file = File::open(scratch.path(edges))?;
        let edges = if file.metadata()?.len() == 0 {
            None
        } else {
            Some(unsafe { MmapOptions::new().map(&file)? })
        };
        Ok(Self { offsets, edges })
    }

    fn from(&self, location: u32) -> &[PackedFootpath] {
        let offsets: &[u32] = bytemuck::cast_slice(&self.offsets);
        let edges: &[PackedFootpath] = self.edges.as_ref().map_or(&[], |m| bytemuck::cast_slice(m));
        &edges[offsets[location as usize] as usize..offsets[location as usize + 1] as usize]
    }

    fn mapped_bytes(&self) -> u64 {
        (self.offsets.len() + self.edges.as_ref().map_or(0, |m| m.len())) as u64
    }
}

#[derive(Clone, Copy)]
struct Label {
    node: u32,
    seconds: u32,
    heap_position: usize,
}

#[derive(Clone, Copy, Default)]
struct LabelSlot {
    node: u32,
    epoch: u32,
    label: usize,
}

/// Sparse fixed-capacity decrease-key heap. No stale duplicate queue entries
/// can accumulate, and one large origin cannot silently grow the heap budget.
struct ClosureWorkspace {
    labels: Vec<Label>,
    index: Vec<LabelSlot>,
    epoch: u32,
    heap: Vec<usize>,
    capacity: usize,
    charged_bytes: usize,
    peak_reached: usize,
    peak_queue: usize,
}

impl ClosureWorkspace {
    fn new(bytes: usize, locations: usize) -> Result<Self> {
        // Covers both Vec payloads and a power-of-two sparse table at <=50%
        // load, including rounding and allocator slack.
        let capacity = (bytes / 128).min(locations);
        ensure!(
            capacity > 0 || locations == 0,
            "closure workspace is too small"
        );
        let mut labels = Vec::new();
        labels.try_reserve_exact(capacity)?;
        let mut heap = Vec::new();
        heap.try_reserve_exact(capacity)?;
        let slots = if capacity == 0 {
            0
        } else {
            (capacity * 2).next_power_of_two()
        };
        let mut index = Vec::new();
        index.try_reserve_exact(slots)?;
        index.resize(slots, LabelSlot::default());
        let charged_bytes = labels.capacity() * size_of::<Label>()
            + heap.capacity() * size_of::<usize>()
            + index.capacity() * size_of::<LabelSlot>();
        ensure!(
            charged_bytes <= bytes,
            "closure allocation exceeds configured footpath budget"
        );
        Ok(Self {
            labels,
            index,
            epoch: 1,
            heap,
            capacity,
            charged_bytes,
            peak_reached: 0,
            peak_queue: 0,
        })
    }

    fn clear(&mut self) {
        self.labels.clear();
        self.heap.clear();
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.index.fill(LabelSlot::default());
            self.epoch = 1;
        }
    }

    fn slot(&self, node: u32) -> usize {
        // SplitMix64 distributes consecutive location indexes across the
        // bounded sparse table without allocating a global dense stop array.
        let mut hash = u64::from(node).wrapping_add(0x9e3779b97f4a7c15);
        hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d049bb133111eb);
        let mask = self.index.len() - 1;
        let mut slot = (hash ^ (hash >> 31)) as usize & mask;
        while self.index[slot].epoch == self.epoch && self.index[slot].node != node {
            slot = (slot + 1) & mask;
        }
        slot
    }

    fn key(&self, index: usize) -> (u32, u32) {
        let label = self.labels[self.heap[index]];
        (label.seconds, label.node)
    }

    fn swap(&mut self, a: usize, b: usize) {
        self.heap.swap(a, b);
        self.labels[self.heap[a]].heap_position = a;
        self.labels[self.heap[b]].heap_position = b;
    }

    fn relax(&mut self, node: u32, seconds: u32) -> Result<()> {
        let slot = self.slot(node);
        let mut position = if self.index[slot].epoch == self.epoch {
            let id = self.index[slot].label;
            if seconds >= self.labels[id].seconds {
                return Ok(());
            }
            ensure!(
                self.labels[id].heap_position != usize::MAX,
                "nonmonotonic closure labels"
            );
            self.labels[id].seconds = seconds;
            self.labels[id].heap_position
        } else {
            ensure!(
                self.labels.len() < self.capacity,
                "footpath closure exceeded {} reached locations for one origin; increase --footpath-memory-mib (no edges were truncated)",
                self.capacity
            );
            let id = self.labels.len();
            let position = self.heap.len();
            self.labels.push(Label {
                node,
                seconds,
                heap_position: position,
            });
            self.index[slot] = LabelSlot {
                node,
                epoch: self.epoch,
                label: id,
            };
            self.heap.push(id);
            self.peak_reached = self.peak_reached.max(self.labels.len());
            self.peak_queue = self.peak_queue.max(self.heap.len());
            position
        };
        while position > 0 {
            let parent = (position - 1) / 2;
            if self.key(parent) <= self.key(position) {
                break;
            }
            self.swap(parent, position);
            position = parent;
        }
        Ok(())
    }

    fn pop(&mut self) -> Option<(u32, u32)> {
        let &id = self.heap.first()?;
        let last = self.heap.pop().unwrap();
        if !self.heap.is_empty() {
            self.heap[0] = last;
            self.labels[last].heap_position = 0;
            let mut p = 0;
            loop {
                let left = p * 2 + 1;
                if left >= self.heap.len() {
                    break;
                }
                let right = left + 1;
                let child = if right < self.heap.len() && self.key(right) < self.key(left) {
                    right
                } else {
                    left
                };
                if self.key(p) <= self.key(child) {
                    break;
                }
                self.swap(p, child);
                p = child;
            }
        }
        self.labels[id].heap_position = usize::MAX;
        Some((self.labels[id].node, self.labels[id].seconds))
    }
}

pub struct FootpathRuns {
    scratch: Arc<Scratch>,
    direct: Sorter,
    locations: usize,
    memory_bytes: usize,
    input_records: u64,
    // Test-only overrides make multi-pass coverage independent of fixture size.
    sort_bytes: Option<usize>,
    closure_bytes: Option<usize>,
}

impl FootpathRuns {
    pub fn new(root: &Path, memory_mib: usize, locations: usize) -> Result<Self> {
        ensure!(
            (1..=4096).contains(&memory_mib),
            "footpath buffer must be 1..=4096 MiB"
        );
        ensure!(locations < u32::MAX as usize, "too many footpath locations");
        let memory_bytes = memory_mib
            .checked_mul(1024 * 1024)
            .context("footpath memory limit overflow")?;
        let scratch = Scratch::new(root)?;
        let direct = Sorter::new(
            scratch.clone(),
            Order::Pair,
            (memory_bytes - AUXILIARY_BYTES) / 2,
        )?;
        Ok(Self {
            scratch,
            direct,
            locations,
            memory_bytes,
            input_records: 0,
            sort_bytes: None,
            closure_bytes: None,
        })
    }

    pub fn push(&mut self, from: u32, to: u32, seconds: u32) -> Result<()> {
        ensure!(
            (from as usize) < self.locations && (to as usize) < self.locations,
            "footpath location index out of range"
        );
        ensure!(seconds > 0, "nonpositive footpath duration");
        if from == to {
            return Ok(());
        }
        self.input_records = self
            .input_records
            .checked_add(1)
            .context("footpath record count overflow")?;
        self.direct.push(Edge { from, to, seconds })
    }

    pub fn finish(self, max_seconds: u32) -> Result<FootpathFiles> {
        ensure!(
            (1..=3600).contains(&max_seconds),
            "invalid closure duration"
        );
        let direct_buffer_bytes = self.direct.records.capacity() * size_of::<Edge>();
        let (run, direct_stats) = self.direct.finish()?;
        let mut direct_hash = Sha256::new();
        let (direct_offsets, direct_edges, direct_count) =
            build_csr(&self.scratch, run, self.locations, Some(&mut direct_hash))?;
        let graph = DirectCsr::open(&self.scratch, direct_offsets, direct_edges)?;
        let sort_bytes = self
            .sort_bytes
            .unwrap_or((self.memory_bytes - AUXILIARY_BYTES) / 4);
        let closure_bytes = self
            .closure_bytes
            .unwrap_or((self.memory_bytes - AUXILIARY_BYTES) / 2);
        let mut outgoing = Sorter::new(self.scratch.clone(), Order::Duration, sort_bytes)?;
        let mut incoming = Sorter::new(self.scratch.clone(), Order::Duration, sort_bytes)?;
        let mut workspace = ClosureWorkspace::new(closure_bytes, self.locations)?;
        let sort_capacity =
            (outgoing.records.capacity() + incoming.records.capacity()) * size_of::<Edge>();
        let mut stats = FootpathStats {
            memory_limit_bytes: self.memory_bytes,
            direct_input_records: self.input_records,
            direct_edges: direct_count,
            direct_edges_sha256: direct_hash.finalize().into(),
            sort_buffer_capacity_bytes: sort_capacity,
            closure_workspace_charged_bytes: workspace.charged_bytes,
            auxiliary_reserved_bytes: AUXILIARY_BYTES,
            peak_accounted_heap_bytes: (sort_capacity + workspace.charged_bytes + AUXILIARY_BYTES)
                .max(direct_buffer_bytes + AUXILIARY_BYTES),
            direct_mapped_bytes: graph.mapped_bytes(),
            ..FootpathStats::default()
        };
        ensure!(
            stats.peak_accounted_heap_bytes <= self.memory_bytes,
            "footpath heap accounting exceeds budget"
        );
        for source in 0..self.locations as u32 {
            workspace.clear();
            workspace.relax(source, 0)?;
            while let Some((from, elapsed)) = workspace.pop() {
                for edge in graph.from(from) {
                    if let Some(next) = elapsed
                        .checked_add(edge.seconds())
                        .filter(|&s| s <= max_seconds)
                    {
                        workspace.relax(edge.target().0, next)?;
                    }
                }
            }
            for label in &workspace.labels {
                if label.node == source {
                    continue;
                }
                outgoing.push(Edge {
                    from: source,
                    to: label.node,
                    seconds: label.seconds,
                })?;
                incoming.push(Edge {
                    from: label.node,
                    to: source,
                    seconds: label.seconds,
                })?;
                stats.closure_edges = stats
                    .closure_edges
                    .checked_add(1)
                    .context("footpath count overflow")?;
                ensure!(
                    stats.closure_edges <= u64::from(u32::MAX),
                    "footpaths exceed v6 CSR index capacity"
                );
            }
            if source % 10_000 == 0 {
                eprintln!(
                    "Gentian footpath closure: {source}/{} locations, {} edges, {} reached-location peak",
                    self.locations, stats.closure_edges, workspace.peak_reached
                );
            }
        }
        stats.max_reached_locations = workspace.peak_reached;
        stats.max_queue_length = workspace.peak_queue;
        drop(workspace);
        drop(graph);
        fs::remove_file(self.scratch.path(direct_offsets))?;
        fs::remove_file(self.scratch.path(direct_edges))?;
        let (out_run, out_stats) = outgoing.finish()?;
        let (in_run, in_stats) = incoming.finish()?;
        for stage in [direct_stats, out_stats, in_stats] {
            stats.initial_runs += stage.initial_runs;
            stats.merge_operations += stage.merge_operations;
            stats.max_merge_inputs = stats.max_merge_inputs.max(stage.max_merge_inputs);
        }
        let (out_offsets, out_edges, out_count) =
            build_csr(&self.scratch, out_run, self.locations, None)?;
        let (in_offsets, in_edges, in_count) =
            build_csr(&self.scratch, in_run, self.locations, None)?;
        ensure!(
            out_count == stats.closure_edges && in_count == out_count,
            "footpath merge count mismatch"
        );
        Ok(FootpathFiles {
            outgoing_offsets: self.scratch.path(out_offsets),
            outgoing: self.scratch.path(out_edges),
            incoming_offsets: self.scratch.path(in_offsets),
            incoming: self.scratch.path(in_edges),
            locations: self.locations,
            stats,
            _scratch: self.scratch,
        })
    }
}

/// Owns the scratch lifetime through publication. No edge-sized heap vectors.
pub struct FootpathFiles {
    outgoing_offsets: PathBuf,
    outgoing: PathBuf,
    incoming_offsets: PathBuf,
    incoming: PathBuf,
    locations: usize,
    stats: FootpathStats,
    _scratch: Arc<Scratch>,
}

impl FootpathFiles {
    pub fn columns(&self) -> ExternalFootpathColumns<'_> {
        ExternalFootpathColumns {
            outgoing_offsets: &self.outgoing_offsets,
            outgoing: &self.outgoing,
            incoming_offsets: &self.incoming_offsets,
            incoming: &self.incoming,
            location_count: self.locations,
            edge_count: self.stats.closure_edges,
        }
    }

    pub fn edge_count(&self) -> u64 {
        self.stats.closure_edges
    }

    pub fn stats(&self) -> &FootpathStats {
        &self.stats
    }

    /// Stable v6 order for streaming digests and parity checks.
    pub fn for_each_outgoing(
        &self,
        mut visit: impl FnMut(u32, u32, u32) -> Result<()>,
    ) -> Result<()> {
        let mut offsets = BufReader::with_capacity(IO_BUFFER, File::open(&self.outgoing_offsets)?);
        let mut edges = BufReader::with_capacity(IO_BUFFER, File::open(&self.outgoing)?);
        let mut word = [0; 4];
        offsets.read_exact(&mut word)?;
        ensure!(u32::from_le_bytes(word) == 0, "invalid footpath CSR start");
        let mut previous = 0u32;
        for from in 0..self.locations as u32 {
            offsets.read_exact(&mut word)?;
            let end = u32::from_le_bytes(word);
            ensure!(end >= previous, "nonmonotonic footpath CSR");
            for _ in previous..end {
                let mut bytes = [0; 8];
                edges.read_exact(&mut bytes)?;
                let edge = PackedFootpath(u64::from_le_bytes(bytes));
                visit(from, edge.target().0, edge.seconds())?;
            }
            previous = end;
        }
        ensure!(
            u64::from(previous) == self.edge_count(),
            "footpath CSR count mismatch"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn directory() -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("gentian-footpath-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        path
    }

    fn collect(files: &FootpathFiles) -> Vec<(u32, u32, u32)> {
        let mut edges = Vec::new();
        files
            .for_each_outgoing(|a, b, s| {
                edges.push((a, b, s));
                Ok(())
            })
            .unwrap();
        edges
    }

    fn reference(input: &[(u32, u32, u32)], n: usize, limit: u32) -> Vec<(u32, u32, u32)> {
        let mut distance = vec![vec![u32::MAX; n]; n];
        for (i, row) in distance.iter_mut().enumerate() {
            row[i] = 0;
        }
        for &(a, b, s) in input {
            distance[a as usize][b as usize] = distance[a as usize][b as usize].min(s);
        }
        for k in 0..n {
            for a in 0..n {
                for b in 0..n {
                    if let Some(s) = distance[a][k].checked_add(distance[k][b]) {
                        distance[a][b] = distance[a][b].min(s);
                    }
                }
            }
        }
        let mut result = Vec::new();
        for (a, row) in distance.iter().enumerate() {
            for (b, &s) in row.iter().enumerate() {
                if a != b && s <= limit {
                    result.push((a as u32, b as u32, s));
                }
            }
        }
        result.sort_unstable_by_key(|&(a, b, s)| (a, s, b));
        result
    }

    #[test]
    fn multi_pass_sort_deduplicates_and_preserves_directed_closure() {
        let root = directory();
        let mut runs = FootpathRuns::new(&root, 1, 29).unwrap();
        runs.direct = Sorter::new(runs.scratch.clone(), Order::Pair, EDGE_BYTES * 3).unwrap();
        runs.sort_bytes = Some(EDGE_BYTES * 3);
        let mut input = Vec::new();
        for a in (0..28).rev() {
            for d in 1..=4 {
                if a + d < 29 {
                    input.extend([(a, a + d, d * 13 + 11), (a, a + d, d * 13)]);
                }
            }
        }
        // Several decrease-key operations and exact-boundary paths.
        input.extend([(0, 28, 90), (0, 14, 12), (14, 28, 12), (22, 3, 31)]);
        for &(a, b, s) in &input {
            runs.push(a, b, s).unwrap();
        }
        let files = runs.finish(65).unwrap();
        let expected = reference(&input, 29, 65);
        assert_eq!(collect(&files), expected);
        let offsets = fs::read(files.columns().incoming_offsets).unwrap();
        let offsets: &[u32] = bytemuck::cast_slice(&offsets);
        let incoming = fs::read(files.columns().incoming).unwrap();
        let incoming: &[PackedFootpath] = bytemuck::cast_slice(&incoming);
        let mut reversed = Vec::new();
        for (node, range) in offsets.windows(2).enumerate() {
            for edge in &incoming[range[0] as usize..range[1] as usize] {
                reversed.push((node as u32, edge.target().0, edge.seconds()));
            }
        }
        let mut expected_reverse: Vec<_> =
            expected.into_iter().map(|(a, b, s)| (b, a, s)).collect();
        expected_reverse.sort_unstable_by_key(|&(a, b, s)| (a, s, b));
        assert_eq!(
            reversed, expected_reverse,
            "incoming durations must preserve reverse RAPTOR pruning order"
        );
        assert!(files.stats().initial_runs > FAN_IN as u64);
        assert!(files.stats().merge_operations > 2);
        assert_eq!(files.stats().max_merge_inputs, FAN_IN);
        assert!(files.stats().peak_accounted_heap_bytes <= 1024 * 1024);
        assert!(files.stats().max_queue_length <= files.stats().max_reached_locations);
        drop(files);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir(root).unwrap();
    }

    #[test]
    fn closure_budget_failure_is_explicit_and_removes_scratch() {
        let root = directory();
        let mut runs = FootpathRuns::new(&root, 1, 50).unwrap();
        runs.closure_bytes = Some(128 * 4);
        for node in 0..49 {
            runs.push(node, node + 1, 1).unwrap();
        }
        let error = match runs.finish(900) {
            Ok(_) => panic!("must enforce closure budget"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("increase --footpath-memory-mib"));
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir(root).unwrap();
    }

    #[test]
    fn empty_and_disconnected_locations_have_complete_offset_columns() {
        for n in [0, 7] {
            let root = directory();
            let files = FootpathRuns::new(&root, 1, n).unwrap().finish(900).unwrap();
            assert!(collect(&files).is_empty());
            assert_eq!(
                fs::metadata(files.columns().outgoing_offsets)
                    .unwrap()
                    .len(),
                (n as u64 + 1) * 4
            );
            assert_eq!(
                fs::metadata(files.columns().incoming_offsets)
                    .unwrap()
                    .len(),
                (n as u64 + 1) * 4
            );
            drop(files);
            fs::remove_dir(root).unwrap();
        }
    }

    #[test]
    fn corrupt_run_is_rejected_without_leaving_scratch() {
        let root = directory();
        let mut runs = FootpathRuns::new(&root, 1, 2).unwrap();
        runs.push(0, 1, 15).unwrap();
        runs.direct.spill().unwrap();
        let path = runs.scratch.path(runs.direct.levels[0][0]);
        OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(11)
            .unwrap();
        assert!(runs.finish(900).is_err());
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir(root).unwrap();
    }

    #[test]
    fn closure_workspace_reuses_storage_and_handles_epoch_wrap() {
        let mut workspace = ClosureWorkspace::new(4096, 12).unwrap();
        let capacity = (
            workspace.labels.capacity(),
            workspace.index.capacity(),
            workspace.heap.capacity(),
        );
        for origin in 0..100 {
            workspace.clear();
            workspace.relax(origin % 12, 90).unwrap();
            workspace.relax((origin + 1) % 12, 70).unwrap();
            workspace.relax(origin % 12, 20).unwrap();
            assert_eq!(workspace.pop(), Some((origin % 12, 20)));
            assert_eq!(workspace.pop(), Some(((origin + 1) % 12, 70)));
            assert_eq!(workspace.pop(), None);
        }
        workspace.epoch = u32::MAX;
        workspace.clear();
        workspace.relax(0, 55).unwrap();
        assert_eq!(workspace.pop(), Some((0, 55)));
        assert_eq!(
            capacity,
            (
                workspace.labels.capacity(),
                workspace.index.capacity(),
                workspace.heap.capacity()
            )
        );
    }

    #[test]
    fn direct_digest_detects_differences_hidden_by_closure() {
        let root = directory();
        let mut results = Vec::new();
        for direct_seconds in [100, 120] {
            let mut runs = FootpathRuns::new(&root, 1, 3).unwrap();
            for (from, to, seconds) in [(0, 1, 10), (1, 2, 10), (0, 2, direct_seconds)] {
                runs.push(from, to, seconds).unwrap();
            }
            let files = runs.finish(900).unwrap();
            results.push((files.stats().direct_edges_sha256, collect(&files)));
        }
        assert_eq!(results[0].1, results[1].1);
        assert_ne!(results[0].0, results[1].0);
        assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
        fs::remove_dir(root).unwrap();
    }
}
