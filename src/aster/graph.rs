//! Versioned, read-only graph storage. All large arrays stay in the file map.

use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::mem::{align_of, size_of};
use std::ops::Range;
use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail, ensure};
use bytemuck::{Pod, Zeroable};
use memmap2::{Mmap, MmapOptions};
use serde::{Deserialize, Serialize};

#[path = "shared.rs"]
mod shared;
pub use shared::{GraphBundle, ProfileStorageInfo, StorageInfo, pack_graphs};

pub type NodeId = u32;
pub type ArcId = u32;
pub const NO_SEGMENT: u32 = u32::MAX;
/// Standalone graph and native interchange version, retained for v1 imports.
pub const FORMAT_VERSION: u32 = 1;
/// Shared, multi-profile routing dataset version.
pub const SHARED_FORMAT_VERSION: u32 = 2;
const MAGIC: [u8; 8] = *b"ASTER001";
const ENDIAN: u32 = 0x0102_0304;
const SECTION_COUNT: usize = 14;
static NEXT_IDENTITY: AtomicU64 = AtomicU64::new(1);

/// Routing states, not bare OSM nodes. `state` is the raw OSR level code for
/// walking, and the native direction code for cycling. Zero level means
/// unspecified, not floor zero. IDs in queries belong to this graph instance.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable, PartialEq)]
pub struct Node {
    pub lat: f64,
    pub lon: f64,
    pub osr_node: u32,
    pub state: u32,
    pub flags: u32,
    pub reserved: u32,
}

/// Exact exported directed profile edge. `cost` and `duration` are separate;
/// cost is the optimization objective and duration breaks equal-cost ties.
#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable, PartialEq, Eq)]
pub struct Arc {
    pub source: NodeId,
    pub target: NodeId,
    pub cost: u32,
    pub duration: u32,
    pub distance_mm: u32,
    pub segment_id: u32,
    /// Bit 0: geometry runs in reverse order for this arc.
    pub flags: u32,
    pub reserved: u32,
}

impl Default for Arc {
    fn default() -> Self {
        Self {
            segment_id: NO_SEGMENT,
            ..Self::zeroed()
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable, PartialEq)]
pub struct Point {
    pub lat: f64,
    pub lon: f64,
}

/// Geometry between routing nodes, or between a routing node and a dangling
/// way end. A non-routing end uses `u32::MAX` as its OSR node and has no Endpoint
/// connector. Length-dependent endpoint costs use the native static profile.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
pub struct Segment {
    pub first_point: u32,
    pub point_count: u32,
    pub way: u32,
    pub from_osr_node: u32,
    pub to_osr_node: u32,
    /// Bit 0: forward allowed; bit 1: backward allowed; bit 2: unspecified-level matching.
    pub flags: u32,
    pub cost_speed_mps: f64,
    pub duration_speed_mps: f64,
    pub fixed_cost: u32,
    /// Native OSR way component when metadata `native_way_components` is true.
    /// Older files retain an uninterpreted reserved field in the same layout.
    pub reserved: u32,
}

impl Segment {
    /// OSR truncates the endpoint distance to whole metres before rounding
    /// time. Off-way matching distance is included by the caller.
    pub fn partial_cost(&self, distance_m: f64) -> Option<(u64, u64)> {
        if !distance_m.is_finite() || distance_m < 0.0 || distance_m > u32::MAX as f64 {
            return None;
        }
        if !self.cost_speed_mps.is_finite()
            || self.cost_speed_mps <= 0.0
            || !self.duration_speed_mps.is_finite()
            || self.duration_speed_mps <= 0.0
        {
            return None;
        }
        let metres = distance_m.trunc();
        let cost = (metres / self.cost_speed_mps).round();
        if !cost.is_finite() || cost >= u64::MAX as f64 {
            return None;
        }
        let cost = cost as u64;
        let duration = (metres / self.duration_speed_mps)
            .round()
            .min(u16::MAX as f64) as u64;
        Some((
            cost.checked_add(self.fixed_cost as u64)?,
            duration.min(u16::MAX as u64),
        ))
    }
}

/// Unspecified-level endpoint emitted using OSR's resolve_start_node/resolve_all.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
pub struct Endpoint {
    pub segment: u32,
    pub node: NodeId,
    /// Bit 0: origin connector; bit 1: destination connector.
    pub roles: u32,
    /// 0: first routing node of segment; 1: last routing node.
    pub side: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
pub(crate) struct SpatialNode {
    pub min_lat: f64,
    pub min_lon: f64,
    pub max_lat: f64,
    pub max_lon: f64,
    pub left: u32,
    pub right: u32,
    pub segment: u32,
    pub reserved: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default)]
pub struct Metadata {
    pub format_version: u32,
    pub profile: String,
    pub speed_mps: f64,
    pub osr_revision: String,
    pub ifc_revision: Option<String>,
    pub ordering: String,
    pub partition_kind: String,
    #[serde(flatten)]
    pub extra: std::collections::BTreeMap<String, serde_json::Value>,
}

impl Default for Metadata {
    fn default() -> Self {
        Self {
            format_version: FORMAT_VERSION,
            profile: "custom".into(),
            speed_mps: 1.2,
            osr_revision: String::new(),
            ifc_revision: None,
            ordering: "provided".into(),
            partition_kind: "contiguous".into(),
            extra: Default::default(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable)]
struct Section {
    offset: u64,
    bytes: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
struct Header {
    magic: [u8; 8],
    version: u32,
    endian: u32,
    file_bytes: u64,
    heuristic_cost_per_meter: f64,
    sections: [Section; SECTION_COUNT],
}

#[derive(Default)]
pub(crate) struct OwnedData {
    pub nodes: Vec<Node>,
    pub arcs: Vec<Arc>,
    first_out: Vec<u32>,
    first_in: Vec<u32>,
    incoming: Vec<u32>,
    pub partitions: Vec<u32>,
    node_partition: Vec<u32>,
    pub segments: Vec<Segment>,
    pub points: Vec<Point>,
    pub endpoints: Vec<Endpoint>,
    first_endpoint: Vec<u32>,
    spatial: Vec<SpatialNode>,
    way_segments: Vec<u32>,
}

enum Backing {
    Owned(Box<OwnedData>),
    Mapped { map: Mmap, header: Box<Header> },
    Shared(shared::SharedView),
}

/// Share an immutable graph between threads; keep a SearchWorkspace per worker.
/// The mapped file must not be modified/truncated while any Graph is alive.
/// Publish rebuilt files using atomic replacement, never in-place writes.
pub struct Graph {
    backing: Backing,
    metadata: Metadata,
    heuristic: f64,
    identity: u64,
    native_state_ids: OnceLock<Vec<u32>>,
}

macro_rules! array_accessor {
    ($name:ident, $field:ident, $ty:ty, $section:expr) => {
        fn $name(&self) -> &[$ty] {
            match &self.backing {
                Backing::Owned(data) => &data.$field,
                Backing::Mapped { map, header } => {
                    let section = header.sections[$section];
                    let start = section.offset as usize;
                    // Alignment/length checked on open; the map remains owned.
                    bytemuck::cast_slice(&map[start..start + section.bytes as usize])
                }
                Backing::Shared(view) => view.array($section),
            }
        }
    };
}

pub fn load_graph(path: impl AsRef<Path>) -> Result<Graph> {
    Graph::open(path)
}

impl Graph {
    array_accessor!(nodes, nodes, Node, 1);
    array_accessor!(arcs, arcs, Arc, 2);
    array_accessor!(first_out, first_out, u32, 3);
    array_accessor!(first_in, first_in, u32, 4);
    array_accessor!(incoming_ids, incoming, u32, 5);
    array_accessor!(partitions, partitions, u32, 6);
    array_accessor!(node_partitions, node_partition, u32, 7);
    array_accessor!(points, points, Point, 9);
    array_accessor!(first_endpoint, first_endpoint, u32, 11);
    array_accessor!(spatial_nodes, spatial, SpatialNode, 12);
    array_accessor!(way_segments, way_segments, u32, 13);

    /// Maps and validates a single-profile graph, including every index and the A* bound.
    /// Validation is O(V+E+geometry); it touches pages but does not deserialize
    /// graph arrays onto the heap. No global label arrays are allocated here.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
        // SAFETY: read-only map; immutable-file lifetime requirement documented
        // on Graph. Aster's own writer only atomically replaces complete files.
        let map = unsafe { MmapOptions::new().map(&file)? };
        Self::from_map(map, None)
    }

    fn from_map(map: Mmap, profile: Option<&str>) -> Result<Self> {
        ensure!(
            cfg!(target_endian = "little"),
            "Aster requires a little-endian host"
        );
        if map.get(..8) == Some(shared::MAGIC.as_slice()) {
            let bundle = GraphBundle::from_map(map)?;
            if let Some(profile) = profile {
                return bundle.graph(profile);
            }
            ensure!(
                bundle.profiles().len() == 1,
                "routing file contains multiple profiles; use Graph::open_profile"
            );
            return bundle.graph(&bundle.profiles()[0]);
        }
        ensure!(map.len() >= size_of::<Header>(), "truncated Aster header");
        let header = bytemuck::pod_read_unaligned::<Header>(&map[..size_of::<Header>()]);
        ensure!(
            header.magic == MAGIC && header.version == FORMAT_VERSION,
            "unsupported Aster format"
        );
        ensure!(header.endian == ENDIAN, "unsupported Aster byte order");
        ensure!(
            header.file_bytes == map.len() as u64,
            "Aster file size mismatch"
        );
        let mut previous_end = size_of::<Header>() as u64;
        for section in &header.sections {
            ensure!(
                section.offset >= previous_end && section.offset % 8 == 0,
                "overlapping or unaligned Aster sections"
            );
            previous_end = section
                .offset
                .checked_add(section.bytes)
                .context("section length overflow")?;
            ensure!(previous_end <= map.len() as u64, "truncated Aster section");
        }
        macro_rules! check_section {
            ($index:expr, $ty:ty) => {{
                let s = header.sections[$index];
                ensure!(
                    s.bytes % size_of::<$ty>() as u64 == 0,
                    "invalid Aster record size in section {}",
                    $index
                );
                ensure!(
                    s.offset % align_of::<$ty>() as u64 == 0,
                    "unaligned Aster record"
                );
                bytemuck::try_cast_slice::<u8, $ty>(
                    &map[s.offset as usize..(s.offset + s.bytes) as usize],
                )
                .map_err(|e| anyhow::anyhow!("invalid section {}: {e}", $index))?;
            }};
        }
        check_section!(1, Node);
        check_section!(2, Arc);
        for index in [3, 4, 5, 6, 7, 11, 13] {
            check_section!(index, u32);
        }
        check_section!(8, Segment);
        check_section!(9, Point);
        check_section!(10, Endpoint);
        check_section!(12, SpatialNode);
        let meta = header.sections[0];
        ensure!(meta.bytes <= 1_048_576, "Aster metadata exceeds 1 MiB");
        let metadata: Metadata = serde_json::from_slice(
            &map[meta.offset as usize..(meta.offset + meta.bytes) as usize],
        )?;
        ensure!(
            metadata.format_version == FORMAT_VERSION,
            "unsupported metadata version"
        );
        let graph = Self {
            heuristic: header.heuristic_cost_per_meter,
            backing: Backing::Mapped {
                map,
                header: Box::new(header),
            },
            metadata,
            identity: NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed),
            native_state_ids: OnceLock::new(),
        };
        graph.validate()?;
        if let Some(profile) = profile {
            ensure!(
                graph.metadata().profile == profile,
                "requested profile {profile}, file contains {}",
                graph.metadata().profile
            );
        }
        Ok(graph)
    }

    /// Open one routing profile. V2 profile views share the dataset's mapped
    /// geometry; use GraphBundle when more than one view is needed together.
    pub fn open_profile(path: impl AsRef<Path>, profile: &str) -> Result<Self> {
        let path = path.as_ref();
        let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
        Self::open_profile_file(&file, profile)
    }

    /// Maps a profile from an already-open file, without resolving its path again.
    /// Callers can verify this handle's contents before opening the graph and
    /// retain the same snapshot if a publisher atomically replaces the path.
    /// The file cursor is ignored and the handle may be closed after this call.
    /// The underlying inode must still satisfy Graph's immutable-file contract.
    pub fn open_profile_file(file: &File, profile: &str) -> Result<Self> {
        // SAFETY: same immutable-file contract as Graph::open.
        let map = unsafe { MmapOptions::new().map(file)? };
        Self::from_map(map, Some(profile))
    }

    /// Builder for tests, externally supplied state graphs, and import tools.
    /// Arcs are sorted by source, so returned ArcIds refer to the new CSR order.
    pub fn from_parts(
        nodes: Vec<Node>,
        arcs: Vec<Arc>,
        partition_offsets: Vec<u32>,
    ) -> Result<Self> {
        Self::from_data(
            OwnedData {
                nodes,
                arcs,
                partitions: partition_offsets,
                ..Default::default()
            },
            Metadata::default(),
        )
    }

    pub(crate) fn from_data(mut data: OwnedData, metadata: Metadata) -> Result<Self> {
        ensure!(
            data.nodes.len() < u32::MAX as usize && data.arcs.len() < u32::MAX as usize,
            "Aster v1 index limit exceeded"
        );
        let n = data.nodes.len();
        ensure!(
            data.partitions.first() == Some(&0) && data.partitions.last() == Some(&(n as u32)),
            "partitions must cover all nodes"
        );
        ensure!(
            data.partitions.windows(2).all(|w| w[0] < w[1]),
            "empty or unordered partitions"
        );
        ensure!(
            data.arcs
                .iter()
                .all(|a| (a.source as usize) < n && (a.target as usize) < n),
            "arc node index out of range"
        );
        data.arcs.sort_unstable_by_key(|a| {
            (
                a.source,
                a.target,
                a.cost,
                a.duration,
                a.segment_id,
                a.flags,
                a.distance_mm,
                a.reserved,
            )
        });
        data.first_out = vec![0; n + 1];
        data.first_in = vec![0; n + 1];
        for arc in &data.arcs {
            data.first_out[arc.source as usize + 1] += 1;
            data.first_in[arc.target as usize + 1] += 1;
        }
        prefix_sum(&mut data.first_out);
        prefix_sum(&mut data.first_in);
        data.incoming = vec![0; data.arcs.len()];
        let mut cursor = data.first_in.clone();
        for (id, arc) in data.arcs.iter().enumerate() {
            let at = &mut cursor[arc.target as usize];
            data.incoming[*at as usize] = id as u32;
            *at += 1;
        }
        drop(cursor);
        data.node_partition = vec![0; n];
        for (id, range) in data.partitions.windows(2).enumerate() {
            data.node_partition[range[0] as usize..range[1] as usize].fill(id as u32);
        }
        ensure!(
            data.segments.len() < (u32::MAX / 2) as usize,
            "too many geometry segments"
        );
        ensure!(
            data.endpoints.len() < u32::MAX as usize,
            "too many endpoint connectors"
        );
        data.endpoints
            .sort_unstable_by_key(|e| (e.segment, e.node, e.side, e.roles));
        // An origin and destination attachment to the same state/side differ
        // only in their role bits. Store the connector once with both roles.
        let mut kept = 0;
        for read in 0..data.endpoints.len() {
            let endpoint = data.endpoints[read];
            if kept > 0 {
                let previous = &mut data.endpoints[kept - 1];
                if (previous.segment, previous.node, previous.side)
                    == (endpoint.segment, endpoint.node, endpoint.side)
                {
                    previous.roles |= endpoint.roles;
                    continue;
                }
            }
            data.endpoints[kept] = endpoint;
            kept += 1;
        }
        data.endpoints.truncate(kept);
        data.first_endpoint = vec![0; data.segments.len() + 1];
        for endpoint in &data.endpoints {
            ensure!(
                (endpoint.segment as usize) < data.segments.len(),
                "endpoint segment out of range"
            );
            data.first_endpoint[endpoint.segment as usize + 1] += 1;
        }
        prefix_sum(&mut data.first_endpoint);
        data.way_segments = (0..data.segments.len() as u32).collect();
        data.way_segments
            .sort_unstable_by_key(|&i| (data.segments[i as usize].way, i));
        data.spatial = build_spatial(&data.segments, &data.points)?;
        let heuristic = conservative_heuristic(&data.nodes, &data.arcs);
        let graph = Self {
            backing: Backing::Owned(Box::new(data)),
            metadata,
            heuristic,
            identity: NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed),
            native_state_ids: OnceLock::new(),
        };
        graph.validate()?;
        Ok(graph)
    }

    pub fn node_count(&self) -> usize {
        self.nodes().len()
    }
    pub fn arc_count(&self) -> usize {
        self.arcs().len()
    }
    pub fn segment_count(&self) -> usize {
        match &self.backing {
            Backing::Owned(data) => data.segments.len(),
            Backing::Mapped { header, .. } => {
                header.sections[8].bytes as usize / size_of::<Segment>()
            }
            Backing::Shared(view) => view.segment_count(),
        }
    }
    pub fn node(&self, node: usize) -> Node {
        self.nodes()[node]
    }
    pub fn arc(&self, arc: usize) -> Arc {
        self.arcs()[arc]
    }
    pub fn segment(&self, segment: usize) -> Segment {
        match &self.backing {
            Backing::Owned(data) => data.segments[segment],
            Backing::Mapped { .. } => self.legacy_segments()[segment],
            Backing::Shared(view) => view.segment(segment),
        }
    }
    pub fn outgoing(&self, node: NodeId) -> Range<usize> {
        let n = node as usize;
        self.first_out()[n] as usize..self.first_out()[n + 1] as usize
    }
    pub fn incoming(&self, node: NodeId) -> Range<usize> {
        let n = node as usize;
        self.first_in()[n] as usize..self.first_in()[n + 1] as usize
    }
    pub fn incoming_arc(&self, index: usize) -> ArcId {
        self.incoming_ids()[index]
    }
    pub fn partition_id(&self, node: NodeId) -> usize {
        self.node_partitions()[node as usize] as usize
    }
    pub fn partition_range(&self, id: usize) -> Range<usize> {
        self.partitions()[id] as usize..self.partitions()[id + 1] as usize
    }
    pub fn partition_count(&self) -> usize {
        self.partitions().len() - 1
    }
    pub fn heuristic_cost_per_meter(&self) -> f64 {
        self.heuristic
    }
    pub fn identity(&self) -> u64 {
        self.identity
    }
    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }
    pub fn mapped_bytes(&self) -> usize {
        match &self.backing {
            Backing::Mapped { map, .. } => map.len(),
            Backing::Shared(view) => view.mapped_bytes(),
            _ => 0,
        }
    }
    pub fn segment_points(&self, id: usize) -> &[Point] {
        let segment = self.segment(id);
        &self.points()[segment.first_point as usize
            ..segment.first_point as usize + segment.point_count as usize]
    }
    pub fn segment_endpoints(
        &self,
        id: usize,
    ) -> impl ExactSizeIterator<Item = Endpoint> + DoubleEndedIterator + '_ {
        let range = self.first_endpoint()[id] as usize..self.first_endpoint()[id + 1] as usize;
        range.map(move |index| match &self.backing {
            Backing::Shared(view) => view.endpoint(index, id as u32),
            _ => self.legacy_endpoints()[index],
        })
    }

    fn endpoint_count(&self) -> usize {
        match &self.backing {
            Backing::Shared(view) => view.endpoint_count(),
            _ => self.legacy_endpoints().len(),
        }
    }

    fn legacy_segments(&self) -> &[Segment] {
        match &self.backing {
            Backing::Owned(data) => &data.segments,
            Backing::Mapped { map, header } => shared::array(map, header.sections[8]),
            Backing::Shared(_) => unreachable!("shared segments are decoded by value"),
        }
    }

    fn legacy_endpoints(&self) -> &[Endpoint] {
        match &self.backing {
            Backing::Owned(data) => &data.endpoints,
            Backing::Mapped { map, header } => shared::array(map, header.sections[10]),
            Backing::Shared(_) => unreachable!("shared endpoints are decoded by value"),
        }
    }

    /// IDs of this profile's states at a native OSR node. V2 keeps this index
    /// mapped. A legacy/owned graph builds its compact index lazily.
    pub fn states_for_osr_node(&self, osr_node: u32) -> &[u32] {
        let ids = self.native_ids();
        let start = ids.partition_point(|&id| self.node(id as usize).osr_node < osr_node);
        let end =
            start + ids[start..].partition_point(|&id| self.node(id as usize).osr_node == osr_node);
        &ids[start..end]
    }

    fn native_ids(&self) -> &[u32] {
        if let Backing::Shared(view) = &self.backing {
            return view.native_ids();
        }
        self.native_state_ids.get_or_init(|| {
            let mut ids: Vec<_> = (0..self.node_count() as u32).collect();
            ids.sort_unstable_by_key(|&id| {
                let node = self.node(id as usize);
                (node.osr_node, node.state, id)
            });
            ids
        })
    }

    pub fn storage_info(&self) -> StorageInfo {
        shared::storage_info(self)
    }

    /// Native component IDs are optional provenance for coordinate-candidate
    /// pruning. Files from before their export remain readable.
    pub fn native_way_component(&self, segment: usize) -> Option<u32> {
        (self
            .metadata
            .extra
            .get("native_way_components")
            .and_then(serde_json::Value::as_bool)
            == Some(true))
        .then(|| self.segment(segment).reserved)
    }

    /// Native connected-component identity for a physical way, if retained
    /// by this graph. Prepared endpoint adapters use this without guessing a
    /// segment index after partition reordering or shared-file packing.
    pub fn native_way_component_for_way(&self, way: u32) -> Option<u32> {
        self.segments_for_way(way)
            .first()
            .and_then(|&segment| self.native_way_component(segment as usize))
    }
    pub(crate) fn spatial(&self) -> &[SpatialNode] {
        self.spatial_nodes()
    }

    pub(crate) fn spatial_leaf_segments<'a>(&'a self, node: &'a SpatialNode) -> &'a [u32] {
        match &self.backing {
            Backing::Shared(view) => view.spatial_leaf_segments(node),
            _ => std::slice::from_ref(&node.segment),
        }
    }

    /// Mapping used by adapters for OSR's precomputed unspecified-level
    /// matches. OSR IDs must come from this exact exported snapshot/profile.
    pub fn endpoints_for_osr_match(&self, way: u32, osr_node: u32, source: bool) -> Vec<NodeId> {
        let mut nodes = Vec::new();
        for &id in self.segments_for_way(way) {
            for endpoint in self.segment_endpoints(id as usize) {
                if endpoint.roles & if source { 1 } else { 2 } != 0
                    && self.node(endpoint.node as usize).osr_node == osr_node
                {
                    nodes.push(endpoint.node);
                }
            }
        }
        nodes.sort_unstable();
        nodes.dedup();
        nodes
    }

    pub fn partial_cost_for_way(&self, way: u32, distance_m: f64) -> Option<(u64, u64)> {
        self.segments_for_way(way)
            .iter()
            .map(|&id| self.segment(id as usize))
            .find(|segment| segment.flags & 3 != 0)?
            .partial_cost(distance_m)
    }

    fn segments_for_way(&self, way: u32) -> &[u32] {
        let ids = self.way_segments();
        let first = ids.partition_point(|&i| self.segment(i as usize).way < way);
        let end = ids.partition_point(|&i| self.segment(i as usize).way <= way);
        &ids[first..end]
    }

    /// Writes a complete sibling temporary file, fsyncs, and atomically renames
    /// it. Existing mapped readers retain the previous inode.
    pub fn write(&self, path: impl AsRef<Path>) -> Result<()> {
        if matches!(self.backing, Backing::Shared(_)) {
            pack_graphs(path, &[self])?;
            return Ok(());
        }
        ensure!(
            cfg!(target_endian = "little"),
            "Aster v1 requires little endian"
        );
        let path = path.as_ref();
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::create_dir_all(parent)?;
        let name = path
            .file_name()
            .context("graph output must name a file")?
            .to_string_lossy();
        let write_id = NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed);
        let temporary = parent.join(format!(".{name}.{}.{}.tmp", std::process::id(), write_id));
        let metadata = serde_json::to_vec(&self.metadata)?;
        let arrays: [&[u8]; SECTION_COUNT] = [
            &metadata,
            bytemuck::cast_slice(self.nodes()),
            bytemuck::cast_slice(self.arcs()),
            bytemuck::cast_slice(self.first_out()),
            bytemuck::cast_slice(self.first_in()),
            bytemuck::cast_slice(self.incoming_ids()),
            bytemuck::cast_slice(self.partitions()),
            bytemuck::cast_slice(self.node_partitions()),
            bytemuck::cast_slice(self.legacy_segments()),
            bytemuck::cast_slice(self.points()),
            bytemuck::cast_slice(self.legacy_endpoints()),
            bytemuck::cast_slice(self.first_endpoint()),
            bytemuck::cast_slice(self.spatial_nodes()),
            bytemuck::cast_slice(self.way_segments()),
        ];
        let mut header = Header {
            magic: MAGIC,
            version: FORMAT_VERSION,
            endian: ENDIAN,
            file_bytes: 0,
            heuristic_cost_per_meter: self.heuristic,
            sections: [Section::default(); SECTION_COUNT],
        };
        let mut offset = size_of::<Header>() as u64;
        for (section, bytes) in header.sections.iter_mut().zip(arrays) {
            offset = (offset + 7) & !7;
            *section = Section {
                offset,
                bytes: bytes.len() as u64,
            };
            offset += bytes.len() as u64;
        }
        header.file_bytes = offset;
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        let result = (|| -> Result<()> {
            let mut writer = BufWriter::new(file);
            writer.write_all(bytemuck::bytes_of(&header))?;
            let mut position = size_of::<Header>() as u64;
            for (section, bytes) in header.sections.iter().zip(arrays) {
                writer.write_all(&[0_u8; 8][..(section.offset - position) as usize])?;
                writer.write_all(bytes)?;
                position = section.offset + section.bytes;
            }
            writer.flush()?;
            writer.get_ref().sync_all()?;
            std::fs::rename(&temporary, path)?;
            File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&temporary);
        }
        result
    }

    fn validate(&self) -> Result<()> {
        let n = self.node_count();
        let m = self.arc_count();
        let s = self.segment_count();
        ensure!(
            n < u32::MAX as usize && m < u32::MAX as usize,
            "Aster index limit exceeded"
        );
        ensure!(
            self.metadata.speed_mps.is_finite() && self.metadata.speed_mps > 0.0,
            "invalid profile speed"
        );
        ensure!(
            self.nodes().iter().all(|n| valid_coordinate(n.lat, n.lon)),
            "invalid node coordinate"
        );
        check_offsets(self.first_out(), n, m, "outgoing CSR")?;
        check_offsets(self.first_in(), n, m, "incoming CSR")?;
        ensure!(self.incoming_ids().len() == m, "invalid incoming arc count");
        ensure!(
            self.node_partitions().len() == n,
            "invalid partition lookup length"
        );
        ensure!(
            self.partitions().first() == Some(&0) && self.partitions().last() == Some(&(n as u32)),
            "invalid partition coverage"
        );
        ensure!(
            self.partitions().windows(2).all(|w| w[0] < w[1]),
            "empty or unordered partitions"
        );
        for (part, range) in self.partitions().windows(2).enumerate() {
            ensure!(
                self.node_partitions()[range[0] as usize..range[1] as usize]
                    .iter()
                    .all(|&p| p as usize == part),
                "inconsistent partition lookup"
            );
        }
        for node in 0..n {
            for id in self.outgoing(node as u32) {
                let arc = self.arc(id);
                ensure!(
                    arc.source as usize == node && (arc.target as usize) < n,
                    "invalid directed CSR arc"
                );
                ensure!(
                    arc.segment_id == NO_SEGMENT || (arc.segment_id as usize) < s,
                    "invalid arc geometry reference"
                );
            }
            for at in self.incoming(node as u32) {
                let id = self.incoming_arc(at) as usize;
                ensure!(
                    id < m && self.arc(id).target as usize == node,
                    "invalid reverse CSR arc"
                );
            }
        }
        // Each outgoing edge must occur once in reverse CSR, including parallel
        // edges. This transient bitset is discarded after open validation.
        let mut seen = vec![0_u64; m.div_ceil(64)];
        for &id in self.incoming_ids() {
            let bit = 1_u64 << (id % 64);
            let word = &mut seen[id as usize / 64];
            ensure!(*word & bit == 0, "duplicate reverse CSR arc");
            *word |= bit;
        }
        ensure!(
            self.heuristic.is_finite() && self.heuristic >= 0.0,
            "invalid heuristic bound"
        );
        let safe = conservative_heuristic(self.nodes(), self.arcs());
        ensure!(self.heuristic <= safe, "inadmissible stored A* bound");
        ensure!(
            self.points().iter().all(|p| valid_coordinate(p.lat, p.lon)),
            "invalid geometry coordinate"
        );
        for id in 0..s {
            validate_segment(&self.segment(id), self.points().len())?;
        }
        check_offsets(
            self.first_endpoint(),
            s,
            self.endpoint_count(),
            "endpoint index",
        )?;
        for id in 0..s {
            for endpoint in self.segment_endpoints(id) {
                ensure!(
                    endpoint.segment as usize == id
                        && (endpoint.node as usize) < n
                        && endpoint.side < 2
                        && endpoint.roles > 0
                        && endpoint.roles <= 3,
                    "invalid endpoint connector"
                );
                let expected = if endpoint.side == 0 {
                    self.segment(id).from_osr_node
                } else {
                    self.segment(id).to_osr_node
                };
                ensure!(
                    self.node(endpoint.node as usize).osr_node == expected,
                    "endpoint native node mismatch"
                );
            }
        }
        ensure!(self.way_segments().len() == s, "invalid way index length");
        let mut seen_segments = vec![false; s];
        let mut previous_way = None;
        for &id in self.way_segments() {
            ensure!(
                (id as usize) < s && !seen_segments[id as usize],
                "invalid way index permutation"
            );
            seen_segments[id as usize] = true;
            let way = self.segment(id as usize).way;
            ensure!(previous_way.is_none_or(|w| w <= way), "unordered way index");
            previous_way = Some(way);
        }
        validate_spatial(self)?;
        if let Backing::Shared(view) = &self.backing {
            view.validate_native_ids(self)?;
        }
        Ok(())
    }
}

fn prefix_sum(values: &mut [u32]) {
    for i in 1..values.len() {
        values[i] += values[i - 1];
    }
}
fn check_offsets(offsets: &[u32], rows: usize, items: usize, what: &str) -> Result<()> {
    ensure!(
        offsets.len() == rows + 1
            && offsets.first() == Some(&0)
            && offsets.last().copied().map(|x| x as usize) == Some(items),
        "invalid {what} offsets"
    );
    ensure!(
        offsets.windows(2).all(|w| w[0] <= w[1]),
        "unordered {what} offsets"
    );
    Ok(())
}
pub(crate) fn valid_coordinate(lat: f64, lon: f64) -> bool {
    lat.is_finite()
        && lon.is_finite()
        && (-90.0..=90.0).contains(&lat)
        && (-180.0..=180.0).contains(&lon)
}

fn conservative_heuristic(nodes: &[Node], arcs: &[Arc]) -> f64 {
    let mut bound = f64::INFINITY;
    for arc in arcs {
        let a = nodes[arc.source as usize];
        let b = nodes[arc.target as usize];
        let lat1 = a.lat.to_radians();
        let lat2 = b.lat.to_radians();
        let hav = ((lat2 - lat1) / 2.0).sin().powi(2)
            + lat1.cos() * lat2.cos() * ((b.lon - a.lon).to_radians() / 2.0).sin().powi(2);
        let distance = 2.0 * 6_371_008.8 * hav.clamp(0.0, 1.0).sqrt();
        if distance > 0.0 {
            if arc.cost == 0 {
                return 0.0;
            }
            bound = bound.min(arc.cost as f64 / distance);
        }
    }
    if bound.is_finite() {
        bound * (1.0 - 1e-12)
    } else {
        0.0
    }
}

fn validate_segment(s: &Segment, points: usize) -> Result<()> {
    ensure!(
        s.point_count >= 2
            && (s.first_point as usize)
                .checked_add(s.point_count as usize)
                .is_some_and(|end| end <= points),
        "invalid segment geometry"
    );
    ensure!(
        s.cost_speed_mps.is_finite()
            && s.cost_speed_mps > 0.0
            && s.duration_speed_mps.is_finite()
            && s.duration_speed_mps > 0.0,
        "invalid endpoint speed"
    );
    ensure!(s.flags & !0x0f07 == 0, "unknown segment flags");
    Ok(())
}

fn build_spatial(segments: &[Segment], points: &[Point]) -> Result<Vec<SpatialNode>> {
    let mut boxes = Vec::with_capacity(segments.len());
    for s in segments {
        validate_segment(s, points.len())?;
        let mut b = SpatialNode {
            min_lat: f64::INFINITY,
            min_lon: f64::INFINITY,
            max_lat: f64::NEG_INFINITY,
            max_lon: f64::NEG_INFINITY,
            segment: NO_SEGMENT,
            ..Default::default()
        };
        for p in &points[s.first_point as usize..s.first_point as usize + s.point_count as usize] {
            ensure!(
                valid_coordinate(p.lat, p.lon),
                "invalid geometry coordinate"
            );
            b.min_lat = b.min_lat.min(p.lat);
            b.max_lat = b.max_lat.max(p.lat);
            b.min_lon = b.min_lon.min(p.lon);
            b.max_lon = b.max_lon.max(p.lon);
        }
        boxes.push(b);
    }
    fn recurse(ids: &mut [u32], boxes: &[SpatialNode], result: &mut Vec<SpatialNode>) -> u32 {
        let index = result.len() as u32;
        let mut bounds = boxes[ids[0] as usize];
        for &id in &ids[1..] {
            let b = boxes[id as usize];
            bounds.min_lat = bounds.min_lat.min(b.min_lat);
            bounds.min_lon = bounds.min_lon.min(b.min_lon);
            bounds.max_lat = bounds.max_lat.max(b.max_lat);
            bounds.max_lon = bounds.max_lon.max(b.max_lon);
        }
        result.push(bounds);
        if ids.len() == 1 {
            result[index as usize].segment = ids[0];
        } else {
            let lon = bounds.max_lon - bounds.min_lon > bounds.max_lat - bounds.min_lat;
            let middle = ids.len() / 2;
            ids.select_nth_unstable_by(middle, |&a, &b| {
                let a = boxes[a as usize];
                let b = boxes[b as usize];
                let x = if lon {
                    a.min_lon + a.max_lon
                } else {
                    a.min_lat + a.max_lat
                };
                let y = if lon {
                    b.min_lon + b.max_lon
                } else {
                    b.min_lat + b.max_lat
                };
                x.total_cmp(&y)
            });
            let (left, right) = ids.split_at_mut(middle);
            result[index as usize].left = recurse(left, boxes, result);
            result[index as usize].right = recurse(right, boxes, result);
        }
        index
    }
    let mut result = Vec::with_capacity(segments.len().saturating_mul(2));
    if !segments.is_empty() {
        recurse(
            &mut (0..segments.len() as u32).collect::<Vec<_>>(),
            &boxes,
            &mut result,
        );
    }
    Ok(result)
}

fn validate_spatial(graph: &Graph) -> Result<()> {
    let nodes = graph.spatial();
    if graph.segment_count() == 0 {
        ensure!(nodes.is_empty(), "unexpected spatial nodes");
        return Ok(());
    }
    if matches!(graph.backing, Backing::Shared(_)) {
        ensure!(
            !nodes.is_empty() && nodes.len() < graph.segment_count() * 2,
            "invalid bucket spatial tree size"
        );
    } else {
        ensure!(
            nodes.len() == graph.segment_count() * 2 - 1,
            "invalid spatial tree size"
        );
    }
    let contains = |a: SpatialNode, b: SpatialNode| {
        a.min_lat <= b.min_lat
            && a.min_lon <= b.min_lon
            && a.max_lat >= b.max_lat
            && a.max_lon >= b.max_lon
    };
    let mut children = vec![false; nodes.len()];
    let mut leaves = vec![false; graph.segment_count()];
    children[0] = true;
    for (id, &node) in nodes.iter().enumerate() {
        ensure!(
            valid_coordinate(node.min_lat, node.min_lon)
                && valid_coordinate(node.max_lat, node.max_lon)
                && node.min_lat <= node.max_lat
                && node.min_lon <= node.max_lon,
            "invalid spatial box"
        );
        if node.segment != NO_SEGMENT {
            for &segment in graph.spatial_leaf_segments(&node) {
                let s = segment as usize;
                ensure!(s < leaves.len() && !leaves[s], "invalid spatial leaf");
                leaves[s] = true;
                for p in graph.segment_points(s) {
                    ensure!(
                        p.lat >= node.min_lat
                            && p.lat <= node.max_lat
                            && p.lon >= node.min_lon
                            && p.lon <= node.max_lon,
                        "geometry outside spatial box"
                    );
                }
            }
        } else {
            for child in [node.left as usize, node.right as usize] {
                ensure!(
                    child > id && child < nodes.len() && !children[child],
                    "invalid spatial tree reference"
                );
                children[child] = true;
                ensure!(contains(node, nodes[child]), "spatial child outside parent");
            }
        }
    }
    if !children.iter().all(|x| *x) || !leaves.iter().all(|x| *x) {
        bail!("disconnected spatial tree");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn graph() -> Graph {
        Graph::from_parts(
            vec![
                Node::default(),
                Node {
                    lat: 0.001,
                    ..Default::default()
                },
                Node {
                    lat: 0.002,
                    ..Default::default()
                },
            ],
            vec![
                Arc {
                    source: 1,
                    target: 2,
                    cost: 10,
                    duration: 11,
                    ..Default::default()
                },
                Arc {
                    source: 0,
                    target: 1,
                    cost: 8,
                    duration: 9,
                    ..Default::default()
                },
            ],
            vec![0, 1, 3],
        )
        .unwrap()
    }
    fn path() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "aster-test-{}-{}.bin",
            std::process::id(),
            NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed)
        ))
    }
    #[test]
    fn mmap_round_trip_and_reversed_csr() {
        let graph = graph();
        let path = path();
        graph.write(&path).unwrap();
        let loaded = Graph::open(&path).unwrap();
        assert_eq!(loaded.node_count(), 3);
        assert_eq!(loaded.arc_count(), 2);
        assert_eq!(loaded.arc(0).source, 0);
        assert_eq!(loaded.incoming_arc(loaded.incoming(2).start), 1);
        assert_eq!(loaded.partition_range(1), 1..3);
        assert!(loaded.mapped_bytes() > 0);
        assert_ne!(graph.identity(), loaded.identity());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn verified_file_handle_pins_v1_and_shared_profiles_across_path_replacement() {
        use std::io::Read;

        let fixture = |count: u32, profile: &str| {
            Graph::from_data(
                OwnedData {
                    nodes: (0..count)
                        .map(|id| Node {
                            lat: f64::from(id) * 0.001,
                            osr_node: id,
                            ..Default::default()
                        })
                        .collect(),
                    arcs: (1..count)
                        .map(|target| Arc {
                            source: target - 1,
                            target,
                            cost: count * 10,
                            duration: count * 10,
                            ..Default::default()
                        })
                        .collect(),
                    partitions: vec![0, count],
                    ..Default::default()
                },
                Metadata {
                    profile: profile.into(),
                    ..Default::default()
                },
            )
            .unwrap()
        };

        for shared in [false, true] {
            let path = path();
            let publish = |count| {
                let foot = fixture(count, "foot");
                if shared {
                    let bike = fixture(count, "bike");
                    pack_graphs(&path, &[&foot, &bike]).unwrap();
                } else {
                    foot.write(&path).unwrap();
                }
            };
            publish(2);
            let mut verified_file = File::open(&path).unwrap();
            let mut verified_bytes = Vec::new();
            verified_file.read_to_end(&mut verified_bytes).unwrap();
            assert!(!verified_bytes.is_empty());

            // Replacement happens after verification but before mapping, with
            // the verified handle's cursor at EOF. Path-based reopening would
            // incorrectly select the new graph at this point.
            publish(3);
            let pinned = Graph::open_profile_file(&verified_file, "foot").unwrap();
            let current = Graph::open_profile(&path, "foot").unwrap();
            assert_eq!((pinned.node_count(), pinned.arc(0).cost), (2, 20));
            assert_eq!((current.node_count(), current.arc(0).cost), (3, 30));
            assert_eq!(pinned.metadata().profile, "foot");
            assert!(Graph::open_profile_file(&verified_file, "missing").is_err());
            if shared {
                let bike = Graph::open_profile_file(&verified_file, "bike").unwrap();
                assert_eq!(bike.node_count(), 2);
                assert_eq!(bike.metadata().profile, "bike");
            }
            drop(verified_file);
            assert_eq!(pinned.arc(0).cost, 20);
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn rejects_truncated_and_corrupted_arrays() {
        let graph = graph();
        let path = path();
        graph.write(&path).unwrap();
        let original = std::fs::read(&path).unwrap();
        for len in [0, 8, size_of::<Header>() - 1, original.len() - 1] {
            std::fs::write(&path, &original[..len]).unwrap();
            assert!(Graph::open(&path).is_err());
        }
        let header = bytemuck::pod_read_unaligned::<Header>(&original[..size_of::<Header>()]);
        let mut bad = original.clone();
        let at = header.sections[2].offset as usize + 4;
        bad[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        std::fs::write(&path, bad).unwrap();
        assert!(Graph::open(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn bad_partitions_and_bad_edges_are_errors() {
        assert!(Graph::from_parts(vec![Node::default()], vec![], vec![0, 0, 1]).is_err());
        assert!(
            Graph::from_parts(
                vec![Node::default()],
                vec![Arc {
                    target: 1,
                    ..Default::default()
                }],
                vec![0, 1]
            )
            .is_err()
        );
    }
    #[test]
    fn empty_graph_can_be_mapped() {
        let graph = Graph::from_parts(vec![], vec![], vec![0]).unwrap();
        let path = path();
        graph.write(&path).unwrap();
        assert_eq!(Graph::open(&path).unwrap().node_count(), 0);
        std::fs::remove_file(path).unwrap();
    }
}
