//! V2: one immutable dataset, shared physical geometry, profile-local routing.
//! Large input arrays are streamed; only geometry indexes and permutations are
//! retained while packing. Coordinates keep their exact original f64 bits.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Seek, SeekFrom};
use std::sync::Arc as Shared;

use super::*;

pub(super) const MAGIC: [u8; 8] = *b"ASTER002";
const PROFILE_MAGIC: [u8; 8] = *b"ASTPR002";
const VERSION: u32 = SHARED_FORMAT_VERSION;
const SHARED_SECTIONS: usize = 6;
const LEAF_SIZE: usize = 8;

#[repr(C)]
#[derive(Clone, Copy, Pod, Zeroable)]
struct BundleHeader {
    magic: [u8; 8],
    version: u32,
    endian: u32,
    file_bytes: u64,
    profiles: u32,
    reserved: u32,
    sections: [Section; SHARED_SECTIONS],
}

#[repr(C)]
#[derive(Clone, Copy, Default, Pod, Zeroable)]
struct SegmentGeometry {
    first_point: u32,
    point_count: u32,
    way: u32,
    from_osr_node: u32,
    to_osr_node: u32,
    component: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Pod, Zeroable)]
struct SegmentWeight {
    cost_speed_mps: f64,
    duration_speed_mps: f64,
    fixed_cost: u32,
    flags: u32,
}

impl SegmentWeight {
    fn inactive() -> Self {
        Self {
            cost_speed_mps: 1.0,
            duration_speed_mps: 1.0,
            fixed_cost: 0,
            flags: 0,
        }
    }

    fn key(self) -> [u64; 3] {
        [
            self.cost_speed_mps.to_bits(),
            self.duration_speed_mps.to_bits(),
            (u64::from(self.flags) << 32) | u64::from(self.fixed_cost),
        ]
    }
}

/// The segment is implicit in the endpoint-offset array. The lower two bits
/// hold origin/destination roles; bit 2 selects the segment's final endpoint.
#[repr(C)]
#[derive(Clone, Copy, Pod, Zeroable)]
struct CompactEndpoint {
    node: u32,
    role_side: u32,
}

struct Profile {
    header: Header,
    metadata: Metadata,
}

struct BundleData {
    map: Mmap,
    header: BundleHeader,
    profiles: Vec<Profile>,
    names: Vec<String>,
    storage: StorageInfo,
}

/// One read-only map shared by all profile views. Geometry, spatial lookup,
/// and way IDs occupy one physical set of sections in the file.
pub struct GraphBundle {
    data: Shared<BundleData>,
}

pub(super) struct SharedView {
    data: Shared<BundleData>,
    profile: usize,
}

#[derive(Clone, Debug, Serialize)]
pub struct ProfileStorageInfo {
    pub profile: String,
    pub bytes: u64,
    pub sections: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct StorageInfo {
    pub format_version: u32,
    pub file_bytes: u64,
    pub shared_bytes: u64,
    pub overhead_bytes: u64,
    pub shared_sections: BTreeMap<String, u64>,
    pub profiles: Vec<ProfileStorageInfo>,
}

pub(super) fn array<T: Pod>(map: &[u8], section: Section) -> &[T] {
    bytemuck::cast_slice(&map[section.offset as usize..(section.offset + section.bytes) as usize])
}

fn checked_array<T: Pod>(map: &[u8], section: Section) -> Result<&[T]> {
    let end = section
        .offset
        .checked_add(section.bytes)
        .context("section length overflow")?;
    ensure!(
        end <= map.len() as u64 && section.offset.is_multiple_of(8),
        "truncated or unaligned shared dataset section"
    );
    bytemuck::try_cast_slice(&map[section.offset as usize..end as usize])
        .map_err(|error| anyhow::anyhow!("invalid shared dataset record array: {error}"))
}

impl GraphBundle {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        ensure!(
            cfg!(target_endian = "little"),
            "Aster requires a little-endian host"
        );
        let file = File::open(path.as_ref())
            .with_context(|| format!("opening {}", path.as_ref().display()))?;
        // SAFETY: the same immutable-file lifetime contract as Graph::open.
        Self::from_map(unsafe { MmapOptions::new().map(&file)? })
    }

    pub(super) fn from_map(map: Mmap) -> Result<Self> {
        ensure!(
            map.len() >= size_of::<BundleHeader>(),
            "truncated shared dataset header"
        );
        let header =
            bytemuck::pod_read_unaligned::<BundleHeader>(&map[..size_of::<BundleHeader>()]);
        ensure!(
            header.magic == MAGIC && header.version == VERSION && header.endian == ENDIAN,
            "unsupported shared dataset format"
        );
        ensure!(
            header.file_bytes == map.len() as u64,
            "shared dataset file size mismatch"
        );
        ensure!(
            (1..=16).contains(&header.profiles) && header.reserved == 0,
            "invalid shared dataset profile directory"
        );
        let headers = checked_array::<Header>(&map, header.sections[0])?;
        ensure!(
            headers.len() == header.profiles as usize,
            "profile directory size mismatch"
        );
        let geometry = checked_array::<SegmentGeometry>(&map, header.sections[1])?;
        let points = checked_array::<Point>(&map, header.sections[2])?;
        let spatial = checked_array::<SpatialNode>(&map, header.sections[3])?;
        let spatial_ids = checked_array::<u32>(&map, header.sections[4])?;
        let way_ids = checked_array::<u32>(&map, header.sections[5])?;
        ensure!(
            geometry.len() < u32::MAX as usize && points.len() < u32::MAX as usize,
            "shared geometry index limit exceeded"
        );
        ensure!(
            spatial_ids.len() == geometry.len() && way_ids.len() == geometry.len(),
            "shared geometry index length mismatch"
        );
        ensure!(
            spatial_ids.iter().all(|&id| (id as usize) < geometry.len()),
            "spatial segment ID out of range"
        );
        for node in spatial {
            if node.segment == NO_SEGMENT {
                ensure!(node.reserved == 0, "invalid internal spatial record");
            } else {
                ensure!(
                    (1..=LEAF_SIZE as u32).contains(&node.reserved)
                        && (node.segment as usize)
                            .checked_add(node.reserved as usize)
                            .is_some_and(|end| end <= spatial_ids.len()),
                    "invalid spatial bucket range"
                );
            }
        }
        let mut ranges = header.sections.to_vec();
        let mut profiles = Vec::new();
        let mut names = Vec::new();
        for &profile in headers {
            ensure!(
                profile.magic == PROFILE_MAGIC
                    && profile.version == VERSION
                    && profile.endian == ENDIAN
                    && profile.file_bytes == header.file_bytes,
                "invalid profile header"
            );
            ensure!(
                profile.sections[13].offset == 0 && profile.sections[13].bytes == 0,
                "unknown profile section"
            );
            ranges.extend(profile.sections[..13].iter().copied());
            let metadata_bytes = checked_array::<u8>(&map, profile.sections[0])?;
            ensure!(
                metadata_bytes.len() <= 1_048_576,
                "profile metadata exceeds 1 MiB"
            );
            let metadata: Metadata = serde_json::from_slice(metadata_bytes)?;
            ensure!(
                metadata.format_version == VERSION
                    && !metadata.profile.is_empty()
                    && !names.contains(&metadata.profile),
                "invalid or duplicate profile name"
            );
            checked_array::<Node>(&map, profile.sections[1])?;
            checked_array::<Arc>(&map, profile.sections[2])?;
            for index in [3, 4, 5, 6, 7, 8, 11, 12] {
                checked_array::<u32>(&map, profile.sections[index])?;
            }
            let codes = checked_array::<u32>(&map, profile.sections[8])?;
            let weights = checked_array::<SegmentWeight>(&map, profile.sections[9])?;
            ensure!(
                codes.len() == geometry.len()
                    && !weights.is_empty()
                    && codes.iter().all(|&code| (code as usize) < weights.len()),
                "invalid profile weight dictionary index"
            );
            for weight in weights {
                ensure!(
                    weight.cost_speed_mps.is_finite()
                        && weight.cost_speed_mps > 0.0
                        && weight.duration_speed_mps.is_finite()
                        && weight.duration_speed_mps > 0.0
                        && weight.flags & !0x0f07 == 0,
                    "invalid profile segment weights"
                );
            }
            checked_array::<CompactEndpoint>(&map, profile.sections[10])?;
            names.push(metadata.profile.clone());
            profiles.push(Profile {
                header: profile,
                metadata,
            });
        }
        ranges.sort_unstable_by_key(|section| section.offset);
        let mut end = size_of::<BundleHeader>() as u64;
        for section in ranges.into_iter().filter(|section| section.bytes != 0) {
            ensure!(section.offset >= end, "overlapping shared dataset sections");
            end = section
                .offset
                .checked_add(section.bytes)
                .context("section length overflow")?;
            ensure!(end <= map.len() as u64, "truncated shared dataset section");
        }
        let storage = bundle_storage(header, &profiles);
        let bundle = Self {
            data: Shared::new(BundleData {
                map,
                header,
                profiles,
                names,
                storage,
            }),
        };
        // Validate all profile views before making any available. Nothing is
        // deserialized into a country-sized heap graph.
        for profile in 0..bundle.data.profiles.len() {
            bundle.view(profile).validate()?;
        }
        Ok(bundle)
    }

    pub fn profiles(&self) -> &[String] {
        &self.data.names
    }

    pub fn graph(&self, profile: &str) -> Result<Graph> {
        let index = self
            .data
            .names
            .iter()
            .position(|name| name == profile)
            .with_context(|| format!("routing dataset has no {profile} profile"))?;
        Ok(self.view(index))
    }

    fn view(&self, profile: usize) -> Graph {
        Graph {
            backing: Backing::Shared(SharedView {
                data: Shared::clone(&self.data),
                profile,
            }),
            metadata: self.data.profiles[profile].metadata.clone(),
            heuristic: self.data.profiles[profile].header.heuristic_cost_per_meter,
            identity: NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed),
            native_state_ids: OnceLock::new(),
        }
    }

    pub fn storage_info(&self) -> &StorageInfo {
        &self.data.storage
    }
}

impl SharedView {
    fn profile_section(&self, section: usize) -> Section {
        self.data.profiles[self.profile].header.sections[section]
    }

    pub(super) fn array<T: Pod>(&self, section: usize) -> &[T] {
        let section = match section {
            9 => self.data.header.sections[2],
            12 => self.data.header.sections[3],
            13 => self.data.header.sections[5],
            _ => self.profile_section(section),
        };
        array(&self.data.map, section)
    }

    fn geometry(&self) -> &[SegmentGeometry] {
        array(&self.data.map, self.data.header.sections[1])
    }

    pub(super) fn segment_count(&self) -> usize {
        self.geometry().len()
    }

    pub(super) fn segment(&self, id: usize) -> Segment {
        let geometry = self.geometry()[id];
        let codes: &[u32] = array(&self.data.map, self.profile_section(8));
        let weights: &[SegmentWeight] = array(&self.data.map, self.profile_section(9));
        let weight = weights[codes[id] as usize];
        Segment {
            first_point: geometry.first_point,
            point_count: geometry.point_count,
            way: geometry.way,
            from_osr_node: geometry.from_osr_node,
            to_osr_node: geometry.to_osr_node,
            reserved: geometry.component,
            flags: weight.flags,
            cost_speed_mps: weight.cost_speed_mps,
            duration_speed_mps: weight.duration_speed_mps,
            fixed_cost: weight.fixed_cost,
        }
    }

    pub(super) fn endpoint_count(&self) -> usize {
        self.profile_section(10).bytes as usize / size_of::<CompactEndpoint>()
    }

    pub(super) fn endpoint(&self, index: usize, segment: u32) -> Endpoint {
        let values: &[CompactEndpoint] = array(&self.data.map, self.profile_section(10));
        let value = values[index];
        Endpoint {
            segment,
            node: value.node,
            roles: value.role_side & 3,
            side: value.role_side >> 2,
        }
    }

    pub(super) fn mapped_bytes(&self) -> usize {
        self.data.map.len()
    }

    pub(super) fn spatial_leaf_segments(&self, node: &SpatialNode) -> &[u32] {
        let ids: &[u32] = array(&self.data.map, self.data.header.sections[4]);
        &ids[node.segment as usize..node.segment as usize + node.reserved as usize]
    }

    pub(super) fn native_ids(&self) -> &[u32] {
        array(&self.data.map, self.profile_section(12))
    }

    pub(super) fn validate_native_ids(&self, graph: &Graph) -> Result<()> {
        let ids = self.native_ids();
        ensure!(
            ids.len() == graph.node_count(),
            "native state index length mismatch"
        );
        let mut previous = None;
        for &id in ids {
            ensure!(
                (id as usize) < graph.node_count(),
                "native state index out of range"
            );
            let node = graph.node(id as usize);
            let key = (node.osr_node, node.state, id);
            ensure!(
                previous.is_none_or(|before| before < key),
                "invalid native state permutation"
            );
            previous = Some(key);
        }
        Ok(())
    }
}

fn section_names() -> [&'static str; 13] {
    [
        "metadata",
        "nodes",
        "arcs",
        "outgoing_offsets",
        "incoming_offsets",
        "incoming_arc_ids",
        "partitions",
        "node_partitions",
        "segment_weight_codes",
        "segment_weights",
        "endpoints",
        "endpoint_offsets",
        "native_state_ids",
    ]
}

fn bundle_storage(header: BundleHeader, profiles: &[Profile]) -> StorageInfo {
    let shared_sections: BTreeMap<_, _> = [
        "geometry",
        "points",
        "spatial",
        "spatial_segment_ids",
        "way_segment_ids",
    ]
    .into_iter()
    .zip(header.sections[1..].iter())
    .map(|(name, section)| (name.into(), section.bytes))
    .collect();
    let shared_bytes = shared_sections.values().sum();
    let profiles: Vec<_> = profiles
        .iter()
        .map(|profile| {
            let sections: BTreeMap<_, _> = section_names()
                .into_iter()
                .zip(profile.header.sections.iter())
                .map(|(name, section)| (name.into(), section.bytes))
                .collect();
            ProfileStorageInfo {
                profile: profile.metadata.profile.clone(),
                bytes: sections.values().sum(),
                sections,
            }
        })
        .collect();
    StorageInfo {
        format_version: VERSION,
        file_bytes: header.file_bytes,
        shared_bytes,
        overhead_bytes: header.file_bytes
            - shared_bytes
            - profiles.iter().map(|p| p.bytes).sum::<u64>(),
        shared_sections,
        profiles,
    }
}

pub(super) fn storage_info(graph: &Graph) -> StorageInfo {
    if let Backing::Shared(view) = &graph.backing {
        return view.data.storage.clone();
    }
    let names = [
        "metadata",
        "nodes",
        "arcs",
        "outgoing_offsets",
        "incoming_offsets",
        "incoming_arc_ids",
        "partitions",
        "node_partitions",
        "segments",
        "points",
        "endpoints",
        "endpoint_offsets",
        "spatial",
        "way_segment_ids",
    ];
    let bytes: Vec<u64> = match &graph.backing {
        Backing::Mapped { header, .. } => header.sections.iter().map(|s| s.bytes).collect(),
        Backing::Owned(_) => vec![
            serde_json::to_vec(graph.metadata()).map_or(0, |v| v.len()) as u64,
            std::mem::size_of_val(graph.nodes()) as u64,
            std::mem::size_of_val(graph.arcs()) as u64,
            std::mem::size_of_val(graph.first_out()) as u64,
            std::mem::size_of_val(graph.first_in()) as u64,
            std::mem::size_of_val(graph.incoming_ids()) as u64,
            std::mem::size_of_val(graph.partitions()) as u64,
            std::mem::size_of_val(graph.node_partitions()) as u64,
            std::mem::size_of_val(graph.legacy_segments()) as u64,
            std::mem::size_of_val(graph.points()) as u64,
            std::mem::size_of_val(graph.legacy_endpoints()) as u64,
            std::mem::size_of_val(graph.first_endpoint()) as u64,
            std::mem::size_of_val(graph.spatial()) as u64,
            std::mem::size_of_val(graph.way_segments()) as u64,
        ],
        Backing::Shared(_) => unreachable!(),
    };
    let sections: BTreeMap<_, _> = names
        .into_iter()
        .zip(bytes)
        .map(|(name, bytes)| (name.into(), bytes))
        .collect();
    let bytes = sections.values().sum();
    let file_bytes = graph.mapped_bytes() as u64;
    StorageInfo {
        format_version: 1,
        file_bytes,
        shared_bytes: 0,
        overhead_bytes: file_bytes.saturating_sub(bytes),
        shared_sections: BTreeMap::new(),
        profiles: vec![ProfileStorageInfo {
            profile: graph.metadata.profile.clone(),
            bytes,
            sections,
        }],
    }
}

struct Temporary(PathBuf);

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

use std::path::PathBuf;

struct Writer {
    inner: BufWriter<File>,
    position: u64,
}

impl Writer {
    fn bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.inner.write_all(bytes)?;
        self.position = self
            .position
            .checked_add(bytes.len() as u64)
            .context("file size overflow")?;
        Ok(())
    }
    fn align(&mut self) -> Result<u64> {
        let padding = ((8 - self.position % 8) % 8) as usize;
        self.bytes(&[0_u8; 8][..padding])?;
        Ok(self.position)
    }
    fn slice<T: Pod>(&mut self, values: &[T]) -> Result<Section> {
        let start = self.align()?;
        self.bytes(bytemuck::cast_slice(values))?;
        Ok(Section {
            offset: start,
            bytes: self.position - start,
        })
    }
    fn records<T: Pod>(&mut self, values: impl IntoIterator<Item = T>) -> Result<Section> {
        let start = self.align()?;
        let mut chunk = Vec::with_capacity(4096);
        for value in values {
            chunk.push(value);
            if chunk.len() == chunk.capacity() {
                self.bytes(bytemuck::cast_slice(&chunk))?;
                chunk.clear();
            }
        }
        self.bytes(bytemuck::cast_slice(&chunk))?;
        Ok(Section {
            offset: start,
            bytes: self.position - start,
        })
    }
}

struct Merge {
    geometry: Vec<SegmentGeometry>,
    local_to_global: Vec<Vec<u32>>,
    global_to_local: Vec<Vec<u32>>,
}

fn same_points(a: &[Point], b: &[Point]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(a, b)| a.lat.to_bits() == b.lat.to_bits() && a.lon.to_bits() == b.lon.to_bits())
}

fn merge_geometry(graphs: &[&Graph], points_file: File) -> Result<Merge> {
    let mut points = BufWriter::new(points_file);
    let mut point_count = 0_u64;
    let mut last_point = None::<Point>;
    let mut result = Merge {
        geometry: Vec::new(),
        local_to_global: graphs
            .iter()
            .map(|g| vec![NO_SEGMENT; g.segment_count()])
            .collect(),
        global_to_local: graphs.iter().map(|_| Vec::new()).collect(),
    };
    let mut cursors = vec![0_usize; graphs.len()];
    while let Some(way) = graphs
        .iter()
        .enumerate()
        .filter_map(|(index, graph)| {
            graph
                .way_segments()
                .get(cursors[index])
                .map(|&id| graph.segment(id as usize).way)
        })
        .min()
    {
        // A way usually has a handful of pieces; even a closed way with
        // repeated endpoint IDs is compared by exact polyline values.
        let mut pieces = BTreeMap::<(u32, u32, u32, u32), Vec<(u32, usize, u32)>>::new();
        for (profile, graph) in graphs.iter().enumerate() {
            while let Some(&local) = graph.way_segments().get(cursors[profile]) {
                let segment = graph.segment(local as usize);
                if segment.way != way {
                    break;
                }
                cursors[profile] += 1;
                let key = (
                    segment.from_osr_node,
                    segment.to_osr_node,
                    segment.point_count,
                    segment.reserved,
                );
                let candidates = pieces.entry(key).or_default();
                let existing = candidates.iter().find(|&&(global, source, id)| {
                    result.global_to_local[profile][global as usize] == NO_SEGMENT
                        && same_points(
                            graph.segment_points(local as usize),
                            graphs[source].segment_points(id as usize),
                        )
                });
                let global = if let Some(&(global, _, _)) = existing {
                    global
                } else {
                    let global =
                        u32::try_from(result.geometry.len()).context("too many shared segments")?;
                    ensure!(global != NO_SEGMENT, "shared segment index limit exceeded");
                    let polyline = graph.segment_points(local as usize);
                    let reuse_last =
                        last_point.is_some_and(|last| same_points(&[last], &polyline[..1]));
                    let first_point = point_count - u64::from(reuse_last);
                    points.write_all(bytemuck::cast_slice(&polyline[usize::from(reuse_last)..]))?;
                    point_count += (polyline.len() - usize::from(reuse_last)) as u64;
                    ensure!(
                        point_count < u32::MAX as u64,
                        "shared point index limit exceeded"
                    );
                    last_point = polyline.last().copied();
                    result.geometry.push(SegmentGeometry {
                        first_point: first_point as u32,
                        point_count: segment.point_count,
                        way,
                        from_osr_node: segment.from_osr_node,
                        to_osr_node: segment.to_osr_node,
                        component: segment.reserved,
                    });
                    for ids in &mut result.global_to_local {
                        ids.push(NO_SEGMENT);
                    }
                    candidates.push((global, profile, local));
                    global
                };
                ensure!(
                    result.global_to_local[profile][global as usize] == NO_SEGMENT,
                    "profile repeats identical physical segment geometry"
                );
                result.local_to_global[profile][local as usize] = global;
                result.global_to_local[profile][global as usize] = local;
            }
        }
    }
    points.flush()?;
    points.get_ref().sync_all()?;
    Ok(result)
}

fn compact_spatial(
    geometry: &[SegmentGeometry],
    points: &[Point],
) -> Result<(Vec<SpatialNode>, Vec<u32>)> {
    #[derive(Clone, Copy)]
    struct Bounds {
        min_lat: f64,
        min_lon: f64,
        max_lat: f64,
        max_lon: f64,
    }
    let mut boxes = Vec::with_capacity(geometry.len());
    for segment in geometry {
        let mut bounds = Bounds {
            min_lat: f64::INFINITY,
            min_lon: f64::INFINITY,
            max_lat: f64::NEG_INFINITY,
            max_lon: f64::NEG_INFINITY,
        };
        for point in &points[segment.first_point as usize
            ..segment.first_point as usize + segment.point_count as usize]
        {
            bounds.min_lat = bounds.min_lat.min(point.lat);
            bounds.min_lon = bounds.min_lon.min(point.lon);
            bounds.max_lat = bounds.max_lat.max(point.lat);
            bounds.max_lon = bounds.max_lon.max(point.lon);
        }
        boxes.push(bounds);
    }
    fn recurse(
        ids: &mut [u32],
        start: u32,
        boxes: &[Bounds],
        result: &mut Vec<SpatialNode>,
    ) -> u32 {
        let index = result.len() as u32;
        let mut bounds = boxes[ids[0] as usize];
        for &id in &ids[1..] {
            let b = boxes[id as usize];
            bounds.min_lat = bounds.min_lat.min(b.min_lat);
            bounds.min_lon = bounds.min_lon.min(b.min_lon);
            bounds.max_lat = bounds.max_lat.max(b.max_lat);
            bounds.max_lon = bounds.max_lon.max(b.max_lon);
        }
        result.push(SpatialNode {
            min_lat: bounds.min_lat,
            min_lon: bounds.min_lon,
            max_lat: bounds.max_lat,
            max_lon: bounds.max_lon,
            segment: NO_SEGMENT,
            ..Default::default()
        });
        if ids.len() <= LEAF_SIZE {
            result[index as usize].segment = start;
            result[index as usize].reserved = ids.len() as u32;
        } else {
            let lon = bounds.max_lon - bounds.min_lon > bounds.max_lat - bounds.min_lat;
            let middle = ids.len() / 2;
            ids.select_nth_unstable_by(middle, |&a, &b| {
                let x = boxes[a as usize];
                let y = boxes[b as usize];
                let x = if lon {
                    x.min_lon + x.max_lon
                } else {
                    x.min_lat + x.max_lat
                };
                let y = if lon {
                    y.min_lon + y.max_lon
                } else {
                    y.min_lat + y.max_lat
                };
                x.total_cmp(&y).then(a.cmp(&b))
            });
            let (left, right) = ids.split_at_mut(middle);
            result[index as usize].left = recurse(left, start, boxes, result);
            result[index as usize].right = recurse(right, start + middle as u32, boxes, result);
        }
        index
    }
    let mut ids: Vec<_> = (0..geometry.len() as u32).collect();
    let capacity = if geometry.is_empty() {
        0
    } else {
        geometry.len().div_ceil(LEAF_SIZE).next_power_of_two() * 2 - 1
    };
    let mut result = Vec::with_capacity(capacity);
    if !ids.is_empty() {
        recurse(&mut ids, 0, &boxes, &mut result);
    }
    Ok((result, ids))
}

/// Pack profile graphs into one atomic v2 dataset. Routing arrays stay specific
/// to their profile and IFC order. Physical geometry and lookup are shared.
/// Input graphs may remain mapped throughout; no full graph clone is created.
pub fn pack_graphs(output: impl AsRef<Path>, graphs: &[&Graph]) -> Result<StorageInfo> {
    ensure!(
        cfg!(target_endian = "little"),
        "Aster requires a little-endian host"
    );
    ensure!(
        !graphs.is_empty() && graphs.len() <= 16,
        "expected one to sixteen routing profiles"
    );
    let mut names = BTreeSet::new();
    for graph in graphs {
        ensure!(
            !graph.metadata.profile.is_empty() && names.insert(graph.metadata.profile.clone()),
            "invalid or duplicate routing profile"
        );
        ensure!(
            graph.metadata.osr_revision == graphs[0].metadata.osr_revision,
            "routing profiles use different native OSR revisions"
        );
        for field in ["source_sha256", "source_pbf_sha256"] {
            ensure!(
                graph.metadata.extra.get(field) == graphs[0].metadata.extra.get(field),
                "routing profiles use different source snapshots"
            );
        }
    }
    // Native IDs are the cross-profile identity used for mode changes. A
    // common revision alone cannot prove that two graphs used the same PBF.
    // Reject conflicting coordinates even for legacy exports without hashes.
    for graph in &graphs[1..] {
        let a = graphs[0];
        let a_ids = a.native_ids();
        let b_ids = graph.native_ids();
        let (mut left, mut right) = (0, 0);
        while left < a_ids.len() && right < b_ids.len() {
            let x = a.node(a_ids[left] as usize);
            let y = graph.node(b_ids[right] as usize);
            match x.osr_node.cmp(&y.osr_node) {
                std::cmp::Ordering::Less => left += 1,
                std::cmp::Ordering::Greater => right += 1,
                std::cmp::Ordering::Equal => {
                    ensure!(
                        x.lat.to_bits() == y.lat.to_bits() && x.lon.to_bits() == y.lon.to_bits(),
                        "routing profiles disagree on native node {} coordinates",
                        x.osr_node
                    );
                    left += 1;
                    right += 1;
                }
            }
        }
    }
    let output = output.as_ref();
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let name = output
        .file_name()
        .context("dataset output must name a file")?
        .to_string_lossy();
    let id = NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed);
    let temporary = Temporary(parent.join(format!(".{name}.{}.{}.tmp", std::process::id(), id)));
    let temporary_points =
        Temporary(parent.join(format!(".{name}.{}.{}.points", std::process::id(), id)));
    let points_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary_points.0)?;
    let merge = merge_geometry(graphs, points_file)?;
    let points_file = File::open(&temporary_points.0)?;
    let points_map = if points_file.metadata()?.len() == 0 {
        None
    } else {
        // SAFETY: this private, completed temporary file is never modified.
        Some(unsafe { MmapOptions::new().map(&points_file)? })
    };
    let points: &[Point] = points_map
        .as_ref()
        .map_or(&[], |map| bytemuck::cast_slice(map));
    let (spatial, spatial_ids) = compact_spatial(&merge.geometry, points)?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary.0)?;
    let mut writer = Writer {
        inner: BufWriter::new(file),
        position: 0,
    };
    let mut header = BundleHeader {
        magic: MAGIC,
        version: VERSION,
        endian: ENDIAN,
        file_bytes: 0,
        profiles: graphs.len() as u32,
        reserved: 0,
        sections: [Section::default(); SHARED_SECTIONS],
    };
    writer.bytes(bytemuck::bytes_of(&header))?;
    header.sections[0] = writer.slice(&vec![Header::zeroed(); graphs.len()])?;
    header.sections[1] = writer.slice(&merge.geometry)?;
    header.sections[2] = writer.slice(points)?;
    header.sections[3] = writer.slice(&spatial)?;
    header.sections[4] = writer.slice(&spatial_ids)?;
    // Merge visits native way IDs in ascending order, so this index is the
    // identity permutation and can be written without a separate large Vec.
    header.sections[5] = writer.records(0..merge.geometry.len() as u32)?;
    drop(spatial);
    drop(spatial_ids);
    drop(points_map);
    drop(points_file);
    let mut profiles = Vec::new();
    for (index, graph) in graphs.iter().enumerate() {
        let mut metadata = graph.metadata.clone();
        metadata.format_version = VERSION;
        metadata.extra.insert("shared_geometry".into(), true.into());
        metadata.extra.insert(
            "shared_segment_count".into(),
            (merge.geometry.len() as u64).into(),
        );
        metadata
            .extra
            .insert("spatial_leaf_size".into(), (LEAF_SIZE as u64).into());
        metadata
            .extra
            .insert("compact_endpoint_bytes".into(), 8.into());
        let mut profile = Header {
            magic: PROFILE_MAGIC,
            version: VERSION,
            endian: ENDIAN,
            file_bytes: 0,
            heuristic_cost_per_meter: graph.heuristic,
            sections: [Section::default(); SECTION_COUNT],
        };
        profile.sections[0] = writer.slice(&serde_json::to_vec(&metadata)?)?;
        profile.sections[1] = writer.slice(graph.nodes())?;
        profile.sections[2] = writer.records(graph.arcs().iter().map(|&arc| Arc {
            segment_id: if arc.segment_id == NO_SEGMENT {
                NO_SEGMENT
            } else {
                merge.local_to_global[index][arc.segment_id as usize]
            },
            ..arc
        }))?;
        profile.sections[3] = writer.slice(graph.first_out())?;
        profile.sections[4] = writer.slice(graph.first_in())?;
        profile.sections[5] = writer.slice(graph.incoming_ids())?;
        profile.sections[6] = writer.slice(graph.partitions())?;
        profile.sections[7] = writer.slice(graph.node_partitions())?;
        let mut weights = vec![SegmentWeight::inactive()];
        let mut dictionary = HashMap::from([(weights[0].key(), 0_u32)]);
        let mut codes = Vec::with_capacity(merge.geometry.len());
        for &local in &merge.global_to_local[index] {
            let weight = if local == NO_SEGMENT {
                SegmentWeight::inactive()
            } else {
                let segment = graph.segment(local as usize);
                SegmentWeight {
                    cost_speed_mps: segment.cost_speed_mps,
                    duration_speed_mps: segment.duration_speed_mps,
                    fixed_cost: segment.fixed_cost,
                    flags: segment.flags,
                }
            };
            let code = *dictionary.entry(weight.key()).or_insert_with(|| {
                let code = weights.len() as u32;
                weights.push(weight);
                code
            });
            codes.push(code);
        }
        profile.sections[8] = writer.slice(&codes)?;
        profile.sections[9] = writer.slice(&weights)?;
        drop(codes);
        drop(weights);
        drop(dictionary);
        let start = writer.align()?;
        let mut offsets = Vec::with_capacity(merge.geometry.len() + 1);
        let mut count = 0_u32;
        let mut endpoints = Vec::<Endpoint>::new();
        for &local in &merge.global_to_local[index] {
            offsets.push(count);
            endpoints.clear();
            if local != NO_SEGMENT {
                endpoints.extend(graph.segment_endpoints(local as usize));
            }
            endpoints.sort_unstable_by_key(|endpoint| (endpoint.node, endpoint.side));
            let mut at = 0;
            while at < endpoints.len() {
                let mut endpoint = endpoints[at];
                at += 1;
                while at < endpoints.len()
                    && (endpoints[at].node, endpoints[at].side) == (endpoint.node, endpoint.side)
                {
                    endpoint.roles |= endpoints[at].roles;
                    at += 1;
                }
                writer.bytes(bytemuck::bytes_of(&CompactEndpoint {
                    node: endpoint.node,
                    role_side: endpoint.roles | (endpoint.side << 2),
                }))?;
                count = count
                    .checked_add(1)
                    .context("too many endpoint connectors")?;
            }
        }
        offsets.push(count);
        profile.sections[10] = Section {
            offset: start,
            bytes: writer.position - start,
        };
        profile.sections[11] = writer.slice(&offsets)?;
        profile.sections[12] = writer.slice(graph.native_ids())?;
        profiles.push(Profile {
            header: profile,
            metadata,
        });
    }
    header.file_bytes = writer.position;
    for profile in &mut profiles {
        profile.header.file_bytes = header.file_bytes;
    }
    drop(merge);
    writer.inner.seek(SeekFrom::Start(0))?;
    writer.inner.write_all(bytemuck::bytes_of(&header))?;
    writer
        .inner
        .seek(SeekFrom::Start(header.sections[0].offset))?;
    for profile in &profiles {
        writer
            .inner
            .write_all(bytemuck::bytes_of(&profile.header))?;
    }
    writer.inner.flush()?;
    writer.inner.get_ref().sync_all()?;
    drop(writer);
    // Check the finished header and every graph before atomically publishing.
    let verified = GraphBundle::open(&temporary.0)?;
    let storage = verified.storage_info().clone();
    drop(verified);
    std::fs::rename(&temporary.0, output)?;
    File::open(parent)?.sync_all()?;
    Ok(storage)
}

#[cfg(test)]
#[path = "shared_tests.rs"]
mod tests;
