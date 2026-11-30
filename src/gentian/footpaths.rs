//! Stream directed stop transfers through bounded endpoint batches.
//! Native OSR prepares platform-aware matches once into private disk storage;
//! either OSR or Avens routes those exact matches without country-sized caches.
use super::transfer_matching::{self, MatchStore, StopMatch};
use anyhow::{Context, Result, ensure};
use catenary::routing_common::{
    route_manager::PlatformStopMeta,
    timetable::{Coordinate, TimetableOwned},
};
use osr_ffi::{Profile, ffi};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone, Copy, Debug, Default, clap::ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TransferBackend {
    #[default]
    Osr,
    /// Avens integration uses the existing Aster Rust graph implementation.
    #[value(alias = "aster")]
    Avens,
}

#[derive(Clone, Copy)]
pub struct TransferOptions<'a> {
    pub backend: TransferBackend,
    pub osr_dir: &'a Path,
    pub avens_graph: Option<&'a Path>,
    pub avens_manifest: Option<&'a Path>,
    pub max_seconds: u32,
    pub candidate_meters: f64,
    pub footpath_memory_mib: usize,
    pub matching_memory_mib: usize,
    pub routing_memory_mib: usize,
    pub batch_size: usize,
}

#[derive(Debug, Default, Serialize)]
pub struct TransferStats {
    pub backend: TransferBackend,
    pub direct_edges: u64,
    pub queries: u64,
    pub native_graph_fingerprint: String,
    pub avens_graph_sha256: Option<String>,
    pub preparation: transfer_matching::PreparationStats,
    pub matching_cache_limit_bytes: usize,
    pub matching_cache_peak_bytes: usize,
    pub matching_cache_hits: u64,
    pub matching_cache_misses: u64,
    pub query_batch_peak_bytes: usize,
    pub avens_retained_label_limit_bytes: usize,
    pub avens_active_label_peak_bytes: usize,
    pub avens_queue_peak: usize,
    pub phase_seconds: BTreeMap<&'static str, f64>,
}

fn mib(value: usize) -> Result<usize> {
    ensure!(value > 0, "memory budgets must be positive");
    value
        .checked_mul(1024 * 1024)
        .context("memory budget overflows usize")
}

/// Haversine is only a candidate filter; the selected street router supplies
/// every transfer. No station parent/child beelines are introduced here.
fn meters(a: Coordinate, b: Coordinate) -> f64 {
    let (alat, alon) = (f64::from(a.lat), f64::from(a.lon));
    let (blat, blon) = (f64::from(b.lat), f64::from(b.lon));
    let dlat = (blat - alat).to_radians();
    let dlon = (blon - alon).to_radians();
    let h = (dlat / 2.0).sin().powi(2)
        + alat.to_radians().cos() * blat.to_radians().cos() * (dlon / 2.0).sin().powi(2);
    12_742_000.0 * h.min(1.0).sqrt().asin()
}

const CELL: f64 = 0.02;
struct Candidates<'a> {
    stops: &'a [Coordinate],
    cells: BTreeMap<(i32, i32), Vec<u32>>,
    radius: f64,
}
impl<'a> Candidates<'a> {
    fn new(stops: &'a [Coordinate], radius: f64) -> Result<Self> {
        ensure!(
            radius.is_finite() && radius > 0.0 && radius <= 100_000.0,
            "candidate radius must be in (0, 100000] metres"
        );
        ensure!(u32::try_from(stops.len()).is_ok(), "too many stop indexes");
        let mut cells = BTreeMap::<_, Vec<u32>>::new();
        for (i, stop) in stops.iter().enumerate() {
            ensure!(
                stop.lat.is_finite()
                    && stop.lon.is_finite()
                    && (-90.0..=90.0).contains(&stop.lat)
                    && (-180.0..=180.0).contains(&stop.lon),
                "invalid WGS84 stop coordinate at {i}"
            );
            ensure!(
                111_000.0 * f64::from(stop.lat).to_radians().cos().abs() > 1.0,
                "near-polar routing needs a different spatial index"
            );
            cells
                .entry((
                    (f64::from(stop.lat) / CELL).floor() as i32,
                    (f64::from(stop.lon) / CELL).floor() as i32,
                ))
                .or_default()
                .push(i as u32);
        }
        Ok(Self {
            stops,
            cells,
            radius,
        })
    }

    fn visit(&self, from: usize, mut visitor: impl FnMut(u32) -> Result<()>) -> Result<()> {
        let origin = self.stops[from];
        let y = (f64::from(origin.lat) / CELL).floor() as i32;
        let x = (f64::from(origin.lon) / CELL).floor() as i32;
        let lat_cells = (self.radius / (111_000.0 * CELL)).ceil() as i32 + 1;
        let lon_meters = 111_000.0 * f64::from(origin.lat).to_radians().cos().abs();
        let lon_cells = (self.radius / (lon_meters * CELL)).ceil() as i32 + 1;
        // The existing main Gentian filter/order is preserved for comparison.
        for dy in -lat_cells..=lat_cells {
            for dx in -lon_cells..=lon_cells {
                if let Some(candidates) = self.cells.get(&(y + dy, x + dx)) {
                    for &to in candidates {
                        if to as usize != from
                            && meters(origin, self.stops[to as usize]) <= self.radius
                        {
                            visitor(to)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

struct CachedStop {
    native: StopMatch,
    origin: Option<aster::PreparedLocation>,
    destination: Option<aster::PreparedLocation>,
    charged_bytes: usize,
}

struct EndpointCache<'a> {
    store: &'a MatchStore,
    graph: Option<&'a aster::Graph>,
    entries: HashMap<u32, Arc<CachedStop>>,
    fifo: VecDeque<u32>,
    limit: usize,
    max_record: usize,
    used: usize,
    peak: usize,
    hits: u64,
    misses: u64,
}
impl<'a> EndpointCache<'a> {
    fn get(&mut self, id: u32) -> Result<Arc<CachedStop>> {
        if let Some(entry) = self.entries.get(&id) {
            self.hits += 1;
            return Ok(Arc::clone(entry));
        }
        self.misses += 1;
        let native = self.store.read(id)?;
        let coordinate = aster::Coordinate {
            lat: native.coordinate.lat,
            lon: native.coordinate.lon,
        };
        let origin = self
            .graph
            .map(|g| super::avens::prepare(g, &native.origin, coordinate, true))
            .transpose()?;
        let destination = self
            .graph
            .map(|g| super::avens::prepare(g, &native.destination, coordinate, false))
            .transpose()?;
        // Include map/FIFO/Arc overhead, as well as raw and translated vectors.
        let charged_bytes = 256
            + native.heap_bytes()
            + origin
                .as_ref()
                .map_or(0, aster::PreparedLocation::heap_bytes)
            + destination
                .as_ref()
                .map_or(0, aster::PreparedLocation::heap_bytes);
        ensure!(
            charged_bytes <= self.max_record,
            "prepared stop {id} exceeds matching workspace; increase --matching-memory-mib"
        );
        while self.used + charged_bytes > self.limit {
            let old = self
                .fifo
                .pop_front()
                .context("empty endpoint cache eviction queue")?;
            if let Some(entry) = self.entries.remove(&old) {
                self.used -= entry.charged_bytes;
            }
        }
        let entry = Arc::new(CachedStop {
            native,
            origin,
            destination,
            charged_bytes,
        });
        self.used += charged_bytes;
        self.peak = self.peak.max(self.used);
        self.entries.insert(id, Arc::clone(&entry));
        self.fifo.push_back(id);
        Ok(entry)
    }
}

#[allow(clippy::too_many_arguments)]
fn route_batch(
    from: u32,
    source: &CachedStop,
    ids: &[u32],
    targets: &[Arc<CachedStop>],
    native: Option<&ffi::Router>,
    graph: Option<&aster::Graph>,
    workspace: &mut aster::SearchWorkspace,
    options: &TransferOptions<'_>,
    stats: &mut TransferStats,
    emit: &mut impl FnMut(u32, u32, u32) -> Result<()>,
) -> Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    stats.queries += 1;
    let mut accept = |to: u32, duration: u64| -> Result<()> {
        if duration <= u64::from(options.max_seconds) {
            emit(from, to, u32::try_from(duration)?.max(1))?;
            stats.direct_edges += 1;
        }
        Ok(())
    };
    if let Some(graph) = graph {
        let origins = source
            .origin
            .as_ref()
            .context("Avens source preparation missing")?;
        let destinations = targets
            .iter()
            .map(|s| {
                s.destination
                    .as_ref()
                    .context("Avens target preparation missing")
            })
            .collect::<Result<Vec<_>>>()?;
        let paths = aster::route_prepared_one_to_many(
            graph,
            workspace,
            origins,
            &destinations,
            aster::SearchOptions {
                max_cost: u64::from(options.max_seconds - 1),
                max_duration: Some(u64::from(options.max_seconds)),
                ..Default::default()
            },
        )?;
        for (&to, route) in ids.iter().zip(paths) {
            if let Some(route) = route {
                accept(to, route.duration)?;
            }
        }
        stats.avens_active_label_peak_bytes = stats
            .avens_active_label_peak_bytes
            .max(workspace.stats().active_label_bytes);
        stats.avens_queue_peak = stats.avens_queue_peak.max(workspace.stats().queue_peak);
    } else {
        let native = native.context("OSR router missing")?;
        let coordinates: Vec<_> = targets
            .iter()
            .map(|t| t.native.coordinate.clone())
            .collect();
        let mut matches = transfer_matching::empty_matches();
        for target in targets {
            transfer_matching::append_bucket(&mut matches, &target.native.destination)?;
        }
        let native_options = ffi::RoutingOptions {
            max_cost: options.max_seconds,
            max_match_distance_meters: 100.0,
            include_segments: false,
            ..ffi::RoutingOptions::default().profile(Profile::Foot)
        };
        let paths = native.route_one_to_many_matched(
            &source.native.coordinate,
            &coordinates,
            &source.native.origin,
            &matches,
            &native_options,
            &[],
        )?;
        ensure!(
            paths.len() == ids.len(),
            "OSR one-to-many result count mismatch"
        );
        for (&to, route) in ids.iter().zip(paths) {
            if route.found {
                accept(to, u64::from(route.duration_seconds))?;
            }
        }
    }
    Ok(())
}

/// Prepare all endpoints on disk, then route one bounded target batch at a time.
/// `emit` writes directly to FootpathRuns; no all-transfer Vec is returned.
pub fn compute_streaming(
    options: &TransferOptions<'_>,
    tt: &mut TimetableOwned,
    metadata: &[PlatformStopMeta],
    scratch_root: &Path,
    mut emit: impl FnMut(u32, u32, u32) -> Result<()>,
) -> Result<TransferStats> {
    ensure!(
        (1..=3600).contains(&options.max_seconds),
        "transfer closure duration must be in 1..=3600"
    );
    ensure!(
        options.batch_size > 0 && options.batch_size <= 65_536,
        "transfer batch size must be in 1..=65536"
    );
    let native_dir = options
        .osr_dir
        .canonicalize()
        .context("resolving immutable native snapshot")?;
    let options = &TransferOptions {
        osr_dir: &native_dir,
        ..*options
    };
    let source_guard = transfer_matching::NativeSnapshotGuard::capture(&native_dir)?;
    let matching_bytes = mib(options.matching_memory_mib)?;
    let routing_bytes = mib(options.routing_memory_mib)?;
    let candidates = Candidates::new(&tt.coordinates, options.candidate_meters)?;
    let mut stats = TransferStats {
        backend: options.backend,
        matching_cache_limit_bytes: matching_bytes / 2,
        avens_retained_label_limit_bytes: routing_bytes,
        ..Default::default()
    };
    let start = Instant::now();
    let mut pinned_avens = None;
    let mut avens_metadata = None;
    if matches!(options.backend, TransferBackend::Avens) {
        let file = std::fs::File::open(
            options
                .avens_graph
                .context("--avens-graph is required for Avens")?,
        )?;
        let metadata = file.metadata()?;
        stats.avens_graph_sha256 = Some(transfer_matching::verify_avens_snapshot_file(
            options.osr_dir,
            &file,
            options
                .avens_manifest
                .context("--avens-manifest is required for Avens/native identity validation")?,
        )?);
        transfer_matching::verify_open_file_unchanged(&file, &metadata)?;
        avens_metadata = Some(metadata);
        pinned_avens = Some(file);
    }
    source_guard.verify()?;
    let fingerprint = catenary::routing_common::osr_graph_identity::fingerprint(options.osr_dir)?;
    stats.native_graph_fingerprint = hex::encode(fingerprint);
    stats
        .phase_seconds
        .insert("snapshot_verification", start.elapsed().as_secs_f64());
    let start = Instant::now();
    let native = ffi::open_router_with_options(
        options.osr_dir.to_str().context("non-UTF8 OSR path")?,
        &ffi::RouterOpenOptions {
            metadata_load_mode: ffi::MetadataLoadMode::MmapPrivate,
        },
    )?;
    let router = native.as_ref().context("OSR returned null router")?;
    stats
        .phase_seconds
        .insert("native_open", start.elapsed().as_secs_f64());
    let start = Instant::now();
    let store =
        transfer_matching::prepare(router, tt, metadata, scratch_root, matching_bytes / 16)?;
    source_guard.verify()?;
    if let (Some(file), Some(metadata)) = (&pinned_avens, &avens_metadata) {
        transfer_matching::verify_open_file_unchanged(file, metadata)?;
    }
    stats.preparation = store.stats.clone();
    stats
        .phase_seconds
        .insert("matching", start.elapsed().as_secs_f64());
    // Never serialize Avens IDs in the OSR cache schema. Omitting this optional
    // cache makes existing Edelweiss perform its validated native fresh match.
    tt.osr_match_graphs.clear();
    tt.osr_location_matches.clear();
    tt.osr_candidate_offsets.clear();
    tt.osr_candidates.clear();
    let native = if matches!(options.backend, TransferBackend::Osr) {
        Some(native)
    } else {
        drop(native);
        None
    };
    let start = Instant::now();
    let graph = if matches!(options.backend, TransferBackend::Avens) {
        let graph = aster::Graph::open_profile_file(
            pinned_avens
                .as_ref()
                .context("verified Avens handle missing")?,
            "foot",
        )?;
        ensure!(
            (graph.metadata().speed_mps - f64::from(1.2f32)).abs() < 1e-9,
            "Avens foot speed differs from Gentian's native 1.2 m/s profile"
        );
        Some(graph)
    } else {
        None
    };
    stats
        .phase_seconds
        .insert("routing_graph_open", start.elapsed().as_secs_f64());
    let mut cache = EndpointCache {
        store: &store,
        graph: graph.as_ref(),
        entries: HashMap::new(),
        fifo: VecDeque::new(),
        limit: matching_bytes / 2,
        max_record: matching_bytes / 16,
        used: 0,
        peak: 0,
        hits: 0,
        misses: 0,
    };
    let mut workspace = aster::SearchWorkspace::with_cache_limit(routing_bytes);
    let start = Instant::now();
    // Process adjacent origins together without changing timetable location IDs.
    // Final external sorting restores canonical row order for both directions.
    for (processed, &from) in candidates.cells.values().flatten().enumerate() {
        let from = from as usize;
        let source = cache
            .get(from as u32)
            .with_context(|| format!("preparing transfer origin {from}"))?;
        let mut ids = Vec::new();
        let mut targets = Vec::new();
        let mut batch_bytes = source.charged_bytes;
        candidates.visit(from, |to| {
            let target = cache
                .get(to)
                .with_context(|| format!("preparing transfer destination {to}"))?;
            if !targets.is_empty()
                && (targets.len() >= options.batch_size
                    || batch_bytes + target.charged_bytes > matching_bytes / 4)
            {
                stats.query_batch_peak_bytes = stats.query_batch_peak_bytes.max(batch_bytes);
                route_batch(
                    from as u32,
                    &source,
                    &ids,
                    &targets,
                    native.as_ref().and_then(|p| p.as_ref()),
                    graph.as_ref(),
                    &mut workspace,
                    options,
                    &mut stats,
                    &mut emit,
                )?;
                ids.clear();
                targets.clear();
                batch_bytes = source.charged_bytes;
            }
            batch_bytes += target.charged_bytes;
            ids.push(to);
            targets.push(target);
            Ok(())
        })?;
        stats.query_batch_peak_bytes = stats.query_batch_peak_bytes.max(batch_bytes);
        route_batch(
            from as u32,
            &source,
            &ids,
            &targets,
            native.as_ref().and_then(|p| p.as_ref()),
            graph.as_ref(),
            &mut workspace,
            options,
            &mut stats,
            &mut emit,
        )?;
        if processed % 1000 == 0 {
            eprintln!(
                "Gentian {:?} transfers: {processed}/{} locations; {} edges; endpoint cache {} bytes; labels {} bytes",
                options.backend,
                tt.coordinates.len(),
                stats.direct_edges,
                cache.used,
                workspace.stats().active_label_bytes
            );
        }
    }
    stats
        .phase_seconds
        .insert("routing", start.elapsed().as_secs_f64());
    source_guard.verify()?;
    if let (Some(file), Some(metadata)) = (&pinned_avens, &avens_metadata) {
        transfer_matching::verify_open_file_unchanged(file, metadata)?;
    }
    stats.matching_cache_peak_bytes = cache.peak;
    stats.matching_cache_hits = cache.hits;
    stats.matching_cache_misses = cache.misses;
    ensure!(
        fingerprint == catenary::routing_common::osr_graph_identity::fingerprint(options.osr_dir)?,
        "native source snapshot changed during transfer compilation"
    );
    Ok(stats)
}

/// Bound and transitively close the directed walking graph at compile time.
/// Runtime RAPTOR can relax these shortcuts once per round rather than
/// running a potentially unbounded Dijkstra from every marked stop.
/// Durations are exact seconds. Only paths <= max_seconds are materialized.
/// To avoid quadratic blow-up, the closure fails explicitly if the configured
/// transfer network cannot fit the per-source edge budget.
#[cfg(test)]
pub fn bounded_closure(
    edges: &[Vec<(u32, u32)>],
    max_seconds: u32,
) -> Result<Vec<Vec<(u32, u32)>>> {
    use std::cmp::Reverse;
    use std::collections::{BinaryHeap, HashMap};
    ensure!(
        (1..=3600).contains(&max_seconds),
        "invalid closure duration"
    );
    let mut result = Vec::with_capacity(edges.len());
    for source in 0..edges.len() {
        let mut distances = HashMap::<usize, u32>::new();
        let mut queue = BinaryHeap::new();
        distances.insert(source, 0);
        queue.push(Reverse((0u32, source)));
        while let Some(Reverse((elapsed, from))) = queue.pop() {
            if distances.get(&from) != Some(&elapsed) {
                continue;
            }
            for &(target, seconds) in &edges[from] {
                let to = target as usize;
                ensure!(to < edges.len(), "transfer destination out of range");
                if seconds == 0 {
                    continue;
                }
                let Some(next) = elapsed.checked_add(seconds) else {
                    continue;
                };
                if next > max_seconds {
                    continue;
                }
                if next < *distances.get(&to).unwrap_or(&u32::MAX) {
                    distances.insert(to, next);
                    queue.push(Reverse((next, to)));
                }
            }
        }
        distances.remove(&source);
        let mut shortcuts: Vec<_> = distances
            .into_iter()
            .map(|(idx, seconds)| (idx as u32, seconds))
            .collect();
        shortcuts.sort_unstable_by_key(|&(idx, duration)| (duration, idx));
        result.push(shortcuts);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn closure_is_directed_and_bounded() {
        let edges = vec![vec![(1, 240)], vec![(2, 250)], vec![]];
        let closure = bounded_closure(&edges, 480).unwrap();
        assert!(closure[0].contains(&(1, 240)));
        assert!(!closure[0].iter().any(|&(id, _)| id == 2));
        assert!(closure[2].is_empty());
        let closure = bounded_closure(&edges, 500).unwrap();
        assert!(closure[0].contains(&(2, 490)));
    }

    #[test]
    fn compiled_osm_footpath_closure_never_invents_missing_station_links() {
        // The station and its two platforms may be geometrically adjacent;
        // without OSR-routed edges they remain disconnected.
        let edges = vec![vec![], vec![(2, 188)], vec![]];
        assert_eq!(bounded_closure(&edges, 900).unwrap(), edges);
    }

    #[test]
    fn geographic_candidate_filter_excludes_distant_stops() {
        let a = Coordinate {
            lat: 33.646,
            lon: -117.843,
        };
        let b = Coordinate {
            lat: 33.647,
            lon: -117.843,
        };
        let c = Coordinate {
            lat: 34.054,
            lon: -118.243,
        };
        assert!(meters(a, b) < 1200.0);
        assert!(meters(a, c) > 1200.0);
        assert_eq!(meters(a, a), 0.0);
    }
}
