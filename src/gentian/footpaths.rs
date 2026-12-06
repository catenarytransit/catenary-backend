//! Compile directed stop-to-stop transfers directly against Gentian location indexes.
//! The OSR graph and stop coordinates are opened once per regional timetable.
use super::footpath_spool::{DiskFootpaths, FootpathSpool};
use anyhow::{Context, Result, ensure};
use catenary::routing_common::timetable::Coordinate;
use osr_ffi::{Profile, ffi};
use std::collections::HashMap;
use std::path::Path;

/// Haversine distance is only a conservative geographic candidate filter.
/// Native OSR supplies the actual legal walking path and travel duration.
fn meters(a: Coordinate, b: Coordinate) -> f64 {
    let (alat, alon) = (f64::from(a.lat), f64::from(a.lon));
    let (blat, blon) = (f64::from(b.lat), f64::from(b.lon));
    let dlat = (blat - alat).to_radians();
    let dlon = (blon - alon).to_radians();
    let h = (dlat / 2.0).sin().powi(2)
        + alat.to_radians().cos() * blat.to_radians().cos() * (dlon / 2.0).sin().powi(2);
    12_742_000.0 * h.min(1.0).sqrt().asin()
}

/// Optional endpoint-distance policy. Mixed-mode and unserved stops are
/// deliberately unrestricted because the graph is shared across modes.
pub(super) struct BusTransferLimit {
    meters: f64,
    bus_only: Vec<bool>,
}

impl BusTransferLimit {
    pub(super) fn from_timetable(
        tt: &catenary::routing_common::timetable::TimetableOwned,
        meters: u32,
    ) -> Self {
        use catenary::routing_common::timetable::Clasz;
        let mut modes = vec![0u8; tt.coordinates.len()];
        for (route, &class) in tt.route_clasz.iter().enumerate() {
            let bit = if class == Clasz::Bus as u8 { 1 } else { 2 };
            let start = tt.route_stop_offsets[route] as usize;
            let end = tt.route_stop_offsets[route + 1] as usize;
            for stop in &tt.route_stops[start..end] {
                modes[stop.location().idx()] |= bit;
            }
        }
        // Preserve explicit station transfer rules and mixed-mode stations.
        for rule in &tt.station_transfer_rules {
            modes[rule.from.idx()] |= 2;
            modes[rule.to.idx()] |= 2;
        }
        let bus_only = modes.into_iter().map(|mode| mode == 1).collect();
        Self { meters: f64::from(meters), bus_only }
    }

    fn allows(&self, from: usize, to: usize, distance: f64) -> bool {
        !self.bus_only[from] || !self.bus_only[to] || distance <= self.meters
    }
}

/// Stream all directed transfers into disk-backed outgoing CSR.
/// Each index is the exact LocationIdx produced by Gentian's timetable writer.
pub fn compute(
    osr_dir: &Path,
    tt: &mut catenary::routing_common::timetable::TimetableOwned,
    string_pool_path: &Path,
    metadata: &[catenary::routing_common::route_manager::PlatformStopMeta],
    max_seconds: u32,
    candidate_meters: f64,
    bus_limit: Option<&BusTransferLimit>,
    scratch_root: &Path,
) -> Result<DiskFootpaths> {
    ensure!(
        (1..=30_660).contains(&max_seconds),
        "invalid OSR transfer duration"
    );
    ensure!(
        candidate_meters.is_finite() && candidate_meters > 0.0,
        "candidate radius must be positive and finite"
    );
    use catenary::routing_common::timetable::{OsrLocationMatch, OsrMatchGraph, OsrWayCandidate};
    let fingerprint = catenary::routing_common::osr_graph_identity::fingerprint(osr_dir)?;
    tt.osr_match_graphs.clear();
    tt.osr_location_matches.clear();
    tt.osr_candidates.clear();
    tt.osr_candidate_offsets = vec![0];
    let stops = &tt.coordinates;
    ensure!(
        u32::try_from(stops.len()).is_ok(),
        "too many locations for packed indexes"
    );
    ensure!(
        metadata.len() == stops.len(),
        "GTFS platform metadata count mismatch"
    );
    const CELL: f64 = 0.02;
    let mut tiles: HashMap<(i32, i32), Vec<usize>> = HashMap::new();
    for (idx, stop) in stops.iter().enumerate() {
        ensure!(
            stop.lat.is_finite() && stop.lon.is_finite(),
            "non-finite timetable stop coordinate"
        );
        ensure!(
            (-90.0..=90.0).contains(&stop.lat) && (-180.0..=180.0).contains(&stop.lon),
            "timetable stop coordinate outside WGS84"
        );
        tiles
            .entry((
                (f64::from(stop.lat) / CELL).floor() as i32,
                (f64::from(stop.lon) / CELL).floor() as i32,
            ))
            .or_default()
            .push(idx);
    }
    // Gentian always uses a private copy-on-write mapping of routing.bin and
    // rtree_meta.bin to reduce heap-backed graph memory during compilation.
    let open_options = ffi::RouterOpenOptions {
        metadata_load_mode: ffi::MetadataLoadMode::MmapPrivate,
    };
    let graph = ffi::open_router_with_options(
        osr_dir.to_str().context("non-UTF8 OSR directory")?,
        &open_options,
    )
    .with_context(|| format!("opening mmap-backed OSR graph {}", osr_dir.display()))?;
    let router = graph.as_ref().context("OSR returned null router")?;
    let options = ffi::RoutingOptions {
        max_cost: max_seconds,
        // Match platforms consistently with the live OSR worker and allow
        // routing to a valid OSM way beyond the strict 25 m fallback.
        // OSR still checks platform level and walkable endpoint feasibility.
        max_match_distance_meters: 100.0,
        include_segments: false,
        ..ffi::RoutingOptions::default().profile(Profile::Foot)
    };
    // MOTIS-style match preprocessing: the same stop appears in many searches.
    // Cache its forward-origin and reverse-destination matches once, retaining
    // the native osr::match_result buckets in C++ rather than re-snapping each
    // stop on every one-to-many call.
    let mut origins = router.create_match_store();
    let mut destinations = router.create_match_store();
    let match_origin = ffi::MatchOptions {
        profile: Profile::Foot as u8,
        reverse: false,
        max_match_distance_meters: 100.0,
        ..ffi::MatchOptions::default()
    };
    let match_destination = ffi::MatchOptions {
        reverse: true,
        ..match_origin.clone()
    };
    // The original string refs remain valid against the spilled pool.
    // It is immutable and owned by the caller's SpilledTimetable.
    let pool_file = std::fs::File::open(string_pool_path)?;
    let pool_map = if pool_file.metadata()?.len() == 0 {
        None
    } else {
        // SAFETY: the unique scratch file is never modified or removed
        // while this read-only map is alive.
        Some(unsafe { memmap2::MmapOptions::new().map(&pool_file)? })
    };
    let pool: &[u8] = pool_map.as_deref().unwrap_or(&[]);
    let lookup_string = |r: catenary::routing_common::timetable::StringRef| {
        let start = r.offset as usize;
        let end = start.checked_add(r.len as usize)?;
        std::str::from_utf8(pool.get(start..end)?).ok()
    };
    for (i, stop) in stops.iter().enumerate() {
        let mut coordinate = ffi::Coordinate::outdoor(f64::from(stop.lat), f64::from(stop.lon));
        let stop_id = tt
            .location_id
            .get(i)
            .and_then(|v| lookup_string(*v))
            .unwrap_or("");
        let name = tt
            .location_name
            .get(i)
            .and_then(|v| lookup_string(*v))
            .unwrap_or("");
        let hint = &metadata[i];
        let routes = hint.route_names.join("\u{1f}");
        let matched = router.match_platform(
            &coordinate,
            stop_id,
            name,
            &hint.platform_code,
            &routes,
            25.0,
        )?;
        if matched.found {
            coordinate =
                ffi::Coordinate::indoor(f64::from(stop.lat), f64::from(stop.lon), matched.level);
        }
        tt.osr_location_matches.push(OsrLocationMatch {
            level: if matched.found { matched.level } else { 0.0 },
            platform_index: if matched.found {
                matched.platform_index
            } else {
                u32::MAX
            },
        });
        // Profile-independent candidates can be reused for both match roles.
        let raw = router.get_raw_match(&coordinate, 250.0)?;
        tt.osr_candidates
            .extend(raw.iter().map(|c| OsrWayCandidate {
                distance_to_way: c.distance_to_way,
                way_index: c.way_index,
                left_node: c.left.node_index,
                left_distance: c.left.distance_to_node,
                right_node: c.right.node_index,
                right_distance: c.right.distance_to_node,
            }));
        tt.osr_candidate_offsets
            .push(u32::try_from(tt.osr_candidates.len())?);
        let origin_idx =
            router.append_lookup_match(origins.pin_mut(), &coordinate, &match_origin, &raw)?;
        let dest_idx = router.append_lookup_match(
            destinations.pin_mut(),
            &coordinate,
            &match_destination,
            &raw,
        )?;
        ensure!(
            origin_idx as usize == i && dest_idx as usize == i,
            "OSR match-store index is not aligned with timetable stops"
        );
        if i % 10_000 == 0 {
            eprintln!("Gentian OSR matching: {}/{} locations", i, stops.len());
        }
    }
    // Transfers need only coordinates and the native match stores; do not
    // retain resident timetable string pages during the full routing pass.
    drop(pool_map);
    drop(pool_file);
    let origins = origins.as_ref().context("OSR origin match store missing")?;
    let destinations = destinations
        .as_ref()
        .context("OSR destination match store missing")?;
    let mut out = FootpathSpool::create(scratch_root, stops.len())?;
    for (i, &origin) in stops.iter().enumerate() {
        let y = (f64::from(origin.lat) / CELL).floor() as i32;
        let x = (f64::from(origin.lon) / CELL).floor() as i32;
        let lat_cells = (candidate_meters / (111_000.0 * CELL)).ceil() as i32 + 1;
        let lon_meters = 111_000.0 * f64::from(origin.lat).to_radians().cos().abs();
        ensure!(
            lon_meters > 1.0,
            "near-polar routing needs a different spatial index"
        );
        let lon_cells = (candidate_meters / (lon_meters * CELL)).ceil() as i32 + 1;
        let mut indices = Vec::new();
        for dy in -lat_cells..=lat_cells {
            for dx in -lon_cells..=lon_cells {
                if let Some(candidates) = tiles.get(&(y + dy, x + dx)) {
                    for &j in candidates {
                        let target = stops[j];
                        if i == j {
                            continue;
                        }
                        let distance = meters(origin, target);
                        if distance <= candidate_meters
                            && bus_limit.is_none_or(|limit| limit.allows(i, j, distance))
                        {
                            indices.push(j);
                        }
                    }
                }
            }
        }
        let mut edges = Vec::new();
        if !indices.is_empty() {
            let destination_indices = indices
                .iter()
                .map(|&idx| u32::try_from(idx))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let routes = router.route_one_to_many_cached(
                origins,
                u32::try_from(i)?,
                destinations,
                &destination_indices,
                &options,
            )?;
            ensure!(
                routes.len() == indices.len(),
                "OSR one-to-many result count mismatch"
            );
            for (target, path) in indices.into_iter().zip(routes) {
                if path.found && path.duration_seconds <= max_seconds {
                    // The native router reports seconds. Preserve them in the
                    // compiled timetable instead of rounding to whole minutes.
                    let seconds = path.duration_seconds.max(1);
                    edges.push((u32::try_from(target)?, seconds));
                }
            }
        }
        // Preserve minimum duration per directed destination before streaming.
        edges.sort_unstable_by_key(|&(to, seconds)| (to, seconds));
        edges.dedup_by_key(|entry| entry.0);
        edges.sort_unstable_by_key(|&(to, seconds)| (seconds, to));
        out.append(&edges)?;
        if i % 1000 == 0 {
            eprintln!("Gentian OSR transfers: {}/{} locations", i, stops.len());
        }
    }
    ensure!(
        fingerprint == catenary::routing_common::osr_graph_identity::fingerprint(osr_dir)?,
        "OSR graph changed during Gentian compilation; rebuild against a stable graph"
    );
    tt.osr_match_graphs.push(OsrMatchGraph {
        fingerprint,
        node_count: router.node_count(),
        way_count: router.way_count(),
        raw_radius_meters: 250.0,
        reserved: 0,
    });
    out.finish()
}

/// Bound and transitively close the directed walking graph at compile time.
/// Runtime RAPTOR can relax these shortcuts once per round rather than
/// running a potentially unbounded Dijkstra from every marked stop.
/// Durations are exact seconds. Only paths <= max_seconds are materialized.
/// Completed closure rows are spilled to disk; the per-origin Dijkstra
/// frontier remains memory-resident and needs separate resource monitoring.
pub fn bounded_closure(
    edges: &DiskFootpaths,
    max_seconds: u32,
    scratch_root: &Path,
    bus_limit: Option<(&BusTransferLimit, &[Coordinate])>,
) -> Result<DiskFootpaths> {
    use std::cmp::Reverse;
    use std::collections::{BinaryHeap, HashMap};
    ensure!(
        (1..=3600).contains(&max_seconds),
        "invalid closure duration"
    );
    let mut result = FootpathSpool::create(scratch_root, edges.len())?;
    // Reuse search storage across origins rather than rebuilding every map/heap.
    let mut distances = HashMap::<usize, u32>::new();
    let mut queue = BinaryHeap::new();
    let mut shortcuts = Vec::<(u32, u32)>::new();
    for source in 0..edges.len() {
        distances.clear();
        queue.clear();
        shortcuts.clear();
        distances.insert(source, 0);
        queue.push(Reverse((0u32, source)));
        while let Some(Reverse((elapsed, from))) = queue.pop() {
            if distances.get(&from) != Some(&elapsed) {
                continue;
            }
            for (target, seconds) in edges.row(from) {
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
        shortcuts.extend(distances.iter().filter_map(|(&to, &seconds)| {
            if let Some((limit, coordinates)) = bus_limit {
                if limit.bus_only[source] && limit.bus_only[to]
                    && !limit.allows(source, to, meters(coordinates[source], coordinates[to]))
                {
                    return None;
                }
            }
            Some((to as u32, seconds))
        }));
        shortcuts.sort_unstable_by_key(|&(to, seconds)| (seconds, to));
        result.append(&shortcuts)?;
        if source % 1000 == 0 {
            eprintln!(
                "Gentian footpath closure: {}/{} sources, {} edges (raw {}), search_capacity={}",
                source,
                edges.len(),
                shortcuts.len(),
                edges.edge_count(),
                distances.capacity()
            );
        }
    }
    result.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn closure_is_directed_and_bounded() {
        let root = std::env::temp_dir();
        let mut writer = FootpathSpool::create(&root, 3).unwrap();
        writer.append(&[(1, 240)]).unwrap();
        writer.append(&[(2, 250)]).unwrap();
        writer.append(&[]).unwrap();
        let edges = writer.finish().unwrap();
        let closure = bounded_closure(&edges, 480, &root, None).unwrap();
        assert!(closure.row(0).any(|edge| edge == (1, 240)));
        assert!(!closure.row(0).any(|edge| edge.0 == 2));
        let closure = bounded_closure(&edges, 500, &root, None).unwrap();
        assert!(closure.row(0).any(|edge| edge == (2, 490)));
    }

    #[test]
    fn compiled_osm_footpath_closure_never_invents_missing_station_links() {
        let root = std::env::temp_dir();
        let mut writer = FootpathSpool::create(&root, 3).unwrap();
        writer.append(&[]).unwrap();
        writer.append(&[(2, 188)]).unwrap();
        writer.append(&[]).unwrap();
        let edges = writer.finish().unwrap();
        let closure = bounded_closure(&edges, 900, &root, None).unwrap();
        for source in 0..3 {
            assert_eq!(
                closure.row(source).collect::<Vec<_>>(),
                edges.row(source).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn bus_limit_filters_candidates_and_closure_but_preserves_mixed_mode_links() {
        let root = std::env::temp_dir();
        let coords = [
            Coordinate { lat: 0.0, lon: 0.0 },
            Coordinate { lat: 0.0, lon: 0.003 },
            Coordinate { lat: 0.0, lon: 0.006 },
        ];
        let limit = BusTransferLimit { meters: 500.0, bus_only: vec![true, false, true] };
        assert!(limit.allows(0, 1, 700.0));
        assert!(limit.allows(0, 2, 500.0));
        assert!(!limit.allows(0, 2, meters(coords[0], coords[2])));
        let mut writer = FootpathSpool::create(&root, 3).unwrap();
        writer.append(&[(1, 300)]).unwrap();
        writer.append(&[(2, 300)]).unwrap();
        writer.append(&[]).unwrap();
        let edges = writer.finish().unwrap();
        let closure = bounded_closure(&edges, 900, &root, Some((&limit, &coords))).unwrap();
        assert!(closure.row(0).any(|edge| edge == (1, 300)));
        assert!(closure.row(1).any(|edge| edge == (2, 300)));
        assert!(!closure.row(0).any(|edge| edge.0 == 2));
        let uncapped = bounded_closure(&edges, 900, &root, None).unwrap();
        assert!(uncapped.row(0).any(|edge| edge == (2, 600)));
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
