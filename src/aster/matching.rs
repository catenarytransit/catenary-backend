//! Outdoor coordinate matching against the mmap geometry index.
//!
//! Aster uses the nearest usable way(s), a fixed matching radius, and explicit
//! same-segment paths. OSR's candidate retry policy is different. Use identical
//! precomputed `Seed`/`Target` attachments when comparing search kernels.

use std::collections::HashSet;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

use super::graph::{Graph, NO_SEGMENT, Point, distance_m, valid_coordinate};
use super::search::{
    Direction, Route, SearchOptions, SearchWorkspace, Seed, Target, search_one_to_many,
};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Coordinate {
    pub lat: f64,
    pub lon: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct MatchOptions {
    pub max_distance_m: f64,
    /// Number of nearest distinct usable ways. One avoids jumping onto a more
    /// distant parallel street solely because its routing cost is lower.
    pub max_candidates: usize,
}

impl Default for MatchOptions {
    fn default() -> Self {
        Self {
            max_distance_m: 100.0,
            max_candidates: 1,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Snap {
    pub segment_id: u32,
    pub way: u32,
    pub distance_to_way_m: f64,
    pub distance_from_start_m: f64,
    pub segment_length_m: f64,
    pub projected: Coordinate,
}

/// Matched endpoints are owned and can be cached for this Graph instance.
/// Never reuse them with a reimported/reordered snapshot.
#[derive(Clone, Debug)]
pub struct MatchedLocation {
    pub source_seeds: Vec<Seed>,
    pub target: Target,
    pub candidates: Vec<Snap>,
    pub graph_identity: u64,
}

/// Match outdoor coordinates to directed, profile-feasible endpoint states.
/// No result within the radius is represented by empty connector vectors.
/// Indoor matching and dynamic access are deliberately not part of v1.
pub fn match_coordinate(
    graph: &Graph,
    coordinate: Coordinate,
    options: MatchOptions,
) -> Result<MatchedLocation> {
    ensure!(
        valid_coordinate(coordinate.lat, coordinate.lon),
        "invalid coordinate"
    );
    ensure!(
        options.max_distance_m.is_finite()
            && options.max_distance_m > 0.0
            && options.max_distance_m <= 100_000.0,
        "matching radius must be in (0, 100000] metres"
    );
    ensure!(
        options.max_candidates > 0 && options.max_candidates <= 64,
        "max_candidates must be in 1..=64"
    );
    let mut candidates = Vec::new();
    let mut stack = Vec::new();
    if !graph.spatial().is_empty() {
        stack.push(0_usize);
    }
    // Latitude bound is conservative for the spherical metric. Longitude
    // radius grows near the poles; no pruning at all across the antimeridian.
    let lat_delta = (options.max_distance_m / 6_371_008.8).to_degrees() * 1.01;
    let extreme_lat = (coordinate.lat.abs() + lat_delta).min(90.0).to_radians();
    let lon_delta = (lat_delta / extreme_lat.cos().max(1e-8)).min(180.0);
    let wraps = coordinate.lon - lon_delta < -180.0 || coordinate.lon + lon_delta > 180.0;
    while let Some(index) = stack.pop() {
        let node = graph.spatial()[index];
        if node.max_lat < coordinate.lat - lat_delta || node.min_lat > coordinate.lat + lat_delta {
            continue;
        }
        if !wraps
            && (node.max_lon < coordinate.lon - lon_delta
                || node.min_lon > coordinate.lon + lon_delta)
        {
            continue;
        }
        if node.segment == NO_SEGMENT {
            stack.push(node.left as usize);
            stack.push(node.right as usize);
            continue;
        }
        let id = node.segment as usize;
        let segment = graph.segment(id);
        if segment.flags & 4 == 0 || graph.segment_endpoints(id).is_empty() {
            continue;
        }
        let snap = project(
            coordinate,
            graph.segment_points(id),
            node.segment,
            segment.way,
        );
        if snap.distance_to_way_m <= options.max_distance_m {
            candidates.push(snap);
        }
    }
    candidates.sort_by(|a, b| {
        a.distance_to_way_m
            .total_cmp(&b.distance_to_way_m)
            .then(a.way.cmp(&b.way))
            .then(a.segment_id.cmp(&b.segment_id))
    });
    let mut ways = HashSet::new();
    candidates.retain(|c| ways.insert(c.way));
    candidates.truncate(options.max_candidates);
    let mut matched = MatchedLocation {
        source_seeds: Vec::new(),
        target: Target::default(),
        candidates,
        graph_identity: graph.identity(),
    };
    for snap in &matched.candidates {
        let segment = graph.segment(snap.segment_id as usize);
        for endpoint in graph.segment_endpoints(snap.segment_id as usize) {
            let along = if endpoint.side == 0 {
                snap.distance_from_start_m
            } else {
                snap.segment_length_m - snap.distance_from_start_m
            };
            let distance = snap.distance_to_way_m + along.max(0.0);
            if let Some((cost, duration)) = segment.partial_cost(distance) {
                let seed = Seed {
                    node: endpoint.node,
                    cost,
                    duration,
                    distance_mm: (distance * 1000.0).round() as u64,
                };
                if endpoint.roles & 1 != 0 {
                    matched.source_seeds.push(seed);
                }
                if endpoint.roles & 2 != 0 {
                    matched.target.connectors.push(seed);
                }
            }
        }
    }
    deduplicate(&mut matched.source_seeds);
    deduplicate(&mut matched.target.connectors);
    Ok(matched)
}

fn deduplicate(seeds: &mut Vec<Seed>) {
    seeds.sort_unstable_by_key(|s| (s.node, s.cost, s.duration, s.distance_mm));
    seeds.dedup_by_key(|s| s.node);
}

/// The great-circle distance is used for total segment length. Projection is
/// local tangent-plane projection onto each individual polyline piece.
fn project(query: Coordinate, points: &[Point], segment_id: u32, way: u32) -> Snap {
    let mut best = Snap {
        segment_id,
        way,
        distance_to_way_m: f64::INFINITY,
        distance_from_start_m: 0.0,
        segment_length_m: 0.0,
        projected: query,
    };
    let mut length = 0.0;
    for pair in points.windows(2) {
        let a = pair[0];
        let b = pair[1];
        let wrap_delta = |degrees: f64| (degrees + 180.0).rem_euclid(360.0) - 180.0;
        let ax = wrap_delta(a.lon - query.lon) * query.lat.to_radians().cos();
        let ay = a.lat - query.lat;
        let dx = wrap_delta(b.lon - a.lon) * query.lat.to_radians().cos();
        let dy = b.lat - a.lat;
        let square = dx * dx + dy * dy;
        let t = if square > 0.0 {
            (-(ax * dx + ay * dy) / square).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let projected = Coordinate {
            lat: a.lat + t * dy,
            lon: (a.lon + t * wrap_delta(b.lon - a.lon) + 180.0).rem_euclid(360.0) - 180.0,
        };
        let distance = distance_m(query.lat, query.lon, projected.lat, projected.lon);
        let piece = distance_m(a.lat, a.lon, b.lat, b.lon);
        if distance < best.distance_to_way_m {
            best.distance_to_way_m = distance;
            best.distance_from_start_m = length + t * piece;
            best.projected = projected;
        }
        length += piece;
    }
    best.segment_length_m = length;
    best
}

/// Route one coordinate pair; A* and Dijkstra share exactly the same matches.
pub fn route_coordinates(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    from: Coordinate,
    to: Coordinate,
    match_options: MatchOptions,
    search_options: SearchOptions,
) -> Result<Option<Route>> {
    Ok(
        route_coordinates_one_to_many(
            graph,
            workspace,
            from,
            &[to],
            match_options,
            search_options,
        )?
        .pop()
        .flatten(),
    )
}

/// One graph search for all coordinate targets. In backward mode `from` is the
/// common destination and each target coordinate is an origin. Returned arc
/// IDs remain in forward travel order. A* is accepted only for one target.
pub fn route_coordinates_one_to_many(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    from: Coordinate,
    destinations: &[Coordinate],
    match_options: MatchOptions,
    search_options: SearchOptions,
) -> Result<Vec<Option<Route>>> {
    let root = match_coordinate(graph, from, match_options)?;
    let targets = destinations
        .iter()
        .map(|&point| match_coordinate(graph, point, match_options))
        .collect::<Result<Vec<_>>>()?;
    let backward = search_options.direction == Direction::Backward;
    let seeds = if backward {
        &root.target.connectors
    } else {
        &root.source_seeds
    };
    let search_targets: Vec<Target> = targets
        .iter()
        .map(|m| {
            if backward {
                Target {
                    connectors: m.source_seeds.clone(),
                }
            } else {
                m.target.clone()
            }
        })
        .collect();
    // Optimize over both graph paths and direct same-segment paths before
    // filtering duration. Otherwise a feasible, more expensive graph path
    // could incorrectly survive when the true optimum exceeds the filter.
    let unfiltered = SearchOptions {
        max_duration: None,
        ..search_options
    };
    let mut result = search_one_to_many(graph, workspace, seeds, &search_targets, unfiltered)?;
    for (result, target) in result.iter_mut().zip(&targets) {
        let direct = if backward {
            same_segment(graph, target, &root, unfiltered)
        } else {
            same_segment(graph, &root, target, unfiltered)
        };
        if let Some(direct) = direct
            && result
                .as_ref()
                .is_none_or(|r| (direct.cost, direct.duration) < (r.cost, r.duration))
        {
            *result = Some(direct);
        }
        if search_options
            .max_duration
            .is_some_and(|max| result.as_ref().is_some_and(|r| r.duration > max))
        {
            *result = None;
        }
    }
    Ok(result)
}

fn same_segment(
    graph: &Graph,
    from: &MatchedLocation,
    to: &MatchedLocation,
    options: SearchOptions,
) -> Option<Route> {
    let mut best: Option<Route> = None;
    for a in &from.candidates {
        for b in &to.candidates {
            if a.segment_id != b.segment_id {
                continue;
            }
            let segment = graph.segment(a.segment_id as usize);
            let delta = b.distance_from_start_m - a.distance_from_start_m;
            if (delta > 0.0 && segment.flags & 1 == 0)
                || (delta < 0.0 && segment.flags & 2 == 0)
                || segment.flags & 3 == 0
            {
                continue;
            }
            let distance = delta.abs() + a.distance_to_way_m + b.distance_to_way_m;
            let (cost, duration) = segment.partial_cost(distance)?;
            if cost > options.max_cost || options.max_duration.is_some_and(|max| duration > max) {
                continue;
            }
            let route = Route {
                cost,
                duration,
                distance_mm: (distance * 1000.0).round() as u64,
                arcs: Vec::new(),
                source_seed_index: usize::MAX,
                target_connector_index: usize::MAX,
            };
            if best
                .as_ref()
                .is_none_or(|r| (cost, duration) < (r.cost, r.duration))
            {
                best = Some(route);
            }
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::super::graph::{Arc, Endpoint, Metadata, Node, OwnedData, Segment};
    use super::*;

    fn street(one_way: bool) -> Graph {
        let mut data = OwnedData::default();
        data.nodes = vec![
            Node {
                lat: 52.0,
                lon: 13.0,
                osr_node: 1,
                ..Default::default()
            },
            Node {
                lat: 52.0,
                lon: 13.01,
                osr_node: 2,
                ..Default::default()
            },
        ];
        data.arcs = vec![Arc {
            source: 0,
            target: 1,
            cost: 685,
            duration: 685,
            segment_id: 0,
            ..Default::default()
        }];
        if !one_way {
            data.arcs.push(Arc {
                source: 1,
                target: 0,
                cost: 685,
                duration: 685,
                segment_id: 0,
                flags: 1,
                ..Default::default()
            });
        }
        data.partitions = vec![0, 1, 2];
        data.points = data
            .nodes
            .iter()
            .map(|n| Point {
                lat: n.lat,
                lon: n.lon,
            })
            .collect();
        data.segments = vec![Segment {
            first_point: 0,
            point_count: 2,
            way: 4,
            from_osr_node: 1,
            to_osr_node: 2,
            flags: if one_way { 5 } else { 7 },
            cost_speed_mps: 1.0,
            duration_speed_mps: 1.0,
            ..Default::default()
        }];
        data.endpoints = vec![
            Endpoint {
                segment: 0,
                node: 0,
                roles: if one_way { 2 } else { 3 },
                side: 0,
            },
            Endpoint {
                segment: 0,
                node: 1,
                roles: if one_way { 1 } else { 3 },
                side: 1,
            },
        ];
        Graph::from_data(data, Metadata::default()).unwrap()
    }

    #[test]
    fn partial_edge_routes_and_one_way_are_respected() {
        let graph = street(true);
        let mut workspace = SearchWorkspace::new();
        let from = Coordinate {
            lat: 52.0,
            lon: 13.002,
        };
        let to = Coordinate {
            lat: 52.0,
            lon: 13.008,
        };
        let route = route_coordinates(
            &graph,
            &mut workspace,
            from,
            to,
            MatchOptions::default(),
            SearchOptions::default(),
        )
        .unwrap()
        .unwrap();
        assert!((400..420).contains(&route.cost));
        assert!(route.arcs.is_empty());
        assert!(
            route_coordinates(
                &graph,
                &mut workspace,
                to,
                from,
                MatchOptions::default(),
                SearchOptions::default()
            )
            .unwrap()
            .is_none()
        );
        let reverse = route_coordinates(
            &graph,
            &mut workspace,
            to,
            from,
            MatchOptions::default(),
            SearchOptions {
                direction: Direction::Backward,
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(route.cost, reverse.cost);
    }

    #[test]
    fn matching_rejects_invalid_coords_and_respects_radius() {
        let graph = street(false);
        assert!(
            match_coordinate(
                &graph,
                Coordinate {
                    lat: f64::NAN,
                    lon: 13.0
                },
                MatchOptions::default()
            )
            .is_err()
        );
        assert!(
            match_coordinate(
                &graph,
                Coordinate {
                    lat: 53.0,
                    lon: 13.0
                },
                MatchOptions::default()
            )
            .unwrap()
            .source_seeds
            .is_empty()
        );
        let matched = match_coordinate(
            &graph,
            Coordinate {
                lat: 52.0,
                lon: 13.005,
            },
            MatchOptions::default(),
        )
        .unwrap();
        assert_eq!(matched.source_seeds.len(), 2);
        assert_eq!(matched.target.connectors.len(), 2);
    }

    #[test]
    fn mmap_matching_retains_geometry_and_native_endpoint_lookup() {
        let graph = street(false);
        let path = std::env::temp_dir().join(format!("aster-matching-{}.bin", std::process::id()));
        graph.write(&path).unwrap();
        let loaded = Graph::open(&path).unwrap();
        assert_eq!(loaded.endpoints_for_osr_match(4, 1, true), vec![0]);
        let matched = match_coordinate(
            &loaded,
            Coordinate {
                lat: 52.0,
                lon: 13.005,
            },
            MatchOptions::default(),
        )
        .unwrap();
        assert_eq!(matched.candidates.len(), 1);
        std::fs::remove_file(path).unwrap();
    }
}
