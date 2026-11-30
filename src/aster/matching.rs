//! Unspecified-level coordinate matching against the mmap geometry index.
//!
//! Match every profile-feasible way in the current radius, as the pinned OSR
//! coordinate API does. Retry a missing endpoint role at doubled radii; do not
//! widen the radius merely because its matched component has no route. Callers
//! can opt into a finite candidate cap or a strict radius explicitly.

use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

use super::graph::{Graph, NO_SEGMENT, Point, valid_coordinate};
use super::search::{
    Algorithm, Direction, Route, SearchOptions, SearchStats, SearchWorkspace, Seed, Target,
    search_coordinate_stage,
};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Coordinate {
    pub lat: f64,
    pub lon: f64,
}

#[derive(Clone, Copy, Debug)]
pub struct MatchOptions {
    /// Initial matching radius, in metres. The boundary is exclusive, as in OSR.
    pub max_distance_m: f64,
    /// Maximum nearest distinct feasible ways per endpoint role. The default
    /// keeps every way in the radius; one explicitly requests nearest-way matching.
    pub max_candidates: usize,
    /// Retry an unmatched origin/destination at doubled radii, at most four
    /// times like pinned OSR. Zero makes `max_distance_m` a strict radius.
    pub radius_doublings: u8,
}

impl Default for MatchOptions {
    fn default() -> Self {
        Self {
            max_distance_m: 100.0,
            max_candidates: usize::MAX,
            radius_doublings: 4,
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
    /// Selected endpoint roles: bit 0 for origins, bit 1 for destinations.
    /// The roles can have different feasible ways and retry radii.
    pub roles: u8,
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

/// The direction of travel between a location and its prepared graph states.
/// Backward searches use a destination-role root and source-role targets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PreparedRole {
    Source,
    Destination,
}

/// One already verified physical-way candidate, in native matching priority
/// order. Seeds belong to one endpoint role and the current Graph instance.
/// An empty seed set is retained: it must not change later candidate priority.
#[derive(Clone, Debug)]
pub struct PreparedCandidate {
    pub way: u32,
    pub component: Option<u32>,
    pub distance_to_way_m: f64,
    pub seeds: Vec<Seed>,
}

/// Prepared endpoint candidates retain nearest-reachable semantics while
/// allowing a caller to retain platform/level-aware preparation in a bounded
/// cache or reconstruct it from verified native records on disk. Graph-local
/// seeds cannot be reused after reopening a graph. This type contains no native
/// OSR or FFI objects.
///
/// The caller must establish the access/level feasibility of each seed against
/// the same source snapshot. Construction validates graph identity, ordering,
/// coordinates, components, and state bounds; it does not infer platform levels.
#[derive(Clone, Debug)]
pub struct PreparedLocation {
    coordinate: Coordinate,
    role: PreparedRole,
    candidates: Vec<PreparedCandidate>,
    graph_identity: u64,
}

impl PreparedLocation {
    pub fn new(
        graph: &Graph,
        coordinate: Coordinate,
        role: PreparedRole,
        candidates: Vec<PreparedCandidate>,
    ) -> Result<Self> {
        let prepared = Self {
            coordinate,
            role,
            candidates,
            graph_identity: graph.identity(),
        };
        prepared.validate(graph)?;
        Ok(prepared)
    }

    pub fn coordinate(&self) -> Coordinate {
        self.coordinate
    }

    pub fn role(&self) -> PreparedRole {
        self.role
    }

    pub fn candidates(&self) -> &[PreparedCandidate] {
        &self.candidates
    }

    /// Conservative owned storage charge, including this value and vector
    /// capacities. Useful for a bounded endpoint cache; allocator overhead is
    /// additional and this is not a process-RSS measurement.
    pub fn heap_bytes(&self) -> usize {
        use std::mem::size_of;
        self.candidates.iter().fold(
            size_of::<Self>().saturating_add(
                self.candidates
                    .capacity()
                    .saturating_mul(size_of::<PreparedCandidate>()),
            ),
            |bytes, candidate| {
                bytes.saturating_add(candidate.seeds.capacity().saturating_mul(size_of::<Seed>()))
            },
        )
    }

    fn check_identity(&self, graph: &Graph) -> Result<()> {
        ensure!(
            self.graph_identity == graph.identity(),
            "prepared endpoint belongs to a different graph instance"
        );
        Ok(())
    }

    fn validate(&self, graph: &Graph) -> Result<()> {
        self.check_identity(graph)?;
        ensure!(
            valid_coordinate(self.coordinate.lat, self.coordinate.lon),
            "invalid prepared endpoint coordinate"
        );
        ensure!(
            self.candidates
                .windows(2)
                .all(|pair| { pair[0].distance_to_way_m <= pair[1].distance_to_way_m }),
            "prepared candidates must retain ascending native distance order"
        );
        for candidate in &self.candidates {
            ensure!(
                candidate.distance_to_way_m.is_finite() && candidate.distance_to_way_m >= 0.0,
                "invalid prepared candidate distance"
            );
            if let Some(component) = candidate.component {
                ensure!(
                    graph.native_way_component_for_way(candidate.way) == Some(component),
                    "prepared candidate component differs from graph"
                );
            }
            ensure!(
                candidate
                    .seeds
                    .iter()
                    .all(|seed| (seed.node as usize) < graph.node_count()),
                "prepared endpoint node out of range"
            );
        }
        Ok(())
    }
}

/// Match an unspecified-level coordinate to profile-feasible endpoint states.
/// Origins and destinations select candidates and retry independently. Empty
/// connector vectors mean no match within the configured retry radii. Explicit
/// indoor-level requests and dynamic access are not part of this API.
pub fn match_coordinate(
    graph: &Graph,
    coordinate: Coordinate,
    options: MatchOptions,
) -> Result<MatchedLocation> {
    match_coordinate_roles(graph, coordinate, options, 3)
}

fn match_coordinate_roles(
    graph: &Graph,
    coordinate: Coordinate,
    options: MatchOptions,
    roles: u8,
) -> Result<MatchedLocation> {
    ensure!(
        valid_coordinate(coordinate.lat, coordinate.lon),
        "invalid coordinate"
    );
    ensure!(
        options.max_distance_m.is_finite()
            && options.max_distance_m > 0.0
            && options.max_distance_m <= 100_000.0,
        "initial matching radius must be in (0, 100000] metres"
    );
    ensure!(
        options.max_candidates > 0,
        "max_candidates must be positive"
    );
    ensure!(
        options.radius_doublings <= 4,
        "radius_doublings must be in 0..=4"
    );
    let mut matched = MatchedLocation {
        source_seeds: Vec::new(),
        target: Target::default(),
        candidates: Vec::new(),
        graph_identity: graph.identity(),
    };
    let mut selected_segments = HashMap::<u32, usize>::new();
    let mut pending = roles;
    let mut radius = options.max_distance_m;
    for _ in 0..=options.radius_doublings {
        let mut source_ways = 0;
        let mut destination_ways = 0;
        for mut snap in candidates_in_radius(graph, coordinate, radius) {
            let (origins, destinations) = connectors(graph, &snap);
            if pending & 1 != 0 && source_ways < options.max_candidates && !origins.is_empty() {
                source_ways += 1;
                snap.roles |= 1;
                matched.source_seeds.extend(origins);
            }
            if pending & 2 != 0
                && destination_ways < options.max_candidates
                && !destinations.is_empty()
            {
                destination_ways += 1;
                snap.roles |= 2;
                matched.target.connectors.extend(destinations);
            }
            if snap.roles == 0 {
                continue;
            }
            if let Some(&index) = selected_segments.get(&snap.segment_id) {
                matched.candidates[index].roles |= snap.roles;
            } else {
                selected_segments.insert(snap.segment_id, matched.candidates.len());
                matched.candidates.push(snap);
            }
        }
        if source_ways > 0 {
            pending &= !1;
        }
        if destination_ways > 0 {
            pending &= !2;
        }
        if pending == 0 {
            break;
        }
        radius *= 2.0;
    }
    matched.candidates.sort_by(compare_snaps);
    deduplicate(&mut matched.source_seeds);
    deduplicate(&mut matched.target.connectors);
    Ok(matched)
}

pub(crate) fn compare_snaps(a: &Snap, b: &Snap) -> std::cmp::Ordering {
    a.distance_to_way_m
        .total_cmp(&b.distance_to_way_m)
        .then(a.way.cmp(&b.way))
        .then(a.segment_id.cmp(&b.segment_id))
}

pub(crate) fn candidates_in_radius(
    graph: &Graph,
    coordinate: Coordinate,
    radius: f64,
) -> Vec<Snap> {
    let lon_metres_per_degree =
        2.0 * 6_371_000.0 * (coordinate.lat.to_radians().cos() * 0.5_f64.to_radians().sin()).asin();
    let mut candidates = Vec::new();
    let mut stack = Vec::new();
    if !graph.spatial().is_empty() {
        stack.push(0_usize);
    }
    // Conservative geographic boxes; no longitude pruning across the antimeridian.
    let lat_delta = (radius / 6_371_000.0).to_degrees() * 1.01;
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
        for &id in graph.spatial_leaf_segments(&node) {
            let segment = graph.segment(id as usize);
            if segment.flags & 4 == 0 {
                continue;
            }
            let snap = project(
                coordinate,
                graph.segment_points(id as usize),
                id,
                segment.way,
                lon_metres_per_degree,
            );
            if snap.distance_to_way_m < radius {
                candidates.push(snap);
            }
        }
    }
    candidates.sort_by(compare_snaps);
    let mut ways = HashSet::new();
    // OSR projects onto the whole way before testing endpoint feasibility.
    // A closer unusable segment must not be replaced by a farther segment of
    // the same way, which could jump past a barrier or wrong-way endpoint.
    candidates.retain(|candidate| ways.insert(candidate.way));
    candidates
}

pub(crate) fn connectors(graph: &Graph, snap: &Snap) -> (Vec<Seed>, Vec<Seed>) {
    let mut origins = Vec::new();
    let mut destinations = Vec::new();
    let segment = graph.segment(snap.segment_id as usize);
    for endpoint in graph.segment_endpoints(snap.segment_id as usize) {
        let along = if endpoint.side == 0 {
            snap.distance_from_start_m
        } else {
            snap.segment_length_m - snap.distance_from_start_m
        };
        // Native match_result stores endpoint distance as float before the
        // routing layer truncates to integer metres and recomputes its cost.
        let distance = f64::from((snap.distance_to_way_m + along.max(0.0)) as f32);
        if let Some((cost, duration)) = segment.partial_cost(distance) {
            let seed = Seed {
                node: endpoint.node,
                cost,
                duration,
                distance_mm: (distance * 1000.0).round() as u64,
            };
            if endpoint.roles & 1 != 0 {
                origins.push(seed);
            }
            if endpoint.roles & 2 != 0 {
                destinations.push(seed);
            }
        }
    }
    (origins, destinations)
}

fn deduplicate(seeds: &mut Vec<Seed>) {
    seeds.sort_unstable_by_key(|s| (s.node, s.cost, s.duration, s.distance_mm));
    seeds.dedup_by_key(|s| s.node);
}

/// Pinned OSR uses a local planar metric with a 6,371,000 m Earth radius,
/// not great-circle lengths for the endpoint walk along the polyline. Using
/// the same metric matters when integer-metre truncation crosses a cost boundary.
fn project(
    query: Coordinate,
    points: &[Point],
    segment_id: u32,
    way: u32,
    lon_metres_per_degree: f64,
) -> Snap {
    const LAT_METRES_PER_DEGREE: f64 = 6_371_000.0 * std::f64::consts::PI / 180.0;
    let mut best = Snap {
        segment_id,
        way,
        distance_to_way_m: f64::INFINITY,
        distance_from_start_m: 0.0,
        segment_length_m: 0.0,
        projected: query,
        roles: 0,
    };
    let mut length = 0.0;
    let wrap_delta = |degrees: f64| (degrees + 180.0).rem_euclid(360.0) - 180.0;
    for pair in points.windows(2) {
        let a = pair[0];
        let b = pair[1];
        let ax = wrap_delta(a.lon - query.lon) * lon_metres_per_degree;
        let ay = (a.lat - query.lat) * LAT_METRES_PER_DEGREE;
        let dx = wrap_delta(b.lon - a.lon) * lon_metres_per_degree;
        let dy = (b.lat - a.lat) * LAT_METRES_PER_DEGREE;
        let square = dx * dx + dy * dy;
        let t = if square >= 1e-9 {
            (-(ax * dx + ay * dy) / square).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let distance = ((ax + t * dx).powi(2) + (ay + t * dy).powi(2)).sqrt();
        let piece = square.sqrt();
        if distance < best.distance_to_way_m {
            best.distance_to_way_m = distance;
            best.distance_from_start_m = length + t * piece;
            best.projected = Coordinate {
                lat: a.lat + t * (b.lat - a.lat),
                lon: (a.lon + t * wrap_delta(b.lon - a.lon) + 180.0).rem_euclid(360.0) - 180.0,
            };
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

/// Coordinate routing uses pinned OSR's closest-reachable candidate policy.
/// Origin candidates are added in distance order, and each result is frozen at
/// its first reachable stage and destination way. In backward mode `from` is
/// the common destination; targets are origins. Fixed-seed search APIs retain
/// their ordinary minimum-cost semantics.
pub fn route_coordinates_one_to_many(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    from: Coordinate,
    destinations: &[Coordinate],
    match_options: MatchOptions,
    search_options: SearchOptions,
) -> Result<Vec<Option<Route>>> {
    let backward = search_options.direction == Direction::Backward;
    let root_role = if backward {
        PreparedRole::Destination
    } else {
        PreparedRole::Source
    };
    let target_role = if backward {
        PreparedRole::Source
    } else {
        PreparedRole::Destination
    };
    let root = prepare_coordinate_role(graph, from, match_options, root_role)?;
    let targets = destinations
        .iter()
        .map(|&point| prepare_coordinate_role(graph, point, match_options, target_role))
        .collect::<Result<Vec<_>>>()?;
    route_prepared_one_to_many(graph, workspace, &root, &targets, search_options)
}

fn prepare_coordinate_role(
    graph: &Graph,
    coordinate: Coordinate,
    options: MatchOptions,
    role: PreparedRole,
) -> Result<PreparedLocation> {
    let source = role == PreparedRole::Source;
    let matched = match_coordinate_roles(graph, coordinate, options, if source { 1 } else { 2 })?;
    let candidates = matched
        .candidates
        .iter()
        .map(|snap| {
            let (origins, destinations) = connectors(graph, snap);
            PreparedCandidate {
                way: snap.way,
                component: graph.native_way_component(snap.segment_id as usize),
                distance_to_way_m: snap.distance_to_way_m,
                seeds: if source { origins } else { destinations },
            }
        })
        .collect();
    PreparedLocation::new(graph, coordinate, role, candidates)
}

/// Search already prepared, role-specific candidates using the same native
/// closest-reachable policy as coordinate routing. Candidate order, component
/// retries, bounded-frontier behavior, and the native proximity shortcut are
/// preserved; flattening all candidates into one fixed-seed search is different.
///
/// Root/target roles must be reversed for a backward search. Every endpoint
/// must have been prepared for this exact Graph instance. Source seed indexes
/// in a result refer to the accumulated candidate prefix for its successful
/// stage; connector indexes refer to that stage's selected target candidate.
/// The caller owns any mapping from those indexes to external platform data.
pub fn route_prepared_one_to_many<T: Borrow<PreparedLocation>>(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    from: &PreparedLocation,
    destinations: &[T],
    search_options: SearchOptions,
) -> Result<Vec<Option<Route>>> {
    ensure!(
        search_options.algorithm != Algorithm::AStar || destinations.len() <= 1,
        "A* accepts one target; use Dijkstra for one-to-many queries"
    );
    let backward = search_options.direction == Direction::Backward;
    let root_role = if backward {
        PreparedRole::Destination
    } else {
        PreparedRole::Source
    };
    let target_role = if backward {
        PreparedRole::Source
    } else {
        PreparedRole::Destination
    };
    ensure!(
        from.role == root_role,
        "prepared root has the wrong endpoint role"
    );
    // Private immutable candidate storage was checked by new(). Reusing a
    // cached endpoint only requires its identity/role guard, not another way
    // lookup and state scan for every query that touches the same stop.
    from.check_identity(graph)?;
    let targets: Vec<&PreparedLocation> = destinations.iter().map(Borrow::borrow).collect();
    for target in &targets {
        ensure!(
            target.role == target_role,
            "prepared target has the wrong endpoint role"
        );
        target.check_identity(graph)?;
    }
    let root = from;
    let from = from.coordinate;
    let mut results = vec![None; targets.len()];
    let mut aggregate = SearchStats::default();
    let mut touched = HashSet::new();
    let unfiltered = SearchOptions {
        max_duration: None,
        ..search_options
    };
    let limits: Vec<_> = targets
        .iter()
        .map(|point| planar_squared_distance(from, point.coordinate) / 9.0)
        .collect();
    // OSR returns a fixed 60-second proximity result (<8 metres), before
    // applying the graph-search cost bound. Only the query root needs a match;
    // native route() checks this shortcut before inspecting destination matches.
    if !root.candidates.is_empty() {
        for (result, point) in results.iter_mut().zip(&targets) {
            let distance = spherical_distance(from, point.coordinate);
            if distance < 8.0 {
                *result = Some(Route {
                    cost: 60,
                    duration: 60,
                    distance_mm: (distance * 1000.0).round() as u64,
                    arcs: Vec::new(),
                    source_seed_index: usize::MAX,
                    target_connector_index: usize::MAX,
                });
            }
        }
    }
    let mut prefix_seeds = Vec::new();
    let mut seen_components = HashSet::new();
    let mut should_continue = true;
    for (origin_index, origin) in root.candidates.iter().enumerate() {
        if results.iter().all(Option::is_some) {
            break;
        }
        let component = origin.component;
        let seen = component.is_some_and(|id| !seen_components.insert(id));
        if !should_continue && seen {
            continue;
        }
        prefix_seeds.extend_from_slice(&origin.seeds);
        let mut candidate_targets = Vec::new();
        let mut target_slots = vec![Vec::new(); targets.len()];
        for (target_index, target) in targets.iter().enumerate() {
            if results[target_index].is_some()
                || (origin_index > 5
                    && f64::from(origin.distance_to_way_m as f32).powi(2) > limits[target_index])
            {
                continue;
            }
            for (candidate_index, candidate) in target.candidates.iter().enumerate() {
                let destination_component = candidate.component;
                if matches!((component, destination_component), (Some(a), Some(b)) if a != b) {
                    continue;
                }
                if candidate_index > 5
                    && f64::from(candidate.distance_to_way_m as f32).powi(2) > limits[target_index]
                {
                    break;
                }
                target_slots[target_index].push(candidate_targets.len());
                candidate_targets.push(Target {
                    connectors: candidate.seeds.clone(),
                });
            }
        }
        let (mut candidate_routes, reached_limit) = search_coordinate_stage(
            graph,
            workspace,
            &prefix_seeds,
            &candidate_targets,
            unfiltered,
        )?;
        should_continue &= !reached_limit;
        accumulate_stats(&mut aggregate, &mut touched, workspace);
        for (target_index, slots) in target_slots.iter().enumerate() {
            for &slot in slots
                .iter()
                .take(if !should_continue && component.is_some() {
                    1
                } else {
                    usize::MAX
                })
            {
                if let Some(route) = candidate_routes[slot].take() {
                    // Native stops at the first reachable way even when that
                    // way's final endpoint connection exceeds the result bound.
                    if route.cost <= search_options.max_cost {
                        results[target_index] = Some(route);
                    }
                    break;
                }
            }
        }
    }
    aggregate.active_partitions = touched.len();
    aggregate.retained_label_bytes = workspace.retained_label_bytes();
    workspace.record_coordinate_stats(aggregate);
    for result in &mut results {
        if search_options
            .max_duration
            .is_some_and(|limit| result.as_ref().is_some_and(|route| route.duration > limit))
        {
            *result = None;
        }
    }
    Ok(results)
}

fn accumulate_stats(
    total: &mut SearchStats,
    touched: &mut HashSet<usize>,
    workspace: &SearchWorkspace,
) {
    let stage = workspace.stats();
    total.popped_labels += stage.popped_labels;
    total.settled_labels += stage.settled_labels;
    total.relaxed_arcs += stage.relaxed_arcs;
    total.improved_labels += stage.improved_labels;
    total.queue_peak = total.queue_peak.max(stage.queue_peak);
    total.active_label_bytes = total.active_label_bytes.max(stage.active_label_bytes);
    touched.extend(workspace.active_partition_ids());
}

fn spherical_distance(a: Coordinate, b: Coordinate) -> f64 {
    let h = ((b.lat - a.lat).to_radians() / 2.0).sin().powi(2)
        + a.lat.to_radians().cos()
            * b.lat.to_radians().cos()
            * ((b.lon - a.lon).to_radians() / 2.0).sin().powi(2);
    2.0 * 6_371_000.0 * h.clamp(0.0, 1.0).sqrt().asin()
}

fn planar_squared_distance(a: Coordinate, b: Coordinate) -> f64 {
    let lon_scale =
        2.0 * 6_371_000.0 * (a.lat.to_radians().cos() * 0.5_f64.to_radians().sin()).asin();
    let longitude = ((b.lon - a.lon + 180.0).rem_euclid(360.0) - 180.0) * lon_scale;
    let latitude = (b.lat - a.lat) * (6_371_000.0 * std::f64::consts::PI / 180.0);
    longitude * longitude + latitude * latitude
}

#[cfg(test)]
mod tests {
    use super::super::graph::{Arc, Endpoint, Metadata, Node, OwnedData, Segment};
    use super::*;

    #[test]
    fn prepared_endpoints_preserve_nearest_reachable_cost_bound_and_direction() {
        let graph = preferred_near_way();
        let a = Coordinate { lat: 0.0, lon: 0.0 };
        let b = Coordinate {
            lat: 0.0,
            lon: 0.01,
        };
        for (from, to, direction, source_role, target_role) in [
            (
                a,
                b,
                Direction::Forward,
                PreparedRole::Source,
                PreparedRole::Destination,
            ),
            (
                b,
                a,
                Direction::Backward,
                PreparedRole::Destination,
                PreparedRole::Source,
            ),
        ] {
            let root = prepare_coordinate_role(&graph, from, MatchOptions::default(), source_role)
                .unwrap();
            let target =
                prepare_coordinate_role(&graph, to, MatchOptions::default(), target_role).unwrap();
            for (max_cost, expected) in [
                (399, None),
                (499, None),
                (500, Some(500)),
                (u64::MAX, Some(500)),
            ] {
                for algorithm in [Algorithm::Dijkstra, Algorithm::AStar] {
                    let options = SearchOptions {
                        max_cost,
                        direction,
                        algorithm,
                        ..Default::default()
                    };
                    let mut workspace = SearchWorkspace::new();
                    let result = route_prepared_one_to_many(
                        &graph,
                        &mut workspace,
                        &root,
                        &[&target],
                        options,
                    )
                    .unwrap()
                    .pop()
                    .unwrap();
                    assert_eq!(result.as_ref().map(|route| route.cost), expected);
                    assert_eq!(
                        result,
                        route_coordinates(
                            &graph,
                            &mut workspace,
                            from,
                            to,
                            MatchOptions::default(),
                            options
                        )
                        .unwrap()
                    );
                }
            }
        }
    }

    #[test]
    fn prepared_endpoints_reject_stale_identity_wrong_roles_and_invalid_order() {
        let graph = street(false);
        let other = street(false);
        let point = Coordinate {
            lat: 52.0,
            lon: 13.002,
        };
        let root =
            prepare_coordinate_role(&graph, point, MatchOptions::default(), PreparedRole::Source)
                .unwrap();
        let target = prepare_coordinate_role(
            &graph,
            point,
            MatchOptions::default(),
            PreparedRole::Destination,
        )
        .unwrap();
        let mut workspace = SearchWorkspace::new();
        assert!(
            route_prepared_one_to_many(
                &other,
                &mut workspace,
                &root,
                &[&target],
                SearchOptions::default()
            )
            .is_err()
        );
        assert!(
            route_prepared_one_to_many(
                &graph,
                &mut workspace,
                &target,
                &[&root],
                SearchOptions::default()
            )
            .is_err()
        );
        let candidate = |distance_to_way_m| PreparedCandidate {
            way: 4,
            component: None,
            distance_to_way_m,
            seeds: vec![Seed::default()],
        };
        assert!(
            PreparedLocation::new(
                &graph,
                point,
                PreparedRole::Source,
                vec![candidate(2.0), candidate(1.0)]
            )
            .is_err()
        );
        assert!(
            PreparedLocation::new(
                &graph,
                point,
                PreparedRole::Source,
                vec![candidate(f64::NAN)]
            )
            .is_err()
        );
        let mut invalid = candidate(0.0);
        invalid.seeds[0].node = u32::MAX;
        assert!(PreparedLocation::new(&graph, point, PreparedRole::Source, vec![invalid]).is_err());
        assert!(
            root.heap_bytes()
                >= std::mem::size_of::<PreparedLocation>()
                    + root
                        .candidates
                        .iter()
                        .map(|candidate| candidate.seeds.len() * std::mem::size_of::<Seed>())
                        .sum::<usize>()
        );
    }

    #[test]
    fn prepared_proximity_shortcut_keeps_native_root_and_duration_rules() {
        let graph = street(false);
        let point = Coordinate {
            lat: 52.0,
            lon: 13.002,
        };
        let root =
            prepare_coordinate_role(&graph, point, MatchOptions::default(), PreparedRole::Source)
                .unwrap();
        let target =
            PreparedLocation::new(&graph, point, PreparedRole::Destination, vec![]).unwrap();
        let mut workspace = SearchWorkspace::new();
        let options = SearchOptions {
            max_cost: 0,
            ..Default::default()
        };
        assert_eq!(
            route_prepared_one_to_many(&graph, &mut workspace, &root, &[&target], options).unwrap()
                [0]
            .as_ref()
            .unwrap()
            .cost,
            60
        );
        assert!(
            route_prepared_one_to_many(
                &graph,
                &mut workspace,
                &root,
                &[&target],
                SearchOptions {
                    max_duration: Some(59),
                    ..options
                }
            )
            .unwrap()[0]
                .is_none()
        );
        let empty = PreparedLocation::new(&graph, point, PreparedRole::Source, vec![]).unwrap();
        assert!(
            route_prepared_one_to_many(&graph, &mut workspace, &empty, &[target], options).unwrap()
                [0]
            .is_none()
        );
    }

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
    fn one_way_endpoint_roles_do_not_invent_a_same_segment_native_shortcut() {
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
        let matched = match_coordinate(&graph, from, MatchOptions::default()).unwrap();
        assert_eq!(
            matched
                .source_seeds
                .iter()
                .map(|seed| seed.node)
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert_eq!(
            matched
                .target
                .connectors
                .iter()
                .map(|seed| seed.node)
                .collect::<Vec<_>>(),
            vec![0]
        );
        // Pinned OSR's cost-only coordinate API routes through attachments. On
        // this isolated one-way segment the legal origin and destination
        // attachments cannot connect; only its <8m proximity case bypasses them.
        for direction in [Direction::Forward, Direction::Backward] {
            for (from, to) in [(from, to), (to, from)] {
                assert!(
                    route_coordinates(
                        &graph,
                        &mut workspace,
                        from,
                        to,
                        MatchOptions::default(),
                        SearchOptions {
                            direction,
                            ..Default::default()
                        }
                    )
                    .unwrap()
                    .is_none()
                );
            }
        }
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

    /// The nearest way is a small disconnected loop, as in the Albertplatz
    /// regression. A connected street is only 22 m away and remains a valid
    /// native matching alternative. Its two halves cross a partition boundary.
    fn disconnected_nearest_way() -> Graph {
        let mut data = OwnedData::default();
        data.nodes = vec![
            Node {
                lon: 0.0,
                osr_node: 0,
                ..Default::default()
            },
            Node {
                lon: 0.01,
                osr_node: 1,
                ..Default::default()
            },
            Node {
                lon: 0.02,
                osr_node: 2,
                ..Default::default()
            },
            Node {
                lat: 0.0002,
                lon: 0.01,
                osr_node: 3,
                ..Default::default()
            },
        ];
        data.partitions = vec![0, 1, 2, 3, 4];
        for (way, source, target, points) in [
            (
                0,
                0,
                1,
                vec![
                    Point { lat: 0.0, lon: 0.0 },
                    Point {
                        lat: 0.0,
                        lon: 0.01,
                    },
                ],
            ),
            (
                1,
                1,
                2,
                vec![
                    Point {
                        lat: 0.0,
                        lon: 0.01,
                    },
                    Point {
                        lat: 0.0,
                        lon: 0.02,
                    },
                ],
            ),
            (
                2,
                3,
                3,
                vec![
                    Point {
                        lat: 0.0002,
                        lon: 0.01,
                    },
                    Point {
                        lat: 0.00021,
                        lon: 0.01001,
                    },
                    Point {
                        lat: 0.0002,
                        lon: 0.01,
                    },
                ],
            ),
        ] {
            let segment = data.segments.len() as u32;
            data.segments.push(Segment {
                first_point: data.points.len() as u32,
                point_count: points.len() as u32,
                way,
                from_osr_node: source,
                to_osr_node: target,
                flags: 7,
                cost_speed_mps: 1.0,
                duration_speed_mps: 1.0,
                ..Default::default()
            });
            data.points.extend(points);
            data.endpoints.extend([
                Endpoint {
                    segment,
                    node: source,
                    roles: 3,
                    side: 0,
                },
                Endpoint {
                    segment,
                    node: target,
                    roles: 3,
                    side: 1,
                },
            ]);
            if source != target {
                data.arcs.extend([
                    Arc {
                        source,
                        target,
                        cost: 1111,
                        duration: 1111,
                        distance_mm: 1_111_000,
                        segment_id: segment,
                        ..Default::default()
                    },
                    Arc {
                        source: target,
                        target: source,
                        cost: 1111,
                        duration: 1111,
                        distance_mm: 1_111_000,
                        segment_id: segment,
                        flags: 1,
                        ..Default::default()
                    },
                ]);
            }
        }
        Graph::from_data(data, Metadata::default()).unwrap()
    }

    #[test]
    fn nearby_connected_way_recovers_route_from_an_isolated_nearest_match() {
        let graph = disconnected_nearest_way();
        let from = Coordinate {
            lat: 0.0002,
            lon: 0.01,
        };
        let destinations = [
            Coordinate {
                lat: 0.0,
                lon: 0.001,
            },
            Coordinate {
                lat: 0.0,
                lon: 0.019,
            },
        ];
        let nearest = MatchOptions {
            max_candidates: 1,
            ..Default::default()
        };
        let mut workspace = SearchWorkspace::new();
        assert!(
            route_coordinates_one_to_many(
                &graph,
                &mut workspace,
                from,
                &destinations,
                nearest,
                SearchOptions::default()
            )
            .unwrap()
            .iter()
            .all(Option::is_none)
        );
        let matches = match_coordinate(&graph, from, MatchOptions::default()).unwrap();
        assert_eq!(matches.candidates.len(), 3);
        assert_eq!(matches.candidates[0].way, 2);
        let routes = route_coordinates_one_to_many(
            &graph,
            &mut workspace,
            from,
            &destinations,
            MatchOptions::default(),
            SearchOptions::default(),
        )
        .unwrap();
        assert!(routes.iter().all(Option::is_some));
        let stats = workspace.stats();
        assert_eq!(stats.active_partitions, 3);
        assert_eq!(
            stats.settled_labels, 3,
            "one isolated-stage pop plus both labels in the successful stage"
        );
        for (destination, expected) in destinations.into_iter().zip(routes) {
            let expected = expected.unwrap();
            for algorithm in [
                super::super::search::Algorithm::Dijkstra,
                super::super::search::Algorithm::AStar,
            ] {
                let forward = route_coordinates(
                    &graph,
                    &mut workspace,
                    from,
                    destination,
                    MatchOptions::default(),
                    SearchOptions {
                        algorithm,
                        ..Default::default()
                    },
                )
                .unwrap()
                .unwrap();
                let reverse = route_coordinates(
                    &graph,
                    &mut workspace,
                    destination,
                    from,
                    MatchOptions::default(),
                    SearchOptions {
                        algorithm,
                        direction: Direction::Backward,
                        ..Default::default()
                    },
                )
                .unwrap()
                .unwrap();
                assert_eq!(
                    (forward.cost, forward.duration),
                    (expected.cost, expected.duration)
                );
                assert_eq!(
                    (reverse.cost, reverse.duration),
                    (expected.cost, expected.duration)
                );
            }
        }
    }

    fn opposite_terminal_roles() -> Graph {
        let mut data = OwnedData::default();
        data.nodes = vec![
            Node {
                lon: 0.001,
                osr_node: 0,
                ..Default::default()
            },
            Node {
                lat: 0.003,
                lon: 0.0,
                osr_node: 1,
                ..Default::default()
            },
        ];
        data.partitions = vec![0, 1, 2];
        for (way, lat, from, to, node, roles, side) in [
            (0, 0.0, u32::MAX, 0, 0, 1, 1),
            (1, 0.003, 1, u32::MAX, 1, 2, 0),
        ] {
            data.segments.push(Segment {
                first_point: data.points.len() as u32,
                point_count: 2,
                way,
                from_osr_node: from,
                to_osr_node: to,
                flags: 5,
                cost_speed_mps: 1.0,
                duration_speed_mps: 1.0,
                ..Default::default()
            });
            data.points
                .extend([Point { lat, lon: 0.0 }, Point { lat, lon: 0.001 }]);
            data.endpoints.push(Endpoint {
                segment: way,
                node,
                roles,
                side,
            });
        }
        Graph::from_data(data, Metadata::default()).unwrap()
    }

    #[test]
    fn missing_endpoint_roles_retry_independently_and_strict_radius_is_opt_in() {
        let graph = opposite_terminal_roles();
        let point = Coordinate {
            lat: 0.0,
            lon: 0.0005,
        };
        let options = MatchOptions {
            max_candidates: 1,
            ..Default::default()
        };
        let matched = match_coordinate(&graph, point, options).unwrap();
        assert_eq!(matched.source_seeds.len(), 1);
        assert_eq!(matched.source_seeds[0].node, 0);
        assert_eq!(matched.target.connectors.len(), 1);
        assert_eq!(matched.target.connectors[0].node, 1);
        assert_eq!(
            matched
                .candidates
                .iter()
                .map(|s| (s.way, s.roles))
                .collect::<Vec<_>>(),
            vec![(0, 1), (1, 2)]
        );
        for radius_doublings in [0, 1] {
            let strict = match_coordinate(
                &graph,
                point,
                MatchOptions {
                    radius_doublings,
                    ..options
                },
            )
            .unwrap();
            assert_eq!(strict.source_seeds.len(), 1);
            assert!(strict.target.connectors.is_empty());
        }
        let far = Coordinate {
            lat: 0.03,
            lon: 0.0005,
        };
        assert!(
            match_coordinate(&graph, far, options)
                .unwrap()
                .candidates
                .is_empty()
        );
    }

    #[test]
    fn native_planar_endpoint_distance_and_exclusive_radius_are_preserved() {
        let graph = street(false);
        let point = Coordinate {
            lat: 52.0001,
            lon: 13.005,
        };
        let matched = match_coordinate(&graph, point, MatchOptions::default()).unwrap();
        let snap = &matched.candidates[0];
        let native_lat_scale = 6_371_000.0 * std::f64::consts::PI / 180.0;
        let native_lon_scale =
            2.0 * 6_371_000.0 * (point.lat.to_radians().cos() * 0.5_f64.to_radians().sin()).asin();
        let expected = 0.0001 * native_lat_scale + 0.005 * native_lon_scale;
        assert!((matched.source_seeds[0].distance_mm as f64 / 1000.0 - expected).abs() < 0.001);
        assert_eq!(matched.source_seeds[0].cost, expected.trunc() as u64);
        let strict = MatchOptions {
            max_distance_m: snap.distance_to_way_m,
            radius_doublings: 0,
            ..Default::default()
        };
        assert!(
            match_coordinate(&graph, point, strict)
                .unwrap()
                .candidates
                .is_empty()
        );
        assert_eq!(
            match_coordinate(
                &graph,
                point,
                MatchOptions {
                    max_distance_m: strict.max_distance_m + 1e-6,
                    ..strict
                }
            )
            .unwrap()
            .candidates
            .len(),
            1
        );
    }

    fn preferred_near_way() -> Graph {
        let mut data = OwnedData::default();
        data.nodes = vec![
            Node {
                lon: 0.0,
                osr_node: 0,
                ..Default::default()
            },
            Node {
                lon: 0.0001,
                osr_node: 1,
                ..Default::default()
            },
            Node {
                lat: 0.0002,
                lon: 0.0,
                osr_node: 2,
                ..Default::default()
            },
            Node {
                lat: 0.0002,
                lon: 0.0001,
                osr_node: 3,
                ..Default::default()
            },
            Node {
                lon: 0.01,
                osr_node: 4,
                ..Default::default()
            },
            Node {
                lon: 0.0101,
                osr_node: 5,
                ..Default::default()
            },
        ];
        data.partitions = (0..=6).collect();
        for (way, first) in [(0, 0), (1, 2), (2, 4)] {
            let a = data.nodes[first];
            let b = data.nodes[first + 1];
            data.segments.push(Segment {
                first_point: data.points.len() as u32,
                point_count: 2,
                way,
                from_osr_node: a.osr_node,
                to_osr_node: b.osr_node,
                flags: 7,
                cost_speed_mps: 1.0,
                duration_speed_mps: 1.0,
                ..Default::default()
            });
            data.points.extend([
                Point {
                    lat: a.lat,
                    lon: a.lon,
                },
                Point {
                    lat: b.lat,
                    lon: b.lon,
                },
            ]);
            data.endpoints.extend([
                Endpoint {
                    segment: way,
                    node: first as u32,
                    roles: 3,
                    side: 0,
                },
                Endpoint {
                    segment: way,
                    node: first as u32 + 1,
                    roles: 3,
                    side: 1,
                },
            ]);
        }
        for (source, cost) in [(0, 500), (1, 500), (2, 10), (3, 10)] {
            data.arcs.extend([
                Arc {
                    source,
                    target: 4,
                    cost,
                    duration: cost,
                    ..Default::default()
                },
                Arc {
                    source: 4,
                    target: source,
                    cost,
                    duration: cost,
                    ..Default::default()
                },
            ]);
        }
        let mut metadata = Metadata::default();
        metadata
            .extra
            .insert("native_way_components".into(), serde_json::json!(true));
        Graph::from_data(data, metadata).unwrap()
    }

    #[test]
    fn closest_reachable_way_wins_over_a_cheaper_more_distant_attachment() {
        let graph = preferred_near_way();
        let from = Coordinate { lat: 0.0, lon: 0.0 };
        let to = Coordinate {
            lat: 0.0,
            lon: 0.01,
        };
        let origins = match_coordinate(&graph, from, MatchOptions::default()).unwrap();
        let destination = match_coordinate(&graph, to, MatchOptions::default()).unwrap();
        let mut workspace = SearchWorkspace::new();
        let merged = super::super::search::search_one_to_many(
            &graph,
            &mut workspace,
            &origins.source_seeds,
            &[destination.target],
            SearchOptions::default(),
        )
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
        assert_eq!(
            merged.cost, 32,
            "the unchanged low-level API minimizes over all seeds"
        );
        for max_cost in [999, u64::MAX] {
            for algorithm in [Algorithm::Dijkstra, Algorithm::AStar] {
                for (origin, destination, direction) in [
                    (from, to, Direction::Forward),
                    (to, from, Direction::Backward),
                ] {
                    let route = route_coordinates(
                        &graph,
                        &mut workspace,
                        origin,
                        destination,
                        MatchOptions::default(),
                        SearchOptions {
                            algorithm,
                            direction,
                            max_cost,
                            ..Default::default()
                        },
                    )
                    .unwrap()
                    .unwrap();
                    assert_eq!((route.cost, route.duration), (500, 500));
                }
            }
        }
        // Native's bounded search reaches its frontier on the near route.
        // It must not retry another source/destination way in that component
        // merely to replace it with the 32-cost farther attachment.
        for (origin, destination, direction) in [
            (from, to, Direction::Forward),
            (to, from, Direction::Backward),
        ] {
            assert!(
                route_coordinates(
                    &graph,
                    &mut workspace,
                    origin,
                    destination,
                    MatchOptions::default(),
                    SearchOptions {
                        direction,
                        max_cost: 399,
                        ..Default::default()
                    }
                )
                .unwrap()
                .is_none()
            );
        }
        let routes = route_coordinates_one_to_many(
            &graph,
            &mut workspace,
            from,
            &[to, to],
            MatchOptions::default(),
            SearchOptions::default(),
        )
        .unwrap();
        assert!(routes.into_iter().all(|route| route.unwrap().cost == 500));
    }

    #[test]
    fn connector_cost_uses_native_float_rounding_before_integer_metres() {
        let graph = opposite_terminal_roles();
        let latitude_scale = 6_371_000.0 * std::f64::consts::PI / 180.0;
        let point = Coordinate {
            lat: -170.999_998 / latitude_scale,
            lon: 0.001,
        };
        let matched = match_coordinate(
            &graph,
            point,
            MatchOptions {
                max_distance_m: 200.0,
                radius_doublings: 0,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(matched.source_seeds.len(), 1);
        assert_eq!(
            (
                matched.source_seeds[0].cost,
                matched.source_seeds[0].duration,
                matched.source_seeds[0].distance_mm
            ),
            (171, 171, 171_000)
        );
    }

    #[test]
    fn native_proximity_shortcut_requires_only_a_matched_query_root() {
        let graph = opposite_terminal_roles();
        let from = Coordinate {
            lat: 0.0,
            lon: 0.0005,
        };
        let to = Coordinate {
            lat: 0.0,
            lon: 0.0005001,
        };
        let matching = MatchOptions {
            radius_doublings: 0,
            ..Default::default()
        };
        assert!(
            match_coordinate(&graph, to, matching)
                .unwrap()
                .target
                .connectors
                .is_empty()
        );
        let mut workspace = SearchWorkspace::new();
        let route = route_coordinates(
            &graph,
            &mut workspace,
            from,
            to,
            matching,
            SearchOptions {
                max_cost: 0,
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!((route.cost, route.duration), (60, 60));
        assert!(route.arcs.is_empty());
        assert!(
            route_coordinates(
                &graph,
                &mut workspace,
                from,
                to,
                matching,
                SearchOptions {
                    direction: Direction::Backward,
                    ..Default::default()
                }
            )
            .unwrap()
            .is_none(),
            "the backward query root has no destination-role match"
        );
    }
}
