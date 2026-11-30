//! Shortest paths on Aster's immutable, partition-ordered graph.
//!
//! The distance labels are indexed arrays allocated lazily for touched
//! partitions. A query epoch makes clearing independent of the graph size.
//! Costs are the primary objective; duration breaks equal-cost ties. A duration
//! limit filters the resulting optimum. This is deliberately not a constrained
//! multi-label search for a more expensive route under a duration limit.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::mem::size_of;

use anyhow::{Result, ensure};

use super::graph::Graph;

/// Traversal direction. Backward queries use the original arc's cost and
/// duration, not the cost of traversing its geometry in the opposite direction.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Direction {
    #[default]
    Forward,
    Backward,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Algorithm {
    #[default]
    Dijkstra,
    /// An admissible geographic lower bound for a single target. Graphs with
    /// a zero cost-per-meter bound use Dijkstra's ordering instead.
    AStar,
}

/// A connection between an endpoint and a graph state. For a search root the
/// values describe endpoint -> state; for a goal they describe state -> endpoint.
/// The caller must reverse these roles for a backward search.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Seed {
    pub node: u32,
    pub cost: u64,
    pub duration: u64,
    pub distance_mm: u64,
}

/// All legal endpoint connections for one requested destination. An empty set
/// yields `None` and does not prevent early termination of the other targets.
#[derive(Clone, Debug, Default)]
pub struct Target {
    pub connectors: Vec<Seed>,
}

#[derive(Clone, Copy, Debug)]
pub struct SearchOptions {
    pub direction: Direction,
    /// A* accepts at most one target, which can have several connectors.
    pub algorithm: Algorithm,
    /// Inclusive bound on complete graph-route cost, including both endpoint
    /// legs. Coordinate routing preserves OSR's separate <8 m proximity result
    /// (cost/duration 60), which bypasses this bound.
    pub max_cost: u64,
    /// Inclusive filter on the duration of the minimum `(cost, duration)` path.
    pub max_duration: Option<u64>,
    pub keep_predecessors: bool,
}

impl Default for SearchOptions {
    fn default() -> Self {
        Self {
            direction: Direction::Forward,
            algorithm: Algorithm::Dijkstra,
            max_cost: u64::MAX,
            max_duration: None,
            keep_predecessors: false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Route {
    pub cost: u64,
    pub duration: u64,
    pub distance_mm: u64,
    /// Original directed arc IDs in travel order, including for backward
    /// searches. Empty when predecessors were not requested or no arc is used.
    pub arcs: Vec<u32>,
    /// Index into the seeds passed to the search (the destination-side seeds
    /// in a backward search).
    pub source_seed_index: usize,
    pub target_connector_index: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SearchStats {
    pub popped_labels: u64,
    /// Non-stale pops; an admissible but inconsistent heuristic may reopen one.
    pub settled_labels: u64,
    pub relaxed_arcs: u64,
    pub improved_labels: u64,
    pub queue_peak: usize,
    /// Unique touched partitions across all stages of a coordinate query.
    pub active_partitions: usize,
    /// Peak active label-array bytes of a stage, before cache trimming.
    pub active_label_bytes: usize,
    pub retained_label_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Label {
    pub(crate) epoch: u64,
    pub(crate) cost: u64,
    pub(crate) duration: u64,
    pub(crate) distance_mm: u64,
    pub(crate) source_seed_index: usize,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Predecessor {
    pub(crate) node: u32,
    pub(crate) arc: u32,
}

impl Default for Predecessor {
    fn default() -> Self {
        Self {
            node: u32::MAX,
            arc: u32::MAX,
        }
    }
}

struct PartitionLabels {
    start: usize,
    labels: Vec<Label>,
    predecessors: Option<Vec<Predecessor>>,
    last_used: u64,
}

impl PartitionLabels {
    fn bytes(&self) -> usize {
        self.labels.capacity() * size_of::<Label>()
            + self
                .predecessors
                .as_ref()
                .map_or(0, |p| p.capacity() * size_of::<Predecessor>())
    }
}

type QueueEntry = Reverse<(u64, u64, u64, u32)>;

/// Reusable, single-query-at-a-time mutable state. Share the `Graph` between
/// threads and give every concurrent query its own workspace.
///
/// Labels exist only for touched partitions. The cache budget limits retained
/// labels *between* queries; a large active search may exceed it. Returned
/// routes own their arc IDs, so trimming does not invalidate results.
pub struct SearchWorkspace {
    graph_identity: Option<u64>,
    /// The native bike comparator keeps two incoming-direction labels even
    /// though both expand the same physical arcs. Only bounded coordinate
    /// compatibility stages need those lanes for native frontier detection.
    lanes: u32,
    epoch: u64,
    partitions: Vec<Option<PartitionLabels>>,
    cached: Vec<usize>,
    active: Vec<usize>,
    queue: BinaryHeap<QueueEntry>,
    cache_limit_bytes: usize,
    stats: SearchStats,
    cost_limit_reached: bool,
}

impl Default for SearchWorkspace {
    fn default() -> Self {
        Self::new()
    }
}

impl SearchWorkspace {
    pub fn new() -> Self {
        Self::with_cache_limit(64 * 1024 * 1024)
    }

    pub fn with_cache_limit(bytes: usize) -> Self {
        Self {
            graph_identity: None,
            lanes: 1,
            epoch: 0,
            partitions: Vec::new(),
            cached: Vec::new(),
            active: Vec::new(),
            queue: BinaryHeap::new(),
            cache_limit_bytes: bytes,
            stats: SearchStats::default(),
            cost_limit_reached: false,
        }
    }

    pub fn stats(&self) -> SearchStats {
        self.stats
    }

    pub(crate) fn active_partition_ids(&self) -> &[usize] {
        &self.active
    }

    pub(crate) fn record_coordinate_stats(&mut self, stats: SearchStats) {
        self.stats = stats;
    }

    pub fn retained_label_bytes(&self) -> usize {
        self.cached
            .iter()
            .filter_map(|&id| self.partitions[id].as_ref())
            .map(PartitionLabels::bytes)
            .sum()
    }

    /// Release graph-specific labels and the queue's reserved storage.
    pub fn clear(&mut self) {
        self.graph_identity = None;
        self.lanes = 1;
        self.epoch = 0;
        self.partitions.clear();
        self.cached.clear();
        self.active.clear();
        self.queue = BinaryHeap::new();
        self.stats = SearchStats::default();
        self.cost_limit_reached = false;
    }

    pub(crate) fn begin(&mut self, graph: &Graph) {
        self.begin_with_lanes(graph, 1);
    }

    fn begin_with_lanes(&mut self, graph: &Graph, lanes: u32) {
        if self.graph_identity != Some(graph.identity())
            || self.epoch == u64::MAX
            || self.lanes != lanes
        {
            self.clear();
            self.lanes = lanes;
            self.graph_identity = Some(graph.identity());
            self.partitions = std::iter::repeat_with(|| None)
                .take(graph.partition_count())
                .collect();
        }
        self.epoch += 1;
        self.active.clear();
        self.queue.clear();
        self.stats = SearchStats::default();
        self.cost_limit_reached = false;
    }

    pub(crate) fn finish(&mut self) {
        self.stats.active_partitions = self.active.len();
        self.stats.active_label_bytes = self
            .active
            .iter()
            .filter_map(|&id| self.partitions[id].as_ref())
            .map(PartitionLabels::bytes)
            .sum();

        // The search is complete and all paths have been reconstructed. Prefer
        // evicting old partitions so nearby subsequent queries retain locality.
        let mut retained = self.retained_label_bytes();
        if retained > self.cache_limit_bytes {
            self.cached.sort_unstable_by_key(|&id| {
                self.partitions[id].as_ref().map_or(0, |p| p.last_used)
            });
            let mut evicted = 0;
            while retained > self.cache_limit_bytes && evicted < self.cached.len() {
                let id = self.cached[evicted];
                if let Some(p) = self.partitions[id].take() {
                    retained -= p.bytes();
                }
                evicted += 1;
            }
            self.cached.drain(..evicted);
        }
        self.stats.retained_label_bytes = retained;
        // One exceptional country-wide query should not leave its priority
        // queue permanently resident in a worker that normally routes locally.
        if self.queue.capacity() * size_of::<QueueEntry>() > self.cache_limit_bytes {
            self.queue = BinaryHeap::new();
        } else {
            self.queue.clear();
        }
    }

    pub(crate) fn label(&self, graph: &Graph, node: u32) -> Option<Label> {
        let part = self.partitions[graph.partition_id(node / self.lanes)].as_ref()?;
        let label = part.labels[node as usize - part.start];
        (label.epoch == self.epoch).then_some(label)
    }

    pub(crate) fn update(
        &mut self,
        graph: &Graph,
        node: u32,
        value: Label,
        predecessor: Predecessor,
        keep_predecessors: bool,
    ) -> bool {
        let id = graph.partition_id(node / self.lanes);
        if self.partitions[id].is_none() {
            let range = graph.partition_range(id);
            self.partitions[id] = Some(PartitionLabels {
                start: range.start * self.lanes as usize,
                labels: vec![Label::default(); range.len() * self.lanes as usize],
                predecessors: None,
                last_used: 0,
            });
            self.cached.push(id);
        }
        let part = self.partitions[id].as_mut().expect("allocated partition");
        if part.last_used != self.epoch {
            part.last_used = self.epoch;
            self.active.push(id);
            if keep_predecessors {
                if part.predecessors.is_none() {
                    part.predecessors = Some(vec![Predecessor::default(); part.labels.len()]);
                }
            } else {
                part.predecessors = None;
            }
        }
        let index = node as usize - part.start;
        let old = &mut part.labels[index];
        if old.epoch == self.epoch && (old.cost, old.duration) <= (value.cost, value.duration) {
            return false;
        }
        *old = value;
        if let Some(preds) = &mut part.predecessors {
            preds[index] = predecessor;
        }
        self.stats.improved_labels += 1;
        true
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }

    pub(crate) fn predecessor(&self, graph: &Graph, node: u32) -> Result<Predecessor> {
        let part = self.partitions[graph.partition_id(node / self.lanes)]
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing path predecessor partition"))?;
        let index = node as usize - part.start;
        ensure!(
            part.labels[index].epoch == self.epoch,
            "stale path predecessor"
        );
        let predecessors = part
            .predecessors
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("path predecessors were not requested"))?;
        Ok(predecessors[index])
    }

    fn push(&mut self, node: u32, value: Label, heuristic: u64) {
        self.queue.push(Reverse((
            value.cost.saturating_add(heuristic),
            value.cost,
            value.duration,
            node,
        )));
        self.stats.queue_peak = self.stats.queue_peak.max(self.queue.len());
    }

    fn reconstruct(&self, graph: &Graph, mut node: u32, dir: Direction) -> Result<Vec<u32>> {
        let mut arcs = Vec::new();
        loop {
            ensure!(
                arcs.len() <= graph.node_count() * self.lanes as usize,
                "cycle in shortest path predecessors"
            );
            let part = self.partitions[graph.partition_id(node / self.lanes)]
                .as_ref()
                .expect("target belongs to active partition");
            let i = node as usize - part.start;
            ensure!(part.labels[i].epoch == self.epoch, "stale path predecessor");
            let pred = part.predecessors.as_ref().expect("predecessors requested")[i];
            if pred.arc == u32::MAX {
                break;
            }
            arcs.push(pred.arc);
            node = pred.node;
        }
        if dir == Direction::Forward {
            arcs.reverse();
        }
        Ok(arcs)
    }
}

#[derive(Clone, Copy)]
struct GoalConnection {
    node: u32,
    target: usize,
    connector: usize,
}

#[derive(Clone, Copy)]
struct CompleteRoute {
    cost: u64,
    duration: u64,
    distance_mm: u64,
    node: u32,
    source_seed_index: usize,
    target_connector_index: usize,
}

pub(crate) fn chord_meters(a_lat: f64, a_lon: f64, b_lat: f64, b_lon: f64) -> f64 {
    let a_lat = a_lat.to_radians();
    let b_lat = b_lat.to_radians();
    let dlat = (b_lat - a_lat) / 2.0;
    let dlon = (b_lon - a_lon).to_radians() / 2.0;
    let h = dlat.sin().powi(2) + a_lat.cos() * b_lat.cos() * dlon.sin().powi(2);
    // This must use the same distance metric and radius as Graph's stored
    // cost-per-meter lower bound. Chord distance obeys the triangle inequality
    // even across the antimeridian, so the bound also holds along any path.
    12_742_017.6 * h.clamp(0.0, 1.0).sqrt()
}

fn heuristic(graph: &Graph, node: u32, target: Option<&Target>) -> u64 {
    let Some(target) = target else {
        return 0;
    };
    let scale = graph.heuristic_cost_per_meter();
    let from = graph.node(node as usize);
    target
        .connectors
        .iter()
        .map(|c| {
            let to = graph.node(c.node as usize);
            let geo = if scale.is_finite() && scale > 0.0 {
                // Graph supplies a lower bound valid for every original arc.
                // The extra margin avoids rounding upwards at integral costs.
                (chord_meters(from.lat, from.lon, to.lat, to.lon) * scale * (1.0 - 1e-12)).floor()
                    as u64
            } else {
                0
            };
            geo.saturating_sub(1).saturating_add(c.cost)
        })
        .min()
        .unwrap_or(0)
}

/// Route from any supplied seed to each requested target. Multiple seeds must
/// represent alternatives for the same endpoint; a cheaper seed is allowed to
/// dominate a more expensive one at the same graph state.
///
/// Returns results in target order. Limits include endpoint connections.
/// Arithmetic overflow means a path is unrepresentable and it is skipped.
///
/// # Example
///
/// Node IDs identify routing states in this exact graph, rather than OSM IDs.
/// Coordinate matching supplies equivalent seed/target connectors with the
/// partial endpoint costs already included.
///
/// ```
/// use aster::{SearchOptions, SearchWorkspace, Seed, Target, search_one_to_many};
/// # fn example(graph: &aster::Graph) -> anyhow::Result<()> {
/// let mut workspace = SearchWorkspace::new();
/// let seeds = [Seed { node: 0, ..Seed::default() }];
/// let targets: Vec<_> = [1, 2].into_iter().map(|node| Target {
///     connectors: vec![Seed { node, ..Seed::default() }],
/// }).collect();
/// let routes = search_one_to_many(
///     graph, &mut workspace, &seeds, &targets, SearchOptions::default(),
/// )?;
/// assert_eq!(routes.len(), targets.len());
/// // Reuse this workspace for subsequent queries on the same worker.
/// # Ok(())
/// # }
/// ```
pub fn search_one_to_many(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    seeds: &[Seed],
    targets: &[Target],
    options: SearchOptions,
) -> Result<Vec<Option<Route>>> {
    ensure!(
        options.algorithm != Algorithm::AStar || targets.len() <= 1,
        "A* accepts one target; use Dijkstra for one-to-many queries"
    );
    for c in seeds
        .iter()
        .chain(targets.iter().flat_map(|t| &t.connectors))
    {
        ensure!(
            (c.node as usize) < graph.node_count(),
            "endpoint node out of range"
        );
    }
    workspace.begin(graph);
    let result = run_search(graph, workspace, seeds, targets, options, false);
    workspace.finish();
    result
}

/// Native coordinate matching tries candidate ways in priority order. Its
/// bounded stages search through max(900, native exclusive cost limit), then
/// select the first reachable destination way even when its final connector
/// exceeds the requested bound. Keep these compatibility rules out of the
/// public fixed-seed shortest-path API.
pub(crate) fn search_coordinate_stage(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    seeds: &[Seed],
    targets: &[Target],
    options: SearchOptions,
) -> Result<(Vec<Option<Route>>, bool)> {
    for connector in seeds
        .iter()
        .chain(targets.iter().flat_map(|t| &t.connectors))
    {
        ensure!(
            (connector.node as usize) < graph.node_count(),
            "endpoint node out of range"
        );
    }
    let native_bike_lanes = options.max_cost != u64::MAX
        && graph.metadata().profile == "bike"
        && graph
            .metadata()
            .extra
            .get("canonical_bike_states")
            .and_then(serde_json::Value::as_bool)
            == Some(true);
    let lanes = if native_bike_lanes { 2 } else { 1 };
    ensure!(
        graph.node_count() <= u32::MAX as usize / lanes as usize,
        "coordinate direction labels exceed the node index representation"
    );
    workspace.begin_with_lanes(graph, lanes);
    let result = run_search(graph, workspace, seeds, targets, options, true);
    workspace.finish();
    result.map(|routes| (routes, workspace.cost_limit_reached))
}

#[cfg(test)]
#[path = "direction_tests.rs"]
mod direction_tests;

/// Route to a single target, optionally using A*. A* scales chord distance by
/// a bound validated against every directed edge; zero-cost moving edges can
/// make the bound zero. The algorithm remains exact in that case.
///
/// # Example
///
/// ```
/// use aster::{Algorithm, SearchOptions, SearchWorkspace, Seed, Target,
///             search_point_to_point};
/// # fn example(graph: &aster::Graph) -> anyhow::Result<()> {
/// let mut workspace = SearchWorkspace::new();
/// let origin = [Seed { node: 0, ..Seed::default() }];
/// let destination = Target {
///     connectors: vec![Seed { node: 1, ..Seed::default() }],
/// };
/// let route = search_point_to_point(graph, &mut workspace, &origin, &destination,
///     SearchOptions {
///         algorithm: Algorithm::AStar,
///         keep_predecessors: true,
///         ..SearchOptions::default()
///     },
/// )?;
/// if let Some(route) = route {
///     // Original directed arc IDs, ordered from origin to destination.
///     for arc in route.arcs {
///         let edge = graph.arc(arc as usize);
///         println!("{} -> {}", edge.source, edge.target);
///     }
/// }
/// # Ok(())
/// # }
/// ```
pub fn search_point_to_point(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    seeds: &[Seed],
    target: &Target,
    options: SearchOptions,
) -> Result<Option<Route>> {
    Ok(search_one_to_many(
        graph,
        workspace,
        seeds,
        std::slice::from_ref(target),
        options,
    )?
    .pop()
    .flatten())
}

fn run_search(
    graph: &Graph,
    workspace: &mut SearchWorkspace,
    seeds: &[Seed],
    targets: &[Target],
    options: SearchOptions,
    coordinate_stage: bool,
) -> Result<Vec<Option<Route>>> {
    let lanes = workspace.lanes;
    let traversal_limit = if coordinate_stage {
        options.max_cost.max(899)
    } else {
        options.max_cost
    };
    let final_limit = if coordinate_stage {
        u64::MAX
    } else {
        options.max_cost
    };
    // Native's retry policy depends on whether the bounded search reached its
    // frontier. A* cannot prune that diagnostic scan. Unbounded coordinate
    // queries can still use the heuristic and terminate once candidates settle.
    let exhaustive = coordinate_stage && options.max_cost != u64::MAX;
    let mut best: Vec<Option<CompleteRoute>> = vec![None; targets.len()];
    let needed = targets.iter().filter(|t| !t.connectors.is_empty()).count();
    if (needed == 0 && !exhaustive) || seeds.is_empty() {
        return Ok(vec![None; targets.len()]);
    }
    let combined_target = (coordinate_stage && targets.len() > 1).then(|| Target {
        connectors: targets
            .iter()
            .flat_map(|target| target.connectors.iter().copied())
            .collect(),
    });
    let heuristic_target = (options.algorithm == Algorithm::AStar && !exhaustive)
        .then(|| combined_target.as_ref().or_else(|| targets.first()))
        .flatten();
    let mut goals: Vec<_> = targets
        .iter()
        .enumerate()
        .flat_map(|(target, t)| {
            t.connectors
                .iter()
                .enumerate()
                .flat_map(move |(connector, c)| {
                    (0..lanes).map(move |lane| GoalConnection {
                        node: c.node * lanes + lane,
                        target,
                        connector,
                    })
                })
        })
        .collect();
    goals.sort_unstable_by_key(|g| (g.node, g.target, g.connector));

    for (source_seed_index, seed) in seeds.iter().enumerate() {
        if seed.cost > options.max_cost {
            continue;
        }
        let value = Label {
            epoch: workspace.epoch,
            cost: seed.cost,
            duration: seed.duration,
            distance_mm: seed.distance_mm,
            source_seed_index,
        };
        for lane in 0..lanes {
            let node = seed.node * lanes + lane;
            if workspace.update(
                graph,
                node,
                value,
                Predecessor::default(),
                options.keep_predecessors,
            ) {
                workspace.push(node, value, heuristic(graph, seed.node, heuristic_target));
            }
        }
    }

    let mut found = 0;
    let mut horizon = traversal_limit;
    while let Some(Reverse((priority, cost, duration, node))) = workspace.queue.pop() {
        workspace.stats.popped_labels += 1;
        if priority > horizon {
            break;
        }
        let Some(current) = workspace.label(graph, node) else {
            continue;
        };
        if (current.cost, current.duration) != (cost, duration) {
            continue;
        }
        workspace.stats.settled_labels += 1;
        let physical_node = node / lanes;

        let first = goals.partition_point(|g| g.node < node);
        for goal in goals[first..].iter().take_while(|g| g.node == node) {
            let connector = targets[goal.target].connectors[goal.connector];
            let Some(total_cost) = current.cost.checked_add(connector.cost) else {
                continue;
            };
            if total_cost > final_limit {
                continue;
            }
            let Some(total_duration) = current.duration.checked_add(connector.duration) else {
                continue;
            };
            let Some(total_distance) = current.distance_mm.checked_add(connector.distance_mm)
            else {
                continue;
            };
            if best[goal.target]
                .is_none_or(|old| (total_cost, total_duration) < (old.cost, old.duration))
            {
                if best[goal.target].is_none() {
                    found += 1;
                }
                best[goal.target] = Some(CompleteRoute {
                    cost: total_cost,
                    duration: total_duration,
                    distance_mm: total_distance,
                    node,
                    source_seed_index: current.source_seed_index,
                    target_connector_index: goal.connector,
                });
                if found == needed && !exhaustive {
                    horizon = traversal_limit
                        .min(best.iter().flatten().map(|b| b.cost).max().unwrap_or(0));
                }
            }
        }

        let range = match options.direction {
            Direction::Forward => graph.outgoing(physical_node),
            Direction::Backward => graph.incoming(physical_node),
        };
        for index in range {
            let arc_id = match options.direction {
                Direction::Forward => index as u32,
                Direction::Backward => graph.incoming_arc(index),
            };
            let arc = graph.arc(arc_id as usize);
            workspace.stats.relaxed_arcs += 1;
            let physical_neighbor = match options.direction {
                Direction::Forward => arc.target,
                Direction::Backward => arc.source,
            };
            // Native bike::adjacent labels the arrival using the way's travel
            // direction. For backward expansion, flip<SearchDir> changes the
            // reversed traversal back to this original forward arc direction.
            let neighbor = physical_neighbor * lanes + if lanes == 2 { arc.flags & 1 } else { 0 };
            let Some(next_cost) = current.cost.checked_add(u64::from(arc.cost)) else {
                continue;
            };
            if next_cost > traversal_limit {
                workspace.cost_limit_reached = true;
                continue;
            }
            if next_cost > horizon {
                continue;
            }
            let Some(next_duration) = current.duration.checked_add(u64::from(arc.duration)) else {
                continue;
            };
            let Some(next_distance) = current.distance_mm.checked_add(u64::from(arc.distance_mm))
            else {
                continue;
            };
            let next = Label {
                epoch: workspace.epoch,
                cost: next_cost,
                duration: next_duration,
                distance_mm: next_distance,
                source_seed_index: current.source_seed_index,
            };
            if workspace.update(
                graph,
                neighbor,
                next,
                Predecessor { node, arc: arc_id },
                options.keep_predecessors,
            ) {
                workspace.push(
                    neighbor,
                    next,
                    heuristic(graph, physical_neighbor, heuristic_target),
                );
            }
        }
    }

    best.into_iter()
        .map(|best| {
            let Some(best) = best else {
                return Ok(None);
            };
            if options
                .max_duration
                .is_some_and(|limit| best.duration > limit)
            {
                return Ok(None);
            }
            Ok(Some(Route {
                cost: best.cost,
                duration: best.duration,
                distance_mm: best.distance_mm,
                arcs: if options.keep_predecessors {
                    workspace.reconstruct(graph, best.node, options.direction)?
                } else {
                    Vec::new()
                },
                source_seed_index: best.source_seed_index,
                target_connector_index: best.target_connector_index,
            }))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::super::graph::{Arc, Node};
    use super::*;

    fn graph(n: usize, edges: &[(u32, u32, u32, u32)], cuts: &[u32]) -> Graph {
        let nodes = (0..n)
            .map(|i| Node {
                lat: 52.0,
                lon: 13.0 + i as f64 * 0.001,
                ..Node::default()
            })
            .collect();
        let arcs = edges
            .iter()
            .map(|&(source, target, cost, duration)| Arc {
                source,
                target,
                cost,
                duration,
                distance_mm: 1000,
                ..Arc::default()
            })
            .collect();
        Graph::from_parts(nodes, arcs, cuts.to_vec()).unwrap()
    }

    fn seed(node: u32) -> Seed {
        Seed {
            node,
            ..Seed::default()
        }
    }

    fn target(node: u32) -> Target {
        Target {
            connectors: vec![seed(node)],
        }
    }

    fn detailed() -> SearchOptions {
        SearchOptions {
            keep_predecessors: true,
            ..SearchOptions::default()
        }
    }

    #[test]
    fn one_to_many_crosses_partitions_and_keeps_target_order() {
        let g = graph(
            6,
            &[(0, 1, 4, 4), (1, 2, 3, 3), (2, 3, 5, 5), (3, 4, 2, 2)],
            &[0, 2, 4, 6],
        );
        let mut w = SearchWorkspace::new();
        let r = search_one_to_many(
            &g,
            &mut w,
            &[seed(0)],
            &[target(4), target(2), target(5)],
            detailed(),
        )
        .unwrap();
        assert_eq!(r[0].as_ref().unwrap().cost, 14);
        assert_eq!(r[0].as_ref().unwrap().arcs, vec![0, 1, 2, 3]);
        assert_eq!(r[1].as_ref().unwrap().cost, 7);
        assert!(r[2].is_none());
        assert_eq!(w.stats().active_partitions, 3);
    }

    #[test]
    fn reverse_search_uses_original_direction_weights_and_travel_order() {
        let g = graph(
            3,
            &[(0, 1, 3, 4), (1, 2, 5, 6), (2, 1, 100, 100)],
            &[0, 1, 3],
        );
        let mut w = SearchWorkspace::new();
        let reverse = SearchOptions {
            direction: Direction::Backward,
            ..detailed()
        };
        let r = search_point_to_point(&g, &mut w, &[seed(2)], &target(0), reverse)
            .unwrap()
            .unwrap();
        assert_eq!((r.cost, r.duration), (8, 10));
        assert_eq!(r.arcs, vec![0, 1]);
        assert!(
            search_point_to_point(&g, &mut w, &[seed(2)], &target(0), detailed())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn connections_are_counted_and_first_goal_connection_is_not_final() {
        let g = graph(3, &[(0, 1, 2, 2), (0, 2, 5, 5)], &[0, 2, 3]);
        let mut w = SearchWorkspace::new();
        let t = Target {
            connectors: vec![
                Seed {
                    cost: 100,
                    duration: 100,
                    ..seed(1)
                },
                Seed {
                    cost: 3,
                    duration: 4,
                    distance_mm: 300,
                    ..seed(2)
                },
            ],
        };
        let s = Seed {
            cost: 1,
            duration: 2,
            distance_mm: 200,
            ..seed(0)
        };
        for algorithm in [Algorithm::Dijkstra, Algorithm::AStar] {
            let r = search_point_to_point(
                &g,
                &mut w,
                &[s],
                &t,
                SearchOptions {
                    algorithm,
                    ..detailed()
                },
            )
            .unwrap()
            .unwrap();
            assert_eq!((r.cost, r.duration, r.distance_mm), (9, 11, 1500));
            assert_eq!(r.target_connector_index, 1);
            assert_eq!(r.arcs, vec![1]);
        }
    }

    #[test]
    fn zero_cost_equal_cost_routes_choose_the_shorter_duration() {
        let g = graph(
            4,
            &[
                (0, 1, 1, 100),
                (0, 2, 1, 1),
                (1, 3, 0, 0),
                (2, 3, 0, 0),
                (3, 2, 0, 0),
            ],
            &[0, 2, 4],
        );
        let mut w = SearchWorkspace::new();
        let r = search_point_to_point(&g, &mut w, &[seed(0)], &target(3), detailed())
            .unwrap()
            .unwrap();
        assert_eq!((r.cost, r.duration), (1, 1));
        assert_eq!(r.arcs, vec![1, 3]);
    }

    #[test]
    fn workspace_reuse_never_keeps_labels_from_previous_query_or_graph() {
        let g = graph(3, &[(0, 1, 1, 1), (1, 2, 1, 1)], &[0, 1, 3]);
        let mut w = SearchWorkspace::new();
        assert!(
            search_point_to_point(&g, &mut w, &[seed(0)], &target(2), detailed())
                .unwrap()
                .is_some()
        );
        assert!(
            search_point_to_point(&g, &mut w, &[seed(2)], &target(0), detailed())
                .unwrap()
                .is_none()
        );
        let other = graph(3, &[(0, 2, 40, 50)], &[0, 2, 3]);
        let r = search_point_to_point(&other, &mut w, &[seed(0)], &target(2), detailed())
            .unwrap()
            .unwrap();
        assert_eq!((r.cost, r.duration), (40, 50));
    }

    #[test]
    fn astar_equals_dijkstra_forward_backward_and_with_endpoint_offsets() {
        let g = graph(
            5,
            &[
                (0, 1, 4, 5),
                (1, 2, 6, 7),
                (0, 3, 8, 9),
                (3, 4, 3, 3),
                (4, 2, 2, 3),
                (2, 0, 30, 40),
            ],
            &[0, 2, 4, 5],
        );
        let mut w = SearchWorkspace::new();
        for dir in [Direction::Forward, Direction::Backward] {
            for from in 0..5 {
                for to in 0..5 {
                    let seeds = [Seed {
                        cost: 3,
                        duration: 4,
                        ..seed(from)
                    }];
                    let t = Target {
                        connectors: vec![Seed {
                            cost: 7,
                            duration: 8,
                            ..seed(to)
                        }],
                    };
                    let opts = SearchOptions {
                        direction: dir,
                        ..detailed()
                    };
                    let d = search_point_to_point(&g, &mut w, &seeds, &t, opts).unwrap();
                    let a = search_point_to_point(
                        &g,
                        &mut w,
                        &seeds,
                        &t,
                        SearchOptions {
                            algorithm: Algorithm::AStar,
                            ..opts
                        },
                    )
                    .unwrap();
                    assert_eq!(a, d, "{dir:?} {from} -> {to}");
                }
            }
        }
    }

    #[test]
    fn astar_uses_the_graph_chord_metric_for_long_edges() {
        let g = Graph::from_parts(
            vec![
                Node {
                    lat: 0.0,
                    lon: 0.0,
                    ..Node::default()
                },
                Node {
                    lat: 0.0,
                    lon: 180.0,
                    ..Node::default()
                },
            ],
            vec![Arc {
                source: 0,
                target: 1,
                cost: 100,
                duration: 100,
                ..Arc::default()
            }],
            vec![0, 1, 2],
        )
        .unwrap();
        assert!(g.heuristic_cost_per_meter() > 0.0);
        let mut w = SearchWorkspace::new();
        let route = search_point_to_point(
            &g,
            &mut w,
            &[seed(0)],
            &target(1),
            SearchOptions {
                algorithm: Algorithm::AStar,
                max_cost: 100,
                ..detailed()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(route.cost, 100);
    }

    #[test]
    fn complete_cost_budget_is_inclusive() {
        let g = graph(2, &[(0, 1, 5, 5)], &[0, 1, 2]);
        let mut w = SearchWorkspace::new();
        let s = Seed { cost: 2, ..seed(0) };
        let t = Target {
            connectors: vec![Seed { cost: 3, ..seed(1) }],
        };
        for algorithm in [Algorithm::Dijkstra, Algorithm::AStar] {
            let opts = SearchOptions {
                max_cost: 10,
                algorithm,
                ..detailed()
            };
            assert_eq!(
                search_point_to_point(&g, &mut w, &[s], &t, opts)
                    .unwrap()
                    .unwrap()
                    .cost,
                10
            );
            assert!(
                search_point_to_point(
                    &g,
                    &mut w,
                    &[s],
                    &t,
                    SearchOptions {
                        max_cost: 9,
                        ..opts
                    }
                )
                .unwrap()
                .is_none()
            );
        }
    }

    #[test]
    fn duration_is_a_filter_on_the_optimum_not_a_resource_constraint() {
        let g = graph(3, &[(0, 1, 1, 100), (0, 2, 5, 1), (1, 2, 0, 0)], &[0, 2, 3]);
        let mut w = SearchWorkspace::new();
        let opts = SearchOptions {
            max_duration: Some(10),
            ..detailed()
        };
        assert!(
            search_point_to_point(&g, &mut w, &[seed(0)], &target(2), opts)
                .unwrap()
                .is_none()
        );
        let r = search_point_to_point(&g, &mut w, &[seed(0)], &target(2), detailed())
            .unwrap()
            .unwrap();
        assert_eq!((r.cost, r.duration), (1, 100));
    }

    #[test]
    fn duplicate_seeds_choose_best_and_report_winning_index() {
        let g = graph(2, &[(0, 1, 5, 5)], &[0, 1, 2]);
        let mut w = SearchWorkspace::new();
        let seeds = [
            Seed {
                cost: 100,
                duration: 100,
                ..seed(0)
            },
            seed(0),
        ];
        let r = search_point_to_point(&g, &mut w, &seeds, &target(1), detailed())
            .unwrap()
            .unwrap();
        assert_eq!(r.source_seed_index, 1);
        assert_eq!(r.cost, 5);
    }

    #[test]
    fn overflow_cannot_wrap_into_a_cheap_path() {
        let g = graph(2, &[(0, 1, 5, 5)], &[0, 1, 2]);
        let mut w = SearchWorkspace::new();
        let s = Seed {
            cost: u64::MAX - 1,
            ..seed(0)
        };
        assert!(
            search_point_to_point(&g, &mut w, &[s], &target(1), detailed())
                .unwrap()
                .is_none()
        );
        let t = Target {
            connectors: vec![Seed {
                cost: u64::MAX,
                ..seed(1)
            }],
        };
        assert!(
            search_point_to_point(&g, &mut w, &[seed(0)], &t, detailed())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn only_touched_partitions_allocate_and_cache_is_bounded() {
        let g = graph(100, &[(0, 1, 1, 1)], &[0, 2, 4, 100]);
        let mut w = SearchWorkspace::with_cache_limit(0);
        let r = search_point_to_point(&g, &mut w, &[seed(0)], &target(1), detailed())
            .unwrap()
            .unwrap();
        assert_eq!(r.arcs, vec![0]);
        assert_eq!(w.stats().active_partitions, 1);
        assert!(w.stats().active_label_bytes < 100 * size_of::<Label>());
        assert_eq!(w.retained_label_bytes(), 0);
        assert_eq!(w.stats().retained_label_bytes, 0);
    }

    #[test]
    fn empty_targets_and_invalid_nodes_are_explicit() {
        let g = graph(2, &[(0, 1, 1, 1)], &[0, 1, 2]);
        let mut w = SearchWorkspace::new();
        assert!(
            search_one_to_many(&g, &mut w, &[seed(0)], &[], detailed())
                .unwrap()
                .is_empty()
        );
        let r = search_one_to_many(
            &g,
            &mut w,
            &[seed(0)],
            &[Target::default(), target(1)],
            detailed(),
        )
        .unwrap();
        assert!(r[0].is_none());
        assert!(r[1].is_some());
        assert!(search_point_to_point(&g, &mut w, &[seed(9)], &target(1), detailed()).is_err());
        assert!(
            search_one_to_many(
                &g,
                &mut w,
                &[seed(0)],
                &[target(0), target(1)],
                SearchOptions {
                    algorithm: Algorithm::AStar,
                    ..detailed()
                }
            )
            .is_err()
        );
    }

    #[test]
    fn epoch_wrap_releases_stale_labels() {
        let g = graph(2, &[(0, 1, 1, 1)], &[0, 1, 2]);
        let mut w = SearchWorkspace::new();
        search_point_to_point(&g, &mut w, &[seed(0)], &target(1), detailed()).unwrap();
        w.epoch = u64::MAX;
        assert!(
            search_point_to_point(&g, &mut w, &[seed(1)], &target(0), detailed())
                .unwrap()
                .is_none()
        );
        assert_eq!(w.epoch, 1);
    }

    #[test]
    fn directed_searches_match_independent_bellman_ford_oracle() {
        let mut random = 0xa73c5du64;
        let mut next = || {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (random >> 32) as u32
        };
        for _ in 0..24 {
            let edges: Vec<_> = (0..32)
                .map(|_| (next() % 8, next() % 8, next() % 12, next() % 17))
                .collect();
            let g = graph(8, &edges, &[0, 2, 5, 8]);
            let mut w = SearchWorkspace::new();
            let targets: Vec<_> = (0..8).map(target).collect();
            for direction in [Direction::Forward, Direction::Backward] {
                let mut oracle = [None; 8];
                oracle[0] = Some((0u64, 0u64));
                for _ in 1..8 {
                    let previous = oracle;
                    for &(a, b, c, d) in &edges {
                        let (a, b) = if direction == Direction::Forward {
                            (a, b)
                        } else {
                            (b, a)
                        };
                        if let Some((cost, duration)) = previous[a as usize] {
                            let candidate = (cost + u64::from(c), duration + u64::from(d));
                            if oracle[b as usize].is_none_or(|old| candidate < old) {
                                oracle[b as usize] = Some(candidate);
                            }
                        }
                    }
                }
                let options = SearchOptions {
                    direction,
                    ..detailed()
                };
                let actual = search_one_to_many(&g, &mut w, &[seed(0)], &targets, options).unwrap();
                for (i, route) in actual.iter().enumerate() {
                    assert_eq!(route.as_ref().map(|r| (r.cost, r.duration)), oracle[i]);
                    let astar = search_point_to_point(
                        &g,
                        &mut w,
                        &[seed(0)],
                        &targets[i],
                        SearchOptions {
                            algorithm: Algorithm::AStar,
                            ..options
                        },
                    )
                    .unwrap();
                    assert_eq!(astar.as_ref().map(|r| (r.cost, r.duration)), oracle[i]);
                    if let Some(route) = route {
                        let sums = route.arcs.iter().fold((0u64, 0u64), |sum, &id| {
                            let arc = g.arc(id as usize);
                            (sum.0 + u64::from(arc.cost), sum.1 + u64::from(arc.duration))
                        });
                        assert_eq!(sums, oracle[i].unwrap());
                    }
                }
            }
        }
    }
}
