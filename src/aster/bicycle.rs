//! Owned-bicycle routing across the shared walking and cycling graph views.
//!
//! Riding and pushing retain distinct labels. Pushing uses the native foot
//! costs, actual walking permission and explicit bicycle-pushing policy. This
//! is a new profile; the strict native bicycle view remains the OSR comparator.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::mem::size_of;

use anyhow::{Result, ensure};
use serde::Serialize;

use super::graph::{Graph, valid_coordinate};
use super::matching::{Coordinate, MatchOptions, candidates_in_radius, connectors};
use super::search::{
    Algorithm, Direction, Label, Predecessor, SearchOptions, SearchStats, SearchWorkspace, Seed,
    chord_meters,
};

pub const PUSH_ALLOWED: u32 = 1 << 8;
pub const RIDE_ALLOWED: u32 = 1 << 9;
pub const DISMOUNT_REQUIRED: u32 = 1 << 10;
pub const FOOT_ACCESSIBLE: u32 = 1 << 11;
const MODE_BIT: u32 = 1 << 31;
const SWITCH_ARC: u32 = u32::MAX - 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize)]
pub enum BicycleMode {
    #[serde(rename = "bike")]
    Ride,
    #[serde(rename = "push")]
    Push,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{Arc, Endpoint, Metadata, Node, OwnedData, Point, Segment};

    pub(super) fn metadata(profile: &str) -> Metadata {
        let mut m = Metadata {
            profile: profile.into(),
            osr_revision: "fixture".into(),
            ..Metadata::default()
        };
        m.extra.insert("cycling_policy".into(), true.into());
        m.extra.insert("cycling_policy_version".into(), 1.into());
        m.extra
            .insert("canonical_bike_states".into(), (profile == "bike").into());
        m.extra
            .insert("source_pbf_sha256".into(), "a".repeat(64).into());
        m
    }

    pub(super) fn data(bike: bool) -> OwnedData {
        let nodes: Vec<_> = (0..5)
            .map(|i| Node {
                lat: 52.0,
                lon: 13.0 + f64::from(i) * 0.001,
                osr_node: i,
                state: 0,
                flags: PUSH_ALLOWED | RIDE_ALLOWED | FOOT_ACCESSIBLE,
                ..Node::default()
            })
            .collect();
        let edges: Vec<_> = if bike {
            vec![(0, 1, 10), (2, 3, 10)]
        } else {
            vec![
                (0, 1, 50),
                (1, 0, 50),
                (1, 2, 100),
                (2, 1, 100),
                (2, 3, 50),
                (3, 2, 50),
            ]
        };
        let arcs = edges
            .into_iter()
            .map(|(source, target, cost)| Arc {
                source,
                target,
                cost,
                duration: cost,
                distance_mm: 100_000,
                flags: if bike {
                    RIDE_ALLOWED
                } else {
                    PUSH_ALLOWED | FOOT_ACCESSIBLE
                },
                ..Arc::default()
            })
            .collect();
        let mut data = OwnedData::default();
        data.nodes = nodes;
        data.arcs = arcs;
        data.partitions = (0..=5).collect();
        data
    }

    fn graphs() -> (Graph, Graph) {
        (
            Graph::from_data(data(false), metadata("foot")).unwrap(),
            Graph::from_data(data(true), metadata("bike")).unwrap(),
        )
    }

    fn seed(mode: BicycleMode, node: u32) -> BicycleSeed {
        BicycleSeed {
            mode,
            seed: Seed {
                node,
                ..Seed::default()
            },
        }
    }
    fn target(mode: BicycleMode, node: u32) -> BicycleTarget {
        BicycleTarget {
            connectors: vec![seed(mode, node)],
        }
    }
    pub(super) fn detailed() -> BicycleOptions {
        BicycleOptions {
            search: SearchOptions {
                keep_predecessors: true,
                ..SearchOptions::default()
            },
            ..BicycleOptions::default()
        }
    }

    #[test]
    fn ride_push_ride_is_one_query_with_instructions_and_local_labels() {
        let (foot, bike) = graphs();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let mut w = BicycleWorkspace::new();
        let route = router
            .search_point_to_point(
                &mut w,
                &[seed(BicycleMode::Ride, 0)],
                &target(BicycleMode::Ride, 3),
                detailed(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            (route.cost, route.duration, route.distance_mm),
            (130, 130, 300_000)
        );
        assert!(matches!(
            route.steps.as_slice(),
            [
                BicycleStep::Travel {
                    mode: BicycleMode::Ride,
                    ..
                },
                BicycleStep::Dismount { osr_node: 1 },
                BicycleStep::Travel {
                    mode: BicycleMode::Push,
                    ..
                },
                BicycleStep::Remount { osr_node: 2 },
                BicycleStep::Travel {
                    mode: BicycleMode::Ride,
                    ..
                }
            ]
        ));
        assert!(w.stats().active_partitions >= 4);
        assert!(w.stats().active_label_bytes > 0);
    }

    #[test]
    fn one_to_many_backward_and_astar_preserve_cost_and_travel_instructions() {
        let (foot, bike) = graphs();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let mut w = BicycleWorkspace::new();
        let routes = router
            .search_one_to_many(
                &mut w,
                &[seed(BicycleMode::Ride, 0)],
                &[
                    target(BicycleMode::Ride, 3),
                    target(BicycleMode::Push, 2),
                    target(BicycleMode::Push, 4),
                ],
                detailed(),
            )
            .unwrap();
        assert_eq!(
            routes
                .iter()
                .map(|r| r.as_ref().map(|r| r.cost))
                .collect::<Vec<_>>(),
            vec![Some(130), Some(115), None]
        );
        let expected = routes[0].as_ref().unwrap();
        let backward = router
            .search_point_to_point(
                &mut w,
                &[seed(BicycleMode::Ride, 3)],
                &target(BicycleMode::Ride, 0),
                BicycleOptions {
                    search: SearchOptions {
                        direction: Direction::Backward,
                        ..detailed().search
                    },
                    ..detailed()
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            (&backward.steps, backward.cost, backward.duration),
            (&expected.steps, expected.cost, expected.duration)
        );
        let astar = router
            .search_point_to_point(
                &mut w,
                &[seed(BicycleMode::Ride, 0)],
                &target(BicycleMode::Ride, 3),
                BicycleOptions {
                    search: SearchOptions {
                        algorithm: Algorithm::AStar,
                        ..detailed().search
                    },
                    ..detailed()
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(astar, *expected);
    }

    #[test]
    fn opposite_oneway_uses_walking_and_never_reverses_riding_arcs() {
        let (foot, bike) = graphs();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let route = router
            .search_point_to_point(
                &mut BicycleWorkspace::new(),
                &[seed(BicycleMode::Ride, 3)],
                &target(BicycleMode::Ride, 0),
                detailed(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(route.cost, 210);
        assert!(!route.steps.iter().any(|s| matches!(
            s,
            BicycleStep::Travel {
                mode: BicycleMode::Ride,
                ..
            }
        )));
    }

    #[test]
    fn arc_and_node_pushing_prohibitions_cannot_be_bypassed_by_switching() {
        for block_node in [false, true] {
            let mut foot = data(false);
            if block_node {
                foot.nodes[2].flags &= !PUSH_ALLOWED;
            } else {
                for arc in &mut foot.arcs {
                    if (arc.source, arc.target) == (1, 2) {
                        arc.flags &= !PUSH_ALLOWED;
                    }
                }
            }
            let foot = Graph::from_data(foot, metadata("foot")).unwrap();
            let bike = Graph::from_data(data(true), metadata("bike")).unwrap();
            let router = BicycleRouter::new(&foot, &bike).unwrap();
            assert!(
                router
                    .search_point_to_point(
                        &mut BicycleWorkspace::new(),
                        &[seed(BicycleMode::Ride, 0)],
                        &target(BicycleMode::Ride, 3),
                        detailed()
                    )
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn dismount_bit_removes_native_riding_shortcut_only_from_mixed_profile() {
        let mut bike = data(true);
        bike.arcs.push(Arc {
            source: 1,
            target: 2,
            cost: 1,
            duration: 1,
            flags: DISMOUNT_REQUIRED | PUSH_ALLOWED | FOOT_ACCESSIBLE,
            ..Arc::default()
        });
        let bike = Graph::from_data(bike, metadata("bike")).unwrap();
        let foot = Graph::from_data(data(false), metadata("foot")).unwrap();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let mixed = router
            .search_point_to_point(
                &mut BicycleWorkspace::new(),
                &[seed(BicycleMode::Ride, 0)],
                &target(BicycleMode::Ride, 3),
                detailed(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(mixed.cost, 130);
        let strict = crate::search_point_to_point(
            &bike,
            &mut SearchWorkspace::new(),
            &[Seed {
                node: 0,
                ..Seed::default()
            }],
            &crate::Target {
                connectors: vec![Seed {
                    node: 3,
                    ..Seed::default()
                }],
            },
            SearchOptions::default(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(strict.cost, 21);
    }

    #[test]
    fn checked_64bit_totals_and_limits_include_switch_costs() {
        let (foot, bike) = graphs();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let mut start = seed(BicycleMode::Ride, 0);
        start.seed.cost = u64::from(u32::MAX);
        start.seed.duration = start.seed.cost;
        let route = router
            .search_point_to_point(
                &mut BicycleWorkspace::new(),
                &[start],
                &target(BicycleMode::Ride, 3),
                detailed(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(route.cost, u64::from(u32::MAX) + 130);
        assert_eq!(route.duration, route.cost);
        start.seed.cost = u64::MAX - 100;
        assert!(
            router
                .search_point_to_point(
                    &mut BicycleWorkspace::new(),
                    &[start],
                    &target(BicycleMode::Ride, 3),
                    detailed()
                )
                .unwrap()
                .is_none()
        );
        assert!(
            router
                .search_point_to_point(
                    &mut BicycleWorkspace::new(),
                    &[seed(BicycleMode::Ride, 0)],
                    &target(BicycleMode::Ride, 3),
                    BicycleOptions {
                        search: SearchOptions {
                            max_cost: 129,
                            ..detailed().search
                        },
                        ..detailed()
                    }
                )
                .unwrap()
                .is_none()
        );
        let free = router
            .search_point_to_point(
                &mut BicycleWorkspace::new(),
                &[seed(BicycleMode::Ride, 0)],
                &target(BicycleMode::Ride, 3),
                BicycleOptions {
                    switch_seconds: 0,
                    ..detailed()
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(free.cost, 120);
    }

    #[test]
    fn ambiguous_levels_do_not_gain_implicit_bicycle_floor_transfers() {
        let mut foot = data(false);
        foot.nodes.push(Node {
            state: 37,
            ..foot.nodes[1]
        });
        foot.partitions.push(6);
        let foot = Graph::from_data(foot, metadata("foot")).unwrap();
        let bike = Graph::from_data(data(true), metadata("bike")).unwrap();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let route = router
            .search_point_to_point(
                &mut BicycleWorkspace::new(),
                &[seed(BicycleMode::Ride, 0)],
                &target(BicycleMode::Ride, 3),
                detailed(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(route.cost, 170);
        assert!(!route.steps.contains(&BicycleStep::Dismount { osr_node: 1 }));
    }

    #[test]
    fn one_canonical_zero_level_alias_prevents_switching_between_raw_states() {
        let mut foot = data(false);
        foot.nodes.push(Node {
            state: 33,
            ..foot.nodes[1]
        });
        foot.partitions.push(6);
        let foot = Graph::from_data(foot, metadata("foot")).unwrap();
        let bike = Graph::from_data(data(true), metadata("bike")).unwrap();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        assert!(
            router
                .search_point_to_point(
                    &mut BicycleWorkspace::new(),
                    &[seed(BicycleMode::Push, 5)],
                    &target(BicycleMode::Ride, 1),
                    detailed()
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(
            router
                .search_point_to_point(
                    &mut BicycleWorkspace::new(),
                    &[seed(BicycleMode::Ride, 0)],
                    &target(BicycleMode::Ride, 3),
                    detailed()
                )
                .unwrap()
                .unwrap()
                .cost,
            130
        );
    }

    pub(super) fn add_geometry(mut d: OwnedData, bike: bool) -> OwnedData {
        for (way, (from, to)) in [(0, 1), (1, 2), (2, 3)].into_iter().enumerate() {
            let first_point = d.points.len() as u32;
            for n in [from, to] {
                d.points.push(Point {
                    lat: d.nodes[n].lat,
                    lon: d.nodes[n].lon,
                });
            }
            let permission = if bike {
                if way == 1 {
                    DISMOUNT_REQUIRED
                } else {
                    RIDE_ALLOWED
                }
            } else {
                PUSH_ALLOWED | FOOT_ACCESSIBLE
            };
            d.segments.push(Segment {
                first_point,
                point_count: 2,
                way: way as u32,
                from_osr_node: from as u32,
                to_osr_node: to as u32,
                flags: 7 | permission,
                cost_speed_mps: if bike { 4.2 } else { 1.2 },
                duration_speed_mps: if bike { 4.2 } else { 1.2 },
                ..Segment::default()
            });
            for (side, n) in [(0, from), (1, to)] {
                d.endpoints.push(Endpoint {
                    segment: way as u32,
                    node: n as u32,
                    roles: 3,
                    side,
                });
            }
        }
        d
    }

    #[test]
    fn coordinate_connectors_honor_dismount_and_do_not_shortcut_blocked_points() {
        let foot = Graph::from_data(add_geometry(data(false), false), metadata("foot")).unwrap();
        let bike = Graph::from_data(add_geometry(data(true), true), metadata("bike")).unwrap();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let matching = MatchOptions {
            max_distance_m: 20.0,
            radius_doublings: 0,
            ..MatchOptions::default()
        };
        let route = router
            .route_coordinates(
                &mut BicycleWorkspace::new(),
                Coordinate {
                    lat: 52.0,
                    lon: 13.0014,
                },
                Coordinate {
                    lat: 52.0,
                    lon: 13.0016,
                },
                matching,
                detailed(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            (route.origin_mode, route.destination_mode),
            (BicycleMode::Push, BicycleMode::Push)
        );
        assert_eq!(
            (route.origin_connector.way, route.destination_connector.way),
            (Some(1), Some(1))
        );
        let mut blocked = add_geometry(data(false), false);
        blocked.segments[1].flags &= !PUSH_ALLOWED;
        let blocked = Graph::from_data(blocked, metadata("foot")).unwrap();
        let router = BicycleRouter::new(&blocked, &bike).unwrap();
        assert!(
            router
                .route_coordinates(
                    &mut BicycleWorkspace::new(),
                    Coordinate {
                        lat: 52.0,
                        lon: 13.00149
                    },
                    Coordinate {
                        lat: 52.0,
                        lon: 13.00150
                    },
                    matching,
                    detailed()
                )
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn incompatible_or_unverified_profile_inputs_are_rejected() {
        let (foot, _) = graphs();
        let mut m = metadata("bike");
        m.extra
            .insert("source_pbf_sha256".into(), "b".repeat(64).into());
        let bike = Graph::from_data(data(true), m).unwrap();
        assert!(BicycleRouter::new(&foot, &bike).is_err());
        let mut m = metadata("bike");
        m.extra.remove("cycling_policy");
        let bike = Graph::from_data(data(true), m).unwrap();
        assert!(BicycleRouter::new(&foot, &bike).is_err());
    }
}

#[cfg(test)]
mod priority_tests {
    use super::tests::{add_geometry, data, detailed, metadata};
    use super::*;
    use crate::graph::{Arc, Endpoint, Node, Point, Segment};

    #[test]
    fn mixed_coordinate_priority_prefers_nearest_reachable_physical_way() {
        let foot = Graph::from_data(add_geometry(data(false), false), metadata("foot")).unwrap();
        let mut bike = add_geometry(data(true), true);
        for (index, lon) in [(5, 13.001), (6, 13.002)] {
            bike.nodes.push(Node {
                lat: 52.00005,
                lon,
                osr_node: index,
                flags: RIDE_ALLOWED,
                ..Node::default()
            });
            bike.partitions.push(index + 1);
        }
        bike.arcs.push(Arc {
            source: 5,
            target: 6,
            cost: 1,
            duration: 1,
            distance_mm: 68_000,
            flags: RIDE_ALLOWED,
            ..Arc::default()
        });
        let first_point = bike.points.len() as u32;
        for id in [5, 6] {
            bike.points.push(Point {
                lat: bike.nodes[id].lat,
                lon: bike.nodes[id].lon,
            });
        }
        bike.segments.push(Segment {
            first_point,
            point_count: 2,
            way: 99,
            from_osr_node: 5,
            to_osr_node: 6,
            flags: 7 | RIDE_ALLOWED,
            cost_speed_mps: 4.2,
            duration_speed_mps: 4.2,
            ..Segment::default()
        });
        for (node, side) in [(5, 0), (6, 1)] {
            bike.endpoints.push(Endpoint {
                segment: 3,
                node,
                side,
                roles: 3,
            });
        }
        let bike = Graph::from_data(bike, metadata("bike")).unwrap();
        let router = BicycleRouter::new(&foot, &bike).unwrap();
        let from = Coordinate {
            lat: 52.0,
            lon: 13.0014,
        };
        let to = Coordinate {
            lat: 52.0,
            lon: 13.0016,
        };
        let matching = MatchOptions {
            max_distance_m: 20.0,
            radius_doublings: 0,
            ..MatchOptions::default()
        };
        let route = router
            .route_coordinates(&mut BicycleWorkspace::new(), from, to, matching, detailed())
            .unwrap()
            .unwrap();
        assert_eq!(
            (route.origin_connector.way, route.destination_connector.way),
            (Some(1), Some(1))
        );
        assert_eq!(route.origin_mode, BicycleMode::Push);
        let from_alternatives = router.candidates(from, matching, true).unwrap();
        let to_alternatives = router.candidates(to, matching, false).unwrap();
        let cheap = router
            .search_point_to_point(
                &mut BicycleWorkspace::new(),
                &from_alternatives
                    .iter()
                    .find(|c| c.way == 99)
                    .unwrap()
                    .connections,
                &BicycleTarget {
                    connectors: to_alternatives
                        .iter()
                        .find(|c| c.way == 99)
                        .unwrap()
                        .connections
                        .clone(),
                },
                detailed(),
            )
            .unwrap()
            .unwrap();
        assert!(
            cheap.cost < route.cost,
            "fixture must offer a cheaper distant snap"
        );
    }
}

impl BicycleMode {
    fn allows(self, flags: u32) -> bool {
        match self {
            Self::Ride => flags & (RIDE_ALLOWED | DISMOUNT_REQUIRED) == RIDE_ALLOWED,
            Self::Push => {
                flags & (PUSH_ALLOWED | FOOT_ACCESSIBLE) == (PUSH_ALLOWED | FOOT_ACCESSIBLE)
            }
        }
    }
    fn encode(self, node: u32) -> u32 {
        node | if self == Self::Ride { MODE_BIT } else { 0 }
    }
    fn decode(state: u32) -> (Self, u32) {
        (
            if state & MODE_BIT != 0 {
                Self::Ride
            } else {
                Self::Push
            },
            state & !MODE_BIT,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BicycleSeed {
    pub mode: BicycleMode,
    pub seed: Seed,
}

#[derive(Clone, Debug, Default)]
pub struct BicycleTarget {
    pub connectors: Vec<BicycleSeed>,
}

#[derive(Clone, Copy, Debug)]
pub struct BicycleOptions {
    pub search: SearchOptions,
    /// Both generalized cost and elapsed seconds for each dismount/remount.
    /// Zero is supported; equal-cost labels cannot create a switching cycle.
    pub switch_seconds: u64,
}

impl Default for BicycleOptions {
    fn default() -> Self {
        Self {
            search: SearchOptions::default(),
            switch_seconds: 5,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BicycleStep {
    /// Arc IDs belong to the indicated profile's view of the shared file.
    Travel {
        mode: BicycleMode,
        arc: u32,
    },
    Dismount {
        osr_node: u32,
    },
    Remount {
        osr_node: u32,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BicycleConnector {
    pub mode: BicycleMode,
    pub cost: u64,
    pub duration: u64,
    pub distance_mm: u64,
    /// Native way ID for a coordinate leg; absent for caller-built seeds.
    pub way: Option<u32>,
}

impl From<BicycleSeed> for BicycleConnector {
    fn from(value: BicycleSeed) -> Self {
        Self {
            mode: value.mode,
            cost: value.seed.cost,
            duration: value.seed.duration,
            distance_mm: value.seed.distance_mm,
            way: None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BicycleRoute {
    pub cost: u64,
    pub duration: u64,
    pub distance_mm: u64,
    pub steps: Vec<BicycleStep>,
    pub origin_mode: BicycleMode,
    pub destination_mode: BicycleMode,
    pub origin_connector: BicycleConnector,
    pub destination_connector: BicycleConnector,
    pub source_seed_index: usize,
    pub target_connector_index: usize,
}

type QueueEntry = Reverse<(u64, u64, u64, u32)>;

/// Partition-local labels for each mode, plus one shared priority queue.
/// The cache budget is divided between profiles; it limits retained labels
/// between requests, not the memory of an active countrywide query.
pub struct BicycleWorkspace {
    foot: SearchWorkspace,
    bike: SearchWorkspace,
    queue: BinaryHeap<QueueEntry>,
    cache_limit_bytes: usize,
    stats: SearchStats,
}

impl Default for BicycleWorkspace {
    fn default() -> Self {
        Self::new()
    }
}

impl BicycleWorkspace {
    pub fn new() -> Self {
        Self::with_cache_limit(64 * 1024 * 1024)
    }
    pub fn with_cache_limit(bytes: usize) -> Self {
        Self {
            foot: SearchWorkspace::with_cache_limit(bytes / 2),
            bike: SearchWorkspace::with_cache_limit(bytes - bytes / 2),
            queue: BinaryHeap::new(),
            cache_limit_bytes: bytes,
            stats: SearchStats::default(),
        }
    }
    pub fn stats(&self) -> SearchStats {
        self.stats
    }
    pub fn retained_label_bytes(&self) -> usize {
        self.foot.retained_label_bytes() + self.bike.retained_label_bytes()
    }
    pub fn clear(&mut self) {
        self.foot.clear();
        self.bike.clear();
        self.queue = BinaryHeap::new();
        self.stats = SearchStats::default();
    }
    fn labels(&self, mode: BicycleMode) -> &SearchWorkspace {
        match mode {
            BicycleMode::Ride => &self.bike,
            BicycleMode::Push => &self.foot,
        }
    }
    fn labels_mut(&mut self, mode: BicycleMode) -> &mut SearchWorkspace {
        match mode {
            BicycleMode::Ride => &mut self.bike,
            BicycleMode::Push => &mut self.foot,
        }
    }
    fn finish(&mut self) {
        self.foot.finish();
        self.bike.finish();
        let foot = self.foot.stats();
        let bike = self.bike.stats();
        self.stats.improved_labels = foot.improved_labels + bike.improved_labels;
        self.stats.active_partitions = foot.active_partitions + bike.active_partitions;
        self.stats.active_label_bytes = foot.active_label_bytes + bike.active_label_bytes;
        self.stats.retained_label_bytes = self.retained_label_bytes();
        if self.queue.capacity() * size_of::<QueueEntry>() > self.cache_limit_bytes {
            self.queue = BinaryHeap::new();
        } else {
            self.queue.clear();
        }
    }
}

pub struct BicycleRouter<'a> {
    foot: &'a Graph,
    bike: &'a Graph,
    heuristic_scale: f64,
}

#[derive(Clone, Copy)]
struct Complete {
    state: u32,
    cost: u64,
    duration: u64,
    distance_mm: u64,
    source: usize,
    connector: usize,
}

struct Candidate {
    way: u32,
    distance: f64,
    connections: Vec<BicycleSeed>,
}

impl<'a> BicycleRouter<'a> {
    /// Both views must come from the same source snapshot and include the raw
    /// bicycle access policy. Production uses GraphBundle's shared mmap views.
    pub fn new(foot: &'a Graph, bike: &'a Graph) -> Result<Self> {
        ensure!(
            foot.metadata().profile == "foot" && bike.metadata().profile == "bike",
            "mixed bicycle routing needs foot and bike graph views"
        );
        for graph in [foot, bike] {
            ensure!(
                graph
                    .metadata()
                    .extra
                    .get("cycling_policy")
                    .and_then(|v| v.as_bool())
                    == Some(true)
                    && graph
                        .metadata()
                        .extra
                        .get("cycling_policy_version")
                        .and_then(|v| v.as_u64())
                        == Some(1),
                "mixed bicycle routing requires source-derived cycling policy version 1"
            );
            ensure!(
                graph.node_count() < MODE_BIT as usize && graph.arc_count() < SWITCH_ARC as usize,
                "mixed bicycle graph exceeds predecessor representation"
            );
        }
        ensure!(
            bike.metadata()
                .extra
                .get("canonical_bike_states")
                .and_then(|v| v.as_bool())
                == Some(true),
            "mixed bicycle routing requires canonical bicycle states"
        );
        let source = foot
            .metadata()
            .extra
            .get("source_pbf_sha256")
            .and_then(|v| v.as_str());
        ensure!(
            source.is_some_and(|s| s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit()))
                && source
                    == bike
                        .metadata()
                        .extra
                        .get("source_pbf_sha256")
                        .and_then(|v| v.as_str())
                && foot.metadata().osr_revision == bike.metadata().osr_revision,
            "mixed bicycle profiles must identify the same source PBF and native revision"
        );
        let scale = foot
            .heuristic_cost_per_meter()
            .min(bike.heuristic_cost_per_meter());
        Ok(Self {
            foot,
            bike,
            heuristic_scale: if scale.is_finite() && scale > 0.0 {
                scale
            } else {
                0.0
            },
        })
    }

    pub fn graph(&self, mode: BicycleMode) -> &'a Graph {
        match mode {
            BicycleMode::Ride => self.bike,
            BicycleMode::Push => self.foot,
        }
    }

    fn allowed_node(&self, mode: BicycleMode, node: u32) -> bool {
        mode.allows(self.graph(mode).node(node as usize).flags)
    }

    // Switch only at one unambiguous physical level. Selecting exactly one
    // canonical raw foot state also prevents riding from joining distinct raw
    // expansion states through a zero-distance detour.
    fn switch_target(&self, mode: BicycleMode, node: u32) -> Option<(BicycleMode, u32)> {
        let physical = self.graph(mode).node(node as usize);
        let foot_ids = self.foot.states_for_osr_node(physical.osr_node);
        let mut canonical = None;
        let mut level = None;
        for &id in foot_ids {
            let state = self.foot.node(id as usize).state;
            let class = if state == 33 { 0 } else { state };
            if level.is_some_and(|l| l != class) {
                return None;
            }
            level = Some(class);
            if canonical.is_none_or(|old| {
                let prior = self.foot.node(old as usize).state;
                (state != 0, state, id) < (prior != 0, prior, old)
            }) {
                canonical = Some(id);
            }
        }
        let foot = canonical?;
        let bike_ids = self.bike.states_for_osr_node(physical.osr_node);
        if bike_ids.len() != 1 {
            return None;
        }
        let bike = bike_ids[0];
        let f = self.foot.node(foot as usize);
        let b = self.bike.node(bike as usize);
        if f.lat != b.lat
            || f.lon != b.lon
            || !BicycleMode::Push.allows(f.flags)
            || !BicycleMode::Ride.allows(b.flags)
        {
            return None;
        }
        match mode {
            BicycleMode::Ride if node == bike => Some((BicycleMode::Push, foot)),
            BicycleMode::Push if node == foot => Some((BicycleMode::Ride, bike)),
            _ => None,
        }
    }

    fn heuristic(&self, mode: BicycleMode, node: u32, goals: Option<&[BicycleTarget]>) -> u64 {
        let Some(goals) = goals else {
            return 0;
        };
        let from = self.graph(mode).node(node as usize);
        goals
            .iter()
            .flat_map(|t| &t.connectors)
            .map(|c| {
                let to = self.graph(c.mode).node(c.seed.node as usize);
                let distance = chord_meters(from.lat, from.lon, to.lat, to.lon);
                let bound = (distance * self.heuristic_scale * (1.0 - 1e-12)).floor() as u64;
                bound.saturating_sub(1).saturating_add(c.seed.cost)
            })
            .min()
            .unwrap_or(0)
    }

    pub fn search_point_to_point(
        &self,
        workspace: &mut BicycleWorkspace,
        seeds: &[BicycleSeed],
        target: &BicycleTarget,
        options: BicycleOptions,
    ) -> Result<Option<BicycleRoute>> {
        Ok(self
            .search_one_to_many(workspace, seeds, std::slice::from_ref(target), options)?
            .pop()
            .flatten())
    }

    pub fn search_one_to_many(
        &self,
        workspace: &mut BicycleWorkspace,
        seeds: &[BicycleSeed],
        targets: &[BicycleTarget],
        options: BicycleOptions,
    ) -> Result<Vec<Option<BicycleRoute>>> {
        ensure!(
            options.search.algorithm != Algorithm::AStar || targets.len() <= 1,
            "A* accepts one target; use Dijkstra for one-to-many bicycle queries"
        );
        self.search(workspace, seeds, targets, options)
    }

    fn search(
        &self,
        workspace: &mut BicycleWorkspace,
        seeds: &[BicycleSeed],
        targets: &[BicycleTarget],
        options: BicycleOptions,
    ) -> Result<Vec<Option<BicycleRoute>>> {
        for c in seeds
            .iter()
            .chain(targets.iter().flat_map(|t| &t.connectors))
        {
            ensure!(
                (c.seed.node as usize) < self.graph(c.mode).node_count(),
                "bicycle endpoint node out of range"
            );
        }
        workspace.foot.begin(self.foot);
        workspace.bike.begin(self.bike);
        workspace.queue.clear();
        workspace.stats = SearchStats::default();
        let result = self.run(workspace, seeds, targets, options);
        workspace.finish();
        result
    }

    fn relax(
        &self,
        workspace: &mut BicycleWorkspace,
        state: (BicycleMode, u32),
        mut value: Label,
        predecessor: Predecessor,
        keep: bool,
        heuristic: u64,
    ) {
        let (mode, node) = state;
        let labels = workspace.labels_mut(mode);
        value.epoch = labels.epoch();
        if labels.update(self.graph(mode), node, value, predecessor, keep) {
            workspace.queue.push(Reverse((
                value.cost.saturating_add(heuristic),
                value.cost,
                value.duration,
                mode.encode(node),
            )));
            workspace.stats.queue_peak = workspace.stats.queue_peak.max(workspace.queue.len());
        }
    }

    fn run(
        &self,
        workspace: &mut BicycleWorkspace,
        seeds: &[BicycleSeed],
        targets: &[BicycleTarget],
        options: BicycleOptions,
    ) -> Result<Vec<Option<BicycleRoute>>> {
        let mut best: Vec<Option<Complete>> = vec![None; targets.len()];
        let mut goals = Vec::new();
        let mut needed = 0;
        for (target, t) in targets.iter().enumerate() {
            let before = goals.len();
            for (connector, c) in t.connectors.iter().enumerate() {
                if self.allowed_node(c.mode, c.seed.node) {
                    goals.push((c.mode.encode(c.seed.node), target, connector));
                }
            }
            needed += usize::from(goals.len() != before);
        }
        if needed == 0 {
            return Ok(vec![None; targets.len()]);
        }
        goals.sort_unstable();
        let heuristic_goals = (options.search.algorithm == Algorithm::AStar).then_some(targets);
        for (source, c) in seeds.iter().enumerate() {
            if !self.allowed_node(c.mode, c.seed.node) || c.seed.cost > options.search.max_cost {
                continue;
            }
            self.relax(
                workspace,
                (c.mode, c.seed.node),
                Label {
                    epoch: 0,
                    cost: c.seed.cost,
                    duration: c.seed.duration,
                    distance_mm: c.seed.distance_mm,
                    source_seed_index: source,
                },
                Predecessor::default(),
                options.search.keep_predecessors,
                self.heuristic(c.mode, c.seed.node, heuristic_goals),
            );
        }
        let mut found = 0;
        let mut horizon = options.search.max_cost;
        while let Some(Reverse((priority, cost, duration, state))) = workspace.queue.pop() {
            workspace.stats.popped_labels += 1;
            if priority > horizon {
                break;
            }
            let (mode, node) = BicycleMode::decode(state);
            let graph = self.graph(mode);
            let Some(current) = workspace.labels(mode).label(graph, node) else {
                continue;
            };
            if (current.cost, current.duration) != (cost, duration) {
                continue;
            }
            workspace.stats.settled_labels += 1;
            let first = goals.partition_point(|g| g.0 < state);
            for &(_, target, connector) in goals[first..].iter().take_while(|g| g.0 == state) {
                let c = targets[target].connectors[connector].seed;
                let (Some(cost), Some(duration), Some(distance_mm)) = (
                    current.cost.checked_add(c.cost),
                    current.duration.checked_add(c.duration),
                    current.distance_mm.checked_add(c.distance_mm),
                ) else {
                    continue;
                };
                if cost > options.search.max_cost {
                    continue;
                }
                if best[target].is_none_or(|old| (cost, duration) < (old.cost, old.duration)) {
                    found += usize::from(best[target].is_none());
                    best[target] = Some(Complete {
                        state,
                        cost,
                        duration,
                        distance_mm,
                        source: current.source_seed_index,
                        connector,
                    });
                    if found == needed {
                        horizon = options
                            .search
                            .max_cost
                            .min(best.iter().flatten().map(|r| r.cost).max().unwrap_or(0));
                    }
                }
            }
            let range = match options.search.direction {
                Direction::Forward => graph.outgoing(node),
                Direction::Backward => graph.incoming(node),
            };
            for index in range {
                let arc_id = match options.search.direction {
                    Direction::Forward => index as u32,
                    Direction::Backward => graph.incoming_arc(index),
                };
                let arc = graph.arc(arc_id as usize);
                workspace.stats.relaxed_arcs += 1;
                if !mode.allows(arc.flags) {
                    continue;
                }
                let neighbor = match options.search.direction {
                    Direction::Forward => arc.target,
                    Direction::Backward => arc.source,
                };
                if !self.allowed_node(mode, neighbor) {
                    continue;
                }
                let (Some(cost), Some(duration), Some(distance_mm)) = (
                    current.cost.checked_add(u64::from(arc.cost)),
                    current.duration.checked_add(u64::from(arc.duration)),
                    current.distance_mm.checked_add(u64::from(arc.distance_mm)),
                ) else {
                    continue;
                };
                if cost > horizon {
                    continue;
                }
                self.relax(
                    workspace,
                    (mode, neighbor),
                    Label {
                        cost,
                        duration,
                        distance_mm,
                        ..current
                    },
                    Predecessor {
                        node: state,
                        arc: arc_id,
                    },
                    options.search.keep_predecessors,
                    self.heuristic(mode, neighbor, heuristic_goals),
                );
            }
            if let Some((other, neighbor)) = self.switch_target(mode, node) {
                let (Some(cost), Some(duration)) = (
                    current.cost.checked_add(options.switch_seconds),
                    current.duration.checked_add(options.switch_seconds),
                ) else {
                    continue;
                };
                if cost <= horizon {
                    self.relax(
                        workspace,
                        (other, neighbor),
                        Label {
                            cost,
                            duration,
                            ..current
                        },
                        Predecessor {
                            node: state,
                            arc: SWITCH_ARC,
                        },
                        options.search.keep_predecessors,
                        self.heuristic(other, neighbor, heuristic_goals),
                    );
                }
            }
        }
        best.into_iter()
            .enumerate()
            .map(|(target, complete)| {
                let Some(c) = complete else {
                    return Ok(None);
                };
                if options
                    .search
                    .max_duration
                    .is_some_and(|max| c.duration > max)
                {
                    return Ok(None);
                }
                let source_mode = seeds[c.source].mode;
                let target_mode = targets[target].connectors[c.connector].mode;
                let (origin_mode, destination_mode) = match options.search.direction {
                    Direction::Forward => (source_mode, target_mode),
                    Direction::Backward => (target_mode, source_mode),
                };
                let source_connector = BicycleConnector::from(seeds[c.source]);
                let target_connector =
                    BicycleConnector::from(targets[target].connectors[c.connector]);
                let (origin_connector, destination_connector) = match options.search.direction {
                    Direction::Forward => (source_connector, target_connector),
                    Direction::Backward => (target_connector, source_connector),
                };
                Ok(Some(BicycleRoute {
                    cost: c.cost,
                    duration: c.duration,
                    distance_mm: c.distance_mm,
                    steps: if options.search.keep_predecessors {
                        self.reconstruct(workspace, c.state, options.search.direction)?
                    } else {
                        Vec::new()
                    },
                    origin_mode,
                    destination_mode,
                    origin_connector,
                    destination_connector,
                    source_seed_index: c.source,
                    target_connector_index: c.connector,
                }))
            })
            .collect()
    }

    fn reconstruct(
        &self,
        workspace: &BicycleWorkspace,
        mut state: u32,
        direction: Direction,
    ) -> Result<Vec<BicycleStep>> {
        let mut steps = Vec::new();
        loop {
            ensure!(
                steps.len() <= self.foot.node_count() + self.bike.node_count(),
                "cycle in bicycle path predecessors"
            );
            let (mode, node) = BicycleMode::decode(state);
            let pred = workspace.labels(mode).predecessor(self.graph(mode), node)?;
            if pred.arc == u32::MAX {
                break;
            }
            if pred.arc == SWITCH_ARC {
                let prior_mode = BicycleMode::decode(pred.node).0;
                let from = if direction == Direction::Forward {
                    prior_mode
                } else {
                    mode
                };
                let osr_node = self.graph(mode).node(node as usize).osr_node;
                steps.push(if from == BicycleMode::Ride {
                    BicycleStep::Dismount { osr_node }
                } else {
                    BicycleStep::Remount { osr_node }
                });
            } else {
                steps.push(BicycleStep::Travel {
                    mode,
                    arc: pred.arc,
                });
            }
            state = pred.node;
        }
        if direction == Direction::Forward {
            steps.reverse();
        }
        Ok(steps)
    }

    fn candidates(
        &self,
        point: Coordinate,
        options: MatchOptions,
        origin: bool,
    ) -> Result<Vec<Candidate>> {
        ensure!(
            valid_coordinate(point.lat, point.lon),
            "invalid bicycle coordinate"
        );
        ensure!(
            options.max_distance_m.is_finite()
                && options.max_distance_m > 0.0
                && options.max_distance_m <= 100_000.0
                && options.max_candidates > 0
                && options.radius_doublings <= 4,
            "invalid bicycle matching options"
        );
        let mut radius = options.max_distance_m;
        for _ in 0..=options.radius_doublings {
            let mut grouped = HashMap::<u32, Candidate>::new();
            for mode in [BicycleMode::Ride, BicycleMode::Push] {
                let graph = self.graph(mode);
                for snap in candidates_in_radius(graph, point, radius) {
                    if !mode.allows(graph.segment(snap.segment_id as usize).flags) {
                        continue;
                    }
                    let (source, target) = connectors(graph, &snap);
                    let available: Vec<_> = (if origin { source } else { target })
                        .into_iter()
                        .filter(|seed| self.allowed_node(mode, seed.node))
                        .map(|seed| BicycleSeed { mode, seed })
                        .collect();
                    if available.is_empty() {
                        continue;
                    }
                    let c = grouped.entry(snap.way).or_insert_with(|| Candidate {
                        way: snap.way,
                        distance: snap.distance_to_way_m,
                        connections: Vec::new(),
                    });
                    c.distance = c.distance.min(snap.distance_to_way_m);
                    c.connections.extend(available);
                }
            }
            let mut candidates: Vec<_> = grouped.into_values().collect();
            candidates
                .sort_unstable_by(|a, b| a.distance.total_cmp(&b.distance).then(a.way.cmp(&b.way)));
            candidates.truncate(options.max_candidates);
            for c in &mut candidates {
                c.connections.sort_unstable_by_key(|c| {
                    (
                        c.mode,
                        c.seed.node,
                        c.seed.cost,
                        c.seed.duration,
                        c.seed.distance_mm,
                    )
                });
                c.connections.dedup_by_key(|c| (c.mode, c.seed.node));
            }
            if !candidates.is_empty() {
                return Ok(candidates);
            }
            radius *= 2.0;
        }
        Ok(Vec::new())
    }

    pub fn route_coordinates(
        &self,
        workspace: &mut BicycleWorkspace,
        from: Coordinate,
        to: Coordinate,
        matching: MatchOptions,
        options: BicycleOptions,
    ) -> Result<Option<BicycleRoute>> {
        Ok(self
            .route_coordinates_one_to_many(workspace, from, &[to], matching, options)?
            .pop()
            .flatten())
    }

    /// Nearby physical ways are tried in distance order across both modes.
    /// Each destination freezes on its first reachable way and origin stage.
    /// This profile intentionally has no proximity shortcut across barriers.
    pub fn route_coordinates_one_to_many(
        &self,
        workspace: &mut BicycleWorkspace,
        from: Coordinate,
        to: &[Coordinate],
        matching: MatchOptions,
        options: BicycleOptions,
    ) -> Result<Vec<Option<BicycleRoute>>> {
        ensure!(
            options.search.algorithm != Algorithm::AStar || to.len() <= 1,
            "A* accepts one target; use Dijkstra for one-to-many bicycle queries"
        );
        let forward = options.search.direction == Direction::Forward;
        let origins = self.candidates(from, matching, forward)?;
        let destinations = to
            .iter()
            .map(|&p| self.candidates(p, matching, !forward))
            .collect::<Result<Vec<_>>>()?;
        let mut result = vec![None; to.len()];
        let mut prefix = Vec::new();
        let mut prefix_ways = Vec::new();
        let mut total = SearchStats::default();
        let mut touched = HashSet::new();
        for origin in origins {
            if result.iter().all(Option::is_some) {
                break;
            }
            prefix_ways.extend(std::iter::repeat_n(origin.way, origin.connections.len()));
            prefix.extend(origin.connections);
            let mut targets = Vec::new();
            let mut target_ways = Vec::new();
            let mut slots = vec![Vec::new(); to.len()];
            for (index, candidates) in destinations.iter().enumerate() {
                if result[index].is_some() {
                    continue;
                }
                for candidate in candidates {
                    slots[index].push(targets.len());
                    target_ways.push(candidate.way);
                    targets.push(BicycleTarget {
                        connectors: candidate.connections.clone(),
                    });
                }
            }
            let mut routes = self.search(
                workspace,
                &prefix,
                &targets,
                BicycleOptions {
                    search: SearchOptions {
                        max_duration: None,
                        ..options.search
                    },
                    ..options
                },
            )?;
            let s = workspace.stats();
            total.popped_labels += s.popped_labels;
            total.settled_labels += s.settled_labels;
            total.relaxed_arcs += s.relaxed_arcs;
            total.improved_labels += s.improved_labels;
            total.queue_peak = total.queue_peak.max(s.queue_peak);
            total.active_label_bytes = total.active_label_bytes.max(s.active_label_bytes);
            for mode in [BicycleMode::Ride, BicycleMode::Push] {
                touched.extend(
                    workspace
                        .labels(mode)
                        .active_partition_ids()
                        .iter()
                        .map(|&id| (mode, id)),
                );
            }
            for (index, candidates) in slots.iter().enumerate() {
                for &slot in candidates {
                    if let Some(mut route) = routes[slot].take() {
                        let source_way = prefix_ways[route.source_seed_index];
                        let target_way = target_ways[slot];
                        (route.origin_connector.way, route.destination_connector.way) = if forward {
                            (Some(source_way), Some(target_way))
                        } else {
                            (Some(target_way), Some(source_way))
                        };
                        result[index] = Some(route);
                        break;
                    }
                }
            }
        }
        total.active_partitions = touched.len();
        total.retained_label_bytes = workspace.retained_label_bytes();
        workspace.stats = total;
        for route in &mut result {
            if options
                .search
                .max_duration
                .is_some_and(|max| route.as_ref().is_some_and(|r| r.duration > max))
            {
                *route = None;
            }
        }
        Ok(result)
    }
}
