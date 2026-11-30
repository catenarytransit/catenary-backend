//! Convert native platform-aware preparation into Avens graph-local seeds.
//!
//! Source snapshot verification belongs to the caller before opening the
//! graph/cache. Native match records contain OSR snapshot IDs, never Aster IDs.
//! No coordinate rematching or unspecified-level fallback occurs here.

use anyhow::{Context, Result, ensure};
use aster::{Coordinate, Graph, PreparedCandidate, PreparedLocation, PreparedRole, Seed};
use osr_ffi::ffi;

const INVALID_NODE: u32 = u32::MAX;
const UNSPECIFIED_LEVEL: u32 = 0;
const ZERO_LEVEL: u32 = 33;

fn level_matches(state: u32, requested: u32) -> bool {
    state == requested || (requested == ZERO_LEVEL && state == UNSPECIFIED_LEVEL)
}

/// Translate one completed native lookup bucket, retaining candidate order.
/// `source` describes physical travel: true for origin -> graph, false for
/// graph -> destination. Gentian currently computes forward foot transfers.
/// Native lookup must already have applied platform and level feasibility.
pub fn prepare(
    graph: &Graph,
    matched: &ffi::RawMatchResult,
    coordinate: Coordinate,
    source: bool,
) -> Result<PreparedLocation> {
    ensure!(
        graph.metadata().profile == "foot",
        "Avens transfers require the foot profile"
    );
    let n = matched.way_indices.len();
    ensure!(
        matched.offsets.len() == 2
            && matched.offsets[0] == 0
            && matched.offsets[1] as usize == n
            && matched.level_codes.len() == 1
            && matched.distance_to_way.len() == n
            && matched.nodes.len() == n,
        "Avens preparation requires exactly one well-formed native match bucket"
    );
    let level = u32::from(matched.level_codes[0]);
    ensure!(level <= 63, "invalid native level encoding");
    let mut candidates = Vec::with_capacity(n);
    for index in 0..n {
        let way = matched.way_indices[index];
        let component = graph.native_way_component_for_way(way).with_context(|| {
            format!("native matched way {way} is absent from the exported foot graph")
        })?;
        let mut seeds = Vec::new();
        for native in [&matched.nodes[index].left, &matched.nodes[index].right] {
            if native.node_index == INVALID_NODE {
                continue;
            }
            let distance = f64::from(native.distance_to_node);
            ensure!(
                distance.is_finite() && distance >= 0.0,
                "invalid native endpoint distance"
            );
            let (cost, duration) =
                graph.partial_cost_for_way(way, distance).with_context(|| {
                    format!("matched way {way} has no supported foot endpoint cost")
                })?;
            ensure!(
                cost == u64::from(native.cost),
                "native endpoint cost differs from Avens for way {way}: native {}, exported {cost}; graph/profile/speed must match",
                native.cost
            );
            let mut nodes = graph.endpoints_for_osr_match(way, native.node_index, source);
            if source {
                // foot::resolve_start_node returns the matched way's from_level,
                // after native lookup checked the actual requested platform level.
                ensure!(
                    !nodes.is_empty(),
                    "native origin node {} on way {way} has no exported source-role state",
                    native.node_index
                );
            } else if level != UNSPECIFIED_LEVEL {
                // foot::resolve_all(level) returns only the requested level.
                // Native key equality aliases raw unspecified and explicit zero;
                // no other floor is interchangeable. Do not use all level states.
                ensure!(
                    graph
                        .states_for_osr_node(native.node_index)
                        .iter()
                        .any(|&node| { level_matches(graph.node(node as usize).state, level) }),
                    "native destination node {} requests unrepresented level code {level}; rebuild the graph with support for this platform",
                    native.node_index
                );
                nodes.retain(|&node| level_matches(graph.node(node as usize).state, level));
            }
            for node in nodes {
                seeds.push(Seed {
                    node,
                    cost,
                    duration,
                    distance_mm: (distance * 1000.0).round() as u64,
                });
            }
        }
        seeds.sort_unstable_by_key(|seed| (seed.node, seed.cost, seed.duration, seed.distance_mm));
        seeds.dedup_by_key(|seed| seed.node);
        candidates.push(PreparedCandidate {
            way,
            component: Some(component),
            distance_to_way_m: f64::from(matched.distance_to_way[index]),
            seeds,
        });
    }
    PreparedLocation::new(
        graph,
        coordinate,
        if source {
            PreparedRole::Source
        } else {
            PreparedRole::Destination
        },
        candidates,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use aster::graph::{Arc, Endpoint, Metadata, Node, Point, Segment};
    use aster::{SearchOptions, SearchWorkspace, route_prepared_one_to_many};
    use std::path::PathBuf;

    struct Fixture(PathBuf);
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn graph() -> (Fixture, Graph) {
        let fixture = Fixture(
            std::env::temp_dir().join(format!("gentian-avens-levels-{}", uuid::Uuid::new_v4())),
        );
        std::fs::create_dir_all(&fixture.0).unwrap();
        let nodes: Vec<_> = [0, 33, 37, 0]
            .into_iter()
            .enumerate()
            .map(|(i, state)| Node {
                lon: if i == 3 { 0.01 } else { 0.0 },
                osr_node: if i == 3 { 2 } else { 1 },
                state,
                ..Default::default()
            })
            .collect();
        let arcs: Vec<_> = [(0, 10), (1, 20), (2, 80)]
            .into_iter()
            .map(|(target, cost)| Arc {
                source: 3,
                target,
                cost,
                duration: cost,
                segment_id: 0,
                ..Default::default()
            })
            .collect();
        let segments = [Segment {
            first_point: 0,
            point_count: 2,
            way: 7,
            from_osr_node: 1,
            to_osr_node: 2,
            flags: 7,
            cost_speed_mps: 1.0,
            duration_speed_mps: 1.0,
            reserved: 9,
            ..Default::default()
        }];
        let points = [
            Point { lat: 0.0, lon: 0.0 },
            Point {
                lat: 0.0,
                lon: 0.01,
            },
        ];
        let endpoints: Vec<_> = (0..4)
            .map(|node| Endpoint {
                segment: 0,
                node,
                roles: if node == 0 || node == 3 { 3 } else { 2 },
                side: u32::from(node == 3),
            })
            .collect();
        for (name, bytes) in [
            ("nodes.bin", bytemuck::cast_slice(nodes.as_slice())),
            ("arcs.bin", bytemuck::cast_slice(arcs.as_slice())),
            ("segments.bin", bytemuck::cast_slice(&segments)),
            ("points.bin", bytemuck::cast_slice(&points)),
            ("endpoints.bin", bytemuck::cast_slice(endpoints.as_slice())),
        ] {
            std::fs::write(fixture.0.join(name), bytes).unwrap();
        }
        let mut metadata = Metadata {
            profile: "foot".into(),
            ..Default::default()
        };
        metadata
            .extra
            .insert("native_way_components".into(), true.into());
        std::fs::write(
            fixture.0.join("metadata.json"),
            serde_json::to_vec(&metadata).unwrap(),
        )
        .unwrap();
        let graph = aster::import::import_osr_export(
            &fixture.0,
            fixture.0.join("fixture.aster"),
            aster::import::Ordering::Identity { partition_size: 2 },
        )
        .unwrap();
        (fixture, graph)
    }

    fn matched(node_index: u32, level: u8) -> ffi::RawMatchResult {
        ffi::RawMatchResult {
            offsets: vec![0, 1],
            level_codes: vec![level],
            distance_to_way: vec![0.0],
            way_indices: vec![7],
            nodes: vec![ffi::MatchedNodes {
                left: ffi::MatchedNode {
                    node_index,
                    distance_to_node: 0.0,
                    cost: 0,
                },
                right: ffi::MatchedNode {
                    node_index: INVALID_NODE,
                    distance_to_node: 0.0,
                    cost: 0,
                },
            }],
        }
    }

    #[test]
    fn explicit_platform_level_cannot_use_a_cheaper_different_floor() {
        let (_fixture, graph) = graph();
        let root = prepare(
            &graph,
            &matched(2, 0),
            Coordinate {
                lat: 0.0,
                lon: 0.01,
            },
            true,
        )
        .unwrap();
        let mut workspace = SearchWorkspace::new();
        for (level, expected, states) in [
            (0, 10, vec![0, 33, 37]),
            (33, 10, vec![0, 33]),
            (37, 80, vec![37]),
        ] {
            let target = prepare(
                &graph,
                &matched(1, level),
                Coordinate { lat: 0.0, lon: 0.0 },
                false,
            )
            .unwrap();
            assert_eq!(
                target.candidates()[0]
                    .seeds
                    .iter()
                    .map(|seed| graph.node(seed.node as usize).state)
                    .collect::<Vec<_>>(),
                states
            );
            assert_eq!(
                route_prepared_one_to_many(
                    &graph,
                    &mut workspace,
                    &root,
                    &[target],
                    SearchOptions::default()
                )
                .unwrap()[0]
                    .as_ref()
                    .unwrap()
                    .duration,
                expected
            );
        }
        assert!(
            prepare(
                &graph,
                &matched(1, 41),
                Coordinate { lat: 0.0, lon: 0.0 },
                false
            )
            .is_err()
        );
    }

    #[test]
    fn native_preparation_controls_source_level_and_rejects_bad_costs() {
        let (_fixture, graph) = graph();
        let point = Coordinate { lat: 0.0, lon: 0.0 };
        let source = prepare(&graph, &matched(1, 37), point, true).unwrap();
        assert_eq!(source.candidates()[0].seeds.len(), 1);
        assert_eq!(
            graph
                .node(source.candidates()[0].seeds[0].node as usize)
                .state,
            0
        );
        let mut wrong_cost = matched(1, 0);
        wrong_cost.nodes[0].left.cost = 1;
        assert!(prepare(&graph, &wrong_cost, point, true).is_err());
        let mut malformed = matched(1, 0);
        malformed.offsets.clear();
        assert!(prepare(&graph, &malformed, point, true).is_err());
        assert!(prepare(&graph, &matched(55, 0), point, true).is_err());
    }
}
