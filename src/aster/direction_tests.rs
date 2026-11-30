//! Native bicycle incoming directions have identical future edges, but the
//! higher-cost direction can independently trip the bounded-search frontier.
use super::*;
use crate::graph::{Arc, Endpoint, Metadata, NO_SEGMENT, Node, OwnedData, Point, Segment};
use crate::{Coordinate, MatchOptions, route_coordinates};

fn triangle(canonical: bool) -> Graph {
    let mut data = OwnedData::default();
    data.nodes = [
        (52.0, 13.0),
        (52.0, 13.001),
        (52.0, 13.002),
        (52.00005, 13.002),
    ]
    .into_iter()
    .enumerate()
    .map(|(id, (lat, lon))| Node {
        lat,
        lon,
        osr_node: id as u32,
        ..Node::default()
    })
    .collect();
    data.partitions = (0..=4).collect();
    // Geometry order makes O->B arrive forward and A->B arrive backward.
    // B-forward costs 500; B-backward costs 100+100 (or less from a partial
    // origin connector). Expanding B-forward->O costs 1000, crossing 900.
    for (segment, (from, to)) in [(0, 1), (2, 1), (0, 2), (3, NO_SEGMENT)]
        .into_iter()
        .enumerate()
    {
        let first = data.nodes[from as usize];
        let last = if to == NO_SEGMENT {
            Node {
                lon: first.lon + 0.0001,
                ..first
            }
        } else {
            data.nodes[to as usize]
        };
        data.segments.push(Segment {
            first_point: data.points.len() as u32,
            point_count: 2,
            way: segment as u32,
            from_osr_node: from,
            to_osr_node: to,
            flags: 7,
            cost_speed_mps: 4.2,
            duration_speed_mps: 4.2,
            reserved: 42,
            ..Segment::default()
        });
        data.points.extend([
            Point {
                lat: first.lat,
                lon: first.lon,
            },
            Point {
                lat: last.lat,
                lon: last.lon,
            },
        ]);
        for (side, node) in [(0, from), (1, to)] {
            if node != NO_SEGMENT {
                data.endpoints.push(Endpoint {
                    segment: segment as u32,
                    node,
                    roles: 3,
                    side,
                });
            }
        }
        if to != NO_SEGMENT {
            for (source, target, flags) in [(from, to, 0), (to, from, 1)] {
                let cost = if segment == 2 { 500 } else { 100 };
                data.arcs.push(Arc {
                    source,
                    target,
                    cost,
                    duration: cost,
                    distance_mm: cost * 1000,
                    segment_id: segment as u32,
                    flags,
                    ..Arc::default()
                });
            }
        }
    }
    let mut metadata = Metadata {
        profile: "bike".into(),
        speed_mps: 4.2,
        ..Metadata::default()
    };
    metadata
        .extra
        .insert("canonical_bike_states".into(), canonical.into());
    metadata
        .extra
        .insert("native_way_components".into(), true.into());
    Graph::from_data(data, metadata).unwrap()
}

/// Materialize native bike::adjacent's states as an independent reference.
/// In backward mode native flip<SearchDir> labels the neighbor with the
/// original arc's direction, so construct the corresponding incoming table.
fn native_expansion(graph: &Graph, direction: Direction) -> Graph {
    let mut data = OwnedData::default();
    for id in 0..graph.node_count() {
        for state in 0..2 {
            data.nodes.push(Node {
                state,
                ..graph.node(id)
            });
        }
    }
    data.partitions = (0..=graph.node_count() as u32).map(|id| id * 2).collect();
    for id in 0..graph.arc_count() {
        let arc = graph.arc(id);
        for lane in 0..2 {
            let (source, target) = match direction {
                Direction::Forward => (arc.source * 2 + lane, arc.target * 2 + (arc.flags & 1)),
                Direction::Backward => (arc.source * 2 + (arc.flags & 1), arc.target * 2 + lane),
            };
            data.arcs.push(Arc {
                source,
                target,
                reserved: id as u32,
                ..arc
            });
        }
    }
    for id in 0..graph.segment_count() {
        data.segments.push(Segment {
            first_point: data.points.len() as u32,
            ..graph.segment(id)
        });
        data.points.extend(graph.segment_points(id));
        for endpoint in graph.segment_endpoints(id) {
            for lane in 0..2 {
                data.endpoints.push(Endpoint {
                    node: endpoint.node * 2 + lane,
                    ..endpoint
                });
            }
        }
    }
    let mut metadata = graph.metadata().clone();
    metadata
        .extra
        .insert("canonical_bike_states".into(), false.into());
    Graph::from_data(data, metadata).unwrap()
}

#[test]
fn bounded_bike_lanes_match_native_frontier_in_both_directions() {
    let graph = triangle(true);
    let naive = triangle(false);
    let mut workspace = SearchWorkspace::new();
    let seeds = [Seed {
        node: 0,
        ..Seed::default()
    }];
    let targets = [Target {
        connectors: vec![Seed {
            node: 2,
            ..Seed::default()
        }],
    }];
    let doubled_seeds: Vec<_> = seeds
        .iter()
        .flat_map(|seed| {
            (0..2).map(move |lane| Seed {
                node: seed.node * 2 + lane,
                ..*seed
            })
        })
        .collect();
    let doubled_targets: Vec<_> = targets
        .iter()
        .map(|target| Target {
            connectors: target
                .connectors
                .iter()
                .flat_map(|connector| {
                    (0..2).map(move |lane| Seed {
                        node: connector.node * 2 + lane,
                        ..*connector
                    })
                })
                .collect(),
        })
        .collect();
    for direction in [Direction::Forward, Direction::Backward] {
        let reference = native_expansion(&graph, direction);
        for max_cost in [0, 199, 899, 999, 1000, 1200] {
            let options = SearchOptions {
                max_cost,
                direction,
                keep_predecessors: true,
                ..SearchOptions::default()
            };
            let (actual, frontier) =
                search_coordinate_stage(&graph, &mut workspace, &seeds, &targets, options).unwrap();
            let mut reference_workspace = SearchWorkspace::new();
            let (expected, expected_frontier) = search_coordinate_stage(
                &reference,
                &mut reference_workspace,
                &doubled_seeds,
                &doubled_targets,
                options,
            )
            .unwrap();
            assert_eq!(
                frontier, expected_frontier,
                "{direction:?}, bound {max_cost}"
            );
            assert_eq!(frontier, max_cost < 1000);
            let actual = actual[0].as_ref().unwrap();
            let expected = expected[0].as_ref().unwrap();
            assert_eq!(
                (actual.cost, actual.duration, actual.distance_mm),
                (expected.cost, expected.duration, expected.distance_mm)
            );
            assert_eq!(actual.source_seed_index, expected.source_seed_index / 2);
            assert_eq!(
                actual.target_connector_index,
                expected.target_connector_index / 2
            );
            assert_eq!(
                actual.arcs,
                expected
                    .arcs
                    .iter()
                    .map(|&id| reference.arc(id as usize).reserved)
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                workspace.stats().relaxed_arcs,
                reference_workspace.stats().relaxed_arcs
            );
            assert_eq!(
                workspace.stats().active_label_bytes,
                reference_workspace.stats().active_label_bytes
            );
            assert_eq!(workspace.lanes, 2);
        }
        // The old one-label collapse misses the high-cost direction's bound.
        assert!(
            !search_coordinate_stage(
                &naive,
                &mut SearchWorkspace::new(),
                &seeds,
                &targets,
                SearchOptions {
                    direction,
                    max_cost: 899,
                    ..SearchOptions::default()
                }
            )
            .unwrap()
            .1
        );
    }
    // Ordinary shortest-path queries and unbounded coordinate queries use
    // one lane and discard an incompatible two-lane cache on workspace reuse.
    assert_eq!(
        search_point_to_point(
            &graph,
            &mut workspace,
            &seeds,
            &targets[0],
            SearchOptions::default()
        )
        .unwrap()
        .unwrap()
        .cost,
        200
    );
    assert_eq!(workspace.lanes, 1);
    search_coordinate_stage(
        &graph,
        &mut workspace,
        &seeds,
        &targets,
        SearchOptions::default(),
    )
    .unwrap();
    assert_eq!(workspace.lanes, 1);
}

#[test]
fn bicycle_direction_frontier_controls_coordinate_candidate_priority() {
    let graph = triangle(true);
    let naive = triangle(false);
    let from = Coordinate {
        lat: 52.0,
        lon: 13.0,
    };
    // Nearest way leads only to an unreachable state. The next nearby way is
    // reachable, but native stops trying this component after reaching its
    // cost frontier. Losing the higher-cost bike direction changes the result.
    let to = Coordinate {
        lat: 52.00005,
        lon: 13.002,
    };
    let matching = MatchOptions {
        max_distance_m: 10.0,
        radius_doublings: 0,
        ..MatchOptions::default()
    };
    let options = SearchOptions {
        max_cost: 899,
        ..SearchOptions::default()
    };
    assert!(
        route_coordinates(
            &naive,
            &mut SearchWorkspace::new(),
            from,
            to,
            matching,
            options
        )
        .unwrap()
        .is_some()
    );
    assert!(
        route_coordinates(
            &graph,
            &mut SearchWorkspace::new(),
            from,
            to,
            matching,
            options
        )
        .unwrap()
        .is_none()
    );
    let reference = native_expansion(&graph, Direction::Forward);
    assert!(
        route_coordinates(
            &reference,
            &mut SearchWorkspace::new(),
            from,
            to,
            matching,
            options
        )
        .unwrap()
        .is_none()
    );
}
