//! Cross-module regressions for the public loader and coordinate-query APIs.

use std::path::PathBuf;

use super::graph::{Arc, Endpoint, Graph, Metadata, Node, OwnedData, Point, Segment};
use super::import::read_records;
use super::matching::{
    Coordinate, MatchOptions, match_coordinate, route_coordinates, route_coordinates_one_to_many,
};
use super::search::{Algorithm, Direction, SearchOptions, SearchWorkspace};

fn coordinate(lon: f64) -> Coordinate {
    Coordinate { lat: 0.0, lon }
}

fn street(points: &[f64], directions: u32) -> Graph {
    let nodes: Vec<_> = points
        .iter()
        .enumerate()
        .map(|(i, &lon)| Node {
            lat: 0.0,
            lon,
            osr_node: i as u32,
            ..Default::default()
        })
        .collect();
    let mut data = OwnedData::default();
    data.nodes = nodes;
    data.partitions = (0..=points.len() as u32).collect();
    for i in 0..points.len() - 1 {
        let id = i as u32;
        if directions & 1 != 0 {
            data.arcs.push(Arc {
                source: id,
                target: id + 1,
                cost: 111,
                duration: 111,
                distance_mm: 111_000,
                segment_id: id,
                ..Default::default()
            });
        }
        if directions & 2 != 0 {
            data.arcs.push(Arc {
                source: id + 1,
                target: id,
                cost: 111,
                duration: 111,
                distance_mm: 111_000,
                segment_id: id,
                flags: 1,
                ..Default::default()
            });
        }
        data.points.extend([
            Point {
                lat: 0.0,
                lon: points[i],
            },
            Point {
                lat: 0.0,
                lon: points[i + 1],
            },
        ]);
        data.segments.push(Segment {
            first_point: id * 2,
            point_count: 2,
            way: 7,
            from_osr_node: id,
            to_osr_node: id + 1,
            flags: directions | 4,
            cost_speed_mps: 1.0,
            duration_speed_mps: 1.0,
            ..Default::default()
        });
        data.endpoints.extend([
            Endpoint {
                segment: id,
                node: id,
                roles: ((directions & 1) << 1) | ((directions & 2) >> 1),
                side: 0,
            },
            Endpoint {
                segment: id,
                node: id + 1,
                roles: directions,
                side: 1,
            },
        ]);
    }
    Graph::from_data(data, Metadata::default()).unwrap()
}

#[test]
fn partial_routes_cross_segment_boundaries_with_directed_backward_parity() {
    let graph = street(&[0.0, 0.001, 0.002], 1);
    let mut workspace = SearchWorkspace::new();
    let from = coordinate(0.00025);
    let to = coordinate(0.00175);
    let options = SearchOptions {
        keep_predecessors: true,
        ..Default::default()
    };
    let forward = route_coordinates(
        &graph,
        &mut workspace,
        from,
        to,
        MatchOptions::default(),
        options,
    )
    .unwrap()
    .unwrap();
    assert_eq!((forward.cost, forward.duration), (166, 166));
    assert!((166_000..168_000).contains(&forward.distance_mm));
    let reverse = route_coordinates(
        &graph,
        &mut workspace,
        to,
        from,
        MatchOptions::default(),
        SearchOptions {
            direction: Direction::Backward,
            ..options
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (reverse.cost, reverse.duration),
        (forward.cost, forward.duration)
    );
    let astar = route_coordinates(
        &graph,
        &mut workspace,
        from,
        to,
        MatchOptions::default(),
        SearchOptions {
            algorithm: Algorithm::AStar,
            ..options
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (astar.cost, astar.duration),
        (forward.cost, forward.duration)
    );
    let many = route_coordinates_one_to_many(
        &graph,
        &mut workspace,
        to,
        &[from, coordinate(0.00125)],
        MatchOptions::default(),
        options,
    )
    .unwrap();
    assert!(many.iter().all(Option::is_none));
}

#[test]
fn duration_filter_applies_to_the_cheapest_of_direct_and_network_routes() {
    let nodes = vec![
        Node {
            lon: 0.0,
            osr_node: 0,
            ..Default::default()
        },
        Node {
            lon: 0.001,
            osr_node: 1,
            ..Default::default()
        },
        Node {
            lat: 0.001,
            lon: 0.0005,
            osr_node: 2,
            ..Default::default()
        },
    ];
    let mut data = OwnedData::default();
    data.nodes = nodes;
    data.arcs = vec![
        Arc {
            source: 0,
            target: 1,
            cost: 111,
            duration: 111,
            segment_id: 0,
            ..Default::default()
        },
        Arc {
            source: 0,
            target: 2,
            cost: 1,
            duration: 1000,
            ..Default::default()
        },
        Arc {
            source: 2,
            target: 1,
            cost: 1,
            duration: 1000,
            ..Default::default()
        },
    ];
    data.partitions = vec![0, 1, 3];
    data.segments = vec![Segment {
        first_point: 0,
        point_count: 2,
        way: 0,
        from_osr_node: 0,
        to_osr_node: 1,
        flags: 7,
        cost_speed_mps: 1.0,
        duration_speed_mps: 1.0,
        ..Default::default()
    }];
    data.points = vec![
        Point { lat: 0.0, lon: 0.0 },
        Point {
            lat: 0.0,
            lon: 0.001,
        },
    ];
    data.endpoints = vec![
        Endpoint {
            segment: 0,
            node: 0,
            roles: 3,
            side: 0,
        },
        Endpoint {
            segment: 0,
            node: 1,
            roles: 3,
            side: 1,
        },
    ];
    let graph = Graph::from_data(data, Metadata::default()).unwrap();
    let mut workspace = SearchWorkspace::new();
    let result = route_coordinates(
        &graph,
        &mut workspace,
        coordinate(0.0),
        coordinate(0.001),
        MatchOptions::default(),
        SearchOptions::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!((result.cost, result.duration), (2, 2000));
    let limited = route_coordinates(
        &graph,
        &mut workspace,
        coordinate(0.0),
        coordinate(0.001),
        MatchOptions::default(),
        SearchOptions {
            max_duration: Some(200),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        limited.is_none(),
        "a costlier direct route must not replace the filtered optimum"
    );
}

#[test]
fn antimeridian_projection_preserves_native_endpoint_routes() {
    let graph = street(&[179.999, -179.999], 3);
    let mut workspace = SearchWorkspace::new();
    let matched = match_coordinate(&graph, coordinate(180.0), MatchOptions::default()).unwrap();
    assert_eq!(matched.candidates.len(), 1);
    assert!(matched.candidates[0].distance_to_way_m < 0.01);
    assert!((220.0..224.0).contains(&matched.candidates[0].segment_length_m));
    let route = route_coordinates(
        &graph,
        &mut workspace,
        coordinate(179.9995),
        coordinate(-179.9995),
        MatchOptions::default(),
        SearchOptions::default(),
    )
    .unwrap()
    .unwrap();
    // Native-style coordinate routing connects through graph endpoints; it
    // does not add a direct path between two positions inside one segment.
    assert_eq!(route.cost, 221);
    assert!((220_000..224_000).contains(&route.distance_mm));
}

#[test]
fn stationary_query_uses_native_proximity_cost_on_a_backward_only_segment() {
    let graph = street(&[0.0, 0.001], 2);
    let mut workspace = SearchWorkspace::new();
    let point = coordinate(0.0005);
    for algorithm in [Algorithm::Dijkstra, Algorithm::AStar] {
        let route = route_coordinates(
            &graph,
            &mut workspace,
            point,
            point,
            MatchOptions::default(),
            SearchOptions {
                algorithm,
                ..Default::default()
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!((route.cost, route.duration, route.distance_mm), (60, 60, 0));
    }
}

struct TemporaryFile(PathBuf);

impl Drop for TemporaryFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn temporary(graph: &Graph, suffix: &str) -> TemporaryFile {
    TemporaryFile(std::env::temp_dir().join(format!(
        "aster-integration-{}-{}-{suffix}",
        std::process::id(),
        graph.identity()
    )))
}

#[test]
fn corrupted_mmap_indices_and_geometry_are_errors_without_panics() {
    let graph = street(&[0.0, 0.001, 0.002], 3);
    let path = temporary(&graph, "corruption.bin");
    graph.write(&path.0).unwrap();
    let original = std::fs::read(&path.0).unwrap();
    // The v1 header has 32 fixed bytes followed by (offset, length) u64 pairs.
    let section = |index: usize| {
        let at = 32 + index * 16;
        u64::from_le_bytes(original[at..at + 8].try_into().unwrap()) as usize
    };
    let cases = [
        (section(1), f64::NAN.to_le_bytes().to_vec()),
        (section(5), u32::MAX.to_le_bytes().to_vec()),
        (section(6) + 4, u32::MAX.to_le_bytes().to_vec()),
        (section(8), u32::MAX.to_le_bytes().to_vec()),
        (section(10) + 4, u32::MAX.to_le_bytes().to_vec()),
        (section(12) + 32, 0u32.to_le_bytes().to_vec()),
        (section(13), u32::MAX.to_le_bytes().to_vec()),
        (24, f64::INFINITY.to_le_bytes().to_vec()),
        (32 + 9 * 16, u64::MAX.to_le_bytes().to_vec()),
    ];
    for (at, replacement) in cases {
        let mut bytes = original.clone();
        bytes[at..at + replacement.len()].copy_from_slice(&replacement);
        std::fs::write(&path.0, bytes).unwrap();
        let result = std::panic::catch_unwind(|| Graph::open(&path.0));
        assert!(
            result.is_ok(),
            "loader panicked for corrupted bytes at {at}"
        );
        assert!(
            result.unwrap().is_err(),
            "loader accepted corrupted bytes at {at}"
        );
    }
}

#[test]
fn zero_sized_interchange_records_are_rejected_without_panicking() {
    let graph = street(&[0.0, 0.001], 3);
    let path = temporary(&graph, "empty-record.bin");
    std::fs::write(&path.0, []).unwrap();
    let result = std::panic::catch_unwind(|| read_records::<()>(&path.0));
    assert!(result.is_ok());
    assert!(result.unwrap().is_err());
}
