//! Offline conversion of the pinned native OSR export into Aster's layout.

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use bytemuck::Pod;

use super::graph::{
    Arc, Endpoint, FORMAT_VERSION, Graph, Metadata, Node, OwnedData, Point, Segment,
};

#[derive(Clone, Debug)]
pub enum Ordering {
    /// Actual upstream IFC adapter outputs. `order[new_id] = old_id`.
    InertialFlowCutter { order: PathBuf, partitions: PathBuf },
    /// Benchmark control: original OSR export order, same CSR/label machinery.
    Identity { partition_size: usize },
}

/// Read a headerless little-endian interchange array. No Rust serialization or
/// C++ ABI-dependent padding is accepted; native record sizes are fixed.
pub fn read_records<T: Pod>(path: impl AsRef<Path>) -> Result<Vec<T>> {
    ensure!(
        cfg!(target_endian = "little"),
        "interchange requires a little-endian host"
    );
    let path = path.as_ref();
    let size = std::mem::size_of::<T>();
    ensure!(size > 0, "zero-sized interchange records are unsupported");
    let mut file = fs::File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let bytes = usize::try_from(file.metadata()?.len()).context("interchange array too large")?;
    ensure!(bytes % size == 0, "truncated record in {}", path.display());
    // Read directly into aligned records. A countrywide arc or geometry array
    // can be several GiB; retaining a second byte buffer doubles its peak RAM.
    let mut records = Vec::new();
    records
        .try_reserve_exact(bytes / size)
        .with_context(|| format!("allocating records for {}", path.display()))?;
    records.resize(bytes / size, T::zeroed());
    file.read_exact(bytemuck::cast_slice_mut(&mut records))
        .with_context(|| format!("reading {}", path.display()))?;
    ensure!(
        file.read(&mut [0_u8])? == 0,
        "interchange array changed while reading {}",
        path.display()
    );
    Ok(records)
}

/// Import one static profile. Partitioning happens once offline; runtime
/// queries load the resulting order and never run IFC themselves.
pub fn import_osr_export(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    ordering: Ordering,
) -> Result<Graph> {
    let input = input.as_ref();
    let mut metadata: Metadata = serde_json::from_slice(&fs::read(input.join("metadata.json"))?)?;
    ensure!(
        metadata.format_version == FORMAT_VERSION,
        "unsupported native export version"
    );
    ensure!(
        matches!(metadata.profile.as_str(), "foot" | "bike"),
        "only static foot and BikeFast exports are supported"
    );
    let mut nodes: Vec<Node> = read_records(input.join("nodes.bin"))?;
    let mut arcs: Vec<Arc> = read_records(input.join("arcs.bin"))?;
    let segments: Vec<Segment> = read_records(input.join("segments.bin"))?;
    let points: Vec<Point> = read_records(input.join("points.bin"))?;
    let mut endpoints: Vec<Endpoint> = read_records(input.join("endpoints.bin"))?;
    ensure!(nodes.len() < u32::MAX as usize, "too many routing states");
    let n = nodes.len();
    let (order, partitions) = match ordering {
        Ordering::InertialFlowCutter { order, partitions } => {
            let ids: Vec<u32> = read_records(&order)?;
            let offsets: Vec<u32> = read_records(&partitions)?;
            let sidecar = order
                .parent()
                .context("IFC order has no parent directory")?
                .join("metadata.json");
            let provenance: serde_json::Value = serde_json::from_slice(
                &fs::read(&sidecar)
                    .with_context(|| format!("reading IFC provenance {}", sidecar.display()))?,
            )?;
            ensure!(
                provenance["format_version"] == 1
                    && provenance["ifc_revision"] == "f3730a164dfd2731914a51a5be791a22e8265f72"
                    && provenance["algorithm"]
                        == "accelerated-inertial-flow-cutter-recursive-separators"
                    && provenance["order_direction"] == "new_to_old"
                    && provenance["node_count"].as_u64() == Some(n as u64),
                "order must come from the pinned Aster InertialFlowCutter adapter for this node count"
            );
            metadata.ordering = "inertial-flow-cutter".into();
            metadata.partition_kind = "recursive-components-and-separators".into();
            metadata.ifc_revision = Some("f3730a164dfd2731914a51a5be791a22e8265f72".into());
            // The sidecar records leaf size, cut parameters and actual build
            // revision; retain it for reproducible benchmark provenance.
            metadata.extra.insert("partitioner".into(), provenance);
            (ids, offsets)
        }
        Ordering::Identity { partition_size } => {
            ensure!(partition_size > 0, "partition size must be positive");
            metadata.ordering = "identity".into();
            metadata.partition_kind = "fixed-size-control-blocks".into();
            metadata.ifc_revision = None;
            let mut partitions: Vec<u32> =
                (0..n).step_by(partition_size).map(|x| x as u32).collect();
            partitions.push(n as u32);
            ((0..n as u32).collect(), partitions)
        }
    };
    ensure!(
        order.len() == n,
        "permutation length does not match exported nodes"
    );
    let mut inverse = vec![u32::MAX; n];
    for (new, &old) in order.iter().enumerate() {
        ensure!(
            (old as usize) < n && inverse[old as usize] == u32::MAX,
            "invalid or duplicate node in IFC permutation"
        );
        inverse[old as usize] = new as u32;
    }
    drop(order);
    for arc in &mut arcs {
        ensure!(
            (arc.source as usize) < n && (arc.target as usize) < n,
            "exported arc node out of range"
        );
        arc.source = inverse[arc.source as usize];
        arc.target = inverse[arc.target as usize];
    }
    for endpoint in &mut endpoints {
        ensure!(
            (endpoint.node as usize) < n,
            "exported endpoint node out of range"
        );
        endpoint.node = inverse[endpoint.node as usize];
    }
    // Every edge/attachment now uses new IDs. Apply old->new cycles in place,
    // consuming the inverse permutation instead of retaining two node arrays.
    for at in 0..n {
        while inverse[at] as usize != at {
            let destination = inverse[at] as usize;
            nodes.swap(at, destination);
            inverse.swap(at, destination);
        }
    }
    drop(inverse);
    let mut data = OwnedData::default();
    data.nodes = nodes;
    data.arcs = arcs;
    data.partitions = partitions;
    data.segments = segments;
    data.points = points;
    data.endpoints = endpoints;
    let graph = Graph::from_data(data, metadata)?;
    graph.write(output)?;
    Ok(graph)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    use crate::{
        Algorithm, Direction, SearchOptions, SearchWorkspace, Seed, Target, search_one_to_many,
        search_point_to_point,
    };

    fn array<T: Pod>(dir: &Path, name: &str, values: &[T]) {
        fs::File::create(dir.join(name))
            .unwrap()
            .write_all(bytemuck::cast_slice(values))
            .unwrap();
    }

    #[test]
    fn permutation_remaps_edges_and_rejects_duplicates() {
        let dir = std::env::temp_dir().join(format!("aster-import-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("metadata.json"),
            r#"{"format_version":1,"profile":"foot","speed_mps":1.2}"#,
        )
        .unwrap();
        array(
            &dir,
            "nodes.bin",
            &[
                Node {
                    osr_node: 10,
                    ..Default::default()
                },
                Node {
                    osr_node: 20,
                    ..Default::default()
                },
            ],
        );
        array(
            &dir,
            "arcs.bin",
            &[Arc {
                source: 0,
                target: 1,
                cost: 7,
                ..Default::default()
            }],
        );
        for name in ["segments.bin", "points.bin", "endpoints.bin"] {
            fs::write(dir.join(name), []).unwrap();
        }
        let order_dir = dir.join("order");
        fs::create_dir(&order_dir).unwrap();
        fs::write(order_dir.join("metadata.json"), r#"{"format_version":1,"ifc_revision":"f3730a164dfd2731914a51a5be791a22e8265f72","algorithm":"accelerated-inertial-flow-cutter-recursive-separators","order_direction":"new_to_old","node_count":2}"#).unwrap();
        array(&order_dir, "order.u32", &[1_u32, 0]);
        array(&order_dir, "partitions.u32", &[0_u32, 1, 2]);
        let ordering = Ordering::InertialFlowCutter {
            order: order_dir.join("order.u32"),
            partitions: order_dir.join("partitions.u32"),
        };
        let graph = import_osr_export(&dir, dir.join("out.aster"), ordering.clone()).unwrap();
        assert_eq!(graph.node(0).osr_node, 20);
        assert_eq!((graph.arc(0).source, graph.arc(0).target), (1, 0));
        array(&order_dir, "order.u32", &[0_u32, 0]);
        assert!(import_osr_export(&dir, dir.join("bad.aster"), ordering).is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn countrywide_permutation_keeps_cross_partition_routes_and_disconnected_states() {
        let dir = std::env::temp_dir().join(format!("aster-country-import-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("order")).unwrap();
        fs::write(
            dir.join("metadata.json"),
            r#"{"format_version":1,"profile":"foot","speed_mps":1.2}"#,
        )
        .unwrap();
        let nodes: Vec<_> = (0..8)
            .map(|id| Node {
                lat: 50.0 + f64::from(id) * 0.1,
                lon: 8.0 + f64::from(id) * 0.1,
                osr_node: 1000 + id,
                ..Default::default()
            })
            .collect();
        let pairs = [(0, 1), (1, 2), (2, 3), (4, 5)];
        let mut arcs = Vec::new();
        let mut segments = Vec::new();
        let mut points = Vec::new();
        let mut endpoints = Vec::new();
        for (id, &(source, target)) in pairs.iter().enumerate() {
            let id = id as u32;
            arcs.push(Arc {
                source,
                target,
                cost: 30_000 + id,
                duration: 40_000 + id,
                segment_id: id,
                ..Default::default()
            });
            segments.push(Segment {
                first_point: id * 2,
                point_count: 2,
                way: 2000 + id,
                from_osr_node: 1000 + source,
                to_osr_node: 1000 + target,
                flags: 5,
                cost_speed_mps: 1.2,
                duration_speed_mps: 1.2,
                ..Default::default()
            });
            for (side, node) in [(0, source), (1, target)] {
                points.push(Point {
                    lat: nodes[node as usize].lat,
                    lon: nodes[node as usize].lon,
                });
                endpoints.push(Endpoint {
                    segment: id,
                    node,
                    roles: if side == 0 { 2 } else { 1 },
                    side,
                });
            }
        }
        // Keep a directed parallel edge as well as the disconnected 4->5
        // component and isolated 6/7 states. No component may be discarded.
        arcs.push(Arc {
            cost: 50_000,
            duration: 60_000,
            ..arcs[0]
        });
        array(&dir, "nodes.bin", &nodes);
        array(&dir, "arcs.bin", &arcs);
        array(&dir, "segments.bin", &segments);
        array(&dir, "points.bin", &points);
        array(&dir, "endpoints.bin", &endpoints);
        let order = dir.join("order");
        fs::write(order.join("metadata.json"), r#"{"format_version":1,"ifc_revision":"f3730a164dfd2731914a51a5be791a22e8265f72","algorithm":"accelerated-inertial-flow-cutter-recursive-separators","order_direction":"new_to_old","node_count":8}"#).unwrap();
        // Three permutation cycles (3, 3 and 2 states) with unequal partitions.
        let permutation = [2_u32, 0, 1, 5, 3, 4, 7, 6];
        let inverse = [1_u32, 2, 0, 4, 5, 3, 7, 6];
        array(&order, "order.u32", &permutation);
        array(&order, "partitions.u32", &[0_u32, 2, 5, 8]);
        let identity = import_osr_export(
            &dir,
            dir.join("identity.aster"),
            Ordering::Identity { partition_size: 2 },
        )
        .unwrap();
        drop(
            import_osr_export(
                &dir,
                dir.join("country.aster"),
                Ordering::InertialFlowCutter {
                    order: order.join("order.u32"),
                    partitions: order.join("partitions.u32"),
                },
            )
            .unwrap(),
        );
        let country = Graph::open(dir.join("country.aster")).unwrap();
        assert_eq!((country.node_count(), country.arc_count()), (8, 5));
        for (new, &old) in permutation.iter().enumerate() {
            assert_eq!(country.node(new), nodes[old as usize]);
        }
        for id in 0..segments.len() {
            let expected = &endpoints[id * 2..id * 2 + 2];
            for endpoint in country.segment_endpoints(id) {
                let old = expected.iter().find(|e| e.side == endpoint.side).unwrap();
                assert_eq!(endpoint.node, inverse[old.node as usize]);
            }
            assert_eq!(country.segment_points(id), &points[id * 2..id * 2 + 2]);
        }
        assert_eq!(
            country.endpoints_for_osr_match(2001, 1002, true),
            vec![inverse[2]]
        );
        let seed = |node| Seed {
            node,
            ..Default::default()
        };
        let target = |node| Target {
            connectors: vec![seed(node)],
        };
        let mut original_workspace = SearchWorkspace::new();
        let mut reordered_workspace = SearchWorkspace::new();
        for direction in [Direction::Forward, Direction::Backward] {
            for source in 0..8 {
                let options = SearchOptions {
                    direction,
                    keep_predecessors: true,
                    ..Default::default()
                };
                let expected = search_one_to_many(
                    &identity,
                    &mut original_workspace,
                    &[seed(source as u32)],
                    &(0..8).map(target).collect::<Vec<_>>(),
                    options,
                )
                .unwrap();
                let actual = search_one_to_many(
                    &country,
                    &mut reordered_workspace,
                    &[seed(inverse[source])],
                    &inverse.iter().copied().map(target).collect::<Vec<_>>(),
                    options,
                )
                .unwrap();
                for (destination, (expected, actual)) in expected.iter().zip(&actual).enumerate() {
                    assert_eq!(
                        expected.as_ref().map(|r| (r.cost, r.duration)),
                        actual.as_ref().map(|r| (r.cost, r.duration))
                    );
                    if let (Some(expected), Some(actual)) = (expected, actual) {
                        let native_path = |graph: &Graph, ids: &[u32]| {
                            ids.iter()
                                .map(|&id| {
                                    let arc = graph.arc(id as usize);
                                    (
                                        graph.node(arc.source as usize).osr_node,
                                        graph.node(arc.target as usize).osr_node,
                                    )
                                })
                                .collect::<Vec<_>>()
                        };
                        assert_eq!(
                            native_path(&identity, &expected.arcs),
                            native_path(&country, &actual.arcs)
                        );
                    }
                    let astar = search_point_to_point(
                        &country,
                        &mut reordered_workspace,
                        &[seed(inverse[source])],
                        &target(inverse[destination]),
                        SearchOptions {
                            algorithm: Algorithm::AStar,
                            ..options
                        },
                    )
                    .unwrap();
                    assert_eq!(
                        actual.as_ref().map(|r| (r.cost, r.duration)),
                        astar.as_ref().map(|r| (r.cost, r.duration))
                    );
                }
            }
        }
        let long = search_point_to_point(
            &country,
            &mut reordered_workspace,
            &[seed(inverse[0])],
            &target(inverse[3]),
            SearchOptions::default(),
        )
        .unwrap()
        .unwrap();
        assert_eq!((long.cost, long.duration), (90_003, 120_003));
        drop(country);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn direct_record_reads_reject_truncation_and_accept_empty_arrays() {
        let path = std::env::temp_dir().join(format!("aster-record-read-{}", std::process::id()));
        fs::write(&path, [0_u8; 3]).unwrap();
        assert!(read_records::<u32>(&path).is_err());
        fs::write(&path, []).unwrap();
        assert!(read_records::<u32>(&path).unwrap().is_empty());
        fs::write(&path, bytemuck::cast_slice(&[12_u64, 34, 56])).unwrap();
        assert_eq!(read_records::<u64>(&path).unwrap(), vec![12, 34, 56]);
        fs::remove_file(path).unwrap();
    }
}
