//! Offline conversion of the pinned native OSR export into Aster's layout.

use std::fs;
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
    let bytes = fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    let size = std::mem::size_of::<T>();
    ensure!(size > 0, "zero-sized interchange records are unsupported");
    ensure!(
        bytes.len() % size == 0,
        "truncated record in {}",
        path.display()
    );
    Ok(bytes
        .chunks_exact(size)
        .map(bytemuck::pod_read_unaligned::<T>)
        .collect())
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
    let nodes: Vec<Node> = read_records(input.join("nodes.bin"))?;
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
    let mut data = OwnedData::default();
    data.nodes = order.iter().map(|&old| nodes[old as usize]).collect();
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

    #[test]
    fn permutation_remaps_edges_and_rejects_duplicates() {
        let dir = std::env::temp_dir().join(format!("aster-import-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fn array<T: Pod>(dir: &Path, name: &str, values: &[T]) {
            fs::File::create(dir.join(name))
                .unwrap()
                .write_all(bytemuck::cast_slice(values))
                .unwrap();
        }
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
}
