use super::*;
use crate::{
    Coordinate, MatchOptions, SearchOptions, SearchWorkspace, Seed, Target, match_coordinate,
    search_point_to_point,
};

fn fixture(profile: &str, first: u32, end: u32, reverse: bool) -> Graph {
    let mut data = OwnedData::default();
    let id = |native: u32| if reverse { end - native } else { native };
    data.nodes = (0..=end)
        .map(|index| {
            let native = if reverse { end - index } else { index };
            Node {
                lat: 50.0 + f64::from(native) * 0.001,
                lon: 8.0,
                osr_node: native + 100,
                state: if profile == "foot" { 33 } else { 0 },
                flags: 0x0f00,
                reserved: 97,
            }
        })
        .collect();
    data.partitions = vec![0, end.div_ceil(2), end + 1];
    for native in first..end {
        let segment = data.segments.len() as u32;
        let from = id(native);
        let to = id(native + 1);
        data.segments.push(Segment {
            first_point: data.points.len() as u32,
            point_count: 2,
            way: native + 1000,
            from_osr_node: native + 100,
            to_osr_node: native + 101,
            flags: 7 | 0x0f00,
            cost_speed_mps: if profile == "foot" { 1.2 } else { 4.2 },
            duration_speed_mps: if profile == "foot" { 1.2 } else { 4.2 },
            fixed_cost: u32::from(profile == "foot") * 45,
            reserved: 42,
        });
        for (side, node) in [(0, from), (1, to)] {
            data.points.push(Point {
                lat: data.nodes[node as usize].lat,
                lon: 8.0,
            });
            for roles in [1, 2] {
                data.endpoints.push(Endpoint {
                    segment,
                    node,
                    roles,
                    side,
                });
            }
        }
        for (source, target, flags) in [(from, to, 0x0f00), (to, from, 1 | 0x0f00)] {
            data.arcs.push(Arc {
                source,
                target,
                cost: if profile == "foot" { 100 } else { 30 },
                duration: if profile == "foot" { 90 } else { 25 },
                distance_mm: 111_000,
                segment_id: segment,
                flags,
                reserved: 123,
            });
        }
    }
    let mut metadata = Metadata {
        profile: profile.into(),
        osr_revision: "same-native-source".into(),
        ..Default::default()
    };
    metadata
        .extra
        .insert("native_way_components".into(), true.into());
    metadata.extra.insert("cycling_policy".into(), true.into());
    metadata
        .extra
        .insert("source_sha256".into(), "same-pbf".into());
    Graph::from_data(data, metadata).unwrap()
}

fn output(name: &str) -> Temporary {
    Temporary(std::env::temp_dir().join(format!(
        "aster-shared-{}-{}-{name}",
        std::process::id(),
        NEXT_IDENTITY.fetch_add(1, Ordering::Relaxed)
    )))
}

fn assert_profile(original: &Graph, packed: &Graph) {
    assert_eq!(original.node_count(), packed.node_count());
    assert_eq!(original.arc_count(), packed.arc_count());
    assert_eq!(original.partition_count(), packed.partition_count());
    for id in 0..original.node_count() {
        assert_eq!(original.node(id), packed.node(id));
        assert_eq!(
            original.partition_id(id as u32),
            packed.partition_id(id as u32)
        );
        assert_eq!(
            original.states_for_osr_node(original.node(id).osr_node),
            packed.states_for_osr_node(original.node(id).osr_node)
        );
    }
    for id in 0..original.arc_count() {
        let before = original.arc(id);
        let after = packed.arc(id);
        assert_eq!(
            Arc {
                segment_id: after.segment_id,
                ..before
            },
            after
        );
        let old_segment = original.segment(before.segment_id as usize);
        let new_segment = packed.segment(after.segment_id as usize);
        assert_eq!(old_segment.flags, new_segment.flags);
        assert_eq!(old_segment.fixed_cost, new_segment.fixed_cost);
        assert_eq!(
            old_segment.cost_speed_mps.to_bits(),
            new_segment.cost_speed_mps.to_bits()
        );
        assert_eq!(
            old_segment.duration_speed_mps.to_bits(),
            new_segment.duration_speed_mps.to_bits()
        );
        assert_eq!(old_segment.way, new_segment.way);
        assert_eq!(old_segment.reserved, new_segment.reserved);
        assert!(same_points(
            original.segment_points(before.segment_id as usize),
            packed.segment_points(after.segment_id as usize)
        ));
    }
    let ids: Vec<_> = (0..original.node_count())
        .filter(|&id| !original.outgoing(id as u32).is_empty())
        .collect();
    let from = ids[0] as u32;
    let to = *ids.last().unwrap() as u32;
    let mut workspace = SearchWorkspace::new();
    let source = [Seed {
        node: from,
        ..Default::default()
    }];
    let target = Target {
        connectors: vec![Seed {
            node: to,
            ..Default::default()
        }],
    };
    let before = search_point_to_point(
        original,
        &mut workspace,
        &source,
        &target,
        SearchOptions::default(),
    )
    .unwrap()
    .unwrap();
    let after = search_point_to_point(
        packed,
        &mut workspace,
        &source,
        &target,
        SearchOptions::default(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (before.cost, before.duration, before.distance_mm),
        (after.cost, after.duration, after.distance_mm)
    );
}

#[test]
fn shared_file_preserves_both_profiles_and_exact_geometry_with_smaller_indexes() {
    let foot = fixture("foot", 0, 20, false);
    let bike = fixture("bike", 5, 25, true);
    let path = output("both.aster");
    let old_foot = output("foot-v1.aster");
    let old_bike = output("bike-v1.aster");
    foot.write(&old_foot.0).unwrap();
    bike.write(&old_bike.0).unwrap();
    let sizes = pack_graphs(&path.0, &[&foot, &bike]).unwrap();
    assert_eq!(
        sizes.file_bytes,
        sizes.shared_bytes
            + sizes.overhead_bytes
            + sizes.profiles.iter().map(|p| p.bytes).sum::<u64>()
    );
    assert!(
        sizes.file_bytes
            < std::fs::metadata(&old_foot.0).unwrap().len()
                + std::fs::metadata(&old_bike.0).unwrap().len()
    );
    assert_eq!(sizes.shared_sections["geometry"], 25 * 24);
    assert_eq!(sizes.shared_sections["points"], 26 * 16);
    assert!(sizes.shared_sections["spatial"] < (25 * 2 - 1) * 48);
    assert_eq!(sizes.profiles[0].sections["endpoints"], 20 * 2 * 8);
    assert_eq!(sizes.profiles[1].sections["native_state_ids"], 26 * 4);
    let bundle = GraphBundle::open(&path.0).unwrap();
    assert_eq!(bundle.profiles(), &["foot", "bike"]);
    assert!(Graph::open(&path.0).is_err());
    assert!(Graph::open_profile(&path.0, "car").is_err());
    let shared_foot = bundle.graph("foot").unwrap();
    let shared_bike = bundle.graph("bike").unwrap();
    drop(bundle); // Views retain the one map independently of the owner handle.
    assert_profile(&foot, &shared_foot);
    assert_profile(&bike, &shared_bike);
    assert_eq!(shared_foot.mapped_bytes(), shared_bike.mapped_bytes());
    assert!(shared_bike.states_for_osr_node(999_999).is_empty());
    for id in 0..shared_foot.segment_count() {
        for endpoint in shared_foot.segment_endpoints(id) {
            assert_eq!(endpoint.roles, 3);
        }
    }
    assert_eq!(
        Graph::open_profile(&old_foot.0, "foot")
            .unwrap()
            .node_count(),
        foot.node_count()
    );
    assert!(Graph::open_profile(&old_foot.0, "bike").is_err());
}

#[test]
fn bucket_spatial_matching_preserves_results_and_ignores_other_profile_geometry() {
    let foot = fixture("foot", 0, 20, false);
    let bike = fixture("bike", 5, 25, true);
    let path = output("matching.aster");
    pack_graphs(&path.0, &[&foot, &bike]).unwrap();
    let bundle = GraphBundle::open(&path.0).unwrap();
    let strict = MatchOptions {
        max_distance_m: 80.0,
        radius_doublings: 0,
        ..Default::default()
    };
    for original in [&foot, &bike] {
        let shared = bundle.graph(&original.metadata.profile).unwrap();
        for index in 0..75 {
            let coordinate = Coordinate {
                lat: 50.0 + f64::from(index) / 3000.0,
                lon: 8.0001,
            };
            let before = match_coordinate(original, coordinate, strict).unwrap();
            let after = match_coordinate(&shared, coordinate, strict).unwrap();
            let values = |matched: &crate::MatchedLocation| {
                matched
                    .candidates
                    .iter()
                    .map(|candidate| {
                        (
                            candidate.way,
                            candidate.distance_to_way_m.to_bits(),
                            candidate.roles,
                        )
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(values(&before), values(&after));
            assert_eq!(
                format!("{:?}", before.source_seeds),
                format!("{:?}", after.source_seeds)
            );
            assert_eq!(
                format!("{:?}", before.target.connectors),
                format!("{:?}", after.target.connectors)
            );
        }
    }
    let bicycle = bundle.graph("bike").unwrap();
    let unavailable = match_coordinate(
        &bicycle,
        Coordinate {
            lat: 50.001,
            lon: 8.0,
        },
        strict,
    )
    .unwrap();
    assert!(unavailable.source_seeds.is_empty());
}

#[test]
fn shared_loader_rejects_bad_offsets_codes_buckets_connectors_and_native_indexes_without_panics() {
    let foot = fixture("foot", 0, 20, false);
    let bike = fixture("bike", 5, 25, true);
    let path = output("corruption.aster");
    pack_graphs(&path.0, &[&foot, &bike]).unwrap();
    let original = std::fs::read(&path.0).unwrap();
    let header =
        bytemuck::pod_read_unaligned::<BundleHeader>(&original[..size_of::<BundleHeader>()]);
    let profiles: &[Header] = array(&original, header.sections[0]);
    let spatial: &[SpatialNode] = array(&original, header.sections[3]);
    let leaf = spatial
        .iter()
        .position(|node| node.segment != NO_SEGMENT)
        .unwrap();
    let cases = [
        (16, 1_u64.to_le_bytes().to_vec()),
        (
            header.sections[1].offset as usize,
            u32::MAX.to_le_bytes().to_vec(),
        ),
        (
            header.sections[2].offset as usize,
            f64::NAN.to_le_bytes().to_vec(),
        ),
        (
            header.sections[3].offset as usize + leaf * size_of::<SpatialNode>() + 44,
            u32::MAX.to_le_bytes().to_vec(),
        ),
        (
            header.sections[4].offset as usize,
            u32::MAX.to_le_bytes().to_vec(),
        ),
        (
            profiles[0].sections[8].offset as usize,
            u32::MAX.to_le_bytes().to_vec(),
        ),
        (
            profiles[0].sections[10].offset as usize + 4,
            0_u32.to_le_bytes().to_vec(),
        ),
        (
            profiles[0].sections[12].offset as usize,
            u32::MAX.to_le_bytes().to_vec(),
        ),
    ];
    for (position, replacement) in cases {
        let mut bad = original.clone();
        bad[position..position + replacement.len()].copy_from_slice(&replacement);
        std::fs::write(&path.0, bad).unwrap();
        let result = std::panic::catch_unwind(|| GraphBundle::open(&path.0));
        assert!(result.is_ok(), "loader panicked at {position}");
        assert!(
            result.unwrap().is_err(),
            "loader accepted corruption at {position}"
        );
    }
    for length in [0, 8, size_of::<BundleHeader>() - 1, original.len() - 1] {
        std::fs::write(&path.0, &original[..length]).unwrap();
        assert!(GraphBundle::open(&path.0).is_err());
    }
}

#[test]
fn packing_rejects_mixed_snapshots_and_duplicate_profile_names() {
    let foot = fixture("foot", 0, 20, false);
    let mut bike = fixture("bike", 5, 25, true);
    let path = output("invalid.aster");
    assert!(pack_graphs(&path.0, &[&foot, &foot]).is_err());
    bike.metadata
        .extra
        .insert("source_sha256".into(), "different-pbf".into());
    assert!(pack_graphs(&path.0, &[&foot, &bike]).is_err());
    assert!(!path.0.exists());
}

#[test]
fn packing_keeps_parallel_identical_segments_and_rejects_conflicting_native_ids() {
    let original = fixture("foot", 0, 4, false);
    let Backing::Owned(mut data) = original.backing else {
        unreachable!()
    };
    let duplicate = data.segments.len() as u32;
    data.segments.push(data.segments[0]);
    data.arcs.push(Arc {
        cost: 7,
        segment_id: duplicate,
        ..data.arcs[0]
    });
    let attachments: Vec<_> = data
        .endpoints
        .iter()
        .filter(|e| e.segment == 0)
        .map(|e| Endpoint {
            segment: duplicate,
            ..*e
        })
        .collect();
    data.endpoints.extend(attachments);
    let foot = Graph::from_data(*data, original.metadata).unwrap();
    let mut bike = fixture("bike", 0, 4, false);
    let path = output("parallel.aster");
    pack_graphs(&path.0, &[&foot, &bike]).unwrap();
    let bundle = GraphBundle::open(&path.0).unwrap();
    let shared = bundle.graph("foot").unwrap();
    assert_eq!(shared.segment_count(), 5);
    assert_profile(&foot, &shared);
    let original_bytes = std::fs::read(&path.0).unwrap();
    let Backing::Owned(data) = &mut bike.backing else {
        unreachable!()
    };
    data.nodes[0].lat += 0.01;
    assert!(pack_graphs(&path.0, &[&foot, &bike]).is_err());
    assert_eq!(std::fs::read(&path.0).unwrap(), original_bytes);
}

#[test]
fn empty_and_single_profile_shared_files_round_trip() {
    let graph = Graph::from_parts(vec![], vec![], vec![0]).unwrap();
    let path = output("empty.aster");
    pack_graphs(&path.0, &[&graph]).unwrap();
    let mapped = Graph::open(&path.0).unwrap();
    assert_eq!(mapped.node_count(), 0);
    assert!(mapped.states_for_osr_node(0).is_empty());
    let second = output("empty-copy.aster");
    mapped.write(&second.0).unwrap();
    assert_eq!(Graph::open(&second.0).unwrap().segment_count(), 0);
}
