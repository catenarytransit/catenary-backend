//! Actual native platform extraction/matching followed by both transfer engines.
use anyhow::{Context, Result, ensure};
use catenary_gentian_transfer_check::{
    footpath_benchmark,
    footpaths::{TransferBackend, TransferOptions},
    routing_common::route_manager::PlatformStopMeta,
    timetable::{Coordinate, LocationIdx, TimetableOwned},
    timetable_mmap::MappedTimetable,
    transfer_matching,
};
use osr_ffi::ffi;
use serde_json::Value;
use std::{fs, path::PathBuf};

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
#[ignore = "requires GENTIAN_PLATFORM_FIXTURE_DIR prepared from testdata/platform-levels.osm"]
fn real_platform_levels_survive_preparation_and_transfer_compilation() -> Result<()> {
    let fixture = PathBuf::from(std::env::var_os("GENTIAN_PLATFORM_FIXTURE_DIR").context(
        "prepare testdata/platform-levels.osm with benchmarks/gentian-avens/prepare.py",
    )?);
    let native = fixture.join("osr");
    let graph = fixture.join("region.aster");
    let manifest = fixture.join("manifest.json");
    let input = fixture.join("stops.json");
    ensure!(
        native.join("platform_ref_index.bin").is_file(),
        "fixture was extracted without --with_platforms=true"
    );
    let scratch = Scratch(
        std::env::temp_dir().join(format!("gentian-real-platform-{}", uuid::Uuid::new_v4())),
    );
    fs::create_dir(&scratch.0)?;
    let decoded: Value = serde_json::from_slice(&fs::read(&input)?)?;
    let stops = decoded["stops"]
        .as_array()
        .context("fixture stop array missing")?;
    ensure!(stops.len() == 4, "expected the four native platform stops");
    let mut tt = TimetableOwned::empty(20_000, 1);
    let mut metadata = Vec::new();
    for stop in stops {
        let id = tt.add_string(stop["id"].as_str().context("stop id missing")?)?;
        let name = tt.add_string(stop["name"].as_str().context("stop name missing")?)?;
        tt.location_id.push(id);
        tt.location_name.push(name);
        tt.coordinates.push(Coordinate {
            lat: stop["lat"].as_f64().context("latitude missing")? as f32,
            lon: stop["lon"].as_f64().context("longitude missing")? as f32,
        });
        metadata.push(PlatformStopMeta {
            platform_code: stop["platform_code"]
                .as_str()
                .context("platform code missing")?
                .to_owned(),
            route_names: vec![],
        });
    }
    let router = ffi::open_router_with_options(
        native.to_str().context("non-UTF8 native path")?,
        &ffi::RouterOpenOptions {
            metadata_load_mode: ffi::MetadataLoadMode::MmapPrivate,
        },
    )?;
    let matches = transfer_matching::prepare(
        router.as_ref().context("null native router")?,
        &tt,
        &metadata,
        &scratch.0,
        64 * 1024,
    )?;
    assert_eq!(matches.stats.platform_matched_stops, 4);
    for (i, expected) in [1.0, 1.0, 0.0, 0.0].into_iter().enumerate() {
        let matched = matches.read(i as u32)?;
        assert!(
            matched.coordinate.has_level,
            "native platform matcher must resolve every level"
        );
        assert_eq!(matched.coordinate.level, expected);
        if expected == 1.0 {
            assert_eq!(matched.origin.level_codes, vec![37]);
            assert_eq!(matched.destination.level_codes, vec![37]);
        }
    }
    drop(matches);
    drop(router);

    let mut reference_hash = None;
    let mut reference_direct_hash = None;
    let mut reference_bytes = None;
    for (name, backend) in [
        ("osr", TransferBackend::Osr),
        ("avens", TransferBackend::Avens),
    ] {
        let output = scratch.0.join(format!("{name}.bin"));
        let report = scratch.0.join(format!("{name}.json"));
        let scratch_dir = scratch.0.join(format!("{name}-scratch"));
        fs::create_dir(&scratch_dir)?;
        let options = TransferOptions {
            backend,
            osr_dir: &native,
            avens_graph: Some(&graph),
            avens_manifest: Some(&manifest),
            max_seconds: 900,
            candidate_meters: 1200.0,
            footpath_memory_mib: 1,
            matching_memory_mib: 1,
            routing_memory_mib: 1,
            batch_size: 2,
        };
        footpath_benchmark::run(&input, &output, &report, &options, &scratch_dir)?;
        let result: Value = serde_json::from_slice(&fs::read(&report)?)?;
        assert_eq!(
            result["transfer"]["preparation"]["platform_matched_stops"],
            4
        );
        assert_eq!(
            result["footpaths"], 4,
            "unconnected floors must remain disconnected"
        );
        let hash = result["footpaths_sha256"]
            .as_str()
            .context("missing edge hash")?
            .to_owned();
        let direct_hash = result["direct_edges_sha256"]
            .as_str()
            .context("missing direct-edge hash")?
            .to_owned();
        assert_eq!(
            reference_direct_hash.get_or_insert_with(|| direct_hash.clone()),
            &direct_hash
        );
        assert_eq!(reference_hash.get_or_insert_with(|| hash.clone()), &hash);
        let bytes = fs::read(&output)?;
        assert_eq!(reference_bytes.get_or_insert_with(|| bytes.clone()), &bytes);
        let mapped = MappedTimetable::open(&output)?;
        let view = mapped.view()?;
        // All distinct stops are at least ~68m apart, well beyond OSR's 8m
        // proximity shortcut. Upper platforms require the >350s detour; using
        // the overlapping ground route would incorrectly take <250s.
        for (from, target) in [(0, 1), (1, 0)] {
            let edges = view.footpaths_from(LocationIdx(from));
            assert_eq!(edges.len(), 1);
            assert_eq!(edges[0].target(), LocationIdx(target));
            assert!(
                edges[0].seconds() > 350,
                "upper platform route used the wrong floor"
            );
        }
        for (from, target) in [(2, 3), (3, 2)] {
            let edges = view.footpaths_from(LocationIdx(from));
            assert_eq!(edges.len(), 1);
            assert_eq!(edges[0].target(), LocationIdx(target));
            assert!(edges[0].seconds() < 100);
        }
        assert_eq!(fs::read_dir(scratch_dir)?.count(), 0);
    }
    Ok(())
}
