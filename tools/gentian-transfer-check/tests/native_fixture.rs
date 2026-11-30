//! Real native OSR + paired Avens fixture, supplied by tools/test-aster-native.py.
use anyhow::{Context, Result, ensure};
use catenary_gentian_transfer_check::{
    footpath_benchmark,
    footpaths::{TransferBackend, TransferOptions},
    timetable, timetable_mmap, transfer_matching,
};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn file_identity(path: &Path, relative: &Path) -> Result<Value> {
    Ok(json!({
        "path": relative.to_string_lossy().replace('\\', "/"),
        "bytes": fs::metadata(path)?.len(),
        "sha256": transfer_matching::sha256_file(path)?,
    }))
}

fn native_files(root: &Path, dir: &Path, output: &mut Vec<Value>) -> Result<()> {
    let mut entries = fs::read_dir(dir)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            native_files(root, &path, output)?;
        } else {
            output.push(file_identity(&path, path.strip_prefix(root)?)?);
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires GENTIAN_NATIVE_FIXTURE_DIR with real osr/ and germany.aster"]
fn native_and_avens_transfer_files_match_across_batch_sizes() -> Result<()> {
    let fixture =
        PathBuf::from(std::env::var_os("GENTIAN_NATIVE_FIXTURE_DIR").context(
            "set GENTIAN_NATIVE_FIXTURE_DIR to tools/test-aster-native.py work directory",
        )?);
    let native = fixture.join("osr");
    let graph = fixture.join("germany.aster");
    ensure!(
        native.join("routing.bin").is_file() && graph.is_file(),
        "native fixture is incomplete"
    );
    let scratch = Scratch(
        std::env::temp_dir().join(format!("gentian-native-transfer-{}", uuid::Uuid::new_v4())),
    );
    fs::create_dir(&scratch.0)?;
    let mut files = Vec::new();
    native_files(&native, &native, &mut files)?;
    let manifest = scratch.0.join("pairing.json");
    fs::write(
        &manifest,
        serde_json::to_vec_pretty(&json!({
            "schema_version": 1,
            "routing": file_identity(&graph, Path::new("germany.aster"))?,
            "native_files": files,
        }))?,
    )?;
    let input = scratch.0.join("stops.json");
    let coordinates = [
        (52.0000, 12.9990),
        (52.0000, 13.0006),
        (52.0000, 13.0034),
        (52.0000, 13.0050),
        (52.0020, 13.0010),
        (51.9980, 13.0010),
        (52.0070, 13.0010),
        (52.0100, 13.0030),
        (52.0110, 13.0020),
        (52.0100, 13.0010),
    ];
    let stops: Vec<_> = coordinates
        .into_iter()
        .enumerate()
        .map(|(i, (lat, lon))| {
            json!({
                "id": format!("fixture/{i}"), "name": format!("Fixture stop {i}"),
                "lat": lat, "lon": lon, "platform_code": "", "route_names": [],
            })
        })
        .collect();
    fs::write(
        &input,
        serde_json::to_vec_pretty(&json!({
            "schema_version": 1, "source": "native street regression fixture", "stops": stops,
        }))?,
    )?;

    let mut reference_hash = None;
    let mut reference_direct_hash = None;
    let mut reference_count = None;
    for (name, backend) in [
        ("osr", TransferBackend::Osr),
        ("avens", TransferBackend::Avens),
    ] {
        for batch in [1, 3] {
            let directory = scratch.0.join(format!("{name}-{batch}"));
            fs::create_dir(&directory)?;
            let scratch_dir = directory.join("scratch");
            fs::create_dir(&scratch_dir)?;
            let output = directory.join("timetable.bin");
            let report = directory.join("report.json");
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
                batch_size: batch,
            };
            footpath_benchmark::run(&input, &output, &report, &options, &scratch_dir)
                .with_context(|| format!("{name} fixture with batch size {batch}"))?;
            let result: Value = serde_json::from_slice(&fs::read(report)?)?;
            assert_eq!(result["complete"], true);
            let hash = result["footpaths_sha256"]
                .as_str()
                .context("missing edge digest")?
                .to_owned();
            let direct_hash = result["direct_edges_sha256"]
                .as_str()
                .context("missing direct-edge digest")?
                .to_owned();
            assert_eq!(
                reference_direct_hash.get_or_insert_with(|| direct_hash.clone()),
                &direct_hash,
                "direct native and Avens edges must agree before closure for {name}/{batch}"
            );
            let count = result["footpaths"].as_u64().context("missing edge count")?;
            ensure!(count > 0, "native fixture produced no transfers");
            assert_eq!(
                reference_hash.get_or_insert_with(|| hash.clone()),
                &hash,
                "native and Avens edges must agree for {name}/{batch}"
            );
            assert_eq!(*reference_count.get_or_insert(count), count);
            let mapped = timetable_mmap::MappedTimetable::open(&output)?;
            let timetable = mapped.view()?;
            assert_eq!(timetable.header().version, timetable::VERSION);
            assert_eq!(timetable.coordinates().len(), coordinates.len());
            assert_eq!(timetable.footpaths_out().len() as u64, count);
            assert_eq!(timetable.footpaths_in().len() as u64, count);
            assert_eq!(
                fs::read_dir(&scratch_dir)?.count(),
                0,
                "all scratch must be removed"
            );
        }
    }
    Ok(())
}
