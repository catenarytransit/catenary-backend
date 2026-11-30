//! Database-free experiment of Gentian's real transfer compilation stage.
//! Schedule ingestion and complete timetable peak RSS are deliberately outside
//! this benchmark; the full compiler uses these same routing and sort modules.
use super::{footpath_runs::FootpathRuns, footpaths, transfer_matching};
use anyhow::{Context, Result, ensure};
use catenary::routing_common::route_manager::PlatformStopMeta;
use catenary::routing_common::timetable::{
    Coordinate, DEFAULT_TRANSFER_SECONDS, LocationIdx, SourceIdx, TimetableOwned, VERSION,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::path::Path;
use std::time::Instant;

#[derive(Deserialize)]
struct Input {
    stops: Vec<Stop>,
}
#[derive(Deserialize)]
struct Stop {
    id: String,
    #[serde(default)]
    name: String,
    lat: f64,
    lon: f64,
    #[serde(default)]
    platform_code: String,
    #[serde(default)]
    route_names: Vec<String>,
}

pub fn run(
    input: &Path,
    output: &Path,
    report: &Path,
    options: &footpaths::TransferOptions<'_>,
    scratch: &Path,
) -> Result<()> {
    let start = Instant::now();
    let _reservation = super::build_generation::Reservation::acquire(output, true)?;
    ensure!(
        !report.try_exists()? && !report.is_symlink(),
        "benchmark report already exists: {}",
        report.display()
    );
    let input_bytes = std::fs::read(input)?;
    let input: Input = serde_json::from_slice(&input_bytes)?;
    ensure!(!input.stops.is_empty(), "benchmark has no stops");
    let source_stops_sha256 = hex::encode(Sha256::digest(&input_bytes));
    drop(input_bytes);
    let mut tt = TimetableOwned::empty(20_000, 1);
    tt.add_source("benchmark", "f-gentian-footpaths", "frozen")?;
    let mut metadata = Vec::with_capacity(input.stops.len());
    for stop in &input.stops {
        ensure!(
            stop.lat.is_finite() && stop.lon.is_finite(),
            "non-finite stop"
        );
        let id = tt.add_string(&stop.id)?;
        let name = tt.add_string(&stop.name)?;
        tt.coordinates.push(Coordinate {
            lat: stop.lat as f32,
            lon: stop.lon as f32,
        });
        tt.location_id.push(id);
        tt.location_name.push(name);
        tt.location_source.push(SourceIdx(0));
        tt.location_type.push(1);
        tt.location_transfer_seconds.push(DEFAULT_TRANSFER_SECONDS);
        tt.location_parent.push(LocationIdx::INVALID);
        tt.location_routes_offsets.push(0);
        metadata.push(PlatformStopMeta {
            platform_code: stop.platform_code.clone(),
            route_names: stop.route_names.clone(),
        });
    }
    let stops = input.stops.len();
    drop(input);
    let input_seconds = start.elapsed().as_secs_f64();
    let mut runs = FootpathRuns::new(scratch, options.footpath_memory_mib, stops)?;
    let transfer =
        footpaths::compute_streaming(options, &mut tt, &metadata, scratch, |from, to, seconds| {
            runs.push(from, to, seconds)
        })?;
    let closure_start = Instant::now();
    let files = runs.finish(options.max_seconds)?;
    let closure_seconds = closure_start.elapsed().as_secs_f64();
    let publish_start = Instant::now();
    let output_bytes = catenary::routing_common::timetable_mmap::publish_with_footpaths(
        &tt,
        &files.columns(),
        output,
    )?;
    let publish_seconds = publish_start.elapsed().as_secs_f64();
    let mut digest = Sha256::new();
    files.for_each_outgoing(|from, to, seconds| {
        digest.update(from.to_le_bytes());
        digest.update(to.to_le_bytes());
        digest.update(seconds.to_le_bytes());
        Ok(())
    })?;
    let report_json = serde_json::json!({
        "schema_version": 1,
        "scope": "gentian-footpath-stage",
        "backend": match options.backend { footpaths::TransferBackend::Osr => "candidate-osr", footpaths::TransferBackend::Avens => "candidate-avens" },
        "stops": stops,
        "direct_edges": transfer.direct_edges,
        "direct_edges_sha256": hex::encode(files.stats().direct_edges_sha256),
        "direct_edges_hash_format": "sha256-le-u32-from-to-seconds-by-from-to-seconds-v1",
        "footpaths": files.edge_count(),
        "footpaths_sha256": hex::encode(digest.finalize()),
        "footpaths_hash_format": "sha256-le-u32-from-to-seconds-by-from-seconds-to-v1",
        "source_stops_sha256": source_stops_sha256,
        "phase_seconds": { "input": input_seconds, "prepare_and_route": transfer.phase_seconds,
            "closure_and_columns": closure_seconds, "publish": publish_seconds },
        "transfer": transfer,
        "external_storage": files.stats(),
        "output_bytes": output_bytes,
        "output_sha256": transfer_matching::sha256_file(output)?,
        "timetable_version": VERSION,
        "complete": true,
    });
    if let Some(parent) = report.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let temporary = report.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    std::fs::write(&temporary, serde_json::to_vec_pretty(&report_json)?)
        .context("writing transfer benchmark report")?;
    std::fs::rename(&temporary, report)?;
    println!("{report_json}");
    Ok(())
}
