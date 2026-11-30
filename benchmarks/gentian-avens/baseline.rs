//! Benchmark-only entry point injected into a frozen checkout of main.
//! The native compute, closure, and column-assembly implementations are unchanged.
use anyhow::{Context, Result, ensure};
use catenary::routing_common::route_manager::PlatformStopMeta;
use catenary::routing_common::timetable::{
    Coordinate, DEFAULT_TRANSFER_SECONDS, LocationIdx, SourceIdx, TimetableOwned, VERSION,
};
use clap::Parser;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    benchmark_footpaths: PathBuf,
    #[arg(long)]
    benchmark_report: PathBuf,
    #[arg(long)]
    osr_dir: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value = "osr")]
    transfer_backend: String,
    #[arg(long, default_value_t = 900)]
    max_seconds: u32,
    #[arg(long, default_value_t = 1200.0)]
    candidate_meters: f64,
}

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

pub(crate) fn run() -> Result<()> {
    let args = Args::parse();
    ensure!(
        args.transfer_backend == "osr",
        "main baseline only supports OSR"
    );
    let start = Instant::now();
    let input_bytes = std::fs::read(&args.benchmark_footpaths)?;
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
    let route_start = Instant::now();
    // Preserve main's ownership/lifetime pattern as well as its algorithms.
    let transfers = super::footpaths::compute(
        &args.osr_dir,
        &mut tt,
        &metadata,
        args.max_seconds,
        args.candidate_meters,
    )?;
    let direct_edges: usize = transfers.iter().map(Vec::len).sum();
    let route_seconds = route_start.elapsed().as_secs_f64();
    let direct_hash_start = Instant::now();
    let mut direct_digest = Sha256::new();
    for (from, row) in transfers.iter().enumerate() {
        // One temporary row keeps this verification bounded by a source's
        // degree. Do not reorder the original rows consumed by main's closure.
        let mut sorted = row.clone();
        sorted.sort_unstable_by_key(|&(to, seconds)| (to, seconds));
        for (to, seconds) in sorted {
            direct_digest.update(u32::try_from(from)?.to_le_bytes());
            direct_digest.update(to.to_le_bytes());
            direct_digest.update(seconds.to_le_bytes());
        }
    }
    let direct_edges_sha256 = hex::encode(direct_digest.finalize());
    let direct_hash_seconds = direct_hash_start.elapsed().as_secs_f64();
    let closure_start = Instant::now();
    let transfers = super::footpaths::bounded_closure(&transfers, args.max_seconds)?;
    super::compile::benchmark_add_footpaths(&mut tt, transfers)?;
    let closure_seconds = closure_start.elapsed().as_secs_f64();
    let publish_start = Instant::now();
    let output_bytes = catenary::routing_common::timetable_mmap::publish(&tt, &args.output)?;
    let publish_seconds = publish_start.elapsed().as_secs_f64();
    let mut digest = Sha256::new();
    for from in 0..stops {
        let range =
            tt.footpaths_out_offsets[from] as usize..tt.footpaths_out_offsets[from + 1] as usize;
        for edge in &tt.footpaths_out[range] {
            digest.update(u32::try_from(from)?.to_le_bytes());
            digest.update(edge.target().0.to_le_bytes());
            digest.update(edge.seconds().to_le_bytes());
        }
    }
    // Candidate reporting performs this same bounded-buffer artifact hash.
    let mut output_hash = Sha256::new();
    let mut file = std::fs::File::open(&args.output)?;
    let mut buffer = [0u8; 65536];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        output_hash.update(&buffer[..count]);
    }
    let report = serde_json::json!({
        "schema_version": 1,
        "scope": "gentian-footpath-stage",
        "backend": "main-osr",
        "stops": stops,
        "direct_edges": direct_edges,
        "direct_edges_sha256": direct_edges_sha256,
        "direct_edges_hash_format": "sha256-le-u32-from-to-seconds-by-from-to-seconds-v1",
        "footpaths": tt.footpaths_out.len(),
        "footpaths_sha256": hex::encode(digest.finalize()),
        "footpaths_hash_format": "sha256-le-u32-from-to-seconds-by-from-seconds-to-v1",
        "source_stops_sha256": source_stops_sha256,
        "phase_seconds": {
            "input": input_seconds,
            "native_prepare_and_route": route_seconds,
            "direct_edge_verification": direct_hash_seconds,
            "closure_and_columns": closure_seconds,
            "publish": publish_seconds,
        },
        "output_bytes": output_bytes,
        "output_sha256": hex::encode(output_hash.finalize()),
        "timetable_version": VERSION,
        "complete": true,
    });
    if let Some(parent) = args.benchmark_report.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(&args.benchmark_report, serde_json::to_vec_pretty(&report)?)
        .context("writing baseline benchmark report")?;
    println!("{report}");
    Ok(())
}
