//! Reduce a compiled Gentian timetable's footpaths with FILTRA and rebuild its
//! routing index. See `catenary::routing_common::filtra`.
use anyhow::{Context, Result};
use catenary::routing_common::filtra::{FiltraOptions, compute, rewrite_footpaths};
use catenary::routing_common::routing_index;
use catenary::routing_common::timetable::ZeroCopyTimetable;
use clap::Parser;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
struct Args {
    input: PathBuf,
    output: PathBuf,
    /// Source departures from this unix time are searched.
    #[arg(long)]
    from_unix: i64,
    /// Source departures before this unix time are searched.
    #[arg(long)]
    to_unix: i64,
    /// Trips up to this long after --to-unix are expanded.
    #[arg(long, default_value_t = 36)]
    horizon_hours: i64,
    /// Only trip arrivals are egress witnesses (safe for any egress set).
    #[arg(long)]
    no_egress_witness: bool,
    #[arg(long)]
    threads: Option<usize>,
}

fn main() -> Result<()> {
    let args = Args::parse();
    if let Some(threads) = args.threads {
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build_global()?;
    }
    let mut bytes = std::fs::read(&args.input).with_context(|| format!("read {:?}", args.input))?;
    let opts = FiltraOptions {
        from_unix: args.from_unix,
        to_unix: args.to_unix,
        horizon_seconds: args.horizon_hours * 3600,
        egress_witness: !args.no_egress_witness,
    };
    let started = Instant::now();
    let result = compute(ZeroCopyTimetable::new(&bytes)?, &opts);
    let search_seconds = started.elapsed().as_secs_f64();
    let (before, after) = rewrite_footpaths(&mut bytes, &result.keep)?;
    std::fs::write(&args.output, &bytes)?;
    let started = Instant::now();
    let index = routing_index::build_for_timetable(&args.output)?;
    let stats = serde_json::json!({
        "footpaths_before": before,
        "footpaths_after": after,
        "kept_share": after as f64 / before.max(1) as f64,
        "searches": result.searches,
        "trip_instances": result.trip_instances,
        "search_seconds": search_seconds,
        "routing_index_seconds": started.elapsed().as_secs_f64(),
        "routing_index": index,
        "egress_witness": opts.egress_witness,
        "from_unix": opts.from_unix,
        "to_unix": opts.to_unix,
        "threads": rayon::current_num_threads(),
    });
    println!("{}", serde_json::to_string(&stats)?);
    Ok(())
}
