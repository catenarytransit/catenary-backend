use anyhow::Result;
use catenary_gentian_transfer_check::{footpath_benchmark, footpaths};
use clap::Parser;
use std::path::PathBuf;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[command(about = "Run Gentian's production footpath stage without a database")]
struct Args {
    #[arg(long)]
    benchmark_footpaths: PathBuf,
    #[arg(long)]
    benchmark_report: PathBuf,
    #[arg(long)]
    output: PathBuf,
    #[arg(long)]
    osr_dir: PathBuf,
    #[arg(long)]
    avens_graph: Option<PathBuf>,
    #[arg(long)]
    avens_manifest: Option<PathBuf>,
    #[arg(long, value_enum, default_value = "osr")]
    transfer_backend: footpaths::TransferBackend,
    #[arg(long, default_value_t = 900)]
    max_seconds: u32,
    #[arg(long, default_value_t = 1200.0)]
    candidate_meters: f64,
    #[arg(long, default_value_t = 64)]
    footpath_memory_mib: usize,
    #[arg(long, default_value_t = 32)]
    matching_memory_mib: usize,
    #[arg(long, default_value_t = 64)]
    routing_memory_mib: usize,
    #[arg(long, default_value_t = 1024)]
    transfer_batch_size: usize,
    #[arg(long)]
    scratch_dir: PathBuf,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let options = footpaths::TransferOptions {
        backend: args.transfer_backend,
        osr_dir: &args.osr_dir,
        avens_graph: args.avens_graph.as_deref(),
        avens_manifest: args.avens_manifest.as_deref(),
        max_seconds: args.max_seconds,
        candidate_meters: args.candidate_meters,
        footpath_memory_mib: args.footpath_memory_mib,
        matching_memory_mib: args.matching_memory_mib,
        routing_memory_mib: args.routing_memory_mib,
        batch_size: args.transfer_batch_size,
    };
    footpath_benchmark::run(
        &args.benchmark_footpaths,
        &args.output,
        &args.benchmark_report,
        &options,
        &args.scratch_dir,
    )
}
