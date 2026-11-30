//! Aster's independent importer, inspector, and coordinate-query command.

use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use aster::import::{Ordering, import_osr_export};
use aster::{
    Algorithm, Coordinate, Graph, MatchOptions, SearchOptions, SearchWorkspace,
    route_coordinates_one_to_many,
};
use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;

#[derive(Parser)]
#[command(
    name = "aster",
    about = "Independent mmap street routing with InertialFlowCutter partitions"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum AlgorithmArg {
    Dijkstra,
    Astar,
}

#[derive(Subcommand)]
enum Command {
    /// Convert a pinned OSR profile export and IFC permutation to one mmap file.
    Import {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(
            long,
            required_unless_present = "identity_order",
            conflicts_with = "identity_order",
            requires = "partitions"
        )]
        order: Option<PathBuf>,
        #[arg(long, requires = "order")]
        partitions: Option<PathBuf>,
        /// Explicit unpermuted control for experiments; this does not run IFC.
        #[arg(long)]
        identity_order: bool,
        #[arg(long, default_value_t = 4096)]
        partition_size: usize,
    },
    /// Map, validate, and describe a routing snapshot.
    Info {
        #[arg(long)]
        graph: PathBuf,
    },
    /// Point-to-point (one --to) or one-to-many (repeated --to) street routing.
    Route {
        #[arg(long)]
        graph: PathBuf,
        /// Latitude,longitude in degrees.
        #[arg(long, value_parser = parse_coordinate)]
        from: Coordinate,
        #[arg(long, required = true, value_parser = parse_coordinate)]
        to: Vec<Coordinate>,
        #[arg(long, value_enum, default_value_t = AlgorithmArg::Dijkstra)]
        algorithm: AlgorithmArg,
        /// Inclusive generalized-cost limit; omitted means no explicit bound.
        #[arg(long, default_value_t = u64::MAX)]
        max_cost: u64,
        #[arg(long)]
        max_duration: Option<u64>,
        /// Initial matching radius, in metres.
        #[arg(long, default_value_t = 100.0)]
        match_radius: f64,
        /// Retry missing endpoint matches at doubled radii; 0 enforces a strict radius.
        #[arg(long, default_value_t = 4)]
        match_radius_doublings: u8,
        /// Limit nearest feasible ways per endpoint role; omitted considers every way.
        #[arg(long)]
        match_candidates: Option<usize>,
        #[arg(long)]
        predecessors: bool,
    },
}

fn parse_coordinate(s: &str) -> std::result::Result<Coordinate, String> {
    let (lat, lon) = s.split_once(',').ok_or("expected latitude,longitude")?;
    Ok(Coordinate {
        lat: lat.trim().parse().map_err(|_| "invalid latitude")?,
        lon: lon.trim().parse().map_err(|_| "invalid longitude")?,
    })
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Import {
            input,
            output,
            order,
            partitions,
            identity_order,
            partition_size,
        } => {
            let start = Instant::now();
            let ordering = if identity_order {
                Ordering::Identity { partition_size }
            } else {
                Ordering::InertialFlowCutter {
                    order: order.context("--order is required")?,
                    partitions: partitions.context("--partitions is required")?,
                }
            };
            let graph = import_osr_export(input, &output, ordering)?;
            println!(
                "{}",
                json!({"output": output, "nodes": graph.node_count(), "arcs": graph.arc_count(), "partitions": graph.partition_count(), "seconds": start.elapsed().as_secs_f64(), "metadata": graph.metadata()})
            );
        }
        Command::Info { graph: path } => {
            let start = Instant::now();
            let graph = Graph::open(path)?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({"nodes": graph.node_count(), "arcs": graph.arc_count(), "segments": graph.segment_count(), "partitions": graph.partition_count(), "mapped_bytes": graph.mapped_bytes(), "heuristic_cost_per_meter": graph.heuristic_cost_per_meter(), "open_and_validation_seconds": start.elapsed().as_secs_f64(), "metadata": graph.metadata()})
                )?
            );
        }
        Command::Route {
            graph: path,
            from,
            to,
            algorithm,
            max_cost,
            max_duration,
            match_radius,
            match_radius_doublings,
            match_candidates,
            predecessors,
        } => {
            ensure!(!to.is_empty(), "at least one --to is required");
            let graph = Graph::open(path)?;
            let mut workspace = SearchWorkspace::new();
            let options = SearchOptions {
                algorithm: match algorithm {
                    AlgorithmArg::Dijkstra => Algorithm::Dijkstra,
                    AlgorithmArg::Astar => Algorithm::AStar,
                },
                max_cost,
                max_duration,
                keep_predecessors: predecessors,
                ..Default::default()
            };
            let start = Instant::now();
            let routes = route_coordinates_one_to_many(
                &graph,
                &mut workspace,
                from,
                &to,
                MatchOptions {
                    max_distance_m: match_radius,
                    max_candidates: match_candidates.unwrap_or(usize::MAX),
                    radius_doublings: match_radius_doublings,
                },
                options,
            )?;
            let stats = workspace.stats();
            let routes: Vec<_> = routes.into_iter().map(|r| r.map(|r| json!({"cost": r.cost, "duration_seconds": r.duration, "distance_meters": r.distance_mm as f64 / 1000.0, "arc_ids": r.arcs}))).collect();
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({"routes": routes, "query_seconds": start.elapsed().as_secs_f64(), "settled_labels": stats.settled_labels, "relaxed_arcs": stats.relaxed_arcs, "active_partitions": stats.active_partitions, "active_label_bytes": stats.active_label_bytes})
                )?
            );
        }
    }
    Ok(())
}
