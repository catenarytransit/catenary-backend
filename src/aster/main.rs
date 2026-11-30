//! Aster's independent importer, inspector, and coordinate-query command.

use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use aster::import::{Ordering, import_osr_export};
use aster::{
    Algorithm, BicycleOptions, BicycleRouter, BicycleWorkspace, Coordinate, Graph, GraphBundle,
    MatchOptions, SearchOptions, SearchWorkspace, pack_graphs, route_coordinates_one_to_many,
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
    /// Combine profile graphs into one dataset with shared geometry and lookup.
    Pack {
        #[arg(long)]
        foot: PathBuf,
        #[arg(long)]
        bike: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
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
        /// Select one profile from a shared dataset; omitted describes all.
        #[arg(long)]
        profile: Option<String>,
    },
    /// Point-to-point (one --to) or one-to-many (repeated --to) street routing.
    Route {
        #[arg(long)]
        graph: PathBuf,
        /// foot, bike (native comparator), or bike-with-dismount (riding/pushing).
        #[arg(long)]
        profile: Option<String>,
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
        /// Seconds charged for each dismount/remount in bike-with-dismount mode.
        #[arg(long, default_value_t = 5)]
        switch_seconds: u64,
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
        Command::Pack { foot, bike, output } => {
            let start = Instant::now();
            let foot = Graph::open_profile(foot, "foot")?;
            let bike = Graph::open_profile(bike, "bike")?;
            let storage = pack_graphs(&output, &[&foot, &bike])?;
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({"output": output,
                "seconds": start.elapsed().as_secs_f64(), "storage": storage}))?
            );
        }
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
        Command::Info {
            graph: path,
            profile,
        } => {
            let start = Instant::now();
            let info = if let Some(profile) = profile {
                graph_info(&Graph::open_profile(&path, &profile)?, start)
            } else if let Ok(bundle) = GraphBundle::open(&path) {
                let graphs = bundle
                    .profiles()
                    .iter()
                    .map(|profile| bundle.graph(profile).map(|graph| graph_info(&graph, start)))
                    .collect::<Result<Vec<_>>>()?;
                json!({"profiles": bundle.profiles(), "mapped_bytes": bundle.storage_info().file_bytes,
                    "storage": bundle.storage_info(), "graphs": graphs,
                    "open_and_validation_seconds": start.elapsed().as_secs_f64()})
            } else {
                graph_info(&Graph::open(&path)?, start)
            };
            println!("{}", serde_json::to_string_pretty(&info)?);
        }
        Command::Route {
            graph: path,
            profile,
            from,
            to,
            algorithm,
            max_cost,
            max_duration,
            match_radius,
            match_radius_doublings,
            match_candidates,
            predecessors,
            switch_seconds,
        } => {
            ensure!(!to.is_empty(), "at least one --to is required");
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
            let matching = MatchOptions {
                max_distance_m: match_radius,
                max_candidates: match_candidates.unwrap_or(usize::MAX),
                radius_doublings: match_radius_doublings,
            };
            if profile.as_deref() == Some("bike-with-dismount") {
                let bundle = GraphBundle::open(&path)?;
                let foot = bundle.graph("foot")?;
                let bike = bundle.graph("bike")?;
                let router = BicycleRouter::new(&foot, &bike)?;
                let mut workspace = BicycleWorkspace::new();
                let start = Instant::now();
                let routes = router.route_coordinates_one_to_many(
                    &mut workspace,
                    from,
                    &to,
                    matching,
                    BicycleOptions {
                        search: options,
                        switch_seconds,
                    },
                )?;
                let stats = workspace.stats();
                let routes = routes
                    .into_iter()
                    .map(|route| -> Result<_> {
                        let Some(route) = route else {
                            return Ok(serde_json::Value::Null);
                        };
                        let mut value = serde_json::to_value(&route)?;
                        value["duration_seconds"] = json!(route.duration);
                        value["distance_meters"] = json!(route.distance_mm as f64 / 1000.0);
                        if let Some(steps) = value["steps"].as_array_mut() {
                            for step in steps {
                                if step["type"] != "travel" {
                                    continue;
                                }
                                let graph = if step["mode"] == "bike" { &bike } else { &foot };
                                let arc = graph
                                    .arc(step["arc"].as_u64().context("missing bicycle arc")?
                                        as usize);
                                step["cost"] = json!(arc.cost);
                                step["duration_seconds"] = json!(arc.duration);
                                step["distance_meters"] =
                                    json!(f64::from(arc.distance_mm) / 1000.0);
                                if arc.segment_id != aster::graph::NO_SEGMENT {
                                    step["way"] = json!(graph.segment(arc.segment_id as usize).way);
                                }
                            }
                        }
                        Ok(value)
                    })
                    .collect::<Result<Vec<_>>>()?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "profile": "bike-with-dismount", "routes": routes,
                        "switch_seconds": switch_seconds,
                        "query_seconds": start.elapsed().as_secs_f64(),
                        "settled_labels": stats.settled_labels, "relaxed_arcs": stats.relaxed_arcs,
                        "active_partitions": stats.active_partitions,
                        "active_label_bytes": stats.active_label_bytes,
                    }))?
                );
                return Ok(());
            }
            let graph = if let Some(profile) = profile {
                Graph::open_profile(path, &profile)?
            } else {
                Graph::open(path)?
            };
            let mut workspace = SearchWorkspace::new();
            let start = Instant::now();
            let routes = route_coordinates_one_to_many(
                &graph,
                &mut workspace,
                from,
                &to,
                matching,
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

fn graph_info(graph: &Graph, start: Instant) -> serde_json::Value {
    json!({"profile": graph.metadata().profile, "nodes": graph.node_count(),
        "arcs": graph.arc_count(), "segments": graph.segment_count(),
        "partitions": graph.partition_count(), "mapped_bytes": graph.mapped_bytes(),
        "storage": graph.storage_info(),
        "heuristic_cost_per_meter": graph.heuristic_cost_per_meter(),
        "open_and_validation_seconds": start.elapsed().as_secs_f64(), "metadata": graph.metadata()})
}
