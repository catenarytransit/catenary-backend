//! Controlled, cost-only OSR/Aster experiments. No transit dependencies.
use std::{
    collections::BTreeMap,
    fs,
    hint::black_box,
    path::{Path, PathBuf},
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use aster::{
    graph::Graph,
    matching::{Coordinate, MatchOptions, route_coordinates_one_to_many},
    search::{
        Algorithm, Route, SearchOptions, SearchStats, SearchWorkspace, Seed, Target,
        search_one_to_many,
    },
};
use clap::Parser;
use osr_ffi::{Profile, ffi};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const OSR_REVISION: &str = "d53c174408a859f29be7bd5cfbf176cf9649cd06";
const FFI_REVISION: &str = "25374c7a136531ecca56ff938a0c3fb7237d7113";

#[derive(Parser)]
#[command(about = "Compare Aster with osr-ffi on equivalent walking/cycling queries")]
struct Args {
    #[arg(long)]
    osr_dir: PathBuf,
    #[arg(long)]
    ifc_graph: PathBuf,
    #[arg(long)]
    identity_graph: PathBuf,
    #[arg(long)]
    cities: PathBuf,
    /// One query city ID, or all to reuse the same open graphs across the corpus.
    #[arg(long)]
    city: String,
    #[arg(long, value_parser = ["foot", "bike"])]
    profile: String,
    /// JSON file for one city; directory of <city>-<profile>.json files for --city all.
    #[arg(long)]
    output: PathBuf,
    #[arg(long, default_value_t = 25)]
    repetitions: usize,
    #[arg(long, default_value_t = 3)]
    warmups: usize,
    #[arg(long, default_value_t = 100.0)]
    max_match_distance_m: f64,
    /// Generalized cost cutoff, not a duration cutoff. Uses 3600 foot / 1800 bike by default.
    #[arg(long)]
    max_cost: Option<u32>,
    /// Write all observations, then fail if a primary matched comparison disagrees.
    #[arg(long)]
    fail_on_matched_mismatch: bool,
}

#[derive(Deserialize)]
struct Cities {
    format_version: u32,
    minimum_pair_distance_m: f64,
    maximum_pair_distance_m: f64,
    cities: Vec<City>,
}

#[derive(Clone, Deserialize, Serialize)]
struct City {
    id: String,
    name: String,
    bbox: [f64; 4],
    landmarks: Vec<Landmark>,
}

#[derive(Clone, Deserialize, Serialize)]
struct Landmark {
    name: String,
    lat: f64,
    lon: f64,
}

impl Landmark {
    fn native(&self) -> ffi::Coordinate {
        ffi::Coordinate::outdoor(self.lat, self.lon)
    }
    fn aster(&self) -> Coordinate {
        Coordinate {
            lat: self.lat,
            lon: self.lon,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct Outcome {
    found: bool,
    cost: Option<u64>,
    duration_seconds: Option<u64>,
}

impl Outcome {
    fn native(r: &ffi::RouteResult) -> Self {
        Self {
            found: r.found,
            cost: r.found.then_some(u64::from(r.cost)),
            duration_seconds: r.found.then_some(u64::from(r.duration_seconds)),
        }
    }
    fn aster(r: &Option<Route>) -> Self {
        Self {
            found: r.is_some(),
            cost: r.as_ref().map(|v| v.cost),
            duration_seconds: r.as_ref().map(|v| v.duration),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Engine {
    OsrFfi,
    AsterIdentityDijkstra,
    AsterIfcDijkstra,
    AsterIfcAstar,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Suite {
    Matched,
    Coordinates,
}

#[derive(Clone, Serialize)]
struct Query {
    origin: usize,
    destinations: Vec<usize>,
    shape: &'static str,
    beeline_distances_m: Vec<f64>,
}

#[derive(Serialize)]
struct Measurement {
    engine: Engine,
    outcomes: Vec<Outcome>,
    agrees_with_osr: bool,
    all_reachable: bool,
    samples_us: Vec<f64>,
    p50_us: f64,
    p95_us: f64,
    /// Null whenever outcomes differ or no destination is reachable.
    speedup_vs_osr_p50: Option<f64>,
    search_stats: Option<Value>,
}

#[derive(Serialize)]
struct Observation {
    suite: Suite,
    query: Query,
    measurements: Vec<Measurement>,
}

struct NativeMatches {
    origins: cxx::UniquePtr<ffi::MatchStore>,
    destinations: cxx::UniquePtr<ffi::MatchStore>,
    origin_indices: Vec<u32>,
    destination_indices: Vec<u32>,
    origin_raw: Vec<ffi::RawMatchResult>,
    destination_raw: Vec<ffi::RawMatchResult>,
}

struct TranslatedMatches {
    origins: Vec<Vec<Seed>>,
    destinations: Vec<Target>,
}

fn one_candidate(
    router: &ffi::Router,
    point: &ffi::Coordinate,
    options: &ffi::MatchOptions,
) -> Result<ffi::RawWayCandidate> {
    let candidates = router.get_raw_match(point, options.max_match_distance_meters)?;
    for candidate in candidates {
        // Native raw matching can expand its search radius. Keep this suite's
        // declared fixed radius literal and record failures instead of widening it.
        if f64::from(candidate.distance_to_way) >= options.max_match_distance_meters {
            continue;
        }
        let matched = router.lookup_match(point, options, std::slice::from_ref(&candidate), &[])?;
        if matched.nodes.iter().any(|n| {
            [&n.left, &n.right]
                .iter()
                .any(|n| n.node_index != u32::MAX && n.cost != u32::MAX)
        }) {
            return Ok(candidate);
        }
    }
    bail!(
        "no profile-feasible OSR candidate within {} m at {},{}",
        options.max_match_distance_meters,
        point.lat,
        point.lon
    )
}

fn prepare_native(
    router: &ffi::Router,
    city: &City,
    profile: Profile,
    radius: f64,
) -> Result<NativeMatches> {
    let mut origins = router.create_match_store();
    let mut destinations = router.create_match_store();
    let mut origin_indices = Vec::new();
    let mut destination_indices = Vec::new();
    let mut origin_raw = Vec::new();
    let mut destination_raw = Vec::new();
    let source_options = ffi::MatchOptions {
        profile: profile as u8,
        max_match_distance_meters: radius,
        reverse: false,
        ..Default::default()
    };
    let destination_options = ffi::MatchOptions {
        reverse: true,
        ..source_options.clone()
    };
    for landmark in &city.landmarks {
        let point = landmark.native();
        let candidate = one_candidate(router, &point, &source_options)
            .with_context(|| format!("origin {}", landmark.name))?;
        let index =
            router.append_lookup_match(origins.pin_mut(), &point, &source_options, &[candidate])?;
        let raw = router.export_match(&origins, index)?;
        ensure!(
            raw.way_indices.len() == 1,
            "expected exactly one origin matched way"
        );
        origin_indices.push(index);
        origin_raw.push(raw);
        let candidate = one_candidate(router, &point, &destination_options)
            .with_context(|| format!("destination {}", landmark.name))?;
        let index = router.append_lookup_match(
            destinations.pin_mut(),
            &point,
            &destination_options,
            &[candidate],
        )?;
        let raw = router.export_match(&destinations, index)?;
        ensure!(
            raw.way_indices.len() == 1,
            "expected exactly one destination matched way"
        );
        destination_indices.push(index);
        destination_raw.push(raw);
    }
    Ok(NativeMatches {
        origins,
        destinations,
        origin_indices,
        destination_indices,
        origin_raw,
        destination_raw,
    })
}

fn translate(graph: &Graph, matched: &ffi::RawMatchResult, source: bool) -> Result<Vec<Seed>> {
    ensure!(matched.has_valid_shape(), "invalid native match shape");
    ensure!(
        matched.level_codes.as_slice() == [0],
        "benchmark only supports outdoor unspecified-level matches"
    );
    let mut result = BTreeMap::<u32, Seed>::new();
    for (&way, pair) in matched.way_indices.iter().zip(&matched.nodes) {
        for candidate in [&pair.left, &pair.right] {
            if candidate.node_index == u32::MAX || candidate.cost == u32::MAX {
                continue;
            }
            let distance_m = f64::from(candidate.distance_to_node);
            ensure!(
                distance_m.is_finite() && distance_m >= 0.0,
                "invalid native connector distance"
            );
            let (cost, duration) = graph
                .partial_cost_for_way(way, distance_m)
                .context("OSR matched way has no exported metric")?;
            ensure!(
                cost == u64::from(candidate.cost),
                "partial cost differs for native way {way}: OSR {} / Aster {cost}",
                candidate.cost
            );
            let nodes = graph.endpoints_for_osr_match(way, candidate.node_index, source);
            ensure!(
                !nodes.is_empty(),
                "native endpoint {} on way {way} is absent from Aster export (source={source})",
                candidate.node_index
            );
            for node in nodes {
                let seed = Seed {
                    node,
                    cost,
                    duration,
                    distance_mm: (distance_m * 1000.0).round() as u64,
                };
                result
                    .entry(node)
                    .and_modify(|current| {
                        if (seed.cost, seed.duration) < (current.cost, current.duration) {
                            *current = seed;
                        }
                    })
                    .or_insert(seed);
            }
        }
    }
    ensure!(
        !result.is_empty(),
        "native match has no translated endpoint"
    );
    Ok(result.into_values().collect())
}

fn prepare_translated(graph: &Graph, matches: &NativeMatches) -> Result<TranslatedMatches> {
    Ok(TranslatedMatches {
        origins: matches
            .origin_raw
            .iter()
            .map(|raw| translate(graph, raw, true))
            .collect::<Result<_>>()?,
        destinations: matches
            .destination_raw
            .iter()
            .map(|raw| {
                Ok(Target {
                    connectors: translate(graph, raw, false)?,
                })
            })
            .collect::<Result<_>>()?,
    })
}

fn beeline(a: &Landmark, b: &Landmark) -> f64 {
    let p = ((b.lat - a.lat).to_radians() * 0.5).sin().powi(2)
        + a.lat.to_radians().cos()
            * b.lat.to_radians().cos()
            * ((b.lon - a.lon).to_radians() * 0.5).sin().powi(2);
    6_371_000.0 * 2.0 * p.clamp(0.0, 1.0).sqrt().asin()
}

fn queries(city: &City, minimum: f64, maximum: f64) -> Vec<Query> {
    let mut queries = Vec::new();
    for (origin, from) in city.landmarks.iter().enumerate() {
        let eligible: Vec<(usize, f64)> = city
            .landmarks
            .iter()
            .enumerate()
            .filter(|(to, _)| *to != origin)
            .map(|(to, landmark)| (to, beeline(from, landmark)))
            .filter(|(_, distance)| *distance >= minimum && *distance <= maximum)
            .collect();
        for &(destination, distance) in &eligible {
            queries.push(Query {
                origin,
                destinations: vec![destination],
                shape: "point_to_point",
                beeline_distances_m: vec![distance],
            });
        }
        if eligible.len() > 1 {
            queries.push(Query {
                origin,
                destinations: eligible.iter().map(|p| p.0).collect(),
                shape: "one_to_many",
                beeline_distances_m: eligible.iter().map(|p| p.1).collect(),
            });
        }
    }
    queries
}

fn stats(s: SearchStats) -> Value {
    json!({ "popped_labels": s.popped_labels, "settled_labels": s.settled_labels,
        "relaxed_arcs": s.relaxed_arcs, "improved_labels": s.improved_labels,
        "queue_peak": s.queue_peak, "active_partitions": s.active_partitions,
        "active_label_bytes": s.active_label_bytes, "retained_label_bytes": s.retained_label_bytes })
}

/// A sample owns outcomes, preventing the optimizer from eliding a completed query.
struct Sample {
    elapsed_us: f64,
    outcomes: Vec<Outcome>,
    stats: Option<Value>,
}

struct Bench<'a> {
    router: &'a ffi::Router,
    native_matches: &'a NativeMatches,
    identity: &'a Graph,
    ifc: &'a Graph,
    identity_matches: &'a TranslatedMatches,
    ifc_matches: &'a TranslatedMatches,
    city: &'a City,
    native_options: ffi::RoutingOptions,
    match_options: MatchOptions,
    identity_workspace: SearchWorkspace,
    ifc_workspace: SearchWorkspace,
    astar_workspace: SearchWorkspace,
}

impl Bench<'_> {
    fn run(&mut self, engine: Engine, suite: Suite, query: &Query) -> Result<Sample> {
        if engine == Engine::OsrFfi {
            // Copies/index selection are deliberately outside the routing-only timer.
            let destination_indices: Vec<_> = query
                .destinations
                .iter()
                .map(|&index| self.native_matches.destination_indices[index])
                .collect();
            let destination_coordinates: Vec<_> = query
                .destinations
                .iter()
                .map(|&index| self.city.landmarks[index].native())
                .collect();
            let origin = self.city.landmarks[query.origin].native();
            let timer = Instant::now();
            let routes = match suite {
                Suite::Matched => self.router.route_one_to_many_cached(
                    &self.native_matches.origins,
                    self.native_matches.origin_indices[query.origin],
                    &self.native_matches.destinations,
                    &destination_indices,
                    &self.native_options,
                )?,
                Suite::Coordinates => self.router.one_to_many(
                    &origin,
                    &destination_coordinates,
                    &self.native_options,
                    &[],
                )?,
            };
            black_box(&routes);
            let elapsed_us = timer.elapsed().as_secs_f64() * 1e6;
            return Ok(Sample {
                elapsed_us,
                outcomes: routes.iter().map(Outcome::native).collect(),
                stats: None,
            });
        }
        let (graph, matched, workspace, algorithm) = match engine {
            Engine::AsterIdentityDijkstra => (
                self.identity,
                self.identity_matches,
                &mut self.identity_workspace,
                Algorithm::Dijkstra,
            ),
            Engine::AsterIfcDijkstra => (
                self.ifc,
                self.ifc_matches,
                &mut self.ifc_workspace,
                Algorithm::Dijkstra,
            ),
            Engine::AsterIfcAstar => (
                self.ifc,
                self.ifc_matches,
                &mut self.astar_workspace,
                Algorithm::AStar,
            ),
            Engine::OsrFfi => unreachable!(),
        };
        let targets: Vec<_> = query
            .destinations
            .iter()
            .map(|&index| matched.destinations[index].clone())
            .collect();
        let destination_coordinates: Vec<_> = query
            .destinations
            .iter()
            .map(|&index| self.city.landmarks[index].aster())
            .collect();
        // The pinned native final-result test is strict (< max_cost); Aster's
        // public bound is inclusive, so translate the boundary explicitly.
        let options = SearchOptions {
            algorithm,
            max_cost: u64::from(self.native_options.max_cost - 1),
            keep_predecessors: false,
            ..Default::default()
        };
        let timer = Instant::now();
        let routes = match suite {
            Suite::Matched => search_one_to_many(
                graph,
                workspace,
                &matched.origins[query.origin],
                &targets,
                options,
            )?,
            Suite::Coordinates => route_coordinates_one_to_many(
                graph,
                workspace,
                self.city.landmarks[query.origin].aster(),
                &destination_coordinates,
                self.match_options,
                options,
            )?,
        };
        black_box(&routes);
        let elapsed_us = timer.elapsed().as_secs_f64() * 1e6;
        Ok(Sample {
            elapsed_us,
            outcomes: routes.iter().map(Outcome::aster).collect(),
            stats: Some(stats(workspace.stats())),
        })
    }

    fn measure(
        &mut self,
        suite: Suite,
        query: &Query,
        warmups: usize,
        repetitions: usize,
    ) -> Result<Observation> {
        let mut engines = vec![
            Engine::OsrFfi,
            Engine::AsterIdentityDijkstra,
            Engine::AsterIfcDijkstra,
        ];
        if query.destinations.len() == 1 {
            engines.push(Engine::AsterIfcAstar);
        }
        // Establish correctness before collecting samples, so timing cannot select winners.
        let references: Vec<Sample> = engines
            .iter()
            .map(|&engine| self.run(engine, suite, query))
            .collect::<Result<_>>()?;
        let expected_aster = &references[1].outcomes;
        for (engine, sample) in engines.iter().zip(&references).skip(2) {
            ensure!(
                sample.outcomes == *expected_aster,
                "Aster layout/algorithm changed result: {engine:?}, {suite:?}, origin {}, targets {:?}; identity {:?}; observed {:?}",
                query.origin,
                query.destinations,
                expected_aster,
                sample.outcomes
            );
        }
        let mut samples = vec![Vec::with_capacity(repetitions); engines.len()];
        for repetition in 0..(warmups + repetitions) {
            // Rotate and reverse engine order to avoid always warming the cache for one engine.
            let mut order: Vec<usize> = (0..engines.len()).collect();
            order.rotate_left(repetition % engines.len());
            if repetition % 2 == 1 {
                order.reverse();
            }
            for index in order {
                let sample = self.run(engines[index], suite, query)?;
                ensure!(
                    sample.outcomes == references[index].outcomes,
                    "non-deterministic benchmark result"
                );
                if repetition >= warmups {
                    samples[index].push(sample.elapsed_us);
                }
            }
        }
        let baseline = percentile(&samples[0], 0.5);
        let measurements = engines
            .into_iter()
            .enumerate()
            .map(|(index, engine)| {
                let outcomes = references[index].outcomes.clone();
                let agrees = outcomes == references[0].outcomes;
                let any_reachable = outcomes.iter().any(|o| o.found);
                let p50_us = percentile(&samples[index], 0.5);
                Measurement {
                    engine,
                    all_reachable: outcomes.iter().all(|o| o.found),
                    outcomes,
                    agrees_with_osr: agrees,
                    p50_us,
                    p95_us: percentile(&samples[index], 0.95),
                    speedup_vs_osr_p50: (agrees
                        && any_reachable
                        && engine != Engine::OsrFfi
                        && p50_us > 0.0)
                        .then_some(baseline / p50_us),
                    samples_us: samples[index].clone(),
                    search_stats: references[index].stats.clone(),
                }
            })
            .collect();
        Ok(Observation {
            suite,
            query: query.clone(),
            measurements,
        })
    }
}

fn percentile(values: &[f64], p: f64) -> f64 {
    assert!(!values.is_empty());
    let mut ordered = values.to_vec();
    ordered.sort_by(f64::total_cmp);
    ordered[((ordered.len() as f64 * p).ceil() as usize)
        .saturating_sub(1)
        .min(ordered.len() - 1)]
}

fn match_metadata(matches: &NativeMatches, city: &City) -> Value {
    Value::Array(city.landmarks.iter().enumerate().map(|(index, landmark)| {
        let describe = |raw: &ffi::RawMatchResult| json!({
            "way_indices": raw.way_indices, "distance_to_way_m": raw.distance_to_way,
            "nodes": raw.nodes.iter().map(|n| json!({
                "left": {"node": n.left.node_index, "cost": n.left.cost, "distance_m": n.left.distance_to_node},
                "right": {"node": n.right.node_index, "cost": n.right.cost, "distance_m": n.right.distance_to_node}
            })).collect::<Vec<_>>()
        });
        json!({ "landmark": landmark.name, "origin": describe(&matches.origin_raw[index]),
            "destination": describe(&matches.destination_raw[index]) })
    }).collect())
}

fn selected_cities<'a>(config: &'a Cities, selection: &str) -> Result<Vec<&'a City>> {
    let selected: Vec<_> = config
        .cities
        .iter()
        .filter(|city| selection == "all" || city.id == selection)
        .collect();
    ensure!(
        !selected.is_empty(),
        "unknown/empty city selection: {selection}"
    );
    let mut ids = std::collections::BTreeSet::new();
    for city in &selected {
        ensure!(
            !city.id.is_empty()
                && city
                    .id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "city IDs must be safe output file names"
        );
        ensure!(ids.insert(&city.id), "duplicate city ID: {}", city.id);
    }
    Ok(selected)
}

fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.repetitions >= 3, "at least 3 repetitions are required");
    ensure!(
        args.max_match_distance_m.is_finite() && args.max_match_distance_m > 0.0,
        "invalid match radius"
    );
    let config: Cities = serde_json::from_slice(&fs::read(&args.cities)?)?;
    ensure!(config.format_version == 1, "unsupported city corpus format");
    let cities = selected_cities(&config, &args.city)?;
    if args.city == "all" {
        fs::create_dir_all(&args.output)?;
        let suffix = format!("-{}.json", args.profile);
        let status_name = format!("{}-benchmark-status.json", args.profile);
        for entry in fs::read_dir(&args.output)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            ensure!(
                !name.ends_with(&suffix) && name != status_name,
                "prior benchmark output {} exists; use a fresh output directory",
                entry.path().display()
            );
        }
    }
    let profile = if args.profile == "foot" {
        Profile::Foot
    } else {
        Profile::BikeFast
    };
    let open_started = Instant::now();
    let router = ffi::open_router_with_options(
        &args.osr_dir.to_string_lossy(),
        &ffi::RouterOpenOptions {
            metadata_load_mode: ffi::MetadataLoadMode::MmapPrivate,
        },
    )?;
    let osr_open_ms = open_started.elapsed().as_secs_f64() * 1000.0;
    let open_started = Instant::now();
    let ifc = Graph::open(&args.ifc_graph)?;
    let ifc_open_ms = open_started.elapsed().as_secs_f64() * 1000.0;
    let open_started = Instant::now();
    let identity = Graph::open(&args.identity_graph)?;
    let identity_open_ms = open_started.elapsed().as_secs_f64() * 1000.0;
    ensure!(
        ifc.metadata().profile == args.profile && identity.metadata().profile == args.profile,
        "profile mismatch"
    );
    ensure!(
        ifc.metadata().osr_revision == OSR_REVISION
            && identity.metadata().osr_revision == OSR_REVISION,
        "Aster graph revision differs from the pinned osr-ffi baseline"
    );
    ensure!(
        ifc.node_count() == identity.node_count() && ifc.arc_count() == identity.arc_count(),
        "layout graphs differ in size"
    );
    for key in ["graph_scope", "source_pbf_sha256"] {
        ensure!(
            ifc.metadata().extra.get(key) == identity.metadata().extra.get(key),
            "layout graph provenance differs: {key}"
        );
    }
    ensure!(
        ifc.metadata().ordering == "inertial-flow-cutter"
            && identity.metadata().ordering == "identity",
        "expected one genuine IFC graph and one identity-order control"
    );
    let native_speed = f64::from(if args.profile == "foot" {
        1.2_f32
    } else {
        4.2_f32
    });
    ensure!(
        ifc.metadata().speed_mps == native_speed && identity.metadata().speed_mps == native_speed,
        "graph speed differs from the native default profile used by this experiment"
    );
    // Open/validate the countrywide datasets once, then reuse them for all query cities.
    let run_city = |city: &City, output: &Path| -> Result<()> {
        let native_matches = prepare_native(&router, city, profile, args.max_match_distance_m)?;
        let ifc_matches = prepare_translated(&ifc, &native_matches)?;
        let identity_matches = prepare_translated(&identity, &native_matches)?;
        let max_cost = args
            .max_cost
            .unwrap_or(if args.profile == "foot" { 3600 } else { 1800 });
        ensure!(max_cost > 0, "max_cost must be positive");
        let native_options = ffi::RoutingOptions {
            profile: profile as u8,
            algorithm: osr_ffi::Algorithm::Dijkstra as u8,
            include_segments: false,
            max_cost,
            max_match_distance_meters: args.max_match_distance_m,
            ..Default::default()
        };
        let mut bench = Bench {
            router: &router,
            native_matches: &native_matches,
            identity: &identity,
            ifc: &ifc,
            identity_matches: &identity_matches,
            ifc_matches: &ifc_matches,
            city,
            native_options,
            match_options: MatchOptions {
                max_distance_m: args.max_match_distance_m,
                max_candidates: 1,
            },
            identity_workspace: SearchWorkspace::default(),
            ifc_workspace: SearchWorkspace::default(),
            astar_workspace: SearchWorkspace::default(),
        };
        let queries = queries(
            city,
            config.minimum_pair_distance_m,
            config.maximum_pair_distance_m,
        );
        ensure!(!queries.is_empty(), "no eligible landmark pairs");
        let mut observations = Vec::new();
        for suite in [Suite::Matched, Suite::Coordinates] {
            for query in &queries {
                eprintln!(
                    "{} {} {:?} {} {} -> {:?}",
                    city.id, args.profile, suite, query.shape, query.origin, query.destinations
                );
                observations.push(bench.measure(suite, query, args.warmups, args.repetitions)?);
            }
        }
        let matched_mismatches = observations
            .iter()
            .filter(|o| o.suite == Suite::Matched)
            .flat_map(|o| &o.measurements)
            .filter(|m| !m.agrees_with_osr)
            .count();
        let coordinate_mismatches = observations
            .iter()
            .filter(|o| o.suite == Suite::Coordinates)
            .flat_map(|o| &o.measurements)
            .filter(|m| !m.agrees_with_osr)
            .count();
        let metadata = json!({
            "format_version": 1, "city": city, "profile": args.profile,
            "graph_scope": ifc.metadata().extra.get("graph_scope"),
            "source_pbf_sha256": ifc.metadata().extra.get("source_pbf_sha256"),
            "graph_open_scope": "once_per_profile_process",
            "query_cities_sharing_graphs": cities.len(),
            "graph_paths": {"osr": args.osr_dir, "ifc": args.ifc_graph, "identity": args.identity_graph},
            "osr_revision": OSR_REVISION, "osr_ffi_revision": FFI_REVISION,
            "speed_mps": ifc.metadata().speed_mps,
            "repetitions": args.repetitions, "warmups": args.warmups, "query_threads": 1,
            "max_generalized_cost_exclusive": max_cost, "aster_max_generalized_cost_inclusive": max_cost - 1,
            "max_match_distance_m": args.max_match_distance_m,
            "pair_beeline_filter_m": [config.minimum_pair_distance_m, config.maximum_pair_distance_m],
            "cache_condition": "Repeated warm queries; open timings are the first open in this process, without filesystem cache eviction.",
            "path_reconstruction": false, "optimization_order": ["generalized_cost", "duration"],
            "first_open_ms": {"osr_ffi": osr_open_ms, "aster_ifc": ifc_open_ms, "aster_identity": identity_open_ms},
            "graphs": {
                "osr_nodes": router.node_count(), "osr_ways": router.way_count(),
                "aster_nodes": ifc.node_count(), "aster_arcs": ifc.arc_count(),
                "aster_ifc_partitions": ifc.partition_count(), "aster_identity_partitions": identity.partition_count(),
                "aster_heuristic_cost_per_meter": ifc.heuristic_cost_per_meter(),
                "aster_ifc_file_bytes": fs::metadata(&args.ifc_graph)?.len(),
                "aster_identity_file_bytes": fs::metadata(&args.identity_graph)?.len()
            },
            "native_matched_endpoints": match_metadata(&native_matches, city),
            "matched_mismatched_measurements": matched_mismatches,
            "coordinate_mismatched_measurements": coordinate_mismatches,
            "matched_comparison": "One feasible OSR way per coordinate and endpoint role; exact native partial costs and exported endpoint states in both layouts. Native MatchStore lookup and endpoint translation excluded from timing.",
            "coordinate_comparison": "Each engine performs its own matching. Snap semantics differ; report parity before interpreting timings. OSR uses native multi-candidate matching; Aster selects its nearest usable segment.",
            "point_to_point_baseline": "OSR one-to-many Dijkstra with one target, cost-only. This avoids charging native path/geometry reconstruction to only one engine."
        });
        if let Some(parent) = output.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(
            output,
            serde_json::to_vec_pretty(
                &json!({"metadata": metadata, "observations": observations}),
            )?,
        )?;
        eprintln!(
            "wrote {}; matched mismatches={matched_mismatches}, coordinate mismatches={coordinate_mismatches}",
            output.display()
        );
        if args.fail_on_matched_mismatch && matched_mismatches != 0 {
            bail!(
                "matched OSR parity failed; observations were saved, and speedups for disagreeing rows are null"
            );
        }
        Ok(())
    };
    if args.city != "all" {
        return run_city(cities[0], &args.output);
    }
    let mut completed = Vec::new();
    let mut failures = Vec::new();
    let checkpoint = |completed: &[String], failures: &[Value], status: &str| -> Result<()> {
        let path = args
            .output
            .join(format!("{}-benchmark-status.json", args.profile));
        let temporary = path.with_extension("json.tmp");
        fs::write(
            &temporary,
            serde_json::to_vec_pretty(&json!({
                "graph_scope": ifc.metadata().extra.get("graph_scope"),
                "status": status, "completed_cities": completed, "failures": failures,
            }))?,
        )?;
        fs::rename(temporary, path)?;
        Ok(())
    };
    checkpoint(&completed, &failures, "running")?;
    for city in &cities {
        let output = args
            .output
            .join(format!("{}-{}.json", city.id, args.profile));
        match run_city(city, &output) {
            Ok(()) => completed.push(city.id.clone()),
            Err(error) => {
                eprintln!("{} {} failed: {error:#}", city.id, args.profile);
                failures.push(json!({"stage": format!("{}-{}", city.id, args.profile),
                                     "error": format!("{error:#}")}));
            }
        }
        // Keep results from other cities even if one query corpus fails.
        checkpoint(&completed, &failures, "running")?;
    }
    checkpoint(
        &completed,
        &failures,
        if failures.is_empty() {
            "succeeded"
        } else {
            "failed"
        },
    )?;
    ensure!(
        failures.is_empty(),
        "{} city benchmark(s) failed; results were saved",
        failures.len()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_is_nearest_rank() {
        assert_eq!(percentile(&[4.0, 1.0, 3.0, 2.0], 0.5), 2.0);
        assert_eq!(percentile(&[4.0, 1.0, 3.0, 2.0], 0.95), 4.0);
    }

    #[test]
    fn corpus_has_local_queries_and_descriptive_city_bounds() {
        let corpus: Cities = serde_json::from_str(include_str!(
            "../../../benchmarks/aster-germany/cities.json"
        ))
        .unwrap();
        for city in &corpus.cities {
            assert!(
                queries(
                    city,
                    corpus.minimum_pair_distance_m,
                    corpus.maximum_pair_distance_m
                )
                .len()
                    >= 10
            );
            for point in &city.landmarks {
                assert!(point.lon > city.bbox[0] && point.lon < city.bbox[2]);
                assert!(point.lat > city.bbox[1] && point.lat < city.bbox[3]);
            }
        }
    }

    #[test]
    fn all_cities_selection_preserves_corpus_and_rejects_ambiguous_outputs() {
        let mut corpus: Cities = serde_json::from_str(include_str!(
            "../../../benchmarks/aster-germany/cities.json"
        ))
        .unwrap();
        let selected = selected_cities(&corpus, "all").unwrap();
        assert_eq!(selected.len(), corpus.cities.len());
        assert_eq!(selected[0].id, corpus.cities[0].id);
        assert_eq!(selected_cities(&corpus, "berlin").unwrap().len(), 1);
        assert!(selected_cities(&corpus, "missing").is_err());
        corpus.cities.push(corpus.cities[0].clone());
        assert!(selected_cities(&corpus, "all").is_err());
        corpus.cities.pop();
        corpus.cities[0].id = "../outside".into();
        assert!(selected_cities(&corpus, "all").is_err());
    }
}
