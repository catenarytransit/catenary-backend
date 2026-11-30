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
    /// Additional explicit 50–300 km beeline cycling pairs, sharing these open graphs.
    #[arg(long)]
    long_distance_cycling: Option<PathBuf>,
    #[arg(long, default_value_t = 3)]
    long_distance_repetitions: usize,
    #[arg(long, default_value_t = 1)]
    long_distance_warmups: usize,
    /// Strict exclusive cutoff; 65535 is the pinned native comparator's largest bound.
    #[arg(long, default_value_t = 65535)]
    long_distance_max_cost: u32,
    /// Write all observations, then fail if a primary matched comparison disagrees.
    #[arg(long)]
    fail_on_matched_mismatch: bool,
    /// Write all observations, then fail if coordinate routing disagrees with native OSR.
    #[arg(long)]
    fail_on_coordinate_mismatch: bool,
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

#[derive(Deserialize)]
struct LongDistanceCorpus {
    format_version: u32,
    profile: String,
    distance_measure: String,
    minimum_pair_distance_m: f64,
    maximum_pair_distance_m: f64,
    #[serde(flatten)]
    region: City,
    pairs: Vec<ExplicitPair>,
}

#[derive(Deserialize)]
struct ExplicitPair {
    id: String,
    origin: usize,
    destination: usize,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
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
    /// Separate from parity: equal-cost paths can have different lengths.
    route_distances_m: Vec<Option<f64>>,
}

#[derive(Serialize)]
struct Observation {
    suite: Suite,
    query: Query,
    measurements: Vec<Measurement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    distance_verification: Option<Value>,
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

fn is_exact_candidate_match(
    candidate: &ffi::RawWayCandidate,
    matched: &ffi::RawMatchResult,
) -> bool {
    // lookup::complete_match falls back to a new geometric lookup when the
    // supplied way is unusable. A usable *different* result is not evidence
    // that this candidate is usable (even if fallback returns only one way).
    matched.has_valid_shape()
        && matched.level_codes.as_slice() == [0]
        && matched.way_indices.as_slice() == [candidate.way_index]
        && matched.distance_to_way.as_slice() == [candidate.distance_to_way]
        && matched.nodes.iter().all(|pair| {
            [
                (&pair.left, &candidate.left),
                (&pair.right, &candidate.right),
            ]
            .into_iter()
            .all(|(node, raw)| {
                node.node_index == u32::MAX
                    || (node.node_index == raw.node_index
                        && node.distance_to_node == raw.distance_to_node)
            })
        })
        && matched.nodes.iter().any(|pair| {
            [&pair.left, &pair.right]
                .into_iter()
                .any(|node| node.node_index != u32::MAX && node.cost != u32::MAX)
        })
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
        if is_exact_candidate_match(&candidate, &matched) {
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
        let index = router.append_lookup_match(
            origins.pin_mut(),
            &point,
            &source_options,
            std::slice::from_ref(&candidate),
        )?;
        let raw = router.export_match(&origins, index)?;
        ensure!(
            is_exact_candidate_match(&candidate, &raw),
            "{} origin {} at {},{}: cached native lookup changed verified way {} to {:?}",
            city.id,
            landmark.name,
            point.lat,
            point.lon,
            candidate.way_index,
            raw.way_indices
        );
        origin_indices.push(index);
        origin_raw.push(raw);
        let candidate = one_candidate(router, &point, &destination_options)
            .with_context(|| format!("destination {}", landmark.name))?;
        let index = router.append_lookup_match(
            destinations.pin_mut(),
            &point,
            &destination_options,
            std::slice::from_ref(&candidate),
        )?;
        let raw = router.export_match(&destinations, index)?;
        ensure!(
            is_exact_candidate_match(&candidate, &raw),
            "{} destination {} at {},{}: cached native lookup changed verified way {} to {:?}",
            city.id,
            landmark.name,
            point.lat,
            point.lon,
            candidate.way_index,
            raw.way_indices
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

fn prepare_translated(
    graph: &Graph,
    matches: &NativeMatches,
    city: &City,
    layout: &str,
) -> Result<TranslatedMatches> {
    Ok(TranslatedMatches {
        origins: matches
            .origin_raw
            .iter()
            .zip(&city.landmarks)
            .map(|(raw, landmark)| {
                translate(graph, raw, true).with_context(|| {
                    format!(
                        "{} {layout} origin {} at {},{} (native ways {:?})",
                        city.id, landmark.name, landmark.lat, landmark.lon, raw.way_indices
                    )
                })
            })
            .collect::<Result<_>>()?,
        destinations: matches
            .destination_raw
            .iter()
            .zip(&city.landmarks)
            .map(|(raw, landmark)| {
                Ok(Target {
                    connectors: translate(graph, raw, false).with_context(|| {
                        format!(
                            "{} {layout} destination {} at {},{} (native ways {:?})",
                            city.id, landmark.name, landmark.lat, landmark.lon, raw.way_indices
                        )
                    })?,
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
                id: None,
                origin,
                destinations: vec![destination],
                shape: "point_to_point",
                beeline_distances_m: vec![distance],
            });
        }
        if eligible.len() > 1 {
            queries.push(Query {
                id: None,
                origin,
                destinations: eligible.iter().map(|p| p.0).collect(),
                shape: "one_to_many",
                beeline_distances_m: eligible.iter().map(|p| p.1).collect(),
            });
        }
    }
    queries
}

fn valid_output_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn long_distance_queries(corpus: &LongDistanceCorpus) -> Result<Vec<Query>> {
    ensure!(
        corpus.format_version == 1,
        "unsupported long-distance corpus format"
    );
    ensure!(
        corpus.profile == "bike",
        "long-distance corpus must use cycling"
    );
    ensure!(
        corpus.distance_measure == "beeline",
        "pair eligibility must specify beeline distance"
    );
    ensure!(
        corpus.minimum_pair_distance_m == 50_000.0 && corpus.maximum_pair_distance_m == 300_000.0,
        "long-distance pair eligibility must be 50–300 km"
    );
    ensure!(
        valid_output_id(&corpus.region.id),
        "unsafe long-distance corpus ID"
    );
    ensure!(!corpus.pairs.is_empty(), "empty long-distance pair list");
    for point in &corpus.region.landmarks {
        ensure!(
            point.lat.is_finite()
                && (-90.0..=90.0).contains(&point.lat)
                && point.lon.is_finite()
                && (-180.0..=180.0).contains(&point.lon),
            "invalid coordinates for long-distance landmark {}",
            point.name
        );
    }
    let mut ids = std::collections::BTreeSet::new();
    let mut endpoints = std::collections::BTreeSet::new();
    corpus
        .pairs
        .iter()
        .map(|pair| {
            ensure!(
                valid_output_id(&pair.id) && ids.insert(&pair.id),
                "invalid/duplicate long-distance pair ID: {}",
                pair.id
            );
            ensure!(
                pair.origin != pair.destination
                    && endpoints.insert((pair.origin, pair.destination)),
                "duplicate or reflexive long-distance pair: {}",
                pair.id
            );
            let from = corpus
                .region
                .landmarks
                .get(pair.origin)
                .with_context(|| format!("{} origin index outside corpus", pair.id))?;
            let to = corpus
                .region
                .landmarks
                .get(pair.destination)
                .with_context(|| format!("{} destination index outside corpus", pair.id))?;
            let distance = beeline(from, to);
            ensure!(
                (corpus.minimum_pair_distance_m..=corpus.maximum_pair_distance_m)
                    .contains(&distance),
                "{} beeline distance {:.1} km is outside 50–300 km",
                pair.id,
                distance / 1000.0
            );
            Ok(Query {
                id: Some(pair.id.clone()),
                origin: pair.origin,
                destinations: vec![pair.destination],
                shape: "point_to_point",
                beeline_distances_m: vec![distance],
            })
        })
        .collect()
}

fn validate_native_max_cost(max_cost: u32) -> Result<()> {
    ensure!(
        (1..=u32::from(u16::MAX)).contains(&max_cost),
        "native one-to-many comparator requires max_cost in 1..=65535 (exclusive)"
    );
    Ok(())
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
    route_distances_m: Vec<Option<f64>>,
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
    verify_distance_range: bool,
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
                // Cost-only native results may report zero; that is not a
                // measured zero-length route. Long queries reconstruct once
                // outside the timed samples below.
                route_distances_m: routes
                    .iter()
                    .map(|r| (r.found && r.distance_meters > 0.0).then_some(r.distance_meters))
                    .collect(),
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
            route_distances_m: routes
                .iter()
                .map(|r| r.as_ref().map(|route| route.distance_mm as f64 / 1000.0))
                .collect(),
        })
    }

    fn native_distance_routes(&self, suite: Suite, query: &Query) -> Result<Vec<ffi::RouteResult>> {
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
        let options = ffi::RoutingOptions {
            include_segments: true,
            ..self.native_options.clone()
        };
        Ok(match suite {
            Suite::Matched => self.router.route_one_to_many_cached(
                &self.native_matches.origins,
                self.native_matches.origin_indices[query.origin],
                &self.native_matches.destinations,
                &destination_indices,
                &options,
            )?,
            Suite::Coordinates => self.router.one_to_many(
                &self.city.landmarks[query.origin].native(),
                &destination_coordinates,
                &options,
                &[],
            )?,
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
        let mut references: Vec<Sample> = engines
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
        let distance_verification = if self.verify_distance_range {
            let mut failures = Vec::<String>::new();
            let mut reconstructed = false;
            let mut native_outcomes_agree = false;
            match self.native_distance_routes(suite, query) {
                Ok(routes) => {
                    let outcomes: Vec<_> = routes.iter().map(Outcome::native).collect();
                    native_outcomes_agree = outcomes == references[0].outcomes;
                    if !native_outcomes_agree {
                        failures.push(format!("native reconstruction changed outcomes: cost-only {:?}, reconstructed {:?}",
                                              references[0].outcomes, outcomes));
                    }
                    references[0].route_distances_m = routes
                        .iter()
                        .map(|r| r.found.then_some(r.distance_meters))
                        .collect();
                    reconstructed = true;
                }
                Err(error) => {
                    failures.push(format!("native distance reconstruction failed: {error:#}"))
                }
            }
            for (engine, sample) in engines.iter().zip(&references) {
                for (target, (outcome, distance)) in sample
                    .outcomes
                    .iter()
                    .zip(&sample.route_distances_m)
                    .enumerate()
                {
                    if !outcome.found {
                        failures.push(format!("{engine:?} target {target}: no route within cost < {}; this may be a cost-bound, matching, or connectivity failure",
                                              self.native_options.max_cost));
                    } else if !distance
                        .is_some_and(|d| d.is_finite() && (50_000.0..=300_000.0).contains(&d))
                    {
                        failures.push(format!("{engine:?} target {target}: routed distance {distance:?} m is missing or outside 50–300 km"));
                    }
                }
            }
            Some(
                json!({"native_reconstructed": reconstructed, "native_outcomes_agree": native_outcomes_agree,
                "passed": failures.is_empty(),
                "route_distance_range_m": [50_000, 300_000], "failures": failures,
                "timing_scope": "Native path reconstruction occurs once after, and outside, timed cost-only samples. Aster distances come from reference-query labels."}),
            )
        } else {
            None
        };
        let distance_valid = distance_verification
            .as_ref()
            .is_none_or(|v| v["passed"].as_bool() == Some(true));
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
                        && distance_valid
                        && engine != Engine::OsrFfi
                        && p50_us > 0.0)
                        .then_some(baseline / p50_us),
                    samples_us: samples[index].clone(),
                    search_stats: references[index].stats.clone(),
                    route_distances_m: references[index].route_distances_m.clone(),
                }
            })
            .collect();
        Ok(Observation {
            suite,
            query: query.clone(),
            measurements,
            distance_verification,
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
            valid_output_id(&city.id),
            "city IDs must be safe output file names"
        );
        ensure!(ids.insert(&city.id), "duplicate city ID: {}", city.id);
    }
    Ok(selected)
}

#[derive(Clone, Copy)]
struct RunSettings {
    workload: &'static str,
    repetitions: usize,
    warmups: usize,
    max_cost: u32,
    minimum_pair_distance_m: f64,
    maximum_pair_distance_m: f64,
    verify_distance_range: bool,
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
    let local_settings = RunSettings {
        workload: "local",
        repetitions: args.repetitions,
        warmups: args.warmups,
        max_cost: args
            .max_cost
            .unwrap_or(if args.profile == "foot" { 3600 } else { 1800 }),
        minimum_pair_distance_m: config.minimum_pair_distance_m,
        maximum_pair_distance_m: config.maximum_pair_distance_m,
        verify_distance_range: false,
    };
    validate_native_max_cost(local_settings.max_cost)?;
    let long_distance: Option<(LongDistanceCorpus, Vec<Query>)> = args
        .long_distance_cycling
        .as_ref()
        .map(|path| -> Result<_> {
            ensure!(
                args.profile == "bike" && args.city == "all",
                "--long-distance-cycling requires --profile bike --city all"
            );
            ensure!(
                args.long_distance_repetitions >= 3,
                "long-distance measurements require at least 3 repetitions"
            );
            validate_native_max_cost(args.long_distance_max_cost)?;
            let corpus: LongDistanceCorpus = serde_json::from_slice(&fs::read(path)?)?;
            let explicit = long_distance_queries(&corpus)?;
            ensure!(
                cities.iter().all(|city| city.id != corpus.region.id),
                "long-distance corpus ID collides with a local city"
            );
            Ok((corpus, explicit))
        })
        .transpose()?;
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
    let ifc = Graph::open_profile(&args.ifc_graph, &args.profile)?;
    let ifc_open_ms = open_started.elapsed().as_secs_f64() * 1000.0;
    let open_started = Instant::now();
    let identity = Graph::open_profile(&args.identity_graph, &args.profile)?;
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
    let run_city = |city: &City,
                    queries: &[Query],
                    output: &Path,
                    settings: RunSettings|
     -> Result<()> {
        let native_matches = prepare_native(&router, city, profile, args.max_match_distance_m)?;
        let ifc_matches = prepare_translated(&ifc, &native_matches, city, "ifc")?;
        let identity_matches = prepare_translated(&identity, &native_matches, city, "identity")?;
        let max_cost = settings.max_cost;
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
                ..Default::default()
            },
            identity_workspace: SearchWorkspace::default(),
            ifc_workspace: SearchWorkspace::default(),
            astar_workspace: SearchWorkspace::default(),
            verify_distance_range: settings.verify_distance_range,
        };
        ensure!(!queries.is_empty(), "no eligible landmark pairs");
        let mut observations = Vec::new();
        let mut query_failures = Vec::new();
        let checkpoint_report = |observations: &[Observation],
                                 query_failures: &[Value],
                                 completed: bool|
         -> Result<(usize, usize, usize, bool)> {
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
            let distance_failures: Vec<_> = observations
                .iter()
                .filter_map(|observation| {
                    observation
                        .distance_verification
                        .as_ref()
                        .and_then(|verification| {
                            (verification["passed"].as_bool() != Some(true)).then(|| {
                                json!({
                                    "suite": observation.suite, "query": observation.query,
                                    "failures": verification["failures"],
                                })
                            })
                        })
                })
                .collect();
            let failed = (args.fail_on_matched_mismatch && matched_mismatches != 0)
                || (args.fail_on_coordinate_mismatch && coordinate_mismatches != 0)
                || !query_failures.is_empty()
                || !distance_failures.is_empty();
            let mut metadata = json!({
                "format_version": 1, "city": city, "profile": args.profile,
                "graph_scope": ifc.metadata().extra.get("graph_scope"),
                "source_pbf_sha256": ifc.metadata().extra.get("source_pbf_sha256"),
                "graph_open_scope": "once_per_profile_process",
                "query_cities_sharing_graphs": cities.len(),
                "query_corpora_sharing_graphs": cities.len() + usize::from(long_distance.is_some()),
                "graph_paths": {"osr": args.osr_dir, "ifc": args.ifc_graph, "identity": args.identity_graph},
                "osr_revision": OSR_REVISION, "osr_ffi_revision": FFI_REVISION,
                "speed_mps": ifc.metadata().speed_mps,
                "repetitions": settings.repetitions, "warmups": settings.warmups, "query_threads": 1,
                "max_generalized_cost_exclusive": max_cost, "aster_max_generalized_cost_inclusive": max_cost - 1,
                "max_match_distance_m": args.max_match_distance_m,
                "pair_beeline_filter_m": [settings.minimum_pair_distance_m, settings.maximum_pair_distance_m],
                "cache_condition": "Repeated warm queries; open timings are the first open in this process, without filesystem cache eviction.",
                "path_reconstruction": false,
                "untimed_native_path_reconstruction": settings.verify_distance_range,
                "optimization_order": ["generalized_cost", "duration"],
                "first_open_ms": {"osr_ffi": osr_open_ms, "aster_ifc": ifc_open_ms, "aster_identity": identity_open_ms},
                "graphs": {
                    "osr_nodes": router.node_count(), "osr_ways": router.way_count(),
                    "aster_nodes": ifc.node_count(), "aster_arcs": ifc.arc_count(),
                    "aster_ifc_partitions": ifc.partition_count(), "aster_identity_partitions": identity.partition_count(),
                    "aster_heuristic_cost_per_meter": ifc.heuristic_cost_per_meter(),
                    "aster_ifc_file_bytes": fs::metadata(&args.ifc_graph)?.len(),
                    "aster_identity_file_bytes": fs::metadata(&args.identity_graph)?.len(),
                    "file_scope": "shared_dataset_all_profiles",
                    "aster_ifc_storage": ifc.storage_info(),
                    "aster_identity_storage": identity.storage_info(),
                    "canonical_bike_states": ifc.metadata().extra.get("canonical_bike_states")
                },
                "native_matched_endpoints": match_metadata(&native_matches, city),
                "matched_mismatched_measurements": matched_mismatches,
                "coordinate_mismatched_measurements": coordinate_mismatches,
                "matched_comparison": "One feasible OSR way per coordinate and endpoint role; exact native partial costs and exported endpoint states in both layouts. Native MatchStore lookup and endpoint translation excluded from timing.",
                "coordinate_comparison": "Each engine performs its own profile-aware multi-candidate matching with fallback radius expansion. Coordinate parity is checked before interpreting timings; matched comparisons separately fix one verified native way per endpoint role.",
                "point_to_point_baseline": "OSR one-to-many Dijkstra with one target, cost-only. This avoids charging native path/geometry reconstruction to only one engine."
            });
            let progress = json!({
                "workload": settings.workload,
                "status": if !completed { "running" } else if failed { "failed" } else { "succeeded" },
                "planned_observations": queries.len() * 2,
                "completed_observations": observations.len(),
                "processed_queries": observations.len() + query_failures.len(),
                "pair_distance_measure": "beeline",
                "pair_selection": if settings.verify_distance_range { "explicit_directed_pairs" } else { "all_eligible_city_landmarks" },
                "route_distance_validation_m": settings.verify_distance_range.then_some([50_000, 300_000]),
                "query_failures": query_failures,
                "long_distance_validation_failures": distance_failures,
                "unreachable_interpretation": "No route within the matching constraints and strict cost bound; this does not by itself establish disconnected endpoints. Native one-to-many supports at most 65535 exclusive generalized cost.",
                "route_distance_measurement": "Aster accumulates distance in its reference search. For long-distance queries only, native paths are reconstructed once after timing to measure routed distance; missing cost-only native distances are null. Distance does not break cost/duration ties and is not part of cost parity.",
            });
            if let Value::Object(progress) = progress {
                metadata.as_object_mut().unwrap().extend(progress);
            }
            if let Some(parent) = output.parent() {
                fs::create_dir_all(parent)?;
            }
            let temporary = output.with_extension("json.tmp");
            fs::write(
                &temporary,
                serde_json::to_vec_pretty(
                    &json!({"metadata": metadata, "observations": observations}),
                )?,
            )?;
            fs::rename(temporary, output)?;
            Ok((
                matched_mismatches,
                coordinate_mismatches,
                distance_failures.len(),
                failed,
            ))
        };
        // A timeout must leave finished pairs reviewable, especially for long
        // routes. Each checkpoint is an atomic complete JSON report.
        checkpoint_report(&observations, &query_failures, false)?;
        for suite in [Suite::Matched, Suite::Coordinates] {
            for query in queries {
                eprintln!(
                    "{} {} {:?} {} {} -> {:?}",
                    city.id, args.profile, suite, query.shape, query.origin, query.destinations
                );
                match bench.measure(suite, query, settings.warmups, settings.repetitions) {
                    Ok(observation) => observations.push(observation),
                    Err(error) => {
                        eprintln!(
                            "{} {suite:?} query {:?} failed: {error:#}",
                            city.id, query.id
                        );
                        query_failures.push(json!({"suite": suite, "query": query,
                                                  "error": format!("{error:#}")}));
                    }
                }
                checkpoint_report(&observations, &query_failures, false)?;
            }
        }
        let (matched_mismatches, coordinate_mismatches, distance_failure_count, failed) =
            checkpoint_report(&observations, &query_failures, true)?;
        eprintln!(
            "wrote {}; matched mismatches={matched_mismatches}, coordinate mismatches={coordinate_mismatches}",
            output.display()
        );
        if failed {
            bail!(
                "benchmark validation failed: {matched_mismatches} matched disagreements, {coordinate_mismatches} coordinate disagreements, {} query errors, {} long-distance validation failures; observations were saved and ineligible speedups are null",
                query_failures.len(),
                distance_failure_count
            );
        }
        Ok(())
    };
    if args.city != "all" {
        let queries = queries(
            cities[0],
            config.minimum_pair_distance_m,
            config.maximum_pair_distance_m,
        );
        return run_city(cities[0], &queries, &args.output, local_settings);
    }
    let mut completed = Vec::new();
    let mut failures = Vec::new();
    let mut long_distance_status = long_distance.as_ref().map(|_| "pending");
    let checkpoint = |completed: &[String],
                      failures: &[Value],
                      status: &str,
                      long_status: Option<&str>|
     -> Result<()> {
        let path = args
            .output
            .join(format!("{}-benchmark-status.json", args.profile));
        let temporary = path.with_extension("json.tmp");
        let mut completed_corpora = completed.to_vec();
        if long_status == Some("succeeded") {
            completed_corpora.push(long_distance.as_ref().unwrap().0.region.id.clone());
        }
        fs::write(
            &temporary,
            serde_json::to_vec_pretty(&json!({
                "graph_scope": ifc.metadata().extra.get("graph_scope"),
                "status": status, "completed_cities": completed, "failures": failures,
                "completed_corpora": completed_corpora, "long_distance_status": long_status,
            }))?,
        )?;
        fs::rename(temporary, path)?;
        Ok(())
    };
    checkpoint(&completed, &failures, "running", long_distance_status)?;
    for city in &cities {
        let output = args
            .output
            .join(format!("{}-{}.json", city.id, args.profile));
        let queries = queries(
            city,
            config.minimum_pair_distance_m,
            config.maximum_pair_distance_m,
        );
        match run_city(city, &queries, &output, local_settings) {
            Ok(()) => completed.push(city.id.clone()),
            Err(error) => {
                eprintln!("{} {} failed: {error:#}", city.id, args.profile);
                failures.push(json!({"stage": format!("{}-{}", city.id, args.profile),
                                     "error": format!("{error:#}")}));
            }
        }
        // Keep results from other cities even if one query corpus fails.
        checkpoint(&completed, &failures, "running", long_distance_status)?;
    }
    if let Some((corpus, queries)) = &long_distance {
        let output = args.output.join(format!("{}-bike.json", corpus.region.id));
        long_distance_status = Some("running");
        checkpoint(&completed, &failures, "running", long_distance_status)?;
        let settings = RunSettings {
            workload: "long_distance",
            repetitions: args.long_distance_repetitions,
            warmups: args.long_distance_warmups,
            max_cost: args.long_distance_max_cost,
            minimum_pair_distance_m: corpus.minimum_pair_distance_m,
            maximum_pair_distance_m: corpus.maximum_pair_distance_m,
            verify_distance_range: true,
        };
        match run_city(&corpus.region, queries, &output, settings) {
            Ok(()) => long_distance_status = Some("succeeded"),
            Err(error) => {
                long_distance_status = Some("failed");
                eprintln!("long-distance cycling failed: {error:#}");
                failures.push(json!({"stage": format!("{}-bike", corpus.region.id),
                                     "error": format!("{error:#}")}));
            }
        }
    }
    checkpoint(
        &completed,
        &failures,
        if failures.is_empty() {
            "succeeded"
        } else {
            "failed"
        },
        long_distance_status,
    )?;
    ensure!(
        failures.is_empty(),
        "{} query corpus benchmark(s) failed; results were saved",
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

    #[test]
    fn rejects_native_lookup_fallback_as_evidence_for_an_unusable_way() {
        let candidate = ffi::RawWayCandidate {
            distance_to_way: 1.0,
            way_index: 7,
            left: ffi::RawNodeCandidate {
                node_index: 10,
                distance_to_node: 5.0,
            },
            right: ffi::RawNodeCandidate {
                node_index: 20,
                distance_to_node: 8.0,
            },
        };
        let mut matched = ffi::RawMatchResult {
            offsets: vec![0, 1],
            level_codes: vec![0],
            distance_to_way: vec![1.0],
            way_indices: vec![7],
            nodes: vec![ffi::MatchedNodes {
                left: ffi::MatchedNode {
                    node_index: 10,
                    distance_to_node: 5.0,
                    cost: 4,
                },
                right: ffi::MatchedNode {
                    node_index: 20,
                    distance_to_node: 8.0,
                    cost: 6,
                },
            }],
        };
        assert!(is_exact_candidate_match(&candidate, &matched));
        // Native fallback can yield a different single way, not just several.
        matched.way_indices[0] = 8;
        assert!(!is_exact_candidate_match(&candidate, &matched));
        matched.way_indices[0] = 7;
        matched.way_indices.push(8);
        matched.distance_to_way.push(2.0);
        matched.nodes.push(matched.nodes[0].clone());
        matched.offsets[1] = 2;
        assert!(!is_exact_candidate_match(&candidate, &matched));
        matched.way_indices.pop();
        matched.distance_to_way.pop();
        matched.nodes.pop();
        matched.offsets[1] = 1;
        // Profile filtering may legitimately invalidate one side of this way.
        matched.nodes[0].left.node_index = u32::MAX;
        assert!(is_exact_candidate_match(&candidate, &matched));
        matched.nodes[0].right.node_index = u32::MAX;
        assert!(!is_exact_candidate_match(&candidate, &matched));
    }

    #[test]
    fn long_cycling_corpus_is_explicit_bidirectional_and_in_range() {
        let mut corpus: LongDistanceCorpus = serde_json::from_str(include_str!(
            "../../../benchmarks/aster-germany/long-distance-cycling.json"
        ))
        .unwrap();
        let queries = long_distance_queries(&corpus).unwrap();
        assert_eq!(queries.len(), 12);
        for query in &queries {
            assert_eq!(query.shape, "point_to_point");
            assert!(query.id.is_some());
            assert_eq!(query.destinations.len(), 1);
            assert!((50_000.0..=300_000.0).contains(&query.beeline_distances_m[0]));
            assert!(
                queries
                    .iter()
                    .any(|reverse| reverse.origin == query.destinations[0]
                        && reverse.destinations == [query.origin])
            );
        }
        corpus.pairs[0].destination = usize::MAX;
        assert!(long_distance_queries(&corpus).is_err());
        corpus.pairs[0].destination = 1;
        corpus.pairs[0].id = corpus.pairs[1].id.clone();
        assert!(long_distance_queries(&corpus).is_err());
    }

    #[test]
    fn native_cost_bound_is_validated_before_opening_country_graphs() {
        assert!(validate_native_max_cost(0).is_err());
        assert!(validate_native_max_cost(1800).is_ok());
        assert!(validate_native_max_cost(65_535).is_ok());
        assert!(validate_native_max_cost(65_536).is_err());
    }
}
