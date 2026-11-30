//! Gentian's regional timetable and bounded-memory street-transfer compiler.

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use catenary::routing_common::feed_policy::{excluded_routing_source, validate_routing_sources};
use catenary::routing_common::routing_regions::{
    RegionSelection, RoutingRegionsConfig, resolve_with_progress,
};
use catenary::routing_common::timetable::{MAX_DAYS, TimetableOwned};
use chrono::Utc;
use clap::Parser;
use postgres::{Client, NoTls};
mod avens;
mod build_generation;
mod compile;
mod external_assembly;
mod file_sizes;
mod footpath_benchmark;
mod footpath_runs;
mod footpaths;
mod transfer_matching;
mod transfer_rules;

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about = "Compile regional RAPTOR timetables with streamed OSR or Avens footpaths"
)]
#[command(group(clap::ArgGroup::new("transfer_mode").args(["build", "benchmark_footpaths"])))]
struct Args {
    /// Output v6 seconds-precision binary. Optional when only listing selected chateaux.
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// First UTC traffic day in Unix days. Defaults to one week before today (UTC).
    #[arg(long)]
    first_utc_day: Option<i32>,

    /// Number of UTC days to compile. Defaults to Nigiri's 365 days plus
    /// one lookback week.
    #[arg(long)]
    day_count: Option<u32>,

    /// Register sources as CHATEAU,ONESTOP_FEED_ID,ATTEMPT_ID; repeatable.
    #[arg(
        long = "source",
        value_name = "CHATEAU,FEED,ATTEMPT",
        conflicts_with = "region"
    )]
    sources: Vec<String>,

    /// Resolve this configured region through PostGIS, including whole chateaux.
    #[arg(long, value_name = "REGION_ID", conflicts_with = "sources")]
    region: Option<String>,

    /// TOML definition of routable regions.
    #[arg(long, default_value = "routing_regions.toml")]
    regions_config: PathBuf,

    /// PostgreSQL connection string. Defaults to DATABASE_URL.
    #[arg(long, env = "DATABASE_URL")]
    database_url: Option<String>,

    #[arg(long, requires = "region", conflicts_with = "list_chateaux")]
    build: bool,

    /// Directory containing an extracted native OSR graph. Transfers are computed
    /// in-process against the exact location indexes being compiled.
    #[arg(long, requires = "transfer_mode")]
    osr_dir: Option<PathBuf>,

    /// Street search backend. Avens uses Aster graphs and native platform-aware preparation.
    #[arg(long, value_enum, default_value = "osr", requires = "transfer_mode")]
    transfer_backend: footpaths::TransferBackend,

    /// Combined .aster routing file with a foot profile (required for Avens).
    #[arg(long, requires = "transfer_mode")]
    avens_graph: Option<PathBuf>,

    /// Completed manifest binding the Avens graph to its exact native OSR source.
    #[arg(long, requires = "transfer_mode")]
    avens_manifest: Option<PathBuf>,

    /// Heap budget for external footpath sorting, merging and per-origin closure.
    #[arg(long, default_value_t = 64, requires = "transfer_mode")]
    footpath_memory_mib: usize,

    /// Budget for the endpoint cache and bounded target batches; excludes graph mappings.
    #[arg(long, default_value_t = 32, requires = "transfer_mode")]
    matching_memory_mib: usize,

    /// Retained Avens label-cache budget. An active query can exceed this amount.
    #[arg(long, default_value_t = 64, requires = "transfer_mode")]
    routing_memory_mib: usize,

    /// Maximum destinations per search batch; endpoint bytes impose a second bound.
    #[arg(long, default_value_t = 1024, requires = "transfer_mode")]
    transfer_batch_size: usize,

    /// Benchmark the real transfer stage from frozen stop JSON, without PostgreSQL.
    #[arg(long, value_name = "STOPS_JSON", requires_all = ["osr_dir", "output", "benchmark_report"],
        conflicts_with_all = ["build", "region", "sources", "list_chateaux", "inspect_timetable", "list_timetable_sizes", "precompute_routing_index"])]
    benchmark_footpaths: Option<PathBuf>,

    #[arg(long, requires = "benchmark_footpaths")]
    benchmark_report: Option<PathBuf>,

    #[arg(long, default_value_t = 900)]
    max_seconds: u32,

    #[arg(long, default_value_t = 1200.0)]
    candidate_meters: f64,

    /// Maximum in-memory schedule buffer for sorting and route assembly.
    /// This does not cap stop indexes, final timetable columns or OSR memory.
    #[arg(long, default_value_t = 64)]
    schedule_memory_mib: usize,

    /// Scratch filesystem for external schedule and footpath runs. Defaults to the output
    /// directory so /tmp tmpfs does not consume the compiler's memory budget.
    #[arg(long, value_name = "DIRECTORY", requires = "transfer_mode")]
    scratch_dir: Option<PathBuf>,

    /// Print resolved chateaux and active feed sources as JSON without writing a timetable.
    #[arg(long, requires = "region")]
    list_chateaux: bool,

    /// Inspect source IDs embedded in a compiled binary, including coach sources.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["region", "sources", "build", "list_chateaux", "list_timetable_sizes", "output"])]
    inspect_timetable: Option<PathBuf>,

    /// Print the actual file size of every configured region timetable.
    /// Does not require a database connection.
    #[arg(long, conflicts_with_all = ["region", "sources", "build", "list_chateaux"])]
    list_timetable_sizes: bool,

    /// Build/rebuild immutable routing indexes for an existing Gentian timetable.
    /// No database access or OSR graph is required.
    #[arg(long, value_name = "TIMETABLE_PATH", conflicts_with_all = ["region", "sources", "build", "list_chateaux", "list_timetable_sizes", "inspect_timetable", "output"])]
    precompute_routing_index: Option<PathBuf>,

    /// Override the configured timetable directory when listing file sizes.
    #[arg(long, requires = "list_timetable_sizes")]
    data_dir: Option<PathBuf>,

    /// Run the process with a lower priority (nice value).
    #[arg(long, default_value_t = false)]
    low_priority: bool,
}

impl Args {
    fn transfer_options(&self) -> Result<footpaths::TransferOptions<'_>> {
        Ok(footpaths::TransferOptions {
            backend: self.transfer_backend,
            osr_dir: self
                .osr_dir
                .as_deref()
                .context("--osr-dir is required for platform-aware transfer preparation")?,
            avens_graph: self.avens_graph.as_deref(),
            avens_manifest: self.avens_manifest.as_deref(),
            max_seconds: self.max_seconds,
            candidate_meters: self.candidate_meters,
            footpath_memory_mib: self.footpath_memory_mib,
            matching_memory_mib: self.matching_memory_mib,
            routing_memory_mib: self.routing_memory_mib,
            batch_size: self.transfer_batch_size,
        })
    }
}

/// Compile 365 service days from today and retain the preceding week so
/// overnight services remain available at the beginning of the horizon.
const DEFAULT_SERVICE_DAYS: u32 = 365;
const LOOKBACK_DAYS: i32 = 7;

fn excluded_chateau(chateau: &str) -> bool {
    excluded_routing_source(chateau, "")
}

/// Inspect the actual compiled sources, not the region resolver output.
fn inspect_timetable(path: &Path) -> Result<()> {
    use catenary::routing_common::timetable_mmap::MappedTimetable;
    let mapped = MappedTimetable::open(path)?;
    let tt = mapped.view()?;
    let sources = tt
        .sources()
        .iter()
        .map(|source| {
            Ok(serde_json::json!({
                "chateau": tt.get_string(source.chateau).context("invalid chateau")?,
                "feed_id": tt.get_string(source.onestop_feed_id).context("invalid feed id")?,
                "attempt_id": tt.get_string(source.attempt_id).context("invalid attempt id")?,
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "path": path.display().to_string(),
            "source_count": tt.sources().len(),
            "route_count": tt.route_transport_ranges().len(),
            "sources": sources,
        }))?
    );
    validate_routing_sources(&tt)
}

fn exclude_chateaux(selection: &mut RegionSelection) {
    selection
        .chateaux
        .retain(|chateau| !excluded_chateau(chateau));
    selection
        .sources
        .retain(|source| !excluded_routing_source(&source.chateau, &source.onestop_feed_id));
}

fn add_explicit_sources(tt: &mut TimetableOwned, sources: &[String]) -> Result<()> {
    for value in sources {
        let components: Vec<_> = value.splitn(3, ',').collect();
        ensure!(
            components.len() == 3 && components.iter().all(|x| !x.is_empty()),
            "invalid --source: expected CHATEAU,FEED,ATTEMPT"
        );
        if excluded_routing_source(components[0], components[1]) {
            eprintln!("Gentian: skipping excluded chateau {}", components[0]);
            continue;
        }
        tt.add_source(components[0], components[1], components[2])?;
    }
    Ok(())
}

fn resolve_horizon(
    first_day_override: Option<i32>,
    day_count_override: Option<u32>,
    today_utc_day: i32,
) -> Result<(i32, u32)> {
    let first_utc_day = match first_day_override {
        Some(day) => day,
        None => today_utc_day
            .checked_sub(LOOKBACK_DAYS)
            .context("UTC day underflow computing timetable lookback")?,
    };
    let day_count = day_count_override.unwrap_or(DEFAULT_SERVICE_DAYS + LOOKBACK_DAYS as u32);
    ensure!(
        (1..=MAX_DAYS as u32).contains(&day_count),
        "day count must be between 1 and {MAX_DAYS}"
    );
    first_utc_day
        .checked_add(i32::try_from(day_count)?)
        .context("timetable horizon exceeds i32 UTC day range")?;
    Ok((first_utc_day, day_count))
}

fn main() -> Result<()> {
    let args = Args::parse();

    #[cfg(not(windows))]
    if args.low_priority {
        if let Err(e) = rustix::process::nice(10) {
            eprintln!("Failed to set priority: {}", e);
        } else {
            println!("Process priority set to low (nice +10).");
        }
    }

    if let Some(input) = args.benchmark_footpaths.as_deref() {
        let output = args.output.as_deref().context("--output is required")?;
        let report = args
            .benchmark_report
            .as_deref()
            .context("--benchmark-report is required")?;
        let scratch = args.scratch_dir.as_deref().unwrap_or_else(|| {
            output
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."))
        });
        return footpath_benchmark::run(input, output, report, &args.transfer_options()?, scratch);
    }
    if let Some(path) = args.precompute_routing_index.as_deref() {
        let _reservation = build_generation::Reservation::acquire(path, false)?;
        let output = catenary::routing_common::routing_index::build_for_timetable(path)?;
        println!("Published precomputed routing index {}", output.display());
        return Ok(());
    }
    if let Some(path) = args.inspect_timetable.as_deref() {
        return inspect_timetable(path);
    }
    if args.list_timetable_sizes {
        let config = RoutingRegionsConfig::load(&args.regions_config)?;
        return file_sizes::print_configured(
            &config,
            &args.regions_config,
            args.data_dir.as_deref(),
        );
    }
    let mut selection = if let Some(id) = &args.region {
        let startup = Instant::now();
        eprintln!(
            "Gentian startup: reading routing regions configuration {}",
            args.regions_config.display()
        );
        let step = Instant::now();
        let config = RoutingRegionsConfig::load(&args.regions_config)?;
        eprintln!(
            "Gentian startup: loaded routing regions configuration in {:?}",
            step.elapsed()
        );

        let url = args
            .database_url
            .as_deref()
            .context("--database-url or DATABASE_URL is required with --region")?;
        eprintln!("Gentian startup: connecting to PostgreSQL for region {id}");
        let step = Instant::now();
        let mut client = Client::connect(url, NoTls)
            .context("connecting to Postgres to resolve routing region")?;
        eprintln!(
            "Gentian startup: connected to PostgreSQL in {:?}",
            step.elapsed()
        );

        let resolved =
            resolve_with_progress(&config, &args.regions_config, id, &mut client, |stage| {
                eprintln!("Gentian startup: {stage}")
            })?;
        eprintln!(
            "Gentian startup: region {id} resolved in {:?}",
            startup.elapsed()
        );
        Some(resolved)
    } else {
        None
    };
    if let Some(selection) = selection.as_mut() {
        let before_chateaux = selection.chateaux.len();
        let before_sources = selection.sources.len();
        exclude_chateaux(selection);
        eprintln!(
            "Gentian startup: excluded {} chateaux and {} sources; {} chateaux and {} sources remain",
            before_chateaux - selection.chateaux.len(),
            before_sources - selection.sources.len(),
            selection.chateaux.len(),
            selection.sources.len()
        );
    }

    if args.list_chateaux {
        let selection = selection.as_ref().context("--region is required")?;
        println!("{}", serde_json::to_string_pretty(selection)?);
        return Ok(());
    }

    let utc_day_today = i32::try_from(catenary_time::utc_now().timestamp().div_euclid(86_400))
        .context("current UTC day exceeds i32 range")?;
    let (first_utc_day, day_count) =
        resolve_horizon(args.first_utc_day, args.day_count, utc_day_today)?;
    let start = chrono::DateTime::<Utc>::from_timestamp(i64::from(first_utc_day) * 86_400, 0)
        .context("invalid start of timetable horizon")?;
    let last = chrono::DateTime::<Utc>::from_timestamp(
        (i64::from(first_utc_day) + i64::from(day_count) - 1) * 86_400,
        0,
    )
    .context("invalid end of timetable horizon")?;
    eprintln!(
        "Gentian timetable horizon: {} through {} ({} UTC days)",
        start.date_naive(),
        last.date_naive(),
        day_count
    );

    if args.build {
        let selection = selection.as_ref().context("--region is required")?;
        ensure!(
            !selection.sources.is_empty(),
            "routing region {} has no eligible GTFS sources after excluding FlixBus",
            selection.id
        );
        let url = args
            .database_url
            .as_deref()
            .context("DATABASE_URL is required")?;
        let mut client = Client::connect(url, NoTls)?;
        let output = match args.output.as_deref().filter(|p| !p.as_os_str().is_empty()) {
            Some(path) => path.to_path_buf(),
            None => {
                let config = RoutingRegionsConfig::load(&args.regions_config)?;
                config.timetable_path(&args.regions_config, &selection.id, None)?
            }
        };
        compile::build(
            &mut client,
            &selection.sources,
            first_utc_day,
            day_count,
            &args.transfer_options()?,
            &output,
            args.scratch_dir.as_deref(),
            args.schedule_memory_mib,
        )?;
        return file_sizes::print_published(&selection.id, &output);
    }
    let output = match args.output.as_deref().filter(|p| !p.as_os_str().is_empty()) {
        Some(path) => path.to_path_buf(),
        None => {
            let selection = selection
                .as_ref()
                .context("--output is required unless --region is set")?;
            let config = RoutingRegionsConfig::load(&args.regions_config)?;
            config.timetable_path(&args.regions_config, &selection.id, None)?
        }
    };
    let _reservation = build_generation::Reservation::acquire(&output, false)?;
    let mut tt = TimetableOwned::empty(first_utc_day, day_count);
    if let Some(selection) = &selection {
        ensure!(
            !selection.chateaux.is_empty(),
            "routing region {} intersects no chateaux",
            selection.id
        );
        ensure!(
            !selection.sources.is_empty(),
            "routing region {} has no completed production GTFS imports",
            selection.id
        );
        for source in &selection.sources {
            tt.add_source(&source.chateau, &source.onestop_feed_id, &source.attempt_id)?;
        }
    } else {
        add_explicit_sources(&mut tt, &args.sources)?;
    }

    let bytes = catenary::routing_common::timetable_mmap::publish(&tt, &output)?;
    println!(
        "Wrote V6 seconds-precision schema-only timetable: {} bytes, {} sources; no compiled routes or transports",
        bytes,
        tt.sources.len()
    );
    if let Some(selection) = &selection {
        file_sizes::print_published(&selection.id, &output)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transfer_arguments_cannot_fall_through_to_schema_only_publication() {
        for extra in [
            ["--osr-dir", "native"],
            ["--transfer-backend", "avens"],
            ["--transfer-backend", "osr"],
            ["--avens-graph", "region.aster"],
            ["--avens-manifest", "manifest.json"],
            ["--scratch-dir", "scratch"],
            ["--footpath-memory-mib", "32"],
        ] {
            let mut args = vec!["gentian", "--output", "existing.bin"];
            args.extend(extra);
            assert!(Args::try_parse_from(args).is_err(), "accepted {extra:?}");
        }
        assert!(
            Args::try_parse_from([
                "gentian",
                "--build",
                "--region",
                "berlin",
                "--osr-dir",
                "native",
                "--transfer-backend",
                "avens",
                "--avens-graph",
                "region.aster",
                "--avens-manifest",
                "manifest.json",
                "--output",
                "new.bin",
            ])
            .is_ok()
        );
        assert!(
            Args::try_parse_from([
                "gentian",
                "--benchmark-footpaths",
                "stops.json",
                "--osr-dir",
                "native",
                "--output",
                "new.bin",
                "--benchmark-report",
                "report.json",
                "--transfer-backend",
                "avens",
                "--avens-graph",
                "region.aster",
                "--avens-manifest",
                "manifest.json",
            ])
            .is_ok()
        );
    }

    #[test]
    fn flixbus_chateaux_are_available_in_region_selection() {
        use catenary::routing_common::routing_regions::ChateauSource;

        let chateaux = ["flixbus~america", "other", "flixbus~europe"];
        let mut selection = RegionSelection {
            id: "test".into(),
            name: "Test".into(),
            chateaux: chateaux.iter().map(|chateau| (*chateau).into()).collect(),
            sources: chateaux
                .iter()
                .map(|chateau| ChateauSource {
                    chateau: (*chateau).into(),
                    onestop_feed_id: format!("feed-{chateau}"),
                    attempt_id: "attempt".into(),
                })
                .collect(),
        };
        exclude_chateaux(&mut selection);
        assert_eq!(selection.chateaux.len(), 3);
        assert_eq!(selection.sources.len(), 3);
        assert!(
            selection
                .sources
                .iter()
                .any(|source| source.chateau == "flixbus~america")
        );
    }

    #[test]
    fn explicit_sources_include_flixbus_and_validate_source_syntax() {
        let mut tt = TimetableOwned::empty(0, 1);
        add_explicit_sources(
            &mut tt,
            &[
                "flixbus~america,feed-us,attempt".into(),
                "other,feed-other,attempt".into(),
                "flixbus~europe,feed-eu,attempt".into(),
                "remapped,f-flixbus~us,attempt".into(),
                "remapped,f-flixbus~eu,attempt".into(),
            ],
        )
        .unwrap();
        assert_eq!(tt.sources.len(), 5);
        assert!(add_explicit_sources(&mut tt, &["invalid".into()]).is_err());
    }

    #[test]
    fn renamed_flixbus_feeds_are_routable_in_us_region() {
        use catenary::routing_common::routing_regions::ChateauSource;
        let mut selection = RegionSelection {
            id: "us".into(),
            name: "US".into(),
            chateaux: vec!["other".into()],
            sources: vec![
                ChateauSource {
                    chateau: "other".into(),
                    onestop_feed_id: "f-flixbus~us".into(),
                    attempt_id: "a".into(),
                },
                ChateauSource {
                    chateau: "other".into(),
                    onestop_feed_id: "regular".into(),
                    attempt_id: "a".into(),
                },
            ],
        };
        exclude_chateaux(&mut selection);
        assert_eq!(selection.sources.len(), 2);
        assert!(
            selection
                .sources
                .iter()
                .any(|source| source.onestop_feed_id == "f-flixbus~us")
        );
    }

    #[test]
    fn default_horizon_is_today_with_one_lookback_week_and_365_service_days() {
        // 2026-10-22 is UTC day 20748.
        assert_eq!(resolve_horizon(None, None, 20748).unwrap(), (20741, 372));
    }

    #[test]
    fn explicit_horizon_overrides_are_independent() {
        assert_eq!(resolve_horizon(Some(0), None, 20748).unwrap(), (0, 372));
        assert_eq!(resolve_horizon(None, Some(35), 20748).unwrap(), (20741, 35));
        assert_eq!(
            resolve_horizon(Some(20745), Some(35), 20748).unwrap(),
            (20745, 35)
        );
    }

    #[test]
    fn invalid_horizons_are_rejected() {
        assert!(resolve_horizon(None, Some(0), 20748).is_err());
        assert!(resolve_horizon(None, Some(MAX_DAYS as u32 + 1), 20748).is_err());
        assert!(resolve_horizon(None, None, i32::MIN).is_err());
        assert!(resolve_horizon(Some(i32::MAX), Some(2), 20748).is_err());
    }

    #[test]
    fn date_flags_are_optional() {
        let args = Args::try_parse_from(["gentian", "--output", "timetable.bin"]).unwrap();
        assert!(args.first_utc_day.is_none());
        assert!(args.day_count.is_none());
    }
}
