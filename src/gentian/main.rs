//! Gentian's regional timetable and OSR footpath compiler.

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
use clap::Parser;
use jiff::{Timestamp, tz::Offset};
use postgres::{Client, NoTls};
mod bus_footpath_pruning;
mod compile;
mod external_assembly;
mod file_sizes;
mod footpath_columns;
mod footpath_spool;
mod footpaths;
mod transfer_rules;

#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about = "Compile regional RAPTOR timetables with native OSR footpaths"
)]
struct Args {
    /// Output V4 seconds-precision binary. Optional when only listing selected chateaux.
    #[arg(short, long)]
    output: Option<PathBuf>,

    /// First UTC traffic day in Unix days. Defaults to yesterday (UTC).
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
    #[arg(long, requires = "build")]
    osr_dir: Option<PathBuf>,

    #[arg(long, default_value_t = 900)]
    max_seconds: u32,

    #[arg(long, default_value_t = 1200.0)]
    candidate_meters: f64,

    /// Maximum nominal OSR walking distance (meters) between bus-only stops.
    /// Omit to retain the existing transfer generation limits.
    #[arg(long, requires = "build", value_parser = clap::value_parser!(u32).range(1..))]
    max_bus_transfer_meters: Option<u32>,

    /// Approximate directional bus-only footpath sparsification (may lose Pareto journeys).
    #[arg(long, requires = "build")]
    prune_redundant_bus_footpaths: bool,

    /// Maximum simultaneous OSR matches/searches and closure searches.
    /// 1 is the serial low-memory fallback; higher counts trade search scratch
    /// for throughput. The native graph and completed columns are not replicated.
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..=32))]
    transfer_workers: u32,

    /// Maximum in-memory schedule buffer for sorting and route assembly.
    /// This does not cap stop indexes, final timetable columns or OSR memory.
    #[arg(long, default_value_t = 64)]
    schedule_memory_mib: usize,

    /// Scratch filesystem for external schedule runs. Defaults to the output
    /// directory so /tmp tmpfs does not consume the compiler's memory budget.
    #[arg(long, value_name = "DIRECTORY", requires = "build")]
    scratch_dir: Option<PathBuf>,

    /// Print resolved chateaux and active feed sources as JSON without writing a timetable.
    #[arg(long, requires = "region")]
    list_chateaux: bool,

    /// Inspect source IDs embedded in a compiled binary, including coach sources.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["region", "sources", "build", "list_chateaux", "list_timetable_sizes", "output"])]
    inspect_timetable: Option<PathBuf>,

    /// Include incoming and outgoing footpaths for exact stop names (repeatable).
    #[arg(long, requires = "inspect_timetable", value_name = "STOP_NAME")]
    inspect_footpaths_at: Vec<String>,

    /// Print the actual file size of every configured region timetable.
    /// Does not require a database connection.
    #[arg(long, conflicts_with_all = ["region", "sources", "build", "list_chateaux"])]
    list_timetable_sizes: bool,

    /// Build/rebuild immutable routing indexes for an existing Gentian timetable.
    /// No database access or OSR graph is required.
    #[arg(long, value_name = "TIMETABLE_PATH", conflicts_with_all = ["region", "sources", "build", "list_chateaux", "list_timetable_sizes", "inspect_timetable", "output"])]
    precompute_routing_index: Option<PathBuf>,

    /// Publish exact-speed FILTRA sidecars for an existing compiled timetable.
    #[arg(long, value_name="TIMETABLE_PATH", conflicts_with_all=["region","sources","build","inspect_timetable","precompute_routing_index","output","list_timetable_sizes"])]
    precompute_filtra: Option<PathBuf>,

    /// Exact transfer speed in mm/s; repeat for several speeds.
    #[arg(long, value_name="MM_PER_S", env="GENTIAN_FILTRA_SPEEDS_MM_S", value_delimiter=',')]
    filtra_speed_mm_s: Vec<u32>,

    /// Inclusive certified speed range LOW:HIGH in mm/s; repeat for multiple ranges.
    #[arg(long, value_name="LOW:HIGH", env="GENTIAN_FILTRA_INTERVALS_MM_S", value_delimiter=',')]
    filtra_speed_interval_mm_s: Vec<String>,

    /// Speed range LOW:HIGH in mm/s annotated per footpath (FILTRA with
    /// speed ranges, Delay-ULTRA style); queries at any speed inside use
    /// exactly the footpaths whose range contains it. Repeatable.
    #[arg(long, value_name="LOW:HIGH", env="GENTIAN_FILTRA_RANGES_MM_S", value_delimiter=',')]
    filtra_speed_range_mm_s: Vec<String>,

    /// Witness speeds for --filtra-speed-range-mm-s (geometric grid; more is
    /// stronger pruning and slower preprocessing).
    #[arg(long, default_value_t = 8)]
    filtra_witness_speeds: usize,

    /// Inclusive start of FILTRA's prepared UTC interval.
    #[arg(long)]
    filtra_from_unix: Option<i64>,

    /// Exclusive end of FILTRA's prepared UTC interval.
    #[arg(long)]
    filtra_to_unix: Option<i64>,

    /// Override the configured timetable directory when listing file sizes.
    #[arg(long, requires = "list_timetable_sizes")]
    data_dir: Option<PathBuf>,

    /// Run the process with a lower priority (nice value).
    #[arg(long, default_value_t = false)]
    low_priority: bool,
}

/// MOTIS/Nigiri defaults to TODAY with 365 service days. Its import interval
/// additionally starts one day earlier so previous-day overnight services
/// remain available at the beginning of the requested timetable.
const DEFAULT_SERVICE_DAYS: u32 = 365;
const LOOKBACK_DAYS: i32 = 7;

fn excluded_chateau(chateau: &str) -> bool {
    excluded_routing_source(chateau, "")
}

/// Inspect the actual compiled sources, not the region resolver output.
fn inspect_timetable(path: &Path, stop_names: &[String]) -> Result<()> {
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
    let mut result = serde_json::json!({
        "path": path.display().to_string(),
        "source_count": tt.sources().len(),
        "route_count": tt.route_transport_ranges().len(),
        "sources": sources,
    });
    if !stop_names.is_empty() {
        use catenary::routing_common::timetable::LocationIdx;
        let wanted = stop_names
            .iter()
            .map(|s| s.to_lowercase())
            .collect::<Vec<_>>();
        let describe = |i: usize| {
            serde_json::json!({
                "index": i,
                "name": tt.get_string(tt.location_name()[i]),
                "id": tt.get_string(tt.location_id()[i]),
                "source": tt.location_source()[i].idx(),
                "location_type": tt.location_type()[i],
                "parent": if tt.location_parent()[i] == LocationIdx::INVALID {
                    None
                } else {
                    tt.get_string(tt.location_id()[tt.location_parent()[i].idx()])
                },
            })
        };
        let mut rows = Vec::new();
        for (i, &name) in tt.location_name().iter().enumerate() {
            let Some(name) = tt.get_string(name) else {
                continue;
            };
            if !wanted.contains(&name.to_lowercase()) {
                continue;
            }
            let loc = LocationIdx(u32::try_from(i)?);
            let edges = |paths: &[catenary::routing_common::timetable::PackedFootpath]| {
                paths
                    .iter()
                    .map(|edge| {
                        serde_json::json!({
                            "stop": describe(edge.target().idx()), "seconds": edge.seconds(),
                        })
                    })
                    .collect::<Vec<_>>()
            };
            rows.push(serde_json::json!({
                "stop": describe(i),
                "outgoing": edges(tt.footpaths_from(loc)),
                "incoming": edges(tt.footpaths_to(loc)),
            }));
        }
        result["footpaths"] = serde_json::json!(rows);
    }
    println!("{}", serde_json::to_string_pretty(&result)?);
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

    let mut filtra_speeds = args.filtra_speed_mm_s.clone();
    filtra_speeds.sort_unstable();
    filtra_speeds.dedup();
    let mut filtra_intervals=filtra_speeds.iter().map(|&s|(s,s)).collect::<Vec<_>>();
    for interval in &args.filtra_speed_interval_mm_s {
        let (lo,hi)=interval.split_once(':').context("FILTRA speed interval must be LOW:HIGH (mm/s)")?;
        filtra_intervals.push((lo.parse::<u32>()?,hi.parse::<u32>()?));
    }
    filtra_intervals.sort_unstable();
    filtra_intervals.dedup();
    ensure!(filtra_intervals.iter().all(|&(lo,hi)|300<=lo && lo<=hi && hi<=10_000),
        "FILTRA speed intervals must be ordered within 300..=10000 mm/s");
    let mut filtra_ranges=Vec::new();
    for range in &args.filtra_speed_range_mm_s {
        let (lo,hi)=range.split_once(':').context("FILTRA speed range must be LOW:HIGH (mm/s)")?;
        filtra_ranges.push((lo.parse::<u32>()?,hi.parse::<u32>()?));
    }
    filtra_ranges.sort_unstable();
    filtra_ranges.dedup();
    ensure!(filtra_ranges.iter().all(|&(lo,hi)|300<=lo && lo<=hi && hi<=10_000),
        "FILTRA speed ranges must be ordered within 300..=10000 mm/s");
    ensure!((1..=64).contains(&args.filtra_witness_speeds),"--filtra-witness-speeds must be 1..=64");
    ensure!(args.filtra_from_unix.is_some() == args.filtra_to_unix.is_some(),
        "specify both FILTRA window endpoints or neither");
    let today = chrono::Utc::now().timestamp().div_euclid(86_400) * 86_400;
    let from = args.filtra_from_unix.unwrap_or(today - 86_400);
    let to = args.filtra_to_unix.unwrap_or(today + 3 * 86_400);
    let publish_filtra = |path: &Path| -> Result<()> {
        ensure!(!filtra_intervals.is_empty() || !filtra_ranges.is_empty(),"specify FILTRA speeds, intervals or ranges");
        for &(lo,hi) in &filtra_intervals {
            let output=catenary::routing_common::filtra_sidecar::build_for_interval(path,lo,hi,from,to)?;
            println!("Published FILTRA sidecar {}",output.display());
        }
        for &(lo,hi) in &filtra_ranges {
            let output=catenary::routing_common::filtra_sidecar::build_ranges_for_interval(
                path,lo,hi,args.filtra_witness_speeds,from,to)?;
            println!("Published FILTRA range sidecar {}",output.display());
        }
        Ok(())
    };
    if let Some(path)=args.precompute_filtra.as_deref() {
        return publish_filtra(path);
    }
    if !filtra_intervals.is_empty() || !filtra_ranges.is_empty() || args.filtra_from_unix.is_some() || args.filtra_to_unix.is_some() {
        ensure!(args.build,"FILTRA options require --build or --precompute-filtra");
        ensure!(!filtra_intervals.is_empty() || !filtra_ranges.is_empty(),"FILTRA speeds, intervals or ranges are required");
    }
    if let Some(path) = args.precompute_routing_index.as_deref() {
        let path = catenary::routing_common::timetable_mmap::resolve_published(path)?;
        let output = catenary::routing_common::routing_index::build_for_timetable(&path)?;
        println!("Published precomputed routing index {}", output.display());
        return Ok(());
    }
    if let Some(path) = args.inspect_timetable.as_deref() {
        let path = catenary::routing_common::timetable_mmap::resolve_published(path)?;
        return inspect_timetable(&path, &args.inspect_footpaths_at);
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

    let utc_day_today = i32::try_from(Timestamp::now().as_second().div_euclid(86_400))
        .context("current UTC day exceeds i32 range")?;
    let (first_utc_day, day_count) =
        resolve_horizon(args.first_utc_day, args.day_count, utc_day_today)?;
    let start = Timestamp::from_second(i64::from(first_utc_day) * 86_400)
        .context("invalid start of timetable horizon")?;
    let last =
        Timestamp::from_second((i64::from(first_utc_day) + i64::from(day_count) - 1) * 86_400)
            .context("invalid end of timetable horizon")?;
    eprintln!(
        "Gentian timetable horizon: {} through {} ({} UTC days)",
        Offset::UTC.to_datetime(start).date(),
        Offset::UTC.to_datetime(last).date(),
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
        let osr_dir = args
            .osr_dir
            .as_deref()
            .context("--osr-dir is required for native OSR transfer compilation")?;
        compile::build(
            &mut client,
            &selection.sources,
            first_utc_day,
            day_count,
            osr_dir,
            args.max_seconds,
            args.candidate_meters,
            args.max_bus_transfer_meters,
            &output,
            args.scratch_dir.as_deref(),
            args.schedule_memory_mib,
            args.prune_redundant_bus_footpaths,
            (args.transfer_workers as usize).min(
                std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1),
            ),
        )?;
        if !filtra_intervals.is_empty() || !filtra_ranges.is_empty() { publish_filtra(&output)?; }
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
                    service_start_date: None,
                    service_end_date: None,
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
                    service_start_date: None,
                    service_end_date: None,
                },
                ChateauSource {
                    chateau: "other".into(),
                    onestop_feed_id: "regular".into(),
                    attempt_id: "a".into(),
                    service_start_date: None,
                    service_end_date: None,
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
    fn default_horizon_is_today_with_one_lookback_day_and_365_service_days() {
        // 2026-10-22 is UTC day 20748.
        assert_eq!(resolve_horizon(None, None, 20748).unwrap(), (20747, 366));
    }

    #[test]
    fn explicit_horizon_overrides_are_independent() {
        assert_eq!(resolve_horizon(Some(0), None, 20748).unwrap(), (0, 366));
        assert_eq!(resolve_horizon(None, Some(35), 20748).unwrap(), (20747, 35));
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
    fn bus_transfer_distance_is_opt_in_and_positive() {
        let base = ["gentian", "--region", "europe", "--build"];
        let args = Args::try_parse_from(base).unwrap();
        assert_eq!(args.max_bus_transfer_meters, None);
        let args =
            Args::try_parse_from(base.into_iter().chain(["--max-bus-transfer-meters", "500"]))
                .unwrap();
        assert_eq!(args.max_bus_transfer_meters, Some(500));
        assert!(
            Args::try_parse_from(base.into_iter().chain(["--max-bus-transfer-meters", "0"]),)
                .is_err()
        );
    }

    #[test]
    fn date_flags_are_optional() {
        let args = Args::try_parse_from(["gentian", "--output", "timetable.bin"]).unwrap();
        assert!(args.first_utc_day.is_none());
        assert!(args.day_count.is_none());
    }
}
