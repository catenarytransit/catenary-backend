// Initial version 3 of ingest written by Kyler Chin
// This was heavily inspired and copied from Emma Alexia, thank you Emma!
// Removal of the attribution is not allowed, as covered under the AGPL license

#![deny(
    clippy::mutable_key_type,
    clippy::map_entry,
    clippy::boxed_local,
    clippy::let_unit_value,
    clippy::redundant_allocation,
    clippy::bool_comparison,
    clippy::bind_instead_of_map,
    clippy::vec_box,
    clippy::while_let_loop,
    clippy::useless_asref,
    clippy::repeat_once,
    clippy::deref_addrof,
    clippy::suspicious_map,
    clippy::arc_with_non_send_sync,
    clippy::single_char_pattern,
    clippy::for_kv_map,
    clippy::let_unit_value,
    clippy::iter_nth,
    clippy::iter_cloned_collect,
    clippy::bytes_nth,
    clippy::deprecated_clippy_cfg_attr,
    clippy::match_result_ok,
    clippy::cmp_owned,
    clippy::cmp_null,
    clippy::op_ref,
    clippy::useless_vec,
    clippy::module_inception
)]

use cleanup::delete_attempt_objects_elasticsearch;
use cleanup::delete_feed_elasticsearch;
use itertools::Itertools;
#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "malloc_conf")]
pub static malloc_conf: &[u8] = b"background_thread:true,dirty_decay_ms:500\0";

use ahash::AHashMap;
use catenary::GirolleFeedDownloadResult;
use catenary::postgres_tools::CatenaryPostgresPool;
use catenary::postgres_tools::make_async_pool;
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use futures::StreamExt;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::error::Error;
use std::fs;
mod delete_overlapping_feeds_dmfr;
use std::path::PathBuf;
use std::sync::Arc;
pub mod correction_of_transfers;
use crate::cleanup::delete_attempt_objects;
use crate::cleanup::wipe_whole_feed;
use discord_webhook_rs::{Author, Embed, Field, Footer, Webhook};

mod agency_metadata;
mod assign_production_tables;
mod chateau_postprocess;
mod cleanup;
mod disk_ingest;
mod disk_sync;
mod feed_lock;
mod gtfs_handlers;
mod gtfs_ingestion_sequence;
mod gtfs_process;
mod lta_schedule;
mod successful_cleanup;
//mod large_gtfs_insertion;
pub mod osm_station_matching;
mod raw_file_agency_remover;
mod refresh_metadata_tables;
mod route_url_slugs;
mod shapes_reader;
mod transitland_download;
mod update_schedules_with_new_chateau_id;

use agency_metadata::CountryIndex;
use gtfs_process::gtfs_process_feed;

use chateau::chateau;
use dmfr_dataset_reader::read_folders;

use crate::gtfs_handlers::MAPLE_INGESTION_VERSION;
use crate::transitland_download::DownloadedFeedsInformation;
use catenary::catenaryconfig;

use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(long)]
    transitland: Option<String>,
    #[arg(long)]
    use_girolle: Option<bool>,
    #[arg(long)]
    no_elastic: bool,
    /// Recompute every route URL slug before normal Maple initialization.
    #[arg(long)]
    recompute_route_url_slugs: bool,
    #[arg(
        long,
        env = "COUNTRY_GEOJSON",
        default_value = "CNTR_RG_03M_2024_4326.geojson"
    )]
    country_geojson: PathBuf,
    #[arg(
        long,
        env = "COUNTRIES_LEVEL_1_DIR",
        default_value = "countries_level_1"
    )]
    countries_level_1_dir: PathBuf,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Compile an unpacked GTFS feed into the independent native disk catalog.
    /// Does not initialize PostgreSQL or Elasticsearch.
    DiskIngest {
        #[arg(long, env = "MAPLE_DISK_DIR")]
        store: PathBuf,
        #[arg(long)]
        gtfs_dir: PathBuf,
        #[arg(long)]
        feed_id: String,
        #[arg(long)]
        chateau: String,
    },
    /// Download/import Atlas schedules using the disk catalog only.
    DiskSync {
        #[arg(long, env = "MAPLE_DISK_DIR")]
        store: PathBuf,
        #[arg(long, env = "TRANSITLAND")]
        atlas: String,
        /// Repeat for a controlled feed-by-feed rollout.
        #[arg(long)]
        feed_id: Vec<String>,
        #[arg(long)]
        force: bool,
    },
    /// Show non-overlapping service-date ownership without connecting to SQL.
    DiskOwners {
        #[arg(long, env = "MAPLE_DISK_DIR")]
        store: PathBuf,
        #[arg(long)]
        feed_id: String,
    },
    /// Stage and verify a native feed on a local replica, then atomically advance its catalog.
    DiskReplicate {
        #[arg(long, env = "MAPLE_DISK_DIR")]
        store: PathBuf,
        #[arg(long)]
        destination: PathBuf,
        #[arg(long)]
        feed_id: String,
    },
    /// Report expiry/supersession candidates. Never remove live mapped data.
    DiskRetentionPlan {
        #[arg(long, env = "MAPLE_DISK_DIR")]
        store: PathBuf,
        #[arg(long)]
        feed_id: String,
        #[arg(long)]
        cutoff: jiff::civil::Date,
    },
    /// List retained, published native generations for one feed.
    DiskList {
        #[arg(long, env = "MAPLE_DISK_DIR")]
        store: PathBuf,
        #[arg(long)]
        feed_id: Option<String>,
    },
    /// Verify a native generation and its acknowledged manifest; optionally
    /// retrieve one compressed trip without a PostgreSQL connection.
    DiskVerify {
        #[arg(long, env = "MAPLE_DISK_DIR")]
        store: PathBuf,
        #[arg(long)]
        feed_id: String,
        #[arg(long)]
        attempt: String,
        #[arg(long)]
        trip_id: Option<String>,
    },
    /// Verify exact SQL shadow snapshots and plan or apply compressed-trip retirement.
    RetireSqlTrips {
        #[arg(long)] feed_id: String,
        /// Independently retained, verified copy of MAPLE_SNAPSHOT_DIR.
        #[arg(long)] backup_dir: PathBuf,
        /// Without an exact plan digest, operate in read-only planning mode.
        #[arg(long, requires = "reader_evidence")] apply_plan: Option<String>,
        #[arg(long, requires = "apply_plan")] reader_evidence: Option<PathBuf>,
    },
    /// Restore source-qualified compressed trips; do not remove disk snapshots.
    RestoreSqlTrips {
        #[arg(long)] feed_id: String,
    },
    /// Retire superseded successful imports without downloading or ingesting feeds.
    Cleanup {
        /// Restrict cleanup to a single static feed.
        #[arg(long)]
        feed_id: Option<String>,
        /// Report eligible attempts without deleting data.
        #[arg(long)]
        dry_run: bool,
    },
    /// Only run OSM station matching for a specific feed (prevents re-ingestion)
    MatchOsm {
        #[arg(long)]
        feed_id: String,
    },
    /// Delete stale attempts for a specific feed
    DeleteStaleAttempts {
        #[arg(long)]
        feed_id: String,
    },
    /// Recompute agency country coverage and refresh generated unified IDs
    RefreshAgencyMetadata,
}

fn get_threads_gtfs(maple_config: &catenaryconfig::MapleConfig) -> usize {
    match std::env::var("THREADS_GTFS") {
        Ok(thread_env) => thread_env
            .parse::<usize>()
            .unwrap_or_else(|_| maple_config.threads_gtfs.unwrap_or(4)),
        Err(_) => maple_config.threads_gtfs.unwrap_or(4),
    }
}

// Present the effective download/ingestion scope in Discord notifications.
fn discord_feed_scope(restrict_to_feed_ids: Option<&HashSet<String>>) -> String {
    match restrict_to_feed_ids {
        None => "Scope: all eligible GTFS feeds".to_string(),
        Some(ids) => {
            let mut ids = ids.iter().collect::<Vec<_>>();
            ids.sort();
            let shown = ids.iter().take(15).map(|id| format!("`{id}`")).join(", ");
            let extra = ids.len().saturating_sub(15);
            let extra_text = if extra > 0 {
                format!(", and {extra} more")
            } else {
                String::new()
            };
            let ids_text = if ids.is_empty() {
                String::new()
            } else {
                format!(": {shown}")
            };
            format!(
                "Scope: {} selected feed ID(s){}{}",
                ids.len(),
                ids_text,
                extra_text
            )
        }
    }
}

#[cfg(test)]
mod discord_status_tests {
    use super::*;
    #[test]
    fn unrestricted_scope() {
        assert_eq!(discord_feed_scope(None), "Scope: all eligible GTFS feeds");
    }
    #[test]
    fn restricted_scope_is_sorted() {
        let ids = HashSet::from(["f-b".to_string(), "f-a".to_string()]);
        assert_eq!(
            discord_feed_scope(Some(&ids)),
            "Scope: 2 selected feed ID(s): `f-a`, `f-b`"
        );
    }
    #[test]
    fn empty_scope_is_still_restricted() {
        assert_eq!(
            discord_feed_scope(Some(&HashSet::new())),
            "Scope: 0 selected feed ID(s)"
        );
    }
}

async fn run_ingest() -> Result<(), Box<dyn Error + std::marker::Send + Sync>> {
    let args = Args::parse();
    if let Some(Commands::Cleanup { feed_id, dry_run }) = &args.command {
        return successful_cleanup::run(feed_id.as_deref(), *dry_run).await;
    }

    if let Some(Commands::RetireSqlTrips { feed_id, backup_dir, apply_plan, reader_evidence }) = &args.command {
        let mut conn = feed_lock::acquire(feed_id).await?;
        let p = match (apply_plan, reader_evidence) {
            (Some(digest), Some(path)) => {
                let evidence = serde_json::from_reader(std::fs::File::open(path)?)?;
                catenary::maple_store::retirement::apply(&mut conn, feed_id, backup_dir, digest, evidence).await?
            }
            (None, None) => catenary::maple_store::retirement::plan(&mut conn, feed_id, backup_dir).await?,
            _ => return Err("apply requires both a plan digest and reader evidence".into()),
        };
        println!("{}", serde_json::to_string_pretty(&p)?);
        println!("Plan digest: {}", p.digest()?);
        return Ok(());
    }
    if let Some(Commands::RestoreSqlTrips { feed_id }) = &args.command {
        let mut conn = feed_lock::acquire(feed_id).await?;
        println!("Restored {} compressed trips", catenary::maple_store::retirement::restore(&mut conn, feed_id).await?);
        return Ok(());
    }

    // Native management must return before configuration, database pools,
    // network downloads, Elasticsearch or catalog initialization.
    match &args.command {
        Some(Commands::DiskIngest { store, gtfs_dir, feed_id, chateau }) => {
            return disk_ingest::run(store, gtfs_dir, feed_id, chateau).await;
        }
        Some(Commands::DiskSync { store, atlas, feed_id, force }) => {
            disk_sync::run(store, atlas, feed_id, *force).await?;
            return Ok(());
        }
        Some(Commands::DiskOwners { store, feed_id }) => {
            let store = catenary::maple_store::disk::DiskStore::open_reader(store)?;
            println!("{}", serde_json::to_string_pretty(&store.owners(feed_id)?)?);
            return Ok(());
        }
        Some(Commands::DiskReplicate { store, destination, feed_id }) => {
            let source = catenary::maple_store::disk::DiskStore::open_reader(store)?;
            let replica = catenary::maple_store::disk::DiskStore::open(destination)?;
            println!("{}", serde_json::to_string_pretty(&source.replicate_feed(&replica, feed_id)?)?);
            return Ok(());
        }
        Some(Commands::DiskRetentionPlan { store, feed_id, cutoff }) => {
            let store = catenary::maple_store::disk::DiskStore::open_reader(store)?;
            println!("{}", serde_json::to_string_pretty(&store.retirement_candidates(feed_id, *cutoff)?)?);
            return Ok(());
        }
        Some(Commands::DiskList { store, feed_id }) => {
            let store = catenary::maple_store::disk::DiskStore::open(store)?;
            let attempts = match feed_id {
                Some(feed) => store.attempts(feed)?,
                None => store.all_attempts()?,
            };
            println!("{}", serde_json::to_string_pretty(&attempts)?);
            return Ok(());
        }
        Some(Commands::DiskVerify { store, feed_id, attempt, trip_id }) => {
            let store = catenary::maple_store::disk::DiskStore::open(store)?;
            let generation = store.open_attempt(feed_id, attempt)?;
            if let Some(trip_id) = trip_id {
                println!("{}", serde_json::to_string_pretty(&generation.trips_by_id(&[trip_id.as_str()])?)?);
            } else {
                println!("{}", serde_json::to_string_pretty(generation.identity())?);
            }
            return Ok(());
        }
        _ => {}
    }

    let catenary_config = catenaryconfig::config();
    let maple_config = &catenary_config.maple;

    if args.recompute_route_url_slugs {
        let conn_pool: CatenaryPostgresPool = make_async_pool().await?;
        let updated = route_url_slugs::recompute_all(&conn_pool).await?;
        println!("Recomputed route URL slugs for {updated} physical route rows");
    }

    let discord_log_env = std::env::var("DISCORD_LOG")
        .ok()
        .or_else(|| maple_config.discord_log.clone());

    // Check for subcommand
    if let Some(Commands::RefreshAgencyMetadata) = &args.command {
        let conn_pool: CatenaryPostgresPool = make_async_pool().await?;
        let country_index =
            CountryIndex::from_geojson(&args.country_geojson, &args.countries_level_1_dir)?;
        let updated_unified_ids = agency_metadata::refresh_unified_agency_ids(&conn_pool).await?;
        let updated_agencies =
            agency_metadata::backfill_all_agency_spatial_metadata(&conn_pool, &country_index)
                .await?;
        let updated_unified_agencies =
            agency_metadata::refresh_unified_agency_spatial_metadata(&conn_pool).await?;

        println!(
            "Refreshed unified_agency_id for {} agencies, spatial metadata for {} agencies, and spatial metadata for {} unified agencies",
            updated_unified_ids, updated_agencies, updated_unified_agencies
        );
        return Ok(());
    }

    if let Some(Commands::MatchOsm { feed_id }) = &args.command {
        return run_match_only(feed_id.clone()).await;
    }

    if let Some(Commands::DeleteStaleAttempts { feed_id }) = &args.command {
        let _feed_lock = feed_lock::acquire(feed_id).await?;
        // get connection pool from database pool
        let conn_pool: CatenaryPostgresPool = make_async_pool().await.unwrap();
        let arc_conn_pool: Arc<CatenaryPostgresPool> = Arc::new(conn_pool);

        let conn_pool = arc_conn_pool.as_ref();
        let conn_pre = conn_pool.get().await;
        let conn = &mut conn_pre.unwrap();

        use catenary::schema::gtfs::ingested_static::dsl::ingested_static;

        let active_attempts = ingested_static
            .filter(catenary::schema::gtfs::ingested_static::dsl::onestop_feed_id.eq(feed_id))
            .filter(catenary::schema::gtfs::ingested_static::dsl::deleted.eq(false))
            .select(catenary::schema::gtfs::ingested_static::dsl::attempt_id)
            .load::<String>(conn)
            .await?;

        println!("Active attempts for {}: {:?}", feed_id, active_attempts);

        return cleanup::delete_stale_attempts_for_feed(
            feed_id,
            &active_attempts,
            Arc::clone(&arc_conn_pool),
        )
        .await;
    }

    let no_elastic = args.no_elastic || maple_config.no_elastic.unwrap_or(false);

    let elasticclient = if !no_elastic {
        let elastic_urls = catenary_config.elasticsearch.get_urls();

        let elasticclient = catenary::elasticutils::elastic_connect(&elastic_urls)?;

        //catenary::elasticutils::wipe_db(&elasticclient).await?;

        let _ = catenary::elasticutils::make_index_and_mappings(&elasticclient).await;

        Some(Arc::new(elasticclient))
    } else {
        None
    };

    let use_girolle = args
        .use_girolle
        .or(maple_config.use_girolle)
        .unwrap_or(false);

    let delete_everything_in_feed_before_ingest = std::env::var("DELETE_BEFORE_INGEST")
        .ok()
        .and_then(|val| match val.as_str().to_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Some(true),
            "false" | "0" | "no" | "off" => Some(false),
            _ => None,
        })
        .or(maple_config.delete_before_ingest)
        .unwrap_or(false);

    if delete_everything_in_feed_before_ingest {
        println!("Each feed will be wiped before ingestion");
    }

    let feeds_to_discard: HashSet<String> = HashSet::from_iter(
        vec![
            //These feeds should be discarded because they are duplicated in a larger dataset called `f-sf~bay~area~rg`, which has everything in a single zip file
            //these are all good little feeds, and they have the blessing of being merged into MTC's regional feed
            "f-9q8y-sfmta",
            "f-9qc-westcat~ca~us",
            "f-9q9-actransit",
            "f-9q9-vta",
            "f-9q8yy-missionbaytma~ca~us",
            "f-9qbb-marintransit",
            "f-9q8-samtrans",
            "f-9q9-bart",
            "f-9q9-caltrain",
            "f-9qc3-riovistadeltabreeze",
            "f-9q8z-goldengateferry",
            "f-9q9j-dumbartonexpress",
            "f-9qc2-trideltatransit",
            "f-9q9p-sanfranciscobayferry",
            "f-9qc-vinenapacounty",
            "f-9qb-smart",
            "f-9qc60-vacavillecitycoach",
            "f-9q9jy-unioncitytransit",
            "f-sfo~airtrain~shuttles",
            "f-9qbdx-santarosacitybus",
            "f-9q9-acealtamontcorridorexpress",
            //BAN HAMMER SECTION
            //PRIVATE STUPID BUS COMPANY THAT CHARGES $60 TO DROP YOU OFF IN OLD TOWN FROM LAX
            "f-relaxsan~ca~us",
            //low quality feed that teleports you to antartica.
            "f-wests~bus~service",
            //discard duplicate from inside ratp feed
            "f-u0-sncf~transilien~rer",
            "f-eurostar",
            //duplicated in delfi data
            "f-nvbw",
            "f-u0z-vgn",
            //deduplicate spanish data
            "f-renfe~media~larga~distancia~y~ave",
            // Covered by realtime data from f-gtfs~de
            "f-münchner~verkehrsgesellschaft~mvg",
            "f-u281z9-mvv",
            "f-u1j-kvbkölnerverkehrs~betriebeag~wupsiwupsigmbh~dbdeutschebahn",
        ]
        .into_iter()
        .map(String::from),
    );

    let ban_list = ["f-relaxsan~ca~us"];

    println!("Initializing database connection");

    let restrict_to_feed_ids: Option<HashSet<String>> = match std::env::var("ONLY_FEED_IDS") {
        Ok(feed_ids) => Some(feed_ids.split(',').map(|s| s.trim().to_string()).collect()),
        Err(_) => match std::env::var("ONLY_FEED_ID") {
            Ok(feed_id) => Some(HashSet::from([feed_id])),
            Err(_) => maple_config
                .only_feed_ids
                .clone()
                .map(HashSet::from_iter)
                .or_else(|| {
                    maple_config
                        .only_feed_id
                        .clone()
                        .map(|feed_id| HashSet::from([feed_id]))
                }),
        },
    };

    let discord_scope = discord_feed_scope(restrict_to_feed_ids.as_ref());

    let gtfs_temp_storage = std::env::var("GTFS_ZIP_TEMP")
        .ok()
        .or_else(|| maple_config.gtfs_zip_temp.clone())
        .expect("Missing GTFS_ZIP_TEMP config value. Please give a path to store gtfs zip files.");
    let gtfs_uncompressed_temp_storage = std::env::var("GTFS_UNCOMPRESSED_TEMP")
        .ok()
        .or_else(|| maple_config.gtfs_uncompressed_temp.clone())
        .expect("Missing GTFS_UNCOMPRESSED_TEMP config value. Please give a path to store gtfs uncompressed files.");

    // get connection pool from database pool
    let conn_pool: CatenaryPostgresPool = make_async_pool().await.unwrap();
    let arc_conn_pool: Arc<CatenaryPostgresPool> = Arc::new(conn_pool);
    let country_index = Arc::new(CountryIndex::from_geojson(
        &args.country_geojson,
        &args.countries_level_1_dir,
    )?);

    //Download Girolle data if it exists and deserialise it with Ron Btreemap<string, girollefeeddownloadresult>

    let girolle_data = match reqwest::get("https://github.com/catenarytransit/girolle-run/releases/download/latest/girolle-results.txt").await {
        Ok(response) => {
            let body = response.text().await?;
            let girolle_data = ron::from_str::<BTreeMap<String, GirolleFeedDownloadResult>>(body.as_str());

            match girolle_data {
                Ok(girolle_data) =>  {


            let girolle_data = girolle_data.into_iter().filter(|(_feed_id, feed_data)| {
                //filter to only valid gtfs feeds
                feed_data.valid_gtfs
            }).collect::<BTreeMap<String, GirolleFeedDownloadResult>>();


            Some(girolle_data)
        },
        Err(e) =>  {
            eprintln!("error reading girolle data");
            
            None
        }}
    }
        _ => None
    };

    // Default ingestion path
    // Validate transitland arg manually effectively
    let transitland_path = args
        .transitland
        .or_else(|| std::env::var("TRANSITLAND").ok())
        .or_else(|| maple_config.transitland.clone())
        .unwrap_or_else(|| {
            eprintln!(
                "Error: set maple.transitland in catenaryconfig.toml or pass --transitland <PATH>."
            );
            std::process::exit(1);
        });

    // reads a transitland directory and returns a hashmap of all the data feeds (urls) associated with their correct operator and vise versa
    // See https://github.com/catenarytransit/dmfr-folder-reader
    println!("Reading transitland directory");
    let dmfr_result = read_folders(&transitland_path)?;

    //delete overlapping feeds
    let dmfr_result = delete_overlapping_feeds_dmfr::delete_overlapping_feeds(dmfr_result);

    println!("Broken feeds: {:?}", dmfr_result.list_of_bad_files);

    println!(
        "Transitland directory read with {} feeds and {} operators",
        dmfr_result.feed_hashmap.len(),
        dmfr_result.operator_hashmap.len()
    );

    let mut updated_feeds_count = 0usize;
    let mut scheduled_feeds_count = 0usize;

    // The DMFR result dataset looks genuine, with over 200 pieces of data!
    if dmfr_result.feed_hashmap.len() > 200 && dmfr_result.operator_hashmap.len() > 100 {
        if let Some(discord_log_env) = &discord_log_env {
            let start_message = if restrict_to_feed_ids.is_some() {
                format!(
                    "Checking selected feeds for updates.\n{}\nStarted: {}",
                    discord_scope,
                    catenary::time_compat::utc_now().to_rfc3339()
                )
            } else {
                format!(
                    "Checking {} GTFS feeds listed in Transitland for updates.\n{}\nStarted: {}",
                    dmfr_result
                        .feed_hashmap
                        .values()
                        .filter(|feed| feed.spec == dmfr::FeedSpec::Gtfs)
                        .count(),
                    discord_scope,
                    catenary::time_compat::utc_now().to_rfc3339()
                )
            };
            let hook_result = Webhook::new(discord_log_env.as_str())
                .username("Catenary Maple")
                .avatar_url("https://images.pexels.com/photos/255381/pexels-photo-255381.jpeg")
                .content("")
                .add_embed(
                    Embed::new()
                        .title("Maple Downloads Starting")
                        .description(start_message),
                )
                .send();
        }

        let eligible_feeds = transitland_download::download_return_eligible_feeds(
            &gtfs_temp_storage,
            &dmfr_result,
            &arc_conn_pool,
            &feeds_to_discard,
            &restrict_to_feed_ids,
            &transitland_path,
            &girolle_data,
            use_girolle,
        )
        .await;

        // Performs depth first search to find groups of feed urls associated with each other
        // See https://github.com/catenarytransit/chateau for the source code
        println!("Calculating Château");
        let chateau_result = chateau(&dmfr_result);
        println!("Château done calculating");

        //pivot table chateau table into HashMap<FeedId, ChateauId>
        let feed_id_to_chateau_lookup =
            chateau_postprocess::feed_id_to_chateau_id_pivot_table(&chateau_result);

        // count eligible feeds that are marked ingest == true using a filter and .len()

        let counter_of_eligible_feeds: Option<usize> = match &eligible_feeds {
            Ok(eligible_feeds) => Some(
                eligible_feeds
                    .iter()
                    .filter(|download_feed_info| download_feed_info.ingest)
                    .collect::<Vec<&DownloadedFeedsInformation>>()
                    .len(),
            ),
            Err(_) => None,
        };

        let total_downloaded_bytes = match &eligible_feeds {
            Ok(eligible_feeds) => Some(
                eligible_feeds
                    .iter()
                    .map(|x| x.byte_size)
                    .flat_map(|x| x)
                    .sum::<u64>(),
            ),
            _ => None,
        };

        let total_downloaded_bytes_to_import = match &eligible_feeds {
            Ok(eligible_feeds) => Some(
                eligible_feeds
                    .iter()
                    .filter(|download_feed_info| download_feed_info.ingest)
                    .map(|x| x.byte_size)
                    .flat_map(|x| x)
                    .sum::<u64>(),
            ),
            _ => None,
        };

        if let Some(discord_log_env) = &discord_log_env {
            let hook_result = Webhook::new(discord_log_env.as_str())
                .username("Catenary Maple")
                .avatar_url("https://images.pexels.com/photos/255381/pexels-photo-255381.jpeg")
                .content("")
                .add_embed(Embed::new().title("Download finished").description(format!(
                    "{:?} eligible feeds, {:?} bytes, {:?} bytes to import.\n{}\nFinished: {}",
                    counter_of_eligible_feeds,
                    total_downloaded_bytes.map(|x| bytefmt::format(x)),
                    total_downloaded_bytes_to_import.map(|x| bytefmt::format(x)),
                    discord_scope,
                    catenary::time_compat::utc_now().to_rfc3339()
                )))
                .send();

            if let Ok(eligible_feeds) = &eligible_feeds {
                let errored_feeds = eligible_feeds
                    .iter()
                    .filter(|feed_result| feed_result.http_response_code.is_some())
                    .filter(|feed_result| {
                        feed_result
                            .http_response_code
                            .as_ref()
                            .unwrap()
                            .starts_with("4")
                            || feed_result
                                .http_response_code
                                .as_ref()
                                .unwrap()
                                .starts_with("5")
                    })
                    .collect::<Vec<_>>();

                let error_feeds_text = errored_feeds
                    .iter()
                    .map(|feed_info| {
                        format!("{} : {:?}", feed_info.feed_id, feed_info.http_response_code)
                    })
                    .join("\n");

                let page_count = errored_feeds.chunks(30).len();

                for (page_num, errored_feed_chunk) in errored_feeds.chunks(30).enumerate() {
                    let error_feeds_text = errored_feed_chunk
                        .iter()
                        .map(|feed_info| {
                            format!("{} : {:?}", feed_info.feed_id, feed_info.http_response_code)
                        })
                        .join("\n");

                    let hook_result = Webhook::new(discord_log_env.as_str())
                        .username("Catenary Maple")
                        .avatar_url(
                            "https://images.pexels.com/photos/255381/pexels-photo-255381.jpeg",
                        )
                        .content(format!(
                            "Error feeds page {} of {}, `{}`:\n{}",
                            page_num,
                            page_count,
                            catenary::time_compat::utc_now().to_rfc3339(),
                            error_feeds_text,
                        ))
                        .send();
                }
            }
        }

        // debug print to output
        match counter_of_eligible_feeds {
            Some(counter_of_eligible_feeds) => {
                println!(
                    "{} feeds marked ready for schedule ingestion.",
                    counter_of_eligible_feeds
                );

                if counter_of_eligible_feeds == 0 {
                    if let Ok(eligible_feeds) = &eligible_feeds {
                        println!("Eligible feeds: {:?}", eligible_feeds);
                    }
                }
            }
            None => {
                println!("Unable to get eligible feed list.");
            }
        }

        //refresh the metadata for anything that's changed

        for banned_feed_id in ban_list {
            wipe_whole_feed(banned_feed_id, Arc::clone(&arc_conn_pool)).await?;
        }

        for feed_to_discard in feeds_to_discard.iter() {
            wipe_whole_feed(feed_to_discard, Arc::clone(&arc_conn_pool)).await?;
        }

        //insert the feeds that are new

        if let Ok(eligible_feeds) = eligible_feeds {
            let to_ingest_feeds = eligible_feeds
                .iter()
                .filter(|download_feed_info| download_feed_info.ingest)
                .collect::<Vec<&DownloadedFeedsInformation>>();

            // for now, use a thread pool
            // in the future, map reduce this job out to worker servers

            // Process looks like this
            // Unzip the file and handle any folder nesting
            // process into GTFS representation
            // run function to insert GTFS raw data
            // (todo) use k/d tree presentation to calculate line optimisation and transfer patterns (not clear how this works, needs further research)
            // (todo) hand off to routing algorithm preprocessing engine Prarie (needs further research and development)

            // 2. update metadata
            futures::stream::iter(eligible_feeds.iter().map(|eligible_feed| {
                {
                    let arc_conn_pool = Arc::clone(&arc_conn_pool);
                    async move {
                        let conn_pool = arc_conn_pool.as_ref();
                        let conn_pre = conn_pool.get().await;
                        let conn = &mut conn_pre?;

                        use catenary::models::StaticDownloadAttempt;
                        use catenary::schema::gtfs::static_download_attempts::dsl::*;

                        //save the download attempt happened and information about it
                        let this_attempt = StaticDownloadAttempt {
                            onestop_feed_id: eligible_feed.feed_id.clone(),
                            url: eligible_feed.url.clone(),
                            file_hash: eligible_feed.hash.map(|hash| format!("{}", hash)),
                            downloaded_unix_time_ms: eligible_feed.download_timestamp_ms as i64,
                            ingested: false,
                            failed: !eligible_feed.operation_success,
                            http_response_code: eligible_feed.http_response_code.clone(),
                            mark_for_redo: false,
                            ingestion_version: MAPLE_INGESTION_VERSION,
                        };

                        diesel::insert_into(static_download_attempts)
                            .values(&this_attempt)
                            .execute(conn)
                            .await?;

                        Ok(())
                    }
                }
            }))
            .buffer_unordered(64)
            .collect::<Vec<Result<(), Box<dyn Error + Send + Sync>>>>()
            .await;

            let download_feed_info_hashmap: AHashMap<String, DownloadedFeedsInformation> =
                eligible_feeds
                    .iter()
                    .map(|download_feed_info| {
                        (
                            download_feed_info.feed_id.clone(),
                            download_feed_info.clone(),
                        )
                    })
                    .collect::<AHashMap<String, DownloadedFeedsInformation>>();

            let download_feed_info_hashmap = Arc::new(download_feed_info_hashmap);

            // 3. Assign Attempt IDs to each feed_id that is ready to ingest

            println!("Refreshing metatables");

            let _ = refresh_metadata_tables::refresh_metadata_assignments(
                &dmfr_result,
                &chateau_result,
                Arc::clone(&arc_conn_pool),
            )
            .await;

            println!("Metadata refresh done");

            // 4. Unzip folders
            println!("Unzipping all gtfs folders");
            let unzip_feeds: Vec<(String, bool)> =
                futures::stream::iter(to_ingest_feeds.into_iter().map(|to_ingest_feed| {
                    let gtfs_temp_storage = gtfs_temp_storage.clone();
                    let gtfs_uncompressed_temp_storage = gtfs_uncompressed_temp_storage.clone();
                    let feed = &dmfr_result
                        .feed_hashmap
                        .get(&to_ingest_feed.feed_id)
                        .unwrap()
                        .clone();

                    let rc_feed = std::rc::Rc::new(feed.clone());

                    async move {
                        let flatten_feed_result = gtfs_handlers::flatten::flatten_feed(
                            gtfs_temp_storage.as_str(),
                            gtfs_uncompressed_temp_storage.as_str(),
                            to_ingest_feed.feed_id.as_str(),
                            rc_feed,
                        );

                        if (flatten_feed_result.is_err()) {
                            eprintln!(
                                "Failed to flatten feed {}: {:?}",
                                to_ingest_feed.feed_id.as_str(),
                                flatten_feed_result
                            );
                        }

                        let fix_stops_file = gtfs_handlers::fix_files::fix_files_in_gtfs_directory(
                            format!(
                                "{}/{}",
                                gtfs_uncompressed_temp_storage, to_ingest_feed.feed_id
                            )
                            .as_str(),
                        );

                        (to_ingest_feed.feed_id.clone(), flatten_feed_result.is_ok())
                    }
                }))
                .buffer_unordered(16)
                .collect::<Vec<(String, bool)>>()
                .await;

            let successful_unzip_feeds_count = unzip_feeds
                .iter()
                .map(|x| x.1)
                .filter(|x| *x)
                .collect::<Vec<bool>>()
                .len();

            println!(
                "{} of {} unzipped",
                successful_unzip_feeds_count,
                unzip_feeds.len()
            );

            println!("{:?}", unzip_feeds);

            let check_for_stops_ids = unzip_feeds
                .into_iter()
                .filter(|x| x.1)
                .map(|(feed_id, _)| feed_id)
                .map(|feed_id| {
                    let stop_path_str =
                        format!("{}/{}/stops.txt", gtfs_uncompressed_temp_storage, &feed_id);

                    let has_stop_table = std::path::Path::new(&stop_path_str).exists();

                    let trip_path_str =
                        format!("{}/{}/trips.txt", gtfs_uncompressed_temp_storage, &feed_id);

                    let has_trip_table = std::path::Path::new(&trip_path_str).exists();

                    (feed_id, has_stop_table && has_trip_table)
                })
                .collect::<Vec<(String, bool)>>();

            let feeds_with_stop_table_len = check_for_stops_ids
                .iter()
                .map(|x| x.1)
                .collect::<Vec<bool>>()
                .len();

            let feeds_without_stop_table_len = check_for_stops_ids
                .iter()
                .map(|x| !x.1)
                .collect::<Vec<bool>>()
                .len();

            println!(
                "{} deleted because does not contain stops.txt {} remaining",
                feeds_without_stop_table_len, feeds_with_stop_table_len
            );

            // todo! perform additional checks to ensure feed is not a zip bomb

            let attempt_ids: AHashMap<String, String> = {
                let mut attempt_ids = AHashMap::new();
                for (feed_id, _) in check_for_stops_ids.iter() {
                    let attempt_id = format!(
                        "{}-{}",
                        feed_id,
                        catenary::time_compat::utc_now().timestamp_millis()
                    );
                    attempt_ids.insert(feed_id.clone(), attempt_id);
                }
                attempt_ids
            };

            let attempt_ids = Arc::new(attempt_ids);

            //let unzip_feeds_clone = check_for_stops_ids.clone();

            // 5. Process GTFS feeds

            //Stream the feeds into the processing function

            let ingest_progress: Arc<std::sync::Mutex<u16>> = Arc::new(std::sync::Mutex::new(0));

            let feeds_to_process: Vec<(String, String, String)> = check_for_stops_ids
                .into_iter()
                .filter(|unzipped_feed| unzipped_feed.1)
                .map(|(feed_id, _)| (feed_id.clone(), attempt_ids.get(&feed_id).unwrap().clone()))
                .filter_map(|(feed_id, attempt_id)| {
                    feed_id_to_chateau_lookup
                        .get(&feed_id)
                        .map(|chateau_id| (feed_id, attempt_id, chateau_id.clone()))
                })
                .collect();

            let total_feeds_to_process = feeds_to_process.len() as u16;
            scheduled_feeds_count = feeds_to_process.len();
            let feeds_updated = Arc::new(std::sync::atomic::AtomicUsize::new(0));

            println!("Processing {} feeds", total_feeds_to_process);

            if let Some(discord_log_env) = &discord_log_env {
                let hook_result = Webhook::new(discord_log_env.as_str())
                    .username("Catenary Maple")
                    .avatar_url("https://images.pexels.com/photos/255381/pexels-photo-255381.jpeg")
                    .content("")
                    .add_embed(
                        Embed::new()
                            .title("Feed processing starting")
                            .description(format!(
                                "Processing {} feed(s).\n{}\nStarted: {}",
                                total_feeds_to_process,
                                discord_scope,
                                catenary::time_compat::utc_now().to_rfc3339()
                            )),
                    )
                    .send();
            }

            // Use async tokio tasks with semaphore-based concurrency control
            let semaphore = Arc::new(tokio::sync::Semaphore::new(get_threads_gtfs(maple_config)));
            let mut handles = Vec::new();

            for (feed_id, attempt_id, chateau_id) in feeds_to_process {
                let sem = Arc::clone(&semaphore);
                let gtfs_uncompressed_temp_storage = gtfs_uncompressed_temp_storage.clone();
                let arc_conn_pool = Arc::clone(&arc_conn_pool);
                let download_feed_info_hashmap = Arc::clone(&download_feed_info_hashmap);
                let ingest_progress = Arc::clone(&ingest_progress);
                let country_index = Arc::clone(&country_index);
                let elasticclient = elasticclient.clone();
                let discord_log_env = discord_log_env.clone();
                let feeds_updated = Arc::clone(&feeds_updated);

                let handle = async move {
                    // Acquire semaphore permit for concurrency control
                    let _permit = sem.acquire().await.unwrap();

                    // Serialize writes, production assignment and cleanup for this feed
                    // across Maple processes without locking unrelated feeds.
                    let _feed_lock = match feed_lock::acquire(&feed_id).await {
                        Ok(lock) => lock,
                        Err(error) => {
                            eprintln!("Failed to lock feed {feed_id} for ingestion: {error}");
                            return;
                        }
                    };

                    let this_download_data = download_feed_info_hashmap.get(&feed_id).unwrap();

                    let get_hash_of_file_contents =
                        catenary::hashfolder::hash_folder_sip_zero(std::path::Path::new(
                            format!("{}/{}", gtfs_uncompressed_temp_storage, &feed_id).as_str(),
                        ))
                        .await;

                    let get_hash_of_file_contents = match get_hash_of_file_contents {
                        Ok(hash) => Some(hash),
                        Err(_) => None,
                    };

                    let hash_of_file_contents_string =
                        get_hash_of_file_contents.map(|hash| hash.to_string());

                    use catenary::schema::gtfs::static_download_attempts::dsl::static_download_attempts;

                    use catenary::schema::gtfs::ingested_static::dsl::ingested_static;
                    //search for matching hash in the database

                    let file_contents_exists = {
                        let conn_pool = arc_conn_pool.as_ref();
                        let mut conn = conn_pool.get().await.unwrap();

                        let matching_hash_rows = ingested_static
                            .filter(
                                catenary::schema::gtfs::ingested_static::dsl::hash_of_file_contents
                                    .eq(hash_of_file_contents_string.clone()),
                            )
                            .filter(catenary::schema::gtfs::ingested_static::dsl::deleted.eq(false))
                            .filter(
                                catenary::schema::gtfs::ingested_static::dsl::ingestion_version
                                    .eq(MAPLE_INGESTION_VERSION),
                            )
                            .select(catenary::models::IngestedStatic::as_select())
                            .load::<catenary::models::IngestedStatic>(&mut conn)
                            .await
                            .unwrap();

                        !matching_hash_rows.is_empty()
                    };

                    if !file_contents_exists
                        || std::env::var("FORCE_INGEST_ALL").is_ok()
                        || maple_config.force_ingest_all.unwrap_or(false)
                    {
                        if delete_everything_in_feed_before_ingest {
                            let wipe_whole_feed_result =
                                wipe_whole_feed(&feed_id, Arc::clone(&arc_conn_pool)).await;

                            if wipe_whole_feed_result.is_ok() {
                                println!("Wiped whole feed of {} prior to ingestion", feed_id);
                            } else {
                                eprintln!(
                                    "Failed to wipe whole feed of {} prior to ingestion",
                                    feed_id
                                );
                            }
                        }

                        let start_time = catenary::time_compat::utc_now().timestamp_millis();

                        // call function to process GTFS feed, accepting feed_id, diesel pool args, chateau_id, attempt_id
                        let gtfs_process_result = gtfs_process_feed(
                            &gtfs_uncompressed_temp_storage,
                            &feed_id,
                            Arc::clone(&arc_conn_pool),
                            &chateau_id,
                            &attempt_id,
                            this_download_data,
                            country_index.as_ref(),
                            elasticclient.as_deref(),
                        )
                        .await;

                        let mut ingest_progress = ingest_progress.lock().unwrap();
                        *ingest_progress += 1;

                        println!(
                            "Completion progress: {}/{} [{:.2}%]",
                            ingest_progress,
                            total_feeds_to_process,
                            (*ingest_progress as f32 / total_feeds_to_process as f32) * 100.0
                        );

                        std::mem::drop(ingest_progress);

                        if gtfs_process_result.is_ok() {
                            // at the end, UPDATE gtfs.static_download_attempts where onstop_feed_id and download_unix_time_ms match as ingested

                            let ingested_static_pq = catenary::models::IngestedStatic {
                                onestop_feed_id: feed_id.clone(),
                                attempt_id: attempt_id.clone(),
                                languages_avaliable: vec![],
                                file_hash: format!(
                                    "{}",
                                    download_feed_info_hashmap
                                        .get(&feed_id)
                                        .unwrap()
                                        .hash
                                        .unwrap()
                                ),
                                ingest_start_unix_time_ms: start_time,
                                ingest_end_unix_time_ms: catenary::time_compat::utc_now()
                                    .timestamp_millis(),
                                ingest_duration_ms: (catenary::time_compat::utc_now()
                                    .timestamp_millis()
                                    - start_time)
                                    as i32,
                                ingesting_in_progress: false,
                                ingestion_errored: false,
                                ingestion_successfully_finished: true,
                                deleted: false,
                                default_lang: gtfs_process_result
                                    .as_ref()
                                    .unwrap()
                                    .default_lang
                                    .clone(),
                                production: false,
                                feed_expiration_date: gtfs_process_result
                                    .as_ref()
                                    .unwrap()
                                    .feed_end_date,
                                feed_start_date: gtfs_process_result
                                    .as_ref()
                                    .unwrap()
                                    .feed_start_date,
                                ingestion_version: MAPLE_INGESTION_VERSION,
                                hash_of_file_contents: hash_of_file_contents_string.clone(),
                            };

                            let ingested_static_result = {
                                let conn_pool = arc_conn_pool.as_ref();
                                let mut conn = conn_pool.get().await.unwrap();

                                let _ = diesel::update(static_download_attempts)
                                            .filter(catenary::schema::gtfs::static_download_attempts::dsl::onestop_feed_id.eq(&feed_id))
                                            .filter(catenary::schema::gtfs::static_download_attempts::dsl::downloaded_unix_time_ms.eq(this_download_data.download_timestamp_ms as i64))
                                            .set(catenary::schema::gtfs::static_download_attempts::dsl::ingested.eq(true))
                                            .execute(&mut conn)
                                            .await;

                                diesel::insert_into(ingested_static)
                                    .values(&ingested_static_pq)
                                    .on_conflict_do_nothing()
                                    .execute(&mut conn)
                                    .await
                            };

                            if ingested_static_result.is_ok() {
                                println!(
                                    "Assigning production tables for {} / {}",
                                    feed_id, attempt_id
                                );
                                let assign_prod_tables =
                                    assign_production_tables::assign_production_tables(
                                        &feed_id,
                                        &attempt_id,
                                        Arc::clone(&arc_conn_pool),
                                        gtfs_process_result.as_ref().unwrap().bbox,
                                    )
                                    .await;
                                if assign_prod_tables.is_ok() {
                                    // Compile the new read representation while this feed is locked.
                                    // A shadow export failure leaves the production SQL attempt intact.
                                    if std::env::var_os("MAPLE_SNAPSHOT_DIR").is_some() {
                                        let export = async {
                                            let mut conn = arc_conn_pool.get().await?;
                                            catenary::maple_store::export_attempt(
                                                &mut conn,
                                                &feed_id,
                                                &attempt_id,
                                                &chateau_id,
                                            )
                                            .await
                                        }
                                        .await;
                                        if let Err(error) = export {
                                            eprintln!(
                                                "Maple snapshot export failed for {feed_id}/{attempt_id}: {error}"
                                            );
                                        }
                                    }
                                    feeds_updated
                                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                } else {
                                    eprintln!("Failed to assign production tables for {}", feed_id);
                                }

                                // Capture both old and new unified-agency memberships before stale
                                // attempts are deleted. If an agency moved, both sides are recomputed.
                                let route_slug_unified_agency_ids =
                                    route_url_slugs::unified_agency_ids_for_feed(
                                        arc_conn_pool.as_ref(),
                                        &feed_id,
                                    )
                                    .await;

                                println!(
                                    "{} No longer in progress. Drop in progress lock",
                                    feed_id
                                );
                                use catenary::schema::gtfs::in_progress_static_ingests::dsl::in_progress_static_ingests;

                                {
                                    let conn_pool = arc_conn_pool.as_ref();
                                    let mut conn = conn_pool.get().await.unwrap();

                                    let _ = diesel::delete(in_progress_static_ingests.filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::onestop_feed_id.eq(&feed_id))
                                    .filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::attempt_id.eq(&attempt_id)))
                                .execute(&mut conn).await;
                                }

                                //cleanup any old objs
                                use crate::cleanup;
                                use catenary::schema::gtfs::ingested_static::dsl::ingested_static;

                                let active_attempts = {
                                    let conn_pool = arc_conn_pool.as_ref();
                                    let mut conn = conn_pool.get().await.unwrap();

                                    ingested_static
                                                .filter(catenary::schema::gtfs::ingested_static::dsl::onestop_feed_id.eq(&feed_id))
                                                .filter(catenary::schema::gtfs::ingested_static::dsl::deleted.eq(false))
                                                .select(catenary::schema::gtfs::ingested_static::dsl::attempt_id)
                                                .load::<String>(&mut conn)
                                                .await
                                };

                                if let Ok(active_attempts) = active_attempts {
                                    println!(
                                        "Active attempts for {}: {:?}",
                                        &feed_id, active_attempts
                                    );

                                    let _ = cleanup::delete_stale_attempts_for_feed(
                                        &feed_id,
                                        &active_attempts,
                                        Arc::clone(&arc_conn_pool),
                                    )
                                    .await;
                                    if assign_prod_tables.is_ok() {
                                        if let Err(error) = catenary::maple_store::prune_retired(
                                            &feed_id,
                                            &active_attempts,
                                        ) {
                                            eprintln!(
                                                "Maple snapshot cleanup failed for {feed_id}: {error}"
                                            );
                                        }
                                    }
                                }

                                match route_slug_unified_agency_ids {
                                    Ok(unified_agency_ids) => {
                                        if let Err(error) =
                                            route_url_slugs::recompute_for_unified_agencies(
                                                arc_conn_pool.as_ref(),
                                                &unified_agency_ids,
                                            )
                                            .await
                                        {
                                            eprintln!(
                                                "Failed to recompute route URL slugs after ingesting {}: {}",
                                                feed_id, error
                                            );
                                        }
                                    }
                                    Err(error) => eprintln!(
                                        "Failed to resolve unified agencies for route URL slug recomputation after ingesting {}: {}",
                                        feed_id, error
                                    ),
                                }
                            }
                        } else {
                            //print output
                            eprintln!(
                                "GTFS process failed for feed {},\n {:?}",
                                feed_id,
                                gtfs_process_result.as_ref().unwrap_err()
                            );

                            if let Some(discord_log_env) = &discord_log_env {
                                let hook_result = Webhook::new(discord_log_env.as_str())
                                    .username("Catenary Maple")
                                    .avatar_url("https://images.pexels.com/photos/255381/pexels-photo-255381.jpeg")
                                    .content("")
                                    .add_embed(
                                        Embed::new()
                                            .title("GTFS error")
                                            .description(format!("feed import failed for `{}`,\n {:?}", feed_id, gtfs_process_result.as_ref().unwrap_err())),
                                    )
                                    .send();
                            }

                            //UPDATE gtfs.static_download_attempts where onstop_feed_id and download_unix_time_ms match as failure
                            use catenary::schema::gtfs::static_download_attempts::dsl::static_download_attempts;

                            let update_as_failed = {
                                let conn_pool = arc_conn_pool.as_ref();
                                let mut conn = conn_pool.get().await.unwrap();

                                diesel::update(static_download_attempts
                                        .filter(catenary::schema::gtfs::static_download_attempts::dsl::onestop_feed_id.eq(&feed_id))
                                        .filter(catenary::schema::gtfs::static_download_attempts::dsl::downloaded_unix_time_ms.eq(this_download_data.download_timestamp_ms as i64))
                                        ).set(catenary::schema::gtfs::static_download_attempts::dsl::failed.eq(true))
                                        .execute(&mut conn)
                                        .await
                            };

                            if update_as_failed.is_err() {
                            } else {
                                //Delete objects from the attempt
                                let delete_attempt = delete_attempt_objects(
                                    &feed_id,
                                    &attempt_id,
                                    Arc::clone(&arc_conn_pool),
                                )
                                .await;

                                if delete_attempt.is_ok() {
                                    use catenary::schema::gtfs::in_progress_static_ingests::dsl::in_progress_static_ingests;

                                    let conn_pool = arc_conn_pool.as_ref();
                                    let mut conn = conn_pool.get().await.unwrap();

                                    let _ = diesel::delete(in_progress_static_ingests.filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::onestop_feed_id.eq(&feed_id))
                                        .filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::attempt_id.eq(&attempt_id)))
                                    .execute(&mut conn).await;
                                }

                                let delete_from_elastic_search =
                                    if let Some(elasticclient) = &elasticclient {
                                        delete_attempt_objects_elasticsearch(
                                            &feed_id,
                                            &attempt_id,
                                            elasticclient,
                                        )
                                        .await
                                    } else {
                                        Ok(())
                                    };

                                if let Err(delete_from_elastic_search) =
                                    delete_from_elastic_search.as_ref()
                                {
                                    eprintln!(
                                        "delete from elastic failed {:?}",
                                        delete_from_elastic_search
                                    );
                                }

                                if delete_attempt.is_ok() && delete_from_elastic_search.is_ok() {
                                    use catenary::schema::gtfs::in_progress_static_ingests::dsl::in_progress_static_ingests;

                                    {
                                        let conn_pool = arc_conn_pool.as_ref();
                                        let mut conn = conn_pool.get().await.unwrap();

                                        let _ = diesel::delete(in_progress_static_ingests.filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::onestop_feed_id.eq(&feed_id))
                                            .filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::attempt_id.eq(&attempt_id)))
                                        .execute(&mut conn).await;
                                    }

                                    // Cleanup other incomplete attempts for this feed that may have crashed
                                    // We only delete attempts that haven't successfully finished; since this
                                    // attempt failed, we don't have feed_start_date to safely delete successful ones
                                    use catenary::schema::gtfs::ingested_static::dsl::ingested_static;

                                    let incomplete_attempts = {
                                        let conn_pool = arc_conn_pool.as_ref();
                                        let mut conn = conn_pool.get().await.unwrap();

                                        ingested_static
                                                .filter(catenary::schema::gtfs::ingested_static::dsl::onestop_feed_id.eq(&feed_id))
                                                .filter(catenary::schema::gtfs::ingested_static::dsl::attempt_id.ne(&attempt_id))
                                                .filter(catenary::schema::gtfs::ingested_static::dsl::deleted.eq(false))
                                                .filter(catenary::schema::gtfs::ingested_static::dsl::ingestion_successfully_finished.eq(false))
                                                .select(catenary::models::IngestedStatic::as_select())
                                                .load::<catenary::models::IngestedStatic>(&mut conn)
                                                .await
                                    };

                                    if let Ok(incomplete_attempts) = &incomplete_attempts {
                                        if incomplete_attempts.is_empty() {
                                            println!(
                                                "No incomplete attempts to clean up for feed {}",
                                                feed_id
                                            );
                                        } else {
                                            println!(
                                                "Found {} incomplete attempt(s) to clean up for feed {}",
                                                incomplete_attempts.len(),
                                                feed_id
                                            );
                                        }
                                        for other in incomplete_attempts {
                                            println!(
                                                "Deleting incomplete attempt {} for feed {} (started at {}, errored={})",
                                                other.attempt_id,
                                                feed_id,
                                                other.ingest_start_unix_time_ms,
                                                other.ingestion_errored
                                            );
                                            let delete_result = delete_attempt_objects(
                                                &feed_id,
                                                &other.attempt_id,
                                                Arc::clone(&arc_conn_pool),
                                            )
                                            .await;
                                            if delete_result.is_ok() {
                                                println!(
                                                    "Successfully deleted objects for attempt {}",
                                                    other.attempt_id
                                                );
                                            } else {
                                                eprintln!(
                                                    "Failed to delete objects for attempt {}: {:?}",
                                                    other.attempt_id,
                                                    delete_result.err()
                                                );
                                            }
                                            if let Some(es) = &elasticclient {
                                                let es_result =
                                                    delete_attempt_objects_elasticsearch(
                                                        &feed_id,
                                                        &other.attempt_id,
                                                        es,
                                                    )
                                                    .await;
                                                if es_result.is_err() {
                                                    eprintln!(
                                                        "Failed to delete elasticsearch objects for attempt {}: {:?}",
                                                        other.attempt_id,
                                                        es_result.err()
                                                    );
                                                }
                                            }
                                            {
                                                let conn_pool = arc_conn_pool.as_ref();
                                                let mut conn = conn_pool.get().await.unwrap();

                                                let _ = diesel::delete(in_progress_static_ingests
                                                        .filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::onestop_feed_id.eq(&feed_id))
                                                        .filter(catenary::schema::gtfs::in_progress_static_ingests::dsl::attempt_id.eq(&other.attempt_id)))
                                                        .execute(&mut conn).await;
                                            }
                                        }
                                    } else {
                                        eprintln!(
                                            "Failed to query incomplete attempts for feed {}: {:?}",
                                            feed_id,
                                            incomplete_attempts.err()
                                        );
                                    }
                                }
                            }
                        }
                    } else {
                        println!(
                            "Feed {} already exists in database, skipping ingestion",
                            feed_id
                        );

                        {
                            let conn_pool = arc_conn_pool.as_ref();
                            let mut conn = conn_pool.get().await.unwrap();

                            let _ = diesel::update(static_download_attempts)
                                            .filter(catenary::schema::gtfs::static_download_attempts::dsl::onestop_feed_id.eq(&feed_id))
                                            .filter(catenary::schema::gtfs::static_download_attempts::dsl::downloaded_unix_time_ms.eq(this_download_data.download_timestamp_ms as i64))
                                            .set(catenary::schema::gtfs::static_download_attempts::dsl::ingested.eq(true))
                                            .execute(&mut conn)
                                            .await;
                        }

                        let mut ingest_progress = ingest_progress.lock().unwrap();
                        *ingest_progress += 1;

                        println!(
                            "Completion progress: {}/{} [{:.2}%]",
                            ingest_progress,
                            total_feeds_to_process,
                            (*ingest_progress as f32 / total_feeds_to_process as f32) * 100.0
                        );

                        std::mem::drop(ingest_progress);
                    }
                };

                handles.push(handle);
            }

            // Wait for all tasks to complete
            futures::future::join_all(handles).await;
            updated_feeds_count = feeds_updated
                .as_ref()
                .load(std::sync::atomic::Ordering::Relaxed);

            // delete static feeds that no longer exist

            let inserted_feeds = {
                let conn_pool = arc_conn_pool.as_ref();
                let mut conn = conn_pool.get().await?;

                catenary::schema::gtfs::static_feeds::dsl::static_feeds
                    .select(catenary::models::StaticFeed::as_select())
                    .load::<catenary::models::StaticFeed>(&mut conn)
                    .await?
            };

            for feed in inserted_feeds {
                if !dmfr_result.feed_hashmap.contains_key(&feed.onestop_feed_id) {
                    let _feed_lock = feed_lock::acquire(&feed.onestop_feed_id).await?;
                    println!(
                        "Deleting whole feed {}, no longer exists",
                        feed.onestop_feed_id
                    );
                    let delete_result =
                        wipe_whole_feed(&feed.onestop_feed_id, Arc::clone(&arc_conn_pool)).await;

                    if delete_result.is_ok() {
                        println!("Deleted whole feed {}", feed.onestop_feed_id);

                        {
                            let conn_pool = arc_conn_pool.as_ref();
                            let mut conn = conn_pool.get().await?;

                            let _ = diesel::delete(
                                catenary::schema::gtfs::static_feeds::dsl::static_feeds.filter(
                                    catenary::schema::gtfs::static_feeds::dsl::onestop_feed_id
                                        .eq(&feed.onestop_feed_id),
                                ),
                            )
                            .execute(&mut conn)
                            .await?;
                        }
                    } else {
                        eprintln!("Failed to delete whole feed {}", feed.onestop_feed_id);
                    }

                    let delete_feed_from_elasticsearch = if let Some(elasticclient) = &elasticclient
                    {
                        delete_feed_elasticsearch(&feed.onestop_feed_id, elasticclient).await
                    } else {
                        Ok(())
                    };
                }
            }

            // Refresh the metadata tables after the ingestion is done

            let dmfr_result = read_folders(&transitland_path)?;

            //delete overlapping feeds
            let dmfr_result = delete_overlapping_feeds_dmfr::delete_overlapping_feeds(dmfr_result);

            refresh_metadata_tables::refresh_metadata_assignments(
                &dmfr_result,
                &chateau_result,
                Arc::clone(&arc_conn_pool),
            )
            .await?;
        }
    } else {
        eprintln!("Not enough data in transitland!");
    }

    let updated_unified_ids =
        agency_metadata::refresh_unified_agency_ids(arc_conn_pool.as_ref()).await?;
    println!(
        "Refreshed unified_agency_id for {} agency rows",
        updated_unified_ids
    );
    let updated_unified_agencies =
        agency_metadata::refresh_unified_agency_spatial_metadata(arc_conn_pool.as_ref()).await?;
    println!(
        "Refreshed spatial metadata for {} unified agencies",
        updated_unified_agencies
    );

    println!("Maple ingest completed");

    if let Some(discord_log_env) = &discord_log_env {
        let hook_result = Webhook::new(discord_log_env.as_str())
            .username("Catenary Maple")
            .avatar_url("https://images.pexels.com/photos/255381/pexels-photo-255381.jpeg")
            .content("")
            .add_embed(
                Embed::new()
                    .title("Ingestion completed")
                    .description(format!(
                        "Successfully updated {} feed(s) out of {} scheduled for processing.\n{}\nCompletion time: {}",
                        updated_feeds_count,
                        scheduled_feeds_count,
                        discord_scope,
                        catenary::time_compat::utc_now().to_rfc3339()
                    )),
            )
            .send();
    }

    if std::env::var("BYPASS_TEMP_DELETE").is_err()
        && !maple_config.bypass_temp_delete.unwrap_or(false)
    {
        println!("Deleting temp data");
        fs::remove_dir_all(gtfs_temp_storage).unwrap();
        fs::remove_dir_all(gtfs_uncompressed_temp_storage).unwrap();
    }

    Ok(())
}

async fn run_match_only(feed_id: String) -> Result<(), Box<dyn Error + std::marker::Send + Sync>> {
    let _feed_lock = feed_lock::acquire(&feed_id).await?;
    println!("Running OSM matching for feed: {}", feed_id);

    println!("Initializing database connection");
    // get connection pool from database pool
    let conn_pool: CatenaryPostgresPool = make_async_pool().await.unwrap();
    let arc_conn_pool: Arc<CatenaryPostgresPool> = Arc::new(conn_pool);

    let conn_pool = arc_conn_pool.as_ref();
    let conn_pre = conn_pool.get().await;
    let mut conn = conn_pre.unwrap();

    // 1. Get chateau ID and latest successful attempt ID
    let ingested_entry = {
        use catenary::schema::gtfs::ingested_static::dsl::*;
        ingested_static
            .filter(onestop_feed_id.eq(&feed_id))
            .filter(ingestion_successfully_finished.eq(true))
            .filter(deleted.eq(false))
            .filter(ingestion_version.eq(MAPLE_INGESTION_VERSION))
            .order(ingest_end_unix_time_ms.desc())
            .select(catenary::models::IngestedStatic::as_select())
            .first::<catenary::models::IngestedStatic>(&mut conn)
            .await
    };

    let ingested_entry = match ingested_entry {
        Ok(entry) => entry,
        Err(_) => {
            eprintln!("No successful ingestion found for feed: {}", feed_id);
            return Ok(());
        }
    };

    let attempt_id_val = ingested_entry.attempt_id;

    // fetch chateau from static_feeds
    let static_feed_entry = {
        use catenary::schema::gtfs::static_feeds::dsl::*;
        static_feeds
            .find(&feed_id)
            .select(catenary::models::StaticFeed::as_select())
            .first::<catenary::models::StaticFeed>(&mut conn)
            .await
    };

    let chateau_id_val = match static_feed_entry {
        Ok(entry) => entry.chateau,
        Err(_) => {
            eprintln!("No static feed entry found for feed: {}", feed_id);
            return Ok(()); // Or error out
        }
    };

    println!(
        "Found context - Attempt: {}, Chateau: {}",
        attempt_id_val, chateau_id_val
    );

    let conn_pool = arc_conn_pool.as_ref();
    let conn_pre = conn_pool.get().await;
    let conn = &mut conn_pre.unwrap();

    // 2. Run matching
    println!("Starting matching...");
    if let Err(e) = crate::osm_station_matching::match_stops_for_feed(
        conn,
        &feed_id,
        &attempt_id_val,
        &chateau_id_val,
    )
    .await
    {
        eprintln!("Error during OSM matching: {:?}, trying again", e);

        let conn_pool = arc_conn_pool.as_ref();
        let conn_pre = conn_pool.get().await;
        let conn = &mut conn_pre.unwrap();

        if let Err(e) = crate::osm_station_matching::match_stops_for_feed(
            conn,
            &feed_id,
            &attempt_id_val,
            &chateau_id_val,
        )
        .await
        {
            eprintln!("Error during OSM matching: {:?}", e);
        }
    } else {
        println!("OSM matching completed successfully.");
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    run_ingest().await
}

