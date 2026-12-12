// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

// Initial version 3 of ingest written by Kyler Chin
use crate::DownloadedFeedsInformation;
#[cfg(not(target_env = "msvc"))]
use tikv_jemalloc_ctl::{epoch, thread};

use crate::agency_metadata::{
    CountryIndex, unified_agency_id_for, unified_agency_row, upsert_unified_agencies,
};
use crate::gtfs_handlers::colour_correction;
use crate::gtfs_handlers::shape_colour_calculator::ShapeToColourResponse;
use crate::gtfs_handlers::shape_colour_calculator::shape_to_colour;
use crate::gtfs_handlers::stops_associated_items::*;
use crate::gtfs_ingestion_sequence::calendar_into_postgres::calendar_into_postgres;
use crate::gtfs_ingestion_sequence::extra_stop_to_stop_shapes_into_postgres::insert_stop_to_stop_geometry;
use crate::gtfs_ingestion_sequence::shapes_into_postgres::shapes_into_postgres;
use crate::gtfs_ingestion_sequence::stops_into_postgres::stops_into_postgres_and_elastic;
use crate::gtfs_ingestion_sequence::transfers_into_postgres::transfers_into_postgres;
use crate::shapes_reader::*;
use anyhow::Context;
use catenary::enum_to_int::*;
use catenary::gtfs_schedule_protobuf::frequencies_to_protobuf;
use catenary::maple_syrup;
use catenary::maple_syrup::pattern_id::encode_pattern_id;
use catenary::models::{
    DirectionPatternMeta, DirectionPatternRow, ItineraryPatternMeta, ItineraryPatternRow,
    Route as RoutePgModel,
};
use catenary::name_shortening_hash_insert_elastic;
use catenary::postgres_tools::CatenaryPostgresPool;
use catenary::route_id_transform;
use catenary::schedule_filtering::include_only_route_types;
use catenary::schedule_filtering::minimum_day_filter;
use chrono::NaiveDate;
use compact_str::CompactString;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::RunQueryDsl;
use geo::BoundingRect;
use gtfs_structures::ContinuousPickupDropOff;
use gtfs_structures::FeedInfo;
use gtfs_structures::Gtfs;
use gtfs_translations::TranslationResult;
use gtfs_translations::translation_csv_text_to_translations;
use itertools::Itertools;
use language_tags::LanguageTag;
use prost::Message;
use regex::Regex;
use rgb::RGB;
use rgb::Rgb;
use serde_json::json;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::error::Error;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::BufReader;
use std::io::{self, Write};
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Instant;
use tokio::process::Command;

use zotgtfs::redo_anteater_express_gtfs;

#[derive(Debug)]
pub struct GtfsSummary {
    pub feed_start_date: Option<NaiveDate>,
    pub feed_end_date: Option<NaiveDate>,
    pub languages_avaliable: HashSet<String>,
    pub default_lang: Option<String>,
    pub general_timezone: String,
    pub bbox: Option<geo::Rect>,
}

const METRA_MINI_IDS: &[&str] = &[
    "UW", "BN", "SW", "RI", "ME", "HC", "MW", "MN", "NC", "UNW", "UN",
];

fn is_dft_uk_static_feed(feed_id: &str) -> bool {
    feed_id
        .strip_prefix("f-bus~dft~gov~uk~")
        .is_some_and(|suffix| !suffix.is_empty() && suffix != "rt")
}

// Keep the default Maple import unchanged. Benchmark environments can opt out
// of *both* external pfaedle implementations without requiring their binaries
// or OSM extracts; all other GTFS preprocessing and ingestion still runs.
fn pfaedle_skip_enabled(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

fn skip_pfaedle() -> bool {
    std::env::var("SKIP_PFAEDLE").is_ok_and(|value| pfaedle_skip_enabled(&value))
}

async fn execute_pfaedle_brosi(
    gtfs_path: &str,
    osm_path: &str,
    mots: Option<Vec<String>>,
    drop_shapes: bool,
    write_colours: bool,
) -> Result<(), Box<dyn Error + Sync + Send>> {
    if skip_pfaedle() {
        println!("SKIP_PFAEDLE: skipping pfaedle for {gtfs_path}");
        return Ok(());
    }

    let mut command_pfaedle = Command::new("pfaedle");

    let mut run = command_pfaedle
        .arg("--input")
        .arg(&gtfs_path)
        .arg("--osm-file")
        .arg(&osm_path)
        .arg("--inplace");

    if drop_shapes {
        run = run.arg("--drop-shapes");
    }

    if write_colours {
        run = run.arg("--write-colors");
    }

    if let Some(mots) = mots {
        run = run.arg("--mots").arg(mots.iter().join(","));
    }

    // Use spawn() with inherited stdio to stream output in real-time
    run = run.stdout(Stdio::inherit()).stderr(Stdio::inherit());

    let mut child = run.spawn()?;

    println!("ran pfaedle for {}", gtfs_path);

    let status = child.wait().await?;

    if !status.success() {
        return Err(format!("Patrick Brosi's Pfaedle exited with status: {}", status).into());
    }

    Ok(())
}

async fn execute_pfaedle_rs(
    gtfs_path: &str,
    osm_path: &str,
    mots: Option<Vec<String>>,
    drop_shapes: bool,
    write_colours: bool,
) -> Result<(), Box<dyn Error + Sync + Send>> {
    if skip_pfaedle() {
        println!("SKIP_PFAEDLE: skipping pfaedle-rs for {gtfs_path}");
        return Ok(());
    }

    let mut command_pfaedle = Command::new("pfaedle-rs");

    let mut run = command_pfaedle
        .arg("--gtfs-dir")
        .arg(&gtfs_path)
        .arg("--osm-file")
        .arg(&osm_path);

    if drop_shapes {
        run = run.arg("--wipe-shapes");
    }

    //run = run.arg("--skip-small-roads");
    run = run.arg("--low-priority");

    if write_colours {
        run = run.arg("--write-colours");
    }

    if let Some(mots) = mots {
        run = run.arg("--mots").arg(mots.iter().join(","));
    }

    // Use spawn() with inherited stdio to stream output in real-time
    run = run.stdout(Stdio::inherit()).stderr(Stdio::inherit());

    let mut child = run.spawn()?;

    println!("ran pfaedle for {}", gtfs_path);

    let status = child.wait().await?;

    if !status.success() {
        return Err(format!("pfaedle-rs exited with status: {}", status).into());
    }

    Ok(())
}

// Filter the extracted CSVs, not the parsed GTFS: Pfaedle reads these files directly.
fn filter_dft_csv(
    path: &Path,
    mut keep: impl FnMut(
        &csv::StringRecord,
        &csv::StringRecord,
    ) -> Result<bool, Box<dyn Error + Send + Sync>>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut reader = csv::ReaderBuilder::new().flexible(true).from_path(path)?;
    let headers = reader.headers()?.clone();
    let temporary = path.with_extension("txt.dft-filter.tmp");
    let mut writer = csv::WriterBuilder::new()
        .flexible(true)
        .from_path(&temporary)?;
    writer.write_record(&headers)?;
    for row in reader.records() {
        let row = row?;
        if keep(&headers, &row)? {
            writer.write_record(&row)?;
        }
    }
    writer.flush()?;
    drop(writer);
    drop(reader);
    std::fs::rename(temporary, path)?;
    Ok(())
}

fn dft_csv_field<'a>(
    headers: &csv::StringRecord,
    row: &'a csv::StringRecord,
    field: &str,
) -> Result<&'a str, Box<dyn Error + Send + Sync>> {
    headers
        .iter()
        .position(|h| h == field)
        .and_then(|i| row.get(i))
        .ok_or_else(|| format!("Missing GTFS field {field}").into())
}

fn is_flixbus_agency(name: &str) -> bool {
    let name = name.trim().to_ascii_lowercase();
    name == "flixbus" || name.starts_with("flixbus-") || name.starts_with("flixbus ")
}

fn is_dft_excluded_agency(feed_id: &str, name: &str) -> bool {
    is_dft_uk_static_feed(feed_id)
        && (is_flixbus_agency(name)
            || (feed_id == "f-bus~dft~gov~uk~greater~london"
                && name.trim().eq_ignore_ascii_case("National Express")))
}

fn remove_dft_excluded_agencies(
    gtfs_path: &Path,
    feed_id: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut reader = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(gtfs_path.join("agency.txt"))?;
    let headers = reader.headers()?.clone();
    let mut agencies = HashSet::new();
    for row in reader.records() {
        let row = row?;
        if is_dft_excluded_agency(feed_id, dft_csv_field(&headers, &row, "agency_name")?) {
            agencies.insert(dft_csv_field(&headers, &row, "agency_id")?.to_owned());
        }
    }
    drop(reader);
    if agencies.is_empty() {
        return Ok(());
    }

    let mut routes = HashSet::new();
    filter_dft_csv(&gtfs_path.join("routes.txt"), |headers, row| {
        if agencies.contains(dft_csv_field(headers, row, "agency_id")?) {
            routes.insert(dft_csv_field(headers, row, "route_id")?.to_owned());
            Ok(false)
        } else {
            Ok(true)
        }
    })?;
    let mut trips = HashSet::new();
    filter_dft_csv(&gtfs_path.join("trips.txt"), |headers, row| {
        if routes.contains(dft_csv_field(headers, row, "route_id")?) {
            trips.insert(dft_csv_field(headers, row, "trip_id")?.to_owned());
            Ok(false)
        } else {
            Ok(true)
        }
    })?;
    for file in ["stop_times.txt", "frequencies.txt"] {
        let path = gtfs_path.join(file);
        if file == "stop_times.txt" || path.exists() {
            filter_dft_csv(&path, |headers, row| {
                Ok(!trips.contains(dft_csv_field(headers, row, "trip_id")?))
            })?;
        }
    }
    // Optional route/trip-specific transfers must not reference removed services.
    let transfers = gtfs_path.join("transfers.txt");
    if transfers.exists() {
        filter_dft_csv(&transfers, |headers, row| {
            for (field, ids) in [
                ("from_route_id", &routes),
                ("to_route_id", &routes),
                ("from_trip_id", &trips),
                ("to_trip_id", &trips),
            ] {
                if let Some(i) = headers.iter().position(|h| h == field) {
                    if row.get(i).is_some_and(|id| ids.contains(id)) {
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        })?;
    }
    filter_dft_csv(&gtfs_path.join("agency.txt"), |headers, row| {
        Ok(!agencies.contains(dft_csv_field(headers, row, "agency_id")?))
    })?;
    println!(
        "Removed excluded agencies from DfT feed {feed_id}: {} agencies, {} routes, {} trips",
        agencies.len(),
        routes.len(),
        trips.len()
    );
    Ok(())
}

// Correct the raw route types before Pfaedle selects a transport network.
fn normalize_bayern_bus_routes(gtfs_path: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut agencies = csv::Reader::from_path(Path::new(gtfs_path).join("agency.txt"))?;
    let headers = agencies.headers()?.clone();
    let name_index = headers
        .iter()
        .position(|h| h == "agency_name")
        .ok_or("agency.txt missing agency_name")?;
    let id_index = headers.iter().position(|h| h == "agency_id");
    let mut agency_ids = HashSet::new();
    let mut agency_count = 0;
    for record in agencies.records() {
        let record = record?;
        agency_count += 1;
        if matches!(
            record.get(name_index),
            Some("Bus Nürnberg" | "Weissenburg" | "Ansbach Bd 6_2" | "Ansbach Bd 6_1")
        ) {
            agency_ids.insert(
                id_index
                    .and_then(|i| record.get(i))
                    .unwrap_or("")
                    .to_owned(),
            );
        }
    }
    if agency_ids.is_empty() {
        return Ok(());
    }

    let routes_path = Path::new(gtfs_path).join("routes.txt");
    let temp_path = routes_path.with_extension("txt.tmp");
    let mut routes = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&routes_path)?;
    let headers = routes.headers()?.clone();
    let id_index = headers.iter().position(|h| h == "agency_id");
    let type_index = headers
        .iter()
        .position(|h| h == "route_type")
        .ok_or("routes.txt missing route_type")?;
    let mut writer = csv::WriterBuilder::new()
        .flexible(true)
        .from_path(&temp_path)?;
    writer.write_record(&headers)?;
    for record in routes.records() {
        let record = record?;
        let id = id_index.and_then(|i| record.get(i)).unwrap_or("");
        let matches_agency = if id.is_empty() {
            agency_count == 1
        } else {
            agency_ids.contains(id)
        };
        if matches_agency {
            let mut fields: Vec<&str> = record.iter().collect();
            *fields
                .get_mut(type_index)
                .ok_or("route missing route_type")? = "3";
            writer.write_record(&fields)?;
        } else {
            writer.write_record(&record)?;
        }
    }
    writer.flush()?;
    drop(writer);
    drop(routes);
    std::fs::rename(temp_path, routes_path)?;
    Ok(())
}

fn clear_invalid_trips_direction_ids(
    gtfs_path: &str,
) -> Result<usize, Box<dyn Error + Send + Sync>> {
    let trips_path = Path::new(gtfs_path).join("trips.txt");
    if !trips_path.exists() {
        return Ok(0);
    }

    let mut rdr = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&trips_path)?;
    let headers = rdr.headers()?.clone();

    let Some(direction_id_index) = headers.iter().position(|header| header == "direction_id")
    else {
        return Ok(0);
    };

    let temp_path = Path::new(gtfs_path).join("trips.txt.tmp");
    let mut wtr = csv::WriterBuilder::new()
        .flexible(true)
        .from_path(&temp_path)?;
    wtr.write_record(&headers)?;

    let mut cleared = 0usize;

    for result in rdr.records() {
        let record = result?;
        let mut fields = record.iter().map(str::to_owned).collect::<Vec<_>>();

        if let Some(direction_id) = fields.get_mut(direction_id_index) {
            match direction_id.trim() {
                "0" => *direction_id = "0".to_string(),
                "1" => *direction_id = "1".to_string(),
                "" => direction_id.clear(),
                _ => {
                    direction_id.clear();
                    cleared += 1;
                }
            }
        }

        wtr.write_record(&fields)?;
    }

    wtr.flush()?;
    drop(wtr);
    drop(rdr);

    std::fs::rename(temp_path, trips_path)?;
    Ok(cleared)
}

fn remove_invalid_pathways_rows(gtfs_path: &str) -> Result<usize, Box<dyn Error + Send + Sync>> {
    let pathways_path = Path::new(gtfs_path).join("pathways.txt");
    if !pathways_path.exists() {
        return Ok(0);
    }

    let mut rdr = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&pathways_path)?;
    let headers = rdr.headers()?.clone();

    let temp_path = Path::new(gtfs_path).join("pathways.txt.tmp");
    let mut wtr = csv::WriterBuilder::new()
        .flexible(true)
        .from_path(&temp_path)?;
    wtr.write_record(&headers)?;

    let mut seen_pathway_ids = HashSet::new();
    let mut removed = 0usize;

    for result in rdr.records() {
        let record = match result {
            Ok(record) => record,
            Err(_) => {
                removed += 1;
                continue;
            }
        };

        if record.len() != headers.len() {
            removed += 1;
            continue;
        }

        let pathway = match record.deserialize::<gtfs_structures::RawPathway>(Some(&headers)) {
            Ok(pathway) => pathway,
            Err(_) => {
                removed += 1;
                continue;
            }
        };

        let fields_are_valid = !pathway.id.trim().is_empty()
            && !pathway.from_stop_id.trim().is_empty()
            && !pathway.to_stop_id.trim().is_empty()
            && pathway
                .length
                .map_or(true, |value| value.is_finite() && value >= 0.0)
            && pathway.traversal_time.map_or(true, |value| value > 0)
            && pathway.max_slope.map_or(true, |value| value.is_finite())
            && pathway
                .min_width
                .map_or(true, |value| value.is_finite() && value > 0.0)
            && !(matches!(pathway.mode, gtfs_structures::PathwayMode::ExitGate)
                && matches!(
                    pathway.is_bidirectional,
                    gtfs_structures::PathwayDirectionType::Bidirectional
                ));

        if fields_are_valid && seen_pathway_ids.insert(pathway.id) {
            wtr.write_record(&record)?;
        } else {
            removed += 1;
        }
    }

    wtr.flush()?;
    drop(wtr);
    drop(rdr);

    if removed == 0 {
        std::fs::remove_file(temp_path)?;
        return Ok(0);
    }

    std::fs::rename(temp_path, pathways_path)?;
    Ok(removed)
}

// take a feed id and throw it into postgres
/// Run `cta-gtfs-fixer` over an unzipped CTA GTFS directory, in place.
/// alpenrose runs the same deterministic fix to remap the official realtime feed.
async fn apply_cta_gtfs_fixer(path: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    let dir = std::path::PathBuf::from(path);
    tokio::task::spawn_blocking(move || -> Result<(), Box<dyn Error + Send + Sync>> {
        // The fixer streams stop_times.txt from its source, so write to a sibling then swap.
        let out = dir.with_extension("cta-fixed");
        let _ = std::fs::remove_dir_all(&out);
        let mut fixed = cta_gtfs_fixer::fix_gtfs(
            cta_gtfs_fixer::Feed::open(&dir)?,
            &cta_gtfs_fixer::Config::embedded(),
        )?;
        for w in &fixed.report.warnings {
            eprintln!("cta-gtfs-fixer warning: {w}");
        }
        println!("cta-gtfs-fixer applied: {:?}", fixed.report.applied);
        fixed.feed.write_dir(&out)?;
        std::fs::remove_dir_all(&dir)?;
        std::fs::rename(&out, &dir)?;
        Ok(())
    })
    .await?
}

pub async fn gtfs_process_feed(
    gtfs_unzipped_path: &str,
    feed_id: &str,
    arc_conn_pool: Arc<CatenaryPostgresPool>,
    chateau_id: &str,
    attempt_id: &str,
    this_download_data: &DownloadedFeedsInformation,
    country_index: &CountryIndex,
    elasticclient: Option<&elasticsearch::Elasticsearch>,
) -> Result<GtfsSummary, Box<dyn Error + Send + Sync>> {
    let regex_train_starting = regex::RegexBuilder::new(r"^(train)")
        .case_insensitive(true)
        .build()
        .unwrap();

    println!("Begin feed {} processing", feed_id);
    let start = Instant::now();
    // Choose one timing storage format for the entire ingest attempt.
    let use_maple_v2 = maple_syrup::v2::enabled_for(feed_id)?;
    println!(
        "Itinerary timing storage for {}: {}",
        feed_id,
        if use_maple_v2 { "v2 only" } else { "v1" }
    );

    //read the GTFS zip file
    let path = format!("{}/{}", gtfs_unzipped_path, feed_id);

    if feed_id == "f-gtfs~de~bayern" {
        normalize_bayern_bus_routes(&path)?;
    }

    if is_dft_uk_static_feed(feed_id) {
        remove_dft_excluded_agencies(Path::new(&path), feed_id)?;
    }

    if feed_id == "f-dp3-cta" {
        apply_cta_gtfs_fixer(&path).await?;
    }

    // Fix route colors before processing
    let _ = crate::gtfs_handlers::route_file_fixer::fix_gtfs_route_colors(&path);

    match feed_id {
        "f-u8mb-odesa~city~council" => {
            let trips_path = format!("{}/{}/trips.txt", gtfs_unzipped_path, feed_id);
            let stop_times_path = format!("{}/{}/stop_times.txt", gtfs_unzipped_path, feed_id);

            // 1. Collect all valid trip_ids from trips.txt
            let trips_csv = std::fs::read_to_string(&trips_path)?;
            let mut trips_reader = csv::Reader::from_reader(trips_csv.as_bytes());

            let valid_trip_ids: HashSet<String> = trips_reader
                .records()
                .filter_map(|r| r.ok())
                .filter_map(|r| r.get(0).map(|s| s.to_string())) // Assuming trip_id is the first column
                .collect();

            // 2. Filter stop_times.txt to remove orphans
            let stop_times_csv = std::fs::read_to_string(&stop_times_path)?;
            let mut st_reader = csv::Reader::from_reader(stop_times_csv.as_bytes());
            let headers = st_reader.headers()?.clone();

            let mut valid_stop_times = Vec::new();
            let mut total_st_rows = 0;
            let mut removed_st_count = 0;

            for result in st_reader.records() {
                let record = result?;
                total_st_rows += 1;

                // Assuming trip_id is the second column (index 1) in stop_times.txt
                if let Some(trip_id) = record.get(1) {
                    if valid_trip_ids.contains(trip_id) {
                        valid_stop_times.push(record);
                    } else {
                        removed_st_count += 1;
                    }
                }
            }

            // 3. Write the cleaned stop_times back to the file system
            let mut wtr = csv::Writer::from_writer(Vec::new());
            wtr.write_record(&headers)?;
            for record in valid_stop_times {
                wtr.write_record(&record)?;
            }

            let final_csv = String::from_utf8(wtr.into_inner()?)?;
            std::fs::write(&stop_times_path, final_csv)?;

            println!(
                "Odesa Data Integrity: Removed {} orphaned stop times out of {} total records.",
                removed_st_count, total_st_rows
            );
        }
        "f-dqc-virginiarailwayexpress" => {
            let stops_txt_path = format!("{}/{}/stops.txt", gtfs_unzipped_path, feed_id);

            //current headers
            //stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station,stop_timezone

            // new headers
            // stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station,stop_timezone,platform_code

            // algorithm: for any station that has a parent_station, write the name of the parent station as the name, and move the original name to platform_code

            let stops_txt = std::fs::read_to_string(&stops_txt_path)?;
            let mut reader = csv::Reader::from_reader(stops_txt.as_bytes());

            // Collect all records first
            #[derive(Debug, Clone)]
            struct StopRecord {
                stop_id: String,
                stop_code: String,
                stop_name: String,
                stop_desc: String,
                stop_lat: String,
                stop_lon: String,
                zone_id: String,
                stop_url: String,
                location_type: String,
                parent_station: String,
                stop_timezone: String,
            }

            let mut stops: Vec<StopRecord> = Vec::new();

            for result in reader.records() {
                let record = result?;
                stops.push(StopRecord {
                    stop_id: record.get(0).unwrap_or("").to_string(),
                    stop_code: record.get(1).unwrap_or("").to_string(),
                    stop_name: record.get(2).unwrap_or("").to_string(),
                    stop_desc: record.get(3).unwrap_or("").to_string(),
                    stop_lat: record.get(4).unwrap_or("").to_string(),
                    stop_lon: record.get(5).unwrap_or("").to_string(),
                    zone_id: record.get(6).unwrap_or("").to_string(),
                    stop_url: record.get(7).unwrap_or("").to_string(),
                    location_type: record.get(8).unwrap_or("").to_string(),
                    parent_station: record.get(9).unwrap_or("").to_string(),
                    stop_timezone: record.get(10).unwrap_or("").to_string(),
                });
            }

            // Build a map from stop_id to stop_name for parent station lookups
            let stop_name_by_id: HashMap<String, String> = stops
                .iter()
                .map(|s| (s.stop_id.clone(), s.stop_name.clone()))
                .collect();

            // Rewrite the file with the new platform_code column
            let mut output = String::new();
            output.push_str("stop_id,stop_code,stop_name,stop_desc,stop_lat,stop_lon,zone_id,stop_url,location_type,parent_station,stop_timezone,platform_code\n");

            for stop in &stops {
                let (display_name, platform_code) = if !stop.parent_station.is_empty() {
                    let parent_name = stop_name_by_id
                        .get(&stop.parent_station)
                        .cloned()
                        .unwrap_or_else(|| stop.stop_name.clone());
                    (parent_name, stop.stop_name.clone())
                } else {
                    (stop.stop_name.clone(), String::new())
                };

                fn csv_escape(s: &str) -> String {
                    if s.contains(',') || s.contains('"') || s.contains('\n') {
                        format!("\"{}\"", s.replace('"', "\"\""))
                    } else {
                        s.to_string()
                    }
                }

                output.push_str(&format!(
                    "{},{},{},{},{},{},{},{},{},{},{},{}\n",
                    csv_escape(&stop.stop_id),
                    csv_escape(&stop.stop_code),
                    csv_escape(&display_name),
                    csv_escape(&stop.stop_desc),
                    csv_escape(&stop.stop_lat),
                    csv_escape(&stop.stop_lon),
                    csv_escape(&stop.zone_id),
                    csv_escape(&stop.stop_url),
                    csv_escape(&stop.location_type),
                    csv_escape(&stop.parent_station),
                    csv_escape(&stop.stop_timezone),
                    csv_escape(&platform_code),
                ));
            }

            std::fs::write(&stops_txt_path, output)?;

            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-dq-mtamaryland~subwaylink" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-china~railway" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-china-latest-rail-only.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-dr5-nj~transit~rail" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-dq-mtamaryland~marc" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-ktmb" => {
            let stops_txt_path = format!("{}/{}/stops.txt", gtfs_unzipped_path, feed_id);

            let mut file = OpenOptions::new()
                .write(true)
                .append(true)
                .open(stops_txt_path)?;

            writeln!(file, "37200,Tampoi,1.515891,103.741847")?;
        }
        "f-u3-günterangergüterverkehrsgmbh~coomnibusvermietungkg~fritzbeh" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![
                    String::from("rail"),
                    String::from("subway"),
                    String::from("tram"),
                ]),
                true,
                true,
            )
            .await?;

            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-germany-latest.osm.pbf",
                Some(vec![
                    String::from("bus"),
                    String::from("coach"),
                    String::from("trolleybus"),
                ]),
                true,
                true,
            )
            .await?;
        }
        "f-rejseplanen~dk~gtfs" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                true,
                true,
            )
            .await?;
        }
        "f-gtfs~de"
        | "f-gtfs~de~bayern"
        | "f-gtfs~de~berlin"
        | "f-gtfs~de~brandenburg"
        | "f-gtfs~de~bremen"
        | "f-gtfs~de~hamburg"
        | "f-gtfs~de~hessen"
        | "f-gtfs~de~mecklenburg~vorpommern"
        | "f-gtfs~de~baden~württemberg"
        | "f-gtfs~de~niedersachsen"
        | "f-gtfs~de~nordrhein~westfalen"
        | "f-gtfs~de~rheinland~pfalz"
        | "f-gtfs~de~saarland"
        | "f-gtfs~de~sachsen~anhalt"
        | "f-gtfs~de~sachsen"
        | "f-gtfs~de~schleswig~holstein"
        | "f-gtfs~de~thüringen"
        | "f-gtfs~de~deutsche~bahn" => {
            // Remove banned agencies (duplicates from other feeds) before processing
            crate::raw_file_agency_remover::remove_banned_agencies(
                path.as_str(),
                &[
                    //covered by other agencies with realtime data as well
                    "SNCF",
                    "SNCB",
                    "FlixBus-de",
                    "FlixTrain-de",
                    "SBB",
                    // f-münchner~verkehrsgesellschaft~mvg
                    //"U-Bahn München",
                    //"Stadtwerke München",
                    //"Straßenbahn München",
                    "Österreichische Bundesbahnen",
                    "ÖBB",
                    "Berliner Verkehrsbetriebe",
                    "Karlsruher Verkehrsverbund",
                    "Hochbahn U-Bahn",
                    "RNV LU-MA (Strab)",
                    "Nachtverkehr Ausstieg",
                    // VBB
                    "S-Bahn Berlin GmbH",
                    //f-u3-günterangergüterverkehrsgmbh~coomnibusvermietungkg~fritzbeh
                    "Barnimer Busgesellschaft mbH",
                    //VVS
                    "Nachtbus (SSB)",
                    "Bus (SSB)",
                    "Privatunternehmer-Bus (VVS)",
                ],
            )?;

            let _ = execute_pfaedle_brosi(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![
                    String::from("rail"),
                    String::from("subway"),
                    String::from("tram"),
                ]),
                true,
                true,
            )
            .await?;

            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-germany-latest.osm.pbf",
                Some(vec![
                    String::from("bus"),
                    String::from("coach"),
                    String::from("trolleybus"),
                    String::from("ferry"),
                ]),
                true,
                true,
            )
            .await?;
        }
        "f-vvs~de" => {}
        "f-q-transperth~transalbany~transbunbury~transbusselton~transgera" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-western-australia-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-u-nl" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                true,
                true,
            )
            .await?;
        }
        "f-u3h-koleje~dolnoslaskie" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                true,
                false,
            )
            .await?;
        }
        "f-münchner~verkehrsgesellschaft~mvg" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-germany-latest.osm.pbf",
                None,
                false,
                true,
            )
            .await?;
        }
        "f-sf~bay~area~rg" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                Some(vec![String::from("rail"), String::from("metro")]),
                true,
                false,
            )
            .await?;
        }
        "f-seoulmetro" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./south-korea-latest.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-u8v-kyivpastrans"
        | "f-u8g1-khmelnytskyi~city~council"
        | "f-u8fx-rivne~city~council"
        | "f-u89w-ivano~frankivsk~city~council"
        | "f-u8v7-bila~tserkva~city~council"
        | "f-u8du-kamianets~podilskyi~city~council"
        | "f-u8xs-oleksandriia~city~council" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-ukraine-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-northern~indiana~commuter~transportation~district"
        | "f-dp3-metra"
        | "f-dr5-mtanyclirr"
        | "f-dr7-mtanyc~metro~north" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-dr5r-path~nj~us" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                None,
                true,
                false,
            )
            .await?;
        }
        "f-amtrak~gold~runner" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                true,
                false,
            )
            .await?;
        }
        "f-chicago~ohare~ats" => {
            let _ = execute_pfaedle_brosi(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                None,
                false,
                false,
            )
            .await?;
        }
        "f-dpz-gotransit" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                true,
                false,
            )
            .await?;
        }
        "f-f25d-socitdetransportdemontral" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-north-america-latest.osm.pbf",
                Some(vec![String::from("metro")]),
                true,
                false,
            )
            .await?;
        }
        "f-dp3-cta" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./cta-rail-filtered-illinois-latest.osm.pbf",
                Some(vec!["metro".to_string()]),
                true,
                false,
            )
            .await?;
        }
        "f-u05-tcl~systral" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        id if is_dft_uk_static_feed(id) => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-great-britain-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-hauts~de~france~du~nord~1"
        | "f-dunkerque~fr"
        | "f-hauts~de~france~du~nord~2"
        | "f-rhdf62com~seau~interurbain~fr"
        | "f-rhdf80com~seau~interurbain~fr"
        | "f-rhdf80sco~seau~scolaire~fr"
        | "f-auvergne~rhône~alpes~oùra"
        | "f-lyneo2024~seau~lyneo~fr"
        | "f-rhdf02sco~seau~scolaire~fr"
        | "f-gbqu-semitan"
        | "f-gbwc-mobibreizh"
        | "f-hauts~de~france~loise~1"
        | "f-sp9x-normandie" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-hauts~de~france~pas~de~calais" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                false,
                true,
            )
            .await?;
        }
        "f-mobigo~nièvre" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                false,
                true,
            )
            .await?;
        }
        "f-mobigo~yonne" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                false,
                true,
            )
            .await?;
        }
        "f-hauts~de~france~somme" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                false,
                true,
            )
            .await?;
        }
        "f-ametis" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                false,
                true,
            )
            .await?;
        }
        "f-artis~arras" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-hauts~de~france~laisne" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                false,
                true,
            )
            .await?;
        }
        "f-keolis~dijon~fr" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-mobigo~côte~dor" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./pfaedle-filtered-france-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        //japan
        "f-jr~east" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railway-filtered-japan-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-mir~tsukuba" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railway-filtered-japan-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-tobu" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railway-filtered-japan-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-tokyo~metro" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railway-filtered-japan-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-toei~metro" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railway-filtered-japan-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-ouigo" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-trenitalia~netex" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                true,
                true,
            )
            .await?;
        }
        "f-thello" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-mavcsoport" | "f-u2e-idsjmk" | "f-pol~regio~pl" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-u3j-lodzka~kolej~aglomeracyjna" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-hzpp" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-pkp~intercity~pl" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-networkrail" => {
            execute_pfaedle_brosi(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                false,
                true,
            )
            .await?;
        }
        "f-oebb~at" | "f-u1j-kvbkölnerverkehrs~betriebeag~wupsiwupsigmbh~dbdeutschebahn" => {
            let _ = execute_pfaedle_rs(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-czptt" => {
            let _ = execute_pfaedle_brosi(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                None,
                true,
                true,
            )
            .await?;
        }
        "f-u2s1vm0ergtc~bratislava" | "f-bratislave~regionálnej" => {
            let _ =
                execute_pfaedle_rs(path.as_str(), "./bratislava.osm.pbf", None, true, true).await?;
        }
        "f-u0-switzerland" => {
            // 2 passes requried
            // let _ = execute_pfaedle_rs(
            //     path.as_str(),
            //     "./railonly-europe-latest.osm.pbf",
            //     Some(vec![String::from("rail")]),
            //     false,
            //     true,
            // )
            // .await?;

            // let _ = execute_pfaedle_rs(
            //     path.as_str(),
            //     "./switzerland-gtfs-pfaedle.osm.pbf",
            //     Some(
            //         "subway,metro,bus,ferry,cablecar,funicular,coach,trolley,monorail,tram"
            //             .split(",")
            //             .map(String::from)
            //             .collect::<Vec<String>>(),
            //     ),
            //     false,
            //     true,
            // )
            // .await?;

            execute_pfaedle_brosi(
                path.as_str(),
                "./railonly-europe-latest.osm.pbf",
                Some(vec![String::from("rail")]),
                false,
                true,
            )
            .await?;

            execute_pfaedle_brosi(
                path.as_str(),
                "./switzerland-gtfs-pfaedle.osm.pbf",
                Some(
                    "subway,metro,bus,ferry,cablecar,funicular,coach,trolley,monorail,tram"
                        .split(",")
                        .map(String::from)
                        .collect::<Vec<String>>(),
                ),
                false,
                true,
            )
            .await?;
        }
        _ => {
            //no pfaedle needed
        }
    }

    if feed_id == "f-tdx~tw" {
        let files_to_remove = [
            "pathways.txt",
            "fare_attributes.txt",
            "fare_rules.txt",
            "fare_products.txt",
            "fare_leg_rules.txt",
            "fare_transfer_rules.txt",
            "fare_media.txt",
            "rider_categories.txt",
            "areas.txt",
            "stop_areas.txt",
            "networks.txt",
            "route_networks.txt",
            "timeframes.txt",
        ];

        for filename in files_to_remove {
            let file_path = Path::new(&path).join(filename);
            if file_path.exists() {
                std::fs::remove_file(&file_path)?;
                println!("Removed {} for feed {}", filename, feed_id);
            }
        }

        let cleared_direction_ids = clear_invalid_trips_direction_ids(&path)?;
        if cleared_direction_ids > 0 {
            println!(
                "Cleared {} invalid direction_id values from trips.txt for feed {}",
                cleared_direction_ids, feed_id
            );
        }
    }

    let removed_pathways = remove_invalid_pathways_rows(&path)?;
    if removed_pathways > 0 {
        println!(
            "Removed {} invalid pathways.txt rows for feed {}",
            removed_pathways, feed_id
        );
    }

    println!("starting GTFS read for feed {}", feed_id);

    let mut gtfs = gtfs_structures::GtfsReader::default()
        .read_shapes(false)
        .read_stop_times(false)
        .read(path.as_str())
        .context("Failed to read GTFS via gtfs_structures")?;

    // Normalize invalid geometry before StopTime clones share the stop Arcs.
    // Keep stop IDs and schedule references intact; a valid parent station can
    // still supply coordinates when the stop is written to the database.
    let mut invalid_stop_coordinates = 0;
    for stop in gtfs.stops.values_mut() {
        if stop.longitude.zip(stop.latitude).is_some_and(|(lon, lat)| {
            !catenary::is_valid_gtfs_coordinate(lon, lat)
        }) {
            let stop = std::sync::Arc::make_mut(stop);
            stop.longitude = None;
            stop.latitude = None;
            invalid_stop_coordinates += 1;
        }
    }
    if invalid_stop_coordinates != 0 {
        println!("Removed {invalid_stop_coordinates} invalid stop coordinate pairs for {feed_id}");
    }

    println!("injecting stop times for feed {}", feed_id);

    let gtfs = faster_stop_time_reader_injection(
        gtfs,
        Path::new(&format!(
            "{}/{}/stop_times.txt",
            gtfs_unzipped_path, feed_id
        )),
    )?;

    let gtfs: Gtfs = match feed_id {
        "f-gtfs~de~nordrhein~westfalen" => {
            let mut gtfs = gtfs;
            let bogestra_agency_ids: HashSet<&str> = gtfs
                .agencies
                .iter()
                .filter(|agency| agency.name == "BOGESTRA Bus")
                .filter_map(|agency| agency.id.as_deref())
                .collect();
            let only_bogestra_agency =
                gtfs.agencies.len() == 1 && gtfs.agencies[0].name == "BOGESTRA Bus";
            let mut buses = 0usize;
            let mut trams = 0usize;

            for route in gtfs.routes.values_mut() {
                if !is_bogestra_bus_agency(
                    route.agency_id.as_deref(),
                    &bogestra_agency_ids,
                    only_bogestra_agency,
                ) {
                    continue;
                }
                let target = bogestra_route_type(route.short_name.as_deref());
                if target == gtfs_structures::RouteType::Tramway {
                    trams += 1;
                } else {
                    buses += 1;
                }
                route.route_type = target;
            }

            println!(
                "Normalized BOGESTRA Bus route types for {}: {} trams, {} buses",
                feed_id, trams, buses
            );
            gtfs
        }
        "f-dr5-nj~transit~rail~no~realtime" => {
            let route_types = vec![gtfs_structures::RouteType::Tramway];

            let gtfs = include_only_route_types(gtfs, route_types, true);

            println!("Filtered NJ Light Rail");
            gtfs.print_stats();
            gtfs
        }
        "f-dr5-nj~transit~bus" => {
            let route_types = vec![gtfs_structures::RouteType::Bus];

            let gtfs = include_only_route_types(gtfs, route_types, true);

            let mut gtfs = gtfs;

            let route_ids_to_delete = vec!["HBLR", "NLR", "PRIB", "RvLN"];

            gtfs.routes
                .retain(|route_id, _| !route_ids_to_delete.contains(&route_id.as_str()));

            gtfs.trips
                .retain(|trip_id, trip| !route_ids_to_delete.contains(&trip.route_id.as_str()));

            println!("Filtered NJ Light Rail Out");
            gtfs.print_stats();
            gtfs
        }
        "f-vvs~de" => {
            let mut gtfs = gtfs;

            let route_ids_to_delete = vec![
                "de:vvs:10001_:",
                "de:vvs:10002_:",
                "de:vvs:10003_:",
                "de:vvs:10004_:",
                "de:vvs:10005_:",
                "de:vvs:10006_:",
                "de:vvs:10060_:",
            ];

            gtfs.routes
                .retain(|route_id, _| !route_ids_to_delete.contains(&route_id.as_str()));

            gtfs.trips
                .retain(|_trip_id, trip| !route_ids_to_delete.contains(&trip.route_id.as_str()));

            println!("Filtered duplicated S-Bahn out of VVS");
            gtfs.print_stats();
            gtfs
        }
        "f-uc~irvine~anteater~express" => {
            let mut gtfs = gtfs;

            gtfs = zotgtfs::redo_anteater_express_gtfs(gtfs);

            gtfs
        }
        "f-dpz-gotransit" | "f-dpz2-upexpress" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                // remove stop headsigns such as "Kipling GO 08:42 - Union Station GO 09:03"
                for stoptime in trip.stop_times.iter_mut() {
                    stoptime.stop_headsign = None;
                }

                //trip id uses "YYYYMMDD-ROUTE-TRIP" format, "20260424-MI-2722" so extracting the last element is the trip number
                let trip_id_split: Vec<&str> = trip.id.split('-').collect();

                let trip_short_name = trip_id_split[trip_id_split.len() - 1];

                trip.trip_short_name = Some(trip_short_name.to_string());

                //forces recomputation downstream in Maple, so "MI - Union Station GO" will be replaced with "Union Station"
                trip.trip_headsign = None;
            }
            gtfs
        }
        "f-bctransit~fraser~valley~region" => {
            let mut gtfs = gtfs;

            for agency in gtfs.agencies.iter_mut() {
                if agency.name == "BCTransit" {
                    agency.name = String::from("Fraser Valley Region - BC Transit");
                }
            }

            gtfs
        }
        "f-bctransit~east~kootenay~region" => {
            let mut gtfs = gtfs;

            for agency in gtfs.agencies.iter_mut() {
                if agency.name.as_str() == "BCTransit" {
                    agency.name = String::from("East Kootenay Region - BC Transit");
                }
            }

            gtfs
        }
        "f-c28-bctransit~victoriaregionaltransitsystem" => {
            let mut gtfs = gtfs;

            for agency in gtfs.agencies.iter_mut() {
                if agency.name.as_str() == "BCTransit" {
                    agency.name = String::from("Victoria - BC Transit");
                }
            }

            gtfs
        }
        "f-dr4-septa~rail" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                // Trip ID uses "[route][train number]_[yyyymmdd]_[unknown]" format
                // Example: CYN1052_20260105_SID185785
                let trip_id_split: Vec<&str> = trip.id.split('_').collect();

                let first_component = trip_id_split[0];

                if first_component.chars().count() < 4 {
                    continue;
                }

                let trip_short_name: String = first_component.chars().skip(3).collect();

                trip.trip_short_name = Some(trip_short_name.to_string());
            }
            gtfs
        }
        "f-dp3-metra" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                // Trip ID uses "[route ID]_[route mini-ID][train number]_[version numeric]_[version alphabetic]" format
                // Examples:
                // UP-W_UW50_V2_C
                // BNSF_BN1258_V2_C
                // SWS_SW809_V2_C
                // RI_RI413_V8_C
                // ME_ME621_V2_C
                // ME_ME321_V7_C
                // SWS_SW809_V2_C
                // HC_HC915_V1_C
                // MD-W_MW2217_V1_C
                // UP-NW_UNW648_V2_B
                // UP-N_UN327_V2_B

                let mini_and_number = match trip.id.split('_').nth(1) {
                    Some(x) => x,
                    None => continue, // malformed
                };

                let mut best_prefix: Option<&str> = None;

                for &prefix in METRA_MINI_IDS {
                    if mini_and_number.starts_with(prefix) {
                        best_prefix = match best_prefix {
                            None => Some(prefix),
                            Some(prev) if prefix.len() > prev.len() => Some(prefix),
                            Some(prev) => Some(prev),
                        };
                    }
                }

                if let Some(prefix) = best_prefix {
                    if let Some(rest) = mini_and_number.strip_prefix(prefix) {
                        trip.trip_short_name = Some(rest.to_string());
                    }
                }
            }
            gtfs
        }
        "f-northern~indiana~commuter~transportation~district" => {
            let mut gtfs = gtfs;

            if let Some(south_shore) = gtfs.routes.get_mut("so_shore") {
                south_shore.short_name = Some(String::from("SSL Lakeshore"));
                south_shore.long_name = Some(String::from("South Shore Line – Lakeshore Corridor"));
            }

            if let Some(south_shore) = gtfs.routes.get_mut("mo_co") {
                south_shore.short_name = Some(String::from("SSL Monon"));
                south_shore.long_name = Some(String::from("South Shore Line – Monon Corridor"));
            }

            for trip in gtfs.trips.values_mut() {
                trip.trip_short_name = Some(trip.id.clone());
            }

            gtfs
        }
        "f-u09-île~de~france~mobilités" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                //delete trip_headsign that are "RATP"
                if let Some(trip_headsign) = trip.trip_headsign.as_deref() {
                    if trip_headsign == "RATP" {
                        trip.trip_headsign = None;
                    }
                }
            }

            gtfs
        }
        "f-dp1h-champaignurbanamasstransitdistrict" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                // Borrow route.id as a string slice (&str) instead of moving ownership
                let s = route.id.as_str();

                // Step 1: insert a space before each "HOPPER" (skip if one is already there)
                let mut spaced = String::with_capacity(s.len() + 4);
                let mut rest = s;
                while let Some(pos) = rest.find("HOPPER") {
                    spaced.push_str(&rest[..pos]);
                    if !spaced.is_empty() && !spaced.ends_with(' ') {
                        spaced.push(' ');
                    }
                    spaced.push_str("HOPPER");
                    rest = &rest[pos + "HOPPER".len()..];
                }
                spaced.push_str(rest);

                // Step 2: title-case each whitespace-separated word
                route.long_name = Some(
                    spaced
                        .split_whitespace()
                        .map(|word| {
                            let mut chars = word.chars();
                            match chars.next() {
                                Some(first) => {
                                    format!(
                                        "{}{}",
                                        first.to_uppercase().collect::<String>(),
                                        chars.as_str().to_lowercase()
                                    )
                                }
                                None => String::new(),
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(" "),
                );

                // Step 3: Add important keywords to route short name safely
                if s.contains("HOPPER") || s.contains("LIMITED") {
                    if let Some(mut short_name) = route.short_name.clone() {
                        if s.contains("HOPPER") {
                            short_name.push_str(" Hopper");
                        }
                        if s.contains("LIMITED") {
                            short_name.push_str(" Limited");
                        }
                        route.short_name = Some(short_name);
                    }
                }
            }

            for trip in gtfs.trips.values_mut() {
                if trip.trip_short_name.as_deref() == Some("Hopper") {
                    trip.trip_short_name = None;
                }
            }
            gtfs
        }
        "f-c3nf-calgarytransit" => {
            //colour correct red line route short name 201

            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                if let Some(short_name) = route.short_name.as_deref() {
                    if short_name == "201" {
                        route.color = Some(Rgb {
                            r: 238,
                            g: 27,
                            b: 44,
                        });
                    }
                    if short_name == "MP" {
                        route.color = Some(Rgb {
                            r: 140,
                            g: 72,
                            b: 153,
                        });
                    }
                    if short_name == "MO" {
                        route.color = Some(Rgb {
                            r: 245,
                            g: 137,
                            b: 36,
                        });
                    }
                    if short_name == "MT" {
                        route.color = Some(Rgb {
                            r: 0,
                            g: 156,
                            b: 167,
                        });
                    }
                    if short_name == "MY" {
                        route.color = Some(Rgb {
                            r: 254,
                            g: 198,
                            b: 14,
                        });
                        route.text_color = Some(Rgb { r: 0, g: 0, b: 0 });
                    }
                }
            }

            gtfs
        }
        "f-sf~bay~area~rg" => {
            let mut gtfs = gtfs;

            for trip in gtfs.trips.values_mut() {
                if trip.route_id == "CE:ACE" || trip.route_id == "AM:CC" {
                    // remove stop headsigns
                    for stoptime in trip.stop_times.iter_mut() {
                        stoptime.stop_headsign = None;
                    }

                    // Trip ID uses "[operator]:[train number]" format
                    // Example: AM:521, CE:ACE01
                    let trip_id_split: Vec<&str> = trip.id.split(':').collect();

                    let trip_short_name = trip_id_split[trip_id_split.len() - 1];

                    trip.trip_short_name = Some(trip_short_name.to_string());

                    // forces headsign recomputation downstream in Maple
                    trip.trip_headsign = None;
                }
            }

            for route in gtfs.routes.values_mut() {
                if route.id.starts_with("CM:") {
                    //fix route type for commute.org, incorrectly marked as route type 2 (Metro)
                    route.route_type = gtfs_structures::RouteType::Bus;
                }
            }

            gtfs
        }
        "f-dq-mtamaryland~marc" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                if let Some(long_name) = route.long_name.as_deref() {
                    match long_name {
                        "PENN - WASHINGTON" => {
                            route.short_name = Some("Penn".to_string());
                            route.long_name = Some("MARC Penn Line".to_string());
                            route.color = Some(Rgb {
                                r: 0xC6,
                                g: 0x21,
                                b: 0x41,
                            });
                        }
                        "CAMDEN - WASHINGTON" => {
                            route.short_name = Some("Camden".to_string());
                            route.long_name = Some("MARC Camden Line".to_string());
                            route.color = Some(Rgb {
                                r: 0xEF,
                                g: 0x5B,
                                b: 0x2A,
                            });
                        }
                        "BRUNSWICK - WASHINGTON" => {
                            route.short_name = Some("Brunswick".to_string());
                            route.long_name = Some("MARC Brunswick Line".to_string());
                            route.color = Some(Rgb {
                                r: 0xEF,
                                g: 0xAC,
                                b: 0x1F,
                            });
                        }
                        _ => {}
                    }
                }
            }

            gtfs
        }
        "f-ontario~northland~ca" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                let mut is_rail = false;
                if let Some(long_name) = route.long_name.as_deref() {
                    match long_name {
                        "Northlander Northbound" => {
                            route.short_name = Some("Northlander".to_string());
                            route.route_type = gtfs_structures::RouteType::Rail;
                            is_rail = true;
                        }
                        "Northlander Southbound" => {
                            route.short_name = Some("Northlander".to_string());
                            route.route_type = gtfs_structures::RouteType::Rail;
                            is_rail = true;
                        }
                        "Moosonee - Cochrane" => {
                            route.short_name = Some("Polar Bear Express".to_string());
                            route.route_type = gtfs_structures::RouteType::Rail;
                            is_rail = true;
                        }
                        "Cochrane - Moosonee" => {
                            route.short_name = Some("Polar Bear Express".to_string());
                            route.route_type = gtfs_structures::RouteType::Rail;
                            is_rail = true;
                        }
                        _ => {}
                    }
                }

                if !is_rail {
                    route.short_name = Some(format!("ONTC {}", route.id));
                    route.route_type = gtfs_structures::RouteType::Coach;
                }
            }

            for trip in gtfs.trips.values_mut() {
                // Trip ID uses "[timetable]:[trip number]:[internal data]" format
                // Example: 604:1634:31542
                let trip_id_split: Vec<&str> = trip.id.split(':').collect();

                let trip_short_name = trip_id_split[1];
                let trip_short_name = if trip_short_name.len() == 6 {
                    format!("{}-{}", &trip_short_name[..3], &trip_short_name[3..])
                } else {
                    trip_short_name.to_string()
                };

                trip.trip_short_name = Some(trip_short_name);
            }

            gtfs
        }
        "f-hongkong~justusewheels" => {
            let route_types = vec![gtfs_structures::RouteType::Subway];

            let gtfs = include_only_route_types(gtfs, route_types, true);

            let mut gtfs = gtfs;

            gtfs
        }
        "f-amtrak~gold~runner" => {
            let mut gtfs = gtfs;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                let last_st = trip.stop_times.last();

                if let Some(last_st) = last_st {
                    trip.trip_headsign = Some(last_st.stop.name.as_ref().unwrap().clone());
                }

                for stoptime in trip.stop_times.iter_mut() {
                    stoptime.stop_headsign = None;
                }
            }

            gtfs
        }
        "f-viarail~traindecharlevoix" => {
            let mut gtfs = gtfs;

            gtfs.routes.retain(|route_id, route| route_id != "119-120");

            gtfs.trips
                .retain(|trip_id, trip| trip.route_id != "119-120");

            gtfs
        }
        "f-sncf~fr" => {
            let mut gtfs = gtfs;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                if trip.trip_short_name.is_none() && trip.trip_headsign.is_some() {
                    trip.trip_short_name = trip.trip_headsign.clone();
                    trip.trip_headsign = None;
                }
            }

            gtfs
        }
        "f-r6-nswtrainlink~sydneytrains~buswayswesternsydney~interlinebus" => {
            //there's 8184 school buses in the feed. I'm removing them lmfao.
            let mut gtfs = gtfs;

            let route_ids_to_keep = gtfs
                .routes
                .iter()
                .filter_map(|(route_id, route)| match route.desc {
                    Some(ref desc) => {
                        if desc.as_str().contains("School") {
                            None
                        } else {
                            Some(route_id)
                        }
                    }
                    _ => Some(route_id),
                })
                .cloned()
                .collect::<BTreeSet<_>>();

            let trips_to_keep = gtfs
                .trips
                .iter()
                .filter_map(|(trip_id, trip)| {
                    route_ids_to_keep
                        .contains(&trip.route_id)
                        .then_some(trip_id)
                })
                .cloned()
                .collect::<BTreeSet<_>>();

            gtfs.trips
                .retain(|trip_id, _| trips_to_keep.contains(trip_id));

            gtfs.routes
                .retain(|route_id, _| route_ids_to_keep.contains(route_id));

            println!("Filtered NSW, removed school buses");
            gtfs.print_stats();
            gtfs
        }
        "f-r7h-translink" => {
            let mut gtfs = gtfs;

            let mut cut_route_ids: HashSet<String> = HashSet::new();

            let mut gtfs_routes_new: HashMap<String, gtfs_structures::Route> = HashMap::new();

            for (route_id, route) in gtfs.routes.iter() {
                if route_id.contains("-") {
                    cut_route_ids.insert(route_id.to_string());

                    let new_route_id = route_id.split('-').collect::<Vec<&str>>()[0].to_string();

                    let mut route = route.clone();

                    route.id = new_route_id.clone();
                    gtfs_routes_new.insert(new_route_id, route);
                } else {
                    gtfs_routes_new.insert(route_id.to_string(), route.clone());
                }
            }

            gtfs.routes = gtfs_routes_new;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                if cut_route_ids.contains(&trip.route_id) {
                    let new_route_id =
                        trip.route_id.split('-').collect::<Vec<&str>>()[0].to_string();
                    trip.route_id = new_route_id;
                }
            }

            gtfs
        }
        "f-los~angeles~international~airport~shuttle" => {
            let mut gtfs = gtfs;

            gtfs.routes.iter_mut().for_each(|(route_id, route)| {
                route.long_name = route.long_name.as_ref().map(|x| {
                    x.replace("Metro Connector GL", "Metro Connector C")
                        .to_string()
                });
            });

            gtfs
        }
        //"f-gtfs~de" => crate::gtfs_handlers::gtfs_de_cleanup::gtfs_de_cleanup(gtfs),
        "f-u0-switzerland" => crate::gtfs_handlers::gtfs_de_cleanup::gtfs_ch_cleanup(gtfs),
        /*
            "f-nvbw" => crate::gtfs_handlers::remove_agencies::remove_agencies(
            gtfs,
            &Vec::from([
                String::from("DB AG"),
                String::from("FlixTrain-de"),
                String::from("SNCF"),
                String::from("Schweizerische Bundesbahnen SBB"),
                String::from("Schweiz. Schifffahrtsgesellschaft Untersee und Rhein AG"),
                String::from("FlixBus-de"),
                String::from("NVBW"),
                String::from("OEBB Personenverkehr AG Kundenservice"),
                String::from("DB Regio AG Bayern"),
                String::from("DB Fernverkehr AG"),
                String::from("SNCF Voyages Deutschland"),
                String::from("MVV-Regionalbus"),
                String::from("U-Bahn München"),
                String::from("Straßenbahn München"),
                String::from("Regionalverkehr Oberbayer (überregional)"),
                String::from("Bus München"),
                String::from("NachtTram München"),
                String::from("NachtBus München"),
                String::from("Nahreisezug"),
            ]),
        ),
        */
        "f-ahverkehrsverbund~schleswig~holstein~nah" => {
            crate::gtfs_handlers::remove_agencies::remove_agencies(
                gtfs,
                &Vec::from([String::from("DB Fernverkehr (Codesharing)")]),
            )
        }
        "f-u4-ruter~flybussen~stfoldkollektivtrafikk~hedmarktrafikk~oppla" => {
            crate::gtfs_handlers::remove_agencies::remove_agencies(
                gtfs,
                &Vec::from([String::from("Avinor")]),
            )
        }
        "f-sp9x-normandie" => crate::gtfs_handlers::remove_agencies::remove_agencies(
            gtfs,
            &Vec::from([String::from("Nomad Train (SNCF, Région Normandie)")]),
        ),
        "f-gbwc-mobibreizh" => crate::gtfs_handlers::remove_agencies::remove_agencies(
            gtfs,
            &Vec::from([String::from("TER BreizhGo")]),
        ),
        "f-Ostösterreich~Österreich" => crate::gtfs_handlers::remove_agencies::remove_agencies(
            gtfs,
            &Vec::from([String::from("Wiener Linien GmbH & Co KG")]),
        ),
        "f-lax~flyaway" => {
            let mut gtfs = gtfs;

            for (trip_id, trip) in gtfs.trips.iter_mut() {
                for stop_time in trip.stop_times.iter_mut() {
                    stop_time.stop_headsign = None;
                }
            }

            gtfs
        }
        "f-dr5r-mtasubway" => {
            //https://www.mta.info/document/134521
            //Align the GTFS schedule schedule ids for the New York City Subway to the realtime ids by dropping the first underscore
            let mut gtfs = gtfs;

            let mut new_trips = HashMap::new();

            for (trip_id, trip) in gtfs.trips {
                let new_trip_id_split = trip_id.split_once('_');

                let matched_new_trip_id = match new_trip_id_split {
                    None => trip_id,
                    Some(new_trip_id_split) => new_trip_id_split.1.to_string(),
                };

                let mut trip = trip;

                trip.id = matched_new_trip_id.clone();

                new_trips.insert(matched_new_trip_id, trip);
            }

            gtfs.trips = new_trips;

            gtfs
        }
        // Auckland Transport
        "f-rck-gowest~sealinkgroup~atairporter~atmetro~thepartybuscompany" => {
            let mut gtfs = gtfs;

            // Get rid of pre-City Rail Link routes
            // Get rid of Te Huia
            let route_ids_to_delete =
                vec!["HUIA-404", "EAST-201", "WEST-201", "STH-201", "ONE-201"];

            gtfs.routes
                .retain(|route_id, _| !route_ids_to_delete.contains(&route_id.as_str()));

            gtfs.trips
                .retain(|trip_id, trip| !route_ids_to_delete.contains(&trip.route_id.as_str()));

            // Make last stop headsign be "[Last stop]"
            // Some trips have completely wrong last stop headsigns
            for trip in gtfs.trips.values_mut() {
                if let Some(last_stop) = trip.stop_times.last_mut() {
                    last_stop.stop_headsign = Some("[Last stop]".to_string());
                }
            }

            println!("Filtered Auckland");
            gtfs.print_stats();
            gtfs
        }
        "f-busit~nz" => {
            let mut gtfs = gtfs;

            for route in gtfs.routes.values_mut() {
                if let Some(long_name) = route.long_name.as_deref() {
                    match long_name {
                        "Te Huia" => {
                            route.short_name = Some("Te Huia".to_string());
                            route.long_name = Some("Te Huia".to_string());

                            // Yellow, the accent color of their marketing
                            // graphics and their physical trains
                            // #F5BA0C
                            route.color = Some(Rgb {
                                r: 0xF5,
                                g: 0xBA,
                                b: 0x0C,
                            });
                        }
                        _ => {}
                    }
                }
            }

            gtfs
        }
        _ => gtfs,
    };

    let mut gtfs = gtfs;
    let coach_policy = crate::gtfs_handlers::coach_route_overrides::CoachRouteOverrides::load()?;
    let coach_routes = coach_policy.apply(feed_id, chateau_id, &mut gtfs);
    if coach_routes != 0 {
        println!("Coach GTFS normalization: {coach_routes} routes -> 200 for {feed_id}");
    }

    if feed_id == "f-genentech" {
        let allowed_routes = [
            "1glenparki",
            "1glenparko",
            "2SSFI",
            "2SSFO",
            "3oysterpointferryo",
            "3OysterPointFerryi",
        ];

        gtfs.routes
            .retain(|route_id, _| allowed_routes.contains(&route_id.as_str()));

        gtfs.trips
            .retain(|_, trip| allowed_routes.contains(&trip.route_id.as_str()));
    }

    if feed_id == "f-u0-sncf~tgv" || feed_id == "f-u0-sncf~ter" || feed_id == "f-u0-sncf~intercites"
    {
        gtfs.trips = gtfs
            .trips
            .into_iter()
            .map(|(trip_id, trip)| {
                let mut trip = trip;
                if trip.trip_short_name == None {
                    trip.trip_short_name = trip.trip_headsign.clone();
                    trip.trip_headsign = None;
                }
                (trip_id, trip)
            })
            .collect();
    }

    if feed_id == "f-uc~irvine~anteater~express" {
        gtfs.routes
            .retain(|route_id, route| route.long_name.as_deref() != Some("Emergency Management"));
    }

    if feed_id == "f-9q5-metro~losangeles~rail" {
        for (route_id, route) in gtfs.routes.iter_mut() {
            if (route.long_name.as_deref() == Some("Metro C Line")) {
                //      route.long_name = Some("Metro Chin Line".to_string())
            }

            if (route.long_name.as_deref() == Some("Metro K Line")) {
                //       route.long_name = Some("Metro Kyler Line".to_string())
            }
        }
    }

    if feed_id == "f-9mu-orangecountytransportationauthority" {
        gtfs.agencies = gtfs
            .agencies
            .into_iter()
            .map(|agency| {
                let mut agency = agency;
                //      agency.name = "Metro OC Bus, a subdivision of LA Metro".to_string();
                agency
            })
            .collect();

        gtfs.routes.remove("400");
        gtfs.routes.remove("401");
        gtfs.routes.remove("403");

        let mut trips_to_remove: Vec<String> = vec![];

        for (trip_id, trip) in gtfs.trips.iter() {
            if trip.route_id.as_str() == "401"
                || trip.route_id.as_str() == "400"
                || trip.route_id.as_str() == "403"
            {
                trips_to_remove.push(trip_id.clone());
            }
        }

        for trip_to_remove in trips_to_remove {
            gtfs.trips.remove(&trip_to_remove);
        }

        for (trip_id, trip) in gtfs.trips.iter_mut() {
            use titlecase::{Titlecase, titlecase};

            if let Some(headsign) = &mut trip.trip_headsign {
                *headsign = headsign.titlecase();
            }
        }
    }

    if feed_id == "f-9q5-metro~losangeles" {
        for (route_id, route) in gtfs.routes.iter_mut() {
            if route.long_name.as_deref() == Some("Metro G Line (Orange) 901") {
                route.long_name = Some("G 901".to_string())
            }

            if route.long_name.as_deref() == Some("Metro J Line (Silver) 910/950") {
                route.long_name = Some("J 910/950".to_string())
            }
        }

        gtfs.routes = gtfs
            .routes
            .into_iter()
            //remove anything from the route id that is the hyphen - or after
            .map(|(route_id, mut route)| {
                if let Some(hyphen_index) = route_id.find("-") {
                    route.id = route_id[0..hyphen_index].to_string();
                }
                (route.id.clone(), route)
            })
            .collect();

        //apply the same to the route id in the trip

        gtfs.trips = gtfs
            .trips
            .into_iter()
            //remove anything from the route id that is the hyphen - or after
            .map(|(trip_id, mut trip)| {
                if let Some(hyphen_index) = trip.route_id.find("-") {
                    trip.route_id = trip.route_id[0..hyphen_index].to_string();
                }
                (trip_id, trip)
            })
            .collect();
    }

    if feed_id == "f-9q5-metro~losangeles~rail" {
        for (trip_id, trip) in gtfs.trips.iter_mut() {
            for stop_t in trip.stop_times.iter_mut() {
                if let Some(headsign) = &mut stop_t.stop_headsign {
                    if headsign.contains("-") {
                        let split = headsign.split("-").collect::<Vec<&str>>();

                        *headsign = split[1].to_string();
                    }
                }
            }
        }
    }

    let today = catenary_time::utc_now().naive_utc().date();

    let number_of_days = match feed_id {
        "f-gtfs~de" => 7,
        _ => 20,
    };

    let mut gtfs = minimum_day_filter(gtfs, today - chrono::Duration::days(number_of_days));

    println!(
        "Finished reading GTFS for {}, took {:?}",
        feed_id, gtfs.read_duration
    );

    // Read Translations.txt, don't fail if it doesn't exist
    let translation_path = format!("{}/{}/translations.txt", gtfs_unzipped_path, feed_id);
    let translation_data = std::fs::read_to_string(translation_path);

    let gtfs_translations: Option<TranslationResult> = match translation_data {
        Ok(data) => match translation_csv_text_to_translations(data.as_str()) {
            Ok(translations) => Some(translations),
            Err(_) => None,
        },
        Err(_) => None,
    };

    let default_lang = match gtfs.feed_info.len() {
        0 => match gtfs.agencies.len() {
            0 => Some(String::from("en")),
            _ => gtfs.agencies[0].lang.clone(),
        },
        _ => gtfs.feed_info[0].default_lang.clone(),
    };

    let mut gtfs_summary = GtfsSummary {
        feed_start_date: None,
        feed_end_date: None,
        languages_avaliable: HashSet::new(),
        default_lang: default_lang.clone(),
        general_timezone: match gtfs.agencies.len() {
            0 => String::from("Etc/UTC"),
            _ => gtfs.agencies[0].timezone.clone(),
        },
        bbox: None,
    };

    let start_optimization_timer = Instant::now();
    maple_syrup::service_optimisation::optimise_services(&mut gtfs);
    println!(
        "Optimized services for {} in {:?}",
        feed_id,
        start_optimization_timer.elapsed()
    );

    let start_reduction_timer = Instant::now();
    let reduction = maple_syrup::reduce(&gtfs, feed_id)?;
    println!(
        "Reduced schedule for {} in {:?}",
        feed_id,
        start_reduction_timer.elapsed()
    );
    println!(
        "{} itineraries, {} trips, {:.2} ratio",
        reduction.itineraries.len(),
        reduction.trips_to_itineraries.len(),
        reduction.trips_to_itineraries.len() as f64 / reduction.itineraries.len() as f64
    );

    let mut route_to_direction_patterns: HashMap<String, Vec<&maple_syrup::DirectionPattern>> =
        HashMap::new();
    for (_, direction_pattern) in &reduction.direction_patterns {
        route_to_direction_patterns
            .entry(direction_pattern.route_id.to_string())
            .or_default()
            .push(direction_pattern);
    }

    let feed_info: Option<FeedInfo> = match !gtfs.feed_info.is_empty() {
        true => Some(gtfs.feed_info[0].clone()),
        false => None,
    };

    if let Some(feed_info) = &feed_info {
        gtfs_summary.feed_start_date = feed_info.start_date;
        gtfs_summary.feed_end_date = feed_info.end_date;

        if let Some(default_lang) = &feed_info.default_lang {
            gtfs_summary.default_lang = Some(default_lang.clone());
            gtfs_summary
                .languages_avaliable
                .insert(default_lang.clone());
        }
    }

    //copy the avaliable languages from the translations.txt file over
    if let Some(gtfs_translations) = &gtfs_translations {
        for avaliable_language in &gtfs_translations.avaliable_languages {
            gtfs_summary
                .languages_avaliable
                .insert(avaliable_language.as_str().to_string());
        }
    }

    println!(
        "Making stop to route type and route id hashmaps for {}",
        feed_id
    );
    let timer_stop_id_table = Instant::now();
    let (stop_ids_to_route_types, stop_ids_to_route_ids) =
        make_hashmap_stops_to_route_types_and_ids(&gtfs);
    let agency_spatial_metadata =
        country_index.spatial_metadata_for_gtfs(&gtfs, &stop_ids_to_route_ids);

    let original_gtfs_nyc_file: Option<Gtfs> = match feed_id {
        "f-dr5r-mtasubway" => {
            Gtfs::from_url("https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip").ok()
        }
        _ => None,
    };

    let stop_ids_to_route_ids = match &original_gtfs_nyc_file {
        Some(gtfs) => {
            let (stop_ids_to_route_types, stop_ids_to_route_ids) =
                make_hashmap_stops_to_route_types_and_ids(&gtfs);

            stop_ids_to_route_ids
        }
        None => stop_ids_to_route_ids,
    };

    let stop_id_to_children_ids = make_hashmaps_of_children_stop_info(&gtfs);

    println!(
        "Finished making stop to route type and route id hashmaps in {:?} for {}",
        timer_stop_id_table.elapsed(),
        feed_id
    );

    //identify colours of shapes based on trip id's route id
    // also make reverse lookup for route ids to shape ids
    let ShapeToColourResponse {
        shape_to_color_lookup,
        shape_to_text_color_lookup,
        shape_id_to_route_ids_lookup,
        route_ids_to_shape_ids,
    } = shape_to_colour(feed_id, &gtfs);

    // Free memory from trips as they are no longer needed
    // The data has been extracted into reduction and shape_to_colour results
    println!("Dropping trips for {} to save memory...", feed_id);
    gtfs.trips.clear();
    gtfs.trips.shrink_to_fit();

    // Force jemalloc garbage collection
    #[cfg(not(target_env = "msvc"))]
    {
        epoch::advance().unwrap();
    }

    let conn_pool = arc_conn_pool.as_ref();
    // Reserve before the first schedule write; ingested_static is only created on success.
    let source_id = {
        let mut conn = conn_pool.get().await?;
        catenary::source_writers::reserve(&mut conn, feed_id, attempt_id).await?
    };

    // insert agencies
    {
        let mut agency_ids_already_done = HashSet::<String>::new();
        let mut agency_rows = Vec::<catenary::models::Agency>::new();
        let mut unified_agency_names = HashMap::<String, String>::new();

        for agency in &gtfs.agencies {
            let agency_id = agency.id.clone().unwrap_or_default();

            if agency_ids_already_done.insert(agency_id.clone()) {
                let spatial_metadata = agency_spatial_metadata
                    .get(&agency_id)
                    .cloned()
                    .unwrap_or_default();
                let unified_agency_id = unified_agency_id_for(&agency.name, &agency.url);

                unified_agency_names
                    .entry(unified_agency_id.clone())
                    .or_insert_with(|| agency.name.clone());

                let agency_row = catenary::models::Agency {
                    static_onestop_id: feed_id.to_string(),
                    agency_id: agency_id.clone(),
                    attempt_id: attempt_id.to_string(),
                    agency_name: agency.name.clone(),
                    agency_name_translations: None,
                    agency_url_translations: None,
                    agency_url: agency.url.clone(),
                    agency_fare_url: agency.fare_url.clone(),
                    agency_fare_url_translations: None,
                    chateau: chateau_id.to_string(),
                    unified_agency_id: Some(unified_agency_id),
                    level_0s: Some(spatial_metadata.level_0s),
                    level_1s: Some(spatial_metadata.level_1s),
                    bbox: spatial_metadata.bbox,
                    has_rail: false,
                    has_tram: false,
                    has_metro: false,
                    has_ferry: false,
                    has_bus: false,
                    agency_lang: agency.lang.clone(),
                    agency_phone: agency.phone.clone(),
                    agency_timezone: agency.timezone.clone(),
                };

                agency_rows.push(agency_row);
            } else {
                eprintln!("Warning! Duplicate agency id found: \n{:?}", agency);
            }
        }

        let mut unified_agency_rows = unified_agency_names
            .into_iter()
            .map(|(id, name)| unified_agency_row(id, name, vec![chateau_id.to_string()]))
            .collect::<Vec<_>>();
        unified_agency_rows.sort_by(|left, right| left.id.cmp(&right.id));

        let mut conn = conn_pool.get().await?;

        conn.build_transaction()
            .run::<(), diesel::result::Error, _>(|conn| {
                Box::pin(async move {

                    // Insert or refresh the referenced parent rows before writing agencies, so
                    // agencies.unified_agency_id never points at a missing unified agency.
                    upsert_unified_agencies(conn, &unified_agency_rows).await?;

                    for agency_chunk in agency_rows.chunks(1_000) {
                        catenary::source_writers::insert_agencies(conn, source_id, agency_chunk).await?;
                    }

                    Ok(())
                })
            })
            .await?;

        println!("Agency insertion done for {}", feed_id);
    }

    println!("reading shapes for feed {}", feed_id);

    let shapes_txt_path = format!("{}/{}/shapes.txt", gtfs_unzipped_path, feed_id);

    let gtfs_shapes_minimised = match std::path::Path::new(&shapes_txt_path).exists() {
        true => {
            let reader = MmapShapeReader::new(Path::new(&shapes_txt_path).to_path_buf());
            reader.ok()
        }
        false => None,
    };

    println!("Inserting shapes for {}", feed_id);

    let raw_shape_started = std::time::Instant::now();
    //shove raw geometry into postgresql

    shapes_into_postgres(
        &gtfs,
        &shape_to_color_lookup,
        &shape_to_text_color_lookup,
        feed_id,
        Arc::clone(&arc_conn_pool),
        chateau_id,
        attempt_id,
        &shape_id_to_route_ids_lookup,
        &gtfs_shapes_minimised,
    )
    .await?;

    println!(
        "Raw shapes inserted for {feed_id} in {:.2}s; starting rail consolidation",
        raw_shape_started.elapsed().as_secs_f64()
    );
    let rail_started = std::time::Instant::now();
    crate::gtfs_ingestion_sequence::rail_map_corridors_into_postgres::write_rail_map_corridors(
        &gtfs,
        &route_to_direction_patterns,
        gtfs_shapes_minimised.as_ref(),
        Arc::clone(&arc_conn_pool),
        feed_id,
        attempt_id,
        chateau_id,
    )
    .await?;

    println!(
        "Shapes inserted for {feed_id}; rail consolidation took {:.2}s",
        rail_started.elapsed().as_secs_f64()
    );

    //insert calendar

    println!("Inserting calendar for {}", feed_id);

    // check_is_active check not needed for pool based functions unless explicitly desired, relying on internal pool behavior
    // but we can ensure our held connection is good if we used it, but here we call a function using pool.

    calendar_into_postgres(
        &gtfs,
        feed_id,
        Arc::clone(&arc_conn_pool),
        chateau_id,
        attempt_id,
    )
    .await?;

    println!("Calendar inserted for {}", feed_id);
    println!("Inserting stops for {}", feed_id);

    //insert stops
    // check_postgres_alive(&conn_pool).await?; // relying on pool
    stops_into_postgres_and_elastic(
        &gtfs,
        feed_id,
        Arc::clone(&arc_conn_pool),
        chateau_id,
        attempt_id,
        &stop_ids_to_route_types,
        &stop_ids_to_route_ids,
        &stop_id_to_children_ids,
        gtfs_translations.as_ref(),
        &default_lang,
        elasticclient,
    )
    .await?;

    println!("Stops inserted for {}", feed_id);

    // Preserve GTFS stop-, route-, and trip-scoped interchange declarations
    // before compiling the regional timetable.
    transfers_into_postgres(
        std::path::Path::new(&path),
        feed_id,
        attempt_id,
        Arc::clone(&arc_conn_pool),
    )
    .await?;

    // insert trip and itineraries

    println!("Inserting directions for {}", feed_id);

    for group in &reduction
        .direction_patterns
        .iter()
        .sorted_unstable_by_key(|(id, _)| **id)
        .chunks(5000)
    {
        let mut d_final: Vec<DirectionPatternMeta> = vec![];

        let mut d_rows: Vec<Vec<DirectionPatternRow>> = vec![];

        for (direction_pattern_id, direction_pattern) in group {
            let gtfs_shape_id = match &direction_pattern.gtfs_shape_id {
                Some(gtfs_shape_id) => gtfs_shape_id.clone(),
                None => encode_pattern_id(*direction_pattern_id),
            };

            let first_itin_id = reduction
                .direction_pattern_id_to_itineraries
                .get(direction_pattern_id)
                .unwrap()
                .iter()
                .min()
                .expect("Expected Itin for direction id");

            let itin_pattern = reduction
                .itineraries
                .get(first_itin_id)
                .expect("Did not find itin pattern, crashing....");

            if direction_pattern.gtfs_shape_id.is_none() {
                //: postgis_diesel::types::LineString<postgis_diesel::types::Point>

                let stop_points = direction_pattern
                    .stop_sequence
                    .iter()
                    .filter_map(|stop_id| gtfs.stops.get(stop_id.as_str()))
                    .filter(|stop| {
                        stop.latitude.is_some() && stop.longitude.is_some()
                            &&
                            //not within 1 degree of null is_null_island
                            !(
                                stop.latitude.unwrap() > -1.0
                                    && stop.latitude.unwrap() < 1.0
                                    && stop.longitude.unwrap() > -1.0
                                    && stop.longitude.unwrap() < 1.0
                            )
                    })
                    .filter_map(|stop| match (stop.latitude, stop.longitude) {
                        (Some(latitude), Some(longitude)) => Some(postgis_diesel::types::Point {
                            y: latitude,
                            x: longitude,
                            srid: Some(4326),
                        }),
                        _ => None,
                    })
                    .collect::<Vec<postgis_diesel::types::Point>>();

                if stop_points.len() > 2 {
                    let linestring: postgis_diesel::types::LineString<
                        postgis_diesel::types::Point,
                    > = postgis_diesel::types::LineString {
                        points: stop_points,
                        srid: Some(4326),
                    };

                    //insert into shapes and shapes_not_bus

                    let route = gtfs.routes.get(direction_pattern.route_id.as_str());

                    if let Some(route) = route {
                        let _ = insert_stop_to_stop_geometry(
                            feed_id,
                            attempt_id,
                            chateau_id,
                            route,
                            &gtfs,
                            &gtfs_shape_id,
                            &linestring,
                            Arc::clone(&arc_conn_pool),
                        )
                        .await;
                    }
                }
            }

            let direction_pattern_meta = DirectionPatternMeta {
                chateau: chateau_id.to_string(),
                direction_pattern_id: encode_pattern_id(*direction_pattern_id),
                headsign_or_destination: match chateau_id {
                    "santacruzmetro" => match &direction_pattern.stop_headsigns_unique_list {
                        Some(list) => list.join(","),
                        _ => itin_pattern
                            .stop_sequences
                            .last()
                            .and_then(|x| x.stop_headsign.clone())
                            .unwrap_or_else(|| "".to_string()),
                    },
                    "montebellobuslines" => gtfs
                        .stops
                        .get(itin_pattern.stop_sequences.last().unwrap().stop_id.as_str())
                        .as_deref()
                        .unwrap()
                        .name
                        .clone()
                        .unwrap_or_default(),
                    _ => direction_pattern
                        .headsign_or_destination
                        .clone()
                        .unwrap_or_else(|| "".to_string()),
                },
                gtfs_shape_id: Some(gtfs_shape_id.clone()),
                fake_shape: direction_pattern.gtfs_shape_id.is_none(),
                onestop_feed_id: feed_id.to_string(),
                attempt_id: attempt_id.to_string(),
                route_id: Some(itin_pattern.route_id.clone()),
                route_type: Some(itin_pattern.route_type),
                direction_id: itin_pattern.direction_id,
                direction_pattern_id_parents: Some(encode_pattern_id(
                    direction_pattern.direction_pattern_id_with_parents,
                )),
                stop_headsigns_unique_list: itin_pattern.stop_headsigns_unique_list.as_ref().map(
                    |x| {
                        x.into_iter()
                            .map(|x| Some(x.to_string()))
                            .collect::<Vec<Option<String>>>()
                    },
                ),
                row_count: itin_pattern.stop_sequences.len() as i32,
            };

            d_final.push(direction_pattern_meta);

            //insert stop list into DirectionPatternRow

            let direction_pattern_rows: Vec<DirectionPatternRow> = itin_pattern
                .stop_sequences
                .iter()
                .enumerate()
                .map(|(stop_idx, stop_time)| DirectionPatternRow {
                    attempt_id: attempt_id.to_string(),
                    chateau: chateau_id.to_string(),
                    direction_pattern_id: encode_pattern_id(*direction_pattern_id),
                    stop_id: stop_time.stop_id.clone(),
                    stop_sequence: stop_idx as u32,
                    onestop_feed_id: feed_id.to_string(),
                    arrival_time_since_start: stop_time.arrival_time_since_start,
                    departure_time_since_start: stop_time.departure_time_since_start,
                    interpolated_time_since_start: stop_time.interpolated_time_since_start,
                    stop_headsign_idx: match &stop_time.stop_headsign {
                        Some(this_stop_headsign) => direction_pattern
                            .stop_headsigns_unique_list
                            .as_ref()
                            .map(|direction_headsigns| {
                                direction_headsigns
                                    .iter()
                                    .position(|x| x == this_stop_headsign)
                                    .map(|x| x as i16)
                            })
                            .flatten(),
                        None => None,
                    },
                })
                .collect();

            for dir_chunk in direction_pattern_rows.chunks(1000) {
                d_rows.push(dir_chunk.to_vec());
            }
        }
        let mut conn = conn_pool.get().await?;

        conn.build_transaction()
            .run::<(), diesel::result::Error, _>(|conn| {
                Box::pin(async move {
                    for dir_chunk in d_final.chunks(100) {
                        catenary::source_writers::insert_direction_pattern_meta(conn, source_id, dir_chunk).await?;
                    }
                    for dir_chunk in d_rows {
                        catenary::source_writers::insert_direction_pattern(conn, source_id, &dir_chunk).await?;
                    }
                    Ok(())
                })
            })
            .await?;
    }

    println!("Directions inserted for {}", feed_id);
    println!("Inserting itineraries for {}", feed_id);
    for group in &reduction
        .itineraries
        .iter()
        .sorted_unstable_by_key(|(id, _)| **id)
        .chunks(5000)
    {
        let mut t_final: Vec<catenary::models::ItineraryPatternMeta> = vec![];
        let mut t_rows: Vec<Vec<catenary::models::ItineraryPatternRow>> = vec![];

        for (itinerary_id, itinerary) in group {
            let itinerary_pg_meta = ItineraryPatternMeta {
                onestop_feed_id: feed_id.to_string(),
                chateau: chateau_id.to_string(),
                attempt_id: attempt_id.to_string(),
                timezone: itinerary.timezone.clone(),
                trip_headsign: match chateau_id {
                    "santacruzmetro" => match &itinerary.stop_headsigns_unique_list {
                        None => itinerary
                            .stop_sequences
                            .last()
                            .and_then(|x| x.stop_headsign.clone()),
                        Some(list) => Some(list.join(",")),
                    },
                    "montebellobuslines" => gtfs
                        .stops
                        .get(itinerary.stop_sequences.last().unwrap().stop_id.as_str())
                        .as_deref()
                        .unwrap()
                        .name
                        .clone(),
                    _ => itinerary
                        .trip_headsign
                        .clone()
                        .map(|x| x.replace(" - Funded in part by/SB County Measure A", "")),
                },
                trip_headsign_translations: None,
                itinerary_pattern_id: encode_pattern_id(*itinerary_id),
                trip_ids: reduction
                    .itineraries_to_trips
                    .get(itinerary_id)
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|trip_under_itin| Some(trip_under_itin.trip_id.to_string()))
                    .collect::<Vec<Option<String>>>(),
                shape_id: itinerary.shape_id.clone(),
                route_id: itinerary.route_id.clone(),
                direction_pattern_id: Some(encode_pattern_id(itinerary.direction_pattern_id)),
                row_count: itinerary.stop_sequences.len() as i32,
            };

            // Metadata is authoritative for both formats. V2 does not need
            // the legacy per-stop rows or their temporary allocation.
            t_final.push(itinerary_pg_meta);
            if use_maple_v2 {
                continue;
            }

            let itinerary_pg = itinerary
                .stop_sequences
                .iter()
                .enumerate()
                .map(|(stop_index, stop_sequence)| ItineraryPatternRow {
                    onestop_feed_id: feed_id.to_string(),
                    chateau: chateau_id.to_string(),
                    attempt_id: attempt_id.to_string(),
                    itinerary_pattern_id: encode_pattern_id(*itinerary_id),
                    stop_sequence: stop_index as i32,
                    stop_id: stop_sequence.stop_id.clone(),
                    gtfs_stop_sequence: stop_sequence.gtfs_stop_sequence as u32,
                    arrival_time_since_start: stop_sequence.arrival_time_since_start,
                    departure_time_since_start: stop_sequence.departure_time_since_start,
                    interpolated_time_since_start: stop_sequence.interpolated_time_since_start,
                    timepoint: stop_sequence.timepoint.into(),
                    pickup_type: stop_sequence.pickup_type,
                    drop_off_type: stop_sequence.drop_off_type,
                    stop_headsign_idx: match stop_sequence.stop_headsign {
                        Some(ref stop_headsign) => {
                            itinerary.stop_headsigns_unique_list.as_ref().and_then(|x| {
                                x.iter().position(|x| x == stop_headsign).map(|x| x as i16)
                            })
                        }
                        None => None,
                    },
                })
                .collect::<Vec<_>>();

            for itinerary_chunk in itinerary_pg.chunks(1000) {
                t_rows.push(itinerary_chunk.to_vec());
            }
        }
        let mut conn = conn_pool.get().await?;

        conn.build_transaction()
            .run::<(), diesel::result::Error, _>(|conn| {
                Box::pin(async move {
                    for itinerary_chunk in t_final.chunks(1000) {
                        catenary::source_writers::insert_itinerary_pattern_meta(conn, source_id, itinerary_chunk).await?;
                    }

                    for itinerary_chunk in t_rows {
                        catenary::source_writers::insert_itinerary_pattern(conn, source_id, &itinerary_chunk).await?;
                    }

                    Ok(())
                })
            })
            .await?;
    }

    println!("Itineraries inserted for {}", feed_id);

    // V2 references the canonical itinerary metadata, not legacy timing
    // rows. Commit both binary layouts before inserting trips.
    if use_maple_v2 {
        let start_v2_timer = Instant::now();
        println!("Writing Maple Syrup v2 for {}", feed_id);
        let mut conn = conn_pool.get().await?;
        conn.build_transaction()
            .run::<(), anyhow::Error, _>(|conn| {
                Box::pin(async {
                    maple_syrup::v2::persist(conn, source_id, &reduction).await
                })
            })
            .await?;
        println!(
            "Maple Syrup v2 written for {} in {:?}",
            feed_id,
            start_v2_timer.elapsed()
        );
    }

    //insert trips

    println!("Inserting trips for {}", feed_id);

    for group in &reduction
        .itineraries_to_trips
        .iter()
        .sorted_unstable_by_key(|(id, _)| **id)
        .chunks(5000)
    {
        let mut t_final: Vec<Vec<catenary::models::CompressedTrip>> = vec![];
        for (itinerary_id, compressed_trip_list) in group {
            let trip_pg = compressed_trip_list
                .iter()
                .map(|compressed_trip_raw| catenary::models::CompressedTrip {
                    onestop_feed_id: feed_id.to_string(),
                    chateau: chateau_id.to_string(),
                    attempt_id: attempt_id.to_string(),
                    itinerary_pattern_id: encode_pattern_id(*itinerary_id),
                    trip_id: compressed_trip_raw.trip_id.to_string(),
                    service_id: compressed_trip_raw.service_id.clone(),
                    direction_id: reduction
                        .itineraries
                        .get(itinerary_id)
                        .unwrap()
                        .direction_id,
                    start_time: compressed_trip_raw.start_time,
                    trip_short_name: compressed_trip_raw.trip_short_name.clone().map(|x| {
                        CompactString::from(
                            regex_train_starting.replace(x.as_str(), "").to_string(),
                        )
                    }),
                    block_id: compressed_trip_raw.block_id.clone(),
                    wheelchair_accessible: compressed_trip_raw.wheelchair_accessible,
                    bikes_allowed: compressed_trip_raw.bikes_allowed,
                    has_frequencies: !compressed_trip_raw.frequencies.is_empty(),
                    route_id: route_id_transform(feed_id, compressed_trip_raw.route_id.clone()),
                    frequencies: match !compressed_trip_raw.frequencies.is_empty() {
                        true => {
                            let prost_message =
                                frequencies_to_protobuf(&compressed_trip_raw.frequencies);
                            Some(prost_message.encode_to_vec())
                        }
                        false => None,
                    },
                })
                .collect::<Vec<_>>();

            for trip_chunk in trip_pg.chunks(2000) {
                t_final.push(trip_chunk.to_vec());
            }
        }
        let mut conn = conn_pool.get().await?;

        conn.build_transaction()
            .run::<(), diesel::result::Error, _>(|conn| {
                Box::pin(async move {
                    for trip_chunk in t_final {
                        catenary::source_writers::insert_trips_compressed(conn, source_id, &trip_chunk).await?;
                    }

                    Ok(())
                })
            })
            .await?;
    }

    //insert routes

    println!("Inserting routes for {}", feed_id);

    let routes_pg: Vec<RoutePgModel> = gtfs
        .routes
        .iter()
        .map(|(route_id, route)| {
            let (colour, text_colour) =
                colour_correction::corrected_route_colours(feed_id, &gtfs, route);

            let colour_pg = format!("#{:02x}{:02x}{:02x}", colour.r, colour.g, colour.b);
            let text_colour_pg = format!(
                "#{:02x}{:02x}{:02x}",
                text_colour.r, text_colour.g, text_colour.b
            );

            let route_pg = RoutePgModel {
                onestop_feed_id: feed_id.to_string(),
                route_id: route_id_transform(feed_id, route_id.to_string()),
                attempt_id: attempt_id.to_string(),
                url_slug_for_unified_agency: None,
                agency_id: route.agency_id.clone(),
                short_name: route.short_name.clone(),
                long_name: route.long_name.clone(),
                chateau: chateau_id.to_string(),
                color: Some(colour_pg),
                text_color: Some(text_colour_pg),
                short_name_translations: None,
                long_name_translations: None,
                gtfs_desc: route.desc.clone(),
                gtfs_desc_translations: None,
                route_type: route_type_to_int(&route.route_type),
                url: route.url.clone(),
                url_translations: None,
                shapes_list: route_ids_to_shape_ids
                    .get(&route_id.clone())
                    .map(|shapes_list| {
                        shapes_list
                            .iter()
                            .map(|x| Some(x.clone()))
                            .collect::<Vec<Option<String>>>()
                    }),
                gtfs_order: route.order,
                continuous_drop_off: continuous_pickup_drop_off_to_i16(&route.continuous_drop_off),
                continuous_pickup: continuous_pickup_drop_off_to_i16(&route.continuous_pickup),
            };
            route_pg
        })
        .collect();

    let mut finished_route_chunks_elasticsearch: Vec<
        Vec<elasticsearch::http::request::JsonBody<_>>,
    > = Vec::new();

    //insert routes into elastic search with seperate columns for both names
    for route_chunk in &gtfs.routes.iter().chunks(256) {
        let mut insertable_elastic: Vec<elasticsearch::http::request::JsonBody<_>> = Vec::new();
        for (route_id, route) in route_chunk {
            // Keep RSS low: do not flatten every shape for this route into one large Vec.
            // Read one disk-backed shape range at a time and fold its points into the bbox.
            let envelope = gtfs_shapes_minimised.as_ref().and_then(|reader| {
                route_ids_to_shape_ids
                    .get(route_id)
                    .and_then(|shape_ids| compute_shape_envelope(reader, shape_ids.iter()))
            });

            let mut short_name_translations_shortened_locales_elastic: HashMap<String, String> =
                HashMap::new();

            let mut long_name_translations_shortened_locales_elastic: HashMap<String, String> =
                HashMap::new();

            let mut important_points: Vec<[f64; 2]> = Vec::new();
            let mut important_points_set: HashSet<(i32, i32)> = HashSet::new();

            if let Some(direction_patterns) = route_to_direction_patterns.get(route_id) {
                // First, collect all start and end points
                for direction_pattern in &*direction_patterns {
                    let stops: Vec<_> = direction_pattern
                        .stop_sequence
                        .iter()
                        .filter_map(|stop_id| gtfs.stops.get(stop_id.as_str()))
                        .collect();

                    if let Some(start_stop) = stops.iter().next() {
                        if let (Some(lat), Some(lon)) = (start_stop.latitude, start_stop.longitude)
                        {
                            let lat_i = (lat * 1_000_000.0) as i32;
                            let lon_i = (lon * 1_000_000.0) as i32;
                            if important_points_set.insert((lat_i, lon_i)) {
                                important_points.push([lon, lat]);
                            }
                        }
                    }

                    if let Some(end_stop) = stops.iter().last() {
                        if let (Some(lat), Some(lon)) = (end_stop.latitude, end_stop.longitude) {
                            let lat_i = (lat * 1_000_000.0) as i32;
                            let lon_i = (lon * 1_000_000.0) as i32;
                            if important_points_set.insert((lat_i, lon_i)) {
                                important_points.push([lon, lat]);
                            }
                        }
                    }
                }

                // Then, iterate through all stops to find intermediate points
                for direction_pattern in &*direction_patterns {
                    let stops: Vec<_> = direction_pattern
                        .stop_sequence
                        .iter()
                        .filter_map(|stop_id| gtfs.stops.get(stop_id.as_str()))
                        .collect();

                    for stop in stops {
                        if let (Some(lat), Some(lon)) = (stop.latitude, stop.longitude) {
                            let lat_i = (lat * 1_000_000.0) as i32;
                            let lon_i = (lon * 1_000_000.0) as i32;

                            if important_points_set.contains(&(lat_i, lon_i)) {
                                continue;
                            }

                            let is_far_enough = important_points
                                .iter()
                                .all(|p| haversine_distance(lat, lon, p[1], p[0]) >= 50.0);

                            if is_far_enough {
                                important_points.push([lon, lat]);
                                important_points_set.insert((lat_i, lon_i));
                            }
                        }
                    }
                }
            }

            let route_id = route_id_transform(feed_id, route_id.to_string());

            let elastic_id = format!("{}_{}_{}", feed_id, attempt_id, route_id);

            let route_type = route_type_to_int(&route.route_type);

            let agency_name = match gtfs.agencies.len() {
                0 => String::new(),
                1 => gtfs.agencies[0].name.clone(),
                _ => match gtfs
                    .agencies
                    .iter()
                    .find(|agency| agency.id == route.agency_id)
                {
                    Some(agency) => agency.name.clone(),
                    None => String::new(),
                },
            };

            if let Some(default_lang) = &default_lang {
                if let Some(short_name) = &route.short_name {
                    if let Ok(lang_tag) = LanguageTag::parse(default_lang.as_str()) {
                        name_shortening_hash_insert_elastic(
                            &mut short_name_translations_shortened_locales_elastic,
                            &lang_tag,
                            short_name.as_str(),
                        );
                    }
                }

                if let Some(long_name) = &route.long_name {
                    if let Ok(lang_tag) = LanguageTag::parse(default_lang.as_str()) {
                        name_shortening_hash_insert_elastic(
                            &mut long_name_translations_shortened_locales_elastic,
                            &lang_tag,
                            long_name.as_str(),
                        );
                    }
                }
            } else {
                if let Some(short_name) = &route.short_name {
                    short_name_translations_shortened_locales_elastic
                        .insert("en".to_string(), short_name.clone());
                }

                if let Some(long_name) = &route.long_name {
                    long_name_translations_shortened_locales_elastic
                        .insert("en".to_string(), long_name.clone());
                }
            }

            if important_points.len() > 1 {
                insertable_elastic
                    .push(json!({"index": {"_index": "routes", "_id": elastic_id}}).into());
                insertable_elastic.push(
                    json!({
                        "chateau": chateau_id.to_string(),
                        "attempt_id": attempt_id.to_string(),
                        "route_id": route_id,
                        "route_type": route_type,
                        "agency_name_search": agency_name,
                        "route_short_name": serde_json::to_value(&short_name_translations_shortened_locales_elastic).unwrap(),
                        "route_long_name": serde_json::to_value(&long_name_translations_shortened_locales_elastic).unwrap(),
                        "bbox": envelope,
                        "important_points": important_points
                    })
                    .into(),
                );
            }
        }

        finished_route_chunks_elasticsearch.push(insertable_elastic);
    }

    {
        let mut conn = conn_pool.get().await?;

        conn.build_transaction()
            .run::<(), diesel::result::Error, _>(|conn| {
                Box::pin(async move {
                    for route_chunk in routes_pg.chunks(50) {
                        catenary::source_writers::insert_routes(conn, source_id, route_chunk).await?;
                    }
                    Ok(())
                })
            })
            .await?;
    }

    if let Some(elasticclient) = elasticclient {
        for chunk in finished_route_chunks_elasticsearch {
            let response = elasticclient
                .bulk(elasticsearch::BulkParts::Index("routes"))
                .body(chunk)
                .send()
                .await?;

            let response_body = response.json::<serde_json::Value>().await?;

            let mut print_err = true;

            if response_body.get("errors").map(|x| x.as_bool()).flatten() == Some(false) {
                print_err = false;
            }

            if print_err {
                println!("elastic routes response: {:#?}", response_body);
            }
        }
    }

    println!("Routes inserted for {}", feed_id);

    //calculate concave hull
    let hull = crate::gtfs_handlers::hull_from_gtfs::hull_from_gtfs(&gtfs, &feed_id);

    let bbox = hull.as_ref().map(|hull| hull.bounding_rect()).flatten();

    gtfs_summary.bbox = bbox;

    // insert feed info
    if let Some(feed_info) = &feed_info {
        let feed_info_pg = catenary::models::FeedInfo {
            onestop_feed_id: feed_id.to_string(),
            feed_publisher_name: feed_info.name.clone(),
            feed_publisher_url: feed_info.url.clone(),
            feed_lang: feed_info.lang.clone(),
            feed_start_date: feed_info.start_date,
            feed_end_date: feed_info.end_date,
            feed_version: feed_info.version.clone(),
            feed_contact_email: feed_info.contact_email.clone(),
            feed_contact_url: feed_info.contact_url.clone(),
            attempt_id: attempt_id.to_string(),
            default_lang: feed_info.default_lang.clone(),
            chateau: chateau_id.to_string(),
        };

        let mut conn = conn_pool.get().await?;

        catenary::source_writers::insert_feed_info(&mut conn, source_id, std::slice::from_ref(&feed_info_pg)).await?;
    }
    //submit hull

    println!("Insert hull for {}", feed_id);

    let hull_pg: Option<postgis_diesel::types::Polygon<postgis_diesel::types::Point>> =
        hull.map(|polygon_geo| postgis_diesel::types::Polygon {
            rings: vec![
                polygon_geo
                    .into_inner()
                    .0
                    .into_iter()
                    .map(|coord| {
                        postgis_diesel::types::Point::new(
                            coord.x,
                            coord.y,
                            Some(catenary::WGS_84_SRID),
                        )
                    })
                    .collect(),
            ],
            srid: Some(catenary::WGS_84_SRID),
        });

    let languages_avaliable_pg = gtfs_summary
        .languages_avaliable
        .iter()
        .map(|x| Some(x.clone()))
        .collect::<Vec<Option<String>>>();

    let static_feed_pg = catenary::models::StaticFeed {
        onestop_feed_id: feed_id.to_string(),
        chateau: chateau_id.to_string(),
        default_lang: match feed_info {
            Some(feed_info) => Some(feed_info.lang.clone()),
            None => None,
        },
        previous_chateau_name: chateau_id.to_string(),
        languages_avaliable: languages_avaliable_pg.clone(),
        hull: hull_pg.clone(),
    };

    //create the static feed entry
    {
        let mut conn = conn_pool.get().await?;

        let _ = diesel::insert_into(catenary::schema::gtfs::static_feeds::dsl::static_feeds)
            .values(&static_feed_pg)
            .on_conflict(catenary::schema::gtfs::static_feeds::dsl::onestop_feed_id)
            .do_update()
            .set((
                catenary::schema::gtfs::static_feeds::dsl::languages_avaliable
                    .eq(languages_avaliable_pg),
                catenary::schema::gtfs::static_feeds::dsl::hull
                    .eq(hull_pg.map(postgis_diesel::types::GeometryContainer::Polygon)),
            ))
            .execute(&mut conn)
            .await?;
    }

    println!("matching stops to osm stations");

    // Match stops to OSM stations (for rail/tram/subway routes)
    // This runs after stops are inserted and associates them with imported OSM stations
    {
        let mut conn = conn_pool.get().await?;

        if let Err(e) = crate::osm_station_matching::match_stops_for_feed(
            &mut conn, feed_id, attempt_id, chateau_id,
        )
        .await
        {
            // Log but don't fail - OSM matching is optional enhancement
            eprintln!(
                "Warning: OSM station matching failed for {}: {:?}",
                feed_id, e
            );
        }
    }

    let ingest_duration = start.elapsed();
    println!(
        "Finished {}, took {:.3}s",
        feed_id,
        ingest_duration.as_secs_f32()
    );

    Ok(gtfs_summary)
}

pub fn pickup_dropoff_to_i16(x: &gtfs_structures::PickupDropOffType) -> i16 {
    match x {
        gtfs_structures::PickupDropOffType::Regular => 0,
        gtfs_structures::PickupDropOffType::NotAvailable => 1,
        gtfs_structures::PickupDropOffType::ArrangeByPhone => 2,
        gtfs_structures::PickupDropOffType::CoordinateWithDriver => 3,
        gtfs_structures::PickupDropOffType::Unknown(x) => *x,
    }
}

pub fn continuous_pickup_drop_off_to_i16(x: &ContinuousPickupDropOff) -> i16 {
    match x {
        ContinuousPickupDropOff::Continuous => 0,
        ContinuousPickupDropOff::NotAvailable => 1,
        ContinuousPickupDropOff::ArrangeByPhone => 2,
        ContinuousPickupDropOff::CoordinateWithDriver => 3,
        ContinuousPickupDropOff::Unknown(x) => *x,
    }
}

fn haversine_distance(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const R: f64 = 6371.0; // Earth radius in kilometers
    let d_lat = (lat2 - lat1).to_radians();
    let d_lon = (lon2 - lon1).to_radians();
    let a = (d_lat / 2.0).sin() * (d_lat / 2.0).sin()
        + lat1.to_radians().cos()
            * lat2.to_radians().cos()
            * (d_lon / 2.0).sin()
            * (d_lon / 2.0).sin();
    let c = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
    R * c
}

fn compute_shape_envelope<'a, I>(
    reader: &MmapShapeReader,
    shape_ids: I,
) -> Option<serde_json::Value>
where
    I: IntoIterator<Item = &'a String>,
{
    let mut min_latitude: Option<f64> = None;
    let mut max_latitude: Option<f64> = None;
    let mut min_longitude: Option<f64> = None;
    let mut max_longitude: Option<f64> = None;

    for shape_id in shape_ids {
        let Some(shape_points) = reader.get_shape(shape_id.as_str()) else {
            continue;
        };

        for shape in shape_points {
            let lat = shape.geometry.y();
            let lon = shape.geometry.x();

            min_latitude = Some(min_latitude.map_or(lat, |current| current.min(lat)));
            max_latitude = Some(max_latitude.map_or(lat, |current| current.max(lat)));
            min_longitude = Some(min_longitude.map_or(lon, |current| current.min(lon)));
            max_longitude = Some(max_longitude.map_or(lon, |current| current.max(lon)));
        }
    }

    match (min_longitude, max_latitude, max_longitude, min_latitude) {
        (Some(min_lon), Some(max_lat), Some(max_lon), Some(min_lat)) => {
            // [[minLon, maxLat], [maxLon, minLat]] as defined by Elasticsearch geo_shape envelopes.
            Some(json!({
                "type": "envelope",
                "coordinates": [[min_lon, max_lat], [max_lon, min_lat]]
            }))
        }
        _ => None,
    }
}

fn normalize_gtfs_hh_mm_time(value: &mut String) -> bool {
    let normalized = {
        let trimmed = value.trim();
        let Some((hours, minutes)) = trimmed.split_once(':') else {
            return false;
        };

        if hours.is_empty()
            || !hours.chars().all(|c| c.is_ascii_digit())
            || minutes.len() != 2
            || !minutes.chars().all(|c| c.is_ascii_digit())
        {
            return false;
        }

        format!("{}:{}:00", hours, minutes)
    };

    *value = normalized;
    true
}

pub(crate) fn faster_stop_time_reader_injection(
    gtfs: Gtfs,
    stop_times_path: &Path,
) -> Result<Gtfs, Box<dyn std::error::Error + Sync + Send>> {
    // The gtfs_structures library reader uses excess memory

    // This implementation uses less memory because we assume that stop times are typically grouped by trip_id, and when the trip id section ends, we can flush our buffer directly into the GTFS struct so we aren't repeatedly storing the entry.

    // Decoding can happen using gtfs_structures::RawStopTime, and we onvert to gtfs_structures::StopTime ourselves.

    let mut gtfs = gtfs;

    let file = File::open(stop_times_path)
        .context("Failed to open stop_times.txt in the faster ST reader")?;
    let buf_reader = BufReader::new(file);
    let mut rdr = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(buf_reader);

    let headers = rdr.headers()?.clone();
    let arrival_time_index = headers.iter().position(|header| header == "arrival_time");
    let departure_time_index = headers.iter().position(|header| header == "departure_time");

    let mut current_trip_id: String = String::new();

    let mut stop_times_buffer: Vec<gtfs_structures::StopTime> = Vec::with_capacity(1024);
    let mut normalized_time_fields = 0usize;

    for result in rdr.records() {
        let record = result?;
        let mut fields = record.iter().map(str::to_owned).collect::<Vec<_>>();

        for time_index in [arrival_time_index, departure_time_index]
            .into_iter()
            .flatten()
        {
            if let Some(value) = fields.get_mut(time_index) {
                if normalize_gtfs_hh_mm_time(value) {
                    normalized_time_fields += 1;
                }
            }
        }

        let record = csv::StringRecord::from(fields);
        let stop_time_gtfs_raw: gtfs_structures::RawStopTime =
            record.deserialize(Some(&headers))?;

        //check if we have transitioned to a new trip_id

        if !current_trip_id.is_empty() {
            if stop_time_gtfs_raw.trip_id != current_trip_id {
                //we have transitioned to a new trip_id, flush the buffer into the GTFS struct trip id

                if let Some(trip) = gtfs.trips.get_mut(current_trip_id.as_str()) {
                    trip.stop_times.reserve_exact(stop_times_buffer.len());
                    for st in stop_times_buffer.drain(..) {
                        trip.stop_times.push(st);
                    }
                } else {
                    // This should never happen - if the stop times file is well formed, we should have already encountered the trip id in the trips.txt file and created an entry for it in gtfs.trips
                    eprintln!(
                        "Warning: Trip ID {} found in stop_times.txt but not in trips.txt",
                        current_trip_id
                    );
                    stop_times_buffer.clear();
                }

                current_trip_id.clone_from(&stop_time_gtfs_raw.trip_id);
            }
        } else {
            current_trip_id.clone_from(&stop_time_gtfs_raw.trip_id);
        }

        //convert to StopTime and add to buffer

        if let Some(stop) = gtfs.stops.get(stop_time_gtfs_raw.stop_id.as_str()) {
            let stop_time = gtfs_structures::StopTime::from(stop_time_gtfs_raw, stop.clone());

            stop_times_buffer.push(stop_time);
        }
    }

    if normalized_time_fields > 0 {
        println!(
            "Normalized {} HH:MM time values in {}",
            normalized_time_fields,
            stop_times_path.display()
        );
    }

    //flush final buffer

    if !current_trip_id.is_empty() {
        if let Some(trip) = gtfs.trips.get_mut(current_trip_id.as_str()) {
            trip.stop_times.reserve_exact(stop_times_buffer.len());
            for st in stop_times_buffer.drain(..) {
                trip.stop_times.push(st);
            }
        } else {
            eprintln!(
                "Warning: Trip ID {} found in stop_times.txt but not in trips.txt",
                current_trip_id
            );
        }
    }

    Ok(gtfs)
}

// GTFS permits missing route agency_id only for a single-agency feed.
// In a regional multi-agency feed, do not reassign ambiguous routes.
fn is_bogestra_bus_agency(
    route_agency_id: Option<&str>,
    bogestra_agency_ids: &HashSet<&str>,
    only_bogestra_agency: bool,
) -> bool {
    match route_agency_id {
        Some(id) => bogestra_agency_ids.contains(id),
        None => only_bogestra_agency,
    }
}

// The BOGESTRA Bus agency also carries tram and Stadtbahn services.
// Keep these GTFS route_type 0; normalize the other services to bus (3).
fn bogestra_route_type(short_name: Option<&str>) -> gtfs_structures::RouteType {
    const TRAMS: [&str; 11] = [
        "107", "301", "302", "305", "306", "308", "309", "310", "316", "318", "U35",
    ];
    if short_name.is_some_and(|name| TRAMS.contains(&name.trim())) {
        gtfs_structures::RouteType::Tramway
    } else {
        gtfs_structures::RouteType::Bus
    }
}

#[cfg(test)]
mod bogestra_route_type_tests {
    use super::{bogestra_route_type, is_bogestra_bus_agency};
    use gtfs_structures::RouteType;
    use std::collections::HashSet;

    #[test]
    fn tram_and_stadtbahn_lines_are_exempt() {
        for line in [
            "107", "301", "302", "305", "306", "308", "309", "310", "316", "318", "U35",
        ] {
            assert_eq!(bogestra_route_type(Some(line)), RouteType::Tramway);
        }
        assert_eq!(bogestra_route_type(Some(" U35 ")), RouteType::Tramway);
    }

    #[test]
    fn remaining_lines_are_buses() {
        for line in [Some("300"), Some("303"), Some("SB33"), Some("NE1"), None] {
            assert_eq!(bogestra_route_type(line), RouteType::Bus);
        }
    }

    #[test]
    fn matches_only_bogestra_agency() {
        let ids = HashSet::from(["bogestra"]);
        assert!(is_bogestra_bus_agency(Some("bogestra"), &ids, false));
        assert!(!is_bogestra_bus_agency(Some("other"), &ids, false));
        assert!(!is_bogestra_bus_agency(None, &ids, false));
        assert!(is_bogestra_bus_agency(None, &ids, true));
        assert!(!is_bogestra_bus_agency(Some("other"), &ids, true));
    }
}

#[cfg(test)]
mod skip_pfaedle_tests {
    use super::pfaedle_skip_enabled;

    #[test]
    fn accepted_skip_pfaedle_environment_values() {
        for enabled in ["1", "true", "TRUE", " yes ", "On"] {
            assert!(
                pfaedle_skip_enabled(enabled),
                "{enabled} must enable the skip"
            );
        }
        for disabled in ["", "0", "false", "FALSE", "no", "off", "unrelated"] {
            assert!(
                !pfaedle_skip_enabled(disabled),
                "{disabled} must not enable the skip"
            );
        }
    }
}

#[cfg(test)]
mod dft_uk_static_feed_tests {
    use super::{is_dft_excluded_agency, is_dft_uk_static_feed, is_flixbus_agency};

    #[test]
    fn national_express_excluded_only_from_greater_london() {
        let london = "f-bus~dft~gov~uk~greater~london";
        let other = "f-bus~dft~gov~uk~hertfordshire";
        for name in ["National Express", " national EXPRESS "] {
            assert!(is_dft_excluded_agency(london, name));
            assert!(!is_dft_excluded_agency(other, name));
        }
        for name in [
            "National Express West Midlands",
            "Arriva London",
            "FlixTrain",
        ] {
            assert!(!is_dft_excluded_agency(london, name));
        }
        for feed in [london, other] {
            assert!(is_dft_excluded_agency(feed, "FlixBus UK"));
        }
        assert!(!is_dft_excluded_agency("f-bus~dft~gov~uk~rt", "FlixBus"));
    }

    #[test]
    fn matches_flixbus_agency_variants_only() {
        for name in ["FlixBus", "flixbus", " FlixBus-de ", "FlixBus UK"] {
            assert!(is_flixbus_agency(name));
        }
        for name in ["FlixTrain", "National Express", "Arriva London"] {
            assert!(!is_flixbus_agency(name));
        }
    }

    #[test]
    fn matches_legacy_and_split_static_feeds() {
        for feed_id in [
            "f-bus~dft~gov~uk~england",
            "f-bus~dft~gov~uk~scotland",
            "f-bus~dft~gov~uk~wales",
            "f-bus~dft~gov~uk~greater~london",
            "f-bus~dft~gov~uk~greater~manchester",
            "f-bus~dft~gov~uk~hertfordshire",
            "f-bus~dft~gov~uk~other",
            "f-bus~dft~gov~uk~future~county",
        ] {
            assert!(is_dft_uk_static_feed(feed_id), "{feed_id}");
        }
    }

    #[test]
    fn excludes_realtime_and_unrelated_feeds() {
        for feed_id in [
            "f-bus~dft~gov~uk~rt",
            "f-bus~dft~gov~uk",
            "f-bus~dft~gov~uk~",
            "f-bus~dft~gov~ukraine~county",
            "f-nationalrail~uk",
        ] {
            assert!(!is_dft_uk_static_feed(feed_id), "{feed_id}");
        }
    }
}
