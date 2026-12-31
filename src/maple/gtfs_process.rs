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
use catenary::schedule_filtering::minimum_day_filter;
use compact_str::CompactString;
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::RunQueryDsl;
use geo::BoundingRect;
use gtfs_rapide::ContinuousPickupDropOff;
use gtfs_rapide::FeedInfo;
use gtfs_rapide::Gtfs;
use gtfs_translations::TranslationResult;
use gtfs_translations::translation_csv_text_to_translations;
use itertools::Itertools;
use jiff::{Span, Timestamp, civil::Date, tz::Offset};
use language_tags::LanguageTag;
use prost::Message;
use regex::Regex;
use serde_json::json;
use std::collections::HashMap;
use std::collections::HashSet;
use std::error::Error;
use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug)]
pub struct GtfsSummary {
    pub feed_start_date: Option<Date>,
    pub feed_end_date: Option<Date>,
    pub languages_avaliable: HashSet<String>,
    pub default_lang: Option<String>,
    pub general_timezone: String,
    pub bbox: Option<geo::Rect>,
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

        let pathway = match record.deserialize::<gtfs_rapide::RawPathway>(Some(&headers)) {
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
            && !(matches!(pathway.mode, gtfs_rapide::PathwayMode::ExitGate)
                && matches!(
                    pathway.is_bidirectional,
                    gtfs_rapide::PathwayDirectionType::Bidirectional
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

/// Load and normalize a GTFS working directory before choosing a storage backend.
/// Feed preprocessing may modify the supplied working copy.
pub(crate) async fn read_normalized_gtfs(
    path: &str,
    feed_id: &str,
    chateau_id: &str,
) -> Result<Gtfs, Box<dyn Error + Send + Sync>> {
    crate::gtfs_handlers::feed_overrides::preprocess_files(feed_id, path).await?;

    let removed_pathways = remove_invalid_pathways_rows(path)?;
    if removed_pathways > 0 {
        println!(
            "Removed {} invalid pathways.txt rows for feed {}",
            removed_pathways, feed_id
        );
    }

    println!("starting GTFS read for feed {}", feed_id);

    // The mmap reader handles shapes later. National Rail's shapes.txt can exceed 9 GB.
    let mut gtfs = gtfs_rapide::GtfsReader::default()
        .read_shapes(false)
        .read_stop_times(false)
        .read(path)
        .context("Failed to read GTFS via gtfs_rapide")?;

    // Normalize invalid geometry before StopTime clones share the stop Arcs.
    // Keep stop IDs and schedule references intact; a valid parent station can
    // still supply coordinates when the stop is written to the database.
    let mut invalid_stop_coordinates = 0;
    for stop in gtfs.stops.values_mut() {
        if stop
            .longitude
            .zip(stop.latitude)
            .is_some_and(|(lon, lat)| !catenary::is_valid_gtfs_coordinate(lon, lat))
        {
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
        &Path::new(path).join("stop_times.txt"),
    )?;

    let gtfs = crate::gtfs_handlers::feed_overrides::normalize_gtfs(feed_id, gtfs);

    let mut gtfs = gtfs;
    let coach_policy = crate::gtfs_handlers::coach_route_overrides::CoachRouteOverrides::load()?;
    let coach_routes = coach_policy.apply(feed_id, chateau_id, &mut gtfs);
    if coach_routes != 0 {
        println!("Coach GTFS normalization: {coach_routes} routes -> 200 for {feed_id}");
    }

    let gtfs = crate::gtfs_handlers::feed_overrides::after_coach_policy(feed_id, gtfs);

    let today = Offset::UTC.to_datetime(Timestamp::now()).date();

    let number_of_days = match feed_id {
        "f-gtfs~de" => 7,
        _ => 20,
    };

    let gtfs = minimum_day_filter(
        gtfs,
        today
            .checked_sub(Span::new().days(number_of_days))
            .expect("valid GTFS filter horizon"),
    );

    println!(
        "Finished reading GTFS for {}, took {:?}",
        feed_id, gtfs.read_duration
    );

    Ok(gtfs)
}

/// Keep service IDs and namespaced shape IDs identical between both writers.
pub(crate) fn prepare_schedule(
    gtfs: &mut Gtfs,
    feed_id: &str,
    chateau_id: &str,
) -> String {
    maple_syrup::service_optimisation::optimise_services(gtfs);
    let shape_prefix = shape_id_prefix(chateau_id, feed_id);
    if !shape_prefix.is_empty() {
        for trip in gtfs.trips.values_mut() {
            if let Some(id) = &mut trip.shape_id {
                if !id.is_empty() {
                    id.insert_str(0, &shape_prefix);
                }
            }
        }
    }
    shape_prefix
}

// take a feed id and throw it into postgres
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

    let mut gtfs = read_normalized_gtfs(&path, feed_id, chateau_id).await?;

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
    let shape_prefix = prepare_schedule(&mut gtfs, feed_id, chateau_id);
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
            .run::<(), diesel::result::Error, _>(async move |conn| {
                // Insert or refresh the referenced parent rows before writing agencies, so
                // agencies.unified_agency_id never points at a missing unified agency.
                upsert_unified_agencies(conn, &unified_agency_rows).await?;

                for agency_chunk in agency_rows.chunks(1_000) {
                    catenary::source_writers::insert_agencies(conn, source_id, agency_chunk)
                        .await?;
                }

                Ok(())
            })
            .await?;

        println!("Agency insertion done for {}", feed_id);
    }

    println!("reading shapes for feed {}", feed_id);

    let shapes_txt_path = format!("{}/{}/shapes.txt", gtfs_unzipped_path, feed_id);

    let gtfs_shapes_minimised = match std::path::Path::new(&shapes_txt_path).exists() {
        true => {
            let reader = MmapShapeReader::with_prefix(
                Path::new(&shapes_txt_path).to_path_buf(),
                &shape_prefix,
            );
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
            .run::<(), diesel::result::Error, _>(async move |conn| {
                for dir_chunk in d_final.chunks(100) {
                    catenary::source_writers::insert_direction_pattern_meta(
                        conn, source_id, dir_chunk,
                    )
                    .await?;
                }
                for dir_chunk in d_rows {
                    catenary::source_writers::insert_direction_pattern(conn, source_id, &dir_chunk)
                        .await?;
                }
                Ok(())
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
            .run::<(), diesel::result::Error, _>(async move |conn| {
                for itinerary_chunk in t_final.chunks(1000) {
                    catenary::source_writers::insert_itinerary_pattern_meta(
                        conn,
                        source_id,
                        itinerary_chunk,
                    )
                    .await?;
                }

                for itinerary_chunk in t_rows {
                    catenary::source_writers::insert_itinerary_pattern(
                        conn,
                        source_id,
                        &itinerary_chunk,
                    )
                    .await?;
                }

                Ok(())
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
            .run::<(), anyhow::Error, _>(async |conn| {
                maple_syrup::v2::persist(conn, source_id, &reduction).await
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
                    chateau: chateau_id.to_string(),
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
            .run::<(), diesel::result::Error, _>(async move |conn| {
                for trip_chunk in t_final {
                    catenary::source_writers::insert_trips_compressed(conn, source_id, &trip_chunk)
                        .await?;
                }

                Ok(())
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
            .run::<(), diesel::result::Error, _>(async move |conn| {
                for route_chunk in routes_pg.chunks(50) {
                    catenary::source_writers::insert_routes(conn, source_id, route_chunk).await?;
                }
                Ok(())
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

        catenary::source_writers::insert_feed_info(
            &mut conn,
            source_id,
            std::slice::from_ref(&feed_info_pg),
        )
        .await?;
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

pub fn pickup_dropoff_to_i16(x: &gtfs_rapide::PickupDropOffType) -> i16 {
    match x {
        gtfs_rapide::PickupDropOffType::Regular => 0,
        gtfs_rapide::PickupDropOffType::NotAvailable => 1,
        gtfs_rapide::PickupDropOffType::ArrangeByPhone => 2,
        gtfs_rapide::PickupDropOffType::CoordinateWithDriver => 3,
        gtfs_rapide::PickupDropOffType::Unknown(x) => *x,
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
    // Keep Maple’s HH:MM normalization while streaming stop times separately.

    // This implementation uses less memory because we assume that stop times are typically grouped by trip_id, and when the trip id section ends, we can flush our buffer directly into the GTFS struct so we aren't repeatedly storing the entry.

    // Decoding can happen using gtfs_rapide::RawStopTime, and we onvert to gtfs_rapide::StopTime ourselves.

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

    let mut stop_times_buffer: Vec<gtfs_rapide::StopTime> = Vec::with_capacity(1024);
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
        let stop_time_gtfs_raw: gtfs_rapide::RawStopTime = record.deserialize(Some(&headers))?;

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
            let stop_time = gtfs_rapide::StopTime::from(stop_time_gtfs_raw, stop.clone());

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

