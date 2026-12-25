use crate::CalendarUnified;
use crate::aspen_dataset::AspenisedTripUpdate;
use crate::postgres_tools::CatenaryPostgresPool;
use chrono::NaiveDate;
use chrono::TimeZone;
use compact_str::CompactString;
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use ecow::EcoString;
use futures::StreamExt;
use geo::coord;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

/// Direction rows used by public departure readers, independent of ingestion provenance.
#[derive(Debug, Clone, QueryableByName)]
pub struct DepartureDirectionRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub chateau: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub direction_pattern_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub stop_id: String,
    #[diesel(sql_type = diesel::sql_types::Oid)]
    pub stop_sequence: u32,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    pub arrival_time_since_start: Option<i32>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    pub departure_time_since_start: Option<i32>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    pub interpolated_time_since_start: Option<i32>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::SmallInt>)]
    pub stop_headsign_idx: Option<i16>,
}

#[derive(QueryableByName)]
struct DirectionRelation {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    legacy_table: bool,
    #[diesel(sql_type = diesel::sql_types::Bool)]
    compact_ready: bool,
}
const DIRECTION_RELATION_SQL: &str = r#"
SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class
               WHERE oid=to_regclass('gtfs.direction_pattern') AND relkind IN ('r','p')) AS legacy_table,
       (EXISTS (SELECT 1 FROM pg_catalog.pg_class
                WHERE oid=to_regclass('gtfs.direction_pattern') AND relkind='v')
        AND EXISTS (SELECT 1 FROM pg_catalog.pg_class
                    WHERE oid=to_regclass('gtfs.direction_pattern_compact') AND relkind IN ('r','p'))) AS compact_ready
"#;

fn direction_rows_sql(compact: bool, patterns: bool, stops: bool) -> String {
    let table = if compact {
        "gtfs.direction_pattern_compact"
    } else {
        "gtfs.direction_pattern"
    };
    let pattern_filter = if patterns {
        "direction_pattern_id = ANY($2::text[])"
    } else {
        "$2::text[] IS NULL"
    };
    let stop_filter = if stops {
        "stop_id = ANY($3::text[])"
    } else {
        "$3::text[] IS NULL"
    };
    format!(
        "SELECT chateau, direction_pattern_id, stop_id, stop_sequence, \
             arrival_time_since_start, departure_time_since_start, interpolated_time_since_start, stop_headsign_idx \
             FROM {table} WHERE chateau=$1 AND {pattern_filter} AND {stop_filter}"
    )
}

/// Select only the active physical direction table, never a compatibility view.
/// A compact candidate is not active until the legacy name has been switched.
pub async fn load_departure_direction_rows(
    conn: &mut diesel_async::AsyncPgConnection,
    chateau: &str,
    patterns: Option<&[String]>,
    stops: Option<&[String]>,
) -> diesel::QueryResult<Vec<DepartureDirectionRow>> {
    use diesel::sql_types::{Array, Nullable, Text};
    if (patterns.is_none() && stops.is_none())
        || patterns.is_some_and(|ids| ids.is_empty())
        || stops.is_some_and(|ids| ids.is_empty())
    {
        return Ok(Vec::new());
    }
    let relation: DirectionRelation = diesel::sql_query(DIRECTION_RELATION_SQL)
        .get_result(conn)
        .await?;
    let compact = if relation.legacy_table {
        false
    } else if relation.compact_ready {
        true
    } else {
        return Err(diesel::result::Error::QueryBuilderError(
            std::io::Error::other("No active physical direction_pattern table").into(),
        ));
    };
    let (mapped, covered_ids, covered_feeds, covered_attempts) =
        crate::maple_store::load_directions(conn, chateau, patterns, stops).await?;
    let mut out: Vec<DepartureDirectionRow> = mapped
        .into_iter()
        .map(|r| DepartureDirectionRow {
            chateau: r.chateau,
            direction_pattern_id: r.direction_pattern_id,
            stop_id: r.stop_id.to_string(),
            stop_sequence: r.stop_sequence,
            arrival_time_since_start: r.arrival_time_since_start,
            departure_time_since_start: r.departure_time_since_start,
            interpolated_time_since_start: r.interpolated_time_since_start,
            stop_headsign_idx: r.stop_headsign_idx,
        })
        .collect();
    let sql = direction_rows_sql(compact, patterns.is_some(), stops.is_some());
    // Keep the compact physical source ID exclusion and legacy exact pair
    // exclusion separate. Never exclude by public direction or stop ID.
    let mut sql = sql;
    if compact {
        sql.push_str(" AND source_id <> ALL($4::integer[])");
        out.extend(
            diesel::sql_query(sql)
                .bind::<Text, _>(chateau)
                .bind::<Nullable<Array<Text>>, _>(patterns)
                .bind::<Nullable<Array<Text>>, _>(stops)
                .bind::<Array<diesel::sql_types::Integer>, _>(&covered_ids)
                .load::<DepartureDirectionRow>(conn)
                .await?,
        );
    } else {
        sql.push_str(" AND NOT EXISTS (SELECT 1 FROM unnest($4::text[], $5::text[]) AS covered(feed,attempt)
            WHERE covered.feed=direction_pattern.onestop_feed_id AND covered.attempt=direction_pattern.attempt_id)");
        out.extend(
            diesel::sql_query(sql)
                .bind::<Text, _>(chateau)
                .bind::<Nullable<Array<Text>>, _>(patterns)
                .bind::<Nullable<Array<Text>>, _>(stops)
                .bind::<Array<Text>, _>(&covered_feeds)
                .bind::<Array<Text>, _>(&covered_attempts)
                .load::<DepartureDirectionRow>(conn)
                .await?,
        );
    }
    Ok(out)
}

pub type StopDataResult = (
    String,                                                    // chateau_id
    BTreeMap<String, Vec<crate::models::ItineraryPatternRow>>, // itins_btreemap
    BTreeMap<String, crate::models::ItineraryPatternMeta>,     // itin_meta_btreemap
    BTreeMap<String, crate::models::DirectionPatternMeta>,     // direction_meta_btreemap
    BTreeMap<String, crate::models::CompressedTrip>,           // trip_compressed_btreemap
    BTreeMap<String, Vec<DepartureDirectionRow>>,              // direction_rows_for_chateau
    BTreeMap<String, crate::models::Route>,                    // routes_btreemap
    BTreeMap<String, crate::models::Agency>,                   // agencies_btreemap
    BTreeMap<EcoString, String>,                               // shape_polyline_for_chateau
    Vec<crate::models::Calendar>,                              // calendar
    Vec<crate::models::CalendarDate>,                          // calendar_dates
);

// Station boards need headsign/shape metadata, unlike nearby departures, but
// both benefit from materializing the stop-index scan before looking up metadata.
// Do not join through routes or exclude coaches here: station boards also show
// coach departures. The exact feed/attempt/pattern keys avoid broad scans.
const STOP_ITINERARY_SQL: &str = r#"
WITH stop_rows AS MATERIALIZED (
    SELECT
        ip.onestop_feed_id, ip.attempt_id, ip.itinerary_pattern_id,
        ip.stop_sequence, ip.arrival_time_since_start,
        ip.departure_time_since_start, ip.interpolated_time_since_start,
        ip.stop_id, ip.chateau, ip.gtfs_stop_sequence,
        ip.timepoint, ip.stop_headsign_idx, ip.pickup_type, ip.drop_off_type
    FROM gtfs.itinerary_pattern ip
    WHERE ip.chateau = $1 AND ip.stop_id = ANY($2)
      AND NOT EXISTS (SELECT 1 FROM unnest($4::text[],$5::text[]) AS covered(feed,attempt)
        WHERE covered.feed=ip.onestop_feed_id AND covered.attempt=ip.attempt_id)
),
pattern_keys AS MATERIALIZED (
    SELECT DISTINCT onestop_feed_id, attempt_id, itinerary_pattern_id
    FROM stop_rows
),
metadata AS MATERIALIZED (
    SELECT k.onestop_feed_id, k.attempt_id, k.itinerary_pattern_id,
           m.trip_headsign, m.trip_headsign_translations, m.shape_id,
           m.timezone, m.route_id, m.direction_pattern_id, m.row_count
    FROM pattern_keys k
    CROSS JOIN LATERAL (
        SELECT im.trip_headsign, im.trip_headsign_translations, im.shape_id,
               im.timezone, im.route_id, im.direction_pattern_id, im.row_count
        FROM gtfs.itinerary_pattern_meta im
        WHERE im.onestop_feed_id = k.onestop_feed_id
          AND im.attempt_id = k.attempt_id
          AND im.itinerary_pattern_id = k.itinerary_pattern_id
          AND im.chateau = $1
          AND ($3::text[] IS NULL OR im.direction_pattern_id = ANY($3))
        OFFSET 0
    ) m
)
SELECT s.*, ARRAY[]::text[] AS trip_ids,
       m.trip_headsign, m.trip_headsign_translations, m.shape_id,
       m.timezone, m.route_id, m.direction_pattern_id, m.row_count
FROM stop_rows s
JOIN metadata m USING (onestop_feed_id, attempt_id, itinerary_pattern_id)
"#;

// Avoid naming an embedded field `row`: Diesel's generated QueryableByName
// implementation uses that name for the NamedRow argument.
#[derive(QueryableByName)]
struct StopItineraryMatch {
    #[diesel(embed)]
    stop_row: crate::models::ItineraryPatternRow,
    #[diesel(embed)]
    metadata: crate::models::ItineraryPatternMeta,
}

async fn query_stop_itinerary_matches(
    conn: &mut diesel_async::AsyncPgConnection,
    statement: &str,
    chateau_id: &str,
    stop_ids: &[String],
    direction_pattern_ids: Option<&[String]>,
    covered: &[(String, String)],
) -> diesel::QueryResult<Vec<StopItineraryMatch>> {
    use diesel::sql_types::{Array, Nullable, Text};

    let (feeds, attempts): (Vec<_>, Vec<_>) = covered
        .iter()
        .map(|(f, a)| (f.as_str(), a.as_str()))
        .unzip();
    diesel::sql_query(statement)
        .bind::<Text, _>(chateau_id)
        .bind::<Array<Text>, _>(stop_ids)
        .bind::<Nullable<Array<Text>>, _>(direction_pattern_ids)
        .bind::<Array<Text>, _>(&feeds)
        .bind::<Array<Text>, _>(&attempts)
        .load(conn)
        .await
}

/// Fetch selected stop occurrences and metadata in a single database snapshot.
/// The unused trip_ids array is intentionally not read from the metadata table;
/// both stop-board paths use trips_compressed for schedules.
pub async fn load_stop_itineraries(
    pool: &CatenaryPostgresPool,
    chateau_id: &str,
    stop_ids: &[String],
    direction_pattern_ids: Option<&[String]>,
) -> (
    Vec<crate::models::ItineraryPatternRow>,
    Vec<crate::models::ItineraryPatternMeta>,
) {
    if stop_ids.is_empty() || direction_pattern_ids.is_some_and(|ids| ids.is_empty()) {
        return (Vec::new(), Vec::new());
    }
    let mut conn = pool.get().await.unwrap();
    let (mapped, covered) = crate::maple_store::load_legacy(
        &mut conn,
        chateau_id,
        Some(stop_ids),
        None,
        None,
        None,
        Some((direction_pattern_ids, None, &[], false)),
    )
    .await
    .unwrap_or_default();
    let legacy = query_stop_itinerary_matches(
        &mut conn,
        STOP_ITINERARY_SQL,
        chateau_id,
        stop_ids,
        direction_pattern_ids,
        &covered,
    )
    .await;
    let native = crate::maple_v2_reader::load_v2_stops(
        &mut conn,
        chateau_id,
        stop_ids,
        None,
        direction_pattern_ids,
        None,
        &[],
        false,
    )
    .await;
    let mut legacy = legacy.unwrap_or_else(|e| {
        eprintln!("legacy stop itinerary query failed for {chateau_id}: {e}");
        Vec::new()
    });
    legacy.extend(mapped.into_iter().filter_map(|(stop_row, metadata)| {
        Some(StopItineraryMatch {
            stop_row,
            metadata: metadata?,
        })
    }));
    let native = native
        .unwrap_or_else(|e| {
            eprintln!("native v2 stop itinerary query failed for {chateau_id}: {e}");
            Vec::new()
        })
        .into_iter()
        .map(|(stop_row, metadata)| StopItineraryMatch { stop_row, metadata })
        .collect();
    let matching = crate::maple_v2_reader::merge(legacy, native, |m| &m.stop_row);

    let mut rows = Vec::with_capacity(matching.len());
    let mut metadata = BTreeMap::new();
    for matched in matching {
        rows.push(matched.stop_row);
        let meta = matched.metadata;
        metadata
            .entry((
                meta.onestop_feed_id.clone(),
                meta.attempt_id.clone(),
                meta.itinerary_pattern_id.clone(),
            ))
            .or_insert(meta);
    }
    (rows, metadata.into_values().collect())
}

pub async fn fetch_stop_data_for_chateau(
    pool: Arc<CatenaryPostgresPool>,
    chateau_id: String,
    stop_ids: Vec<String>,
    include_shapes: bool,
    date_filter: Option<(NaiveDate, NaiveDate)>,
    direction_pattern_ids: Option<Vec<String>>,
) -> StopDataResult {
    let (itins, itin_meta) = load_stop_itineraries(
        &pool,
        &chateau_id,
        &stop_ids,
        direction_pattern_ids.as_deref(),
    )
    .await;

    let mut itins_btreemap = BTreeMap::<String, Vec<crate::models::ItineraryPatternRow>>::new();
    for itin in itins {
        itins_btreemap
            .entry(itin.itinerary_pattern_id.clone())
            .or_default()
            .push(itin);
    }

    let itinerary_list_clone: Vec<String> = itins_btreemap.keys().cloned().collect();

    // Task A: Direction, route and agency metadata. The itinerary metadata
    // has already been loaded using the same snapshot as the stop occurrences.
    let chateau_id_clone = chateau_id.clone();
    let meta_task = async {
        let mut itin_meta_btreemap = BTreeMap::<String, crate::models::ItineraryPatternMeta>::new();
        for itin in &itin_meta {
            itin_meta_btreemap.insert(itin.itinerary_pattern_id.clone(), itin.clone());
        }

        let direction_ids_to_search: Vec<String> = itin_meta
            .iter()
            .filter_map(|x| x.direction_pattern_id.clone())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();

        let route_ids: Vec<CompactString> = itin_meta.iter().map(|x| x.route_id.clone()).collect();

        // Separate connections for concurrent direction/route lookups.
        let pool_for_join = pool.clone();

        let direction_ids_clone1 = direction_ids_to_search.clone();
        let direction_ids_clone2 = direction_ids_to_search.clone();
        let chateau_id_clone_dirs = chateau_id_clone.clone();
        let chateau_id_clone_rows = chateau_id_clone.clone();
        let chateau_id_clone_routes = chateau_id_clone.clone();
        let chateau_id_clone_agencies = chateau_id_clone.clone();
        let chateau_id_clone_shapes = chateau_id_clone.clone();

        let direction_meta_task = async {
            let mut conn = pool_for_join.get().await.unwrap();
            crate::schema::gtfs::direction_pattern_meta::dsl::direction_pattern_meta
                .filter(
                    crate::schema::gtfs::direction_pattern_meta::chateau.eq(chateau_id_clone_dirs),
                )
                .filter(
                    crate::schema::gtfs::direction_pattern_meta::direction_pattern_id
                        .eq_any(&direction_ids_clone1),
                )
                .select(crate::models::DirectionPatternMeta::as_select())
                .load::<crate::models::DirectionPatternMeta>(&mut conn)
                .await
                .unwrap_or_default()
        };

        let direction_rows_task = async {
            let mut conn = pool_for_join.get().await.unwrap();
            load_departure_direction_rows(
                &mut conn,
                &chateau_id_clone_rows,
                Some(&direction_ids_clone2),
                None,
            )
            .await
            .unwrap_or_else(|e| {
                eprintln!("Departure direction rows failed for {chateau_id_clone_rows}: {e}");
                Vec::new()
            })
        };

        let routes_task = async {
            let mut conn = pool_for_join.get().await.unwrap();
            crate::schema::gtfs::routes::dsl::routes
                .filter(crate::schema::gtfs::routes::chateau.eq(chateau_id_clone_routes))
                .filter(crate::schema::gtfs::routes::route_id.eq_any(&route_ids))
                .select(crate::models::Route::as_select())
                .load::<crate::models::Route>(&mut conn)
                .await
                .unwrap_or_default()
        };

        // We first run direction meta to get shape IDs for shapes fetching, OR we could fetch shapes after
        // But to maximize concurrency, we need shape IDs.
        // Current logic: fetch direction_meta -> extract shape IDs -> fetch shapes.
        // We can run (routes, direction_rows) parallel with direction_meta.

        let (direction_meta, direction_rows, routes_ret) =
            tokio::join!(direction_meta_task, direction_rows_task, routes_task);

        let mut direction_meta_btreemap =
            BTreeMap::<String, crate::models::DirectionPatternMeta>::new();
        let mut shape_ids_to_fetch_for_this_chateau = BTreeSet::new();
        for direction in &direction_meta {
            if let Some(shape_id) = &direction.gtfs_shape_id {
                shape_ids_to_fetch_for_this_chateau.insert(shape_id.clone());
            }
            direction_meta_btreemap
                .insert(direction.direction_pattern_id.clone(), direction.clone());
        }

        let agencies_task = async {
            let mut conn = pool_for_join.get().await.unwrap();
            let agency_ids: Vec<String> = routes_ret
                .iter()
                .filter_map(|x| x.agency_id.clone())
                .collect();

            crate::schema::gtfs::agencies::dsl::agencies
                .filter(crate::schema::gtfs::agencies::chateau.eq(chateau_id_clone_agencies))
                .filter(crate::schema::gtfs::agencies::agency_id.eq_any(&agency_ids))
                .select(crate::models::Agency::as_select())
                .load::<crate::models::Agency>(&mut conn)
                .await
                .unwrap_or_default()
        };

        let shapes_task = async {
            if include_shapes {
                let mut conn = pool_for_join.get().await.unwrap();
                crate::maple_store::load_shapes(
                    &mut conn,
                    &chateau_id_clone_shapes,
                    &shape_ids_to_fetch_for_this_chateau
                        .iter()
                        .collect::<Vec<_>>(),
                )
                .await
                .unwrap_or_default()
            } else {
                vec![]
            }
        };

        let (agencies_ret, shapes_result) = tokio::join!(agencies_task, shapes_task);

        let mut shape_polyline_for_chateau: BTreeMap<EcoString, String> = BTreeMap::new();
        for db_shape in shapes_result {
            let shape_polyline = polyline::encode_coordinates(
                geo::LineString::new(
                    db_shape
                        .linestring
                        .points
                        .iter()
                        .map(|point| coord! { x: point.x, y: point.y })
                        .collect::<Vec<_>>(),
                ),
                5,
            )
            .unwrap();
            shape_polyline_for_chateau.insert(db_shape.shape_id.clone().into(), shape_polyline);
        }

        let mut direction_rows_for_chateau = BTreeMap::<String, Vec<DepartureDirectionRow>>::new();
        for direction_row in direction_rows {
            let entry = direction_rows_for_chateau
                .entry(direction_row.direction_pattern_id.clone())
                .or_insert_with(Vec::new);
            entry.push(direction_row);
        }
        for entry in direction_rows_for_chateau.values_mut() {
            entry.sort_by_key(|x| x.stop_sequence);
        }

        let mut routes_btreemap = BTreeMap::<String, crate::models::Route>::new();
        for route in &routes_ret {
            routes_btreemap.insert(route.route_id.clone().into(), route.clone());
        }

        let mut agencies_btreemap = BTreeMap::<String, crate::models::Agency>::new();
        for agency in &agencies_ret {
            agencies_btreemap.insert(agency.agency_id.clone(), agency.clone());
        }

        (
            itin_meta_btreemap,
            direction_meta_btreemap,
            shape_polyline_for_chateau,
            direction_rows_for_chateau,
            routes_btreemap,
            agencies_btreemap,
        )
    };

    // Task B: Schedule Data (Trips, Calendar)
    let pool_for_schedule = pool.clone();
    let chateau_id_clone2 = chateau_id.clone();
    let schedule_task = async {
        let chunk_size = 100;
        let use_parallel_fetching = itinerary_list_clone.len() > 200;

        let t_section = std::time::Instant::now();

        // New Logic: If date_filter is present, we first fetch distinct service_ids
        let mut active_service_ids_opt: Option<BTreeSet<CompactString>> = None;
        let mut service_ids_to_search: BTreeSet<CompactString> = BTreeSet::new();

        if false {
            if let Some((start_date, end_date)) = date_filter {
                let mut conn_lite = pool_for_schedule.get().await.unwrap();

                // 1. Fetch ALL service IDs for these itinerary patterns (lightweight query)
                let service_ids: Vec<CompactString> =
                    crate::schema::gtfs::trips_compressed::dsl::trips_compressed
                        .filter(
                            crate::schema::gtfs::trips_compressed::chateau
                                .eq(chateau_id_clone2.clone()),
                        )
                        .filter(
                            crate::schema::gtfs::trips_compressed::itinerary_pattern_id
                                .eq_any(&itinerary_list_clone),
                        )
                        .select(crate::schema::gtfs::trips_compressed::service_id)
                        .distinct()
                        .load::<CompactString>(&mut conn_lite)
                        .await
                        .unwrap_or_default();

                // println!(
                //     "PERF: service_id fetch (distinct) took {}ms. Count: {}",
                //     t_section.elapsed().as_millis(),
                //     service_ids.len()
                // );

                // 2. Fetch Calendar / Calendar Dates for these specific service IDs
                let mut conn_cal = pool_for_schedule.get().await.unwrap();
                let calendar = crate::schema::gtfs::calendar::dsl::calendar
                    .filter(crate::schema::gtfs::calendar::chateau.eq(chateau_id_clone2.clone()))
                    .filter(crate::schema::gtfs::calendar::service_id.eq_any(&service_ids))
                    .select(crate::models::Calendar::as_select())
                    .load::<crate::models::Calendar>(&mut conn_cal)
                    .await
                    .unwrap_or_default();

                let calendar_dates = crate::schema::gtfs::calendar_dates::dsl::calendar_dates
                    .filter(
                        crate::schema::gtfs::calendar_dates::chateau.eq(chateau_id_clone2.clone()),
                    )
                    .filter(crate::schema::gtfs::calendar_dates::service_id.eq_any(&service_ids))
                    .filter(crate::schema::gtfs::calendar_dates::gtfs_date.ge(start_date))
                    .filter(crate::schema::gtfs::calendar_dates::gtfs_date.le(end_date))
                    .select(crate::models::CalendarDate::as_select())
                    .load::<crate::models::CalendarDate>(&mut conn_cal)
                    .await
                    .unwrap_or_default();

                // 3. Determine Active Services
                let unified_cal = crate::make_calendar_structure_from_pg(
                    vec![calendar.clone()],
                    vec![calendar_dates.clone()],
                )
                .unwrap_or_default();

                let mut active_services = BTreeSet::new();
                if let Some(cal_map) = unified_cal.get(&chateau_id_clone2) {
                    for service_id in &service_ids {
                        if let Some(service) = cal_map.get(service_id.as_str()) {
                            let mut is_active = false;
                            let mut d = start_date;
                            while d <= end_date {
                                if crate::datetime_in_service(service, d) {
                                    is_active = true;
                                    break;
                                }
                                d = d.succ_opt().unwrap();
                            }
                            if is_active {
                                active_services.insert(service_id.clone());
                            }
                        }
                    }
                }

                // println!(
                //     "PERF: Active Services Calculation took {}ms. Active: {} / {}",
                //     t_section.elapsed().as_millis(),
                //     active_services.len(),
                //     service_ids.len()
                // );

                active_service_ids_opt = Some(active_services);
            }
        }

        // --- Fetch Trips ---
        let trips = if use_parallel_fetching {
            let chunks: Vec<Vec<String>> = itinerary_list_clone
                .chunks(chunk_size)
                .map(|chunk| chunk.to_vec())
                .collect();

            let active_services_arc = active_service_ids_opt.as_ref().map(|s| Arc::new(s.clone()));

            let futures_trips = chunks.into_iter().map(|chunk| {
                let pool = pool_for_schedule.clone();
                let chateau = chateau_id_clone2.clone();
                let active_services = active_services_arc.clone();

                async move {
                    let mut conn = pool.get().await.unwrap();
                    crate::maple_store::load_trips_by_pattern(
                        &mut conn,
                        &chateau,
                        &chunk,
                        None,
                        active_services.as_deref(),
                    )
                    .await
                    .unwrap_or_default()
                }
            });

            let results: Vec<Vec<crate::models::CompressedTrip>> =
                futures::stream::iter(futures_trips)
                    .buffer_unordered(10)
                    .collect()
                    .await;

            results.into_iter().flatten().collect::<Vec<_>>()
        } else {
            let mut conn2 = pool_for_schedule.get().await.unwrap();
            crate::maple_store::load_trips_by_pattern(
                &mut conn2,
                &chateau_id_clone2,
                &itinerary_list_clone,
                None,
                active_service_ids_opt.as_ref(),
            )
            .await
            .unwrap_or_default()
        };
        // println!(
        //     "PERF: trips_compressed fetch took {}ms. Count: {}",
        //     t_section.elapsed().as_millis(),
        //     trips.len()
        // );
        let t_section = std::time::Instant::now();

        let mut trip_compressed_btreemap = BTreeMap::<String, crate::models::CompressedTrip>::new();

        for trip in &trips {
            trip_compressed_btreemap.insert(trip.trip_id.clone(), trip.clone());
            service_ids_to_search.insert(trip.service_id.clone());
        }

        let mut conn_calendar = pool_for_schedule.get().await.unwrap();
        let calendar = crate::maple_store::load_calendars(
            &mut conn_calendar,
            &chateau_id_clone2,
            &service_ids_to_search.iter().collect::<Vec<_>>(),
        )
        .await
        .unwrap_or_default();
        // println!(
        //     "PERF: calendar fetch took {}ms",
        //     t_section.elapsed().as_millis()
        // );
        let t_section = std::time::Instant::now();

        let calendar_dates = crate::maple_store::load_calendar_dates(
            &mut conn_calendar,
            &chateau_id_clone2,
            &service_ids_to_search.iter().collect::<Vec<_>>(),
            date_filter.map(|(start, end)| {
                (
                    crate::chrono_to_gtfs_date(start),
                    crate::chrono_to_gtfs_date(end),
                )
            }),
        )
        .await
        .unwrap_or_default();
        // println!(
        //     "PERF: calendar_dates fetch took {}ms",
        //     t_section.elapsed().as_millis()
        // );

        (trip_compressed_btreemap, calendar, calendar_dates)
    };

    let (
        (
            itin_meta_btreemap,
            direction_meta_btreemap,
            shape_polyline_for_chateau,
            direction_rows_for_chateau,
            routes_btreemap,
            agencies_btreemap,
        ),
        (trip_compressed_btreemap, calendar, calendar_dates),
    ) = tokio::join!(meta_task, schedule_task);

    (
        chateau_id,
        itins_btreemap,
        itin_meta_btreemap,
        direction_meta_btreemap,
        trip_compressed_btreemap,
        direction_rows_for_chateau,
        routes_btreemap,
        agencies_btreemap,
        shape_polyline_for_chateau,
        calendar,
        calendar_dates,
    )
}

/// Represents an itinerary stop option with timing information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItinOption {
    pub arrival_time_since_start: Option<i32>,
    pub departure_time_since_start: Option<i32>,
    pub interpolated_time_since_start: Option<i32>,
    pub stop_id: CompactString,
    pub gtfs_stop_sequence: u32,
    pub trip_headsign: Option<String>,
    pub trip_headsign_translations: Option<serde_json::Value>,
}

/// A validated trip with all necessary schedule information
#[derive(Clone, Debug, Serialize)]
pub struct ValidTripSet {
    pub chateau_id: String,
    pub trip_id: CompactString,
    pub frequencies: Option<Vec<gtfs_rapide::Frequency>>,
    pub trip_service_date: NaiveDate,
    pub itinerary_options: Arc<Vec<ItinOption>>,
    pub reference_start_of_service_date: chrono::DateTime<catenary::time_compat::Tz>,
    pub itinerary_pattern_id: String,
    pub direction_pattern_id: String,
    pub route_id: CompactString,
    pub timezone: Option<catenary::time_compat::Tz>,
    pub trip_start_time: u32,
    pub trip_short_name: Option<CompactString>,
    pub service_id: CompactString,
}

/// Data for a stop that has been moved/reassigned
#[derive(Serialize, Clone, Debug)]
pub struct MovedStopData {
    pub stop_id: String,
    pub scheduled_arrival: Option<u64>,
    pub scheduled_departure: Option<u64>,
    pub realtime_arrival: Option<u64>,
    pub realtime_departure: Option<u64>,
}

/// Index for efficient alert lookups by route or trip
#[derive(Clone)]
pub struct AlertIndex {
    by_route: HashMap<String, Vec<(String, Arc<crate::aspen_dataset::AspenisedAlert>)>>,
    by_trip: HashMap<String, Vec<(String, Arc<crate::aspen_dataset::AspenisedAlert>)>>,
    #[allow(dead_code)]
    general: Vec<(String, Arc<crate::aspen_dataset::AspenisedAlert>)>,
}

impl AlertIndex {
    pub fn new(alerts: &BTreeMap<String, crate::aspen_dataset::AspenisedAlert>) -> Self {
        let mut by_route: HashMap<
            String,
            Vec<(String, Arc<crate::aspen_dataset::AspenisedAlert>)>,
        > = HashMap::new();
        let mut by_trip: HashMap<String, Vec<(String, Arc<crate::aspen_dataset::AspenisedAlert>)>> =
            HashMap::new();
        let general = Vec::new();

        for (id, alert) in alerts {
            let alert = Arc::new(alert.clone());
            for entity in &alert.informed_entity {
                if let Some(r_id) = &entity.route_id {
                    by_route
                        .entry(r_id.clone())
                        .or_default()
                        .push((id.clone(), Arc::clone(&alert)));
                }
                if let Some(trip) = &entity.trip {
                    if let Some(t_id) = &trip.trip_id {
                        by_trip
                            .entry(t_id.clone())
                            .or_default()
                            .push((id.clone(), Arc::clone(&alert)));
                    }
                }
            }
        }

        for v in by_route.values_mut() {
            v.sort_by(|a, b| a.0.cmp(&b.0));
            v.dedup_by(|a, b| a.0 == b.0);
        }
        for v in by_trip.values_mut() {
            v.sort_by(|a, b| a.0.cmp(&b.0));
            v.dedup_by(|a, b| a.0 == b.0);
        }

        Self {
            by_route,
            by_trip,
            general,
        }
    }

    pub fn search(
        &self,
        route_id: &str,
        trip_id: &str,
    ) -> Vec<Arc<crate::aspen_dataset::AspenisedAlert>> {
        let mut candidates = Vec::new();
        if let Some(alerts) = self.by_route.get(route_id) {
            candidates.extend(alerts.iter().cloned());
        }
        if let Some(alerts) = self.by_trip.get(trip_id) {
            candidates.extend(alerts.iter().cloned());
        }

        candidates.sort_by(|a, b| a.0.cmp(&b.0));
        candidates.dedup_by(|a, b| a.0 == b.0);

        candidates.into_iter().map(|(_, alert)| alert).collect()
    }
}

/// Estimate if a realtime trip update matches a valid scheduled trip's service date
pub fn estimate_service_date(
    valid_trip: &ValidTripSet,
    trip_update: &AspenisedTripUpdate,
    itin_option: &ItinOption,
    calendar_structure: &BTreeMap<String, CalendarUnified>,
    _chateau_id: &str,
) -> bool {
    // Explicit GTFS-RT service dates always win over timestamp inference.
    // For modified trips the date is inside ModifiedTripSelector, not the
    // outer TripDescriptor. A mismatch must not fall through to inference.
    if let Some(service_date) = trip_update.trip.effective_start_date() {
        return service_date == valid_trip.trip_service_date;
    }

    let trip_offset = itin_option.departure_time_since_start.unwrap_or(
        itin_option
            .arrival_time_since_start
            .unwrap_or(itin_option.interpolated_time_since_start.unwrap_or(0)),
    ) as u64;

    let naive_date_approx_guess = trip_update
        .stop_time_update
        .iter()
        .filter(|x| x.departure.is_some() || x.arrival.is_some())
        .filter_map(|x| {
            if let Some(departure) = &x.departure {
                Some(departure.time)
            } else if let Some(arrival) = &x.arrival {
                Some(arrival.time)
            } else {
                None
            }
        })
        .flatten()
        .min();

    match naive_date_approx_guess {
        Some(least_num) => {
            let tz = match valid_trip.timezone.as_ref() {
                Some(tz) => tz,
                None => return false,
            };
            let rt_least_naive_date = tz.timestamp(least_num as i64, 0);
            let approx_service_date_start =
                rt_least_naive_date - chrono::Duration::seconds(trip_offset as i64);
            let approx_service_date = approx_service_date_start.date();

            let day_before = approx_service_date - chrono::Duration::days(2);

            let mut best_date_score = i64::MAX;
            let mut best_date = None;

            for day in day_before.naive_local().iter_days().take(3) {
                let service_id = valid_trip.service_id.as_str();
                let service_opt = calendar_structure.get(service_id);

                if let Some(service) = service_opt {
                    if crate::datetime_in_service(service, day) {
                        let day_in_tz_midnight =
                            day.and_hms(12, 0, 0).and_local_timezone(*tz).unwrap()
                                - chrono::Duration::hours(12);
                        let time_delta = rt_least_naive_date
                            .signed_duration_since(day_in_tz_midnight)
                            .num_seconds()
                            .abs();

                        if time_delta < best_date_score {
                            best_date_score = time_delta;
                            best_date = Some(day_in_tz_midnight.date());
                        }
                    }
                }
            }

            if let Some(best_date) = best_date {
                valid_trip.trip_service_date == best_date.naive_local()
            } else {
                false
            }
        }
        None => false,
    }
}

#[cfg(test)]
mod stop_itinerary_query_tests {
    use super::*;

    #[test]
    fn direction_reads_use_physical_tables_without_source_provenance() {
        for compact in [false, true] {
            for (patterns, stops) in [(true, false), (false, true), (true, true)] {
                let sql = direction_rows_sql(compact, patterns, stops);
                assert!(sql.contains(if compact {
                    "FROM gtfs.direction_pattern_compact WHERE"
                } else {
                    "FROM gtfs.direction_pattern WHERE"
                }));
                assert!(!sql.contains("source_id"));
                assert!(!sql.contains("source_registry"));
                assert!(!sql.contains("source_direction_pattern"));
            }
        }
    }

    #[test]
    fn stop_first_query_uses_complete_metadata_keys() {
        for name in ["stop_rows", "pattern_keys", "metadata"] {
            assert!(STOP_ITINERARY_SQL.contains(&format!("{name} AS MATERIALIZED")));
        }
        assert!(STOP_ITINERARY_SQL.contains("ip.stop_id = ANY($2)"));
        assert!(STOP_ITINERARY_SQL.contains("FROM gtfs.itinerary_pattern ip"));
        assert!(STOP_ITINERARY_SQL.contains("FROM gtfs.itinerary_pattern_meta im"));
        assert!(
            STOP_ITINERARY_SQL
                .contains("USING (onestop_feed_id, attempt_id, itinerary_pattern_id)")
        );
        assert!(!STOP_ITINERARY_SQL.contains("source_registry"));
        assert!(!STOP_ITINERARY_SQL.contains("source_itinerary_pattern"));
        assert!(STOP_ITINERARY_SQL.contains("im.itinerary_pattern_id = k.itinerary_pattern_id"));
        assert!(STOP_ITINERARY_SQL.contains("OFFSET 0"));
        assert!(!STOP_ITINERARY_SQL.contains("im.trip_ids"));
        assert!(!STOP_ITINERARY_SQL.contains("gtfs.routes"));
    }

    #[tokio::test]
    #[ignore = "requires PostgreSQL DATABASE_URL and temporary table permission"]
    async fn stop_first_query_preserves_loop_occurrences_and_metadata() {
        use diesel_async::{AsyncConnection, AsyncPgConnection, SimpleAsyncConnection};

        let mut conn =
            AsyncPgConnection::establish(&std::env::var("DATABASE_URL").expect("DATABASE_URL"))
                .await
                .unwrap();
        conn.batch_execute(
            r#"
CREATE TEMP TABLE itinerary_pattern (
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    itinerary_pattern_id text NOT NULL, stop_sequence integer NOT NULL,
    arrival_time_since_start integer, departure_time_since_start integer,
    interpolated_time_since_start integer, stop_id text NOT NULL,
    chateau text NOT NULL, gtfs_stop_sequence oid NOT NULL, timepoint boolean,
    stop_headsign_idx smallint, pickup_type smallint NOT NULL,
    drop_off_type smallint NOT NULL,
    PRIMARY KEY (onestop_feed_id, attempt_id, itinerary_pattern_id, stop_sequence)
);
CREATE TEMP TABLE itinerary_pattern_meta (
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    itinerary_pattern_id text NOT NULL, chateau text NOT NULL,
    trip_headsign text, trip_headsign_translations jsonb, shape_id text,
    timezone text NOT NULL, route_id text NOT NULL, direction_pattern_id text,
    row_count integer NOT NULL,
    PRIMARY KEY (onestop_feed_id, attempt_id, itinerary_pattern_id)
);
INSERT INTO itinerary_pattern_meta VALUES
    ('f1','a1','p','test','first','{"en":"first"}','shape','UTC','coach','d1',3),
    ('f2','a1','p','test','second',NULL,NULL,'UTC','rail','d2',1),
    ('f1','a2','p','test','third',NULL,NULL,'UTC','bus',NULL,1),
    ('f3','a1','p','other','foreign',NULL,NULL,'UTC','other','d1',1);
INSERT INTO itinerary_pattern
    (onestop_feed_id, attempt_id, itinerary_pattern_id, stop_sequence,
     stop_id, chateau, gtfs_stop_sequence, pickup_type, drop_off_type)
SELECT onestop_feed_id, attempt_id, itinerary_pattern_id, 0,
       'near', chateau, 1::oid, 0, 0
FROM itinerary_pattern_meta;
INSERT INTO itinerary_pattern
    (onestop_feed_id, attempt_id, itinerary_pattern_id, stop_sequence,
     stop_id, chateau, gtfs_stop_sequence, pickup_type, drop_off_type)
VALUES
    ('f1','a1','p',1,'far','test',2::oid,0,0),
    ('f1','a1','p',2,'near','test',3::oid,0,0),
    ('f1','a1','orphan',0,'near','test',1::oid,0,0);
"#,
        )
        .await
        .unwrap();
        let statement = STOP_ITINERARY_SQL.replace("gtfs.", "pg_temp.");
        let stops = vec!["near".to_string()];
        let direction = vec!["d1".to_string()];
        let empty: Vec<String> = Vec::new();

        for (filter, expected_count) in [
            (None, 4),
            (Some(direction.as_slice()), 2),
            (Some(empty.as_slice()), 0),
        ] {
            let matches =
                query_stop_itinerary_matches(&mut conn, &statement, "test", &stops, filter, &[])
                    .await
                    .unwrap();
            assert_eq!(matches.len(), expected_count);
            for matched in &matches {
                assert_eq!(matched.stop_row.stop_id.as_str(), "near");
                assert_eq!(matched.stop_row.chateau, "test");
                assert_eq!(
                    matched.stop_row.onestop_feed_id,
                    matched.metadata.onestop_feed_id
                );
                assert_eq!(matched.stop_row.attempt_id, matched.metadata.attempt_id);
                assert!(matched.metadata.trip_ids.is_empty());
                let expected = match (
                    matched.stop_row.onestop_feed_id.as_str(),
                    matched.stop_row.attempt_id.as_str(),
                ) {
                    ("f1", "a1") => "first",
                    ("f2", "a1") => "second",
                    ("f1", "a2") => "third",
                    _ => panic!("unexpected feed/attempt"),
                };
                assert_eq!(matched.metadata.trip_headsign.as_deref(), Some(expected));
            }
            if expected_count > 0 {
                let mut loop_sequences: Vec<_> = matches
                    .iter()
                    .filter(|m| m.metadata.route_id.as_str() == "coach")
                    .map(|m| m.stop_row.stop_sequence)
                    .collect();
                loop_sequences.sort_unstable();
                assert_eq!(loop_sequences, vec![0, 2]);
            }
        }
    }
}
