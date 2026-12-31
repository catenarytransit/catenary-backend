//! Convert an internal RAPTOR journey into a client-facing MOTIS plan response.
//! Metadata is looked up by chateau and public GTFS IDs across import attempts.
use anyhow::{Context, Result};
use catenary::routing_common::native_osr::{Endpoint as StreetEndpoint, NativeOsr, path_geometry};
use catenary::routing_common::realtime_region::RegionRealtimeSnapshot;
use catenary::routing_common::realtime_status::{RtEventKind, scheduled_event_unix};
use catenary::routing_common::route_manager::Coordinates;
use catenary::routing_common::timetable::DayIdx;
use catenary::routing_common::timetable::LocationIdx;
use catenary::routing_common::{
    metadata_index::MetadataIndex,
    raptor_query::{Journey, Leg},
    timetable::{Clasz, RouteIdx, TransportIdx, ZeroCopyTimetable},
};
use chrono::{TimeZone, Utc};
use postgres::{Client, NoTls, Statement};
use prost::Message;
use rayon::prelude::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::OnceLock;
use std::time::Instant;

// Keep the indexed chateau/trip lookup independent of the join planner.
// Public metadata reads the numeric trip row without a registry lookup.
const METADATA_SQL: &str = r#"
SELECT trip_id, route_id, trip_short_name,
       itinerary_pattern_id, direction_id, start_time::bigint, has_frequencies, frequencies
FROM gtfs.trips_compressed t
WHERE chateau = $1 AND trip_id = ANY($2::text[])
"#;
const METADATA_ROUTE_SQL: &str = r#"
SELECT route_id, short_name, long_name, agency_id, color, text_color, route_type
FROM gtfs.routes
WHERE chateau = $1 AND route_id = ANY($2::text[])
"#;
const METADATA_AGENCY_SQL: &str = r#"
SELECT agency_id, agency_name, agency_url
FROM gtfs.agencies
WHERE chateau = $1 AND agency_id = ANY($2::text[])
"#;
const METADATA_PATTERN_SQL: &str = r#"
SELECT itinerary_pattern_id, trip_headsign, timezone, shape_id, direction_pattern_id
FROM gtfs.itinerary_pattern_meta
WHERE chateau = $1 AND itinerary_pattern_id = ANY($2::text[])
"#;
const METADATA_DIRECTION_SQL: &str = r#"
SELECT direction_pattern_id, gtfs_shape_id
FROM gtfs.direction_pattern_meta
WHERE chateau = $1 AND direction_pattern_id = ANY($2::text[])
"#;
const METADATA_COLOR_SQL: &str = r#"
SELECT shape_id, color, text_color
FROM gtfs.shapes
WHERE chateau = $1 AND shape_id = ANY($2::text[])
"#;
const METADATA_TIMING_SQL: &str = r#"
WITH pattern_keys AS MATERIALIZED (
    -- Resolve the existing physical storage key from the chateau's pattern
    -- metadata, not from the trip or source registry.
    SELECT DISTINCT ON (m.itinerary_pattern_id)
           m.onestop_feed_id AS trip_feed, m.attempt_id AS trip_attempt,
           m.itinerary_pattern_id
    FROM gtfs.itinerary_pattern_meta m
    WHERE m.chateau = $1 AND m.itinerary_pattern_id = ANY($2::text[])
    ORDER BY m.itinerary_pattern_id, m.onestop_feed_id, m.attempt_id
), pattern_storage AS MATERIALIZED (
    SELECT k.*, v.structure_id, v.payload, v.byte_width,
           v.exception_indices, v.exception_departures
    FROM pattern_keys k
    LEFT JOIN LATERAL (
        SELECT v.structure_id, v.payload, v.byte_width,
               v.exception_indices, v.exception_departures
        FROM gtfs.maple_v2_trip_major v
        WHERE v.onestop_feed_id = k.trip_feed
          AND v.attempt_id = k.trip_attempt
          AND v.itinerary_pattern_id = k.itinerary_pattern_id
        LIMIT 1
    ) v ON TRUE
), structure_keys AS MATERIALIZED (
    -- Many timing patterns share the same physical stop sequence.
    SELECT DISTINCT trip_feed, trip_attempt, structure_id
    FROM pattern_storage WHERE structure_id IS NOT NULL
), structure_details AS MATERIALIZED (
    SELECT k.*, s.stop_sequences, s.first_index
    FROM structure_keys k
    CROSS JOIN LATERAL (
        SELECT COALESCE(array_agg(u.gtfs_stop_sequence ORDER BY u.stop_index),
                        ARRAY[]::bigint[]) AS stop_sequences,
               min(u.stop_index) AS first_index
        FROM gtfs.maple_v2_stop_unified u
        WHERE u.onestop_feed_id = k.trip_feed
          AND u.attempt_id = k.trip_attempt
          AND u.structure_id = k.structure_id
    ) s
), legacy_keys AS MATERIALIZED (
    SELECT trip_feed, trip_attempt, itinerary_pattern_id
    FROM pattern_storage WHERE structure_id IS NULL
), pattern_details AS MATERIALIZED (
    SELECT v.trip_feed, v.trip_attempt, v.itinerary_pattern_id,
           s.stop_sequences,
           CASE WHEN s.first_index IS NULL THEN NULL
                WHEN array_position(v.exception_indices, s.first_index) IS NULL
                THEN gtfs.maple_v2_primary(v.payload, v.byte_width, s.first_index)
                ELSE v.exception_departures[array_position(v.exception_indices, s.first_index)]
           END AS first_departure_offset
    FROM pattern_storage v
    JOIN structure_details s USING (trip_feed, trip_attempt, structure_id)
    UNION ALL
    SELECT k.*, p.stop_sequences, p.first_departure_offset
    FROM legacy_keys k
    CROSS JOIN LATERAL (
        SELECT COALESCE(array_agg(r.gtfs_stop_sequence::bigint ORDER BY r.stop_sequence),
                        ARRAY[]::bigint[]) AS stop_sequences,
               (array_agg(r.departure_time_since_start ORDER BY r.stop_sequence))[1]
                   AS first_departure_offset
        FROM gtfs.itinerary_pattern r
        WHERE r.onestop_feed_id = k.trip_feed
          AND r.attempt_id = k.trip_attempt
          AND r.itinerary_pattern_id = k.itinerary_pattern_id
    ) p
)
SELECT itinerary_pattern_id, stop_sequences, first_departure_offset
FROM pattern_details
"#;
const METADATA_SHAPE_SQL: &str = r#"
WITH pairs AS MATERIALIZED (
    SELECT DISTINCT * FROM unnest($2::text[], $3::text[]) AS k(primary_id, fallback_id)
), shape_keys AS MATERIALIZED (
    SELECT primary_id AS id FROM pairs WHERE primary_id IS NOT NULL
    UNION
    SELECT fallback_id AS id FROM pairs WHERE fallback_id IS NOT NULL
), shape_rows AS MATERIALIZED (
    SELECT k.id, s.color, s.text_color, s.linestring
    FROM shape_keys k
    LEFT JOIN LATERAL (
        WITH candidates AS MATERIALIZED (
            SELECT s.color, s.text_color, s.linestring FROM gtfs.shapes s
            WHERE s.chateau = $1 AND s.shape_id = k.id
        )
        SELECT * FROM candidates LIMIT 1
    ) s ON TRUE
), geometry_keys AS MATERIALIZED (
    SELECT DISTINCT CASE WHEN s.linestring IS NOT NULL THEN p.primary_id ELSE p.fallback_id END AS id
    FROM pairs p LEFT JOIN shape_rows s ON s.id = p.primary_id
    WHERE $4::boolean
)
SELECT s.id, s.color, s.text_color,
       CASE WHEN $4::boolean AND g.id IS NOT NULL THEN ST_AsGeoJSON(s.linestring, 6) END
FROM shape_rows s LEFT JOIN geometry_keys g ON g.id = s.id
"#;

#[derive(Clone, Default)]
struct TripInfo {
    // Source provenance is always read from the compiled timetable, not the metadata DB.
    chateau: Option<String>,
    id: String,
    route_id: String,
    short_name: Option<String>,
    long_name: Option<String>,
    trip_short_name: Option<String>,
    headsign: Option<String>,
    agency_id: Option<String>,
    agency_name: Option<String>,
    agency_url: Option<String>,
    route_color: Option<String>,
    route_text_color: Option<String>,
    route_type: Option<i16>,
    direction_id: Option<bool>,
    shape: Vec<[f64; 2]>,
    timezone: Option<String>,
    start_time: Option<i64>,
    has_frequencies: bool,
    frequencies: Option<Vec<u8>>,
    stop_sequences: Vec<i64>,
    first_departure_offset: Option<i32>,
}

#[derive(Clone)]
struct TripKey {
    chateau: String,
    feed: String,
    attempt: String,
    trip: String,
    route: String,
}

fn ride_identity(
    tt: &ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    transport: u32,
) -> Option<TripKey> {
    let trip = index.trip_for_transport(transport)?;
    let record = tt.trip_ids().get(index.id_record_for_trip(trip)?)?;
    let (chateau, feed, attempt) = tt.source(record.source)?;
    // Look up colours by the timetable's public route identity, even when the
    // corresponding trips_compressed row has been removed or rotated.
    let route = tt
        .trip_public_route_ids()
        .get(trip)
        .and_then(|id| tt.route_ids().get(id.idx()))
        .and_then(|id| tt.get_string(id.id))
        .unwrap_or_default()
        .to_owned();
    Some(TripKey {
        chateau: chateau.to_owned(),
        feed: feed.to_owned(),
        attempt: attempt.to_owned(),
        trip: tt.get_string(record.id)?.to_owned(),
        route,
    })
}

/// Distinct chateaus used by the actual returned transit rides.
/// Read compiled trip provenance rather than depending on response JSON hydration.
pub fn journey_chateaus(
    tt: &ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    journeys: &[Journey],
    realtime: Option<&RegionRealtimeSnapshot>,
) -> std::collections::HashSet<String> {
    journeys
        .iter()
        .flat_map(|journey| journey.legs.iter())
        .filter_map(|leg| match leg {
            Leg::Ride {
                transport,
                realtime: Some(rt),
                ..
            } => realtime
                .filter(|snapshot| snapshot.publication_seq == rt.publication_seq)
                .and_then(|snapshot| snapshot.chateaux.get(rt.run.chateau_slot as usize))
                .map(|shard| shard.chateau.clone())
                .or_else(|| ride_identity(tt, index, *transport).map(|key| key.chateau)),
            Leg::Ride { transport, .. } => {
                ride_identity(tt, index, *transport).map(|key| key.chateau)
            }
            _ => None,
        })
        .filter(|chateau| !chateau.is_empty())
        .collect()
}

/// Resolve only returned trips, with one batch per chateau.
/// A dedicated four-thread pool bounds database concurrency across HTTP requests.
/// Timetable attempt identity is retained only to map results to the correct leg.
fn metadata(
    tt: &ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    journeys: &[Journey],
    database_url: Option<&str>,
    detailed: bool,
    include_timing: bool,
) -> Result<BTreeMap<(String, String, String), TripInfo>> {
    let Some(url) = database_url else {
        return Ok(BTreeMap::new());
    };
    let mut keys = BTreeMap::new();
    for journey in journeys {
        for leg in &journey.legs {
            if let Leg::Ride { transport, .. } = leg {
                if let Some(k) = ride_identity(tt, index, *transport) {
                    keys.insert((k.feed.clone(), k.attempt.clone(), k.trip.clone()), k);
                }
            }
        }
    }
    if keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    let groups = group_metadata_keys(keys.into_values());
    static WORKERS: OnceLock<std::result::Result<rayon::ThreadPool, rayon::ThreadPoolBuildError>> =
        OnceLock::new();
    let pool = WORKERS
        .get_or_init(|| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(4)
                .thread_name(|i| format!("edelweiss-metadata-{i}"))
                .build()
        })
        .as_ref()
        .map_err(|e| anyhow::anyhow!("creating metadata workers: {e}"))?;
    let queued_at = Instant::now();
    let batches: Result<Vec<_>> = pool.install(|| {
        groups
            .par_iter()
            .map(|(chateau, keys)| {
                (if include_timing {
                    metadata_for_chateau(url, chateau, keys, detailed, queued_at)
                } else {
                    metadata_for_chateau_mode(url, chateau, keys, detailed, false, queued_at)
                })
                .with_context(|| format!("loading metadata for chateau {chateau}"))
            })
            .collect()
    });
    Ok(batches?.into_iter().flatten().collect())
}

fn group_metadata_keys(keys: impl IntoIterator<Item = TripKey>) -> BTreeMap<String, Vec<TripKey>> {
    let mut groups = BTreeMap::<String, Vec<TripKey>>::new();
    for key in keys {
        groups.entry(key.chateau.clone()).or_default().push(key);
    }
    groups
}

fn metadata_for_chateau(
    url: &str,
    chateau: &str,
    keys: &[TripKey],
    detailed: bool,
    queued_at: Instant,
) -> Result<BTreeMap<(String, String, String), TripInfo>> {
    metadata_for_chateau_mode(url, chateau, keys, detailed, true, queued_at)
}

// A direct prepared SELECT per table, never one query per trip. Duplicate
// public IDs retain the previous unspecified first-match policy within chateau.
fn public_rows(
    tx: &mut postgres::Transaction<'_>,
    statement: &Statement,
    chateau: &str,
    ids: &std::collections::BTreeSet<String>,
) -> Result<HashMap<String, postgres::Row>> {
    let mut result = HashMap::with_capacity(ids.len());
    if !ids.is_empty() {
        let ids: Vec<_> = ids.iter().map(String::as_str).collect();
        for row in tx.query(statement, &[&chateau, &ids])? {
            result.entry(row.get::<_, String>(0)).or_insert(row);
        }
    }
    Ok(result)
}

fn optional_column<T: postgres::types::FromSqlOwned>(
    row: Option<&postgres::Row>,
    column: usize,
) -> Option<T> {
    row.and_then(|r| r.get::<_, Option<T>>(column))
}

fn selected_route(key: &TripKey, trip: Option<&postgres::Row>) -> String {
    if key.route.is_empty() {
        optional_column(trip, 1).unwrap_or_default()
    } else {
        key.route.clone()
    }
}

fn needs_shape_colors(route: Option<&postgres::Row>) -> bool {
    [4, 5].into_iter().any(|column| {
        optional_column::<String>(route, column)
            .as_deref()
            .and_then(normalize_color)
            .is_none()
    })
}

/// Hydrate an exact compiled native attempt, rather than a different feed
/// which happens to use the same public trip ID.
fn native_trip_info(g: &catenary::maple_store::disk::DiskGeneration, key: &TripKey, detailed: bool, timing: bool) -> Result<TripInfo> {
    let trip = g.trips_by_id(&[key.trip.as_str()])?.into_iter().next().context("native timetable trip missing")?;
    let route_id = if key.route.is_empty() { trip.route_id.clone() } else { key.route.clone() };
    let route = g.metadata("routes", &route_id)?.unwrap_or(Value::Null);
    let get = |v: &Value, name: &str| v.get(name).and_then(Value::as_str).map(str::to_owned);
    let agency_id = get(&route, "agency_id");
    let agency = match agency_id.as_deref() { Some(id) => g.metadata("agencies",id)?.unwrap_or(Value::Null), None => Value::Null };
    let pattern = g.pattern_metadata(&trip.itinerary_pattern_id)?.context("native timetable pattern missing")?;
    let direction = match pattern.direction_pattern_id.as_deref() { Some(id) => g.metadata("directions",id)?.unwrap_or(Value::Null), None => Value::Null };
    let fallback_id = get(&direction,"gtfs_shape_id").or_else(||pattern.direction_pattern_id.clone());
    let primary = match pattern.shape_id.as_deref() { Some(id) => g.shape(id)?, None => None };
    let fallback = match fallback_id.as_deref() { Some(id) if pattern.shape_id.as_deref()!=Some(id) => g.shape(id)?, _ => None };
    let color = get(&route,"color");
    let text_color = get(&route,"text_color");
    let shape = if detailed {
        primary.as_ref().or(fallback.as_ref()).map(|s| s.linestring.points.iter().map(|p|[p.x,p.y]).collect()).unwrap_or_default()
    } else { Vec::new() };
    let mut rows = if timing { g.pattern_rows(&[trip.itinerary_pattern_id.clone()])? } else { Vec::new() };
    rows.sort_unstable_by_key(|r|r.stop_sequence);
    Ok(TripInfo {
        chateau: None, id: key.trip.clone(), route_id, short_name: get(&route,"short_name"),
        long_name: get(&route,"long_name"), trip_short_name: trip.trip_short_name.map(|s|s.to_string()),
        headsign: pattern.trip_headsign, agency_id, agency_name: get(&agency,"name"), agency_url: get(&agency,"url"),
        route_color: first_normalized_color(&[color.as_deref(),primary.as_ref().and_then(|s|s.color.as_deref()),fallback.as_ref().and_then(|s|s.color.as_deref())]),
        route_text_color: first_normalized_color(&[text_color.as_deref(),primary.as_ref().and_then(|s|s.text_color.as_deref()),fallback.as_ref().and_then(|s|s.text_color.as_deref())]),
        route_type: route.get("route_type").and_then(Value::as_i64).and_then(|n|i16::try_from(n).ok()),
        direction_id: trip.direction_id, shape, timezone: Some(pattern.timezone),
        start_time: Some(i64::from(trip.start_time)), has_frequencies: trip.has_frequencies, frequencies: trip.frequencies,
        stop_sequences: rows.iter().map(|r|i64::from(r.gtfs_stop_sequence)).collect(),
        first_departure_offset: rows.first().and_then(|r|r.departure_time_since_start),
    })
}

fn metadata_for_chateau_mode(
    url: &str,
    chateau: &str,
    keys: &[TripKey],
    detailed: bool,
    include_timing: bool,
    queued_at: Instant,
) -> Result<BTreeMap<(String, String, String), TripInfo>> {
    use std::collections::BTreeSet;
    let started = Instant::now();
    if keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    // Reuse only database connections and plans, not data. Keep concurrency
    // bounded by the existing metadata pool.
    thread_local! {
        static CONNECTION: std::cell::RefCell<Option<(String, Client, [Statement; 8])>> =
            const { std::cell::RefCell::new(None) };
    }
    CONNECTION.with(|slot| -> Result<_> {
        let mut cached = slot.borrow_mut();
        let connecting = Instant::now();
        if !cached.as_ref().is_some_and(|(key, db, _)| key == url && !db.is_closed()) {
            *cached = None;
            let mut db = Client::connect(url, NoTls).context("connecting to metadata database")?;
            db.batch_execute("SET jit = off; SET plan_cache_mode = force_generic_plan;")
                .context("configuring metadata query planner")?;
            let statements = [
                db.prepare(METADATA_SQL)?,
                db.prepare(METADATA_ROUTE_SQL)?,
                db.prepare(METADATA_AGENCY_SQL)?,
                db.prepare(METADATA_PATTERN_SQL)?,
                db.prepare(METADATA_DIRECTION_SQL)?,
                db.prepare(METADATA_COLOR_SQL)?,
                db.prepare(METADATA_TIMING_SQL)?,
                db.prepare(METADATA_SHAPE_SQL)?,
            ];
            *cached = Some((url.to_owned(), db, statements));
        }
        let connect_ms = connecting.elapsed().as_secs_f64() * 1000.0;
        let (result, public_ms, timing_ms, shape_ms, decode_ms) = {
            let (_, db, statements) = cached.as_mut().unwrap();
            let fetched = (|| -> Result<_> {
                let public_start = Instant::now();
                let mut tx = db.build_transaction()
                    .isolation_level(postgres::IsolationLevel::RepeatableRead)
                    .read_only(true)
                    .start()?;
                let configured = catenary::maple_store::configured_native_feeds();
                let key_feeds = keys.iter().map(|k|k.feed.clone()).collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
                let source_rows = tx.query("SELECT s.onestop_feed_id,s.attempt_id,s.source_id,r.manifest_digest FROM gtfs.source_registry s LEFT JOIN gtfs.maple_trip_retirement r USING(source_id) WHERE s.onestop_feed_id=ANY($1)", &[&key_feeds])?;
                let mut registered = BTreeSet::new();
                let mut retired = HashMap::new();
                for row in source_rows {
                    let feed: String = row.get(0);
                    registered.insert(feed.clone());
                    if let Some(digest)=row.get::<_,Option<String>>(3) {
                        retired.insert((feed,row.get::<_,String>(1)),(row.get::<_,i32>(2),digest));
                    }
                }
                let mut native = BTreeMap::new();
                let mut generations = HashMap::new();
                let mut disk_trips = HashMap::new();
                for key in keys {
                    let identity=(key.feed.clone(),key.attempt.clone(),key.trip.clone());
                    if configured.contains(&key.feed) && !registered.contains(&key.feed) {
                        let generation_key=(key.feed.clone(),key.attempt.clone());
                        if !generations.contains_key(&generation_key) {
                            let g=catenary::maple_store::open_native_generation(&key.feed,&key.attempt,chateau)?.context("native timetable generation unavailable")?;
                            generations.insert(generation_key.clone(),g);
                        }
                        native.insert(identity,native_trip_info(&generations[&generation_key],key,detailed,include_timing)?);
                    } else if let Some((source_id,digest))=retired.get(&(key.feed.clone(),key.attempt.clone())) {
                        let t=catenary::maple_store::retired_trips_by_id(&key.feed,&key.attempt,chateau,*source_id,digest,&[key.trip.as_str()])?
                            .into_iter().next().context("retired timetable trip missing")?;
                        disk_trips.insert(identity,t);
                    }
                }
                let trip_ids = keys.iter().filter(|k|!native.contains_key(&(k.feed.clone(),k.attempt.clone(),k.trip.clone())))
                    .map(|k| k.trip.clone()).collect::<BTreeSet<_>>();
                let trips = public_rows(&mut tx, &statements[0], chateau, &trip_ids)
                    .context("trips")?;
                let disk_trip = |k: &TripKey| disk_trips.get(&(k.feed.clone(),k.attempt.clone(),k.trip.clone()));
                let route_for = |k: &TripKey| if k.route.is_empty() {
                    disk_trip(k).map(|t|t.route_id.clone()).unwrap_or_else(||selected_route(k,trips.get(&k.trip)))
                } else { k.route.clone() };
                let pattern_for = |k: &TripKey| disk_trip(k).map(|t|t.itinerary_pattern_id.clone())
                    .or_else(||optional_column(trips.get(&k.trip),3));
                let route_ids = keys.iter()
                    .filter(|k|!native.contains_key(&(k.feed.clone(),k.attempt.clone(),k.trip.clone())))
                    .map(|k|route_for(k))
                    .filter(|id| !id.is_empty()).collect::<BTreeSet<_>>();
                let routes = public_rows(&mut tx, &statements[1], chateau, &route_ids)
                    .context("routes")?;
                let agency_ids = routes.values()
                    .filter_map(|r| r.get::<_, Option<String>>(3)).collect::<BTreeSet<_>>();
                let agencies = public_rows(&mut tx, &statements[2], chateau, &agency_ids)
                    .context("agencies")?;
                let pattern_ids = keys.iter().filter_map(|k|pattern_for(k)).collect::<BTreeSet<_>>();
                let patterns = public_rows(&mut tx, &statements[3], chateau, &pattern_ids)
                    .context("itinerary metadata")?;

                // For the first snapshot (and any non-detailed response), skip
                // direction and shape reads whenever both route colours are
                // already valid. Fetch fallback colours otherwise, even on WS.
                let shape_patterns = keys.iter().filter_map(|key| {
                    if native.contains_key(&(key.feed.clone(),key.attempt.clone(),key.trip.clone())) { return None; }
                    let route = routes.get(&route_for(key));
                    if !detailed && !needs_shape_colors(route) {
                        return None;
                    }
                    let id: String = pattern_for(key)?;
                    patterns.get(&id)
                }).collect::<Vec<_>>();
                let direction_ids = shape_patterns.iter()
                    .filter_map(|r| r.get::<_, Option<String>>(4)).collect::<BTreeSet<_>>();
                let directions = public_rows(&mut tx, &statements[4], chateau, &direction_ids)
                    .context("direction metadata")?;
                let public_ms = public_start.elapsed().as_secs_f64() * 1000.0;

                let shape_start = Instant::now();
                let shape_pairs: BTreeSet<(Option<String>, Option<String>)> = shape_patterns.iter()
                    .map(|pattern| {
                        let direction_id: Option<String> = pattern.get(4);
                        let direction = direction_id.as_ref().and_then(|id| directions.get(id));
                        (pattern.get::<_, Option<String>>(3), optional_column(direction, 1))
                    })
                    .filter(|pair| pair.0.is_some() || pair.1.is_some())
                    .collect();
                type ShapeMetadata = (Option<String>, Option<String>, Option<Vec<[f64; 2]>>);
                let mut shapes: HashMap<String, ShapeMetadata> = HashMap::new();
                if detailed && !shape_pairs.is_empty() {
                    let primary: Vec<_> = shape_pairs.iter().map(|p| p.0.as_deref()).collect();
                    let fallback: Vec<_> = shape_pairs.iter().map(|p| p.1.as_deref()).collect();
                    // Keep the existing geometry-selection query: it avoids
                    // serializing a redundant direction fallback geometry.
                    for row in tx.query(&statements[7], &[&chateau, &primary, &fallback, &true])? {
                        let geometry: Option<String> = row.get(3);
                        shapes.insert(row.get(0), (
                            row.get(1), row.get(2),
                            geometry.map(|s| parse_linestring(&s).unwrap_or_default()),
                        ));
                    }
                } else if !shape_pairs.is_empty() {
                    let ids = shape_pairs.iter().flat_map(|p| [p.0.as_ref(), p.1.as_ref()])
                        .flatten().cloned().collect::<BTreeSet<_>>();
                    for (id, row) in public_rows(&mut tx, &statements[5], chateau, &ids)? {
                        shapes.insert(id, (row.get(1), row.get(2), None));
                    }
                }
                let shape_ms = shape_start.elapsed().as_secs_f64() * 1000.0;

                // First snapshot needs display metadata, not stop sequence,
                // service-instance reconstruction or timing payloads.
                let timing_start = Instant::now();
                let mut timing_by_pattern = HashMap::<String, (Vec<i64>, Option<i32>)>::new();
                if include_timing && !pattern_ids.is_empty() {
                    let ids: Vec<_> = pattern_ids.iter().map(String::as_str).collect();
                    for row in tx.query(&statements[6], &[&chateau, &ids])? {
                        timing_by_pattern.insert(row.get(0), (row.get(1), row.get(2)));
                    }
                }
                tx.commit()?;
                let timing_ms = timing_start.elapsed().as_secs_f64() * 1000.0;

                let decoding = Instant::now();
                let mut result = BTreeMap::new();
                for key in keys {
                    let identity=(key.feed.clone(),key.attempt.clone(),key.trip.clone());
                    if let Some(info)=native.remove(&identity) { result.insert(identity,info); continue; }
                    let trip = trips.get(&key.trip);
                    let snapshot = disk_trip(key);
                    let route_id = route_for(key);
                    let route = routes.get(&route_id);
                    let agency_id: Option<String> = optional_column(route, 3);
                    let agency = agency_id.as_ref().and_then(|id| agencies.get(id));
                    let pattern_id: Option<String> = pattern_for(key);
                    let pattern = pattern_id.as_ref().and_then(|id| patterns.get(id));
                    let direction_id: Option<String> = optional_column(pattern, 4);
                    let direction = direction_id.as_ref().and_then(|id| directions.get(id));
                    let primary_id: Option<String> = optional_column(pattern, 3);
                    let fallback_id: Option<String> = optional_column(direction, 1);
                    let primary = primary_id.as_ref().and_then(|id| shapes.get(id));
                    let fallback = fallback_id.as_ref().and_then(|id| shapes.get(id));
                    let color: Option<String> = optional_column(route, 4);
                    let text_color: Option<String> = optional_column(route, 5);
                    let shape = primary.and_then(|s| s.2.as_ref())
                        .or_else(|| fallback.and_then(|s| s.2.as_ref()))
                        .cloned().unwrap_or_default();
                    let (stop_sequences, first_departure_offset) = pattern_id.as_ref()
                        .and_then(|k| timing_by_pattern.get(k)).cloned().unwrap_or_default();
                    result.insert((key.feed.clone(), key.attempt.clone(), key.trip.clone()), TripInfo {
                        chateau: None,
                        id: key.trip.clone(),
                        route_id,
                        short_name: optional_column(route, 1),
                        long_name: optional_column(route, 2),
                        trip_short_name: match snapshot { Some(t) => t.trip_short_name.as_ref().map(|s|s.to_string()), None => optional_column(trip,2) },
                        headsign: optional_column(pattern, 1),
                        agency_id,
                        agency_name: optional_column(agency, 1),
                        agency_url: optional_column(agency, 2),
                        route_color: first_normalized_color(&[
                            color.as_deref(), primary.and_then(|s| s.0.as_deref()),
                            fallback.and_then(|s| s.0.as_deref()),
                        ]),
                        route_text_color: first_normalized_color(&[
                            text_color.as_deref(), primary.and_then(|s| s.1.as_deref()),
                            fallback.and_then(|s| s.1.as_deref()),
                        ]),
                        route_type: optional_column(route, 6),
                        direction_id: match snapshot { Some(t) => t.direction_id, None => optional_column(trip,4) },
                        shape,
                        timezone: optional_column(pattern, 2),
                        start_time: match snapshot { Some(t) => Some(i64::from(t.start_time)), None => optional_column(trip,5) },
                        has_frequencies: match snapshot { Some(t) => t.has_frequencies, None => optional_column(trip,6).unwrap_or(false) },
                        frequencies: match snapshot { Some(t) => t.frequencies.clone(), None => optional_column(trip,7) },
                        stop_sequences,
                        first_departure_offset,
                    });
                }
                let decode_ms = decoding.elapsed().as_secs_f64() * 1000.0;
                Ok((result, public_ms, timing_ms, shape_ms, decode_ms))
            })();
            match fetched {
                Ok(result) => result,
                Err(e) => {
                    *cached = None;
                    return Err(e);
                }
            }
        };
        let queue_ms = started.duration_since(queued_at).as_secs_f64() * 1000.0;
        let query_ms = public_ms + timing_ms + shape_ms;
        if queue_ms + connect_ms + query_ms + decode_ms >= 100.0 {
            eprintln!(
                "Edelweiss slow metadata: chateau={chateau} trips={} detailed={detailed} include_timing={include_timing} queue_ms={queue_ms:.1} connect_ms={connect_ms:.1} query_ms={query_ms:.1} public_ms={public_ms:.1} timing_ms={timing_ms:.1} shape_ms={shape_ms:.1} decode_ms={decode_ms:.1}",
                keys.len()
            );
        }
        Ok(result)
    })
}

/// Accept only valid GTFS hex colours; return canonical CSS colours for clients.
/// Never turn malformed input into an arbitrary (and misleading) route colour.
fn normalize_color(value: &str) -> Option<String> {
    let value = value.trim();
    let value = value.strip_prefix('#').unwrap_or(value);
    if !matches!(value.len(), 3 | 6) || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let hex = if value.len() == 3 {
        value.chars().flat_map(|ch| [ch, ch]).collect::<String>()
    } else {
        value.to_owned()
    };
    Some(format!("#{}", hex.to_ascii_uppercase()))
}

fn first_normalized_color(candidates: &[Option<&str>]) -> Option<String> {
    candidates
        .iter()
        .filter_map(|value| *value)
        .find_map(normalize_color)
}

fn parse_linestring(s: &str) -> Option<Vec<[f64; 2]>> {
    let obj: Value = serde_json::from_str(s).ok()?;
    if obj["type"] != "LineString" {
        return None;
    }
    let mut out = Vec::new();
    for p in obj["coordinates"].as_array()? {
        let x = p.get(0)?.as_f64()?;
        let y = p.get(1)?.as_f64()?;
        if !x.is_finite() || !y.is_finite() {
            return None;
        }
        out.push([x, y]);
    }
    (out.len() >= 2).then_some(out)
}

fn projection(poly: &[[f64; 2]], point: [f64; 2], start: usize) -> Option<(usize, f64, [f64; 2])> {
    let lat_scale = point[1].to_radians().cos().abs().max(0.01);
    let mut best: Option<(f64, usize, f64, [f64; 2])> = None;
    for i in start..poly.len().saturating_sub(1) {
        let a = poly[i];
        let b = poly[i + 1];
        let dx = (b[0] - a[0]) * lat_scale;
        let dy = b[1] - a[1];
        let px = (point[0] - a[0]) * lat_scale;
        let py = point[1] - a[1];
        let denom = dx * dx + dy * dy;
        let t = if denom > 0.0 {
            ((px * dx + py * dy) / denom).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let projected = [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t];
        let distance =
            ((projected[0] - point[0]) * lat_scale).powi(2) + (projected[1] - point[1]).powi(2);
        if best.as_ref().is_none_or(|v| distance < v.0) {
            best = Some((distance, i, t, projected));
        }
    }
    best.map(|(_, i, t, p)| (i, t, p))
}

/// Project boarding and alighting points to the actual shape, retaining its
/// intermediate vertices instead of connecting stops by straight lines.
fn clipped_shape_forward(poly: &[[f64; 2]], from: [f64; 2], to: [f64; 2]) -> Vec<[f64; 2]> {
    let Some((a, at, pa)) = projection(poly, from, 0) else {
        return Vec::new();
    };
    let Some((b, bt, pb)) = projection(poly, to, a) else {
        return Vec::new();
    };
    if b == a && bt < at {
        return Vec::new();
    }
    let mut result = vec![pa];
    for coord in poly.iter().take(b + 1).skip(a + 1) {
        if result.last() != Some(coord) {
            result.push(*coord);
        }
    }
    if result.last() != Some(&pb) {
        result.push(pb);
    }
    result
}

/// Shapes are usually encoded in increasing stop order, but a GTFS shape can
/// be stored in the opposite direction. Only use the actual shape vertices;
/// never replace a missing rail/bus shape with a straight-line guess.
fn clipped_shape(poly: &[[f64; 2]], from: [f64; 2], to: [f64; 2]) -> Vec<[f64; 2]> {
    let forward = clipped_shape_forward(poly, from, to);
    if forward.len() >= 2 && forward.first() != forward.last() {
        return forward;
    }
    let reverse: Vec<_> = poly.iter().rev().copied().collect();
    clipped_shape_forward(&reverse, from, to)
}

fn polyline(points: &[[f64; 2]]) -> Value {
    let mut output = String::new();
    let mut last_lat = 0_i64;
    let mut last_lon = 0_i64;
    for &[lon, lat] in points {
        let y = (lat * 1_000_000.0).round() as i64;
        let x = (lon * 1_000_000.0).round() as i64;
        for delta in [y - last_lat, x - last_lon] {
            let mut bits = if delta < 0 {
                (!(delta << 1)) as u64
            } else {
                (delta << 1) as u64
            };
            while bits >= 0x20 {
                output.push(char::from_u32(((0x20 | (bits & 0x1f)) + 63) as u32).unwrap());
                bits >>= 5;
            }
            output.push(char::from_u32((bits + 63) as u32).unwrap());
        }
        last_lat = y;
        last_lon = x;
    }
    json!({"points":output,"precision":6,"length":points.len()})
}

fn timestamp(seconds: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp(seconds, 0)
        .map(|t| t.to_rfc3339())
        .unwrap_or_default()
}
fn location(tt: &ZeroCopyTimetable<'_>, stop: u32) -> Option<[f64; 2]> {
    let c = tt.coordinates().get(stop as usize)?;
    Some([f64::from(c.lon), f64::from(c.lat)])
}
/// Resolve civil time at the stop, independently of the trip's service timezone.
/// Existing timetable files contain coordinates but no per-location timezone index.
fn point_timezone(lon: f64, lat: f64) -> Option<&'static str> {
    static FINDER: OnceLock<tzf_rs::DefaultFinder> = OnceLock::new();
    if !lon.is_finite()
        || !lat.is_finite()
        || !(-180.0..=180.0).contains(&lon)
        || !(-90.0..=90.0).contains(&lat)
    {
        return None;
    }
    let name = FINDER
        .get_or_init(tzf_rs::DefaultFinder::new)
        .get_tz_name(lon, lat);
    (!name.is_empty()).then_some(name)
}

fn place(tt: &ZeroCopyTimetable<'_>, stop: u32) -> Value {
    let index = stop as usize;
    let point = location(tt, stop).unwrap_or([0.0, 0.0]);
    let name = tt
        .location_name()
        .get(index)
        .and_then(|s| tt.get_string(*s))
        .unwrap_or("");
    let stop_id = tt
        .location_id()
        .get(index)
        .and_then(|s| tt.get_string(*s))
        .unwrap_or("");
    let timezone = location(tt, stop).and_then(|p| point_timezone(p[0], p[1]));
    json!({"name":name,"stopId":stop_id,"stopIndex":stop,"lat":point[1],"lon":point[0],"timezone":timezone})
}
fn coordinate_place(point: Coordinates, name: &str) -> Value {
    json!({"name": name,"lat":point.lat,"lon":point.lon,"timezone":point_timezone(point.lon, point.lat)})
}

/// A response-local cache avoids rerouting identical selected street legs.
/// IDs, graph region, speeds, direction and budget all affect path selection.
fn street_path_key(
    region: &str,
    from: [f64; 2],
    to: [f64; 2],
    origin: Option<LocationIdx>,
    destination: Option<LocationIdx>,
    budget: u32,
    mode: &str,
    pedestrian_speed: f32,
    cycling_speed: f32,
) -> Result<String> {
    Ok(serde_json::to_string(&(
        region,
        from,
        to,
        origin.map(|s| s.0),
        destination.map(|s| s.0),
        budget.clamp(1, 3600),
        mode,
        pedestrian_speed.to_bits(),
        cycling_speed.to_bits(),
    ))?)
}

fn street_path(
    geometry_cache: &mut HashMap<String, Vec<[f64; 2]>>,
    osr: &NativeOsr,
    tt: &ZeroCopyTimetable<'_>,
    platform_stops: &[catenary::routing_common::route_manager::PlatformStopMeta],
    region: &str,
    from: [f64; 2],
    to: [f64; 2],
    origin_stop: Option<LocationIdx>,
    destination_stop: Option<LocationIdx>,
    budget: u32,
    mode: &str,
    pedestrian_speed: f32,
    cycling_speed: f32,
) -> Result<Vec<[f64; 2]>> {
    let key = street_path_key(
        region,
        from,
        to,
        origin_stop,
        destination_stop,
        budget,
        mode,
        pedestrian_speed,
        cycling_speed,
    )?;
    if let Some(geometry) = geometry_cache.get(&key) {
        return Ok(geometry.clone());
    }
    let origin = StreetEndpoint {
        point: Coordinates {
            lat: from[1],
            lon: from[0],
        },
        stop: origin_stop,
    };
    let destination = StreetEndpoint {
        point: Coordinates {
            lat: to[1],
            lon: to[0],
        },
        stop: destination_stop,
    };
    let profile = match mode {
        "WALK" => osr_ffi::Profile::Foot,
        "BIKE" => osr_ffi::Profile::BikeFast,
        _ => anyhow::bail!("unsupported street geometry mode"),
    };
    let paths = osr.route(
        region,
        tt,
        platform_stops,
        origin,
        &[destination],
        profile,
        0,
        budget.clamp(1, 3600),
        pedestrian_speed,
        cycling_speed,
        true,
    )?;
    let coordinates = paths
        .first()
        .map(|path| path_geometry(origin.point, destination.point, path))
        .unwrap_or_default();
    geometry_cache.insert(key, coordinates.clone());
    Ok(coordinates)
}

fn stop_index(location: &Value) -> Option<LocationIdx> {
    u32::try_from(location.get("stopIndex")?.as_u64()?)
        .ok()
        .map(LocationIdx)
}

fn street_leg(
    geometry_cache: &mut HashMap<String, Vec<[f64; 2]>>,
    osr: &NativeOsr,
    region: &str,
    from: Value,
    to: Value,
    tt: &ZeroCopyTimetable<'_>,
    platform_stops: &[catenary::routing_common::route_manager::PlatformStopMeta],
    start: i64,
    seconds: u32,
    detailed: bool,
    mode: &str,
    pedestrian_speed: f32,
    cycling_speed: f32,
) -> Result<Value> {
    let first = [
        from["lon"].as_f64().unwrap_or_default(),
        from["lat"].as_f64().unwrap_or_default(),
    ];
    let last = [
        to["lon"].as_f64().unwrap_or_default(),
        to["lat"].as_f64().unwrap_or_default(),
    ];
    let coordinates = if detailed {
        street_path(
            geometry_cache,
            osr,
            tt,
            platform_stops,
            region,
            first,
            last,
            stop_index(&from),
            stop_index(&to),
            seconds.saturating_add(900),
            mode,
            pedestrian_speed,
            cycling_speed,
        )?
    } else {
        Vec::new()
    };
    let end = start + i64::from(seconds);
    Ok(json!({
        "mode":mode,"from":from,"to":to,"duration":seconds,
        "startTime":timestamp(start),"endTime":timestamp(end),
        "scheduledStartTime":timestamp(start),"scheduledEndTime":timestamp(end),
        "realTime":false,"scheduled":true,"cancelled":false,
        "legGeometry":polyline(&coordinates)
    }))
}

fn trip_info_for_key(
    info: &BTreeMap<(String, String, String), TripInfo>,
    key: Option<TripKey>,
) -> TripInfo {
    let Some(key) = key else {
        return TripInfo::default();
    };
    let mut result = info
        .get(&(key.feed, key.attempt, key.trip.clone()))
        .cloned()
        .unwrap_or_default();
    // The timetable remains authoritative even if PostgreSQL trip metadata is missing.
    result.chateau = Some(key.chateau);
    result.id = key.trip;
    result
}

fn trip_info(
    tt: &ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    info: &BTreeMap<(String, String, String), TripInfo>,
    transport: u32,
) -> TripInfo {
    trip_info_for_key(info, ride_identity(tt, index, transport))
}

/// The compiled timetable remains usable when PostgreSQL no longer contains
/// the exact GTFS import attempt used for a routed trip.
fn timetable_route_id<'a>(
    tt: &'a ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    transport: u32,
) -> Option<&'a str> {
    let trip = index.trip_for_transport(transport)?;
    let route_idx = tt.trip_public_route_ids().get(trip)?;
    let record = tt.route_ids().get(route_idx.idx())?;
    tt.get_string(record.id)
}

/// Never collapse a known transit class into "TRANSIT" just because a metadata
/// database join did not return the original route type.
fn transit_mode(route_type: Option<i16>, compiled_class: Option<u8>) -> &'static str {
    match route_type {
        Some(0) => return "TRAM",
        Some(1) => return "SUBWAY",
        Some(2) => return "RAIL",
        Some(3) => return "BUS",
        Some(4) => return "FERRY",
        Some(7) => return "FUNICULAR",
        _ => {}
    }
    match compiled_class {
        Some(c) if c == Clasz::Subway as u8 => "SUBWAY",
        Some(c) if c == Clasz::Tram as u8 => "TRAM",
        Some(c) if c == Clasz::Bus as u8 || c == Clasz::Coach as u8 => "BUS",
        Some(c) if c == Clasz::Ship as u8 => "FERRY",
        Some(c) if c == Clasz::Funicular as u8 => "FUNICULAR",
        Some(c)
            if matches!(c, x if x == Clasz::HighSpeed as u8
            || x == Clasz::LongDistance as u8 || x == Clasz::Night as u8
            || x == Clasz::Regional as u8 || x == Clasz::Suburban as u8) =>
        {
            "RAIL"
        }
        _ => "TRANSIT",
    }
}

/// Recover the GTFS service date using its noon-minus-12-hours anchor.
/// A UTC timetable day is the day of the first departure, not the service date.
fn trip_instance(meta: &TripInfo, first_departure: i64) -> Option<(String, String)> {
    let tz = catenary::time_compat::Tz::from_str_insensitive(meta.timezone.as_deref()?).ok()?;
    let offset = i64::from(meta.first_departure_offset?);
    let starts: Box<dyn Iterator<Item = i64>> = if meta.has_frequencies {
        let data = catenary::gtfs_schedule_protobuf::GtfsFrequenciesProto::decode(
            meta.frequencies.as_deref()?,
        )
        .ok()?;
        Box::new(
            data.frequencies
                .into_iter()
                .filter(|w| w.headway_secs > 0)
                .flat_map(move |w| {
                    (u64::from(w.start_time)..u64::from(w.end_time))
                        .step_by(w.headway_secs as usize)
                        .map(move |t| t as i64 - offset)
                }),
        )
    } else {
        Box::new(std::iter::once(meta.start_time?))
    };
    for start in starts {
        let anchor = first_departure.checked_sub(start)?.checked_sub(offset)?;
        let noon = chrono::DateTime::<Utc>::from_timestamp(anchor.checked_add(43_200)?, 0)?
            .with_timezone(&tz);
        let date = noon.date_naive();
        let expected = tz
            .from_local_datetime(&date.and_hms_opt(12, 0, 0)?)
            .single()?
            .timestamp()
            - 43_200;
        if expected == anchor && start >= 0 {
            return Some((
                date.format("%Y%m%d").to_string(),
                format!(
                    "{:02}:{:02}:{:02}",
                    start / 3600,
                    start / 60 % 60,
                    start % 60
                ),
            ));
        }
    }
    None
}

fn gtfs_trip_id_from_external(external: &str) -> Option<&str> {
    let (length, rest) = external.split_once(':')?;
    let n = length.parse::<usize>().ok()?;
    rest.get(..n)
}

/// Catenary's added-trip instance key length-prefixes GTFS trip_id and
/// start_time, avoiding ambiguous colons or reused trip IDs across instances.
fn gtfs_start_time_from_external(external: &str) -> Option<&str> {
    let (length, rest) = external.split_once(':')?;
    let trip_len = length.parse::<usize>().ok()?;
    let after_trip = rest.get(trip_len..)?;
    let (time_length, after_length) = after_trip.split_once(':')?;
    let time_len = time_length.parse::<usize>().ok()?;
    (time_len != 0)
        .then(|| after_length.get(..time_len))
        .flatten()
}

/// Serialize realtime legs without indexing static arrays at sentinel values.
/// All stop and event lookups go through exactly the Arc pinned by PONG.
/// For a dynamic detour pattern, never draw the old GTFS shape as though the
/// vehicle still followed the original geometry.
fn realtime_transit_leg(
    tt: &ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    info: &BTreeMap<(String, String, String), TripInfo>,
    snapshot: &RegionRealtimeSnapshot,
    ride: &Leg,
    detailed: bool,
) -> Result<Value> {
    let Leg::Ride {
        from_stop,
        to_stop,
        route,
        transport,
        board_stop_index,
        alight_stop_index,
        departure_unix_seconds,
        arrival_unix_seconds,
        realtime: Some(rt),
        ..
    } = ride
    else {
        unreachable!()
    };
    anyhow::ensure!(
        snapshot.publication_seq == rt.publication_seq,
        "realtime journey references an obsolete region revision"
    );
    let run = snapshot.run(rt.run).context("missing realtime run")?;
    let stops = snapshot
        .stops(tt, rt.pattern)
        .context("missing realtime stop pattern")?;
    let original = run.original;
    // Event occurrence index is shared with static GTFS only when no stops
    // were inserted/deleted. Until a full occurrence mapping is available,
    // withhold TimetabledTime for changed-length patterns rather than pairing
    // it with a different physical stop.
    let aligned_original = original.filter(|o| {
        tt.transport_route()
            .get(o.transport as usize)
            .is_some_and(|r| tt.stops_on(*r).len() == stops.len())
    });
    let mut meta = original
        .map(|o| trip_info(tt, index, info, o.transport))
        .unwrap_or_default();
    if meta.route_id.is_empty() && original.is_some() {
        meta.route_id = timetable_route_id(tt, index, *transport)
            .unwrap_or_default()
            .to_owned();
    }
    let chateau = snapshot
        .chateaux
        .get(rt.run.chateau_slot as usize)
        .map(|shard| shard.chateau.as_str())
        .unwrap_or_default();
    if meta.id.is_empty() {
        meta.id = run
            .external_id
            .as_deref()
            .and_then(gtfs_trip_id_from_external)
            .unwrap_or_default()
            .to_owned();
    }
    meta.chateau = Some(chateau.to_owned());
    let from = place(tt, *from_stop);
    let to = place(tt, *to_stop);
    let events = |pos: usize, arrival: bool| {
        if arrival && pos == 0 {
            return None;
        }
        if !arrival && pos + 1 >= stops.len() {
            return None;
        }
        let slot = if arrival { pos * 2 - 1 } else { pos * 2 };
        snapshot.run_event_time(rt.run, slot)
    };
    let scheduled = |pos: usize, arrival: bool| {
        if arrival && pos == 0 {
            return None;
        }
        if !arrival && pos + 1 >= stops.len() {
            return None;
        }
        let slot = if arrival { pos * 2 - 1 } else { pos * 2 };
        aligned_original
            .and_then(|o| scheduled_event_unix(tt, TransportIdx(o.transport), DayIdx(o.day), slot))
    };
    let intermediates = if board_stop_index < alight_stop_index {
        ((*board_stop_index + 1)..*alight_stop_index)
            .filter_map(|pos| {
                let stop = stops.get(pos)?;
                let mut item = place(tt, stop.location().0);
                if let Some(time) = events(pos, true) {
                    item["arrival"] = json!(timestamp(time));
                }
                if let Some(time) = events(pos, false) {
                    item["departure"] = json!(timestamp(time));
                }
                if let Some(time) = scheduled(pos, true) {
                    item["scheduledArrival"] = json!(timestamp(time));
                }
                if let Some(time) = scheduled(pos, false) {
                    item["scheduledDeparture"] = json!(timestamp(time));
                }
                item["skipped"] = json!(
                    snapshot
                        .run_metadata(rt.run)
                        .is_some_and(|m| m.stop_change(pos).is_some_and(|c| c.skipped))
                );
                item["boardingAllowed"] = json!(stop.outbound());
                item["alightingAllowed"] = json!(stop.inbound());
                Some(item)
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let static_pattern = original
        .and_then(|o| tt.transport_route().get(o.transport as usize))
        .map(|r| tt.stops_on(*r));
    let shape_unchanged = static_pattern.is_some_and(|static_stops| {
        static_stops.len() == stops.len()
            && static_stops
                .iter()
                .zip(stops)
                .all(|(a, b)| a.location() == b.location())
    });
    let shape = if detailed && shape_unchanged {
        match (location(tt, *from_stop), location(tt, *to_stop)) {
            (Some(a), Some(b)) => clipped_shape(&meta.shape, a, b),
            _ => Vec::new(),
        }
    } else {
        Vec::new()
    };
    let start = *departure_unix_seconds;
    let end = *arrival_unix_seconds;
    let first_scheduled = original
        .and_then(|o| scheduled_event_unix(tt, TransportIdx(o.transport), DayIdx(o.day), 0));
    let instance = first_scheduled.and_then(|first| trip_instance(&meta, first));
    let realtime_start_time = run
        .external_id
        .as_deref()
        .and_then(gtfs_start_time_from_external);
    let gtfs_date = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
        .and_then(|epoch| {
            epoch.checked_add_signed(chrono::Duration::days(i64::from(run.service_date)))
        })
        .map(|day| day.format("%Y%m%d").to_string());
    let event_status = |slot: usize| match snapshot.run_event_kind(rt.run, slot) {
        Some(RtEventKind::Timetabled) => "TIMETABLED",
        Some(RtEventKind::Estimated) => "ESTIMATED",
        Some(RtEventKind::Recorded) => "RECORDED",
        Some(RtEventKind::NoData) => "NO_DATA",
        None => "UNKNOWN",
    };
    let stop_changes = snapshot.run_metadata(rt.run);
    let deviation = original.is_some()
        && (!shape_unchanged
            || stop_changes.is_some_and(|m| {
                m.stops
                    .iter()
                    .any(|s| s.skipped || s.original_location.is_some())
            }));
    Ok(json!({
        "mode":transit_mode(meta.route_type, tt.route_clasz().get(*route as usize).copied()),
        "from":from,"to":to,
        "duration":end.saturating_sub(start),
        "startTime":timestamp(start),"endTime":timestamp(end),
        "scheduledStartTime":scheduled(*board_stop_index,false).map(timestamp),
        "scheduledEndTime":scheduled(*alight_stop_index,true).map(timestamp),
        "departureStatus":event_status(board_stop_index*2),
        "arrivalStatus":event_status(alight_stop_index*2-1),
        "realTime":true,"scheduled":original.is_some(),"cancelled":false,
        "deviation":deviation,
        "routeId":meta.route_id,"tripId":meta.id,
        "chateau":meta.chateau,
        "tripStartDate":instance.as_ref().map(|v| &v.0).or(gtfs_date.as_ref()),
        "tripStartTime":instance.as_ref().map(|v| v.1.as_str()).or(realtime_start_time),
        // Original GTFS stop_sequence numbers are not position-aligned
        // when a detour inserts or removes intermediate occurrences.
        "fromStopSequence":aligned_original.and_then(|_| meta.stop_sequences.get(*board_stop_index)),
        "toStopSequence":aligned_original.and_then(|_| meta.stop_sequences.get(*alight_stop_index)),
        "routeShortName":meta.short_name,"routeLongName":meta.long_name,
        "tripShortName":meta.trip_short_name,"headsign":meta.headsign,
        "routeColor":meta.route_color,"routeTextColor":meta.route_text_color,
        "routeType":meta.route_type,"agencyId":meta.agency_id,
        "agencyName":meta.agency_name,"agencyUrl":meta.agency_url,
        "directionId":meta.direction_id.map(|d|if d {"1"} else {"0"}),
        "intermediateStops":intermediates,
        "legGeometry":polyline(&shape),
        "realtimeSnapshotRevision":snapshot.publication_seq,
    }))
}

fn transit_leg(
    tt: &ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    info: &BTreeMap<(String, String, String), TripInfo>,
    ride: &Leg,
    detailed: bool,
    realtime: Option<&RegionRealtimeSnapshot>,
) -> Result<Value> {
    if let Leg::Ride {
        realtime: Some(rt), ..
    } = ride
    {
        let snapshot =
            realtime.context("RT ride cannot render without its pinned region snapshot")?;
        anyhow::ensure!(
            snapshot.publication_seq == rt.publication_seq,
            "RT ride references an obsolete region revision"
        );
        return realtime_transit_leg(tt, index, info, snapshot, ride, detailed);
    }
    let Leg::Ride {
        from_stop,
        to_stop,
        route,
        transport,
        service_day,
        board_stop_index,
        alight_stop_index,
        departure_unix_seconds,
        arrival_unix_seconds,
        ..
    } = ride
    else {
        unreachable!()
    };
    let mut meta = trip_info(tt, index, info, *transport);
    if meta.route_id.is_empty() {
        meta.route_id = timetable_route_id(tt, index, *transport)
            .unwrap_or_default()
            .to_owned();
    }
    let all = tt.stops_on(RouteIdx(*route));
    let from = place(tt, *from_stop);
    let to = place(tt, *to_stop);
    let shape = if detailed {
        match (location(tt, *from_stop), location(tt, *to_stop)) {
            (Some(a), Some(b)) => clipped_shape(&meta.shape, a, b),
            _ => Vec::new(),
        }
    } else {
        Vec::new()
    };
    let intermediate_stops: Vec<Value> = if board_stop_index < alight_stop_index {
        let first = (i64::from(tt.header().first_utc_day) + i64::from(*service_day)) * 86_400
            + i64::from(tt.transport_first_dep_offset()[*transport as usize].seconds());
        all.iter()
            .enumerate()
            .take(*alight_stop_index)
            .skip(*board_stop_index + 1)
            .map(|(position, stop)| {
                let mut p = place(tt, stop.location().0);
                if let Some(arrival) =
                    tt.event_time(RouteIdx(*route), TransportIdx(*transport), position, true)
                {
                    let t = timestamp(first + i64::from(arrival.seconds()));
                    p["arrival"] = json!(t);
                    p["scheduledArrival"] = json!(t);
                }
                if let Some(departure) =
                    tt.event_time(RouteIdx(*route), TransportIdx(*transport), position, false)
                {
                    let t = timestamp(first + i64::from(departure.seconds()));
                    p["departure"] = json!(t);
                    p["scheduledDeparture"] = json!(t);
                }
                p
            })
            .collect()
    } else {
        Vec::new()
    };
    let first_departure = (i64::from(tt.header().first_utc_day) + i64::from(*service_day)) * 86_400
        + i64::from(tt.transport_first_dep_offset()[*transport as usize].seconds());
    let instance = trip_instance(&meta, first_departure);
    let mode = transit_mode(
        meta.route_type,
        tt.route_clasz().get(*route as usize).copied(),
    );
    let start = *departure_unix_seconds;
    let end = *arrival_unix_seconds;
    Ok(json!({
        "mode":mode, "from":from,"to":to,
        "duration":end.saturating_sub(start),
        "startTime":timestamp(start),"endTime":timestamp(end),
        "scheduledStartTime":timestamp(start),"scheduledEndTime":timestamp(end),
        "realTime":false,"scheduled":true,"cancelled":false,
        "routeId":meta.route_id,"tripId":meta.id,
        "chateau":meta.chateau,
        "tripStartDate":instance.as_ref().map(|v| &v.0),
        "tripStartTime":instance.as_ref().map(|v| &v.1),
        "fromStopSequence":meta.stop_sequences.get(*board_stop_index),
        "toStopSequence":meta.stop_sequences.get(*alight_stop_index),
        "routeShortName":meta.short_name,"routeLongName":meta.long_name,
        "tripShortName":meta.trip_short_name,"headsign":meta.headsign,
        "routeColor":meta.route_color,"routeTextColor":meta.route_text_color,
        "routeType":meta.route_type,"agencyId":meta.agency_id,
        "agencyName":meta.agency_name,"agencyUrl":meta.agency_url,
        "directionId":meta.direction_id.map(|d|if d {"1"} else {"0"}),
        "intermediateStops":intermediate_stops,
        "legGeometry":polyline(&shape)
    }))
}

pub fn build(
    tt: &ZeroCopyTimetable<'_>,
    index: &MetadataIndex,
    platform_stops: &[catenary::routing_common::route_manager::PlatformStopMeta],
    realtime: Option<&RegionRealtimeSnapshot>,
    journeys: &[Journey],
    from: Coordinates,
    to: Coordinates,
    origin_osr_region: &str,
    destination_osr_region: &str,
    osr: &NativeOsr,
    database_url: Option<&str>,
    detailed: bool,
    include_timing: bool,
    access_mode: &str,
    egress_mode: &str,
    direct_mode: &str,
    pedestrian_speed: f32,
    cycling_speed: f32,
) -> Result<(Value, f64)> {
    let metadata_start = Instant::now();
    let info = metadata(tt, index, journeys, database_url, detailed, include_timing)?;
    let metadata_ms = metadata_start.elapsed().as_secs_f64() * 1000.0;
    let mut itineraries = Vec::new();
    let mut direct = Vec::new();
    let mut geometry_cache = HashMap::new();
    for journey in journeys {
        let mut cursor = journey.departure_unix_seconds;
        let mut previous = coordinate_place(from, "Origin");
        let mut legs = Vec::new();
        for leg in &journey.legs {
            match leg {
                Leg::Access { to_stop, seconds } => {
                    let end = place(tt, *to_stop);
                    legs.push(street_leg(
                        &mut geometry_cache,
                        osr,
                        origin_osr_region,
                        previous,
                        end.clone(),
                        tt,
                        platform_stops,
                        cursor,
                        *seconds,
                        detailed,
                        access_mode,
                        pedestrian_speed,
                        cycling_speed,
                    )?);
                    cursor += i64::from(*seconds);
                    previous = end;
                }
                Leg::Transfer {
                    from_stop,
                    to_stop,
                    seconds,
                } => {
                    let start = place(tt, *from_stop);
                    let end = place(tt, *to_stop);
                    legs.push(street_leg(
                        &mut geometry_cache,
                        osr,
                        origin_osr_region,
                        start,
                        end.clone(),
                        tt,
                        platform_stops,
                        cursor,
                        *seconds,
                        detailed,
                        "WALK",
                        pedestrian_speed,
                        cycling_speed,
                    )?);
                    cursor += i64::from(*seconds);
                    previous = end;
                }
                Leg::Ride {
                    to_stop,
                    arrival_unix_seconds,
                    ..
                } => {
                    legs.push(transit_leg(tt, index, &info, leg, detailed, realtime)?);
                    cursor = *arrival_unix_seconds;
                    previous = place(tt, *to_stop);
                }
                Leg::Egress { seconds, .. } => {
                    let destination = coordinate_place(to, "Destination");
                    legs.push(street_leg(
                        &mut geometry_cache,
                        osr,
                        destination_osr_region,
                        previous,
                        destination.clone(),
                        tt,
                        platform_stops,
                        cursor,
                        *seconds,
                        detailed,
                        egress_mode,
                        pedestrian_speed,
                        cycling_speed,
                    )?);
                    cursor += i64::from(*seconds);
                    previous = destination;
                }
                Leg::DirectWalk { seconds } => {
                    let destination = coordinate_place(to, "Destination");
                    legs.push(street_leg(
                        &mut geometry_cache,
                        osr,
                        origin_osr_region,
                        previous,
                        destination.clone(),
                        tt,
                        platform_stops,
                        cursor,
                        *seconds,
                        detailed,
                        direct_mode,
                        pedestrian_speed,
                        cycling_speed,
                    )?);
                    cursor += i64::from(*seconds);
                    previous = destination;
                }
            }
        }
        let value = json!({
            "duration":journey.arrival_unix_seconds-journey.departure_unix_seconds,
            "startTime":timestamp(journey.departure_unix_seconds),
            "endTime":timestamp(journey.arrival_unix_seconds),
            "transfers":journey.boardings.saturating_sub(1),
            "id":"",
            "legs":legs
        });
        if journey.boardings == 0 {
            direct.push(value)
        } else {
            itineraries.push(value)
        }
    }
    Ok((
        json!({
            "requestParameters":{}, "debugOutput":{},
            "from":coordinate_place(from,"Origin"),
            "to":coordinate_place(to,"Destination"),
            "direct":direct,"itineraries":itineraries,
            "previousPageCursor":"","nextPageCursor":""
        }),
        metadata_ms,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn added_realtime_leg_renders_without_any_static_transport() {
        use catenary::routing_common::raptor_query::RtRideRef;
        use catenary::routing_common::realtime_overlay::{
            RealtimeOverlayBuilder, RtPatternInput, RtRunInput,
        };
        use catenary::routing_common::realtime_region::{
            ChateauRealtimeShard, RegionRealtimeSnapshot, RegionRtPattern, RegionRtRun,
        };
        use catenary::routing_common::timetable::{Coordinate, PackedStop, TimetableOwned};
        use std::collections::BTreeSet;
        use std::sync::Arc;

        let mut owned = TimetableOwned::empty(20_000, 4);
        let source = owned.add_source("test", "feed", "attempt").unwrap();
        for id in ["Origin", "Destination"] {
            let name = owned.add_string(id).unwrap();
            owned.coordinates.push(Coordinate::default());
            owned.location_id.push(name);
            owned.location_name.push(name);
            owned.location_source.push(source);
            owned.location_parent.push(LocationIdx::INVALID);
            owned.location_type.push(1);
            owned.location_transfer_seconds.push(0);
            owned.location_routes_offsets.push(0);
            owned.footpaths_out_offsets.push(0);
            owned.footpaths_in_offsets.push(0);
        }
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let index = MetadataIndex::build(&tt).unwrap();
        let epoch = 20_000_i64 * 86_400;
        let mut builder = RealtimeOverlayBuilder::new_sparse(&tt, [1; 32], 1);
        builder
            .add_run(RtRunInput {
                source,
                original: None,
                service_date: 20_000,
                external_id: Some("7:trip:id8:25:00:31:20000".into()),
                pattern: RtPatternInput::Stops(vec![
                    PackedStop::new(LocationIdx(0), true, true, true, true).unwrap(),
                    PackedStop::new(LocationIdx(1), true, true, true, true).unwrap(),
                ]),
                event_times: vec![epoch + 301, epoch + 602],
                metadata: None,
            })
            .unwrap();
        let pattern = builder.finish().unwrap();
        let kind = pattern.runs[0].pattern;
        let snapshot = RegionRealtimeSnapshot::compose(
            &tt,
            [1; 32],
            1,
            &BTreeSet::from(["test".to_owned()]),
            vec![ChateauRealtimeShard {
                chateau: "test".into(),
                overlay: Arc::new(pattern),
            }],
        )
        .unwrap();
        let rt = RtRideRef {
            publication_seq: snapshot.publication_seq,
            run: RegionRtRun {
                chateau_slot: 0,
                run_index: 0,
            },
            pattern: RegionRtPattern {
                chateau_slot: 0,
                pattern: kind,
            },
        };
        let ride = Leg::Ride {
            from_stop: 0,
            to_stop: 1,
            route: u32::MAX,
            transport: u32::MAX,
            service_day: 0,
            board_stop_index: 0,
            alight_stop_index: 1,
            departure_unix_seconds: epoch + 301,
            arrival_unix_seconds: epoch + 602,
            realtime: Some(rt),
        };
        let value =
            realtime_transit_leg(&tt, &index, &BTreeMap::new(), &snapshot, &ride, false).unwrap();
        assert_eq!(value["realTime"], true);
        assert_eq!(value["scheduled"], false);
        assert_eq!(value["deviation"], false);
        assert_eq!(value["tripId"], "trip:id");
        assert_eq!(value["chateau"], "test");
        assert_eq!(value["tripStartTime"], "25:00:31");
        assert!(value["scheduledStartTime"].is_null());
        assert_eq!(value["startTime"], timestamp(epoch + 301));
    }

    #[test]
    fn added_gtfs_trip_identity_keeps_colons_and_long_start_times() {
        let encoded = format!("{}:{}{}:{}:{}", 7, "trip:id", 8, "25:00:31", 20_000);
        assert_eq!(gtfs_trip_id_from_external(&encoded), Some("trip:id"));
        assert_eq!(gtfs_start_time_from_external(&encoded), Some("25:00:31"));
        assert_eq!(gtfs_start_time_from_external("not-a-trip"), None);
    }

    fn instance_meta(start: i64, timezone: &str) -> TripInfo {
        TripInfo {
            start_time: Some(start),
            timezone: Some(timezone.into()),
            first_departure_offset: Some(120),
            ..TripInfo::default()
        }
    }

    #[test]
    fn trip_instance_preserves_overnight_service_date_and_first_stop_dwell() {
        let meta = instance_meta(25 * 3600, "America/Los_Angeles");
        // 01:02 PST on Nov 14 belongs to the Nov 13 service date.
        let first = chrono::DateTime::parse_from_rfc3339("2026-11-14T09:02:00Z")
            .unwrap()
            .timestamp();
        assert_eq!(
            trip_instance(&meta, first),
            Some(("20261113".into(), "25:00:00".into()))
        );
    }

    #[test]
    fn trip_instance_uses_gtfs_noon_anchor_on_both_dst_transitions() {
        let meta = instance_meta(3600, "America/Los_Angeles");
        // Noon-minus-12h is 23:00 on the spring transition and 01:00 in fall.
        for (first, date) in [
            ("2026-03-08T08:02:00Z", "20260308"),
            ("2026-11-01T09:02:00Z", "20261101"),
        ] {
            let first = chrono::DateTime::parse_from_rfc3339(first)
                .unwrap()
                .timestamp();
            assert_eq!(
                trip_instance(&meta, first),
                Some((date.into(), "01:00:00".into()))
            );
        }
    }

    #[test]
    fn frequency_instance_selects_exact_compiled_departure() {
        let mut meta = instance_meta(0, "Europe/London");
        meta.has_frequencies = true;
        meta.frequencies = Some(
            catenary::gtfs_schedule_protobuf::GtfsFrequenciesProto {
                frequencies: vec![catenary::gtfs_schedule_protobuf::GtfsFrequencyProto {
                    start_time: 25 * 3600,
                    end_time: 26 * 3600,
                    headway_secs: 600,
                    exact_times: Some(1),
                }],
            }
            .encode_to_vec(),
        );
        let first = chrono::DateTime::parse_from_rfc3339("2026-11-14T01:10:00Z")
            .unwrap()
            .timestamp();
        assert_eq!(
            trip_instance(&meta, first),
            Some(("20261113".into(), "25:08:00".into()))
        );
        assert_eq!(trip_instance(&TripInfo::default(), first), None);
    }
    #[test]
    fn places_transmit_local_iana_timezones() {
        assert_eq!(
            point_timezone(-118.2437, 34.0522),
            Some("America/Los_Angeles")
        );
        assert_eq!(point_timezone(-74.0060, 40.7128), Some("America/New_York"));
        let endpoint = coordinate_place(
            Coordinates {
                lat: 40.7128,
                lon: -74.0060,
            },
            "Destination",
        );
        assert_eq!(endpoint["timezone"], "America/New_York");
        assert_eq!(point_timezone(f64::NAN, 0.0), None);
    }

    #[test]
    fn street_geometry_cache_distinguishes_routing_parameters() {
        let key = |origin, budget, mode, speed| {
            street_path_key(
                "graph",
                [1.0, 2.0],
                [3.0, 4.0],
                origin,
                Some(LocationIdx(2)),
                budget,
                mode,
                1.2,
                speed,
            )
            .unwrap()
        };
        assert_eq!(
            key(Some(LocationIdx(1)), 900, "WALK", 4.0),
            key(Some(LocationIdx(1)), 900, "WALK", 4.0)
        );
        let baseline = key(Some(LocationIdx(1)), 900, "BIKE", 4.0);
        assert_ne!(baseline, key(None, 900, "BIKE", 4.0));
        assert_ne!(baseline, key(Some(LocationIdx(1)), 600, "BIKE", 4.0));
        assert_ne!(baseline, key(Some(LocationIdx(1)), 900, "WALK", 4.0));
        assert_ne!(baseline, key(Some(LocationIdx(1)), 900, "BIKE", 6.0));
    }

    #[test]
    fn metadata_lookups_do_not_filter_on_compiled_attempts() {
        for (sql, id) in [
            (METADATA_SQL, "trip_id"),
            (METADATA_ROUTE_SQL, "route_id"),
            (METADATA_AGENCY_SQL, "agency_id"),
            (METADATA_PATTERN_SQL, "itinerary_pattern_id"),
            (METADATA_DIRECTION_SQL, "direction_pattern_id"),
            (METADATA_COLOR_SQL, "shape_id"),
        ] {
            assert!(sql.contains(&format!("WHERE chateau = $1 AND {id} = ANY")));
            assert!(!sql.contains(" JOIN "));
            assert!(!sql.contains("MATERIALIZED"));
            assert!(!sql.contains("attempt_id ="));
            if sql == METADATA_SQL {
                assert!(sql.contains("FROM gtfs.trips_compressed t"));
                assert!(sql.contains("SELECT trip_id, route_id"));
                assert!(!sql.contains("source_id"));
                assert!(!sql.contains("source_registry"));
                assert!(!sql.contains("source_trips_compressed"));
            } else {
                assert!(!sql.contains("source_"));
            }
        }
        assert!(!METADATA_COLOR_SQL.contains("linestring"));
        assert!(METADATA_TIMING_SQL.contains("FROM gtfs.maple_v2_trip_major"));
        assert!(METADATA_TIMING_SQL.contains("FROM gtfs.maple_v2_stop_unified"));
        assert!(METADATA_TIMING_SQL.contains("FROM pattern_storage WHERE structure_id IS NULL"));
        assert!(METADATA_SHAPE_SQL.contains("s.chateau = $1 AND s.shape_id = k.id"));
    }

    #[test]
    fn metadata_batches_keep_chateaux_separate_and_preserve_source_keys() {
        let key = TripKey {
            chateau: "metro".into(),
            feed: "feed-one".into(),
            attempt: "compiled-old".into(),
            trip: "T".into(),
            route: "R".into(),
        };
        let mut second = key.clone();
        second.feed = "feed-two".into();
        let mut third = key.clone();
        third.chateau = "other-chateau".into();
        third.feed = "feed-three".into();
        let groups = group_metadata_keys([key, second, third]);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups["metro"].len(), 2);
        assert_eq!(groups["other-chateau"].len(), 1);
        assert_eq!(groups["metro"][0].feed, "feed-one");
        assert_eq!(groups["metro"][1].feed, "feed-two");
        assert_eq!(groups["metro"][0].attempt, "compiled-old");
    }

    #[test]
    fn missing_database_route_type_uses_compiled_timetable_class() {
        assert_eq!(transit_mode(None, Some(Clasz::Bus as u8)), "BUS");
        assert_eq!(transit_mode(None, Some(Clasz::Suburban as u8)), "RAIL");
        assert_eq!(transit_mode(None, Some(Clasz::Tram as u8)), "TRAM");
        assert_eq!(transit_mode(None, Some(Clasz::Subway as u8)), "SUBWAY");
        assert_eq!(transit_mode(None, Some(Clasz::Ship as u8)), "FERRY");
        assert_eq!(transit_mode(None, None), "TRANSIT");
        assert_eq!(transit_mode(Some(3), Some(Clasz::Regional as u8)), "BUS");
    }

    #[test]
    fn detailed_platform_endpoints_retain_timetable_identity() {
        let mut owned = catenary::routing_common::timetable::TimetableOwned::empty(0, 1);
        owned.add_source("test", "metro", "1").unwrap();
        owned
            .coordinates
            .push(catenary::routing_common::timetable::Coordinate {
                lat: 34.0354,
                lon: -118.4341,
            });
        let stop_id = owned.add_string("metro-e-platform").unwrap();
        let stop_name = owned.add_string("Expo / Sepulveda").unwrap();
        owned.location_id.push(stop_id);
        owned.location_name.push(stop_name);
        owned
            .location_source
            .push(catenary::routing_common::timetable::SourceIdx(0));
        owned.location_type.push(1);
        owned
            .location_parent
            .push(catenary::routing_common::timetable::LocationIdx::INVALID);
        owned.location_transfer_seconds.push(120);
        owned.location_routes_offsets.push(0);
        owned.footpaths_out_offsets.push(0);
        owned.footpaths_in_offsets.push(0);
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let location = place(&tt, 0);
        assert_eq!(location["timezone"], "America/Los_Angeles");
        let idx = stop_index(&location).unwrap();
        assert_eq!(idx, LocationIdx(0));
        let endpoint = StreetEndpoint::stop(&tt, idx).unwrap();
        assert_eq!(endpoint.point.lat, f64::from(tt.coordinates()[0].lat));
        assert_eq!(endpoint.point.lon, f64::from(tt.coordinates()[0].lon));
        assert_eq!(
            tt.get_string(tt.location_id()[idx.idx()]),
            Some("metro-e-platform")
        );
        assert!(stop_index(&coordinate_place(endpoint.point, "Origin")).is_none());
    }

    #[test]
    fn polyline_six_digit_encoding() {
        let encoded = polyline(&[[-120.2, 38.5], [-120.95, 40.7], [-126.453, 43.252]]);
        assert_eq!(encoded["precision"], 6);
        assert_eq!(encoded["length"], 3);
        assert!(encoded["points"].as_str().unwrap().len() > 10);
    }
    #[test]
    fn clipping_retains_curvature() {
        let shape = [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [2.0, 1.0]];
        let clipped = clipped_shape(&shape, [0.5, 0.0], [1.5, 1.0]);
        assert_eq!(
            clipped,
            vec![[0.5, 0.0], [1.0, 0.0], [1.0, 1.0], [1.5, 1.0]]
        );
    }

    #[test]
    fn reverse_direction_gtfs_geometry_remains_drawable() {
        let shape = [[2.0, 1.0], [1.0, 1.0], [1.0, 0.0], [0.0, 0.0]];
        let clipped = clipped_shape(&shape, [0.5, 0.0], [1.5, 1.0]);
        assert_eq!(
            clipped,
            vec![[0.5, 0.0], [1.0, 0.0], [1.0, 1.0], [1.5, 1.0]]
        );
    }

    #[test]
    fn transit_chateau_comes_from_timetable_source_even_without_db_metadata() {
        let key = TripKey {
            chateau: "nationalrailuk".into(),
            feed: "f-rail".into(),
            attempt: "attempt-1".into(),
            trip: "train-123".into(),
            route: "R".into(),
        };
        let missing = trip_info_for_key(&BTreeMap::new(), Some(key.clone()));
        assert_eq!(missing.chateau.as_deref(), Some("nationalrailuk"));
        assert_eq!(
            json!({"chateau":missing.chateau})["chateau"],
            "nationalrailuk"
        );
        assert!(missing.short_name.is_none());
        assert_eq!(missing.id, "train-123");

        let mut rows = BTreeMap::new();
        rows.insert(
            ("f-rail".into(), "attempt-1".into(), "train-123".into()),
            TripInfo {
                short_name: Some("London".into()),
                ..TripInfo::default()
            },
        );
        let resolved = trip_info_for_key(&rows, Some(key));
        assert_eq!(resolved.chateau.as_deref(), Some("nationalrailuk"));
        assert_eq!(resolved.short_name.as_deref(), Some("London"));
    }

    #[test]
    fn missing_source_identity_does_not_invent_chateau() {
        let result = trip_info_for_key(&BTreeMap::new(), None);
        assert_eq!(result.chateau, None);
        assert!(json!({"chateau":result.chateau})["chateau"].is_null());
    }
    #[test]
    fn postgres_route_colours_are_normalized_and_prefer_explicit_routes() {
        assert_eq!(normalize_color(" ff00aB "), Some("#FF00AB".into()));
        assert_eq!(normalize_color("#abc"), Some("#AABBCC".into()));
        assert_eq!(normalize_color("not a colour"), None);
        assert_eq!(normalize_color("12345"), None);
        assert_eq!(
            first_normalized_color(&[Some(" D9382E "), Some("112233")]),
            Some("#D9382E".into())
        );
        assert_eq!(
            first_normalized_color(&[Some("invalid"), Some("a1b2c3"), Some("000000")]),
            Some("#A1B2C3".into())
        );
        assert_eq!(first_normalized_color(&[None, Some(""), None]), None);
    }
}
