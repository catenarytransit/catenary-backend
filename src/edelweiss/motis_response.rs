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
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const METADATA_SQL: &str = r#"
WITH wanted AS MATERIALIZED (
    SELECT * FROM unnest($2::text[], $3::text[], $4::text[], $5::text[])
        AS w(feed, attempt, trip, route_id)
), selected_trips AS MATERIALIZED (
    SELECT wanted.*, t.onestop_feed_id AS trip_feed, t.attempt_id AS trip_attempt,
           t.route_id AS trip_route, t.trip_short_name, t.itinerary_pattern_id,
           t.direction_id, t.start_time, t.has_frequencies, t.frequencies
    FROM wanted
    LEFT JOIN LATERAL (
        -- Probe the physical (chateau, trip_id) index for this one trip.
        SELECT tc.*
        FROM gtfs.trips_compressed tc
        WHERE tc.chateau = $1 AND tc.trip_id = wanted.trip
        LIMIT 1
    ) t ON TRUE
), pattern_keys AS MATERIALIZED (
    SELECT DISTINCT trip_feed, trip_attempt, itinerary_pattern_id
    FROM selected_trips
    WHERE trip_feed IS NOT NULL AND itinerary_pattern_id IS NOT NULL
), pattern_details AS MATERIALIZED (
    SELECT k.*, p.stop_sequences, p.first_departure_offset
    FROM pattern_keys k
    -- A single exact unique-key probe determines the storage representation.
    LEFT JOIN LATERAL (
        SELECT v.structure_id, v.payload, v.byte_width,
               v.exception_indices, v.exception_departures
        FROM gtfs.maple_v2_trip_major v
        WHERE v.onestop_feed_id = k.trip_feed
          AND v.attempt_id = k.trip_attempt
          AND v.itinerary_pattern_id = k.itinerary_pattern_id
        LIMIT 1
    ) v ON TRUE
    CROSS JOIN LATERAL (
        -- Branches are mutually exclusive: never read the huge legacy heap
        -- for an itinerary that has a Maple v2 trip-major row.
        SELECT s.stop_sequences,
               CASE WHEN s.first_index IS NULL THEN NULL
                    WHEN array_position(v.exception_indices, s.first_index) IS NULL
                    THEN gtfs.maple_v2_primary(v.payload, v.byte_width, s.first_index)
                    ELSE v.exception_departures[array_position(v.exception_indices, s.first_index)]
               END AS first_departure_offset
        FROM LATERAL (
            SELECT COALESCE(array_agg(u.gtfs_stop_sequence ORDER BY u.stop_index),
                            ARRAY[]::bigint[]) AS stop_sequences,
                   min(u.stop_index) AS first_index
            FROM gtfs.maple_v2_stop_unified u
            WHERE v.structure_id IS NOT NULL
              AND u.onestop_feed_id = k.trip_feed
              AND u.attempt_id = k.trip_attempt
              AND u.structure_id = v.structure_id
        ) s
        WHERE v.structure_id IS NOT NULL
        UNION ALL
        SELECT COALESCE(array_agg(r.gtfs_stop_sequence::bigint ORDER BY r.stop_sequence),
                        ARRAY[]::bigint[]),
               (array_agg(r.departure_time_since_start ORDER BY r.stop_sequence))[1]
        FROM gtfs.itinerary_pattern r
        WHERE v.structure_id IS NULL
          AND r.onestop_feed_id = k.trip_feed
          AND r.attempt_id = k.trip_attempt
          AND r.itinerary_pattern_id = k.itinerary_pattern_id
        HAVING v.structure_id IS NULL
    ) p
), pattern_metadata AS MATERIALIZED (
    -- Geometry and presentation metadata belong to a pattern, not a trip.
    -- Serialize the same shape once even when many returned trips share it.
    SELECT k.*, m.trip_headsign, m.timezone,
           CASE WHEN $6::boolean THEN
               COALESCE(ST_AsGeoJSON(s.linestring, 6), ST_AsGeoJSON(ds.linestring, 6))
           END AS shape_geojson,
           s.color AS shape_color, s.text_color AS shape_text_color,
           ds.color AS direction_color, ds.text_color AS direction_text_color
    FROM pattern_keys k
    -- Unique full-key probes. LIMIT prevents flattening these small lateral
    -- lookups into hash joins over large tables, including the PostGIS heap.
    LEFT JOIN LATERAL (
        SELECT m.trip_headsign, m.timezone, m.shape_id, m.direction_pattern_id
        FROM gtfs.itinerary_pattern_meta m
        WHERE m.onestop_feed_id = k.trip_feed AND m.attempt_id = k.trip_attempt
          AND m.itinerary_pattern_id = k.itinerary_pattern_id
        LIMIT 1
    ) m ON TRUE
    LEFT JOIN LATERAL (
        SELECT s.linestring, s.color, s.text_color
        FROM gtfs.shapes s
        WHERE s.onestop_feed_id = k.trip_feed AND s.attempt_id = k.trip_attempt
          AND s.shape_id = m.shape_id
        LIMIT 1
    ) s ON TRUE
    LEFT JOIN LATERAL (
        SELECT d.gtfs_shape_id FROM gtfs.direction_pattern_meta d
        WHERE d.onestop_feed_id = k.trip_feed AND d.attempt_id = k.trip_attempt
          AND d.direction_pattern_id = m.direction_pattern_id
        LIMIT 1
    ) d ON TRUE
    LEFT JOIN LATERAL (
        SELECT ds.linestring, ds.color, ds.text_color
        FROM gtfs.shapes ds
        WHERE ds.onestop_feed_id = k.trip_feed AND ds.attempt_id = k.trip_attempt
          AND ds.shape_id = d.gtfs_shape_id
        LIMIT 1
    ) ds ON TRUE
)
SELECT t.feed, t.attempt, t.trip,
       COALESCE(NULLIF(t.route_id, ''), t.trip_route, ''),
       r.short_name, r.long_name, t.trip_short_name, pm.trip_headsign,
       r.agency_id, a.agency_name, a.agency_url, r.color, r.text_color,
       r.route_type, t.direction_id,
       pm.shape_geojson,
       pm.shape_color, pm.shape_text_color, pm.direction_color, pm.direction_text_color,
       pm.timezone, t.start_time::bigint, t.has_frequencies, t.frequencies,
       COALESCE(p.stop_sequences, ARRAY[]::bigint[]),
       p.first_departure_offset
FROM selected_trips t
LEFT JOIN pattern_details p ON p.trip_feed = t.trip_feed
    AND p.trip_attempt = t.trip_attempt AND p.itinerary_pattern_id = t.itinerary_pattern_id
LEFT JOIN LATERAL (
    -- Direct chateau/route point lookup; no import registry or sorting.
    SELECT rr.*
    FROM gtfs.routes rr
    WHERE rr.chateau = $1 AND rr.route_id = COALESCE(NULLIF(t.route_id, ''), t.trip_route)
    LIMIT 1
) r ON TRUE
LEFT JOIN pattern_metadata pm ON pm.trip_feed = t.trip_feed
    AND pm.trip_attempt = t.trip_attempt AND pm.itinerary_pattern_id = t.itinerary_pattern_id
LEFT JOIN LATERAL (
    SELECT aa.agency_name, aa.agency_url
    FROM gtfs.agencies aa
    WHERE aa.chateau = $1 AND aa.agency_id = r.agency_id
    LIMIT 1
) a ON TRUE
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

impl TripKey {
    fn response_key(&self) -> (String, String, String) {
        (self.feed.clone(), self.attempt.clone(), self.trip.clone())
    }

    fn public_key(&self) -> (String, String, String) {
        (self.chateau.clone(), self.trip.clone(), self.route.clone())
    }

    fn cache_key(&self, url: &str, detailed: bool) -> MetadataCacheKey {
        (url.to_owned(), self.chateau.clone(), self.trip.clone(), self.route.clone(), detailed)
    }
}

// Compiled feed/attempt IDs only correlate response legs. The public metadata
// identity is scoped by database, chateau, trip, route and geometry mode.
type MetadataCacheKey = (String, String, String, String, bool);
const METADATA_CACHE_ENTRIES: usize = 4096;
const METADATA_CACHE_TTL: Duration = Duration::from_secs(30);
const METADATA_CACHE_ENTRY_BYTES: usize = 16 * 1024;

struct MetadataCache {
    entries: HashMap<MetadataCacheKey, TripInfo>,
    order: VecDeque<(Instant, MetadataCacheKey)>,
    max_entries: usize,
    ttl: Duration,
}

impl MetadataCache {
    fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            order: VecDeque::new(),
            max_entries,
            ttl,
        }
    }

    fn evict_oldest(&mut self) {
        if let Some((_, key)) = self.order.pop_front() {
            self.entries.remove(&key);
        }
    }

    fn expire(&mut self, now: Instant) {
        while self.order.front().is_some_and(|(inserted, _)| now.duration_since(*inserted) >= self.ttl) {
            self.evict_oldest();
        }
    }

    fn get(&mut self, key: &MetadataCacheKey, now: Instant) -> Option<TripInfo> {
        self.expire(now);
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: MetadataCacheKey, info: &TripInfo, now: Instant) {
        self.expire(now);
        // Never cache a missing trip, missing route or incomplete pattern.
        // Avoid keeping large intercity shapes / frequency arrays resident.
        if self.max_entries == 0 || self.entries.contains_key(&key)
            || info.timezone.is_none() || info.route_type.is_none() || info.stop_sequences.is_empty()
            || !metadata_cache_entry_fits(&key, info)
        {
            return;
        }
        while self.entries.len() >= self.max_entries {
            self.evict_oldest();
        }
        self.order.push_back((now, key.clone()));
        self.entries.insert(key, info.clone());
    }
}

fn metadata_cache_entry_fits(key: &MetadataCacheKey, info: &TripInfo) -> bool {
    let key_bytes = key.0.len() + key.1.len() + key.2.len() + key.3.len();
    let strings = [
        info.chateau.as_ref(), info.short_name.as_ref(), info.long_name.as_ref(),
        info.trip_short_name.as_ref(), info.headsign.as_ref(), info.agency_id.as_ref(),
        info.agency_name.as_ref(), info.agency_url.as_ref(), info.route_color.as_ref(),
        info.route_text_color.as_ref(), info.timezone.as_ref(),
    ];
    // Keys are stored twice (map + expiry queue). Cloned vectors/strings
    // allocate based on their lengths. Include inline struct storage.
    let bytes = 2 * (std::mem::size_of::<MetadataCacheKey>() + key_bytes)
        + std::mem::size_of::<TripInfo>()
        + info.id.len() + info.route_id.len()
        + strings.into_iter().flatten().map(|s| s.len()).sum::<usize>()
        + info.shape.len() * std::mem::size_of::<[f64; 2]>()
        + info.stop_sequences.len() * std::mem::size_of::<i64>()
        + info.frequencies.as_ref().map_or(0, |v| v.len());
    bytes <= METADATA_CACHE_ENTRY_BYTES
}

fn metadata_cache() -> &'static Mutex<MetadataCache> {
    static CACHE: OnceLock<Mutex<MetadataCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(MetadataCache::new(METADATA_CACHE_ENTRIES, METADATA_CACHE_TTL)))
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
) -> Result<BTreeMap<(String, String, String), TripInfo>> {
    let Some(url) = database_url else {
        return Ok(BTreeMap::new());
    };
    let mut keys = BTreeMap::new();
    for journey in journeys {
        for leg in &journey.legs {
            if let Leg::Ride { transport, .. } = leg {
                if let Some(k) = ride_identity(tt, index, *transport) {
                    keys.insert(k.response_key(), k);
                }
            }
        }
    }
    if keys.is_empty() {
        return Ok(BTreeMap::new());
    }
    // Do not queue a database worker for already-resolved public identities.
    let mut result = BTreeMap::new();
    let mut misses = Vec::new();
    {
        let mut cache = metadata_cache().lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        for key in keys.into_values() {
            if let Some(info) = cache.get(&key.cache_key(url, detailed), now) {
                result.insert(key.response_key(), info);
            } else {
                misses.push(key);
            }
        }
    }
    if misses.is_empty() {
        return Ok(result);
    }
    // Old/new compiled attempts for the same public trip+route select the
    // same database metadata. Query once, then fan out to response identities.
    let public_misses = group_public_metadata_keys(misses);
    let groups = group_metadata_keys(public_misses.values().map(|keys| keys[0].clone()));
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
                metadata_for_chateau(url, chateau, keys, detailed, queued_at)
                    .with_context(|| format!("loading metadata for chateau {chateau}"))
            })
            .collect()
    });
    let mut fetched: BTreeMap<_, _> = batches?.into_iter().flatten().collect();
    {
        let mut cache = metadata_cache().lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        for keys in public_misses.into_values() {
            let representative = &keys[0];
            let info = fetched.remove(&representative.response_key())
                .context("metadata query omitted a requested public identity")?;
            cache.insert(representative.cache_key(url, detailed), &info, now);
            for key in keys {
                result.insert(key.response_key(), info.clone());
            }
        }
    }
    Ok(result)
}

fn group_public_metadata_keys(
    keys: impl IntoIterator<Item = TripKey>,
) -> BTreeMap<(String, String, String), Vec<TripKey>> {
    let mut groups = BTreeMap::<_, Vec<TripKey>>::new();
    for key in keys {
        groups.entry(key.public_key()).or_default().push(key);
    }
    groups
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
    let started = Instant::now();
    let feeds: Vec<_> = keys.iter().map(|k| k.feed.as_str()).collect();
    // Compiled feed and attempt identify response legs only; neither selects DB metadata.
    let attempts: Vec<_> = keys.iter().map(|k| k.attempt.as_str()).collect();
    let trips: Vec<_> = keys.iter().map(|k| k.trip.as_str()).collect();
    let routes: Vec<_> = keys.iter().map(|k| k.route.as_str()).collect();
    // Reuse one connection per metadata worker; discard on error.
    thread_local! {
        static CONNECTION: std::cell::RefCell<Option<(String, Client, Statement)>> =
            const { std::cell::RefCell::new(None) };
    }
    let (rows, connect_ms, query_ms) = CONNECTION.with(|slot| -> Result<_> {
        let mut cached = slot.borrow_mut();
        let connecting = Instant::now();
        if !cached.as_ref().is_some_and(|(key, db, _)| key == url && !db.is_closed()) {
            *cached = None;
            let mut db = Client::connect(url, NoTls).context("connecting to metadata database")?;
            // These dedicated connections execute small indexed lookups, not analytical scans.
            // LIMIT 1 can otherwise favor a sequential scan on a large,
            // skewed chateau. Discourage it on these metadata-only sessions.
            db.batch_execute(
                "SET jit = off; SET plan_cache_mode = force_custom_plan; SET enable_seqscan = off;",
            )
            .context("configuring metadata query planner")?;
            let statement = db.prepare(METADATA_SQL).context("preparing metadata query")?;
            *cached = Some((url.to_owned(), db, statement));
        }
        let connect_ms = connecting.elapsed().as_secs_f64() * 1000.0;
        let querying = Instant::now();
        let (_, db, statement) = cached.as_mut().unwrap();
        let rows = db.query(
            &*statement,
            &[&chateau, &feeds, &attempts, &trips, &routes, &detailed],
        );
        let query_ms = querying.elapsed().as_secs_f64() * 1000.0;
        if rows.is_err() {
            *cached = None;
        }
        Ok((rows?, connect_ms, query_ms))
    })?;
    let decoding = Instant::now();
    let mut result = BTreeMap::new();
    for row in rows {
        let shape_geojson: Option<String> = row.get(15);
        let shape = shape_geojson
            .as_deref()
            .and_then(parse_linestring)
            .unwrap_or_default();
        let id: String = row.get(2);
        let feed: String = row.get(0);
        let attempt: String = row.get(1);
        let route_color: Option<String> = row.get(11);
        let route_text_color: Option<String> = row.get(12);
        let shape_color: Option<String> = row.get(16);
        let shape_text_color: Option<String> = row.get(17);
        let direction_color: Option<String> = row.get(18);
        let direction_text_color: Option<String> = row.get(19);
        result.insert(
            (feed, attempt, id.clone()),
            TripInfo {
                chateau: None, // populated authoritatively from timetable trip source
                id,
                route_id: row.get(3),
                short_name: row.get(4),
                long_name: row.get(5),
                trip_short_name: row.get(6),
                headsign: row.get(7),
                agency_id: row.get(8),
                agency_name: row.get(9),
                agency_url: row.get(10),
                route_color: first_normalized_color(&[
                    route_color.as_deref(),
                    shape_color.as_deref(),
                    direction_color.as_deref(),
                ]),
                route_text_color: first_normalized_color(&[
                    route_text_color.as_deref(),
                    shape_text_color.as_deref(),
                    direction_text_color.as_deref(),
                ]),
                route_type: row.get(13),
                direction_id: row.get(14),
                shape,
                timezone: row.get(20),
                start_time: row.get(21),
                has_frequencies: row.get::<_, Option<bool>>(22).unwrap_or(false),
                frequencies: row.get(23),
                stop_sequences: row.get(24),
                first_departure_offset: row.get(25),
            },
        );
    }
    let queue_ms = started.duration_since(queued_at).as_secs_f64() * 1000.0;
    let decode_ms = decoding.elapsed().as_secs_f64() * 1000.0;
    if queue_ms + connect_ms + query_ms + decode_ms >= 1000.0 {
        eprintln!(
            "Edelweiss slow metadata: chateau={chateau} trips={} detailed={detailed} queue_ms={queue_ms:.1} connect_ms={connect_ms:.1} query_ms={query_ms:.1} decode_ms={decode_ms:.1}",
            keys.len()
        );
    }
    Ok(result)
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
    let tz = catenary_time::Tz::from_str_insensitive(meta.timezone.as_deref()?).ok()?;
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
    access_mode: &str,
    egress_mode: &str,
    direct_mode: &str,
    pedestrian_speed: f32,
    cycling_speed: f32,
) -> Result<(Value, f64)> {
    let metadata_start = Instant::now();
    let info = metadata(tt, index, journeys, database_url, detailed)?;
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
    fn metadata_cache_is_bounded_expires_and_does_not_cache_missing_trips() {
        let now = Instant::now();
        let mut cache = MetadataCache::new(1, Duration::from_secs(30));
        let key = ("db".into(), "metro".into(), "T".into(), "R".into(), false);
        let other = ("db".into(), "metro".into(), "T".into(), "R".into(), true);
        let good = TripInfo {
            timezone: Some("UTC".into()),
            route_type: Some(3),
            stop_sequences: vec![1, 2],
            ..TripInfo::default()
        };
        cache.insert(key.clone(), &TripInfo::default(), now);
        assert!(cache.get(&key, now).is_none());
        cache.insert(key.clone(), &good, now);
        assert!(cache.get(&key, now).is_some());
        assert!(cache.get(&other, now).is_none());
        let huge = TripInfo { shape: vec![[0.0, 0.0]; 2048], ..good.clone() };
        cache.insert(other.clone(), &huge, now);
        assert!(cache.get(&key, now).is_some());
        assert!(cache.get(&other, now).is_none());
        cache.insert(other.clone(), &good, now);
        assert!(cache.get(&key, now).is_none());
        assert!(cache.get(&other, now + Duration::from_secs(29)).is_some());
        assert!(cache.get(&other, now + Duration::from_secs(30)).is_none());
    }

    #[test]
    fn public_metadata_deduplicates_attempts_but_not_chateaux_or_routes() {
        let key = TripKey {
            chateau: "metro".into(), feed: "f".into(), attempt: "a".into(),
            trip: "T".into(), route: "R".into(),
        };
        let second = TripKey { attempt: "b".into(), ..key.clone() };
        let third = TripKey { chateau: "other".into(), ..key.clone() };
        let fourth = TripKey { route: "other".into(), ..key.clone() };
        assert_eq!(key.cache_key("db", false), second.cache_key("db", false));
        assert_ne!(key.response_key(), second.response_key());
        let grouped = group_public_metadata_keys([key.clone(), second, third, fourth]);
        assert_eq!(grouped.len(), 3);
        assert_eq!(grouped[&key.public_key()].len(), 2);
    }

    #[test]
    fn metadata_lookups_do_not_filter_on_compiled_attempts() {
        assert!(METADATA_SQL.contains("AS w(feed, attempt, trip, route_id)"));
        assert!(!METADATA_SQL.contains("= wanted.attempt"));
        assert!(!METADATA_SQL.contains("gtfs.ingested_static"));
        assert!(METADATA_SQL.contains("tc.trip_id = wanted.trip"));
        assert!(METADATA_SQL.contains("rr.route_id = COALESCE"));
        assert!(!METADATA_SQL.contains("tc.onestop_feed_id = wanted.feed"));
        assert!(!METADATA_SQL.contains("rr.onestop_feed_id = COALESCE"));
        assert!(!METADATA_SQL.contains("aa.static_onestop_id = r.onestop_feed_id"));
        // Physical storage probes, never the registry/UNION compatibility views.
        assert!(!METADATA_SQL.contains("gtfs.source_"));
        assert!(!METADATA_SQL.contains("gtfs.itinerary_pattern_gentian"));
        assert!(METADATA_SQL.contains("FROM gtfs.maple_v2_trip_major"));
        assert!(METADATA_SQL.contains("FROM gtfs.maple_v2_stop_unified"));
        assert!(METADATA_SQL.contains("WHERE v.structure_id IS NULL"));
        assert!(METADATA_SQL.contains("r.onestop_feed_id = k.trip_feed"));
        assert!(METADATA_SQL.contains("r.attempt_id = k.trip_attempt"));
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
