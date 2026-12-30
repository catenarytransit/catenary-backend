// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Attribution cannot be removed

// Are you a contributor? Or just an academic researching our algorithms? Please contact kyler@catenarymaps.org

extern crate catenary;
use super::track_number::metrolinx_platforms::{
    ALL_METROLINX_STATIONS, ALL_UPEXPRESS_STATIONS, UP_SYNTHETIC_PREFIX, fetch_metrolinx_platforms,
    fetch_upexpress_departures, merge_upexpress_update, resolve_upexpress_departures,
};
use super::track_number::*;
use crate::delay_calculation::calculate_delay;
use crate::metrolink_california_additions::vehicle_pos_supplement;
use crate::persistence;
use crate::route_type_overrides::apply_route_type_overrides;
use crate::stop_time_logic::find_closest_stop_time_update;
use crate::trajectory::{ALLOWED_CHATEAUX, trajectory_route_allowed};
use crate::trip_id_assigner_with_known_route_and_known_trip_updates;
use ahash::{AHashMap, AHashSet};
use catenary::aspen_dataset::option_i32_to_occupancy_status;
use catenary::aspen_dataset::option_i32_to_schedule_relationship;
use catenary::aspen_dataset::*;
use catenary::postgres_tools::CatenaryPostgresPool;

use chrono::TimeZone;
use compact_str::CompactString;
use ecow::EcoString;

#[derive(Clone, Debug)]
struct NyctRtTripContext {
    route_id: Option<String>,
    direction_id: Option<u32>,
    start_date: Option<chrono::NaiveDate>,
}

fn is_nyct_subway_feed(chateau_id: &str, realtime_feed_id: &str) -> bool {
    chateau_id == "nyct"
        && matches!(
            realtime_feed_id,
            "f-mta~nyc~rt~subway~1~2~3~4~5~6~7"
                | "f-mta~nyc~rt~subway~a~c~e"
                | "f-mta~nyc~rt~subway~b~d~f~m"
                | "f-mta~nyc~rt~subway~g"
                | "f-mta~nyc~rt~subway~j~z"
                | "f-mta~nyc~rt~subway~l"
                | "f-mta~nyc~rt~subway~n~q~r~w"
                | "f-mta~nyc~rt~subway~sir"
        )
}

// Long Beach Transit publishes non-display text as a realtime trip short name.
fn normalize_rt_trip_properties(
    realtime_feed_id: &str,
    mut properties: Option<AspenTripProperties>,
) -> Option<AspenTripProperties> {
    if realtime_feed_id == "f-longbeachtransit~rt" {
        if let Some(properties) = properties.as_mut() {
            properties.trip_short_name = None;
        }
    }
    properties
}

fn parse_gtfs_rt_date(date: &Option<String>) -> Option<chrono::NaiveDate> {
    date.as_ref()
        .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y%m%d").ok())
}

fn index_trip_update_id(
    lookup: &mut AHashMap<CompactString, Vec<CompactString>>,
    trip_id: &str,
    entity_id: &str,
) {
    let entity_id = CompactString::new(entity_id);

    lookup
        .entry(CompactString::new(trip_id))
        .and_modify(|ids| {
            if !ids.iter().any(|id| id.as_str() == entity_id.as_str()) {
                ids.push(entity_id.clone());
            }
        })
        .or_insert(vec![entity_id]);
}

use catenary::compact_formats::{CompactItineraryPatternRow, CompactStopTimeUpdate};
use catenary::compact_rt_v2::CompactFeedMessageV2;
use lazy_static::lazy_static;

use crate::async_threads_alpenrose::set_stage;
use prost::Message;
use scc::HashIndex;
use scc::HashMap as SccHashMap;
use serde::Deserialize;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

lazy_static! {
    static ref LAST_SAVE_TIME: SccHashMap<String, Instant> = SccHashMap::new();
    static ref START_TIME: SccHashMap<String, Instant> = SccHashMap::new();
    static ref LAST_ALERT_INPUT_FINGERPRINT: SccHashMap<String, [u8; 32]> = SccHashMap::new();
}

static CPU_PROFILE_ENABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn set_cpu_profile_enabled(enabled: bool) {
    std::sync::atomic::AtomicBool::store(
        &CPU_PROFILE_ENABLED,
        enabled,
        std::sync::atomic::Ordering::Relaxed,
    );
}

fn cpu_profile_enabled() -> bool {
    std::sync::atomic::AtomicBool::load(&CPU_PROFILE_ENABLED, std::sync::atomic::Ordering::Relaxed)
}

fn hash_len_prefixed(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

/// Extracts the base DIDOK (station/stop) code from a GTFS SLOID identifier string.
/// Example input: "ch:1:sloid:3000:500:31" -> Some("3000")
fn extract_sloid_station_id(stop_id: &str) -> Option<&str> {
    stop_id.strip_prefix("ch:1:sloid:")?.split(':').next()
}

/// Normalises a Swiss UIC station code (e.g., 8500010 or 8503000) to its core
/// DIDOK station identifier without the Swiss country prefix ("85") or leading zeros.
fn uic_to_didok_str(uic: u64) -> String {
    let uic_str = uic.to_string();

    // Swiss UIC codes consist of country prefix '85' followed by 5 DIDOK digits
    let didok_raw = if uic_str.starts_with("85") && uic_str.len() == 7 {
        &uic_str[2..]
    } else {
        &uic_str[..]
    };

    // Trim leading zeros to allow matching against unpadded GTFS SLOID elements
    didok_raw.trim_start_matches('0').to_string()
}

/// Determines whether a GTFS stop_id corresponds to a given UIC station identifier.
fn sbb_stop_id_matches_uic(stop_id: &str, uic: u64) -> bool {
    let target_didok = uic_to_didok_str(uic);

    if let Some(station_id) = extract_sloid_station_id(stop_id) {
        let station_id_trimmed = station_id.trim_start_matches('0');
        if station_id_trimmed == target_didok {
            return true;
        }
    }

    // Fallback: Check all numeric components of the GTFS string against target_didok
    stop_id
        .split(|c: char| !c.is_ascii_digit())
        .any(|component| !component.is_empty() && component.trim_start_matches('0') == target_didok)
}

fn sbb_platform_for_stop(
    formation_data: &catenary::sbb_formation_types::SbbFormationData,
    stop_id: &str,
) -> Option<String> {
    // 1. Search scheduled stops at the formation level
    if let Some(track) = formation_data
        .formations_at_scheduled_stops
        .as_deref()
        .unwrap_or_default()
        .iter()
        .find_map(|formation_at_stop| {
            let scheduled_stop = formation_at_stop.scheduled_stop.as_ref()?;
            let uic = scheduled_stop.stop_point.as_ref()?.uic?;

            if sbb_stop_id_matches_uic(stop_id, uic) {
                scheduled_stop.track.clone()
            } else {
                None
            }
        })
    {
        return Some(track);
    }

    // 2. Search vehicle-level scheduled stops as a fallback
    formation_data
        .formations
        .as_deref()
        .unwrap_or_default()
        .iter()
        .flat_map(|formation| &formation.formation_vehicles)
        .flat_map(|vehicle| &vehicle.formation_vehicle_at_scheduled_stops)
        .find_map(|vehicle_at_stop| {
            let uic = vehicle_at_stop.stop_point.as_ref()?.uic?;

            if sbb_stop_id_matches_uic(stop_id, uic) {
                vehicle_at_stop.track.clone()
            } else {
                None
            }
        })
}

const SAVE_INTERVAL: Duration = Duration::from_secs(60);
// Used to prevent data flickering when a feed momentarily drops a trip that was present
// in the previous fetch cycle.
const DROP_OLD_TRIPS_GRACE_PERIOD: Duration = Duration::from_secs(60);

#[cfg(target_os = "linux")]
fn current_thread_cpu_time() -> Duration {
    if !cpu_profile_enabled() {
        return Duration::ZERO;
    }

    Duration::try_from(rustix::time::clock_gettime(
        rustix::time::ClockId::ThreadCPUTime,
    ))
    .expect("CLOCK_THREAD_CPUTIME_ID returned a negative duration")
}

#[cfg(not(target_os = "linux"))]
fn current_thread_cpu_time() -> Duration {
    // Production Alpenrose runs on Linux. Keep non-Linux builds working while
    // making it obvious that these measurements are Linux-only CPU clocks.
    Duration::ZERO
}

#[derive(Default)]
struct CpuTimings {
    sections: BTreeMap<&'static str, Duration>,
}

impl CpuTimings {
    fn add_duration(&mut self, section: &'static str, duration: Duration) {
        if !cpu_profile_enabled() {
            return;
        }

        *self.sections.entry(section).or_default() += duration;
    }

    // Call only across synchronous code: a Tokio task may move threads after an await.
    fn add_since(&mut self, section: &'static str, started: Duration) {
        self.add_duration(section, current_thread_cpu_time().saturating_sub(started));
    }

    fn print(&self, chateau_id: &str, realtime_feed_id: &str, wall_time: Duration) {
        if !cpu_profile_enabled() {
            return;
        }

        let total = self
            .sections
            .values()
            .copied()
            .fold(Duration::ZERO, |total, duration| total + duration);

        let mut sections = self.sections.iter().collect::<Vec<_>>();
        sections.sort_unstable_by(|(_, a), (_, b)| b.cmp(a));

        println!(
            "[cpu-profile] chateau={} trigger_feed={} wall={:.3}ms profiled_cpu={:.3}ms",
            chateau_id,
            realtime_feed_id,
            wall_time.as_secs_f64() * 1000.0,
            total.as_secs_f64() * 1000.0,
        );

        for (section, duration) in sections {
            let percent = if total.is_zero() {
                0.0
            } else {
                duration.as_secs_f64() / total.as_secs_f64() * 100.0
            };
            println!(
                "[cpu-profile]   {:<32} {:>10.3}ms {:>6.2}%",
                section,
                duration.as_secs_f64() * 1000.0,
                percent,
            );
        }
    }
}

#[derive(Default)]
struct TripUpdateCpuTimings {
    lookup_descriptor: Duration,
    consist_sources: Duration,
    stop_time_merge: Duration,
    stop_time_processing: Duration,
    previous_rt_merge: Duration,
    delay_calculation: Duration,
    consist_mapping: Duration,
    vehicle_merge: Duration,
    build_record: Duration,
    indexing: Duration,
    entity_extras: Duration,
}

impl TripUpdateCpuTimings {
    fn add_to(self, timings: &mut CpuTimings) {
        for (section, duration) in [
            ("trip_updates.lookup_descriptor", self.lookup_descriptor),
            ("trip_updates.consist_sources", self.consist_sources),
            ("trip_updates.stop_time_merge", self.stop_time_merge),
            (
                "trip_updates.stop_time_processing",
                self.stop_time_processing,
            ),
            ("trip_updates.previous_rt_merge", self.previous_rt_merge),
            ("trip_updates.delay_calculation", self.delay_calculation),
            ("trip_updates.consist_mapping", self.consist_mapping),
            ("trip_updates.vehicle_merge", self.vehicle_merge),
            ("trip_updates.build_record", self.build_record),
            ("trip_updates.indexing", self.indexing),
            ("trip_updates.entity_extras", self.entity_extras),
        ] {
            if !duration.is_zero() {
                timings.add_duration(section, duration);
            }
        }
    }
}

fn cpu_lap(accumulator: &mut Duration, started: &mut Duration) {
    let now = current_thread_cpu_time();
    *accumulator += now.saturating_sub(*started);
    *started = now;
}

/// Immutable lookup tables for one already-sorted itinerary pattern.
///
/// The hot path used to repeatedly scan `rows` with `.iter().find(...)` for every
/// realtime stop update. For S scheduled stops and R realtime updates that was
/// O(S * R), and a second scan during materialisation could push a full trip toward
/// O(S^2). Building these indexes once makes lookup expected O(1), so each trip is
/// O(S + R) apart from genuinely unmatched realtime stops.
struct ItineraryRowLookup {
    /// Keyed by Catenary's internal 0-based position in the pattern.
    by_sequence: AHashMap<i32, usize>,
    /// Keyed by the original GTFS `stop_times.stop_sequence`, which is what
    /// GTFS-RT `StopTimeUpdate.stop_sequence` refers to.
    by_gtfs_sequence: AHashMap<u32, usize>,
    first_by_stop_id: AHashMap<CompactString, usize>,
}

impl ItineraryRowLookup {
    fn new(rows: &[CompactItineraryPatternRow]) -> Self {
        let mut by_sequence = AHashMap::with_capacity(rows.len());
        let mut by_gtfs_sequence = AHashMap::with_capacity(rows.len());
        let mut first_by_stop_id = AHashMap::with_capacity(rows.len());

        for (row_index, row) in rows.iter().enumerate() {
            // Preserve the old `.find()` semantics if malformed static data contains
            // duplicate sequences or the same stop more than once: keep the first row.
            by_sequence.entry(row.stop_sequence).or_insert(row_index);
            by_gtfs_sequence
                .entry(row.gtfs_stop_sequence)
                .or_insert(row_index);
            first_by_stop_id
                .entry(row.stop_id.clone())
                .or_insert(row_index);
        }

        Self {
            by_sequence,
            by_gtfs_sequence,
            first_by_stop_id,
        }
    }

    /// Resolve a GTFS-RT `stop_sequence`. Per the spec it is the GTFS
    /// `stop_times.stop_sequence`, so that is authoritative. Some feeds instead send
    /// the 0-based position within the pattern (Catenary's internal
    /// `stop_sequence`); accept that only when the update also names a `stop_id`
    /// that equals the stop at that position, so a coincidental number can never
    /// select an unrelated stop.
    fn index_for_rt_sequence(
        &self,
        rows: &[CompactItineraryPatternRow],
        sequence: u16,
        stop_id: Option<&str>,
    ) -> Option<usize> {
        if let Some(index) = self.by_gtfs_sequence.get(&u32::from(sequence)) {
            return Some(*index);
        }
        let stop_id = stop_id?;
        let index = *self.by_sequence.get(&i32::from(sequence))?;
        (rows.get(index)?.stop_id.as_str() == stop_id).then_some(index)
    }

    fn row_for_sequence<'a>(
        &self,
        rows: &'a [CompactItineraryPatternRow],
        sequence: i32,
        stop_id: Option<&str>,
    ) -> Option<&'a CompactItineraryPatternRow> {
        u16::try_from(sequence)
            .ok()
            .and_then(|sequence| self.index_for_rt_sequence(rows, sequence, stop_id))
            .and_then(|row_index| rows.get(row_index))
    }

    fn first_row_for_stop_id<'a>(
        &self,
        rows: &'a [CompactItineraryPatternRow],
        stop_id: &str,
    ) -> Option<&'a CompactItineraryPatternRow> {
        self.first_by_stop_id
            .get(stop_id)
            .and_then(|row_index| rows.get(*row_index))
    }
}

fn stop_update_sort_key(stop_update: &CompactStopTimeUpdate) -> u16 {
    stop_update.stop_sequence.unwrap_or(u16::MAX)
}

/// Merge European realtime stop updates with the complete scheduled itinerary.
///
/// Each realtime update is classified exactly once using the precomputed itinerary
/// indexes. Scheduled rows are already sorted, so only the (normally tiny) unmatched
/// realtime tail needs sorting; the two sorted streams are then merged linearly.
/// This replaces repeated itinerary scans and a sort of the entire expanded trip.
fn merge_european_stop_time_updates(
    rows: &[CompactItineraryPatternRow],
    lookup: &ItineraryRowLookup,
    realtime: &[CompactStopTimeUpdate],
) -> Vec<CompactStopTimeUpdate> {
    let mut matched: Vec<Option<CompactStopTimeUpdate>> = (0..rows.len()).map(|_| None).collect();
    let mut unmatched = Vec::new();

    for stop_update in realtime {
        let row_index = stop_update
            .stop_sequence
            .and_then(|sequence| {
                lookup.index_for_rt_sequence(rows, sequence, stop_update.stop_id.as_deref())
            })
            .or_else(|| {
                stop_update
                    .stop_id
                    .as_deref()
                    .and_then(|stop_id| lookup.first_by_stop_id.get(stop_id).copied())
            });

        if let Some(row_index) = row_index {
            // Preserve the old HashMap behaviour for duplicate realtime updates at the
            // same scheduled stop: the last update wins. When a feed identifies the stop
            // only by stop_id, materialise the resolved sequence once so downstream
            // schedule-time lookup stays O(1) and does not lose scheduled timestamps.
            let mut stop_update = stop_update.clone();
            if stop_update.stop_sequence.is_none() {
                stop_update.stop_sequence = Some(rows[row_index].gtfs_stop_sequence as u16);
            }
            matched[row_index] = Some(stop_update);
        } else {
            // The old code silently dropped no-sequence updates whose stop_id was not in
            // the static itinerary. Preserve them; they may represent ADDED/MODIFIED stops.
            unmatched.push(stop_update.clone());
        }
    }

    let mut scheduled = Vec::with_capacity(rows.len());
    for (row_index, row) in rows.iter().enumerate() {
        if let Some(stop_update) = matched[row_index].take() {
            scheduled.push(stop_update);
        } else {
            scheduled.push(CompactStopTimeUpdate {
                stop_sequence: Some(row.gtfs_stop_sequence as u16),
                stop_id: Some(Arc::from(row.stop_id.as_str())),
                arrival: None,
                departure: None,
                departure_occupancy_status: None,
                schedule_relationship: None,
                stop_time_properties: None,
            });
        }
    }

    if unmatched.is_empty() {
        return scheduled;
    }

    unmatched.sort_by_key(stop_update_sort_key);

    let mut scheduled_iter = scheduled.into_iter().peekable();
    let mut unmatched_iter = unmatched.into_iter().peekable();
    let mut merged = Vec::with_capacity(rows.len() + realtime.len());

    loop {
        let scheduled_key = scheduled_iter.peek().map(stop_update_sort_key);
        let unmatched_key = unmatched_iter.peek().map(stop_update_sort_key);

        match (scheduled_key, unmatched_key) {
            (Some(scheduled_key), Some(unmatched_key)) if scheduled_key <= unmatched_key => {
                merged.push(scheduled_iter.next().expect("peeked scheduled stop"));
            }
            (Some(_), Some(_)) => {
                merged.push(unmatched_iter.next().expect("peeked unmatched stop"));
            }
            (Some(_), None) => {
                merged.extend(scheduled_iter);
                break;
            }
            (None, Some(_)) => {
                merged.extend(unmatched_iter);
                break;
            }
            (None, None) => break,
        }
    }

    merged
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct MetrolinkPosRaw {
    pub symbol: CompactString,
    pub direction: CompactString,
    pub lat: CompactString,
    pub long: CompactString,
    pub speed: CompactString,
    pub line: CompactString,
    pub ptc_time: CompactString,
    pub ptc_status: CompactString,
    pub delay_status: CompactString,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct MetrolinkPos {
    pub lat: f32,
    pub lon: f32,
    pub speed: f32,
    pub symbol: CompactString,
}

// Feeds where the vehicle label is more reliable/stable than the vehicle ID.
const REALTIME_FEEDS_TO_USE_VEHICLE_IDS: [&str; 1] = ["f-ezzx-tbc~rt"];

fn mph_to_mps(mph: &CompactString) -> Option<f32> {
    let mph: f32 = match mph.parse() {
        Ok(mph) => mph,
        Err(_) => return None,
    };

    Some(mph * 0.44704)
}

fn metrlink_coord_to_f32(coord: &CompactString) -> Option<f32> {
    // Split into 3 parts based on : (degrees:minutes:seconds)
    let parts: Vec<&str> = coord.split(':').collect();

    if parts.len() != 3 {
        return None;
    }

    let degrees: f32 = match parts[0].parse() {
        Ok(degrees) => degrees,
        Err(_) => return None,
    };

    let sign = if degrees < 0. { -1.0 } else { 1.0 };

    let degrees = degrees.abs();

    let minutes: f32 = match parts[1].parse() {
        Ok(minutes) => minutes,
        Err(_) => return None,
    };

    let seconds: f32 = match parts[2].parse() {
        Ok(seconds) => seconds,
        Err(_) => return None,
    };

    let mut decimal = degrees + minutes / 60.0 + seconds / 3600.0;
    decimal = decimal * sign;

    Some(decimal)
}

//woah! Huge function! Kyler here to explain! Yes HUMAN KYLER! not a robot!
//There's two data stores, we have one for finished processed data, and one for incoming raw GTFS-realtime
//we just copy the internal data structs between those two, and calculate and add a few extra fields
//For example, the delay
//then we write some indexes, so that way the realtime data can quickly be found by certain IDs
pub async fn new_rt_data(
    authoritative_data_store: Arc<
        SccHashMap<String, Arc<catenary::compressed_aspen_dataset::CompressedAspenisedData>>,
    >,
    authoritative_trajectory_data_store: Arc<
        SccHashMap<String, Arc<catenary::aspen_dataset::AspenTrajectoryStore>>,
    >,
    authoritative_gtfs_rt: Arc<SccHashMap<(String, GtfsRtType), Arc<CompactFeedMessageV2>>>,
    chateau_id: &str,
    realtime_feed_id: &str,
    has_vehicles: bool,
    has_trips: bool,
    has_alerts: bool,
    vehicles_response_code: Option<u16>,
    trips_response_code: Option<u16>,
    alerts_response_code: Option<u16>,
    pool: Arc<CatenaryPostgresPool>,
    redis_client: &redis::Client,
    authoritative_nyct_subway_data_cache: Arc<
        tokio::sync::RwLock<
            Option<
                std::collections::HashMap<
                    String,
                    catenary::agency_specific_types::mta_subway::Trip,
                >,
            >,
        >,
    >,
    sbb_formation_store: crate::sbb_downloads::SbbFormationStore,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    use diesel::dsl::sql;
    use diesel::prelude::*;
    use diesel::sql_types::Text;
    use diesel_async::RunQueryDsl;

    let total_started = Instant::now();
    let mut cpu_timings = CpuTimings::default();
    set_stage(chateau_id, realtime_feed_id, "start", total_started);

    let mut headsign_cache: std::collections::HashMap<String, Arc<str>> =
        std::collections::HashMap::new();

    START_TIME
        .entry_async(chateau_id.to_string())
        .await
        .or_insert(Instant::now());

    // Fetch existing data once - extracting only what we need to avoid holding the lock
    let stage = Instant::now();
    set_stage(
        chateau_id,
        realtime_feed_id,
        "clone_previous_state",
        total_started,
    );

    let (mut compressed_trip_internal_cache, previous_authoritative_data_store) =
        match authoritative_data_store.get_async(chateau_id).await {
            Some(data) => (
                data.metadata().compressed_trip_internal_cache.clone(),
                Some(Arc::clone(data.get())),
            ),
            None => (CompressedTripInternalCache::new(), None),
        };

    // Metrolink provides a separate JSON endpoint with higher fidelity data (PTC status, exact speed)
    // than their standard GTFS-RT feed. We fetch this to supplement the standard feed.
    let fetch_supplemental_data_positions_metrolink: Option<AHashMap<CompactString, MetrolinkPos>> =
        match realtime_feed_id {
            "f-metrolinktrains~rt" => {
                let raw_data_req =
                    reqwest::get("https://rtt.metrolinktrains.com/trainlist.json").await;

                match raw_data_req {
                    Ok(metrolink_data) => {
                        let metrolink_data = metrolink_data.json::<Vec<MetrolinkPosRaw>>().await;

                        match metrolink_data {
                            Ok(metrolink_data) => {
                                let mut metrolink_positions: AHashMap<CompactString, MetrolinkPos> =
                                    AHashMap::new();

                                for pos in metrolink_data {
                                    let lat = metrlink_coord_to_f32(&pos.lat);
                                    let lon = metrlink_coord_to_f32(&pos.long);
                                    let speed = mph_to_mps(&pos.speed);

                                    if let (Some(lat), Some(lon), Some(speed)) = (lat, lon, speed) {
                                        metrolink_positions.insert(
                                            pos.symbol.clone(),
                                            MetrolinkPos {
                                                lat,
                                                lon,
                                                speed,
                                                symbol: pos.symbol.clone(),
                                            },
                                        );
                                    }
                                }

                                println!("Got {} metrolink positions", metrolink_positions.len());
                                Some(metrolink_positions)
                            }
                            Err(e) => {
                                println!("Error fetching metrolink data: {}", e);
                                None
                            }
                        }
                    }
                    Err(e) => {
                        println!("Error fetching metrolink data, could not connect: {}", e);
                        None
                    }
                }
            }
            _ => None,
        };

    let fetch_supplemental_platforms_metrolinx: Option<AHashMap<(String, String), String>> =
        match chateau_id {
            "gotransit" => Some(
                fetch_metrolinx_platforms(
                    ALL_METROLINX_STATIONS
                        .iter()
                        .map(|s| s.to_string())
                        .collect(),
                )
                .await,
            ),
            _ => None,
        };

    let upexpress_boards = if chateau_id == "upexpress" {
        fetch_upexpress_departures(
            ALL_UPEXPRESS_STATIONS
                .iter()
                .map(|s| s.to_string())
                .collect(),
        )
        .await
    } else {
        Vec::new()
    };

    let mut darwin_trip_id_to_formation: AHashMap<
        String,
        crate::train_formation_cache_and_conversion::DarwinScheduleFormations,
    > = AHashMap::new();

    let mut darwin_trip_id_to_formation_v1: AHashMap<
        String,
        crate::train_formation_cache_and_conversion::DarwinScheduleFormationsV1,
    > = AHashMap::new();

    let mut metrolinx_trip_id_to_consist: AHashMap<
        String,
        crate::train_formation_cache_and_conversion::MetrolinxTrip,
    > = AHashMap::new();

    if chateau_id == "gotransit" || chateau_id == "upexpress" {
        let client = reqwest::Client::new();
        let metrolinx_res = client
            .get("https://metrolinx-train-go.transitspotter.com/get-trains/all")
            .send()
            .await;
        if let Ok(res) = metrolinx_res {
            if let Ok(data) = res
                .json::<crate::train_formation_cache_and_conversion::MetrolinxTrainResponse>()
                .await
            {
                for trip in data.trips {
                    if let Some(trip_id) = &trip.trip_id {
                        metrolinx_trip_id_to_consist.insert(trip_id.to_string(), trip);
                    }
                }
            } else {
                println!("Failed to parse Metrolinx train json");
            }
        } else {
            println!("Failed to fetch Metrolinx trains from transitspotter");
        }
    }

    if chateau_id == "nationalrailuk" {
        // An environment override remains highest priority for existing deployments.
        let configured_darwin_url = catenary::catenaryconfig::config()
            .alpenrose
            .darwin_rt_base_url();
        let darwin_url_override = std::env::var("DARWIN_RT_URL")
            .ok()
            .filter(|url| !url.trim().is_empty());
        let darwin_url = darwin_url_override
            .as_deref()
            .unwrap_or(configured_darwin_url)
            .trim_end_matches('/');
        let client = reqwest::Client::new();

        let rid_res = client
            .get(format!("{}/rid-to-trip-id", darwin_url))
            .send()
            .await;
        let form_res = client
            .get(format!("{}/formations", darwin_url))
            .send()
            .await;
        let form_v1_res = client
            .get(format!("{}/formations-v1", darwin_url))
            .send()
            .await;

        if let (Ok(r_resp), Ok(f_resp), Ok(fv1_resp)) = (rid_res, form_res, form_v1_res) {
            if let (Ok(r_data), Ok(f_data), Ok(fv1_data)) = (
                r_resp.json::<AHashMap<String, String>>().await,
                f_resp
                    .json::<AHashMap<
                        String,
                        crate::train_formation_cache_and_conversion::DarwinScheduleFormations,
                    >>()
                    .await,
                fv1_resp
                    .json::<AHashMap<
                        String,
                        crate::train_formation_cache_and_conversion::DarwinScheduleFormationsV1,
                    >>()
                    .await,
            ) {
                for (rid, trip_id) in r_data {
                    if let Some(formation) = f_data.get(&rid) {
                        darwin_trip_id_to_formation.insert(trip_id.clone(), formation.clone());
                    }
                    if let Some(formation_v1) = fv1_data.get(&rid) {
                        darwin_trip_id_to_formation_v1.insert(trip_id, formation_v1.clone());
                    }
                }
            }
        } else {
            println!("Failed to fetch Darwin formation data endpoints.");
        }
    }

    let stage = Instant::now();
    set_stage(
        chateau_id,
        realtime_feed_id,
        "postgres_acquire",
        total_started,
    );

    let conn_result = pool.get().await;

    let conn_pre = conn_result;

    let stage = Instant::now();
    set_stage(
        chateau_id,
        realtime_feed_id,
        "fetch_track_data",
        total_started,
    );

    let fetched_track_data = fetch_track_data(chateau_id, &pool).await;

    match &fetched_track_data {
        TrackData::MetroNorthRailroad(x) => {
            match &x {
                Some(x) => {
                    //println!("Metro North Consist data debug: {:#?}", &x.consist_lookup);
                }
                _ => {
                    println!("")
                }
            };
        }
        TrackData::LongIslandRailroad(x) => {
            match &x {
                Some(x) => {
                    //println!("LIRR Consist data debug: {:#?}", &x.consist_lookup);
                }
                _ => {
                    println!("No track data found for LIRR");
                }
            };
        }
        _ => {}
    };

    let mut conn = conn_pre;

    if let Err(e) = &conn {
        println!("Error with connecting to postgres");
        eprintln!("{:#?}", e);
        return Ok(false);
    }

    let conn = &mut conn.unwrap();

    let mut assigned_dresden_trips = std::collections::HashMap::new();
    if chateau_id == "deutschland" && realtime_feed_id == "f-tlms~rt" {
        match trip_id_assigner_with_known_route_and_known_trip_updates::assign_trips_for_dresden(
            &authoritative_gtfs_rt,
            conn,
        )
        .await
        {
            Ok(trips) => {
                assigned_dresden_trips = trips;
                println!(
                    "Finished assigning trips for f-tlms~rt! Assigned {} trips.",
                    assigned_dresden_trips.len()
                );
            }
            Err(e) => {
                eprintln!("Error in assign_trips_for_dresden: {:?}", e);
            }
        }
    }

    //don't stress about this! We are just making a lot of hashmaps that will become the future authoriative version of the realtime data
    //you'll also see a lot of indexes here (indicies)
    let mut aspenised_vehicle_positions: AHashMap<String, AspenisedVehiclePosition> =
        AHashMap::new();
    let mut gtfs_vehicle_labels_to_ids: AHashMap<String, String> = AHashMap::new();
    let mut trip_id_to_vehicle_gtfs_rt_id: AHashMap<String, Vec<String>> = AHashMap::new();
    let mut vehicle_routes_cache: AHashMap<String, AspenisedVehicleRouteCache> = AHashMap::new();
    let mut trip_updates: AHashMap<CompactString, AspenisedTripUpdate> = AHashMap::new();
    let mut trip_updates_lookup_by_trip_id_to_trip_update_ids: AHashMap<
        CompactString,
        Vec<CompactString>,
    > = AHashMap::new();

    let mut trip_updates_lookup_by_route_id_to_trip_update_ids: AHashMap<
        CompactString,
        Vec<CompactString>,
    > = AHashMap::new();

    let mut alerts: AHashMap<Arc<str>, AspenisedAlert> = AHashMap::new();

    let mut impacted_route_id_to_alert_ids: AHashMap<CompactString, Vec<Arc<str>>> =
        AHashMap::new();
    let mut impacted_stop_id_to_alert_ids: AHashMap<CompactString, Vec<Arc<str>>> = AHashMap::new();
    let mut impact_trip_id_to_alert_ids: AHashMap<CompactString, Vec<Arc<str>>> = AHashMap::new();
    let mut general_alerts: AHashMap<String, Vec<String>> = AHashMap::new();

    let mut stop_id_to_stop: AHashMap<CompactString, AspenisedStop> = AHashMap::new();
    let mut shape_id_to_shape: AHashMap<CompactString, Option<EcoString>> = AHashMap::new();
    let mut trip_modifications: AHashMap<CompactString, AspenisedTripModification> =
        AHashMap::new();
    let mut trip_id_to_trip_modification_ids: AHashMap<CompactString, Vec<EcoString>> =
        AHashMap::new();
    let mut stop_id_to_trip_modification_ids: AHashMap<CompactString, Vec<EcoString>> =
        AHashMap::new();
    let mut stop_id_to_non_scheduled_trip_ids: AHashMap<CompactString, Vec<EcoString>> =
        AHashMap::new();
    let mut stop_id_to_parent_id: AHashMap<CompactString, CompactString> = AHashMap::new();
    let mut parent_id_to_children_ids: AHashMap<CompactString, Vec<CompactString>> =
        AHashMap::new();

    let mut accumulated_itinerary_patterns: AHashMap<
        String,
        (
            catenary::models::ItineraryPatternMeta,
            Vec<CompactItineraryPatternRow>,
        ),
    > = AHashMap::new();

    //You may have seen this before, but it's basically importing our postgres schema so we can access our tables!
    use catenary::schema::gtfs::chateaus as chateaus_pg_schema;
    use catenary::schema::gtfs::routes as routes_pg_schema;

    // let's first query the metadata for the chateau
    let stage = Instant::now();
    set_stage(chateau_id, realtime_feed_id, "query_chateau", total_started);

    let this_chateau = chateaus_pg_schema::dsl::chateaus
        .filter(chateaus_pg_schema::dsl::chateau.eq(chateau_id))
        .first::<catenary::models::Chateau>(conn)
        .await?;

    // Snapshot every alert feed in this chateau. new_rt_data rebuilds the whole
    // chateau, so checking only the feed that triggered this job is not enough.
    // Processing these captured Arcs also guarantees that the fingerprint below
    // describes the exact alert inputs used by this rebuild.
    let mut alert_feed_snapshot: AHashMap<String, Arc<CompactFeedMessageV2>> = AHashMap::new();
    let mut alert_input_hasher = Sha256::new();

    for source_realtime_feed_id in this_chateau.realtime_feeds.iter().flatten() {
        hash_len_prefixed(&mut alert_input_hasher, source_realtime_feed_id.as_bytes());

        if let Some(alert_feed) = authoritative_gtfs_rt
            .get_async(&(source_realtime_feed_id.clone(), GtfsRtType::Alerts))
            .await
        {
            let alert_feed = Arc::clone(alert_feed.get());
            alert_input_hasher.update([1_u8]);

            for entity in alert_feed.entities().iter() {
                if let Some(alert) = &entity.alert {
                    hash_len_prefixed(&mut alert_input_hasher, entity.id.as_bytes());
                    let encoded = alert.encode_to_vec();
                    hash_len_prefixed(&mut alert_input_hasher, &encoded);
                }
            }

            alert_feed_snapshot.insert(source_realtime_feed_id.clone(), alert_feed);
        } else {
            alert_input_hasher.update([0_u8]);
        }
    }

    let current_alert_input_fingerprint: [u8; 32] = alert_input_hasher.finalize().into();

    // SNCF also imports SIRI SX alerts outside authoritative_gtfs_rt, so the
    // GTFS-RT fingerprint alone cannot prove its complete alert set is unchanged.
    let reused_alerts = if chateau_id == "sncf" {
        None
    } else if let Some(previous_data) = &previous_authoritative_data_store {
        match LAST_ALERT_INPUT_FINGERPRINT.get_async(chateau_id).await {
            Some(previous_fingerprint)
                if *previous_fingerprint.get() == current_alert_input_fingerprint =>
            {
                Some(Arc::clone(&previous_data.metadata().aspenised_alerts))
            }
            _ => None,
        }
    } else {
        None
    };

    let is_europe = diesel::select(diesel::dsl::sql::<diesel::sql_types::Bool>(&format!(
        "EXISTS(SELECT 1 FROM gtfs.chateaus WHERE chateau = '{}' AND ST_Intersects(hull, ST_MakeEnvelope(-28.4207529, 34.31734126604816, 40.85603290981834, 71.4754084, 4326)))",
        chateau_id
    )))
    .get_result::<bool>(conn)
    .await
    .unwrap_or(false);

    //we want all the routes for this chateau
    let stage = Instant::now();
    set_stage(chateau_id, realtime_feed_id, "query_routes", total_started);

    let routes: Vec<catenary::models::Route> = routes_pg_schema::dsl::routes
        .filter(routes_pg_schema::dsl::chateau.eq(chateau_id))
        .select(catenary::models::Route::as_select())
        .load::<catenary::models::Route>(conn)
        .await?;

    //It's stranged to have a good transit agency with no routes! What is this, Irvine?
    //This is logged just so we know, but perhaps it is not a crash.
    //Some GTFS files may be considered valid with no data because of agencies without service during off-season!
    if routes.is_empty() {
        println!("No routes found for chateau {}", chateau_id);
    }

    let cpu_started = current_thread_cpu_time();
    //this is so we can quickly lookup the route information here by id
    let mut route_id_to_route: AHashMap<String, catenary::models::Route> = AHashMap::new();

    for route in routes {
        route_id_to_route.insert(route.route_id.clone(), route);
    }

    //lock this table so it can't be edited anymore!
    let route_id_to_route = route_id_to_route;
    cpu_timings.add_since("route_index", cpu_started);

    // Santa Cruz Metro requires supplemental data for better vehicle tracking accuracy
    let santa_cruz_supp_data = match chateau_id {
        "santacruzmetro" => {
            let route_ids = &route_id_to_route
                .keys()
                .map(|x| x.to_string())
                .collect::<Vec<String>>();

            let fetch_santa_cruz_supp =
                catenary::santa_cruz::fetch_santa_cruz_clever_data(route_ids);

            match fetch_santa_cruz_supp.await {
                Ok(santa_cruz_supp) => {
                    let mut hashmap_by_vehicle = AHashMap::new();

                    for s in santa_cruz_supp {
                        hashmap_by_vehicle.insert(s.vid.clone(), s);
                    }

                    Some(hashmap_by_vehicle)
                }
                Err(e) => {
                    println!("Error fetching santa cruz data: {}", e);
                    None
                }
            }
        }
        _ => None,
    };

    // Collects all Trip IDs referenced in the RT feeds (Vehicles, TripUpdates, Alerts)
    // to perform a single batch lookup against the cache/DB!
    let stage = Instant::now();
    set_stage(
        chateau_id,
        realtime_feed_id,
        "collect_rt_trip_ids",
        total_started,
    );

    let mut trip_ids_to_lookup: AHashSet<String> = AHashSet::new();
    // The platform snapshot includes trains with no timing entity. Load their
    // static trip and itinerary metadata alongside the normal realtime IDs.
    if let TrackData::Trenitalia(snapshot) = &fetched_track_data {
        trip_ids_to_lookup.extend(snapshot.values().flat_map(|trips| trips.keys().cloned()));
    }
    let mut nyct_rt_trip_contexts: AHashMap<String, NyctRtTripContext> = AHashMap::new();

    for realtime_feed_id in this_chateau.realtime_feeds.iter().flatten() {
        if let Some(vehicle_gtfs_rt_for_feed_id) = authoritative_gtfs_rt
            .get_async(&(realtime_feed_id.clone(), GtfsRtType::VehiclePositions))
            .await
        {
            let vehicle_gtfs_rt_for_feed_id = vehicle_gtfs_rt_for_feed_id.get();
            let cpu_started = current_thread_cpu_time();

            for vehicle_entity in vehicle_gtfs_rt_for_feed_id.entities().iter() {
                if let Some(vehicle_pos) = &vehicle_entity.vehicle {
                    let assigned_trip_id =
                        if chateau_id == "deutschland" && realtime_feed_id == "f-tlms~rt" {
                            vehicle_pos
                                .vehicle
                                .as_ref()
                                .and_then(|v| v.id.as_ref())
                                .and_then(|vid| assigned_dresden_trips.get(vid.as_str()).cloned())
                        } else {
                            None
                        };

                    if let Some(trip_id) = assigned_trip_id {
                        trip_ids_to_lookup.insert(trip_id);
                    } else if let Some(trip) = &vehicle_pos.trip {
                        if let Some(trip_id) = &trip.trip_id {
                            trip_ids_to_lookup.insert(trip_id.clone());
                        }
                    }
                }
            }
            cpu_timings.add_since("collect_rt_trip_ids", cpu_started);
        }

        if let Some(trip_gtfs_rt_for_feed_id) = authoritative_gtfs_rt
            .get_async(&(realtime_feed_id.clone(), GtfsRtType::TripUpdates))
            .await
        {
            let trip_gtfs_rt_for_feed_id = trip_gtfs_rt_for_feed_id.get();
            let cpu_started = current_thread_cpu_time();

            for trip_entity in trip_gtfs_rt_for_feed_id.entities().iter() {
                if let Some(trip_update) = &trip_entity.trip_update {
                    if let Some(trip_id) = &trip_update.trip.trip_id {
                        trip_ids_to_lookup.insert(trip_id.clone());
                    }
                    if is_nyct_subway_feed(chateau_id, realtime_feed_id.as_str()) {
                        if let Some(trip_id) = &trip_update.trip.trip_id {
                            nyct_rt_trip_contexts
                                .entry(trip_id.clone())
                                .or_insert_with(|| NyctRtTripContext {
                                    route_id: trip_update.trip.route_id.clone(),
                                    direction_id: trip_update.trip.direction_id,
                                    start_date: parse_gtfs_rt_date(&trip_update.trip.start_date),
                                });
                        }
                    }

                    if let Some(trip_property) = &trip_update.trip_properties {
                        if let Some(trip_id) = &trip_property.trip_id {
                            trip_ids_to_lookup.insert(trip_id.clone());
                        }
                    }
                }
            }
            cpu_timings.add_since("collect_rt_trip_ids", cpu_started);
        }

        if let Some(alert_gtfs_rt_for_feed_id) = authoritative_gtfs_rt
            .get_async(&(realtime_feed_id.clone(), GtfsRtType::Alerts))
            .await
        {
            let alert_gtfs_rt_for_feed_id = alert_gtfs_rt_for_feed_id.get();
            let cpu_started = current_thread_cpu_time();

            for alert_entity in alert_gtfs_rt_for_feed_id.entities().iter() {
                if let Some(alert) = &alert_entity.alert {
                    for entity in alert.informed_entity.iter() {
                        if let Some(trip) = &entity.trip {
                            if let Some(trip_id) = &trip.trip_id {
                                trip_ids_to_lookup.insert(trip_id.clone());
                            }
                        }
                    }
                }
            }
            cpu_timings.add_since("collect_rt_trip_ids", cpu_started);
        }

        let mut is_subway_feed_nyc = false;
        //let mut second_decode_nyc_subway: Option<catenary::mta_gtfs_rt::nyct::FeedMessage> = None;
        let mut second_decode_nyc_subway_sorted_by_trip_update_id: Option<
            std::collections::HashMap<String, catenary::mta_gtfs_rt::nyct::FeedEntity>,
        > = None;

        //New York City Subway specific, identify is it a subway feed?
        if chateau_id == "nyct"
            && matches!(
                realtime_feed_id.as_str(),
                "f-mta~nyc~rt~subway~1~2~3~4~5~6~7"
                    | "f-mta~nyc~rt~subway~a~c~e"
                    | "f-mta~nyc~rt~subway~b~d~f~m"
                    | "f-mta~nyc~rt~subway~g"
                    | "f-mta~nyc~rt~subway~j~z"
                    | "f-mta~nyc~rt~subway~l"
                    | "f-mta~nyc~rt~subway~n~q~r~w"
                    | "f-mta~nyc~rt~subway~sir"
            )
        {
            is_subway_feed_nyc = true;

            // A second decoder is used to extract the special track numbers and train ids

            let client = reqwest::Client::new();

            let url_to_fetch = catenary::mta_gtfs_rt::URLS_LOOKUP
                .iter()
                .find(|(id, _)| *id == realtime_feed_id.as_str())
                .map(|(_, url)| *url);

            if let Some(url) = url_to_fetch {
                let response = client.get(url).send().await;
                println!("Fetching NYCT subway for second decoder from url: {}", url);

                match response {
                    Ok(response) => {
                        if response.status().is_success() {
                            if let Ok(bytes) = response.bytes().await {
                                let cpu_started = current_thread_cpu_time();
                                match catenary::mta_gtfs_rt::nyct::FeedMessage::decode(
                                    bytes.as_ref(),
                                ) {
                                    Ok(feed) => {
                                        // second_decode_nyc_subway = Some(feed);

                                        let mut table = std::collections::HashMap::new();

                                        for entity in feed.entity {
                                            table.insert(entity.id.clone(), entity.clone());
                                        }

                                        second_decode_nyc_subway_sorted_by_trip_update_id =
                                            Some(table);
                                    }
                                    Err(e) => {
                                        println!(
                                            "Error decoding NYCT subway feed for second decoder: {}",
                                            e
                                        );
                                    }
                                }
                                cpu_timings.add_since("nyct_second_decode", cpu_started);
                            } else {
                                println!(
                                    "Error getting bytes from NYCT subway feed response for second decoder"
                                );
                            }
                        } else {
                            println!(
                                "Non-success status code {} when fetching NYCT subway feed for second decoder",
                                response.status()
                            );
                        }
                    }
                    Err(e) => {
                        println!("Error fetching NYCT subway feed for second decoder: {}", e);
                    }
                }
            }
        }

        let stage = Instant::now();
        set_stage(
            chateau_id,
            realtime_feed_id,
            "load_trip_cache_or_database",
            total_started,
        );

        let cpu_started = current_thread_cpu_time();
        // Amtrak's static feed can be replaced while its trains are still running.
        // Refresh active trip metadata periodically rather than retaining a stale
        // trip_short_name (or itinerary) for the lifetime of the realtime trip.
        let now = catenary::time_compat::utc_now();
        if chateau_id == "amtrak"
            && now.signed_duration_since(compressed_trip_internal_cache.last_time_full_refreshed)
                >= chrono::Duration::minutes(5)
        {
            compressed_trip_internal_cache.compressed_trips.clear();
            compressed_trip_internal_cache.last_time_full_refreshed = now;
        }

        // Remove trips not in the current lookup set using retain (avoids intermediate Vec allocation)
        compressed_trip_internal_cache
            .compressed_trips
            .retain(|k, _| trip_ids_to_lookup.contains(k.as_str()));

        let trip_start = std::time::Instant::now();

        // Optimize DB load by only fetching trips that aren't already in the internal cache
        let trip_ids_to_lookup_to_hit = trip_ids_to_lookup
            .iter()
            .filter(|x| {
                !compressed_trip_internal_cache
                    .compressed_trips
                    .contains_key(x.as_str())
            })
            .collect::<Vec<&String>>();
        cpu_timings.add_since("trip_cache_prepare", cpu_started);

        let trips = catenary::models::CompressedTrip::query()
            .filter(catenary::schema::gtfs::trips_compressed::dsl::chateau.eq(&chateau_id))
            .filter(
                catenary::schema::gtfs::trips_compressed::dsl::trip_id
                    .eq_any(&trip_ids_to_lookup_to_hit),
            )
            .select(catenary::models::CompressedTrip::as_select()).load::<catenary::models::CompressedTrip>(conn)
            .await.map_err(|e| {
                tracing::error!(chateau = %chateau_id, error = ?e, "Direct gtfs.trips_compressed lookup failed");
                e
            })?;

        let trip_duration = trip_start.elapsed();

        let cpu_started = current_thread_cpu_time();
        let mut trip_id_to_trip: AHashMap<String, catenary::models::CompressedTrip> =
            AHashMap::new();

        for trip in trips {
            // Multiple static ingests can contain the same Amtrak trip_id.
            // Prefer a row with a public train number without inspecting
            // ingestion provenance.
            if chateau_id == "amtrak" {
                let should_replace = trip_id_to_trip.get(&trip.trip_id).map_or(true, |existing| {
                    let has_name = |trip: &catenary::models::CompressedTrip| {
                        trip.trip_short_name
                            .as_deref()
                            .is_some_and(|name| !name.trim().is_empty())
                    };
                    has_name(&trip) && !has_name(existing)
                });
                if !should_replace {
                    continue;
                }
            }
            trip_id_to_trip.insert(trip.trip_id.clone(), trip);
        }

        for (trip_id, trips_in_cache) in compressed_trip_internal_cache.compressed_trips {
            trip_id_to_trip.insert(trip_id.clone(), trips_in_cache.clone());
        }
        cpu_timings.add_since("trip_cache_merge", cpu_started);

        if chateau_id == "sncf" {
            if let TrackData::Sncf(Some(sncf_data)) = &fetched_track_data {
                let sncf_train_nums = sncf_data
                    .track_lookup
                    .keys()
                    .map(|x| x.as_str())
                    .collect::<Vec<&str>>();

                if !sncf_train_nums.is_empty() {
                    let missing_sncf_trips = catenary::models::CompressedTrip::query()
                        .filter(
                            catenary::schema::gtfs::trips_compressed::dsl::chateau.eq(chateau_id),
                        )
                        .filter(
                            catenary::schema::gtfs::trips_compressed::dsl::trip_short_name
                                .eq_any(&sncf_train_nums),
                        )
                        .select(catenary::models::CompressedTrip::as_select())
                        .load::<catenary::models::CompressedTrip>(conn)
                        .await?;

                    let candidate_service_ids = missing_sncf_trips
                        .iter()
                        .map(|trip| trip.service_id.to_string())
                        .collect::<AHashSet<String>>()
                        .into_iter()
                        .collect::<Vec<String>>();

                    let candidate_calendars = catenary::schema::gtfs::calendar::dsl::calendar
                        .filter(catenary::schema::gtfs::calendar::dsl::chateau.eq(chateau_id))
                        .filter(
                            catenary::schema::gtfs::calendar::dsl::service_id
                                .eq_any(&candidate_service_ids),
                        )
                        .load::<catenary::models::Calendar>(conn)
                        .await?;

                    let candidate_calendar_dates =
                        catenary::schema::gtfs::calendar_dates::dsl::calendar_dates
                            .filter(
                                catenary::schema::gtfs::calendar_dates::dsl::chateau.eq(chateau_id),
                            )
                            .filter(
                                catenary::schema::gtfs::calendar_dates::dsl::service_id
                                    .eq_any(&candidate_service_ids),
                            )
                            .load::<catenary::models::CalendarDate>(conn)
                            .await?;

                    let calendar_structure =
                        catenary::make_calendar_structure_from_pg_single_chateau(
                            candidate_calendars,
                            candidate_calendar_dates,
                        );

                    use std::str::FromStr;
                    let tz = catenary::time_compat::Tz::from_str("Europe/Paris")
                        .unwrap_or(catenary::time_compat::UTC);
                    let today = catenary::time_compat::utc_now()
                        .with_timezone(&tz)
                        .naive_local()
                        .date();

                    let mut trips_by_short_name: AHashMap<
                        String,
                        Vec<catenary::models::CompressedTrip>,
                    > = AHashMap::new();
                    for trip in missing_sncf_trips {
                        if let Some(short_name) = &trip.trip_short_name {
                            trips_by_short_name
                                .entry(short_name.to_string())
                                .or_default()
                                .push(trip);
                        }
                    }

                    for (_, mut trips) in trips_by_short_name {
                        let mut active_trip = trips
                            .iter()
                            .find(|trip| {
                                calendar_structure
                                    .get(trip.service_id.as_str())
                                    .map(|service| catenary::datetime_in_service(service, today))
                                    .unwrap_or(false)
                            })
                            .cloned();

                        if active_trip.is_none() && trips.len() == 1 {
                            active_trip = Some(trips.pop().unwrap());
                        }

                        if let Some(trip) = active_trip {
                            trip_ids_to_lookup.insert(trip.trip_id.clone());
                            trip_id_to_trip.insert(trip.trip_id.clone(), trip);
                        }
                    }
                }
            }
        }

        let mut nyct_rt_trip_id_to_static_trip_ids: AHashMap<String, Vec<String>> = AHashMap::new();

        if chateau_id == "nyct" {
            let missing_nyct_trip_ids = trip_ids_to_lookup
                .iter()
                .filter(|id| {
                    !trip_id_to_trip.contains_key(id.as_str())
                        && nyct_rt_trip_contexts.contains_key(id.as_str())
                })
                .cloned()
                .collect::<Vec<String>>();

            if !missing_nyct_trip_ids.is_empty() {
                let route_ids_to_match = missing_nyct_trip_ids
                    .iter()
                    .filter_map(|id| nyct_rt_trip_contexts.get(id))
                    .filter_map(|ctx| ctx.route_id.clone())
                    .collect::<AHashSet<String>>()
                    .into_iter()
                    .collect::<Vec<String>>();

                let mut query = catenary::models::CompressedTrip::query().into_boxed();

                query = query
                    .filter(catenary::schema::gtfs::trips_compressed::dsl::chateau.eq(chateau_id))
                    .filter(
                        sql::<Text>("substr(trip_id, strpos(trip_id, '_') + 1)")
                            .eq_any(&missing_nyct_trip_ids),
                    );

                if !route_ids_to_match.is_empty() {
                    query = query.filter(
                        catenary::schema::gtfs::trips_compressed::dsl::route_id
                            .eq_any(&route_ids_to_match),
                    );
                }

                let nyct_candidate_trips = query
                    .select(catenary::models::CompressedTrip::as_select())
                    .load::<catenary::models::CompressedTrip>(conn)
                    .await?;

                let candidate_service_ids = nyct_candidate_trips
                    .iter()
                    .map(|trip| trip.service_id.to_string())
                    .collect::<AHashSet<String>>()
                    .into_iter()
                    .collect::<Vec<String>>();

                let nyct_candidate_calendars = catenary::schema::gtfs::calendar::dsl::calendar
                    .filter(catenary::schema::gtfs::calendar::dsl::chateau.eq(chateau_id))
                    .filter(
                        catenary::schema::gtfs::calendar::dsl::service_id
                            .eq_any(&candidate_service_ids),
                    )
                    .load::<catenary::models::Calendar>(conn)
                    .await?;

                let nyct_candidate_calendar_dates =
                    catenary::schema::gtfs::calendar_dates::dsl::calendar_dates
                        .filter(catenary::schema::gtfs::calendar_dates::dsl::chateau.eq(chateau_id))
                        .filter(
                            catenary::schema::gtfs::calendar_dates::dsl::service_id
                                .eq_any(&candidate_service_ids),
                        )
                        .load::<catenary::models::CalendarDate>(conn)
                        .await?;

                let nyct_calendar_structure =
                    catenary::make_calendar_structure_from_pg_single_chateau(
                        nyct_candidate_calendars,
                        nyct_candidate_calendar_dates,
                    );

                let mut candidates_by_rt_id: AHashMap<
                    String,
                    Vec<catenary::models::CompressedTrip>,
                > = AHashMap::new();

                for candidate in nyct_candidate_trips {
                    let suffix = candidate
                        .trip_id
                        .split_once('_')
                        .map(|(_, suffix)| suffix)
                        .unwrap_or(candidate.trip_id.as_str());

                    candidates_by_rt_id
                        .entry(suffix.to_string())
                        .or_default()
                        .push(candidate);
                }

                let mut fixed_id_count = 0usize;

                for rt_trip_id in missing_nyct_trip_ids {
                    let Some(candidates) = candidates_by_rt_id.get(&rt_trip_id) else {
                        continue;
                    };

                    let Some(ctx) = nyct_rt_trip_contexts.get(&rt_trip_id) else {
                        continue;
                    };

                    let mut narrowed = candidates
                        .iter()
                        .filter(|candidate| {
                            ctx.route_id
                                .as_ref()
                                .map(|route_id| candidate.route_id == *route_id)
                                .unwrap_or(true)
                        })
                        .filter(
                            |candidate| match (ctx.direction_id, candidate.direction_id) {
                                // Catenary stores static direction_id as Option<bool>.
                                // false -> 0, true -> 1.
                                (Some(rt_direction_id), Some(static_direction_id)) => {
                                    static_direction_id == (rt_direction_id != 0)
                                }
                                _ => true,
                            },
                        )
                        .collect::<Vec<_>>();

                    if let Some(start_date) = ctx.start_date {
                        let active = narrowed
                            .iter()
                            .copied()
                            .filter(|candidate| {
                                nyct_calendar_structure
                                    .get(candidate.service_id.as_str())
                                    .map(|service| {
                                        catenary::datetime_in_service(service, start_date)
                                    })
                                    .unwrap_or(false)
                            })
                            .collect::<Vec<_>>();

                        if !active.is_empty() {
                            narrowed = active;
                        }
                    }

                    narrowed.sort_by(|a, b| a.trip_id.cmp(&b.trip_id));
                    narrowed.dedup_by(|a, b| a.trip_id == b.trip_id);

                    if narrowed.len() == 1 {
                        let static_trip = (*narrowed[0]).clone();

                        nyct_rt_trip_id_to_static_trip_ids
                            .entry(rt_trip_id.clone())
                            .or_default()
                            .push(static_trip.trip_id.clone());

                        // Critical alias:
                        // RT key "093950_1..S03R" now resolves to static trip metadata
                        // "ASP26GEN-1039-Saturday-00_093950_1..S03R" or whichever
                        // service_id is active for start_date.
                        trip_id_to_trip.insert(rt_trip_id.clone(), static_trip);

                        fixed_id_count += 1;
                    } else {
                        println!(
                            "NYCT trip id suffix {} resolved to {} active static candidates; leaving unresolved",
                            rt_trip_id,
                            narrowed.len()
                        );
                    }
                }

                println!(
                    "Fixed {} NYCT subway realtime trip ids via trip_id suffix + service-date matching",
                    fixed_id_count
                );
            }
        }

        let trip_id_to_trip = trip_id_to_trip;

        let cpu_started = current_thread_cpu_time();
        let service_ids_to_lookup = trip_id_to_trip
            .iter()
            .map(|x| x.1.service_id.clone())
            .collect::<AHashSet<CompactString>>()
            .into_iter()
            .map(|x| x.to_string())
            .collect::<Vec<String>>();

        let pool_cal = pool.clone();
        let service_ids_cal = service_ids_to_lookup.clone();
        let chateau_cal = chateau_id.to_string();
        let calendar_future = async move {
            let mut conn = pool_cal
                .get()
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            catenary::schema::gtfs::calendar::dsl::calendar
                .filter(catenary::schema::gtfs::calendar::dsl::chateau.eq(&chateau_cal))
                .filter(catenary::schema::gtfs::calendar::dsl::service_id.eq_any(&service_ids_cal))
                .load::<catenary::models::Calendar>(&mut conn)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        };

        let pool_cd = pool.clone();
        let service_ids_cd = service_ids_to_lookup.clone();
        let chateau_cd = chateau_id.to_string();
        let calendar_dates_future = async move {
            let mut conn = pool_cd
                .get()
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            catenary::schema::gtfs::calendar_dates::dsl::calendar_dates
                .filter(catenary::schema::gtfs::calendar_dates::dsl::chateau.eq(&chateau_cd))
                .filter(
                    catenary::schema::gtfs::calendar_dates::dsl::service_id.eq_any(&service_ids_cd),
                )
                .load::<catenary::models::CalendarDate>(&mut conn)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        };

        let missing_trip_ids = trip_ids_to_lookup
            .iter()
            .filter(|x| !trip_id_to_trip.contains_key(x.as_str()))
            .cloned()
            .collect::<AHashSet<String>>();

        let mut stop_ids_to_lookup: AHashSet<String> = AHashSet::new();

        let mut vehicle_id_to_closest_temporal_stop_update: AHashMap<
            CompactString,
            CompactStopTimeUpdate,
        > = AHashMap::new();

        let current_time_unix_timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // Used for cache fallback
        let empty_scheduled_stops_option: Option<AHashSet<std::sync::Arc<str>>> = None;
        cpu_timings.add_since("lookup_planning", cpu_started);

        if let Some(trip_gtfs_rt_for_feed_id) = authoritative_gtfs_rt
            .get_async(&(realtime_feed_id.clone(), GtfsRtType::TripUpdates))
            .await
        {
            let trip_gtfs_rt_for_feed_id = trip_gtfs_rt_for_feed_id.get();
            let cpu_started = current_thread_cpu_time();
            let ref_epoch = trip_gtfs_rt_for_feed_id.reference_epoch;

            for trip_entity in trip_gtfs_rt_for_feed_id.entities().iter() {
                // A realtime-only terminal platform may inherit its parent's name.
                if let Some(parent) = trip_entity
                    .stop
                    .as_ref()
                    .and_then(|stop| stop.parent_station.as_ref())
                {
                    stop_ids_to_lookup.insert(parent.clone());
                }

                if let Some(trip_update) = &trip_entity.trip_update {
                    if let Some(trip_id) = &trip_update.trip.trip_id {
                        if catenary::departure_realtime::needs_departure_stop_index_compact(
                            trip_update,
                            trip_id_to_trip.contains_key(trip_id.as_str()),
                        ) {
                            if let Some(terminal) =
                                catenary::departure_realtime::compact_headsign_terminal_stop_id(
                                    trip_update,
                                )
                            {
                                stop_ids_to_lookup.insert(terminal.to_string());
                            }
                        }

                        // Also add ALL stop_ids to lookup so we have their coordinates for trajectories
                        if ALLOWED_CHATEAUX.contains(&chateau_id) {
                            let route_id = trip_update.trip.route_id.as_ref();
                            let route_type = route_id
                                .and_then(|r_id| route_id_to_route.get(r_id))
                                .map(|route| route.route_type);
                            let should_add = trajectory_route_allowed(
                                chateau_id,
                                route_id.map(|id| id.as_ref()),
                                route_type,
                            );
                            if should_add {
                                for stu in &trip_update.stop_time_update {
                                    if let Some(stop_id) = &stu.stop_id {
                                        stop_ids_to_lookup.insert(stop_id.to_string());
                                    }
                                }
                            }
                        }

                        // Determine the "active" stop time update for interpolation.
                        // Logic:
                        // 1. If a stop time update brackets the current time (arrival < now < departure), use it.
                        // 2. Otherwise, sort by time and select the next chronological arrival/departure.
                        // 3. Fallback: If all departures are past, use the final stop.
                        let closest_stop_time_update = find_closest_stop_time_update(
                            &trip_update.stop_time_update,
                            current_time_unix_timestamp,
                            ref_epoch,
                        );

                        if let Some(closest_stop_time_update) = closest_stop_time_update {
                            let vehicle_id = trip_update
                                .vehicle
                                .as_ref()
                                .and_then(|vehicle| vehicle.id.clone());

                            if let Some(vehicle_id) = vehicle_id {
                                if chateau_id == "santacruzmetro" {
                                    println!(
                                        "Inserting santacruzmetro vehicle {}, {:?}",
                                        vehicle_id, closest_stop_time_update.stop_id
                                    );
                                }

                                vehicle_id_to_closest_temporal_stop_update
                                    .insert(vehicle_id.into(), closest_stop_time_update);
                            }
                        }
                    }
                }
            }
            cpu_timings.add_since("lookup_planning", cpu_started);
        }

        let cpu_started = current_thread_cpu_time();
        let mut list_of_itinerary_patterns_to_lookup: AHashSet<String> = AHashSet::new();
        for trip in trip_id_to_trip.values() {
            list_of_itinerary_patterns_to_lookup.insert(trip.itinerary_pattern_id.clone());
        }
        compressed_trip_internal_cache.compressed_trips = trip_id_to_trip.clone();

        // Execute all heavy DB lookups in parallel via tokio join
        let pool_stops = pool.clone();
        let stop_ids_stops = stop_ids_to_lookup.iter().cloned().collect::<Vec<_>>();
        let chateau_stops = chateau_id.to_string();
        let stops_future = async move {
            if stop_ids_stops.is_empty() {
                return Ok(vec![]);
            }
            let mut conn = pool_stops
                .get()
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            let stops_answer = catenary::schema::gtfs::stops::dsl::stops
                .filter(catenary::schema::gtfs::stops::dsl::chateau.eq(&chateau_stops))
                .filter(catenary::schema::gtfs::stops::dsl::gtfs_id.eq_any(&stop_ids_stops))
                .select(catenary::models::Stop::as_select())
                .load::<catenary::models::Stop>(&mut conn)
                .await;

            match stops_answer {
                Ok(stops) => Ok(stops),
                Err(e) => {
                    println!("Error fetching stops: {}", e);
                    Ok(vec![])
                }
            }
        };

        let pool_ip = pool.clone();
        let list_ip = list_of_itinerary_patterns_to_lookup
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let list_ip_2 = list_ip.clone();
        let chateau_ip = chateau_id.to_string();

        let itinerary_patterns_future = async move {
            let mut conn = pool_ip
                .get()
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            catenary::schema::gtfs::itinerary_pattern_meta::dsl::itinerary_pattern_meta
                .filter(
                    catenary::schema::gtfs::itinerary_pattern_meta::dsl::chateau.eq(&chateau_ip),
                )
                .filter(
                    catenary::schema::gtfs::itinerary_pattern_meta::dsl::itinerary_pattern_id
                        .eq_any(&list_ip),
                )
                .select(catenary::models::ItineraryPatternMeta::as_select())
                .load::<catenary::models::ItineraryPatternMeta>(&mut conn)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        };

        let pool_ipr = pool.clone();
        let chateau_ipr = chateau_id.to_string();
        let itinerary_pattern_rows_future = async move {
            let mut conn = pool_ipr
                .get()
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            // Full itinerary timing is needed for realtime stop matching.
            // The reader prefers v2 trip-major data and falls back per itinerary.
            catenary::maple_v2_reader::load_trip_rows(&mut conn, &chateau_ipr, &list_ip_2)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        };

        // Query for stops with parent_station to build parent-child mappings
        let pool_parent_stops = pool.clone();
        let chateau_parent_stops = chateau_id.to_string();
        let parent_stops_future = async move {
            let mut conn = pool_parent_stops
                .get()
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?;
            catenary::schema::gtfs::stops::dsl::stops
                .filter(catenary::schema::gtfs::stops::dsl::chateau.eq(&chateau_parent_stops))
                .filter(catenary::schema::gtfs::stops::dsl::parent_station.is_not_null())
                .select((
                    catenary::schema::gtfs::stops::dsl::gtfs_id,
                    catenary::schema::gtfs::stops::dsl::parent_station,
                ))
                .load::<(String, Option<String>)>(&mut conn)
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
        };

        cpu_timings.add_since("lookup_planning", cpu_started);

        let join_start = std::time::Instant::now();
        let (
            calendar,
            calendar_dates,
            stops,
            itinerary_pattern_meta_list,
            itinerary_pattern_rows,
            parent_stops,
        ) = tokio::try_join!(
            calendar_future,
            calendar_dates_future,
            stops_future,
            itinerary_patterns_future,
            itinerary_pattern_rows_future,
            parent_stops_future
        )?;

        let itin_lookup_duration = join_start.elapsed();
        let itinerary_pattern_row_duration = join_start.elapsed();

        let cpu_started = current_thread_cpu_time();
        let calendar_structure =
            catenary::make_calendar_structure_from_pg_single_chateau(calendar, calendar_dates);
        cpu_timings.add_since("post_query.calendar_structure", cpu_started);

        // Build parent-child mappings from parent_stops query results
        let cpu_started = current_thread_cpu_time();
        for (stop_id, parent) in &parent_stops {
            if let Some(parent_id) = parent {
                stop_id_to_parent_id.insert(stop_id.clone().into(), parent_id.clone().into());
                parent_id_to_children_ids
                    .entry(parent_id.clone().into())
                    .or_default()
                    .push(stop_id.clone().into());
            }
        }
        cpu_timings.add_since("post_query.parent_stop_indexes", cpu_started);

        let cpu_started = current_thread_cpu_time();
        let stop_id_to_stop_from_postgres: AHashMap<String, catenary::models::Stop> = stops
            .into_iter()
            .map(|stop| (stop.gtfs_id.clone(), stop))
            .collect();
        cpu_timings.add_since("post_query.stop_map", cpu_started);

        // Populate stop_id_to_stop with fetched stops so trajectory calculation has coordinates
        let cpu_started = current_thread_cpu_time();
        for (stop_id, stop) in &stop_id_to_stop_from_postgres {
            stop_id_to_stop
                .entry(stop_id.as_str().into())
                .or_insert_with(|| AspenisedStop {
                    stop_id: Some(stop_id.clone()),
                    stop_name: stop.name.clone().map(|x| {
                        catenary::aspen_dataset::AspenTranslatedString {
                            translation: vec![catenary::aspen_dataset::AspenTranslation {
                                text: x,
                                language: None,
                            }],
                        }
                    }),
                    stop_code: stop.code.clone().map(|x| {
                        catenary::aspen_dataset::AspenTranslatedString {
                            translation: vec![catenary::aspen_dataset::AspenTranslation {
                                text: x,
                                language: None,
                            }],
                        }
                    }),
                    tts_stop_name: None,
                    stop_desc: stop.gtfs_desc.clone().map(|x| {
                        catenary::aspen_dataset::AspenTranslatedString {
                            translation: vec![catenary::aspen_dataset::AspenTranslation {
                                text: x,
                                language: None,
                            }],
                        }
                    }),
                    stop_lat: stop.point.clone().map(|p| p.y as f32),
                    stop_lon: stop.point.clone().map(|p| p.x as f32),
                    zone_id: stop.zone_id.clone(),
                    stop_url: stop.url.clone().map(|x| {
                        catenary::aspen_dataset::AspenTranslatedString {
                            translation: vec![catenary::aspen_dataset::AspenTranslation {
                                text: x,
                                language: None,
                            }],
                        }
                    }),
                    parent_station: stop.parent_station.clone(),
                    stop_timezone: stop.timezone.clone(),
                    wheelchair_boarding: None,
                    level_id: stop.level_id.clone(),
                    platform_code: stop.platform_code.clone().map(|x| {
                        catenary::aspen_dataset::AspenTranslatedString {
                            translation: vec![catenary::aspen_dataset::AspenTranslation {
                                text: x,
                                language: None,
                            }],
                        }
                    }),
                });
        }
        cpu_timings.add_since("post_query.stop_aspenisation", cpu_started);

        let cpu_started = current_thread_cpu_time();
        let mut itinerary_pattern_id_to_itinerary_pattern_meta: AHashMap<
            String,
            catenary::models::ItineraryPatternMeta,
        > = AHashMap::new();

        for meta in itinerary_pattern_meta_list {
            itinerary_pattern_id_to_itinerary_pattern_meta
                .insert(meta.itinerary_pattern_id.clone(), meta);
        }

        let itinerary_pattern_id_to_itinerary_pattern_meta =
            itinerary_pattern_id_to_itinerary_pattern_meta;

        let direction_patterns_to_get: AHashSet<String> =
            itinerary_pattern_id_to_itinerary_pattern_meta
                .values()
                .map(|x| x.direction_pattern_id.clone())
                .flatten()
                .collect();
        cpu_timings.add_since("post_query.itinerary_meta", cpu_started);

        // Direction Patterns (dependent on previous result, so we run it now)
        let direction_patterns =
            catenary::schema::gtfs::direction_pattern_meta::dsl::direction_pattern_meta
                .filter(
                    catenary::schema::gtfs::direction_pattern_meta::dsl::chateau.eq(&chateau_id),
                )
                .filter(
                    catenary::schema::gtfs::direction_pattern_meta::dsl::direction_pattern_id
                        .eq_any(&direction_patterns_to_get),
                )
                .select(catenary::models::DirectionPatternMeta::as_select())
                .load::<catenary::models::DirectionPatternMeta>(conn)
                .await?;

        let cpu_started = current_thread_cpu_time();
        let mut direction_pattern_id_to_direction_pattern_meta: AHashMap<
            String,
            catenary::models::DirectionPatternMeta,
        > = AHashMap::new();

        for direction_pattern in direction_patterns {
            direction_pattern_id_to_direction_pattern_meta.insert(
                direction_pattern.direction_pattern_id.clone(),
                direction_pattern,
            );
        }

        let direction_pattern_id_to_direction_pattern_meta =
            direction_pattern_id_to_direction_pattern_meta;
        cpu_timings.add_since("post_query.direction_meta", cpu_started);

        // Group itinerary rows by pattern ID to allow efficient lookups,
        // and enforce strict sorting by stop_sequence for linear interpolation.
        let cpu_started = current_thread_cpu_time();
        let mut newly_added_patterns = AHashSet::new();

        for (id, meta) in itinerary_pattern_id_to_itinerary_pattern_meta {
            if !accumulated_itinerary_patterns.contains_key(&id) {
                accumulated_itinerary_patterns.insert(id.clone(), (meta, vec![]));
                newly_added_patterns.insert(id);
            }
        }

        for itinerary_pattern_row in itinerary_pattern_rows {
            if newly_added_patterns.contains(&itinerary_pattern_row.itinerary_pattern_id) {
                if let Some(entry) = accumulated_itinerary_patterns
                    .get_mut(&itinerary_pattern_row.itinerary_pattern_id)
                {
                    entry.1.push(CompactItineraryPatternRow {
                        stop_sequence: itinerary_pattern_row.stop_sequence,
                        arrival_time_since_start: itinerary_pattern_row.arrival_time_since_start,
                        departure_time_since_start: itinerary_pattern_row
                            .departure_time_since_start,
                        interpolated_time_since_start: itinerary_pattern_row
                            .interpolated_time_since_start,
                        stop_id: itinerary_pattern_row.stop_id,
                        gtfs_stop_sequence: itinerary_pattern_row.gtfs_stop_sequence,
                        timepoint: itinerary_pattern_row.timepoint,
                        stop_headsign_idx: itinerary_pattern_row.stop_headsign_idx,
                    });
                }
            }
        }
        cpu_timings.add_since("post_query.itinerary_merge", cpu_started);

        let cpu_started = current_thread_cpu_time();
        for (_, rows) in accumulated_itinerary_patterns.values_mut() {
            rows.sort_by(|a, b| a.stop_sequence.cmp(&b.stop_sequence));
        }
        cpu_timings.add_since("post_query.itinerary_sort", cpu_started);

        let cpu_started = current_thread_cpu_time();
        let itinerary_pattern_row_lookups: AHashMap<String, ItineraryRowLookup> =
            accumulated_itinerary_patterns
                .iter()
                .map(|(pattern_id, (_, rows))| (pattern_id.clone(), ItineraryRowLookup::new(rows)))
                .collect();
        cpu_timings.add_since("post_query.itinerary_indexes", cpu_started);

        let stage = Instant::now();
        set_stage(
            chateau_id,
            realtime_feed_id,
            "build_stop_indexes",
            total_started,
        );

        let cpu_started = current_thread_cpu_time();
        let mut itinerary_pattern_id_to_scheduled_stop_ids: AHashMap<
            String,
            Option<AHashSet<std::sync::Arc<str>>>,
        > = AHashMap::new();
        for (id, (_, rows)) in &accumulated_itinerary_patterns {
            let set: AHashSet<std::sync::Arc<str>> = rows
                .iter()
                .map(|x| std::sync::Arc::from(x.stop_id.as_str()))
                .collect();
            itinerary_pattern_id_to_scheduled_stop_ids.insert(id.clone(), Some(set));
        }
        cpu_timings.add_since("post_query.scheduled_stop_sets", cpu_started);

        let mut route_ids_to_insert: AHashSet<String> = AHashSet::new();

        for realtime_feed_id in this_chateau.realtime_feeds.iter().flatten() {
            let vehicle_id_to_trip_update_start_time: AHashMap<String, String> = AHashMap::new();

            let stage_vp = Instant::now();
            set_stage(
                chateau_id,
                realtime_feed_id,
                "process_vehicle_positions",
                total_started,
            );

            if let Some(vehicle_gtfs_rt_for_feed_id) = authoritative_gtfs_rt
                .get_async(&(realtime_feed_id.clone(), GtfsRtType::VehiclePositions))
                .await
            {
                let vehicle_gtfs_rt_for_feed_id = vehicle_gtfs_rt_for_feed_id.get();
                let cpu_started = current_thread_cpu_time();

                for vehicle_entity in vehicle_gtfs_rt_for_feed_id.entities().iter() {
                    if let Some(vehicle_pos) = &vehicle_entity.vehicle {
                        let assigned_trip_id = if chateau_id == "deutschland"
                            && realtime_feed_id == "f-tlms~rt"
                        {
                            vehicle_pos
                                .vehicle
                                .as_ref()
                                .and_then(|v| v.id.as_ref())
                                .and_then(|vid| assigned_dresden_trips.get(vid.as_str()).cloned())
                        } else {
                            None
                        };

                        let recalculate_route_id: Option<String> = match assigned_trip_id
                            .as_ref()
                            .or(vehicle_pos.trip.as_ref().and_then(|t| t.trip_id.as_ref()))
                        {
                            Some(trip_id) => {
                                let compressed_trip = trip_id_to_trip.get(trip_id);
                                match compressed_trip {
                                    Some(compressed_trip) => {
                                        let route =
                                            route_id_to_route.get(&compressed_trip.route_id);
                                        match route {
                                            Some(route) => Some(route.route_id.clone()),
                                            None => vehicle_pos
                                                .trip
                                                .as_ref()
                                                .and_then(|t| t.route_id.clone()),
                                        }
                                    }
                                    None => {
                                        vehicle_pos.trip.as_ref().and_then(|t| t.route_id.clone())
                                    }
                                }
                            }
                            None => vehicle_pos.trip.as_ref().and_then(|t| t.route_id.clone()),
                        };

                        let mut position = vehicle_pos.position.as_ref().map(|position| {
                            let bearing = match realtime_feed_id.as_str() {
                                "f-mta~nyc~rt~bustime" => {
                                    position.bearing.map(|b| (90.0 - b).rem_euclid(360.0))
                                }
                                _ => position.bearing,
                            };

                            CatenaryRtVehiclePosition {
                                latitude: position.latitude,
                                longitude: position.longitude,
                                bearing: bearing,
                                odometer: position.odometer,
                                speed: match chateau_id {
                                    "vy~yhtymä~oyj" => position.speed.map(|x| x / 3.6),
                                    _ => position.speed,
                                },
                            }
                        });

                        if santa_cruz_supp_data.is_some() {
                            if let Some(santa_cruz_supp_data) = &santa_cruz_supp_data {
                                if let Some(santa_cruz_supp_data) =
                                    santa_cruz_supp_data.get(&vehicle_entity.id)
                                {
                                    position = Some(CatenaryRtVehiclePosition {
                                        latitude: santa_cruz_supp_data.lat,
                                        longitude: santa_cruz_supp_data.lon,
                                        bearing: Some(santa_cruz_supp_data.heading),
                                        odometer: position.as_ref().map(|x| x.odometer).flatten(),
                                        speed: Some(santa_cruz_supp_data.speed_metres_per_second),
                                    });
                                }
                            }
                        }

                        // Determine the next stop event to calculate delays relative to the schedule.
                        let current_stop_event = match &vehicle_pos.vehicle {
                            None => None,
                            Some(vehicle) => match &vehicle.id {
                                Some(vehicle_id) => vehicle_id_to_closest_temporal_stop_update
                                    .get(vehicle_id.as_str()),
                                None => None,
                            },
                        };

                        if chateau_id == "santacruzmetro" {
                            if let Some(current_stop_event) = current_stop_event {
                                println!(
                                    "santacruzmetro Current stop event, vehicle {}, route {:?}: {:?}",
                                    vehicle_entity.id, recalculate_route_id, current_stop_event
                                );
                            } else {
                                println!(
                                    "santacruzmetro Current stop event, vehicle {}, route {:?}: None",
                                    vehicle_entity.id, recalculate_route_id
                                );
                            }
                        }

                        let trip_headsign = vehicle_pos.trip.as_ref().and_then(|trip| {
                            let tid = assigned_trip_id.as_ref().or(trip.trip_id.as_ref())?;
                            trip_id_to_trip.get(tid).and_then(|trip| {
                                accumulated_itinerary_patterns
                                    .get(&trip.itinerary_pattern_id)
                                    .map(|x| &x.0)
                                    .and_then(|itinerary_pattern| {
                                        itinerary_pattern
                                            .direction_pattern_id
                                            .as_ref()
                                            .and_then(|direction_pattern_id: &String| {
                                                direction_pattern_id_to_direction_pattern_meta
                                                    .get(direction_pattern_id.as_str())
                                                    .map(|direction_pattern| {
                                                        let mut headsign =
                                                            direction_pattern.headsign_or_destination.clone();

                                                        if let Some(stop_headsigns) =
                                                            &direction_pattern.stop_headsigns_unique_list
                                                        {
                                                            if let Some(current_stop_event) =
                                                                current_stop_event
                                                            {
                                                                if let (Some(itinerary_pattern_rows), Some(row_lookup)) = (
                                                                    accumulated_itinerary_patterns
                                                                        .get(&trip.itinerary_pattern_id)
                                                                        .map(|x| &x.1),
                                                                    itinerary_pattern_row_lookups
                                                                        .get(&trip.itinerary_pattern_id),
                                                                ) {
                                                                    if let Some(matching_itinerary_row) =
                                                                        current_stop_event.stop_id.as_ref().and_then(|current_stop_id| {
                                                                            row_lookup.first_row_for_stop_id(
                                                                                itinerary_pattern_rows,
                                                                                current_stop_id.as_ref(),
                                                                            )
                                                                        })
                                                                    {
                                                                        if let Some(stop_headsign_idx) =
                                                                            matching_itinerary_row.stop_headsign_idx
                                                                        {
                                                                            // Access headsign directly by index - avoids allocating Vec<String>
                                                                            let mut idx = 0usize;
                                                                            for headsign_opt in stop_headsigns.iter() {
                                                                                if let Some(text) = headsign_opt {
                                                                                    if idx == stop_headsign_idx as usize {
                                                                                        headsign = text.clone();
                                                                                        break;
                                                                                    }
                                                                                    idx += 1;
                                                                                }
                                                                            }
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        }

                                                        headsign
                                                    })
                                            })
                                    })
                            })
                        })
                        .map(|headsign| {
                            headsign
                                .replace("-Exact Fare", "")
                                .replace(" - Funded in part by/SB County Measure A", "")
                        });

                        let start_date = vehicle_pos
                            .trip
                            .as_ref()
                            .map(|trip| match &trip.start_date {
                                Some(start_date) => {
                                    match catenary::THROW_AWAY_START_DATES.contains(&chateau_id) {
                                        true => None,
                                        false => match chrono::NaiveDate::parse_from_str(
                                            &start_date,
                                            "%Y%m%d",
                                        ) {
                                            Ok(start_date) => Some(start_date),
                                            Err(_) => None,
                                        },
                                    }
                                }
                                None => None,
                            })
                            .flatten();

                        let mut pos_aspenised = AspenisedVehiclePosition {
                            trip: vehicle_pos.trip.as_ref().map(|trip| {
                                // Prefer the canonical trip_id from the scheduled data when
                                // available (e.g., for Foothill Transit where the realtime
                                // IDs may differ from the database IDs).
                                let corrected_trip_id =
                                    match assigned_trip_id.as_ref().or(trip.trip_id.as_ref()) {
                                        Some(trip_id) => match trip_id_to_trip.get(trip_id) {
                                            Some(static_trip) => Some(static_trip.trip_id.clone()),
                                            None => Some(trip_id.clone()),
                                        },
                                        None => None,
                                    };

                                AspenisedVehicleTripInfo {
                                    trip_id: corrected_trip_id,
                                    direction_id: trip.direction_id,
                                    start_date: start_date,
                                    start_time: trip.start_time.clone(),
                                    schedule_relationship: option_i32_to_schedule_relationship(
                                        &trip.schedule_relationship,
                                    ),
                                    route_id: recalculate_route_id.clone(),
                                    trip_headsign: trip_headsign.as_deref().map(|hs| {
                                        if let Some(existing) = headsign_cache.get(hs) {
                                            existing.clone()
                                        } else {
                                            let arc: Arc<str> = Arc::from(hs);
                                            headsign_cache.insert(hs.to_string(), arc.clone());
                                            arc
                                        }
                                    }),
                                    // Use the original realtime trip_id for lookup into the
                                    // scheduled data; the metadata itself (including
                                    // trip_short_name) comes from Postgres.
                                    trip_short_name: match assigned_trip_id
                                        .as_ref()
                                        .or(trip.trip_id.as_ref())
                                    {
                                        Some(trip_id) => {
                                            let trip = trip_id_to_trip.get(&trip_id.clone());
                                            match trip {
                                                Some(trip) => trip
                                                    .trip_short_name
                                                    .as_ref()
                                                    .map(|x| x.to_string()),
                                                None => None,
                                            }
                                        }
                                        None => None,
                                    },
                                    delay: None,
                                }
                            }),
                            position: position,
                            timestamp: vehicle_pos.timestamp,
                            vehicle: vehicle_pos.vehicle.as_ref().map(|vehicle| {
                                AspenisedVehicleDescriptor {
                                    id: match realtime_feed_id.as_str() {
                                        "f-c28-bctransit~victoriaregionaltransitsystem~rt" => {
                                            vehicle.id.as_ref().map(|x| {
                                                x.as_str().replace("313135", "").to_string()
                                            })
                                        }
                                        _ => vehicle.id.clone(),
                                    },
                                    label: match realtime_feed_id.as_str() {
                                        "f-trimet~rt" | "f-f24-octranspo~rt" => vehicle.id.clone(),
                                        "f-c28-bctransit~victoriaregionaltransitsystem~rt" => {
                                            vehicle.label.as_ref().map(|x| {
                                                x.as_str().replace("313135", "").to_string()
                                            })
                                        }
                                        _ => vehicle.label.clone(),
                                    },
                                    license_plate: vehicle.license_plate.clone(),
                                    wheelchair_accessible: vehicle.wheelchair_accessible,
                                }
                            }),
                            route_type: match realtime_feed_id.as_str() {
                                "f-mta~nyc~rt~lirr" => 2,
                                "f-mta~nyc~rt~mnr" => 2,
                                "f-amtrak~rt" => 2,
                                _ => match &vehicle_pos.trip {
                                    Some(trip) => match &recalculate_route_id {
                                        Some(route_id) => {
                                            let route = route_id_to_route.get(route_id);
                                            match route {
                                                Some(route) => route.route_type,
                                                None => 3,
                                            }
                                        }
                                        None => 3,
                                    },
                                    None => 3,
                                },
                            },
                            current_status: vehicle_pos.current_status.map(|x| x as u8),
                            current_stop_sequence: vehicle_pos
                                .current_stop_sequence
                                .map(|x| x as u16),
                            occupancy_status: vehicle_pos.occupancy_status.map(|x| x as u8),
                            occupancy_percentage: vehicle_pos.occupancy_percentage.map(|x| x as u8),
                            congestion_level: vehicle_pos.congestion_level.map(|x| x as u8),
                            consist: None,
                        };

                        apply_route_type_overrides(
                            realtime_feed_id.as_str(),
                            vehicle_pos,
                            &mut pos_aspenised,
                        );

                        let pos_aspenised = vehicle_pos_supplement(
                            pos_aspenised,
                            &fetch_supplemental_data_positions_metrolink,
                            chateau_id,
                        );

                        let pos_aspenised = match REALTIME_FEEDS_TO_USE_VEHICLE_IDS
                            .contains(&realtime_feed_id.as_str())
                        {
                            true => pos_aspenised.replace_vehicle_label_with_vehicle_id(),
                            false => pos_aspenised,
                        };

                        if let Some(trip_id) =
                            pos_aspenised.trip.as_ref().and_then(|t| t.trip_id.as_ref())
                        {
                            trip_id_to_vehicle_gtfs_rt_id
                                .entry(trip_id.clone())
                                .or_default()
                                .push(vehicle_entity.id.clone());
                        }
                        aspenised_vehicle_positions
                            .insert(vehicle_entity.id.clone(), pos_aspenised);

                        if let Some(trip) = &vehicle_pos.trip {
                            if let Some(route_id) = &trip.route_id {
                                route_ids_to_insert.insert(route_id.clone());
                            }

                            if let Some(trip_id) =
                                assigned_trip_id.as_ref().or(trip.trip_id.as_ref())
                            {
                                let trip = trip_id_to_trip.get(trip_id);
                                if let Some(trip) = &trip {
                                    route_ids_to_insert.insert(trip.route_id.clone());
                                }
                            }
                        }
                    }
                }
                cpu_timings.add_since("vehicle_positions", cpu_started);
            }

            let stage_tu = Instant::now();
            set_stage(
                chateau_id,
                realtime_feed_id,
                "process_trip_updates",
                total_started,
            );

            if let Some(trip_updates_gtfs_rt_for_feed_id) = authoritative_gtfs_rt
                .get_async(&(realtime_feed_id.clone(), GtfsRtType::TripUpdates))
                .await
            {
                let trip_updates_gtfs_rt_for_feed_id = trip_updates_gtfs_rt_for_feed_id.get();
                let mut trip_update_cpu = TripUpdateCpuTimings::default();
                let ref_epoch = trip_updates_gtfs_rt_for_feed_id.reference_epoch;

                for trip_update_entity in trip_updates_gtfs_rt_for_feed_id.entities().iter() {
                    let mut trip_update_phase_started = current_thread_cpu_time();
                    if let Some(trip_update) = &trip_update_entity.trip_update {
                        let trip_id = trip_update.trip.trip_id.clone();

                        let compressed_trip = match &trip_id {
                            Some(trip_id) => trip_id_to_trip.get(trip_id),
                            None => None,
                        };

                        let itinerary_rows = compressed_trip
                            .map(|compressed_trip| {
                                accumulated_itinerary_patterns
                                    .get(&compressed_trip.itinerary_pattern_id)
                                    .map(|x| &x.1)
                            })
                            .flatten();

                        let itinerary_row_lookup = compressed_trip.and_then(|compressed_trip| {
                            itinerary_pattern_row_lookups.get(&compressed_trip.itinerary_pattern_id)
                        });

                        let itinerary_meta = compressed_trip
                            .map(|compressed_trip| {
                                accumulated_itinerary_patterns
                                    .get(&compressed_trip.itinerary_pattern_id)
                                    .map(|x| &x.0)
                            })
                            .flatten();

                        let timezone = itinerary_meta
                            .map(|itinerary_meta| {
                                catenary::time_compat::Tz::from_str(
                                    itinerary_meta.timezone.as_str(),
                                )
                                .ok()
                            })
                            .flatten();

                        let scheduled_stop_ids_hashset = compressed_trip
                            .and_then(|compressed_trip| {
                                itinerary_pattern_id_to_scheduled_stop_ids
                                    .get(&compressed_trip.itinerary_pattern_id)
                            })
                            .unwrap_or(&empty_scheduled_stops_option);

                        if catenary::departure_realtime::needs_departure_stop_index_compact(
                            trip_update,
                            compressed_trip.is_some(),
                        ) {
                            for trip_update in trip_update.stop_time_update.iter() {
                                if let Some(stop_id) = &trip_update.stop_id {
                                    stop_id_to_non_scheduled_trip_ids
                                        .entry(stop_id.as_ref().into())
                                        .and_modify(|x| {
                                            x.push(trip_update_entity.id.clone().into())
                                        })
                                        .or_insert(vec![trip_update_entity.id.clone().into()]);
                                }
                            }
                        }

                        // Resolve fallback destinations after all realtime Stop entities
                        // have been assembled, including added trips reusing static IDs.
                        let trip_headsign = trip_update
                            .trip_properties
                            .as_ref()
                            .and_then(|properties| properties.trip_headsign.as_deref())
                            .filter(|headsign| !headsign.trim().is_empty())
                            .map(Arc::<str>::from);

                        let mut trip_descriptor: AspenRawTripInfo = trip_update.trip.clone().into();

                        if chateau_id == "île~de~france~mobilités"
                            || chateau_id == "lagunabeachtransit"
                        {
                            trip_descriptor.start_time = None;
                        }

                        // Normalize the trip_id in the realtime descriptor to the canonical
                        // trip_id from the scheduled data when available. This ensures that
                        // downstream consumers see IDs consistent with the database even when
                        // the GTFS-rt feed uses a slightly different identifier (e.g.,
                        // Foothill Transit).
                        if let Some(td_trip_id) = &trip_descriptor.trip_id {
                            if let Some(static_trip) = trip_id_to_trip.get(td_trip_id) {
                                // Only overwrite when the scheduled ID differs; otherwise
                                // leave the original as-is.
                                if static_trip.trip_id != *td_trip_id {
                                    trip_descriptor.trip_id = Some(static_trip.trip_id.clone());
                                }
                            }
                        }

                        if trip_descriptor.trip_id.is_some() {
                            let recalculate_route_id: Option<String> =
                                match &trip_update.trip.trip_id {
                                    Some(trip_id) => {
                                        let compressed_trip = trip_id_to_trip.get(trip_id);
                                        match compressed_trip {
                                            Some(compressed_trip) => {
                                                let route = route_id_to_route
                                                    .get(&compressed_trip.route_id);
                                                match route {
                                                    Some(route) => Some(route.route_id.clone()),
                                                    None => trip_update.trip.route_id.clone(),
                                                }
                                            }
                                            None => trip_update.trip.route_id.clone(),
                                        }
                                    }
                                    None => trip_update.trip.route_id.clone(),
                                };

                            if let Some(recalculate_route_id) = recalculate_route_id {
                                trip_descriptor.route_id = Some(recalculate_route_id);
                            }
                        }

                        if catenary::THROW_AWAY_START_DATES.contains(&chateau_id) {
                            trip_descriptor.start_date = None;
                        }
                        cpu_lap(
                            &mut trip_update_cpu.lookup_descriptor,
                            &mut trip_update_phase_started,
                        );

                        let mut consist = None;
                        let mut helium_vehicle_summary_string: Option<String> = None;

                        let mut nyct_stus_copied: Option<
                            Vec<catenary::mta_gtfs_rt::nyct::trip_update::StopTimeUpdate>,
                        > = None;

                        //NYC subway consist analysis
                        if is_subway_feed_nyc {
                            cpu_lap(
                                &mut trip_update_cpu.consist_sources,
                                &mut trip_update_phase_started,
                            );
                            let read_guard = authoritative_nyct_subway_data_cache.read().await;
                            trip_update_phase_started = current_thread_cpu_time();

                            if let Some(ref nyc_subway_data_cache) = *read_guard {
                                if let Some(second_decode_nyc_subway_sorted_by_trip_update_id) =
                                    &second_decode_nyc_subway_sorted_by_trip_update_id
                                {
                                    let nyc_protobuf_version_trip_update =
                                        second_decode_nyc_subway_sorted_by_trip_update_id
                                            .get(&trip_update_entity.id);

                                    if let Some(nyc_protobuf_version_trip_update) =
                                        &nyc_protobuf_version_trip_update
                                    {
                                        //extract the train id

                                        if let Some(nyc_protobuf_trip_update_section) =
                                            &nyc_protobuf_version_trip_update.trip_update
                                        {
                                            nyct_stus_copied = Some(
                                                nyc_protobuf_trip_update_section
                                                    .stop_time_update
                                                    .clone(),
                                            );

                                            if let Some(nyct_train_descriptor) =
                                                &nyc_protobuf_trip_update_section
                                                    .trip
                                                    .nyct_trip_descriptor
                                            {
                                                let nyct_train_id =
                                                    nyct_train_descriptor.train_id.clone();

                                                if let Some(nyct_train_id) = nyct_train_id {
                                                    match nyc_subway_data_cache.get(&nyct_train_id)
                                                    {
                                                        None => {
                                                            println!(
                                                                "This train not found in helium"
                                                            );
                                                        }
                                                        Some(associated_helium_data) => {
                                                            consist = Some(crate::train_formation_cache_and_conversion::map_nyct_trip_to_consist(&associated_helium_data));

                                                            if let (Some(lat), Some(lon)) = (
                                                                associated_helium_data
                                                                    .estimated_latitude,
                                                                associated_helium_data
                                                                    .estimated_longitude,
                                                            ) {
                                                                let vehicle_id =
                                                                    trip_update_entity.id.clone();

                                                                let vehicle_summary_string =
                                                                    associated_helium_data
                                                                        .get_consist_summary();
                                                                helium_vehicle_summary_string =
                                                                    Some(
                                                                        vehicle_summary_string
                                                                            .clone(),
                                                                    );

                                                                let pos_aspenised = AspenisedVehiclePosition {
                                                                    trip: Some(AspenisedVehicleTripInfo {
                                                                        trip_id: trip_descriptor.trip_id.clone(),
                                                                        direction_id: trip_update.trip.direction_id,
                                                                        start_date: trip_descriptor.start_date.clone(),
                                                                        start_time: trip_update.trip.start_time.clone(),
                                                                        schedule_relationship: option_i32_to_schedule_relationship(&trip_update.trip.schedule_relationship),
                                                                        route_id: trip_descriptor.route_id.clone(),
                                                                        trip_headsign: Some({
                                                                            let hs = &associated_helium_data.headsign;
                                                                            if let Some(existing) = headsign_cache.get(hs) {
                                                                                existing.clone()
                                                                            } else {
                                                                                let arc: Arc<str> = Arc::from(hs.as_str());
                                                                                headsign_cache.insert(hs.clone(), arc.clone());
                                                                                arc
                                                                            }
                                                                        }),
                                                                        trip_short_name: match &trip_id {
                                                                            Some(t_id) => trip_id_to_trip.get(t_id).and_then(|t| t.trip_short_name.as_ref().map(|x| x.to_string())),
                                                                            None => None,
                                                                        },
                                                                        delay: None,
                                                                    }),
                                                                    position: Some(CatenaryRtVehiclePosition {
                                                                        latitude: lat as f32,
                                                                        longitude: lon as f32,
                                                                        bearing: None,
                                                                        odometer: None,
                                                                        speed: None,
                                                                    }),
                                                                    timestamp: associated_helium_data.updated_at.map(|x| x as u64),
                                                                    vehicle: Some(AspenisedVehicleDescriptor {
                                                                        id: Some(vehicle_id.clone()),
                                                                        label: Some(vehicle_summary_string.clone()),
                                                                        license_plate: None,
                                                                        wheelchair_accessible: None,
                                                                    }),
                                                                    route_type: 1, // Standard GTFS Route Type for Subway
                                                                    current_status: None,
                                                                    current_stop_sequence: None,
                                                                    occupancy_status: None,
                                                                    occupancy_percentage: None,
                                                                    congestion_level: None,
                                                                    consist: consist.clone(),
                                                                };

                                                                aspenised_vehicle_positions.insert(
                                                                    vehicle_id.clone(),
                                                                    pos_aspenised,
                                                                );

                                                                if let Some(t_id) =
                                                                    &trip_descriptor.trip_id
                                                                {
                                                                    trip_id_to_vehicle_gtfs_rt_id
                                                                        .entry(t_id.clone())
                                                                        .and_modify(|x| {
                                                                            x.push(
                                                                                vehicle_id.clone(),
                                                                            )
                                                                        })
                                                                        .or_insert(vec![
                                                                            vehicle_id.clone(),
                                                                        ]);
                                                                }

                                                                if let Some(route_id) =
                                                                    &trip_descriptor.route_id
                                                                {
                                                                    route_ids_to_insert
                                                                        .insert(route_id.clone());
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            } else {
                                println!("No NYCT subway data found!");
                            }
                        }

                        let sbb_formation = if chateau_id == "schweiz" {
                            let train_number = trip_descriptor
                                .trip_id
                                .as_deref()
                                .and_then(|trip_id| trip_id.parse::<u64>().ok())
                                .or_else(|| {
                                    compressed_trip
                                        .and_then(|trip| trip.trip_short_name.as_ref())
                                        .and_then(|short_name| short_name.parse::<u64>().ok())
                                });

                            match (trip_descriptor.start_date.as_ref(), train_number) {
                                (Some(operation_date), Some(train_number)) => {
                                    let key = format!(
                                        "{}_{}",
                                        operation_date.format("%Y-%m-%d"),
                                        train_number
                                    );
                                    cpu_lap(
                                        &mut trip_update_cpu.consist_sources,
                                        &mut trip_update_phase_started,
                                    );
                                    let read_guard = sbb_formation_store.read().await;
                                    trip_update_phase_started = current_thread_cpu_time();
                                    read_guard.get(&key).cloned().flatten()
                                }
                                _ => None,
                            }
                        } else {
                            None
                        };
                        cpu_lap(
                            &mut trip_update_cpu.consist_sources,
                            &mut trip_update_phase_started,
                        );

                        let mut stop_time_updates_vec = Vec::new();

                        let mut propagated_delay: Option<i32> = None;

                        // Some feeds (e.g. NICTD) omit start_date and give only delays, so
                        // infer the service date nearest to now from the static calendar.
                        let inferred_start_date = if trip_descriptor.start_date.is_none() {
                            match (compressed_trip, itinerary_rows, timezone.as_ref()) {
                                (Some(ct), Some(rows), Some(tz)) => {
                                    let first_offset = rows
                                        .iter()
                                        .next()
                                        .and_then(|r| {
                                            r.departure_time_since_start
                                                .or(r.arrival_time_since_start)
                                        })
                                        .unwrap_or(0)
                                        as i64;
                                    let now = jiff::Timestamp::now();
                                    let zone = tz.jiff();
                                    let today = now.to_zoned_datetime(zone.clone()).date();
                                    calendar_structure.get(ct.service_id.as_str()).and_then(
                                        |service| {
                                            (-2i64..=1)
                                                .filter_map(|d| {
                                                    let day = today
                                                        .checked_add(jiff::Span::new().days(d))
                                                        .ok()?;
                                                    // The shared calendar still stores Chrono dates.
                                                    let calendar_day =
                                                        catenary::gtfs_date_to_chrono(day);
                                                    if !catenary::datetime_in_service(
                                                        service,
                                                        calendar_day,
                                                    ) {
                                                        return None;
                                                    }
                                                    let midnight = zone
                                                        .to_ambiguous_timestamp(day.at(12, 0, 0, 0))
                                                        .unambiguous()
                                                        .ok()?
                                                        .as_second()
                                                        - 12 * 3600;
                                                    let sched = midnight
                                                        + ct.start_time as i64
                                                        + first_offset;
                                                    Some((
                                                        (now.as_second() - sched).abs(),
                                                        calendar_day,
                                                    ))
                                                })
                                                .min_by_key(|(diff, _)| *diff)
                                                .map(|(_, day)| day)
                                        },
                                    )
                                }
                                _ => None,
                            }
                        } else {
                            None
                        };
                        let effective_start_date = trip_descriptor
                            .start_date
                            .as_ref()
                            .copied()
                            .or(inferred_start_date);
                        let base_midnight_ts = effective_start_date.as_ref().and_then(|nd| {
                            let day = catenary::chrono_to_gtfs_date(*nd);
                            timezone
                                .as_ref()
                                .and_then(|tz| {
                                    tz.jiff()
                                        .to_ambiguous_timestamp(day.at(12, 0, 0, 0))
                                        .unambiguous()
                                        .ok()
                                })
                                .map(|ts| ts.as_second() - (12 * 3600))
                        });
                        let compressed_start_time_seconds =
                            compressed_trip.map(|ct| ct.start_time as i64).unwrap_or(0);

                        let merged_stus = if is_europe {
                            match (itinerary_rows, itinerary_row_lookup) {
                                (Some(rows), Some(row_lookup)) => {
                                    Some(merge_european_stop_time_updates(
                                        rows,
                                        row_lookup,
                                        &trip_update.stop_time_update,
                                    ))
                                }
                                _ => None,
                            }
                        } else {
                            None
                        };

                        let stus_iter = match &merged_stus {
                            Some(v) => v,
                            None => &trip_update.stop_time_update,
                        };
                        cpu_lap(
                            &mut trip_update_cpu.stop_time_merge,
                            &mut trip_update_phase_started,
                        );

                        for stu in stus_iter {
                            let mut resolved_stop_id: Option<std::sync::Arc<str>> =
                                stu.stop_id.clone();
                            let mut sched_arr_computed: Option<i64> = None;
                            let mut sched_dep_computed: Option<i64> = None;

                            if let Some(seq) = stu.stop_sequence {
                                if let (Some(rows), Some(row_lookup)) =
                                    (itinerary_rows, itinerary_row_lookup)
                                {
                                    if let Some(matching_row) = row_lookup.row_for_sequence(
                                        rows,
                                        seq as i32,
                                        stu.stop_id.as_deref(),
                                    ) {
                                        if resolved_stop_id.is_none() {
                                            resolved_stop_id = Some(std::sync::Arc::from(
                                                matching_row.stop_id.as_str(),
                                            ));
                                        }
                                        if let Some(base_ms) = base_midnight_ts {
                                            if let Some(arr) = matching_row.arrival_time_since_start
                                            {
                                                sched_arr_computed = Some(
                                                    base_ms
                                                        + compressed_start_time_seconds
                                                        + arr as i64,
                                                );
                                            }
                                            if let Some(dep) =
                                                matching_row.departure_time_since_start
                                            {
                                                sched_dep_computed = Some(
                                                    base_ms
                                                        + compressed_start_time_seconds
                                                        + dep as i64,
                                                );
                                            }
                                        }
                                    }
                                }
                            }

                            let mut arr_clone = stu.arrival.clone();
                            let mut dep_clone = stu.departure.clone();

                            if is_europe {
                                if let Some(arr) = arr_clone.as_mut() {
                                    if let Some(d) = arr.delay {
                                        propagated_delay = Some(d);
                                    } else if arr.time.is_none() {
                                        if let Some(pd) = propagated_delay {
                                            arr.delay = Some(pd);
                                        }
                                    }
                                } else if let Some(pd) = propagated_delay {
                                    arr_clone = Some(Box::new(
                                        catenary::compact_formats::CompactStopTimeEvent {
                                            delay: Some(pd),
                                            time: None,
                                            uncertainty: None,
                                            scheduled_time: None,
                                        },
                                    ));
                                }

                                if let Some(dep) = dep_clone.as_mut() {
                                    if let Some(d) = dep.delay {
                                        propagated_delay = Some(d);
                                    } else if dep.time.is_none() {
                                        if let Some(pd) = propagated_delay {
                                            dep.delay = Some(pd);
                                        }
                                    }
                                } else if let Some(pd) = propagated_delay {
                                    dep_clone = Some(Box::new(
                                        catenary::compact_formats::CompactStopTimeEvent {
                                            delay: Some(pd),
                                            time: None,
                                            uncertainty: None,
                                            scheduled_time: None,
                                        },
                                    ));
                                }
                            }

                            let mut platform_resp = None;
                            let mut platform: Option<
                                catenary::formation_v1::AspenisedPlatformInfo,
                            > = None;

                            match chateau_id {
                                "schweiz" => {
                                    if let (Some(sbb_formation), Some(stop_id)) =
                                        (&sbb_formation, resolved_stop_id.as_deref())
                                    {
                                        platform_resp =
                                            sbb_platform_for_stop(sbb_formation, stop_id)
                                                .map(Into::into);
                                    }

                                    if platform_resp.is_none() {
                                        if let TrackData::Schweiz(schweiz_data) =
                                            &fetched_track_data
                                        {
                                            if let (Some(trip_id), Some(stop_id)) = (
                                                trip_descriptor.trip_id.as_deref(),
                                                resolved_stop_id.as_deref(),
                                            ) {
                                                platform_resp = schweiz_data
                                                    .get(trip_id)
                                                    .and_then(|trip_platforms| {
                                                        trip_platforms.iter().find(|platform| {
                                                            platform.stop_id == stop_id
                                                        })
                                                    })
                                                    .map(|platform| {
                                                        platform.platform_name.clone().into()
                                                    });
                                            }
                                        }
                                    }
                                }
                                "metrolinktrains" => {
                                    if let TrackData::Metrolink(Some(track_data_scax)) =
                                        &fetched_track_data
                                    {
                                        let mut metrolink_code = String::from("M");
                                        if let Some(compressed_trip) = compressed_trip {
                                            if let Some(trip_short_name) =
                                                compressed_trip.trip_short_name.as_ref()
                                            {
                                                metrolink_code.push_str(trip_short_name);
                                            }
                                        }
                                        if let Some(train_data) =
                                            track_data_scax.track_lookup.get(&metrolink_code)
                                        {
                                            if let Some(stop_id) = &stu.stop_id {
                                                if let Some(train_and_stop_scax) =
                                                    train_data.get(stop_id.as_ref())
                                                {
                                                    platform_resp = Some(
                                                        train_and_stop_scax
                                                            .formatted_track_designation
                                                            .clone()
                                                            .replace("Platform ", "")
                                                            .into(),
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }
                                "amtrak" => {
                                    if let TrackData::Amtrak(amtrak_track_multisource) =
                                        &fetched_track_data
                                    {
                                        if let Some(track_data_scax) =
                                            &amtrak_track_multisource.metrolink
                                        {
                                            let mut metrolink_code = String::from("A");
                                            if let Some(compressed_trip) = compressed_trip {
                                                if let Some(trip_short_name) =
                                                    compressed_trip.trip_short_name.as_ref()
                                                {
                                                    metrolink_code.push_str(trip_short_name);
                                                }
                                            }
                                            if let Some(train_data) =
                                                track_data_scax.track_lookup.get(&metrolink_code)
                                            {
                                                if let Some(stop_id) = &stu.stop_id {
                                                    if let Some(train_and_stop_scax) =
                                                        train_data.get(stop_id.as_ref())
                                                    {
                                                        platform_resp = Some(
                                                            train_and_stop_scax
                                                                .formatted_track_designation
                                                                .clone()
                                                                .replace("Platform ", "")
                                                                .into(),
                                                        );
                                                    }
                                                }
                                            }
                                        }
                                        if let Some(lirr_mnr_data) =
                                            &amtrak_track_multisource.lirr_mnr
                                        {
                                            if let Some(trip) = compressed_trip {
                                                if let Some(trip_short_name) = &trip.trip_short_name
                                                {
                                                    if let Some(stop_id) = &stu.stop_id {
                                                        if let Some(train_data) = lirr_mnr_data
                                                            .track_lookup
                                                            .get(trip_short_name.as_str())
                                                        {
                                                            if let Some(track) =
                                                                train_data.get(stop_id.as_ref())
                                                            {
                                                                platform_resp =
                                                                    Some(track.clone().into());
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                "nationalrailuk" => {
                                    if let TrackData::NationalRail(nr_data) = &fetched_track_data {
                                        if let (Some(trip_id), Some(stop_id)) =
                                            (&trip_descriptor.trip_id, &stu.stop_id)
                                        {
                                            if let Some(trip_platforms) =
                                                nr_data.get(trip_id.as_str())
                                            {
                                                if let Some(platform_info) = trip_platforms
                                                    .iter()
                                                    .find(|p| p.stop_id == stop_id.as_ref())
                                                {
                                                    platform_resp =
                                                        Some(platform_info.platform.clone().into());
                                                }
                                            }
                                        }
                                    }
                                }
                                "île~de~france~mobilités" => {
                                    if let TrackData::IleDeFrance(idfm_data) = &fetched_track_data {
                                        if let (Some(trip_id), Some(stop_id)) =
                                            (&trip_descriptor.trip_id, &stu.stop_id)
                                        {
                                            if let Some(platform_info) = idfm_data
                                                .get(trip_id.as_str())
                                                .and_then(|trip_platforms| {
                                                    trip_platforms.iter().find(|platform| {
                                                        platform.stop_id == stop_id.as_ref()
                                                    })
                                                })
                                            {
                                                platform_resp = Some(
                                                    platform_info.platform_name.clone().into(),
                                                );
                                            }
                                        }
                                    }
                                }
                                "danmark" => {
                                    if let TrackData::Danmark(danmark_data) = &fetched_track_data {
                                        if let (Some(trip_id), Some(stop_id)) =
                                            (&trip_descriptor.trip_id, &stu.stop_id)
                                        {
                                            if let Some(platform_info) = danmark_data
                                                .get(trip_id.as_str())
                                                .and_then(|trip_platforms| {
                                                    trip_platforms.iter().find(|platform| {
                                                        platform.stop_id == stop_id.as_ref()
                                                    })
                                                })
                                            {
                                                platform_resp = Some(
                                                    platform_info.platform_name.clone().into(),
                                                );
                                            }
                                        }
                                    }
                                }
                                "nmbs" | "sncb" => {
                                    // Extract platform from stop_id suffix pattern (e.g., "8833001_7" -> platform "7")
                                    if let Some(stop_id) = &stu.stop_id {
                                        // Check if this RT stop_id has an underscore suffix indicating platform
                                        if let Some((parent_part, platform_part)) =
                                            stop_id.rsplit_once('_')
                                        {
                                            // Verify the parent is in our scheduled stops or matches via parent relationship
                                            let is_valid_match = scheduled_stop_ids_hashset
                                                .as_ref()
                                                .map(|scheduled| {
                                                    scheduled.contains(parent_part)
                                                        || stop_id_to_parent_id
                                                            .get(stop_id.as_ref())
                                                            .map(|rt_parent| {
                                                                scheduled
                                                                    .contains(rt_parent.as_str())
                                                            })
                                                            .unwrap_or(false)
                                                })
                                                .unwrap_or(false);

                                            if is_valid_match && !platform_part.is_empty() {
                                                platform_resp = Some(platform_part.into());
                                            }
                                        }
                                    }
                                }

                                "gotransit" => {
                                    if let Some(plats) = &fetch_supplemental_platforms_metrolinx {
                                        if let Some(trip_id) = &trip_id {
                                            if let Some(stop_id) = &stu.stop_id {
                                                if let Some(trip_number) = trip_id.split('-').last()
                                                {
                                                    if let Some(platform) = plats.get(&(
                                                        trip_number.to_string(),
                                                        stop_id.to_string(),
                                                    )) {
                                                        platform_resp =
                                                            Some(platform.clone().into());
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }

                                "viarail" => {
                                    if let TrackData::ViaRail(Some(via_data)) = &fetched_track_data
                                    {
                                        if let Some(trip) = compressed_trip {
                                            if let Some(trip_short_name) = &trip.trip_short_name {
                                                if let Some(stop_id) = &stu.stop_id {
                                                    if let Some(train_data) = via_data
                                                        .track_lookup
                                                        .get(trip_short_name.as_str())
                                                    {
                                                        if let Some(platform) =
                                                            train_data.get(stop_id.as_ref())
                                                        {
                                                            platform_resp =
                                                                Some(platform.clone().into());
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                "sncf" => {
                                    if let TrackData::Sncf(Some(sncf_data)) = &fetched_track_data {
                                        if let Some(trip) = compressed_trip {
                                            if let Some(trip_short_name) = &trip.trip_short_name {
                                                if let Some(stop_id) = &stu.stop_id {
                                                    let normalized_trip = crate::track_number::sncf_siri::normalize_train_num(trip_short_name);
                                                    if let Some(train_data) =
                                                        sncf_data.track_lookup.get(&normalized_trip)
                                                    {
                                                        if let Some(code) = crate::track_number::sncf_siri::extract_station_code(stop_id.as_ref()) {
                                                            if let Some(track) = train_data.get(&code) {
                                                                let platform_name = track.departure_platform
                                                                    .clone()
                                                                    .or_else(|| track.arrival_platform.clone());

                                                                if let Some(platform_val) = platform_name {
                                                                    platform_resp = Some(platform_val.clone().into());
                                                                    platform = Some(catenary::formation_v1::AspenisedPlatformInfo {
                                                                        aimed: None,
                                                                        expected: Some(platform_val.into()),
                                                                        platform_sectors: None,
                                                                        is_changed: false,
                                                                    });
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                "metro~northrailroad" => {
                                    if let TrackData::MetroNorthRailroad(Some(mnr_data)) =
                                        &fetched_track_data
                                    {
                                        if let Some(trip) = compressed_trip {
                                            if let Some(trip_short_name) = &trip.trip_short_name {
                                                if let Some(stop_id) = &stu.stop_id {
                                                    if let Some(train_data) = mnr_data
                                                        .track_lookup
                                                        .get(trip_short_name.as_str())
                                                    {
                                                        if let Some(track) =
                                                            train_data.get(stop_id.as_ref())
                                                        {
                                                            platform_resp =
                                                                Some(track.clone().into());
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                "longislandrailroad" => {
                                    if let TrackData::LongIslandRailroad(Some(lirr_data)) =
                                        &fetched_track_data
                                    {
                                        if let Some(trip) = compressed_trip {
                                            if let Some(trip_short_name) = &trip.trip_short_name {
                                                if let Some(stop_id) = &stu.stop_id {
                                                    if let Some(train_data) = lirr_data
                                                        .track_lookup
                                                        .get(trip_short_name.as_str())
                                                    {
                                                        if let Some(track) =
                                                            train_data.get(stop_id.as_ref())
                                                        {
                                                            platform_resp =
                                                                Some(track.clone().into());
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                "nyct" => {
                                    if let Some(nyct_stus_copied) = &nyct_stus_copied {
                                        platform =
                                            Some(catenary::formation_v1::AspenisedPlatformInfo {
                                                aimed: None,
                                                expected: None,
                                                platform_sectors: None,
                                                is_changed: false,
                                            });

                                        let matching_nyct_protobuf_stu =
                                            nyct_stus_copied.iter().find(|x| {
                                                x.stop_id.as_deref() == stu.stop_id.as_deref()
                                                    && stu.stop_id.is_some()
                                            });

                                        if let Some(matching_nyct_protobuf_stu) =
                                            &matching_nyct_protobuf_stu
                                        {
                                            if let Some(nyct_stop_time_update) =
                                                &matching_nyct_protobuf_stu.nyct_stop_time_update
                                            {
                                                if let Some(sched) =
                                                    &nyct_stop_time_update.scheduled_track
                                                {
                                                    if let Some(platform) = &mut platform {
                                                        platform.expected =
                                                            Some(sched.clone().into());
                                                    }
                                                }

                                                if let Some(act) =
                                                    &nyct_stop_time_update.actual_track
                                                {
                                                    if let Some(platform) = &mut platform {
                                                        platform.aimed = Some(act.clone().into());
                                                        platform_resp = Some(act.clone().into());
                                                    }
                                                }

                                                if let Some(platform) = &mut platform {
                                                    if let (Some(aimed), Some(expected)) =
                                                        (&platform.aimed, &platform.expected)
                                                    {
                                                        if aimed != expected {
                                                            platform.is_changed = true;
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                _ => {}
                            }

                            stop_time_updates_vec.push(AspenisedStopTimeUpdate {
                                stop_sequence: match chateau_id {
                                    "metra" => None,
                                    _ => stu.stop_sequence.map(|x| x as u16),
                                },
                                stop_id: resolved_stop_id.clone(),
                                old_rt_data: false,
                                platform_info: platform,
                                arrival: arr_clone.map(|arrival| AspenStopTimeEvent {
                                    delay: arrival.delay,
                                    time: match arrival.time {
                                        Some(diff) => {
                                            let time =
                                                (ref_epoch as i64) + (i32::from(diff) as i64);
                                            if time <= 0 { None } else { Some(time) }
                                        }
                                        None => {
                                            if let Some(delay) = arrival.delay {
                                                if let Some(sched) = arrival.scheduled_time {
                                                    let time = (ref_epoch as i64)
                                                        + (i32::from(sched) as i64)
                                                        + (delay as i64);
                                                    if time > 0 { Some(time) } else { None }
                                                } else if let Some(sched_arr_time) =
                                                    sched_arr_computed
                                                {
                                                    let time = sched_arr_time + (delay as i64);
                                                    if time > 0 { Some(time) } else { None }
                                                } else {
                                                    None
                                                }
                                            } else {
                                                None
                                            }
                                        }
                                    },
                                    uncertainty: arrival.uncertainty.map(|u| u as i16),
                                }),
                                departure: dep_clone.map(|departure| AspenStopTimeEvent {
                                    delay: departure.delay,
                                    time: match departure.time {
                                        Some(diff) => {
                                            let time =
                                                (ref_epoch as i64) + (i32::from(diff) as i64);
                                            if time <= 0 { None } else { Some(time) }
                                        }
                                        None => {
                                            if let Some(delay) = departure.delay {
                                                if let Some(sched) = departure.scheduled_time {
                                                    let time = (ref_epoch as i64)
                                                        + (i32::from(sched) as i64)
                                                        + (delay as i64);
                                                    if time > 0 { Some(time) } else { None }
                                                } else if let Some(sched_dep_time) =
                                                    sched_dep_computed
                                                {
                                                    let time = sched_dep_time + (delay as i64);
                                                    if time > 0 { Some(time) } else { None }
                                                } else {
                                                    None
                                                }
                                            } else {
                                                None
                                            }
                                        }
                                    },
                                    uncertainty: departure.uncertainty.map(|u| u as i16),
                                }),
                                platform_string: platform_resp,
                                schedule_relationship: stu.schedule_relationship.map(|x| x.into()),
                                departure_occupancy_status: option_u8_to_occupancy_status(
                                    &stu.departure_occupancy_status,
                                ),
                                stop_time_properties: stu
                                    .stop_time_properties
                                    .clone()
                                    .map(|x| (*x).into()),
                            });
                        }
                        cpu_lap(
                            &mut trip_update_cpu.stop_time_processing,
                            &mut trip_update_phase_started,
                        );

                        let stop_time_update = stop_time_updates_vec;

                        let previous_trip_update = match &trip_id {
                            Some(trip_id) => match &previous_authoritative_data_store {
                                Some(previous_authoritative_data_store) => {
                                    let previous_trip_update_id =
                                        match previous_authoritative_data_store
                                            .metadata()
                                            .trip_updates_lookup_by_trip_id_to_trip_update_ids
                                            .get(trip_id.as_str())
                                        {
                                            Some(trip_update_ids) => {
                                                let mut matching_ids = trip_update_ids
                                                    .iter()
                                                    .filter(|possible_match_trip_id| {
                                                        if (chateau_id == "upexpress"
                                                            && possible_match_trip_id
                                                                .starts_with(UP_SYNTHETIC_PREFIX))
                                                            || (chateau_id == "trenitalia"
                                                                && possible_match_trip_id
                                                                    .starts_with(trenitalia::SYNTHETIC_PREFIX))
                                                        {
                                                            return false;
                                                        }
                                                        previous_authoritative_data_store
                                                            .trip_updates()
                                                            .get(possible_match_trip_id.as_str())
                                                            .is_some_and(|possible_old_trip| {
                                                                possible_old_trip
                                                                    .trip()
                                                                    .matches(&trip_descriptor)
                                                            })
                                                    });

                                                let first_match = matching_ids.next();
                                                if first_match.is_some()
                                                    && matching_ids.next().is_none()
                                                {
                                                    first_match.cloned()
                                                } else {
                                                    None
                                                }
                                            }
                                            None => None,
                                        };

                                    previous_trip_update_id.as_ref().and_then(
                                        |previous_trip_update_id| {
                                            previous_authoritative_data_store
                                                .trip_updates()
                                                .get(previous_trip_update_id.as_str())
                                        },
                                    )
                                }
                                None => None,
                            },
                            None => None,
                        };

                        let stop_time_update = match previous_trip_update {
                            Some(previous_trip_update) => {
                                let old_stop_time_update = previous_trip_update.stops();
                                let mut current_stop_time_update = stop_time_update;

                                // Fast path: feeds normally remove already-passed stops,
                                // so the current update is an ordered suffix of the previous one.
                                // Example: old=[A,B,C,D], current=[C,D].
                                let suffix_prefix_len = if current_stop_time_update.len()
                                    <= old_stop_time_update.len()
                                {
                                    let prefix_len =
                                        old_stop_time_update.len() - current_stop_time_update.len();

                                    let is_suffix = old_stop_time_update
                                        .clone()
                                        .skip(prefix_len)
                                        .zip(current_stop_time_update.iter())
                                        .all(|(old_stu, current_stu)| {
                                            if old_stu.stop_id() != current_stu.stop_id.as_deref() {
                                                return false;
                                            }

                                            match (
                                                old_stu.stop_sequence(),
                                                current_stu.stop_sequence,
                                            ) {
                                                (Some(old_sequence), Some(current_sequence)) => {
                                                    old_sequence == current_sequence
                                                }
                                                _ => true,
                                            }
                                        });

                                    if is_suffix { Some(prefix_len) } else { None }
                                } else {
                                    None
                                };

                                match suffix_prefix_len {
                                    Some(0) => current_stop_time_update,
                                    Some(prefix_len) => {
                                        let mut merged = Vec::with_capacity(
                                            prefix_len + current_stop_time_update.len(),
                                        );

                                        for old_stu in old_stop_time_update.clone().take(prefix_len)
                                        {
                                            // Preserve existing behavior: old entries without a
                                            // stop_id are not carried forward.
                                            if old_stu.stop_id().is_some() {
                                                let mut old_stu = old_stu.to_owned();
                                                old_stu.old_rt_data = true;
                                                merged.push(old_stu);
                                            }
                                        }

                                        merged.append(&mut current_stop_time_update);
                                        merged
                                    }
                                    None => {
                                        // Exceptional path for reordered, inserted, or otherwise
                                        // non-suffix stop lists. Preserve the previous membership
                                        // semantics, but avoid cloning Arc<str> into a BTreeSet.
                                        let mut old_data_to_add = Vec::with_capacity(
                                            old_stop_time_update
                                                .len()
                                                .saturating_sub(current_stop_time_update.len()),
                                        );

                                        {
                                            let mut current_stop_ids: AHashSet<&str> =
                                                AHashSet::with_capacity(
                                                    current_stop_time_update.len(),
                                                );

                                            for stu in &current_stop_time_update {
                                                if let Some(stop_id) = stu.stop_id.as_deref() {
                                                    current_stop_ids.insert(stop_id);
                                                }
                                            }

                                            for old_stu in old_stop_time_update {
                                                let should_preserve =
                                                    old_stu.stop_id().is_some_and(|stop_id| {
                                                        !current_stop_ids.contains(stop_id)
                                                    });

                                                if should_preserve {
                                                    let mut old_stu = old_stu.to_owned();
                                                    old_stu.old_rt_data = true;
                                                    old_data_to_add.push(old_stu);
                                                }
                                            }
                                        }

                                        if old_data_to_add.is_empty() {
                                            current_stop_time_update
                                        } else {
                                            old_data_to_add.reserve(current_stop_time_update.len());
                                            old_data_to_add.append(&mut current_stop_time_update);
                                            old_data_to_add
                                        }
                                    }
                                }
                            }
                            None => stop_time_update,
                        };
                        cpu_lap(
                            &mut trip_update_cpu.previous_rt_merge,
                            &mut trip_update_phase_started,
                        );

                        let delay = calculate_delay(
                            trip_update.delay,
                            &trip_update.trip.start_date,
                            scheduled_stop_ids_hashset,
                            itinerary_rows,
                            itinerary_meta,
                            &stop_time_update,
                            current_time_unix_timestamp,
                            compressed_trip,
                            &calendar_structure,
                            timezone,
                        );
                        cpu_lap(
                            &mut trip_update_cpu.delay_calculation,
                            &mut trip_update_phase_started,
                        );

                        let lirr_data_opt = match &fetched_track_data {
                            TrackData::LongIslandRailroad(Some(d)) => Some(d),
                            TrackData::MetroNorthRailroad(Some(d)) => Some(d),
                            _ => None,
                        };

                        if let Some(lirr_data) = lirr_data_opt {
                            if let Some(trip) = compressed_trip {
                                if let Some(trip_short_name) = &trip.trip_short_name {
                                    if let Some(unified_consist) =
                                        lirr_data.consist_lookup.get(trip_short_name.as_str())
                                    {
                                        consist = Some(unified_consist.clone());
                                    }
                                }
                            }
                        }

                        // Apply the Darwin consist mapping
                        if chateau_id == "nationalrailuk" {
                            if let Some(trip_id_str) = &trip_id {
                                if let Some(formation) =
                                    darwin_trip_id_to_formation.get(trip_id_str)
                                {
                                    consist = Some(crate::train_formation_cache_and_conversion::map_darwin_formation_to_consist(
                                        trip_id_str,
                                        formation
                                    ));
                                } else if let Some(formation_v1) =
                                    darwin_trip_id_to_formation_v1.get(trip_id_str)
                                {
                                    consist = Some(crate::train_formation_cache_and_conversion::map_darwin_v1_formation_to_consist(
                                        trip_id_str,
                                        formation_v1
                                    ));
                                }
                            }
                        }

                        if chateau_id == "gotransit" || chateau_id == "upexpress" {
                            if let Some(trip_id_str) = &trip_id {
                                let metrolinx_id =
                                    compressed_trip.and_then(|t| t.trip_short_name.as_deref());

                                if let Some(trip_short_name) = &metrolinx_id {
                                    if let Some(metrolinx_trip) =
                                        metrolinx_trip_id_to_consist.get(*trip_short_name)
                                    {
                                        consist = Some(crate::train_formation_cache_and_conversion::map_metrolinx_trip_to_consist(
                                        trip_id_str,
                                        metrolinx_trip
                                    ));
                                    }
                                }
                            }
                        }
                        cpu_lap(
                            &mut trip_update_cpu.consist_mapping,
                            &mut trip_update_phase_started,
                        );

                        let mut trip_update_vehicle: Option<AspenisedVehicleDescriptor> =
                            trip_update.vehicle.clone().map(|x| x.into());

                        if let Some(trip_id_str) = &trip_id {
                            if let Some(vehicle_entity_ids) =
                                trip_id_to_vehicle_gtfs_rt_id.get(trip_id_str)
                            {
                                if let Some(vehicle_entity_id) = vehicle_entity_ids.get(0) {
                                    if let Some(vehicle_pos) =
                                        aspenised_vehicle_positions.get(vehicle_entity_id)
                                    {
                                        if let Some(vehicle_desc) = &vehicle_pos.vehicle {
                                            match trip_update_vehicle.as_mut() {
                                                Some(tu_veh) => {
                                                    if tu_veh.id.is_none() {
                                                        tu_veh.id = vehicle_desc.id.clone();
                                                    }
                                                    if tu_veh.label.is_none() {
                                                        tu_veh.label = vehicle_desc.label.clone();
                                                    }
                                                    if tu_veh.license_plate.is_none() {
                                                        tu_veh.license_plate =
                                                            vehicle_desc.license_plate.clone();
                                                    }
                                                    if tu_veh.wheelchair_accessible.is_none() {
                                                        tu_veh.wheelchair_accessible =
                                                            vehicle_desc.wheelchair_accessible;
                                                    }
                                                }
                                                None => {
                                                    trip_update_vehicle =
                                                        Some(vehicle_desc.clone());
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }

                        if let Some(vehicle_summary_string) = helium_vehicle_summary_string.clone()
                        {
                            match trip_update_vehicle.as_mut() {
                                Some(vehicle) => {
                                    vehicle.label = Some(vehicle_summary_string);
                                }
                                None => {
                                    trip_update_vehicle = Some(AspenisedVehicleDescriptor {
                                        id: Some(trip_update_entity.id.clone()),
                                        label: Some(vehicle_summary_string),
                                        license_plate: None,
                                        wheelchair_accessible: None,
                                    });
                                }
                            }
                        }
                        cpu_lap(
                            &mut trip_update_cpu.vehicle_merge,
                            &mut trip_update_phase_started,
                        );

                        let trip_update = AspenisedTripUpdate {
                            trip: trip_descriptor,
                            vehicle: trip_update_vehicle,
                            trip_headsign: trip_headsign.clone(),
                            found_schedule_trip_id: compressed_trip.is_some(),
                            stop_time_update: stop_time_update,
                            timestamp: trip_update.timestamp,
                            delay: delay,
                            trip_properties: normalize_rt_trip_properties(
                                realtime_feed_id.as_str(),
                                trip_update.trip_properties.clone().map(|x| (*x).into()),
                            ),
                            last_seen: catenary::duration_since_unix_epoch().as_millis() as u64,
                            consist: consist.map(Box::new),
                        };

                        let trip_update = match REALTIME_FEEDS_TO_USE_VEHICLE_IDS
                            .contains(&realtime_feed_id.as_str())
                        {
                            true => trip_update.replace_vehicle_label_with_vehicle_id(),
                            false => trip_update,
                        };
                        cpu_lap(
                            &mut trip_update_cpu.build_record,
                            &mut trip_update_phase_started,
                        );

                        if let Some(trip_properties) = &trip_update.trip_properties {
                            if let Some(trip_id) = &trip_properties.trip_id {
                                trip_updates_lookup_by_trip_id_to_trip_update_ids
                                    .entry(trip_id.clone().into())
                                    .and_modify(|x| {
                                        x.push(CompactString::new(&trip_update_entity.id))
                                    })
                                    .or_insert(vec![CompactString::new(&trip_update_entity.id)]);
                            }
                        }

                        if let Some(trip_id_modified) = &trip_update.trip.modified_trip {
                            if let Some(trip_id_modified) = &trip_id_modified.affected_trip_id {
                                trip_updates_lookup_by_trip_id_to_trip_update_ids
                                    .entry(trip_id_modified.clone().into())
                                    .and_modify(|x| {
                                        x.push(CompactString::new(&trip_update_entity.id))
                                    })
                                    .or_insert(vec![CompactString::new(&trip_update_entity.id)]);
                            }
                        }

                        if let Some(original_rt_trip_id) = &trip_id {
                            // 1. Keep the realtime suffix lookup.
                            index_trip_update_id(
                                &mut trip_updates_lookup_by_trip_id_to_trip_update_ids,
                                original_rt_trip_id,
                                &trip_update_entity.id,
                            );

                            // 2. Also index the canonical static trip_id after normalization.
                            if let Some(canonical_trip_id) = &trip_update.trip.trip_id {
                                if canonical_trip_id != original_rt_trip_id {
                                    index_trip_update_id(
                                        &mut trip_updates_lookup_by_trip_id_to_trip_update_ids,
                                        canonical_trip_id,
                                        &trip_update_entity.id,
                                    );
                                }
                            }

                            // 3. Explicit NYCT aliases, useful if there are multiple future consumers.
                            if let Some(static_aliases) =
                                nyct_rt_trip_id_to_static_trip_ids.get(original_rt_trip_id)
                            {
                                for static_alias in static_aliases {
                                    index_trip_update_id(
                                        &mut trip_updates_lookup_by_trip_id_to_trip_update_ids,
                                        static_alias,
                                        &trip_update_entity.id,
                                    );
                                }
                            }

                            if let Some(route_id) = &trip_update.trip.route_id {
                                route_ids_to_insert.insert(route_id.clone());

                                trip_updates_lookup_by_route_id_to_trip_update_ids
                                    .entry(route_id.into())
                                    .and_modify(|x| {
                                        x.push(CompactString::new(&trip_update_entity.id))
                                    })
                                    .or_insert(vec![CompactString::new(&trip_update_entity.id)]);
                            }
                        }

                        if let Some(trip_properties) = &trip_update.trip_properties {
                            if let Some(trip_id_in_properties) = &trip_properties.trip_id {
                                if let Some(route_id) = &trip_update.trip.route_id {
                                    trip_updates_lookup_by_route_id_to_trip_update_ids
                                        .entry(route_id.clone().into())
                                        .and_modify(|x| {
                                            x.push(CompactString::new(&trip_update_entity.id))
                                        })
                                        .or_insert(vec![CompactString::new(
                                            &trip_update_entity.id,
                                        )]);
                                }

                                if missing_trip_ids.contains(trip_id_in_properties) {
                                    let vehicle_entity_ids =
                                        trip_id_to_vehicle_gtfs_rt_id.get(trip_id_in_properties);

                                    if let Some(vehicle_entity_ids) = vehicle_entity_ids {
                                        for vehicle_entity_id in vehicle_entity_ids {
                                            if let Some(vehicle_pos) = aspenised_vehicle_positions
                                                .get_mut(vehicle_entity_id)
                                            {
                                                if let Some(trip_assigned) = &mut vehicle_pos.trip {
                                                    trip_assigned.trip_headsign =
                                                        trip_headsign.clone();
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }

                        trip_updates
                            .insert(CompactString::new(&trip_update_entity.id), trip_update);

                        // If a trip is missing from the static schedule, attempt to recover headsign
                        // information from the realtime update and propagate it to vehicle entities.
                        if let Some(trip_id) = &trip_id {
                            if missing_trip_ids.contains(trip_id) {
                                let vehicle_entity_ids = trip_id_to_vehicle_gtfs_rt_id.get(trip_id);

                                if let Some(vehicle_entity_ids) = vehicle_entity_ids {
                                    for vehicle_entity_id in vehicle_entity_ids {
                                        if let Some(vehicle_pos) =
                                            aspenised_vehicle_positions.get_mut(vehicle_entity_id)
                                        {
                                            if let Some(trip_assigned) = &mut vehicle_pos.trip {
                                                trip_assigned.trip_headsign = trip_headsign.clone();
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        cpu_lap(
                            &mut trip_update_cpu.indexing,
                            &mut trip_update_phase_started,
                        );
                    }

                    if let Some(shape) = &trip_update_entity.shape {
                        if let Some(shape_id) = &shape.shape_id {
                            shape_id_to_shape.insert(
                                shape_id.clone().into(),
                                shape.encoded_polyline.as_ref().map(|x| x.clone().into()),
                            );
                        }
                    }

                    if let Some(trip_modification) = &trip_update_entity.trip_modifications {
                        trip_modifications.insert(
                            trip_update_entity.id.clone().into(),
                            (*trip_modification.clone()).into(),
                        );

                        for selected_trip in trip_modification.selected_trips.iter() {
                            for trip_id in selected_trip.trip_ids.iter() {
                                trip_id_to_trip_modification_ids
                                    .entry(trip_id.clone().into())
                                    .and_modify(|x| x.push(trip_update_entity.id.clone().into()))
                                    .or_insert(vec![trip_update_entity.id.clone().into()]);
                            }
                        }

                        for modification in trip_modification.modifications.iter() {
                            for stop_time_update in modification.replacement_stops.iter() {
                                if let Some(stop_id) = &stop_time_update.stop_id {
                                    stop_id_to_trip_modification_ids
                                        .entry(stop_id.clone().into())
                                        .and_modify(|x| {
                                            x.push(trip_update_entity.id.clone().into())
                                        })
                                        .or_insert(vec![trip_update_entity.id.clone().into()]);
                                }
                            }
                        }
                    }

                    if let Some(stop_rt) = &trip_update_entity.stop {
                        if let Some(stop_id) = &stop_rt.stop_id {
                            if let Some(parent) = &stop_rt.parent_station {
                                stop_id_to_parent_id
                                    .insert(stop_id.as_str().into(), parent.as_str().into());
                                let children = parent_id_to_children_ids
                                    .entry(parent.as_str().into())
                                    .or_default();
                                let child: CompactString = stop_id.as_str().into();
                                if !children.contains(&child) {
                                    children.push(child);
                                }
                            }
                            stop_id_to_stop.entry(stop_id.clone().into()).or_insert(
                                AspenisedStop {
                                    stop_id: stop_id.clone().into(),
                                    stop_name: stop_rt.stop_name.clone().map(|x| x.into()),
                                    stop_code: stop_rt.stop_code.clone().map(|x| x.into()),
                                    tts_stop_name: stop_rt.tts_stop_name.clone().map(|x| x.into()),
                                    stop_desc: stop_rt.stop_desc.clone().map(|x| x.into()),
                                    stop_lat: stop_rt.stop_lat,
                                    stop_lon: stop_rt.stop_lon,
                                    zone_id: stop_rt.zone_id.clone(),
                                    stop_url: stop_rt.stop_url.clone().map(|x| x.into()),
                                    parent_station: stop_rt.parent_station.clone(),
                                    stop_timezone: stop_rt.stop_timezone.clone(),
                                    wheelchair_boarding: stop_rt.wheelchair_boarding,
                                    level_id: stop_rt.level_id.clone(),
                                    platform_code: stop_rt.platform_code.clone().map(|x| x.into()),
                                },
                            );
                        }
                    }
                    cpu_lap(
                        &mut trip_update_cpu.entity_extras,
                        &mut trip_update_phase_started,
                    );
                }
                trip_update_cpu.add_to(&mut cpu_timings);
            }

            let stage_al = Instant::now();
            set_stage(
                chateau_id,
                realtime_feed_id,
                "process_alerts",
                total_started,
            );

            if reused_alerts.is_none() {
                if let Some(alert_updates_gtfs_rt) =
                    alert_feed_snapshot.get(realtime_feed_id.as_str())
                {
                    let cpu_started = current_thread_cpu_time();

                    for alert_entity in alert_updates_gtfs_rt.entities().iter() {
                        if let Some(alert) = &alert_entity.alert {
                            let alert_id = Arc::from(alert_entity.id.as_str());
                            let aspenised_alert: AspenisedAlert = (*alert.clone()).into();

                            if crate::alerts_processing::should_drop_alert(
                                &aspenised_alert,
                                chateau_id,
                            ) {
                                continue;
                            }

                            let processed_alert = crate::alerts_processing::process_alert(
                                aspenised_alert,
                                chateau_id,
                            );

                            alerts.insert(alert_id, processed_alert);
                        }
                    }
                    cpu_timings.add_since("alerts", cpu_started);
                }
            }
        }

        if chateau_id == "sncf" {
            let sncf_siri_alerts = crate::sncf_siri_alerts::fetch_alerts(conn).await;
            let cpu_started = current_thread_cpu_time();
            match sncf_siri_alerts {
                Ok(sncf_siri_alerts) => {
                    println!(
                        "Loaded {} SNCF SIRI Situation Exchange alerts",
                        sncf_siri_alerts.len()
                    );
                    for (alert_id, alert) in sncf_siri_alerts {
                        let processed_alert =
                            crate::alerts_processing::process_alert(alert, chateau_id);
                        alerts.insert(Arc::from(alert_id.as_str()), processed_alert);
                    }
                }
                Err(error) => {
                    eprintln!("Failed to load SNCF SIRI Situation Exchange alerts: {error}");

                    if let Some(previous_data) = &previous_authoritative_data_store {
                        for (alert_id, alert) in previous_data.metadata().aspenised_alerts.iter() {
                            if alert_id.starts_with("sncf-siri-sx:") {
                                alerts.insert(Arc::clone(alert_id), alert.clone());
                            }
                        }
                    }
                }
            }
            cpu_timings.add_since("alerts", cpu_started);
        }

        if chateau_id == "sncf" {
            if let TrackData::Sncf(Some(sncf_data)) = &fetched_track_data {
                let cpu_started = current_thread_cpu_time();
                let mut train_num_to_trip_id: AHashMap<String, String> = AHashMap::new();
                for (trip_id, trip) in trip_id_to_trip.iter() {
                    if let Some(short_name) = &trip.trip_short_name {
                        let normalized =
                            crate::track_number::sncf_siri::normalize_train_num(short_name);
                        train_num_to_trip_id.insert(normalized, trip_id.clone());
                    }
                }

                for (train_num, stop_map) in sncf_data.track_lookup.iter() {
                    if let Some(trip_id) = train_num_to_trip_id.get(train_num) {
                        if !trip_updates_lookup_by_trip_id_to_trip_update_ids
                            .contains_key(trip_id.as_str())
                        {
                            if let Some(trip) = trip_id_to_trip.get(trip_id) {
                                let mut stop_time_update = Vec::new();
                                let itinerary =
                                    accumulated_itinerary_patterns.get(&trip.itinerary_pattern_id);

                                for (stop_code, track) in stop_map.iter() {
                                    let mut full_stop_id = stop_code.as_str();
                                    let mut stop_sequence = None;

                                    if let Some((_, rows)) = itinerary {
                                        for row in rows {
                                            if let Some(code) =
                                                crate::track_number::sncf_siri::extract_station_code(
                                                    row.stop_id.as_str(),
                                                )
                                            {
                                                if code == *stop_code {
                                                    full_stop_id = row.stop_id.as_str();
                                                    stop_sequence = Some(row.stop_sequence as u16);
                                                    break;
                                                }
                                            }
                                        }
                                    }

                                    let arrival_time =
                                        track.expected_arrival_time.or(track.aimed_arrival_time);
                                    let arrival = if arrival_time.is_some() {
                                        Some(catenary::aspen_dataset::AspenStopTimeEvent {
                                            time: arrival_time,
                                            delay: None,
                                            uncertainty: None,
                                        })
                                    } else {
                                        None
                                    };

                                    let departure_time = track
                                        .expected_departure_time
                                        .or(track.aimed_departure_time);
                                    let departure = if departure_time.is_some() {
                                        Some(catenary::aspen_dataset::AspenStopTimeEvent {
                                            time: departure_time,
                                            delay: None,
                                            uncertainty: None,
                                        })
                                    } else {
                                        None
                                    };

                                    let platform_string = track
                                        .departure_platform
                                        .as_ref()
                                        .or(track.arrival_platform.as_ref())
                                        .map(|s| ecow::EcoString::from(s.as_str()));

                                    stop_time_update.push(
                                        catenary::aspen_dataset::AspenisedStopTimeUpdate {
                                            stop_sequence,
                                            stop_id: Some(Arc::from(full_stop_id)),
                                            arrival,
                                            departure,
                                            departure_occupancy_status: None,
                                            schedule_relationship: None,
                                            stop_time_properties: None,
                                            platform_string,
                                            old_rt_data: false,
                                            platform_info: None,
                                        },
                                    );
                                }

                                let synthetic_trip_update_id =
                                    format!("sncf-synthetic-{}", trip_id);

                                let synthetic_trip_update = AspenisedTripUpdate {
                                    trip: AspenRawTripInfo {
                                        trip_id: Some(trip_id.clone()),
                                        route_id: Some(trip.route_id.clone()),
                                        direction_id: None,
                                        start_time: None,
                                        start_date: None,
                                        schedule_relationship: None,
                                        modified_trip: None,
                                    },
                                    vehicle: None,
                                    timestamp: Some(
                                        catenary::duration_since_unix_epoch().as_secs(),
                                    ),
                                    delay: None,
                                    stop_time_update,
                                    trip_properties: None,
                                    trip_headsign: None,
                                    consist: None,
                                    found_schedule_trip_id: true,
                                    last_seen: catenary::duration_since_unix_epoch().as_millis()
                                        as u64,
                                };

                                trip_updates.insert(
                                    CompactString::new(&synthetic_trip_update_id),
                                    synthetic_trip_update,
                                );

                                trip_updates_lookup_by_trip_id_to_trip_update_ids
                                    .entry(CompactString::new(trip_id))
                                    .and_modify(|x| {
                                        x.push(CompactString::new(&synthetic_trip_update_id))
                                    })
                                    .or_insert(vec![CompactString::new(&synthetic_trip_update_id)]);
                            }
                        }
                    }
                }
                cpu_timings.add_since("sncf_synthetic_trip_updates", cpu_started);
            }
        }

        let cpu_started = current_thread_cpu_time();
        for route_id in route_ids_to_insert.iter() {
            let route = route_id_to_route.get(&route_id.clone());
            if let Some(route) = route {
                vehicle_routes_cache.insert(
                    route.route_id.clone(),
                    AspenisedVehicleRouteCache {
                        route_desc: route.gtfs_desc.clone(),
                        route_short_name: route.short_name.clone(),
                        route_long_name: route.long_name.clone(),
                        route_type: route.route_type,
                        route_colour: route.color.clone(),
                        route_text_colour: route.text_color.clone(),
                        agency_id: route.agency_id.clone(),
                    },
                );
            }
        }

        for (key, vehicle_gtfs) in aspenised_vehicle_positions.iter() {
            if let Some(vehicle_data) = &vehicle_gtfs.vehicle {
                if let Some(label) = &vehicle_data.label {
                    gtfs_vehicle_labels_to_ids.insert(label.clone(), key.clone());
                } else {
                    if let Some(id) = &vehicle_data.id {
                        gtfs_vehicle_labels_to_ids.insert(id.clone(), key.clone());
                    }
                }
            }
        }
        cpu_timings.add_since("final_indexes", cpu_started);

        // println!(
        //     "Finished processing {} chateau took {:?} for route lookup, {:?} for trips, {:?} for itin meta, {:?} for itin rows",
        //     chateau_id,
        //     routes_query_elapsed,
        //     trip_duration,
        //     itin_lookup_duration,
        //     itinerary_pattern_row_duration
        // );
    }

    let cpu_started = current_thread_cpu_time();
    let alerts = if let Some(reused_alerts) = reused_alerts {
        reused_alerts
    } else {
        Arc::new(crate::alerts_processing::deduplicate_alerts(alerts))
    };

    for (alert_id, alert) in alerts.iter() {
        crate::alerts_processing::index_alert(
            alert,
            alert_id,
            &mut impacted_route_id_to_alert_ids,
            &mut impacted_stop_id_to_alert_ids,
            &mut impact_trip_id_to_alert_ids,
        );
    }
    cpu_timings.add_since("alert_indexes", cpu_started);

    // Resolve trip delays after all initial processing is complete.
    // This allows us to link trip updates that were processed separately from the vehicle positions.
    let cpu_started = current_thread_cpu_time();
    for (k, v) in aspenised_vehicle_positions.iter_mut() {
        {
            let trip = v.trip.as_mut();

            if let Some(trip) = trip {
                if let Some(trip_id) = &trip.trip_id {
                    let trip_update_ids =
                        trip_updates_lookup_by_trip_id_to_trip_update_ids.get(trip_id.as_str());

                    if let Some(trip_update_ids) = trip_update_ids {
                        let possible_trip_updates = trip_update_ids
                            .iter()
                            .map(|update_id| trip_updates.get(update_id))
                            .filter(|x| x.is_some())
                            .map(|x| x.unwrap())
                            .collect::<Vec<_>>();

                        if possible_trip_updates.len() > 0 {
                            let trip_update = match possible_trip_updates.len() {
                                1 => Some(possible_trip_updates[0]),
                                _ => possible_trip_updates
                                    .iter()
                                    .filter(|possible_match| {
                                        possible_match.trip.start_date == trip.start_date.clone()
                                            && possible_match.trip.start_time
                                                == trip.start_time.clone()
                                    })
                                    .next()
                                    .map(|v| &**v),
                            };

                            if let Some(trip_update) = trip_update {
                                if let Some(delay) = trip_update.delay {
                                    trip.delay = Some(delay);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    cpu_timings.add_since("vehicle_delay_linking", cpu_started);

    // Explicitly shrink hashmaps to release memory back to the allocator,
    // critical for long-running processes handling high-volume RT feeds.
    let cpu_started = current_thread_cpu_time();
    aspenised_vehicle_positions.shrink_to_fit();
    vehicle_routes_cache.shrink_to_fit();
    trip_updates.shrink_to_fit();

    for x in trip_updates_lookup_by_trip_id_to_trip_update_ids.values_mut() {
        {
            if x.len() > 1 {
                x.sort();
                x.dedup();
            }
        }
    }

    trip_updates_lookup_by_trip_id_to_trip_update_ids.shrink_to_fit();
    impacted_route_id_to_alert_ids.shrink_to_fit();
    impacted_stop_id_to_alert_ids.shrink_to_fit();
    impact_trip_id_to_alert_ids.shrink_to_fit();
    general_alerts.shrink_to_fit();
    gtfs_vehicle_labels_to_ids.shrink_to_fit();
    compressed_trip_internal_cache
        .compressed_trips
        .shrink_to_fit();
    cpu_timings.add_since("memory_compaction", cpu_started);

    if let Some(previous_data) = &previous_authoritative_data_store {
        let current_time = catenary::duration_since_unix_epoch().as_millis() as u64;
        let start_time = START_TIME.get_async(chateau_id).await.map(|t| *t.get());

        let cpu_started = current_thread_cpu_time();
        if let Some(start_time) = start_time {
            if start_time.elapsed() > DROP_OLD_TRIPS_GRACE_PERIOD {
                // If we are past the grace period, rely solely on the new authoritative data.
            } else {
                // Within the grace period, preserve old trip updates not present in the new feed
                // to prevent UI flickering during transient data drops.
                for (trip_update_id, old_trip_update) in previous_data.trip_updates().iter() {
                    // Board-only updates are rebuilt from the current board; they must
                    // never survive the generic restart grace period.
                    if (chateau_id == "upexpress" && trip_update_id.starts_with(UP_SYNTHETIC_PREFIX))
                        || (chateau_id == "trenitalia"
                            && trip_update_id.starts_with(trenitalia::SYNTHETIC_PREFIX))
                    {
                        continue;
                    }
                    if !trip_updates.contains_key(trip_update_id) {
                        let trip_update_id = CompactString::new(trip_update_id);
                        let old_trip_update = old_trip_update.to_owned();
                        trip_updates.insert(trip_update_id.clone(), old_trip_update.clone());

                        if let Some(trip_id) = &old_trip_update.trip.trip_id {
                            trip_updates_lookup_by_trip_id_to_trip_update_ids
                                .entry(trip_id.clone().into())
                                .and_modify(|x| x.push(trip_update_id.clone()))
                                .or_insert(vec![trip_update_id.clone()]);
                        }

                        if let Some(trip_properties) = &old_trip_update.trip_properties {
                            if let Some(trip_id) = &trip_properties.trip_id {
                                trip_updates_lookup_by_trip_id_to_trip_update_ids
                                    .entry(trip_id.clone().into())
                                    .and_modify(|x| x.push(trip_update_id.clone()))
                                    .or_insert(vec![trip_update_id.clone()]);
                            }
                        }

                        if let Some(trip_id_modified) = &old_trip_update.trip.modified_trip {
                            if let Some(trip_id_modified) = &trip_id_modified.affected_trip_id {
                                trip_updates_lookup_by_trip_id_to_trip_update_ids
                                    .entry(trip_id_modified.clone().into())
                                    .and_modify(|x| x.push(trip_update_id.clone()))
                                    .or_insert(vec![trip_update_id.clone()]);
                            }
                        }

                        if let Some(route_id) = &old_trip_update.trip.route_id {
                            trip_updates_lookup_by_route_id_to_trip_update_ids
                                .entry(route_id.clone().into())
                                .and_modify(|x| x.push(trip_update_id.clone()))
                                .or_insert(vec![trip_update_id.clone()]);
                        }

                        if catenary::departure_realtime::needs_departure_stop_index(
                            &old_trip_update,
                            old_trip_update.found_schedule_trip_id,
                        ) {
                            for stop_time_update in &old_trip_update.stop_time_update {
                                if let Some(stop_id) = &stop_time_update.stop_id {
                                    stop_id_to_non_scheduled_trip_ids
                                        .entry(CompactString::new(stop_id))
                                        .and_modify(|x| {
                                            x.push(EcoString::from(trip_update_id.as_str()))
                                        })
                                        .or_insert(vec![EcoString::from(trip_update_id.as_str())]);
                                }
                            }
                        }
                    }
                }
            }
        }
        cpu_timings.add_since("previous_trip_grace_merge", cpu_started);
    }

    drop(previous_authoritative_data_store);

    // Do this once after all RT feeds (and the grace merge), not once per feed.
    // A missing TripUpdate must not hide an otherwise valid scheduled platform.
    if chateau_id == "upexpress" && !upexpress_boards.is_empty() {
        set_stage(
            chateau_id,
            realtime_feed_id,
            "resolve_upexpress_boards",
            total_started,
        );
        match resolve_upexpress_departures(conn, &upexpress_boards).await {
            Ok(resolved) => {
                for (static_trip, board_update) in resolved {
                    let trip_id = static_trip.trip_id.as_str();
                    let route_id = static_trip.route_id.as_str();
                    let mut matched = false;
                    if let Some(ids) =
                        trip_updates_lookup_by_trip_id_to_trip_update_ids.get(trip_id)
                    {
                        for id in ids {
                            if let Some(existing) = trip_updates.get_mut(id) {
                                // Includes cancelled/deleted/modified trips: do not create a
                                // competing scheduled update for those instances.
                                matched |= merge_upexpress_update(existing, &board_update);
                            }
                        }
                    }
                    if !matched {
                        let entity_id = format!("{UP_SYNTHETIC_PREFIX}{trip_id}");
                        index_trip_update_id(
                            &mut trip_updates_lookup_by_trip_id_to_trip_update_ids,
                            trip_id,
                            &entity_id,
                        );
                        index_trip_update_id(
                            &mut trip_updates_lookup_by_route_id_to_trip_update_ids,
                            route_id,
                            &entity_id,
                        );
                        trip_updates.insert(CompactString::new(&entity_id), board_update);
                    }
                    if let Some(route) = route_id_to_route.get(route_id) {
                        vehicle_routes_cache
                            .entry(static_trip.route_id.clone())
                            .or_insert_with(|| AspenisedVehicleRouteCache {
                                route_desc: route.gtfs_desc.clone(),
                                route_short_name: route.short_name.clone(),
                                route_long_name: route.long_name.clone(),
                                route_type: route.route_type,
                                route_colour: route.color.clone(),
                                route_text_colour: route.text_color.clone(),
                                agency_id: route.agency_id.clone(),
                            });
                    }
                    compressed_trip_internal_cache
                        .compressed_trips
                        .insert(static_trip.trip_id.clone(), static_trip);
                }
            }
            Err(error) => {
                // Do not discard the primary RT snapshot if the supplementary query fails.
                tracing::warn!(%error, "Unable to resolve UP Express departure board");
            }
        }
    }

    // Apply the full dated snapshot after all GTFS-RT and previous-data merges.
    // Old platforms must not survive a missing/expired observation or a failed fetch.
    if let TrackData::Trenitalia(snapshot) = &fetched_track_data {
        for update in trip_updates.values_mut() {
            for stop in &mut update.stop_time_update {
                stop.platform_string = None;
                stop.platform_info = None;
            }
        }
        let now_ms = catenary::duration_since_unix_epoch().as_millis() as u64;
        for (date, trips) in snapshot {
            for (trip_id, records) in trips {
                let Some(static_trip) =
                    compressed_trip_internal_cache.compressed_trips.get(trip_id)
                else {
                    continue;
                };
                let Some((_, rows)) =
                    accumulated_itinerary_patterns.get(&static_trip.itinerary_pattern_id)
                else {
                    continue;
                };

                let mut matched = false;
                if let Some(ids) =
                    trip_updates_lookup_by_trip_id_to_trip_update_ids.get(trip_id.as_str())
                {
                    for id in ids {
                        if let Some(update) = trip_updates.get_mut(id) {
                            // Match the original GTFS service day, including after midnight.
                            // A cancelled/modified instance also prevents a competing synthetic trip.
                            if trenitalia::matches_instance(update, trip_id, *date) {
                                matched = true;
                                trenitalia::apply_platforms(update, records, rows);
                            }
                        }
                    }
                }
                if !matched {
                    let route_id = static_trip.route_id.as_str();
                    let Some(update) = trenitalia::platform_only_update(
                        trip_id, route_id, *date, records, rows, now_ms,
                    ) else {
                        continue;
                    };
                    let entity_id = format!(
                        "{}{}:{}",
                        trenitalia::SYNTHETIC_PREFIX,
                        date.format("%Y%m%d"),
                        trip_id,
                    );
                    index_trip_update_id(
                        &mut trip_updates_lookup_by_trip_id_to_trip_update_ids,
                        trip_id,
                        &entity_id,
                    );
                    index_trip_update_id(
                        &mut trip_updates_lookup_by_route_id_to_trip_update_ids,
                        route_id,
                        &entity_id,
                    );
                    trip_updates.insert(CompactString::new(&entity_id), update);
                    if let Some(route) = route_id_to_route.get(route_id) {
                        vehicle_routes_cache
                            .entry(static_trip.route_id.clone())
                            .or_insert_with(|| AspenisedVehicleRouteCache {
                                route_desc: route.gtfs_desc.clone(),
                                route_short_name: route.short_name.clone(),
                                route_long_name: route.long_name.clone(),
                                route_type: route.route_type,
                                route_colour: route.color.clone(),
                                route_text_colour: route.text_color.clone(),
                                agency_id: route.agency_id.clone(),
                            });
                    }
                }
            }
        }
    }

    // All feeds and realtime Stop entities are now available. Populate the
    // existing trip_headsign field before compression, RPCs and history output.
    for update in trip_updates.values_mut() {
        catenary::departure_realtime::fill_unscheduled_headsign(update, |id| {
            let stop = stop_id_to_stop.get(id)?;
            catenary::departure_realtime::stop_display_name(stop).or_else(|| {
                stop.parent_station
                    .as_deref()
                    .and_then(|parent| stop_id_to_stop.get(parent))
                    .and_then(catenary::departure_realtime::stop_display_name)
            })
        });
        // Preserve destination recovery for vehicle entities now that headsign
        // inference happens after the earlier vehicle/trip merge.
        if !update.found_schedule_trip_id {
            if let Some(headsign) = catenary::departure_realtime::realtime_trip_headsign(update) {
                for trip_id in update.trip.trip_id.iter().chain(
                    update
                        .trip_properties
                        .iter()
                        .filter_map(|p| p.trip_id.as_ref()),
                ) {
                    if let Some(ids) = trip_id_to_vehicle_gtfs_rt_id.get(trip_id) {
                        for id in ids {
                            if let Some(vehicle) = aspenised_vehicle_positions.get_mut(id) {
                                if let Some(trip) = vehicle.trip.as_mut() {
                                    if trip
                                        .trip_headsign
                                        .as_deref()
                                        .is_none_or(|name| name.trim().is_empty())
                                    {
                                        trip.trip_headsign = Some(Arc::from(headsign));
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let cpu_started = current_thread_cpu_time();
    let mut vehicle_positions_rtree_by_route_type = AHashMap::new();
    let mut rtree_elements_by_route_type = AHashMap::new();
    for (key, vehicle) in aspenised_vehicle_positions.iter() {
        if let Some(pos) = &vehicle.position {
            rtree_elements_by_route_type
                .entry(vehicle.route_type)
                .or_insert_with(Vec::new)
                .push(catenary::aspen_dataset::AspenisedVehiclePositionBBox {
                    vehicle_id: key.clone(),
                    lon: pos.longitude as f64,
                    lat: pos.latitude as f64,
                });
        }
    }
    for (route_type, elements) in rtree_elements_by_route_type.into_iter() {
        vehicle_positions_rtree_by_route_type.insert(route_type, rstar::RTree::bulk_load(elements));
    }
    cpu_timings.add_since("vehicle_rtree", cpu_started);

    // new_rt_data rebuilds the complete chateau and therefore the maps above contain
    // entities from every realtime feed in the chateau. Do not stamp all of those rows
    // with the one feed that happened to trigger this rebuild. That previously caused
    // vehicle histories to be written under alert-only feeds and could starve the actual
    // Los Angeles vehicle feed when work was coalesced by chateau.
    for source_realtime_feed_id in this_chateau.realtime_feeds.iter().flatten() {
        let mut history_vehicle_positions = AHashMap::new();
        if let Some(vehicle_feed) = authoritative_gtfs_rt
            .get_async(&(
                source_realtime_feed_id.clone(),
                GtfsRtType::VehiclePositions,
            ))
            .await
        {
            let cpu_started = current_thread_cpu_time();
            for entity in vehicle_feed.get().entities().iter() {
                if let Some(vehicle_position) = aspenised_vehicle_positions.get(entity.id.as_str())
                {
                    history_vehicle_positions.insert(entity.id.clone(), vehicle_position.clone());
                }
            }
            cpu_timings.add_since("history_snapshot_building", cpu_started);
        }

        let mut history_trip_updates = AHashMap::new();
        if let Some(trip_feed) = authoritative_gtfs_rt
            .get_async(&(source_realtime_feed_id.clone(), GtfsRtType::TripUpdates))
            .await
        {
            let cpu_started = current_thread_cpu_time();
            for entity in trip_feed.get().entities().iter() {
                if let Some(trip_update) = trip_updates.get(entity.id.as_str()) {
                    history_trip_updates
                        .insert(CompactString::new(&entity.id), trip_update.clone());
                }
            }
            cpu_timings.add_since("history_snapshot_building", cpu_started);
        }

        if history_vehicle_positions.is_empty() && history_trip_updates.is_empty() {
            continue;
        }

        if let Err(error) = crate::basic_vehicle_history::upsert_basic_vehicle_history(
            pool.as_ref(),
            chateau_id,
            source_realtime_feed_id,
            &history_vehicle_positions,
            &history_trip_updates,
            &vehicle_routes_cache,
            &compressed_trip_internal_cache,
        )
        .await
        {
            eprintln!(
                "Failed to upsert basic vehicle history for chateau {} realtime feed {}: {}",
                chateau_id, source_realtime_feed_id, error
            );
        }
    }

    let cpu_started = current_thread_cpu_time();
    let fast_hash_of_routes =
        catenary::fast_hash(&vehicle_routes_cache.iter().collect::<BTreeMap<_, _>>());

    let aspenised_data = AspenisedData {
        vehicle_positions: aspenised_vehicle_positions,
        vehicle_positions_rtree_by_route_type,
        vehicle_routes_cache: vehicle_routes_cache,
        vehicle_routes_cache_hash: fast_hash_of_routes,
        trip_updates: trip_updates,
        trip_updates_lookup_by_trip_id_to_trip_update_ids:
            trip_updates_lookup_by_trip_id_to_trip_update_ids,
        aspenised_alerts: alerts.into(),
        impacted_routes_alerts: impacted_route_id_to_alert_ids
            .into_iter()
            .map(|(k, v)| (k, v.into_boxed_slice()))
            .collect(),
        impacted_stops_alerts: impacted_stop_id_to_alert_ids
            .into_iter()
            .map(|(k, v)| (k, v.into_boxed_slice()))
            .collect(),
        vehicle_label_to_gtfs_id: gtfs_vehicle_labels_to_ids,
        impacted_trips_alerts: impact_trip_id_to_alert_ids
            .into_iter()
            .map(|(k, v)| (k, v.into_boxed_slice()))
            .collect(),
        compressed_trip_internal_cache,
        itinerary_pattern_internal_cache: ItineraryPatternInternalCache {
            itinerary_patterns: accumulated_itinerary_patterns,
            last_time_full_refreshed: catenary::time_compat::utc_now(),
        },
        last_updated_time_ms: catenary::duration_since_unix_epoch().as_millis() as u64,
        trip_updates_lookup_by_route_id_to_trip_update_ids:
            trip_updates_lookup_by_route_id_to_trip_update_ids,
        trip_id_to_vehicle_gtfs_rt_id: trip_id_to_vehicle_gtfs_rt_id,
        stop_id_to_stop,
        shape_id_to_shape,
        trip_modifications: trip_modifications,
        trip_id_to_trip_modification_ids,
        stop_id_to_trip_modification_ids,
        stop_id_to_non_scheduled_trip_ids,
        stop_id_to_parent_id,
        parent_id_to_children_ids,
    };

    cpu_timings.add_since("snapshot_assembly", cpu_started);

    let crate::trajectory::TrajectoryBuildResult {
        store,
        static_changed,
        cpu_time: trajectory_cpu_time,
    } = crate::trajectory::build_trajectory_store(
        chateau_id,
        realtime_feed_id,
        total_started,
        &aspenised_data,
        authoritative_trajectory_data_store.as_ref(),
        pool.as_ref(),
    )
    .await;
    cpu_timings.add_duration("trajectories", trajectory_cpu_time);

    let stage = Instant::now();
    set_stage(chateau_id, realtime_feed_id, "persist_data", total_started);

    let should_save = match LAST_SAVE_TIME.get_async(chateau_id).await {
        Some(last_save) => Instant::now().duration_since(*last_save.get()) > SAVE_INTERVAL,
        None => true,
    };

    if should_save {
        if let Err(e) = persistence::save_chateau_data(chateau_id, &aspenised_data) {
            eprintln!("Failed to save chateau data for {}: {}", chateau_id, e);
        } else {
            if let Err(e) =
                crate::trajectory::save_trajectory_store(chateau_id, store.as_ref(), static_changed)
            {
                eprintln!("Failed to save trajectory data for {}: {}", chateau_id, e);
            }
            LAST_SAVE_TIME
                .entry_async(chateau_id.to_string())
                .await
                .and_modify(|t| *t = Instant::now())
                .or_insert(Instant::now());
        }
    }

    // Consume the mutable working dataset; the resident store retains only compact rows.
    set_stage(
        chateau_id,
        realtime_feed_id,
        "compress_authoritative_snapshot",
        total_started,
    );
    let (aspenised_data, compression_cpu_time) = tokio::task::spawn_blocking(move || {
        let cpu_started = current_thread_cpu_time();
        let snapshot = Arc::new(aspenised_data.into_compressed());
        (
            snapshot,
            current_thread_cpu_time().saturating_sub(cpu_started),
        )
    })
    .await?;
    cpu_timings.add_duration("compress_authoritative_snapshot", compression_cpu_time);

    set_stage(
        chateau_id,
        realtime_feed_id,
        "publish_authoritative_store",
        total_started,
    );

    let published_at_ms = aspenised_data.metadata().last_updated_time_ms;

    let authoritative_entry = authoritative_data_store
        .entry_async(chateau_id.to_string())
        .await;
    let cpu_started = current_thread_cpu_time();
    authoritative_entry
        .and_modify(|current| {
            if published_at_ms >= current.metadata().last_updated_time_ms {
                *current = Arc::clone(&aspenised_data);
            } else {
                tracing::warn!(
                    chateau_id,
                    realtime_feed_id,
                    candidate_timestamp = published_at_ms,
                    current_timestamp = current.metadata().last_updated_time_ms,
                    "Refusing to overwrite newer authoritative snapshot"
                );
            }
        })
        .or_insert(Arc::clone(&aspenised_data));
    cpu_timings.add_since("publish_snapshot", cpu_started);

    let snapshot_was_published = authoritative_data_store
        .get_async(chateau_id)
        .await
        .is_some_and(|current| Arc::ptr_eq(current.get(), &aspenised_data));

    if snapshot_was_published {
        LAST_ALERT_INPUT_FINGERPRINT
            .entry_async(chateau_id.to_string())
            .await
            .and_modify(|fingerprint| *fingerprint = current_alert_input_fingerprint)
            .or_insert(current_alert_input_fingerprint);
    }

    // tracing::info!(
    //     chateau_id,
    //     realtime_feed_id,
    //     published_at_ms,
    //     vehicle_count = aspenised_data.vehicle_positions.len(),
    //     trip_update_count = aspenised_data.trip_updates.len(),
    //     alert_count = aspenised_data.aspenised_alerts.len(),
    //     "Published authoritative realtime snapshot"
    // );

    crate::trajectory::publish_trajectory_store(
        authoritative_trajectory_data_store.as_ref(),
        chateau_id,
        realtime_feed_id,
        total_started,
        &store,
    )
    .await;

    cpu_timings.print(chateau_id, realtime_feed_id, total_started.elapsed());

    //println!("Updated Chateau {}", chateau_id);

    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rt_stop_sequence_resolves_via_gtfs_sequence_first() {
        let rows: Vec<CompactItineraryPatternRow> = (0..4)
            .map(|i| CompactItineraryPatternRow {
                stop_sequence: i,
                arrival_time_since_start: Some(i * 60),
                departure_time_since_start: Some(i * 60),
                interpolated_time_since_start: None,
                stop_id: format!("stop{i}").into(),
                gtfs_stop_sequence: (10 + i) as u32,
                timepoint: None,
                stop_headsign_idx: None,
            })
            .collect();
        let lookup = ItineraryRowLookup::new(&rows);
        // GTFS sequence 11 is the second stop (internal index 1).
        assert_eq!(
            lookup.row_for_sequence(&rows, 11, None).unwrap().stop_id,
            "stop1"
        );
        // Internal-index sequences are only accepted when the stop_id agrees.
        assert_eq!(
            lookup
                .row_for_sequence(&rows, 2, Some("stop2"))
                .unwrap()
                .stop_id,
            "stop2"
        );
        assert!(lookup.row_for_sequence(&rows, 2, Some("stop3")).is_none());
        assert!(lookup.row_for_sequence(&rows, 2, None).is_none());
        assert!(lookup.row_for_sequence(&rows, 99, Some("stop0")).is_none());
    }

    fn sample_trip_properties() -> AspenTripProperties {
        AspenTripProperties {
            trip_id: Some("trip-1".into()),
            start_date: chrono::NaiveDate::from_ymd_opt(2026, 11, 28),
            start_time: Some("09:00:00".into()),
            shape_id: Some("shape-1".into()),
            trip_headsign: Some("Downtown".into()),
            trip_short_name: Some("1234".into()),
        }
    }

    #[test]
    fn long_beach_drops_only_realtime_trip_short_name() {
        let original = sample_trip_properties();
        let normalized =
            normalize_rt_trip_properties("f-longbeachtransit~rt", Some(original.clone())).unwrap();

        assert_eq!(normalized.trip_short_name, None);
        assert_eq!(normalized.trip_id, original.trip_id);
        assert_eq!(normalized.start_date, original.start_date);
        assert_eq!(normalized.start_time, original.start_time);
        assert_eq!(normalized.shape_id, original.shape_id);
        assert_eq!(normalized.trip_headsign, original.trip_headsign);
    }

    #[test]
    fn other_feeds_keep_realtime_trip_short_name() {
        for feed_id in ["f-metrolinktrains~rt", "f-longbeachtransit~rt~other"] {
            let original = sample_trip_properties();
            let normalized = normalize_rt_trip_properties(feed_id, Some(original.clone())).unwrap();
            assert_eq!(normalized.trip_short_name, original.trip_short_name);
        }
    }

    #[test]
    fn absent_trip_properties_remain_absent() {
        assert!(normalize_rt_trip_properties("f-longbeachtransit~rt", None).is_none());
        assert!(normalize_rt_trip_properties("f-metrolinktrains~rt", None).is_none());
    }
}

//Assisted-by: Gemini 3 via Google Antigravity
