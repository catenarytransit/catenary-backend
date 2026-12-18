use super::external_assembly::ScheduleRuns;
use anyhow::{Context, Result, ensure};
use catenary::gtfs_schedule_protobuf::GtfsFrequenciesProto;
use catenary::routing_common::realtime_identity::GtfsIdentityBuilder;
use catenary::routing_common::routing_regions::ChateauSource;
use catenary::routing_common::timetable::{
    BitfieldIdx, Clasz, Coordinate, Delta, LocationIdx, PackedStop, Range, RouteIdx,
    TimetableOwned, TimingProfileIdx, TrafficDays, TransportIdx, TripCalendarOverride, TripIdx, TripTransportRange,
};
use catenary::time_compat::Tz;
use fallible_iterator::FallibleIterator;
use jiff::{Span, civil::Date};
use postgres::{Client, Row, types::ToSql};
use prost::Message;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

#[derive(Clone)]
struct Stop {
    id: String,
    name: String,
    lat: f64,
    lon: f64,
    parent: Option<String>,
    kind: i16,
}

#[derive(Clone)]
pub(super) struct Event {
    pub(super) stop: LocationIdx,
    pub(super) arrival: i64,
    pub(super) departure: i64,
}

#[derive(Clone)]
struct Pattern {
    route_id: String,
    route_type: i16,
    timezone: Tz,
    stops: Vec<(String, i32, i32)>,
    /// Original GTFS stop_sequence, which need not be 1-based or contiguous.
    stop_sequences: Vec<u32>,
}

/// A negative value in any stored GTFS offset invalidates the entire pattern.
/// Dropping only one stop would silently change the route's stop sequence.
fn append_pattern_stop(
    pattern: &mut Pattern,
    stop_id: String,
    arrival: Option<i32>,
    departure: Option<i32>,
    interpolated: Option<i32>,
) -> Result<bool> {
    if [arrival, departure, interpolated]
        .into_iter()
        .flatten()
        .any(|offset| offset < 0)
    {
        pattern.stops.clear();
        return Ok(false);
    }
    let arrival = arrival
        .or(interpolated)
        .context("itinerary pattern has no arrival/interpolated time")?;
    let departure = departure
        .or(interpolated)
        .context("itinerary pattern has no departure/interpolated time")?;
    pattern.stops.push((stop_id, arrival, departure));
    Ok(true)
}

#[derive(Clone)]
pub(super) struct Schedule {
    pub(super) trip_id: String,
    pub(super) source: u16,
    pub(super) route_id: String,
    pub(super) route_type: i16,
    pub(super) service_id: String,
    pub(super) timezone_name: String,
    pub(super) gtfs_first_departure_seconds: u32,
    pub(super) locations: Vec<LocationIdx>,
    pub(super) stop_sequences: Vec<u32>,
    pub(super) events: Vec<Event>,
    pub(super) first_second: u32,
    pub(super) days: TrafficDays,
}

#[derive(Default)]
struct Calendar {
    weekdays: [bool; 7],
    range: Option<(Date, Date)>,
    exceptions: BTreeMap<Date, bool>,
    // Feed version ownership overrides even calendar_dates additions.
    ownership: (Option<Date>, Option<Date>),
}

// The persisted database ID is deliberately separate from the timetable's
// dense, per-build u16 SourceIdx. Keep the latter and its on-disk format.
fn resolve_source_id(client: &mut Client, source: &ChateauSource) -> Result<i32> {
    let row = client
        .query_opt(
            "SELECT source_id FROM gtfs.source_registry
             WHERE onestop_feed_id = $1 AND attempt_id = $2",
            &[&source.onestop_feed_id, &source.attempt_id],
        )
        .context("resolving PostgreSQL source ID (apply source_ids migration first)")?
        .with_context(|| {
            format!(
                "Missing source registry entry for {}/{}; refusing to compile incomplete timetable",
                source.onestop_feed_id, source.attempt_id
            )
        })?;
    let id: i32 = row.get(0);
    ensure!(id > 0, "invalid PostgreSQL source ID");
    Ok(id)
}

fn query_source(
    client: &mut Client,
    sql: &str,
    source_id: i32,
    mut on_row: impl FnMut(Row) -> Result<()>,
) -> Result<()> {
    let params: [&(dyn ToSql + Sync); 1] = [&source_id];
    let mut rows = client.query_raw(sql, params)?;
    while let Some(row) = rows.next()? {
        on_row(row)?;
    }
    Ok(())
}

// Drive timing reads from the exact source-local itinerary keys already loaded
// by the compiler. Do not let the planner expand the global compatibility
// view or its legacy anti-join before applying the source filter.
const SOURCE_TIMING_SQL: &str = "
SELECT k.id, s.stop_id, s.arrival, s.departure, s.interpolated, s.gtfs_sequence
FROM unnest($3::text[], $5::integer[]) AS k(id, expected_count)
LEFT JOIN LATERAL (
    SELECT structure_id, payload, byte_width, exception_indices,
           exception_arrivals, exception_departures, exception_interpolated
    FROM gtfs.maple_v2_trip_major
    WHERE onestop_feed_id=$1 AND attempt_id=$2 AND itinerary_pattern_id=k.id
    OFFSET 0
) t ON true
CROSS JOIN LATERAL (
    SELECT u.stop_index AS pos, u.stop_id,
           CASE WHEN e.pos IS NULL THEN gtfs.maple_v2_primary(t.payload,t.byte_width,u.stop_index)
                ELSE t.exception_arrivals[e.pos] END AS arrival,
           CASE WHEN e.pos IS NULL THEN gtfs.maple_v2_primary(t.payload,t.byte_width,u.stop_index)
                ELSE t.exception_departures[e.pos] END AS departure,
           CASE WHEN e.pos IS NULL THEN NULL::integer ELSE t.exception_interpolated[e.pos] END AS interpolated,
           u.gtfs_stop_sequence AS gtfs_sequence
    FROM gtfs.maple_v2_stop_unified u
    CROSS JOIN LATERAL (SELECT array_position(t.exception_indices,u.stop_index) AS pos) e
    WHERE t.structure_id IS NOT NULL
      AND u.onestop_feed_id=$1 AND u.attempt_id=$2 AND u.structure_id=t.structure_id
    UNION ALL
    SELECT p.stop_sequence, p.stop_id, p.arrival_time_since_start,
           p.departure_time_since_start, p.interpolated_time_since_start,
           p.gtfs_stop_sequence::bigint
    FROM LATERAL (
        WITH scoped AS MATERIALIZED (
            SELECT stop_sequence, stop_id, arrival_time_since_start, departure_time_since_start,
                   interpolated_time_since_start, gtfs_stop_sequence
            FROM gtfs.itinerary_pattern
            WHERE t.structure_id IS NULL AND chateau=$4
              AND onestop_feed_id=$1 AND attempt_id=$2 AND itinerary_pattern_id=k.id
        ), complete AS (
            SELECT count(*) = k.expected_count AS ok FROM scoped
        )
        SELECT scoped.* FROM scoped, complete WHERE complete.ok
        UNION ALL
        SELECT p.stop_sequence, p.stop_id, p.arrival_time_since_start,
               p.departure_time_since_start, p.interpolated_time_since_start, p.gtfs_stop_sequence
        FROM gtfs.itinerary_pattern p
        WHERE t.structure_id IS NULL AND p.onestop_feed_id=$1
          AND p.attempt_id=$2 AND p.itinerary_pattern_id=k.id
          AND NOT (SELECT ok FROM complete)
    ) p
    OFFSET 0
) s
ORDER BY k.id, s.pos
";

fn query_source_timings(
    client: &mut Client,
    source: &ChateauSource,
    counts: &HashMap<String, i32>,
    mut on_row: impl FnMut(Row) -> Result<()>,
) -> Result<()> {
    // Keep batches small enough that estimates and peak sort memory do not
    // scale with a continent's itinerary population.
    let keys = counts.keys().collect::<Vec<_>>();
    for chunk in keys.chunks(256) {
        let ids = chunk.iter().map(|id| id.as_str()).collect::<Vec<_>>();
        let expected = chunk.iter().map(|id| counts[*id]).collect::<Vec<_>>();
        let params: [&(dyn ToSql + Sync); 5] = [
            &source.onestop_feed_id, &source.attempt_id, &ids, &source.chateau, &expected,
        ];
        let mut rows = client.query_raw(SOURCE_TIMING_SQL, params)
            .context("loading exact source itinerary timings")?;
        while let Some(row) = rows.next()? {
            on_row(row)?;
        }
    }
    Ok(())
}

fn source_stage(source: &ChateauSource, stage: &str) {
    eprintln!(
        "Gentian source stage: chateau={} feed={} attempt={} stage={}",
        source.chateau, source.onestop_feed_id, source.attempt_id, stage
    );
}

fn as_u32(value: usize) -> Result<u32> {
    u32::try_from(value).context("compiled timetable exceeds 32-bit column index capacity")
}

fn load_stops(client: &mut Client, source_id: i32) -> Result<Vec<Stop>> {
    let mut stops = Vec::new();
    query_source(
        client,
        "
        SELECT gtfs_id, COALESCE(displayname, name, gtfs_id),
               ST_Y(point)::float8, ST_X(point)::float8,
               parent_station, location_type
        FROM gtfs.source_stops
        WHERE source_id = $1
          AND point IS NOT NULL
          -- OSM routes to actual platforms. GTFS entrance (2) and generic
          -- pathway node (3) locations must not be routing graph vertices.
          AND location_type NOT IN (2, 3)
        ORDER BY gtfs_id
    ",
        source_id,
        |r| {
            let lat: f64 = r.get(2);
            let lon: f64 = r.get(3);
            ensure!(
                lat.is_finite() && lon.is_finite(),
                "invalid stop coordinates"
            );
            stops.push(Stop {
                id: r.get(0),
                name: r.get(1),
                lat,
                lon,
                parent: r.get(4),
                kind: r.get(5),
            });
            Ok(())
        },
    )?;
    Ok(stops)
}

fn add_locations(
    tt: &mut TimetableOwned,
    source_idx: u16,
    stops: &[Stop],
) -> Result<HashMap<String, LocationIdx>> {
    let mut ids = HashMap::with_capacity(stops.len());
    for stop in stops {
        ensure!(
            !matches!(stop.kind, 2 | 3),
            "GTFS entrance/generic node {} cannot be a routing location",
            stop.id
        );
        let idx = LocationIdx(as_u32(tt.coordinates.len())?);
        ids.insert(stop.id.clone(), idx);
        tt.coordinates.push(Coordinate {
            lat: stop.lat as f32,
            lon: stop.lon as f32,
        });
        let id_ref = tt.add_string(&stop.id)?;
        let name_ref = tt.add_string(&stop.name)?;
        tt.location_id.push(id_ref);
        tt.location_name.push(name_ref);
        tt.location_source
            .push(catenary::routing_common::timetable::SourceIdx(source_idx));
        tt.location_type.push(if stop.kind == 1 { 2 } else { 1 });
        tt.location_transfer_seconds
            .push(catenary::routing_common::timetable::DEFAULT_TRANSFER_SECONDS);
        tt.location_parent.push(LocationIdx::INVALID);
    }
    for stop in stops {
        if let Some(parent) = &stop.parent {
            if let (Some(&child), Some(&parent)) = (ids.get(&stop.id), ids.get(parent)) {
                tt.location_parent[child.idx()] = parent;
            }
        }
    }
    Ok(ids)
}

fn load_calendars(
    client: &mut Client,
    source: &ChateauSource,
    source_id: i32,
) -> Result<HashMap<String, Calendar>> {
    let mut calendars = HashMap::<String, Calendar>::new();
    query_source(
        client,
        "
        SELECT service_id, monday, tuesday, wednesday, thursday, friday,
               saturday, sunday, gtfs_start_date, gtfs_end_date
        FROM gtfs.source_calendar
        WHERE source_id = $1
    ",
        source_id,
        |r| {
            calendars.insert(
                r.get(0),
                Calendar {
                    weekdays: [
                        r.get(1),
                        r.get(2),
                        r.get(3),
                        r.get(4),
                        r.get(5),
                        r.get(6),
                        r.get(7),
                    ],
                    range: Some((r.try_get::<_, Date>(8)?, r.try_get::<_, Date>(9)?)),
                    ..Default::default()
                },
            );
            Ok(())
        },
    )?;
    query_source(
        client,
        "
        SELECT service_id, gtfs_date, exception_type
        FROM gtfs.source_calendar_dates
        WHERE source_id = $1
    ",
        source_id,
        |r| {
            let date = r.try_get::<_, Date>(1)?;
            let exception: i16 = r.get(2);
            ensure!(
                exception == 1 || exception == 2,
                "unknown GTFS calendar exception type"
            );
            calendars
                .entry(r.get(0))
                .or_default()
                .exceptions
                .insert(date, exception == 1);
            Ok(())
        },
    )?;
    let ownership = source.service_date_bounds()?;
    for calendar in calendars.values_mut() {
        calendar.ownership = ownership;
    }
    Ok(calendars)
}

fn active(calendar: &Calendar, date: Date) -> bool {
    if calendar.ownership.0.is_some_and(|start| date < start)
        || calendar.ownership.1.is_some_and(|end| date > end)
    {
        return false;
    }
    if let Some(v) = calendar.exceptions.get(&date) {
        return *v;
    }
    calendar
        .range
        .is_some_and(|(start, end)| start <= date && date <= end)
        && calendar.weekdays[date.weekday().to_monday_zero_offset() as usize]
}

fn utc_anchor(date: Date, tz: Tz) -> Result<i64> {
    let noon = date.at(12, 0, 0, 0);
    let utc = tz
        .jiff()
        .to_ambiguous_timestamp(noon)
        .unambiguous()
        .context("timezone has ambiguous/nonexistent local noon")?;
    Ok(utc.as_second() - 12 * 3600)
}

/// GTFS times are elapsed seconds after the service day's "noon minus 12h".
/// Resolve the noon offset once per active service date. A departure at 25:00
/// remains attached to its original service date, even after a DST transition.
fn service_utc_anchors(
    calendar: &Calendar,
    tz: Tz,
    first_utc_day: i32,
    day_count: u32,
) -> Result<Vec<i64>> {
    let first_day = start_date(first_utc_day)?;
    let mut anchors = Vec::new();
    for offset in -5_i64..i64::from(day_count) + 5 {
        let service_date = first_day
            .checked_add(Span::new().try_days(offset)?)
            .context("service date out of range")?;
        if active(calendar, service_date) {
            anchors.push(utc_anchor(service_date, tz)?);
        }
    }
    Ok(anchors)
}

/// Like Nigiri's expand_frequencies, enumerate the departure times defined by
/// each GTFS frequency window. Keep seconds precision (Nigiri rounds to minutes)
/// and treat the end of the window as exclusive. For exact_times=0 these are
/// discretized headway-based departures, not guaranteed scheduled runs.
fn decode_frequency_data(trip_id: &str, blob: &[u8]) -> Result<GtfsFrequenciesProto> {
    let data = GtfsFrequenciesProto::decode(blob)
        .with_context(|| format!("decoding GTFS frequencies for trip {trip_id}"))?;
    ensure!(
        !data.frequencies.is_empty(),
        "trip {trip_id} is marked as frequency-based but has no frequency windows"
    );
    // Validate all windows before emitting any departures. A malformed later
    // window must not leave a partially compiled trip in ScheduleRuns.
    for (index, window) in data.frequencies.iter().enumerate() {
        ensure!(
            window.headway_secs != 0,
            "trip {trip_id} frequency window {index} has zero headway"
        );
    }
    Ok(data)
}

fn emit_frequency_departures(
    trip_id: &str,
    data: &GtfsFrequenciesProto,
    mut emit: impl FnMut(u32) -> Result<()>,
) -> Result<()> {
    for (index, window) in data.frequencies.iter().enumerate() {
        if window.start_time >= window.end_time {
            eprintln!(
                "Gentian: skipping trip {trip_id} frequency window {index} with invalid time range (start_time={}, end_time={})",
                window.start_time, window.end_time
            );
            continue;
        }
        // The increment can pass u32::MAX after the last departure. Use a
        // wider accumulator so this never rejects an otherwise valid window.
        let mut departure = u64::from(window.start_time);
        let end = u64::from(window.end_time);
        while departure < end {
            emit(departure as u32)?;
            departure += u64::from(window.headway_secs);
        }
    }
    Ok(())
}

#[cfg(test)]
fn expand_frequency_departures(
    trip_id: &str,
    blob: &[u8],
    emit: impl FnMut(u32) -> Result<()>,
) -> Result<()> {
    let data = decode_frequency_data(trip_id, blob)?;
    emit_frequency_departures(trip_id, &data, emit)
}

fn start_date(first_utc_day: i32) -> Result<Date> {
    Date::new(1970, 1, 1)
        .context("invalid Unix epoch")?
        .checked_add(Span::new().try_days(i64::from(first_utc_day))?)
        .context("UTC timetable day out of range")
}

fn make_schedules(
    trip_id: &str,
    source_idx: u16,
    pattern: &Pattern,
    stop_lookup: &HashMap<String, LocationIdx>,
    first_departure_secs: u32,
    calendar: &Calendar,
    first_utc_day: i32,
    day_count: u32,
) -> Result<Vec<Schedule>> {
    let anchors = service_utc_anchors(calendar, pattern.timezone, first_utc_day, day_count)?;
    make_schedules_from_anchors(
        "test-service",
        trip_id,
        source_idx,
        pattern,
        stop_lookup,
        first_departure_secs,
        &anchors,
        first_utc_day,
        day_count,
    )
}

/// Reject a whole itinerary when any stop time runs backwards or references
/// a stop absent from the compiled timetable.
fn pattern_stops_monotonic(pattern: &Pattern, stop_lookup: &HashMap<String, LocationIdx>) -> bool {
    pattern.stops.windows(2).all(|pair| pair[0].2 <= pair[1].1)
        && pattern
            .stops
            .iter()
            .all(|(stop, arr, dep)| stop_lookup.contains_key(stop) && arr <= dep)
}

fn invalid_itinerary_patterns(
    patterns: &HashMap<String, Pattern>,
    negative_patterns: &HashSet<String>,
    stop_lookup: &HashMap<String, LocationIdx>,
) -> HashSet<String> {
    patterns
        .iter()
        .filter(|(id, pattern)| {
            !negative_patterns.contains(*id)
                && (pattern.stops.len() < 2 || !pattern_stops_monotonic(pattern, stop_lookup))
        })
        .map(|(id, _)| id.clone())
        .collect()
}

fn make_schedules_from_anchors(
    service_id: &str,
    trip_id: &str,
    source_idx: u16,
    pattern: &Pattern,
    stop_lookup: &HashMap<String, LocationIdx>,
    first_departure_secs: u32,
    anchors: &[i64],
    first_utc_day: i32,
    day_count: u32,
) -> Result<Vec<Schedule>> {
    // The stored pattern is relative to the first stop's arrival time.
    // Normalize its events to the first departure so a frequency window's
    // start_time always refers to the departure from the first stop.
    ensure!(
        pattern.stops.len() >= 2 && pattern.stop_sequences.len() == pattern.stops.len(),
        "trip {trip_id} has invalid stop sequence metadata"
    );
    ensure!(
        pattern_stops_monotonic(pattern, stop_lookup),
        "invalid/nonmonotonic pattern for trip {trip_id}"
    );
    let first_departure_offset = i64::from(pattern.stops[0].2);
    let events = pattern
        .stops
        .iter()
        .map(|(id, arrival, departure)| {
            Ok(Event {
                stop: *stop_lookup.get(id).context("missing pattern stop")?,
                arrival: i64::from(*arrival) - first_departure_offset,
                departure: i64::from(*departure) - first_departure_offset,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let locations = events.iter().map(|event| event.stop).collect::<Vec<_>>();
    let mut result = BTreeMap::<u32, TrafficDays>::new();
    for &anchor in anchors {
        let departure = anchor
            .checked_add(i64::from(first_departure_secs))
            .context("GTFS departure timestamp overflow")?;
        let day = departure.div_euclid(86_400) - i64::from(first_utc_day);
        if !(0..i64::from(day_count)).contains(&day) {
            continue;
        }
        let second = u32::try_from(departure.rem_euclid(86_400))?;
        result.entry(second).or_default().set(day as usize, true)?;
    }
    Ok(result
        .into_iter()
        .map(|(first_second, days)| Schedule {
            trip_id: trip_id.to_owned(),
            source: source_idx,
            route_id: pattern.route_id.clone(),
            route_type: pattern.route_type,
            service_id: service_id.to_owned(),
            timezone_name: pattern.timezone.name().to_owned(),
            gtfs_first_departure_seconds: first_departure_secs,
            locations: locations.clone(),
            stop_sequences: pattern.stop_sequences.clone(),
            events: events.clone(),
            first_second,
            days,
        })
        .collect())
}

fn clasz(gtfs_route_type: i16) -> u8 {
    let mode = match gtfs_route_type {
        0 => Clasz::Tram,
        1 => Clasz::Subway,
        2 => Clasz::Regional,
        3 => Clasz::Bus,
        4 => Clasz::Ship,
        5 => Clasz::AerialLift,
        6 => Clasz::AerialLift,
        7 | 117 | 1400 => Clasz::Funicular,
        100..=116 => Clasz::Regional,
        200..=209 => Clasz::Coach,
        400..=405 => Clasz::Subway,
        700..=716 | 800 => Clasz::Bus,
        900..=906 => Clasz::Tram,
        1000..=1021 | 1200 => Clasz::Ship,
        1300 => Clasz::AerialLift,
        _ => Clasz::Other,
    };
    mode as u8
}

fn intern_days(
    tt: &mut TimetableOwned,
    index: &mut HashMap<TrafficDays, BitfieldIdx>,
    days: TrafficDays,
) -> Result<BitfieldIdx> {
    if let Some(&idx) = index.get(&days) {
        return Ok(idx);
    }
    let idx = BitfieldIdx(as_u32(tt.bitfields.len())?);
    index.insert(days, idx);
    tt.bitfields.push(days);
    Ok(idx)
}

fn non_overtaking(a: &Schedule, b: &Schedule) -> bool {
    a.first_second <= b.first_second
        && a.events.iter().zip(&b.events).all(|(x, y)| {
            x.arrival + i64::from(a.first_second) <= y.arrival + i64::from(b.first_second)
                && x.departure + i64::from(a.first_second)
                    <= y.departure + i64::from(b.first_second)
        })
}

fn assemble_batch(
    tt: &mut TimetableOwned,
    schedules: Vec<Schedule>,
    days_index: &mut HashMap<TrafficDays, BitfieldIdx>,
    route_id_index: &mut HashMap<(u16, String), catenary::routing_common::timetable::RouteIdIdx>,
    profile_index: &mut HashMap<Vec<u32>, TimingProfileIdx>,
    identities: &mut GtfsIdentityBuilder,
) -> Result<()> {
    ensure!(!schedules.is_empty(), "empty schedule batch");
    let source = schedules[0].source;
    let route_id = schedules[0].route_id.clone();
    let locations: Vec<u32> = schedules[0].locations.iter().map(|s| s.0).collect();
    ensure!(
        schedules.iter().all(|s| s.source == source
            && s.route_id == route_id
            && s.locations
                .iter()
                .map(|x| x.0)
                .eq(locations.iter().copied())),
        "schedule batch contains mixed route patterns"
    );
    {
        let started = Instant::now();
        let batch_size = schedules.len();
        let mut comparisons = 0u64;
        let mut chains = Vec::<Vec<Schedule>>::new();
        for schedule in schedules {
            if let Some(chain) = chains.iter_mut().find(|chain| {
                comparisons += 1;
                non_overtaking(chain.last().expect("nonempty chain"), &schedule)
            }) {
                chain.push(schedule);
            } else {
                chains.push(vec![schedule]);
            }
        }
        if started.elapsed().as_millis() >= 250 {
            eprintln!(
                "Gentian assembly: slow FIFO batch source={} route={} schedules={} stops={} chains={} comparisons={} elapsed_ms={}",
                source,
                route_id,
                batch_size,
                locations.len(),
                chains.len(),
                comparisons,
                started.elapsed().as_millis()
            );
        }
        let public_route_id = if let Some(&idx) = route_id_index.get(&(source, route_id.clone())) {
            idx
        } else {
            let idx = tt.add_route_id(
                catenary::routing_common::timetable::SourceIdx(source),
                &route_id,
            )?;
            route_id_index.insert((source, route_id), idx);
            idx
        };
        for chain in chains {
            let route = RouteIdx(as_u32(tt.route_transport_ranges.len())?);
            tt.route_stop_offsets
                .push(as_u32(tt.route_stops.len() + locations.len())?);
            for &stop in &locations {
                tt.route_stops
                    .push(PackedStop::new(LocationIdx(stop), true, true, true, true)?);
            }
            let first = tt.transport_route.len();
            // Intern exact offset vectors across batches and RAPTOR chains.
            // The key is the encoded event sequence, never merely the stop list:
            // different running times on the same stops must remain distinct.
            let mut profiles = Vec::with_capacity(chain.len());
            for schedule in &chain {
                let mut encoded = Vec::with_capacity(schedule.events.len() * 2 - 2);
                for (i, event) in schedule.events.iter().enumerate() {
                    if i + 1 < schedule.events.len() {
                        ensure!(
                            event.departure >= 0
                                && event.departure <= i64::from(Delta::MAX_SECONDS),
                            "departure offset outside Delta representation"
                        );
                        encoded.push(Delta::from_seconds(u32::try_from(event.departure)?)?.0);
                    }
                    if i > 0 {
                        ensure!(
                            event.arrival >= 0 && event.arrival <= i64::from(Delta::MAX_SECONDS),
                            "arrival offset outside Delta representation"
                        );
                        encoded.push(Delta::from_seconds(u32::try_from(event.arrival)?)?.0);
                    }
                }
                // Interleaved event order: departure(0), arrival(1),
                // departure(1), ..., arrival(last).
                let profile = if let Some(&existing) = profile_index.get(&encoded) {
                    existing
                } else {
                    let idx = TimingProfileIdx(as_u32(tt.timing_profile_offsets.len() - 1)?);
                    tt.timing_profile_events
                        .extend(encoded.iter().copied().map(Delta));
                    tt.timing_profile_offsets
                        .push(as_u32(tt.timing_profile_events.len())?);
                    profile_index.insert(encoded, idx);
                    idx
                };
                profiles.push(profile);
            }
            // Candidate groups are restricted to this bounded external-sort batch,
            // route, source, FIFO chain and exact departure. Never merge overlapping
            // calendars: identical simultaneous trips may be independent vehicles.
            let mut groups: Vec<(Vec<usize>, TrafficDays)> = Vec::new();
            let mut candidates: HashMap<_, Vec<usize>> = HashMap::new();
            for (i, (schedule, &profile)) in chain.iter().zip(&profiles).enumerate() {
                let key = (
                    schedule.first_second, profile.0, schedule.route_type,
                    schedule.timezone_name.as_str(), schedule.gtfs_first_departure_seconds,
                    schedule.stop_sequences.as_slice(),
                );
                let matching = candidates.entry(key).or_default();
                let target = matching.iter().copied().find(|&g| {
                    groups[g].1.words.iter().zip(schedule.days.words).all(|(&a, b)| a & b == 0)
                });
                if let Some(g) = target {
                    groups[g].0.push(i);
                    groups[g].1.or_assign(&schedule.days);
                } else {
                    matching.push(groups.len());
                    groups.push((vec![i], schedule.days));
                }
            }
            let mut union = TrafficDays::default();
            let transport_count = groups.len();
            for (members, days) in groups {
                let representative = &chain[members[0]];
                tt.transport_timing_profile.push(profiles[members[0]]);
                let idx = intern_days(tt, days_index, days)?;
                union.or_assign(&days);
                let transport = TransportIdx(as_u32(tt.transport_route.len())?);
                tt.transport_route.push(route);
                tt.transport_traffic_days.push(idx);
                tt.transport_first_dep_offset
                    .push(Delta::from_seconds(representative.first_second)?);
                tt.transport_initial_day_offset.push(0);
                identities.push(
                    &representative.timezone_name,
                    &representative.service_id,
                    representative.gtfs_first_departure_seconds,
                    &representative.stop_sequences,
                )?;
                let merged = members.len() > 1;
                for i in members {
                    let schedule = &chain[i];
                    let trip_idx = TripIdx(as_u32(tt.trip_public_route_ids.len())?);
                    tt.trip_public_route_ids.push(public_route_id);
                    tt.add_trip_id(
                        catenary::routing_common::timetable::SourceIdx(source),
                        trip_idx,
                        &schedule.trip_id,
                    )?;
                    if merged {
                        let days = intern_days(tt, days_index, schedule.days)?;
                        tt.trip_calendar_overrides.push(TripCalendarOverride {
                            range: as_u32(tt.trip_transport_ranges.len())?,
                            days,
                        });
                        if schedule.service_id != representative.service_id {
                            identities.add_trip_service_override(trip_idx, &schedule.service_id)?;
                        }
                    }
                    tt.trip_transport_ranges.push(TripTransportRange {
                        transport,
                        stop_from: 0,
                        stop_to: u16::try_from(locations.len())?,
                    });
                    tt.trip_transport_offsets
                        .push(as_u32(tt.trip_transport_ranges.len())?);
                }
                tt.transport_to_trip_section_offsets
                    .push(as_u32(tt.transport_to_trip_section.len())?);
            }
            ensure!(
                tt.transport_route.len() == first + transport_count,
                "transport indexing error"
            );
            tt.route_transport_ranges.push(Range {
                from: as_u32(first)?,
                to: as_u32(tt.transport_route.len())?,
            });
            tt.route_clasz.push(clasz(chain[0].route_type));
            let route_days = intern_days(tt, days_index, union)?;
            tt.route_traffic_days.push(route_days);
            tt.route_section_clasz_offsets
                .push(as_u32(tt.route_section_clasz.len())?);
            tt.section_flag_offsets
                .push(as_u32(tt.route_section_clasz.len())?);
        }
    }
    Ok(())
}

// A route may revisit a location. Stamps deduplicate in linear time without
// allocating and sorting a temporary stop list twice per route.
fn visit_unique_route_stops(
    tt: &TimetableOwned,
    route: usize,
    seen: &mut [usize],
    mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let from = tt.route_stop_offsets[route] as usize;
    let to = tt.route_stop_offsets[route + 1] as usize;
    for stop in &tt.route_stops[from..to] {
        let i = stop.location().idx();
        let stamp = seen.get_mut(i).context("route references unknown stop")?;
        if *stamp != route {
            *stamp = route;
            visit(i)?;
        }
    }
    Ok(())
}

/// Build stop-to-route CSR directly in the final V4 columns. A route visits
/// a location at most once in this inverted index, even if its pattern loops.
fn build_stop_routes_index(tt: &mut TimetableOwned) -> Result<()> {
    let locations = tt.coordinates.len();
    let mut counts = vec![0u32; locations];
    let routes = tt.route_transport_ranges.len();
    let mut seen = vec![usize::MAX; locations];
    for route in 0..routes {
        visit_unique_route_stops(tt, route, &mut seen, |stop| {
            counts[stop] = counts[stop]
                .checked_add(1)
                .context("stop-to-route index exceeds u32 range")?;
            Ok(())
        })?;
    }
    tt.location_routes_offsets.clear();
    tt.location_routes_offsets.push(0);
    let mut total = 0u32;
    for count in counts {
        total = total
            .checked_add(count)
            .context("stop-to-route column exceeds u32 range")?;
        tt.location_routes_offsets.push(total);
    }
    let mut location_routes = std::mem::take(&mut tt.location_routes);
    location_routes.clear();
    location_routes.resize(total as usize, RouteIdx(0));
    let mut cursor = tt.location_routes_offsets[..locations]
        .iter()
        .map(|&offset| offset as usize)
        .collect::<Vec<_>>();
    seen.fill(usize::MAX);
    for route in 0..routes {
        let route_id = RouteIdx(as_u32(route)?);
        visit_unique_route_stops(tt, route, &mut seen, |stop| {
            location_routes[cursor[stop]] = route_id;
            cursor[stop] += 1;
            Ok(())
        })?;
    }
    tt.location_routes = location_routes;
    ensure!(
        cursor
            .iter()
            .zip(&tt.location_routes_offsets[1..])
            .all(|(&current, &end)| current == end as usize),
        "incomplete stop-to-route CSR"
    );
    Ok(())
}

fn assemble_routes(
    tt: &mut TimetableOwned,
    schedules: ScheduleRuns,
    mut transfer_modes: Option<&mut [u8]>,
) -> Result<GtfsIdentityBuilder> {
    let mut days_index = HashMap::new();
    days_index.insert(TrafficDays::default(), BitfieldIdx(0));
    let mut route_id_index = HashMap::new();
    let mut profile_index = HashMap::new();
    let mut identities = GtfsIdentityBuilder::default();
    let started = Instant::now();
    schedules.consume(|batch| {
        if let Some(modes) = transfer_modes.as_deref_mut() {
            let mut mode = 0;
            for schedule in &batch {
                mode |= super::footpaths::transfer_mode(schedule.route_type);
            }
            if let Some(first) = batch.first() {
                for location in &first.locations {
                    modes[location.idx()] |= mode;
                }
            }
        }
        assemble_batch(
            tt,
            batch,
            &mut days_index,
            &mut route_id_index,
            &mut profile_index,
            &mut identities,
        )
    })?;
    eprintln!(
        "Gentian assembly: routes={} transports={} timing_profiles={} elapsed_ms={}",
        tt.route_transport_ranges.len(),
        tt.transport_route.len(),
        tt.timing_profile_offsets.len().saturating_sub(1),
        started.elapsed().as_millis()
    );
    // These interners own duplicate keys and are not needed by the inverted index.
    drop(profile_index);
    drop(route_id_index);
    drop(days_index);
    let started = Instant::now();
    eprintln!("Gentian assembly: building stop-to-route CSR");
    build_stop_routes_index(tt)?;
    eprintln!(
        "Gentian assembly: stop-to-route CSR entries={} elapsed_ms={}",
        tt.location_routes.len(),
        started.elapsed().as_millis()
    );
    Ok(identities)
}

enum TripDepartures {
    Scheduled(u32),
    Frequencies(GtfsFrequenciesProto),
}

struct PreparedTrip<'a> {
    pattern: &'a Pattern,
    anchors: Arc<[i64]>,
    departures: TripDepartures,
}

// Scoped to a single source/horizon. Bound retention even for feeds with
// one distinct service ID per trip. Arc avoids copying dates for each trip.
type CalendarCache = HashMap<(String, Tz), Arc<[i64]>>;
const MAX_CACHED_CALENDARS: usize = 4096;

/// Validate trip-local GTFS data before writing any schedules.
fn prepare_trip<'a>(
    trip_id: &str,
    itinerary: &str,
    service: &str,
    start: i64,
    has_frequencies: bool,
    frequency_blob: Option<&[u8]>,
    patterns: &'a HashMap<String, Pattern>,
    calendars: &HashMap<String, Calendar>,
    calendar_cache: &mut CalendarCache,
    stop_lookup: &HashMap<String, LocationIdx>,
    first_utc_day: i32,
    day_count: u32,
) -> Result<PreparedTrip<'a>> {
    ensure!(
        (0..u32::MAX as i64).contains(&start),
        "trip {trip_id} invalid start_time {start}"
    );
    let pattern = patterns
        .get(itinerary)
        .with_context(|| format!("trip {trip_id} has unknown itinerary pattern {itinerary}"))?;
    ensure!(
        pattern.stops.len() >= 2 && pattern_stops_monotonic(pattern, stop_lookup),
        "invalid/nonmonotonic pattern for trip {trip_id}"
    );
    let calendar = calendars
        .get(service)
        .with_context(|| format!("trip {trip_id} has unknown service {service}"))?;
    let key = (service.to_owned(), pattern.timezone);
    let anchors = if let Some(anchors) = calendar_cache.get(&key) {
        Arc::clone(anchors)
    } else {
        let anchors: Arc<[i64]> = service_utc_anchors(calendar, pattern.timezone, first_utc_day, day_count)
            .with_context(|| format!("trip {trip_id} has invalid service calendar {service}"))?
            .into();
        if calendar_cache.len() >= MAX_CACHED_CALENDARS {
            calendar_cache.clear();
        }
        calendar_cache.insert(key, Arc::clone(&anchors));
        anchors
    };
    let departures = if has_frequencies {
        let blob = frequency_blob.with_context(|| {
            format!("trip {trip_id} is marked as frequency-based without frequency data")
        })?;
        TripDepartures::Frequencies(decode_frequency_data(trip_id, blob)?)
    } else {
        // Maple stores the first arrival; schedules use the first departure.
        let first_departure_offset = u32::try_from(pattern.stops[0].2)
            .with_context(|| format!("trip {trip_id} has negative first departure offset"))?;
        let first_departure = (start as u32)
            .checked_add(first_departure_offset)
            .with_context(|| format!("trip {trip_id} first departure overflow"))?;
        TripDepartures::Scheduled(first_departure)
    };
    Ok(PreparedTrip {
        pattern,
        anchors,
        departures,
    })
}

fn compile_source(
    client: &mut Client,
    tt: &mut TimetableOwned,
    source_idx: u16,
    source: &ChateauSource,
    source_id: i32,
    schedules: &mut ScheduleRuns,
    transfer_rules: &mut super::transfer_rules::TransferRules,
    bus_coverage: Option<&mut super::bus_footpath_pruning::CoverageBuilder>,
) -> Result<()> {
    let source_started = Instant::now();
    source_stage(source, "stops");
    let stops = load_stops(client, source_id)?;
    let lookup = add_locations(tt, source_idx, &stops)?;
    drop(stops); // The source-local lookup owns IDs; release the duplicate stop records now.
    let collect_bus = bus_coverage.is_some();
    // Only one ID per itinerary that actually emits a schedule, rather
    // than retaining directional metadata per expanded frequency trip.
    let mut active_bus_patterns = HashSet::<String>::new();
    source_stage(source, "transfer_rules");
    super::transfer_rules::load(client, source, source_id, &lookup, tt, transfer_rules)?;
    source_stage(source, "calendars");
    let calendars = load_calendars(client, source, source_id)?;
    let mut calendar_cache = CalendarCache::new();
    source_stage(source, "routes");
    let mut route_types = HashMap::new();
    query_source(
        client,
        "
        SELECT route_id, route_type FROM gtfs.source_routes
        WHERE source_id = $1
    ",
        source_id,
        |r| {
            route_types.insert(r.get::<_, String>(0), r.get::<_, i16>(1));
            Ok(())
        },
    )?;
    source_stage(source, "itinerary_metadata");
    let mut counts = HashMap::<String, i32>::new();
    let mut patterns = HashMap::<String, Pattern>::new();
    let mut invalid_metadata_patterns = HashSet::<String>::new();
    query_source(
        client,
        "
        SELECT itinerary_pattern_id, route_id, timezone, row_count
        FROM gtfs.source_itinerary_pattern_meta
        WHERE source_id = $1
    ",
        source_id,
        |r| {
            let itinerary: String = r.get(0);
            let route_id: String = r.get(1);
            let tz: String = r.get(2);
            let Some(&route_type) = route_types.get(&route_id) else {
                invalid_metadata_patterns.insert(itinerary);
                return Ok(());
            };
            let Ok(timezone) = tz.parse::<Tz>() else {
                invalid_metadata_patterns.insert(itinerary);
                return Ok(());
            };
            counts.insert(itinerary.clone(), r.get(3));
            patterns.insert(
                itinerary,
                Pattern {
                    route_type,
                    route_id,
                    timezone,
                    stops: Vec::new(),
                    stop_sequences: Vec::new(),
                },
            );
            Ok(())
        },
    )?;
    source_stage(source, "itinerary_timings");
    let mut negative_patterns = HashSet::<String>::new();
    query_source_timings(
        client,
        source,
        &counts,
        |r| {
            let id: String = r.get(0);
            if negative_patterns.contains(&id) || invalid_metadata_patterns.contains(&id) {
                return Ok(());
            }
            let Some(pattern) = patterns.get_mut(&id) else {
                invalid_metadata_patterns.insert(id);
                return Ok(());
            };
            let raw_sequence: i64 = r.get(5);
            let Ok(raw_sequence) = u32::try_from(raw_sequence) else {
                negative_patterns.insert(id);
                pattern.stops.clear();
                pattern.stop_sequences.clear();
                return Ok(());
            };
            if !append_pattern_stop(pattern, r.get(1), r.get(2), r.get(3), r.get(4))? {
                negative_patterns.insert(id);
                pattern.stop_sequences.clear();
            } else {
                pattern.stop_sequences.push(raw_sequence);
            }
            Ok(())
        },
    )?;
    drop(counts);
    source_stage(source, "validate_patterns");
    let invalid_patterns = invalid_itinerary_patterns(&patterns, &negative_patterns, &lookup);
    let mut skipped_trips = 0usize;
    let mut skipped_invalid_trips = 0usize;
    let mut skipped_metadata_trips = 0usize;
    let mut skipped_bad_data_trips = 0usize;
    let mut invalid_trip_examples = Vec::new();
    let mut bad_data_examples = Vec::new();
    source_stage(source, "trips");
    query_source(
        client,
        "
        SELECT trip_id, itinerary_pattern_id, service_id, start_time::bigint,
               has_frequencies, frequencies
        FROM gtfs.trips_compressed
        WHERE source_id = $1
        ORDER BY itinerary_pattern_id, trip_id
    ",
        source_id,
        |r| {
            let trip_id: String = r.get(0);
            let itinerary: String = r.get(1);
            let service: String = r.get(2);
            let start: i64 = r.get(3);
            let has_frequencies: bool = r.get(4);
            let frequency_blob: Option<Vec<u8>> = r.get(5);
            if negative_patterns.contains(&itinerary) {
                skipped_trips += 1;
                return Ok(());
            }
            if invalid_patterns.contains(&itinerary) {
                skipped_invalid_trips += 1;
                if invalid_trip_examples.len() < 5 {
                    invalid_trip_examples.push(trip_id);
                }
                return Ok(());
            }
            if invalid_metadata_patterns.contains(&itinerary) {
                skipped_metadata_trips += 1;
                return Ok(());
            }
            let PreparedTrip {
                pattern,
                anchors,
                departures,
            } = match prepare_trip(
                &trip_id,
                &itinerary,
                &service,
                start,
                has_frequencies,
                frequency_blob.as_deref(),
                &patterns,
                &calendars,
                &mut calendar_cache,
                &lookup,
                tt.first_utc_day,
                tt.day_count,
            ) {
                Ok(prepared) => prepared,
                Err(error) => {
                    skipped_bad_data_trips += 1;
                    if bad_data_examples.len() < 5 {
                        bad_data_examples.push(format!("{error:#}"));
                    }
                    return Ok(());
                }
            };
            let mut emitted = false;
            let mut add_departure = |first_departure: u32| -> Result<()> {
                for schedule in make_schedules_from_anchors(
                    &service,
                    &trip_id,
                    source_idx,
                    pattern,
                    &lookup,
                    first_departure,
                    &anchors,
                    tt.first_utc_day,
                    tt.day_count,
                )? {
                    schedules.push(schedule)?;
                    emitted = true;
                }
                Ok(())
            };
            match departures {
                TripDepartures::Scheduled(first_departure) => add_departure(first_departure)?,
                TripDepartures::Frequencies(data) => {
                    emit_frequency_departures(&trip_id, &data, &mut add_departure)?;
                }
            }
            if collect_bus && emitted {
                active_bus_patterns.insert(itinerary);
            }
            Ok(())
        },
    )?;
    // Release all decoded timing patterns before the structural SQL pass.
    drop(patterns);
    if let Some(coverage) = bus_coverage {
        source_stage(source, "directional_coverage");
        coverage.load_source(client, source, source_id, tt, &lookup, &active_bus_patterns)?;
    }
    if skipped_bad_data_trips > 0 {
        eprintln!(
            "Gentian: skipped {} trips with invalid GTFS data in feed {} (attempt {}); examples: {}",
            skipped_bad_data_trips,
            source.onestop_feed_id,
            source.attempt_id,
            bad_data_examples.join("; "),
        );
    }
    if !invalid_metadata_patterns.is_empty() {
        eprintln!(
            "Gentian: skipped {} trips referencing {} itinerary patterns with missing routes, invalid timezones, or missing metadata in feed {} (attempt {})",
            skipped_metadata_trips,
            invalid_metadata_patterns.len(),
            source.onestop_feed_id,
            source.attempt_id,
        );
    }
    if !invalid_patterns.is_empty() {
        eprintln!(
            "Gentian: skipped {} trips from {} invalid/nonmonotonic itinerary patterns in feed {} (attempt {}); example trips: {}",
            skipped_invalid_trips,
            invalid_patterns.len(),
            source.onestop_feed_id,
            source.attempt_id,
            invalid_trip_examples.join(", "),
        );
    }
    if !negative_patterns.is_empty() {
        let mut examples = negative_patterns
            .iter()
            .take(5)
            .cloned()
            .collect::<Vec<_>>();
        examples.sort_unstable();
        eprintln!(
            "Gentian: skipped {} trips from {} itinerary patterns with negative stop-time offsets in feed {} (attempt {}); example patterns: {}",
            skipped_trips,
            negative_patterns.len(),
            source.onestop_feed_id,
            source.attempt_id,
            examples.join(", "),
        );
    }
    eprintln!("Gentian source complete: feed={} attempt={} elapsed_ms={}",
        source.onestop_feed_id, source.attempt_id, source_started.elapsed().as_millis());
    Ok(())
}

fn add_footpaths(
    tt: &mut TimetableOwned,
    transfers: &super::footpath_spool::DiskFootpaths,
    scratch_root: &Path,
) -> Result<super::footpath_columns::IncomingFootpaths> {
    ensure!(
        transfers.len() == tt.coordinates.len(),
        "footpath location count mismatch"
    );
    // Closure output is already a duration-sorted, directed, deduplicated CSR.
    // Its little-endian records are byte-identical to PackedFootpath(u64).
    // The only O(stops) allocations here are the outgoing/incoming offsets.
    // Never construct an O(edges) Vec<PackedFootpath> in the compiler.
    tt.footpaths_out.clear();
    tt.footpaths_out.shrink_to_fit();
    tt.footpaths_in.clear();
    tt.footpaths_in.shrink_to_fit();
    tt.footpaths_out_offsets = transfers.offsets().to_vec();
    let incoming = super::footpath_columns::transpose(transfers, scratch_root)?;
    ensure!(
        incoming.count() == transfers.edge_count(),
        "in/out footpath count mismatch"
    );
    tt.footpaths_in_offsets = incoming.offsets().to_vec();
    Ok(incoming)
}

fn load_platform_metadata(
    client: &mut Client,
    sources: &[ChateauSource],
    source_ids: &[i32],
    tt: &TimetableOwned,
) -> Result<Vec<catenary::routing_common::route_manager::PlatformStopMeta>> {
    ensure!(
        sources.len() == source_ids.len(),
        "source ID count mismatch"
    );
    use catenary::routing_common::route_manager::PlatformStopMeta;
    // GTFS identifiers are source-scoped: never index stops by bare GTFS ID.
    let mut index = HashMap::with_capacity(tt.coordinates.len());
    for i in 0..tt.coordinates.len() {
        let source = tt.location_source[i].0;
        let id = tt
            .string(tt.location_id[i])
            .context("invalid GTFS stop id")?;
        index.insert((source, id), i);
    }
    let mut out = vec![PlatformStopMeta::default(); tt.coordinates.len()];
    for (source_idx, (source, &source_id)) in sources.iter().zip(source_ids).enumerate() {
        let started = Instant::now();
        eprintln!(
            "Gentian platform metadata: loading {}",
            source.onestop_feed_id
        );
        let mut route_labels = HashMap::<String, String>::new();
        query_source(
            client,
            "
            SELECT route_id, COALESCE(NULLIF(short_name, ''), route_id)
            FROM gtfs.source_routes
            WHERE source_id = $1
        ",
            source_id,
            |r| {
                route_labels.insert(r.get(0), r.get(1));
                Ok(())
            },
        )?;
        query_source(
            client,
            "
            SELECT gtfs_id, COALESCE(platform_code, ''), routes
            FROM gtfs.source_stops
            WHERE source_id = $1
              AND point IS NOT NULL
        ",
            source_id,
            |r| {
                let id: String = r.get(0);
                let code: String = r.get(1);
                let routes: Vec<Option<String>> = r.get(2);
                if let Some(&i) = index.get(&(u16::try_from(source_idx)?, id.as_str())) {
                    out[i] = PlatformStopMeta {
                        platform_code: code,
                        route_names: routes
                            .into_iter()
                            .flatten()
                            .map(|route| route_labels.get(&route).cloned().unwrap_or(route))
                            .collect(),
                    };
                }
                Ok(())
            },
        )?;
        eprintln!(
            "Gentian platform metadata: feed={} elapsed_ms={}",
            source.onestop_feed_id,
            started.elapsed().as_millis()
        );
    }
    Ok(out)
}

pub fn build(
    client: &mut Client,
    sources: &[ChateauSource],
    first_utc_day: i32,
    day_count: u32,
    osr_dir: &Path,
    max_seconds: u32,
    candidate_meters: f64,
    max_bus_transfer_meters: Option<u32>,
    output: &Path,
    scratch_dir: Option<&Path>,
    schedule_memory_mib: usize,
    prune_redundant_bus_footpaths: bool,
    transfer_workers: usize,
) -> Result<()> {
    ensure!((1..=512).contains(&day_count), "invalid timetable horizon");
    for source in sources {
        ensure!(
            !catenary::routing_common::feed_policy::excluded_routing_source(
                &source.chateau,
                &source.onestop_feed_id
            ),
            "Gentian refuses excluded routing source {}/{}",
            source.chateau,
            source.onestop_feed_id
        );
    }
    // Match service_utc_anchors' padding for overnight and UTC-offset trips.
    let first_service_date = start_date(first_utc_day)?
        .checked_sub(Span::new().try_days(5)?)
        .context("service date out of range")?;
    let last_service_date = start_date(first_utc_day)?
        .checked_add(Span::new().try_days(i64::from(day_count) + 4)?)
        .context("service date out of range")?;
    let mut eligible = Vec::new();
    for source in sources {
        let (start, end) = source.service_date_bounds()?;
        if start.is_some_and(|d| d > last_service_date)
            || end.is_some_and(|d| d < first_service_date)
        {
            continue;
        }
        eprintln!(
            "Gentian: compiling {}/{} attempt {} for local service dates {:?} through {:?}",
            source.chateau, source.onestop_feed_id, source.attempt_id, start, end
        );
        eligible.push(source.clone());
    }
    let sources = eligible.as_slice();
    // Resolve every selected attempt before touching scratch or output.
    // Never silently omit an active source if its mapping is missing.
    let source_ids = sources
        .iter()
        .map(|source| resolve_source_id(client, source))
        .collect::<Result<Vec<_>>>()?;
    let mut tt = TimetableOwned::empty(first_utc_day, day_count);
    let scratch_root = scratch_dir.unwrap_or_else(|| {
        output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
    });
    let mut schedules = ScheduleRuns::new(scratch_root, schedule_memory_mib)?;
    let mut transfer_rules = super::transfer_rules::TransferRules::default();
    transfer_rules
        .collect_exemptions(max_bus_transfer_meters.is_some() || prune_redundant_bus_footpaths);
    let mut bus_coverage =
        prune_redundant_bus_footpaths.then(super::bus_footpath_pruning::CoverageBuilder::default);
    for (source_idx, (source, &source_id)) in sources.iter().zip(&source_ids).enumerate() {
        tt.add_source(&source.chateau, &source.onestop_feed_id, &source.attempt_id)?;
        compile_source(
            client,
            &mut tt,
            u16::try_from(source_idx)?,
            source,
            source_id,
            &mut schedules,
            &mut transfer_rules,
            bus_coverage.as_mut(),
        )?;
    }
    if schedules.is_empty() {
        eprintln!(
            "Gentian warning: no scheduled trips in selected timetable horizon; publishing a timetable with zero transports"
        );
    }
    eprintln!("Gentian: assembling routes from sorted schedules");
    let mut transfer_modes = max_bus_transfer_meters.map(|_| vec![0u8; tt.coordinates.len()]);
    let identities = assemble_routes(&mut tt, schedules, transfer_modes.as_deref_mut())?;
    let stage = Instant::now();
    eprintln!("Gentian: loading platform metadata");
    let platform_metadata = load_platform_metadata(client, sources, &source_ids, &tt)?;
    eprintln!(
        "Gentian: platform metadata completed elapsed_ms={}",
        stage.elapsed().as_millis()
    );
    // Finish the schedule-only rules before releasing their backing columns.
    let stage = Instant::now();
    eprintln!("Gentian: finalizing transfer rules");
    let explicit_transfer_exemptions = transfer_rules.take_exemptions();
    transfer_rules.finish(&mut tt);
    eprintln!(
        "Gentian: transfer rules completed elapsed_ms={}",
        stage.elapsed().as_millis()
    );
    let bus_coverage = bus_coverage
        .map(|coverage| coverage.finish(&tt, &explicit_transfer_exemptions))
        .transpose()?;
    let bus_limit = max_bus_transfer_meters
        .zip(transfer_modes)
        .map(|(meters, modes)| {
            super::footpaths::BusTransferLimit::from_timetable(
                &tt,
                meters,
                modes,
                explicit_transfer_exemptions,
            )
        });
    let stage = Instant::now();
    eprintln!("Gentian: spilling timetable columns");
    let spilled = tt.spill_for_osr(scratch_root)?;
    eprintln!(
        "Gentian: timetable columns spilled elapsed_ms={}",
        stage.elapsed().as_millis()
    );
    eprintln!("Gentian: assembled timetable columns spilled; opening OSR");
    let (raw_transfers, osr_candidates) = super::footpaths::compute(
        osr_dir,
        &mut tt,
        spilled.string_pool_path(),
        &platform_metadata,
        max_seconds,
        candidate_meters,
        bus_limit.as_ref(),
        scratch_root,
        transfer_workers,
    )?;
    // compute() owns the router and both native match stores. All have
    // been dropped before closure and before schedule publication.
    eprintln!("Gentian: OSR graph and native match stores released");
    // Every edge must be routed through the OSM pedestrian network. Avoid
    // parent/child beelines that can jump over tracks or between OSR levels.
    // Search the original directed graph; prune only the completed row before
    // its scratch write so redundant edges cannot alter shortest-path closure.
    let closed_transfers = super::footpaths::bounded_closure(
        &raw_transfers,
        max_seconds,
        scratch_root,
        bus_limit
            .as_ref()
            .map(|limit| (limit, tt.coordinates.as_slice())),
        bus_coverage.as_ref(),
        transfer_workers,
    )?;
    eprintln!(
        "Gentian footpaths: {} raw edges; {} closed edges (disk-backed scratch)",
        raw_transfers.edge_count(),
        closed_transfers.edge_count()
    );
    drop(raw_transfers);
    drop(bus_coverage);
    // Derive both CSR directions from the same already-pruned graph.
    let incoming = add_footpaths(&mut tt, &closed_transfers, scratch_root)?;
    let mut footpath_columns = spilled.sections();
    footpath_columns.push(osr_candidates.section());
    footpath_columns.extend([
        catenary::routing_common::timetable::ExternalTimetableSection {
            name: "footpaths_out",
            path: closed_transfers.scratch_path(),
            count: u64::from(closed_transfers.edge_count()),
        },
        catenary::routing_common::timetable::ExternalTimetableSection {
            name: "footpaths_in",
            path: incoming.path(),
            count: u64::from(incoming.count()),
        },
    ]);
    // Keep all four files private until the complete generation is ready.
    let generation = catenary::routing_common::timetable_mmap::TimetableGeneration::new(output)?;
    let staged_output = generation.timetable_path();
    let output = staged_output.as_path();
    let bytes = catenary::routing_common::timetable_mmap::publish_with_external_sections(
        &tt,
        output,
        &footpath_columns,
    )?;
    drop(footpath_columns);
    drop(osr_candidates);
    drop(incoming);
    drop(closed_transfers);
    drop(spilled);
    drop(tt);
    // Static-build-only sidecar. Realtime updates never write it; Edelweiss
    // validates the timetable fingerprint before using it to resolve trips.
    let mapped = catenary::routing_common::timetable_mmap::MappedTimetable::open(output)?;
    let view = mapped.view()?;
    let stats = (
        view.coordinates().len(),
        view.route_transport_ranges().len(),
        view.trip_public_route_ids().len(),
        view.footpaths_out_offsets().last().copied().unwrap_or(0),
    );
    let catalog = identities.finish(&view)?;
    drop(mapped);
    let identity_path = output.with_extension("rt-identities.bin");
    let identity_staging = output.with_extension("rt-identities.bin.tmp");
    std::fs::write(&identity_staging, catenary::bincode_serialize(&catalog)?)?;
    std::fs::rename(&identity_staging, &identity_path)?;
    // Generate a zero-copy routing companion once, not at every Edelweiss boot.
    catenary::routing_common::routing_index::build_for_timetable(output)?;
    let sidecar = output.with_extension("platforms.json");
    let staging = sidecar.with_extension("platforms.json.tmp");
    std::fs::write(&staging, serde_json::to_vec(&platform_metadata)?)?;
    std::fs::rename(&staging, &sidecar)?;
    generation.commit()?;
    println!(
        "Wrote {} bytes; {} stops, {} RAPTOR routes, {} trips, {} footpaths",
        bytes, stats.0, stats.1, stats.2, stats.3
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn locations_default_to_two_minutes_and_keep_station_parent() {
        let mut tt = TimetableOwned::empty(0, 1);
        tt.add_source("test", "feed", "attempt").unwrap();
        let stops = vec![
            Stop {
                id: "station".into(),
                name: "Station".into(),
                lat: 33.65,
                lon: -117.82,
                parent: None,
                kind: 1,
            },
            Stop {
                id: "platform".into(),
                name: "Platform".into(),
                lat: 33.6501,
                lon: -117.8201,
                parent: Some("station".into()),
                kind: 0,
            },
        ];
        let lookup = add_locations(&mut tt, 0, &stops).unwrap();
        assert_eq!(tt.location_transfer_seconds, vec![120, 120]);
        assert_eq!(
            tt.location_parent[lookup["platform"].idx()],
            lookup["station"]
        );
    }

    #[test]
    fn entrances_and_generic_pathway_nodes_cannot_be_timetable_locations() {
        for kind in [2, 3] {
            let mut tt = TimetableOwned::empty(0, 1);
            let stops = [Stop {
                id: "entrance".into(),
                name: "Station entrance".into(),
                lat: 34.0354,
                lon: -118.4341,
                parent: Some("station".into()),
                kind,
            }];
            let error = add_locations(&mut tt, 0, &stops).err().unwrap();
            assert!(error.to_string().contains("cannot be a routing location"));
            assert!(tt.coordinates.is_empty());
        }
    }

    #[test]
    fn disk_footpath_csr_preserves_directed_edges_and_sorted_incoming() {
        let root = std::env::temp_dir();
        let mut writer = super::super::footpath_spool::FootpathSpool::create(&root, 3).unwrap();
        writer.append(&[(2, 4), (1, 10)]).unwrap();
        writer.append(&[(2, 3)]).unwrap();
        writer.append(&[(0, 8)]).unwrap();
        let disk = writer.finish().unwrap();
        let mut tt = TimetableOwned::empty(0, 1);
        tt.add_source("demo", "feed", "attempt").unwrap();
        let stops = (0..3)
            .map(|i| Stop {
                id: format!("stop-{i}"),
                name: format!("Stop {i}"),
                lat: 33.65,
                lon: -117.82 + f64::from(i) * 0.001,
                parent: None,
                kind: 0,
            })
            .collect::<Vec<_>>();
        add_locations(&mut tt, 0, &stops).unwrap();
        tt.location_routes_offsets.extend_from_slice(&[0, 0, 0]);
        let incoming = add_footpaths(&mut tt, &disk, &root).unwrap();
        assert_eq!(tt.footpaths_out_offsets, vec![0, 2, 3, 4]);
        assert_eq!(tt.footpaths_in_offsets, vec![0, 1, 2, 4]);
        assert!(tt.footpaths_out.is_empty());
        assert!(tt.footpaths_in.is_empty());
        let unpack = |bytes: Vec<u8>| -> Vec<(u32, u32)> {
            bytes
                .chunks_exact(8)
                .map(|edge| {
                    (
                        u32::from_le_bytes(edge[..4].try_into().unwrap()),
                        u32::from_le_bytes(edge[4..].try_into().unwrap()),
                    )
                })
                .collect()
        };
        assert_eq!(
            unpack(std::fs::read(incoming.path()).unwrap()),
            vec![(2, 8), (0, 10), (1, 3), (0, 4)]
        );
        assert_eq!(
            unpack(std::fs::read(disk.scratch_path()).unwrap()),
            vec![(2, 4), (1, 10), (2, 3), (0, 8)]
        );
        // Publish the standard timetable file, verify Edelweiss reads exactly
        // the same two directed columns without ever building them on heap.
        let target = root.join(format!(
            "gentian-external-test-{}.bin",
            uuid::Uuid::new_v4()
        ));
        let external = [
            catenary::routing_common::timetable::ExternalTimetableSection {
                name: "footpaths_out",
                path: disk.scratch_path(),
                count: u64::from(disk.edge_count()),
            },
            catenary::routing_common::timetable::ExternalTimetableSection {
                name: "footpaths_in",
                path: incoming.path(),
                count: u64::from(incoming.count()),
            },
        ];
        catenary::routing_common::timetable_mmap::publish_with_external_sections(
            &tt, &target, &external,
        )
        .unwrap();
        let mapped =
            catenary::routing_common::timetable_mmap::MappedTimetable::open(&target).unwrap();
        let view = mapped.view().unwrap();
        assert_eq!(view.footpaths_out_offsets(), &[0, 2, 3, 4]);
        assert_eq!(view.footpaths_in_offsets(), &[0, 1, 2, 4]);
        assert_eq!(
            view.footpaths_in()
                .iter()
                .map(|e| (e.target().0, e.seconds()))
                .collect::<Vec<_>>(),
            vec![(2, 8), (0, 10), (1, 3), (0, 4)]
        );
        assert_eq!(
            view.footpaths_out()
                .iter()
                .map(|e| (e.target().0, e.seconds()))
                .collect::<Vec<_>>(),
            vec![(2, 4), (1, 10), (2, 3), (0, 8)]
        );
        drop(view);
        drop(mapped);
        std::fs::remove_file(target).unwrap();
    }

    #[test]
    fn empty_schedule_set_produces_valid_zero_trip_timetable() {
        use catenary::routing_common::timetable::ZeroCopyTimetable;
        let root = std::env::temp_dir().join(format!("gentian-empty-{}", uuid::Uuid::new_v4()));
        let mut tt = TimetableOwned::empty(20_000, 2);
        tt.add_source("chateau", "feed", "attempt").unwrap();
        let stops = vec![
            Stop {
                id: "a".into(),
                name: "A".into(),
                lat: 33.6,
                lon: -117.8,
                parent: None,
                kind: 0,
            },
            Stop {
                id: "b".into(),
                name: "B".into(),
                lat: 33.61,
                lon: -117.81,
                parent: None,
                kind: 0,
            },
        ];
        add_locations(&mut tt, 0, &stops).unwrap();
        let schedules = ScheduleRuns::new(&root, 1).unwrap();
        assert!(schedules.is_empty());
        assemble_routes(&mut tt, schedules, None).unwrap();
        {
            let mut spool =
                super::super::footpath_spool::FootpathSpool::create(&root, stops.len()).unwrap();
            for _ in 0..stops.len() {
                spool.append(&[]).unwrap();
            }
            let disk = spool.finish().unwrap();
            add_footpaths(&mut tt, &disk, &root).unwrap();
        }

        let bytes = tt.encode().unwrap();
        let timetable = ZeroCopyTimetable::new(&bytes).unwrap();
        assert_eq!(timetable.sources().len(), 1);
        assert_eq!(timetable.coordinates().len(), stops.len());
        assert!(timetable.route_transport_ranges().is_empty());
        assert!(timetable.transport_route().is_empty());
        assert!(timetable.trip_ids().is_empty());
        assert!(timetable.routes_at(LocationIdx(0)).is_empty());
    }

    #[test]
    fn negative_stop_offsets_quarantine_entire_pattern() {
        let make_pattern = || Pattern {
            route_id: "R".into(),
            route_type: 3,
            timezone: "America/Toronto".parse().unwrap(),
            stops: vec![("first".into(), 0, 0)],
            stop_sequences: vec![11],
        };
        for (arrival, departure, interpolated) in [
            (Some(-5520), Some(-5520), None),
            (Some(100), Some(-1), None),
            (None, None, Some(-1)),
            (Some(100), Some(110), Some(-5)),
        ] {
            let mut pattern = make_pattern();
            assert!(
                !append_pattern_stop(&mut pattern, "bad".into(), arrival, departure, interpolated,)
                    .unwrap()
            );
            assert!(pattern.stops.is_empty());
        }
    }

    #[test]
    fn nonnegative_offsets_keep_stop_order_and_interpolation() {
        let mut pattern = Pattern {
            route_id: "R".into(),
            route_type: 3,
            timezone: "America/Toronto".parse().unwrap(),
            stops: Vec::new(),
            stop_sequences: Vec::new(),
        };
        assert!(append_pattern_stop(&mut pattern, "a".into(), Some(0), Some(30), None,).unwrap());
        assert!(append_pattern_stop(&mut pattern, "b".into(), None, None, Some(90),).unwrap());
        assert!(
            append_pattern_stop(&mut pattern, "c".into(), Some(120), Some(150), None,).unwrap()
        );
        assert_eq!(
            pattern.stops,
            vec![
                ("a".into(), 0, 30),
                ("b".into(), 90, 90),
                ("c".into(), 120, 150),
            ]
        );
    }

    #[test]
    fn invalid_patterns_are_quarantined_without_affecting_valid_trips() {
        let lookup = sample_stop_lookup();
        let valid = sample_frequency_pattern("America/Los_Angeles", 120);

        let mut backwards_between_stops = valid.clone();
        backwards_between_stops.stops[1].1 = 119;

        let mut backwards_dwell = valid.clone();
        backwards_dwell.stops[0].1 = 121;

        let mut missing_stop = valid.clone();
        missing_stop.stops[1].0 = "unknown".into();

        let mut single_stop = valid.clone();
        single_stop.stops.truncate(1);

        let patterns = HashMap::from([
            ("good".into(), valid),
            ("TL-152-pattern".into(), backwards_between_stops),
            ("backwards-dwell".into(), backwards_dwell),
            ("missing-stop".into(), missing_stop),
            ("single-stop".into(), single_stop),
        ]);
        let invalid = invalid_itinerary_patterns(&patterns, &HashSet::new(), &lookup);
        assert_eq!(
            invalid,
            HashSet::from([
                "TL-152-pattern".to_string(),
                "backwards-dwell".to_string(),
                "missing-stop".to_string(),
                "single-stop".to_string(),
            ])
        );

        let date = Date::new(2026, 10, 26).unwrap();
        let schedules = make_schedules(
            "good-trip",
            0,
            &patterns["good"],
            &lookup,
            8 * 3600,
            &single_date_calendar(date),
            unix_day(date),
            2,
        )
        .unwrap();
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].trip_id, "good-trip");
    }

    #[test]
    fn malformed_trip_data_is_rejected_without_affecting_valid_trips() {
        use catenary::gtfs_schedule_protobuf::GtfsFrequencyProto;

        let date = Date::new(2026, 10, 26).unwrap();
        let patterns = HashMap::from([(
            "pattern".to_owned(),
            sample_frequency_pattern("America/Los_Angeles", 120),
        )]);
        let calendars = HashMap::from([("weekday".to_owned(), single_date_calendar(date))]);
        let lookup = sample_stop_lookup();
        let zero_headway = GtfsFrequenciesProto {
            frequencies: vec![
                GtfsFrequencyProto {
                    start_time: 8 * 3600,
                    end_time: 9 * 3600,
                    headway_secs: 600,
                    exact_times: Some(1),
                },
                GtfsFrequencyProto {
                    start_time: 9 * 3600,
                    end_time: 10 * 3600,
                    headway_secs: 0,
                    exact_times: Some(1),
                },
            ],
        }
        .encode_to_vec();
        for (itinerary, service, start, has_frequencies, blob, expected) in [
            (
                "pattern",
                "Walmart Non Summer Friday",
                8 * 3600,
                false,
                None,
                "unknown service Walmart Non Summer Friday",
            ),
            (
                "missing-pattern",
                "weekday",
                8 * 3600,
                false,
                None,
                "unknown itinerary pattern",
            ),
            ("pattern", "weekday", -1, false, None, "invalid start_time"),
            (
                "pattern",
                "weekday",
                8 * 3600,
                true,
                None,
                "without frequency data",
            ),
            (
                "pattern",
                "weekday",
                8 * 3600,
                true,
                Some(zero_headway.as_slice()),
                "frequency window 1 has zero headway",
            ),
            (
                "pattern",
                "weekday",
                8 * 3600,
                true,
                Some(&[0xff][..]),
                "decoding GTFS frequencies",
            ),
        ] {
            let error = match prepare_trip(
                "74cfe7f5-d21d-4c35-9be0-bde24cdea38e",
                itinerary,
                service,
                start,
                has_frequencies,
                blob,
                &patterns,
                &calendars,
                &mut CalendarCache::new(),
                &lookup,
                unix_day(date),
                2,
            ) {
                Ok(_) => panic!("accepted malformed trip: {expected}"),
                Err(error) => error,
            };
            assert!(error.to_string().contains(expected), "{error:#}");
        }

        let PreparedTrip {
            pattern,
            anchors,
            departures,
        } = prepare_trip(
            "valid-trip",
            "pattern",
            "weekday",
            8 * 3600,
            false,
            None,
            &patterns,
            &calendars,
            &mut CalendarCache::new(),
            &lookup,
            unix_day(date),
            2,
        )
        .unwrap();
        let TripDepartures::Scheduled(first_departure) = departures else {
            panic!("expected scheduled trip");
        };
        let schedules = make_schedules_from_anchors(
            "weekday",
            "valid-trip",
            0,
            pattern,
            &lookup,
            first_departure,
            &anchors,
            unix_day(date),
            2,
        )
        .unwrap();
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].trip_id, "valid-trip");
    }

    #[test]
    fn nonzero_gtfs_seconds_are_preserved_after_combining_offsets() {
        let date = Date::new(2026, 10, 26).unwrap();
        let epoch = Date::new(1970, 1, 1).unwrap();
        let first_day = i32::try_from(date.duration_since(epoch).as_secs() / 86_400).unwrap();
        let pattern = Pattern {
            route_id: "test".into(),
            route_type: 3,
            timezone: "America/Los_Angeles".parse().unwrap(),
            stops: vec![("a".into(), 0, 0), ("b".into(), 20, 80)],
            stop_sequences: vec![2, 9],
        };
        let mut stop_lookup = HashMap::new();
        stop_lookup.insert("a".into(), LocationIdx(0));
        stop_lookup.insert("b".into(), LocationIdx(1));
        let calendar = Calendar {
            weekdays: [true; 7],
            range: Some((date, date)),
            ..Default::default()
        };
        // 08:00:50 at the first stop; 08:01:10 arrival and 08:02:10
        // departure at the second. UTC on this date is PDT + 7 hours.
        let schedules = make_schedules(
            "test-trip",
            0,
            &pattern,
            &stop_lookup,
            8 * 3600 + 50,
            &calendar,
            first_day,
            1,
        )
        .unwrap();
        assert_eq!(schedules.len(), 1);
        let trip = &schedules[0];
        assert!(trip.days.test(0));
        assert_eq!(trip.first_second, 15 * 3_600 + 50);
        assert_eq!(trip.events[0].departure, 0);
        assert_eq!(trip.events[1].arrival, 20);
        assert_eq!(trip.events[1].departure, 80);
    }

    #[test]
    fn spring_forward_uses_gtfs_noon_anchor() {
        let tz: Tz = "America/Los_Angeles".parse().unwrap();
        let before = utc_anchor(Date::new(2026, 3, 7).unwrap(), tz).unwrap();
        let after = utc_anchor(Date::new(2026, 3, 8).unwrap(), tz).unwrap();
        assert_eq!(after - before, 23 * 3600);
    }
    #[test]
    fn fall_back_uses_gtfs_noon_anchor() {
        let tz: Tz = "America/Los_Angeles".parse().unwrap();
        let before = utc_anchor(Date::new(2026, 10, 31).unwrap(), tz).unwrap();
        let after = utc_anchor(Date::new(2026, 11, 1).unwrap(), tz).unwrap();
        assert_eq!(after - before, 25 * 3600);
    }
    #[test]
    fn externally_assembled_routes_preserve_overtaking_and_stop_index() {
        use catenary::routing_common::timetable::{SourceIdx, ZeroCopyTimetable};
        let root = std::env::temp_dir().join(format!("gentian-assemble-{}", uuid::Uuid::new_v4()));
        let mut tt = TimetableOwned::empty(20_000, 2);
        tt.add_source("chateau", "feed", "attempt").unwrap();
        let stops = ["a", "b", "c"]
            .iter()
            .map(|id| Stop {
                id: (*id).into(),
                name: (*id).into(),
                lat: 33.6,
                lon: -117.8,
                parent: None,
                kind: 0,
            })
            .collect::<Vec<_>>();
        add_locations(&mut tt, 0, &stops).unwrap();
        tt.footpaths_out_offsets.extend([0, 0, 0]);
        tt.footpaths_in_offsets.extend([0, 0, 0]);
        let mut schedules = ScheduleRuns::new(&root, 1).unwrap();
        let mut days = TrafficDays::default();
        days.set(0, true).unwrap();
        let make = |trip: &str, first: u32, middle: i64, last: i64| Schedule {
            trip_id: trip.into(),
            source: 0,
            route_id: "R".into(),
            route_type: 3,
            service_id: "fixture".into(),
            timezone_name: "UTC".into(),
            gtfs_first_departure_seconds: first,
            locations: vec![LocationIdx(0), LocationIdx(1), LocationIdx(0)],
            stop_sequences: vec![10, 18, 31],
            events: vec![
                Event {
                    stop: LocationIdx(0),
                    arrival: 0,
                    departure: 0,
                },
                Event {
                    stop: LocationIdx(1),
                    arrival: middle,
                    departure: middle,
                },
                Event {
                    stop: LocationIdx(0),
                    arrival: last,
                    departure: last,
                },
            ],
            first_second: first,
            days,
        };
        // b departs later but reaches the intermediate stop earlier: putting
        // both journeys into the same non-overtaking RAPTOR route is unsound.
        for schedule in [
            make("b", 130, 20, 450),
            make("a", 100, 200, 400),
            make("c", 800, 200, 400),
        ] {
            schedules.push(schedule).unwrap();
        }
        assemble_routes(&mut tt, schedules, None).unwrap();
        assert_eq!(tt.trip_public_route_ids.len(), 3);
        assert!(tt.route_transport_ranges.len() >= 2);
        assert_eq!(tt.timing_profile_offsets.len() - 1, 2);
        assert_eq!(tt.transport_timing_profile.len(), 3);
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        for trip in ["a", "b", "c"] {
            assert!(view.trip_by_source_id(SourceIdx(0), trip).is_some());
        }
        // A circular route visits stop a twice, but must appear only once in
        // stop a's route index, which is sorted by internal route index.
        let indexed = view.routes_at(LocationIdx(0));
        assert_eq!(indexed.len(), view.route_transport_ranges().len());
        assert!(indexed.windows(2).all(|pair| pair[0].0 < pair[1].0));
        std::fs::remove_dir(root).unwrap();
    }

    #[test]
    fn merge_disjoint_days_preserves_original_trip_ids_and_realtime_matching() {
        use catenary::routing_common::{
            metadata_index::MetadataIndex,
            realtime_identity::RealtimeGtfsResolver,
            realtime_source::RoutingTripUpdate,
            timetable::{SourceIdx, ZeroCopyTimetable},
        };
        use chrono::NaiveDate;
        let root = std::env::temp_dir().join(format!("gentian-merge-{}", uuid::Uuid::new_v4()));
        let first = Date::new(2026, 11, 1).unwrap();
        let mut tt = TimetableOwned::empty(unix_day(first), 3);
        tt.add_source("chateau", "feed", "attempt").unwrap();
        let stops = ["a", "b"].map(|id| Stop {
            id: id.into(), name: id.into(), lat: 33.6, lon: -117.8, parent: None, kind: 0,
        });
        let lookup = add_locations(&mut tt, 0, &stops).unwrap();
        tt.footpaths_out_offsets.extend([0, 0]);
        tt.footpaths_in_offsets.extend([0, 0]);
        let mut runs = ScheduleRuns::new(&root, 1).unwrap();
        for (trip, service, day) in [("a", "s1", 0), ("b", "s2", 1), ("c", "s3", 0)] {
            let mut days = TrafficDays::default();
            days.set(day, true).unwrap();
            runs.push(Schedule {
                trip_id: trip.into(), source: 0, route_id: "R".into(), route_type: 3,
                service_id: service.into(), timezone_name: "UTC".into(),
                gtfs_first_departure_seconds: 3600, first_second: 3600, days,
                locations: vec![lookup["a"], lookup["b"]],
                stop_sequences: vec![10, 30],
                events: vec![Event { stop: lookup["a"], arrival: 0, departure: 0 },
                             Event { stop: lookup["b"], arrival: 600, departure: 600 }],
            }).unwrap();
        }
        let identities = assemble_routes(&mut tt, runs, None).unwrap();
        assert_eq!(tt.transport_route.len(), 2);
        assert_eq!(tt.trip_ids.len(), 3);
        assert_eq!(tt.trip_calendar_overrides.len(), 2);
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let catalog = identities.finish(&view).unwrap();
        catalog.validate(&view).unwrap();
        let index = MetadataIndex::build(&view).unwrap();
        let trip_a = view.trip_by_source_id(SourceIdx(0), "a").unwrap();
        let trip_b = view.trip_by_source_id(SourceIdx(0), "b").unwrap();
        let trip_c = view.trip_by_source_id(SourceIdx(0), "c").unwrap();
        let transport_of = |trip: TripIdx| view.trip_transport_ranges()[view.trip_transport_offsets()[trip.idx()] as usize].transport;
        let merged = transport_of(trip_a);
        assert_eq!(merged, transport_of(trip_b));
        assert_ne!(merged, transport_of(trip_c)); // overlapping day stays independent
        assert_eq!(index.trip_for_transport_on_day(&view, merged.0, 0), Some(trip_a.idx()));
        assert_eq!(index.trip_for_transport_on_day(&view, merged.0, 1), Some(trip_b.idx()));
        assert_eq!(index.trip_for_transport_on_day(&view, merged.0, 2), None);
        let update = |id: &str, day: u32| RoutingTripUpdate {
            update_id: id.into(), trip_id: Some(id.into()), route_id: Some("R".into()),
            service_date: NaiveDate::from_ymd_opt(2026, 11, day),
            start_time: Some("01:00:00".into()), schedule_relationship: None,
            delay_seconds: Some(0), stops: vec![],
        };
        let updates = [update("a", 1), update("a", 2), update("b", 2), update("b", 1)];
        let resolver = RealtimeGtfsResolver::new(&view, &catalog, SourceIdx(0), &updates).unwrap();
        for (valid, invalid, trip, service) in [(0, 1, trip_a, "s1"), (2, 3, trip_b, "s2")] {
            let instance = resolver.instance(SourceIdx(0), &updates[valid]).unwrap();
            assert_eq!(instance.transport, merged);
            assert_eq!(instance.trip, trip);
            assert_eq!(catalog.service_ids[catalog.service_id_index_for_trip(merged, trip).unwrap() as usize], service);
            assert!(resolver.instance(SourceIdx(0), &updates[invalid]).is_err());
        }
        std::fs::remove_dir(root).unwrap();
    }

    #[test]
    fn equal_patterns_share_storage_across_external_batches() {
        use catenary::routing_common::timetable::ZeroCopyTimetable;
        let root = std::env::temp_dir().join(format!("gentian-profiles-{}", uuid::Uuid::new_v4()));
        let mut tt = TimetableOwned::empty(20_000, 1);
        tt.add_source("chateau", "feed", "attempt").unwrap();
        let stops = ["a", "b"]
            .iter()
            .map(|id| Stop {
                id: (*id).into(),
                name: (*id).into(),
                lat: 33.6,
                lon: -117.8,
                parent: None,
                kind: 0,
            })
            .collect::<Vec<_>>();
        add_locations(&mut tt, 0, &stops).unwrap();
        tt.footpaths_out_offsets.extend([0, 0]);
        tt.footpaths_in_offsets.extend([0, 0]);
        let mut runs = ScheduleRuns::new(&root, 1).unwrap();
        let mut days = TrafficDays::default();
        days.set(0, true).unwrap();
        for i in 0..2_500u32 {
            runs.push(Schedule {
                trip_id: format!("trip-{i}"),
                source: 0,
                route_id: "R".into(),
                route_type: 3,
                service_id: "fixture".into(),
                timezone_name: "UTC".into(),
                gtfs_first_departure_seconds: i * 25,
                locations: vec![LocationIdx(0), LocationIdx(1)],
                stop_sequences: vec![2, 4],
                events: vec![
                    Event {
                        stop: LocationIdx(0),
                        arrival: 0,
                        departure: 0,
                    },
                    Event {
                        stop: LocationIdx(1),
                        arrival: 601,
                        departure: 601,
                    },
                ],
                first_second: i * 25,
                days,
            })
            .unwrap();
        }
        assemble_routes(&mut tt, runs, None).unwrap();
        assert_eq!(tt.transport_timing_profile.len(), 2_500);
        assert_eq!(tt.timing_profile_offsets.len(), 2);
        assert_eq!(tt.timing_profile_events.len(), 2);
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        assert_eq!(
            view.event_time(RouteIdx(0), TransportIdx(0), 1, true)
                .unwrap()
                .seconds(),
            601
        );
        assert!(view.transport_timing_profile().iter().all(|p| p.0 == 0));
        std::fs::remove_dir(root).unwrap();
    }

    #[test]
    fn calendar_anchors_are_reused_only_for_matching_service_and_timezone() {
        let date = Date::new(2026, 11, 1).unwrap();
        let calendars = HashMap::from([("service".to_owned(), single_date_calendar(date))]);
        let mut cache = CalendarCache::new();
        let patterns = HashMap::from([
            ("utc".to_owned(), sample_frequency_pattern("UTC", 0)),
            ("pacific".to_owned(), sample_frequency_pattern("America/Los_Angeles", 0)),
        ]);
        let lookup = HashMap::from([("a".to_owned(), LocationIdx(0)), ("b".to_owned(), LocationIdx(1))]);
        let mut prepare = |pattern| prepare_trip("t", pattern, "service", 3600, false, None,
            &patterns, &calendars, &mut cache, &lookup, unix_day(date), 3).unwrap().anchors;
        let first = prepare("utc");
        let second = prepare("utc");
        let other_timezone = prepare("pacific");
        assert!(Arc::ptr_eq(&first, &second));
        assert_ne!(first, other_timezone);
    }

    fn sample_frequency_pattern(timezone: &str, first_stop_dwell: i32) -> Pattern {
        Pattern {
            route_id: "R".into(),
            route_type: 3,
            timezone: timezone.parse().unwrap(),
            stop_sequences: vec![7, 12],
            stops: vec![
                ("a".into(), 0, first_stop_dwell),
                ("b".into(), 1800 + first_stop_dwell, 1800 + first_stop_dwell),
            ],
        }
    }

    fn sample_stop_lookup() -> HashMap<String, LocationIdx> {
        HashMap::from([("a".into(), LocationIdx(0)), ("b".into(), LocationIdx(1))])
    }

    #[test]
    fn feed_version_ownership_clips_service_before_utc_conversion_and_exceptions() {
        let change = Date::new(2026, 12, 13).unwrap();
        let previous = change.yesterday().unwrap();
        let later = change.tomorrow().unwrap();
        let mut old = Calendar {
            weekdays: [true; 7],
            range: Some((previous, later)),
            ownership: (None, Some(previous)),
            ..Default::default()
        };
        old.exceptions.insert(change, true);
        let mut new = Calendar {
            weekdays: [true; 7],
            range: Some((previous, later)),
            ownership: (Some(change), Some(later)),
            ..Default::default()
        };
        new.exceptions.insert(previous, true);
        new.exceptions.insert(later, false);
        assert!(active(&old, previous));
        assert!(!active(&old, change));
        assert!(!active(&new, previous));
        assert!(active(&new, change));
        assert!(!active(&new, later));
        let tz: Tz = "America/Los_Angeles".parse().unwrap();
        let anchors = service_utc_anchors(&old, tz, unix_day(previous), 3).unwrap();
        assert_eq!(anchors, vec![utc_anchor(previous, tz).unwrap()]);
        // A 25:00 departure still belongs to the old local service date.
        assert!(anchors[0] + 25 * 3600 > utc_anchor(change, tz).unwrap());
    }

    fn single_date_calendar(date: Date) -> Calendar {
        Calendar {
            weekdays: [true; 7],
            range: Some((date, date)),
            ..Default::default()
        }
    }

    fn unix_day(date: Date) -> i32 {
        (date
            .duration_since(Date::new(1970, 1, 1).unwrap())
            .as_secs()
            / 86_400) as i32
    }

    #[test]
    fn frequency_windows_decode_with_seconds_precision_and_exclusive_end() {
        use catenary::gtfs_schedule_protobuf::GtfsFrequencyProto;
        let windows = GtfsFrequenciesProto {
            frequencies: vec![
                GtfsFrequencyProto {
                    start_time: 8 * 3600 + 7,
                    end_time: 8 * 3600 + 1807,
                    headway_secs: 600,
                    exact_times: Some(1),
                },
                GtfsFrequencyProto {
                    start_time: 25 * 3600 + 17,
                    end_time: 25 * 3600 + 137,
                    headway_secs: 90,
                    exact_times: Some(0),
                },
            ],
        };
        let bytes = windows.encode_to_vec();
        let mut departures = Vec::new();
        expand_frequency_departures("GIHB_IN", &bytes, |time| {
            departures.push(time);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            departures,
            vec![
                8 * 3600 + 7,
                8 * 3600 + 607,
                8 * 3600 + 1207,
                25 * 3600 + 17,
                25 * 3600 + 107,
            ]
        );
    }

    #[test]
    fn frequency_windows_skip_invalid_time_ranges_and_keep_valid_departures() {
        use catenary::gtfs_schedule_protobuf::GtfsFrequencyProto;
        let windows = GtfsFrequenciesProto {
            frequencies: vec![
                GtfsFrequencyProto {
                    start_time: 8 * 3600,
                    end_time: 8 * 3600 + 180,
                    headway_secs: 60,
                    exact_times: Some(1),
                },
                GtfsFrequencyProto {
                    start_time: 9 * 3600,
                    end_time: 9 * 3600,
                    headway_secs: 60,
                    exact_times: Some(0),
                },
                GtfsFrequencyProto {
                    start_time: 10 * 3600 + 60,
                    end_time: 10 * 3600,
                    headway_secs: 60,
                    exact_times: Some(1),
                },
                GtfsFrequencyProto {
                    start_time: 25 * 3600,
                    end_time: 25 * 3600 + 60,
                    headway_secs: 30,
                    exact_times: Some(0),
                },
            ],
        };
        let mut departures = Vec::new();
        expand_frequency_departures("TL-1532", &windows.encode_to_vec(), |time| {
            departures.push(time);
            Ok(())
        })
        .unwrap();
        assert_eq!(
            departures,
            vec![
                8 * 3600,
                8 * 3600 + 60,
                8 * 3600 + 120,
                25 * 3600,
                25 * 3600 + 30,
            ]
        );
    }

    #[test]
    fn frequency_windows_with_no_valid_ranges_emit_no_departures() {
        use catenary::gtfs_schedule_protobuf::GtfsFrequencyProto;
        let windows = GtfsFrequenciesProto {
            frequencies: vec![GtfsFrequencyProto {
                start_time: 3600,
                end_time: 3600,
                headway_secs: 600,
                exact_times: None,
            }],
        };
        let mut departures = Vec::new();
        expand_frequency_departures("TL-1532", &windows.encode_to_vec(), |time| {
            departures.push(time);
            Ok(())
        })
        .unwrap();
        assert!(departures.is_empty());
    }

    #[test]
    fn frequency_window_rejects_zero_headway_and_missing_data() {
        use catenary::gtfs_schedule_protobuf::GtfsFrequencyProto;
        let invalid = GtfsFrequenciesProto {
            frequencies: vec![GtfsFrequencyProto {
                start_time: 0,
                end_time: 100,
                headway_secs: 0,
                exact_times: None,
            }],
        }
        .encode_to_vec();
        assert!(expand_frequency_departures("bad", &invalid, |_| Ok(())).is_err());
        assert!(expand_frequency_departures("bad", &[], |_| Ok(())).is_err());
    }

    #[test]
    fn frequency_first_departure_is_not_shifted_by_first_stop_dwell() {
        let date = Date::new(2026, 10, 26).unwrap();
        let first_day = unix_day(date);
        let departures = make_schedules(
            "GIHB_IN",
            0,
            &sample_frequency_pattern("America/Los_Angeles", 120),
            &sample_stop_lookup(),
            8 * 3600 + 7,
            &single_date_calendar(date),
            first_day,
            2,
        )
        .unwrap();
        assert_eq!(departures.len(), 1);
        assert_eq!(departures[0].first_second, 15 * 3600 + 7);
        assert_eq!(departures[0].events[0].departure, 0);
        assert_eq!(departures[0].events[1].arrival, 1800);
    }

    #[test]
    fn post_midnight_frequency_keeps_previous_service_day() {
        let saturday = Date::new(2026, 10, 31).unwrap();
        let first_day = unix_day(saturday);
        let schedules = make_schedules(
            "late",
            0,
            &sample_frequency_pattern("America/Los_Angeles", 0),
            &sample_stop_lookup(),
            25 * 3600 + 15,
            &single_date_calendar(saturday),
            first_day,
            3,
        )
        .unwrap();
        assert_eq!(schedules.len(), 1);
        // The Saturday GTFS service day operates on Sunday UTC.
        // GTFS uses the Saturday noon offset across the entire service day,
        // even though Los Angeles changes from PDT to PST overnight.
        assert_eq!(schedules[0].first_second, 8 * 3600 + 15);
        assert!(schedules[0].days.test(1));
        assert!(!schedules[0].days.test(0));
    }

    #[test]
    fn frequency_departure_in_tokyo_can_fall_on_previous_utc_day() {
        let date = Date::new(2026, 10, 26).unwrap();
        let first_day = unix_day(date) - 1;
        let schedules = make_schedules(
            "tokyo",
            0,
            &sample_frequency_pattern("Asia/Tokyo", 0),
            &sample_stop_lookup(),
            30 * 60 + 45,
            &single_date_calendar(date),
            first_day,
            3,
        )
        .unwrap();
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].first_second, 15 * 3600 + 30 * 60 + 45);
        assert!(schedules[0].days.test(0));
    }

    #[test]
    fn frequency_uses_noon_offset_on_both_dst_transition_days() {
        for (date, expected_utc_hour) in [
            (Date::new(2026, 3, 8).unwrap(), 8),
            (Date::new(2026, 11, 1).unwrap(), 9),
        ] {
            let schedules = make_schedules(
                "dst",
                0,
                &sample_frequency_pattern("America/Los_Angeles", 0),
                &sample_stop_lookup(),
                90 * 60,
                &single_date_calendar(date),
                unix_day(date),
                2,
            )
            .unwrap();
            assert_eq!(schedules.len(), 1);
            assert_eq!(
                schedules[0].first_second,
                expected_utc_hour * 3600 + 30 * 60
            );
            assert!(schedules[0].days.test(0));
        }
    }

    #[test]
    fn no_overtaking_when_middle_stop_is_faster() {
        let event = |t| Event {
            stop: LocationIdx(0),
            arrival: t,
            departure: t,
        };
        let a = Schedule {
            trip_id: "a".into(),
            source: 0,
            route_id: "r".into(),
            route_type: 3,
            service_id: "fixture".into(),
            timezone_name: "UTC".into(),
            gtfs_first_departure_seconds: 60,
            locations: vec![LocationIdx(0), LocationIdx(1)],
            stop_sequences: vec![1, 2],
            events: vec![event(0), event(20)],
            first_second: 60,
            days: TrafficDays::default(),
        };
        let mut b = a.clone();
        b.first_second = 65;
        b.events[1] = event(10);
        assert!(!non_overtaking(&a, &b));
    }
}
