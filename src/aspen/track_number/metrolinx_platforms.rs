use ahash::AHashMap;
use serde::{Deserialize, Serialize};
use ahash::AHashSet;
use chrono::{Datelike, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use catenary::aspen_dataset::{
    AspenRawTripInfo, AspenisedStopTimeScheduleRelationship, AspenisedStopTimeUpdate,
    AspenisedTripScheduleRelationship, AspenisedTripUpdate,
};
use catenary::models::{Calendar, CalendarDate, CompressedTrip, ItineraryPatternRow};
use std::sync::Arc;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MetrolinxStopResponse {
    #[serde(rename = "trainDepartures")]
    pub train_departures: MetrolinxTrainDepartures,
    pub stationCode: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MetrolinxTrainDepartures {
    pub items: Vec<MetrolinxDepartureItem>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MetrolinxDepartureItem {
    #[serde(rename = "tripNumber")]
    pub trip_number: String,
    pub platform: String,
    pub service: String,
    #[serde(rename = "lineCode")]
    pub line_code: String,
    #[serde(rename = "allDepartureStops")]
    pub all_departure_stops: Option<MetrolinxAllDepartureStops>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MetrolinxAllDepartureStops {
    #[serde(rename = "departureDetailsList")]
    pub departure_details_list: Vec<MetrolinxDepartureDetail>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct MetrolinxDepartureDetail {
    #[serde(rename = "stopCode")]
    pub stop_code: String,
    // We might not need departureTime for now if we just match by trip ID
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct UpExpressStopResponse {
    pub departures: Vec<UpExpressDeparture>,
    pub metadata: Option<UpExpressMetadata>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct UpExpressMetadata {
    #[serde(rename = "timeStamp")]
    pub timestamp: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct UpExpressDeparture {
    pub platform: String,
    #[serde(rename = "tripNumber")]
    pub trip_number: String,
    #[serde(rename = "departAt")]
    pub depart_at: Option<String>,
}

/// A board observation is station-specific and has a local civil departure date.
/// Unlike GO's platform map, do not discard that date or collapse daily train numbers.
#[derive(Debug, Clone)]
pub struct UpExpressBoardDeparture {
    trip_number: String,
    stop_code: String,
    platform: String,
    departure: NaiveDateTime,
}

fn board_timestamp(timestamp: &str) -> Option<NaiveDateTime> {
    chrono::DateTime::parse_from_rfc3339(timestamp)
        .ok()
        .map(|dt| dt.with_timezone(&chrono_tz::America::Toronto).naive_local())
        .or_else(|| NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H:%M:%S%.f").ok())
}

fn board_departure_time(observed: NaiveDateTime, depart_at: &str) -> Option<NaiveDateTime> {
    let time = NaiveTime::parse_from_str(depart_at, "%H:%M")
        .or_else(|_| NaiveTime::parse_from_str(depart_at, "%H:%M:%S"))
        .ok()?;
    let mut departure = observed.date().and_time(time);
    // The board may contain a departure just after midnight when polled before midnight.
    // A recently passed departure is still on today's board, not tomorrow's train.
    if departure.signed_duration_since(observed) < chrono::Duration::hours(-12) {
        departure = departure.checked_add_signed(chrono::Duration::days(1))?;
    }
    let age = departure.signed_duration_since(observed);
    (age >= chrono::Duration::minutes(-15) && age <= chrono::Duration::hours(12))
        .then_some(departure)
}

fn parse_up_board(stop_code: &str, response: UpExpressStopResponse) -> Vec<UpExpressBoardDeparture> {
    let Some(observed) = response.metadata
        .and_then(|metadata| metadata.timestamp)
        .as_deref()
        .and_then(board_timestamp)
    else {
        return Vec::new();
    };
    response.departures.into_iter().filter_map(|item| {
        let platform = item.platform.trim();
        let number = item.trip_number.trim();
        if platform.is_empty() || platform == "-" || number.is_empty()
            || !number.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        Some(UpExpressBoardDeparture {
            trip_number: number.to_owned(),
            stop_code: stop_code.to_owned(),
            platform: platform.to_owned(),
            departure: board_departure_time(observed, item.depart_at.as_deref()?)?,
        })
    }).collect()
}

pub const ALL_METROLINX_STATIONS: &[&str] = &[
    "WR", "WH", "WE", "UN", "UI", "ST", "SR", "SCTH", "SC", "RU", "RO", "RI", "PO", "PIN", "PA",
    "OS", "OR", "OL", "OA", "NI", "NE", "MR", "MP", "MO", "ML", "MK", "MJ", "MI", "ME", "MD", "MA",
    "LS", "LO", "LI", "LA", "KP", "KI", "KE", "KC", "HA", "GU", "GO", "GL", "GE", "EX", "ET", "ER",
    "EG", "EA", "DW", "DI", "DA", "CO", "CL", "CF", "CE", "BU", "BR", "BO", "BM", "BL", "BE", "BD",
    "BA", "AU", "AP", "AL", "AJ", "AG", "AD", "AC",
];

pub const ALL_UPEXPRESS_STATIONS: &[&str] = &["WE", "UN", "PA", "MD", "BL"];

/// Fetches platform assignments for a list of stop codes.
/// Returns a HashMap where Key = (TripNumber, StopCode) and Value = Platform.
pub async fn fetch_metrolinx_platforms(
    stops_to_fetch: Vec<String>,
) -> AHashMap<(String, String), String> {
    use futures::{StreamExt, stream};

    let client = reqwest::Client::new();

    let bodies = stream::iter(stops_to_fetch.into_iter())
        .map(|stop_code| {
            let client = client.clone();
            async move {
                let url = format!(
                    "https://api.metrolinx.com/external/go/departures/stops/{}/departures?page=1&transitTypeName=All&pageLimit=100",
                    stop_code
                );
                let resp = client.get(&url).send().await;
                (stop_code, resp)
            }
        })
        .buffer_unordered(20); // Limit concurrency to avoid overloading the server or local limits

    let mut platforms_map = AHashMap::new();

    let results: Vec<(String, Option<MetrolinxStopResponse>)> = bodies
        .map(|(stop_code, resp)| async move {
            match resp {
                Ok(resp) => {
                    if resp.status().is_success() {
                        match resp.json::<MetrolinxStopResponse>().await {
                            Ok(data) => (stop_code.to_string(), Some(data)),
                            Err(e) => {
                                eprintln!("Error parsing Metrolinx data for {}: {}", stop_code, e);
                                (stop_code.to_string(), None)
                            }
                        }
                    } else {
                        eprintln!(
                            "Error fetching Metrolinx data for {}: Status {}",
                            stop_code,
                            resp.status()
                        );
                        (stop_code.to_string(), None)
                    }
                }
                Err(e) => {
                    eprintln!("Error connecting to Metrolinx API for {}: {}", stop_code, e);
                    (stop_code.to_string(), None)
                }
            }
        })
        .buffer_unordered(20)
        .collect()
        .await;

    for (_, data_opt) in results {
        if let Some(data) = data_opt {
            for item in data.train_departures.items {
                if item.platform == "-" || item.platform.trim().is_empty() {
                    continue;
                }
                platforms_map.insert(
                    (item.trip_number.clone(), data.stationCode.clone()),
                    item.platform.clone(),
                );
            }
        }
    }

    platforms_map
}

/// Fetch the dated UP Express departure boards once per chateau rebuild.
pub async fn fetch_upexpress_departures(stops_to_fetch: Vec<String>) -> Vec<UpExpressBoardDeparture> {
    use futures::{StreamExt, stream};

    let client = reqwest::Client::new();
    let responses = stream::iter(stops_to_fetch)
        .map(|stop_code| {
            let client = client.clone();
            async move {
                let url = format!(
                    "https://api.metrolinx.com/external/upe/tdp/up/departures/{}",
                    stop_code
                );
                let response = async {
                    client.get(&url)
                        .timeout(std::time::Duration::from_secs(10))
                        .send().await?
                        .error_for_status()?
                        .json::<UpExpressStopResponse>().await
                }.await;
                match response {
                    Ok(data) => parse_up_board(&stop_code, data),
                    Err(error) => {
                        tracing::warn!(%stop_code, %error, "Failed to fetch UP Express departure board");
                        Vec::new()
                    }
                }
            }
        })
        .buffer_unordered(20)
        .collect::<Vec<_>>()
        .await;
    responses.into_iter().flatten().collect()
}

const UP_CHATEAU: &str = "upexpress";
pub const UP_SYNTHETIC_PREFIX: &str = "upexpress-board:";

// Exact dated IDs keep the query bounded even when a train number is repeated daily.
// Consider two previous service days (GTFS offsets up to 71:59:59) and the following
// day in case an advertised departure just before midnight is ahead of schedule.
fn candidate_trip_ids(board: &UpExpressBoardDeparture) -> impl Iterator<Item = String> + '_ {
    (-2..=1).filter_map(move |offset| {
        let date = board.departure.date().checked_add_signed(chrono::Duration::days(offset))?;
        Some(format!("{}-{}", date.format("%Y%m%d"), board.trip_number))
    })
}

fn dated_trip_id(trip_id: &str) -> Option<(NaiveDate, &str)> {
    let (date, number) = trip_id.split_once('-')?;
    if date.len() != 8 || number.is_empty() {
        return None;
    }
    Some((NaiveDate::parse_from_str(date, "%Y%m%d").ok()?, number))
}

fn service_active(
    trip: &CompressedTrip,
    date: NaiveDate,
    calendars: &[Calendar],
    exceptions: &[CalendarDate],
) -> bool {
    // Never mix the calendar from another feed/import attempt with the trip.
    let mut added = false;
    for exception in exceptions.iter().filter(|c| {
        c.onestop_feed_id == trip.onestop_feed_id && c.attempt_id == trip.attempt_id
            && c.service_id == trip.service_id.as_str() && c.gtfs_date == date
    }) {
        match exception.exception_type {
            1 => added = true,
            2 => return false,
            _ => {}
        }
    }
    if added {
        return true;
    }
    calendars.iter().any(|c| {
        c.onestop_feed_id == trip.onestop_feed_id && c.attempt_id == trip.attempt_id
            && c.service_id == trip.service_id.as_str()
            && c.gtfs_start_date <= date && date <= c.gtfs_end_date
            && match date.weekday() {
                chrono::Weekday::Mon => c.monday,
                chrono::Weekday::Tue => c.tuesday,
                chrono::Weekday::Wed => c.wednesday,
                chrono::Weekday::Thu => c.thursday,
                chrono::Weekday::Fri => c.friday,
                chrono::Weekday::Sat => c.saturday,
                chrono::Weekday::Sun => c.sunday,
            }
    })
}

fn scheduled_departure(
    date: NaiveDate,
    start_time: u32,
    offset: i32,
) -> Option<NaiveDateTime> {
    // GTFS defines time relative to local noon minus twelve hours. Use the
    // same service-day anchor as Aspen, including on daylight-saving transitions.
    let noon = chrono_tz::America::Toronto
        .from_local_datetime(&date.and_hms_opt(12, 0, 0)?)
        .single()?;
    let seconds = i64::from(start_time) + i64::from(offset);
    noon.checked_add_signed(chrono::Duration::seconds(seconds - 12 * 3600))
        .map(|dt| dt.naive_local())
}

fn format_start_time(seconds: u32) -> String {
    format!("{:02}:{:02}:{:02}", seconds / 3600, seconds / 60 % 60, seconds % 60)
}

/// Resolve a board row to a unique active trip and its exact scheduled station.
/// The board clock is only an identity check, never a fabricated RT prediction.
fn resolve_board<'a>(
    board: &UpExpressBoardDeparture,
    trips: &'a [CompressedTrip],
    rows: &'a [ItineraryPatternRow],
    calendars: &[Calendar],
    exceptions: &[CalendarDate],
) -> Option<(&'a CompressedTrip, NaiveDate, &'a ItineraryPatternRow)> {
    let mut best = None;
    let mut best_difference = i64::MAX;
    let mut ambiguous = false;
    for trip in trips {
        let Some((date, number)) = dated_trip_id(&trip.trip_id) else { continue; };
        if number != board.trip_number.as_str() || trip.has_frequencies
            || !service_active(trip, date, calendars, exceptions)
        {
            continue;
        }
        for row in rows.iter().filter(|r| {
            r.onestop_feed_id == trip.onestop_feed_id && r.attempt_id == trip.attempt_id
                && r.itinerary_pattern_id == trip.itinerary_pattern_id
                && r.stop_id.as_str() == board.stop_code.as_str()
        }) {
            let Some(offset) = row.departure_time_since_start else { continue; };
            let Some(scheduled) = scheduled_departure(date, trip.start_time, offset) else { continue; };
            // Allow board times rounded to minutes or changed by delays; never
            // match a different day's train merely because the number is the same.
            let difference = scheduled.signed_duration_since(board.departure).num_seconds().abs();
            if difference > 90 * 60 {
                continue;
            }
            if difference < best_difference {
                best_difference = difference;
                best = Some((trip, date, row));
                ambiguous = false;
            } else if difference == best_difference {
                ambiguous = true;
            }
        }
    }
    if ambiguous { None } else { best }
}

fn platform_stop(row: &ItineraryPatternRow, platform: &str) -> AspenisedStopTimeUpdate {
    AspenisedStopTimeUpdate {
        stop_sequence: u16::try_from(row.gtfs_stop_sequence).ok(),
        stop_id: Some(Arc::from(row.stop_id.as_str())),
        arrival: None,
        departure: None,
        departure_occupancy_status: None,
        schedule_relationship: None,
        stop_time_properties: None,
        platform_string: Some(platform.into()),
        old_rt_data: false,
        platform_info: None,
    }
}

fn synthetic_update(trip: &CompressedTrip, date: NaiveDate, timestamp: u64) -> AspenisedTripUpdate {
    AspenisedTripUpdate {
        trip: AspenRawTripInfo {
            trip_id: Some(trip.trip_id.clone()),
            route_id: Some(trip.route_id.clone()),
            direction_id: trip.direction_id.map(u32::from),
            start_time: Some(format_start_time(trip.start_time)),
            start_date: Some(date),
            schedule_relationship: Some(AspenisedTripScheduleRelationship::Scheduled),
            modified_trip: None,
        },
        vehicle: None,
        timestamp: Some(timestamp),
        delay: None,
        stop_time_update: Vec::new(),
        trip_properties: None,
        trip_headsign: None,
        consist: None,
        found_schedule_trip_id: true,
        last_seen: timestamp.saturating_mul(1000),
    }
}

fn merge_platform_stop(stops: &mut Vec<AspenisedStopTimeUpdate>, new: &AspenisedStopTimeUpdate) {
    if let Some(existing) = stops.iter_mut().find(|old| {
        match old.stop_id.as_deref() {
            Some(id) => new.stop_id.as_deref() == Some(id)
                && (old.stop_sequence.is_none() || new.stop_sequence.is_none()
                    || old.stop_sequence == new.stop_sequence),
            None => new.stop_sequence.is_some() && old.stop_sequence == new.stop_sequence,
        }
    }) {
        if existing.schedule_relationship != Some(AspenisedStopTimeScheduleRelationship::Skipped) {
            existing.platform_string = new.platform_string.clone();
        }
        return;
    }
    // Preserve the order of existing realtime calls; insert by GTFS sequence.
    let position = stops.iter().position(|old| {
        old.stop_sequence.zip(new.stop_sequence).is_some_and(|(a, b)| a > b)
    }).unwrap_or(stops.len());
    stops.insert(position, new.clone());
}

/// Return true when the real update covers this trip instance, including
/// cancellations/replacements. Only scheduled trips may receive new platform calls.
pub fn merge_upexpress_update(existing: &mut AspenisedTripUpdate, board: &AspenisedTripUpdate) -> bool {
    let date = existing.trip_properties.as_ref().and_then(|p| p.start_date)
        .or(existing.trip.effective_start_date());
    if date.is_some() && date != board.trip.start_date {
        return false;
    }
    if existing.trip.modified_trip.is_some()
        || !matches!(existing.trip.schedule_relationship.as_ref(),
            None | Some(AspenisedTripScheduleRelationship::Scheduled))
    {
        return true;
    }
    // The date-qualified trip ID is exact, so undated scheduled RT updates
    // can safely be made date-qualified too.
    if existing.trip.start_date.is_none() {
        existing.trip.start_date = board.trip.start_date;
    }
    if existing.trip.start_time.is_none() {
        existing.trip.start_time = board.trip.start_time.clone();
    }
    for stop in &board.stop_time_update {
        merge_platform_stop(&mut existing.stop_time_update, stop);
    }
    existing.found_schedule_trip_id = true;
    true
}

/// Resolve all board rows in batches. Reuse the shared itinerary reader so
/// both legacy and Maple v2 schedule storage work. Do not rely on the RT trip
/// cache, since it is specifically missing these trips.
pub async fn resolve_upexpress_departures(
    conn: &mut diesel_async::AsyncPgConnection,
    boards: &[UpExpressBoardDeparture],
) -> diesel::QueryResult<Vec<(CompressedTrip, AspenisedTripUpdate)>> {
    use catenary::schema::gtfs::{calendar, calendar_dates, trips_compressed};
    use diesel::prelude::*;
    use diesel_async::RunQueryDsl;

    let trip_ids: AHashSet<String> = boards.iter().flat_map(candidate_trip_ids).collect();
    if trip_ids.is_empty() {
        return Ok(Vec::new());
    }
    let trip_ids: Vec<String> = trip_ids.into_iter().collect();
    let trips = trips_compressed::table
        .filter(trips_compressed::chateau.eq(UP_CHATEAU))
        .filter(trips_compressed::trip_id.eq_any(&trip_ids))
        .select(CompressedTrip::as_select())
        .load::<CompressedTrip>(conn).await?;
    if trips.is_empty() {
        return Ok(Vec::new());
    }
    let service_ids: AHashSet<String> = trips.iter().map(|t| t.service_id.to_string()).collect();
    let service_ids: Vec<String> = service_ids.into_iter().collect();
    let patterns: AHashSet<String> = trips.iter().map(|t| t.itinerary_pattern_id.clone()).collect();
    let patterns: Vec<String> = patterns.into_iter().collect();
    let calendars = calendar::table
        .filter(calendar::chateau.eq(UP_CHATEAU))
        .filter(calendar::service_id.eq_any(&service_ids))
        .select(Calendar::as_select())
        .load::<Calendar>(conn).await?;
    let dates: AHashSet<NaiveDate> = trips.iter().filter_map(|t| dated_trip_id(&t.trip_id).map(|v| v.0)).collect();
    let dates: Vec<NaiveDate> = dates.into_iter().collect();
    let exceptions = calendar_dates::table
        .filter(calendar_dates::chateau.eq(UP_CHATEAU))
        .filter(calendar_dates::service_id.eq_any(&service_ids))
        .filter(calendar_dates::gtfs_date.eq_any(&dates))
        .select(CalendarDate::as_select())
        .load::<CalendarDate>(conn).await?;
    let rows = catenary::maple_v2_reader::load_trip_rows(conn, UP_CHATEAU, &patterns).await?;

    let timestamp = catenary::duration_since_unix_epoch().as_secs();
    let mut updates: AHashMap<String, (CompressedTrip, AspenisedTripUpdate)> = AHashMap::new();
    for board in boards {
        if let Some((trip, date, row)) = resolve_board(board, &trips, &rows, &calendars, &exceptions) {
            let (_, update) = updates.entry(trip.trip_id.clone())
                .or_insert_with(|| (trip.clone(), synthetic_update(trip, date, timestamp)));
            merge_platform_stop(&mut update.stop_time_update, &platform_stop(row, &board.platform));
        } else {
            tracing::debug!(trip_number = %board.trip_number, stop = %board.stop_code,
                departure = %board.departure, "No unique active UP Express schedule match");
        }
    }
    Ok(updates.into_values().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_metrolinx_json() {
        let json_data = r##"
{
  "stationCode": "UN",
  "trainDepartures": {
    "items": [
      {
        "lineCode": "KI",
        "tripNumber": "3539",
        "service": "Kitchener",
        "transitType": 1,
        "transitTypeName": "T",
        "scheduledTime": "23:34",
        "scheduledDateTime": "2026-01-23T23:34:00",
        "platform": "4",
        "scheduledPlatform": null,
        "stopsDisplay": "Bloor-Mount Dennis-Weston",
        "info": "Wait / Attendez",
        "lineColour": "#00853e",
        "allDepartureStops": {
          "stayInTrain": false,
          "tripNumbers": [
            "3539"
          ],
          "departureDetailsList": [
            {
              "stopName": "Union Station",
              "departureTime": "23:34",
              "stopCode": "UN",
              "isMajorStop": true
            }
          ]
        },
        "zone": null,
        "gate": null
      },
       {
        "lineCode": "LW",
        "tripNumber": "1439",
        "service": "Lakeshore West",
        "transitType": 1,
        "transitTypeName": "T",
        "scheduledTime": "23:47",
        "scheduledDateTime": "2026-01-23T23:47:00",
        "platform": "-",
        "scheduledPlatform": null,
        "stopsDisplay": "Exhibition-Mimico",
        "info": "Wait / Attendez",
        "lineColour": "#98002e",
        "allDepartureStops": null,
        "zone": null,
        "gate": null
      }
    ]
  }
}
"##;

        let response: MetrolinxStopResponse =
            serde_json::from_str(json_data).expect("Should parse");
        assert_eq!(response.stationCode, "UN");
        assert_eq!(response.train_departures.items.len(), 2);

        let item1 = &response.train_departures.items[0];
        assert_eq!(item1.trip_number, "3539");
        assert_eq!(item1.platform, "4");

        let item2 = &response.train_departures.items[1];
        assert_eq!(item2.trip_number, "1439");
        assert_eq!(item2.platform, "-");
    }
}
