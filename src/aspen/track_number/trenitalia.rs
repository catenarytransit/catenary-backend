//! Consumer of the Trenitalia service's full, dated /platforms snapshot.
use catenary::aspen_dataset::{
    AspenRawTripInfo, AspenisedStopTimeScheduleRelationship, AspenisedStopTimeUpdate,
    AspenisedTripScheduleRelationship, AspenisedTripUpdate,
};
use catenary::compact_formats::CompactItineraryPatternRow;
use catenary::formation_v1::AspenisedPlatformInfo;
use chrono::NaiveDate;
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

pub const SYNTHETIC_PREFIX: &str = "trenitalia-platform:";

#[derive(Clone, Debug, Deserialize)]
pub struct PlatformRecord {
    pub stop_id: String,
    pub sequence: u32,
    pub scheduled_platform: Option<String>,
    pub effective_platform: Option<String>,
}

pub type PlatformSnapshot = BTreeMap<NaiveDate, HashMap<String, Vec<PlatformRecord>>>;

fn decode(body: &str) -> Result<PlatformSnapshot, serde_json::Error> {
    let raw: BTreeMap<String, HashMap<String, Vec<PlatformRecord>>> = serde_json::from_str(body)?;
    // Accept only actual YYYYMMDD service dates, never today's date or a fallback.
    Ok(raw
        .into_iter()
        .filter_map(|(date, trips)| {
            if date.len() != 8 || !date.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            NaiveDate::parse_from_str(&date, "%Y%m%d")
                .ok()
                .map(|date| (date, trips))
        })
        .collect())
}

pub async fn fetch(url: &str) -> PlatformSnapshot {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    let client = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .build()
            .expect("build Trenitalia platform HTTP client")
    });
    let result = async {
        let body = client
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        Ok::<_, reqwest::Error>(decode(&body))
    }
    .await;
    match result {
        Ok(Ok(snapshot)) => snapshot,
        Ok(Err(error)) => {
            tracing::warn!(%error, "Invalid Trenitalia platform snapshot");
            PlatformSnapshot::new()
        }
        Err(error) => {
            // A configured endpoint can contain credentials; don't log its URL.
            tracing::warn!(
                timeout = error.is_timeout(),
                status = ?error.status(),
                "Trenitalia platform fetch failed"
            );
            PlatformSnapshot::new()
        }
    }
}

fn clean(value: &Option<String>) -> Option<&str> {
    value.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

fn platform_fields(record: &PlatformRecord) -> Option<(ecow::EcoString, AspenisedPlatformInfo)> {
    let scheduled = clean(&record.scheduled_platform);
    let effective = clean(&record.effective_platform);
    Some((
        effective.or(scheduled)?.into(),
        AspenisedPlatformInfo {
            aimed: scheduled.map(Into::into),
            expected: effective.map(Into::into),
            platform_sectors: None,
            is_changed: matches!((scheduled, effective), (Some(a), Some(b)) if a != b),
        },
    ))
}

pub fn matches_instance(update: &AspenisedTripUpdate, trip_id: &str, date: NaiveDate) -> bool {
    update.trip.trip_id.as_deref() == Some(trip_id)
        && update.trip.effective_start_date() == Some(date)
}

/// Only attach assignments that match both canonical static stop ID and GTFS sequence.
/// Never overwrite times, cancellation status or other GTFS-RT fields.
pub fn apply_platforms(
    update: &mut AspenisedTripUpdate,
    records: &[PlatformRecord],
    rows: &[CompactItineraryPatternRow],
) {
    if update.trip.modified_trip.is_some()
        || !matches!(
            update.trip.schedule_relationship,
            None | Some(AspenisedTripScheduleRelationship::Scheduled)
        )
    {
        return;
    }

    let mut appended = false;
    for record in records {
        let Ok(sequence) = u16::try_from(record.sequence) else {
            continue;
        };
        if !rows.iter().any(|row| {
            row.gtfs_stop_sequence == record.sequence && row.stop_id.as_str() == record.stop_id.as_str()
        }) {
            continue;
        }
        let Some((display, info)) = platform_fields(record) else {
            continue;
        };

        if let Some(stop) = update
            .stop_time_update
            .iter_mut()
            .find(|stop| stop.stop_sequence == Some(sequence))
        {
            if stop
                .stop_id
                .as_deref()
                .is_some_and(|id| id != record.stop_id.as_str())
                || stop.schedule_relationship == Some(AspenisedStopTimeScheduleRelationship::Skipped)
            {
                continue;
            }
            if stop.stop_id.is_none() {
                stop.stop_id = Some(Arc::from(record.stop_id.as_str()));
            }
            stop.platform_string = Some(display);
            stop.platform_info = Some(info);
        } else {
            // A timing feed may omit the stop altogether. Include its platform
            // without inventing arrival/departure times or a delay.
            appended = true;
            update.stop_time_update.push(AspenisedStopTimeUpdate {
                stop_sequence: Some(sequence),
                stop_id: Some(Arc::from(record.stop_id.as_str())),
                arrival: None,
                departure: None,
                departure_occupancy_status: None,
                schedule_relationship: None,
                stop_time_properties: None,
                platform_string: Some(display),
                old_rt_data: false,
                platform_info: Some(info),
            });
        }
    }
    if appended {
        update.stop_time_update.sort_by_key(|stop| stop.stop_sequence);
    }
}

pub fn platform_only_update(
    trip_id: &str,
    route_id: &str,
    date: NaiveDate,
    records: &[PlatformRecord],
    rows: &[CompactItineraryPatternRow],
    now_ms: u64,
) -> Option<AspenisedTripUpdate> {
    let mut update = AspenisedTripUpdate {
        trip: AspenRawTripInfo {
            trip_id: Some(trip_id.to_owned()),
            route_id: Some(route_id.to_owned()),
            direction_id: None,
            start_time: None,
            start_date: Some(date),
            schedule_relationship: Some(AspenisedTripScheduleRelationship::Scheduled),
            modified_trip: None,
        },
        vehicle: None,
        timestamp: None,
        delay: None,
        stop_time_update: vec![],
        trip_properties: None,
        trip_headsign: None,
        consist: None,
        found_schedule_trip_id: true,
        last_seen: now_ms,
    };
    apply_platforms(&mut update, records, rows);
    (!update.stop_time_update.is_empty()).then_some(update)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SNAPSHOT: &str = r#"{
        "20261228":{"night":[
            {"stop_id":"Roma","sequence":2,"scheduled_platform":"4","effective_platform":null},
            {"stop_id":"Roma","sequence":6,"scheduled_platform":"3","effective_platform":"8"}
        ]},
        "20261229":{"night":[
            {"stop_id":"Roma","sequence":2,"scheduled_platform":"4","effective_platform":"9"}
        ]},
        "20260230":{"night":[]}
    }"#;

    fn date(day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, day).unwrap()
    }

    fn rows() -> Vec<CompactItineraryPatternRow> {
        [2, 6]
            .into_iter()
            .map(|sequence| CompactItineraryPatternRow {
                stop_sequence: sequence as i32,
                gtfs_stop_sequence: sequence,
                stop_id: "Roma".into(),
                arrival_time_since_start: None,
                departure_time_since_start: None,
                interpolated_time_since_start: None,
                timepoint: None,
                stop_headsign_idx: None,
            })
            .collect()
    }

    #[test]
    fn service_days_and_repeated_stops_remain_distinct() {
        let snapshot = decode(SNAPSHOT).unwrap();
        assert_eq!(snapshot.len(), 2);
        let rows = rows();
        let update = |day| {
            platform_only_update("night", "rail", date(day), &snapshot[&date(day)]["night"], &rows, 0)
                .unwrap()
        };
        let yesterday = update(28);
        let today = update(29);
        assert_eq!(yesterday.trip.start_date, Some(date(28)));
        assert!(matches_instance(&yesterday, "night", date(28)));
        assert!(!matches_instance(&yesterday, "night", date(29)));
        assert!(!matches_instance(&today, "other", date(29)));
        let mut undated = today.clone();
        undated.trip.start_date = None;
        assert!(!matches_instance(&undated, "night", date(29)));
        let first = &yesterday.stop_time_update[0];
        assert_eq!(first.platform_string.as_deref(), Some("4"));
        assert!(!first.platform_info.as_ref().unwrap().is_changed);
        assert!(first.platform_info.as_ref().unwrap().expected.is_none());
        assert_eq!(yesterday.stop_time_update[1].platform_string.as_deref(), Some("8"));
        let stop = &today.stop_time_update[0];
        assert_eq!(stop.platform_string.as_deref(), Some("9"));
        assert_eq!(stop.platform_info.as_ref().unwrap().aimed.as_deref(), Some("4"));
        assert_eq!(stop.platform_info.as_ref().unwrap().expected.as_deref(), Some("9"));
        assert!(stop.platform_info.as_ref().unwrap().is_changed);
        assert!(stop.arrival.is_none() && stop.departure.is_none());
        assert!(today.delay.is_none());
    }

    #[test]
    fn ignores_wrong_stop_and_cancelled_trip_and_keeps_timing() {
        let snapshot = decode(SNAPSHOT).unwrap();
        let records = &snapshot[&date(29)]["night"];
        let rows = rows();
        let mut update = platform_only_update("night", "rail", date(29), records, &rows, 0).unwrap();
        update.stop_time_update[0].departure = Some(catenary::aspen_dataset::AspenStopTimeEvent {
            time: Some(123),
            delay: Some(42),
            uncertainty: None,
        });
        apply_platforms(&mut update, records, &rows);
        assert_eq!(update.stop_time_update[0].departure.as_ref().unwrap().time, Some(123));
        let mut wrong = records.to_vec();
        wrong[0].stop_id = "Milano".into();
        assert!(platform_only_update("night", "rail", date(29), &wrong, &rows, 0).is_none());
        update.trip.schedule_relationship = Some(AspenisedTripScheduleRelationship::Cancelled);
        update.stop_time_update[0].platform_string = None;
        apply_platforms(&mut update, records, &rows);
        assert!(update.stop_time_update[0].platform_string.is_none());
    }

    #[test]
    fn legacy_flat_snapshot_is_rejected() {
        assert!(decode(r#"{"night":[{"stop_id":"Roma","sequence":2,"platform":"9"}]}"#).is_err());
        assert!(decode("{}").unwrap().is_empty());
    }
}
