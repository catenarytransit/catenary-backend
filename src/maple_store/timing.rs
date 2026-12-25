//! Retain Maple Syrup v2's existing packed trip timing and shared stop
//! structures. Only expand the requested patterns at the API DTO boundary.
use super::{
    Manifest, STRUCTURES, TIMINGS,
    records::{decode, encode},
    sources,
};
use crate::models::{ItineraryPatternRow, MapleV2Stop, MapleV2TripMajor};
use diesel::QueryResult;
use diesel_async::AsyncPgConnection;
use serde::{Deserialize, Serialize};
use std::{io, path::Path};
#[derive(Deserialize, Serialize)]
pub(super) struct TimingPayload {
    pub(super) structure_id: String,
    pub(super) timing_index: i32,
    byte_width: i32,
    payload: Vec<u8>,
    exception_indices: Vec<Option<i32>>,
    exception_arrivals: Vec<Option<i32>>,
    exception_departures: Vec<Option<i32>>,
    exception_interpolated: Vec<Option<i32>>,
}
impl From<MapleV2TripMajor> for TimingPayload {
    fn from(t: MapleV2TripMajor) -> Self {
        Self {
            structure_id: t.structure_id,
            timing_index: t.timing_index,
            byte_width: t.byte_width,
            payload: t.payload,
            exception_indices: t.exception_indices,
            exception_arrivals: t.exception_arrivals,
            exception_departures: t.exception_departures,
            exception_interpolated: t.exception_interpolated,
        }
    }
}
impl TimingPayload {
    fn to_row(self, key: &str, m: &Manifest) -> MapleV2TripMajor {
        MapleV2TripMajor {
            onestop_feed_id: m.feed.clone(),
            attempt_id: m.attempt.clone(),
            structure_id: self.structure_id,
            itinerary_pattern_id: key.to_owned(),
            timing_index: self.timing_index,
            byte_width: self.byte_width,
            payload: self.payload,
            exception_indices: self.exception_indices,
            exception_arrivals: self.exception_arrivals,
            exception_departures: self.exception_departures,
            exception_interpolated: self.exception_interpolated,
        }
    }
}
#[derive(Deserialize, Serialize)]
pub(super) struct StopPayload {
    stop_index: i32,
    stop_id: String,
    gtfs_stop_sequence: i64,
    metadata: String,
}
impl From<MapleV2Stop> for StopPayload {
    fn from(s: MapleV2Stop) -> Self {
        Self {
            stop_index: s.stop_index,
            stop_id: s.stop_id,
            gtfs_stop_sequence: s.gtfs_stop_sequence,
            metadata: s.metadata.to_string(),
        }
    }
}
impl StopPayload {
    pub(super) fn to_row(self, key: &str, m: &Manifest) -> io::Result<MapleV2Stop> {
        Ok(MapleV2Stop {
            onestop_feed_id: m.feed.clone(),
            attempt_id: m.attempt.clone(),
            structure_id: key.to_owned(),
            stop_index: self.stop_index,
            stop_id: self.stop_id,
            gtfs_stop_sequence: self.gtfs_stop_sequence,
            metadata: serde_json::from_str(&self.metadata).map_err(io::Error::other)?,
        })
    }
}
fn read_source(
    m: &Manifest,
    dir: &Path,
    patterns: &[String],
) -> io::Result<Vec<ItineraryPatternRow>> {
    let timings = super::open_table(m, dir, TIMINGS)?;
    let structures = super::open_table(m, dir, STRUCTURES)?;
    if timings.len() as u64 != m.timings || structures.len() as u64 != m.structures {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Maple timing or structure count mismatch",
        ));
    }
    // Decode each requested structure only once, even when several itineraries
    // share it; never cache expanded rows beyond this request.
    let mut cached = std::collections::HashMap::<String, Vec<MapleV2Stop>>::new();
    let mut out = Vec::new();
    for pattern in patterns.iter().collect::<std::collections::BTreeSet<_>>() {
        let Some(bytes) = timings.get(pattern)? else {
            continue;
        };
        let t: TimingPayload = decode(bytes)?;
        if let std::collections::hash_map::Entry::Vacant(entry) =
            cached.entry(t.structure_id.clone())
        {
            let bytes = structures.get(&t.structure_id)?.ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "missing Maple v2 structure")
            })?;
            let stops: Vec<StopPayload> = decode(bytes)?;
            let stops = stops
                .into_iter()
                .map(|s| s.to_row(&t.structure_id, m))
                .collect::<io::Result<Vec<_>>>()?;
            entry.insert(stops);
        }
        let key = t.structure_id.clone();
        let trip = t.to_row(pattern, m);
        out.extend(
            crate::maple_v2_reader::decode_mapped_trip(&trip, &cached[&key], &m.chateau)
                .map_err(io::Error::other)?,
        );
    }
    Ok(out)
}
pub(crate) async fn load_v2_rows(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    patterns: &[String],
    feed: Option<&str>,
    attempt: Option<&str>,
) -> QueryResult<(Vec<ItineraryPatternRow>, Vec<String>, Vec<String>)> {
    let mut rows = Vec::new();
    let mut feeds = Vec::new();
    let mut attempts = Vec::new();
    for (m, dir) in sources(conn, chateau).await? {
        if feed.is_some_and(|f| f != m.feed) || attempt.is_some_and(|a| a != m.attempt) {
            continue;
        }
        match read_source(&m, &dir, patterns) {
            Ok(result) => {
                rows.extend(result);
                feeds.push(m.feed);
                attempts.push(m.attempt);
            }
            Err(e) => {
                tracing::warn!(feed=%m.feed, attempt=%m.attempt, error=%e, "Maple v2 timings unavailable; retaining PostgreSQL fallback")
            }
        }
    }
    Ok((rows, feeds, attempts))
}

pub(super) fn encode_stops(stops: &[StopPayload]) -> io::Result<Vec<u8>> {
    encode(&stops)
}

/// Exact-generation compiler reader. One pattern is materialized at a time;
/// a shared structure can be reused without holding a feed's full timings.
pub struct TimingSnapshot {
    manifest: Manifest,
    timings: std::sync::Arc<super::table::Table>,
    structures: std::sync::Arc<super::table::Table>,
    legacy: Option<std::sync::Arc<super::table::Table>>,
}
impl TimingSnapshot {
    pub fn open(feed: &str, attempt: &str, chateau: &str, source_id: i32) -> Option<Self> {
        let root = super::root()?;
        let dir = super::attempt_dir(&root, feed, attempt);
        let m = super::read_manifest(&dir).ok()?;
        if m.version != super::FORMAT
            || m.feed != feed
            || m.attempt != attempt
            || m.chateau != chateau
            || m.source_id != source_id
        {
            return None;
        }
        let timings = super::open_table(&m, &dir, TIMINGS).ok()?;
        let structures = super::open_table(&m, &dir, STRUCTURES).ok()?;
        if timings.len() as u64 != m.timings || structures.len() as u64 != m.structures {
            return None;
        }
        let legacy = if m.objects.contains_key(super::stops::LEGACY) {
            Some(super::open_table(&m, &dir, super::stops::LEGACY).ok()?)
        } else {
            None
        };
        Some(Self {
            manifest: m,
            timings,
            structures,
            legacy,
        })
    }
    /// None requests a SQL fallback for this pattern (old export or incomplete
    /// legacy chateau scope). Errors after decoding begins abort the compiler.
    pub fn pattern(
        &self,
        key: &str,
        expected_rows: i32,
    ) -> io::Result<Option<Vec<ItineraryPatternRow>>> {
        if let Some(bytes) = self.timings.get(key)? {
            let t: TimingPayload = decode(bytes)?;
            let data = self
                .structures
                .get(&t.structure_id)?
                .ok_or_else(|| io::Error::other("missing Maple v2 structure"))?;
            let stops = decode::<Vec<StopPayload>>(data)?
                .into_iter()
                .map(|s| s.to_row(&t.structure_id, &self.manifest))
                .collect::<io::Result<Vec<_>>>()?;
            let timing = t.to_row(key, &self.manifest);
            return Ok(Some(
                crate::maple_v2_reader::decode_mapped_trip(&timing, &stops, &self.manifest.chateau)
                    .map_err(io::Error::other)?,
            ));
        }
        let Some(legacy) = &self.legacy else {
            return Ok(None);
        };
        let rows = super::stops::compiler_legacy_rows(legacy, &self.manifest, key)?;
        if i32::try_from(rows.len()).ok() != Some(expected_rows) {
            return Ok(None);
        }
        Ok(Some(rows))
    }
}
