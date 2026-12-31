//! Stop-major compressed columns and exact per-source pattern metadata.
//! Only requested stop columns and their matching timing variants are decoded.
use super::{
    Manifest, open_table,
    records::{decode, encode},
    sources,
    table::Writer,
    timing::StopPayload,
};
use crate::models::{
    ItineraryPatternMeta, ItineraryPatternRow, MapleV2StopColumn, MapleV2StopMajor,
};
use diesel::{
    QueryResult, QueryableByName,
    sql_types::{Nullable, SmallInt, Text},
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io,
    path::Path,
};

pub(super) const COLUMNS: &str = "stop_columns.bin";
pub(super) const MAPPINGS: &str = "structure_patterns.bin";
pub(super) const METADATA: &str = "pattern_metadata.bin";
#[derive(Serialize, Deserialize)]
struct Column {
    structure: String,
    stop: StopPayload,
    base: i64,
    unit: i64,
    bit_width: i32,
    payload: Vec<u8>,
    exception_indices: Vec<Option<i32>>,
    exception_arrivals: Vec<Option<i32>>,
    exception_departures: Vec<Option<i32>>,
    exception_interpolated: Vec<Option<i32>>,
}
impl From<MapleV2StopColumn> for Column {
    fn from(c: MapleV2StopColumn) -> Self {
        let t = c.timing;
        Self {
            structure: t.structure_id,
            stop: c.stop.into(),
            base: t.base,
            unit: t.unit,
            bit_width: t.bit_width,
            payload: t.payload,
            exception_indices: t.exception_indices,
            exception_arrivals: t.exception_arrivals,
            exception_departures: t.exception_departures,
            exception_interpolated: t.exception_interpolated,
        }
    }
}
#[derive(QueryableByName)]
pub(super) struct MetadataRow {
    #[diesel(embed)]
    pub(super) metadata: ItineraryPatternMeta,
    #[diesel(sql_type=Nullable<SmallInt>)]
    pub(super) route_type: Option<i16>,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Metadata {
    trip_headsign: Option<String>,
    translations: Option<String>,
    shape_id: Option<String>,
    timezone: String,
    route_id: compact_str::CompactString,
    direction_pattern_id: Option<String>,
    row_count: i32,
    route_type: Option<i16>,
}
impl From<MetadataRow> for Metadata {
    fn from(row: MetadataRow) -> Self {
        let m = row.metadata;
        Self {
            trip_headsign: m.trip_headsign,
            translations: m.trip_headsign_translations.map(|v| v.to_string()),
            shape_id: m.shape_id,
            timezone: m.timezone,
            route_id: m.route_id,
            direction_pattern_id: m.direction_pattern_id,
            row_count: m.row_count,
            route_type: row.route_type,
        }
    }
}
impl Metadata {
    pub(super) fn row(self, m: &Manifest, key: &str) -> io::Result<ItineraryPatternMeta> {
        Ok(ItineraryPatternMeta {
            onestop_feed_id: m.feed.clone(),
            attempt_id: m.attempt.clone(),
            chateau: m.chateau.clone(),
            itinerary_pattern_id: key.into(),
            trip_ids: vec![],
            trip_headsign: self.trip_headsign,
            trip_headsign_translations: self
                .translations
                .map(|s| serde_json::from_str(&s))
                .transpose()
                .map_err(io::Error::other)?,
            shape_id: self.shape_id,
            timezone: self.timezone,
            route_id: self.route_id,
            direction_pattern_id: self.direction_pattern_id,
            row_count: self.row_count,
        })
    }
}

pub(super) async fn export(
    conn: &mut AsyncPgConnection,
    stage: &Path,
    feed: &str,
    attempt: &str,
    chateau: &str,
    mappings: BTreeMap<String, Vec<(i32, String)>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut writer = Writer::new(&stage.join(MAPPINGS))?;
    for (key, mut patterns) in mappings {
        patterns.sort_unstable();
        writer.push(&key, &encode(&patterns)?)?;
    }
    writer.finish()?;
    let mut writer = Writer::new(&stage.join(COLUMNS))?;
    {
        let stream = diesel::sql_query(
            "SELECT c.* FROM gtfs.maple_v2_stop_unified c
             WHERE c.onestop_feed_id=$1 AND c.attempt_id=$2
               AND EXISTS (SELECT 1 FROM gtfs.stops s WHERE s.onestop_feed_id=$1 AND s.attempt_id=$2 AND s.chateau=$3 AND s.gtfs_id=c.stop_id)
             ORDER BY c.stop_id COLLATE \"C\", c.structure_id COLLATE \"C\", c.stop_index"
        ).bind::<Text,_>(feed).bind::<Text,_>(attempt).bind::<Text,_>(chateau).load_stream::<MapleV2StopColumn>(conn).await?;
        futures::pin_mut!(stream);
        let mut key: Option<String> = None;
        let mut columns = Vec::new();
        while let Some(c) = stream.try_next().await? {
            if key.as_deref() != Some(c.stop.stop_id.as_str()) {
                if let Some(k) = key.take() {
                    writer.push(&k, &encode(&columns)?)?;
                    columns.clear();
                }
                key = Some(c.stop.stop_id.clone());
            }
            columns.push(Column::from(c));
        }
        if let Some(k) = key {
            writer.push(&k, &encode(&columns)?)?;
        }
    }
    writer.finish()?;
    let mut writer = Writer::new(&stage.join(METADATA))?;
    {
        let stream=diesel::sql_query(
            "SELECT m.onestop_feed_id,m.attempt_id,m.itinerary_pattern_id,m.chateau,
                ARRAY[]::text[] AS trip_ids,m.trip_headsign,m.trip_headsign_translations,m.shape_id,
                m.timezone,m.route_id,m.direction_pattern_id,m.row_count,r.route_type
             FROM gtfs.itinerary_pattern_meta m LEFT JOIN gtfs.routes r
               ON r.onestop_feed_id=m.onestop_feed_id AND r.attempt_id=m.attempt_id AND r.route_id=m.route_id AND r.chateau=m.chateau
             WHERE m.onestop_feed_id=$1 AND m.attempt_id=$2 AND m.chateau=$3
             ORDER BY m.itinerary_pattern_id COLLATE \"C\""
        ).bind::<Text,_>(feed).bind::<Text,_>(attempt).bind::<Text,_>(chateau).load_stream::<MetadataRow>(conn).await?;
        futures::pin_mut!(stream);
        while let Some(row) = stream.try_next().await? {
            let key = row.metadata.itinerary_pattern_id.clone();
            writer.push(&key, &encode(&Metadata::from(row))?)?;
        }
    }
    writer.finish()?;
    Ok(())
}

type Match = (ItineraryPatternRow, ItineraryPatternMeta);
fn read(
    m: &Manifest,
    dir: &Path,
    stops: &[String],
    patterns: Option<&[String]>,
    directions: Option<&[String]>,
    routes: Option<&[String]>,
    excluded_local: &[String],
    nearby: bool,
) -> io::Result<Vec<Match>> {
    let columns = open_table(m, dir, COLUMNS)?;
    let mappings = open_table(m, dir, MAPPINGS)?;
    let metadata = open_table(m, dir, METADATA)?;
    let mut cache = HashMap::<String, Vec<(i32, ItineraryPatternMeta)>>::new();
    let mut out = Vec::new();
    for key in stops.iter().collect::<BTreeSet<_>>() {
        let Some(bytes) = columns.get(key)? else {
            continue;
        };
        for c in decode::<Vec<Column>>(bytes)? {
            if let std::collections::hash_map::Entry::Vacant(entry) =
                cache.entry(c.structure.clone())
            {
                let mut matches = Vec::new();
                let bytes = mappings
                    .get(&c.structure)?
                    .ok_or_else(|| io::Error::other("missing structure mappings"))?;
                for (idx, pattern) in decode::<Vec<(i32, String)>>(bytes)? {
                    if patterns.is_some_and(|p| !p.contains(&pattern)) {
                        continue;
                    }
                    let Some(bytes) = metadata.get(&pattern)? else {
                        continue;
                    };
                    let meta: Metadata = decode(bytes)?;
                    if directions.is_some_and(|d| {
                        meta.direction_pattern_id
                            .as_ref()
                            .is_none_or(|id| !d.contains(id))
                    }) || routes
                        .is_some_and(|r| !r.iter().any(|id| id.as_str() == meta.route_id.as_str()))
                        || (nearby
                            && meta.route_type.is_none_or(|ty| {
                                ty == 200
                                    || ([0, 1, 3].contains(&ty)
                                        && excluded_local
                                            .iter()
                                            .any(|id| id.as_str() == meta.route_id.as_str()))
                            }))
                    {
                        continue;
                    }
                    matches.push((idx, meta.row(m, &pattern)?));
                }
                entry.insert(matches);
            }
            let stop = c.stop.to_row(&c.structure, m)?;
            if stop.stop_id.as_str() != key.as_str() {
                return Err(io::Error::other("stop posting mismatch"));
            }
            let timing = MapleV2StopMajor {
                onestop_feed_id: m.feed.clone(),
                attempt_id: m.attempt.clone(),
                structure_id: c.structure.clone(),
                stop_index: stop.stop_index,
                base: c.base,
                unit: c.unit,
                bit_width: c.bit_width,
                payload: c.payload,
                exception_indices: c.exception_indices,
                exception_arrivals: c.exception_arrivals,
                exception_departures: c.exception_departures,
                exception_interpolated: c.exception_interpolated,
                min_departure_offset: None,
                max_departure_offset: None,
            };
            out.extend(
                crate::maple_v2_reader::decode_mapped_stop(
                    stop,
                    &timing,
                    &cache[&c.structure],
                    &m.chateau,
                )
                .map_err(io::Error::other)?,
            );
        }
    }
    Ok(out)
}
pub(crate) async fn load(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    stops: &[String],
    patterns: Option<&[String]>,
    directions: Option<&[String]>,
    routes: Option<&[String]>,
    excluded_local: &[String],
    nearby: bool,
) -> QueryResult<(Vec<Match>, Vec<String>, Vec<String>)> {
    let (mut out, mut feeds, mut attempts) = (Vec::new(), Vec::new(), Vec::new());
    for (m, dir) in sources(conn, chateau).await? {
        if ![COLUMNS, MAPPINGS, METADATA]
            .iter()
            .all(|name| m.objects.contains_key(*name))
        {
            continue;
        }
        match read(
            &m,
            &dir,
            stops,
            patterns,
            directions,
            routes,
            excluded_local,
            nearby,
        ) {
            Ok(rows) => {
                out.extend(rows);
                if !super::is_native(&m) { feeds.push(m.feed); attempts.push(m.attempt); }
            }
            Err(e) => {
                if super::is_native(&m) { return Err(super::native_error(e)); }
                tracing::warn!(feed=%m.feed,attempt=%m.attempt,error=%e,"Maple stop index unavailable; retaining SQL fallback")
            }
        }
    }
    Ok((out, feeds, attempts))
}

// Legacy-only and dual-written patterns are stored independently of native
// timings. Preserve exact SQL semantics during migration, including repeated
// occurrences of one stop, and allow the existing native-preferred merge.
pub(super) const LEGACY: &str = "legacy_patterns.bin";
pub(super) const LEGACY_STOPS: &str = "legacy_stop_postings.bin";
#[derive(Serialize, Deserialize)]
pub(super) struct LegacyRow {
    sequence: i32,
    arrival: Option<i32>,
    departure: Option<i32>,
    interpolated: Option<i32>,
    stop: compact_str::CompactString,
    gtfs_sequence: u32,
    timepoint: Option<bool>,
    headsign: Option<i16>,
    pickup: i16,
    drop_off: i16,
}
impl From<ItineraryPatternRow> for LegacyRow {
    fn from(r: ItineraryPatternRow) -> Self {
        Self {
            sequence: r.stop_sequence,
            arrival: r.arrival_time_since_start,
            departure: r.departure_time_since_start,
            interpolated: r.interpolated_time_since_start,
            stop: r.stop_id,
            gtfs_sequence: r.gtfs_stop_sequence,
            timepoint: r.timepoint,
            headsign: r.stop_headsign_idx,
            pickup: r.pickup_type,
            drop_off: r.drop_off_type,
        }
    }
}
impl LegacyRow {
    pub(super) fn row(self, m: &Manifest, key: &str) -> ItineraryPatternRow {
        ItineraryPatternRow {
            onestop_feed_id: m.feed.clone(),
            attempt_id: m.attempt.clone(),
            itinerary_pattern_id: key.into(),
            chateau: m.chateau.clone(),
            stop_sequence: self.sequence,
            arrival_time_since_start: self.arrival,
            departure_time_since_start: self.departure,
            interpolated_time_since_start: self.interpolated,
            stop_id: self.stop,
            gtfs_stop_sequence: self.gtfs_sequence,
            timepoint: self.timepoint,
            stop_headsign_idx: self.headsign,
            pickup_type: self.pickup,
            drop_off_type: self.drop_off,
        }
    }
}
pub(super) fn flush_legacy(
    w: &mut Writer,
    key: &str,
    rows: &[LegacyRow],
    postings: &mut BTreeMap<String, Vec<u64>>,
) -> io::Result<()> {
    let ordinal = w.push(key, &encode(&rows)?)?;
    for stop in rows
        .iter()
        .map(|r| r.stop.as_str())
        .collect::<BTreeSet<_>>()
    {
        postings.entry(stop.into()).or_default().push(ordinal);
    }
    Ok(())
}
pub(super) async fn export_legacy(
    conn: &mut AsyncPgConnection,
    stage: &Path,
    feed: &str,
    attempt: &str,
    chateau: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut w = Writer::new(&stage.join(LEGACY))?;
    let mut postings = BTreeMap::new();
    {
        let stream=diesel::sql_query("SELECT * FROM gtfs.itinerary_pattern WHERE onestop_feed_id=$1 AND attempt_id=$2 AND chateau=$3 ORDER BY itinerary_pattern_id COLLATE \"C\",stop_sequence")
            .bind::<Text,_>(feed).bind::<Text,_>(attempt).bind::<Text,_>(chateau).load_stream::<ItineraryPatternRow>(conn).await?;
        futures::pin_mut!(stream);
        let mut key: Option<String> = None;
        let mut rows = Vec::new();
        while let Some(r) = stream.try_next().await? {
            if key.as_deref() != Some(r.itinerary_pattern_id.as_str()) {
                if let Some(k) = key.take() {
                    flush_legacy(&mut w, &k, &rows, &mut postings)?;
                    rows.clear();
                }
                key = Some(r.itinerary_pattern_id.clone());
            }
            rows.push(LegacyRow::from(r));
        }
        if let Some(k) = key {
            flush_legacy(&mut w, &k, &rows, &mut postings)?;
        }
    }
    w.finish()?;
    let mut w = Writer::new(&stage.join(LEGACY_STOPS))?;
    for (key, ordinals) in postings {
        w.push(&key, &super::elias_fano::encode(&ordinals)?)?;
    }
    w.finish()?;
    Ok(())
}
/// When metadata is requested, apply the same join semantics as the legacy
/// SQL stop query. Single-trip and compiler callers only need the rows.
pub(super) fn read_legacy(
    m: &Manifest,
    dir: &Path,
    stops: Option<&[String]>,
    patterns: Option<&[String]>,
    filters: Option<(Option<&[String]>, Option<&[String]>, &[String], bool)>,
) -> io::Result<Vec<(ItineraryPatternRow, Option<ItineraryPatternMeta>)>> {
    let table = open_table(m, dir, LEGACY)?;
    let metadata = if filters.is_some() {
        Some(open_table(m, dir, METADATA)?)
    } else {
        None
    };
    let mut out = Vec::new();
    let mut emit = |key: &str, bytes: &[u8]| -> io::Result<()> {
        if patterns.is_some_and(|ids| !ids.iter().any(|id| id == key)) {
            return Ok(());
        }
        let meta = if let (Some(table), Some((directions, routes, excluded, nearby))) =
            (&metadata, filters)
        {
            let Some(bytes) = table.get(key)? else {
                return Ok(());
            };
            let meta: Metadata = decode(bytes)?;
            if directions.is_some_and(|d| {
                meta.direction_pattern_id
                    .as_ref()
                    .is_none_or(|id| !d.contains(id))
            }) || routes
                .is_some_and(|r| !r.iter().any(|id| id.as_str() == meta.route_id.as_str()))
                || (nearby
                    && meta.route_type.is_none_or(|ty| {
                        ty == 200
                            || ([0, 1, 3].contains(&ty)
                                && excluded
                                    .iter()
                                    .any(|id| id.as_str() == meta.route_id.as_str()))
                    }))
            {
                return Ok(());
            }
            Some(meta.row(m, key)?)
        } else {
            None
        };
        for row in decode::<Vec<LegacyRow>>(bytes)? {
            if stops.is_none_or(|ids| ids.iter().any(|id| id.as_str() == row.stop.as_str())) {
                out.push((row.row(m, key), meta.clone()));
            }
        }
        Ok(())
    };
    if let Some(stops) = stops {
        let postings = open_table(m, dir, LEGACY_STOPS)?;
        let mut ordinals = BTreeSet::new();
        for stop in stops {
            if let Some(bytes) = postings.get(stop)? {
                let ef = super::elias_fano::EliasFano::open(bytes)?;
                for i in 0..ef.len() {
                    ordinals.insert(usize::try_from(ef.get(i)?).map_err(io::Error::other)?);
                }
            }
        }
        for i in ordinals {
            let (key, bytes) = table.record(i)?;
            emit(key, bytes)?;
        }
    } else if let Some(patterns) = patterns {
        for key in patterns.iter().collect::<BTreeSet<_>>() {
            if let Some(bytes) = table.get(key)? {
                emit(key, bytes)?;
            }
        }
    }
    Ok(out)
}
pub(crate) async fn load_legacy(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    stops: Option<&[String]>,
    patterns: Option<&[String]>,
    feed: Option<&str>,
    attempt: Option<&str>,
    filters: Option<(Option<&[String]>, Option<&[String]>, &[String], bool)>,
) -> QueryResult<(
    Vec<(ItineraryPatternRow, Option<ItineraryPatternMeta>)>,
    Vec<(String, String)>,
)> {
    let (mut rows, mut covered) = (Vec::new(), Vec::new());
    for (m, dir) in sources(conn, chateau).await? {
        if feed.is_some_and(|f| f != m.feed) || attempt.is_some_and(|a| a != m.attempt) {
            continue;
        }
        if ![LEGACY, LEGACY_STOPS, METADATA]
            .iter()
            .all(|name| m.objects.contains_key(*name))
        {
            continue;
        }
        match read_legacy(&m, &dir, stops, patterns, filters) {
            Ok(result) => {
                rows.extend(result);
                if !super::is_native(&m) { covered.push((m.feed, m.attempt)); }
            }
            Err(e) => {
                if super::is_native(&m) { return Err(super::native_error(e)); }
                tracing::warn!(feed=%m.feed,attempt=%m.attempt,error=%e,"Maple legacy stop index unavailable; retaining SQL fallback")
            }
        }
    }
    Ok((rows, covered))
}

pub(super) fn compiler_legacy_rows(
    table: &super::table::Table,
    m: &Manifest,
    key: &str,
) -> io::Result<Vec<ItineraryPatternRow>> {
    let Some(bytes) = table.get(key)? else {
        return Ok(Vec::new());
    };
    Ok(decode::<Vec<LegacyRow>>(bytes)?
        .into_iter()
        .map(|row| row.row(m, key))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maple_store::FORMAT;
    use crate::models::MapleV2Stop;

    #[test]
    fn stop_index_preserves_loop_occurrences_and_eligibility() {
        let dir = std::env::temp_dir().join(format!("maple-stops-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let m = Manifest {
            trips_retired: false, version: FORMAT,
            source_id: 17,
            feed: "feed".into(),
            attempt: "attempt".into(),
            chateau: "c".into(),
            trips: 0,
            shapes: 0,
            calendars: 0,
            date_services: 0,
            timings: 0,
            structures: 0,
            objects: BTreeMap::new(),
        };
        let column = |i, base| Column {
            structure: "s".into(),
            stop: StopPayload::from(MapleV2Stop {
                onestop_feed_id: m.feed.clone(),
                attempt_id: m.attempt.clone(),
                structure_id: "s".into(),
                stop_index: i,
                stop_id: "loop".into(),
                gtfs_stop_sequence: i64::from(i) * 10,
                metadata: serde_json::json!({"pickup_type":0,"drop_off_type":0,"timepoint":true,"stop_headsign_idx":null}),
            }),
            base,
            unit: 1,
            bit_width: 0,
            payload: vec![],
            exception_indices: vec![Some(1)],
            exception_arrivals: vec![Some(70)],
            exception_departures: vec![Some(75)],
            exception_interpolated: vec![None],
        };
        let mut w = Writer::new(&dir.join(COLUMNS)).unwrap();
        w.push(
            "loop",
            &encode(&vec![column(1, 30), column(3, 90)]).unwrap(),
        )
        .unwrap();
        w.finish().unwrap();
        let mut w = Writer::new(&dir.join(MAPPINGS)).unwrap();
        w.push(
            "s",
            &encode(&vec![(0i32, "bus"), (1, "rail"), (2, "coach")]).unwrap(),
        )
        .unwrap();
        w.finish().unwrap();
        let mut w = Writer::new(&dir.join(METADATA)).unwrap();
        for (key, ty) in [("bus", 3), ("coach", 200), ("rail", 2)] {
            let meta = Metadata {
                trip_headsign: Some("terminal".into()),
                translations: None,
                shape_id: None,
                timezone: "UTC".into(),
                route_id: key.into(),
                direction_pattern_id: Some("d".into()),
                row_count: 4,
                route_type: Some(ty),
            };
            w.push(key, &encode(&meta).unwrap()).unwrap();
        }
        w.finish().unwrap();
        let stops = vec!["loop".into(), "loop".into()];
        let directions = vec!["d".into()];
        let excluded = vec!["bus".into()];
        let nearby = read(
            &m,
            &dir,
            &stops,
            None,
            Some(&directions),
            None,
            &excluded,
            true,
        )
        .unwrap();
        assert_eq!(nearby.len(), 2);
        assert!(
            nearby
                .iter()
                .all(|(r, meta)| r.itinerary_pattern_id == "rail"
                    && meta.route_id == "rail"
                    && r.attempt_id == "attempt"
                    && r.departure_time_since_start == Some(75))
        );
        assert_eq!(
            nearby
                .iter()
                .map(|(r, _)| r.gtfs_stop_sequence)
                .collect::<Vec<_>>(),
            vec![10, 30]
        );
        let board = read(&m, &dir, &stops, None, None, None, &[], false).unwrap();
        assert_eq!(board.len(), 6);
        let rail_only = vec!["rail".into()];
        assert_eq!(
            read(&m, &dir, &stops, Some(&rail_only), None, None, &[], false)
                .unwrap()
                .len(),
            2
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

