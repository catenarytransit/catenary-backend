//! Canonical direction rows grouped by pattern, with stop-to-pattern EF postings.
use super::{
    Manifest,
    elias_fano::{self, EliasFano},
    open_table,
    records::{decode, encode},
    sources,
    table::Writer,
};
use crate::models::DirectionPatternRow;
use diesel::{QueryResult, sql_types::Text};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
};
pub(super) const DIRECTIONS: &str = "directions.bin";
pub(super) const STOP_DIRECTIONS: &str = "stop_directions.bin";

#[derive(Serialize, Deserialize)]
pub(super) struct Row {
    stop_id: compact_str::CompactString,
    stop_sequence: u32,
    arrival: Option<i32>,
    departure: Option<i32>,
    interpolated: Option<i32>,
    headsign: Option<i16>,
}
impl From<DirectionPatternRow> for Row {
    fn from(r: DirectionPatternRow) -> Self {
        Self {
            stop_id: r.stop_id,
            stop_sequence: r.stop_sequence,
            arrival: r.arrival_time_since_start,
            departure: r.departure_time_since_start,
            interpolated: r.interpolated_time_since_start,
            headsign: r.stop_headsign_idx,
        }
    }
}
impl Row {
    fn row(self, m: &Manifest, pattern: &str) -> DirectionPatternRow {
        DirectionPatternRow {
            chateau: m.chateau.clone(),
            direction_pattern_id: pattern.into(),
            stop_id: self.stop_id,
            stop_sequence: self.stop_sequence,
            arrival_time_since_start: self.arrival,
            departure_time_since_start: self.departure,
            interpolated_time_since_start: self.interpolated,
            stop_headsign_idx: self.headsign,
            onestop_feed_id: m.feed.clone(),
            attempt_id: m.attempt.clone(),
        }
    }
}
pub(super) fn flush(
    writer: &mut Writer,
    key: &str,
    rows: &[Row],
    postings: &mut BTreeMap<String, Vec<u64>>,
) -> io::Result<()> {
    let ordinal = writer.push(key, &encode(&rows)?)?;
    for stop in rows
        .iter()
        .map(|r| r.stop_id.as_str())
        .collect::<BTreeSet<_>>()
    {
        postings.entry(stop.into()).or_default().push(ordinal);
    }
    Ok(())
}
pub(super) async fn export(
    conn: &mut AsyncPgConnection,
    stage: &Path,
    feed: &str,
    attempt: &str,
    chateau: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut writer = Writer::new(&stage.join(DIRECTIONS))?;
    let mut postings = BTreeMap::new();
    {
        // Stable compatibility name used at export time only; the hot-path
        // SQL fallback still selects the active physical layout.
        let stream=diesel::sql_query("SELECT * FROM gtfs.direction_pattern WHERE onestop_feed_id=$1 AND attempt_id=$2 AND chateau=$3 ORDER BY direction_pattern_id COLLATE \"C\", stop_sequence")
            .bind::<Text,_>(feed).bind::<Text,_>(attempt).bind::<Text,_>(chateau).load_stream::<DirectionPatternRow>(conn).await?;
        futures::pin_mut!(stream);
        let mut key: Option<String> = None;
        let mut rows = Vec::new();
        while let Some(r) = stream.try_next().await? {
            if key.as_deref() != Some(r.direction_pattern_id.as_str()) {
                if let Some(k) = key.take() {
                    flush(&mut writer, &k, &rows, &mut postings)?;
                    rows.clear();
                }
                key = Some(r.direction_pattern_id.clone());
            }
            rows.push(Row::from(r));
        }
        if let Some(k) = key {
            flush(&mut writer, &k, &rows, &mut postings)?;
        }
    }
    writer.finish()?;
    let mut writer = Writer::new(&stage.join(STOP_DIRECTIONS))?;
    for (key, ordinals) in postings {
        writer.push(&key, &elias_fano::encode(&ordinals)?)?;
    }
    writer.finish()?;
    Ok(())
}
pub(super) fn read(
    m: &Manifest,
    dir: &Path,
    patterns: Option<&[String]>,
    stops: Option<&[String]>,
) -> io::Result<Vec<DirectionPatternRow>> {
    let table = open_table(m, dir, DIRECTIONS)?;
    let mut out = Vec::new();
    let mut emit = |key: &str, bytes: &[u8]| -> io::Result<()> {
        if patterns.is_some_and(|ids| !ids.iter().any(|id| id == key)) {
            return Ok(());
        }
        for row in decode::<Vec<Row>>(bytes)? {
            if stops.is_none_or(|ids| ids.iter().any(|id| id.as_str() == row.stop_id.as_str())) {
                out.push(row.row(m, key));
            }
        }
        Ok(())
    };
    if let Some(stops) = stops {
        let postings = open_table(m, dir, STOP_DIRECTIONS)?;
        let mut ordinals = BTreeSet::new();
        for stop in stops {
            if let Some(data) = postings.get(stop)? {
                let ef = EliasFano::open(data)?;
                for i in 0..ef.len() {
                    ordinals.insert(usize::try_from(ef.get(i)?).map_err(io::Error::other)?);
                }
            }
        }
        for i in ordinals {
            let (key, data) = table.record(i)?;
            emit(key, data)?;
        }
    } else if let Some(patterns) = patterns {
        for pattern in patterns.iter().collect::<BTreeSet<_>>() {
            if let Some(data) = table.get(pattern)? {
                emit(pattern, data)?;
            }
        }
    }
    Ok(out)
}
pub(crate) async fn load(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    patterns: Option<&[String]>,
    stops: Option<&[String]>,
) -> QueryResult<(Vec<DirectionPatternRow>, Vec<i32>, Vec<String>, Vec<String>)> {
    let (mut rows, mut ids, mut feeds, mut attempts) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (m, dir) in sources(conn, chateau).await? {
        if ![DIRECTIONS, STOP_DIRECTIONS]
            .iter()
            .all(|name| m.objects.contains_key(*name))
        {
            continue;
        }
        match read(&m, &dir, patterns, stops) {
            Ok(data) => {
                rows.extend(data);
                if !super::is_native(&m) {
                    ids.push(m.source_id);
                    feeds.push(m.feed);
                    attempts.push(m.attempt);
                }
            }
            Err(e) => {
                if super::is_native(&m) { return Err(super::native_error(e)); }
                tracing::warn!(feed=%m.feed,attempt=%m.attempt,error=%e,"Maple directions unavailable; retaining SQL fallback")
            }
        }
    }
    Ok((rows, ids, feeds, attempts))
}

