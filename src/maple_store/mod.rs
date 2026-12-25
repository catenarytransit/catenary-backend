//! Experimental, opt-in, per-feed-attempt immutable schedule storage.
//! Postgres remains the publication authority during the transition.
mod departure_index;
mod directions;
pub(crate) use directions::load as load_directions;
pub mod elias_fano;
mod export;
mod records;
mod spatial;
mod stops;
pub(crate) use stops::{load as load_v2_stops, load_legacy};
mod table;
pub use spatial::Bounds;
mod timing;
pub use export::{export_attempt, prune_retired};
pub use records::{
    ShapeSnapshot, TripSnapshot, load_calendar_dates, load_calendars, load_shapes,
    load_trips_by_id, load_trips_by_pattern, load_trips_by_pattern_window,
};
pub use timing::TimingSnapshot;
pub(crate) use timing::load_v2_rows;

use diesel::{
    QueryResult,
    sql_types::{Integer, Text},
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde::{Deserialize, Serialize};
use std::{
    io,
    path::{Path, PathBuf},
};

const FORMAT: u32 = 1;
const MANIFEST: &str = "manifest.json";
const TRIPS: &str = "trips.bin";
const STARTS: &str = "departure_starts.bin";
const POSTINGS: &str = "pattern_postings.bin";
const SHAPES: &str = "shapes.bin";
const SHAPE_TREE: &str = "shapes.rtree";
const CALENDARS: &str = "calendars.bin";
const DATES: &str = "calendar_dates.bin";
const TIMINGS: &str = "v2_timings.bin";
const STRUCTURES: &str = "v2_structures.bin";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Manifest {
    version: u32,
    source_id: i32,
    feed: String,
    attempt: String,
    chateau: String,
    trips: u64,
    shapes: u64,
    calendars: u64,
    date_services: u64,
    timings: u64,
    structures: u64,
    // Digest and byte length of each immutable file, verified by replication tooling.
    objects: std::collections::BTreeMap<String, ObjectInfo>,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct ObjectInfo {
    bytes: u64,
    blake3: String,
}
#[derive(diesel::QueryableByName)]
struct Source {
    #[diesel(sql_type = Integer)]
    source_id: i32,
    #[diesel(sql_type = Text)]
    feed: String,
    #[diesel(sql_type = Text)]
    attempt: String,
}

pub fn enabled() -> bool {
    root().is_some()
}

fn root() -> Option<PathBuf> {
    std::env::var_os("MAPLE_SNAPSHOT_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}
fn feed_dir(root: &Path, feed: &str) -> PathBuf {
    root.join(blake3::hash(feed.as_bytes()).to_hex().as_str())
}
fn attempt_dir(root: &Path, feed: &str, attempt: &str) -> PathBuf {
    feed_dir(root, feed).join(blake3::hash(attempt.as_bytes()).to_hex().as_str())
}
fn read_manifest(dir: &Path) -> io::Result<Manifest> {
    let file = std::fs::File::open(dir.join(MANIFEST))?;
    serde_json::from_reader(file).map_err(io::Error::other)
}

// Length checks are cheap at query time. BLAKE3 hashes are for full-object
// verification during replication or offline scrubbing; hashing a multi-GB
// file on every open would destroy the benefit of demand paging.
fn open_table(m: &Manifest, dir: &Path, name: &str) -> io::Result<std::sync::Arc<table::Table>> {
    let path = dir.join(name);
    if let Some(info) = m.objects.get(name) {
        if std::fs::metadata(&path)?.len() != info.bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Maple object length mismatch",
            ));
        }
    }
    table::mapped(&path)
}

// During dual write, any unexported source (including a retained older attempt)
// continues through the exact existing Postgres query. A manifest alone never
// authorises reading retired or failed attempts.
async fn sources(
    conn: &mut AsyncPgConnection,
    chateau: &str,
) -> QueryResult<Vec<(Manifest, PathBuf)>> {
    let Some(root) = root() else {
        return Ok(Vec::new());
    };
    let sources = diesel::sql_query(
        "SELECT s.source_id, s.onestop_feed_id AS feed, s.attempt_id AS attempt
         FROM gtfs.source_registry s
         JOIN gtfs.ingested_static i USING (onestop_feed_id, attempt_id)
         JOIN gtfs.static_feeds f USING (onestop_feed_id)
         WHERE f.chateau=$1 AND i.production AND NOT i.deleted
           AND i.ingestion_successfully_finished AND NOT i.ingestion_errored
           AND NOT i.ingesting_in_progress ORDER BY s.source_id",
    )
    .bind::<Text, _>(chateau)
    .load::<Source>(conn)
    .await?;
    Ok(sources.into_iter().filter_map(|s| {
        let dir = attempt_dir(&root, &s.feed, &s.attempt);
        match read_manifest(&dir) {
            Ok(m) if m.version == FORMAT && m.source_id == s.source_id && m.feed == s.feed
                && m.attempt == s.attempt && m.chateau == chateau => Some((m, dir)),
            Ok(_) => None,
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => { tracing::warn!(feed=%s.feed, attempt=%s.attempt, error=%e, "Maple manifest unavailable; retaining PostgreSQL fallback"); None }
        }
    }).collect())
}
