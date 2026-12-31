//! Experimental, opt-in, per-feed-attempt immutable schedule storage.
//! Postgres remains the publication authority during the transition.
mod departure_index;
pub mod disk;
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

/// Verify an exact generation on a replica before acknowledging readiness.
/// This intentionally reads and hashes every required object with bounded
/// memory. It is an offline/deployment operation, not a request-path check.
/// The returned digest identifies the *manifest bytes* (not merely source ID).
/// Readiness alone must never trigger active PostgreSQL deletion: consumer
/// deployment and query parity must also be independently established.
pub fn verify_complete_attempt(
    feed: &str,
    attempt: &str,
    chateau: &str,
    source_id: i32,
) -> io::Result<String> {
    let root = root().ok_or_else(|| io::Error::other("MAPLE_SNAPSHOT_DIR is not set"))?;
    let dir = attempt_dir(&root, feed, attempt);
    verify_generation(&dir, feed, attempt, chateau, source_id)
}
fn verify_generation(
    dir: &Path,
    feed: &str,
    attempt: &str,
    chateau: &str,
    source_id: i32,
) -> io::Result<String> {
    use std::io::Read;
    let manifest_bytes = std::fs::read(dir.join(MANIFEST))?;
    let m: Manifest = serde_json::from_slice(&manifest_bytes).map_err(io::Error::other)?;
    if m.version != FORMAT
        || m.source_id != source_id
        || m.feed != feed
        || m.attempt != attempt
        || m.chateau != chateau
    {
        return Err(io::Error::other("wrong Maple manifest identity"));
    }
    let required = [
        TRIPS,
        POSTINGS,
        STARTS,
        SHAPES,
        SHAPE_TREE,
        CALENDARS,
        DATES,
        TIMINGS,
        STRUCTURES,
        stops::COLUMNS,
        stops::MAPPINGS,
        stops::METADATA,
        stops::LEGACY,
        stops::LEGACY_STOPS,
        directions::DIRECTIONS,
        directions::STOP_DIRECTIONS,
    ];
    for name in required {
        if !m.objects.contains_key(name) {
            return Err(io::Error::other(format!(
                "missing required Maple object {name}"
            )));
        }
    }
    // Check every declared object, including optional future additions. Guard
    // against path traversal or following a symlink outside the generation.
    for (name, info) in &m.objects {
        let mut components = Path::new(name).components();
        if !matches!(components.next(), Some(std::path::Component::Normal(_)))
            || components.next().is_some()
        {
            return Err(io::Error::other("invalid Maple object name"));
        }
        let path = dir.join(name);
        let metadata = std::fs::symlink_metadata(&path)?;
        if !metadata.is_file() || metadata.len() != info.bytes {
            return Err(io::Error::other(format!(
                "Maple object size/type mismatch: {name}"
            )));
        }
        let mut file = std::io::BufReader::new(std::fs::File::open(path)?);
        let mut hash = blake3::Hasher::new();
        let mut buf = [0u8; 64 * 1024];
        let mut n = 0u64;
        loop {
            let count = file.read(&mut buf)?;
            if count == 0 {
                break;
            }
            n += count as u64;
            hash.update(&buf[..count]);
        }
        if n != info.bytes || hash.finalize().to_hex().as_str() != info.blake3 {
            return Err(io::Error::other(format!(
                "Maple object digest mismatch: {name}"
            )));
        }
    }
    Ok(blake3::hash(&manifest_bytes).to_hex().to_string())
}
#[cfg(test)]
mod verification_tests {
    use super::*;
    #[test]
    fn replica_verifier_rejects_missing_and_same_size_corrupt_objects() {
        let dir = std::env::temp_dir().join(format!("maple-verify-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let mut m = Manifest {
            version: FORMAT,
            source_id: 1,
            feed: "f".into(),
            attempt: "a".into(),
            chateau: "c".into(),
            trips: 0,
            shapes: 0,
            calendars: 0,
            date_services: 0,
            timings: 0,
            structures: 0,
            objects: Default::default(),
        };
        let names = [
            TRIPS,
            POSTINGS,
            STARTS,
            SHAPES,
            SHAPE_TREE,
            CALENDARS,
            DATES,
            TIMINGS,
            STRUCTURES,
            stops::COLUMNS,
            stops::MAPPINGS,
            stops::METADATA,
            stops::LEGACY,
            stops::LEGACY_STOPS,
            directions::DIRECTIONS,
            directions::STOP_DIRECTIONS,
        ];
        for name in names {
            std::fs::write(dir.join(name), b"original").unwrap();
            m.objects.insert(
                name.into(),
                ObjectInfo {
                    bytes: 8,
                    blake3: blake3::hash(b"original").to_hex().to_string(),
                },
            );
        }
        let write_manifest = |m: &Manifest| {
            std::fs::write(dir.join(MANIFEST), serde_json::to_vec(m).unwrap()).unwrap()
        };
        write_manifest(&m);
        assert!(verify_generation(&dir, "f", "a", "c", 1).is_ok());
        assert!(verify_generation(&dir, "f", "b", "c", 1).is_err());
        std::fs::write(dir.join(SHAPES), b"modified").unwrap();
        assert!(verify_generation(&dir, "f", "a", "c", 1).is_err());
        std::fs::write(dir.join(SHAPES), b"original").unwrap();
        m.objects.remove(STARTS);
        write_manifest(&m);
        assert!(verify_generation(&dir, "f", "a", "c", 1).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

