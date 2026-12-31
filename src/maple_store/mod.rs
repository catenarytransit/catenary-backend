//! Experimental, opt-in, per-feed-attempt immutable schedule storage.
//! SQL mirror generations and opt-in native generations have separate authority.
mod departure_index;
pub mod discovery;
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
pub mod native_tiles;
pub mod retirement;
pub use export::{export_attempt, prune_retired};
pub use records::{
    ShapeSnapshot, TripSnapshot, load_calendar_dates, load_calendars, load_shapes,
    load_trips_by_id, load_trips_by_block, load_trips_by_short_names, load_trips_by_nyct_suffix, load_trips_by_pattern, load_trips_by_pattern_window,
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
const SHORT_NAMES: &str = "trip_short_name_postings.bin";
const NYCT_SUFFIXES: &str = "nyct_trip_suffix_postings.bin";
const BLOCKS: &str = "block_postings.bin";
const POSTINGS: &str = "pattern_postings.bin";
const SHAPES: &str = "shapes.bin";
const SHAPE_TREE: &str = "shapes.rtree";
const CALENDARS: &str = "calendars.bin";
const DATES: &str = "calendar_dates.bin";
const TIMINGS: &str = "v2_timings.bin";
const STRUCTURES: &str = "v2_structures.bin";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Manifest {
    #[serde(skip)]
    trips_retired: bool,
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

pub fn enabled() -> bool {
    root().is_some() || native_root().is_some() && !native_feeds().is_empty()
}
fn native_root() -> Option<PathBuf> {
    std::env::var_os("MAPLE_DISK_DIR").filter(|v| !v.is_empty()).map(PathBuf::from)
}
fn native_feeds() -> Vec<String> {
    std::env::var("MAPLE_NATIVE_FEEDS").unwrap_or_default().split(',')
        .map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned)
        .collect::<std::collections::BTreeSet<_>>().into_iter().collect()
}
/// Explicitly requested native feed IDs for regional/compiler discovery.
pub fn configured_native_feeds() -> Vec<String> { native_feeds() }
pub fn configured_native_store() -> io::Result<Option<disk::DiskStore>> {
    if native_feeds().is_empty() { return Ok(None); }
    let root = native_root().ok_or_else(|| io::Error::other("MAPLE_NATIVE_FEEDS requires MAPLE_DISK_DIR"))?;
    disk::DiskStore::open_reader(&root).map(Some)
}
pub fn open_native_generation(feed: &str, attempt: &str, chateau: &str) -> io::Result<Option<disk::DiskGeneration>> {
    if !native_feeds().iter().any(|f| f == feed) { return Ok(None); }
    let Some(store) = configured_native_store()? else { return Ok(None); };
    let Some(entry) = store.attempts(feed)?.into_iter().find(|a| a.attempt == attempt) else { return Ok(None); };
    if entry.chateau != chateau { return Err(io::Error::other("native château mismatch")); }
    store.open_verified(&entry).map(Some)
}
fn native_error(e: io::Error) -> diesel::result::Error {
    diesel::result::Error::DeserializationError(Box::new(e))
}
fn is_native(m: &Manifest) -> bool {
    m.source_id == disk::NO_SQL_SOURCE
}

/// Resolve exact native identities for consumers that already carry a
/// feed/attempt tuple. Zero is a legacy wire sentinel, never a SQL key.
fn exact_generation(
    feed: &str, attempt: &str, chateau: &str, source_id: i32,
) -> io::Result<Option<(Manifest, PathBuf)>> {
    if source_id == disk::NO_SQL_SOURCE {
        if !native_feeds().iter().any(|f| f == feed) { return Ok(None); }
        let root = native_root().ok_or_else(|| io::Error::other("MAPLE_DISK_DIR not set"))?;
        let store = disk::DiskStore::open_reader(&root)?;
        let entry = store.attempts(feed)?.into_iter().find(|a| a.attempt == attempt)
            .ok_or_else(|| io::Error::other("native generation is not published"))?;
        if entry.chateau != chateau { return Err(io::Error::other("native château mismatch")); }
        return store.transition_manifest(&entry).map(Some);
    }
    let Some(root) = root() else { return Ok(None); };
    let dir = attempt_dir(&root, feed, attempt);
    let m = match read_manifest(&dir) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if m.version != FORMAT || m.feed != feed || m.attempt != attempt
        || m.chateau != chateau || m.source_id != source_id {
        return Err(io::Error::other("wrong Maple generation"));
    }
    Ok(Some((m, dir)))
}

/// The caller obtained the approved digest from the retirement ledger.
/// Unlike an ordinary SQL mirror, a retired generation must never fall back.
pub fn verify_retired_manifest(feed: &str, attempt: &str, chateau: &str, source_id: i32, digest: &str) -> io::Result<()> {
    let (m,dir)=exact_generation(feed,attempt,chateau,source_id)?.ok_or_else(||io::Error::other("retired Maple generation missing"))?;
    let bytes=std::fs::read(dir.join(MANIFEST))?;
    if blake3::hash(&bytes).to_hex().as_str()!=digest || m.source_id!=source_id {
        return Err(io::Error::other("retired Maple manifest digest mismatch"));
    }
    Ok(())
}
pub fn retired_trips_by_id(feed: &str, attempt: &str, chateau: &str, source_id: i32, digest: &str, ids: &[&str]) -> io::Result<Vec<crate::models::CompressedTrip>> {
    verify_retired_manifest(feed,attempt,chateau,source_id,digest)?;
    let (m,dir)=exact_generation(feed,attempt,chateau,source_id)?.ok_or_else(||io::Error::other("retired Maple generation missing"))?;
    records::read_trips(&m,&dir,ids,false,None)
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
    let root = root();
    let mut result = Vec::new();
    #[derive(diesel::QueryableByName)]
    struct RetiredSource {
        #[diesel(sql_type = Integer)] source_id: i32,
        #[diesel(sql_type = Text)] feed: String,
        #[diesel(sql_type = Text)] attempt: String,
        #[diesel(sql_type = diesel::sql_types::Nullable<Text>)] digest: Option<String>,
    }
    // A retirement marker changes missing-file semantics from fallback to 503.
    // Always check markers even if the snapshot directory was misconfigured.
    let sql_sources = diesel::sql_query(
        "SELECT s.source_id, s.onestop_feed_id AS feed, s.attempt_id AS attempt,
                r.manifest_digest AS digest
         FROM gtfs.source_registry s
         JOIN gtfs.ingested_static i USING (onestop_feed_id, attempt_id)
         JOIN gtfs.static_feeds f USING (onestop_feed_id)
         LEFT JOIN gtfs.maple_trip_retirement r USING (source_id)
         WHERE f.chateau=$1 AND i.production AND NOT i.deleted
           AND i.ingestion_successfully_finished AND NOT i.ingestion_errored
           AND NOT i.ingesting_in_progress AND (r.source_id IS NOT NULL OR $2) ORDER BY s.source_id",
    ).bind::<Text,_>(chateau).bind::<diesel::sql_types::Bool,_>(root.is_some()).load::<RetiredSource>(conn).await?;
    for s in sql_sources {
        let retired = s.digest.is_some();
        let Some(root) = &root else {
            if retired { return Err(native_error(io::Error::other("retired Maple source requires MAPLE_SNAPSHOT_DIR"))); }
            continue;
        };
        let dir = attempt_dir(root, &s.feed, &s.attempt);
        let manifest = (|| -> io::Result<Manifest> {
            let bytes = std::fs::read(dir.join(MANIFEST))?;
            if let Some(digest) = &s.digest {
                if blake3::hash(&bytes).to_hex().as_str() != digest { return Err(io::Error::other("retired Maple manifest digest mismatch")); }
            }
            let mut m: Manifest = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
            if m.version != FORMAT || m.source_id != s.source_id || m.feed != s.feed || m.attempt != s.attempt || m.chateau != chateau {
                return Err(io::Error::other("wrong Maple generation identity"));
            }
            m.trips_retired = retired;
            Ok(m)
        })();
        match manifest {
            Ok(m) => result.push((m,dir)),
            Err(e) if retired => return Err(native_error(e)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {},
            Err(e) => tracing::warn!(feed=%s.feed, attempt=%s.attempt, error=%e, "Maple manifest unavailable; retaining PostgreSQL fallback"),
        }
    }
    result.extend(native_generations(conn, Some(chateau)).await?
        .into_iter().map(|g| g.into_manifest()));
    Ok(result)
}

/// The same authority rules govern native HTTP metadata and schedule rows.
async fn native_generations(
    conn: &mut AsyncPgConnection, chateau: Option<&str>,
) -> QueryResult<Vec<disk::DiskGeneration>> {
    let native_feeds = native_feeds();
    if native_feeds.is_empty() { return Ok(Vec::new()); }
    // A native generation does not prove equivalence to any SQL attempt.
    // Block all registered feeds, including retired attempts whose physical
    // rows may still exist. Exact SQL mirrors above remain usable. This guard
    // deliberately prevents premature per-feed cutover or duplicate trips.
    #[derive(diesel::QueryableByName)]
    struct Registered {
        #[diesel(sql_type = Text)]
        feed: String,
    }
    use diesel::sql_types::Array;
    let registered = diesel::sql_query(
        "SELECT DISTINCT onestop_feed_id AS feed FROM gtfs.source_registry
         WHERE onestop_feed_id=ANY($1)")
        .bind::<Array<Text>, _>(&native_feeds)
        .load::<Registered>(conn).await?
        .into_iter().map(|s| s.feed).collect::<std::collections::HashSet<_>>();
    native_generations_excluding(chateau, &registered).map_err(native_error)
}

/// Shared catalog selection for clients using another PostgreSQL driver.
/// Callers MUST obtain the registered feed set before invoking this helper.
fn native_generations_excluding(chateau: Option<&str>, registered: &std::collections::HashSet<String>) -> io::Result<Vec<disk::DiskGeneration>> {
    let native_feeds = native_feeds();
    let Some(store) = configured_native_store()? else { return Ok(Vec::new()); };
    let mut result = Vec::new();
    let today = jiff::tz::Offset::UTC.to_datetime(jiff::Timestamp::now()).date();
    for feed in native_feeds {
        if registered.contains(&feed) { continue; }
        let attempts = store.attempts(&feed)?;
        if chateau.is_some_and(|c| !attempts.iter().any(|a| a.chateau == c)) { continue; }
        let Some(entry) = store.transition_owner(&feed, today)? else { continue; };
        if chateau.is_some_and(|c| entry.chateau != c) { continue; }
        result.push(store.open_verified(&entry)?);
    }
    Ok(result)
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
            trips_retired: false, version: FORMAT,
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

