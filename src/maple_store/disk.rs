//! Native, database-independent Maple import store.
//!
//! A native source is identified by (feed, UUID attempt). The on-disk
//! registry is authoritative for publication and service-date ownership;
//! SQL registration is never required. Physical retirement remains explicit.
use super::{
    CALENDARS, DATES, FORMAT, MANIFEST, Manifest, ObjectInfo, POSTINGS, SHAPE_TREE,
    SHAPES, STARTS, STRUCTURES, TIMINGS, TRIPS, attempt_dir, directions, elias_fano,
    feed_dir, records::{self, CalendarPayload, DatePayload, ShapePayload, TripPayload, encode},
    stops::{self, LegacyRow, Metadata, MetadataRow}, table::Writer,
};
use crate::{
    gtfs_schedule_protobuf::frequencies_to_protobuf,
    maple_syrup::{ResponseFromReduce, pattern_id::encode_pattern_id},
    models::{Calendar, CompressedTrip, DirectionPatternRow, ItineraryPatternMeta, ItineraryPatternRow, Shape},
};
use compact_str::CompactString;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const NATIVE_DIR: &str = "native-v1";
const CATALOG: &str = "catalog.json";
const CATALOG_VERSION: u32 = 2;
// Zero is the historical table format's reserved "not registered in SQL"
// sentinel, NOT a source ID. Native generations are never discoverable by the
// SQL-authoritative readers. The UUID is their permanent source identity.
pub(super) const NO_SQL_SOURCE: i32 = 0;
const ROUTES: &str = "routes.native.bin";
const STOPS: &str = "stops.native.bin";
const AGENCIES: &str = "agencies.native.bin";
const DIRECTION_META: &str = "direction_metadata.native.bin";
const ITINERARY_HEADSIGNS: &str = "itinerary_headsigns.native.bin";
const ROUTE_SEARCH: &str = "route_search.native.bin";
const STOP_SEARCH: &str = "stop_search.native.bin";
const ROUTE_DIRECTIONS: &str = "route_directions.native.bin";
const STOP_TREE: &str = "stops.native.rtree";
const TRANSFERS: &str = "transfers.native.bin";

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiskAttempt {
    pub feed: String,
    pub chateau: String,
    pub attempt: String,
    pub published_unix_ms: u64,
    pub feed_start_date: Option<String>,
    pub feed_end_date: Option<String>,
    pub manifest_digest: String,
    pub trips: u64,
    pub shapes: u64,
    // Version 1 catalogs remain readable; only fresh, bounded generations
    // participate in date ownership and native mixed-service reads.
    #[serde(default)]
    pub service_start: Option<jiff::civil::Date>,
    #[serde(default)]
    pub service_end: Option<jiff::civil::Date>,
    #[serde(default)]
    pub download_digest: Option<String>,
    #[serde(default)]
    pub importer_version: Option<String>,
}
#[derive(Debug, Serialize, Deserialize)]
struct Catalog {
    version: u32,
    feed: String,
    // Publication order is the tie-breaker for service-date ownership.
    attempts: Vec<DiskAttempt>,
}
fn catalog(dir: &Path, feed: &str) -> io::Result<Catalog> {
    let file = match File::open(dir.join(CATALOG)) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Catalog {
            version: CATALOG_VERSION, feed: feed.to_owned(), attempts: Vec::new(),
        }),
        Err(e) => return Err(e),
    };
    let c: Catalog = serde_json::from_reader(file).map_err(io::Error::other)?;
    let unique: BTreeSet<_> = c.attempts.iter().map(|a| a.attempt.as_str()).collect();
    if ![1, CATALOG_VERSION].contains(&c.version) || c.feed != feed || unique.len() != c.attempts.len()
        || c.attempts.iter().any(|a| a.feed != feed || uuid::Uuid::parse_str(&a.attempt).is_err()
            || match (a.service_start, a.service_end) {
                (Some(start), Some(end)) => start > end,
                (None, None) => false,
                _ => true,
            })
    {
        return Err(invalid("invalid native Maple catalog identity"));
    }
    Ok(c)
}

/// Version 2 catalog ownership. Newer imports supersede older timetables
/// starting at their first service date, including holes in service. Older
/// generations are *not* revived after a newer timetable expires.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct OwnedGeneration {
    pub attempt: DiskAttempt,
    pub start: jiff::civil::Date,
    pub end: jiff::civil::Date,
}

fn ownership(attempts: &[DiskAttempt]) -> Vec<OwnedGeneration> {
    let mut result = Vec::new();
    let mut cutoff: Option<jiff::civil::Date> = None;
    for a in attempts.iter().rev() {
        let (Some(start), Some(end)) = (a.service_start, a.service_end) else {
            // Date-less legacy pilot generations cannot be activated. They
            // remain inspectable and are never silently assigned dates.
            continue;
        };
        let end = match cutoff {
            None => end,
            Some(next) => match next.yesterday() {
                Ok(day) => end.min(day),
                Err(_) => break,
            },
        };
        if start <= end {
            result.push(OwnedGeneration { attempt: a.clone(), start, end });
        }
        cutoff = Some(cutoff.map_or(start, |next| next.min(start)));
        // Preserve the existing Maple policy for feeds that replace the
        // entire schedule on every successful download.
        if matches!(a.feed.as_str(), "f-networkrail" | "f-sncf~fr" |
            "f-9-amtrak~amtrakcalifornia~amtrakcharteredvehicle") {
            break;
        }
    }
    result.reverse();
    result
}

fn coverage(gtfs: &gtfs_rapide::Gtfs) -> io::Result<(jiff::civil::Date, jiff::civil::Date)> {
    let mut extent = None::<(jiff::civil::Date, jiff::civil::Date)>;
    let mut add = |start, end| {
        if start <= end {
            extent = Some(extent.map_or((start, end), |(a, b)| (a.min(start), b.max(end))));
        }
    };
    for c in gtfs.calendar.values() {
        if c.monday || c.tuesday || c.wednesday || c.thursday || c.friday || c.saturday || c.sunday {
            add(c.start_date, c.end_date);
        }
    }
    for exceptions in gtfs.calendar_dates.values() {
        for d in exceptions {
            if matches!(d.exception_type, gtfs_rapide::Exception::Added) {
                add(d.date, d.date);
            }
        }
    }
    extent.ok_or_else(|| invalid("native generation has no service-date coverage"))
}

fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// A local, disk-backed registry. Locking and atomic rename require a local
/// filesystem (no object-store mount or multi-host shared writers).
#[derive(Clone, Debug)]
pub struct DiskStore {
    root: PathBuf,
}
impl DiskStore {
    pub fn open(root: &Path) -> io::Result<Self> {
        if !root.is_absolute() {
            return Err(invalid("native Maple store must be an absolute path"));
        }
        fs::create_dir_all(root)?;
        let root = root.canonicalize()?.join(NATIVE_DIR);
        fs::create_dir_all(&root)?;
        sync_dir(root.parent().ok_or_else(|| invalid("invalid store root"))?)?;
        Ok(Self { root })
    }
    /// Copy one complete feed registry from a writer to a local replica.
    /// The destination must be an empty registry or an exact prefix. Never
    /// overwrite an immutable object or accept divergent writers.
    pub fn replicate_feed(&self, destination: &DiskStore, feed: &str) -> io::Result<Vec<DiskAttempt>> {
        if self.root == destination.root { return Err(invalid("source and replica are the same store")); }
        let source = catalog(&feed_dir(&self.root, feed), feed)?;
        if source.attempts.is_empty() { return Err(invalid("no published generations to replicate")); }
        let parent = feed_dir(&destination.root, feed);
        fs::create_dir_all(&parent)?;
        sync_dir(&destination.root)?;
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(parent.join(".writer.lock"))?;
        lock.lock()?;
        let prior = catalog(&parent, feed)?;
        if !source.attempts.starts_with(&prior.attempts) {
            return Err(invalid("native replica is not an exact prefix of writer catalog"));
        }
        for entry in &source.attempts {
            let src = attempt_dir(&self.root, feed, &entry.attempt);
            let final_dir = attempt_dir(&destination.root, feed, &entry.attempt);
            if !final_dir.exists() {
                // A crash can only leave a staged directory or an unreferenced
                // immutable final directory. Neither is visible to readers.
                let stage = parent.join(format!(".staging-{}", uuid::Uuid::new_v4()));
                fs::create_dir(&stage)?;
                let copied = (|| -> io::Result<()> {
                    let manifest = super::read_manifest(&src)?;
                    for name in manifest.objects.keys().map(String::as_str).chain(std::iter::once(MANIFEST)) {
                        let mut components = Path::new(name).components();
                        if !matches!(components.next(), Some(std::path::Component::Normal(_)))
                            || components.next().is_some() {
                            return Err(invalid("invalid replica object name"));
                        }
                        if !fs::symlink_metadata(src.join(name))?.is_file() {
                            return Err(invalid("replica source object is not a regular file"));
                        }
                        fs::copy(src.join(name), stage.join(name))?;
                        File::open(stage.join(name))?.sync_all()?;
                    }
                    let digest = super::verify_generation(&stage, feed, &entry.attempt, &entry.chateau, NO_SQL_SOURCE)?;
                    if digest != entry.manifest_digest { return Err(invalid("replica manifest digest mismatch")); }
                    sync_dir(&stage)?;
                    fs::rename(&stage, &final_dir)?;
                    sync_dir(&parent)?;
                    Ok(())
                })();
                if copied.is_err() { let _ = fs::remove_dir_all(&stage); }
                copied?;
            } else {
                let digest = super::verify_generation(&final_dir, feed, &entry.attempt, &entry.chateau, NO_SQL_SOURCE)?;
                if digest != entry.manifest_digest { return Err(invalid("existing replica generation differs")); }
            }
        }
        let pending = parent.join(format!(".catalog-{}.tmp", uuid::Uuid::new_v4()));
        let mut f = File::create_new(&pending)?;
        serde_json::to_writer(&mut f, &source).map_err(io::Error::other)?;
        f.flush()?;
        f.sync_all()?;
        fs::rename(pending, parent.join(CATALOG))?;
        sync_dir(&parent)?;
        Ok(source.attempts)
    }

    /// Report fully superseded or expired generations. Do not unlink them:
    /// services may still be between table opens on the exact attempt.
    pub fn retirement_candidates(&self, feed: &str, cutoff: jiff::civil::Date) -> io::Result<Vec<DiskAttempt>> {
        let attempts = self.attempts(feed)?;
        let owners = ownership(&attempts);
        Ok(attempts.into_iter().filter(|a| {
            a.service_start.is_some() && !owners.iter().any(|o| o.attempt.attempt == a.attempt && o.end >= cutoff)
        }).collect())
    }

    /// Read-only activation never creates directories or changes catalogs.
    pub fn open_reader(root: &Path) -> io::Result<Self> {
        if !root.is_absolute() { return Err(invalid("native Maple store must be absolute")); }
        let root = root.canonicalize()?.join(NATIVE_DIR);
        if !root.is_dir() { return Err(invalid("native Maple registry not found")); }
        Ok(Self { root })
    }

    pub fn owners(&self, feed: &str) -> io::Result<Vec<OwnedGeneration>> {
        Ok(ownership(&self.attempts(feed)?))
    }

    pub fn owner_on(&self, feed: &str, date: jiff::civil::Date) -> io::Result<Option<OwnedGeneration>> {
        Ok(self.owners(feed)?.into_iter().find(|a| a.start <= date && date <= a.end))
    }

    /// For date-less legacy DTOs only expose a single live attempt. Do not
    /// combine colliding trip IDs from multiple generations in these APIs.
    /// Use owner_on for date-aware queries and Gentian's bounded compilation.
    pub fn transition_owner(&self, feed: &str, today: jiff::civil::Date) -> io::Result<Option<DiskAttempt>> {
        let recent = today.checked_sub(jiff::Span::new().days(5)).map_err(io::Error::other)?;
        let mut live = self.owners(feed)?.into_iter().filter(|a| a.end >= recent);
        let Some(first) = live.next() else { return Ok(None); };
        if live.next().is_some() {
            return Err(invalid(format!("native feed {feed} has multiple retained date owners; date-aware reader required")));
        }
        Ok(Some(first.attempt))
    }

    pub fn begin(&self, feed: &str, chateau: &str) -> io::Result<DiskImport> {
        if feed.is_empty() || chateau.is_empty() {
            return Err(invalid("feed and chateau must be nonempty"));
        }
        let parent = feed_dir(&self.root, feed);
        fs::create_dir_all(&parent)?;
        sync_dir(&self.root)?;
        let lock = OpenOptions::new().read(true).write(true).create(true)
            .truncate(false).open(parent.join(".writer.lock"))?;
        // The kernel releases the lock even if Maple crashes. Never delete the
        // lock inode, otherwise another writer could lock a different inode.
        lock.lock()?;
        let _ = catalog(&parent, feed)?; // fail closed on catalog corruption
        // Recover scratch files left by a dead writer. Never remove a
        // published generation, even if a crash orphaned it before catalog
        // publication (that requires a separate audited cleanup operation).
        for entry in fs::read_dir(&parent)? {
            let entry = entry?;
            let filename = entry.file_name();
            let Some(name) = filename.to_str() else { continue; };
            if entry.file_type()?.is_dir()
                && name.strip_prefix(".staging-").is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
            {
                fs::remove_dir_all(entry.path())?;
            } else if entry.file_type()?.is_file()
                && name.strip_prefix(".catalog-").and_then(|n| n.strip_suffix(".tmp"))
                    .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
            {
                fs::remove_file(entry.path())?;
            }
        }
        let attempt = uuid::Uuid::new_v4().to_string();
        let stage = parent.join(format!(".staging-{attempt}"));
        fs::create_dir(&stage)?;
        Ok(DiskImport {
            root: self.root.clone(), parent, stage, feed: feed.to_owned(),
            chateau: chateau.to_owned(), attempt, download_digest: None, importer_version: None, _lock: lock,
        })
    }
    pub fn attempts(&self, feed: &str) -> io::Result<Vec<DiskAttempt>> {
        Ok(catalog(&feed_dir(&self.root, feed), feed)?.attempts)
    }
    /// Enumerate published sources without a PostgreSQL feed registry.
    /// A newly created directory with no catalog is an uncommitted import.
    pub fn all_attempts(&self) -> io::Result<Vec<DiskAttempt>> {
        let mut result = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() { continue; }
            let path = entry.path();
            let f = match File::open(path.join(CATALOG)) {
                Ok(f) => f,
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            };
            let c: Catalog = serde_json::from_reader(f).map_err(io::Error::other)?;
            if feed_dir(&self.root, &c.feed) != path {
                return Err(invalid("native feed directory does not match catalog identity"));
            }
            result.extend(catalog(&path, &c.feed)?.attempts);
        }
        result.sort_unstable_by(|a, b| (&a.feed, a.published_unix_ms, &a.attempt).cmp(&(&b.feed, b.published_unix_ms, &b.attempt)));
        Ok(result)
    }
    /// Verify a catalog entry and every object against the acknowledged
    /// manifest before opening it. A missing/corrupt file is an error, not an
    /// empty successful schedule. Do this once at activation, not per request.
    pub fn open_attempt(&self, feed: &str, attempt: &str) -> io::Result<DiskGeneration> {
        let entry = self.attempts(feed)?.into_iter()
            .find(|e| e.attempt == attempt)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown native Maple generation"))?;
        let dir = attempt_dir(&self.root, feed, attempt);
        let digest = super::verify_generation(&dir, feed, attempt, &entry.chateau, NO_SQL_SOURCE)?;
        if digest != entry.manifest_digest {
            return Err(invalid("native catalog manifest digest mismatch"));
        }
        let manifest = super::read_manifest(&dir)?;
        if manifest.trips != entry.trips || manifest.shapes != entry.shapes
            || [ROUTES, STOPS, AGENCIES, DIRECTION_META].iter()
                .any(|name| !manifest.objects.contains_key(*name))
        {
            return Err(invalid("native catalog counts or required objects mismatch"));
        }
        if entry.service_start.is_some() && ![STOP_TREE, TRANSFERS].iter().all(|name| manifest.objects.contains_key(*name)) {
            return Err(invalid("native version 2 generation lacks stop or transfer indexes"));
        }
        Ok(DiskGeneration { dir, manifest, entry })
    }
    pub fn open_verified(&self, entry: &DiskAttempt) -> io::Result<DiskGeneration> {
        let (manifest, dir) = self.transition_manifest(entry)?;
        Ok(DiskGeneration { dir, manifest, entry: entry.clone() })
    }
    /// Verify once per immutable manifest digest and local path. Native
    /// generations are never overwritten. The cache stores metadata only,
    /// not decoded schedules or geometry.
    pub(super) fn transition_manifest(&self, entry: &DiskAttempt) -> io::Result<(Manifest, PathBuf)> {
        use std::sync::{Mutex, OnceLock};
        type Cache = std::collections::VecDeque<(PathBuf, String, Manifest)>;
        static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
        let cache = CACHE.get_or_init(|| Mutex::new(Cache::new()));
        let dir = attempt_dir(&self.root, &entry.feed, &entry.attempt);
        {
            let mut c = cache.lock().map_err(|_| invalid("native activation cache poisoned"))?;
            if let Some(i) = c.iter().position(|(p, d, _)| p == &dir && d == &entry.manifest_digest) {
                let item = c.remove(i).ok_or_else(|| invalid("native activation cache invalid"))?;
                let manifest = item.2.clone();
                c.push_back(item);
                return Ok((manifest, dir));
            }
        }
        let generation = self.open_attempt(&entry.feed, &entry.attempt)?;
        if generation.entry != *entry {
            return Err(invalid("native catalog changed during activation"));
        }
        let manifest = generation.manifest;
        let mut c = cache.lock().map_err(|_| invalid("native activation cache poisoned"))?;
        c.push_back((dir.clone(), entry.manifest_digest.clone(), manifest.clone()));
        if c.len() > 256 { c.pop_front(); }
        Ok((manifest, dir))
    }

}

/// The staged transaction owns the feed lock. Dropping an incomplete import
/// removes only its staging directory. A crash after generation rename but
/// before catalog rename leaves an unreferenced immutable directory, never a
/// partially active feed.
pub struct DiskImport {
    root: PathBuf,
    parent: PathBuf,
    stage: PathBuf,
    feed: String,
    chateau: String,
    attempt: String,
    download_digest: Option<String>,
    importer_version: Option<String>,
    _lock: File,
}
impl Drop for DiskImport {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.stage);
    }
}
impl DiskImport {
    pub fn attempt(&self) -> &str { &self.attempt }
    pub fn working_dir(&self) -> &Path { &self.stage }

    /// Compare while holding the feed writer lock and only against the latest
    /// successful import, so failure and changed chateau/version force retry.
    pub fn set_download(&mut self, digest: String, version: String) -> io::Result<bool> {
        let c = catalog(&self.parent, &self.feed)?;
        let unchanged = c.attempts.last().is_some_and(|a| {
            a.chateau == self.chateau && a.download_digest.as_ref() == Some(&digest)
                && a.importer_version.as_ref() == Some(&version)
                && a.service_start.is_some()
        });
        self.download_digest = Some(digest);
        self.importer_version = Some(version);
        Ok(unchanged)
    }

    /// The stage doubles as an isolated GTFS working directory. Retain the
    /// original tables after preprocessing for metadata not yet converted to
    /// a native indexed representation. No caller input is modified.
    pub fn copy_gtfs(&self, input: &Path) -> io::Result<()> {
        for entry in fs::read_dir(input)? {
            let entry = entry?;
            if entry.path().extension().and_then(|s| s.to_str()) != Some("txt") {
                continue;
            }
            if !entry.file_type()?.is_file() {
                return Err(invalid("GTFS tables must be regular files"));
            }
            fs::copy(entry.path(), self.stage.join(entry.file_name()))?;
        }
        for name in ["agency.txt", "routes.txt", "stops.txt", "trips.txt", "stop_times.txt"] {
            if !self.stage.join(name).is_file() {
                return Err(invalid(format!("missing GTFS table {name}")));
            }
        }
        Ok(())
    }

    /// Directly compile normalized GTFS and its existing Maple reduction.
    /// Shapes must be streamed in strictly increasing shape-ID order. No
    /// database connection or source-registry reservation is involved.
    pub fn publish(
        self,
        gtfs: &gtfs_rapide::Gtfs,
        reduction: &ResponseFromReduce,
        shapes: impl Iterator<Item = io::Result<Shape>>,
    ) -> io::Result<DiskAttempt> {
        if reduction.trips_to_itineraries.is_empty() {
            return Err(invalid("refusing to publish an empty reduced schedule"));
        }
        let mut manifest = Manifest {
            trips_retired: false, version: FORMAT, source_id: NO_SQL_SOURCE,
            feed: self.feed.clone(), attempt: self.attempt.clone(), chateau: self.chateau.clone(),
            trips: 0, shapes: 0, calendars: 0, date_services: 0, timings: 0, structures: 0,
            objects: Default::default(),
        };
        let (service_start, service_end) = coverage(gtfs)?;
        write_trips(&self.stage, &mut manifest, reduction)?;
        write_patterns(&self.stage, &manifest, gtfs, reduction)?;
        write_calendars(&self.stage, &mut manifest, gtfs)?;
        write_metadata(&self.stage, &manifest, gtfs, reduction)?;
        let mut writer = Writer::new(&self.stage.join(SHAPES))?;
        let mut bounds = Vec::new();
        for shape in shapes {
            let shape = shape?;
            if shape.onestop_feed_id != self.feed || shape.attempt_id != self.attempt
                || shape.chateau != self.chateau
            {
                return Err(invalid("shape belongs to the wrong generation"));
            }
            let key = shape.shape_id.clone();
            let payload = ShapePayload::from(shape);
            let ordinal = writer.push(&key, &encode(&payload)?)?;
            if let Some(b) = payload.bounds()? {
                bounds.push((b, ordinal));
            }
            manifest.shapes += 1;
        }
        writer.finish()?;
        super::spatial::write(&self.stage.join(SHAPE_TREE), bounds)?;

        // Native ingest currently uses canonical legacy timing rows. These
        // are valid empty V2 objects, as for a legacy-only shadow export, not
        // fabricated native timings. Both stop lookup and trip lookup use
        // the Elias-Fano legacy index in this generation.
        for name in [TIMINGS, STRUCTURES, stops::COLUMNS, stops::MAPPINGS] {
            Writer::new(&self.stage.join(name))?.finish()?;
        }

        // Sync and hash all staged files, including the retained GTFS tables.
        // Verify the exact bytes before acknowledging publication.
        for entry in fs::read_dir(&self.stage)? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                return Err(invalid("unexpected non-file in native generation"));
            }
            let name = entry.file_name().into_string().map_err(|_| invalid("non-UTF8 GTFS filename"))?;
            let file = File::open(entry.path())?;
            file.sync_all()?;
            let mut reader = io::BufReader::new(file);
            let mut hasher = blake3::Hasher::new();
            let mut bytes = 0u64;
            let mut buf = [0u8; 64 * 1024];
            loop {
                let n = reader.read(&mut buf)?;
                if n == 0 { break; }
                bytes += n as u64;
                hasher.update(&buf[..n]);
            }
            manifest.objects.insert(name, ObjectInfo { bytes, blake3: hasher.finalize().to_hex().to_string() });
        }
        let mut file = File::create_new(self.stage.join(MANIFEST))?;
        serde_json::to_writer(&mut file, &manifest).map_err(io::Error::other)?;
        file.flush()?;
        file.sync_all()?;
        let digest = super::verify_generation(&self.stage, &self.feed, &self.attempt, &self.chateau, NO_SQL_SOURCE)?;
        let entry = DiskAttempt {
            feed: self.feed.clone(), chateau: self.chateau.clone(), attempt: self.attempt.clone(),
            published_unix_ms: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                .map_err(io::Error::other)?.as_millis().try_into().map_err(io::Error::other)?,
            feed_start_date: gtfs.feed_info.first().and_then(|f| f.start_date).map(|d| d.to_string()),
            feed_end_date: gtfs.feed_info.first().and_then(|f| f.end_date).map(|d| d.to_string()),
            manifest_digest: digest, trips: manifest.trips, shapes: manifest.shapes,
            service_start: Some(service_start), service_end: Some(service_end),
            download_digest: self.download_digest.clone(), importer_version: self.importer_version.clone(),
        };
        self.commit(entry)
    }

    fn commit(self, entry: DiskAttempt) -> io::Result<DiskAttempt> {
        let mut c = catalog(&self.parent, &self.feed)?;
        c.version = CATALOG_VERSION;
        c.attempts.push(entry.clone());
        let pending = self.parent.join(format!(".catalog-{}.tmp", self.attempt));
        let final_dir = attempt_dir(&self.root, &self.feed, &self.attempt);
        if final_dir.exists() {
            return Err(invalid("native generation already exists"));
        }
        // Prepare the complete catalog before atomically making it visible.
        let mut file = File::create_new(&pending)?;
        serde_json::to_writer(&mut file, &c).map_err(io::Error::other)?;
        file.flush()?;
        file.sync_all()?;
        sync_dir(&self.stage)?;
        fs::rename(&self.stage, &final_dir)?;
        sync_dir(&self.parent)?;
        fs::rename(&pending, self.parent.join(CATALOG))?;
        sync_dir(&self.parent)?;
        Ok(entry)
    }
}

pub struct DiskGeneration {
    dir: PathBuf,
    manifest: Manifest,
    entry: DiskAttempt,
}
impl DiskGeneration {
    pub(super) fn into_manifest(self) -> (Manifest, PathBuf) { (self.manifest, self.dir) }
    pub fn identity(&self) -> &DiskAttempt { &self.entry }
    pub fn trips_by_id(&self, ids: &[&str]) -> io::Result<Vec<CompressedTrip>> {
        records::read_trips(&self.manifest, &self.dir, ids, false, None)
    }
    pub fn trips_by_pattern(&self, ids: &[&str]) -> io::Result<Vec<CompressedTrip>> {
        records::read_trips(&self.manifest, &self.dir, ids, true, None)
    }
    pub fn stop_rows(&self, stop_ids: &[String]) -> io::Result<Vec<(ItineraryPatternRow, Option<ItineraryPatternMeta>)>> {
        stops::read_legacy(&self.manifest, &self.dir, Some(stop_ids), None, Some((None, None, &[], false)))
    }
    pub fn pattern_rows(&self, pattern_ids: &[String]) -> io::Result<Vec<ItineraryPatternRow>> {
        Ok(stops::read_legacy(&self.manifest, &self.dir, None, Some(pattern_ids), None)?
            .into_iter().map(|(row, _)| row).collect())
    }
    pub fn direction_rows(&self, stop_ids: &[String]) -> io::Result<Vec<DirectionPatternRow>> {
        directions::read(&self.manifest, &self.dir, None, Some(stop_ids))
    }
    /// Read one route, stop, agency or direction metadata record. Durable
    /// native DTOs are JSON so they can evolve independently of Diesel.
    pub fn metadata(&self, section: &str, id: &str) -> io::Result<Option<serde_json::Value>> {
        let name = match section {
            "routes" => ROUTES, "stops" => STOPS, "agencies" => AGENCIES,
            "directions" => DIRECTION_META,
            _ => return Err(invalid("unknown native metadata section")),
        };
        let t = super::open_table(&self.manifest, &self.dir, name)?;
        t.get(id)?.map(|bytes| serde_json::from_slice(bytes).map_err(io::Error::other)).transpose()
    }
    pub fn visit_selected_metadata(&self, section: &str, ids: &[String], mut visit: impl FnMut(&str, serde_json::Value) -> io::Result<()>) -> io::Result<()> {
        let name = match section { "routes" => ROUTES, "stops" => STOPS,
            "agencies" => AGENCIES, "directions" => DIRECTION_META,
            _ => return Err(invalid("unknown native metadata section")) };
        let table = super::open_table(&self.manifest, &self.dir, name)?;
        for id in ids {
            if let Some(bytes) = table.get(id)? {
                visit(id, serde_json::from_slice(bytes).map_err(io::Error::other)?)?;
            }
        }
        Ok(())
    }
    /// Sequential metadata traversal, without materializing a feed-sized DTO vector.
    pub fn visit_metadata(&self, section: &str, mut visit: impl FnMut(&str, serde_json::Value) -> io::Result<()>) -> io::Result<()> {
        let name = match section { "routes" => ROUTES, "stops" => STOPS,
            "agencies" => AGENCIES, "directions" => DIRECTION_META,
            _ => return Err(invalid("unknown native metadata section")) };
        let table = super::open_table(&self.manifest, &self.dir, name)?;
        for i in 0..table.len() {
            let (key, bytes) = table.record(i)?;
            visit(key, serde_json::from_slice(bytes).map_err(io::Error::other)?)?;
        }
        Ok(())
    }
    pub fn visit_route_directions(&self, route: &str, mut visit: impl FnMut(&str, serde_json::Value) -> io::Result<()>) -> io::Result<()> {
        if self.manifest.objects.contains_key(ROUTE_DIRECTIONS) {
            let index = super::open_table(&self.manifest, &self.dir, ROUTE_DIRECTIONS)?;
            if let Some(bytes) = index.get(route)? {
                let ids: Vec<String> = serde_json::from_slice(bytes).map_err(io::Error::other)?;
                self.visit_selected_metadata("directions", &ids, visit)?;
            }
            Ok(())
        } else {
            self.visit_metadata("directions", |id, v| {
                if v.get("route_id").and_then(|x| x.as_str()) == Some(route) { visit(id, v)?; }
                Ok(())
            })
        }
    }
    /// Intersect mmap-backed prefix postings, starting from the rarest term.
    /// The candidate budget prevents a single common prefix dominating CPU.
    pub fn search_metadata(&self, section: &str, query: &str, limit: usize, mut visit: impl FnMut(&str, serde_json::Value) -> io::Result<()>) -> io::Result<()> {
        let (index_name, table_name, fields) = match section {
            "routes" => (ROUTE_SEARCH, ROUTES, ["route_id", "short_name", "long_name"]),
            "stops" => (STOP_SEARCH, STOPS, ["stop_id", "name", "code"]),
            _ => return Err(invalid("unknown search section")),
        };
        let terms: BTreeSet<String> = search_words(query).map(|w| w.chars().take(12).collect()).collect();
        if terms.is_empty() || terms.len() > 12 || limit == 0 { return Ok(()); }
        // Older immutable snapshots are readable but must be reimported for
        // indexed full-text search. Never scan millions of stops per request.
        if !self.manifest.objects.contains_key(index_name) { return Ok(()); }
        let index = super::open_table(&self.manifest, &self.dir, index_name)?;
        let table = super::open_table(&self.manifest, &self.dir, table_name)?;
        let mut postings = Vec::new();
        for term in &terms {
            let Some(data) = index.get(term)? else { return Ok(()); };
            postings.push(elias_fano::EliasFano::open(data)?);
        }
        postings.sort_by_key(|p| p.len());
        let mut count = 0;
        for i in 0..postings[0].len().min(50_000) {
            let ordinal = postings[0].get(i)?;
            let mut matches = true;
            for posting in &postings[1..] {
                let (mut lo, mut hi) = (0, posting.len());
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    if posting.get(mid)? < ordinal { lo = mid + 1; } else { hi = mid; }
                }
                if lo == posting.len() || posting.get(lo)? != ordinal { matches = false; break; }
            }
            if !matches { continue; }
            let (id, bytes) = table.record(usize::try_from(ordinal).map_err(io::Error::other)?)?;
            let value: serde_json::Value = serde_json::from_slice(bytes).map_err(io::Error::other)?;
            let words: Vec<_> = fields.iter().filter_map(|f| value.get(f)?.as_str()).flat_map(search_words).collect();
            if !search_words(query).all(|term| words.iter().any(|w| w.starts_with(&term))) { continue; }
            visit(id, value)?;
            count += 1;
            if count == limit { break; }
        }
        Ok(())
    }
    pub fn visit_calendars(&self, mut visit: impl FnMut(Calendar) -> io::Result<()>) -> io::Result<()> {
        let table = super::open_table(&self.manifest, &self.dir, CALENDARS)?;
        for i in 0..table.len() {
            let (key, bytes) = table.record(i)?;
            visit(records::decode::<CalendarPayload>(bytes)?.to_row(key, &self.manifest)?)?;
        }
        Ok(())
    }
    pub fn visit_exceptions(&self, mut visit: impl FnMut(crate::models::CalendarDate) -> io::Result<()>) -> io::Result<()> {
        let table = super::open_table(&self.manifest, &self.dir, DATES)?;
        for i in 0..table.len() {
            let (key, _) = table.record(i)?;
            for date in self.calendar_exceptions(key)? { visit(date)?; }
        }
        Ok(())
    }
    /// Stream active itinerary coverage using pinned table mappings. The stop
    /// headsign dictionary is itinerary-local (legacy indices do not refer to
    /// an arbitrary other itinerary sharing the direction). Old native files
    /// lack this optional dictionary; callers must treat unresolved indices
    /// as exceptional rather than certify them for pruning.
    pub fn visit_coverage_patterns(
        &self,
        ids: &std::collections::HashSet<String>,
        mut visit: impl FnMut(ItineraryPatternMeta, serde_json::Value, Option<serde_json::Value>,
            Option<Vec<Option<String>>>, Vec<ItineraryPatternRow>) -> io::Result<()>,
    ) -> io::Result<()> {
        let metadata = super::open_table(&self.manifest, &self.dir, stops::METADATA)?;
        let routes = super::open_table(&self.manifest, &self.dir, ROUTES)?;
        let directions = super::open_table(&self.manifest, &self.dir, DIRECTION_META)?;
        let legacy = super::open_table(&self.manifest, &self.dir, stops::LEGACY)?;
        let dictionary = if self.manifest.objects.contains_key(ITINERARY_HEADSIGNS) {
            Some(super::open_table(&self.manifest, &self.dir, ITINERARY_HEADSIGNS)?)
        } else { None };
        let json = |bytes: &[u8]| serde_json::from_slice::<serde_json::Value>(bytes).map_err(io::Error::other);
        for id in ids {
            let meta = records::decode::<Metadata>(metadata.get(id)?.ok_or_else(|| invalid("active itinerary metadata missing"))?)?
                .row(&self.manifest, id)?;
            let route = routes.get(meta.route_id.as_str())?.map(json).transpose()?
                .ok_or_else(|| invalid("active itinerary route missing"))?;
            let direction = match meta.direction_pattern_id.as_deref() {
                Some(key) => directions.get(key)?.map(json).transpose()?,
                None => None,
            };
            let headsigns = match &dictionary {
                Some(table) => table.get(id)?.map(|bytes| serde_json::from_slice(bytes).map_err(io::Error::other)).transpose()?,
                None => None,
            };
            let rows = records::decode::<Vec<LegacyRow>>(legacy.get(id)?.ok_or_else(|| invalid("active itinerary stop rows missing"))?)?;
            if rows.len() != usize::try_from(meta.row_count).map_err(io::Error::other)? {
                return Err(invalid("active itinerary coverage row count differs"));
            }
            visit(meta, route, direction, headsigns,
                rows.into_iter().map(|row| row.row(&self.manifest, id)).collect())?;
        }
        Ok(())
    }
    pub fn pattern_metadata(&self, id: &str) -> io::Result<Option<ItineraryPatternMeta>> {
        let table = super::open_table(&self.manifest, &self.dir, stops::METADATA)?;
        table.get(id)?.map(|bytes| records::decode::<stops::Metadata>(bytes)?.row(&self.manifest, id)).transpose()
    }
    pub fn visit_pattern_metadata(&self, mut visit: impl FnMut(ItineraryPatternMeta) -> io::Result<()>) -> io::Result<()> {
        let table = super::open_table(&self.manifest, &self.dir, stops::METADATA)?;
        for i in 0..table.len() {
            let (key, bytes) = table.record(i)?;
            visit(records::decode::<stops::Metadata>(bytes)?.row(&self.manifest, key)?)?;
        }
        Ok(())
    }
    pub fn visit_transfers(&self, mut visit: impl FnMut(BTreeMap<String, String>) -> io::Result<()>) -> io::Result<()> {
        let table = super::open_table(&self.manifest, &self.dir, TRANSFERS)?;
        for i in 0..table.len() {
            let (_, bytes) = table.record(i)?;
            let rows: Vec<BTreeMap<String, String>> = serde_json::from_slice(bytes).map_err(io::Error::other)?;
            for row in rows { visit(row)?; }
        }
        Ok(())
    }
    pub fn visit_stops(&self, bounds: super::Bounds, mut visit: impl FnMut(serde_json::Value) -> io::Result<()>) -> io::Result<()> {
        let table = super::open_table(&self.manifest, &self.dir, STOPS)?;
        let tree = super::spatial::Tree::open(&self.dir.join(STOP_TREE))?;
        tree.visit(bounds, |ordinal| {
            let (_, bytes) = table.record(usize::try_from(ordinal).map_err(io::Error::other)?)?;
            visit(serde_json::from_slice(bytes).map_err(io::Error::other)?)
        })
    }
    pub fn transfers_from(&self, stop_id: &str) -> io::Result<Vec<BTreeMap<String, String>>> {
        let table = super::open_table(&self.manifest, &self.dir, TRANSFERS)?;
        table.get(stop_id)?.map(|bytes| serde_json::from_slice(bytes).map_err(io::Error::other))
            .transpose().map(|value| value.unwrap_or_default())
    }
    pub fn calendar(&self, service_id: &str) -> io::Result<Option<Calendar>> {
        let table = super::open_table(&self.manifest, &self.dir, CALENDARS)?;
        table.get(service_id)?.map(|bytes| {
            records::decode::<CalendarPayload>(bytes)?.to_row(service_id, &self.manifest)
        }).transpose()
    }
    pub fn calendar_exceptions(&self, service_id: &str) -> io::Result<Vec<crate::models::CalendarDate>> {
        let table = super::open_table(&self.manifest, &self.dir, DATES)?;
        let Some(bytes) = table.get(service_id)? else { return Ok(Vec::new()); };
        records::decode::<DatePayload>(bytes)?.into_iter().map(|(date, exception_type)| {
            Ok(crate::models::CalendarDate {
                onestop_feed_id: self.manifest.feed.clone(), attempt_id: self.manifest.attempt.clone(),
                chateau: self.manifest.chateau.clone(), service_id: service_id.to_owned(),
                gtfs_date: date.parse().map_err(io::Error::other)?, exception_type,
            })
        }).collect()
    }
    pub fn visit_shapes(&self, bounds: super::Bounds, mut visit: impl FnMut(Shape) -> io::Result<()>) -> io::Result<()> {
        let shapes = super::open_table(&self.manifest, &self.dir, SHAPES)?;
        let tree = super::spatial::Tree::open(&self.dir.join(SHAPE_TREE))?;
        tree.visit(bounds, |ordinal| {
            let (key, bytes) = shapes.record(usize::try_from(ordinal).map_err(io::Error::other)?)?;
            visit(records::decode::<ShapePayload>(bytes)?.to_row(key, &self.manifest)?)
        })
    }
    /// Exact indexed native geometry lookup for journey HTTP hydration.
    pub fn shape(&self, id: &str) -> io::Result<Option<Shape>> {
        let table = super::open_table(&self.manifest, &self.dir, SHAPES)?;
        if table.len() as u64 != self.manifest.shapes { return Err(invalid("shape count mismatch")); }
        table.get(id)?.map(|bytes| records::decode::<ShapePayload>(bytes)?.to_row(id,&self.manifest)).transpose()
    }
    pub fn shapes(&self, mut visit: impl FnMut(Shape) -> io::Result<()>) -> io::Result<()> {
        let table = super::open_table(&self.manifest, &self.dir, SHAPES)?;
        if table.len() as u64 != self.manifest.shapes { return Err(invalid("shape count mismatch")); }
        for i in 0..table.len() {
            let (key, bytes) = table.record(i)?;
            visit(records::decode::<ShapePayload>(bytes)?.to_row(key, &self.manifest)?)?;
        }
        Ok(())
    }
}

fn write_trips(dir: &Path, m: &mut Manifest, r: &ResponseFromReduce) -> io::Result<()> {
    let mut writer = Writer::new(&dir.join(TRIPS))?;
    let mut postings = BTreeMap::<String, Vec<u64>>::new();
    let mut starts = BTreeMap::<String, Vec<(u32, u64)>>::new();
    let mut blocks = BTreeMap::<String, Vec<u64>>::new();
    let mut short_names = BTreeMap::<String, Vec<u64>>::new();
    let mut suffixes = BTreeMap::<String, Vec<u64>>::new();
    // Sort lightweight references only, not decoded trip DTOs.
    let mut trips: Vec<_> = r.itineraries_to_trips.iter()
        .flat_map(|(pattern, trips)| trips.iter().map(move |t| (*pattern, t))).collect();
    trips.sort_unstable_by(|a, b| a.1.trip_id.cmp(&b.1.trip_id));
    let regex = regex::RegexBuilder::new(r"^(train)").case_insensitive(true).build().map_err(io::Error::other)?;
    for (pattern, t) in trips {
        let key = encode_pattern_id(pattern);
        let itin = r.itineraries.get(&pattern).ok_or_else(|| invalid("missing trip itinerary"))?;
        let trip = CompressedTrip {
            chateau: m.chateau.clone(), trip_id: t.trip_id.to_string(), service_id: t.service_id.clone(),
            itinerary_pattern_id: key.clone(), direction_id: itin.direction_id, start_time: t.start_time,
            trip_short_name: t.trip_short_name.as_ref().map(|s| CompactString::from(regex.replace(s.as_str(), "").to_string())),
            block_id: t.block_id.clone(), wheelchair_accessible: t.wheelchair_accessible,
            bikes_allowed: t.bikes_allowed, has_frequencies: !t.frequencies.is_empty(),
            route_id: crate::route_id_transform(&m.feed, t.route_id.clone()),
            frequencies: (!t.frequencies.is_empty()).then(|| frequencies_to_protobuf(&t.frequencies).encode_to_vec()),
        };
        let trip_id = trip.trip_id.clone();
        let payload=TripPayload::from(trip);
        let ordinal = writer.push(&trip_id, &encode(&payload)?)?;
        if m.chateau=="sncf" { if let Some(name)=&payload.trip_short_name { short_names.entry(name.to_string()).or_default().push(ordinal); } }
        if m.chateau=="nyct" { suffixes.entry(trip_id.split_once('_').map_or(trip_id.as_str(),|(_,s)|s).to_owned()).or_default().push(ordinal); }
        if let Some(block) = &t.block_id { blocks.entry(block.clone()).or_default().push(ordinal); }
        postings.entry(key.clone()).or_default().push(ordinal);
        starts.entry(key).or_default().push((t.start_time, ordinal));
        m.trips += 1;
    }
    if m.trips != r.trips_to_itineraries.len() as u64 { return Err(invalid("incomplete trip reduction")); }
    writer.finish()?;
    let mut writer = Writer::new(&dir.join(POSTINGS))?;
    for (key, ordinals) in postings { writer.push(&key, &elias_fano::encode(&ordinals)?)?; }
    writer.finish()?;
    let mut writer = Writer::new(&dir.join(super::BLOCKS))?;
    for (key, ordinals) in blocks { writer.push(&key, &elias_fano::encode(&ordinals)?)?; }
    writer.finish()?;
    for (enabled,name,entries) in [(m.chateau=="sncf",super::SHORT_NAMES,short_names),(m.chateau=="nyct",super::NYCT_SUFFIXES,suffixes)] {
        if enabled { let mut w=Writer::new(&dir.join(name))?; for (key,ordinals) in entries { w.push(&key,&elias_fano::encode(&ordinals)?)?; } w.finish()?; }
    }
    let mut writer = Writer::new(&dir.join(STARTS))?;
    for (key, mut entries) in starts {
        writer.push(&key, &super::departure_index::encode(&mut entries)?)?;
    }
    writer.finish()
}

fn write_patterns(dir: &Path, m: &Manifest, gtfs: &gtfs_rapide::Gtfs, r: &ResponseFromReduce) -> io::Result<()> {
    let mut legacy = Writer::new(&dir.join(stops::LEGACY))?;
    let mut meta = Writer::new(&dir.join(stops::METADATA))?;
    let mut headsigns = Writer::new(&dir.join(ITINERARY_HEADSIGNS))?;
    let mut postings = BTreeMap::new();
    let itins: BTreeMap<_, _> = r.itineraries.iter().map(|(&id, i)| (encode_pattern_id(id), i)).collect();
    for (id, itin) in itins {
        let headsign = match m.chateau.as_str() {
            "santacruzmetro" => itin.stop_headsigns_unique_list.as_ref().map(|h| h.join(","))
                .or_else(|| itin.stop_sequences.last().and_then(|s| s.stop_headsign.clone())),
            "montebellobuslines" => itin.stop_sequences.last()
                .and_then(|s| gtfs.stops.get(s.stop_id.as_str())).and_then(|s| s.name.clone()),
            _ => itin.trip_headsign.as_ref().map(|s| s.replace(" - Funded in part by/SB County Measure A", "")),
        };
        let metadata = ItineraryPatternMeta {
            onestop_feed_id: m.feed.clone(), attempt_id: m.attempt.clone(), chateau: m.chateau.clone(),
            itinerary_pattern_id: id.clone(), trip_ids: vec![], timezone: itin.timezone.clone(),
            trip_headsign: headsign, trip_headsign_translations: None, shape_id: itin.shape_id.clone(),
            route_id: CompactString::from(crate::route_id_transform(&m.feed, itin.route_id.to_string())), direction_pattern_id: Some(encode_pattern_id(itin.direction_pattern_id)),
            row_count: i32::try_from(itin.stop_sequences.len()).map_err(io::Error::other)?,
        };
        meta.push(&id, &encode(&Metadata::from(MetadataRow { metadata, route_type: Some(itin.route_type) }))?)?;
        if let Some(values) = &itin.stop_headsigns_unique_list {
            headsigns.push(&id, &serde_json::to_vec(values).map_err(io::Error::other)?)?;
        }
        let mut rows = Vec::with_capacity(itin.stop_sequences.len());
        for (idx, stop) in itin.stop_sequences.iter().enumerate() {
            rows.push(LegacyRow::from(ItineraryPatternRow {
                onestop_feed_id: m.feed.clone(), attempt_id: m.attempt.clone(), chateau: m.chateau.clone(),
                itinerary_pattern_id: id.clone(), stop_sequence: i32::try_from(idx).map_err(io::Error::other)?,
                stop_id: stop.stop_id.clone(), gtfs_stop_sequence: stop.gtfs_stop_sequence,
                arrival_time_since_start: stop.arrival_time_since_start, departure_time_since_start: stop.departure_time_since_start,
                interpolated_time_since_start: stop.interpolated_time_since_start, timepoint: Some(stop.timepoint),
                stop_headsign_idx: stop.stop_headsign.as_ref().and_then(|h|
                    itin.stop_headsigns_unique_list.as_ref()?.iter().position(|s| s == h))
                    .map(i16::try_from).transpose().map_err(io::Error::other)?,
                pickup_type: stop.pickup_type, drop_off_type: stop.drop_off_type,
            }));
        }
        stops::flush_legacy(&mut legacy, &id, &rows, &mut postings)?;
    }
    legacy.finish()?;
    meta.finish()?;
    headsigns.finish()?;
    let mut writer = Writer::new(&dir.join(stops::LEGACY_STOPS))?;
    for (key, ordinals) in postings { writer.push(&key, &elias_fano::encode(&ordinals)?)?; }
    writer.finish()?;

    let mut writer = Writer::new(&dir.join(directions::DIRECTIONS))?;
    let mut meta = Writer::new(&dir.join(DIRECTION_META))?;
    let mut postings = BTreeMap::new();
    let mut route_directions = BTreeMap::<String, Vec<String>>::new();
    let dirs: BTreeMap<_, _> = r.direction_patterns.iter()
        .map(|(&id, d)| (encode_pattern_id(id), (id, d))).collect();
    for (key, (id, d)) in dirs {
        let itin_id = r.direction_pattern_id_to_itineraries.get(&id).and_then(|v| v.iter().min())
            .ok_or_else(|| invalid("direction has no itinerary"))?;
        let itin = r.itineraries.get(itin_id).ok_or_else(|| invalid("direction itinerary missing"))?;
        let mut rows = Vec::with_capacity(itin.stop_sequences.len());
        for (idx, stop) in itin.stop_sequences.iter().enumerate() {
            rows.push(directions::Row::from(DirectionPatternRow {
                onestop_feed_id: m.feed.clone(), attempt_id: m.attempt.clone(), chateau: m.chateau.clone(),
                direction_pattern_id: key.clone(), stop_sequence: u32::try_from(idx).map_err(io::Error::other)?,
                stop_id: stop.stop_id.clone(), arrival_time_since_start: stop.arrival_time_since_start,
                departure_time_since_start: stop.departure_time_since_start, interpolated_time_since_start: stop.interpolated_time_since_start,
                stop_headsign_idx: stop.stop_headsign.as_ref().and_then(|h|
                    d.stop_headsigns_unique_list.as_ref()?.iter().position(|s| s == h))
                    .map(i16::try_from).transpose().map_err(io::Error::other)?,
            }));
        }
        directions::flush(&mut writer, &key, &rows, &mut postings)?;
        let headsign = match m.chateau.as_str() {
            "santacruzmetro" => d.stop_headsigns_unique_list.as_ref().map(|h| h.join(","))
                .or_else(|| itin.stop_sequences.last().and_then(|s| s.stop_headsign.clone())),
            "montebellobuslines" => itin.stop_sequences.last()
                .and_then(|s| gtfs.stops.get(s.stop_id.as_str())).and_then(|s| s.name.clone()),
            _ => d.headsign_or_destination.clone(),
        };
        route_directions.entry(crate::route_id_transform(&m.feed, itin.route_id.to_string())).or_default().push(key.clone());
        meta.push(&key, &serde_json::to_vec(&serde_json::json!({
            "direction_pattern_id": key, "headsign_or_destination": headsign.unwrap_or_default(),
            "gtfs_shape_id": d.gtfs_shape_id.as_deref().unwrap_or(&key),
            "fake_shape": d.gtfs_shape_id.is_none(), "route_id": crate::route_id_transform(&m.feed, itin.route_id.to_string()),
            "route_type": itin.route_type, "direction_id": itin.direction_id,
            "direction_pattern_id_parents": encode_pattern_id(d.direction_pattern_id_with_parents),
            "stop_headsigns_unique_list": d.stop_headsigns_unique_list, "row_count": rows.len(),
        })).map_err(io::Error::other)?)?;
    }
    writer.finish()?;
    meta.finish()?;
    let mut index = Writer::new(&dir.join(ROUTE_DIRECTIONS))?;
    for (id, dirs) in route_directions { index.push(&id, &serde_json::to_vec(&dirs).map_err(io::Error::other)?)?; }
    index.finish()?;
    let mut writer = Writer::new(&dir.join(directions::STOP_DIRECTIONS))?;
    for (key, ordinals) in postings { writer.push(&key, &elias_fano::encode(&ordinals)?)?; }
    writer.finish()
}

fn write_calendars(dir: &Path, m: &mut Manifest, gtfs: &gtfs_rapide::Gtfs) -> io::Result<()> {
    let mut writer = Writer::new(&dir.join(CALENDARS))?;
    let calendars: BTreeMap<_, _> = gtfs.calendar.values().map(|c| (c.id.to_string(), c)).collect();
    for (key, c) in calendars {
        let row = Calendar {
            onestop_feed_id: m.feed.clone(), attempt_id: m.attempt.clone(), chateau: m.chateau.clone(),
            service_id: c.id.to_string(), monday: c.monday, tuesday: c.tuesday, wednesday: c.wednesday,
            thursday: c.thursday, friday: c.friday, saturday: c.saturday, sunday: c.sunday,
            gtfs_start_date: c.start_date, gtfs_end_date: c.end_date,
        };
        writer.push(&key, &encode(&CalendarPayload::from(row))?)?;
        m.calendars += 1;
    }
    writer.finish()?;
    let mut writer = Writer::new(&dir.join(DATES))?;
    let dates: BTreeMap<_, _> = gtfs.calendar_dates.iter().map(|(key, dates)| (key.to_string(), dates)).collect();
    for (service_id, exceptions) in dates {
        let mut group = DatePayload::new();
        for d in exceptions {
            if d.service_id != service_id {
                return Err(invalid("calendar exception belongs to wrong service"));
            }
            group.push((d.date.to_string(), match d.exception_type {
                gtfs_rapide::Exception::Added => 1, gtfs_rapide::Exception::Deleted => 2,
            }));
        }
        group.sort_unstable();
        group.dedup();
        if !group.is_empty() {
            writer.push(&service_id, &encode(&group)?)?;
            m.date_services += 1;
        }
    }
    writer.finish()
}

fn search_words(text: &str) -> impl Iterator<Item=String> + '_ {
    text.split(|c: char| !c.is_alphanumeric()).filter(|s| !s.is_empty()).map(str::to_lowercase)
}
fn search_prefixes(text: &str, keys: &mut BTreeSet<String>) {
    for word in search_words(text) {
        let mut prefix = String::new();
        for c in word.chars().take(12) {
            prefix.push(c);
            keys.insert(prefix.clone());
        }
    }
}
fn index_search(postings: &mut BTreeMap<String, Vec<u64>>, ordinal: u64, names: &[&str]) {
    let mut keys = BTreeSet::new();
    for name in names { search_prefixes(name, &mut keys); }
    for key in keys { postings.entry(key).or_default().push(ordinal); }
}
fn write_search_index(dir: &Path, file: &str, postings: BTreeMap<String, Vec<u64>>) -> io::Result<()> {
    let mut writer = Writer::new(&dir.join(file))?;
    for (word, ordinals) in postings { writer.push(&word, &elias_fano::encode(&ordinals)?)?; }
    writer.finish()
}

fn write_metadata(dir: &Path, m: &Manifest, gtfs: &gtfs_rapide::Gtfs, reduction: &ResponseFromReduce) -> io::Result<()> {
    let json = |value: serde_json::Value| serde_json::to_vec(&value).map_err(io::Error::other);
    let mut writer = Writer::new(&dir.join(ROUTES))?;
    let routes: BTreeMap<_, _> = gtfs.routes.iter()
        .map(|(id, route)| (crate::route_id_transform(&m.feed, id.to_string()), route)).collect();
    let mut route_shapes = BTreeMap::<String, BTreeSet<String>>::new();
    for itinerary in reduction.itineraries.values() {
        if let Some(shape) = &itinerary.shape_id {
            route_shapes.entry(crate::route_id_transform(&m.feed, itinerary.route_id.to_string()))
                .or_default().insert(shape.clone());
        }
    }
    let mut route_search = BTreeMap::new();
    for (id, route) in routes {
        let ordinal = writer.push(&id, &json(serde_json::json!({
            "route_id": id, "agency_id": route.agency_id, "short_name": route.short_name,
            "long_name": route.long_name, "description": route.desc, "url": route.url,
            "route_type": crate::enum_to_int::route_type_to_int(&route.route_type),
            "order": route.order,
            "color": route.color.as_ref().map(|rgb| format!("#{:02x}{:02x}{:02x}", rgb.r, rgb.g, rgb.b)),
            "text_color": route.text_color.as_ref().map(|rgb| format!("#{:02x}{:02x}{:02x}", rgb.r, rgb.g, rgb.b)),
            "shapes": route_shapes.get(&id),
        }))?)?;
        index_search(&mut route_search, ordinal, &[&id, route.short_name.as_deref().unwrap_or(""), route.long_name.as_deref().unwrap_or("")]);
    }
    writer.finish()?;
    write_search_index(dir, ROUTE_SEARCH, route_search)?;
    let mut writer = Writer::new(&dir.join(STOPS))?;
    let mut stop_routes = BTreeMap::<String, BTreeSet<String>>::new();
    for itinerary in reduction.itineraries.values() {
        let route = crate::route_id_transform(&m.feed, itinerary.route_id.to_string());
        for stop in &itinerary.stop_sequences {
            stop_routes.entry(stop.stop_id.to_string()).or_default().insert(route.clone());
        }
    }
    let route_types: BTreeMap<_, _> = gtfs.routes.iter().map(|(id, route)|
        (crate::route_id_transform(&m.feed, id.to_string()), crate::enum_to_int::route_type_to_int(&route.route_type))).collect();
    let mut children = BTreeMap::<String, BTreeSet<String>>::new();
    for (id, stop) in &gtfs.stops {
        if let Some(parent) = &stop.parent_station {
            children.entry(parent.to_string()).or_default().insert(id.to_string());
        }
    }
    let stops: BTreeMap<_, _> = gtfs.stops.iter().collect();
    let mut bounds = Vec::new();
    let mut stop_search = BTreeMap::new();
    for (id, stop) in stops {
        let types = |stop_id: &str| stop_routes.get(stop_id).into_iter().flatten()
            .filter_map(|route| route_types.get(route).copied()).collect::<BTreeSet<_>>();
        let child_types: BTreeSet<_> = children.get(id.as_str()).into_iter().flatten()
            .flat_map(|child| types(child)).collect();
        let ordinal = writer.push(id.as_str(), &json(serde_json::json!({
            "stop_id": id, "name": stop.name, "latitude": stop.latitude,
            "longitude": stop.longitude, "parent_station": stop.parent_station,
            "code": stop.code, "description": stop.description, "zone_id": stop.zone_id,
            "url": stop.url, "platform_code": stop.platform_code, "timezone": stop.timezone,
            "location_type": crate::enum_to_int::location_type_conversion(&stop.location_type),
            "routes": stop_routes.get(id.as_str()),
            "route_types": types(id.as_str()), "children": children.get(id.as_str()),
            "children_route_types": child_types,
            "wheelchair_boarding": crate::enum_to_int::availability_to_int(&stop.wheelchair_boarding),
        }))?)?;
        index_search(&mut stop_search, ordinal, &[id.as_str(), stop.name.as_deref().unwrap_or(""), stop.code.as_deref().unwrap_or("")]);
        if let Some((lon, lat)) = stop.longitude.zip(stop.latitude) {
            if lon.is_finite() && lat.is_finite() && lon.abs() <= 180. && lat.abs() <= 90. {
                bounds.push((super::Bounds::new(lon, lat, lon, lat)?, ordinal));
            }
        }
    }
    writer.finish()?;
    super::spatial::write(&dir.join(STOP_TREE), bounds)?;
    write_search_index(dir, STOP_SEARCH, stop_search)?;
    write_transfers(dir)?;
    let mut writer = Writer::new(&dir.join(AGENCIES))?;
    let mut agencies = BTreeMap::new();
    for agency in &gtfs.agencies {
        agencies.entry(agency.id.clone().unwrap_or_default()).or_insert(agency);
    }
    for (id, agency) in agencies {
        writer.push(&id, &json(serde_json::json!({
            "agency_id": id, "name": agency.name, "timezone": agency.timezone,
            "url": agency.url, "language": agency.lang, "phone": agency.phone,
            "fare_url": agency.fare_url,
        }))?)?;
    }
    writer.finish()
}

/// Group retained raw transfer rows by from_stop_id. Keep all columns, even
/// provider-specific ones, rather than discarding route/trip restrictions.
fn write_transfers(dir: &Path) -> io::Result<()> {
    let mut writer = Writer::new(&dir.join(TRANSFERS))?;
    let input = dir.join("transfers.txt");
    if input.is_file() {
        let mut reader = csv::Reader::from_path(input).map_err(io::Error::other)?;
        let headers = reader.headers().map_err(io::Error::other)?.clone();
        let from = headers.iter().position(|h| h == "from_stop_id")
            .ok_or_else(|| invalid("transfers.txt has no from_stop_id"))?;
        let mut groups = BTreeMap::<String, Vec<BTreeMap<String, String>>>::new();
        for record in reader.records() {
            let row = record.map_err(io::Error::other)?;
            let key = row.get(from).ok_or_else(|| invalid("invalid transfer record"))?;
            groups.entry(key.to_owned()).or_default().push(headers.iter().zip(row.iter())
                .map(|(k,v)| (k.to_owned(), v.to_owned())).collect());
        }
        for (key, rows) in groups {
            writer.push(&key, &serde_json::to_vec(&rows).map_err(io::Error::other)?)?;
        }
    }
    writer.finish()
}

#[cfg(test)]
mod catalog_tests {
    use super::*;
    fn entry(start: &str, end: &str) -> DiskAttempt {
        DiskAttempt {
            feed: "fixture".into(), chateau: "fixture".into(),
            attempt: uuid::Uuid::new_v4().to_string(), published_unix_ms: 0,
            feed_start_date: None, feed_end_date: None, manifest_digest: "fixture".into(),
            trips: 1, shapes: 0, service_start: Some(start.parse().unwrap()),
            service_end: Some(end.parse().unwrap()), download_digest: None, importer_version: None,
        }
    }
    #[test]
    fn future_import_truncates_older_ownership_without_reviving_expired_schedule() {
        let old = entry("2026-12-01", "2027-12-31");
        let new = entry("2027-01-01", "2027-02-01");
        let ranges = ownership(&[old.clone(), new.clone()]);
        assert_eq!(ranges.len(), 2);
        assert_eq!(ranges[0].attempt, old);
        assert_eq!(ranges[0].end.to_string(), "2026-12-31");
        assert_eq!(ranges[1].attempt, new);
        assert_eq!(ranges[1].end.to_string(), "2027-02-01");
    }
    #[test]
    fn newer_overlapping_import_replaces_same_date_range() {
        let a = entry("2026-12-01", "2027-12-31");
        let b = entry("2026-12-01", "2028-01-01");
        let ranges = ownership(&[a, b.clone()]);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].attempt, b);
    }
    #[test]
    fn native_search_and_selected_routes_use_mapped_metadata() {
        let dir = std::env::temp_dir().join(format!("maple-discovery-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let entry = entry("2026-12-01", "2027-01-01");
        let mut manifest = Manifest { trips_retired: false, version: FORMAT, source_id: NO_SQL_SOURCE, feed: entry.feed.clone(),
            attempt: entry.attempt.clone(), chateau: entry.chateau.clone(), trips: 0, shapes: 0,
            calendars: 0, date_services: 0, timings: 0, structures: 0, objects: Default::default() };
        let mut writer = Writer::new(&dir.join(ROUTES)).unwrap();
        let mut postings = BTreeMap::new();
        for (id,name) in [("a","Central Station"),("b","Central Park"),("c","East Station")] {
            let v = serde_json::json!({"route_id":id,"long_name":name,"route_type":3});
            let ordinal = writer.push(id,&serde_json::to_vec(&v).unwrap()).unwrap();
            index_search(&mut postings,ordinal,&[id,name]);
        }
        writer.finish().unwrap();
        write_search_index(&dir,ROUTE_SEARCH,postings).unwrap();
        for name in [ROUTES,ROUTE_SEARCH] {
            manifest.objects.insert(name.into(),ObjectInfo { bytes:fs::metadata(dir.join(name)).unwrap().len(),blake3:String::new() });
        }
        let generation = DiskGeneration { dir:dir.clone(),manifest,entry };
        let mut hits = Vec::new();
        generation.search_metadata("routes","centr stat",10,|id,_| { hits.push(id.to_owned()); Ok(()) }).unwrap();
        assert_eq!(hits,vec!["a"]);
        let mut selected = Vec::new();
        generation.visit_selected_metadata("routes",&["b".into(),"missing".into()],|id,_| { selected.push(id.to_owned()); Ok(()) }).unwrap();
        assert_eq!(selected,vec!["b"]);
        fs::remove_dir_all(dir).unwrap();
    }

}
