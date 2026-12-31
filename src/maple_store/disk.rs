//! Native, database-independent Maple import store.
//!
//! This catalog is intentionally disjoint from the transitional SQL catalog.
//! A source is identified by (feed, UUID attempt), never by an allocated SQL
//! source ID. No generation is retired automatically during this phase.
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
const CATALOG_VERSION: u32 = 1;
// Zero is the historical table format's reserved "not registered in SQL"
// sentinel, NOT a source ID. Native generations are never discoverable by the
// SQL-authoritative readers. The UUID is their permanent source identity.
const NO_SQL_SOURCE: i32 = 0;
const ROUTES: &str = "routes.native.bin";
const STOPS: &str = "stops.native.bin";
const AGENCIES: &str = "agencies.native.bin";
const DIRECTION_META: &str = "direction_metadata.native.bin";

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
}
#[derive(Debug, Serialize, Deserialize)]
struct Catalog {
    version: u32,
    feed: String,
    // Publication order, not service-date ownership. Overlapping and future
    // timetables are retained until a date-aware retirement policy is ready.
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
    if c.version != CATALOG_VERSION || c.feed != feed || unique.len() != c.attempts.len()
        || c.attempts.iter().any(|a| a.feed != feed || uuid::Uuid::parse_str(&a.attempt).is_err())
    {
        return Err(invalid("invalid native Maple catalog identity"));
    }
    Ok(c)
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
            chateau: chateau.to_owned(), attempt, _lock: lock,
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
        Ok(DiskGeneration { dir, manifest, entry })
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
            version: FORMAT, source_id: NO_SQL_SOURCE,
            feed: self.feed.clone(), attempt: self.attempt.clone(), chateau: self.chateau.clone(),
            trips: 0, shapes: 0, calendars: 0, date_services: 0, timings: 0, structures: 0,
            objects: Default::default(),
        };
        write_trips(&self.stage, &mut manifest, reduction)?;
        write_patterns(&self.stage, &manifest, gtfs, reduction)?;
        write_calendars(&self.stage, &mut manifest, gtfs)?;
        write_metadata(&self.stage, &manifest, gtfs)?;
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
        };
        self.commit(entry)
    }

    fn commit(self, entry: DiskAttempt) -> io::Result<DiskAttempt> {
        let mut c = catalog(&self.parent, &self.feed)?;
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
        let ordinal = writer.push(&trip_id, &encode(&TripPayload::from(trip))?)?;
        postings.entry(key.clone()).or_default().push(ordinal);
        starts.entry(key).or_default().push((t.start_time, ordinal));
        m.trips += 1;
    }
    if m.trips != r.trips_to_itineraries.len() as u64 { return Err(invalid("incomplete trip reduction")); }
    writer.finish()?;
    let mut writer = Writer::new(&dir.join(POSTINGS))?;
    for (key, ordinals) in postings { writer.push(&key, &elias_fano::encode(&ordinals)?)?; }
    writer.finish()?;
    let mut writer = Writer::new(&dir.join(STARTS))?;
    for (key, mut entries) in starts {
        writer.push(&key, &super::departure_index::encode(&mut entries)?)?;
    }
    writer.finish()
}

fn write_patterns(dir: &Path, m: &Manifest, gtfs: &gtfs_rapide::Gtfs, r: &ResponseFromReduce) -> io::Result<()> {
    let mut legacy = Writer::new(&dir.join(stops::LEGACY))?;
    let mut meta = Writer::new(&dir.join(stops::METADATA))?;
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
            route_id: itin.route_id.clone(), direction_pattern_id: Some(encode_pattern_id(itin.direction_pattern_id)),
            row_count: i32::try_from(itin.stop_sequences.len()).map_err(io::Error::other)?,
        };
        meta.push(&id, &encode(&Metadata::from(MetadataRow { metadata, route_type: Some(itin.route_type) }))?)?;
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
    let mut writer = Writer::new(&dir.join(stops::LEGACY_STOPS))?;
    for (key, ordinals) in postings { writer.push(&key, &elias_fano::encode(&ordinals)?)?; }
    writer.finish()?;

    let mut writer = Writer::new(&dir.join(directions::DIRECTIONS))?;
    let mut meta = Writer::new(&dir.join(DIRECTION_META))?;
    let mut postings = BTreeMap::new();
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
        meta.push(&key, &serde_json::to_vec(&serde_json::json!({
            "direction_pattern_id": key, "headsign_or_destination": headsign.unwrap_or_default(),
            "gtfs_shape_id": d.gtfs_shape_id.as_deref().unwrap_or(&key),
            "fake_shape": d.gtfs_shape_id.is_none(), "route_id": itin.route_id,
            "route_type": itin.route_type, "direction_id": itin.direction_id,
            "direction_pattern_id_parents": encode_pattern_id(d.direction_pattern_id_with_parents),
            "stop_headsigns_unique_list": itin.stop_headsigns_unique_list, "row_count": rows.len(),
        })).map_err(io::Error::other)?)?;
    }
    writer.finish()?;
    meta.finish()?;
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
            if d.service_id.to_string() != service_id {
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

fn write_metadata(dir: &Path, m: &Manifest, gtfs: &gtfs_rapide::Gtfs) -> io::Result<()> {
    let json = |value: serde_json::Value| serde_json::to_vec(&value).map_err(io::Error::other);
    let mut writer = Writer::new(&dir.join(ROUTES))?;
    let routes: BTreeMap<_, _> = gtfs.routes.iter()
        .map(|(id, route)| (crate::route_id_transform(&m.feed, id.to_string()), route)).collect();
    for (id, route) in routes {
        writer.push(&id, &json(serde_json::json!({
            "route_id": id, "agency_id": route.agency_id, "short_name": route.short_name,
            "long_name": route.long_name, "description": route.desc, "url": route.url,
            "route_type": crate::enum_to_int::route_type_to_int(&route.route_type),
            "order": route.order,
        }))?)?;
    }
    writer.finish()?;
    let mut writer = Writer::new(&dir.join(STOPS))?;
    let stops: BTreeMap<_, _> = gtfs.stops.iter().collect();
    for (id, stop) in stops {
        writer.push(id.as_str(), &json(serde_json::json!({
            "stop_id": id, "name": stop.name, "latitude": stop.latitude,
            "longitude": stop.longitude, "parent_station": stop.parent_station,
        }))?)?;
    }
    writer.finish()?;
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
