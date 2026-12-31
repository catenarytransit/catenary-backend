use super::records::{CalendarPayload, DatePayload, ShapePayload, TripPayload, encode};
use super::timing::{StopPayload, TimingPayload, encode_stops};
use super::{
    CALENDARS, DATES, FORMAT, MANIFEST, Manifest, POSTINGS, SHAPE_TREE, SHAPES, STRUCTURES,
    TIMINGS, TRIPS, attempt_dir, elias_fano, feed_dir, read_manifest, root, table::Writer,
};
use crate::models::{Calendar, CalendarDate, CompressedTrip, MapleV2Stop, MapleV2TripMajor, Shape};
use crate::schema::gtfs::{
    calendar as c, calendar_dates as cd, maple_v2_trip_major as tm, shapes as sh,
    trips_compressed as tc,
};
use diesel::{dsl::sql, prelude::*, sql_types::Text};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use futures::TryStreamExt;
use std::{
    collections::{BTreeMap, HashSet},
    error::Error,
    fs::{self, File},
    io::Write,
    path::Path,
};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

/// Called while Maple holds its feed advisory lock, after a successful
/// production assignment. No active SQL rows are removed by this shadow export.
pub async fn export_attempt(
    conn: &mut AsyncPgConnection,
    feed: &str,
    attempt: &str,
    chateau: &str,
) -> Result<()> {
    let Some(root) = root() else { return Ok(()) };
    let source_id = crate::source_writers::require(conn, feed, attempt).await?;
    let final_dir = attempt_dir(&root, feed, attempt);
    let parent = feed_dir(&root, feed);
    fs::create_dir_all(&parent)?;
    if final_dir.exists() {
        let m = read_manifest(&final_dir)?;
        if m.version == FORMAT
            && m.source_id == source_id
            && m.feed == feed
            && m.attempt == attempt
            && m.chateau == chateau
        {
            return Ok(());
        }
        return Err("existing Maple generation does not match source; refusing overwrite".into());
    }
    let stage = parent.join(format!(".staging-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&stage)?;
    let result = write_generation(conn, &stage, feed, attempt, chateau, source_id).await;
    if let Err(e) = result {
        let _ = fs::remove_dir_all(&stage);
        return Err(e);
    }
    // The path is immutable once published. Rename within the same filesystem
    // makes all tables visible together; flush the directory entry for restart.
    #[cfg(unix)]
    File::open(&stage)?.sync_all()?;
    fs::rename(&stage, &final_dir)?;
    #[cfg(unix)]
    File::open(&parent)?.sync_all()?;
    Ok(())
}

async fn write_generation(
    conn: &mut AsyncPgConnection,
    stage: &Path,
    feed: &str,
    attempt: &str,
    chateau: &str,
    source_id: i32,
) -> Result<()> {
    let mut trips = Writer::new(&stage.join(TRIPS))?;
    let mut postings: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    let mut trip_count = 0u64;
    let mut blocks = BTreeMap::<String, Vec<u64>>::new();
    let mut short_names = BTreeMap::<String, Vec<u64>>::new();
    let mut suffixes = BTreeMap::<String, Vec<u64>>::new();
    let mut starts: BTreeMap<String, Vec<(u32, u64)>> = BTreeMap::new();
    {
        // PostgreSQL's C collation matches Rust's UTF-8 byte ordering.
        let stream = tc::table
            .filter(tc::source_id.eq(source_id))
            .filter(tc::chateau.eq(chateau))
            .order(sql::<Text>("trip_id COLLATE \"C\""))
            .select(CompressedTrip::as_select())
            .load_stream::<CompressedTrip>(conn)
            .await?;
        futures::pin_mut!(stream);
        while let Some(trip) = stream.try_next().await? {
            let key = trip.trip_id.clone();
            let payload = TripPayload::from(trip);
            let ordinal = trips.push(&key, &encode(&payload)?)?;
            if chateau=="sncf" { if let Some(name)=&payload.trip_short_name { short_names.entry(name.to_string()).or_default().push(ordinal); } }
            if chateau=="nyct" { suffixes.entry(key.split_once('_').map_or(key.as_str(),|(_,s)|s).to_owned()).or_default().push(ordinal); }
            if let Some(block) = &payload.block_id { blocks.entry(block.clone()).or_default().push(ordinal); }
            starts
                .entry(payload.itinerary_pattern_id.clone())
                .or_default()
                .push((payload.start_time, ordinal));
            postings
                .entry(payload.itinerary_pattern_id)
                .or_default()
                .push(ordinal);
            trip_count += 1;
        }
    }
    trips.finish()?;
    let mut index = Writer::new(&stage.join(POSTINGS))?;
    for (key, ordinals) in postings {
        index.push(&key, &elias_fano::encode(&ordinals)?)?;
    }
    index.finish()?;
    let mut index = Writer::new(&stage.join(super::BLOCKS))?;
    for (key, ordinals) in blocks { index.push(&key, &elias_fano::encode(&ordinals)?)?; }
    index.finish()?;
    for (enabled,name,entries) in [(chateau=="sncf",super::SHORT_NAMES,short_names),(chateau=="nyct",super::NYCT_SUFFIXES,suffixes)] {
        if enabled { let mut w=Writer::new(&stage.join(name))?; for (key,ordinals) in entries { w.push(&key,&elias_fano::encode(&ordinals)?)?; } w.finish()?; }
    }
    let mut index = Writer::new(&stage.join(super::STARTS))?;
    for (key, mut entries) in starts {
        index.push(&key, &super::departure_index::encode(&mut entries)?)?;
    }
    index.finish()?;
    let mut shapes = Writer::new(&stage.join(SHAPES))?;
    let mut shape_count = 0u64;
    let mut shape_bounds = Vec::new();
    {
        let stream = sh::table
            .filter(sh::onestop_feed_id.eq(feed))
            .filter(sh::attempt_id.eq(attempt))
            .filter(sh::chateau.eq(chateau))
            .order(sql::<Text>("shape_id COLLATE \"C\""))
            .select(Shape::as_select())
            .load_stream::<Shape>(conn)
            .await?;
        futures::pin_mut!(stream);
        while let Some(shape) = stream.try_next().await? {
            let key = shape.shape_id.clone();
            let payload = ShapePayload::from(shape);
            let ordinal = shapes.push(&key, &encode(&payload)?)?;
            if let Some(bounds) = payload.bounds()? {
                shape_bounds.push((bounds, ordinal));
            }
            shape_count += 1;
        }
    }
    shapes.finish()?;
    super::spatial::write(&stage.join(SHAPE_TREE), shape_bounds)?;
    let mut calendars = Writer::new(&stage.join(CALENDARS))?;
    let mut calendar_count = 0u64;
    {
        let stream = c::table
            .filter(c::onestop_feed_id.eq(feed))
            .filter(c::attempt_id.eq(attempt))
            .filter(c::chateau.eq(chateau))
            .order(sql::<Text>("service_id COLLATE \"C\""))
            .select(Calendar::as_select())
            .load_stream::<Calendar>(conn)
            .await?;
        futures::pin_mut!(stream);
        while let Some(c) = stream.try_next().await? {
            let key = c.service_id.clone();
            calendars.push(&key, &encode(&CalendarPayload::from(c))?)?;
            calendar_count += 1;
        }
    }
    calendars.finish()?;
    let mut dates = Writer::new(&stage.join(DATES))?;
    let mut date_services = 0u64;
    {
        let stream = cd::table
            .filter(cd::onestop_feed_id.eq(feed))
            .filter(cd::attempt_id.eq(attempt))
            .filter(cd::chateau.eq(chateau))
            .order((sql::<Text>("service_id COLLATE \"C\""), cd::gtfs_date))
            .select(CalendarDate::as_select())
            .load_stream::<CalendarDate>(conn)
            .await?;
        futures::pin_mut!(stream);
        let mut key: Option<String> = None;
        let mut group: DatePayload = Vec::new();
        while let Some(date) = stream.try_next().await? {
            if key.as_deref() != Some(&date.service_id) {
                if let Some(previous) = key.take() {
                    dates.push(&previous, &encode(&group)?)?;
                    date_services += 1;
                    group.clear();
                }
                key = Some(date.service_id);
            }
            group.push((date.gtfs_date.to_string(), date.exception_type));
        }
        if let Some(key) = key {
            dates.push(&key, &encode(&group)?)?;
            date_services += 1;
        }
    }
    dates.finish()?;
    let mut timings = Writer::new(&stage.join(TIMINGS))?;
    let mut timing_count = 0u64;
    let mut mappings = BTreeMap::<String, Vec<(i32, String)>>::new();
    {
        let stream = tm::table
            .filter(tm::onestop_feed_id.eq(feed))
            .filter(tm::attempt_id.eq(attempt))
            .order(sql::<Text>("itinerary_pattern_id COLLATE \"C\""))
            .select(MapleV2TripMajor::as_select())
            .load_stream::<MapleV2TripMajor>(conn)
            .await?;
        futures::pin_mut!(stream);
        while let Some(t) = stream.try_next().await? {
            let key = t.itinerary_pattern_id.clone();
            let payload = TimingPayload::from(t);
            mappings
                .entry(payload.structure_id.clone())
                .or_default()
                .push((payload.timing_index, key.clone()));
            timings.push(&key, &encode(&payload)?)?;
            timing_count += 1;
        }
    }
    timings.finish()?;
    let mut structures = Writer::new(&stage.join(STRUCTURES))?;
    let mut structure_count = 0u64;
    {
        let stream = diesel::sql_query(
            "SELECT * FROM gtfs.maple_v2_stop_unified
             WHERE onestop_feed_id=$1 AND attempt_id=$2 ORDER BY structure_id COLLATE \"C\", stop_index"
        ).bind::<Text,_>(feed).bind::<Text,_>(attempt).load_stream::<MapleV2Stop>(conn).await?;
        futures::pin_mut!(stream);
        let mut key: Option<String> = None;
        let mut group = Vec::new();
        while let Some(s) = stream.try_next().await? {
            if key.as_deref() != Some(s.structure_id.as_str()) {
                if let Some(previous) = key.take() {
                    structures.push(&previous, &encode_stops(&group)?)?;
                    group.clear();
                    structure_count += 1;
                }
                key = Some(s.structure_id.clone());
            }
            group.push(StopPayload::from(s));
        }
        if let Some(key) = key {
            structures.push(&key, &encode_stops(&group)?)?;
            structure_count += 1;
        }
    }
    structures.finish()?;
    super::stops::export(conn, stage, feed, attempt, chateau, mappings).await?;
    super::directions::export(conn, stage, feed, attempt, chateau).await?;
    super::stops::export_legacy(conn, stage, feed, attempt, chateau).await?;
    // Hash with a bounded buffer instead of faulting the entire file into this
    // worker's address space. Remote replicas can verify bytes before mapping.
    let mut objects = BTreeMap::new();
    let optional = [super::SHORT_NAMES,super::NYCT_SUFFIXES];
    for name in [
        TRIPS,
        POSTINGS,
        super::STARTS,
        super::BLOCKS,
        SHAPES,
        SHAPE_TREE,
        CALENDARS,
        DATES,
        TIMINGS,
        STRUCTURES,
        super::stops::COLUMNS,
        super::stops::MAPPINGS,
        super::stops::METADATA,
        super::stops::LEGACY,
        super::stops::LEGACY_STOPS,
        super::directions::DIRECTIONS,
        super::directions::STOP_DIRECTIONS,
    ].into_iter().chain(optional.into_iter().filter(|name| stage.join(name).is_file())) {
        use std::io::Read;
        let mut input = std::io::BufReader::new(File::open(stage.join(name))?);
        let mut hash = blake3::Hasher::new();
        let mut buf = [0u8; 64 * 1024];
        let mut bytes = 0u64;
        loop {
            let count = input.read(&mut buf)?;
            if count == 0 {
                break;
            }
            hash.update(&buf[..count]);
            bytes += count as u64;
        }
        objects.insert(
            name.to_owned(),
            super::ObjectInfo {
                bytes,
                blake3: hash.finalize().to_hex().to_string(),
            },
        );
    }
    let manifest = Manifest {
        trips_retired: false, version: FORMAT,
        source_id,
        feed: feed.to_owned(),
        attempt: attempt.to_owned(),
        chateau: chateau.to_owned(),
        trips: trip_count,
        shapes: shape_count,
        calendars: calendar_count,
        date_services,
        timings: timing_count,
        structures: structure_count,
        objects,
    };
    let mut file = File::create_new(stage.join(MANIFEST))?;
    serde_json::to_writer(&mut file, &manifest)?;
    file.flush()?;
    file.sync_all()?;
    tracing::info!(
        feed,
        attempt,
        trip_count,
        shape_count,
        "compiled Maple snapshot"
    );
    Ok(())
}

/// The caller must hold Maple's feed lock and supply the complete, freshly
/// read list of non-deleted attempts. A failed or future-dated import cannot
/// remove the previous generation. Never touch another feed's directory.
pub fn prune_retired(feed: &str, retained: &[String]) -> Result<()> {
    let Some(root) = root() else { return Ok(()) };
    let dir = feed_dir(&root, feed);
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    let retained: HashSet<_> = retained.iter().map(String::as_str).collect();
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let path = entry.path();
        let Ok(m) = read_manifest(&path) else {
            continue;
        };
        if m.version == FORMAT
            && m.feed == feed
            && path == attempt_dir(&root, feed, &m.attempt)
            && !retained.contains(m.attempt.as_str())
            && !path.join(super::retirement::PIN).exists()
        {
            fs::remove_dir_all(path)?;
        }
    }
    Ok(())
}

