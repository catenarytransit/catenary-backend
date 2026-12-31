use super::{Manifest, POSTINGS, SHAPES, TRIPS, elias_fano::EliasFano, sources, table};
use crate::models::{CompressedTrip, Shape};
use crate::schema::gtfs::{shapes as sh, trips_compressed as tc};
use compact_str::CompactString;
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, io, path::Path};

// Feed/attempt/chateau and the row key are stored once in the manifest or
// record directory instead of repeating them in every row payload.
#[derive(Deserialize, Serialize)]
pub(super) struct TripPayload {
    service_id: CompactString,
    pub(super) trip_short_name: Option<CompactString>,
    direction_id: Option<bool>,
    pub(super) block_id: Option<String>,
    wheelchair_accessible: i16,
    bikes_allowed: i16,
    frequencies: Option<Vec<u8>>,
    has_frequencies: bool,
    pub(super) itinerary_pattern_id: String,
    route_id: String,
    pub(super) start_time: u32,
}
impl From<CompressedTrip> for TripPayload {
    fn from(t: CompressedTrip) -> Self {
        Self {
            service_id: t.service_id,
            trip_short_name: t.trip_short_name,
            direction_id: t.direction_id,
            block_id: t.block_id,
            wheelchair_accessible: t.wheelchair_accessible,
            bikes_allowed: t.bikes_allowed,
            frequencies: t.frequencies,
            has_frequencies: t.has_frequencies,
            itinerary_pattern_id: t.itinerary_pattern_id,
            route_id: t.route_id,
            start_time: t.start_time,
        }
    }
}
impl TripPayload {
    pub(super) fn to_row(self, key: &str, chateau: &str) -> CompressedTrip {
        CompressedTrip {
            trip_id: key.to_owned(),
            chateau: chateau.to_owned(),
            service_id: self.service_id,
            trip_short_name: self.trip_short_name,
            direction_id: self.direction_id,
            block_id: self.block_id,
            wheelchair_accessible: self.wheelchair_accessible,
            bikes_allowed: self.bikes_allowed,
            frequencies: self.frequencies,
            has_frequencies: self.has_frequencies,
            itinerary_pattern_id: self.itinerary_pattern_id,
            route_id: self.route_id,
            start_time: self.start_time,
        }
    }
}
#[derive(Deserialize, Serialize)]
pub(super) struct ShapePayload {
    srid: Option<u32>,
    points: Vec<(f64, f64, Option<u32>)>,
    color: Option<String>,
    routes: Option<Vec<Option<String>>>,
    route_type: i16,
    route_label: Option<String>,
    // serde_json::Value requires deserialize_any, unsupported by bincode.
    route_label_translations_json: Option<String>,
    text_color: Option<String>,
    allowed_spatial_query: bool,
    stop_to_stop_generated: Option<bool>,
    rail_segmented: bool,
}
impl From<Shape> for ShapePayload {
    fn from(s: Shape) -> Self {
        Self {
            srid: s.linestring.srid,
            points: s
                .linestring
                .points
                .into_iter()
                .map(|p| (p.x, p.y, p.srid))
                .collect(),
            color: s.color,
            routes: s.routes,
            route_type: s.route_type,
            route_label: s.route_label,
            route_label_translations_json: s.route_label_translations.map(|v| v.to_string()),
            text_color: s.text_color,
            allowed_spatial_query: s.allowed_spatial_query,
            stop_to_stop_generated: s.stop_to_stop_generated,
            rail_segmented: s.rail_segmented,
        }
    }
}
impl ShapePayload {
    pub(super) fn bounds(&self) -> io::Result<Option<super::Bounds>> {
        let mut points = self.points.iter();
        let Some(&(x, y, _)) = points.next() else {
            return Ok(None);
        };
        let mut b = super::Bounds::new(x, y, x, y)?;
        for &(x, y, _) in points {
            super::Bounds::new(x, y, x, y)?;
            b.min_x = b.min_x.min(x);
            b.min_y = b.min_y.min(y);
            b.max_x = b.max_x.max(x);
            b.max_y = b.max_y.max(y);
        }
        Ok(Some(b))
    }
    pub(super) fn to_row(self, key: &str, m: &Manifest) -> io::Result<Shape> {
        use postgis_diesel::types::{LineString, Point};
        // SQL shape imports start hidden and become visible during promotion.
        // Native files are only opened after atomic catalog publication.
        let native_visible = super::is_native(m)
            && self.points.len() >= 2
            && self.routes.as_ref().is_some_and(|r| r.iter().flatten().any(|id| !id.is_empty()));
        Ok(Shape {
            onestop_feed_id: m.feed.clone(),
            attempt_id: m.attempt.clone(),
            chateau: m.chateau.clone(),
            shape_id: key.to_owned(),
            linestring: LineString {
                srid: self.srid,
                points: self
                    .points
                    .into_iter()
                    .map(|(x, y, srid)| Point { x, y, srid })
                    .collect(),
            },
            color: self.color,
            routes: self.routes,
            route_type: self.route_type,
            route_label: self.route_label,
            route_label_translations: self
                .route_label_translations_json
                .map(|s| serde_json::from_str(&s))
                .transpose()
                .map_err(io::Error::other)?,
            text_color: self.text_color,
            allowed_spatial_query: self.allowed_spatial_query || native_visible,
            stop_to_stop_generated: self.stop_to_stop_generated,
            rail_segmented: self.rail_segmented,
        })
    }
}
pub(super) fn encode<T: Serialize>(value: &T) -> io::Result<Vec<u8>> {
    bincode::serde::encode_to_vec(value, bincode::config::standard()).map_err(io::Error::other)
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> io::Result<T> {
    let (value, n) = bincode::serde::decode_from_slice(
        bytes,
        bincode::config::standard().with_limit::<268435456>(),
    )
    .map_err(io::Error::other)?;
    if n != bytes.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trailing Maple record bytes",
        ));
    }
    Ok(value)
}
pub(super) fn read_trips(
    m: &Manifest,
    dir: &Path,
    ids: &[&str],
    by_pattern: bool,
    windows: Option<&std::collections::HashMap<String, (u32, u32)>>,
) -> io::Result<Vec<CompressedTrip>> {
    let trips = super::open_table(m, dir, TRIPS)?;
    if trips.len() as u64 != m.trips {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "trip count mismatch",
        ));
    }
    let mut out = Vec::new();
    if by_pattern {
        let postings = super::open_table(m, dir, POSTINGS)?;
        let starts = if windows.is_some() && m.objects.contains_key(super::STARTS) {
            Some(super::open_table(m, dir, super::STARTS)?)
        } else {
            None
        };
        for key in ids {
            if let (Some(starts), Some((min, max))) = (&starts, windows.and_then(|w| w.get(*key))) {
                if let Some(data) = starts.get(key)? {
                    let index = super::departure_index::Index::open(data)?;
                    for item in index.range(*min, *max)? {
                        let (time, ordinal) = item?;
                        let (trip_id, bytes) =
                            trips.record(usize::try_from(ordinal).map_err(io::Error::other)?)?;
                        let payload: TripPayload = decode(bytes)?;
                        if payload.itinerary_pattern_id != *key || payload.start_time != time {
                            return Err(io::Error::other("departure posting mismatch"));
                        }
                        out.push(payload.to_row(trip_id, &m.chateau));
                    }
                } else if postings.get(key)?.is_some() {
                    return Err(io::Error::other("missing departure posting"));
                }
                continue;
            }
            if let Some(data) = postings.get(key)? {
                let ef = EliasFano::open(data)?;
                for i in 0..ef.len() {
                    let ordinal = usize::try_from(ef.get(i)?).map_err(io::Error::other)?;
                    let (trip_id, bytes) = trips.record(ordinal)?;
                    let payload: TripPayload = decode(bytes)?;
                    if payload.itinerary_pattern_id != *key {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "posting points to wrong itinerary",
                        ));
                    }
                    out.push(payload.to_row(trip_id, &m.chateau));
                }
            }
        }
    } else {
        for key in ids {
            if let Some(data) = trips.get(key)? {
                let payload: TripPayload = decode(data)?;
                out.push(payload.to_row(key, &m.chateau));
            }
        }
    }
    Ok(out)
}
async fn load_trips(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    ids: &[impl AsRef<str>],
    by_pattern: bool,
    route_ids: Option<&[CompactString]>,
    services: Option<&BTreeSet<CompactString>>,
    windows: Option<&std::collections::HashMap<String, (u32, u32)>>,
) -> QueryResult<Vec<CompressedTrip>> {
    let ids: Vec<_> = ids
        .iter()
        .map(AsRef::as_ref)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut covered = Vec::new();
    for (m, dir) in sources(conn, chateau).await? {
        match read_trips(&m, &dir, &ids, by_pattern, windows) {
            Ok(rows) => {
                if !super::is_native(&m) { covered.push(m.source_id); }
                out.extend(rows);
            }
            Err(e) => {
                if super::is_native(&m) || m.trips_retired { return Err(super::native_error(e)); }
                tracing::warn!(feed=%m.feed, attempt=%m.attempt, error=%e, "Maple trip snapshot unavailable; retaining PostgreSQL fallback")
            }
        }
    }
    // Source exclusion is per attempt, never per public trip ID. Overlapping
    // GTFS feeds and retained service-date attempts remain distinct.
    let mut query = CompressedTrip::query()
        .filter(tc::chateau.eq(chateau))
        .into_boxed();
    if by_pattern {
        query = query.filter(tc::itinerary_pattern_id.eq_any(&ids));
    } else {
        query = query.filter(tc::trip_id.eq_any(&ids));
    }
    if !covered.is_empty() {
        query = query.filter(tc::source_id.ne_all(&covered));
    }
    if let Some(routes) = route_ids {
        query = query.filter(tc::route_id.eq_any(routes));
    }
    if let Some(services) = services {
        query = query.filter(tc::service_id.eq_any(services.iter().collect::<Vec<_>>()));
    }
    out.retain(|t| {
        route_ids.is_none_or(|r| r.iter().any(|id| id.as_str() == t.route_id))
            && services.is_none_or(|s| s.contains(&t.service_id))
    });
    out.extend(
        query
            .select(CompressedTrip::as_select())
            .load::<CompressedTrip>(conn)
            .await?,
    );
    Ok(out)
}
/// Block IDs are feed-local. Preserve all sources; do not deduplicate by trip ID.
pub async fn load_trips_by_block(conn: &mut AsyncPgConnection, chateau: &str, block: &str) -> QueryResult<Vec<CompressedTrip>> {
    let mut out = Vec::new();
    let mut covered = Vec::new();
    for (m, dir) in sources(conn, chateau).await? {
        if !super::is_native(&m) && !m.trips_retired && !m.objects.contains_key(super::BLOCKS) { continue; }
        match read_block(&m, &dir, block) {
            Ok(rows) => { out.extend(rows); if !super::is_native(&m) { covered.push(m.source_id); } }
            Err(e) => { if super::is_native(&m) || m.trips_retired { return Err(super::native_error(e)); }
                tracing::warn!(error=%e, "Maple block index unavailable; using PostgreSQL"); }
        }
    }
    let mut q = CompressedTrip::query().filter(tc::chateau.eq(chateau)).filter(tc::block_id.eq(block)).into_boxed();
    if !covered.is_empty() { q = q.filter(tc::source_id.ne_all(covered)); }
    out.extend(q.select(CompressedTrip::as_select()).load::<CompressedTrip>(conn).await?);
    Ok(out)
}
pub(super) fn read_block(m: &Manifest, dir: &Path, block: &str) -> io::Result<Vec<CompressedTrip>> {
    let trips = super::open_table(m, dir, TRIPS)?;
    if trips.len() as u64 != m.trips { return Err(io::Error::other("trip count mismatch")); }
    let mut out = Vec::new();
    let mut visit = |ordinal| -> io::Result<()> {
        let (id, bytes) = trips.record(ordinal)?;
        let payload: TripPayload = decode(bytes)?;
        if payload.block_id.as_deref() == Some(block) { out.push(payload.to_row(id, &m.chateau)); }
        else if m.objects.contains_key(super::BLOCKS) { return Err(io::Error::other("invalid block posting")); }
        Ok(())
    };
    if m.objects.contains_key(super::BLOCKS) {
        let index = super::open_table(m, dir, super::BLOCKS)?;
        if let Some(bytes) = index.get(block)? {
            let ef = EliasFano::open(bytes)?;
            for i in 0..ef.len() { visit(usize::try_from(ef.get(i)?).map_err(io::Error::other)?)?; }
        }
    } else {
        // Compatibility for earlier native imports; re-import for indexed lookup.
        for i in 0..trips.len() { visit(i)?; }
    }
    Ok(out)
}

#[derive(Clone,Copy)]
enum ProviderLookup { ShortName, NyctSuffix }
impl ProviderLookup {
    fn section(self) -> &'static str { match self { Self::ShortName => super::SHORT_NAMES, Self::NyctSuffix => super::NYCT_SUFFIXES } }
    fn key<'a>(self, id: &'a str, trip: &'a TripPayload) -> Option<&'a str> {
        match self { Self::ShortName => trip.trip_short_name.as_deref(), Self::NyctSuffix => Some(id.split_once('_').map_or(id,|(_,s)|s)) }
    }
}
fn provider_trips(m:&Manifest, dir:&Path, ids:&BTreeSet<&str>, lookup:ProviderLookup) -> io::Result<Vec<CompressedTrip>> {
    let trips=super::open_table(m,dir,TRIPS)?;
    if trips.len() as u64!=m.trips { return Err(io::Error::other("trip count mismatch")); }
    let mut result=Vec::new();
    if m.objects.contains_key(lookup.section()) {
        let index=super::open_table(m,dir,lookup.section())?;
        for key in ids {
            if let Some(bytes)=index.get(key)? {
                let ef=EliasFano::open(bytes)?;
                for i in 0..ef.len() {
                    let (id,data)=trips.record(usize::try_from(ef.get(i)?).map_err(io::Error::other)?)?;
                    let t:TripPayload=decode(data)?;
                    if lookup.key(id,&t)!=Some(*key) { return Err(io::Error::other("provider trip posting mismatch")); }
                    result.push(t.to_row(id,&m.chateau));
                }
            }
        }
    } else {
        // Retained older generations predate these indexes. One bounded
        // sequential pass per batch, not a scan for each realtime trip.
        for i in 0..trips.len() {
            let (id,data)=trips.record(i)?;
            let t:TripPayload=decode(data)?;
            if lookup.key(id,&t).is_some_and(|k|ids.contains(k)) { result.push(t.to_row(id,&m.chateau)); }
        }
    }
    Ok(result)
}
async fn load_provider_trips(conn:&mut AsyncPgConnection,chateau:&str,keys:&[impl AsRef<str>],lookup:ProviderLookup,routes:&[String]) -> QueryResult<Vec<CompressedTrip>> {
    use diesel::sql_types::Text;
    let ids:BTreeSet<_>=keys.iter().map(AsRef::as_ref).collect();
    if ids.is_empty(){return Ok(vec![]);}
    let mut out=Vec::new();let mut covered=Vec::new();
    for (m,dir) in sources(conn,chateau).await? {
        if !super::is_native(&m) && !m.trips_retired && !m.objects.contains_key(lookup.section()) { continue; }
        match provider_trips(&m,&dir,&ids,lookup) {
            Ok(rows)=>{out.extend(rows);if !super::is_native(&m){covered.push(m.source_id);}},
            Err(e)=>{if super::is_native(&m)||m.trips_retired{return Err(super::native_error(e));}
                tracing::warn!(error=%e,"Provider trip index unavailable; falling back to SQL");}
        }
    }
    let ids:Vec<_>=ids.into_iter().collect();
    let mut q=CompressedTrip::query().filter(tc::chateau.eq(chateau)).into_boxed();
    q=match lookup {
        ProviderLookup::ShortName=>q.filter(tc::trip_short_name.eq_any(&ids)),
        ProviderLookup::NyctSuffix=>q.filter(diesel::dsl::sql::<Text>("substr(trip_id, strpos(trip_id, '_') + 1)").eq_any(&ids)),
    };
    if !covered.is_empty(){q=q.filter(tc::source_id.ne_all(covered));}
    if !routes.is_empty(){q=q.filter(tc::route_id.eq_any(routes));out.retain(|t|routes.contains(&t.route_id));}
    out.extend(q.select(CompressedTrip::as_select()).load::<CompressedTrip>(conn).await?);
    Ok(out)
}
pub async fn load_trips_by_short_names(conn:&mut AsyncPgConnection,chateau:&str,keys:&[impl AsRef<str>]) -> QueryResult<Vec<CompressedTrip>> {
    load_provider_trips(conn,chateau,keys,ProviderLookup::ShortName,&[]).await
}
pub async fn load_trips_by_nyct_suffix(conn:&mut AsyncPgConnection,chateau:&str,keys:&[impl AsRef<str>],routes:&[String]) -> QueryResult<Vec<CompressedTrip>> {
    load_provider_trips(conn,chateau,keys,ProviderLookup::NyctSuffix,routes).await
}

pub async fn load_trips_by_id(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    ids: &[impl AsRef<str>],
) -> QueryResult<Vec<CompressedTrip>> {
    load_trips(conn, chateau, ids, false, None, None, None).await
}
pub async fn load_trips_by_pattern(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    ids: &[impl AsRef<str>],
    route_ids: Option<&[CompactString]>,
    services: Option<&BTreeSet<CompactString>>,
) -> QueryResult<Vec<CompressedTrip>> {
    load_trips(conn, chateau, ids, true, route_ids, services, None).await
}
/// Seek file-backed schedules for a conservative inclusive start-time
/// window per pattern. Unmapped sources still use the original SQL path.
/// Do not use this before realtime matching (delays can cross the window).
pub async fn load_trips_by_pattern_window(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    ids: &[impl AsRef<str>],
    route_ids: Option<&[CompactString]>,
    windows: &std::collections::HashMap<String, (u32, u32)>,
) -> QueryResult<Vec<CompressedTrip>> {
    load_trips(conn, chateau, ids, true, route_ids, None, Some(windows)).await
}
pub async fn load_shapes(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    ids: &[impl AsRef<str>],
) -> QueryResult<Vec<Shape>> {
    let ids: Vec<_> = ids
        .iter()
        .map(AsRef::as_ref)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut covered = Vec::new();
    for (m, dir) in sources(conn, chateau).await? {
        let result = (|| -> io::Result<Vec<Shape>> {
            let shapes = super::open_table(&m, &dir, SHAPES)?;
            if shapes.len() as u64 != m.shapes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "shape count mismatch",
                ));
            }
            let mut rows = Vec::new();
            for key in &ids {
                if let Some(bytes) = shapes.get(key)? {
                    let payload: ShapePayload = decode(bytes)?;
                    rows.push(payload.to_row(key, &m)?);
                }
            }
            Ok(rows)
        })();
        match result {
            Ok(rows) => {
                out.extend(rows);
                if !super::is_native(&m) { covered.push((m.feed, m.attempt)); }
            }
            Err(e) => {
                if super::is_native(&m) || m.trips_retired { return Err(super::native_error(e)); }
                tracing::warn!(feed=%m.feed, attempt=%m.attempt, error=%e, "Maple shape snapshot unavailable; retaining PostgreSQL fallback")
            }
        }
    }
    let mut query = sh::table
        .filter(sh::chateau.eq(chateau))
        .filter(sh::shape_id.eq_any(&ids))
        .into_boxed();
    for (feed, attempt) in &covered {
        query = query.filter(sh::onestop_feed_id.ne(feed).or(sh::attempt_id.ne(attempt)));
    }
    out.extend(query.select(Shape::as_select()).load::<Shape>(conn).await?);
    Ok(out)
}

/// Shape rows from one immutable source. Keep this handle alive throughout a
/// LOOM job so a concurrent import cannot mix geometry generations.
pub struct ShapeSnapshot {
    manifest: Manifest,
    shapes: std::sync::Arc<table::Table>,
    tree: Option<super::spatial::Tree>,
}
impl ShapeSnapshot {
    pub fn open(
        feed: &str,
        attempt: &str,
        chateau: &str,
        source_id: i32,
    ) -> io::Result<Option<Self>> {
        let Some((m, dir)) = super::exact_generation(feed, attempt, chateau, source_id)? else {
            return Ok(None);
        };
        let shapes = super::open_table(&m, &dir, SHAPES)?;
        if shapes.len() as u64 != m.shapes {
            return Err(io::Error::other("shape count mismatch"));
        }
        let tree = if let Some(info) = m.objects.get(super::SHAPE_TREE) {
            let path = dir.join(super::SHAPE_TREE);
            if std::fs::metadata(&path)?.len() != info.bytes {
                return Err(io::Error::other("shape R-tree length mismatch"));
            }
            Some(super::spatial::Tree::open(&path)?)
        } else {
            None
        };
        Ok(Some(Self {
            manifest: m,
            shapes,
            tree,
        }))
    }
    pub fn len(&self) -> usize {
        self.shapes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.shapes.is_empty()
    }
    pub fn row(&self, ordinal: usize) -> io::Result<Shape> {
        let (key, bytes) = self.shapes.record(ordinal)?;
        decode::<ShapePayload>(bytes)?.to_row(key, &self.manifest)
    }
    /// Streaming traversal in deterministic shape ID order. One geometry is
    /// decoded at a time; caller can stop early by returning an error.
    pub fn rows(&self) -> impl Iterator<Item = io::Result<Shape>> + '_ {
        (0..self.len()).map(|i| self.row(i))
    }
    /// Callback keeps memory bounded even for very broad spatial queries.
    /// False positives from bounding boxes require an exact geometry test.
    /// Older shadow exports have no tree; return Unsupported to permit SQL.
    pub fn visit_intersecting(
        &self,
        bounds: super::Bounds,
        mut visit: impl FnMut(Shape) -> io::Result<()>,
    ) -> io::Result<()> {
        let tree = self.tree.as_ref().ok_or_else(|| {
            io::Error::new(io::ErrorKind::Unsupported, "shape generation has no R-tree")
        })?;
        tree.visit(bounds, |i| {
            visit(self.row(usize::try_from(i).map_err(io::Error::other)?)?)
        })
    }
}

/// One physical source, streamed in itinerary/GTFS trip order for Gentian.
/// The build aborts on a corrupt record after iteration starts; it must never
/// switch to SQL halfway through and duplicate an already emitted transport.
pub struct TripSnapshot {
    manifest: Manifest,
    trips: std::sync::Arc<table::Table>,
    postings: std::sync::Arc<table::Table>,
}
impl TripSnapshot {
    pub fn open(feed: &str, attempt: &str, chateau: &str, source_id: i32) -> Option<Self> {
        let (m, dir) = super::exact_generation(feed, attempt, chateau, source_id).ok()??;
        let trips = super::open_table(&m, &dir, TRIPS).ok()?;
        let postings = super::open_table(&m, &dir, POSTINGS).ok()?;
        if trips.len() as u64 != m.trips {
            return None;
        }
        Some(Self {
            manifest: m,
            trips,
            postings,
        })
    }
    pub fn visit(
        &self,
        mut f: impl FnMut(CompressedTrip) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut count = 0u64;
        for i in 0..self.postings.len() {
            let (pattern, bytes) = self.postings.record(i)?;
            let ef = EliasFano::open(bytes)?;
            for j in 0..ef.len() {
                let (trip_id, bytes) = self.trips.record(usize::try_from(ef.get(j)?)?)?;
                let payload: TripPayload = decode(bytes)?;
                anyhow::ensure!(
                    payload.itinerary_pattern_id == pattern,
                    "invalid Maple itinerary posting"
                );
                f(payload.to_row(trip_id, &self.manifest.chateau))?;
                count += 1;
            }
        }
        anyhow::ensure!(
            count == self.manifest.trips,
            "incomplete Maple trip posting index"
        );
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct CalendarPayload {
    weekdays: u8,
    start: String,
    end: String,
}
impl From<crate::models::Calendar> for CalendarPayload {
    fn from(c: crate::models::Calendar) -> Self {
        let weekdays = [
            c.monday,
            c.tuesday,
            c.wednesday,
            c.thursday,
            c.friday,
            c.saturday,
            c.sunday,
        ]
        .into_iter()
        .enumerate()
        .fold(0u8, |mask, (i, v)| mask | (u8::from(v) << i));
        Self {
            weekdays,
            start: c.gtfs_start_date.to_string(),
            end: c.gtfs_end_date.to_string(),
        }
    }
}
impl CalendarPayload {
    pub(super) fn to_row(self, key: &str, m: &Manifest) -> io::Result<crate::models::Calendar> {
        let day = |i: u8| self.weekdays & (1 << i) != 0;
        Ok(crate::models::Calendar {
            onestop_feed_id: m.feed.clone(),
            attempt_id: m.attempt.clone(),
            chateau: m.chateau.clone(),
            service_id: key.to_owned(),
            monday: day(0),
            tuesday: day(1),
            wednesday: day(2),
            thursday: day(3),
            friday: day(4),
            saturday: day(5),
            sunday: day(6),
            gtfs_start_date: self.start.parse().map_err(io::Error::other)?,
            gtfs_end_date: self.end.parse().map_err(io::Error::other)?,
        })
    }
}
pub(super) type DatePayload = Vec<(String, i16)>;

pub async fn load_calendars(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    ids: &[impl AsRef<str>],
) -> QueryResult<Vec<crate::models::Calendar>> {
    use crate::{models::Calendar, schema::gtfs::calendar as c};
    let ids: Vec<_> = ids
        .iter()
        .map(AsRef::as_ref)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut covered = Vec::new();
    for (m, dir) in sources(conn, chateau).await? {
        let result = (|| -> io::Result<Vec<Calendar>> {
            let table = super::open_table(&m, &dir, super::CALENDARS)?;
            if table.len() as u64 != m.calendars {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "calendar count mismatch",
                ));
            }
            let mut rows = Vec::new();
            for key in &ids {
                if let Some(bytes) = table.get(key)? {
                    let payload: CalendarPayload = decode(bytes)?;
                    rows.push(payload.to_row(key, &m)?);
                }
            }
            Ok(rows)
        })();
        match result {
            Ok(rows) => {
                out.extend(rows);
                if !super::is_native(&m) { covered.push((m.feed, m.attempt)); }
            }
            Err(e) => {
                if super::is_native(&m) { return Err(super::native_error(e)); }
                tracing::warn!(feed=%m.feed, attempt=%m.attempt, error=%e, "Maple calendar unavailable; retaining PostgreSQL fallback")
            }
        }
    }
    let mut query = c::table
        .filter(c::chateau.eq(chateau))
        .filter(c::service_id.eq_any(&ids))
        .into_boxed();
    for (feed, attempt) in &covered {
        query = query.filter(c::onestop_feed_id.ne(feed).or(c::attempt_id.ne(attempt)));
    }
    out.extend(
        query
            .select(Calendar::as_select())
            .load::<Calendar>(conn)
            .await?,
    );
    Ok(out)
}
pub async fn load_calendar_dates(
    conn: &mut AsyncPgConnection,
    chateau: &str,
    ids: &[impl AsRef<str>],
    window: Option<(jiff::civil::Date, jiff::civil::Date)>,
) -> QueryResult<Vec<crate::models::CalendarDate>> {
    use crate::{models::CalendarDate, schema::gtfs::calendar_dates as c};
    let ids: Vec<_> = ids
        .iter()
        .map(AsRef::as_ref)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut covered = Vec::new();
    for (m, dir) in sources(conn, chateau).await? {
        let result = (|| -> io::Result<Vec<CalendarDate>> {
            let table = super::open_table(&m, &dir, super::DATES)?;
            if table.len() as u64 != m.date_services {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "calendar dates count mismatch",
                ));
            }
            let mut rows = Vec::new();
            for key in &ids {
                if let Some(bytes) = table.get(key)? {
                    let payload: DatePayload = decode(bytes)?;
                    for (date, exception_type) in payload {
                        let gtfs_date = date.parse().map_err(io::Error::other)?;
                        if window.is_some_and(|(start, end)| gtfs_date < start || gtfs_date > end) {
                            continue;
                        }
                        rows.push(CalendarDate {
                            onestop_feed_id: m.feed.clone(),
                            attempt_id: m.attempt.clone(),
                            chateau: m.chateau.clone(),
                            service_id: (*key).to_owned(),
                            gtfs_date,
                            exception_type,
                        });
                    }
                }
            }
            Ok(rows)
        })();
        match result {
            Ok(rows) => {
                out.extend(rows);
                if !super::is_native(&m) { covered.push((m.feed, m.attempt)); }
            }
            Err(e) => {
                if super::is_native(&m) { return Err(super::native_error(e)); }
                tracing::warn!(feed=%m.feed, attempt=%m.attempt, error=%e, "Maple calendar dates unavailable; retaining PostgreSQL fallback")
            }
        }
    }
    let mut query = c::table
        .filter(c::chateau.eq(chateau))
        .filter(c::service_id.eq_any(&ids))
        .into_boxed();
    for (feed, attempt) in &covered {
        query = query.filter(c::onestop_feed_id.ne(feed).or(c::attempt_id.ne(attempt)));
    }
    if let Some((start, end)) = window {
        query = query
            .filter(c::gtfs_date.ge(start))
            .filter(c::gtfs_date.le(end));
    }
    out.extend(
        query
            .select(CalendarDate::as_select())
            .load::<CalendarDate>(conn)
            .await?,
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maple_store::{FORMAT, elias_fano, table::Writer};

    fn manifest(trips: u64, shapes: u64) -> Manifest {
        Manifest {
            trips_retired: false, version: FORMAT,
            source_id: 42,
            feed: "example-feed".into(),
            attempt: "old".into(),
            chateau: "example".into(),
            trips,
            shapes,
            calendars: 0,
            date_services: 0,
            timings: 0,
            structures: 0,
            objects: Default::default(),
        }
    }
    fn trip(id: &str, pattern: &str, time: u32) -> CompressedTrip {
        CompressedTrip {
            trip_id: id.into(),
            service_id: "weekday".into(),
            trip_short_name: Some("103".into()),
            direction_id: Some(true),
            block_id: Some("block".into()),
            wheelchair_accessible: 1,
            bikes_allowed: 2,
            chateau: "example".into(),
            frequencies: Some(vec![1, 2, 3]),
            has_frequencies: true,
            itinerary_pattern_id: pattern.into(),
            route_id: "route".into(),
            start_time: time,
        }
    }
    #[test]
    fn provider_indexes_match_legacy_scan_and_reject_wrong_postings() {
        let dir=std::env::temp_dir().join(format!("maple-provider-{}",uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let mut w=Writer::new(&dir.join(TRIPS)).unwrap();
        for id in ["a_same","b_other","c_same"] {
            let mut t=trip(id,"p",100);
            if id=="b_other" { t.trip_short_name=Some("104".into()); }
            w.push(id,&encode(&TripPayload::from(t)).unwrap()).unwrap();
        }
        w.finish().unwrap();
        let mut m=manifest(3,0);
        let keys=BTreeSet::from(["same"]);
        let scan=provider_trips(&m,&dir,&keys,ProviderLookup::NyctSuffix).unwrap();
        assert_eq!(scan.iter().map(|t|t.trip_id.as_str()).collect::<Vec<_>>(),["a_same","c_same"]);
        assert_eq!(provider_trips(&m,&dir,&BTreeSet::from(["103"]),ProviderLookup::ShortName).unwrap().len(),2);
        let path=dir.join(super::super::NYCT_SUFFIXES);
        let mut w=Writer::new(&path).unwrap();
        w.push("same",&elias_fano::encode(&[0,2]).unwrap()).unwrap();w.finish().unwrap();
        m.objects.insert(super::super::NYCT_SUFFIXES.into(),super::super::ObjectInfo{bytes:std::fs::metadata(&path).unwrap().len(),blake3:String::new()});
        let indexed=provider_trips(&m,&dir,&keys,ProviderLookup::NyctSuffix).unwrap();
        assert_eq!(indexed.iter().map(|t|t.trip_id.as_str()).collect::<Vec<_>>(),["a_same","c_same"]);
        let path=dir.join(super::super::SHORT_NAMES);
        let mut w=Writer::new(&path).unwrap();w.push("103",&elias_fano::encode(&[1]).unwrap()).unwrap();w.finish().unwrap();
        m.objects.insert(super::super::SHORT_NAMES.into(),super::super::ObjectInfo{bytes:std::fs::metadata(&path).unwrap().len(),blake3:String::new()});
        assert!(provider_trips(&m,&dir,&BTreeSet::from(["103"]),ProviderLookup::ShortName).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn trip_postings_preserve_identity_and_after_midnight_times() {
        let dir = std::env::temp_dir().join(format!("maple-records-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let mut writer = Writer::new(&dir.join(TRIPS)).unwrap();
        for (id, pattern, time) in [("a", "p", 90000), ("b", "q", 123), ("c", "p", 96000)] {
            writer
                .push(
                    id,
                    &encode(&TripPayload::from(trip(id, pattern, time))).unwrap(),
                )
                .unwrap();
        }
        writer.finish().unwrap();
        let mut writer = Writer::new(&dir.join(POSTINGS)).unwrap();
        writer
            .push("p", &elias_fano::encode(&[0, 2]).unwrap())
            .unwrap();
        writer
            .push("q", &elias_fano::encode(&[1]).unwrap())
            .unwrap();
        writer.finish().unwrap();
        let m = manifest(3, 0);
        let rows = read_trips(&m, &dir, &["missing", "p"], true, None).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].trip_id, "a");
        assert_eq!(rows[1].start_time, 96000);
        let direct = read_trips(&m, &dir, &["b"], false, None).unwrap();
        assert_eq!(
            serde_json::to_value(&direct[0]).unwrap(),
            serde_json::to_value(trip("b", "q", 123)).unwrap()
        );
        assert!(read_trips(&manifest(4, 0), &dir, &["a"], false, None).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
    #[test]
    fn shape_snapshot_stream_and_spatial_lookup_share_canonical_rows() {
        use postgis_diesel::types::{LineString, Point};
        let dir = std::env::temp_dir().join(format!("maple-shapes-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let mut writer = Writer::new(&dir.join(SHAPES)).unwrap();
        let mut bounds = Vec::new();
        for (id, x) in [("a", 1.), ("b", 10.), ("c", 20.)] {
            let shape = Shape {
                onestop_feed_id: "example-feed".into(),
                attempt_id: "old".into(),
                chateau: "example".into(),
                shape_id: id.into(),
                linestring: LineString {
                    srid: Some(4326),
                    points: vec![
                        Point {
                            x,
                            y: 0.,
                            srid: Some(4326),
                        },
                        Point {
                            x: x + 1.,
                            y: 1.,
                            srid: Some(4326),
                        },
                    ],
                },
                color: Some("FFFFFF".into()),
                routes: Some(vec![Some("route".into())]),
                route_type: 2,
                route_label: Some("train".into()),
                route_label_translations: Some(serde_json::json!({"fr":"train"})),
                text_color: None,
                allowed_spatial_query: true,
                stop_to_stop_generated: None,
                rail_segmented: false,
            };
            let payload = ShapePayload::from(shape);
            let ordinal = writer.push(id, &encode(&payload).unwrap()).unwrap();
            bounds.push((payload.bounds().unwrap().unwrap(), ordinal));
        }
        writer.finish().unwrap();
        super::super::spatial::write(&dir.join(super::super::SHAPE_TREE), bounds).unwrap();
        let snapshot = ShapeSnapshot {
            manifest: manifest(0, 3),
            shapes: table::mapped(&dir.join(SHAPES)).unwrap(),
            tree: Some(
                super::super::spatial::Tree::open(&dir.join(super::super::SHAPE_TREE)).unwrap(),
            ),
        };
        assert_eq!(
            snapshot
                .rows()
                .map(|r| r.unwrap().shape_id)
                .collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        let mut hits = Vec::new();
        snapshot
            .visit_intersecting(
                super::super::Bounds::new(10., -1., 12., 2.).unwrap(),
                |shape| {
                    assert_eq!(shape.routes, Some(vec![Some("route".into())]));
                    assert_eq!(shape.linestring.points[0].x, 10.);
                    hits.push(shape.shape_id);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(hits, vec!["b"]);
        drop(snapshot);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn calendar_weekday_round_trip() {
        let original = crate::models::Calendar {
            onestop_feed_id: "example-feed".into(),
            attempt_id: "old".into(),
            chateau: "example".into(),
            service_id: "weekday".into(),
            monday: true,
            tuesday: false,
            wednesday: true,
            thursday: false,
            friday: true,
            saturday: false,
            sunday: true,
            gtfs_start_date: "2026-12-01".parse().unwrap(),
            gtfs_end_date: "2027-01-01".parse().unwrap(),
        };
        let payload = CalendarPayload::from(original.clone());
        let encoded = encode(&payload).unwrap();
        let decoded: CalendarPayload = decode(&encoded).unwrap();
        let row = decoded.to_row("weekday", &manifest(0, 0)).unwrap();
        assert_eq!(format!("{row:?}"), format!("{original:?}"));
    }
}

