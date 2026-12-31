//! Mixed native/SQL HTTP metadata. Native schedule identity is taken only
//! from the catalog; OSM and other enriched fields remain SQL-backed.
use super::{disk::DiskGeneration, native_error, native_generations, Bounds};
use crate::models::{Agency, DirectionPatternMeta, Route, Stop};
use diesel::{prelude::*, sql_types::{Double, Bool}, QueryResult};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde_json::Value;
use std::{collections::BTreeSet, io};

fn string(v: &Value, key: &str) -> Option<String> {
    v.get(key)?.as_str().map(str::to_owned)
}
fn integer(v: &Value, key: &str) -> Option<i16> {
    v.get(key)?.as_i64()?.try_into().ok()
}
fn list<T: serde::de::DeserializeOwned>(v: &Value, key: &str) -> Vec<Option<T>> {
    v.get(key).and_then(|v| serde_json::from_value(v.clone()).ok()).unwrap_or_default()
}
fn required(v: &Value, key: &str) -> io::Result<String> {
    string(v, key).ok_or_else(|| io::Error::other(format!("missing native metadata {key}")))
}
fn route(g: &DiskGeneration, v: Value) -> io::Result<Route> {
    let e = g.identity();
    Ok(Route { onestop_feed_id: e.feed.clone(), attempt_id: e.attempt.clone(), chateau: e.chateau.clone(),
        route_id: required(&v, "route_id")?, agency_id: string(&v, "agency_id"),
        short_name: string(&v, "short_name"), long_name: string(&v, "long_name"),
        gtfs_desc: string(&v, "description"), url: string(&v, "url"),
        route_type: integer(&v, "route_type").ok_or_else(|| io::Error::other("invalid native route type"))?,
        gtfs_order: v.get("order").and_then(Value::as_u64).and_then(|n| n.try_into().ok()),
        color: string(&v, "color"), text_color: string(&v, "text_color"),
        continuous_pickup: integer(&v, "continuous_pickup").unwrap_or(1),
        continuous_drop_off: integer(&v, "continuous_drop_off").unwrap_or(1),
        shapes_list: v.get("shapes").and_then(|x| serde_json::from_value(x.clone()).ok()),
        url_slug_for_unified_agency: None, short_name_translations: None, long_name_translations: None,
        gtfs_desc_translations: None, url_translations: None,
    })
}
pub(super) fn stop(g: &DiskGeneration, v: Value) -> io::Result<Stop> {
    let e = g.identity();
    let routes: Vec<Option<String>> = list(&v, "routes");
    let mut route_types: Vec<Option<i16>> = list(&v, "route_types");
    // Earlier native imports lacked derived modes. Resolve by indexed route
    // ID, not by scanning routes, so those snapshots remain discoverable.
    if !v.as_object().is_some_and(|o| o.contains_key("route_types")) {
        let mut modes = BTreeSet::new();
        for id in routes.iter().flatten() {
            if let Some(value) = g.metadata("routes", id)? {
                if let Some(mode) = integer(&value, "route_type") { modes.insert(mode); }
            }
        }
        route_types = modes.into_iter().map(Some).collect();
    }
    let gtfs_id = required(&v, "stop_id")?;
    let location_type = integer(&v, "location_type").unwrap_or_default();
    let children_ids: Vec<Option<String>> = list(&v, "children");
    let children_route_types: Vec<Option<i16>> = list(&v, "children_route_types");
    let primary_route_type = route_types.iter().chain(&children_route_types).flatten()
        .copied().min_by_key(|mode| match mode { 2 => 0, 1 => 1, 0 => 2, 4 => 3, 3 => 5, _ => 4 });
    let point = v.get("longitude").and_then(Value::as_f64)
        .zip(v.get("latitude").and_then(Value::as_f64))
        .filter(|(x,y)| x.is_finite() && y.is_finite() && x.abs() <= 180. && y.abs() <= 90.)
        .map(|(x, y)| postgis_diesel::types::Point { x, y, srid: Some(4326) });
    let allowed_spatial_query = point.is_some() && matches!(location_type, 0 | 1)
        && (!routes.is_empty() || !children_route_types.is_empty());
    Ok(Stop { onestop_feed_id: e.feed.clone(), attempt_id: e.attempt.clone(), chateau: e.chateau.clone(),
        gtfs_id, name: string(&v, "name"), name_translations: None, displayname: None,
        code: string(&v, "code"), gtfs_desc: string(&v, "description"), gtfs_desc_translations: None,
        location_type, parent_station: string(&v, "parent_station"), zone_id: string(&v, "zone_id"),
        url: string(&v, "url"), point, timezone: string(&v, "timezone"),
        wheelchair_boarding: integer(&v, "wheelchair_boarding").unwrap_or_default(),
        primary_route_type, level_id: string(&v, "level_id"), platform_code: string(&v, "platform_code"),
        platform_code_translations: None, routes, route_types, children_ids, children_route_types,
        station_feature: location_type == 1, hidden: false, location_alias: None, tts_name_translations: None,
        tts_name: None, allowed_spatial_query, osm_station_id: None, osm_platform_id: None,
    })
}
fn direction(g: &DiskGeneration, v: Value) -> io::Result<DirectionPatternMeta> {
    let e = g.identity();
    Ok(DirectionPatternMeta { onestop_feed_id: e.feed.clone(), attempt_id: e.attempt.clone(), chateau: e.chateau.clone(),
        direction_pattern_id: required(&v, "direction_pattern_id")?,
        headsign_or_destination: string(&v, "headsign_or_destination").unwrap_or_default(),
        gtfs_shape_id: string(&v, "gtfs_shape_id"), fake_shape: v.get("fake_shape").and_then(Value::as_bool).unwrap_or(false),
        route_id: string(&v, "route_id").map(Into::into), route_type: integer(&v, "route_type"),
        direction_id: v.get("direction_id").and_then(Value::as_bool),
        stop_headsigns_unique_list: v.get("stop_headsigns_unique_list").and_then(|x| serde_json::from_value(x.clone()).ok()),
        direction_pattern_id_parents: string(&v, "direction_pattern_id_parents"),
        row_count: v.get("row_count").and_then(Value::as_i64).and_then(|n| n.try_into().ok())
            .ok_or_else(|| io::Error::other("invalid native direction count"))?,
    })
}
fn agency(g: &DiskGeneration, v: Value) -> io::Result<Agency> {
    let e = g.identity();
    Ok(Agency { static_onestop_id: e.feed.clone(), attempt_id: e.attempt.clone(), chateau: e.chateau.clone(),
        agency_id: required(&v, "agency_id")?, agency_name: required(&v, "name")?,
        agency_url: required(&v, "url")?, agency_timezone: required(&v, "timezone")?,
        agency_lang: string(&v, "language"), agency_phone: string(&v, "phone"), agency_fare_url: string(&v, "fare_url"),
        agency_name_translations: None, agency_url_translations: None, agency_fare_url_translations: None,
        unified_agency_id: None, level_0s: None, level_1s: None, has_rail: false, has_tram: false,
        has_metro: false, has_ferry: false, has_bus: false, bbox: None,
    })
}
fn keys<I, K>(ids: I) -> Vec<String> where I: IntoIterator<Item=K>, K: AsRef<str> {
    ids.into_iter().map(|id| id.as_ref().to_owned()).collect::<BTreeSet<_>>().into_iter().collect()
}
fn extend<T>(
    rows: &mut Vec<T>, generations: &[DiskGeneration], section: &str, ids: Option<&[String]>,
    convert: impl Fn(&DiskGeneration, Value) -> io::Result<T>,
) -> QueryResult<()> {
    for g in generations {
        let mut push = |_: &str, v| { rows.push(convert(g, v)?); Ok(()) };
        match ids {
            Some(ids) => g.visit_selected_metadata(section, ids, &mut push),
            None => g.visit_metadata(section, &mut push),
        }.map_err(native_error)?;
    }
    Ok(())
}

pub async fn routes<I, K>(conn: &mut AsyncPgConnection, chateau: &str, ids: I) -> QueryResult<Vec<Route>>
where I: IntoIterator<Item=K>, K: AsRef<str> {
    use crate::schema::gtfs::routes::dsl as r;
    let ids = keys(ids);
    if ids.is_empty() { return Ok(Vec::new()); }
    let mut rows = r::routes.filter(r::chateau.eq(chateau)).filter(r::route_id.eq_any(&ids))
        .select(Route::as_select()).load(conn).await?;
    extend(&mut rows, &native_generations(conn, Some(chateau)).await?, "routes", Some(&ids), route)?;
    Ok(rows)
}
pub async fn all_routes(conn: &mut AsyncPgConnection, chateau: &str) -> QueryResult<Vec<Route>> {
    use crate::schema::gtfs::routes::dsl as r;
    let mut rows = r::routes.filter(r::chateau.eq(chateau)).select(Route::as_select()).load(conn).await?;
    extend(&mut rows, &native_generations(conn, Some(chateau)).await?, "routes", None, route)?;
    Ok(rows)
}
pub async fn stops<I, K>(conn: &mut AsyncPgConnection, chateau: &str, ids: I) -> QueryResult<Vec<Stop>>
where I: IntoIterator<Item=K>, K: AsRef<str> {
    use crate::schema::gtfs::stops::dsl as s;
    let ids = keys(ids);
    if ids.is_empty() { return Ok(Vec::new()); }
    let mut rows = s::stops.filter(s::chateau.eq(chateau)).filter(s::gtfs_id.eq_any(&ids))
        .select(Stop::as_select()).load(conn).await?;
    extend(&mut rows, &native_generations(conn, Some(chateau)).await?, "stops", Some(&ids), stop)?;
    Ok(rows)
}
pub async fn nearby_stops(conn: &mut AsyncPgConnection, lon: f64, lat: f64, degrees: f64) -> QueryResult<Vec<Stop>> {
    use crate::schema::gtfs::stops::dsl as s;
    if degrees < 0. { return Err(native_error(io::Error::other("negative stop search radius"))); }
    let bounds = Bounds::new(lon-degrees, lat-degrees, lon+degrees, lat+degrees).map_err(native_error)?;
    let distance = diesel::dsl::sql::<Bool>("ST_DWithin(gtfs.stops.point, ST_SetSRID(ST_MakePoint(")
        .bind::<Double,_>(lon).sql(", ").bind::<Double,_>(lat).sql("), 4326), ")
        .bind::<Double,_>(degrees).sql(")");
    let mut rows = s::stops.filter(s::allowed_spatial_query.eq(true)).filter(distance)
        .select(Stop::as_select()).load(conn).await?;
    for g in native_generations(conn, None).await? {
        g.visit_stops(bounds, |v| {
            let s = stop(&g, v)?;
            if s.allowed_spatial_query && s.point.as_ref().is_some_and(|p|
                (p.x-lon).hypot(p.y-lat) <= degrees) { rows.push(s); }
            Ok(())
        }).map_err(native_error)?;
    }
    Ok(rows)
}
pub async fn directions<I, K>(conn: &mut AsyncPgConnection, chateau: &str, ids: I) -> QueryResult<Vec<DirectionPatternMeta>>
where I: IntoIterator<Item=K>, K: AsRef<str> {
    use crate::schema::gtfs::direction_pattern_meta::dsl as d;
    let ids = keys(ids);
    if ids.is_empty() { return Ok(Vec::new()); }
    let mut rows = d::direction_pattern_meta.filter(d::chateau.eq(chateau)).filter(d::direction_pattern_id.eq_any(&ids))
        .select(DirectionPatternMeta::as_select()).load(conn).await?;
    extend(&mut rows, &native_generations(conn, Some(chateau)).await?, "directions", Some(&ids), direction)?;
    Ok(rows)
}
pub async fn route_directions(conn: &mut AsyncPgConnection, chateau: &str, route_id: &str) -> QueryResult<Vec<DirectionPatternMeta>> {
    use crate::schema::gtfs::direction_pattern_meta::dsl as d;
    let mut rows = d::direction_pattern_meta.filter(d::chateau.eq(chateau)).filter(d::route_id.eq(route_id))
        .select(DirectionPatternMeta::as_select()).load(conn).await?;
    for g in native_generations(conn, Some(chateau)).await? {
        if g.metadata("routes", route_id).map_err(native_error)?.is_none() { continue; }
        g.visit_route_directions(route_id, |_, v| {
            rows.push(direction(&g, v)?);
            Ok(())
        }).map_err(native_error)?;
    }
    Ok(rows)
}
pub async fn agencies<I, K>(conn: &mut AsyncPgConnection, chateau: &str, ids: I) -> QueryResult<Vec<Agency>>
where I: IntoIterator<Item=K>, K: AsRef<str> {
    use crate::schema::gtfs::agencies::dsl as a;
    let ids = keys(ids);
    if ids.is_empty() { return Ok(Vec::new()); }
    let mut rows = a::agencies.filter(a::chateau.eq(chateau)).filter(a::agency_id.eq_any(&ids))
        .select(Agency::as_select()).load(conn).await?;
    extend(&mut rows, &native_generations(conn, Some(chateau)).await?, "agencies", Some(&ids), agency)?;
    Ok(rows)
}
pub async fn all_agencies(conn: &mut AsyncPgConnection, chateau: Option<&str>) -> QueryResult<Vec<Agency>> {
    use crate::schema::gtfs::agencies::dsl as a;
    let mut q = a::agencies.into_boxed();
    if let Some(c) = chateau { q = q.filter(a::chateau.eq(c)); }
    let mut rows = q.select(Agency::as_select()).load::<Agency>(conn).await?;
    extend(&mut rows, &native_generations(conn, chateau).await?, "agencies", None, agency)?;
    rows.sort_by(|a,b| (&a.agency_name,&a.static_onestop_id,&a.agency_id).cmp(&(&b.agency_name,&b.static_onestop_id,&b.agency_id)));
    Ok(rows)
}
pub async fn native_feed_attempts(conn: &mut AsyncPgConnection, feed: &str) -> QueryResult<Vec<super::disk::DiskAttempt>> {
    if !native_generations(conn, None).await?.iter().any(|g| g.identity().feed == feed) { return Ok(vec![]); }
    let store = super::configured_native_store().map_err(native_error)?.ok_or_else(|| native_error(io::Error::other("native store missing")))?;
    store.attempts(feed).map_err(native_error)
}

pub async fn feed_agencies(conn: &mut AsyncPgConnection, chateau: &str, feed: &str) -> QueryResult<Vec<Agency>> {
    use crate::schema::gtfs::agencies::dsl as a;
    let mut rows = a::agencies.filter(a::static_onestop_id.eq(feed)).select(Agency::as_select()).load(conn).await?;
    for g in native_generations(conn, Some(chateau)).await? {
        if g.identity().feed == feed {
            g.visit_metadata("agencies", |_, v| { rows.push(agency(&g, v)?); Ok(()) }).map_err(native_error)?;
        }
    }
    Ok(rows)
}

/// Full source-qualified rows for route details and exports.
pub async fn direction_rows(conn: &mut AsyncPgConnection, chateau: &str, ids: &[String]) -> QueryResult<Vec<crate::models::DirectionPatternRow>> {
    use crate::schema::gtfs::source_direction_pattern::dsl as d;
    if ids.is_empty() { return Ok(Vec::new()); }
    let (mut rows, _, feeds, attempts) = super::load_directions(conn, chateau, Some(ids), None).await?;
    let covered: BTreeSet<_> = feeds.into_iter().zip(attempts).collect();
    let sql_rows: Vec<crate::models::DirectionPatternRow> = d::source_direction_pattern
        .filter(d::chateau.eq(chateau)).filter(d::direction_pattern_id.eq_any(ids))
        .select(crate::schema::gtfs::SOURCE_DIRECTION_PATTERN_COLUMNS).load(conn).await?;
    rows.extend(sql_rows.into_iter().filter(|r| !covered.contains(&(r.onestop_feed_id.clone(), r.attempt_id.clone()))));
    Ok(rows)
}


pub async fn itinerary_metadata(conn: &mut AsyncPgConnection, chateau: &str, id: &str) -> QueryResult<Vec<crate::models::ItineraryPatternMeta>> {
    itinerary_metadata_batch(conn, chateau, &[id.to_owned()]).await
}
pub async fn itinerary_metadata_batch(conn: &mut AsyncPgConnection, chateau: &str, ids: &[String]) -> QueryResult<Vec<crate::models::ItineraryPatternMeta>> {
    use crate::schema::gtfs::itinerary_pattern_meta::dsl as i;
    let mut rows = i::itinerary_pattern_meta.filter(i::chateau.eq(chateau)).filter(i::itinerary_pattern_id.eq_any(ids))
        .select(crate::models::ItineraryPatternMeta::as_select()).load(conn).await?;
    for g in native_generations(conn, Some(chateau)).await? {
        for id in ids {
            if let Some(m) = g.pattern_metadata(id).map_err(native_error)? { rows.push(m); }
        }
    }
    Ok(rows)
}


/// Native text search is distinct from the SQL/Elasticsearch search pipeline.
/// Return bounded identities; HTTP hydration uses the same mixed readers.
pub async fn native_search(conn: &mut AsyncPgConnection, section: &str, query: &str) -> QueryResult<Vec<(String, String)>> {
    let mut hits = Vec::new();
    for g in native_generations(conn, None).await? {
        g.search_metadata(section, query, 100, |id, v| {
            if section != "stops" || stop(&g, v)?.allowed_spatial_query {
                hits.push((g.identity().chateau.clone(), id.to_owned()));
            }
            Ok(())
        }).map_err(native_error)?;
    }
    hits.sort_unstable();
    hits.dedup();
    hits.truncate(100);
    Ok(hits)
}


pub async fn nearby_stop_cluster(conn: &mut AsyncPgConnection, points: &[(f64,f64)], degrees: f64) -> QueryResult<Vec<Stop>> {
    use crate::schema::gtfs::stops::dsl as s;
    use diesel::sql_types::Text;
    if points.is_empty() { return Ok(Vec::new()); }
    if !degrees.is_finite() || degrees < 0. || points.iter().any(|(x,y)| !x.is_finite() || !y.is_finite()) {
        return Err(native_error(io::Error::other("invalid stop search cluster")));
    }
    let wkt = format!("SRID=4326;MULTIPOINT({})", points.iter().map(|(x,y)| format!("{x} {y}")).collect::<Vec<_>>().join(","));
    let distance = diesel::dsl::sql::<Bool>("ST_DWithin(gtfs.stops.point, ST_GeomFromEWKT(")
        .bind::<Text,_>(wkt).sql("), ").bind::<Double,_>(degrees).sql(")");
    let mut rows = s::stops.filter(s::allowed_spatial_query.eq(true)).filter(distance)
        .select(Stop::as_select()).load(conn).await?;
    for g in native_generations(conn, None).await? {
        let mut seen = BTreeSet::new();
        for &(x,y) in points {
            let bounds = Bounds::new(x-degrees,y-degrees,x+degrees,y+degrees).map_err(native_error)?;
            g.visit_stops(bounds, |v| {
                let s = stop(&g,v)?;
                if s.allowed_spatial_query && s.point.as_ref().is_some_and(|p| (p.x-x).hypot(p.y-y) <= degrees)
                    && seen.insert(s.gtfs_id.clone()) { rows.push(s); }
                Ok(())
            }).map_err(native_error)?;
        }
    }
    Ok(rows)
}

/// Authoritative feed inventory for native-only chateaux.
pub async fn native_feed_inventory(conn: &mut AsyncPgConnection) -> QueryResult<Vec<(String,String)>> {
    Ok(native_generations(conn, None).await?.into_iter().map(|g| (g.identity().chateau.clone(), g.identity().feed.clone())).collect())
}

/// Native geometry tap candidates; distance is refined against each segment
/// in local metres, not merely the R-tree bounding box. SQL corridor geometry
/// stays in the SQL route-hit endpoint.
pub async fn native_route_hits(conn: &mut AsyncPgConnection, lon: f64, lat: f64,
    radius: f64, bounds: Bounds, layers: &[crate::map_layer_category::MapLayerCategory],
) -> QueryResult<Vec<(Route, f64)>> {
    let mut hits = Vec::new();
    for g in native_generations(conn, None).await? {
        let mut matches = std::collections::BTreeMap::<String, f64>::new();
        g.visit_shapes(bounds, |shape| {
            if !shape.allowed_spatial_query || !layers.iter().any(|l| l.contains(shape.route_type)) { return Ok(()); }
            let points = &shape.linestring.points;
            let scale = lat.to_radians().cos() * 111_320.;
            let local = |p: &postgis_diesel::types::Point| ((p.x-lon)*scale, (p.y-lat)*111_320.);
            let mut distance = f64::INFINITY;
            for segment in points.windows(2) {
                let ((ax,ay),(bx,by)) = (local(&segment[0]),local(&segment[1]));
                let (dx,dy) = (bx-ax,by-ay);
                let length = dx*dx+dy*dy;
                let t = if length > 0. { (-(ax*dx+ay*dy)/length).clamp(0.,1.) } else { 0. };
                distance = distance.min((ax+t*dx).hypot(ay+t*dy));
            }
            if distance <= radius {
                for id in shape.routes.into_iter().flatten().flatten() {
                    matches.entry(id).and_modify(|d| *d = d.min(distance)).or_insert(distance);
                }
            }
            Ok(())
        }).map_err(native_error)?;
        let mut sorted: Vec<_> = matches.into_iter().collect();
        sorted.sort_by(|a,b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
        for (id, distance) in sorted.into_iter().take(32) {
            if let Some(v) = g.metadata("routes", &id).map_err(native_error)? {
                hits.push((route(&g,v).map_err(native_error)?,distance));
            }
        }
    }
    Ok(hits)
}


/// For legacy HTTP binaries using tokio-postgres or sqlx: caller must query
/// source_registry and pass every registered configured native feed ID.
pub fn native_routes_excluding_registered(chateau: Option<&str>, feed: Option<&str>, id: Option<&str>,
    registered: &std::collections::HashSet<String>) -> io::Result<Vec<Route>> {
    let mut rows = Vec::new();
    for g in super::native_generations_excluding(chateau,registered)? {
        if feed.is_some_and(|f| f != g.identity().feed) { continue; }
        if let Some(id) = id {
            if let Some(v) = g.metadata("routes",id)? { rows.push(route(&g,v)?); }
        } else {
            g.visit_metadata("routes",|_,v| { rows.push(route(&g,v)?); Ok(()) })?;
        }
    }
    Ok(rows)
}
