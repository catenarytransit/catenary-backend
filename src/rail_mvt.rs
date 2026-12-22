//! Single-layer MVT encoding for rail tiles. PostGIS handles indexed selection,
//! projection and clipping; Rust owns the feature schema and protobuf dictionaries.
use prost::Message;
use sqlx::{PgPool, Row};
use std::collections::HashMap;

use catenary::shape_fetcher::{INTERCITY_RAIL_V2_CACHE_MAX_ZOOM, LOCAL_RAIL_V2_CACHE_MAX_ZOOM};
const EXTENT: u32 = 4096;
// Overview zooms already use projected, precomputed corridor geometry.
const NATIVE_MVT_MAX_ZOOM: u8 = 11;
pub const EUROPE_REFRESH_MIN_ZOOM: u8 = 5;
pub const EUROPE_REFRESH_MAX_ZOOM: u8 = 9;

/// Refresh both unified rail modes on affected tiles overlapping European coverage.
/// Local rail still uses the normal mixed query on partially covered tiles.
pub fn refresh_on_invalidation(z: u8, x: u32, y: u32) -> bool {
    (EUROPE_REFRESH_MIN_ZOOM..=EUROPE_REFRESH_MAX_ZOOM).contains(&z)
        && corridor_tile(Mode::Rail, z, x, y)
}

// Envelope of the supplied Great Britain polygon (WGS84). Include the
// MVT buffer so that a tile adjacent to the envelope still draws its edges.
pub fn intersects_great_britain(z: u8, x: u32, y: u32) -> bool {
    if z > 22 || x >= (1u32 << z) || y >= (1u32 << z) {
        return false;
    }
    let n = 2_f64.powi(i32::from(z));
    let tile_x = |lon: f64| (lon + 180.0) / 360.0 * n;
    let tile_y = |lat: f64| (1.0 - lat.to_radians().tan().asinh() / std::f64::consts::PI) * n / 2.0;
    let margin = 64.0 / f64::from(EXTENT);
    let x = f64::from(x);
    let y = f64::from(y);
    x + 1.0 + margin >= tile_x(-8.2619451)
        && x - margin <= tile_x(2.8512064)
        && y + 1.0 + margin >= tile_y(60.1961343)
        && y - margin <= tile_y(49.2112376)
}

// Conservative European rail coverage in WGS84, ordered west, south, east, north.
// Choose the query once for the entire buffered tile, including border tiles.
const EUROPE: &[(f64, f64, f64, f64)] = &[
    (-25.0, 38.0, 11.0, 72.0),
    (-12.0, 36.0, -2.0, 72.0),
    (-12.0, 37.0, 3.0, 72.0),
    (-25.0, 39.0, 26.0, 72.0),
    (12.4, 36.5, 18.0, 72.0),
    (19.0, 36.0, 25.5, 72.0),
    (-25.0, 42.2, 40.0, 72.0),
    (-25.0, 47.0, 46.0, 72.0),
];

pub fn corridor_tile(mode: Mode, z: u8, x: u32, y: u32) -> bool {
    let n = 2_f64.powi(i32::from(z));
    let margin = 64.0 / f64::from(EXTENT);
    let lon = |x: f64| x / n * 360.0 - 180.0;
    let lat = |y: f64| {
        ((1.0 - 2.0 * y / n) * std::f64::consts::PI)
            .sinh()
            .atan()
            .to_degrees()
    };
    let west = lon(f64::from(x) - margin);
    let east = lon(f64::from(x) + 1.0 + margin);
    let south = lat(f64::from(y) + 1.0 + margin);
    let north = lat(f64::from(y) - margin);
    EUROPE.iter().any(|&(w, s, e, n)| match mode {
        Mode::Rail => west <= e && east >= w && south <= n && north >= s,
        // Keep the local overview fallback on partially covered tiles.
        Mode::Local => west >= w && east <= e && south >= s && north <= n,
    })
}

fn use_original_shapes(z: u8) -> bool {
    z <= LOCAL_RAIL_V2_CACHE_MAX_ZOOM
}

#[derive(Clone, PartialEq, Message)]
struct Tile {
    #[prost(message, repeated, tag = "3")]
    layers: Vec<Layer>,
}
#[derive(Clone, PartialEq, Message)]
struct Layer {
    #[prost(string, required, tag = "1")]
    name: String,
    #[prost(message, repeated, tag = "2")]
    features: Vec<Feature>,
    #[prost(string, repeated, tag = "3")]
    keys: Vec<String>,
    #[prost(message, repeated, tag = "4")]
    values: Vec<Value>,
    #[prost(uint32, optional, tag = "5")]
    extent: Option<u32>,
    #[prost(uint32, required, tag = "15")]
    version: u32,
}
#[derive(Clone, PartialEq, Message)]
struct Feature {
    #[prost(uint32, repeated, packed = "true", tag = "2")]
    tags: Vec<u32>,
    #[prost(uint32, optional, tag = "3")]
    geometry_type: Option<u32>,
    #[prost(uint32, repeated, packed = "true", tag = "4")]
    geometry: Vec<u32>,
}
#[derive(Clone, PartialEq, Message)]
struct Value {
    #[prost(string, optional, tag = "1")]
    string_value: Option<String>,
    #[prost(int64, optional, tag = "4")]
    int_value: Option<i64>,
    #[prost(bool, optional, tag = "7")]
    bool_value: Option<bool>,
    #[prost(double, optional, tag = "3")]
    double_value: Option<f64>,
}

#[derive(Clone, Eq, PartialEq, Hash)]
enum Property {
    Text(String),
    Int(i64),
    Bool(bool),
    Double(u64),
}
impl Property {
    fn value(&self) -> Value {
        let mut v = Value::default();
        match self {
            Self::Text(s) => v.string_value = Some(s.clone()),
            Self::Int(i) => v.int_value = Some(*i),
            Self::Bool(b) => v.bool_value = Some(*b),
            Self::Double(bits) => v.double_value = Some(f64::from_bits(*bits)),
        }
        v
    }
}

#[derive(Default)]
struct Encoder {
    features: Vec<Feature>,
    keys: Vec<String>,
    key_ids: HashMap<String, u32>,
    values: Vec<Value>,
    value_ids: HashMap<Property, u32>,
}
impl Encoder {
    fn add(&mut self, geometry: Vec<u32>, properties: Vec<(&str, Property)>) {
        if geometry.is_empty() {
            return;
        }
        let mut tags = Vec::with_capacity(properties.len() * 2);
        for (key, value) in properties {
            let key_id = *self.key_ids.entry(key.to_owned()).or_insert_with(|| {
                let id = self.keys.len() as u32;
                self.keys.push(key.to_owned());
                id
            });
            let value_id = *self.value_ids.entry(value.clone()).or_insert_with(|| {
                let id = self.values.len() as u32;
                self.values.push(value.value());
                id
            });
            tags.extend([key_id, value_id]);
        }
        self.features.push(Feature {
            tags,
            geometry_type: Some(2),
            geometry,
        });
    }
    fn finish(self) -> Vec<u8> {
        Tile {
            layers: vec![Layer {
                name: "data".into(),
                version: 2,
                extent: Some(EXTENT),
                features: self.features,
                keys: self.keys,
                values: self.values,
            }],
        }
        .encode_to_vec()
    }
}

// Standard 2D little/big endian WKB, emitted by ST_AsBinary after clipping.
// The MVT coordinate cursor is shared across all parts of a feature.
struct Wkb<'a> {
    bytes: &'a [u8],
    offset: usize,
}
impl Wkb<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let end = self.offset.checked_add(N)?;
        let out = self.bytes.get(self.offset..end)?.try_into().ok()?;
        self.offset = end;
        Some(out)
    }
    fn header(&mut self) -> Option<(bool, u32)> {
        let le = match self.take::<1>()?[0] {
            0 => false,
            1 => true,
            _ => return None,
        };
        Some((le, self.u32(le)?))
    }
    fn u32(&mut self, le: bool) -> Option<u32> {
        let bytes = self.take::<4>()?;
        Some(if le {
            u32::from_le_bytes(bytes)
        } else {
            u32::from_be_bytes(bytes)
        })
    }
    fn f64(&mut self, le: bool) -> Option<f64> {
        let bytes = self.take::<8>()?;
        Some(if le {
            f64::from_le_bytes(bytes)
        } else {
            f64::from_be_bytes(bytes)
        })
    }
    fn line(&mut self, le: bool, cursor: &mut [i32; 2], out: &mut Vec<u32>) -> Option<()> {
        let count = self.u32(le)? as usize;
        if count > self.bytes.len().saturating_sub(self.offset) / 16 {
            return None;
        }
        let mut points = Vec::with_capacity(count);
        for _ in 0..count {
            let x = self.f64(le)?;
            let y = self.f64(le)?;
            // Clipped MVT coordinates have a 64-unit buffer.
            if !x.is_finite()
                || !y.is_finite()
                || !(-64.0..=4160.0).contains(&x)
                || !(-64.0..=4160.0).contains(&y)
            {
                return None;
            }
            let p = [x.round() as i32, y.round() as i32];
            if points.last() != Some(&p) {
                points.push(p);
            }
        }
        if points.len() < 2 {
            return Some(());
        }
        out.push(9); // MoveTo, count 1
        encode_point(points[0], cursor, out);
        out.push((((points.len() - 1) as u32) << 3) | 2); // LineTo
        for &p in &points[1..] {
            encode_point(p, cursor, out);
        }
        Some(())
    }
}
fn encode_point(p: [i32; 2], cursor: &mut [i32; 2], out: &mut Vec<u32>) {
    for i in 0..2 {
        let d = p[i] - cursor[i];
        out.push(((d << 1) ^ (d >> 31)) as u32);
    }
    *cursor = p;
}
fn geometry_commands(bytes: &[u8]) -> Option<Vec<u32>> {
    let mut w = Wkb { bytes, offset: 0 };
    let (le, kind) = w.header()?;
    let mut out = Vec::new();
    let mut cursor = [0, 0];
    match kind {
        2 => w.line(le, &mut cursor, &mut out)?,
        5 => {
            let n = w.u32(le)? as usize;
            if n > bytes.len().saturating_sub(w.offset) / 9 {
                return None;
            }
            for _ in 0..n {
                let (le, kind) = w.header()?;
                if kind != 2 {
                    return None;
                }
                w.line(le, &mut cursor, &mut out)?;
            }
        }
        _ => return None,
    }
    (w.offset == bytes.len()).then_some(out)
}

#[derive(Clone, Copy)]
pub enum Mode {
    Rail,
    Local,
}
impl Mode {
    fn cache_max_zoom(self) -> u8 {
        match self {
            Self::Rail => INTERCITY_RAIL_V2_CACHE_MAX_ZOOM,
            Self::Local => LOCAL_RAIL_V2_CACHE_MAX_ZOOM,
        }
    }
    fn cache_category(self) -> i16 {
        use catenary::shape_fetcher::{Category, tile_category_to_number};
        tile_category_to_number(&match self {
            Self::Rail => Category::IntercityRailV2,
            Self::Local => Category::LocalRailV2,
        })
    }
    fn predicate(self, alias: &str) -> String {
        match self {
            Self::Rail => format!("{alias}.route_type = 2"),
            Self::Local => format!("{alias}.route_type IN (0,1,5,7,12)"),
        }
    }
}

/// Simplify the already projected overview LOD only between stored zoom levels.
/// Keep the stored LOD column in the spatial predicate for GiST index selection.
pub fn corridor_overview_geometry(z: u8, lod: &str) -> String {
    let tolerance = match z {
        0..=5 => 1200.0,
        6 => 600.0,
        7 => 300.0,
        8 => 150.0,
        10 => 37.5,
        _ => return lod.to_owned(),
    };
    format!("ST_Simplify({lod}, {tolerance}, true)")
}

pub fn rail_segments_query(z: u8, x: u32, y: u32, scope: &str, mode: &str) -> String {
    let simplification = (360.0_f32 / 2u32.pow(u32::from(z) + 1) as f32) * 0.001;
    let (geometry, filter) = if z <= 11 {
        let geom = if z <= 9 { "geom_z9" } else { "geom_z11" };
        (
            corridor_overview_geometry(z, geom),
            format!("{geom} && ST_TileEnvelope({z},{x},{y}, margin => 64.0/4096)"),
        )
    } else {
        (
            format!("ST_Transform(ST_Simplify(linestring, {simplification}), 3857)"),
            format!(
                "linestring && ST_Transform(ST_TileEnvelope({z},{x},{y}, margin => 64.0/4096),4326)"
            ),
        )
    };
    let defer = z <= 11 || corridor_tile(Mode::Rail, z, x, y);
    let memberships = if defer && scope == "use_for_map" && mode != "route_type IN (0,1,5,7,12)" {
        "CASE WHEN scope <> 'operator_map' OR route_type <> 2 THEN array_to_json(routes)::text END AS routes,
         CASE WHEN scope <> 'operator_map' OR route_type <> 2 THEN route_members::text END AS route_members"
    } else {
        "array_to_json(routes)::text AS routes, route_members::text AS route_members"
    };
    format!(
        r#"
SELECT COALESCE(ST_AsMVT(q, 'data', 4096, 'geom'), ''::bytea)
FROM (
    SELECT onestop_feed_id, chateau, segment_id AS shape_id, segment_id,
           'segment'::text AS geometry_type, route_id, agency_id, scope, group_id, {memberships}, route_type,
           route_label, color, text_color, from_station_id, to_station_id,
           from_node_id, to_node_id, source_shape_id, length_m, stop_to_stop_generated,
           ST_AsMVTGeom({geometry},
               ST_TileEnvelope({z}, {x}, {y}), 4096, 64, true) AS geom
    FROM gtfs.rail_map_corridors
    WHERE allowed_spatial_query AND ({scope}) AND ({mode})
      AND {filter}
) q
"#
    )
}

// Keep selection and clipping identical for the native and Rust encoders.
fn segment_sql(mode: Mode, z: u8, x: u32, y: u32) -> String {
    let defer =
        matches!(mode, Mode::Rail) && (z <= NATIVE_MVT_MAX_ZOOM || corridor_tile(mode, z, x, y));
    segment_sql_with_geometry(mode, z, false, defer)
}

fn geometry_wrapper(native: bool) -> (&'static str, &'static str) {
    if native {
        ("", "")
    } else {
        ("ST_AsBinary(", ")")
    }
}

fn segment_sql_with_geometry(mode: Mode, z: u8, native: bool, defer: bool) -> String {
    // Null the large fields before transferring detail rows to Birch.
    let memberships = if defer {
        "CASE WHEN s.scope <> 'operator_map' THEN s.routes END AS routes,
         CASE WHEN s.scope <> 'operator_map' THEN s.route_members::text END AS route_members"
    } else {
        "s.routes, s.route_members::text AS route_members"
    };
    let (prefix, suffix) = geometry_wrapper(native);
    let predicate = mode.predicate("s");
    let (geom, spatial_filter) = if z <= 11 {
        let lod = if z <= 9 { "geom_z9" } else { "geom_z11" };
        (
            corridor_overview_geometry(z, &format!("s.{lod}")),
            format!("s.{lod} && ST_TileEnvelope($1,$2,$3, margin => 64.0/4096)"),
        )
    } else {
        (
            "ST_Transform(s.linestring,3857)".to_owned(),
            "s.linestring && ST_Transform(ST_TileEnvelope($1,$2,$3, margin => 64.0/4096),4326)"
                .to_owned(),
        )
    };
    format!(
        r#"
SELECT s.onestop_feed_id, s.chateau, s.segment_id AS shape_id,
       s.segment_id, s.route_id, s.agency_id, s.scope, s.group_id,
       s.from_station_id, s.to_station_id, s.from_node_id, s.to_node_id,
       s.source_shape_id, s.length_m, {memberships}, s.route_type, s.color,
       s.text_color, s.route_label, s.stop_to_stop_generated,
       {prefix}ST_CollectionExtract(ST_AsMVTGeom(
           {geom},
           ST_TileEnvelope($1,$2,$3), 4096, 64, true), 2){suffix} AS geom
FROM gtfs.rail_map_corridors s
WHERE s.allowed_spatial_query AND s.use_for_map AND ({predicate})
  AND {spatial_filter}
"#
    )
}
fn original_sql(mode: Mode) -> String {
    original_sql_with_geometry(mode, false)
}

fn original_sql_with_geometry(mode: Mode, native: bool) -> String {
    let (prefix, suffix) = geometry_wrapper(native);
    let predicate = mode.predicate("s");
    // Maple materializes full shape coverage during feed promotion.
    format!(
        r#"
SELECT s.onestop_feed_id, s.chateau, s.shape_id,
       s.routes, s.route_type, s.color, s.text_color, s.route_label,
       coalesce(s.stop_to_stop_generated,false) AS stop_to_stop_generated,
       {prefix}ST_CollectionExtract(ST_AsMVTGeom(
           ST_Transform(ST_Simplify(s.linestring, $4),3857),
           ST_TileEnvelope($1,$2,$3),4096,64,true),2){suffix} AS geom
FROM gtfs.shapes s
WHERE s.allowed_spatial_query AND ({predicate}) AND NOT s.rail_segmented
  AND s.linestring && ST_Transform(ST_TileEnvelope($1,$2,$3, margin => 64.0/4096),4326)
"#
    )
}

fn detail_original_sql(mode: Mode, z: u8, x: u32, y: u32) -> Option<String> {
    if !use_original_shapes(z) || (matches!(mode, Mode::Rail) && corridor_tile(mode, z, x, y)) {
        return None;
    }
    Some(original_sql(mode))
}

// Use one aggregate over both feature kinds so there is exactly one "data"
// layer and a shared protobuf dictionary. All existing public properties
// remain available; slimming the schema requires a separate client migration.
fn native_overview_sql(mode: Mode, z: u8) -> String {
    debug_assert!(z <= NATIVE_MVT_MAX_ZOOM && use_original_shapes(z));
    let segments = segment_sql_with_geometry(mode, z, true, matches!(mode, Mode::Rail));
    let originals = original_sql_with_geometry(mode, true);
    format!(
        r#"
WITH segments AS (
    {segments}
), originals AS (
    SELECT o.*, array_remove(coalesce(o.routes, ARRAY[]::text[]), NULL) AS clean_routes
    FROM ({originals}) o
)
SELECT coalesce(ST_AsMVT(q, 'data', 4096, 'geom'), ''::bytea)
FROM (
    SELECT onestop_feed_id, chateau, shape_id, color, text_color, route_label,
           CASE WHEN routes IS NOT NULL THEN array_to_json(array_remove(routes, NULL))::text END AS routes,
           route_type::bigint AS route_type, stop_to_stop_generated,
           'segment'::text AS geometry_type, route_members, segment_id,
           route_id, agency_id, scope, group_id, from_station_id, to_station_id,
           from_node_id, to_node_id, source_shape_id,
           CASE WHEN length_m > '-Infinity'::float8 AND length_m < 'Infinity'::float8
                THEN length_m END AS length_m, geom
    FROM segments
    UNION ALL
    SELECT onestop_feed_id, chateau, shape_id, color, text_color, route_label,
           array_to_json(clean_routes)::text AS routes,
           route_type::bigint, stop_to_stop_generated,
           'original'::text, NULL::text, NULL::text,
           CASE WHEN cardinality(clean_routes) = 1 THEN clean_routes[1] END,
           NULL::text, 'original'::text, NULL::text, NULL::text, NULL::text,
           NULL::text, NULL::text, shape_id, NULL::float8, geom
    FROM originals
) q
"#
    )
}

fn corridor_overview_sql(mode: Mode, z: u8, x: u32, y: u32) -> String {
    let predicate = mode.predicate("s");
    rail_segments_query(
        z,
        x,
        y,
        "use_for_map",
        predicate.trim_start_matches("s."),
    )
}

async fn encode_native_overview(
    conn: &mut sqlx::PgConnection,
    mode: Mode,
    z: u8,
    x: u32,
    y: u32,
    simplification: f64,
) -> Result<Vec<u8>, sqlx::Error> {
    let bytes = if corridor_tile(mode, z, x, y) {
        let sql = corridor_overview_sql(mode, z, x, y);
        // The shared query embeds coordinates. Avoid caching a statement per tile.
        sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(sql))
            .persistent(false)
            .fetch_one(conn)
            .await?
    } else {
        let sql = native_overview_sql(mode, z);
        sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(sql))
            .bind(i32::from(z))
            .bind(x as i32)
            .bind(y as i32)
            .bind(simplification)
            .fetch_one(conn)
            .await?
    };
    // ST_AsMVT emits no bytes for an empty result; preserve our existing
    // explicit empty data layer for clients and cached empty tiles.
    Ok(if bytes.is_empty() {
        Encoder::default().finish()
    } else {
        bytes
    })
}

fn encode_row(
    encoder: &mut Encoder,
    row: &sqlx::postgres::PgRow,
    segment: bool,
) -> Result<(), sqlx::Error> {
    let bytes: Option<Vec<u8>> = row.try_get("geom")?;
    let Some(geometry) = bytes.as_deref().and_then(geometry_commands) else {
        return Ok(());
    };
    if geometry.is_empty() {
        return Ok(());
    }
    let mut props = Vec::new();
    let keys = [
        "onestop_feed_id",
        "chateau",
        "shape_id",
        "color",
        "text_color",
        "route_label",
    ];
    for key in keys {
        if let Some(v) = row.try_get::<Option<String>, _>(key)? {
            props.push((key, Property::Text(v)));
        }
    }
    let inline = row.try_get::<Option<Vec<Option<String>>>, _>("routes")?;
    let has_routes = inline.is_some() || !segment;
    let routes = inline
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    if has_routes {
        props.push((
            "routes",
            Property::Text(serde_json::to_string(&routes).expect("string array")),
        ));
    }
    props.push((
        "route_type",
        Property::Int(i64::from(row.try_get::<i16, _>("route_type")?)),
    ));
    props.push((
        "stop_to_stop_generated",
        Property::Bool(row.try_get("stop_to_stop_generated")?),
    ));
    props.push((
        "geometry_type",
        Property::Text(if segment { "segment" } else { "original" }.into()),
    ));
    if segment {
        if let Some(v) = row.try_get::<Option<String>, _>("route_members")? {
            props.push(("route_members", Property::Text(v)));
        }
        for key in [
            "segment_id",
            "route_id",
            "agency_id",
            "scope",
            "group_id",
            "from_station_id",
            "to_station_id",
            "from_node_id",
            "to_node_id",
            "source_shape_id",
        ] {
            if let Some(v) = row.try_get::<Option<String>, _>(key)? {
                props.push((key, Property::Text(v)));
            }
        }
        let length: f64 = row.try_get("length_m")?;
        if length.is_finite() {
            props.push(("length_m", Property::Double(length.to_bits())));
        }
    } else {
        // Adapt legacy geometry into the same property contract. Do not invent
        // station IDs or imply a legacy shape is a consolidated graph edge.
        let id: String = row.try_get("shape_id")?;
        props.push(("source_shape_id", Property::Text(id)));
        props.push(("scope", Property::Text("original".into())));
        if routes.len() == 1 {
            props.push(("route_id", Property::Text(routes[0].clone())));
        }
    }
    encoder.add(geometry, props);
    Ok(())
}

async fn encode_rust_tile(
    conn: &mut sqlx::PgConnection,
    mode: Mode,
    z: u8,
    x: u32,
    y: u32,
    simplification: f64,
) -> Result<Vec<u8>, sqlx::Error> {
    let mut encoder = Encoder::default();
    {
        let sql = segment_sql(mode, z, x, y);
        // Only the internal Mode predicate is interpolated; tile values are bound.
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(i32::from(z))
            .bind(x as i32)
            .bind(y as i32)
            .fetch_all(&mut *conn)
            .await?;
        for row in &rows {
            encode_row(&mut encoder, row, true)?;
        }
    }
    if let Some(sql) = detail_original_sql(mode, z, x, y) {
        // Only internal mode predicates are interpolated.
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(i32::from(z))
            .bind(x as i32)
            .bind(y as i32)
            .bind(simplification)
            .fetch_all(&mut *conn)
            .await?;
        for row in &rows {
            encode_row(&mut encoder, row, false)?;
        }
    }
    Ok(encoder.finish())
}

pub async fn build_tile(
    pool: &PgPool,
    z: u8,
    x: u32,
    y: u32,
    mode: Mode,
) -> Result<Vec<u8>, sqlx::Error> {
    let cache_eligible = z <= mode.cache_max_zoom();
    let category = mode.cache_category();
    // Cache through the mode-specific limit, shared with Maple invalidation.
    // A bounded lifetime also covers missed invalidations or an old snapshot
    // completing just after Maple invalidates the corresponding tile.
    if cache_eligible {
        match sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT mvt_data FROM gtfs.tile_storage WHERE category = $1 AND z = $2 AND x = $3 AND y = $4 AND added_time > now() - interval '1 hour'"
        ).bind(category).bind(i16::from(z)).bind(x as i32).bind(y as i32)
            .fetch_optional(pool).await {
            Ok(Some(bytes)) => return Ok(bytes),
            Ok(None) => {},
            Err(err) => log::warn!("rail v2 tile cache read failed: {err}"),
        }
    }
    let simplification = 360.0 / 2_f64.powi(i32::from(z) + 1) * 0.001;
    // A repeatable-read snapshot avoids a feed promotion occurring between the
    // two independent queries, which would otherwise hide both representations.
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let snapshot_time = if cache_eligible {
        Some(
            sqlx::query_scalar::<_, jiff_sqlx::Timestamp>("SELECT transaction_timestamp()")
                .fetch_one(&mut *tx)
                .await?,
        )
    } else {
        None
    };
    let bytes = if z <= NATIVE_MVT_MAX_ZOOM {
        encode_native_overview(&mut tx, mode, z, x, y, simplification).await?
    } else {
        encode_rust_tile(&mut tx, mode, z, x, y, simplification).await?
    };
    tx.commit().await?;
    if let Some(snapshot_time) = snapshot_time {
        // Store the completed combined MVT, including empty tiles. Concurrent
        // cache misses must not overwrite a more recent snapshot.
        if let Err(err) = sqlx::query(
            "INSERT INTO gtfs.tile_storage (category,z,x,y,mvt_data,added_time)
             VALUES ($1,$2,$3,$4,$5,$6)
             ON CONFLICT (category,z,x,y) DO UPDATE
             SET mvt_data = EXCLUDED.mvt_data, added_time = EXCLUDED.added_time
             WHERE gtfs.tile_storage.added_time <= EXCLUDED.added_time",
        )
        .bind(category)
        .bind(i16::from(z))
        .bind(x as i32)
        .bind(y as i32)
        .bind(bytes.as_slice())
        .bind(snapshot_time)
        .execute(pool)
        .await
        {
            log::warn!("rail v2 tile cache write failed: {err}");
        }
    }
    Ok(bytes)
}

/// Force regeneration from currently promoted shapes, bypassing the cache read.
/// A single INSERT ... SELECT replaces the bytes and timestamp atomically,
/// even for an empty tile. An older Birch snapshot cannot overwrite it.
pub async fn refresh_overview_tile(
    conn: &mut diesel_async::AsyncPgConnection,
    mode: Mode,
    z: u8,
    x: u32,
    y: u32,
) -> Result<(), diesel::result::Error> {
    use diesel::sql_types::{Binary, Double, Integer};
    use diesel_async::RunQueryDsl;

    debug_assert!(refresh_on_invalidation(z, x, y));
    let corridor_only = corridor_tile(mode, z, x, y);
    let (query, empty_param) = if corridor_only {
        (corridor_overview_sql(mode, z, x, y), "$1")
    } else {
        (native_overview_sql(mode, z), "$5")
    };
    let category = mode.cache_category();
    let sql = format!(
        "INSERT INTO gtfs.tile_storage (category,z,x,y,mvt_data,added_time)
         SELECT {category},{z},{x},{y},
                COALESCE(NULLIF(({query}), ''::bytea), {empty_param}),
                statement_timestamp()
         ON CONFLICT (category,z,x,y) DO UPDATE
         SET mvt_data = EXCLUDED.mvt_data, added_time = EXCLUDED.added_time
         WHERE gtfs.tile_storage.added_time <= EXCLUDED.added_time"
    );
    let empty = Encoder::default().finish();
    if corridor_only {
        diesel::sql_query(sql)
            .bind::<Binary, _>(empty)
            .execute(conn)
            .await?;
    } else {
        let simplification = 360.0 / 2_f64.powi(i32::from(z) + 1) * 0.001;
        diesel::sql_query(sql)
            .bind::<Integer, _>(i32::from(z))
            .bind::<Integer, _>(x as i32)
            .bind::<Integer, _>(y as i32)
            .bind::<Double, _>(simplification)
            .bind::<Binary, _>(empty)
            .execute(conn)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn line(points: &[[f64; 2]]) -> Vec<u8> {
        let mut bytes = vec![1];
        bytes.extend(2u32.to_le_bytes());
        bytes.extend((points.len() as u32).to_le_bytes());
        for p in points {
            for v in p {
                bytes.extend(v.to_le_bytes());
            }
        }
        bytes
    }
    #[test]
    fn european_refresh_is_inclusive_from_zoom_five_through_nine() {
        assert!(!refresh_on_invalidation(0, 0, 0));
        assert!(!refresh_on_invalidation(4, 7, 5));
        assert!(refresh_on_invalidation(5, 16, 11));
        assert!(refresh_on_invalidation(9, 259, 176)); // Paris
        assert!(!refresh_on_invalidation(10, 518, 352));
        assert!(!refresh_on_invalidation(9, 81, 197)); // California
        assert!(refresh_on_invalidation(5, 15, 12)); // European border
        assert!(!corridor_tile(Mode::Local, 5, 15, 12));
    }

    #[test]
    fn unified_cache_keys_are_distinct() {
        assert_eq!(Mode::Rail.cache_category(), 5);
        assert_eq!(Mode::Local.cache_category(), 6);
        assert_eq!(Mode::Local.cache_max_zoom(), 12);
        assert_eq!(Mode::Rail.cache_max_zoom(), 13);
    }
    #[test]
    fn line_commands_and_shared_cursor() {
        let mut bytes = vec![1];
        bytes.extend(5u32.to_le_bytes());
        bytes.extend(2u32.to_le_bytes());
        bytes.extend(line(&[[1., 2.], [4., 2.]]));
        bytes.extend(line(&[[5., 1.], [5., 3.]]));
        assert_eq!(
            geometry_commands(&bytes),
            Some(vec![9, 2, 4, 10, 6, 0, 9, 2, 1, 10, 0, 4])
        );
        assert!(geometry_commands(&bytes[..bytes.len() - 1]).is_none());
    }
    #[test]
    fn one_layer_and_shared_dictionaries() {
        let mut enc = Encoder::default();
        for _ in 0..2 {
            enc.add(
                vec![9, 0, 0, 10, 2, 0],
                vec![("routes", Property::Text("[\"R\"]".into()))],
            );
        }
        let tile = Tile::decode(enc.finish().as_slice()).unwrap();
        assert_eq!(tile.layers.len(), 1);
        let l = &tile.layers[0];
        assert_eq!(l.name, "data");
        assert_eq!(l.features.len(), 2);
        assert_eq!(l.keys.len(), 1);
        assert_eq!(l.values.len(), 1);
        assert_eq!(l.features[1].tags, vec![0, 0]);
    }
    #[test]
    fn corridor_detail_is_worldwide_and_full_resolution() {
        for mode in [Mode::Rail, Mode::Local] {
            for z in [12, 13, 14, 15, 22] {
                let sql = segment_sql(mode, z, 0, 0);
                assert!(sql.contains("gtfs.rail_map_corridors"));
                assert!(sql.contains("ST_Transform(s.linestring,3857)"));
                assert!(sql.contains("s.linestring && ST_Transform(ST_TileEnvelope"));
                assert!(!sql.contains("f-networkrail"));
                assert!(!sql.contains("geom_z11"));
            }
            assert!(segment_sql(mode, 9, 0, 0).contains("s.geom_z9"));
            assert!(segment_sql(mode, 11, 0, 0).contains("s.geom_z11"));
        }
        assert!(!intersects_great_britain(255, 0, 0));
    }

    #[test]
    fn rail_uses_corridors_on_any_buffered_overlap() {
        assert!(corridor_tile(Mode::Rail, 11, 1037, 704)); // Paris
        assert!(corridor_tile(Mode::Rail, 0, 0, 0));
        assert!(corridor_tile(Mode::Rail, 5, 15, 12)); // Spain and Morocco
        assert!(!corridor_tile(Mode::Rail, 5, 5, 12)); // California
        assert!(!corridor_tile(Mode::Rail, 5, 28, 12)); // Japan
        assert!(corridor_tile(Mode::Local, 5, 15, 11));
        assert!(!corridor_tile(Mode::Local, 5, 15, 12));
        assert!(!original_sql(Mode::Rail).contains("ST_MakeEnvelope"));
    }

    #[test]
    fn european_rail_detail_uses_only_corridors() {
        for z in 12..=22 {
            let x = 2074 << (z - 12);
            let y = 1408 << (z - 12);
            assert!(detail_original_sql(Mode::Rail, z, x, y).is_none());
            assert_eq!(detail_original_sql(Mode::Local, z, x, y).is_some(), z == 12);
        }
        // California retains the full fallback. The western coverage boundary
        // at 25 degrees west crosses tile x=1763 at this latitude.
        assert_eq!(
            detail_original_sql(Mode::Rail, 12, 650, 1580),
            Some(original_sql(Mode::Rail))
        );
        assert!(detail_original_sql(Mode::Rail, 12, 1763, 1408).is_none());
        assert!(detail_original_sql(Mode::Local, 12, 1763, 1408).is_some());
    }

    #[test]
    fn corridor_overviews_use_simplified_lod_between_stored_zoom_levels() {
        for mode in [Mode::Rail, Mode::Local] {
            for (z, lod, tolerance) in [
                (0, "geom_z9", 1200.0),
                (4, "geom_z9", 1200.0),
                (5, "geom_z9", 1200.0),
                (6, "geom_z9", 600.0),
                (7, "geom_z9", 300.0),
                (8, "geom_z9", 150.0),
                (10, "geom_z11", 37.5),
            ] {
                let corridor = corridor_overview_sql(mode, z, 0, 0);
                assert!(corridor.contains(&format!(
                    "ST_AsMVTGeom(ST_Simplify({lod}, {tolerance}, true)"
                )));
                assert!(corridor.contains(&format!("AND {lod} && ST_TileEnvelope")));
                let mixed = native_overview_sql(mode, z);
                assert!(mixed.contains(&format!("ST_Simplify(s.{lod}, {tolerance}, true)")));
                assert!(mixed.contains(&format!("AND s.{lod} && ST_TileEnvelope")));
            }
            for (z, lod) in [(9, "geom_z9"), (11, "geom_z11")] {
                let corridor = corridor_overview_sql(mode, z, 0, 0);
                let mixed = native_overview_sql(mode, z);
                assert!(corridor.contains(&format!("ST_AsMVTGeom({lod},")));
                assert!(!corridor.contains("ST_Simplify("));
                assert!(mixed.contains(&format!("s.{lod},")));
                assert!(!mixed.contains("ST_Simplify(s.geom_z"));
            }
        }
    }

    #[test]
    fn native_overview_uses_one_aggregate_and_preserves_fallback() {
        assert_eq!(NATIVE_MVT_MAX_ZOOM, 11);
        for mode in [Mode::Rail, Mode::Local] {
            for z in [0, 3, 6, 9, 10, 11] {
                let sql = native_overview_sql(mode, z);
                assert_eq!(sql.matches("ST_AsMVT(q,").count(), 1);
                assert!(sql.contains("UNION ALL"));
                assert!(!sql.contains("ST_MakeEnvelope"));
                assert!(sql.contains("gtfs.rail_map_corridors"));
                assert!(sql.contains("gtfs.shapes"));
                assert!(sql.contains("NOT s.rail_segmented"));
                assert!(sql.contains("s.allowed_spatial_query AND s.use_for_map"));
                assert!(sql.contains("margin => 64.0/4096"));
                assert!(sql.contains(if z <= 9 { "s.geom_z9" } else { "s.geom_z11" }));
                assert!(sql.contains(&mode.predicate("s")));
                assert!(!sql.contains("ST_AsBinary"));
                assert!(sql.contains("route_members"));
                assert!(sql.contains("array_remove"));
            }
        }
    }

    #[test]
    fn operator_rail_defers_membership_in_europe_and_worldwide_overviews() {
        let mixed = native_overview_sql(Mode::Rail, 9);
        assert_eq!(
            mixed.matches("CASE WHEN s.scope <> 'operator_map'").count(),
            2
        );
        for z in 12..=22 {
            let x = 2074 << (z - 12);
            let y = 1408 << (z - 12);
            let marker = "CASE WHEN s.scope <> 'operator_map'";
            assert_eq!(segment_sql(Mode::Rail, z, x, y).matches(marker).count(), 2);
            assert!(!segment_sql(Mode::Local, z, x, y).contains(marker));
            assert!(
                !segment_sql(Mode::Rail, z, 650 << (z - 12), 1580 << (z - 12)).contains(marker)
            );
        }
        assert!(mixed.contains("array_to_json(clean_routes)"));
        for (z, mode, slim) in [
            (11, Mode::Rail, true),
            (12, Mode::Rail, false),
            (9, Mode::Local, false),
        ] {
            let predicate = mode.predicate("s");
            let sql = rail_segments_query(
                z,
                0,
                0,
                "use_for_map",
                predicate.trim_start_matches("s."),
            );
            assert_eq!(
                sql.matches("CASE WHEN scope <> 'operator_map'").count(),
                if slim { 2 } else { 0 }
            );
        }
    }

    #[test]
    fn raw_fallback_and_cache_zoom_boundaries() {
        for z in 0..=22 {
            assert_eq!(use_original_shapes(z), z <= 12);
            assert_eq!(z <= Mode::Local.cache_max_zoom(), z <= 12);
            assert_eq!(z <= Mode::Rail.cache_max_zoom(), z <= 13);
        }
        for mode in [Mode::Rail, Mode::Local] {
            let sql = original_sql(mode);
            assert!(sql.contains("s.routes, s.route_type"));
            assert!(sql.contains("NOT s.rail_segmented"));
            for forbidden in ["JOIN", "NOT EXISTS", "unnest", "rail_map_corridors"] {
                assert!(!sql.contains(forbidden), "{sql}");
            }
        }
        assert!(segment_sql(Mode::Local, 9, 0, 0).contains("IN (0,1,5,7,12)"));
        assert!(segment_sql(Mode::Rail, 13, 0, 0).contains("s.route_type = 2"));
    }
}
