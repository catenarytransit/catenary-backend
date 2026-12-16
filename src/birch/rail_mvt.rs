//! Single-layer MVT encoding for rail tiles. PostGIS handles indexed selection,
//! projection and clipping; Rust owns the feature schema and protobuf dictionaries.
use prost::Message;
use sqlx::{PgPool, Row};
use std::collections::HashMap;

use catenary::shape_fetcher::{INTERCITY_RAIL_V2_CACHE_MAX_ZOOM, LOCAL_RAIL_V2_CACHE_MAX_ZOOM};
const EXTENT: u32 = 4096;
// Overview zooms already use projected, precomputed corridor geometry.
const NATIVE_MVT_MAX_ZOOM: u8 = 11;

// Envelope of the supplied Great Britain polygon (WGS84). Include the
// MVT buffer so that a tile adjacent to the envelope still draws its edges.
pub(super) fn intersects_great_britain(z: u8, x: u32, y: u32) -> bool {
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

// Corridors provide worldwide geometry at every zoom. Raw shapes are only
// a low-zoom fallback for feeds that have not yet been fully segmented.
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
    #[prost(uint64, optional, tag = "1")]
    id: Option<u64>,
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
    #[prost(float, optional, tag = "2")]
    float_value: Option<f32>,
    #[prost(uint64, optional, tag = "5")]
    uint_value: Option<u64>,
    #[prost(sint64, optional, tag = "6")]
    sint_value: Option<i64>,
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
            id: None,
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
pub(super) enum Mode {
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

// Keep selection and clipping identical for the native and Rust encoders.
fn segment_sql(mode: Mode, z: u8) -> String {
    display_segment_sql(mode, z, false)
}

fn geometry_wrapper(native: bool) -> (&'static str, &'static str) {
    if native {
        ("", "")
    } else {
        ("ST_AsBinary(", ")")
    }
}

fn segment_sql_with_geometry(mode: Mode, z: u8, native: bool) -> String {
    let (prefix, suffix) = geometry_wrapper(native);
    let predicate = mode.predicate("s");
    let (geom, spatial_filter) = if z <= 11 {
        let lod = if z <= 9 { "geom_z9" } else { "geom_z11" };
        (
            format!("s.{lod}"),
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
       s.source_shape_id, s.length_m, s.routes, s.route_type, s.color,
       s.text_color, s.route_label, s.stop_to_stop_generated, s.route_members::text AS route_members,
       {prefix}ST_CollectionExtract(ST_AsMVTGeom(
           {geom},
           ST_TileEnvelope($1,$2,$3), 4096, 64, true), 2){suffix} AS geom
FROM gtfs.rail_map_corridors s
WHERE s.allowed_spatial_query AND s.use_for_map AND ({predicate})
  AND {spatial_filter}
"#
    )
}
// Production map tiles use the display read model at every zoom.
fn display_segment_sql(mode: Mode, z: u8, native: bool) -> String {
    let (prefix, suffix) = geometry_wrapper(native);
    let predicate = mode.predicate("s");
    let lod = if z <= 9 { "geom_z9" } else if z <= 11 { "geom_z11" } else { "geom" };
    format!(r#"
SELECT s.onestop_feed_id, s.chateau, coalesce(s.original_segment_id,s.corridor_id) AS shape_id,
       coalesce(s.original_segment_id,s.corridor_id) AS segment_id,
       s.route_id, s.agency_id, s.scope, s.group_id,
       s.from_station_id, s.to_station_id, s.from_node_id, s.to_node_id,
       s.source_shape_id, s.length_m, s.routes, s.route_type, s.color,
       s.text_color, s.route_label, s.stop_to_stop_generated, NULL::text AS route_members,
       CASE WHEN s.original_segment_id IS NULL THEN 'display' ELSE 'segment' END AS geometry_type,
       {prefix}ST_CollectionExtract(ST_AsMVTGeom(
           s.{lod}, ST_TileEnvelope($1,$2,$3),4096,64,true),2){suffix} AS geom
FROM gtfs.rail_display_corridors s
WHERE s.allowed_spatial_query AND ({predicate})
  AND s.{lod} && ST_TileEnvelope($1,$2,$3,margin => 64.0/4096)
"#)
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

// Use one aggregate over both feature kinds so there is exactly one "data"
// layer and a shared protobuf dictionary. All existing public properties
// remain available; slimming the schema requires a separate client migration.
fn native_overview_sql(mode: Mode, z: u8) -> String {
    native_overview_sql_for(mode, z, true)
}

fn native_overview_sql_for(mode: Mode, z: u8, display: bool) -> String {
    debug_assert!(z <= NATIVE_MVT_MAX_ZOOM && use_original_shapes(z));
    let segments = if display { display_segment_sql(mode, z, true) }
        else { segment_sql_with_geometry(mode, z, true) };
    let geometry_type = if display { "geometry_type" } else { "'segment'::text AS geometry_type" };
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
           array_to_json(array_remove(coalesce(routes, ARRAY[]::text[]), NULL))::text AS routes,
           route_type::bigint AS route_type, stop_to_stop_generated,
           {geometry_type}, route_members, segment_id,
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

async fn encode_native_overview(
    conn: &mut sqlx::PgConnection,
    mode: Mode,
    z: u8,
    x: u32,
    y: u32,
    simplification: f64,
) -> Result<Vec<u8>, sqlx::Error> {
    let bytes = sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(native_overview_sql(mode, z)))
        .bind(i32::from(z))
        .bind(x as i32)
        .bind(y as i32)
        .bind(simplification)
        .fetch_one(conn)
        .await?;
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
    let routes = row
        .try_get::<Option<Vec<Option<String>>>, _>("routes")?
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    props.push((
        "routes",
        Property::Text(serde_json::to_string(&routes).expect("string array")),
    ));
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
        Property::Text(if segment { row.try_get::<String, _>("geometry_type")? } else { "original".into() }),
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
        let sql = segment_sql(mode, z);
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
    if use_original_shapes(z) {
        let sql = original_sql(mode);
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

pub(super) async fn build_tile(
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

#[cfg(test)]
mod tests {
    use super::*;
    // Experimental SQL is confined to this ignored benchmark. Production
    // endpoints and cache keys remain untouched.
    fn experiment_sql(z: u8, variant: &str) -> String {
        let mut sql = native_overview_sql_for(Mode::Rail, z, false);
        if matches!(variant, "baseline" | "candidate") {
            return sql;
        }
        // Keep exact route IDs in C and D; omit only redundant JSON objects.
        sql = sql.replace("'segment'::text AS geometry_type, route_members,",
            "'segment'::text AS geometry_type, NULL::text AS route_members,");
        if matches!(variant, "lod" | "separated") && z < 9 {
            let tolerance = if z <= 6 { 300 } else { 100 };
            // Use the existing index on geom_z9 for an expanded envelope:
            // simplification can move a line by at most its tolerance.
            sql = sql.replace("s.geom_z9,",
                &format!("ST_Simplify(s.geom_z9,{tolerance},true),"));
            sql = sql.replace("s.geom_z9 && ST_TileEnvelope($1,$2,$3, margin => 64.0/4096)",
                &format!("s.geom_z9 && ST_Expand(ST_TileEnvelope($1,$2,$3, margin => 64.0/4096),{tolerance})"));
        }
        if variant == "separated" {
            // Keep raw-shape fallback and any non-SNCB segments in the
            // identical aggregate. Only replace SNCB operator-map rows.
            sql = sql.replace("s.allowed_spatial_query AND s.use_for_map AND (",
                "s.allowed_spatial_query AND s.use_for_map AND NOT (s.onestop_feed_id='f-sncb' AND s.scope='operator_map' AND s.route_type=2) AND (");
            let lod = if z <= 9 { "geom_z9" } else { "geom_z11" };
            let tolerance = if z <= 6 { 300 } else if z <= 8 { 100 } else { 0 };
            let geom = if tolerance > 0 {
                format!("ST_Simplify(d.{lod},{tolerance},true)")
            } else {
                format!("d.{lod}")
            };
            let display = format!(r#"
    UNION ALL
    SELECT d.onestop_feed_id,d.chateau,d.corridor_id,d.color,d.text_color,d.route_label,
           NULL::text,d.route_type::bigint,d.stop_to_stop_generated,
           'display'::text,NULL::text,d.corridor_id,NULL::text,d.agency_id,
           'operator_map'::text,d.group_id,NULL::text,NULL::text,NULL::text,NULL::text,
           NULL::text,NULL::float8,
           ST_CollectionExtract(ST_AsMVTGeom({geom},ST_TileEnvelope($1,$2,$3),4096,64,true),2)
    FROM sncb_ab.display_corridors d
    WHERE d.{lod} && ST_Expand(ST_TileEnvelope($1,$2,$3,margin => 64.0/4096),{tolerance})
"#);
            sql = sql.replace("    FROM originals\n", &format!("    FROM originals\n{display}"));
        }
        sql
    }

    // Attribute value dictionaries are shared across keys. Classify values
    // referenced by multiple property keys separately rather than double count.
    fn tile_byte_breakdown(tile: &Tile) -> serde_json::Value {
        let mut geometry = 0usize;
        let mut tags = 0usize;
        let mut route_members = 0usize;
        let mut routes = 0usize;
        let mut shared = 0usize;
        let mut other = 0usize;
        for layer in &tile.layers {
            let mut usage = vec![0u8; layer.values.len()];
            for f in &layer.features {
                let mut stripped = f.clone();
                stripped.geometry.clear();
                geometry += f.encoded_len() - stripped.encoded_len();
                let before = stripped.encoded_len();
                stripped.tags.clear();
                tags += before - stripped.encoded_len();
                for pair in f.tags.chunks_exact(2) {
                    let kind = match layer.keys[pair[0] as usize].as_str() {
                        "route_members" => 1, "routes" => 2, _ => 4,
                    };
                    usage[pair[1] as usize] |= kind;
                }
            }
            for (v, kind) in layer.values.iter().zip(usage) {
                // Layer.values is repeated embedded messages, field 4.
                let n = v.encoded_len();
                let mut x = n;
                let mut prefix = 1;
                while x >= 128 { x >>= 7; prefix += 1; }
                let bytes = n + prefix + 1;
                match kind {
                    1 => route_members += bytes,
                    2 => routes += bytes,
                    0 | 4 => other += bytes,
                    _ => shared += bytes,
                }
            }
        }
        serde_json::json!({"geometry_bytes":geometry,"tag_bytes":tags,
            "route_members_bytes":route_members,"routes_bytes":routes,
            "shared_dictionary_bytes":shared,"other_dictionary_bytes":other})
    }

    #[test]
    fn experiment_sql_keeps_baseline_and_isolates_display() {
        assert_eq!(experiment_sql(5,"baseline"),native_overview_sql_for(Mode::Rail,5,false));
        let c = experiment_sql(5,"slim");
        assert!(c.contains("NULL::text AS route_members"));
        assert!(!c.contains("sncb_ab."));
        let d = experiment_sql(5,"lod");
        assert!(d.contains("ST_Simplify(s.geom_z9,300,true)"));
        let e = experiment_sql(5,"separated");
        assert!(e.contains("sncb_ab.display_corridors"));
        assert!(e.contains("NOT (s.onestop_feed_id='f-sncb'"));
        assert!(e.contains("FROM originals"));
    }

    // Benchmark the real native encoder and experimental SQL, bypassing tile cache.
    #[tokio::test]
    #[ignore = "requires imported SNCB PostGIS fixture"]
    async fn sncb_overview_ab() {
        let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap()).await.unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let coords = std::env::var("SNCB_TILE_COORDS").unwrap();
        let tiles: Vec<(u8,u32,u32)> = coords.lines().map(|line| {
            let v: Vec<u32> = line.split(',').map(|s| s.parse().unwrap()).collect();
            (v[0] as u8, v[1], v[2])
        }).collect();
        assert!(!tiles.is_empty());
        let mut rows = Vec::new();
        let variant = std::env::var("SNCB_TILE_VARIANT").unwrap_or_else(|_| "baseline".into());
        assert!(matches!(variant.as_str(), "baseline" | "candidate" | "slim" | "lod" | "separated"));
        for round in 0..4 {
            for &(z,x,y) in &tiles {
                let simplification = 360.0 / 2_f64.powi(i32::from(z) + 1) * 0.001;
                let sql = experiment_sql(z, &variant);
                let start = std::time::Instant::now();
                let bytes: Vec<u8> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
                    .bind(i32::from(z)).bind(x as i32).bind(y as i32)
                    .bind(simplification).fetch_one(&mut *conn).await.unwrap();
                let bytes = if bytes.is_empty() { Encoder::default().finish() } else { bytes };
                let nanos = start.elapsed().as_nanos() as u64;
                let tile = Tile::decode(bytes.as_slice()).unwrap();
                let features: usize = tile.layers.iter().map(|l| l.features.len()).sum();
                if round != 0 {
                    use std::io::Write;
                    let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                    gzip.write_all(&bytes).unwrap();
                    let gzip_bytes = gzip.finish().unwrap().len();
                    let mut row = serde_json::json!({"z":z,"x":x,"y":y,"round":round,"ns":nanos,"bytes":bytes.len(),"gzip_bytes":gzip_bytes,"features":features});
                    row.as_object_mut().unwrap().extend(tile_byte_breakdown(&tile).as_object().unwrap().clone());
                    rows.push(row);
                }
            }
        }
        assert!(rows.iter().any(|r| r["features"].as_u64().unwrap() > 0));
        std::fs::write(std::env::var("SNCB_TILE_RESULTS").unwrap(), serde_json::to_vec_pretty(&rows).unwrap()).unwrap();
    }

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
                let sql = segment_sql(mode, z);
                assert!(sql.contains("gtfs.rail_display_corridors"));
                assert!(sql.contains("s.geom, ST_TileEnvelope"));
                assert!(sql.contains("s.geom && ST_TileEnvelope"));
                assert!(!sql.contains("f-networkrail"));
                assert!(!sql.contains("geom_z11"));
            }
            assert!(segment_sql(mode, 9).contains("s.geom_z9"));
            assert!(segment_sql(mode, 11).contains("s.geom_z11"));
        }
        assert!(!intersects_great_britain(255, 0, 0));
    }

    #[test]
    fn native_overview_uses_one_aggregate_and_preserves_fallback() {
        assert_eq!(NATIVE_MVT_MAX_ZOOM, 11);
        for mode in [Mode::Rail, Mode::Local] {
            for z in [0, 3, 6, 9, 10, 11] {
                let sql = native_overview_sql(mode, z);
                assert_eq!(sql.matches("ST_AsMVT(q,").count(), 1);
                assert!(sql.contains("UNION ALL"));
                assert!(sql.contains("gtfs.rail_display_corridors"));
                assert!(sql.contains("gtfs.shapes"));
                assert!(sql.contains("NOT s.rail_segmented"));
                assert!(sql.contains("s.allowed_spatial_query AND"));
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
        assert!(segment_sql(Mode::Local, 9).contains("IN (0,1,5,7,12)"));
        assert!(segment_sql(Mode::Rail, 13).contains("s.route_type = 2"));
    }
}
