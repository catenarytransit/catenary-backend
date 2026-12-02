//! PostGIS encodes each rail tile; Birch merges the two MVT dictionaries.
use prost::Message;
use sqlx::PgPool;
use std::collections::HashMap;

const DETAIL_ZOOM: u8 = 12;
const EXTENT: u32 = 4096;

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
    // PostGIS emits packed uint32 commands (wire type 2). Keep that payload opaque.
    #[prost(bytes = "vec", repeated, tag = "4")]
    geometry: Vec<Vec<u8>>,
}
#[derive(Clone, PartialEq, Message)]
struct Value {
    #[prost(float, optional, tag = "2")]
    float_value: Option<f32>,
    #[prost(uint64, optional, tag = "5")]
    uint_value: Option<u64>,
    #[prost(sint64, optional, tag = "6")]
    sint_value: Option<i64>,
    #[prost(string, optional, tag = "1")]
    string_value: Option<String>,
    #[prost(int64, optional, tag = "4")]
    int_value: Option<i64>,
    #[prost(bool, optional, tag = "7")]
    bool_value: Option<bool>,
    #[prost(double, optional, tag = "3")]
    double_value: Option<f64>,
}

// A protobuf Tile can contain multiple layers, but duplicate layer names are
// not valid MVT. Merge dictionaries and remap tags, keeping geometry packed.
fn merge_tiles(first: Vec<u8>, second: Vec<u8>) -> Result<Vec<u8>, sqlx::Error> {
    if first.is_empty() { return Ok(second); }
    if second.is_empty() { return Ok(first); }
    let invalid = |message: &str| sqlx::Error::Protocol(message.into());
    let decode = |bytes: &[u8]| Tile::decode(bytes)
        .map_err(|e| sqlx::Error::Protocol(format!("invalid rail MVT: {e}")));
    let mut result = Layer {
        name: "data".into(), version: 2, extent: Some(EXTENT),
        features: Vec::new(), keys: Vec::new(), values: Vec::new(),
    };
    let mut key_ids = HashMap::new();
    // Encoded Value is a type-sensitive key, preserving every MVT scalar
    // including signed/unsigned integers and exact floating point bits.
    let mut value_ids = HashMap::new();
    for tile in [decode(&first)?, decode(&second)?] {
        for layer in tile.layers {
            if layer.name != "data" || layer.version != 2 || layer.extent.unwrap_or(4096) != EXTENT {
                return Err(invalid("incompatible rail MVT layer"));
            }
            let key_map: Vec<u32> = layer.keys.into_iter().map(|key| {
                *key_ids.entry(key.clone()).or_insert_with(|| {
                    let id = result.keys.len() as u32;
                    result.keys.push(key);
                    id
                })
            }).collect();
            let value_map: Vec<u32> = layer.values.into_iter().map(|value| {
                *value_ids.entry(value.encode_to_vec()).or_insert_with(|| {
                    let id = result.values.len() as u32;
                    result.values.push(value);
                    id
                })
            }).collect();
            for mut feature in layer.features {
                if feature.tags.len() % 2 != 0 { return Err(invalid("odd MVT tag count")); }
                for pair in feature.tags.chunks_exact_mut(2) {
                    pair[0] = *key_map.get(pair[0] as usize).ok_or_else(|| invalid("invalid MVT key index"))?;
                    pair[1] = *value_map.get(pair[1] as usize).ok_or_else(|| invalid("invalid MVT value index"))?;
                }
                result.features.push(feature);
            }
        }
    }
    Ok(Tile { layers: vec![result] }.encode_to_vec())
}

#[derive(Clone, Copy)]
pub(super) enum Mode {
    Rail,
    Local,
}
impl Mode {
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

// Each query returns one compact PostGIS MVT bytea with the same feature schema.
fn segment_sql(mode: Mode) -> String {
    let predicate = mode.predicate("s");
    format!(
        r#"
SELECT COALESCE(ST_AsMVT(q, 'data', 4096, 'geom'), ''::bytea) FROM (
SELECT s.onestop_feed_id, s.chateau, s.segment_id AS shape_id,
       s.segment_id, s.route_id, s.agency_id, s.scope, s.group_id,
       s.from_station_id, s.to_station_id, s.from_node_id, s.to_node_id,
       s.source_shape_id, s.length_m, array_to_json(array_remove(s.routes,NULL))::text AS routes, s.route_type, s.color,
       s.text_color, s.route_label, s.stop_to_stop_generated,
       'segment'::text AS geometry_type,
       ST_CollectionExtract(ST_AsMVTGeom(
           ST_Transform(ST_Simplify(s.linestring, $4), 3857),
           ST_TileEnvelope($1,$2,$3), 4096, 64, true), 2) AS geom
FROM gtfs.rail_shape_segments s
WHERE s.allowed_spatial_query AND s.use_for_map AND ({predicate})
  AND s.linestring && ST_Transform(ST_TileEnvelope($1,$2,$3, margin => 64.0/4096),4326)
) q WHERE geom IS NOT NULL AND NOT ST_IsEmpty(geom)
"#
    )
}
fn original_sql(mode: Mode, overview: bool) -> String {
    let predicate = mode.predicate("s");
    // Maple materializes full shape coverage during feed promotion.
    let coverage = if overview {
        "AND NOT s.rail_segmented"
    } else {
        ""
    };
    format!(
        r#"
SELECT COALESCE(ST_AsMVT(q, 'data', 4096, 'geom'), ''::bytea) FROM (
SELECT s.onestop_feed_id, s.chateau, s.shape_id,
       COALESCE(array_to_json(array_remove(s.routes,NULL))::text, '[]') AS routes,
       s.route_type, s.color, s.text_color, s.route_label,
       s.shape_id AS source_shape_id, 'original'::text AS scope,
       'original'::text AS geometry_type,
       CASE WHEN cardinality(array_remove(s.routes,NULL)) = 1 THEN (array_remove(s.routes,NULL))[1] END AS route_id,
       coalesce(s.stop_to_stop_generated,false) AS stop_to_stop_generated,
       ST_CollectionExtract(ST_AsMVTGeom(
           ST_Transform(ST_Simplify(s.linestring, $4),3857),
           ST_TileEnvelope($1,$2,$3),4096,64,true),2) AS geom
FROM gtfs.shapes s
WHERE s.allowed_spatial_query AND ({predicate}) {coverage}
  AND s.linestring && ST_Transform(ST_TileEnvelope($1,$2,$3, margin => 64.0/4096),4326)
) q WHERE geom IS NOT NULL AND NOT ST_IsEmpty(geom)
"#
    )
}

pub(super) async fn build_tile(
    pool: &PgPool,
    z: u8,
    x: u32,
    y: u32,
    mode: Mode,
) -> Result<Vec<u8>, sqlx::Error> {
    let overview = z < DETAIL_ZOOM;
    let category = mode.cache_category();
    // Cache overview tiles only, just like the original intercity layer.
    // A bounded lifetime also covers missed invalidations or an old snapshot
    // completing just after Maple invalidates the corresponding tile.
    if overview {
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
    // Detailed tiles already contain only original shapes. Return PostGIS bytes
    // directly, without a transaction or a protobuf decode/re-encode.
    if !overview {
        return sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(original_sql(mode, false)))
            .bind(i32::from(z)).bind(x as i32).bind(y as i32).bind(simplification)
            .fetch_one(pool).await;
    }
    // Keep both independent queries on the same snapshot during Maple promotion.
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx).await?;
    let snapshot_time = Some(sqlx::query_scalar::<_, jiff_sqlx::Timestamp>(
        "SELECT transaction_timestamp()").fetch_one(&mut *tx).await?);
    let segments = sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(segment_sql(mode)))
        .bind(i32::from(z)).bind(x as i32).bind(y as i32).bind(simplification)
        .fetch_one(&mut *tx).await?;
    let originals = sqlx::query_scalar::<_, Vec<u8>>(sqlx::AssertSqlSafe(original_sql(mode, true)))
        .bind(i32::from(z)).bind(x as i32).bind(y as i32).bind(simplification)
        .fetch_one(&mut *tx).await?;
    tx.commit().await?;
    let bytes = merge_tiles(segments, originals)?;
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
    fn sample(keys: Vec<&str>, values: Vec<Value>, tags: Vec<u32>) -> Vec<u8> {
        Tile { layers: vec![Layer {
            name: "data".into(), version: 2, extent: Some(EXTENT),
            keys: keys.into_iter().map(str::to_owned).collect(), values,
            features: vec![Feature { id: Some(42), tags, geometry_type: Some(2),
                geometry: vec![vec![9,0,0,10,2,0]] }],
        }] }.encode_to_vec()
    }
    #[test]
    fn unified_cache_keys_are_distinct() {
        assert_eq!(Mode::Rail.cache_category(), 5);
        assert_eq!(Mode::Local.cache_category(), 6);
        assert_eq!(DETAIL_ZOOM, 12);
    }
    #[test]
    fn merge_remaps_both_dictionaries_and_preserves_packed_geometry() {
        let text = Value { string_value: Some("R".into()), ..Default::default() };
        let number = Value { uint_value: Some(2), ..Default::default() };
        let first = sample(vec!["routes","route_type"], vec![text.clone(),number.clone()], vec![0,0,1,1]);
        let second = sample(vec!["route_type","routes","scope"], vec![number,text,Value {
            string_value: Some("original".into()), ..Default::default()
        }], vec![0,0,1,1,2,2]);
        let tile = Tile::decode(merge_tiles(first.clone(),second).unwrap().as_slice()).unwrap();
        assert_eq!(tile.layers.len(),1);
        let l = &tile.layers[0];
        assert_eq!(l.keys,vec!["routes","route_type","scope"]);
        assert_eq!(l.values.len(),3);
        assert_eq!(l.features[1].tags,vec![1,1,0,0,2,2]);
        assert_eq!(l.features[1].geometry,vec![vec![9,0,0,10,2,0]]);
        assert_eq!(l.features[1].id,Some(42));
        assert_eq!(merge_tiles(first.clone(),vec![]).unwrap(),first);
        assert!(merge_tiles(vec![],vec![]).unwrap().is_empty());
    }
    #[test]
    fn invalid_dictionary_index_is_rejected() {
        let valid = sample(vec![],vec![],vec![]);
        let invalid = sample(vec![],vec![],vec![0,0]);
        assert!(merge_tiles(valid,invalid).is_err());
    }
    #[test]
    fn low_zoom_excludes_covered_routes_high_zoom_does_not() {
        for mode in [Mode::Rail, Mode::Local] {
            let sql = original_sql(mode, true);
            assert!(sql.contains("AS routes"));
            assert!(sql.contains("ST_AsMVT(q"));
            assert!(!sql.contains("ST_AsBinary"));
            for forbidden in ["JOIN", "NOT EXISTS", "unnest", "rail_shape_segments"] {
                assert!(!sql.contains(forbidden), "{sql}");
            }
        }
        assert!(original_sql(Mode::Rail, true).contains("NOT s.rail_segmented"));
        assert!(original_sql(Mode::Local, true).contains("NOT s.rail_segmented"));
        assert!(!original_sql(Mode::Rail, false).contains("rail_segmented"));
        assert!(!original_sql(Mode::Local, false).contains("rail_shape_segments"));
        assert!(segment_sql(Mode::Local).contains("IN (0,1,5,7,12)"));
        assert!(segment_sql(Mode::Rail).contains("s.route_type = 2"));
        assert!(!segment_sql(Mode::Rail).contains("IN (0,1,5,7,12)"));
    }
}
