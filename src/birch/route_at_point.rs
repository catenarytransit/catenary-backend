//! Asynchronous, bounded route-shape hit testing for map taps.
//! Keep selection independent of vector-tile feature decoding on mobile.
use actix_web::{HttpResponse, web};
use catenary::map_layer_category::MapLayerCategory;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::f64::consts::PI;
use std::sync::Arc;

#[derive(Debug, Deserialize)]
pub struct RouteHitQuery {
    latitude: f64,
    longitude: f64,
    zoom: f64,
    bus: bool,
    local_rail: bool,
    intercity_rail: bool,
    other: bool,
    /// Optional so older clients that do not know about the coach layer keep working.
    #[serde(default)]
    coach: bool,
}

#[derive(Serialize)]
struct RouteHit {
    chateau: String,
    route_id: String,
    colour: String,
    name: String,
    route_type: i32,
}

fn hit_radius_m(latitude: f64, zoom: f64) -> f64 {
    // MapLibre's zoom level is based on 512 CSS pixels per world tile.
    // Match the 5dp tap target plus a small allowance for line width.
    let meters_per_px =
        (2.0 * PI * 6_378_137.0 * latitude.to_radians().cos().abs()) / (512.0 * 2.0_f64.powf(zoom));
    (meters_per_px * 10.0).clamp(4.0, 1_200.0)
}

#[actix_web::get("/routes_at_point")]
pub async fn routes_at_point(
    query: web::Query<RouteHitQuery>,
    pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    native_pool: web::Data<Arc<catenary::postgres_tools::CatenaryPostgresPool>>,
) -> HttpResponse {
    let q = query.into_inner();
    if !q.latitude.is_finite()
        || !q.longitude.is_finite()
        || !q.zoom.is_finite()
        || q.latitude.abs() > 85.051_129
        || q.longitude.abs() > 180.0
        || !(4.0..=20.0).contains(&q.zoom)
    {
        return HttpResponse::BadRequest().body("Invalid map coordinates or zoom");
    }
    if !(q.bus || q.local_rail || q.intercity_rail || q.other || q.coach) {
        return HttpResponse::Ok().json(Vec::<RouteHit>::new());
    }

    let radius_m = hit_radius_m(q.latitude, q.zoom);
    let lat_delta = radius_m / 111_320.0;
    let lon_delta = lat_delta / q.latitude.to_radians().cos().abs().max(0.01);

    // The && predicate and the separate route-type branches can use the existing
    // partial GiST indexes on gtfs.shapes. A bounded KNN candidate set prevents
    // work from growing with the number of shapes crossing a dense map tap.
    // Geography is only evaluated AFTER this cheap indexed candidate search.
    // Route types come from MapLayerCategory so taps match the layers that are drawn.
    let sql = format!(
        r#"
        WITH raw_candidates AS MATERIALIZED (
            SELECT s.chateau, s.onestop_feed_id, s.attempt_id,
                   s.routes, s.route_type, s.route_label, s.color, s.linestring
              FROM gtfs.shapes AS s
             WHERE s.allowed_spatial_query = true
               AND s.routes IS NOT NULL
               AND s.linestring && ST_MakeEnvelope($3, $4, $5, $6, 4326)
               AND (
                 ($8::boolean AND {bus})
                 OR ($9::boolean AND {metro})
                 OR ($10::boolean AND {rail})
                 OR ($11::boolean AND {other})
                 OR ($12::boolean AND {coach})
               )
             ORDER BY s.linestring <-> ST_SetSRID(ST_MakePoint($1, $2), 4326)
             LIMIT 256
        ), corridor_candidates AS MATERIALIZED (
            -- National Rail raw shapes are no longer in the spatial map
            -- indexes. Hit-test displayed corridors and their route memberships.
            SELECT s.chateau, s.onestop_feed_id, s.attempt_id,
                   s.routes, s.route_type, s.route_label, s.color, s.linestring
              FROM gtfs.rail_map_corridors AS s
             WHERE (($10::boolean AND s.route_type = 2)
                    OR ($9::boolean AND s.route_type IN (0,1,5,7,12)))
               AND s.onestop_feed_id = 'f-networkrail'
               AND s.allowed_spatial_query AND s.use_for_map
               AND s.linestring && ST_MakeEnvelope($3, $4, $5, $6, 4326)
             ORDER BY s.linestring <-> ST_SetSRID(ST_MakePoint($1, $2), 4326)
             LIMIT 256
        ), candidates AS MATERIALIZED (
            SELECT * FROM raw_candidates
            UNION ALL
            SELECT * FROM corridor_candidates
        ), hits AS MATERIALIZED (
            SELECT c.*, ST_Distance(
                c.linestring::geography,
                ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography
            ) AS distance_m
              FROM candidates AS c
             WHERE ST_DWithin(
                c.linestring::geography,
                ST_SetSRID(ST_MakePoint($1, $2), 4326)::geography,
                $7
             )
        ), unique_routes AS (
            SELECT DISTINCT ON (h.chateau, ids.route_id)
                   h.chateau, ids.route_id,
                   COALESCE(NULLIF(r.color, ''), NULLIF(h.color, ''), 'FFFFFF') AS colour,
                   COALESCE(NULLIF(r.short_name, ''), NULLIF(r.long_name, ''),
                            NULLIF(h.route_label, ''), ids.route_id) AS name,
                   h.route_type::integer AS route_type,
                   h.distance_m
              FROM hits AS h
              CROSS JOIN LATERAL unnest(h.routes) AS ids(route_id)
              LEFT JOIN gtfs.routes AS r
                ON r.onestop_feed_id = h.onestop_feed_id
               AND r.attempt_id = h.attempt_id
               AND r.route_id = ids.route_id
             WHERE ids.route_id IS NOT NULL AND ids.route_id <> ''
             ORDER BY h.chateau, ids.route_id, h.distance_m
        )
        SELECT chateau, route_id, colour, name, route_type, distance_m
          FROM unique_routes
         ORDER BY distance_m, chateau, route_id
         LIMIT 32
    "#,
        bus = MapLayerCategory::Bus.sql_predicate("s.route_type"),
        metro = MapLayerCategory::Metro.sql_predicate("s.route_type"),
        rail = MapLayerCategory::Rail.sql_predicate("s.route_type"),
        other = MapLayerCategory::Other.sql_predicate("s.route_type"),
        coach = MapLayerCategory::Coach.sql_predicate("s.route_type"),
    );

    let mut transaction = match pool.begin().await {
        Ok(tx) => tx,
        Err(err) => {
            log::error!("route hit test: database unavailable: {err}");
            return HttpResponse::ServiceUnavailable().finish();
        }
    };
    // PostgreSQL aborts the query rather than monopolizing a database connection.
    if let Err(err) = sqlx::query("SET LOCAL statement_timeout = '1500ms'")
        .execute(&mut *transaction)
        .await
    {
        log::error!("route hit test: cannot set timeout: {err}");
        return HttpResponse::ServiceUnavailable().finish();
    }

    // Only fixed MapLayerCategory predicates with a literal column name are
    // interpolated above. All request-derived values are bound parameters.
    let result = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(q.longitude)
        .bind(q.latitude)
        .bind(q.longitude - lon_delta)
        .bind(q.latitude - lat_delta)
        .bind(q.longitude + lon_delta)
        .bind(q.latitude + lat_delta)
        .bind(radius_m)
        .bind(q.bus)
        .bind(q.local_rail)
        .bind(q.intercity_rail)
        .bind(q.other)
        .bind(q.coach)
        .fetch_all(&mut *transaction)
        .await;

    match result {
        Ok(rows) => {
            let mut routes: Vec<(RouteHit, f64)> = rows.into_iter().map(|row| (
                RouteHit { chateau: row.get("chateau"), route_id: row.get("route_id"),
                    colour: row.get("colour"), name: row.get("name"), route_type: row.get("route_type") },
                row.get("distance_m"),
            )).collect();
            drop(transaction);
            if !catenary::maple_store::configured_native_feeds().is_empty() {
                let layers: Vec<_> = [
                    (q.bus,MapLayerCategory::Bus),(q.local_rail,MapLayerCategory::Metro),
                    (q.intercity_rail,MapLayerCategory::Rail),(q.coach,MapLayerCategory::Coach),(q.other,MapLayerCategory::Other),
                ].into_iter().filter_map(|(show,layer)| show.then_some(layer)).collect();
                let bounds = catenary::maple_store::Bounds::new(q.longitude-lon_delta,q.latitude-lat_delta,
                    q.longitude+lon_delta,q.latitude+lat_delta).expect("validated map bounds");
                let mut conn = match native_pool.get().await {
                    Ok(conn) => conn,
                    Err(_) => return HttpResponse::ServiceUnavailable().finish(),
                };
                match catenary::maple_store::discovery::native_route_hits(&mut conn,q.longitude,q.latitude,radius_m,bounds,&layers).await {
                    Ok(hits) => for (r,d) in hits {
                        let name = r.short_name.filter(|s| !s.is_empty()).or(r.long_name).unwrap_or_else(|| r.route_id.clone());
                        routes.push((RouteHit { chateau:r.chateau,route_id:r.route_id, colour:r.color.unwrap_or_else(|| "FFFFFF".into()),
                            name,route_type:i32::from(r.route_type) },d));
                    },
                    Err(err) => { log::warn!("native route hit test failed: {err}"); return HttpResponse::ServiceUnavailable().finish(); }
                }
            }
            routes.sort_by(|a,b| a.1.total_cmp(&b.1).then(a.0.chateau.cmp(&b.0.chateau)).then(a.0.route_id.cmp(&b.0.route_id)));
            let mut seen = std::collections::BTreeSet::new();
            let routes: Vec<_> = routes.into_iter().map(|(r,_)|r).filter(|r| seen.insert((r.chateau.clone(),r.route_id.clone()))).take(32).collect();
            HttpResponse::Ok()
                .insert_header(("Cache-Control", "no-store"))
                .json(routes)
        }
        Err(err) => {
            log::warn!("route hit test failed: {err}");
            HttpResponse::ServiceUnavailable().body("Route lookup unavailable")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tap_radius_is_finite_and_bounded() {
        for lat in [-85.0, 0.0, 65.0, 85.0] {
            for zoom in [4.0, 10.0, 16.0, 20.0] {
                let radius = hit_radius_m(lat, zoom);
                assert!(radius.is_finite());
                assert!((4.0..=1_200.0).contains(&radius));
            }
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct SegmentKey {
    onestop_feed_id: String,
    chateau: String,
    group_id: String,
    segment_id: String,
}

// Never match an adjacent track or a different operator with identical geometry.
// The tile supplies the key. Only currently visible display rows may answer.
#[actix_web::post("/rail_segment_routes")]
pub async fn rail_segment_routes(
    keys: web::Json<Vec<SegmentKey>>,
    pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
) -> HttpResponse {
    if keys.is_empty()
        || keys.len() > 64
        || keys.iter().any(|k| {
            k.segment_id.len() != 64
                || !k.segment_id.bytes().all(|c| c.is_ascii_hexdigit())
                || k.chateau.is_empty()
                || k.onestop_feed_id.is_empty()
                || [&k.chateau, &k.group_id, &k.onestop_feed_id]
                    .iter()
                    .any(|s| s.len() > 1024)
        })
    {
        return HttpResponse::BadRequest().finish();
    }
    let mut tx = match pool.begin().await {
        Ok(tx) => tx,
        Err(_) => return HttpResponse::ServiceUnavailable().finish(),
    };
    if sqlx::query("SET LOCAL statement_timeout = '1500ms'")
        .execute(&mut *tx)
        .await
        .is_err()
    {
        return HttpResponse::ServiceUnavailable().finish();
    }
    let result = sqlx::query_scalar::<_, String>(
        r#"
        WITH requested AS (
            SELECT DISTINCT * FROM jsonb_to_recordset($1::jsonb)
                AS k(onestop_feed_id text, chateau text, group_id text, segment_id text)
        ), hits AS (
            SELECT DISTINCT ON (s.chateau, m.route_id)
                   s.chateau, m.route_id,
                   COALESCE(NULLIF(btrim(m.short_name),''), NULLIF(btrim(m.long_name),''),
                            NULLIF(NULLIF(btrim(m.route_label),''), m.route_id),
                            'Rail') AS name,
                   COALESCE(m.color, s.color) AS color,
                   COALESCE(m.text_color, s.text_color) AS text_color
            FROM requested k
            JOIN gtfs.rail_map_corridors s USING (onestop_feed_id, chateau, group_id, segment_id)
            CROSS JOIN LATERAL jsonb_to_recordset(
                CASE WHEN jsonb_typeof(s.route_members::jsonb) = 'array'
                           AND s.route_members::jsonb <> '[]'::jsonb THEN s.route_members::jsonb
                     ELSE (SELECT jsonb_agg(jsonb_build_object('route_id', id))
                           FROM unnest(s.routes) AS ids(id)) END
            ) AS m(route_id text, short_name text, long_name text, route_label text,
                   color text, text_color text)
            WHERE s.allowed_spatial_query AND s.use_for_map AND s.scope = 'operator_map'
              AND s.route_type = 2 AND m.route_id <> ''
            ORDER BY s.chateau, m.route_id, s.segment_id
        )
        SELECT COALESCE(json_agg(hits ORDER BY chateau, name, route_id), '[]'::json)::text FROM hits
    "#,
    )
    .bind(serde_json::to_string(&keys.into_inner()).expect("string keys"))
    .fetch_one(&mut *tx)
    .await;
    match result {
        Ok(json) => HttpResponse::Ok()
            .content_type("application/json")
            .body(json),
        Err(err) => {
            log::warn!("rail segment lookup failed: {err}");
            HttpResponse::ServiceUnavailable().finish()
        }
    }
}
