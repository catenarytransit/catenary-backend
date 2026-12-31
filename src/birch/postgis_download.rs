use actix_web::middleware::DefaultHeaders;
use actix_web::{App, HttpRequest, HttpResponse, HttpServer, Responder, middleware, web};
use catenary::EtcdConnectionIps;
use catenary::map_layer_category::MapLayerCategory;
use catenary::maple_store::native_tiles::{self, TileKind};
use catenary::models::IpToGeoAddr;
use catenary::postgis_to_diesel::diesel_multi_polygon_to_geo;
use catenary::postgres_tools::{CatenaryPostgresPool, make_async_pool};
use catenary::rail_mvt::rail_segments_query;
use geojson::{Feature, GeoJson, JsonValue};
use ordered_float::Pow;
use serde::Deserialize;
use sqlx::Row;
use sqlx::postgres::PgPoolOptions;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::SystemTime;
use tilejson::TileJSON;

const RAIL_STOPS_MIN_ZOOM: u8 = 7;
const OTHER_STOPS_MIN_ZOOM: u8 = 9;

fn empty_stop_tile() -> HttpResponse {
    HttpResponse::Ok()
        .insert_header(("Content-Type", "application/x-protobuf"))
        .insert_header(("Cache-Control", "max-age=1000, public"))
        .body(Vec::<u8>::new())
}

#[actix_web::get("/busstops")]
pub async fn bus_stops_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_stops_fields(),
        String::from("busstops"),
        vec![String::from(
            "https://birch_stops_tiles.catenarymaps.org/busstops/{z}/{x}/{y}",
        )],
        None,
        Some(15),
        1000,
    )
}

#[actix_web::get("/busstops/{z}/{x}/{y}")]
pub async fn bus_stops(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }
    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_stops_query(z, x, y, &stops_where(&[MapLayerCategory::Bus]));
    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::Stops(MapLayerCategory::Bus), z,x,y).await
}

#[actix_web::get("/station_features")]
pub async fn station_features_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_stops_fields(),
        String::from("station_features"),
        vec![String::from(
            "https://birch_stops_tiles.catenarymaps.org/station_features/{z}/{x}/{y}",
        )],
        Some(7),
        Some(19),
        1000,
    )
}

#[actix_web::get("/station_features/{z}/{x}/{y}")]
pub async fn station_features(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }
    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_stops_query(
        z,
        x,
        y,
        "location_type=2 OR location_type=3 OR location_type=4",
    );
    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::StationFeatures, z,x,y).await
}

#[actix_web::get("/railstops/{z}/{x}/{y}")]
pub async fn rail_stops(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    path: web::Path<(u8, u32, u32)>,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }

    if z < RAIL_STOPS_MIN_ZOOM {
        return empty_stop_tile();
    }

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_stops_query(
        z,
        x,
        y,
        &stops_where(&[MapLayerCategory::Rail, MapLayerCategory::Metro]),
    );
    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::RailStops, z,x,y).await
}

#[actix_web::get("/railstops")]
pub async fn rail_stops_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_stops_fields(),
        String::from("railstops"),
        vec![String::from(
            "https://birch_stops_tiles.catenarymaps.org/railstops/{z}/{x}/{y}",
        )],
        Some(RAIL_STOPS_MIN_ZOOM),
        Some(15),
        10000,
    )
}

#[actix_web::get("/otherstops/{z}/{x}/{y}")]
pub async fn other_stops(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    path: web::Path<(u8, u32, u32)>,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }

    if z < OTHER_STOPS_MIN_ZOOM {
        return empty_stop_tile();
    }

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_stops_query(z, x, y, &stops_where(&[MapLayerCategory::Other]));
    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::Stops(MapLayerCategory::Other), z,x,y).await
}

#[actix_web::get("/otherstops")]
pub async fn other_stops_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_stops_fields(),
        String::from("otherstops"),
        vec![String::from(
            "https://birch_stops_tiles.catenarymaps.org/otherstops/{z}/{x}/{y}",
        )],
        Some(OTHER_STOPS_MIN_ZOOM),
        Some(15),
        10000,
    )
}

#[actix_web::get("/unmatched_railstops/{z}/{x}/{y}")]
pub async fn unmatched_rail_stops(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    path: web::Path<(u8, u32, u32)>,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }

    if z < RAIL_STOPS_MIN_ZOOM {
        return empty_stop_tile();
    }

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_stops_query(
        z,
        x,
        y,
        &format!(
            "({}) AND osm_station_id IS NULL AND NOT (chateau = 'sncf' AND gtfs_id LIKE 'StopArea:%')",
            stops_where(&[MapLayerCategory::Rail, MapLayerCategory::Metro])
        ),
    );
    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::UnmatchedRailStops, z,x,y).await
}

#[actix_web::get("/unmatched_railstops")]
pub async fn unmatched_rail_stops_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_stops_fields(),
        String::from("unmatched_railstops"),
        vec![String::from(
            "https://birch_stops_tiles.catenarymaps.org/unmatched_railstops/{z}/{x}/{y}",
        )],
        Some(RAIL_STOPS_MIN_ZOOM),
        Some(15),
        10000,
    )
}

fn tile_width_degrees_from_z(z: u8) -> f32 {
    360.0 / (2.pow(z + 1) as f32)
}

#[actix_web::get("/shapes_intercity_rail/{z}/{x}/{y}")]
pub async fn shapes_intercity_rail(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();

    if z < 4 || !valid_rail_tile(z, x, y) {
        return HttpResponse::BadRequest().body("Invalid intercity rail tile");
    }

    let eligible_for_cache_hit = z <= 11;

    let category = catenary::shape_fetcher::Category::IntercityRailOriginal;

    let conn_pool = pool.as_ref();
    let conn_pre = conn_pool.get().await;
    let conn = &mut conn_pre.unwrap();

    if eligible_for_cache_hit {
        let fetch_tile = catenary::shape_fetcher::fetch_tile(conn, x, y, z, category.clone()).await;

        if let Ok(tile) = fetch_tile {
            if let Some(tile) = tile.get(0) {
                if tile.mvt_data.len() > 0 {
                    return mixed_tile_response(sqlx_pool.as_ref().as_ref(), tile.mvt_data.clone(), 600, TileKind::Shapes(MapLayerCategory::Rail),z,x,y).await;
                }
            }
        }
    }

    let tile_width_degrees = tile_width_degrees_from_z(z);

    let simplification_threshold = tile_width_degrees * 0.001;

    // let grid = tile_grid::Grid::wgs84();

    //let bbox = grid.tile_extent(x, y, z);

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();

    let query_str = build_shapes_query(z, x, y, simplification_threshold, "route_type = 2");

    // println!("Performing query \n {}", query_str);

    let max_age = match z {
        4 => 10000,
        5 => 5000,
        6 => 2000,
        _ => 1000,
    };

    // SQL is generated from numeric tile coordinates and internal, allowlisted predicates.
    match sqlx::query(sqlx::AssertSqlSafe(query_str))
        .fetch_one(sqlx_pool_ref)
        .await
    {
        Ok(mvt_result) => {
            let mvt_bytes: Vec<u8> = mvt_result.get(0);

            if eligible_for_cache_hit {
                let mvt_bytes_clone = mvt_bytes.clone();
                let category_clone = category.clone();
                let pool_clone = pool.clone();
                actix_web::rt::spawn(async move {
                    let conn_pool = pool_clone.as_ref();
                    let conn_pre = conn_pool.get().await;
                    let mut conn = conn_pre.unwrap();
                    let insert_tile = catenary::shape_fetcher::insert_tile(
                        &mut conn,
                        x,
                        y,
                        z,
                        category_clone,
                        mvt_bytes_clone,
                        jiff::Timestamp::now(),
                    )
                    .await;
                    if let Err(err) = insert_tile {
                        eprintln!("{:?}", err);
                    }
                });
            }

            mixed_tile_response(sqlx_pool_ref,mvt_bytes,max_age,TileKind::Shapes(MapLayerCategory::Rail),z,x,y).await
        }
        Err(err) => HttpResponse::InternalServerError().body("Failed to fetch from postgres!"),
    }
}

#[actix_web::get("/shapes_ferry/{z}/{x}/{y}")]
pub async fn shapes_ferry(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }

    if z < 4 {
        return HttpResponse::BadRequest().body("Zoom level too low");
    }

    let tile_width_degrees = tile_width_degrees_from_z(z);

    let simplification_threshold = tile_width_degrees * 0.004;

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();

    let query_str = build_shapes_query(
        z,
        x,
        y,
        simplification_threshold,
        &MapLayerCategory::Other.sql_predicate("route_type"),
    );

    let max_age = match z {
        4 => 36000,
        5 => 10000,
        6 => 2000,
        _ => 1000,
    };

    fetch_mixed_mvt(sqlx_pool_ref, query_str, max_age, TileKind::Shapes(MapLayerCategory::Other), z,x,y).await
}

#[actix_web::get("/shapes_local_rail/{z}/{x}/{y}")]
pub async fn shapes_local_rail(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }

    if z < 4 {
        return HttpResponse::BadRequest().body("Zoom level too low");
    }

    let tile_width_degrees = tile_width_degrees_from_z(z);

    let simplification_threshold = tile_width_degrees * 0.001;

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();

    let query_str = build_shapes_query(
        z,
        x,
        y,
        simplification_threshold,
        &MapLayerCategory::Metro.sql_predicate("route_type"),
    );

    let max_age = match z {
        4 => 1000,
        5 => 1000,
        6 => 1000,
        _ => 500,
    };

    fetch_mixed_mvt(sqlx_pool_ref, query_str, max_age, TileKind::Shapes(MapLayerCategory::Metro), z,x,y).await
}

const BUS_SHAPES_MIN_ZOOM: u8 = 8;

#[actix_web::get("/shapes_bus/{z}/{x}/{y}")]
pub async fn shapes_bus(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    path: web::Path<(u8, u32, u32)>,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }

    // Older clients may still request tiles below the advertised minimum.
    // Return an empty MVT without acquiring a database connection.
    if z < BUS_SHAPES_MIN_ZOOM {
        return HttpResponse::Ok()
            .insert_header(("Content-Type", "application/x-protobuf"))
            .insert_header(("Cache-Control", "max-age=1000, public"))
            .body(Vec::<u8>::new());
    }

    let tile_width_degrees = tile_width_degrees_from_z(z);

    let simp_amount: f32 = match z {
        8 => 0.004,
        _ => 0.003,
    };

    //lower means better detail
    let simplification_threshold = tile_width_degrees * simp_amount;

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();

    let query_str = build_shapes_query(
        z,
        x,
        y,
        simplification_threshold,
        &format!(
            "{} AND routes != '{{}}'",
            MapLayerCategory::Bus.sql_predicate("route_type")
        ),
    );

    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::Shapes(MapLayerCategory::Bus), z,x,y).await
}

#[actix_web::get("/shapes_coach/{z}/{x}/{y}")]
pub async fn shapes_coach(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }

    if z < 4 {
        return HttpResponse::BadRequest().body("Zoom level too low");
    }

    let tile_width_degrees = tile_width_degrees_from_z(z);

    let simp_amount: f32 = match z {
        6 => 0.005,
        7 => 0.004,
        8 => 0.004,
        _ => 0.003,
    };

    let simplification_threshold = tile_width_degrees * simp_amount;

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();

    let query_str = build_shapes_query(
        z,
        x,
        y,
        simplification_threshold,
        &format!(
            "{} AND routes != '{{}}'",
            MapLayerCategory::Coach.sql_predicate("route_type")
        ),
    );

    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::Shapes(MapLayerCategory::Coach), z,x,y).await
}

#[actix_web::get("/shapes_coach")]
pub async fn shapes_coach_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_shapes_fields(),
        String::from("shapes_coach"),
        vec![String::from(
            "https://birchcoachtiles.catenarymaps.org/shapes_coach/{z}/{x}/{y}",
        )],
        None,
        Some(15),
        1000,
    )
}

#[actix_web::get("/coachstops/{z}/{x}/{y}")]
pub async fn coach_stops(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();
    if !native_tiles::valid_xyz(z,x,y) { return HttpResponse::BadRequest().body("Invalid tile coordinates"); }
    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_stops_query(z, x, y, &stops_where(&[MapLayerCategory::Coach]));
    fetch_mixed_mvt(sqlx_pool_ref, query_str, 1000, TileKind::Stops(MapLayerCategory::Coach), z,x,y).await
}

#[actix_web::get("/coachstops")]
pub async fn coach_stops_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_stops_fields(),
        String::from("coachstops"),
        vec![String::from(
            "https://birchcoachtiles.catenarymaps.org/coachstops/{z}/{x}/{y}",
        )],
        None,
        Some(15),
        1000,
    )
}

#[actix_web::get("/shapes_ferry")]
pub async fn shapes_ferry_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_shapes_fields(),
        String::from("shapes_not_bus"),
        vec![String::from(
            "https://birch.catenarymaps.org/shapes_ferry/{z}/{x}/{y}",
        )],
        None,
        Some(15),
        1000,
    )
}

#[actix_web::get("/shapes_not_bus")]
pub async fn shapes_not_bus_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_shapes_fields(),
        String::from("shapes_not_bus"),
        vec![String::from(
            "https://birch.catenarymaps.org/shapes_not_bus/{z}/{x}/{y}",
        )],
        None,
        Some(15),
        1000,
    )
}

#[actix_web::get("/shapes_intercity_rail")]
pub async fn shapes_intercity_rail_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_shapes_fields(),
        String::from("shapes_local_rail"),
        vec![
            String::from(
                "https://birch_intercity_rail_shape_1.catenarymaps.org/shapes_intercity_rail/{z}/{x}/{y}",
            ),
            String::from(
                "https://birch_intercity_rail_shape_2.catenarymaps.org/shapes_intercity_rail/{z}/{x}/{y}",
            ),
            String::from(
                "https://birch_intercity_rail_shape_3.catenarymaps.org/shapes_intercity_rail/{z}/{x}/{y}",
            ),
        ],
        None,
        Some(15),
        1000,
    )
}

#[actix_web::get("/shapes_local_rail")]
pub async fn shapes_local_rail_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_shapes_fields(),
        String::from("shapes_local_rail"),
        vec![
            String::from(
                "https://birch_local_rail_shape_1.catenarymaps.org/shapes_local_rail/{z}/{x}/{y}",
            ),
            String::from(
                "https://birch_local_rail_shape_2.catenarymaps.org/shapes_local_rail/{z}/{x}/{y}",
            ),
        ],
        None,
        Some(15),
        1000,
    )
}

#[actix_web::get("/shapes_bus")]
pub async fn shapes_bus_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_shapes_fields(),
        String::from("shapes_bus"),
        vec![String::from(
            "https://birch_shapes_bus.catenarymaps.org/shapes_bus/{z}/{x}/{y}",
        )],
        Some(BUS_SHAPES_MIN_ZOOM),
        Some(15),
        1000,
    )
}

fn get_stops_fields() -> std::collections::BTreeMap<String, String> {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(String::from("onestop_feed_id"), String::from("text"));
    fields.insert(String::from("chateau"), String::from("text"));
    fields.insert(String::from("attempt_id"), String::from("text"));
    fields.insert(String::from("gtfs_id"), String::from("text"));
    fields.insert(String::from("name"), String::from("text"));
    fields.insert(String::from("displayname"), String::from("text"));
    fields.insert(String::from("code"), String::from("text"));
    fields.insert(String::from("gtfs_desc"), String::from("text"));
    fields.insert(String::from("location_type"), String::from("smallint"));
    fields.insert(String::from("parent_station"), String::from("text"));
    fields.insert(String::from("zone_id"), String::from("text"));
    fields.insert(String::from("url"), String::from("text"));
    fields.insert(String::from("timezone"), String::from("text"));
    fields.insert(
        String::from("wheelchair_boarding"),
        String::from("smallint"),
    );
    fields.insert(String::from("level_id"), String::from("text"));
    fields.insert(String::from("platform_code"), String::from("text"));
    fields.insert(String::from("routes"), String::from("text[]"));
    fields.insert(String::from("route_types"), String::from("smallint[]"));
    fields.insert(String::from("children_ids"), String::from("text[]"));
    fields.insert(
        String::from("children_route_types"),
        String::from("smallint[]"),
    );
    fields.insert(String::from("osm_station_id"), String::from("bigint"));
    fields.insert(String::from("osm_platform_id"), String::from("bigint"));
    fields
}

fn get_shapes_fields() -> std::collections::BTreeMap<String, String> {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(String::from("color"), String::from("text"));
    fields.insert(String::from("text_color"), String::from("text"));
    fields.insert(String::from("shape_id"), String::from("text"));
    fields.insert(String::from("onestop_feed_id"), String::from("text"));
    fields.insert(String::from("routes"), String::from("text[]"));
    fields.insert(String::from("route_type"), String::from("smallint"));
    fields.insert(String::from("route_label"), String::from("text"));
    fields.insert(String::from("chateau"), String::from("text"));
    fields.insert(
        String::from("stop_to_stop_generated"),
        String::from("boolean"),
    );
    fields
}

fn serve_tilejson(
    fields: std::collections::BTreeMap<String, String>,
    name: String,
    tiles_url: Vec<String>,
    minzoom: Option<u8>,
    maxzoom: Option<u8>,
    max_age: u32,
) -> HttpResponse {
    let fields = tilejson::VectorLayer::new(String::from("data"), fields);

    let tile_json = TileJSON {
        vector_layers: Some(vec![fields]),
        tilejson: String::from("3.0.0"),
        bounds: None,
        center: None,
        data: None,
        description: None,
        fillzoom: None,
        grids: None,
        legend: None,
        maxzoom,
        minzoom,
        name: Some(name),
        scheme: None,
        template: None,
        version: None,
        other: std::collections::BTreeMap::new(),
        tiles: tiles_url,
        attribution: None,
    };

    HttpResponse::Ok()
        .insert_header(("Content-Type", "application/json"))
        .insert_header(("Cache-Control", format!("max-age={}, public", max_age)))
        .body(serde_json::to_string(&tile_json).unwrap())
}

async fn fetch_mvt(
    sqlx_pool: &sqlx::Pool<sqlx::Postgres>,
    query_str: String,
    max_age: u32,
) -> HttpResponse {
    // Tile SQL is generated from numeric coordinates and allowlisted predicates.
    match sqlx::query(sqlx::AssertSqlSafe(query_str))
        .fetch_one(sqlx_pool)
        .await
    {
        Ok(mvt_result) => {
            let mvt_bytes: Vec<u8> = mvt_result.get(0);

            HttpResponse::Ok()
                .insert_header(("Content-Type", "application/x-protobuf"))
                .insert_header(("Cache-Control", format!("max-age={}, public", max_age)))
                .body(mvt_bytes)
        }
        Err(err) => {
            eprintln!("{:?}", err);
            HttpResponse::InternalServerError().body("Failed to fetch from postgres!")
        }
    }
}

async fn mixed_tile_response(
    pool: &sqlx::PgPool, bytes: Vec<u8>, max_age: u32,
    kind: TileKind, z: u8, x: u32, y: u32,
) -> HttpResponse {
    match native_tiles::merge_native(pool, bytes, kind, z, x, y).await {
        Ok(bytes) => HttpResponse::Ok()
            .insert_header(("Content-Type", "application/x-protobuf"))
            .insert_header(("Cache-Control", format!("max-age={}, public",
                if catenary::maple_store::configured_native_feeds().is_empty() { max_age } else { max_age.min(300) })))
            .body(bytes),
        Err(e) => {
            log::warn!("native tile {z}/{x}/{y} failed: {e}");
            HttpResponse::ServiceUnavailable().body("Native tile temporarily unavailable")
        }
    }
}

async fn fetch_mixed_mvt(
    pool: &sqlx::PgPool, query: String, max_age: u32,
    kind: TileKind, z: u8, x: u32, y: u32,
) -> HttpResponse {
    if !native_tiles::valid_xyz(z,x,y) {
        return HttpResponse::BadRequest().body("Invalid tile coordinates");
    }
    match sqlx::query(sqlx::AssertSqlSafe(query)).fetch_one(pool).await {
        Ok(row) => match row.try_get::<Option<Vec<u8>>,_>(0) {
            Ok(bytes) => mixed_tile_response(pool, bytes.unwrap_or_default(), max_age, kind,z,x,y).await,
            Err(e) => { log::warn!("SQL tile decoding {z}/{x}/{y}: {e}"); HttpResponse::ServiceUnavailable().body("Tile temporarily unavailable") }
        },
        Err(e) => { log::warn!("SQL tile {z}/{x}/{y}: {e}"); HttpResponse::ServiceUnavailable().body("Tile temporarily unavailable") }
    }
}

/// WHERE clause matching stops that serve any of the given map layers, via either
/// the stop's own route types or its children's.
fn stops_where(categories: &[MapLayerCategory]) -> String {
    let mut clauses = Vec::new();
    for column in ["route_types", "children_route_types"] {
        for category in categories {
            clauses.push(category.sql_array_predicate(column));
        }
    }
    clauses.join(" OR ")
}

fn build_stops_query(z: u8, x: u32, y: u32, where_clause: &str) -> String {
    format!("
    SELECT
    ST_AsMVT(q, 'data', 4096, 'geom')
FROM (
    SELECT
        onestop_feed_id,
        chateau,
        attempt_id,
        gtfs_id,
        name,
        displayname,
        code,
        gtfs_desc,
        location_type,
        parent_station,
        zone_id,
        url,
        timezone,
        wheelchair_boarding,
        level_id,
        platform_code,
        routes,
        route_types,
        children_ids,
        children_route_types,
        osm_station_id,
        osm_platform_id,
        ST_AsMVTGeom(ST_Transform(point, 3857),
        ST_TileEnvelope({z}, {x}, {y}), 4096, 64, true) AS geom
    FROM
        gtfs.stops
    WHERE
        (point && ST_Transform(ST_TileEnvelope({z}, {x}, {y}), 4326)) AND allowed_spatial_query = true
        AND ({where_clause})
) q", z = z, x = x, y= y, where_clause = where_clause)
}

fn build_shapes_query(
    z: u8,
    x: u32,
    y: u32,
    simplification_threshold: f32,
    where_clause: &str,
) -> String {
    // Preserve the legacy rail tile contract for corridor-only National Rail.
    // Other feeds keep their original shapes at every zoom.
    let national_rail = if matches!(
        where_clause,
        "route_type = 2" | "route_type IN (0,1,5,7,12)"
    ) && super::rail_mvt::intersects_great_britain(z, x, y)
    {
        let (geom, filter) = if z <= 11 {
            let lod = if z <= 9 { "geom_z9" } else { "geom_z11" };
            (
                super::rail_mvt::corridor_overview_geometry(z, lod),
                format!("{lod} && ST_TileEnvelope({z},{x},{y}, margin => 64.0/4096)"),
            )
        } else {
            (
                "ST_Transform(linestring,3857)".to_owned(),
                format!(
                    "linestring && ST_Transform(ST_TileEnvelope({z},{x},{y}, margin => 64.0/4096),4326)"
                ),
            )
        };
        format!(
            "UNION ALL
             SELECT onestop_feed_id, segment_id AS shape_id, color, routes,
                    route_type, route_label, text_color, chateau, stop_to_stop_generated,
                    ST_AsMVTGeom({geom}, ST_TileEnvelope({z},{x},{y}),4096,64,true) AS geom
             FROM gtfs.rail_map_corridors
             WHERE allowed_spatial_query AND use_for_map AND ({where_clause})
               AND onestop_feed_id = 'f-networkrail' AND {filter}"
        )
    } else {
        String::new()
    };
    format!("
    SELECT
    ST_AsMVT(q, 'data', 4096, 'geom')
FROM (
    SELECT
        onestop_feed_id,
        shape_id,
        color,
        routes,
        route_type,
        route_label,
        text_color,
        chateau,
        stop_to_stop_generated,
        ST_AsMVTGeom(ST_Transform(ST_Simplify(linestring, {simplification_threshold}), 3857),
        ST_TileEnvelope({z}, {x}, {y}), 4096, 64, true) AS geom
    FROM
        gtfs.shapes
    WHERE
        (linestring && ST_Transform(ST_TileEnvelope({z}, {x}, {y}), 4326)) AND allowed_spatial_query = true AND ({where_clause})
    {national_rail}
) q", z = z, x = x, y= y, simplification_threshold = simplification_threshold, where_clause = where_clause)
}

fn get_osm_stations_fields() -> std::collections::BTreeMap<String, String> {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(String::from("osm_id"), String::from("bigint"));
    fields.insert(String::from("osm_type"), String::from("text"));
    fields.insert(String::from("name"), String::from("text"));
    fields.insert(String::from("station_type"), String::from("text"));
    fields.insert(String::from("railway_tag"), String::from("text"));
    fields.insert(String::from("mode_type"), String::from("text"));
    fields.insert(String::from("uic_ref"), String::from("text"));
    fields.insert(String::from("ref"), String::from("text"));
    fields.insert(String::from("wikidata"), String::from("text"));
    fields.insert(String::from("operator"), String::from("text"));
    fields.insert(String::from("network"), String::from("text"));
    fields.insert(String::from("level"), String::from("text"));
    fields.insert(String::from("local_ref"), String::from("text"));
    fields.insert(String::from("parent_osm_id"), String::from("bigint"));
    fields.insert(String::from("is_derivative"), String::from("boolean"));
    fields
}

#[actix_web::get("/osm_stations")]
pub async fn osm_stations_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_osm_stations_fields(),
        String::from("osm_stations"),
        vec![String::from(
            "https://birch.catenarymaps.org/osm_stations/{z}/{x}/{y}",
        )],
        Some(4),
        Some(19),
        10000,
    )
}

#[actix_web::get("/osm_stations/{z}/{x}/{y}")]
pub async fn osm_stations(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();

    if z < 4 {
        return HttpResponse::BadRequest().body("Zoom level too low");
    }

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_osm_stations_query(z, x, y);
    fetch_mvt(sqlx_pool_ref, query_str, 10000).await
}

fn build_osm_stations_query(z: u8, x: u32, y: u32) -> String {
    format!(
        "
    SELECT
    ST_AsMVT(q, 'data', 4096, 'geom')
FROM (
    SELECT
        osm_id,
        osm_type,
        name,
        station_type,
        railway_tag,
        mode_type,
        uic_ref,
        ref as ref,
        wikidata,
        operator,
        network,
        level,
        local_ref,
        parent_osm_id,
        is_derivative,
        ST_AsMVTGeom(ST_Transform(point, 3857),
        ST_TileEnvelope({z}, {x}, {y}), 4096, 64, true) AS geom
    FROM
        gtfs.osm_stations
    WHERE
        (point && ST_Transform(ST_TileEnvelope({z}, {x}, {y}), 4326))
) q",
        z = z,
        x = x,
        y = y
    )
}

fn get_osm_stations_ranked_fields() -> std::collections::BTreeMap<String, String> {
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(String::from("osm_id"), String::from("bigint"));
    fields.insert(String::from("osm_type"), String::from("text"));
    fields.insert(String::from("run_id"), String::from("integer"));
    fields.insert(String::from("name"), String::from("text"));
    fields.insert(String::from("station_type"), String::from("text"));
    fields.insert(String::from("railway_tag"), String::from("text"));
    fields.insert(String::from("mode_type"), String::from("text"));
    fields.insert(String::from("uic_ref"), String::from("text"));
    fields.insert(String::from("wikidata"), String::from("text"));
    fields.insert(String::from("operator"), String::from("text"));
    fields.insert(String::from("network"), String::from("text"));
    fields.insert(String::from("tram"), String::from("boolean"));
    fields.insert(String::from("subway"), String::from("boolean"));
    fields.insert(String::from("rail"), String::from("boolean"));
    fields.insert(
        String::from("number_of_associated_stops"),
        String::from("integer"),
    );
    fields.insert(String::from("platform_count"), String::from("integer"));
    fields.insert(
        String::from("terminal_route_count"),
        String::from("integer"),
    );
    fields.insert(String::from("route_span_log"), String::from("integer"));
    fields.insert(String::from("degree_centrality"), String::from("integer"));
    fields.insert(
        String::from("importance_level_station"),
        String::from("smallint"),
    );
    fields.insert(String::from("label_min_zoom"), String::from("smallint"));
    fields.insert(String::from("icon_min_zoom"), String::from("smallint"));
    fields.insert(
        String::from("overshadowed_by_osm_id"),
        String::from("bigint"),
    );
    fields.insert(
        String::from("overshadowed_by_osm_type"),
        String::from("text"),
    );
    fields.insert(
        String::from("allowed_spatial_query"),
        String::from("boolean"),
    );
    fields
}

#[actix_web::get("/osm_stations_ranked")]
pub async fn osm_stations_ranked_meta(req: HttpRequest) -> impl Responder {
    serve_tilejson(
        get_osm_stations_ranked_fields(),
        String::from("osm_stations_ranked"),
        vec![String::from(
            "https://birch.catenarymaps.org/osm_stations_ranked/{z}/{x}/{y}",
        )],
        Some(4),
        Some(19),
        10000,
    )
}

#[actix_web::get("/osm_stations_ranked/{z}/{x}/{y}")]
pub async fn osm_stations_ranked(
    sqlx_pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    path: web::Path<(u8, u32, u32)>,
    req: HttpRequest,
) -> impl Responder {
    let (z, x, y) = path.into_inner();

    if z < 4 {
        return HttpResponse::BadRequest().body("Zoom level too low");
    }

    let sqlx_pool_ref = sqlx_pool.as_ref().as_ref();
    let query_str = build_osm_stations_ranked_query(z, x, y);
    fetch_mvt(sqlx_pool_ref, query_str, 10000).await
}

fn build_osm_stations_ranked_query(z: u8, x: u32, y: u32) -> String {
    let maximum_importance_level = match z {
        0..=2 => 2,
        3..=5 => 3,
        6..=7 => 5,
        _ => 10,
    };

    format!(
        "
    SELECT
    ST_AsMVT(q, 'data', 4096, 'geom')
FROM (
    SELECT
        osm_id,
        osm_type,
        run_id,
        name,
        station_type,
        railway_tag,
        mode_type,
        uic_ref,
        wikidata,
        operator,
        network,
        tram,
        subway,
        rail,
        number_of_associated_stops,
        platform_count,
        terminal_route_count,
        route_span_log,
        degree_centrality,
        importance_level_station,
        label_min_zoom,
        icon_min_zoom,
        overshadowed_by_osm_id,
        overshadowed_by_osm_type,
        allowed_spatial_query,
        ST_AsMVTGeom(ST_Transform(point, 3857),
        ST_TileEnvelope({z}, {x}, {y}), 4096, 64, true) AS geom
    FROM
        gtfs.osm_stations_ranked
    WHERE
        (point && ST_Transform(ST_TileEnvelope({z}, {x}, {y}), 4326)) AND allowed_spatial_query = true AND
        importance_level_station <= {maximum_importance_level} AND number_of_associated_stops != 0
) q",
        z = z,
        x = x,
        y = y,
        maximum_importance_level = maximum_importance_level
    )
}

#[derive(Deserialize)]
pub struct RailSegmentOptions {
    // map = named routes plus anonymous operator groups; operator = all routes
    // grouped by agency; route = all individual route graphs.
    scope: Option<String>,
    mode: Option<String>,
}

fn rail_segment_predicate(options: &RailSegmentOptions) -> Option<(&'static str, &'static str)> {
    let scope = match options.scope.as_deref().unwrap_or("map") {
        "map" => "use_for_map",
        "route" => "scope = 'route'",
        "operator" => {
            "(scope = 'operator' OR (scope = 'operator_map' AND onestop_feed_id IN ('f-u-nl','f-sncb')))"
        }
        _ => return None,
    };
    let mode = match options.mode.as_deref().unwrap_or("all") {
        "all" => "route_type IN (0,1,2,5,7,12)",
        "rail" => "route_type = 2",
        "metro" => "route_type IN (0,1,5,7,12)",
        _ => return None,
    };
    Some((scope, mode))
}

fn valid_rail_tile(z: u8, x: u32, y: u32) -> bool {
    z <= 22 && x < (1u32 << z) && y < (1u32 << z)
}

fn unprocessed_rail_shapes_query(z: u8, x: u32, y: u32, mode: &str) -> String {
    let simplification = tile_width_degrees_from_z(z) * 0.001;
    let mode = if mode == "route_type IN (0,1,2,5,7,12)" {
        "(route_type = 2 OR route_type IN (0,1,5,7,12))"
    } else {
        mode
    };
    format!(
        r#"
SELECT COALESCE(ST_AsMVT(q, 'data', 4096, 'geom'), ''::bytea)
FROM (
    SELECT raw.onestop_feed_id, raw.chateau, raw.shape_id, raw.route_type,
           raw.color, raw.text_color, raw.route_label, raw.stop_to_stop_generated,
           array_to_json(raw.routes)::text AS routes,
           ST_AsMVTGeom(ST_Transform(ST_Simplify(raw.linestring, {simplification}), 3857),
               ST_TileEnvelope({z}, {x}, {y}), 4096, 64, true) AS geom
    FROM gtfs.shapes raw
    WHERE raw.allowed_spatial_query AND NOT raw.rail_segmented AND ({mode})
      AND raw.linestring && ST_Transform(ST_TileEnvelope({z}, {x}, {y}), 4326)
) q
"#
    )
}

#[actix_web::get("/rail_shape_segments/{z}/{x}/{y}")]
pub async fn rail_shape_segments_tile(
    pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    path: web::Path<(u8, u32, u32)>,
    options: web::Query<RailSegmentOptions>,
) -> HttpResponse {
    let (z, x, y) = path.into_inner();
    let Some((scope, mode)) = rail_segment_predicate(&options) else {
        return HttpResponse::BadRequest().body("Invalid scope or mode");
    };
    if !valid_rail_tile(z, x, y) {
        return HttpResponse::BadRequest().body("Invalid tile");
    }
    fetch_mvt(
        pool.as_ref().as_ref(),
        rail_segments_query(z, x, y, scope, mode),
        300,
    )
    .await
}

#[actix_web::get("/rail_shapes_unprocessed/{z}/{x}/{y}")]
pub async fn rail_shapes_unprocessed_tile(
    pool: web::Data<Arc<sqlx::Pool<sqlx::Postgres>>>,
    path: web::Path<(u8, u32, u32)>,
    options: web::Query<RailSegmentOptions>,
) -> HttpResponse {
    let (z, x, y) = path.into_inner();
    let Some((_, mode)) = rail_segment_predicate(&options) else {
        return HttpResponse::BadRequest().body("Invalid mode");
    };
    if options.scope.as_deref().is_some_and(|s| s != "map") || !valid_rail_tile(z, x, y) {
        return HttpResponse::BadRequest().body("Invalid tile or scope");
    }
    let native_mode = match options.mode.as_deref().unwrap_or("all") {
        "rail" => Some(MapLayerCategory::Rail),
        "metro" => Some(MapLayerCategory::Metro),
        _ => None,
    };
    fetch_mixed_mvt(pool.as_ref().as_ref(), unprocessed_rail_shapes_query(z,x,y,mode),
        300, TileKind::UnprocessedRail(native_mode),z,x,y).await
}

#[actix_web::get("/rail_shape_segments")]
pub async fn rail_shape_segments_meta() -> impl Responder {
    let mut fields = get_shapes_fields();
    for field in [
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
        fields.insert(field.to_owned(), "text".to_owned());
    }
    fields.insert("route_members".to_owned(), "text".to_owned());
    fields.insert("length_m".to_owned(), "double precision".to_owned());
    serve_tilejson(
        fields,
        "rail_shape_segments".into(),
        vec!["https://birchrailsegments.catenarymaps.org/rail_shape_segments/{z}/{x}/{y}".into()],
        Some(0),
        Some(11),
        300,
    )
}

#[actix_web::get("/rail_shapes_unprocessed")]
pub async fn rail_shapes_unprocessed_meta() -> impl Responder {
    serve_tilejson(
        get_shapes_fields(),
        "rail_shapes_unprocessed".into(),
        vec!["https://birch.catenarymaps.org/rail_shapes_unprocessed/{z}/{x}/{y}".into()],
        Some(0),
        Some(11),
        300,
    )
}

#[cfg(test)]
mod stop_tile_api_tests {
    use super::*;
    use actix_web::{http::StatusCode, test};

    #[actix_web::test]
    async fn stop_tile_zoom_floors_are_advertised_and_bypass_postgres() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/postgres")
            .unwrap();
        pool.close().await;
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(Arc::new(pool)))
                .service(rail_stops)
                .service(rail_stops_meta)
                .service(unmatched_rail_stops)
                .service(unmatched_rail_stops_meta)
                .service(other_stops)
                .service(other_stops_meta),
        )
        .await;

        for (endpoint, minimum) in [
            ("railstops", 7),
            ("unmatched_railstops", 7),
            ("otherstops", 9),
        ] {
            let response = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/{endpoint}"))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let tilejson: serde_json::Value = test::read_body_json(response).await;
            assert_eq!(tilejson["minzoom"], serde_json::json!(minimum));

            for z in [0, 4, 5, minimum - 1] {
                let response = test::call_service(
                    &app,
                    test::TestRequest::get()
                        .uri(&format!("/{endpoint}/{z}/0/0"))
                        .to_request(),
                )
                .await;
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response.headers().get("content-type").unwrap(),
                    "application/x-protobuf"
                );
                assert!(test::read_body(response).await.is_empty());
            }

            // At the minimum zoom, requests still use the ordinary database path.
            let response = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/{endpoint}/{minimum}/0/0"))
                    .to_request(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        }
    }
}

#[cfg(test)]
mod bus_shape_api_tests {
    use super::*;
    use actix_web::{http::StatusCode, test};

    #[actix_web::test]
    async fn bus_shape_min_zoom_is_advertised_and_enforced_without_postgres() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://localhost/postgres")
            .unwrap();
        pool.close().await;
        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(Arc::new(pool)))
                .service(shapes_bus)
                .service(shapes_bus_meta),
        )
        .await;

        let response = test::call_service(
            &app,
            test::TestRequest::get().uri("/shapes_bus").to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let tilejson: serde_json::Value = test::read_body_json(response).await;
        assert_eq!(tilejson["minzoom"], serde_json::json!(8));

        for path in ["/shapes_bus/0/0/0", "/shapes_bus/4/8/5", "/shapes_bus/7/64/42"] {
            let response =
                test::call_service(&app, test::TestRequest::get().uri(path).to_request()).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers().get("content-type").unwrap(),
                "application/x-protobuf"
            );
            assert!(test::read_body(response).await.is_empty());
        }

        // Zoom 8 still takes the regular database-backed path.
        let response = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/shapes_bus/8/128/85")
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}

#[cfg(test)]
mod rail_segment_api_tests {
    use super::*;

    #[actix_web::test]
    async fn unified_rail_tilejson_advertises_four_tile_hosts() {
        for name in ["shapes_intercity_rail_v2", "shapes_local_rail_v2"] {
            let response = unified_rail_meta(name);
            assert_eq!(response.status(), actix_web::http::StatusCode::OK);
            let body = actix_web::body::to_bytes(response.into_body())
                .await
                .unwrap();
            let tilejson: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let expected: Vec<String> = [
                "birchrailsegments",
                "birchrailsegments1",
                "birchrailsegments2",
                "birchrailsegments3",
            ]
            .iter()
            .map(|host| format!("https://{host}.catenarymaps.org/{name}/{{z}}/{{x}}/{{y}}"))
            .collect();
            assert_eq!(tilejson["tiles"], serde_json::json!(expected));
        }
    }

    #[test]
    fn legacy_intercity_tiles_include_national_rail_only_in_gb() {
        let gb = build_shapes_query(12, 2046, 1362, 0.00001, "route_type = 2");
        assert!(gb.contains("UNION ALL"));
        assert!(gb.contains("onestop_feed_id = 'f-networkrail'"));
        assert!(gb.contains("ST_Transform(linestring,3857)"));
        let paris = build_shapes_query(12, 2074, 1409, 0.00001, "route_type = 2");
        assert!(!paris.contains("rail_map_corridors"));
        let metro = build_shapes_query(12, 2046, 1362, 0.00001, "route_type IN (0,1,5,7,12)");
        assert!(metro.contains("rail_map_corridors"));
        assert!(metro.contains("onestop_feed_id = 'f-networkrail'"));
        let bus = build_shapes_query(12, 2046, 1362, 0.00001, "route_type IN (3,11)");
        assert!(!bus.contains("rail_map_corridors"));
    }
    #[test]
    fn legacy_gb_corridors_share_intermediate_lod_simplification() {
        for (z, x, y, lod, tolerance) in [
            (8, 127, 85, "geom_z9", 150.0),
            (10, 511, 340, "geom_z11", 37.5),
        ] {
            let sql = build_shapes_query(z, x, y, 0.00001, "route_type = 2");
            assert!(sql.contains(&format!("ST_AsMVTGeom(ST_Simplify({lod}, {tolerance}, true)")));
            assert!(sql.contains(&format!("AND {lod} && ST_TileEnvelope")));
        }
        for (z, x, y, lod) in [(9, 255, 170, "geom_z9"), (11, 1023, 681, "geom_z11")] {
            let sql = build_shapes_query(z, x, y, 0.00001, "route_type = 2");
            assert!(sql.contains(&format!("ST_AsMVTGeom({lod},")));
            assert!(!sql.contains("ST_Simplify(geom_z"));
        }
    }

    #[test]
    fn tile_bounds_and_allowlisted_filters() {
        assert!(valid_rail_tile(11, 2047, 2047));
        assert!(!valid_rail_tile(11, 2048, 0));
        assert!(!valid_rail_tile(255, 0, 0));
        assert!(
            rail_segment_predicate(&RailSegmentOptions {
                scope: Some("invalid".into()),
                mode: None
            })
            .is_none()
        );
    }
    #[test]
    fn fallback_uses_materialized_coverage_without_joins() {
        for mode in [
            "route_type = 2",
            "route_type IN (0,1,5,7,12)",
            "route_type IN (0,1,2,5,7,12)",
        ] {
            let sql = unprocessed_rail_shapes_query(11, 0, 0, mode);
            for predicate in [
                "raw.allowed_spatial_query",
                "NOT raw.rail_segmented",
                "raw.routes",
                "raw.linestring &&",
            ] {
                assert!(sql.contains(predicate));
            }
            for forbidden in [
                "JOIN",
                "NOT EXISTS",
                "unnest",
                "rail_map_corridors",
                "rail_shape_segments",
            ] {
                assert!(!sql.contains(forbidden), "{sql}");
            }
        }
    }
}

async fn unified_rail_tile(
    pool: &sqlx::PgPool,
    path: web::Path<(u8, u32, u32)>,
    mode: super::rail_mvt::Mode,
) -> HttpResponse {
    let (z, x, y) = path.into_inner();
    if !valid_rail_tile(z, x, y) {
        return HttpResponse::BadRequest().body("Invalid tile");
    }
    match super::rail_mvt::build_tile(pool, z, x, y, mode).await {
        Ok(bytes) => {
            let category = match mode { super::rail_mvt::Mode::Rail => MapLayerCategory::Rail, super::rail_mvt::Mode::Local => MapLayerCategory::Metro };
            mixed_tile_response(pool,bytes,300,TileKind::UnifiedRail(category),z,x,y).await
        },
        Err(err) => {
            log::warn!("unified rail tile {z}/{x}/{y}: {err}");
            HttpResponse::ServiceUnavailable().body("Rail tile temporarily unavailable")
        }
    }
}

fn unified_rail_meta(name: &str) -> HttpResponse {
    let mut fields = get_shapes_fields();
    fields.insert("routes".into(), "text".into());
    fields.insert("route_members".into(), "text".into());
    for field in [
        "geometry_type",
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
        fields.insert(field.into(), "text".into());
    }
    fields.insert("length_m".into(), "double precision".into());
    serve_tilejson(
        fields,
        name.into(),
        vec![
            format!("https://birchrailsegments.catenarymaps.org/{name}/{{z}}/{{x}}/{{y}}"),
            format!("https://birchrailsegments1.catenarymaps.org/{name}/{{z}}/{{x}}/{{y}}"),
            format!("https://birchrailsegments2.catenarymaps.org/{name}/{{z}}/{{x}}/{{y}}"),
            format!("https://birchrailsegments3.catenarymaps.org/{name}/{{z}}/{{x}}/{{y}}"),
        ],
        Some(0),
        Some(15),
        300,
    )
}

#[actix_web::get("/shapes_intercity_rail_v2/{z}/{x}/{y}")]
pub async fn shapes_intercity_rail_v2_tile(
    pool: web::Data<Arc<sqlx::PgPool>>,
    path: web::Path<(u8, u32, u32)>,
) -> HttpResponse {
    unified_rail_tile(pool.as_ref().as_ref(), path, super::rail_mvt::Mode::Rail).await
}
#[actix_web::get("/shapes_intercity_rail_v2")]
pub async fn shapes_intercity_rail_v2_meta() -> HttpResponse {
    unified_rail_meta("shapes_intercity_rail_v2")
}

#[actix_web::get("/shapes_local_rail_v2/{z}/{x}/{y}")]
pub async fn shapes_local_rail_v2_tile(
    pool: web::Data<Arc<sqlx::PgPool>>,
    path: web::Path<(u8, u32, u32)>,
) -> HttpResponse {
    unified_rail_tile(pool.as_ref().as_ref(), path, super::rail_mvt::Mode::Local).await
}
#[actix_web::get("/shapes_local_rail_v2")]
pub async fn shapes_local_rail_v2_meta() -> HttpResponse {
    unified_rail_meta("shapes_local_rail_v2")
}
