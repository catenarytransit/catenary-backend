// Dedicated directory API process. The reverse proxy forwards /directory/ unchanged.
mod directory;
mod route_alerts;
use actix_web::{App, HttpResponse, HttpServer, middleware, web};
use catenary::{catenaryconfig, region_names::RegionNamesStore};
use sqlx::postgres::PgPoolOptions;
use std::{io, sync::Arc};

#[actix_web::main]
async fn main() -> io::Result<()> {
    catenary::observability::init("directory");
    let config = catenaryconfig::config();
    let region_names_dir = std::env::var("REGION_NAMES_DIR")
        .unwrap_or_else(|_| "region_config".to_string());
    let region_names = Arc::new(
        RegionNamesStore::load_from_dir(&region_names_dir).map_err(|error| {
            io::Error::new(io::ErrorKind::InvalidData,
                format!("failed to load RegionNames from {region_names_dir}: {error}"))
        })?,
    );
    let database_url = std::env::var("DATABASE_URL").ok()
        .or_else(|| config.postgres.database_url.clone())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput,
            "DATABASE_URL or [postgres].database_url must be configured"))?;
    let max_connections = std::env::var("DIRECTORY_DB_MAX_CONNECTIONS")
        .ok().and_then(|v| v.parse::<u32>().ok()).unwrap_or(16);
    let pool = Arc::new(PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(&database_url).await.map_err(io::Error::other)?);
    let etcd_urls = std::env::var("ETCD_URLS").ok()
        .or_else(|| config.aspen.etcd_urls.as_ref().map(|urls| urls.join(",")))
        .unwrap_or_else(|| "localhost:2379".to_string());
    let etcd_ips = Arc::new(catenary::EtcdConnectionIps {
        ip_addresses: etcd_urls.split(',').map(str::to_string).collect(),
    });
    let etcd_username = std::env::var("ETCD_USERNAME").ok()
        .or_else(|| config.birch.etcd_username.clone())
        .or_else(|| config.aspen.etcd_username.clone());
    let etcd_password = std::env::var("ETCD_PASSWORD").ok()
        .or_else(|| config.birch.etcd_password.clone())
        .or_else(|| config.aspen.etcd_password.clone());
    let etcd_options = match (etcd_username, etcd_password) {
        (Some(user), Some(password)) => Some(etcd_client::ConnectOptions::new().with_user(user, password)),
        _ => None,
    };
    let aspen_cache = Arc::new(
        catenary::etcd_cache::EtcdCache::<catenary::aspen::lib::ChateauMetadataEtcd>::new(
            etcd_ips,
            Arc::new(etcd_options),
            "/aspen_assigned_chateaux/",
        ).await.map_err(io::Error::other)?,
    );
    let addr = std::env::var("DIRECTORY_LISTEN_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:17420".to_string());
    HttpServer::new(move || {
        App::new()
            .wrap(middleware::from_fn(catenary::observability::http_metrics))
            .wrap(middleware::Compress::default())
            .wrap(actix_cors::Cors::default()
                .allow_any_origin().allow_any_method().allow_any_header())
            .app_data(web::Data::new(Arc::clone(&pool)))
            .app_data(web::Data::new(Arc::clone(&region_names)))
            .app_data(web::Data::new(Arc::clone(&aspen_cache)))
            .route("/health", web::get().to(|| async { HttpResponse::Ok().finish() }))
            .service(directory::directory_locales)
            .service(directory::directory_regions)
            .service(directory::directory_region)
            .service(directory::directory_agency)
            .service(directory::directory_route)
            .service(route_alerts::directory_route_alerts)
    }).bind(&addr)?.run().await
}
