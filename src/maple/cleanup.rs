// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Attribution cannot be removed

use catenary::postgres_tools::CatenaryPostgresPool;
use diesel::ExpressionMethods;
use diesel::query_dsl::methods::FilterDsl;
use diesel_async::RunQueryDsl;
use elasticsearch::DeleteByQueryParts;
use elasticsearch::Elasticsearch;
use serde_json::json;
use std::error::Error;
use std::sync::Arc;

pub async fn delete_attempt_objects_elasticsearch(
    feed_id: &str,
    attempt_id: &str,
    elasticsearch: &Elasticsearch,
) -> Result<(), Box<dyn Error + std::marker::Send + Sync>> {
    let delete_from_stops = elasticsearch
        .delete_by_query(DeleteByQueryParts::Index(&["stops"]))
        .body(json!({
        "query": {
            "bool": {
            "filter": [
                {
                "term": {
                    "attempt_id": attempt_id,
                }
                },
                {
                "term": {
                    "onestop_feed_id": feed_id
                }
                }
            ]
            }
        }
        }))
        .send()
        .await?;

    let delete_from_agencies = elasticsearch
        .delete_by_query(DeleteByQueryParts::Index(&["agencies"]))
        .body(json!({
        "query": {
            "bool": {
            "filter": [
                {
                "term": {
                    "attempt_id": attempt_id,
                }
                },
                {
                "term": {
                    "onestop_feed_id": feed_id
                }
                }
            ]
            }
        }
        }))
        .send()
        .await?;

    let delete_from_routes = elasticsearch
        .delete_by_query(DeleteByQueryParts::Index(&["routes"]))
        .body(json!({
        "query": {
            "bool": {
            "filter": [
                {
                "term": {
                    "attempt_id": attempt_id,
                }
                },
                {
                "term": {
                    "onestop_feed_id": feed_id
                }
                }
            ]
            }
        }
        }))
        .send()
        .await?;

    Ok(())
}

pub async fn delete_feed_elasticsearch(
    feed_id: &str,
    elasticsearch: &Elasticsearch,
) -> Result<(), Box<dyn Error + std::marker::Send + Sync>> {
    let delete_from_stops = elasticsearch
        .delete_by_query(DeleteByQueryParts::Index(&["stops"]))
        .body(json!({
          "query": {
            "term": {
              "onestop_feed_id": feed_id
            }
          }
        }))
        .send()
        .await?;

    let delete_from_agencies = elasticsearch
        .delete_by_query(DeleteByQueryParts::Index(&["agencies"]))
        .body(json!({
          "query": {
            "term": {
              "onestop_feed_id": feed_id
            }
          }
        }))
        .send()
        .await?;

    let delete_from_routes = elasticsearch
        .delete_by_query(DeleteByQueryParts::Index(&["routes"]))
        .body(json!({
          "query": {
            "term": {
              "onestop_feed_id": feed_id
            }
          }
        }))
        .send()
        .await?;

    Ok(())
}

// The table list preserves the existing exact-attempt deletion order.
// Deleting itinerary metadata retains the existing v2 FK cascades.
const SOURCE_TABLES: &[&str] = &[
    "trips_compressed",
    "trip_frequencies",
    "itinerary_pattern",
    "itinerary_pattern_meta",
    "direction_pattern",
    "direction_pattern_meta",
    "calendar_dates",
    "calendar",
    "stopsforroute",
    "transfers",
    "rail_map_corridors",
    "shapes",
    "stops",
    "routes",
    "agencies",
    "feed_info",
];

async fn delete_source_tables(
    conn: &mut diesel_async::AsyncPgConnection,
    sources: &[i32],
) -> Result<(), diesel::result::Error> {
    for &table in SOURCE_TABLES {
        let count = catenary::source_writers::delete_rows(conn, table, sources).await?;
        if count != 0 {
            println!("Deleted {count} {table} rows");
        }
    }
    Ok(())
}

pub async fn delete_stale_attempts_for_feed(
    feed_id: &str,
    valid_attempt_ids: &[String],
    pool: Arc<CatenaryPostgresPool>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut conn = pool.get().await?;
    let sources =
        catenary::source_writers::sources_except(&mut conn, feed_id, valid_attempt_ids).await?;
    delete_source_tables(&mut conn, &sources).await?;
    Ok(())
}

pub async fn delete_attempt_objects(
    feed_id: &str,
    attempt_id: &str,
    pool: Arc<CatenaryPostgresPool>,
) -> Result<(), Box<dyn Error + std::marker::Send + Sync>> {
    let mut conn = pool.get().await?;
    delete_attempt_objects_on_connection(&mut conn, feed_id, attempt_id).await?;
    Ok(())
}

/// Exact-attempt deletion shared by ingestion and maintenance. Standalone
/// maintenance calls this in a transaction; the ingest path retains autocommit.
pub(crate) async fn delete_attempt_objects_on_connection(
    conn: &mut diesel_async::AsyncPgConnection,
    feed_id: &str,
    attempt_id: &str,
) -> Result<(), diesel::result::Error> {
    let source_id = catenary::source_writers::reserve(conn, feed_id, attempt_id).await?;
    delete_source_tables(conn, &[source_id]).await?;
    use catenary::schema::gtfs::ingested_static::dsl as ingest;
    diesel::update(
        ingest::ingested_static
            .filter(ingest::onestop_feed_id.eq(feed_id))
            .filter(ingest::attempt_id.eq(attempt_id)),
    )
    .set((ingest::deleted.eq(true), ingest::production.eq(false)))
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn wipe_whole_feed(
    feed_id: &str,
    pool: Arc<CatenaryPostgresPool>,
) -> Result<(), Box<dyn Error + std::marker::Send + Sync>> {
    let mut conn = pool.get().await?;
    let sources = catenary::source_writers::sources_except(&mut conn, feed_id, &[]).await?;
    delete_source_tables(&mut conn, &sources).await?;
    // Lifecycle catalog retains textual feed/attempt identities by design.
    use catenary::schema::gtfs::ingested_static::dsl as ingest;
    diesel::update(ingest::ingested_static.filter(ingest::onestop_feed_id.eq(feed_id)))
        .set(ingest::deleted.eq(true))
        .execute(&mut conn)
        .await?;
    Ok(())
}
