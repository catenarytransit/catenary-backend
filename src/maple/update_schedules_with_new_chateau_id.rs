// Written by Kyler Chin at Catenary Transit Initiatives
// Attribution cannot be removed
// https://github.com/CatenaryTransit/catenary-backend
// You are required under the APGL license to retain this annotation as is

use crate::CatenaryPostgresPool;
use std::error::Error;
use std::sync::Arc;

pub async fn update_schedules_with_new_chateau_id(
    feed_id: &str,
    new_chateau_id: &str,
    pool: Arc<CatenaryPostgresPool>,
) -> Result<(), Box<dyn Error + Sync + Send>> {
    let conn_pool = pool.as_ref();
    let conn_pre = conn_pool.get().await;
    let conn = &mut conn_pre?;

    println!("Reassigning feed {} to Château {}", feed_id, new_chateau_id);

    let sources = catenary::source_writers::sources_except(conn, feed_id, &[]).await?;
    for table in [
        "agencies",
        "routes",
        "shapes",
        "rail_map_corridors",
        "stops",
        "calendar",
        "calendar_dates",
        "feed_info",
        "trips_compressed",
        "itinerary_pattern",
        "itinerary_pattern_meta",
        "direction_pattern",
        "direction_pattern_meta",
    ] {
        catenary::source_writers::set_chateau(conn, table, &sources, new_chateau_id).await?;
    }
    // V2 chateau is still authoritative in itinerary metadata, so no payload rewrite.

    println!(
        "Finished reassignment of feed {} to Château {}",
        feed_id, new_chateau_id
    );

    Ok(())
}
