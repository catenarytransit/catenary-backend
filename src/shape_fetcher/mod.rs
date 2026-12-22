// Unified rail cache limits are shared by Birch and Maple invalidation.
pub const LOCAL_RAIL_V2_CACHE_MAX_ZOOM: u8 = 12;
pub const INTERCITY_RAIL_V2_CACHE_MAX_ZOOM: u8 = 13;

use crate::rail_mvt::{Mode, refresh_on_invalidation, refresh_overview_tile};
use diesel::prelude::*;
use diesel::sql_types::{Array, Bool, Integer};
use diesel_async::RunQueryDsl;
use slippy_map_tiles::BBox;

#[derive(Debug, Clone, Copy)]
pub enum Category {
    IntercityRailOriginal,
    LocalRailOriginal,
    BusOriginal,
    FerryOriginal,
    IntercityRailV2,
    LocalRailV2,
}

pub fn tile_category_to_number(category: &Category) -> i16 {
    match category {
        Category::IntercityRailOriginal => 1,
        Category::LocalRailOriginal => 2,
        Category::BusOriginal => 3,
        Category::FerryOriginal => 4,
        Category::IntercityRailV2 => 5,
        Category::LocalRailV2 => 6,
    }
}

pub async fn delete_tile_storage_for_bbox_and_category_zoom(
    conn: &mut bb8::PooledConnection<
        '_,
        diesel_async::pooled_connection::AsyncDieselConnectionManager<
            diesel_async::AsyncPgConnection,
        >,
    >,
    bbox: &BBox,
    category: &Category,
    zoom: u8,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let tile_category = tile_category_to_number(category);

    let nw_corner = bbox.nw_corner();
    let se_corner = bbox.se_corner();

    //get bounding tile coords

    let nw_corner_tile = nw_corner.tile(zoom);
    let se_corner_tile = se_corner.tile(zoom);

    // Unified rail tiles include a 64-unit geometry buffer. Invalidate
    // neighboring tiles too, including wraparound at the antimeridian.
    let buffered = matches!(
        category,
        Category::IntercityRailOriginal | Category::IntercityRailV2 | Category::LocalRailV2
    );
    let last = (1u32 << zoom) - 1;
    let pad = u32::from(buffered);
    let left_x = nw_corner_tile.x().saturating_sub(pad);
    let right_x = se_corner_tile.x().saturating_add(pad).min(last);
    let top_y = nw_corner_tile.y().saturating_sub(pad);
    let bottom_y = se_corner_tile.y().saturating_add(pad).min(last);

    // Refresh low-zoom European unified tiles before deleting the other keys.
    // Use the same buffered tile bounds (including wrapped neighbors) as deletion.
    let mode = match category {
        Category::IntercityRailV2 => Some(Mode::Rail),
        Category::LocalRailV2 => Some(Mode::Local),
        _ => None,
    };
    let mut refreshed_keys = Vec::new();
    if let Some(mode) = mode.filter(|_| {
        (crate::rail_mvt::EUROPE_REFRESH_MIN_ZOOM..=crate::rail_mvt::EUROPE_REFRESH_MAX_ZOOM)
            .contains(&zoom)
    }) {
        let mut xs: Vec<u32> = (left_x..=right_x).collect();
        if buffered && nw_corner_tile.x() == 0 {
            xs.push(last);
        }
        if buffered && se_corner_tile.x() == last {
            xs.push(0);
        }
        xs.sort_unstable();
        xs.dedup();
        for x in xs {
            for y in top_y..=bottom_y {
                if refresh_on_invalidation(zoom, x, y) {
                    refresh_overview_tile(conn, mode, zoom, x, y).await?;
                    // At z <= 9 each coordinate fits in nine bits.
                    refreshed_keys.push((x * 512 + y) as i32);
                }
            }
        }
    }

    diesel::delete(
        crate::schema::gtfs::tile_storage::dsl::tile_storage.filter(
            crate::schema::gtfs::tile_storage::dsl::x
                .ge(left_x as i32)
                .and(crate::schema::gtfs::tile_storage::dsl::x.le(right_x as i32))
                .or(crate::schema::gtfs::tile_storage::dsl::x.eq(
                    if buffered && nw_corner_tile.x() == 0 {
                        last as i32
                    } else {
                        -1
                    },
                ))
                .or(crate::schema::gtfs::tile_storage::dsl::x.eq(
                    if buffered && se_corner_tile.x() == last {
                        0
                    } else {
                        -1
                    },
                ))
                .and(crate::schema::gtfs::tile_storage::dsl::y.le(bottom_y as i32))
                .and(crate::schema::gtfs::tile_storage::dsl::y.ge(top_y as i32))
                .and(crate::schema::gtfs::tile_storage::dsl::z.eq(zoom as i16))
                .and(crate::schema::gtfs::tile_storage::dsl::category.eq(&tile_category))
                .and(diesel::dsl::sql::<Bool>("NOT ((x * 512 + y) = ANY(")
                    .bind::<Array<Integer>, _>(refreshed_keys)
                    .sql("))")),
        ),
    )
    .execute(conn)
    .await?;

    Ok(())
}

pub async fn wipe_all_relevant_tiles_for_bbox(
    conn: &mut bb8::PooledConnection<
        '_,
        diesel_async::pooled_connection::AsyncDieselConnectionManager<
            diesel_async::AsyncPgConnection,
        >,
    >,
    bbox: &BBox,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    for (category, max_zoom) in [
        (Category::IntercityRailV2, INTERCITY_RAIL_V2_CACHE_MAX_ZOOM),
        (Category::LocalRailV2, LOCAL_RAIL_V2_CACHE_MAX_ZOOM),
    ] {
        for z in 0..=max_zoom {
            delete_tile_storage_for_bbox_and_category_zoom(conn, bbox, &category, z).await?;
        }
    }
    for z in 4u8..=11u8 {
        delete_tile_storage_for_bbox_and_category_zoom(
            conn,
            bbox,
            &Category::IntercityRailOriginal,
            z,
        )
        .await?;

        delete_tile_storage_for_bbox_and_category_zoom(conn, bbox, &Category::BusOriginal, z)
            .await?;
    }

    Ok(())
}

pub async fn fetch_tile(
    conn: &mut bb8::PooledConnection<
        '_,
        diesel_async::pooled_connection::AsyncDieselConnectionManager<
            diesel_async::AsyncPgConnection,
        >,
    >,
    x: u32,
    y: u32,
    z: u8,
    category: Category,
) -> Result<Vec<crate::models::TileStorage>, Box<dyn std::error::Error + Send + Sync>> {
    let tile_category = tile_category_to_number(&category);

    let tile = crate::schema::gtfs::tile_storage::dsl::tile_storage
        .filter(crate::schema::gtfs::tile_storage::dsl::x.eq(x as i32))
        .filter(crate::schema::gtfs::tile_storage::dsl::y.eq(y as i32))
        .filter(crate::schema::gtfs::tile_storage::dsl::z.eq(z as i16))
        .filter(crate::schema::gtfs::tile_storage::dsl::category.eq(tile_category))
        .load::<crate::models::TileStorage>(conn)
        .await?;

    Ok(tile)
}

pub async fn insert_tile(
    conn: &mut bb8::PooledConnection<
        '_,
        diesel_async::pooled_connection::AsyncDieselConnectionManager<
            diesel_async::AsyncPgConnection,
        >,
    >,
    x: u32,
    y: u32,
    z: u8,
    category: Category,
    mvt_data: Vec<u8>,
    added_time: jiff::Timestamp,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let tile_category = tile_category_to_number(&category);

    let tile = crate::models::TileStorage {
        x: x as i32,
        y: y as i32,
        z: z as i16,
        category: tile_category,
        mvt_data,
        added_time,
    };

    diesel::insert_into(crate::schema::gtfs::tile_storage::dsl::tile_storage)
        .values(tile)
        .execute(conn)
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unified_categories_do_not_collide_with_legacy_tiles() {
        assert_eq!(tile_category_to_number(&Category::IntercityRailV2), 5);
        assert_eq!(tile_category_to_number(&Category::LocalRailV2), 6);
    }
}
