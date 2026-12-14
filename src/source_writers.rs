//! Numeric feed-attempt writer boundary. Until physical cutover, SQL rules
//! route bulk inserts into legacy relations. No second copy is maintained.
//! Use native Diesel bindings, including PostGIS geometry and bytea; only the
//! source key is converted. The DTOs used by public APIs remain unchanged.
use compact_str::CompactString;
use diesel::{
    QueryResult,
    sql_types::{Array, BigInt, Integer, Text},
};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde_json::Value;

#[derive(diesel::QueryableByName)]
struct SourceRow {
    #[diesel(sql_type = Integer)]
    source_id: i32,
}
#[derive(diesel::QueryableByName)]
pub struct Affected {
    #[diesel(sql_type = BigInt)]
    pub affected: i64,
}
impl Affected {
    pub fn count(&self) -> usize {
        self.affected as usize
    }
}
pub async fn reserve(conn: &mut AsyncPgConnection, feed: &str, attempt: &str) -> QueryResult<i32> {
    Ok(
        diesel::sql_query("SELECT gtfs.ensure_source_id($1,$2) AS source_id")
            .bind::<Text, _>(feed)
            .bind::<Text, _>(attempt)
            .get_result::<SourceRow>(conn)
            .await?
            .source_id,
    )
}
pub async fn require(conn: &mut AsyncPgConnection, feed: &str, attempt: &str) -> QueryResult<i32> {
    Ok(diesel::sql_query(
        "SELECT source_id FROM gtfs.source_registry WHERE onestop_feed_id=$1 AND attempt_id=$2",
    )
    .bind::<Text, _>(feed)
    .bind::<Text, _>(attempt)
    .get_result::<SourceRow>(conn)
    .await?
    .source_id)
}
pub async fn sources_except(
    conn: &mut AsyncPgConnection,
    feed: &str,
    retained: &[String],
) -> QueryResult<Vec<i32>> {
    Ok(diesel::sql_query("SELECT source_id FROM gtfs.source_registry WHERE onestop_feed_id=$1 AND NOT (attempt_id=ANY($2)) ORDER BY source_id")
        .bind::<Text,_>(feed).bind::<Array<Text>,_>(retained)
        .load::<SourceRow>(conn).await?.into_iter().map(|r|r.source_id).collect())
}
pub async fn delete_rows(
    conn: &mut AsyncPgConnection,
    table: &str,
    sources: &[i32],
) -> QueryResult<usize> {
    if sources.is_empty() {
        return Ok(0);
    }
    Ok(
        diesel::sql_query("SELECT gtfs.source_delete_rows($1,$2) AS affected")
            .bind::<Text, _>(table)
            .bind::<Array<Integer>, _>(sources)
            .get_result::<Affected>(conn)
            .await?
            .count(),
    )
}
pub async fn set_chateau(
    conn: &mut AsyncPgConnection,
    table: &str,
    sources: &[i32],
    chateau: &str,
) -> QueryResult<usize> {
    if sources.is_empty() {
        return Ok(0);
    }
    Ok(
        diesel::sql_query("SELECT gtfs.source_set_chateau($1,$2,$3) AS affected")
            .bind::<Text, _>(table)
            .bind::<Array<Integer>, _>(sources)
            .bind::<Text, _>(chateau)
            .get_result::<Affected>(conn)
            .await?
            .count(),
    )
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_agencies)]
struct WriteAgency<'a> {
    source_id: i32,
    agency_id: &'a String,
    agency_name: &'a String,
    agency_name_translations: Option<&'a Value>,
    agency_url: &'a String,
    agency_url_translations: Option<&'a Value>,
    agency_timezone: &'a String,
    agency_lang: Option<&'a String>,
    agency_phone: Option<&'a String>,
    agency_fare_url: Option<&'a String>,
    agency_fare_url_translations: Option<&'a Value>,
    chateau: &'a String,
    unified_agency_id: Option<&'a String>,
    level_0s: Option<&'a Vec<Option<String>>>,
    level_1s: Option<&'a Vec<Option<String>>>,
    has_rail: &'a bool,
    has_tram: &'a bool,
    has_metro: &'a bool,
    has_ferry: &'a bool,
    has_bus: &'a bool,
    bbox: Option<&'a postgis_diesel::types::Polygon<postgis_diesel::types::Point>>,
}

pub async fn insert_agencies(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::Agency],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteAgency {
            source_id,
            agency_id: &row.agency_id,
            agency_name: &row.agency_name,
            agency_name_translations: row.agency_name_translations.as_ref(),
            agency_url: &row.agency_url,
            agency_url_translations: row.agency_url_translations.as_ref(),
            agency_timezone: &row.agency_timezone,
            agency_lang: row.agency_lang.as_ref(),
            agency_phone: row.agency_phone.as_ref(),
            agency_fare_url: row.agency_fare_url.as_ref(),
            agency_fare_url_translations: row.agency_fare_url_translations.as_ref(),
            chateau: &row.chateau,
            unified_agency_id: row.unified_agency_id.as_ref(),
            level_0s: row.level_0s.as_ref(),
            level_1s: row.level_1s.as_ref(),
            has_rail: &row.has_rail,
            has_tram: &row.has_tram,
            has_metro: &row.has_metro,
            has_ferry: &row.has_ferry,
            has_bus: &row.has_bus,
            bbox: row.bbox.as_ref(),
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_agencies::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_calendar)]
struct WriteCalendar<'a> {
    source_id: i32,
    service_id: &'a String,
    monday: &'a bool,
    tuesday: &'a bool,
    wednesday: &'a bool,
    thursday: &'a bool,
    friday: &'a bool,
    saturday: &'a bool,
    sunday: &'a bool,
    gtfs_start_date: &'a jiff::civil::Date,
    gtfs_end_date: &'a jiff::civil::Date,
    chateau: &'a String,
}

pub async fn insert_calendar(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::Calendar],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteCalendar {
            source_id,
            service_id: &row.service_id,
            monday: &row.monday,
            tuesday: &row.tuesday,
            wednesday: &row.wednesday,
            thursday: &row.thursday,
            friday: &row.friday,
            saturday: &row.saturday,
            sunday: &row.sunday,
            gtfs_start_date: &row.gtfs_start_date,
            gtfs_end_date: &row.gtfs_end_date,
            chateau: &row.chateau,
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_calendar::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_calendar_dates)]
struct WriteCalendarDate<'a> {
    source_id: i32,
    service_id: &'a String,
    gtfs_date: &'a jiff::civil::Date,
    exception_type: &'a i16,
    chateau: &'a String,
}

pub async fn insert_calendar_dates(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::CalendarDate],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteCalendarDate {
            source_id,
            service_id: &row.service_id,
            gtfs_date: &row.gtfs_date,
            exception_type: &row.exception_type,
            chateau: &row.chateau,
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_calendar_dates::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_direction_pattern)]
struct WriteDirectionPatternRow<'a> {
    source_id: i32,
    chateau: &'a String,
    direction_pattern_id: &'a String,
    stop_id: &'a CompactString,
    stop_sequence: &'a u32,
    arrival_time_since_start: Option<&'a i32>,
    departure_time_since_start: Option<&'a i32>,
    interpolated_time_since_start: Option<&'a i32>,
    stop_headsign_idx: Option<&'a i16>,
}

pub async fn insert_direction_pattern(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::DirectionPatternRow],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteDirectionPatternRow {
            source_id,
            chateau: &row.chateau,
            direction_pattern_id: &row.direction_pattern_id,
            stop_id: &row.stop_id,
            stop_sequence: &row.stop_sequence,
            arrival_time_since_start: row.arrival_time_since_start.as_ref(),
            departure_time_since_start: row.departure_time_since_start.as_ref(),
            interpolated_time_since_start: row.interpolated_time_since_start.as_ref(),
            stop_headsign_idx: row.stop_headsign_idx.as_ref(),
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_direction_pattern::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_direction_pattern_meta)]
struct WriteDirectionPatternMeta<'a> {
    source_id: i32,
    chateau: &'a String,
    direction_pattern_id: &'a String,
    headsign_or_destination: &'a String,
    gtfs_shape_id: Option<&'a String>,
    fake_shape: &'a bool,
    route_id: Option<&'a CompactString>,
    route_type: Option<&'a i16>,
    direction_id: Option<&'a bool>,
    stop_headsigns_unique_list: Option<&'a Vec<Option<String>>>,
    direction_pattern_id_parents: Option<&'a String>,
    row_count: &'a i32,
}

pub async fn insert_direction_pattern_meta(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::DirectionPatternMeta],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteDirectionPatternMeta {
            source_id,
            chateau: &row.chateau,
            direction_pattern_id: &row.direction_pattern_id,
            headsign_or_destination: &row.headsign_or_destination,
            gtfs_shape_id: row.gtfs_shape_id.as_ref(),
            fake_shape: &row.fake_shape,
            route_id: row.route_id.as_ref(),
            route_type: row.route_type.as_ref(),
            direction_id: row.direction_id.as_ref(),
            stop_headsigns_unique_list: row.stop_headsigns_unique_list.as_ref(),
            direction_pattern_id_parents: row.direction_pattern_id_parents.as_ref(),
            row_count: &row.row_count,
        })
        .collect();
    let affected =
        diesel::insert_into(crate::schema::gtfs::write_source_direction_pattern_meta::table)
            .values(&values)
            .execute(conn)
            .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_itinerary_pattern)]
struct WriteItineraryPatternRow<'a> {
    source_id: i32,
    itinerary_pattern_id: &'a String,
    stop_sequence: &'a i32,
    arrival_time_since_start: Option<&'a i32>,
    departure_time_since_start: Option<&'a i32>,
    interpolated_time_since_start: Option<&'a i32>,
    stop_id: &'a CompactString,
    chateau: &'a String,
    gtfs_stop_sequence: &'a u32,
    timepoint: Option<&'a bool>,
    stop_headsign_idx: Option<&'a i16>,
    pickup_type: &'a i16,
    drop_off_type: &'a i16,
}

pub async fn insert_itinerary_pattern(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::ItineraryPatternRow],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteItineraryPatternRow {
            source_id,
            itinerary_pattern_id: &row.itinerary_pattern_id,
            stop_sequence: &row.stop_sequence,
            arrival_time_since_start: row.arrival_time_since_start.as_ref(),
            departure_time_since_start: row.departure_time_since_start.as_ref(),
            interpolated_time_since_start: row.interpolated_time_since_start.as_ref(),
            stop_id: &row.stop_id,
            chateau: &row.chateau,
            gtfs_stop_sequence: &row.gtfs_stop_sequence,
            timepoint: row.timepoint.as_ref(),
            stop_headsign_idx: row.stop_headsign_idx.as_ref(),
            pickup_type: &row.pickup_type,
            drop_off_type: &row.drop_off_type,
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_itinerary_pattern::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_itinerary_pattern_meta)]
struct WriteItineraryPatternMeta<'a> {
    source_id: i32,
    trip_ids: &'a Vec<Option<String>>,
    itinerary_pattern_id: &'a String,
    chateau: &'a String,
    trip_headsign: Option<&'a String>,
    trip_headsign_translations: Option<&'a Value>,
    shape_id: Option<&'a String>,
    timezone: &'a String,
    route_id: &'a CompactString,
    direction_pattern_id: Option<&'a String>,
    row_count: &'a i32,
}

pub async fn insert_itinerary_pattern_meta(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::ItineraryPatternMeta],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteItineraryPatternMeta {
            source_id,
            trip_ids: &row.trip_ids,
            itinerary_pattern_id: &row.itinerary_pattern_id,
            chateau: &row.chateau,
            trip_headsign: row.trip_headsign.as_ref(),
            trip_headsign_translations: row.trip_headsign_translations.as_ref(),
            shape_id: row.shape_id.as_ref(),
            timezone: &row.timezone,
            route_id: &row.route_id,
            direction_pattern_id: row.direction_pattern_id.as_ref(),
            row_count: &row.row_count,
        })
        .collect();
    let affected =
        diesel::insert_into(crate::schema::gtfs::write_source_itinerary_pattern_meta::table)
            .values(&values)
            .execute(conn)
            .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_trips_compressed)]
struct WriteCompressedTrip<'a> {
    source_id: i32,
    trip_id: &'a String,
    service_id: &'a CompactString,
    trip_short_name: Option<&'a CompactString>,
    direction_id: Option<&'a bool>,
    block_id: Option<&'a String>,
    wheelchair_accessible: &'a i16,
    bikes_allowed: &'a i16,
    chateau: &'a String,
    frequencies: Option<&'a Vec<u8>>,
    has_frequencies: &'a bool,
    itinerary_pattern_id: &'a String,
    route_id: &'a String,
    start_time: &'a u32,
}

pub async fn insert_trips_compressed(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::CompressedTrip],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteCompressedTrip {
            source_id,
            trip_id: &row.trip_id,
            service_id: &row.service_id,
            trip_short_name: row.trip_short_name.as_ref(),
            direction_id: row.direction_id.as_ref(),
            block_id: row.block_id.as_ref(),
            wheelchair_accessible: &row.wheelchair_accessible,
            bikes_allowed: &row.bikes_allowed,
            chateau: &row.chateau,
            frequencies: row.frequencies.as_ref(),
            has_frequencies: &row.has_frequencies,
            itinerary_pattern_id: &row.itinerary_pattern_id,
            route_id: &row.route_id,
            start_time: &row.start_time,
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_trips_compressed::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_routes)]
struct WriteRoute<'a> {
    source_id: i32,
    route_id: &'a String,
    url_slug_for_unified_agency: Option<&'a String>,
    short_name: Option<&'a String>,
    short_name_translations: Option<&'a serde_json::Value>,
    long_name: Option<&'a String>,
    long_name_translations: Option<&'a serde_json::Value>,
    gtfs_desc: Option<&'a String>,
    gtfs_desc_translations: Option<&'a serde_json::Value>,
    route_type: &'a i16,
    url: Option<&'a String>,
    url_translations: Option<&'a serde_json::Value>,
    agency_id: Option<&'a String>,
    gtfs_order: Option<&'a u32>,
    color: Option<&'a String>,
    text_color: Option<&'a String>,
    continuous_pickup: &'a i16,
    continuous_drop_off: &'a i16,
    shapes_list: Option<&'a Vec<Option<String>>>,
    chateau: &'a String,
}

pub async fn insert_routes(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::Route],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteRoute {
            source_id,
            route_id: &row.route_id,
            url_slug_for_unified_agency: row.url_slug_for_unified_agency.as_ref(),
            short_name: row.short_name.as_ref(),
            short_name_translations: row.short_name_translations.as_ref(),
            long_name: row.long_name.as_ref(),
            long_name_translations: row.long_name_translations.as_ref(),
            gtfs_desc: row.gtfs_desc.as_ref(),
            gtfs_desc_translations: row.gtfs_desc_translations.as_ref(),
            route_type: &row.route_type,
            url: row.url.as_ref(),
            url_translations: row.url_translations.as_ref(),
            agency_id: row.agency_id.as_ref(),
            gtfs_order: row.gtfs_order.as_ref(),
            color: row.color.as_ref(),
            text_color: row.text_color.as_ref(),
            continuous_pickup: &row.continuous_pickup,
            continuous_drop_off: &row.continuous_drop_off,
            shapes_list: row.shapes_list.as_ref(),
            chateau: &row.chateau,
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_routes::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_stops)]
struct WriteStop<'a> {
    source_id: i32,
    gtfs_id: &'a String,
    name: Option<&'a String>,
    name_translations: Option<&'a Value>,
    displayname: Option<&'a String>,
    code: Option<&'a String>,
    gtfs_desc: Option<&'a String>,
    gtfs_desc_translations: Option<&'a Value>,
    location_type: &'a i16,
    parent_station: Option<&'a String>,
    zone_id: Option<&'a String>,
    url: Option<&'a String>,
    point: Option<&'a postgis_diesel::types::Point>,
    timezone: Option<&'a String>,
    wheelchair_boarding: &'a i16,
    primary_route_type: Option<&'a i16>,
    level_id: Option<&'a String>,
    platform_code: Option<&'a String>,
    platform_code_translations: Option<&'a Value>,
    routes: &'a Vec<Option<String>>,
    route_types: &'a Vec<Option<i16>>,
    children_ids: &'a Vec<Option<String>>,
    children_route_types: &'a Vec<Option<i16>>,
    station_feature: &'a bool,
    hidden: &'a bool,
    chateau: &'a String,
    location_alias: Option<&'a Vec<Option<String>>>,
    tts_name_translations: Option<&'a Value>,
    tts_name: Option<&'a String>,
    allowed_spatial_query: &'a bool,
    osm_station_id: Option<&'a i64>,
    osm_platform_id: Option<&'a i64>,
}

pub async fn insert_stops(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::Stop],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteStop {
            source_id,
            gtfs_id: &row.gtfs_id,
            name: row.name.as_ref(),
            name_translations: row.name_translations.as_ref(),
            displayname: row.displayname.as_ref(),
            code: row.code.as_ref(),
            gtfs_desc: row.gtfs_desc.as_ref(),
            gtfs_desc_translations: row.gtfs_desc_translations.as_ref(),
            location_type: &row.location_type,
            parent_station: row.parent_station.as_ref(),
            zone_id: row.zone_id.as_ref(),
            url: row.url.as_ref(),
            point: row.point.as_ref(),
            timezone: row.timezone.as_ref(),
            wheelchair_boarding: &row.wheelchair_boarding,
            primary_route_type: row.primary_route_type.as_ref(),
            level_id: row.level_id.as_ref(),
            platform_code: row.platform_code.as_ref(),
            platform_code_translations: row.platform_code_translations.as_ref(),
            routes: &row.routes,
            route_types: &row.route_types,
            children_ids: &row.children_ids,
            children_route_types: &row.children_route_types,
            station_feature: &row.station_feature,
            hidden: &row.hidden,
            chateau: &row.chateau,
            location_alias: row.location_alias.as_ref(),
            tts_name_translations: row.tts_name_translations.as_ref(),
            tts_name: row.tts_name.as_ref(),
            allowed_spatial_query: &row.allowed_spatial_query,
            osm_station_id: row.osm_station_id.as_ref(),
            osm_platform_id: row.osm_platform_id.as_ref(),
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_stops::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_shapes)]
struct WriteShape<'a> {
    source_id: i32,
    shape_id: &'a String,
    linestring: &'a postgis_diesel::types::LineString<postgis_diesel::types::Point>,
    color: Option<&'a String>,
    routes: Option<&'a Vec<Option<String>>>,
    route_type: &'a i16,
    route_label: Option<&'a String>,
    route_label_translations: Option<&'a Value>,
    text_color: Option<&'a String>,
    chateau: &'a String,
    allowed_spatial_query: &'a bool,
    stop_to_stop_generated: Option<&'a bool>,
    rail_segmented: &'a bool,
}

pub async fn insert_shapes(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::Shape],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteShape {
            source_id,
            shape_id: &row.shape_id,
            linestring: &row.linestring,
            color: row.color.as_ref(),
            routes: row.routes.as_ref(),
            route_type: &row.route_type,
            route_label: row.route_label.as_ref(),
            route_label_translations: row.route_label_translations.as_ref(),
            text_color: row.text_color.as_ref(),
            chateau: &row.chateau,
            allowed_spatial_query: &row.allowed_spatial_query,
            stop_to_stop_generated: row.stop_to_stop_generated.as_ref(),
            rail_segmented: &row.rail_segmented,
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_shapes::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_shapes_ignore_duplicates)]
struct WriteShapeIgnoreDuplicates<'a> {
    source_id: i32,
    shape_id: &'a String,
    linestring: &'a postgis_diesel::types::LineString<postgis_diesel::types::Point>,
    color: Option<&'a String>,
    routes: Option<&'a Vec<Option<String>>>,
    route_type: &'a i16,
    route_label: Option<&'a String>,
    route_label_translations: Option<&'a Value>,
    text_color: Option<&'a String>,
    chateau: &'a String,
    allowed_spatial_query: &'a bool,
    stop_to_stop_generated: Option<&'a bool>,
    rail_segmented: &'a bool,
}

pub async fn insert_shapes_ignore_duplicates(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::Shape],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteShapeIgnoreDuplicates {
            source_id,
            shape_id: &row.shape_id,
            linestring: &row.linestring,
            color: row.color.as_ref(),
            routes: row.routes.as_ref(),
            route_type: &row.route_type,
            route_label: row.route_label.as_ref(),
            route_label_translations: row.route_label_translations.as_ref(),
            text_color: row.text_color.as_ref(),
            chateau: &row.chateau,
            allowed_spatial_query: &row.allowed_spatial_query,
            stop_to_stop_generated: row.stop_to_stop_generated.as_ref(),
            rail_segmented: &row.rail_segmented,
        })
        .collect();
    let affected =
        diesel::insert_into(crate::schema::gtfs::write_source_shapes_ignore_duplicates::table)
            .values(&values)
            .execute(conn)
            .await?;
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_rail_map_corridors)]
struct WriteRailMapCorridor<'a> {
    source_id: i32,
    chateau: &'a String,
    scope: &'a String,
    group_id: &'a String,
    segment_id: &'a String,
    route_id: Option<&'a String>,
    agency_id: Option<&'a String>,
    route_type: &'a i16,
    routes: &'a Vec<Option<String>>,
    route_members: &'a serde_json::Value,
    source_shape_ids: &'a Vec<Option<String>>,
    route_label: Option<&'a String>,
    color: Option<&'a String>,
    text_color: Option<&'a String>,
    from_station_id: Option<&'a String>,
    to_station_id: Option<&'a String>,
    from_node_id: &'a String,
    to_node_id: &'a String,
    source_shape_id: Option<&'a String>,
    length_m: &'a f64,
    linestring: &'a postgis_diesel::types::LineString<postgis_diesel::types::Point>,
    stop_to_stop_generated: &'a bool,
    allowed_spatial_query: &'a bool,
    use_for_map: &'a bool,
}

pub async fn insert_rail_map_corridors(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::RailMapCorridor],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteRailMapCorridor {
            source_id,
            chateau: &row.chateau,
            scope: &row.scope,
            group_id: &row.group_id,
            segment_id: &row.segment_id,
            route_id: row.route_id.as_ref(),
            agency_id: row.agency_id.as_ref(),
            route_type: &row.route_type,
            routes: &row.routes,
            route_members: &row.route_members,
            source_shape_ids: &row.source_shape_ids,
            route_label: row.route_label.as_ref(),
            color: row.color.as_ref(),
            text_color: row.text_color.as_ref(),
            from_station_id: row.from_station_id.as_ref(),
            to_station_id: row.to_station_id.as_ref(),
            from_node_id: &row.from_node_id,
            to_node_id: &row.to_node_id,
            source_shape_id: row.source_shape_id.as_ref(),
            length_m: &row.length_m,
            linestring: &row.linestring,
            stop_to_stop_generated: &row.stop_to_stop_generated,
            allowed_spatial_query: &row.allowed_spatial_query,
            use_for_map: &row.use_for_map,
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_rail_map_corridors::table)
        .values(&values)
        .execute(conn)
        .await?;
    Ok(affected)
}

#[derive(diesel::Insertable)]
#[diesel(table_name = crate::schema::gtfs::write_source_feed_info)]
struct WriteFeedInfo<'a> {
    source_id: i32,
    feed_publisher_name: &'a String,
    feed_publisher_url: &'a String,
    feed_lang: &'a String,
    feed_start_date: Option<&'a jiff::civil::Date>,
    feed_end_date: Option<&'a jiff::civil::Date>,
    feed_version: Option<&'a String>,
    chateau: &'a String,
    default_lang: Option<&'a String>,
    feed_contact_email: Option<&'a String>,
    feed_contact_url: Option<&'a String>,
}

pub async fn insert_feed_info(
    conn: &mut AsyncPgConnection,
    source_id: i32,
    rows: &[crate::models::FeedInfo],
) -> QueryResult<usize> {
    if rows.is_empty() {
        return Ok(0);
    }
    let values: Vec<_> = rows
        .iter()
        .map(|row| WriteFeedInfo {
            source_id,
            feed_publisher_name: &row.feed_publisher_name,
            feed_publisher_url: &row.feed_publisher_url,
            feed_lang: &row.feed_lang,
            feed_start_date: row.feed_start_date.as_ref(),
            feed_end_date: row.feed_end_date.as_ref(),
            feed_version: row.feed_version.as_ref(),
            chateau: &row.chateau,
            default_lang: row.default_lang.as_ref(),
            feed_contact_email: row.feed_contact_email.as_ref(),
            feed_contact_url: row.feed_contact_url.as_ref(),
        })
        .collect();
    let affected = diesel::insert_into(crate::schema::gtfs::write_source_feed_info::table)
        .values(&values)
        .execute(conn)
        .await?;
    // A missing source must never make an ingest appear successful.
    if affected != rows.len() {
        return Err(diesel::result::Error::RollbackTransaction);
    }
    Ok(affected)
}
