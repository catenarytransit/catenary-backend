// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Attribution cannot be removed

use compact_str::CompactString;
use diesel::pg::Pg;
use diesel::prelude::*;
use diesel::sql_types::*;
use serde_derive::Deserialize;
use serde_derive::Serialize;
use serde_json::Value;

#[derive(
    Queryable, Selectable, Insertable, Clone, Serialize, Deserialize, QueryableByName, Debug,
)]
#[diesel(table_name = crate::schema::gtfs::itinerary_pattern)]
pub struct ItineraryPatternRow {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub itinerary_pattern_id: String,
    pub stop_sequence: i32,
    pub arrival_time_since_start: Option<i32>,
    pub departure_time_since_start: Option<i32>,
    pub interpolated_time_since_start: Option<i32>,
    pub stop_id: CompactString,
    pub chateau: String,
    pub gtfs_stop_sequence: u32,
    pub timepoint: Option<bool>,
    pub stop_headsign_idx: Option<i16>,
    pub pickup_type: i16,
    pub drop_off_type: i16,
}

#[derive(Debug, Clone, Serialize, Deserialize, QueryableByName)]
pub struct ItineraryPatternRowNearbyLookup {
    #[diesel(sql_type = Text)]
    pub onestop_feed_id: String,
    #[diesel(sql_type = Text)]
    pub attempt_id: String,
    #[diesel(sql_type = Text)]
    pub itinerary_pattern_id: String,
    #[diesel(sql_type = Nullable<Integer>)]
    pub arrival_time_since_start: Option<i32>,
    #[diesel(sql_type = Nullable<Integer>)]
    pub departure_time_since_start: Option<i32>,
    #[diesel(sql_type = Nullable<Integer>)]
    pub interpolated_time_since_start: Option<i32>,
    #[diesel(sql_type = Text)]
    pub stop_id: String,
    #[diesel(sql_type = Text)]
    pub chateau: String,
    #[diesel(sql_type = Oid)]
    pub gtfs_stop_sequence: u32,
    #[diesel(sql_type = Text)]
    pub direction_pattern_id: String,
    #[diesel(sql_type = Nullable<Text>)]
    pub trip_headsign: Option<String>,
    #[diesel(sql_type = Nullable<Json>)]
    pub trip_headsign_translations: Option<serde_json::Value>,
    #[diesel(sql_type = Text)]
    pub timezone: String,
    #[diesel(sql_type = Text)]
    pub route_id: String,
    #[diesel(sql_type = Nullable<Bool>)]
    pub timepoint: Option<bool>,
}

#[derive(
    Queryable, Debug, Selectable, Insertable, Clone, Serialize, Deserialize, QueryableByName,
)]
#[diesel(table_name = crate::schema::gtfs::itinerary_pattern_meta)]
pub struct ItineraryPatternMeta {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub trip_ids: Vec<Option<String>>,
    pub itinerary_pattern_id: String,
    pub chateau: String,
    pub trip_headsign: Option<String>,
    pub trip_headsign_translations: Option<Value>,
    pub shape_id: Option<String>,
    pub timezone: String,
    pub route_id: CompactString,
    pub direction_pattern_id: Option<String>,
    pub row_count: i32,
}

// Physical trip row: provenance is a numeric source ID, not duplicated text.
#[derive(Queryable, Selectable, Clone, Serialize, Deserialize, Debug)]
#[diesel(table_name = crate::schema::gtfs::trips_compressed)]
pub struct CompressedTrip {
    pub source_id: i32,
    pub trip_id: String,
    pub service_id: CompactString,
    pub trip_short_name: Option<CompactString>,
    pub direction_id: Option<bool>,
    pub block_id: Option<String>,
    pub wheelchair_accessible: i16,
    pub bikes_allowed: i16,
    pub chateau: String,
    pub frequencies: Option<Vec<u8>>,
    pub has_frequencies: bool,
    pub itinerary_pattern_id: String,
    pub route_id: String,
    pub start_time: u32,
}

impl CompressedTrip {
    /// Read only the physical trip table. Resolve legacy provenance only
    /// at consumers that still need to access text-keyed tables.
    pub fn query() -> crate::schema::gtfs::trips_compressed::table {
        crate::schema::gtfs::trips_compressed::table
    }
}

/// Resolve only requested sources, in one indexed query, for legacy consumers.
pub async fn load_trip_source_identities(
    conn: &mut diesel_async::AsyncPgConnection,
    ids: &[i32],
) -> diesel::QueryResult<std::collections::HashMap<i32, (String, String)>> {
    use crate::schema::gtfs::source_registry as s;
    use diesel_async::RunQueryDsl;
    if ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows = s::table
        .filter(s::source_id.eq_any(ids))
        .select((s::source_id, s::onestop_feed_id, s::attempt_id))
        .load::<(i32, String, String)>(conn)
        .await?;
    Ok(rows.into_iter().map(|(id, feed, attempt)| (id, (feed, attempt))).collect())
}

#[derive(Queryable, Selectable, Insertable, Clone)]
#[diesel(table_name = crate::schema::gtfs::rail_map_corridors)]
pub struct RailMapCorridor {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub chateau: String,
    pub scope: String,
    pub group_id: String,
    pub segment_id: String,
    pub route_id: Option<String>,
    pub agency_id: Option<String>,
    pub route_type: i16,
    pub routes: Vec<Option<String>>,
    pub route_members: serde_json::Value,
    pub source_shape_ids: Vec<Option<String>>,
    pub route_label: Option<String>,
    pub color: Option<String>,
    pub text_color: Option<String>,
    pub from_station_id: Option<String>,
    pub to_station_id: Option<String>,
    pub from_node_id: String,
    pub to_node_id: String,
    pub source_shape_id: Option<String>,
    pub length_m: f64,
    pub linestring: postgis_diesel::types::LineString<postgis_diesel::types::Point>,
    pub stop_to_stop_generated: bool,
    pub allowed_spatial_query: bool,
    pub use_for_map: bool,
}

#[derive(Queryable, Selectable, Insertable, Clone)]
#[diesel(table_name = crate::schema::gtfs::shapes)]
pub struct Shape {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub shape_id: String,
    pub linestring: postgis_diesel::types::LineString<postgis_diesel::types::Point>,
    pub color: Option<String>,
    pub routes: Option<Vec<Option<String>>>,
    pub route_type: i16,
    pub route_label: Option<String>,
    pub route_label_translations: Option<Value>,
    pub text_color: Option<String>,
    pub chateau: String,
    //insert with false, then enable after when mark for production
    pub allowed_spatial_query: bool,
    pub stop_to_stop_generated: Option<bool>,
    pub rail_segmented: bool,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::static_download_attempts)]
pub struct StaticDownloadAttempt {
    pub onestop_feed_id: String,
    pub file_hash: Option<String>,
    pub downloaded_unix_time_ms: i64,
    pub ingested: bool,
    pub url: String,
    pub failed: bool,
    pub ingestion_version: i32,
    pub mark_for_redo: bool,
    pub http_response_code: Option<String>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::chateaus)]
pub struct Chateau {
    pub chateau: String,
    pub static_feeds: Vec<Option<String>>,
    pub realtime_feeds: Vec<Option<String>>,
    pub languages_avaliable: Vec<Option<String>>,
    pub hull: Option<postgis_diesel::types::MultiPolygon<postgis_diesel::types::Point>>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::static_feeds)]
pub struct StaticFeed {
    pub onestop_feed_id: String,
    pub chateau: String,
    pub previous_chateau_name: String,
    pub default_lang: Option<String>,
    pub languages_avaliable: Vec<Option<String>>,
    pub hull: Option<postgis_diesel::types::Polygon<postgis_diesel::types::Point>>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::realtime_feeds)]
pub struct RealtimeFeed {
    pub onestop_feed_id: String,
    pub chateau: String,
    pub previous_chateau_name: String,
    pub fetch_interval_ms: Option<i32>,
    pub realtime_vehicle_positions: Option<String>,
    pub realtime_trip_updates: Option<String>,
    pub realtime_alerts: Option<String>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::routes)]
pub struct Route {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub route_id: String,
    pub url_slug_for_unified_agency: Option<String>,
    pub short_name: Option<String>,
    pub short_name_translations: Option<serde_json::Value>,
    pub long_name: Option<String>,
    pub long_name_translations: Option<serde_json::Value>,
    pub gtfs_desc: Option<String>,
    pub gtfs_desc_translations: Option<serde_json::Value>,
    pub route_type: i16,
    pub url: Option<String>,
    pub url_translations: Option<serde_json::Value>,
    pub agency_id: Option<String>,
    pub gtfs_order: Option<u32>,
    pub color: Option<String>,
    pub text_color: Option<String>,
    pub continuous_pickup: i16,
    pub continuous_drop_off: i16,
    pub shapes_list: Option<Vec<Option<String>>>,
    pub chateau: String,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::stopsforroute)]
pub struct StopsForRoute {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub route_id: String,
    pub stops: Option<Vec<u8>>,
    pub chateau: String,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::ingested_static)]
pub struct IngestedStatic {
    pub onestop_feed_id: String,
    pub ingest_start_unix_time_ms: i64,
    pub ingest_end_unix_time_ms: i64,
    pub ingest_duration_ms: i32,
    pub file_hash: String,
    pub attempt_id: String,
    pub ingesting_in_progress: bool,
    pub ingestion_successfully_finished: bool,
    pub ingestion_errored: bool,
    pub production: bool,
    pub deleted: bool,
    pub feed_expiration_date: Option<jiff::civil::Date>,
    pub feed_start_date: Option<jiff::civil::Date>,
    pub ingestion_version: i32,
    pub default_lang: Option<String>,
    pub languages_avaliable: Vec<Option<String>>,
    pub hash_of_file_contents: Option<String>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::in_progress_static_ingests)]
pub struct InProgressStaticIngest {
    pub onestop_feed_id: String,
    pub file_hash: String,
    pub attempt_id: String,
    pub ingest_start_unix_time_ms: i64,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::basic_vehicle_history)]
#[diesel(check_for_backend(Pg))]
pub struct BasicVehicleHistory {
    pub realtime_feed_id: String,
    pub chateau: String,
    pub route_id: String,
    pub agency_id: Option<String>,
    pub unified_agency_id: Option<String>,
    pub vehicle_label: String,
    pub trip_id: String,
    pub block_id: Option<String>,
    pub operation_date: jiff::civil::Date,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::basic_vehicles)]
#[diesel(check_for_backend(Pg))]
pub struct BasicVehicle {
    pub unified_agency_id: String,
    pub vehicle_label: String,
    pub trip_id: Option<String>,
    pub block_id: Option<String>,
    pub model: Option<String>,
    pub manufacturer: Option<String>,
    pub manufacture_year: Option<i32>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::agencies)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct Agency {
    pub static_onestop_id: String,
    pub agency_id: String,
    pub attempt_id: String,
    pub agency_name: String,
    pub agency_name_translations: Option<Value>,
    pub agency_url: String,
    pub agency_url_translations: Option<Value>,
    pub agency_timezone: String,
    pub agency_lang: Option<String>,
    pub agency_phone: Option<String>,
    pub agency_fare_url: Option<String>,
    pub agency_fare_url_translations: Option<Value>,
    pub chateau: String,
    pub unified_agency_id: Option<String>,
    pub level_0s: Option<Vec<Option<String>>>,
    pub level_1s: Option<Vec<Option<String>>>,
    pub has_rail: bool,
    pub has_tram: bool,
    pub has_metro: bool,
    pub has_ferry: bool,
    pub has_bus: bool,
    #[serde(skip)]
    pub bbox: Option<postgis_diesel::types::Polygon<postgis_diesel::types::Point>>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::unified_agency)]
#[diesel(check_for_backend(diesel::pg::Pg))]
pub struct UnifiedAgency {
    pub id: String,
    pub name: String,
    pub name_translations: Option<Value>,
    pub primary_level_0: Option<String>,
    pub primary_level_1: Option<String>,
    pub has_rail: bool,
    pub has_tram: bool,
    pub has_metro: bool,
    pub has_ferry: bool,
    pub has_bus: bool,
    pub is_national_railway_operator: bool,
    pub no_home_country_europe: bool,
    pub chateaux: Vec<Option<String>>,
    pub level_0s: Option<Vec<Option<String>>>,
    pub level_1s: Option<Vec<Option<String>>>,
    #[serde(skip)]
    pub bbox: Option<postgis_diesel::types::Polygon<postgis_diesel::types::Point>>,
    pub has_vehicle_histories: bool,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::stops)]
pub struct Stop {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub gtfs_id: String,
    pub name: Option<String>,
    pub name_translations: Option<Value>,
    pub displayname: Option<String>,
    pub code: Option<String>,
    pub gtfs_desc: Option<String>,
    pub gtfs_desc_translations: Option<Value>,
    pub location_type: i16,
    pub parent_station: Option<String>,
    pub zone_id: Option<String>,
    pub url: Option<String>,
    pub point: Option<postgis_diesel::types::Point>,
    pub timezone: Option<String>,
    pub wheelchair_boarding: i16,
    pub primary_route_type: Option<i16>,
    pub level_id: Option<String>,
    pub platform_code: Option<String>,
    pub platform_code_translations: Option<Value>,
    pub routes: Vec<Option<String>>,
    pub route_types: Vec<Option<i16>>,
    pub children_ids: Vec<Option<String>>,
    pub children_route_types: Vec<Option<i16>>,
    pub station_feature: bool,
    pub hidden: bool,
    pub chateau: String,
    pub location_alias: Option<Vec<Option<String>>>,
    pub tts_name_translations: Option<Value>,
    pub tts_name: Option<String>,
    //insert with false, then enable after when mark for production
    pub allowed_spatial_query: bool,
    pub osm_station_id: Option<i64>,
    pub osm_platform_id: Option<i64>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(check_for_backend(Pg))]
#[diesel(table_name = crate::schema::gtfs::calendar)]
pub struct Calendar {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub service_id: String,
    pub monday: bool,
    pub tuesday: bool,
    pub wednesday: bool,
    pub thursday: bool,
    pub friday: bool,
    pub saturday: bool,
    pub sunday: bool,
    pub gtfs_start_date: jiff::civil::Date,
    pub gtfs_end_date: jiff::civil::Date,
    pub chateau: String,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(check_for_backend(Pg))]
#[diesel(table_name = crate::schema::gtfs::calendar_dates)]
pub struct CalendarDate {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub service_id: String,
    pub gtfs_date: jiff::civil::Date,
    /// 1 = added
    /// 2 = removed
    pub exception_type: i16,
    pub chateau: String,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::feed_info)]
pub struct FeedInfo {
    pub onestop_feed_id: String,
    pub feed_publisher_name: String,
    pub feed_publisher_url: String,
    pub feed_lang: String,
    pub feed_start_date: Option<jiff::civil::Date>,
    pub feed_end_date: Option<jiff::civil::Date>,
    pub feed_version: Option<String>,
    pub chateau: String,
    pub default_lang: Option<String>,
    pub feed_contact_email: Option<String>,
    pub feed_contact_url: Option<String>,
    pub attempt_id: String,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::static_passwords)]
pub struct StaticPasswordRow {
    onestop_feed_id: String,
    passwords: Option<Value>,
    last_updated_ms: i64,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::realtime_passwords)]
pub struct RealtimePasswordRow {
    pub onestop_feed_id: String,
    pub passwords: Option<Value>,
    pub last_updated_ms: i64,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::chateau_metadata_last_updated_time)]
pub struct MetadataLastUpdatedTime {
    pub catenary: i16,
    pub last_updated_ms: i64,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::admin_credentials)]
pub struct AdminCredentials {
    pub email: String,
    pub hash: String,
    pub salt: String,
    pub last_updated_ms: i64,
}

#[derive(
    Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize, QueryableByName,
)]
#[diesel(table_name = crate::schema::gtfs::direction_pattern)]
#[derive(Associations)]
#[diesel(belongs_to(DirectionPatternMeta, foreign_key = direction_pattern_id))]
pub struct DirectionPatternRow {
    pub chateau: String,
    pub direction_pattern_id: String,
    pub stop_id: CompactString,
    pub stop_sequence: u32,
    pub arrival_time_since_start: Option<i32>,
    pub departure_time_since_start: Option<i32>,
    pub interpolated_time_since_start: Option<i32>,
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub stop_headsign_idx: Option<i16>,
}

#[derive(
    Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize, QueryableByName,
)]
#[diesel(table_name = crate::schema::gtfs::direction_pattern_meta)]
pub struct DirectionPatternMeta {
    pub chateau: String,
    pub direction_pattern_id: String,
    pub headsign_or_destination: String,
    pub gtfs_shape_id: Option<String>,
    pub fake_shape: bool,
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub route_id: Option<CompactString>,
    pub route_type: Option<i16>,
    pub direction_id: Option<bool>,
    pub stop_headsigns_unique_list: Option<Vec<Option<String>>>,
    pub direction_pattern_id_parents: Option<String>,
    pub row_count: i32,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::ip_addr_to_geo)]
pub struct IpToGeoAddr {
    pub is_ipv6: bool,
    pub range_start: ipnet::IpNet,
    pub range_end: ipnet::IpNet,
    pub country_code: Option<String>,
    pub geo_state: Option<String>,
    pub geo_state2: Option<String>,
    pub city: Option<String>,
    pub postcode: Option<String>,
    pub latitude: f64,
    pub longitude: f64,
    pub timezone: Option<String>,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::tile_storage)]
pub struct TileStorage {
    pub category: i16,
    pub z: i16,
    pub x: i32,
    pub y: i32,
    pub mvt_data: Vec<u8>,
    pub added_time: jiff::Timestamp,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::vehicles)]
pub struct VehicleEntry {
    pub file_path: String,
    pub starting_range: Option<i32>,
    pub ending_range: Option<i32>,
    pub starting_text: Option<String>,
    pub ending_text: Option<String>,
    pub use_numeric_sorting: Option<bool>,
    pub manufacturer: Option<String>,
    pub model: Option<String>,
    pub years: Option<Vec<Option<String>>>,
    pub engine: Option<String>,
    pub transmission: Option<String>,
    pub notes: Option<String>,
    pub key_str: String,
}

#[derive(Queryable, Selectable, Insertable, QueryableByName, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::stations)]
pub struct Station {
    pub station_id: String,
    pub name: String,
    pub point: postgis_diesel::types::Point,
    pub is_manual: bool,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::stop_mappings)]
pub struct StopMapping {
    pub feed_id: String,
    pub stop_id: String,
    pub station_id: String,
    pub match_score: f64,
    pub match_method: String,
    pub active: bool,
}

#[derive(Queryable, Selectable, Insertable, Debug, Clone, Serialize, Deserialize)]
#[diesel(table_name = crate::schema::gtfs::osm_station_imports)]
pub struct OsmStationImport {
    pub import_id: i32,
    pub file_name: String,
    pub file_hash: String,
    pub imported_at: jiff::Timestamp,
    pub station_count: i32,
}

#[derive(Queryable, Selectable, Insertable, QueryableByName, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::osm_stations)]
pub struct OsmStation {
    #[diesel(sql_type = diesel::sql_types::Int8)]
    pub osm_id: i64,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub osm_type: String,
    #[diesel(sql_type = diesel::sql_types::Int4)]
    pub import_id: i32,
    #[diesel(sql_type = postgis_diesel::sql_types::Geometry)]
    pub point: postgis_diesel::types::Point,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub name: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub name_translations: Option<serde_json::Value>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub station_type: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub railway_tag: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub mode_type: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub uic_ref: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    #[diesel(column_name = ref_)]
    pub ref_: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub wikidata: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub operator: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub network: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub level: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    pub local_ref: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Int8>)]
    pub parent_osm_id: Option<i64>,
    #[diesel(sql_type = diesel::sql_types::Bool)]
    pub is_derivative: bool,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Jsonb>)]
    pub admin_hierarchy: Option<serde_json::Value>,
}

#[derive(Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::osm_stations_ranked)]
pub struct OsmStationRankedInsert {
    pub osm_id: i64,
    pub osm_type: String,
    pub run_id: i32,
    pub point: postgis_diesel::types::Point,
    pub name: Option<String>,
    pub name_translations: Option<Value>,
    pub station_type: Option<String>,
    pub railway_tag: Option<String>,
    pub mode_type: String,
    pub uic_ref: Option<String>,
    pub wikidata: Option<String>,
    pub operator: Option<String>,
    pub network: Option<String>,
    pub tram: bool,
    pub subway: bool,
    pub rail: bool,
    pub number_of_associated_stops: Option<i32>,
    pub platform_count: Option<i32>,
    pub terminal_route_count: i32,
    pub route_span_log: i32,
    pub degree_centrality: i32,
    pub importance_level_station: i16,
    pub admin_hierarchy: Option<Value>,
    pub label_min_zoom: i16,
    pub icon_min_zoom: i16,
    pub overshadowed_by_osm_id: Option<i64>,
    pub overshadowed_by_osm_type: Option<String>,
    pub allowed_spatial_query: bool,
}

#[derive(Insertable, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::osm_stations_ranking_runs)]
pub struct OsmStationsRankingRunInsert {
    pub run_id: i32,
    pub time_start: jiff::Timestamp,
    pub time_end: Option<jiff::Timestamp>,
    pub allowed_spatial_query: bool,
}

// Native Maple Syrup v2 physical storage. Packed bytes remain opaque here;
// the codec and merging policy live in maple_v2_reader.
#[derive(Queryable, Selectable, Insertable, QueryableByName, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::maple_v2_structure)]
#[diesel(check_for_backend(Pg))]
pub struct MapleV2Structure {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub structure_id: String,
    pub stop_count: i32,
    pub timing_count: i32,
    pub encoding_version: i16,
}

// Named projection of the stable v2 reader view; independent of retired tables.
#[derive(QueryableByName, Debug, Clone)]
pub struct MapleV2Stop {
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub onestop_feed_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub attempt_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub structure_id: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    pub stop_index: i32,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub stop_id: String,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    pub gtfs_stop_sequence: i64,
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    pub metadata: Value,
}

#[derive(Queryable, Selectable, Insertable, QueryableByName, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::maple_v2_trip_major)]
#[diesel(check_for_backend(Pg))]
pub struct MapleV2TripMajor {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub structure_id: String,
    pub timing_index: i32,
    pub itinerary_pattern_id: String,
    pub byte_width: i32,
    pub payload: Vec<u8>,
    // PostgreSQL integer[] can contain NULL elements even when the array is NOT NULL.
    pub exception_indices: Vec<Option<i32>>,
    pub exception_arrivals: Vec<Option<i32>>,
    pub exception_departures: Vec<Option<i32>>,
    pub exception_interpolated: Vec<Option<i32>>,
}

// Named projection of the stable v2 reader view; independent of retired tables.
#[derive(QueryableByName, Debug, Clone)]
pub struct MapleV2StopMajor {
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub onestop_feed_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub attempt_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    pub structure_id: String,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    pub stop_index: i32,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    pub base: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    pub unit: i64,
    #[diesel(sql_type = diesel::sql_types::Integer)]
    pub bit_width: i32,
    #[diesel(sql_type = diesel::sql_types::Binary)]
    pub payload: Vec<u8>,
    // PostgreSQL integer[] can contain NULL elements even when the array is NOT NULL.
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Integer>>)]
    pub exception_indices: Vec<Option<i32>>,
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Integer>>)]
    pub exception_arrivals: Vec<Option<i32>>,
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Integer>>)]
    pub exception_departures: Vec<Option<i32>>,
    #[diesel(sql_type = diesel::sql_types::Array<diesel::sql_types::Nullable<diesel::sql_types::Integer>>)]
    pub exception_interpolated: Vec<Option<i32>>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    pub min_departure_offset: Option<i32>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    pub max_departure_offset: Option<i32>,
}

/// A selected structural stop and its compressed timing column, fetched once.
#[derive(QueryableByName)]
pub struct MapleV2StopColumn {
    #[diesel(embed)]
    pub stop: MapleV2Stop,
    #[diesel(embed)]
    pub timing: MapleV2StopMajor,
}

/// The stop-major decoder needs only the index-to-pattern mapping, not a
/// trip-major payload. Explicitly select these fields on the hot path.
#[derive(Queryable, Selectable, QueryableByName, Debug, Clone)]
#[diesel(table_name = crate::schema::gtfs::maple_v2_trip_major)]
#[diesel(check_for_backend(Pg))]
pub struct MapleV2TimingKey {
    pub onestop_feed_id: String,
    pub attempt_id: String,
    pub structure_id: String,
    pub timing_index: i32,
    pub itinerary_pattern_id: String,
}
