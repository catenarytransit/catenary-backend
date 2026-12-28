use actix::prelude::*;
use ahash::AHashMap;
use catenary::EtcdConnectionIps;
use catenary::aspen::lib::connection_manager::AspenClientManager;
use catenary::aspen::lib::{ChateauMetadataEtcd, GetVehicleLocationsResponse};
use catenary::aspen_dataset::AspenisedVehicleDescriptor;
use catenary::aspen_dataset::CatenaryRtVehiclePosition;
use catenary::aspen_dataset::{AspenisedVehiclePosition, AspenisedVehicleRouteCache};
use catenary::bincode_deserialize;
use catenary::map_layer_category::MapLayerCategory;
use catenary::postgres_tools::CatenaryPostgresPool;
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use futures::future::join_all;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use slippy_map_tiles;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, hash_map::DefaultHasher};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use tarpc::context;

#[derive(Eq, PartialEq, Hash, Debug, Serialize, Deserialize, Clone, Copy)]
pub enum CategoryOfRealtimeVehicleData {
    Metro,
    Bus,
    Coach,
    Rail,
    Other,
}

#[derive(Clone, Debug, Serialize, Deserialize, Hash)]
pub struct AspenisedVehicleTripInfoOutput {
    pub trip_id: Option<String>,
    pub trip_headsign: Option<Arc<str>>,
    pub route_id: Option<String>,
    pub trip_short_name: Option<String>,
    pub direction_id: Option<u32>,
    pub start_time: Option<String>,
    pub start_date: Option<String>,
    pub schedule_relationship: Option<u8>,
    pub delay: Option<i32>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AspenisedVehiclePositionOutput {
    pub trip: Option<AspenisedVehicleTripInfoOutput>,
    pub vehicle: Option<AspenisedVehicleDescriptor>,
    pub position: Option<CatenaryRtVehiclePosition>,
    pub timestamp: Option<u64>,
    pub route_type: i16,
    pub current_stop_sequence: Option<u16>,
    pub current_status: Option<u8>,
    pub congestion_level: Option<u8>,
    pub occupancy_status: Option<u8>,
    pub occupancy_percentage: Option<u8>,
}

pub fn convert_to_output(input: &AspenisedVehiclePosition) -> AspenisedVehiclePositionOutput {
    let trip_new = match &input.trip {
        Some(trip) => Some(AspenisedVehicleTripInfoOutput {
            trip_id: trip.trip_id.clone(),
            trip_headsign: trip.trip_headsign.clone(),
            route_id: trip.route_id.clone(),
            trip_short_name: trip.trip_short_name.clone(),
            direction_id: trip.direction_id,
            start_time: trip.start_time.clone(),
            start_date: trip.start_date.map(|x| x.format("%Y%m%d").to_string()),
            schedule_relationship: trip.schedule_relationship.as_ref().map(|x| x.into()),
            delay: trip.delay,
        }),
        None => None,
    };

    AspenisedVehiclePositionOutput {
        trip: trip_new,
        vehicle: input.vehicle.clone(),
        position: input.position.clone(),
        timestamp: input.timestamp,
        route_type: input.route_type,
        current_stop_sequence: input.current_stop_sequence,
        current_status: input.current_status,
        congestion_level: input.congestion_level,
        occupancy_status: input.occupancy_status,
        occupancy_percentage: input.occupancy_percentage,
    }
}

pub fn category_of_route_type(route_type: i16) -> CategoryOfRealtimeVehicleData {
    match MapLayerCategory::from_route_type(route_type) {
        MapLayerCategory::Metro => CategoryOfRealtimeVehicleData::Metro,
        MapLayerCategory::Bus => CategoryOfRealtimeVehicleData::Bus,
        MapLayerCategory::Coach => CategoryOfRealtimeVehicleData::Coach,
        MapLayerCategory::Rail => CategoryOfRealtimeVehicleData::Rail,
        MapLayerCategory::Other => CategoryOfRealtimeVehicleData::Other,
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ChateauAskParamsV2 {
    pub category_params: CategoryAskParamsV2,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct CategoryAskParamsV2 {
    pub bus: Option<SubCategoryAskParamsV2>,
    pub coach: Option<SubCategoryAskParamsV2>,
    pub metro: Option<SubCategoryAskParamsV2>,
    pub rail: Option<SubCategoryAskParamsV2>,
    pub other: Option<SubCategoryAskParamsV2>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct SubCategoryAskParamsV2 {
    pub last_updated_time_ms: u64,
    pub prev_user_min_x: Option<u32>,
    pub prev_user_max_x: Option<u32>,
    pub prev_user_min_y: Option<u32>,
    pub prev_user_max_y: Option<u32>,
    pub z_level: Option<u8>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct BoundsInputV3 {
    pub level5: BoundsInputPerLevel,
    pub level7: BoundsInputPerLevel,
    pub level8: BoundsInputPerLevel,
    pub level12: BoundsInputPerLevel,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct BoundsInputPerLevel {
    pub min_x: u32,
    pub max_x: u32,
    pub min_y: u32,
    pub max_y: u32,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct BulkFetchParamsV3 {
    pub chateaus: BTreeMap<String, ChateauAskParamsV2>,
    pub categories: Vec<String>,
    pub bounds_input: BoundsInputV3,
}

#[derive(Serialize, Deserialize)]
pub struct BulkFetchResponseV2 {
    pub chateaus: BTreeMap<String, EachChateauResponseV2>,
}

#[derive(Serialize, Deserialize)]
pub struct EachChateauResponseV2 {
    pub categories: Option<PositionDataCategoryV2>,
    /// Incremental upserts keyed by route ID; null invalidates an unavailable route.
    /// Absent/empty means no changes. Only populated for opted-in WebSocket clients.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub route_metadata: BTreeMap<String, Option<Arc<MapRouteMetadata>>>,
}

/// Compact rendering metadata, with field names matching Birch's route records.
/// The route ID is the map key, scoped to the enclosing chateau.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MapRouteMetadata {
    pub short_name: Option<String>,
    pub long_name: Option<String>,
    pub color: Option<String>,
    pub text_color: Option<String>,
    pub route_type: i16,
}

impl From<&AspenisedVehicleRouteCache> for MapRouteMetadata {
    fn from(route: &AspenisedVehicleRouteCache) -> Self {
        Self {
            short_name: route.route_short_name.clone(),
            long_name: route.route_long_name.clone(),
            color: route.route_colour.clone(),
            text_color: route.route_text_colour.clone(),
            route_type: route.route_type,
        }
    }
}

#[derive(Serialize, Deserialize, Default)]
pub struct PositionDataCategoryV2 {
    pub metro: Option<EachCategoryPayloadV2>,
    pub bus: Option<EachCategoryPayloadV2>,
    pub coach: Option<EachCategoryPayloadV2>,
    pub rail: Option<EachCategoryPayloadV2>,
    pub other: Option<EachCategoryPayloadV2>,
}

#[derive(Serialize, Deserialize)]
pub struct EachCategoryPayloadV2 {
    pub vehicle_positions:
        Option<BTreeMap<u32, BTreeMap<u32, BTreeMap<String, AspenisedVehiclePositionOutput>>>>,
    pub last_updated_time_ms: u64,
    pub replaces_all: bool,
    pub z_level: u8,
    pub list_of_agency_ids: Option<Vec<String>>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PrecomputedCategoryTiles {
    pub tiles: BTreeMap<u32, BTreeMap<u32, BTreeMap<String, AspenisedVehiclePositionOutput>>>,
    pub raw_vehicles: Vec<AspenisedVehiclePositionOutput>,
    pub agency_ids: Option<Vec<String>>,
}

// Spruce owns the shared route lookup. Aspen's optional route cache is not
// authoritative for rendering (and may be absent/empty on newer deployments).
const ROUTE_METADATA_REFRESH: Duration = Duration::from_secs(30);
const ROUTE_METADATA_RETRY: Duration = Duration::from_secs(5);
const ROUTE_METADATA_TIMEOUT: Duration = Duration::from_millis(1000);

type RouteRows = AHashMap<String, AspenisedVehicleRouteCache>;

#[derive(Clone)]
pub(crate) struct RouteMetadataLookup {
    requested_ids: BTreeSet<String>,
    routes: Option<Arc<RouteRows>>,
    revision: Option<u64>,
    refresh_after: Instant,
}

fn vehicle_route_ids(response: &GetVehicleLocationsResponse) -> BTreeSet<String> {
    response
        .vehicle_positions
        .values()
        .filter_map(|v| v.trip.as_ref()?.route_id.as_ref())
        .filter(|id| !id.is_empty())
        .cloned()
        .collect()
}

impl RouteMetadataLookup {
    fn successful(requested_ids: BTreeSet<String>, routes: RouteRows) -> Self {
        let ordered: BTreeMap<_, _> = routes.iter().collect();
        let mut hasher = DefaultHasher::new();
        ordered.hash(&mut hasher);
        Self {
            requested_ids,
            routes: Some(Arc::new(routes)),
            revision: Some(hasher.finish()),
            refresh_after: Instant::now() + ROUTE_METADATA_REFRESH,
        }
    }

    fn failed(requested_ids: BTreeSet<String>, previous: Option<&Self>) -> Self {
        Self {
            requested_ids,
            routes: previous.and_then(|p| p.routes.clone()),
            revision: previous.and_then(|p| p.revision),
            refresh_after: Instant::now() + ROUTE_METADATA_RETRY,
        }
    }

    fn reusable(&self, requested_ids: &BTreeSet<String>, now: Instant) -> bool {
        &self.requested_ids == requested_ids && now < self.refresh_after
    }
}

// Only the seven small rendering/agency fields are selected. Query the
// physical route table directly; no compatibility views or trip/shape joins.
async fn load_route_metadata(
    pool: &CatenaryPostgresPool,
    chateau_id: &str,
    requested_ids: &BTreeSet<String>,
) -> Result<RouteRows, Box<dyn std::error::Error + Send + Sync>> {
    use catenary::schema::gtfs::routes::dsl as r;
    if requested_ids.is_empty() {
        return Ok(AHashMap::new());
    }
    let mut conn = pool.get().await?;
    let ids: Vec<&str> = requested_ids.iter().map(String::as_str).collect();
    let rows = r::routes
        .filter(r::chateau.eq(chateau_id))
        .filter(r::route_id.eq_any(ids))
        // The wire identity is (chateau, route_id). In the rare case of
        // duplicate static rows, choose deterministically rather than
        // oscillating across query executions.
        .order((
            r::route_id.asc(),
            r::onestop_feed_id.asc(),
            r::attempt_id.desc(),
        ))
        .select((
            r::route_id,
            r::short_name,
            r::long_name,
            r::color,
            r::text_color,
            r::route_type,
            r::agency_id,
        ))
        .load::<(
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            i16,
            Option<String>,
        )>(&mut *conn)
        .await?;
    let mut result = AHashMap::with_capacity(requested_ids.len());
    for (id, short_name, long_name, color, text_color, route_type, agency_id) in rows {
        let short_name = catenary::national_rail_labels::map_short_name(
            chateau_id,
            i32::from(route_type),
            agency_id.as_deref(),
            Some(id.as_str()),
            short_name,
        );
        result.entry(id).or_insert(AspenisedVehicleRouteCache {
            route_short_name: short_name,
            route_long_name: long_name,
            route_colour: color,
            route_text_colour: text_color,
            route_type,
            route_desc: None,
            agency_id,
        });
    }
    Ok(result)
}

async fn hydrate_chateau_map(
    pool: &CatenaryPostgresPool,
    chateau_id: &str,
    response: &GetVehicleLocationsResponse,
    previous: Option<&PrecomputedChateauMap>,
) -> Arc<PrecomputedChateauMap> {
    let ids = vehicle_route_ids(response);
    let old_lookup = previous.and_then(|p| p.route_lookup.as_ref());
    let lookup = if let Some(old) = old_lookup.filter(|old| old.reusable(&ids, Instant::now())) {
        old.clone()
    } else {
        match tokio::time::timeout(
            ROUTE_METADATA_TIMEOUT,
            load_route_metadata(pool, chateau_id, &ids),
        )
        .await
        {
            Ok(Ok(routes)) => RouteMetadataLookup::successful(ids, routes),
            Ok(Err(err)) => {
                log::warn!("Spruce route metadata lookup failed for {chateau_id}: {err}");
                RouteMetadataLookup::failed(ids, old_lookup)
            }
            Err(_) => {
                log::warn!("Spruce route metadata lookup timed out for {chateau_id}");
                RouteMetadataLookup::failed(ids, old_lookup)
            }
        }
    };
    Arc::new(precompute_chateau_map(response, lookup))
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PrecomputedChateauMap {
    pub last_updated_time_ms: u64,
    pub route_metadata_revision: Option<u64>,
    pub route_metadata: Option<AHashMap<String, Arc<MapRouteMetadata>>>,
    #[serde(skip)]
    route_lookup: Option<RouteMetadataLookup>,
    pub metro: PrecomputedCategoryTiles,
    pub bus: PrecomputedCategoryTiles,
    pub coach: PrecomputedCategoryTiles,
    pub rail: PrecomputedCategoryTiles,
    pub other: PrecomputedCategoryTiles,
}

pub(crate) fn precompute_chateau_map(
    response: &GetVehicleLocationsResponse,
    lookup: RouteMetadataLookup,
) -> PrecomputedChateauMap {
    let mut metro_tiles = BTreeMap::new();
    let mut bus_tiles = BTreeMap::new();
    let mut rail_tiles = BTreeMap::new();
    let mut other_tiles = BTreeMap::new();
    let mut coach_tiles = BTreeMap::new();

    let mut metro_raw = Vec::new();
    let mut bus_raw = Vec::new();
    let mut rail_raw = Vec::new();
    let mut other_raw = Vec::new();
    let mut coach_raw = Vec::new();

    for (vehicle_id, vehicle_position) in &response.vehicle_positions {
        let route_type = vehicle_position.route_type;
        let category = Some(category_of_route_type(route_type));

        if let Some(cat) = category {
            let zoom = match cat {
                CategoryOfRealtimeVehicleData::Metro | CategoryOfRealtimeVehicleData::Coach => 8,
                CategoryOfRealtimeVehicleData::Rail => 7,
                CategoryOfRealtimeVehicleData::Bus => 12,
                CategoryOfRealtimeVehicleData::Other => 5,
            };

            if let Some(pos) = &vehicle_position.position {
                if pos.latitude != 0.0 && pos.longitude != 0.0 {
                    let (x, y) =
                        slippy_map_tiles::lat_lon_to_tile(pos.latitude, pos.longitude, zoom);
                    let output = convert_to_output(vehicle_position);

                    match cat {
                        CategoryOfRealtimeVehicleData::Metro => {
                            metro_raw.push(output.clone());
                            metro_tiles
                                .entry(x)
                                .or_insert_with(BTreeMap::new)
                                .entry(y)
                                .or_insert_with(BTreeMap::new)
                                .insert(vehicle_id.clone(), output);
                        }
                        CategoryOfRealtimeVehicleData::Bus => {
                            bus_raw.push(output.clone());
                            bus_tiles
                                .entry(x)
                                .or_insert_with(BTreeMap::new)
                                .entry(y)
                                .or_insert_with(BTreeMap::new)
                                .insert(vehicle_id.clone(), output);
                        }
                        CategoryOfRealtimeVehicleData::Coach => {
                            coach_raw.push(output.clone());
                            coach_tiles
                                .entry(x)
                                .or_insert_with(BTreeMap::new)
                                .entry(y)
                                .or_insert_with(BTreeMap::new)
                                .insert(vehicle_id.clone(), output);
                        }
                        CategoryOfRealtimeVehicleData::Rail => {
                            rail_raw.push(output.clone());
                            rail_tiles
                                .entry(x)
                                .or_insert_with(BTreeMap::new)
                                .entry(y)
                                .or_insert_with(BTreeMap::new)
                                .insert(vehicle_id.clone(), output);
                        }
                        CategoryOfRealtimeVehicleData::Other => {
                            other_raw.push(output.clone());
                            other_tiles
                                .entry(x)
                                .or_insert_with(BTreeMap::new)
                                .entry(y)
                                .or_insert_with(BTreeMap::new)
                                .insert(vehicle_id.clone(), output);
                        }
                    };
                }
            }
        }
    }

    let get_agencies = |layer: MapLayerCategory| -> Option<Vec<String>> {
        lookup.routes.as_ref().map(|cache| {
            cache
                .values()
                .filter_map(|route_cache| {
                    if layer.contains(route_cache.route_type) {
                        route_cache.agency_id.clone()
                    } else {
                        None
                    }
                })
                .collect::<BTreeSet<String>>()
                .into_iter()
                .collect()
        })
    };

    let route_metadata = lookup.routes.as_ref().map(|routes| {
        routes
            .iter()
            .map(|(id, route)| (id.clone(), Arc::new(MapRouteMetadata::from(route))))
            .collect()
    });

    PrecomputedChateauMap {
        last_updated_time_ms: response.last_updated_time_ms,
        route_metadata_revision: lookup.revision,
        route_metadata,
        metro: PrecomputedCategoryTiles {
            tiles: metro_tiles,
            raw_vehicles: metro_raw,
            agency_ids: get_agencies(MapLayerCategory::Metro),
        },
        bus: PrecomputedCategoryTiles {
            tiles: bus_tiles,
            raw_vehicles: bus_raw,
            agency_ids: get_agencies(MapLayerCategory::Bus),
        },
        coach: PrecomputedCategoryTiles {
            tiles: coach_tiles,
            raw_vehicles: coach_raw,
            agency_ids: get_agencies(MapLayerCategory::Coach),
        },
        rail: PrecomputedCategoryTiles {
            tiles: rail_tiles,
            raw_vehicles: rail_raw,
            agency_ids: get_agencies(MapLayerCategory::Rail),
        },
        other: PrecomputedCategoryTiles {
            tiles: other_tiles,
            raw_vehicles: other_raw,
            agency_ids: get_agencies(MapLayerCategory::Other),
        },
        route_lookup: Some(lookup),
    }
}

// Messages

#[derive(Message, Clone)]
#[rtype(result = "()")]
pub struct ChateauUpdate {
    pub chateau_id: String,
    pub response: Arc<PrecomputedChateauMap>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Subscribe {
    pub chateau_id: String,
    pub recipient: Recipient<ChateauUpdate>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct Unsubscribe {
    pub chateau_id: String,
    pub recipient: Recipient<ChateauUpdate>,
}

#[derive(Message)]
#[rtype(result = "()")]
pub struct FetchResultMsg(pub String, pub Option<Arc<PrecomputedChateauMap>>);

#[derive(Message)]
#[rtype(result = "()")]
pub struct FetchChateauNow(pub String);

// Coordinator Actor
pub struct BulkFetchCoordinator {
    subscribers: HashMap<String, HashSet<Recipient<ChateauUpdate>>>,
    // chateau_id -> (last_response, last_success_time)
    cache: HashMap<String, (Arc<PrecomputedChateauMap>, Instant)>,
    in_progress_fetches: HashMap<String, Instant>,
    active_chateaus: Arc<RwLock<HashSet<String>>>,
    aspen_endpoint_cache: Arc<RwLock<HashMap<String, (std::net::SocketAddr, Instant)>>>,
    aspen_chateau_cache:
        std::sync::Arc<catenary::etcd_cache::EtcdCache<catenary::aspen::lib::ChateauMetadataEtcd>>,
    aspen_client_manager: Arc<AspenClientManager>,
    postgres_pool: Arc<CatenaryPostgresPool>,
}

#[derive(Clone)]
pub struct BulkFetchCoordinatorPool {
    shards: Arc<Vec<Addr<BulkFetchCoordinator>>>,
}

impl BulkFetchCoordinatorPool {
    pub fn new(shards: Vec<Addr<BulkFetchCoordinator>>) -> Self {
        assert!(
            !shards.is_empty(),
            "BulkFetchCoordinatorPool must have at least one shard"
        );

        Self {
            shards: Arc::new(shards),
        }
    }

    pub fn for_chateau(&self, chateau_id: &str) -> Addr<BulkFetchCoordinator> {
        let mut hasher = DefaultHasher::new();
        chateau_id.hash(&mut hasher);
        let shard_index = (hasher.finish() as usize) % self.shards.len();

        self.shards[shard_index].clone()
    }

    pub fn len(&self) -> usize {
        self.shards.len()
    }
}

fn is_chateau_active(active_chateaus: &Arc<RwLock<HashSet<String>>>, chateau_id: &str) -> bool {
    active_chateaus
        .read()
        .map(|active| active.contains(chateau_id))
        .unwrap_or(false)
}

impl BulkFetchCoordinator {
    pub fn new(
        aspen_chateau_cache: std::sync::Arc<
            catenary::etcd_cache::EtcdCache<catenary::aspen::lib::ChateauMetadataEtcd>,
        >,
        aspen_client_manager: Arc<AspenClientManager>,
        postgres_pool: Arc<CatenaryPostgresPool>,
    ) -> Self {
        Self {
            subscribers: HashMap::new(),
            cache: HashMap::new(),
            in_progress_fetches: HashMap::new(),
            active_chateaus: Arc::new(RwLock::new(HashSet::new())),
            aspen_endpoint_cache: Arc::new(RwLock::new(HashMap::new())),
            aspen_chateau_cache,
            aspen_client_manager,
            postgres_pool,
        }
    }

    fn fetch_cycle(&mut self, ctx: &mut Context<Self>) {
        if self.subscribers.is_empty() {
            return;
        }

        let now = Instant::now();
        let timeout = Duration::from_secs(10);
        let mut chateaus_to_fetch = Vec::new();

        for chateau_id in self.subscribers.keys() {
            if let Some(started) = self.in_progress_fetches.get(chateau_id) {
                if started.elapsed() < timeout {
                    continue;
                }
            }

            self.in_progress_fetches.insert(chateau_id.clone(), now);
            let previous = self.cache.get(chateau_id).map(|(data, _)| Arc::clone(data));
            // A stationary vehicle must still receive newly available or
            // changed colours. Bypass the timestamp shortcut when metadata
            // needs a refresh or retry.
            let cached_last_updated_time_ms = previous
                .as_ref()
                .filter(|data| {
                    data.route_lookup
                        .as_ref()
                        .is_some_and(|lookup| now < lookup.refresh_after)
                })
                .map(|data| data.last_updated_time_ms);
            chateaus_to_fetch.push((chateau_id.clone(), cached_last_updated_time_ms, previous));
        }

        if chateaus_to_fetch.is_empty() {
            return;
        }

        let active_chateaus = self.active_chateaus.clone();
        let aspen_endpoint_cache = self.aspen_endpoint_cache.clone();
        let aspen_chateau_cache = self.aspen_chateau_cache.clone();
        let aspen_manager = self.aspen_client_manager.clone();
        let postgres_pool = self.postgres_pool.clone();

        let fut = async move {
            let tasks = chateaus_to_fetch.into_iter().map(
                move |(chateau_id, cached_last_updated_time_ms, previous)| {
                    let postgres_pool = postgres_pool.clone();
                    let aspen_chateau_cache = aspen_chateau_cache.clone();
                    let aspen_manager = aspen_manager.clone();
                    let active_chateaus = active_chateaus.clone();
                    let aspen_endpoint_cache = aspen_endpoint_cache.clone();

                    async move {
                        if !is_chateau_active(&active_chateaus, &chateau_id) {
                            return FetchResultMsg(chateau_id, None);
                        }

                        let mut cached_socket: Option<std::net::SocketAddr> = None;
                        if let Ok(cache_read) = aspen_endpoint_cache.read() {
                            if let Some((socket, time)) = cache_read.get(&chateau_id) {
                                if time.elapsed() < Duration::from_secs(300) {
                                    cached_socket = Some(socket.clone());
                                }
                            }
                        }

                        let socket_to_use = if let Some(socket) = cached_socket.clone() {
                            socket
                        } else {
                            let socket_opt = aspen_chateau_cache
                                .get(&chateau_id)
                                .map(|metadata| metadata.socket);
                            if let Some(socket) = socket_opt {
                                if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                                    cache_write.insert(
                                        chateau_id.clone(),
                                        (socket.clone(), Instant::now()),
                                    );
                                }
                                socket
                            } else {
                                println!("DEBUG: No assigned node for {}", chateau_id);
                                return FetchResultMsg(chateau_id, None);
                            }
                        };

                        let mut aspen_client =
                            aspen_manager.get_client(socket_to_use.clone()).await;

                        if aspen_client.is_none() {
                            println!(
                                "DEBUG: Aspen client missing for {}, connecting...",
                                chateau_id
                            );

                            if let Ok(new_client) =
                                catenary::aspen::lib::spawn_aspen_client_from_ip(&socket_to_use)
                                    .await
                            {
                                aspen_manager
                                    .insert_client(socket_to_use.clone(), new_client.clone())
                                    .await;

                                aspen_client = Some(new_client);
                            } else {
                                println!("DEBUG: Failed to spawn aspen client for {}", chateau_id);
                                if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                                    cache_write.remove(&chateau_id);
                                }
                            }
                        }

                        if let Some(mut client) = aspen_client {
                            let timeout_duration = Duration::from_secs(2);

                            if !is_chateau_active(&active_chateaus, &chateau_id) {
                                return FetchResultMsg(chateau_id, None);
                            }

                            let mut skipped_preflight = false;
                            let mut remote_last_updated_time_ms = None;
                            if cached_last_updated_time_ms.is_none() {
                                skipped_preflight = true;
                            } else {
                                let last_updated_response = tokio::time::timeout(
                                    timeout_duration,
                                    client.last_updated_time_ms_for_chateau(
                                        context::current(),
                                        chateau_id.clone(),
                                    ),
                                )
                                .await;

                                let remote_val = match last_updated_response {
                                    Ok(Ok(value)) => value,
                                    Ok(Err(e)) => {
                                        if let Ok(new_client) =
                                            catenary::aspen::lib::spawn_aspen_client_from_ip(
                                                &socket_to_use,
                                            )
                                            .await
                                        {
                                            aspen_manager
                                                .insert_client(
                                                    socket_to_use.clone(),
                                                    new_client.clone(),
                                                )
                                                .await;
                                            client = new_client;
                                            match tokio::time::timeout(
                                                timeout_duration,
                                                client.last_updated_time_ms_for_chateau(
                                                    tarpc::context::current(),
                                                    chateau_id.clone(),
                                                ),
                                            )
                                            .await
                                            {
                                                Ok(Ok(value)) => value,
                                                _ => {
                                                    if let Ok(mut cache_write) =
                                                        aspen_endpoint_cache.write()
                                                    {
                                                        cache_write.remove(&chateau_id);
                                                    }
                                                    return FetchResultMsg(chateau_id, None);
                                                }
                                            }
                                        } else {
                                            if let Ok(mut cache_write) =
                                                aspen_endpoint_cache.write()
                                            {
                                                cache_write.remove(&chateau_id);
                                            }
                                            return FetchResultMsg(chateau_id, None);
                                        }
                                    }
                                    Err(_) => {
                                        if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                                            cache_write.remove(&chateau_id);
                                        }
                                        return FetchResultMsg(chateau_id, None);
                                    }
                                };
                                remote_last_updated_time_ms = remote_val;
                            }

                            if !skipped_preflight {
                                let Some(remote_last_updated_time_ms) = remote_last_updated_time_ms
                                else {
                                    return FetchResultMsg(chateau_id, None);
                                };
                                if cached_last_updated_time_ms == Some(remote_last_updated_time_ms)
                                {
                                    return FetchResultMsg(chateau_id, None);
                                }
                            }

                            if !is_chateau_active(&active_chateaus, &chateau_id) {
                                return FetchResultMsg(chateau_id, None);
                            }

                            let response = tokio::time::timeout(
                                timeout_duration,
                                client.get_vehicle_locations(
                                    context::current(),
                                    chateau_id.clone(),
                                    None,
                                    None,
                                ),
                            )
                            .await;

                            match response {
                                Ok(Ok(Some(data))) => {
                                    let hydrated = hydrate_chateau_map(
                                        &postgres_pool,
                                        &chateau_id,
                                        &data,
                                        previous.as_deref(),
                                    )
                                    .await;
                                    return FetchResultMsg(chateau_id, Some(hydrated));
                                }
                                Ok(Ok(None)) => {
                                    //println!("DEBUG: Response Ok(None) for {}", chateau_id);
                                    return FetchResultMsg(chateau_id, None);
                                }
                                Ok(Err(e)) => {
                                    println!("DEBUG: RPC failed for {}: {:?}", chateau_id, e);
                                    if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                                        cache_write.remove(&chateau_id);
                                    }
                                }
                                Err(_) => {
                                    println!("DEBUG: Timeout fetching data for {}", chateau_id);
                                }
                            }

                            if !is_chateau_active(&active_chateaus, &chateau_id) {
                                return FetchResultMsg(chateau_id, None);
                            }

                            if let Ok(new_client) =
                                catenary::aspen::lib::spawn_aspen_client_from_ip(&socket_to_use)
                                    .await
                            {
                                aspen_manager
                                    .insert_client(socket_to_use.clone(), new_client.clone())
                                    .await;

                                println!("DEBUG: Reconnected to {}, retrying...", chateau_id);

                                let response_retry = tokio::time::timeout(
                                    timeout_duration,
                                    new_client.get_vehicle_locations(
                                        context::current(),
                                        chateau_id.clone(),
                                        None,
                                        None,
                                    ),
                                )
                                .await;

                                if let Ok(Ok(Some(data))) = response_retry {
                                    println!("DEBUG: Retry success for {}", chateau_id);
                                    let hydrated = hydrate_chateau_map(
                                        &postgres_pool,
                                        &chateau_id,
                                        &data,
                                        previous.as_deref(),
                                    )
                                    .await;
                                    return FetchResultMsg(chateau_id, Some(hydrated));
                                } else {
                                    println!("DEBUG: Retry failed for {}", chateau_id);
                                    if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                                        cache_write.remove(&chateau_id);
                                    }
                                }
                            }
                        }

                        FetchResultMsg(chateau_id, None)
                    }
                },
            );

            let stream = futures::stream::iter(tasks).buffer_unordered(10);
            stream.right_stream::<futures::stream::Pending<FetchResultMsg>>()
        };

        ctx.spawn(actix::fut::wrap_future(fut).map(
            |stream, _actor: &mut BulkFetchCoordinator, ctx: &mut Context<Self>| {
                ctx.add_message_stream(stream);
            },
        ));
    }
}

impl Actor for BulkFetchCoordinator {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        ctx.run_interval(Duration::from_millis(1000), |act, ctx| {
            act.fetch_cycle(ctx);
        });
    }
}

impl Handler<Subscribe> for BulkFetchCoordinator {
    type Result = ();

    fn handle(&mut self, msg: Subscribe, ctx: &mut Self::Context) {
        let subs = self.subscribers.entry(msg.chateau_id.clone()).or_default();
        subs.insert(msg.recipient.clone());

        if let Ok(mut active) = self.active_chateaus.write() {
            active.insert(msg.chateau_id.clone());
        }

        if let Some((data, _)) = self.cache.get(&msg.chateau_id) {
            msg.recipient.do_send(ChateauUpdate {
                chateau_id: msg.chateau_id,
                response: data.clone(),
            });
        } else {
            ctx.notify(FetchChateauNow(msg.chateau_id));
        }
    }
}

impl Handler<Unsubscribe> for BulkFetchCoordinator {
    type Result = ();

    fn handle(&mut self, msg: Unsubscribe, _: &mut Self::Context) {
        if let Some(subs) = self.subscribers.get_mut(&msg.chateau_id) {
            subs.remove(&msg.recipient);

            if subs.is_empty() {
                self.subscribers.remove(&msg.chateau_id);

                if let Ok(mut active) = self.active_chateaus.write() {
                    active.remove(&msg.chateau_id);
                }

                self.cache.remove(&msg.chateau_id);
            }
        }
    }
}

impl Handler<FetchResultMsg> for BulkFetchCoordinator {
    type Result = ();

    fn handle(&mut self, msg: FetchResultMsg, _: &mut Self::Context) {
        let FetchResultMsg(chateau_id, data_opt) = msg;
        self.in_progress_fetches.remove(&chateau_id);

        if let Some(data_arc) = data_opt {
            if !self.subscribers.contains_key(&chateau_id) {
                return;
            }

            let is_new = if let Some((old_data, _)) = self.cache.get(&chateau_id) {
                old_data.last_updated_time_ms != data_arc.last_updated_time_ms
                    || old_data.route_metadata_revision != data_arc.route_metadata_revision
            } else {
                true
            };

            // Retain a successful unchanged refresh (or retry deadline)
            // without resending positions or metadata to clients.
            self.cache
                .insert(chateau_id.clone(), (data_arc.clone(), Instant::now()));

            if is_new {
                if let Some(subs) = self.subscribers.get(&chateau_id) {
                    for recipient in subs {
                        recipient.do_send(ChateauUpdate {
                            chateau_id: chateau_id.clone(),
                            response: data_arc.clone(),
                        });
                    }
                }
            }
        }
    }
}

impl Handler<FetchChateauNow> for BulkFetchCoordinator {
    type Result = ();

    fn handle(&mut self, msg: FetchChateauNow, ctx: &mut Self::Context) {
        let chateau_id = msg.0;
        if self.in_progress_fetches.contains_key(&chateau_id) {
            return;
        }

        self.in_progress_fetches
            .insert(chateau_id.clone(), Instant::now());

        let active_chateaus = self.active_chateaus.clone();
        let aspen_endpoint_cache = self.aspen_endpoint_cache.clone();
        let aspen_chateau_cache = self.aspen_chateau_cache.clone();
        let aspen_manager = self.aspen_client_manager.clone();
        let postgres_pool = self.postgres_pool.clone();

        let fut = async move {
            if !is_chateau_active(&active_chateaus, &chateau_id) {
                return FetchResultMsg(chateau_id, None);
            }

            let mut cached_socket: Option<std::net::SocketAddr> = None;
            if let Ok(cache_read) = aspen_endpoint_cache.read() {
                if let Some((socket, time)) = cache_read.get(&chateau_id) {
                    if time.elapsed() < Duration::from_secs(300) {
                        cached_socket = Some(socket.clone());
                    }
                }
            }

            let socket_to_use = if let Some(socket) = cached_socket.clone() {
                socket
            } else {
                let socket_opt = aspen_chateau_cache
                    .get(&chateau_id)
                    .map(|metadata| metadata.socket);
                if let Some(socket) = socket_opt {
                    if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                        cache_write.insert(chateau_id.clone(), (socket.clone(), Instant::now()));
                    }
                    socket
                } else {
                    println!("DEBUG: No assigned node for {}", chateau_id);
                    return FetchResultMsg(chateau_id, None);
                }
            };

            let mut aspen_client = aspen_manager.get_client(socket_to_use.clone()).await;

            if aspen_client.is_none() {
                if let Ok(new_client) =
                    catenary::aspen::lib::spawn_aspen_client_from_ip(&socket_to_use).await
                {
                    aspen_manager
                        .insert_client(socket_to_use.clone(), new_client.clone())
                        .await;
                    aspen_client = Some(new_client);
                } else {
                    if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                        cache_write.remove(&chateau_id);
                    }
                }
            }

            if let Some(mut client) = aspen_client {
                let timeout_duration = Duration::from_secs(2);

                if !is_chateau_active(&active_chateaus, &chateau_id) {
                    return FetchResultMsg(chateau_id, None);
                }

                // Cold cache! Skip last_updated check!

                let response = tokio::time::timeout(
                    timeout_duration,
                    client.get_vehicle_locations(
                        tarpc::context::current(),
                        chateau_id.clone(),
                        None,
                        None,
                    ),
                )
                .await;

                match response {
                    Ok(Ok(Some(data))) => {
                        let hydrated =
                            hydrate_chateau_map(&postgres_pool, &chateau_id, &data, None).await;
                        return FetchResultMsg(chateau_id, Some(hydrated));
                    }
                    Ok(Ok(None)) => {
                        return FetchResultMsg(chateau_id, None);
                    }
                    Ok(Err(e)) => {
                        if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                            cache_write.remove(&chateau_id);
                        }
                    }
                    Err(_) => {}
                }

                if !is_chateau_active(&active_chateaus, &chateau_id) {
                    return FetchResultMsg(chateau_id, None);
                }

                if let Ok(new_client) =
                    catenary::aspen::lib::spawn_aspen_client_from_ip(&socket_to_use).await
                {
                    aspen_manager
                        .insert_client(socket_to_use.clone(), new_client.clone())
                        .await;

                    let response_retry = tokio::time::timeout(
                        timeout_duration,
                        new_client.get_vehicle_locations(
                            tarpc::context::current(),
                            chateau_id.clone(),
                            None,
                            None,
                        ),
                    )
                    .await;

                    if let Ok(Ok(Some(data))) = response_retry {
                        let hydrated =
                            hydrate_chateau_map(&postgres_pool, &chateau_id, &data, None).await;
                        return FetchResultMsg(chateau_id, Some(hydrated));
                    } else {
                        if let Ok(mut cache_write) = aspen_endpoint_cache.write() {
                            cache_write.remove(&chateau_id);
                        }
                    }
                }
            }
            FetchResultMsg(chateau_id, None)
        };

        ctx.spawn(actix::fut::wrap_future(fut).map(
            |res, actor: &mut BulkFetchCoordinator, ctx| {
                actor.handle(res, ctx);
            },
        ));
    }
}

#[cfg(test)]
pub(crate) mod route_metadata_lookup_tests {
    use super::*;

    pub(crate) fn response() -> GetVehicleLocationsResponse {
        let vehicle: AspenisedVehiclePosition = serde_json::from_value(serde_json::json!({
            "trip": {"trip_id": "t", "route_id": "canonical"},
            "position": {"latitude": 34.0, "longitude": -118.0},
            "route_type": 3
        }))
        .unwrap();
        GetVehicleLocationsResponse {
            vehicle_positions: AHashMap::from([("v".to_owned(), vehicle)]),
            vehicle_route_cache: None,
            hash_of_routes: 0,
            last_updated_time_ms: 1000,
        }
    }

    pub(crate) fn lookup(
        response: &GetVehicleLocationsResponse,
        color: Option<&str>,
    ) -> RouteMetadataLookup {
        let mut routes = AHashMap::new();
        if let Some(color) = color {
            routes.insert(
                "canonical".to_owned(),
                AspenisedVehicleRouteCache {
                    route_short_name: Some("42".into()),
                    route_long_name: Some("Downtown".into()),
                    route_colour: Some(color.into()),
                    route_text_colour: Some("ffffff".into()),
                    route_type: 3,
                    route_desc: None,
                    agency_id: Some("agency".into()),
                },
            );
        }
        RouteMetadataLookup::successful(vehicle_route_ids(response), routes)
    }

    #[test]
    fn postgres_metadata_works_without_aspen_route_cache() {
        let response = response();
        assert!(response.vehicle_route_cache.is_none());
        assert_eq!(
            vehicle_route_ids(&response),
            BTreeSet::from(["canonical".to_owned()])
        );
        let map = precompute_chateau_map(&response, lookup(&response, Some("ff6600")));
        let style = &map.route_metadata.as_ref().unwrap()["canonical"];
        assert_eq!(style.color.as_deref(), Some("ff6600"));
        assert_eq!(style.text_color.as_deref(), Some("ffffff"));
        assert_eq!(map.bus.agency_ids, Some(vec!["agency".into()]));
    }

    #[test]
    fn refresh_tracks_route_sets_and_actual_colors() {
        let response = response();
        let orange = lookup(&response, Some("ff6600"));
        let blue = lookup(&response, Some("0000ff"));
        assert_ne!(orange.revision, blue.revision);
        assert_eq!(orange.revision, lookup(&response, Some("ff6600")).revision);
        assert!(orange.reusable(&vehicle_route_ids(&response), Instant::now()));
        assert!(!orange.reusable(&BTreeSet::from(["different".into()]), Instant::now()));
        assert!(!orange.reusable(&vehicle_route_ids(&response), orange.refresh_after));
    }

    #[test]
    fn database_failure_preserves_last_success_and_retries() {
        let response = response();
        let old = lookup(&response, Some("ff6600"));
        let failed = RouteMetadataLookup::failed(vehicle_route_ids(&response), Some(&old));
        assert_eq!(failed.revision, old.revision);
        assert!(Arc::ptr_eq(
            failed.routes.as_ref().unwrap(),
            old.routes.as_ref().unwrap()
        ));
        assert!(failed.refresh_after < old.refresh_after);
        let cold_failure = RouteMetadataLookup::failed(vehicle_route_ids(&response), None);
        assert!(cold_failure.routes.is_none());
        assert!(cold_failure.revision.is_none());
    }
}
