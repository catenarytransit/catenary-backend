use crate::map_coordinator::{
    AspenisedVehiclePositionOutput, BoundsInputV3, BulkFetchCoordinatorPool, BulkFetchResponseV2,
    CategoryOfRealtimeVehicleData, ChateauUpdate, EachCategoryPayloadV2, EachChateauResponseV2,
    MapRouteMetadata, PositionDataCategoryV2, PrecomputedChateauMap, Subscribe, Unsubscribe,
};
use actix::prelude::*;
use actix_web_actors::ws;
use catenary::EtcdConnectionIps;
use catenary::aspen::lib::connection_manager::AspenClientManager;
use catenary::postgres_tools::CatenaryPostgresPool;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(10);
const MAP_UPDATE_COALESCE_INTERVAL: Duration = Duration::from_millis(50);
const MAP_UPDATE_BUILD_CONCURRENCY: usize = 4;

// Track only the last visible route set per subscribed chateau. Arc snapshots
// keep state copies into blocking workers cheap.
type SentRoutes = HashMap<String, Option<Arc<MapRouteMetadata>>>;

#[derive(Clone)]
struct SentRouteMetadata {
    revision: Option<u64>,
    routes: Arc<SentRoutes>,
}

#[derive(Clone)]
pub struct SentMapState {
    timestamp: u64,
    bounds: BoundsInputV3,
    categories: HashSet<String>,
    route_metadata: Option<SentRouteMetadata>,
}

fn route_metadata_delta(
    visible: HashSet<&str>,
    source: &ahash::AHashMap<String, Arc<MapRouteMetadata>>,
    previous: Option<&SentRoutes>,
) -> (SentRoutes, BTreeMap<String, Option<Arc<MapRouteMetadata>>>) {
    let mut next = HashMap::with_capacity(visible.len());
    let mut delta = BTreeMap::new();
    for id in visible {
        let current = source.get(id).cloned();
        // Compare actual rendering fields, not just the feed-wide revision.
        // Null explicitly invalidates unavailable metadata for a visible route.
        if previous.and_then(|routes| routes.get(id)) != Some(&current) {
            delta.insert(id.to_owned(), current.clone());
        }
        next.insert(id.to_owned(), current);
    }
    (next, delta)
}

#[derive(Message)]
#[rtype(result = "()")]
enum MapBuildEvent {
    Built {
        chateau_id: String,
        text: Option<String>,
        new_state: SentMapState,
        generation: u64,
    },
    Finished,
}

use crate::{ClientMessage, MapViewportUpdate, ServerMessage, trajectories};
use futures::StreamExt;

pub struct LiveLocationsWebSocket {
    pub country: String,
    pub pool: Arc<CatenaryPostgresPool>,
    pub aspen_chateau_cache:
        std::sync::Arc<catenary::etcd_cache::EtcdCache<catenary::aspen::lib::ChateauMetadataEtcd>>,
    pub aspen_client_manager: Arc<AspenClientManager>,
    pub hb: Instant,

    // Map related fields
    pub coordinator_pool: Arc<BulkFetchCoordinatorPool>,
    pub client_viewport: Option<MapViewportUpdate>,
    pub subscribed_chateaus: HashSet<String>,
    // ChateauID -> (LastTime, LastBounds, LastCategories)
    pub sent_state: HashMap<String, SentMapState>,
    pub map_update_generation: u64,
    pub pending_map_updates: HashMap<String, Arc<PrecomputedChateauMap>>,
    pub map_build_in_progress: bool,

    pub chateau_rtree: Arc<crate::chateau_rtree::ChateauRTree>,
    pub client_viewport_v2: Option<crate::SubscribeMapV2Params>,

    pub trajectory_subscription: Option<crate::trajectories::ClientTrajectorySubscriptionParams>,
    pub trajectory_request_generation: u64,
    pub last_trajectory_sent_time: Option<Instant>,
}

impl LiveLocationsWebSocket {
    pub fn new(
        pool: Arc<CatenaryPostgresPool>,
        aspen_chateau_cache: std::sync::Arc<
            catenary::etcd_cache::EtcdCache<catenary::aspen::lib::ChateauMetadataEtcd>,
        >,
        aspen_client_manager: Arc<AspenClientManager>,
        coordinator_pool: Arc<BulkFetchCoordinatorPool>,
        chateau_rtree: Arc<crate::chateau_rtree::ChateauRTree>,
        country: String,
    ) -> Self {
        Self {
            country,
            pool,
            aspen_chateau_cache,
            aspen_client_manager,
            hb: Instant::now(),
            coordinator_pool,
            client_viewport: None,
            subscribed_chateaus: HashSet::new(),
            sent_state: HashMap::new(),
            map_update_generation: 0,
            pending_map_updates: HashMap::new(),
            map_build_in_progress: false,
            chateau_rtree,
            client_viewport_v2: None,
            trajectory_subscription: None,
            trajectory_request_generation: 0,
            last_trajectory_sent_time: None,
        }
    }

    fn hb(&self, ctx: &mut ws::WebsocketContext<Self>) {
        ctx.run_interval(HEARTBEAT_INTERVAL, |act, ctx| {
            if Instant::now().duration_since(act.hb) > CLIENT_TIMEOUT {
                ctx.stop();
                return;
            }
            ctx.ping(b"");
        });
    }

    fn start_map_update_coalescer(&self, ctx: &mut ws::WebsocketContext<Self>) {
        ctx.run_interval(MAP_UPDATE_COALESCE_INTERVAL, |act, ctx| {
            if act.map_build_in_progress || act.pending_map_updates.is_empty() {
                return;
            }

            let is_v1 = act.client_viewport.is_some();
            let is_v2 = act.client_viewport_v2.is_some();

            if !is_v1 && !is_v2 {
                return;
            }

            act.map_build_in_progress = true;

            let updates: Vec<(String, Arc<PrecomputedChateauMap>)> =
                act.pending_map_updates.drain().collect();
            let sent_state = act.sent_state.clone();
            let generation = act.map_update_generation;

            let v1_params = act.client_viewport.clone();
            let v2_params = act.client_viewport_v2.clone();

            let build_stream = futures::stream::iter(updates)
                .map(move |(chateau_id, response)| {
                    let state_entry = sent_state.get(&chateau_id).cloned();
                    let v1_params_clone = v1_params.clone();
                    let v2_params_clone = v2_params.clone();

                    async move {
                        match tokio::task::spawn_blocking(move || {
                            if let Some(params) = v1_params_clone {
                                Self::build_map_update_message(
                                    chateau_id,
                                    response,
                                    params,
                                    state_entry,
                                )
                            } else if let Some(params) = v2_params_clone {
                                Self::build_map_update_message_v2(
                                    chateau_id,
                                    response,
                                    params,
                                    state_entry,
                                )
                            } else {
                                None
                            }
                            .map(|(chateau_id, text, new_state)| {
                                MapBuildEvent::Built {
                                    chateau_id,
                                    text,
                                    new_state,
                                    generation,
                                }
                            })
                        })
                        .await
                        {
                            Ok(event) => event,
                            Err(e) => {
                                eprintln!("Failed to build map_update websocket message: {:?}", e);
                                None
                            }
                        }
                    }
                })
                .buffer_unordered(MAP_UPDATE_BUILD_CONCURRENCY)
                .filter_map(|event| async move { event })
                .chain(futures::stream::once(async { MapBuildEvent::Finished }));

            ctx.add_message_stream(build_stream);
        });
    }

    fn update_map_subscriptions(
        &mut self,
        ctx: &mut ws::WebsocketContext<Self>,
        new_chateaus: HashSet<String>,
    ) {
        let removed: Vec<_> = self
            .subscribed_chateaus
            .difference(&new_chateaus)
            .cloned()
            .collect();
        for chateau_id in &removed {
            let coordinator = self.coordinator_pool.for_chateau(chateau_id);
            coordinator.do_send(Unsubscribe {
                chateau_id: chateau_id.clone(),
                recipient: ctx.address().recipient(),
            });
        }

        if let Some(params) = &self.trajectory_subscription {
            let update_timestamp = catenary::time_compat::utc_now().timestamp_millis() as u64;
            let client_ref = params.client_reference.clone();
            for chateau_id in &removed {
                if !crate::trajectories::ALLOWED_CHATEAUX.contains(&chateau_id.as_str()) {
                    continue;
                }
                let msg = ServerMessage::Buffer {
                    timestamp: update_timestamp,
                    client_reference: client_ref.clone(),
                    chateau: chateau_id.clone(),
                    content: vec![],
                    chunk_index: 0,
                    total_chunks: 0,
                };
                if let Ok(text) = serde_json::to_string(&msg) {
                    ctx.text(text);
                }
            }
        }

        let chateaus_changed = self.subscribed_chateaus != new_chateaus;
        // A returning chateau starts with a fresh snapshot. This also bounds
        // per-connection tracking and prevents stale deltas after unsubscribe.
        self.sent_state.retain(|id, _| new_chateaus.contains(id));
        self.pending_map_updates
            .retain(|id, _| new_chateaus.contains(id));
        self.subscribed_chateaus = new_chateaus;

        if chateaus_changed && self.trajectory_subscription.is_some() {
            self.trigger_trajectory_update(ctx);
        }
    }

    fn build_map_update_message(
        chateau_id: String,
        response: Arc<PrecomputedChateauMap>,
        params: MapViewportUpdate,
        sent_state_entry: Option<SentMapState>,
    ) -> Option<(String, Option<String>, SentMapState)> {
        if !params.chateaus.contains(&chateau_id) {
            println!(
                "DEBUG: build_map_update_message dropped chateau {} (not in params.chateaus)",
                chateau_id
            );
            return None;
        }

        let categories_requested = params
            .categories
            .iter()
            .filter_map(|category| match category.as_str() {
                "metro" => Some(CategoryOfRealtimeVehicleData::Metro),
                "bus" => Some(CategoryOfRealtimeVehicleData::Bus),
                "rail" => Some(CategoryOfRealtimeVehicleData::Rail),
                "coach" => Some(CategoryOfRealtimeVehicleData::Coach),
                "other" => Some(CategoryOfRealtimeVehicleData::Other),
                _ => None,
            })
            .collect::<Vec<CategoryOfRealtimeVehicleData>>();

        let mut each_chateau_response = EachChateauResponseV2 {
            categories: Some(PositionDataCategoryV2::default()),
            route_metadata: BTreeMap::new(),
        };

        let last_sent_time = sent_state_entry.as_ref().map_or(0, |state| state.timestamp);
        let last_sent_bounds = sent_state_entry.as_ref().map(|state| &state.bounds);
        let last_sent_categories = sent_state_entry.as_ref().map(|state| &state.categories);
        let categories_sent: HashSet<String> = params.categories.iter().cloned().collect();

        let is_new_feed = response.last_updated_time_ms != last_sent_time;
        let previous_metadata = sent_state_entry
            .as_ref()
            .and_then(|state| state.route_metadata.as_ref());
        let metadata_refresh = params.include_route_metadata
            && (is_new_feed
                || last_sent_bounds != Some(&params.bounds_input)
                || last_sent_categories != Some(&categories_sent)
                || previous_metadata
                    .is_none_or(|sent| sent.revision != response.route_metadata_revision));
        let mut visible_routes = HashSet::<&str>::new();
        let mut has_any_updates = false;

        for category in &categories_requested {
            let category_str = match category {
                CategoryOfRealtimeVehicleData::Metro => "metro",
                CategoryOfRealtimeVehicleData::Bus => "bus",
                CategoryOfRealtimeVehicleData::Rail => "rail",
                CategoryOfRealtimeVehicleData::Coach => "coach",
                CategoryOfRealtimeVehicleData::Other => "other",
            };

            let category_is_new = last_sent_categories
                .as_ref()
                .map_or(true, |c| !c.contains(category_str));

            let zoom = match category {
                CategoryOfRealtimeVehicleData::Metro | CategoryOfRealtimeVehicleData::Coach => 8,
                CategoryOfRealtimeVehicleData::Rail => 7,
                CategoryOfRealtimeVehicleData::Bus => 12,
                CategoryOfRealtimeVehicleData::Other => 5,
            };

            let bounds = match category {
                CategoryOfRealtimeVehicleData::Metro | CategoryOfRealtimeVehicleData::Coach => {
                    &params.bounds_input.level8
                }
                CategoryOfRealtimeVehicleData::Rail => &params.bounds_input.level7,
                CategoryOfRealtimeVehicleData::Bus => &params.bounds_input.level12,
                CategoryOfRealtimeVehicleData::Other => &params.bounds_input.level5,
            };

            let prev_bounds_for_level = last_sent_bounds.as_ref().map(|b| match category {
                CategoryOfRealtimeVehicleData::Metro | CategoryOfRealtimeVehicleData::Coach => {
                    &b.level8
                }
                CategoryOfRealtimeVehicleData::Rail => &b.level7,
                CategoryOfRealtimeVehicleData::Bus => &b.level12,
                CategoryOfRealtimeVehicleData::Other => &b.level5,
            });

            let replace_all = is_new_feed || prev_bounds_for_level.is_none() || category_is_new;

            let bounds_changed = if let Some(pb) = prev_bounds_for_level {
                pb.min_x != bounds.min_x
                    || pb.max_x != bounds.max_x
                    || pb.min_y != bounds.min_y
                    || pb.max_y != bounds.max_y
            } else {
                true
            };

            let emit_positions = replace_all || bounds_changed;
            if !emit_positions && !metadata_refresh {
                continue;
            }

            let precomputed_category = match category {
                CategoryOfRealtimeVehicleData::Metro => &response.metro,
                CategoryOfRealtimeVehicleData::Bus => &response.bus,
                CategoryOfRealtimeVehicleData::Rail => &response.rail,
                CategoryOfRealtimeVehicleData::Coach => &response.coach,
                CategoryOfRealtimeVehicleData::Other => &response.other,
            };

            let mut vehicles_by_tile: BTreeMap<
                u32,
                BTreeMap<u32, BTreeMap<String, AspenisedVehiclePositionOutput>>,
            > = BTreeMap::new();

            // Scan visible tiles once. Collect route IDs from retained tiles too,
            // so metadata-only changes reach stationary vehicles. Copy only
            // position tiles that the existing incremental protocol requires.
            if bounds.min_x <= bounds.max_x && bounds.min_y <= bounds.max_y {
                for (&x, y_map) in precomputed_category
                    .tiles
                    .range(bounds.min_x..=bounds.max_x)
                {
                    for (&y, vehicles) in y_map.range(bounds.min_y..=bounds.max_y) {
                        if metadata_refresh && response.route_metadata.is_some() {
                            visible_routes.extend(
                                vehicles
                                    .values()
                                    .filter_map(|v| v.trip.as_ref()?.route_id.as_deref()),
                            );
                        }
                        let in_prev_bounds = prev_bounds_for_level.is_some_and(|pb| {
                            x >= pb.min_x && x <= pb.max_x && y >= pb.min_y && y <= pb.max_y
                        });
                        if emit_positions && (replace_all || !in_prev_bounds) {
                            vehicles_by_tile
                                .entry(x)
                                .or_default()
                                .insert(y, vehicles.clone());
                        }
                    }
                }
            }
            if !emit_positions {
                continue;
            }
            has_any_updates = true;

            let list_of_agency_ids = precomputed_category.agency_ids.clone();

            let payload = EachCategoryPayloadV2 {
                vehicle_positions: match vehicles_by_tile.is_empty() {
                    false => Some(vehicles_by_tile),
                    true => None,
                },
                last_updated_time_ms: response.last_updated_time_ms,
                replaces_all: replace_all,
                z_level: zoom,
                list_of_agency_ids,
            };

            match category {
                CategoryOfRealtimeVehicleData::Metro => {
                    each_chateau_response.categories.as_mut().unwrap().metro = Some(payload);
                }
                CategoryOfRealtimeVehicleData::Rail => {
                    each_chateau_response.categories.as_mut().unwrap().rail = Some(payload);
                }
                CategoryOfRealtimeVehicleData::Other => {
                    each_chateau_response.categories.as_mut().unwrap().other = Some(payload);
                }
                CategoryOfRealtimeVehicleData::Bus => {
                    each_chateau_response.categories.as_mut().unwrap().bus = Some(payload);
                }
                CategoryOfRealtimeVehicleData::Coach => {
                    each_chateau_response.categories.as_mut().unwrap().coach = Some(payload);
                }
            }
        }

        let route_metadata = if !params.include_route_metadata {
            None
        } else if metadata_refresh {
            let routes = if let Some(source) = response.route_metadata.as_ref() {
                let (next, delta) = route_metadata_delta(
                    visible_routes,
                    source,
                    previous_metadata.map(|sent| sent.routes.as_ref()),
                );
                has_any_updates |= !delta.is_empty();
                each_chateau_response.route_metadata = delta;
                Arc::new(next)
            } else {
                // An unavailable source is not evidence that routes were deleted.
                previous_metadata
                    .map(|sent| Arc::clone(&sent.routes))
                    .unwrap_or_default()
            };
            Some(SentRouteMetadata {
                revision: response.route_metadata_revision,
                routes,
            })
        } else {
            previous_metadata.cloned()
        };

        if !has_any_updates && !metadata_refresh && last_sent_categories == Some(&categories_sent) {
            return None;
        }
        // Offscreen-only changes advance state without an empty wire frame.
        let text = if has_any_updates {
            if each_chateau_response.categories.as_ref().is_some_and(|c| {
                c.bus.is_none()
                    && c.coach.is_none()
                    && c.metro.is_none()
                    && c.rail.is_none()
                    && c.other.is_none()
            }) {
                each_chateau_response.categories = None;
            }
            let msg = ServerMessage::MapUpdate(BulkFetchResponseV2 {
                chateaus: BTreeMap::from([(chateau_id.clone(), each_chateau_response)]),
            });
            Some(serde_json::to_string(&msg).ok()?)
        } else {
            None
        };
        let new_state = SentMapState {
            timestamp: response.last_updated_time_ms,
            bounds: params.bounds_input,
            categories: categories_sent,
            route_metadata,
        };

        Some((chateau_id, text, new_state))
    }

    fn process_map_update(
        &mut self,
        chateau_id: &String,
        response: &Arc<PrecomputedChateauMap>,
        _ctx: &mut ws::WebsocketContext<Self>,
    ) {
        if !self.subscribed_chateaus.contains(chateau_id) {
            return;
        }

        self.pending_map_updates
            .insert(chateau_id.clone(), response.clone());
    }

    fn build_map_update_message_v2(
        chateau_id: String,
        response: Arc<PrecomputedChateauMap>,
        params: crate::SubscribeMapV2Params,
        sent_state_entry: Option<SentMapState>,
    ) -> Option<(String, Option<String>, SentMapState)> {
        // Both subscription protocols use the same tile/delta builder.
        let params = MapViewportUpdate {
            chateaus: vec![chateau_id.clone()],
            categories: params.categories,
            bounds_input: params.bounds_input,
            include_route_metadata: params.include_route_metadata,
        };
        Self::build_map_update_message(chateau_id, response, params, sent_state_entry)
    }

    fn start_trajectory_updates(&self, ctx: &mut ws::WebsocketContext<Self>) {
        ctx.run_interval(Duration::from_secs(30), |act, ctx| {
            if act.trajectory_subscription.is_none() {
                return;
            }
            act.trigger_trajectory_update(ctx);
        });
    }

    fn trigger_trajectory_update(&mut self, ctx: &mut ws::WebsocketContext<Self>) {
        let Some(client_params) = self.trajectory_subscription.clone() else {
            return;
        };
        let pool = self.pool.clone();
        let aspen_chateau_cache = self.aspen_chateau_cache.clone();
        let manager = self.aspen_client_manager.clone();

        let now_ms = catenary::time_compat::utc_now().timestamp_millis();
        let look_ahead_ms = 90000;
        let latency_buffer_ms = 15000;
        let start_time_ms = now_ms - latency_buffer_ms;
        let end_time_ms = now_ms + look_ahead_ms + latency_buffer_ms;

        let params = trajectories::TrajectorySubscriptionParams {
            bbox: client_params.bbox,
            zoom: client_params.zoom,
            modes: client_params.modes,
            start_time_ms,
            end_time_ms,
            precision: client_params.precision,
            client_reference: client_params.client_reference.clone(),
        };

        self.trajectory_request_generation = self.trajectory_request_generation.wrapping_add(1);
        let current_gen = self.trajectory_request_generation;
        let update_timestamp = catenary::time_compat::utc_now().timestamp_millis() as u64;

        let chateaus = self
            .subscribed_chateaus
            .clone()
            .into_iter()
            .filter(|x| crate::trajectories::ALLOWED_CHATEAUX.contains(&x.as_str()))
            .collect::<Vec<_>>();

        for ch in chateaus {
            let ch_clone = ch.clone();
            let pool_clone = pool.clone();
            let aspen_chateau_cache_clone = aspen_chateau_cache.clone();
            let manager_clone = manager.clone();
            let params_clone = params.clone();
            let client_ref = client_params.client_reference.clone();

            let client_ref_clone = client_ref.clone();
            let ch_clone2 = ch.clone();

            let fut = async move {
                let trajectories_res = trajectories::get_single_chateau_trajectories(
                    pool_clone,
                    aspen_chateau_cache_clone,
                    manager_clone,
                    params_clone,
                    ch_clone,
                )
                .await;

                tokio::task::spawn_blocking(move || {
                    let trajectories = match trajectories_res {
                        Ok(t) => t,
                        Err(e) => {
                            eprintln!("Skipping trajectories update due to error: {}", e);
                            return Vec::new(); // Don't send any websocket message
                        }
                    };

                    let chunks: Vec<_> = trajectories.chunks(200).collect();
                    let total_chunks = chunks.len();
                    let mut serialized_messages = Vec::new();

                    if chunks.is_empty() {
                        let msg = ServerMessage::Buffer {
                            timestamp: update_timestamp,
                            client_reference: client_ref_clone.clone(),
                            chateau: ch_clone2.clone(),
                            content: vec![],
                            chunk_index: 0,
                            total_chunks: 0,
                        };
                        if let Ok(text) = serde_json::to_string(&msg) {
                            serialized_messages.push(text);
                        }
                    } else {
                        for (i, chunk) in chunks.into_iter().enumerate() {
                            let msg = ServerMessage::Buffer {
                                timestamp: update_timestamp,
                                client_reference: client_ref_clone.clone(),
                                chateau: ch_clone2.clone(),
                                content: chunk.to_vec(),
                                chunk_index: i,
                                total_chunks,
                            };
                            if let Ok(text) = serde_json::to_string(&msg) {
                                serialized_messages.push(text);
                            }
                        }
                    }
                    serialized_messages
                })
                .await
                .unwrap_or_default()
            };

            let fut = actix::fut::wrap_future(fut).map(
                move |messages,
                      act: &mut LiveLocationsWebSocket,
                      ctx: &mut ws::WebsocketContext<Self>| {
                    if current_gen != act.trajectory_request_generation {
                        return;
                    }

                    for text in messages {
                        ctx.text(text);
                    }
                    act.last_trajectory_sent_time = Some(Instant::now());
                },
            );
            ctx.spawn(fut);
        }
    }
}

impl Actor for LiveLocationsWebSocket {
    type Context = ws::WebsocketContext<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        self.hb(ctx);
        self.start_map_update_coalescer(ctx);
        self.start_trajectory_updates(ctx);
    }

    fn stopping(&mut self, ctx: &mut Self::Context) -> actix::Running {
        for ch in &self.subscribed_chateaus {
            let coordinator = self.coordinator_pool.for_chateau(ch);
            coordinator.do_send(Unsubscribe {
                chateau_id: ch.clone(),
                recipient: ctx.address().recipient(),
            });
        }
        actix::Running::Stop
    }
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for LiveLocationsWebSocket {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Ping(msg)) => {
                self.hb = Instant::now();
                ctx.pong(&msg);
            }
            Ok(ws::Message::Pong(_)) => {
                self.hb = Instant::now();
            }
            Ok(ws::Message::Text(text)) => {
                let msg: Result<ClientMessage, _> = serde_json::from_str(&text);
                crate::record_ws_message("live", &self.country, &msg);
                match msg {
                    Ok(ClientMessage::UpdateMap { params }) => {
                        catenary::observability::count(
                            "spruce.map_requests",
                            &[("mode", "legacy"), ("country", &self.country)],
                        );
                        for chateau in params
                            .chateaus
                            .iter()
                            .collect::<std::collections::HashSet<_>>()
                        {
                            catenary::observability::count(
                                "spruce.chateau_requests",
                                &[("chateau", chateau), ("country", &self.country)],
                            );
                        }
                        let new_chateaus: HashSet<String> =
                            params.chateaus.iter().cloned().collect();
                        self.map_update_generation = self.map_update_generation.wrapping_add(1);
                        if self
                            .client_viewport
                            .as_ref()
                            .map(|p| p.include_route_metadata)
                            != Some(params.include_route_metadata)
                        {
                            self.sent_state.clear();
                        }
                        self.client_viewport_v2 = None;
                        self.client_viewport = Some(params.clone());
                        self.update_map_subscriptions(ctx, new_chateaus);

                        for ch in &self.subscribed_chateaus {
                            let coordinator = self.coordinator_pool.for_chateau(ch);
                            coordinator.do_send(Subscribe {
                                chateau_id: ch.clone(),
                                recipient: ctx.address().recipient(),
                            });
                        }
                    }
                    Ok(ClientMessage::SubscribeTrajectories { params }) => {
                        self.trajectory_subscription = Some(params);
                        self.trigger_trajectory_update(ctx);
                    }
                    Ok(ClientMessage::UnsubscribeTrajectories) => {
                        if let Some(params) = &self.trajectory_subscription {
                            let update_timestamp =
                                catenary::time_compat::utc_now().timestamp_millis() as u64;
                            let client_ref = params.client_reference.clone();
                            for chateau in &self.subscribed_chateaus {
                                let msg = ServerMessage::Buffer {
                                    timestamp: update_timestamp,
                                    client_reference: client_ref.clone(),
                                    chateau: chateau.clone(),
                                    content: vec![],
                                    chunk_index: 0,
                                    total_chunks: 0,
                                };
                                if let Ok(text) = serde_json::to_string(&msg) {
                                    ctx.text(text);
                                }
                            }
                        }
                        self.trajectory_subscription = None;
                    }
                    Ok(ClientMessage::SubscribeMapV2 { params }) => {
                        catenary::observability::count(
                            "spruce.map_requests",
                            &[("mode", "v2"), ("country", &self.country)],
                        );
                        if self
                            .client_viewport_v2
                            .as_ref()
                            .map(|p| p.include_route_metadata)
                            != Some(params.include_route_metadata)
                        {
                            self.sent_state.clear();
                        }
                        self.client_viewport = None;
                        self.client_viewport_v2 = Some(params.clone());
                        let mut new_chateaus = HashSet::new();

                        let get_bounds = |bounds: &crate::map_coordinator::BoundsInputPerLevel,
                                          zoom: u8|
                         -> Option<(f64, f64, f64, f64)> {
                            let top_left =
                                slippy_map_tiles::Tile::new(zoom, bounds.min_x, bounds.min_y)?;
                            let bottom_right =
                                slippy_map_tiles::Tile::new(zoom, bounds.max_x, bounds.max_y)?;

                            Some((
                                top_left.left() as f64,
                                bottom_right.bottom() as f64,
                                bottom_right.right() as f64,
                                top_left.top() as f64,
                            ))
                        };

                        let bounds_bus = if params.categories.contains(&"bus".to_string()) {
                            get_bounds(&params.bounds_input.level12, 12)
                        } else {
                            None
                        };
                        let bounds_metro = if params.categories.contains(&"metro".to_string()) {
                            get_bounds(&params.bounds_input.level8, 8)
                        } else {
                            None
                        };
                        let bounds_rail = if params.categories.contains(&"rail".to_string()) {
                            get_bounds(&params.bounds_input.level7, 7)
                        } else {
                            None
                        };
                        let bounds_coach = if params.categories.contains(&"coach".to_string()) {
                            get_bounds(&params.bounds_input.level8, 8)
                        } else {
                            None
                        };
                        let bounds_other = if params.categories.contains(&"other".to_string()) {
                            get_bounds(&params.bounds_input.level5, 5)
                        } else {
                            None
                        };

                        for bounds in [
                            bounds_bus,
                            bounds_metro,
                            bounds_rail,
                            bounds_coach,
                            bounds_other,
                        ]
                        .into_iter()
                        .flatten()
                        {
                            let chateaus = self
                                .chateau_rtree
                                .locate_in_envelope(bounds.0, bounds.1, bounds.2, bounds.3);
                            new_chateaus.extend(chateaus);
                        }

                        if new_chateaus.is_empty() {
                            catenary::observability::count(
                                "spruce.map_empty",
                                &[("mode", "v2"), ("country", &self.country)],
                            );
                        }

                        // Count the distinct chateaus requested by the V2 map viewport.
                        // Unlike legacy UpdateMap, SubscribeMapV2 derives these from the
                        // bounds and has no explicit chateaus list in the message.
                        for chateau in &new_chateaus {
                            catenary::observability::count(
                                "spruce.chateau_requests",
                                &[("chateau", chateau.as_str()), ("country", &self.country)],
                            );
                        }

                        self.map_update_generation = self.map_update_generation.wrapping_add(1);
                        self.update_map_subscriptions(ctx, new_chateaus);

                        for ch in &self.subscribed_chateaus {
                            let coordinator = self.coordinator_pool.for_chateau(ch);
                            coordinator.do_send(Subscribe {
                                chateau_id: ch.clone(),
                                recipient: ctx.address().recipient(),
                            });
                        }
                    }
                    Ok(ClientMessage::UnsubscribeMapV2) => {
                        self.client_viewport_v2 = None;
                        self.map_update_generation = self.map_update_generation.wrapping_add(1);
                        self.update_map_subscriptions(ctx, HashSet::new());
                    }
                    Ok(ClientMessage::Ping) => {
                        let msg = ServerMessage::Pong;
                        if let Ok(text) = serde_json::to_string(&msg) {
                            ctx.text(text);
                        }
                    }
                    _ => {
                        let msg = ServerMessage::Error {
                            message: "This endpoint only supports live locations (map/trajectory) updates.".to_string(),
                        };
                        ctx.text(serde_json::to_string(&msg).unwrap());
                    }
                }
            }
            Ok(ws::Message::Binary(bin)) => ctx.binary(bin),
            Ok(ws::Message::Close(reason)) => {
                ctx.close(reason);
                ctx.stop();
            }
            _ => (),
        }
    }
}

impl Handler<MapBuildEvent> for LiveLocationsWebSocket {
    type Result = ();

    fn handle(&mut self, event: MapBuildEvent, ctx: &mut Self::Context) {
        match event {
            MapBuildEvent::Built {
                chateau_id,
                text,
                new_state,
                generation,
            } => {
                if generation != self.map_update_generation
                    || !self.subscribed_chateaus.contains(&chateau_id)
                {
                    return;
                }

                if self
                    .sent_state
                    .get(&chateau_id)
                    .is_some_and(|current| current.timestamp > new_state.timestamp)
                {
                    return;
                }

                if let Some(text) = text {
                    ctx.text(text);
                }
                // Advance sent state only after this build is accepted.
                self.sent_state.insert(chateau_id, new_state);
            }
            MapBuildEvent::Finished => {
                self.map_build_in_progress = false;
            }
        }
    }
}

impl Handler<ChateauUpdate> for LiveLocationsWebSocket {
    type Result = ();

    fn handle(&mut self, msg: ChateauUpdate, ctx: &mut Self::Context) {
        self.process_map_update(&msg.chateau_id, &msg.response, ctx);
    }
}

#[cfg(test)]
mod route_metadata_tests {
    use super::*;

    fn style(color: &str) -> Arc<MapRouteMetadata> {
        Arc::new(MapRouteMetadata {
            short_name: Some("42".into()),
            long_name: None,
            color: Some(color.into()),
            text_color: None,
            route_type: 3,
        })
    }

    #[test]
    fn sends_only_visible_new_or_changed_routes() {
        let mut source = ahash::AHashMap::new();
        source.insert("a".into(), style("#ff0000"));
        source.insert("b".into(), style("#00ff00"));
        let (sent, first) = route_metadata_delta(HashSet::from(["a"]), &source, None);
        assert_eq!(first.len(), 1);
        assert_eq!(
            first["a"].as_ref().unwrap().color.as_deref(),
            Some("#ff0000")
        );
        let (sent, unchanged) = route_metadata_delta(HashSet::from(["a"]), &source, Some(&sent));
        assert!(unchanged.is_empty());
        source.insert("a".into(), style("#0000ff"));
        let (sent, changed) = route_metadata_delta(HashSet::from(["a", "b"]), &source, Some(&sent));
        assert_eq!(changed.len(), 2);
        source.remove("a");
        let (sent, removed) = route_metadata_delta(HashSet::from(["a", "b"]), &source, Some(&sent));
        assert_eq!(removed.len(), 1);
        assert!(removed["a"].is_none());
        let (sent, repeated) = route_metadata_delta(HashSet::from(["b"]), &source, Some(&sent));
        assert!(repeated.is_empty());
        assert!(!sent.contains_key("a"));
        let (_, reconnect) = route_metadata_delta(HashSet::from(["b"]), &source, None);
        assert_eq!(reconnect.len(), 1);
    }

    fn test_bounds() -> BoundsInputV3 {
        let level = |z: u32| crate::map_coordinator::BoundsInputPerLevel {
            min_x: 0,
            min_y: 0,
            max_x: (1u32 << z) - 1,
            max_y: (1u32 << z) - 1,
        };
        BoundsInputV3 {
            level5: level(5),
            level7: level(7),
            level8: level(8),
            level12: level(12),
        }
    }

    fn v2_snapshot(color: Option<&str>) -> Arc<PrecomputedChateauMap> {
        use crate::map_coordinator::{precompute_chateau_map, route_metadata_lookup_tests};
        let response = route_metadata_lookup_tests::response();
        Arc::new(precompute_chateau_map(
            &response,
            route_metadata_lookup_tests::lookup(&response, color),
        ))
    }

    fn android_subscription(include: bool) -> crate::SubscribeMapV2Params {
        let value = serde_json::json!({
            "type": "subscribe_map_v2",
            "categories": ["bus"],
            "bounds_input": test_bounds(),
            "include_route_metadata": include
        });
        match serde_json::from_value::<crate::ClientMessage>(value).unwrap() {
            crate::ClientMessage::SubscribeMapV2 { params } => params,
            _ => panic!("expected map subscription"),
        }
    }

    #[test]
    fn android_first_frame_has_postgres_route_metadata_without_aspen_cache() {
        let (_, text, sent) = LiveLocationsWebSocket::build_map_update_message_v2(
            "test".into(),
            v2_snapshot(Some("ff6600")),
            android_subscription(true),
            None,
        )
        .unwrap();
        let frame: serde_json::Value = serde_json::from_str(&text.unwrap()).unwrap();
        assert_eq!(frame["type"], "map_update");
        let chateau = &frame["chateaus"]["test"];
        let xs = chateau["categories"]["bus"]["vehicle_positions"]
            .as_object()
            .unwrap();
        let vehicles = xs
            .values()
            .next()
            .unwrap()
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap();
        let route_id = vehicles["v"]["trip"]["route_id"].as_str().unwrap();
        assert_eq!(route_id, "canonical");
        assert_eq!(chateau["route_metadata"][route_id]["color"], "ff6600");
        assert_eq!(chateau["route_metadata"][route_id]["text_color"], "ffffff");
        assert!(
            LiveLocationsWebSocket::build_map_update_message_v2(
                "test".into(),
                v2_snapshot(Some("ff6600")),
                android_subscription(true),
                Some(sent),
            )
            .is_none()
        );
        let (_, text, _) = LiveLocationsWebSocket::build_map_update_message_v2(
            "test".into(),
            v2_snapshot(Some("ff6600")),
            android_subscription(false),
            None,
        )
        .unwrap();
        let frame: serde_json::Value = serde_json::from_str(&text.unwrap()).unwrap();
        assert!(frame["chateaus"]["test"].get("route_metadata").is_none());
        assert_eq!(
            frame["chateaus"]["test"]["categories"]["bus"]["list_of_agency_ids"][0],
            "agency"
        );
    }

    #[test]
    fn late_postgres_colors_reach_stationary_vehicles_without_position_resend() {
        let (_, _, sent) = LiveLocationsWebSocket::build_map_update_message_v2(
            "test".into(),
            v2_snapshot(None),
            android_subscription(true),
            None,
        )
        .unwrap();
        let (_, text, _) = LiveLocationsWebSocket::build_map_update_message_v2(
            "test".into(),
            v2_snapshot(Some("ff6600")),
            android_subscription(true),
            Some(sent),
        )
        .unwrap();
        let frame: serde_json::Value = serde_json::from_str(&text.unwrap()).unwrap();
        let chateau = &frame["chateaus"]["test"];
        assert!(chateau["categories"].is_null());
        assert_eq!(chateau["route_metadata"]["canonical"]["color"], "ff6600");
    }

    #[test]
    fn legacy_wire_format_omits_empty_metadata() {
        let response = EachChateauResponseV2 {
            categories: Some(PositionDataCategoryV2::default()),
            route_metadata: BTreeMap::new(),
        };
        let json = serde_json::to_value(response).unwrap();
        assert!(json.get("route_metadata").is_none());
        let decoded: EachChateauResponseV2 = serde_json::from_value(json).unwrap();
        assert!(decoded.route_metadata.is_empty());
    }
}
