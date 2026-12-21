mod nearby;
mod tracking;
use actix::prelude::*;
use actix_web::{App, Error, HttpRequest, HttpResponse, HttpServer, web};
use actix_web_actors::ws;
use catenary::EtcdConnectionIps;
use catenary::aspen::lib::connection_manager::AspenClientManager;
use catenary::aspen::lib::{ChateauRealtimeRevision, TrackedVehicle, VehicleTrackingQuery};
use catenary::postgres_tools::{CatenaryPostgresPool, make_async_pool};
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tarpc::context;

use catenary::trip_logic::{
    GtfsRtRefreshData, QueryTripInformationParams, TripIntroductionInformation,
    fetch_trip_information, fetch_trip_rt_update,
};
use serde::{Deserialize, Serialize};

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum ClientMessage {
    #[serde(rename = "nearby_departures")]
    NearbyDepartures {
        request_id: String,
        #[serde(flatten)]
        params: catenary::nearby_departures::NearbyFromCoordsV3,
        progressive: Option<bool>,
        three_phase: Option<bool>,
    },
    #[serde(rename = "cancel_nearby_departures")]
    CancelNearbyDepartures,
    #[serde(rename = "subscribe_trip")]
    SubscribeTrip {
        chateau: String,
        #[serde(flatten)]
        params: QueryTripInformationParams,
        #[serde(default)]
        include_vehicle_positions: bool,
        vehicle_id: Option<String>,
    },
    #[serde(rename = "subscribe_vehicle")]
    SubscribeVehicle {
        chateau: String,
        vehicle_id: Option<String>,
        gtfs_rt_id: Option<String>,
    },
    #[serde(rename = "unsubscribe_vehicle")]
    UnsubscribeVehicle {
        chateau: String,
        vehicle_id: Option<String>,
        gtfs_rt_id: Option<String>,
    },
    #[serde(rename = "unsubscribe_trip")]
    UnsubscribeTrip {
        chateau: String,
        #[serde(flatten)]
        params: QueryTripInformationParams,
    },
    #[serde(rename = "unsubscribe_all_trips")]
    UnsubscribeAllTrips,
    #[serde(rename = "ping")]
    Ping,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct TripSubscriptionIdentity {
    pub chateau: String,
    #[serde(flatten)]
    pub params: QueryTripInformationParams,
}

impl TripSubscriptionIdentity {
    fn new(chateau: String, params: QueryTripInformationParams) -> Self {
        Self { chateau, params }
    }
}

#[derive(Clone, Copy, Debug)]
struct TripSubscriptionState {
    generation: u64,
    last_hash: Option<u64>,
}

type TripSubscriptionTuple = (String, QueryTripInformationParams);
type VehicleKey = (String, VehicleTrackingQuery);
#[derive(Clone, Debug)]
struct VehicleState {
    generation: u64,
    revision: Option<u64>,
    last_payload: Option<String>,
    last_assignment: Option<String>,
}
#[derive(Serialize)]
struct VehicleFrame<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    chateau: &'a str,
    query: &'a VehicleTrackingQuery,
    vehicles: &'a [TrackedVehicle],
}

fn subscription_is_current(
    subscriptions: &std::collections::HashMap<TripSubscriptionTuple, TripSubscriptionState>,
    key: &TripSubscriptionTuple,
    generation: u64,
) -> bool {
    subscriptions
        .get(key)
        .is_some_and(|state| state.generation == generation)
}

#[cfg(test)]
mod multi_subscription_tests {
    use super::*;
    use serde_json::json;

    fn params(id: &str, date: &str) -> QueryTripInformationParams {
        QueryTripInformationParams {
            trip_id: id.to_owned(),
            start_date: Some(date.to_owned()),
            start_time: Some("25:00:00".into()),
            route_id: Some("R".into()),
        }
    }

    #[test]
    fn identical_trip_ids_on_different_days_have_independent_subscriptions() {
        let first = ("chateau".to_owned(), params("trip", "20261118"));
        let second = ("chateau".to_owned(), params("trip", "20261119"));
        let mut active = std::collections::HashMap::new();
        active.insert(
            first.clone(),
            TripSubscriptionState {
                generation: 10,
                last_hash: None,
            },
        );
        active.insert(
            second.clone(),
            TripSubscriptionState {
                generation: 11,
                last_hash: None,
            },
        );
        assert!(subscription_is_current(&active, &first, 10));
        assert!(subscription_is_current(&active, &second, 11));
        active.remove(&first);
        assert!(!subscription_is_current(&active, &first, 10));
        assert!(subscription_is_current(&active, &second, 11));
        active.insert(
            first.clone(),
            TripSubscriptionState {
                generation: 12,
                last_hash: None,
            },
        );
        assert!(!subscription_is_current(&active, &first, 10));
        assert!(subscription_is_current(&active, &first, 12));
    }

    #[test]
    fn identity_serializes_with_all_disambiguating_fields() {
        let identity = TripSubscriptionIdentity::new("chateau".into(), params("same", "20261119"));
        assert_eq!(
            serde_json::to_value(&identity).unwrap(),
            json!({
                "chateau":"chateau", "trip_id":"same", "route_id":"R",
                "start_date":"20261119", "start_time":"25:00:00"
            })
        );
        let roundtrip: TripSubscriptionIdentity =
            serde_json::from_value(serde_json::to_value(&identity).unwrap()).unwrap();
        assert_eq!(identity, roundtrip);
    }
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum ServerMessage {
    #[serde(rename = "initial_trip")]
    InitialTrip {
        subscription: TripSubscriptionIdentity,
        data: TripIntroductionInformation,
    },
    #[serde(rename = "update_trip")]
    UpdateTrip {
        subscription: TripSubscriptionIdentity,
        data: GtfsRtRefreshData,
    },
    #[serde(rename = "error")]
    Error {
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        subscription: Option<TripSubscriptionIdentity>,
    },
    #[serde(rename = "pong")]
    Pong,
}

const HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);
const CLIENT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const UPDATE_INTERVAL: std::time::Duration = std::time::Duration::from_millis(300);

pub struct RamondaWebSocket {
    pub country: String,
    pub pool: Arc<CatenaryPostgresPool>,
    pub aspen_chateau_cache:
        std::sync::Arc<catenary::etcd_cache::EtcdCache<catenary::aspen::lib::ChateauMetadataEtcd>>,
    pub aspen_client_manager: Arc<AspenClientManager>,
    subscriptions: std::collections::HashMap<TripSubscriptionTuple, TripSubscriptionState>,
    next_subscription_generation: u64,
    coordinators: HashMap<String, tracking::Coordinator>,
    revisions: HashMap<String, ChateauRealtimeRevision>,
    checking_revisions: HashSet<String>,
    trip_revisions: HashMap<TripSubscriptionTuple, u64>,
    vehicle_subscriptions: HashMap<VehicleKey, VehicleState>,
    vehicle_fetches: HashSet<VehicleKey>,
    next_fetch_sequence: u64,
    pub nearby_generation: u64,
    pub nearby_fetch: Option<SpawnHandle>,
    pub nearby_loaded: bool,
    pub hb: std::time::Instant,
    pub aspen_endpoint_cache:
        std::collections::HashMap<String, (std::net::SocketAddr, std::time::Instant)>,
    in_progress_trip_fetches:
        std::collections::HashMap<TripSubscriptionTuple, (std::time::Instant, u64, u64)>,
}

impl Actor for RamondaWebSocket {
    type Context = ws::WebsocketContext<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        self.hb(ctx);
        self.start_periodic_updates(ctx);
    }
}

impl RamondaWebSocket {
    pub fn new(
        pool: Arc<CatenaryPostgresPool>,
        aspen_chateau_cache: std::sync::Arc<
            catenary::etcd_cache::EtcdCache<catenary::aspen::lib::ChateauMetadataEtcd>,
        >,
        aspen_client_manager: Arc<AspenClientManager>,
        country: String,
    ) -> Self {
        Self {
            country,
            pool,
            aspen_chateau_cache,
            aspen_client_manager,
            subscriptions: std::collections::HashMap::new(),
            next_subscription_generation: 0,
            coordinators: HashMap::new(),
            revisions: HashMap::new(),
            checking_revisions: HashSet::new(),
            trip_revisions: HashMap::new(),
            vehicle_subscriptions: HashMap::new(),
            vehicle_fetches: HashSet::new(),
            next_fetch_sequence: 0,
            nearby_generation: 0,
            nearby_fetch: None,
            nearby_loaded: false,
            hb: std::time::Instant::now(),
            aspen_endpoint_cache: std::collections::HashMap::new(),
            in_progress_trip_fetches: std::collections::HashMap::new(),
        }
    }

    fn hb(&self, ctx: &mut ws::WebsocketContext<Self>) {
        ctx.run_interval(HEARTBEAT_INTERVAL, |act, ctx| {
            if std::time::Instant::now().duration_since(act.hb) > CLIENT_TIMEOUT {
                ctx.stop();
                return;
            }
            ctx.ping(b"");
        });
    }

    fn refresh_revisions(&mut self, ctx: &mut ws::WebsocketContext<Self>) {
        let active: HashSet<_> = self
            .subscriptions
            .keys()
            .map(|key| key.0.clone())
            .chain(self.vehicle_subscriptions.keys().map(|key| key.0.clone()))
            .collect();
        self.coordinators
            .retain(|chateau, _| active.contains(chateau));
        self.revisions.retain(|chateau, _| active.contains(chateau));
        for chateau in active {
            if !self.checking_revisions.insert(chateau.clone()) {
                continue;
            }
            let coordinator = self
                .coordinators
                .entry(chateau.clone())
                .or_insert_with(|| tracking::coordinator(&chateau))
                .clone();
            let cache = self.aspen_chateau_cache.clone();
            let manager = self.aspen_client_manager.clone();
            let c = chateau.clone();
            ctx.spawn(
                actix::fut::wrap_future(async move {
                    tracking::revision(coordinator, &c, &cache, &manager).await
                })
                .map(move |revision, act: &mut Self, ctx| {
                    act.checking_revisions.remove(&chateau);
                    if let Some(revision) = revision {
                        act.revisions.insert(chateau.clone(), revision);
                        act.fetch_updates(ctx);
                    } else {
                        // Revision RPC unavailable: do not suppress arrival lookups.
                        act.revisions.remove(&chateau);
                        act.trip_revisions.retain(|(name, _), _| name != &chateau);
                        for ((name, _), state) in act.vehicle_subscriptions.iter_mut() {
                            if name == &chateau {
                                state.revision = None;
                            }
                        }
                    }
                }),
            );
        }
    }

    fn subscribe_vehicle(&mut self, chateau: String, query: VehicleTrackingQuery) {
        self.next_subscription_generation = self.next_subscription_generation.wrapping_add(1);
        self.vehicle_subscriptions.insert(
            (chateau, query),
            VehicleState {
                generation: self.next_subscription_generation,
                revision: None,
                last_payload: None,
                last_assignment: None,
            },
        );
    }

    fn fetch_vehicles(&mut self, ctx: &mut ws::WebsocketContext<Self>) {
        let mut batches: HashMap<String, Vec<(VehicleKey, u64)>> = HashMap::new();
        for (key, state) in &self.vehicle_subscriptions {
            if self.vehicle_fetches.contains(key) {
                continue;
            }
            let revision = self.revisions.get(&key.0).map(|r| r.vehicle_positions);
            if revision.is_some() && revision == state.revision {
                continue;
            }
            batches
                .entry(key.0.clone())
                .or_default()
                .push((key.clone(), state.generation));
        }
        for (chateau, batch) in batches {
            for chunk in batch.chunks(256) {
                let keys = chunk.to_vec();
                for (key, _) in &keys {
                    self.vehicle_fetches.insert(key.clone());
                }
                let queries = keys.iter().map(|(key, _)| key.1.clone()).collect();
                let revision = self.revisions.get(&chateau).map(|r| r.vehicle_positions);
                let cache = self.aspen_chateau_cache.clone();
                let manager = self.aspen_client_manager.clone();
                let c = chateau.clone();
                ctx.spawn(
                    actix::fut::wrap_future(async move {
                        tokio::time::timeout(std::time::Duration::from_secs(2), async {
                            tracking::client(&c, &cache, &manager)
                                .await?
                                .get_tracked_vehicles(context::current(), c, queries)
                                .await
                                .ok()
                                .flatten()
                        })
                        .await
                        .ok()
                        .flatten()
                    })
                    .map(
                        move |result, act: &mut Self, ctx: &mut ws::WebsocketContext<Self>| {
                            for (key, _) in &keys {
                                act.vehicle_fetches.remove(key);
                            }
                            let Some(result) = result else {
                                return;
                            };
                            if result.len() != keys.len() {
                                return;
                            }
                            for ((key, generation), vehicles) in keys.into_iter().zip(result) {
                                let Some(state) = act.vehicle_subscriptions.get_mut(&key) else {
                                    continue;
                                };
                                if state.generation != generation {
                                    continue;
                                }
                                state.revision = revision;
                                let Ok(payload) = serde_json::to_string(&vehicles) else {
                                    continue;
                                };
                                if state.last_payload.as_ref() == Some(&payload) {
                                    continue;
                                }
                                let assignment = vehicles
                                    .first()
                                    .and_then(|vehicle| vehicle.position.trip.as_ref())
                                    .and_then(|trip| {
                                        trip.trip_id.as_ref().map(|id| {
                                            serde_json::to_string(&(
                                                id,
                                                &trip.start_date,
                                                &trip.start_time,
                                                &trip.route_id,
                                            ))
                                            .unwrap_or_default()
                                        })
                                    });
                                let kind = if matches!(&key.1, VehicleTrackingQuery::Vehicle { .. })
                                {
                                    if state.last_payload.is_none() {
                                        "initial_vehicle"
                                    } else if !vehicles.is_empty()
                                        && state.last_assignment != assignment
                                    {
                                        "vehicle_trip_changed"
                                    } else {
                                        "update_vehicle"
                                    }
                                } else {
                                    "update_vehicle"
                                };
                                if !vehicles.is_empty() {
                                    state.last_assignment = assignment;
                                }
                                state.last_payload = Some(payload);
                                if let Ok(frame) = serde_json::to_string(&VehicleFrame {
                                    kind,
                                    chateau: &key.0,
                                    query: &key.1,
                                    vehicles: &vehicles,
                                }) {
                                    ctx.text(frame);
                                }
                            }
                        },
                    ),
                );
            }
        }
    }

    fn remove_trip_vehicle(&mut self, key: &TripSubscriptionTuple) {
        self.vehicle_subscriptions.retain(|(chateau, query), _| {
            !(chateau == &key.0
                && matches!(query, VehicleTrackingQuery::Trip { params, .. } if params == &key.1))
        });
    }

    fn start_periodic_updates(&self, ctx: &mut ws::WebsocketContext<Self>) {
        ctx.run_interval(UPDATE_INTERVAL, |act, ctx| {
            act.refresh_revisions(ctx);
            act.fetch_updates(ctx);
        });
    }

    fn fetch_updates(&mut self, ctx: &mut ws::WebsocketContext<Self>) {
        let act = self;
        let now = std::time::Instant::now();
        let mut keys_to_fetch = Vec::new();

        for ((chateau, params), state) in &act.subscriptions {
            let key = (chateau.clone(), params.clone());
            let revision = act.revisions.get(chateau).map(|r| r.trip_updates);
            if revision.is_some() && revision == act.trip_revisions.get(&key).copied() {
                continue;
            }
            if let Some((started, generation, _)) = act.in_progress_trip_fetches.get(&key) {
                if *generation == state.generation
                    && started.elapsed() < std::time::Duration::from_secs(5)
                {
                    continue;
                }
            }
            keys_to_fetch.push((key, state.generation, revision));
        }

        for (key, generation, revision) in keys_to_fetch {
            act.next_fetch_sequence = act.next_fetch_sequence.wrapping_add(1);
            let sequence = act.next_fetch_sequence;
            act.in_progress_trip_fetches
                .insert(key.clone(), (now, generation, sequence));
            let (chateau_clone, params_clone) = key.clone();

            let cached_socket =
                act.aspen_endpoint_cache
                    .get(&chateau_clone)
                    .and_then(|(socket, time)| {
                        if time.elapsed() < std::time::Duration::from_secs(300) {
                            Some(socket.clone())
                        } else {
                            None
                        }
                    });

            let fs = fetch_trip_rt_update(
                chateau_clone.clone(),
                params_clone.clone(),
                act.aspen_chateau_cache.clone(),
                act.aspen_client_manager.clone(),
                cached_socket,
            );

            let fut = async move { fs.await };

            let fut = actix::fut::wrap_future(fut).map(
                move |result, act: &mut RamondaWebSocket, ctx: &mut ws::WebsocketContext<Self>| {
                    // A late Aspen RPC result must never reach a trip that
                    // has been unsubscribed or subscribed again.
                    if !subscription_is_current(&act.subscriptions, &key, generation)
                        || !act.in_progress_trip_fetches.get(&key).is_some_and(
                            |(_, active_generation, active_sequence)| {
                                *active_generation == generation && *active_sequence == sequence
                            },
                        )
                    {
                        return;
                    }
                    act.in_progress_trip_fetches.remove(&key);
                    match result {
                        Ok((response, used_socket)) => {
                            if let Some(revision) = revision {
                                act.trip_revisions.insert(key.clone(), revision);
                            }
                            if let Some(socket) = used_socket {
                                act.aspen_endpoint_cache.insert(
                                    chateau_clone.clone(),
                                    (socket, std::time::Instant::now()),
                                );
                            }

                            if response.found_data {
                                if let Some(data) = response.data {
                                    use std::collections::hash_map::DefaultHasher;
                                    use std::hash::{Hash, Hasher};

                                    let stoptimes_json =
                                        serde_json::to_string(&data.stoptimes).unwrap_or_default();
                                    let mut hasher = DefaultHasher::new();
                                    stoptimes_json.hash(&mut hasher);
                                    let hash = hasher.finish();

                                    let Some(state) = act.subscriptions.get_mut(&key) else {
                                        return;
                                    };
                                    if state.generation != generation {
                                        return;
                                    }
                                    if state.last_hash == Some(hash) {
                                        return;
                                    }
                                    state.last_hash = Some(hash);

                                    let msg = ServerMessage::UpdateTrip {
                                        subscription: TripSubscriptionIdentity::new(
                                            chateau_clone.clone(),
                                            params_clone.clone(),
                                        ),
                                        data,
                                    };
                                    let text = serde_json::to_string(&msg).unwrap();
                                    ctx.text(text);
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!(
                                "Ramonda fetch_trip_rt_update failed for chateau={} trip_id={}: {}",
                                chateau_clone, params_clone.trip_id, e
                            );
                            act.aspen_endpoint_cache.remove(&chateau_clone);
                        }
                    }
                },
            );
            ctx.spawn(fut);
        }
        // Spawn arrival work first. Vehicle RPCs have their own timeout,
        // in-flight state and revision, and are never awaited by arrivals.
        act.fetch_vehicles(ctx);
    }
}

impl StreamHandler<Result<ws::Message, ws::ProtocolError>> for RamondaWebSocket {
    fn handle(&mut self, msg: Result<ws::Message, ws::ProtocolError>, ctx: &mut Self::Context) {
        match msg {
            Ok(ws::Message::Ping(msg)) => {
                self.hb = std::time::Instant::now();
                ctx.pong(&msg);
            }
            Ok(ws::Message::Pong(_)) => {
                self.hb = std::time::Instant::now();
            }
            Ok(ws::Message::Text(text)) => {
                let msg: Result<ClientMessage, _> = serde_json::from_str(&text);
                match msg {
                    Ok(ClientMessage::NearbyDepartures {
                        request_id,
                        params,
                        progressive,
                        three_phase,
                    }) => {
                        self.fetch_nearby(
                            request_id,
                            params,
                            progressive,
                            three_phase.unwrap_or(false),
                            ctx,
                        );
                    }
                    Ok(ClientMessage::CancelNearbyDepartures) => self.cancel_nearby(ctx),
                    Ok(ClientMessage::UnsubscribeTrip { chateau, params }) => {
                        let key = (chateau, params);
                        self.subscriptions.remove(&key);
                        self.in_progress_trip_fetches.remove(&key);
                        self.trip_revisions.remove(&key);
                        self.remove_trip_vehicle(&key);
                    }
                    Ok(ClientMessage::UnsubscribeAllTrips) => {
                        self.subscriptions.clear();
                        self.in_progress_trip_fetches.clear();
                        self.trip_revisions.clear();
                        self.vehicle_subscriptions.retain(|(_, query), _| {
                            matches!(query, VehicleTrackingQuery::Vehicle { .. })
                        });
                    }
                    Ok(ClientMessage::SubscribeVehicle {
                        chateau,
                        vehicle_id,
                        gtfs_rt_id,
                    }) => {
                        if vehicle_id.is_some() || gtfs_rt_id.is_some() {
                            self.subscribe_vehicle(
                                chateau,
                                VehicleTrackingQuery::Vehicle {
                                    vehicle_id,
                                    gtfs_rt_id,
                                },
                            );
                        }
                    }
                    Ok(ClientMessage::UnsubscribeVehicle {
                        chateau,
                        vehicle_id,
                        gtfs_rt_id,
                    }) => {
                        self.vehicle_subscriptions.remove(&(
                            chateau,
                            VehicleTrackingQuery::Vehicle {
                                vehicle_id,
                                gtfs_rt_id,
                            },
                        ));
                    }
                    Ok(ClientMessage::SubscribeTrip {
                        chateau,
                        params,
                        include_vehicle_positions,
                        vehicle_id,
                    }) => {
                        catenary::observability::count(
                            "trip.views",
                            &[("chateau", &chateau), ("country", &self.country)],
                        );
                        self.next_subscription_generation =
                            self.next_subscription_generation.wrapping_add(1);
                        let generation = self.next_subscription_generation;
                        let key = (chateau.clone(), params.clone());
                        self.subscriptions.insert(
                            key.clone(),
                            TripSubscriptionState {
                                generation,
                                last_hash: None,
                            },
                        );
                        self.in_progress_trip_fetches.remove(&key);
                        self.trip_revisions.remove(&key);
                        self.remove_trip_vehicle(&key);
                        if include_vehicle_positions {
                            self.subscribe_vehicle(
                                chateau.clone(),
                                VehicleTrackingQuery::Trip {
                                    params: params.clone(),
                                    vehicle_id,
                                },
                            );
                        }

                        let fs = fetch_trip_information(
                            chateau,
                            params,
                            self.pool.clone(),
                            self.aspen_chateau_cache.clone(),
                            self.aspen_client_manager.clone(),
                            None,
                        );

                        let fut = async move { fs.await };

                        let fut = actix::fut::wrap_future(fut).map(
                            move |result, act: &mut RamondaWebSocket, ctx: &mut ws::WebsocketContext<Self>| {
                                if !subscription_is_current(&act.subscriptions, &key, generation) {
                                    return;
                                }
                                let subscription =
                                    TripSubscriptionIdentity::new(key.0.clone(), key.1.clone());
                                let msg = match result {
                                    Ok(data) => ServerMessage::InitialTrip { subscription, data },
                                    Err(message) => ServerMessage::Error {
                                        message,
                                        subscription: Some(subscription),
                                    },
                                };
                                if let Ok(text) = serde_json::to_string(&msg) {
                                    ctx.text(text);
                                }
                            },
                        );
                        ctx.spawn(fut);
                    }
                    Ok(ClientMessage::Ping) => {
                        let msg = ServerMessage::Pong;
                        if let Ok(text) = serde_json::to_string(&msg) {
                            ctx.text(text);
                        }
                    }
                    Err(e) => {
                        let msg = ServerMessage::Error {
                            message: format!("Invalid message structure: {}", e),
                            subscription: None,
                        };
                        if let Ok(text) = serde_json::to_string(&msg) {
                            ctx.text(text);
                        }
                    }
                }
            }
            Ok(ws::Message::Binary(_)) => (),
            Ok(ws::Message::Close(reason)) => {
                ctx.close(reason);
                ctx.stop();
            }
            _ => ctx.stop(),
        }
    }
}

async fn index(
    req: HttpRequest,
    stream: web::Payload,
    pool: web::Data<Arc<CatenaryPostgresPool>>,
    aspen_chateau_cache: web::Data<
        std::sync::Arc<catenary::etcd_cache::EtcdCache<catenary::aspen::lib::ChateauMetadataEtcd>>,
    >,
    aspen_client_manager: web::Data<Arc<AspenClientManager>>,
) -> Result<HttpResponse, Error> {
    ws::start(
        RamondaWebSocket::new(
            pool.as_ref().clone(),
            aspen_chateau_cache.as_ref().clone(),
            aspen_client_manager.as_ref().clone(),
            catenary::observability::country_from_headers(req.headers()).to_owned(),
        ),
        &req,
        stream,
    )
}

async fn index_root() -> HttpResponse {
    HttpResponse::Ok().body(format!(
        "Hello World from Catenary Ramonda! {}",
        catenary::time_compat::utc_now().to_rfc3339()
    ))
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    catenary::observability::init("ramonda");
    let pool = Arc::new(make_async_pool().await.unwrap());
    let catenary_config = catenary::catenaryconfig::config();

    let etcd_urls_original = std::env::var("ETCD_URLS")
        .ok()
        .or_else(|| {
            catenary_config
                .ramonda
                .etcd_urls
                .as_ref()
                .map(|urls| urls.join(","))
        })
        .or_else(|| {
            catenary_config
                .spruce
                .etcd_urls
                .as_ref()
                .map(|urls| urls.join(","))
        })
        .or_else(|| {
            catenary_config
                .aspen
                .etcd_urls
                .as_ref()
                .map(|urls| urls.join(","))
        })
        .unwrap_or_else(|| "localhost:2379".to_string());

    let etcd_urls_vec: Vec<String> = etcd_urls_original
        .split(',')
        .map(|x| x.to_string())
        .collect::<Vec<String>>();

    let etcd_username = std::env::var("ETCD_USERNAME")
        .ok()
        .or_else(|| catenary_config.ramonda.etcd_username.clone())
        .or_else(|| catenary_config.spruce.etcd_username.clone())
        .or_else(|| catenary_config.aspen.etcd_username.clone());
    let etcd_password = std::env::var("ETCD_PASSWORD")
        .ok()
        .or_else(|| catenary_config.ramonda.etcd_password.clone())
        .or_else(|| catenary_config.spruce.etcd_password.clone())
        .or_else(|| catenary_config.aspen.etcd_password.clone());

    let etcd_connection_ips = Arc::new(EtcdConnectionIps {
        ip_addresses: etcd_urls_vec,
    });

    let etcd_connection_options = Arc::new(match (etcd_username, etcd_password) {
        (Some(username), Some(password)) => Some(
            etcd_client::ConnectOptions::new()
                .with_user(username, password)
                .with_keep_alive(
                    std::time::Duration::from_secs(1),
                    std::time::Duration::from_secs(5),
                ),
        ),
        _ => None,
    });

    let worker_amount = std::env::var("WORKER_AMOUNT")
        .ok()
        .or_else(|| catenary_config.ramonda.worker_amount.map(|v| v.to_string()))
        .or_else(|| catenary_config.spruce.worker_amount.map(|v| v.to_string()))
        .unwrap_or_else(|| "2".to_string())
        .parse::<usize>()
        .unwrap_or(2);

    let aspen_client_manager = Arc::new(AspenClientManager::new());
    let aspen_chateau_cache = Arc::new(
        catenary::etcd_cache::EtcdCache::<catenary::aspen::lib::ChateauMetadataEtcd>::new(
            etcd_connection_ips.clone(),
            etcd_connection_options.clone(),
            "/aspen_assigned_chateaux/",
        )
        .await
        .unwrap(),
    );

    let port = std::env::var("PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .or_else(|| catenary_config.ramonda.port)
        .unwrap_or(52772);

    println!(
        "Starting ramonda with {} Actix workers on port {}",
        worker_amount, port
    );

    let server = HttpServer::new(move || {
        App::new()
            .wrap(actix_web::middleware::from_fn(
                catenary::observability::http_metrics,
            ))
            .app_data(web::Data::new(pool.clone()))
            .app_data(web::Data::new(aspen_chateau_cache.clone()))
            .app_data(web::Data::new(aspen_client_manager.clone()))
            .route("/ws", web::get().to(index))
            .route("/ws/", web::get().to(index))
            .route("/", web::get().to(index_root))
    })
    .workers(worker_amount)
    .bind(("127.0.0.1", port))?
    .run();

    server.await
}

#[cfg(test)]
mod vehicle_protocol_tests {
    use super::*;
    #[test]
    fn existing_subscription_defaults_to_arrivals_only() {
        let message: ClientMessage =
            serde_json::from_str(r#"{"type":"subscribe_trip","chateau":"x","trip_id":"T"}"#)
                .unwrap();
        assert!(matches!(
            message,
            ClientMessage::SubscribeTrip {
                include_vehicle_positions: false,
                ..
            }
        ));
    }
    #[test]
    fn deadhead_subscription_accepts_entity_identity() {
        let message: ClientMessage = serde_json::from_str(
            r#"{"type":"subscribe_vehicle","chateau":"x","gtfs_rt_id":"entity"}"#,
        )
        .unwrap();
        assert!(
            matches!(message, ClientMessage::SubscribeVehicle { vehicle_id: None, gtfs_rt_id: Some(id), .. } if id == "entity")
        );
    }
}
