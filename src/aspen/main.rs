// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Attribution cannot be removed

#![deny(
    clippy::mutable_key_type,
    clippy::map_entry,
    clippy::boxed_local,
    clippy::let_unit_value,
    clippy::redundant_allocation,
    clippy::bool_comparison,
    clippy::bind_instead_of_map,
    clippy::vec_box,
    clippy::while_let_loop,
    clippy::useless_asref,
    clippy::repeat_once,
    clippy::deref_addrof,
    clippy::suspicious_map,
    clippy::arc_with_non_send_sync,
    clippy::single_char_pattern,
    clippy::for_kv_map,
    clippy::let_unit_value,
    clippy::iter_nth,
    clippy::iter_cloned_collect
)]

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

use ahash::AHashSet;
use catenary::catenaryconfig;
use catenary::postgres_tools::make_async_pool;
use catenary::{aspen::lib::*, id_cleanup};
use clap::Parser;
use compact_str::CompactString;
use futures::{future, prelude::*};
use rand::prelude::*;
use std::net::Ipv6Addr;
use std::sync::Arc;
use std::{
    fs,
    net::{IpAddr, SocketAddr},
    path::Path,
    time::Duration,
};
use tarpc::{
    context,
    server::{self, Channel, incoming::Incoming},
    tokio_serde::formats::Bincode,
};
use tokio::sync::Mutex;

use uuid::Uuid;
mod basic_vehicle_history;
mod delay_calculation;
mod import_alpenrose;
mod route_type_overrides;
mod stop_time_logic;
mod train_formation_cache_and_conversion;
mod trajectory;
pub mod trip_id_assigner_with_known_route_and_known_trip_updates;
use ahash::AHashMap;
use catenary::agency_specific_types::mta_subway;
use catenary::aspen_dataset::GtfsRtType;
use catenary::aspen_dataset::*;
use catenary::postgres_tools::CatenaryPostgresPool;
use crossbeam::deque::Injector;
use gtfs_realtime::FeedMessage;
use scc::HashMap as SccHashMap;
use std::error::Error;
mod async_threads_alpenrose;
mod metrolink_california_additions;
use crate::id_cleanup::gtfs_rt_correct_route_id_string;
use catenary::compact_rt_v2::CompactFeedMessageV2;
use catenary::parse_gtfs_rt_message;
use rand::Rng;
use std::collections::{HashMap, HashSet};
mod alerts_responder;
mod aspen_assignment;
use catenary::rt_recent_history::RtCacheEntry;
use catenary::rt_recent_history::RtKey;
use ecow::EcoString;
use flate2::Compression;
use flate2::read::ZlibDecoder;
use prost::Message;
use rand::distr::Uniform;
use rand::rng;
use rayon::prelude::*;
use std::io::Read;
use std::io::Write;
use std::time::Instant;

mod alerts_processing;
mod sncf_siri_alerts;

mod persistence;
mod sbb_downloads;
mod track_number;

#[derive(PartialEq, Eq, PartialOrd, Ord, Clone, Copy)]
pub struct GtfsRealtimeHashStore {
    vehicles: Option<u64>,
    trips: Option<u64>,
    alerts: Option<u64>,
}

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(
        long,
        help = "Enable detailed CPU profiling logs for realtime processing"
    )]
    cpu_profile: bool,
}

// This is the type that implements the generated AspenServer trait. It is the business logic
// and is used to start the server.
#[derive(Clone)]
pub struct AspenServer {
    //pub addr: SocketAddr,
    pub worker_id: Arc<String>, // Worker Id for this instance of Aspen
    pub authoritative_data_store:
        Arc<SccHashMap<String, Arc<catenary::compressed_aspen_dataset::CompressedAspenisedData>>>,
    pub authoritative_trajectory_data_store:
        Arc<SccHashMap<String, Arc<catenary::aspen_dataset::AspenTrajectoryStore>>>,
    // Backed up in redis as well, program can be shut down and restarted without data loss
    pub authoritative_gtfs_rt_store:
        Arc<SccHashMap<(String, GtfsRtType), Arc<CompactFeedMessageV2>>>,
    pub conn_pool: Arc<CatenaryPostgresPool>,
    pub authoritative_trip_updates_by_gtfs_feed_history:
        Arc<SccHashMap<CompactString, AHashMap<RtKey, RtCacheEntry>>>,
    pub alpenrose_to_process_queue: async_threads_alpenrose::AlpenroseWorkQueue,
    pub alpenrose_to_process_queue_chateaux:
        Arc<parking_lot::Mutex<HashMap<String, ChateauWorkState>>>,
    pub rough_hash_of_gtfs_rt: Arc<SccHashMap<(String, GtfsRtType), u64>>,
    pub hash_of_raw_gtfs_rt_protobuf: Arc<SccHashMap<String, GtfsRealtimeHashStore>>,
    pub backup_data_store:
        Arc<SccHashMap<String, Arc<catenary::compressed_aspen_dataset::CompressedAspenisedData>>>,
    pub backup_gtfs_rt_store: Arc<SccHashMap<(String, GtfsRtType), Arc<CompactFeedMessageV2>>>,
    pub backup_trip_updates_by_gtfs_feed_history:
        Arc<SccHashMap<CompactString, AHashMap<RtKey, RtCacheEntry>>>,
    pub etcd_addresses: Arc<Vec<String>>,
    pub etcd_connect_options: Arc<Option<etcd_client::ConnectOptions>>,
    pub worker_etcd_lease_id: i64,
    pub timestamps_of_gtfs_rt: Arc<SccHashMap<(String, GtfsRtType), u64>>,
    pub sbb_formation_cache: sbb_downloads::SbbFormationStore,
}

impl AspenServer {
    async fn enqueue_alpenrose_work(&self, task: ProcessAlpenroseData) {
        let key = task.chateau_id.clone();

        let should_enqueue = {
            let mut queued_chateaux = self.alpenrose_to_process_queue_chateaux.lock();

            if let Some(state) = queued_chateaux.get_mut(&key) {
                state.dirty = true;
                state.last_task = task.clone();
                false
            } else {
                queued_chateaux.insert(
                    key,
                    ChateauWorkState {
                        queued_or_running: true,
                        dirty: false,
                        last_task: task.clone(),
                    },
                );
                true
            }
        };

        if should_enqueue {
            self.alpenrose_to_process_queue.push(task);
        }
    }
}

impl AspenRpc for AspenServer {
    async fn get_realtime_stops(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
        stop_ids: Vec<String>,
    ) -> Option<AHashMap<String, AspenisedStop>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };

        let mut stop_ids_set = AHashSet::new();
        for stop_id in &stop_ids {
            stop_ids_set.insert(stop_id.clone());
        }

        let mut stops: AHashMap<String, AspenisedStop> = AHashMap::new();

        for stop_id in stop_ids_set {
            if let Some(stop) = aspenised_data
                .metadata()
                .stop_id_to_stop
                .get(stop_id.as_str())
            {
                stops.insert(stop_id, stop.clone());
            } else {
                println!("Stop not found for stop id {}", stop_id);
            }
        }

        Some(stops)
    }

    async fn get_sbb_formation(
        self,
        _context: tarpc::context::Context,
        train_number: u64,
        operation_date: Option<String>,
        agency_name: String,
    ) -> Option<catenary::sbb_formation_types::SbbFormationData> {
        let date = operation_date.unwrap_or_else(|| {
            catenary::time_compat::utc_now()
                .format("%Y-%m-%d")
                .to_string()
        });
        let evu = sbb_downloads::evu_for_agency_name(&agency_name)?;
        let key = sbb_downloads::formation_cache_key(&date, evu, train_number);
        let guard = self.sbb_formation_cache.read().await;
        guard.get(&key).cloned().flatten()
    }

    async fn get_routing_source_page(
        self,
        _context: context::Context,
        request: catenary::routing_common::realtime_source::RoutingSourcePageRequest,
    ) -> Option<catenary::routing_common::realtime_source::RoutingSourcePage> {
        let snapshot = {
            let guard = self
                .authoritative_data_store
                .get_async(&request.chateau_id)
                .await?;
            Arc::clone(guard.get())
        };
        // The authoritative snapshot is already compressed. Only the selected
        // page is projected into routing-related fields, never the full feed.
        tokio::task::spawn_blocking(move || {
            catenary::routing_common::realtime_source::project_routing_source_page(
                &snapshot, &request,
            )
        })
        .await
        .ok()
    }

    async fn full_trip_updates_dataset_dump(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
    ) -> Option<AHashMap<CompactString, AspenisedTripUpdate>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        match tokio::task::spawn_blocking(move || aspenised_data.trip_updates().to_expanded()).await
        {
            Ok(trips) => Some(trips),
            Err(error) => {
                eprintln!("Failed to expand Aspen trips for {chateau_id}: {error}");
                None
            }
        }
    }

    async fn get_shape(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
        shape_id: String,
    ) -> Option<EcoString> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let shape = aspenised_data
            .metadata()
            .shape_id_to_shape
            .get(shape_id.as_str());

        match shape {
            Some(shape) => shape.clone(),
            None => {
                println!("Shape not found for shape id {}", shape_id);
                None
            }
        }
    }

    async fn trip_mod_lookup_for_trip_id_service_day(
        self,
        _: context::Context,
        chateau_id: String,
        trip_id: String,
        service_day: chrono::NaiveDate,
    ) -> Option<AspenisedTripModification> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let trip_modification_ids = aspenised_data
            .metadata()
            .trip_id_to_trip_modification_ids
            .get(trip_id.as_str());

        let mut trip_modifications: Vec<&AspenisedTripModification> = vec![];

        if let Some(trip_modification_ids) = trip_modification_ids {
            for trip_modification_id in trip_modification_ids {
                if let Some(trip_modification) = aspenised_data
                    .metadata()
                    .trip_modifications
                    .get(trip_modification_id.as_str())
                {
                    trip_modifications.push(trip_modification);
                } else {
                    println!(
                        "Trip modification not found for modification id {}",
                        trip_modification_id
                    );
                }
            }
        }

        let trip_modification = trip_modifications
            .iter()
            .find(|trip_modification| trip_modification.service_dates.contains(&service_day));

        match trip_modification {
            Some(trip_modification) => Some((*trip_modification).to_owned()),
            None => {
                println!("Trip modification not found for trip id {}", trip_id);
                None
            }
        }
    }

    async fn get_departure_realtime(
        self,
        _: context::Context,
        chateau_id: String,
        trip_ids: Vec<String>,
        stop_ids: Vec<String>,
    ) -> Option<catenary::departure_realtime::DepartureRealtime> {
        let data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        Some(catenary::departure_realtime::select_departure_realtime(
            &data, trip_ids, stop_ids,
        ))
    }

    async fn get_trip_modification(
        self,
        _: context::Context,
        chateau_id: String,
        modification_id: String,
    ) -> Option<AspenisedTripModification> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let trip_modification = aspenised_data
            .metadata()
            .trip_modifications
            .get(modification_id.as_str());

        match trip_modification {
            Some(trip_modification) => Some(trip_modification.clone()),
            None => {
                println!(
                    "Trip modification not found for modification id {}",
                    modification_id
                );
                None
            }
        }
    }

    async fn get_nonscheduled_trips_updates_from_stop_ids(
        self,
        _: context::Context,
        chateau_id: String,
        stop_ids: Vec<String>,
    ) -> Option<Vec<AspenisedTripUpdate>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let mut trip_update_ids_to_get: AHashSet<EcoString> = AHashSet::new();

        for stop_id in &stop_ids {
            if let Some(trip_update_ids) = aspenised_data
                .metadata()
                .stop_id_to_non_scheduled_trip_ids
                .get(stop_id.as_str())
            {
                for trip_update_id in trip_update_ids {
                    trip_update_ids_to_get.insert(trip_update_id.clone());
                }
            }
        }

        let mut trip_data_to_send: Vec<AspenisedTripUpdate> = vec![];

        for trip_update_id in trip_update_ids_to_get.iter() {
            if let Some(trip_update) = aspenised_data.trip_updates().get(trip_update_id.as_str()) {
                trip_data_to_send.push(trip_update.to_owned())
            }
        }

        Some(trip_data_to_send)
    }

    async fn get_trip_modifications(
        self,
        _: context::Context,
        chateau_id: String,
        modification_ids: Vec<String>,
    ) -> Option<AHashMap<String, AspenisedTripModification>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let mut trip_modifications: AHashMap<String, AspenisedTripModification> = AHashMap::new();

        for modification_id in &modification_ids {
            if let Some(trip_modification) = aspenised_data
                .metadata()
                .trip_modifications
                .get(modification_id.as_str())
            {
                trip_modifications.insert(modification_id.clone(), trip_modification.clone());
            } else {
                println!(
                    "Trip modification not found for modification id {}",
                    modification_id
                );
            }
        }

        Some(trip_modifications)
    }

    async fn hello(self, _: context::Context, name: String) -> String {
        let sleep_time = Duration::from_millis(
            Uniform::new_inclusive(1, 10)
                .expect("NOT VALID RANGE")
                .sample(&mut rng()),
        );
        tokio::time::sleep(sleep_time).await;
        format!("Hello, {name}! You are connected")
    }

    async fn get_all_trips_with_ids(
        self,
        _ctx: context::Context,
        chateau_id: String,
        trip_ids: Vec<String>,
    ) -> Option<TripsSelectionResponse> {
        let authoritative_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let trip_id_list = trip_ids.iter().cloned().collect::<AHashSet<String>>();

        let mut trip_id_to_trip_update_ids: AHashMap<String, Vec<String>> = AHashMap::new();
        let mut trip_updates: AHashMap<String, AspenisedTripUpdate> = AHashMap::new();

        for trip_id in trip_id_list {
            if let Some(trip_update_id_list) = authoritative_data
                .metadata()
                .trip_updates_lookup_by_trip_id_to_trip_update_ids
                .get(trip_id.as_str())
            {
                trip_id_to_trip_update_ids.insert(
                    trip_id.clone(),
                    trip_update_id_list
                        .iter()
                        .map(|x| x.to_string())
                        .collect::<Vec<String>>(),
                );

                for trip_update_id in trip_update_id_list {
                    if let Some(trip_update) = authoritative_data
                        .trip_updates()
                        .get(trip_update_id.as_str())
                    {
                        trip_updates.insert(trip_update_id.to_string(), trip_update.to_owned());
                    }
                }
            }
        }

        let relevant_stop_ids: AHashSet<&str> = trip_updates
            .values()
            .flat_map(|tu| {
                tu.stop_time_update
                    .iter()
                    .filter_map(|stu| stu.stop_id.as_deref())
            })
            .collect();

        let stop_id_to_parent_id: AHashMap<String, String> = relevant_stop_ids
            .iter()
            .filter_map(|stop_id| {
                authoritative_data
                    .metadata()
                    .stop_id_to_parent_id
                    .get(*stop_id)
                    .map(|parent| (stop_id.to_string(), parent.to_string()))
            })
            .collect();

        Some(TripsSelectionResponse {
            trip_updates,
            trip_id_to_trip_update_ids,
            stop_id_to_parent_id,
        })
    }

    async fn get_all_trips_with_route_ids(
        self,
        _ctx: context::Context,
        chateau_id: String,
        route_ids: Vec<String>,
    ) -> Option<TripsSelectionResponse> {
        let start_of_function = std::time::Instant::now();

        let authoritative_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let time_it_took_to_peek = start_of_function.elapsed();
        println!(
            "Time it took to peek: {}ms",
            time_it_took_to_peek.as_millis()
        );

        let route_id_list = route_ids.iter().cloned().collect::<AHashSet<String>>();

        let mut trip_id_to_trip_update_ids: AHashMap<String, Vec<String>> = AHashMap::new();
        let mut trip_updates: AHashMap<String, AspenisedTripUpdate> = AHashMap::new();

        for route_id in route_id_list {
            if let Some(trip_update_id_list) = authoritative_data
                .metadata()
                .trip_updates_lookup_by_route_id_to_trip_update_ids
                .get(route_id.as_str())
            {
                for trip_update_id in trip_update_id_list {
                    if let Some(trip_update) = authoritative_data
                        .trip_updates()
                        .get(trip_update_id.as_str())
                    {
                        trip_updates.insert(trip_update_id.to_string(), trip_update.to_owned());

                        if let Some(trip_id) = trip_update.trip().trip_id {
                            trip_id_to_trip_update_ids
                                .entry(trip_id.to_string())
                                .or_default()
                                .push(trip_update_id.to_string());
                        }
                    }
                }
            }
        }

        let relevant_stop_ids: AHashSet<&str> = trip_updates
            .values()
            .flat_map(|tu| {
                tu.stop_time_update
                    .iter()
                    .filter_map(|stu| stu.stop_id.as_deref())
            })
            .collect();

        let stop_id_to_parent_id: AHashMap<String, String> = relevant_stop_ids
            .iter()
            .filter_map(|stop_id| {
                authoritative_data
                    .metadata()
                    .stop_id_to_parent_id
                    .get(*stop_id)
                    .map(|parent| (stop_id.to_string(), parent.to_string()))
            })
            .collect();

        let time_it_took_to_process = start_of_function.elapsed();
        println!(
            "Time it took to process trips_with_route_ids: {}ms, with {} trip updates",
            time_it_took_to_process.as_millis(),
            trip_updates.len()
        );

        Some(TripsSelectionResponse {
            trip_updates,
            trip_id_to_trip_update_ids,
            stop_id_to_parent_id,
        })
    }

    async fn get_gtfs_rt(
        self,
        _: context::Context,
        realtime_feed_id: String,
        feed_type: catenary::aspen_dataset::GtfsRtType,
    ) -> Option<Vec<u8>> {
        let pair = self
            .authoritative_gtfs_rt_store
            .get_async(&(realtime_feed_id, feed_type))
            .await;

        match pair {
            Some(pair) => {
                let message: &CompactFeedMessageV2 = pair.get().as_ref();
                let message = message.to_feed_message();

                Some(message.encode_to_vec())
            }
            None => None,
        }
    }

    async fn get_gtfs_rt_timestamps(
        self,
        _: context::Context,
        realtime_feed_id: String,
    ) -> GtfsRtTimestamps {
        feed_timestamps::get_gtfs_rt_timestamps(
            &self.authoritative_gtfs_rt_store,
            &realtime_feed_id,
        )
        .await
    }

    async fn get_gtfs_rt_compressed(
        self,
        _: context::Context,
        realtime_feed_id: String,
        feed_type: catenary::aspen_dataset::GtfsRtType,
    ) -> Option<Vec<u8>> {
        let pair = self
            .authoritative_gtfs_rt_store
            .get_async(&(realtime_feed_id, feed_type))
            .await;

        match pair {
            Some(pair) => {
                let message: &CompactFeedMessageV2 = pair.get().as_ref();
                let message = message.to_feed_message();

                let mut d = flate2::write::ZlibEncoder::new(Vec::new(), Compression::default());

                let bytes = message.encode_to_vec();

                d.write_all(bytes.as_slice()).unwrap();

                let compressed_bytes = d.finish().unwrap();

                Some(compressed_bytes)
            }
            None => None,
        }
    }

    async fn get_alerts_from_route_id(
        self,
        _: context::Context,
        chateau_id: String,
        route_id: String,
    ) -> Option<Vec<(String, AspenisedAlert)>> {
        alerts_responder::get_alerts_from_route_id(
            Arc::clone(&self.authoritative_data_store),
            &chateau_id,
            &route_id,
        )
    }

    async fn get_alerts_from_stop_id(
        self,
        _: context::Context,
        chateau_id: String,
        stop_id: String,
    ) -> Option<Vec<(String, AspenisedAlert)>> {
        alerts_responder::get_alerts_from_stop_id(
            Arc::clone(&self.authoritative_data_store),
            &chateau_id,
            &stop_id,
        )
    }

    async fn get_alert_from_stop_ids(
        self,
        _: context::Context,
        chateau_id: String,
        stop_ids: Vec<String>,
    ) -> Option<AlertsforManyStops> {
        alerts_responder::get_alert_from_stop_ids(
            Arc::clone(&self.authoritative_data_store),
            &chateau_id,
            stop_ids,
        )
    }

    async fn get_alert_from_trip_id(
        self,
        _: context::Context,
        chateau_id: String,
        trip_id: String,
    ) -> Option<Vec<(String, AspenisedAlert)>> {
        alerts_responder::get_alert_from_trip_id(
            Arc::clone(&self.authoritative_data_store),
            &chateau_id,
            &trip_id,
        )
    }

    async fn from_alpenrose_compressed(
        self,
        _: context::Context,
        chateau_id: String,
        realtime_feed_id: String,
        vehicles: Option<Vec<u8>>,
        trips: Option<Vec<u8>>,
        alerts: Option<Vec<u8>>,
        has_vehicles: bool,
        has_trips: bool,
        has_alerts: bool,
        vehicles_response_code: Option<u16>,
        trips_response_code: Option<u16>,
        alerts_response_code: Option<u16>,
        time_of_submission_ms: u64,
        alerts_dupe_trips: bool,
    ) -> bool {
        //decompress using flate2

        //   if new_data_status_from_timestamps {
        if true {
            let vehicles_gtfs_rt = match vehicles_response_code {
                Some(200) => match vehicles {
                    Some(v) => {
                        let mut d = ZlibDecoder::new(v.as_slice());
                        let mut decompressed_bytes = Vec::new();
                        d.read_to_end(&mut decompressed_bytes).unwrap();

                        match parse_gtfs_rt_message(decompressed_bytes.as_slice()) {
                            Ok(v) => Some(gtfs_rt_correct_route_id_string(
                                id_cleanup::gtfs_rt_cleanup(v),
                                realtime_feed_id.as_str(),
                            )),
                            Err(e) => {
                                eprintln!("Error decoding vehicles (compressed): {}", e);
                                None
                            }
                        }
                    }
                    None => None,
                },
                _ => None,
            };

            let mut vehicles_gtfs_rt = vehicles_gtfs_rt.map(|gtfs_rt_feed| match realtime_feed_id
                .as_str()
            {
                "f-amtrak~rt" => amtrak_gtfs_rt::filter_capital_corridor(gtfs_rt_feed),
                "f-metrolinktrains~rt" => {
                    metrolink_california_additions::filter_gtfs_rt_vehicle_positions(gtfs_rt_feed)
                }
                _ => gtfs_rt_feed,
            });

            if realtime_feed_id == "f-metro~losangeles~bus~rt"
                || realtime_feed_id == "f-r7h-translink~rt"
            {
                if let Some(v) = &mut vehicles_gtfs_rt {
                    //remove anything from the route id that is the hyphen - or after

                    for vehicle_position in v.entity.iter_mut() {
                        if let Some(vehicle) = &mut vehicle_position.vehicle {
                            if let Some(id) = &mut vehicle.trip {
                                if let Some(route_id) = &mut id.route_id {
                                    let route_id_new = route_id.as_str();
                                    let route_id_new = route_id_new.split('-').next().unwrap();
                                    *route_id = route_id_new.to_string();
                                }
                            }
                        }
                    }
                }
            }

            if chateau_id == "chicagotransitauthority" {
                if let Some(v) = &mut vehicles_gtfs_rt {
                    for entity in v.entity.iter_mut() {
                        if let Some(vehicle) = &mut entity.vehicle {
                            let route_id = vehicle.trip.as_ref().and_then(|t| t.route_id.as_ref());
                            let vehicle_id = vehicle
                                .vehicle
                                .as_ref()
                                .and_then(|vd| vd.id.as_ref())
                                .unwrap_or(&entity.id)
                                .clone();
                            if let Some(r_id) = route_id {
                                let new_id = format!("{}-{}", r_id, vehicle_id);
                                entity.id = new_id.clone();
                                if let Some(vd) = &mut vehicle.vehicle {
                                    vd.id = Some(new_id);
                                }
                            }
                        }
                    }
                }
            }

            //delete stop times
            if let Some(v) = &mut vehicles_gtfs_rt {
                for vehicle_position in v.entity.iter_mut() {
                    if let Some(trip_update) = &mut vehicle_position.trip_update {
                        if !trip_update.stop_time_update.is_empty() {
                            trip_update.stop_time_update = vec![];
                        }
                    }
                }
            }

            let trips_gtfs_rt = match trips_response_code {
                Some(200) => match trips {
                    Some(t) => {
                        let mut d = ZlibDecoder::new(t.as_slice());
                        let mut decompressed_bytes = Vec::new();
                        d.read_to_end(&mut decompressed_bytes).unwrap();
                        match parse_gtfs_rt_message(decompressed_bytes.as_slice()) {
                            Ok(t) => Some(gtfs_rt_correct_route_id_string(
                                id_cleanup::gtfs_rt_cleanup(t),
                                realtime_feed_id.as_str(),
                            )),
                            Err(e) => {
                                eprintln!(
                                    "Error decoding trips (compressed): {} {}",
                                    realtime_feed_id, e
                                );
                                None
                            }
                        }
                    }
                    None => None,
                },
                _ => None,
            };

            let mut trips_gtfs_rt = trips_gtfs_rt;

            if realtime_feed_id == "f-u09-île~de~france~mobilités~rt" {
                if let Some(t) = &mut trips_gtfs_rt {
                    for entity in t.entity.iter_mut() {
                        if let Some(trip_update) = &mut entity.trip_update {
                            trip_update.trip.start_time = None;
                        }
                    }
                }
            }

            let mut trips_gtfs_rt =
                trips_gtfs_rt.map(|gtfs_rt_feed| match realtime_feed_id.as_str() {
                    "f-amtrak~rt" => amtrak_gtfs_rt::filter_capital_corridor(gtfs_rt_feed),
                    _ => gtfs_rt_feed,
                });

            if realtime_feed_id == "f-metro~losangeles~bus~rt"
                || "f-r7h-translink~rt" == realtime_feed_id
            {
                if let Some(t) = &mut trips_gtfs_rt {
                    //remove anything from the route id that is the hyphen - or after

                    for entity in t.entity.iter_mut() {
                        if let Some(trip_update) = &mut entity.trip_update {
                            if let Some(route_id) = &mut trip_update.trip.route_id {
                                let route_id_new = route_id.as_str();
                                let route_id_new = route_id_new.split('-').next().unwrap();
                                *route_id = route_id_new.to_string();
                            }
                        }
                    }
                }
            }

            let mut alerts_gtfs_rt = match alerts_dupe_trips {
                true => trips_gtfs_rt.clone(),
                false => match alerts_response_code {
                    Some(200) => match alerts {
                        Some(a) => {
                            let mut d = ZlibDecoder::new(a.as_slice());
                            let mut decompressed_bytes = Vec::new();
                            d.read_to_end(&mut decompressed_bytes).unwrap();
                            match parse_gtfs_rt_message(decompressed_bytes.as_slice()) {
                                Ok(a) => Some(id_cleanup::gtfs_rt_cleanup(a)),
                                Err(e) => {
                                    eprintln!(
                                        "Error decoding alerts (compressed): {} {}",
                                        realtime_feed_id, e
                                    );
                                    None
                                }
                            }
                        }
                        None => None,
                    },
                    _ => None,
                },
            };

            //delete stop time updates
            if let Some(a) = &mut alerts_gtfs_rt {
                for entity in a.entity.iter_mut() {
                    if let Some(trip_update) = &mut entity.trip_update {
                        if !trip_update.stop_time_update.is_empty() {
                            trip_update.stop_time_update = vec![];
                        }
                    }
                }
            }

            if realtime_feed_id == "f-metro~losangeles~bus~rt"
                || "f-r7h-translink~rt" == realtime_feed_id
            {
                if let Some(a) = &mut alerts_gtfs_rt {
                    //remove anything from the route id that is the hyphen - or after

                    for entity in a.entity.iter_mut() {
                        if let Some(alert) = &mut entity.alert {
                            //iter through each informed entity

                            for informed_entity in alert.informed_entity.iter_mut() {
                                if let Some(route_id) = &mut informed_entity.route_id {
                                    let route_id_new = route_id.as_str();
                                    let route_id_new = route_id_new.split('-').next().unwrap();
                                    *route_id = route_id_new.to_string();
                                }
                            }
                        }
                    }
                }
            }

            //get and update raw gtfs_rt data

            //  println!("Parsed FeedMessages for {}", realtime_feed_id);

            let mut new_data = false;

            let hash_data_start = Instant::now();

            if let Some(vehicles_gtfs_rt) = &vehicles_gtfs_rt {
                if !new_data {
                    let new_data_v = contains_new_data(
                        &self,
                        &realtime_feed_id,
                        GtfsRtType::VehiclePositions,
                        vehicles_gtfs_rt,
                    );

                    if new_data_v {
                        new_data = new_data_v;
                    }
                }

                let _ = save_timestamps(
                    &self,
                    &realtime_feed_id,
                    GtfsRtType::VehiclePositions,
                    vehicles_gtfs_rt,
                );
            }

            if let Some(trips_gtfs_rt) = &trips_gtfs_rt {
                if !new_data {
                    let new_data_t = contains_new_data(
                        &self,
                        &realtime_feed_id,
                        GtfsRtType::TripUpdates,
                        trips_gtfs_rt,
                    );

                    if new_data_t {
                        new_data = new_data_t;
                    }
                }

                let _ = save_timestamps(
                    &self,
                    &realtime_feed_id,
                    GtfsRtType::TripUpdates,
                    trips_gtfs_rt,
                );
            }

            if let Some(alerts_gtfs_rt) = &alerts_gtfs_rt {
                if !new_data {
                    let new_data_a = contains_new_data(
                        &self,
                        &realtime_feed_id,
                        GtfsRtType::Alerts,
                        alerts_gtfs_rt,
                    );

                    if new_data_a {
                        new_data = new_data_a;
                    }
                }

                let _ =
                    save_timestamps(&self, &realtime_feed_id, GtfsRtType::Alerts, alerts_gtfs_rt);
            }

            if realtime_feed_id.contains("unwire") {
                //always treat as new data
                new_data = true;
            }

            if new_data
                || chateau_id.as_str() == "dallasarearapidtransit"
                || chateau_id.as_str() == "fortworthtransportationauthority"
            {
                if let Some(vehicles_gtfs_rt) = vehicles_gtfs_rt {
                    upsert_compact_feed(
                        &self.authoritative_gtfs_rt_store,
                        &realtime_feed_id,
                        GtfsRtType::VehiclePositions,
                        vehicles_gtfs_rt,
                    )
                    .await;
                }

                if let Some(trip_gtfs_rt) = trips_gtfs_rt {
                    upsert_compact_feed(
                        &self.authoritative_gtfs_rt_store,
                        &realtime_feed_id,
                        GtfsRtType::TripUpdates,
                        trip_gtfs_rt,
                    )
                    .await;
                }

                if let Some(alerts_gtfs_rt) = alerts_gtfs_rt {
                    upsert_compact_feed(
                        &self.authoritative_gtfs_rt_store,
                        &realtime_feed_id,
                        GtfsRtType::Alerts,
                        alerts_gtfs_rt,
                    )
                    .await;
                }
            }

            let hash_data_duration = hash_data_start.elapsed();

            //println!(
            //    "wrote {realtime_feed_id} in chateau {chateau_id}, took {} ms, is new data: {new_data}",
            //    hash_data_duration.as_millis()
            //);

            //   println!("Saved FeedMessages for {}", realtime_feed_id);

            if new_data
                || chateau_id.as_str() == "santacruzmetro"
                || chateau_id.as_str() == "dallasarearapidtransit"
                || chateau_id.as_str() == "fortworthtransportationauthority"
            {
                self.enqueue_alpenrose_work(ProcessAlpenroseData {
                    chateau_id,
                    realtime_feed_id,
                    has_vehicles,
                    has_trips,
                    has_alerts,
                    vehicles_response_code,
                    trips_response_code,
                    alerts_response_code,
                    time_of_submission_ms,
                })
                .await;
            }
        }

        true
    }

    async fn from_alpenrose(
        self,
        _: context::Context,
        chateau_id: String,
        realtime_feed_id: String,
        vehicles: Option<Vec<u8>>,
        trips: Option<Vec<u8>>,
        alerts: Option<Vec<u8>>,
        has_vehicles: bool,
        has_trips: bool,
        has_alerts: bool,
        vehicles_response_code: Option<u16>,
        trips_response_code: Option<u16>,
        alerts_response_code: Option<u16>,
        time_of_submission_ms: u64,
    ) -> bool {
        /*
           let new_v_header_timestamp = vehicles
            .as_ref()
            .map(|x| catenary::timestamp_extraction::get_gtfs_header_timestamp_from_bytes(x.as_slice()))
            .flatten();
        let new_t_header_timestamp = trips
            .as_ref()
            .map(|x| catenary::timestamp_extraction::get_gtfs_header_timestamp_from_bytes(x.as_slice()))
            .flatten();
        let new_a_header_timestamp = alerts
            .as_ref()
            .map(|x| catenary::timestamp_extraction::get_gtfs_header_timestamp_from_bytes(x.as_slice()))
            .flatten();*/

        /*
        let existing_timestamp_v = self
            .timestamps_of_gtfs_rt
            .get(&(realtime_feed_id.clone(), GtfsRtType::VehiclePositions));
        let existing_timestamp_t = self
            .timestamps_of_gtfs_rt
            .get(&(realtime_feed_id.clone(), GtfsRtType::TripUpdates));
        let existing_timestamp_a = self
            .timestamps_of_gtfs_rt
            .get(&(realtime_feed_id.clone(), GtfsRtType::Alerts));

        // if any of the timestamps are None, then we need to update the data
        //otherwise, if any of the timestamps are different, we need to update the data

        let new_data_status_from_timestamps = match (
            new_v_header_timestamp,
            new_t_header_timestamp,
            new_a_header_timestamp,
        ) {
            (
                Some(new_v_header_timestamp),
                Some(new_t_header_timestamp),
                Some(new_a_header_timestamp),
            ) => {
                match (
                    existing_timestamp_v,
                    existing_timestamp_t,
                    existing_timestamp_a,
                ) {
                    (
                        Some(existing_timestamp_v),
                        Some(existing_timestamp_t),
                        Some(existing_timestamp_a),
                    ) => {
                        if new_v_header_timestamp == *existing_timestamp_v.get()
                            && new_t_header_timestamp == *existing_timestamp_t.get()
                            && new_a_header_timestamp == *existing_timestamp_a.get()
                        {
                            println!("Same data as before in feed {}, skipping", realtime_feed_id);
                            false
                        } else {
                            true
                        }
                    }
                    _ => true,
                }
            }
            _ => true,
        };*/

        //   if new_data_status_from_timestamps {
        if true {
            let vehicles_gtfs_rt = match vehicles_response_code {
                Some(200) => match vehicles {
                    Some(v) => match parse_gtfs_rt_message(v.as_slice()) {
                        Ok(v) => Some(gtfs_rt_correct_route_id_string(
                            id_cleanup::gtfs_rt_cleanup(v),
                            realtime_feed_id.as_str(),
                        )),
                        Err(e) => {
                            eprintln!("Error decoding vehicles: {}", e);
                            None
                        }
                    },
                    None => None,
                },
                _ => None,
            };

            let vehicles_gtfs_rt =
                vehicles_gtfs_rt.map(|gtfs_rt_feed| match realtime_feed_id.as_str() {
                    "f-amtrak~rt" => amtrak_gtfs_rt::filter_capital_corridor(gtfs_rt_feed),
                    "f-metrolinktrains~rt" => {
                        metrolink_california_additions::filter_gtfs_rt_vehicle_positions(
                            gtfs_rt_feed,
                        )
                    }
                    _ => gtfs_rt_feed,
                });

            let trips_gtfs_rt = match trips_response_code {
                Some(200) => match trips {
                    Some(t) => match parse_gtfs_rt_message(t.as_slice()) {
                        Ok(t) => Some(gtfs_rt_correct_route_id_string(
                            id_cleanup::gtfs_rt_cleanup(t),
                            realtime_feed_id.as_str(),
                        )),
                        Err(e) => {
                            eprintln!("Error decoding trips: {}", e);
                            None
                        }
                    },
                    None => None,
                },
                _ => None,
            };

            let trips_gtfs_rt = trips_gtfs_rt.map(|gtfs_rt_feed| match realtime_feed_id.as_str() {
                "f-amtrak~rt" => amtrak_gtfs_rt::filter_capital_corridor(gtfs_rt_feed),
                _ => gtfs_rt_feed,
            });

            let alerts_gtfs_rt = match alerts_response_code {
                Some(200) => match alerts {
                    Some(a) => match parse_gtfs_rt_message(a.as_slice()) {
                        Ok(a) => Some(id_cleanup::gtfs_rt_cleanup(a)),
                        Err(e) => {
                            eprintln!("Error decoding alerts: {}", e);
                            None
                        }
                    },
                    None => None,
                },
                _ => None,
            };

            //get and update raw gtfs_rt data

            //  println!("Parsed FeedMessages for {}", realtime_feed_id);

            let mut new_data = false;

            let hash_data_start = Instant::now();

            if let Some(vehicles_gtfs_rt) = &vehicles_gtfs_rt {
                if !new_data {
                    let new_data_v = contains_new_data(
                        &self,
                        &realtime_feed_id,
                        GtfsRtType::VehiclePositions,
                        vehicles_gtfs_rt,
                    );

                    if new_data_v {
                        new_data = new_data_v;
                    }
                }

                let _ = save_timestamps(
                    &self,
                    &realtime_feed_id,
                    GtfsRtType::VehiclePositions,
                    vehicles_gtfs_rt,
                );
            }

            if let Some(trips_gtfs_rt) = &trips_gtfs_rt {
                if !new_data {
                    let new_data_t = contains_new_data(
                        &self,
                        &realtime_feed_id,
                        GtfsRtType::TripUpdates,
                        trips_gtfs_rt,
                    );

                    if new_data_t {
                        new_data = new_data_t;
                    }
                }

                let _ = save_timestamps(
                    &self,
                    &realtime_feed_id,
                    GtfsRtType::TripUpdates,
                    trips_gtfs_rt,
                );
            }

            if let Some(alerts_gtfs_rt) = &alerts_gtfs_rt {
                if !new_data {
                    let new_data_a = contains_new_data(
                        &self,
                        &realtime_feed_id,
                        GtfsRtType::Alerts,
                        alerts_gtfs_rt,
                    );

                    if new_data_a {
                        new_data = new_data_a;
                    }
                }

                let _ =
                    save_timestamps(&self, &realtime_feed_id, GtfsRtType::Alerts, alerts_gtfs_rt);
            }

            if new_data || chateau_id == "uc~irvine~anteater~express" {
                if let Some(vehicles_gtfs_rt) = vehicles_gtfs_rt {
                    let compact = Arc::new(CompactFeedMessageV2::from_feed_message(
                        vehicles_gtfs_rt.clone(),
                    ));
                    self.authoritative_gtfs_rt_store
                        .entry_async((realtime_feed_id.clone(), GtfsRtType::VehiclePositions))
                        .await
                        .and_modify(|gtfs_data| {
                            *gtfs_data = Arc::clone(&compact);
                        })
                        .or_insert(compact);
                }

                if let Some(trip_gtfs_rt) = trips_gtfs_rt {
                    let compact = Arc::new(CompactFeedMessageV2::from_feed_message(
                        trip_gtfs_rt.clone(),
                    ));
                    self.authoritative_gtfs_rt_store
                        .entry_async((realtime_feed_id.clone(), GtfsRtType::TripUpdates))
                        .await
                        .and_modify(|gtfs_data| {
                            *gtfs_data = Arc::clone(&compact);
                        })
                        .or_insert(compact);
                }

                if let Some(alerts_gtfs_rt) = alerts_gtfs_rt {
                    let compact = Arc::new(CompactFeedMessageV2::from_feed_message(
                        alerts_gtfs_rt.clone(),
                    ));
                    self.authoritative_gtfs_rt_store
                        .entry_async((realtime_feed_id.clone(), GtfsRtType::Alerts))
                        .await
                        .and_modify(|gtfs_data| {
                            *gtfs_data = Arc::clone(&compact);
                        })
                        .or_insert(compact);
                }
            }

            let hash_data_duration = hash_data_start.elapsed();

            // println!(
            //     "wrote {realtime_feed_id} in chateau {chateau_id}, took {} ms, is new data: {new_data}",
            //     hash_data_duration.as_millis()
            // );

            //   println!("Saved FeedMessages for {}", realtime_feed_id);

            if new_data {
                self.enqueue_alpenrose_work(ProcessAlpenroseData {
                    chateau_id: chateau_id.clone(),
                    realtime_feed_id,
                    has_vehicles,
                    has_trips,
                    has_alerts,
                    vehicles_response_code,
                    trips_response_code,
                    alerts_response_code,
                    time_of_submission_ms,
                })
                .await;

                //println!("successfully enqueued work for {}", chateau_id);
            }
        }

        true
    }

    async fn get_vehicle_locations(
        self,
        _: context::Context,
        chateau_id: String,
        existing_fasthash_of_routes: Option<u64>,
        route_types_filter: Option<Vec<i16>>,
    ) -> Option<GetVehicleLocationsResponse> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let fast_hash_of_routes = aspenised_data.metadata().vehicle_routes_cache_hash;

        Some(GetVehicleLocationsResponse {
            vehicle_route_cache: {
                let send_nothing = match &existing_fasthash_of_routes {
                    Some(existing_fasthash_of_routes) => {
                        existing_fasthash_of_routes == &fast_hash_of_routes
                    }
                    None => false,
                };

                if send_nothing {
                    None
                } else {
                    match &route_types_filter {
                        Some(route_types_filter) => {
                            let filtered_vehicle_routes_cache = aspenised_data
                                .metadata()
                                .vehicle_routes_cache
                                .iter()
                                .filter(|(_route_id, route_info)| {
                                    route_types_filter.contains(&route_info.route_type)
                                })
                                .map(|(a, b)| (a.clone(), b.clone()))
                                .collect::<AHashMap<_, _>>();

                            Some(filtered_vehicle_routes_cache)
                        }
                        None => Some(aspenised_data.metadata().vehicle_routes_cache.clone()),
                    }
                }
            },
            vehicle_positions: match &route_types_filter {
                Some(route_types_filter) => {
                    let filtered_vehicle_positions = aspenised_data
                        .metadata()
                        .vehicle_positions
                        .iter()
                        .filter(
                            |(_gtfs_id, vehicle_position)| match &vehicle_position.route_type {
                                route_type => route_types_filter.contains(route_type),
                            },
                        )
                        .map(|(a, b)| (a.clone(), b.clone()))
                        .collect::<AHashMap<_, _>>();

                    filtered_vehicle_positions
                }
                None => aspenised_data.metadata().vehicle_positions.clone(),
            },
            hash_of_routes: fast_hash_of_routes,
            last_updated_time_ms: aspenised_data.metadata().last_updated_time_ms,
        })
    }

    async fn get_vehicle_locations_with_route_filtering(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
        existing_fasthash_of_routes: Option<u64>,
        route_ids: Option<Vec<String>>,
    ) -> Option<GetVehicleLocationsResponse> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let fast_hash_of_routes = aspenised_data.metadata().vehicle_routes_cache_hash;

        let vehicle_pos_new = aspenised_data
            .metadata()
            .vehicle_positions
            .iter()
            .filter(|(_key, value)| match &route_ids {
                Some(route_ids_filter_input) => match &value.trip {
                    None => false,
                    Some(trip) => match &trip.route_id {
                        None => false,
                        Some(route_id) => route_ids_filter_input.contains(&route_id),
                    },
                },
                None => false,
            })
            .map(|(a, b)| (a.clone(), b.clone()))
            .collect::<AHashMap<_, _>>();

        Some(GetVehicleLocationsResponse {
            vehicle_route_cache: match existing_fasthash_of_routes {
                Some(existing_fasthash_of_routes) => {
                    match existing_fasthash_of_routes == fast_hash_of_routes {
                        true => None,
                        false => Some(aspenised_data.metadata().vehicle_routes_cache.clone()),
                    }
                }
                None => Some(aspenised_data.metadata().vehicle_routes_cache.clone()),
            },
            vehicle_positions: vehicle_pos_new,
            hash_of_routes: fast_hash_of_routes,
            last_updated_time_ms: aspenised_data.metadata().last_updated_time_ms,
        })
    }

    async fn get_active_routes_in_bbox(
        self,
        _: tarpc::context::Context,
        chateau_id: String,
        min_lon: f64,
        min_lat: f64,
        max_lon: f64,
        max_lat: f64,
    ) -> Option<Vec<String>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let mut active_routes = std::collections::HashSet::new();
        let search_envelope = rstar::AABB::from_corners([min_lon, min_lat], [max_lon, max_lat]);

        for rtree in aspenised_data
            .metadata()
            .vehicle_positions_rtree_by_route_type
            .values()
        {
            for vehicle_bbox in rtree.locate_in_envelope_intersecting(&search_envelope) {
                if let Some(vehicle_pos) = aspenised_data
                    .metadata()
                    .vehicle_positions
                    .get(&vehicle_bbox.vehicle_id)
                {
                    if let Some(trip) = &vehicle_pos.trip {
                        if let Some(route_id) = &trip.route_id {
                            active_routes.insert(route_id.clone());
                        }
                    }
                }
            }
        }
        Some(active_routes.into_iter().collect())
    }

    async fn get_single_vehicle_location_from_gtfsid(
        self,
        _: context::Context,
        chateau_id: String,
        gtfs_id: String,
    ) -> Option<AspenisedVehiclePosition> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let vehicle_position = aspenised_data.metadata().vehicle_positions.get(&gtfs_id);

        match vehicle_position {
            Some(vehicle_position) => Some(vehicle_position.clone()),
            None => {
                println!("Vehicle position not found for gtfs id {}", gtfs_id);
                None
            }
        }
    }

    async fn get_single_vehicle_location_from_vehicle_label(
        self,
        _: context::Context,
        chateau_id: String,
        vehicle_id: String,
    ) -> Option<AspenisedVehiclePosition> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let gtfs_id = aspenised_data
            .metadata()
            .vehicle_label_to_gtfs_id
            .get(&vehicle_id);

        match gtfs_id {
            Some(gtfs_id) => {
                let vehicle_position = aspenised_data.metadata().vehicle_positions.get(gtfs_id);

                match vehicle_position {
                    Some(vehicle_position) => Some(vehicle_position.clone()),
                    None => {
                        println!("Vehicle position not found for gtfs id {}", gtfs_id);
                        None
                    }
                }
            }
            None => None,
        }
    }

    async fn get_trip_updates_from_route_ids(
        self,
        _: context::Context,
        chateau_id: String,
        route_ids: Vec<String>,
    ) -> Option<Vec<AspenisedTripUpdate>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let mut data_out: Vec<AspenisedTripUpdate> = Vec::new();

        for route_id in &route_ids {
            let trip_updates_id_list = aspenised_data
                .metadata()
                .trip_updates_lookup_by_route_id_to_trip_update_ids
                .get(route_id.as_str());

            if let Some(trip_update_ids) = trip_updates_id_list {
                for trip_update_id in trip_update_ids.iter() {
                    let trip_update = aspenised_data.trip_updates().get(trip_update_id.as_str());

                    if let Some(trip_update) = trip_update {
                        data_out.push(trip_update.to_owned());
                    }
                }
            }
        }

        Some(data_out)
    }

    async fn get_trip_updates_from_trip_id(
        self,
        _: context::Context,
        chateau_id: String,
        trip_id: String,
    ) -> Option<Vec<AspenisedTripUpdate>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let trip_updates_id_list = aspenised_data
            .metadata()
            .trip_updates_lookup_by_trip_id_to_trip_update_ids
            .get(trip_id.as_str());

        match trip_updates_id_list {
            Some(trip_updates_id_list) => {
                let mut trip_updates = Vec::new();

                for trip_update_id in trip_updates_id_list {
                    let trip_update = aspenised_data.trip_updates().get(trip_update_id.as_str());

                    match trip_update {
                        Some(trip_update) => {
                            trip_updates.push(trip_update.to_owned());
                        }
                        None => {
                            println!(
                                "Trip update not found for trip update id {}",
                                trip_update_id
                            );
                        }
                    }
                }

                Some(trip_updates)
            }
            None => {
                //println!("Trip id not found in trip updates lookup table");
                None
            }
        }
    }

    async fn get_all_alerts(
        self,
        _: context::Context,
        chateau_id: String,
    ) -> Option<HashMap<String, AspenisedAlert>> {
        let aspenised_data = {
            let guard = self
                .authoritative_data_store
                .as_ref()
                .get_async(&chateau_id)
                .await?;
            Arc::clone(guard.get())
        };

        Some(
            aspenised_data
                .metadata()
                .aspenised_alerts
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }

    async fn full_aspen_dataset(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
    ) -> Option<AspenisedData> {
        let snapshot = {
            let guard = self
                .authoritative_data_store
                .as_ref()
                .get_async(&chateau_id)
                .await?;

            Arc::clone(guard.get())
        }; // SCC guard dropped here

        match tokio::task::spawn_blocking(move || snapshot.to_expanded()).await {
            Ok(data) => Some(data),
            Err(error) => {
                eprintln!("Failed to expand authoritative Aspen data for {chateau_id}: {error}");
                None
            }
        }
    }

    async fn full_aspen_dataset_backup(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
    ) -> Option<AspenisedData> {
        let snapshot = {
            let guard = self.backup_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        }; // Drop the SCC guard before expanding the compatibility response.
        match tokio::task::spawn_blocking(move || snapshot.to_expanded()).await {
            Ok(data) => Some(data),
            Err(error) => {
                eprintln!("Failed to expand Aspen backup for {chateau_id}: {error}");
                None
            }
        }
    }

    async fn insert_backup_aspen_dataset(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
        data: AspenisedData,
    ) -> () {
        let data = match tokio::task::spawn_blocking(move || data.into_compressed()).await {
            Ok(data) => data,
            Err(error) => {
                eprintln!("Failed to compress Aspen backup for {chateau_id}: {error}");
                return;
            }
        };
        let _ = self
            .backup_data_store
            .insert_async(chateau_id, Arc::new(data))
            .await;

        ()
    }

    async fn chateau_realtime_revision(
        self,
        _: context::Context,
        chateau_id: String,
    ) -> Option<ChateauRealtimeRevision> {
        let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
        Some(guard.get().metadata().tracking_revision())
    }

    async fn get_tracked_vehicles(
        self,
        _: context::Context,
        chateau_id: String,
        queries: Vec<VehicleTrackingQuery>,
    ) -> Option<Vec<Vec<TrackedVehicle>>> {
        if queries.len() > 256 {
            return None;
        }
        let snapshot = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };
        let metadata = snapshot.metadata();
        Some(
            queries
                .into_iter()
                .map(|query| {
                    let matches_id = |v: &AspenisedVehiclePosition, id: &str| {
                        v.vehicle.as_ref().is_some_and(|d| {
                            d.id.as_deref() == Some(id) || d.label.as_deref() == Some(id)
                        })
                    };
                    let mut candidates: Vec<TrackedVehicle> = match query {
                        VehicleTrackingQuery::Trip { params, vehicle_id } => {
                            let date = params.start_date.as_deref().and_then(|d| {
                                chrono::NaiveDate::parse_from_str(d, "%Y%m%d")
                                    .or_else(|_| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d"))
                                    .ok()
                            });
                            if params.start_date.is_some() && date.is_none() {
                                return Vec::new();
                            }
                            let mut matches = Vec::new();
                            for id in metadata
                                .tracking_trip_index()
                                .get(&params.trip_id)
                                .into_iter()
                                .flatten()
                            {
                                let Some(v) = metadata.vehicle_positions.get(id) else {
                                    continue;
                                };
                                let Some(t) = &v.trip else { continue };
                                if t.trip_id.as_deref() != Some(params.trip_id.as_str())
                                    || date.zip(t.start_date).is_some_and(|(a, b)| a != b)
                                    || params
                                        .start_time
                                        .as_deref()
                                        .zip(t.start_time.as_deref())
                                        .is_some_and(|(a, b)| a != b)
                                    || params
                                        .route_id
                                        .as_deref()
                                        .zip(t.route_id.as_deref())
                                        .is_some_and(|(a, b)| a != b)
                                {
                                    continue;
                                }
                                let score = u8::from(date.is_some() && date == t.start_date)
                                    + u8::from(
                                        params.start_time.is_some()
                                            && params.start_time == t.start_time,
                                    );
                                let hint = vehicle_id
                                    .as_deref()
                                    .is_some_and(|hint| matches_id(v, hint));
                                matches.push((
                                    score,
                                    hint,
                                    TrackedVehicle {
                                        entity_id: id.clone(),
                                        position: v.clone(),
                                    },
                                ));
                            }
                            matches
                                .sort_by_key(|(score, hint, _)| std::cmp::Reverse((*score, *hint)));
                            if matches.len() > 1
                                && (matches[0].0, matches[0].1) == (matches[1].0, matches[1].1)
                            {
                                Vec::new()
                            } else {
                                matches.into_iter().take(1).map(|(_, _, v)| v).collect()
                            }
                        }
                        VehicleTrackingQuery::Vehicle {
                            vehicle_id,
                            gtfs_rt_id,
                        } => {
                            // Prefer stable entity lookup; if it disappears, a uniquely matching
                            // descriptor ID/label can recover an entity-ID change.
                            let direct = gtfs_rt_id
                                .as_ref()
                                .and_then(|id| metadata.vehicle_positions.get(id).map(|v| (id, v)))
                                .filter(|(entity, v)| {
                                    vehicle_id
                                        .as_deref()
                                        .is_none_or(|id| id == entity.as_str() || matches_id(v, id))
                                });
                            if let Some((id, v)) = direct {
                                vec![TrackedVehicle {
                                    entity_id: id.clone(),
                                    position: v.clone(),
                                }]
                            } else if let Some(id) = vehicle_id.as_deref() {
                                metadata
                                    .tracking_descriptor_index()
                                    .get(id)
                                    .into_iter()
                                    .flatten()
                                    .take(2)
                                    .filter_map(|entity| {
                                        metadata.vehicle_positions.get(entity).map(|v| {
                                            TrackedVehicle {
                                                entity_id: entity.clone(),
                                                position: v.clone(),
                                            }
                                        })
                                    })
                                    .collect()
                            } else {
                                Vec::new()
                            }
                        }
                    };
                    if candidates.len() > 1 {
                        candidates.clear();
                    }
                    candidates
                })
                .collect(),
        )
    }

    async fn last_updated_time_ms_for_chateau(
        self,
        _context: tarpc::context::Context,
        chateau_id: String,
    ) -> Option<u64> {
        let aspenised_data = {
            let guard = self
                .authoritative_data_store
                .as_ref()
                .get_async(&chateau_id)
                .await?;
            Arc::clone(guard.get())
        };

        Some(aspenised_data.metadata().last_updated_time_ms)
    }

    async fn get_trajectories(
        self,
        _: tarpc::context::Context,
        chateau_id: String,
        params: catenary::pasque::lib::TrajectorySubscriptionParams,
    ) -> Result<Vec<catenary::aspen_dataset::AspenisedTrajectory>, String> {
        let store = {
            let guard = self
                .authoritative_trajectory_data_store
                .get_async(&chateau_id)
                .await
                .ok_or_else(|| format!("No trajectory data for {chateau_id}"))?;

            Arc::clone(guard.get())
        };
        let trajectories_by_route_type = &store.rtree_by_route_type;

        let mut trajectories = Vec::new();

        let min_lon = params.bbox[0];
        let min_lat = params.bbox[1];
        let max_lon = params.bbox[2];
        let max_lat = params.bbox[3];
        let search_envelope = rstar::AABB::from_corners([min_lon, min_lat], [max_lon, max_lat]);

        let mut route_types: std::collections::HashSet<i16> = std::collections::HashSet::new();
        for mode in &params.modes {
            match mode.to_lowercase().as_str() {
                "tram" | "light_rail" | "light-rail" => {
                    route_types.insert(0);
                }
                "subway" | "metro" => {
                    route_types.insert(1);
                }
                "rail" | "train" => {
                    route_types.insert(2);
                }
                "bus" => {
                    if params.zoom >= 9 {
                        route_types.insert(3);
                    }
                }
                "ferry" => {
                    route_types.insert(4);
                }
                "cable_car" | "cable-car" => {
                    route_types.insert(5);
                }
                "gondola" => {
                    route_types.insert(6);
                }
                "funicular" => {
                    route_types.insert(7);
                }
                "trolleybus" => {
                    route_types.insert(11);
                }
                "monorail" => {
                    route_types.insert(12);
                }
                _ => {}
            }
        }

        if route_types.is_empty() {
            if params.modes.is_empty() {
                if params.zoom >= 9 {
                    route_types.extend(vec![0, 1, 2, 3, 4, 5, 6, 7, 11, 12]);
                } else {
                    route_types.extend(vec![0, 1, 2, 4, 5, 6, 7, 11, 12]);
                }
            } else {
                return Ok(vec![]);
            }
        }

        let mut pattern_ids: AHashSet<u32> = AHashSet::new();

        for (route_type, rtree) in trajectories_by_route_type {
            if route_types.contains(route_type) {
                let iter = rtree.locate_in_envelope_intersecting(&search_envelope);
                for bbox_item in iter {
                    pattern_ids.insert(bbox_item.pattern_id);
                }
            }
        }

        let now = catenary::time_compat::utc_now();
        let t_start_str = (now - chrono::Duration::minutes(15))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let t_end_str = (now + chrono::Duration::minutes(25))
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);

        let aspenised_data = match self.authoritative_data_store.get_async(&chateau_id).await {
            Some(guard) => Arc::clone(guard.get()),
            None => {
                return Err(format!(
                    "No AspenisedData found for chateau: {}",
                    chateau_id
                ));
            }
        };
        let stop_id_to_stop = &aspenised_data.metadata().stop_id_to_stop;
        let vehicle_routes_cache = &aspenised_data.metadata().vehicle_routes_cache;

        for pattern_id in pattern_ids {
            if let Some(trip_indices) = store.pattern_to_trajectories.get(pattern_id as usize) {
                let pattern = &store.patterns[pattern_id as usize];
                let geometry = &store.geometries[pattern.geometry_id as usize];

                let route_id_str = pattern.route_id.as_str();
                let route = match vehicle_routes_cache.get(route_id_str) {
                    Some(r) => r,
                    None => continue,
                };

                for &trip_idx in trip_indices {
                    if let Some(traj_inst) = store.trajectories.get(trip_idx as usize) {
                        let mut keep = false;

                        let start_time_str = traj_inst.start_time.map(|s| {
                            let hrs = s / 3600;
                            let mins = (s % 3600) / 60;
                            let secs = s % 60;
                            format!("{:02}:{:02}:{:02}", hrs, mins, secs)
                        });

                        let start_date_str = traj_inst.service_date.map(|d| format!("{}", d));

                        let mut stops = Vec::with_capacity(traj_inst.stops.len());
                        for stop_inst in traj_inst.stops.iter() {
                            let mut name = String::new();
                            let mut lat = 0.0;
                            let mut lon = 0.0;
                            if let Some(ref stop_id) = stop_inst.stop_id {
                                if let Some(stop) = stop_id_to_stop.get(stop_id) {
                                    name = stop
                                        .stop_name
                                        .as_ref()
                                        .and_then(|ts| {
                                            ts.translation.get(0).map(|t| t.text.clone())
                                        })
                                        .unwrap_or_default();
                                    lat = stop.stop_lat.unwrap_or(0.0) as f64;
                                    lon = stop.stop_lon.unwrap_or(0.0) as f64;
                                }
                            }

                            let arr_str = chrono::DateTime::from_timestamp(stop_inst.arrival, 0)
                                .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                                .unwrap_or_default();
                            let dep_str = chrono::DateTime::from_timestamp(stop_inst.departure, 0)
                                .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                                .unwrap_or_default();

                            stops.push(catenary::aspen_dataset::AspenisedTrajectoryStop {
                                name,
                                stop_id: stop_inst
                                    .stop_id
                                    .as_ref()
                                    .map(|s| std::sync::Arc::from(s.as_str())),
                                lat,
                                lon,
                                track: stop_inst.track.as_ref().map(|s| s.to_string()),
                                modes: vec![pattern.mode.to_string()],
                                arrival: arr_str,
                                departure: dep_str,
                            });
                        }

                        let mut segments = Vec::with_capacity(pattern.segments.len());
                        for seg_range in pattern.segments.iter() {
                            let start = seg_range.coordinate_start as usize;
                            let end = seg_range.coordinate_end as usize;
                            let mut coordinates = Vec::with_capacity(end - start);
                            if start <= end && end <= geometry.coordinates.len() {
                                for coord in &geometry.coordinates[start..end] {
                                    coordinates.push([
                                        coord[0] as f64 / 1_000_000.0,
                                        coord[1] as f64 / 1_000_000.0,
                                    ]);
                                }
                            }

                            segments.push(catenary::aspen_dataset::AspenisedTrajectorySegment {
                                from_stop_index: seg_range.from_stop_index as usize,
                                to_stop_index: seg_range.to_stop_index as usize,
                                coordinates,
                            });
                        }

                        if segments.is_empty() {
                            for stop in &stops {
                                let stop_time = if stop.arrival.is_empty() {
                                    &stop.departure
                                } else {
                                    &stop.arrival
                                };
                                let is_active = stop_time.is_empty()
                                    || (stop_time.as_str() >= t_start_str.as_str()
                                        && stop_time.as_str() <= t_end_str.as_str());
                                if is_active {
                                    if stop.lon >= min_lon
                                        && stop.lon <= max_lon
                                        && stop.lat >= min_lat
                                        && stop.lat <= max_lat
                                    {
                                        keep = true;
                                        break;
                                    }
                                }
                            }
                        } else {
                            for seg in &segments {
                                if seg.from_stop_index >= stops.len()
                                    || seg.to_stop_index >= stops.len()
                                {
                                    continue;
                                }
                                let from_stop = &stops[seg.from_stop_index];
                                let to_stop = &stops[seg.to_stop_index];

                                let seg_departure = if from_stop.departure.is_empty() {
                                    &from_stop.arrival
                                } else {
                                    &from_stop.departure
                                };
                                let seg_arrival = if to_stop.arrival.is_empty() {
                                    &to_stop.departure
                                } else {
                                    &to_stop.arrival
                                };

                                let is_active =
                                    if seg_departure.is_empty() || seg_arrival.is_empty() {
                                        true
                                    } else {
                                        seg_departure.as_str() <= t_end_str.as_str()
                                            && seg_arrival.as_str() >= t_start_str.as_str()
                                    };

                                if is_active {
                                    let mut seg_min_lon = f64::MAX;
                                    let mut seg_min_lat = f64::MAX;
                                    let mut seg_max_lon = f64::MIN;
                                    let mut seg_max_lat = f64::MIN;
                                    for coord in &seg.coordinates {
                                        seg_min_lon = seg_min_lon.min(coord[0]);
                                        seg_min_lat = seg_min_lat.min(coord[1]);
                                        seg_max_lon = seg_max_lon.max(coord[0]);
                                        seg_max_lat = seg_max_lat.max(coord[1]);
                                    }
                                    if seg_min_lon <= max_lon
                                        && seg_max_lon >= min_lon
                                        && seg_min_lat <= max_lat
                                        && seg_max_lat >= min_lat
                                    {
                                        keep = true;
                                        break;
                                    }
                                }
                            }
                        }

                        if keep {
                            let display_name = route
                                .route_short_name
                                .clone()
                                .unwrap_or_else(|| route_id_str.to_string());

                            let unique_trip_id = format!("{}_{}", chateau_id, traj_inst.trip_id);

                            trajectories.push(catenary::aspen_dataset::AspenisedTrajectory {
                                unique_trip_id,
                                chateau_id: chateau_id.clone(),
                                trip_id: traj_inst.trip_id.to_string(),
                                route_id: Some(route_id_str.to_string()),
                                start_time: start_time_str,
                                start_date: start_date_str,
                                display_name,
                                mode: pattern.mode.to_string(),
                                color: route.route_colour.clone(),
                                text_color: route.route_text_colour.clone(),
                                route_short_name: route.route_short_name.clone(),
                                route_long_name: route.route_long_name.clone(),
                                trip_short_name: traj_inst
                                    .trip_short_name
                                    .as_ref()
                                    .map(|s| s.to_string()),
                                route_type: route.route_type as i32,
                                distance: pattern.distance,
                                segments,
                                stops,
                                real_time: true,
                            });
                        }
                    }
                }
            }
        }

        Ok(trajectories)
    }

    async fn get_gtfs_rt_entity_counts(
        self,
        _: tarpc::context::Context,
        chateau_id: String,
    ) -> Option<HashMap<String, u64>> {
        use diesel::prelude::*;
        use diesel_async::RunQueryDsl;

        let conn_pool = self.conn_pool.as_ref();
        let conn_pre = conn_pool.get().await;
        if let Err(e) = &conn_pre {
            println!("Error connecting to postgres in get_gtfs_rt_entity_counts: {e}");
        }
        let mut conn = conn_pre.ok()?;

        use catenary::schema::gtfs::chateaus as chateaus_pg_schema;
        let this_chateau = chateaus_pg_schema::dsl::chateaus
            .filter(chateaus_pg_schema::dsl::chateau.eq(&chateau_id))
            .first::<catenary::models::Chateau>(&mut conn)
            .await
            .ok()?;

        let feed_ids: Vec<String> = this_chateau.realtime_feeds.into_iter().flatten().collect();

        let mut trip_update_count = 0;
        let mut vehicle_count = 0;
        let mut alert_count = 0;
        let mut shape_count = 0;
        let mut stop_count = 0;
        let mut trip_modifications_count = 0;

        for feed_id in feed_ids {
            for &feed_type in &[
                GtfsRtType::VehiclePositions,
                GtfsRtType::TripUpdates,
                GtfsRtType::Alerts,
            ] {
                if let Some(guard) = self
                    .authoritative_gtfs_rt_store
                    .get_async(&(feed_id.clone(), feed_type))
                    .await
                {
                    let compact_feed_msg = guard.get();
                    for entity in compact_feed_msg.entities().iter() {
                        if entity.trip_update.is_some() {
                            trip_update_count += 1;
                        }
                        if entity.vehicle.is_some() {
                            vehicle_count += 1;
                        }
                        if entity.alert.is_some() {
                            alert_count += 1;
                        }
                        if entity.shape.is_some() {
                            shape_count += 1;
                        }
                        if entity.stop.is_some() {
                            stop_count += 1;
                        }
                        if entity.trip_modifications.is_some() {
                            trip_modifications_count += 1;
                        }
                    }
                }
            }
        }

        let mut counts = HashMap::new();
        counts.insert("trip_updates".to_string(), trip_update_count);
        counts.insert("vehicles".to_string(), vehicle_count);
        counts.insert("alerts".to_string(), alert_count);
        counts.insert("shapes".to_string(), shape_count);
        counts.insert("stops".to_string(), stop_count);
        counts.insert("trip_modifications".to_string(), trip_modifications_count);

        Some(counts)
    }

    async fn get_authoritative_store_counts(
        self,
        _: tarpc::context::Context,
        chateau_id: String,
    ) -> Option<HashMap<String, u64>> {
        let aspenised_data = {
            let guard = self.authoritative_data_store.get_async(&chateau_id).await?;
            Arc::clone(guard.get())
        };

        let mut counts = HashMap::new();
        counts.insert(
            "vehicle_positions".to_string(),
            aspenised_data.metadata().vehicle_positions.len() as u64,
        );
        counts.insert(
            "vehicle_routes_cache".to_string(),
            aspenised_data.metadata().vehicle_routes_cache.len() as u64,
        );
        counts.insert(
            "vehicle_label_to_gtfs_id".to_string(),
            aspenised_data.metadata().vehicle_label_to_gtfs_id.len() as u64,
        );
        counts.insert(
            "trip_updates".to_string(),
            aspenised_data.trip_updates().len() as u64,
        );
        counts.insert(
            "trip_updates_lookup_by_trip_id_to_trip_update_ids".to_string(),
            aspenised_data
                .metadata()
                .trip_updates_lookup_by_trip_id_to_trip_update_ids
                .len() as u64,
        );
        counts.insert(
            "trip_updates_lookup_by_route_id_to_trip_update_ids".to_string(),
            aspenised_data
                .metadata()
                .trip_updates_lookup_by_route_id_to_trip_update_ids
                .len() as u64,
        );
        counts.insert(
            "vehicle_positions_rtree_by_route_type".to_string(),
            aspenised_data
                .metadata()
                .vehicle_positions_rtree_by_route_type
                .len() as u64,
        );
        counts.insert(
            "aspenised_alerts".to_string(),
            aspenised_data.metadata().aspenised_alerts.len() as u64,
        );
        counts.insert(
            "impacted_routes_alerts".to_string(),
            aspenised_data.metadata().impacted_routes_alerts.len() as u64,
        );
        counts.insert(
            "impacted_stops_alerts".to_string(),
            aspenised_data.metadata().impacted_stops_alerts.len() as u64,
        );
        counts.insert(
            "impacted_trips_alerts".to_string(),
            aspenised_data.metadata().impacted_trips_alerts.len() as u64,
        );
        counts.insert(
            "trip_id_to_vehicle_gtfs_rt_id".to_string(),
            aspenised_data
                .metadata()
                .trip_id_to_vehicle_gtfs_rt_id
                .len() as u64,
        );
        counts.insert(
            "stop_id_to_stop".to_string(),
            aspenised_data.metadata().stop_id_to_stop.len() as u64,
        );
        counts.insert(
            "shape_id_to_shape".to_string(),
            aspenised_data.metadata().shape_id_to_shape.len() as u64,
        );
        counts.insert(
            "trip_modifications".to_string(),
            aspenised_data.metadata().trip_modifications.len() as u64,
        );
        counts.insert(
            "trip_id_to_trip_modification_ids".to_string(),
            aspenised_data
                .metadata()
                .trip_id_to_trip_modification_ids
                .len() as u64,
        );
        counts.insert(
            "stop_id_to_trip_modification_ids".to_string(),
            aspenised_data
                .metadata()
                .stop_id_to_trip_modification_ids
                .len() as u64,
        );
        counts.insert(
            "stop_id_to_non_scheduled_trip_ids".to_string(),
            aspenised_data
                .metadata()
                .stop_id_to_non_scheduled_trip_ids
                .len() as u64,
        );
        counts.insert(
            "stop_id_to_parent_id".to_string(),
            aspenised_data.metadata().stop_id_to_parent_id.len() as u64,
        );
        counts.insert(
            "parent_id_to_children_ids".to_string(),
            aspenised_data.metadata().parent_id_to_children_ids.len() as u64,
        );
        counts.insert(
            "itinerary_patterns".to_string(),
            aspenised_data
                .metadata()
                .itinerary_pattern_internal_cache
                .itinerary_patterns
                .len() as u64,
        );
        counts.insert(
            "compressed_trips".to_string(),
            aspenised_data
                .metadata()
                .compressed_trip_internal_cache
                .compressed_trips
                .len() as u64,
        );

        Some(counts)
    }
}

async fn spawn(fut: impl Future<Output = ()> + Send + 'static) {
    tokio::spawn(fut);
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    import_alpenrose::set_cpu_profile_enabled(args.cpu_profile);

    let redis_client = redis::Client::open("redis://127.0.0.1/")?;

    if std::env::var("TOKIOCONSOLE").is_ok() {
        console_subscriber::init();
    }

    let subscriber = tracing_subscriber::fmt()
        // Use a more compact, abbreviated log format
        .compact()
        // Display source code file paths
        .with_file(true)
        // Display source code line numbers
        .with_line_number(true)
        // Display the thread ID an event was recorded on
        .with_thread_ids(true)
        // Don't display the event's target (module path)
        .with_target(false)
        // Build the subscriber
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("tarpc=warn".parse().unwrap())
                .add_directive("aspen=info".parse().unwrap()),
        )
        .finish();

    let tracing_result = tracing::subscriber::set_global_default(subscriber);

    // Worker Id for this instance of Aspen
    let this_worker_id = Arc::new(Uuid::new_v4().to_string());

    let aspen_config = &catenaryconfig::config().aspen;

    let etcd_urls_original = std::env::var("ETCD_URLS")
        .ok()
        .or_else(|| aspen_config.etcd_urls.as_ref().map(|urls| urls.join(",")))
        .unwrap_or_else(|| "localhost:2379".to_string());
    let etcd_urls = etcd_urls_original
        .split(',')
        .map(|x| x.to_string())
        .collect::<Vec<String>>();

    let etcd_addresses = Arc::new(etcd_urls);

    let etcd_username = std::env::var("ETCD_USERNAME")
        .ok()
        .or_else(|| aspen_config.etcd_username.clone());

    let etcd_password = std::env::var("ETCD_PASSWORD")
        .ok()
        .or_else(|| aspen_config.etcd_password.clone());

    let etcd_connect_options: Option<etcd_client::ConnectOptions> =
        match (etcd_username, etcd_password) {
            (Some(username), Some(password)) => {
                Some(etcd_client::ConnectOptions::new().with_user(username, password))
            }
            _ => None,
        };

    let arc_etcd_connect_options = Arc::new(etcd_connect_options.clone());

    let channel_count = std::env::var("CHANNELS")
        .ok()
        .or_else(|| aspen_config.channels.map(|value| value.to_string()))
        .expect("channels not set")
        .parse::<usize>()
        .expect("channels not a number");
    let alpenrosethreadcount = std::env::var("ALPENROSETHREADCOUNT")
        .ok()
        .or_else(|| {
            aspen_config
                .alpenrose_thread_count
                .map(|value| value.to_string())
        })
        .expect("alpenrosethreadcount not set")
        .parse::<usize>()
        .expect("alpenrosethreadcount not a number");

    let etcd_lease_id_for_this_worker: i64 = rand::rng().random_range(0..i64::MAX);

    //connect to postgres
    println!("Connecting to postgres");
    let conn_pool: CatenaryPostgresPool = make_async_pool().await.unwrap();
    let arc_conn_pool: Arc<CatenaryPostgresPool> = Arc::new(conn_pool);
    println!("Connected to postgres");

    let port_number: u16 = match std::env::var("PORT")
        .ok()
        .or_else(|| aspen_config.port.map(|value| value.to_string()))
    {
        Some(port) => port.parse::<u16>().unwrap(),
        None => {
            println!("No port number found, defaulting to 40427");
            40427u16
        }
    };

    let server_addr = (IpAddr::V6(Ipv6Addr::LOCALHOST), port_number);
    let socket = SocketAddr::new(server_addr.0, server_addr.1);

    let mut listener = tarpc::serde_transport::tcp::listen(&server_addr, Bincode::default).await?;
    tracing::info!("Listening on port {}", listener.local_addr().port());
    listener.config_mut().max_frame_length(usize::MAX);

    //connect to etcd

    let mut etcd = etcd_client::Client::connect(
        etcd_addresses.as_slice(),
        arc_etcd_connect_options.as_ref().to_owned(),
    )
    .await
    .expect("Failed to connect to etcd");

    //register etcd_lease_id

    let make_lease = etcd
        .lease_grant(
            //30 seconds
            30,
            Some(etcd_client::LeaseGrantOptions::new().with_id(etcd_lease_id_for_this_worker)),
        )
        .await
        .expect("Failed to make lease with etcd");

    println!("Lease granted: {:?}", make_lease);

    //register that the worker exists

    let worker_metadata = AspenWorkerMetadataEtcd {
        etcd_lease_id: etcd_lease_id_for_this_worker,
        socket,
        worker_id: this_worker_id.clone().to_string(),
    };

    let etcd_this_worker_assignment = etcd
        .put(
            format!("/aspen_workers/{}", &this_worker_id).as_str(),
            catenary::bincode_serialize(&worker_metadata).unwrap(),
            Some(etcd_client::PutOptions::new().with_lease(etcd_lease_id_for_this_worker)),
        )
        .await?;

    let workers_nodes: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let chateau_list: Arc<Mutex<Option<ChateauxLeaderHashMap>>> = Arc::new(Mutex::new(None));

    let process_from_alpenrose_queue = async_threads_alpenrose::AlpenroseWorkQueue::new();
    let raw_gtfs = Arc::new(SccHashMap::new());
    let authoritative_data_store = Arc::new(SccHashMap::new());
    let authoritative_trajectory_data_store: Arc<
        SccHashMap<String, Arc<catenary::aspen_dataset::AspenTrajectoryStore>>,
    > = Arc::new(SccHashMap::new());
    let backup_data_store = Arc::new(SccHashMap::new());
    let backup_raw_gtfs = Arc::new(SccHashMap::new());
    let alpenrose_to_process_queue_chateaux = Arc::new(parking_lot::Mutex::new(HashMap::new()));
    let rough_hash_of_gtfs_rt: Arc<SccHashMap<(String, GtfsRtType), u64>> =
        Arc::new(SccHashMap::new());
    let hash_of_raw_gtfs_rt_protobuf: Arc<SccHashMap<String, GtfsRealtimeHashStore>> =
        Arc::new(SccHashMap::new());
    let timestamps_of_gtfs_rt: Arc<SccHashMap<(String, GtfsRtType), u64>> =
        Arc::new(SccHashMap::new());

    let sbb_formation_store: sbb_downloads::SbbFormationStore = Arc::new(tokio::sync::RwLock::new(
        sbb_downloads::load_store_from_disk(),
    ));

    //run both the leader and the listener simultaniously
    let b_alpenrose_to_process_queue = process_from_alpenrose_queue.clone();
    let b_authoritative_gtfs_rt_store = Arc::clone(&raw_gtfs);
    let b_authoritative_data_store = Arc::clone(&authoritative_data_store);
    let b_authoritative_trajectory_data_store = Arc::clone(&authoritative_trajectory_data_store);
    let b_conn_pool = Arc::clone(&arc_conn_pool);
    let b_thread_count = alpenrosethreadcount;
    let b_sbb_formation_store = Arc::clone(&sbb_formation_store);

    // Load persisted data
    println!("Loading persisted data...");
    let data_dir = Path::new("data/aspen_data");
    if data_dir.exists() {
        if let Ok(entries) = fs::read_dir(data_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if let Some(extension) = path.extension() {
                    if extension == "zlib" {
                        if let Some(file_stem) = path.file_stem() {
                            if let Some(stem_str) = file_stem.to_str() {
                                if let Some(chateau_id) = stem_str.strip_suffix(".bin") {
                                    println!("Loading data for chateau: {}", chateau_id);
                                    match persistence::load_chateau_data(chateau_id) {
                                        Ok(Some(data)) => {
                                            let data = tokio::task::spawn_blocking(move || {
                                                Arc::new(data.into_compressed())
                                            })
                                            .await?;
                                            authoritative_data_store
                                                .entry_async(chateau_id.to_string())
                                                .await
                                                .or_insert(data);
                                            //println!("Successfully loaded data for {}", chateau_id);

                                            match persistence::load_trajectory_data(chateau_id) {
                                                Ok(Some(traj_data)) => {
                                                    authoritative_trajectory_data_store
                                                        .entry_async(chateau_id.to_string())
                                                        .await
                                                        .or_insert(Arc::new(traj_data));
                                                    //println!(
                                                    //    "Successfully loaded trajectory data for {}",
                                                    //    chateau_id
                                                    //);
                                                }
                                                Ok(None) => {
                                                    //println!(
                                                    //    "No trajectory data found for {}",
                                                    //    chateau_id
                                                    //);
                                                }
                                                Err(e) => {
                                                    eprintln!(
                                                        "Failed to load trajectory data for {}: {}",
                                                        chateau_id, e
                                                    );
                                                }
                                            }
                                        }
                                        Ok(None) => {
                                            eprintln!("No data found for {}", chateau_id);
                                        }
                                        Err(e) => {
                                            eprintln!(
                                                "Failed to load data for {}: {}",
                                                chateau_id, e
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    println!("Finished loading persisted data.");

    let authoritative_nyct_subway_data_cache: Arc<
        tokio::sync::RwLock<
            Option<HashMap<String, catenary::agency_specific_types::mta_subway::Trip>>,
        >,
    > = Arc::new(tokio::sync::RwLock::new(None));

    let alpenrose_thread_chateaux = Arc::clone(&alpenrose_to_process_queue_chateaux);
    let alpenrose_thread_nyct = Arc::clone(&authoritative_nyct_subway_data_cache);

    let _alpenrose_thread = std::thread::Builder::new()
        .name("aspen-alpenrose-rt".to_string())
        .spawn(move || {
            let thread_count = b_thread_count.max(2);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(thread_count)
                .max_blocking_threads(thread_count * 2)
                .thread_name("aspen-alpenrose")
                .enable_all()
                .build()
                .expect("failed to build Alpenrose Tokio runtime");

            runtime.block_on(async move {
                if let Err(error) = async_threads_alpenrose::alpenrose_process_threads(
                    b_alpenrose_to_process_queue,
                    b_authoritative_gtfs_rt_store,
                    b_authoritative_data_store,
                    b_authoritative_trajectory_data_store,
                    b_conn_pool,
                    b_thread_count,
                    alpenrose_thread_chateaux,
                    etcd_lease_id_for_this_worker,
                    redis_client.clone(),
                    alpenrose_thread_nyct,
                    b_sbb_formation_store,
                )
                .await
                {
                    tracing::error!(
                        error = ?error,
                        "Alpenrose runtime exited"
                    );
                }
            });
        })
        .expect("Failed to spawn Alpenrose thread");

    let sbb_fetch_join_handle: tokio::task::JoinHandle<Result<(), Box<dyn Error + Sync + Send>>> =
        tokio::task::spawn(sbb_downloads::bg_fetch_sbb_formations(
            Arc::clone(&sbb_formation_store),
            Arc::clone(&authoritative_data_store),
            Arc::clone(&arc_conn_pool),
            Arc::clone(&this_worker_id),
            Arc::clone(&etcd_addresses),
            Arc::clone(&arc_etcd_connect_options),
        ));

    let nyct_subway_fetch_join_handle: tokio::task::JoinHandle<
        Result<(), Box<dyn Error + Sync + Send>>,
    > = tokio::task::spawn(
        train_formation_cache_and_conversion::bg_fetch_nyct_consists(Arc::clone(
            &authoritative_nyct_subway_data_cache,
        )),
    );

    let this_worker_id_copy = this_worker_id.clone();

    let etcd_lease_renewer: tokio::task::JoinHandle<Result<(), Box<dyn Error + Sync + Send>>> =
        tokio::task::spawn({
            let etcd_addresses = etcd_addresses.clone();
            let arc_etcd_connect_options = arc_etcd_connect_options.clone();
            let worker_id_for_this_thread = Arc::clone(&this_worker_id);

            let mut etcd = etcd_client::Client::connect(
                etcd_addresses.clone().as_slice(),
                arc_etcd_connect_options.as_ref().to_owned(),
            )
            .await?;

            async move {
                loop {
                    println!("Renewing lease");
                    let x = etcd.lease_keep_alive(etcd_lease_id_for_this_worker).await;

                    match x {
                        Ok(_) => {
                            //  println!("Lease renew successful");

                            /*
                            let etcd_this_worker_assignment = etcd
                                .put(
                                    format!("/aspen_workers/{}", &this_worker_id_copy).as_str(),
                                    catenary::bincode_serialize(&worker_metadata).unwrap(),
                                    Some(
                                        etcd_client::PutOptions::new()
                                            .with_lease(etcd_lease_id_for_this_worker),
                                    ),
                                )
                                .await;*/

                            //if let Err(e) = &etcd_this_worker_assignment {
                            //    eprintln!("Error inserting worker still active {:#?}", e);
                            //}

                            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;

                            //let _ = tokio::task::yield_now().await;
                        }
                        Err(e) => {
                            eprintln!("Error renewing lease: {:#?}", e);

                            if let Ok(etcd_new) = etcd_client::Client::connect(
                                etcd_addresses.clone().as_slice(),
                                arc_etcd_connect_options.as_ref().to_owned(),
                            )
                            .await
                            {
                                etcd = etcd_new
                            }

                            let make_lease = etcd
                                .lease_grant(
                                    //10 seconds
                                    10,
                                    Some(
                                        etcd_client::LeaseGrantOptions::new()
                                            .with_id(etcd_lease_id_for_this_worker),
                                    ),
                                )
                                .await;

                            let etcd_this_worker_assignment = etcd
                                .put(
                                    format!("/aspen_workers/{}", &this_worker_id_copy).as_str(),
                                    catenary::bincode_serialize(&worker_metadata).unwrap(),
                                    Some(
                                        etcd_client::PutOptions::new()
                                            .with_lease(etcd_lease_id_for_this_worker),
                                    ),
                                )
                                .await;

                            match make_lease {
                                Ok(_) => {}
                                Err(e) => {
                                    eprintln!("lease regrant failed {e}");
                                }
                            }
                        }
                    }
                }
                Ok(())
            }
        });

    let tarpc_server: tokio::task::JoinHandle<Result<(), Box<dyn Error + Sync + Send>>> =
        tokio::task::spawn({
            println!("Listening on port {}", listener.local_addr().port());

            let worker_id_for_this_thread = Arc::clone(&this_worker_id);

            let conn_pool_arced = Arc::clone(&arc_conn_pool);

            let etcd_addresses = Arc::clone(&Arc::clone(&etcd_addresses));

            move || async move {
                listener
                    // Ignore accept errors.
                    .filter_map(|r| future::ready(r.ok()))
                    .map(server::BaseChannel::with_defaults)
                    .for_each(|channel| {
                        let server = AspenServer {
                            //addr: channel.transport().peer_addr().unwrap(),
                            worker_id: worker_id_for_this_thread.clone(),
                            authoritative_data_store: Arc::clone(&authoritative_data_store),
                            authoritative_trajectory_data_store: Arc::clone(
                                &authoritative_trajectory_data_store,
                            ),
                            conn_pool: conn_pool_arced.clone(),
                            alpenrose_to_process_queue: process_from_alpenrose_queue.clone(),
                            authoritative_gtfs_rt_store: Arc::clone(&raw_gtfs),
                            backup_data_store: Arc::clone(&backup_data_store),
                            backup_gtfs_rt_store: Arc::clone(&backup_raw_gtfs),
                            alpenrose_to_process_queue_chateaux: Arc::clone(
                                &alpenrose_to_process_queue_chateaux,
                            ),
                            rough_hash_of_gtfs_rt: Arc::clone(&rough_hash_of_gtfs_rt),
                            hash_of_raw_gtfs_rt_protobuf: Arc::clone(&hash_of_raw_gtfs_rt_protobuf),
                            worker_etcd_lease_id: etcd_lease_id_for_this_worker,
                            etcd_addresses: etcd_addresses.clone(),
                            etcd_connect_options: Arc::clone(&arc_etcd_connect_options),
                            timestamps_of_gtfs_rt: Arc::clone(&timestamps_of_gtfs_rt),
                            authoritative_trip_updates_by_gtfs_feed_history: Arc::new(
                                SccHashMap::new(),
                            ),
                            backup_trip_updates_by_gtfs_feed_history: Arc::new(SccHashMap::new()),
                            sbb_formation_cache: Arc::clone(&sbb_formation_store),
                        };
                        tokio::spawn(channel.execute(server.serve()).for_each(spawn));
                        future::ready(())
                    })
                    .await;

                panic!("Why did the tarpc task end?");

                Ok(())
            }
        }());

    let feeds_list = chateau_list.clone();

    let arc_etcd_connection_options = Arc::new(etcd_connect_options.clone());

    let this_worker_id_copy = this_worker_id.clone();

    let lease_id_for_this_worker = etcd_lease_id_for_this_worker;

    let etcd_addresses_copy = etcd_addresses.clone();

    let result_series = tokio::try_join!(
        //flatten_stopping_is_err(async_from_alpenrose_processor_handler),
        flatten_stopping_is_err(tarpc_server),
        flatten_stopping_is_err(etcd_lease_renewer),
        flatten_stopping_is_err(nyct_subway_fetch_join_handle),
        flatten_stopping_is_err(sbb_fetch_join_handle)
    )
    .unwrap();

    panic!("IT WASNT SUPPOSED TO END");
}

async fn flatten_stopping_is_err<T>(
    handle: tokio::task::JoinHandle<Result<T, Box<dyn Error + Sync + Send>>>,
) -> Result<T, Box<dyn Error + Sync + Send>> {
    match handle.await {
        Ok(Ok(result)) => Err(Box::new(std::io::Error::new(
            std::io::ErrorKind::Other,
            "stopping wasnt supposed to happen",
        ))),
        Ok(Err(err)) => {
            eprintln!("{:#?}", err);
            Err(err)
        }
        Err(err) => {
            eprintln!("{:#?}", err);
            Err(Box::new(err))
        }
    }
}

async fn flatten<T>(
    handle: tokio::task::JoinHandle<Result<T, Box<dyn Error + Sync + Send>>>,
) -> Result<T, Box<dyn Error + Sync + Send>> {
    match handle.await {
        Ok(Ok(result)) => Ok(result),
        Ok(Err(err)) => Err(err),
        Err(err) => Err(Box::new(err)),
    }
}

enum SaveTimestamp {
    Saved,
}

fn save_timestamps(
    server: &AspenServer,
    realtime_feed_id: &str,
    gtfs_rt_type: GtfsRtType,
    pb_data: &FeedMessage,
) -> SaveTimestamp {
    let key = (realtime_feed_id.to_string(), gtfs_rt_type);

    match pb_data.header.timestamp {
        Some(0) | None => {}
        Some(new_timestamp) => {
            server
                .timestamps_of_gtfs_rt
                .entry_sync(key.clone())
                .and_modify(|mut_timestamp| *mut_timestamp = new_timestamp)
                .or_insert(new_timestamp);
        }
    }

    SaveTimestamp::Saved
}

fn contains_new_data(
    server: &AspenServer,
    realtime_feed_id: &str,
    gtfs_rt_type: GtfsRtType,
    pb_data: &FeedMessage,
) -> bool {
    let mut new_data = false;

    let key = (realtime_feed_id.to_string(), gtfs_rt_type);

    match pb_data.header.timestamp {
        Some(0) | None => {
            new_data = true;
        }
        Some(new_timestamp) => match server.timestamps_of_gtfs_rt.get_sync(&key) {
            Some(existing_timestamp) => {
                if *(existing_timestamp.get()) == new_timestamp {
                } else {
                    new_data = true;
                }
            }
            None => {
                new_data = true;
            }
        },
    }

    new_data
}

async fn upsert_compact_feed(
    store: &SccHashMap<(String, GtfsRtType), Arc<CompactFeedMessageV2>>,
    realtime_feed_id: &str,
    feed_type: GtfsRtType,
    feed: FeedMessage,
) {
    let compact = Arc::new(CompactFeedMessageV2::from_feed_message(feed));

    store
        .entry_async((realtime_feed_id.to_string(), feed_type))
        .await
        .and_modify(|existing| *existing = Arc::clone(&compact))
        .or_insert(compact);
}
