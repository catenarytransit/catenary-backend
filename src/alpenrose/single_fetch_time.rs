use crate::KeyFormat;
use crate::RealtimeFeedFetch;
use crate::custom_rt_feeds;
use catenary::ahash_fast_hash;
use catenary::duration_since_unix_epoch;
use dashmap::DashMap;
use flate2::Compression;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flixbus_gtfs_realtime::aggregator::Aggregator;
use futures::StreamExt;
use gtfs_realtime::alert;
use lazy_static::lazy_static;
use leapfrog::hashmap;
use rand::prelude::*;
use rand::seq::IndexedRandom;
use rand::seq::SliceRandom;
use scc::HashMap as SccHashMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::RwLock;

mod lta_realtime;

lazy_static! {
    static ref CUSTOM_FEEDS: HashSet<&'static str> = HashSet::from_iter([
        "f-amtrak~rt",
        "f-mta~nyc~rt~mnr",
        "f-mta~nyc~rt~lirr",
        "f-bus~dft~gov~uk~rt",
        //"f-dp3-cta~rt",
        //"f-dp3-cta~bus~rt",
        "f-viarail~rt",
        "f-dnh-marta~catenary~rt",
        "f-tlms~rt",
        //"f-uc~irvine~anteater~express~rt",
        "f-metrolinktrains~extra~rt",
        "f-rtcquebec~rt",
        "f-f244-sto~rt",
        "f-northern~indiana~commuter~transportation~district~catenary~alerts~rt",
        "f-9vff-fortworthtransportationauthority~rt~catenary~unwire",
        "f-9vg-dart~rt~catenary~unwire",
        "f-dr7f-greaterbridgeporttransit~rt",
        "f-flixbus~eu~rt",
        "f-flixbus~us~rt",
    ]);
}

async fn cleanup_response(
    response: FeedResponse,
    urltype: UrlType,
    feed_id: &str,
    hashes_of_data: Arc<SccHashMap<(String, UrlType), u64>>,
) -> Option<Vec<u8>> {
    if response.status != 200 {
        return None;
    }
    match response.body {
        Ok(bytes_pre) => {
            let bytes = bytes_pre;

            let hash = ahash_fast_hash(&bytes);

            match hashes_of_data
                .get_async(&(feed_id.to_string(), urltype.clone()))
                .await
            {
                Some(old_hash) => {
                    let old_hash = old_hash.get();

                    //if the data has not changed, don't send it
                    match hash == *old_hash {
                        true => None,
                        false => {
                            hashes_of_data
                                .entry_sync((feed_id.to_string(), urltype.clone()))
                                .and_modify(|value| *value = hash)
                                .or_insert(hash);
                            Some(bytes)
                        }
                    }
                }
                None => Some(bytes),
            }
        }
        Err(_) => None,
    }
}

const HTTP_PROXY_ADDRESSES: [&str; 7] = [
    "47.176.240.250:4228",
    "74.50.96.247:8888",
    "107.167.4.130:9998",
    "35.243.0.245:10051",
    "142.171.224.165:8080",
    "142.171.127.232:7890",
    "35.243.0.217:10007",
];

pub async fn single_fetch_time(
    request_limit: usize,
    client: reqwest::Client,
    assignments: Arc<RwLock<HashMap<String, RealtimeFeedFetch>>>,
    last_fetch_per_feed: Arc<DashMap<String, Instant>>,
    amtrak_gtfs: custom_rt_feeds::amtrak::AmtrakGtfsCache, //   etcd_client_addresses: Arc<RwLock<Vec<String>>>
    // chicago_text_str: Arc<RwLock<Option<String>>>,
    // chicago_gtfs: Arc<RwLock<Option<gtfs_structures::Gtfs>>>,
    marta_realtime: Arc<RwLock<Option<Arc<marta_gtfs_rt::MartaGtfsRt>>>>,
    rtcquebec_gtfs: Arc<RwLock<Option<gtfs_structures::Gtfs>>>,
    bridgeport_gtfs: Arc<RwLock<Option<gtfs_structures::Gtfs>>>,
    via_gtfs: Arc<RwLock<Option<gtfs_rapide::Gtfs>>>,
    // cta_bus_gtfs: Arc<RwLock<Option<gtfs_structures::Gtfs>>>,
    flixbus_us_aggregator: Arc<RwLock<Option<Aggregator>>>,
    flixbus_eu_aggregator: Arc<RwLock<Option<Aggregator>>>,
    etcd_urls: Arc<Vec<String>>,
    etcd_connection_options: Option<etcd_client::ConnectOptions>,
    lease_id: i64,
    realtime_feed_cache: std::sync::Arc<
        catenary::etcd_cache::EtcdCache<catenary::RealtimeFeedMetadataEtcd>,
    >,
    hashes_of_data: Arc<SccHashMap<(String, UrlType), u64>>,
    too_many_requests_log: Arc<SccHashMap<String, std::time::Instant>>,
) -> Result<(), Box<dyn std::error::Error + Sync + Send>> {
    let start = Instant::now();

    let assignments_lock = assignments.read().await;

    let etcd = etcd_client::Client::connect(etcd_urls.as_ref(), etcd_connection_options).await?;

    let hashmap_of_connections: Arc<
        SccHashMap<std::net::SocketAddr, catenary::aspen::lib::AspenRpcClient>,
    > = Arc::new(scc::HashMap::new());

    let client_long_timeout = reqwest::ClientBuilder::new()
        .timeout(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(60))
        .deflate(true)
        .gzip(true)
        .brotli(true)
        .cookie_store(true)
        .danger_accept_invalid_certs(true)
        .build()
        .unwrap();

    let mut proxy_clients = Vec::new();
    let mut proxy_clients_long_timeout = Vec::new();
    for proxy_url in HTTP_PROXY_ADDRESSES.iter() {
        proxy_clients.push(
            reqwest::ClientBuilder::new()
                .proxy(reqwest::Proxy::http(*proxy_url).unwrap())
                .timeout(Duration::from_secs(10))
                .connect_timeout(Duration::from_secs(10))
                .deflate(true)
                .gzip(true)
                .brotli(true)
                .cookie_store(true)
                .danger_accept_invalid_certs(true)
                .build()
                .unwrap(),
        );

        proxy_clients_long_timeout.push(
            reqwest::ClientBuilder::new()
                .proxy(reqwest::Proxy::http(*proxy_url).unwrap())
                .timeout(Duration::from_secs(60))
                .connect_timeout(Duration::from_secs(60))
                .deflate(true)
                .gzip(true)
                .brotli(true)
                .cookie_store(true)
                .danger_accept_invalid_certs(true)
                .build()
                .unwrap(),
        );
    }
    let proxy_clients = Arc::new(proxy_clients);
    let proxy_clients_long_timeout = Arc::new(proxy_clients_long_timeout);

    futures::stream::iter(
        assignments_lock
            .iter()
            .map(|(feed_id, assignment)| {
                let feed_id = feed_id.clone();
                let assignment = assignment.clone();

                (feed_id, assignment)
            })
            .map(|(feed_id, assignment)| {
                let client = client.clone();
                let client_long_timeout = client_long_timeout.clone();
                let proxy_clients = Arc::clone(&proxy_clients);
                let proxy_clients_long_timeout = Arc::clone(&proxy_clients_long_timeout);
                let hashes_of_data = Arc::clone(&hashes_of_data);
                let last_fetch_per_feed = last_fetch_per_feed.clone();
                let amtrak_gtfs = Arc::clone(&amtrak_gtfs);
                let rtcquebec_gtfs = rtcquebec_gtfs.clone();
                let bridgeport_gtfs = bridgeport_gtfs.clone();
                // let chicago_text_str = chicago_text_str.clone();
                // let chicago_gtfs = chicago_gtfs.clone();
                let marta_realtime = marta_realtime.clone();
                let via_gtfs = via_gtfs.clone();
                // let cta_bus_gtfs = cta_bus_gtfs.clone();
                let flixbus_us_aggregator = flixbus_us_aggregator.clone();
                let flixbus_eu_aggregator = flixbus_eu_aggregator.clone();
                let realtime_feed_cache = realtime_feed_cache.clone();

                let mut kv_client = etcd.kv_client();
                let mut lease_client = etcd.lease_client();

                let mut last_429_elapsed: Option<Duration> = None;

                let hashmap_of_connections = hashmap_of_connections.clone();

                let too_many_requests_log = Arc::clone(&too_many_requests_log);

                async move {
                    let start = Instant::now();

                    let is_lta = feed_id == lta_realtime::FEED_ID;
                    let mut fetch_interval_ms = assignment.fetch_interval_ms.unwrap_or(1_000);
                    if is_lta {
                        // Both disruption datasets require two HTTP requests per poll.
                        fetch_interval_ms = fetch_interval_ms.max(30_000);
                    }

                    if let Some(last_fetch) = last_fetch_per_feed.get(&feed_id.clone()) {
                        let duration_since_last_fetch = last_fetch.elapsed().as_millis();

                        if duration_since_last_fetch < fetch_interval_ms as u128 {
                            //skip because timeout has not been reached
                            return;
                        }
                    }

                    if let Some(fetch_time_of_429) =
                        too_many_requests_log.get_async(feed_id.as_str()).await
                    {
                        let fetch_time_of_429 = fetch_time_of_429.get();

                        let new_now = Instant::now();
                        last_429_elapsed = Some(new_now.duration_since(*fetch_time_of_429));
                        if new_now.duration_since(*fetch_time_of_429) < Duration::from_secs(10) {
                            //dont fetch again if 429 was recent

                            return;
                        }
                    }

                    if let Some(trip_url) = &assignment.realtime_trip_updates {
                        if trip_url.contains("api.goswift.ly") && assignment.passwords.is_none() {
                            println!("Skipping {} because no password provided", feed_id);

                            return;
                        }
                    }

                    if let Some(alert_url) = &assignment.realtime_alerts {
                        if alert_url.contains("api.goswift.ly") && assignment.passwords.is_none() {
                            println!("Skipping {} because no password provided", feed_id);

                            return;
                        }
                    }

                    last_fetch_per_feed.insert(feed_id.clone(), Instant::now());

                    if is_lta && catenary::catenaryconfig::config().lta.api_key().is_none() {
                        eprintln!("Skipping {feed_id}: configure LTA_API_KEY or [lta].api_key");
                        return;
                    }

                    let use_proxy = !is_lta && match last_429_elapsed {
                        Some(duration) => {
                            duration <= Duration::from_secs(300) && assignment.passwords.is_none()
                        }
                        None => false,
                    };

                    let (timeout_duration, connect_timeout_duration) = match feed_id.as_str() {
                        "f-delfi~de~motis~rt" | "f-delfi~de~rt" | "f-u0-switzerland~rt" | "f-u0-switzerland~alerts~rt" => {
                            (Duration::from_secs(60), Duration::from_secs(60))
                        }
                        _ => (Duration::from_secs(10), Duration::from_secs(10))
                    };

                    let client_for_v_req = match use_proxy {
                        true => {
                            if timeout_duration > Duration::from_secs(10) {
                                proxy_clients_long_timeout.choose(&mut rand::rng()).unwrap().clone()
                            } else {
                                proxy_clients.choose(&mut rand::rng()).unwrap().clone()
                            }
                        }
                        false => {
                            if timeout_duration > Duration::from_secs(10) {
                                client_long_timeout.clone()
                            } else {
                                client.clone()
                            }
                        }
                    };

                    let vehicle_positions_request = make_reqwest_for_url(
                        UrlType::VehiclePositions,
                        &assignment,
                        client_for_v_req.clone(),
                    );

                    let client_for_t_req = match use_proxy {
                        true => {
                            if timeout_duration > Duration::from_secs(10) {
                                proxy_clients_long_timeout.choose(&mut rand::rng()).unwrap().clone()
                            } else {
                                proxy_clients.choose(&mut rand::rng()).unwrap().clone()
                            }
                        }
                        false => {
                            if timeout_duration > Duration::from_secs(10) {
                                client_long_timeout.clone()
                            } else {
                                client.clone()
                            }
                        }
                    };

                    let trip_updates_request = make_reqwest_for_url(
                        UrlType::TripUpdates,
                        &assignment,
                        client_for_t_req.clone(),
                    );

                    let client_for_a_req = match use_proxy {
                        true => {
                            if timeout_duration > Duration::from_secs(10) {
                                proxy_clients_long_timeout.choose(&mut rand::rng()).unwrap().clone()
                            } else {
                                proxy_clients.choose(&mut rand::rng()).unwrap().clone()
                            }
                        }
                        false => {
                            if timeout_duration > Duration::from_secs(10) {
                                client_long_timeout.clone()
                            } else {
                                client.clone()
                            }
                        }
                    };

                    let alerts_request = make_reqwest_for_url(
                        UrlType::Alerts,
                        &assignment,
                        client_for_a_req.clone(),
                    );

                    //run all requests concurrently
                    let vehicle_positions_future =
                        run_optional_req(vehicle_positions_request, client_for_v_req.clone(), timeout_duration, !use_proxy);
                    let trip_updates_future = async {
                        if is_lta {
                            lta_realtime::fetch(&assignment, UrlType::TripUpdates).await
                        } else {
                            run_optional_req(trip_updates_request, client_for_t_req.clone(), timeout_duration, !use_proxy).await
                        }
                    };
                    let alerts_future = async {
                        if is_lta {
                            lta_realtime::fetch(&assignment, UrlType::Alerts).await
                        } else {
                            run_optional_req(alerts_request, client_for_a_req.clone(), timeout_duration, !use_proxy).await
                        }
                    };

                    // println!("{}: Fetching data", feed_id);
                    let (vehicle_positions_data, trip_updates_data, alerts_data) = futures::join!(
                        vehicle_positions_future,
                        trip_updates_future,
                        alerts_future,
                    );

                    //send the data to aspen via tarpc

                    if !CUSTOM_FEEDS.contains(feed_id.as_str()) {
                        let vehicle_positions_http_status = match &vehicle_positions_data {
                            Some(Ok(response)) => Some(response.status),
                            _ => None,
                        };

                        let trip_updates_http_status = match &trip_updates_data {
                            Some(Ok(response)) => Some(response.status),
                            _ => None,
                        };

                        let alerts_http_status = match &alerts_data {
                            Some(Ok(response)) => Some(response.status),
                            _ => None,
                        };

                        if (vehicle_positions_http_status == Some(429))
                            || (trip_updates_http_status == Some(429))
                            || (alerts_http_status == Some(429))
                        {
                            println!("{}: 429 Rate limited", &feed_id);

                            let _ = too_many_requests_log
                                .insert_async(feed_id.clone(), std::time::Instant::now())
                                .await;
                        }

                        //lookup currently assigned realtime dataset in zookeeper
                        let fetch_assigned_node_meta = realtime_feed_cache.get(&feed_id);

                        match fetch_assigned_node_meta {
                            Some(data) => {
                                let worker_id = data.worker_id;

                                //send the data to the worker
                                //  println!(
                                //      "Attempting to send {} data to {} via tarpc",
                                //      feed_id, data.socket
                                // );

                                let mut aspen_client = None;
                                if let Some(aspen_client_get) =
                                    hashmap_of_connections.get_sync(&data.socket)
                                {
                                    aspen_client = Some(aspen_client_get.clone());
                                } else {
                                    let aspen_client_new =
                                        catenary::aspen::lib::spawn_aspen_client_from_ip(
                                            &data.socket,
                                        )
                                        .await;

                                    match aspen_client_new {
                                        Ok(aspen_client_new) => {
                                            let _ = hashmap_of_connections
                                                .upsert_sync(data.socket, aspen_client_new.clone());

                                            aspen_client = Some(aspen_client_new);
                                        }
                                        Err(aspen_connection_error) => {
                                            if let Some(aspen_client_get) =
                                                hashmap_of_connections.get_sync(&data.socket)
                                            {
                                                aspen_client = Some(aspen_client_get.clone());
                                            } else {
                                                eprintln!(
                                                    "aspen connection error: {:#?}",
                                                    aspen_connection_error
                                                );
                                            }
                                        }
                                    }
                                }

                                let aspen_client = aspen_client;

                                if let Some(aspen_client) = aspen_client {
                                    if vehicle_positions_http_status == Some(200)
                                        || trip_updates_http_status == Some(200)
                                        || alerts_http_status == Some(200)
                                    {
                                        let vehicle_positions_cleanup = match vehicle_positions_data
                                        {
                                            Some(Ok(response)) => {
                                                cleanup_response(
                                                    response,
                                                    UrlType::VehiclePositions,
                                                    &feed_id,
                                                    Arc::clone(&hashes_of_data),
                                                )
                                                .await
                                            }
                                            _ => None,
                                        };

                                        let trip_updates_cleanup = match trip_updates_data {
                                            Some(Ok(response)) => {
                                                cleanup_response(
                                                    response,
                                                    UrlType::TripUpdates,
                                                    &feed_id,
                                                    Arc::clone(&hashes_of_data),
                                                )
                                                .await
                                            }
                                            _ => None,
                                        };

                                        let mut alerts_cleanup = match alerts_data {
                                            Some(Ok(response)) => {
                                                cleanup_response(
                                                    response,
                                                    UrlType::Alerts,
                                                    &feed_id,
                                                    Arc::clone(&hashes_of_data),
                                                )
                                                .await
                                            }
                                            _ => None,
                                        };

                                        let mut alert_dupe_trips = false;

                                        if alerts_cleanup == trip_updates_cleanup {
                                            alerts_cleanup = None;
                                            alert_dupe_trips = true;
                                        }

                                        //map compression for all data
                                        let vehicle_positions_cleanup = vehicle_positions_cleanup.map(|v| {
                                            let mut e = ZlibEncoder::new(Vec::new(), Compression::default());
                                            e.write_all(&v).unwrap();
                                            e.finish().unwrap()
                                        });

                                        let trip_updates_cleanup = trip_updates_cleanup.map(|v| {
                                            let mut e = ZlibEncoder::new(Vec::new(), Compression::default());
                                            e.write_all(&v).unwrap();
                                            e.finish().unwrap()
                                        });

                                        let alerts_cleanup = alerts_cleanup.map(|v| {
                                            let mut e = ZlibEncoder::new(Vec::new(), Compression::default());
                                            e.write_all(&v).unwrap();
                                            e.finish().unwrap()
                                        });

                                        let tarpc_send_to_aspen = aspen_client
                                            .from_alpenrose_compressed(
                                                tarpc::context::current(),
                                                data.chateau_id.clone(),
                                                feed_id.clone(),
                                                vehicle_positions_cleanup,
                                                trip_updates_cleanup,
                                                alerts_cleanup,
                                                assignment.realtime_vehicle_positions.is_some(),
                                                assignment.realtime_trip_updates.is_some(),
                                                assignment.realtime_alerts.is_some(),
                                                vehicle_positions_http_status,
                                                trip_updates_http_status,
                                                alerts_http_status,
                                                duration_since_unix_epoch().as_millis() as u64,
                                                alert_dupe_trips
                                            )
                                            .await;

                                        match tarpc_send_to_aspen {
                                            Ok(_) => {
                                                //      println!(
                                                //  "feed {}|chateau {}: Successfully sent data sent to {}",
                                                //  feed_id, data.chateau_id, worker_id
                                                // );
                                            }
                                            Err(e) => {
                                                eprintln!(
                                                    "{}: Error sending data to {}: {}",
                                                    feed_id, worker_id, e
                                                );
                                            }
                                        }
                                    } else {
                                        println!(
                                            "HTTP statuses for feed {}, v {:?}, t{:?}, a{:?}",
                                            feed_id,
                                            vehicle_positions_http_status,
                                            trip_updates_http_status,
                                            alerts_http_status
                                        );
                                    }
                                }
                            }
                            None => {
                                eprintln!("{} was not assigned to a worker", feed_id);
                            }
                        }
                    } else {
                        match feed_id.as_str() {
                            "f-amtrak~rt" => {
                                let schedule = amtrak_gtfs.read().await.clone();
                                if let Some(gtfs) = schedule.as_deref() {
                                    let _ = custom_rt_feeds::amtrak::fetch_amtrak_data(
                                        realtime_feed_cache.clone(),
                                        &feed_id,
                                        gtfs,
                                        &client,
                                    )
                                    .await;
                                }
                            }
                            "f-9vg-dart~rt~catenary~unwire" => {
                                let _ = custom_rt_feeds::unwire::fetch_unwire_dart_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await;
                            }
                            "f-9vff-fortworthtransportationauthority~rt~catenary~unwire" => {
                                let _ = custom_rt_feeds::unwire::fetch_unwire_fawa_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await;
                            }

                            "f-viarail~rt" => {
                                let via_lock = via_gtfs.read().await;
                                if let Some(gtfs) = via_lock.as_ref() {
                                    custom_rt_feeds::viarail::fetch_via_data(
                                        realtime_feed_cache.clone(),
                                        &feed_id,
                                        &client,
                                        gtfs,
                                    )
                                    .await;
                                }
                            }
                            "f-mta~nyc~rt~lirr" => {
                                let _ = custom_rt_feeds::mta::fetch_mta_lirr_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await;
                            }
                            "f-mta~nyc~rt~mnr" => {
                                let _ = custom_rt_feeds::mta::fetch_mta_metronorth_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await;
                            }
                            "f-metrolinktrains~extra~rt" => {
                                custom_rt_feeds::metrolink_extra::fetch_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await
                            }
                            "f-bus~dft~gov~uk~rt" => {
                                let _ = custom_rt_feeds::uk::fetch_dft_bus_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await;
                            }
                            // "f-dp3-cta~rt" => {
                                // let chicago_text_lock = chicago_text_str.read().await;
                                // let chicago_gtfs_lock = chicago_gtfs.read().await;
                                // if let Some(chicago_text_str) = chicago_text_lock.as_ref() {
                                    // if let Some(chicago_gtfs) = chicago_gtfs_lock.as_ref() {
                                        // custom_rt_feeds::chicagotransit::fetch_chicago_data(
                                            // realtime_feed_cache.clone(),
                                            // &feed_id,
                                            // &client,
                                            // chicago_text_str.as_str(),
                                            // chicago_gtfs,
                                            // &assignment,
                                        // )
                                        // .await;
                                    // }
                                // }
                            // },
                            "f-dnh-marta~catenary~rt" => {
                                let converter = marta_realtime.read().await.clone();
                                if let Some(converter) = converter {
                                    custom_rt_feeds::marta::fetch_marta_data(
                                        realtime_feed_cache.clone(),
                                        &feed_id,
                                        converter.as_ref(),
                                        &assignment,
                                    )
                                    .await;
                                }
                            },
                             "f-rtcquebec~rt" => {
                                let rtc_lock = rtcquebec_gtfs.read().await;
                                if let Some(gtfs) = rtc_lock.as_ref() {
                                    custom_rt_feeds::rtcquebec::fetch_rtc_data(
                                        realtime_feed_cache.clone(),
                                        &feed_id,
                                        gtfs,
                                        &client,
                                    )
                                    .await;
                                }
                            }
                            "f-dr7f-greaterbridgeporttransit~rt" => {
                                let lock = bridgeport_gtfs.read().await;
                                if let Some(gtfs) = lock.as_ref() {
                                    if let Err(e) = custom_rt_feeds::bridgeport::fetch_bridgeport_data(
                                        realtime_feed_cache.clone(),
                                        &feed_id,
                                        &client,
                                        gtfs,
                                    )
                                    .await {
                                        eprintln!("Error fetching bridgeport: {}", e);
                                    }
                                }
                            }
                            "f-tlms~rt" => {
                                custom_rt_feeds::tlms::fetch_tlms_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await;
                            }
                            // "f-dp3-cta~bus~rt" => {
                                // let cta_bus_lock = cta_bus_gtfs.read().await;
                                // if let Some(gtfs) = cta_bus_lock.as_ref() {
                                    // custom_rt_feeds::cta_bus::fetch_cta_bus_data(
                                        // realtime_feed_cache.clone(),
                                        // &feed_id,
                                        // gtfs,
                                        // &assignment,
                                    // )
                                    // .await;
                                // }
                            // }
                            "f-f244-sto~rt" => {
                                 let _ = custom_rt_feeds::sto_ca::recuperer_les_donnees_sto(
                                     realtime_feed_cache.clone(),
                                     &client,
                                     &feed_id,
                                 )
                                .await;
                            }
                            "f-northern~indiana~commuter~transportation~district~catenary~alerts~rt" => {
                                let _ = custom_rt_feeds::northern_indiana::fetch_northern_indiana_data(
                                    realtime_feed_cache.clone(),
                                    &feed_id,
                                    &client,
                                )
                                .await;
                            }
                            "f-flixbus~us~rt" => {
                                let lock = flixbus_us_aggregator.read().await;
                                if let Some(aggregator) = lock.as_ref() {
                                    if let Err(e) = custom_rt_feeds::flixbus::fetch_flixbus_data(
                                        realtime_feed_cache.clone(),
                                        &feed_id,
                                        aggregator,
                                    ).await {
                                        eprintln!("Error fetching flixbus us: {}", e);
                                    }
                                }
                            }
                            "f-flixbus~eu~rt" => {
                                let lock = flixbus_eu_aggregator.read().await;
                                if let Some(aggregator) = lock.as_ref() {
                                    if let Err(e) = custom_rt_feeds::flixbus::fetch_flixbus_data(
                                        realtime_feed_cache.clone(),
                                        &feed_id,
                                        aggregator,
                                    ).await {
                                        eprintln!("Error fetching flixbus eu: {}", e);
                                    }
                                }
                            }
                            _ => {}
                        }
                    }

                    let duration = start.elapsed();
                    let duration = duration.as_secs_f64();
                    //println!("{}: took {:.3?}s", feed_id, duration);

                    //renew lease
                    if rand::rng().random_bool(0.1) {
                        let _ = lease_client.keep_alive(lease_id).await;
                    }
                }
            }),
    )
    .buffer_unordered(request_limit)
    .collect::<Vec<()>>()
    .await;

    Ok(())
}

struct FeedResponse {
    status: u16,
    body: Result<Vec<u8>, reqwest::Error>,
}

fn is_connection_reset(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(cause) = current {
        if cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionReset)
            || cause
                .to_string()
                .to_ascii_lowercase()
                .contains("connection reset by peer")
        {
            return true;
        }
        current = cause.source();
    }
    false
}

// Only replay direct, ordinary GETs. Never expose authentication headers in argv
// or bypass the existing proxy/rate-limit policy.
fn wget_eligible(request: &reqwest::Request) -> bool {
    request.method() == reqwest::Method::GET
        && matches!(request.url().scheme(), "http" | "https")
        && request.url().username().is_empty()
        && request.url().password().is_none()
        && request
            .headers()
            .keys()
            .all(|name| matches!(name.as_str(), "user-agent" | "cache-control"))
}

async fn wget_fallback(request: &reqwest::Request, timeout: Duration) -> Option<FeedResponse> {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;

    let mut command = tokio::process::Command::new("wget");
    command
        .arg("--no-config")
        .arg("--tries=1")
        .arg(format!("--timeout={}", timeout.as_secs().max(1)))
        .arg("--server-response")
        .arg("--output-document=-")
        .arg("--input-file=-")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for (name, value) in request.headers() {
        command.arg(format!("--header={}: {}", name, value.to_str().ok()?));
    }

    // Pass the URL via stdin rather than argv (it may contain query credentials).
    let mut child = command.spawn().ok()?;
    let mut stdin = child.stdin.take()?;
    let result = tokio::time::timeout(timeout, async move {
        stdin.write_all(request.url().as_str().as_bytes()).await?;
        stdin.write_all(b"\n").await?;
        drop(stdin);
        child.wait_with_output().await
    })
    .await
    .ok()?
    .ok()?;

    let status = String::from_utf8_lossy(&result.stderr)
        .lines()
        .filter_map(|line| {
            let mut fields = line.trim().split_whitespace();
            if !fields.next()?.starts_with("HTTP/") {
                return None;
            }
            fields.next()?.parse::<u16>().ok()
        })
        .last()?;

    if result.status.success() && status == 200 {
        Some(FeedResponse {
            status,
            body: Ok(result.stdout),
        })
    } else if status == 429 {
        // Preserve the existing rate-limit handling; never forward error bodies.
        Some(FeedResponse {
            status,
            body: Ok(Vec::new()),
        })
    } else {
        None
    }
}

async fn run_optional_req(
    request: Option<reqwest::Request>,
    client: reqwest::Client,
    timeout: Duration,
    allow_wget: bool,
) -> Option<Result<FeedResponse, Box<dyn std::error::Error + Sync + Send>>> {
    let request = request?;
    let replay = if allow_wget && wget_eligible(&request) {
        request.try_clone()
    } else {
        None
    };

    let response = match client.execute(request).await {
        Ok(response) => {
            let status = response.status().as_u16();
            let body = response.bytes().await.map(|bytes| bytes.to_vec());
            if status == 200 && body.as_ref().err().is_some_and(|e| is_connection_reset(e)) {
                if let Some(request) = &replay {
                    if let Some(fallback) = wget_fallback(request, timeout).await {
                        eprintln!("Alpenrose: wget recovered a connection reset");
                        return Some(Ok(fallback));
                    }
                }
            }
            Ok(FeedResponse { status, body })
        }
        Err(error) => {
            if is_connection_reset(&error) {
                if let Some(request) = &replay {
                    if let Some(fallback) = wget_fallback(request, timeout).await {
                        eprintln!("Alpenrose: wget recovered a connection reset");
                        return Some(Ok(fallback));
                    }
                }
            }
            Err(error.into())
        }
    };
    Some(response)
}

#[cfg(test)]
mod wget_tests {
    use super::*;

    #[test]
    fn detects_connection_reset_only() {
        assert!(is_connection_reset(&std::io::Error::from(
            std::io::ErrorKind::ConnectionReset
        )));
        assert!(!is_connection_reset(&std::io::Error::from(
            std::io::ErrorKind::TimedOut
        )));
    }

    #[test]
    fn only_replays_safe_get_requests() {
        let client = reqwest::Client::new();
        assert!(wget_eligible(
            &client.get("https://example.com/feed").build().unwrap()
        ));
        assert!(!wget_eligible(
            &client.post("https://example.com/feed").build().unwrap()
        ));
        assert!(!wget_eligible(
            &client
                .get("https://example.com/feed")
                .header("Authorization", "secret")
                .build()
                .unwrap()
        ));
    }
}

#[derive(Debug, Hash, Clone, Eq, PartialEq)]
pub enum UrlType {
    VehiclePositions,
    TripUpdates,
    Alerts,
}

pub fn make_reqwest_for_url(
    url_type: UrlType,
    assignment: &RealtimeFeedFetch,
    client: reqwest::Client,
) -> Option<reqwest::Request> {
    // LTA needs a two-stage authenticated download, not the generic direct-URL path.
    if assignment.feed_id == lta_realtime::FEED_ID {
        return None;
    }
    let url = match url_type {
        UrlType::VehiclePositions => assignment.realtime_vehicle_positions.as_ref(),
        UrlType::TripUpdates => assignment.realtime_trip_updates.as_ref(),
        UrlType::Alerts => assignment.realtime_alerts.as_ref(),
    };

    match url {
        Some(url) => {
            if url.contains("raildata.njtransit.com") {
                //i really dont care about this key.... so what?
                let form = reqwest::multipart::Form::new().text("token", "638671989162459331");

                return Some(
                    client
                        .request(reqwest::Method::POST, url)
                        .multipart(form)
                        .build()
                        .unwrap(),
                );
            }

            let mut request = client.get(url);

            // many servers do not accept a response without a user agent
            request = request.header(
                "User-Agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:135.0) Gecko/20100101 Firefox/135.0",
            );

            //on some azure api systems and api gateways, a no-cache value is required to return fresh data.
            request = request.header("Cache-Control", "no-cache");

            if let Some(passwords) = &assignment.passwords {
                //choose random account to use
                if !passwords.is_empty() {
                    let password_info = passwords.choose(&mut rand::rng());

                    if let Some(password_info) = password_info {
                        if password_info.password.len() == assignment.key_formats.len() {
                            let mut url_parameter_seq: Vec<(String, String)> = vec![];
                            for (key_index, key_format) in assignment.key_formats.iter().enumerate()
                            {
                                match key_format {
                                    KeyFormat::Header(header) => {
                                        request = request
                                            .header(header, &password_info.password[key_index]);
                                    }
                                    KeyFormat::UrlQuery(query) => {
                                        url_parameter_seq.push((
                                            query.to_string(),
                                            password_info.password[key_index].to_string(),
                                        ));
                                    }
                                }
                            }

                            request = request.query(&url_parameter_seq);
                        } else {
                            println!(
                                "Password length does not match key format length for feed_id: {}",
                                assignment.feed_id
                            );
                            return None;
                        }
                    }
                }
            }

            match request.build() {
                Ok(request) => Some(request),
                Err(e) => {
                    eprintln!("Error building request: {}", e);
                    None
                }
            }
        }
        None => None,
    }
}
