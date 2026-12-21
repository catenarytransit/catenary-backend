use crate::RealtimeFeedFetch;
use catenary::duration_since_unix_epoch;
use prost::Message;
use rand::seq::IndexedRandom;

pub async fn fetch_marta_data(
    realtime_feed_cache: std::sync::Arc<
        catenary::etcd_cache::EtcdCache<catenary::RealtimeFeedMetadataEtcd>,
    >,
    feed_id: &str,
    converter: &marta_gtfs_rt::MartaGtfsRt,
    assignment: &RealtimeFeedFetch,
) {
    let Some(passwords) = &assignment.passwords else {
        eprintln!("{}: MARTA realtime feed has no password/API key", feed_id);
        return;
    };

    let Some(account) = passwords.choose(&mut rand::rng()) else {
        eprintln!(
            "{}: MARTA realtime feed has an empty password list",
            feed_id
        );
        return;
    };

    // MARTA takes one API key as the `apiKey` query parameter. Keep this deliberately
    // consistent with chicagotransit.rs: choose one configured account and use its first key.
    if account.password.len() != 1 {
        eprintln!(
            "{}: MARTA realtime feed expected exactly one password value, got {}",
            feed_id,
            account.password.len()
        );
        return;
    }
    let api_key = &account.password[0];

    let Some(worker_metadata) = realtime_feed_cache.get(feed_id) else {
        eprintln!("{}: no assigned Aspen node found for MARTA", feed_id);
        return;
    };

    // The converter takes reqwest 0.12, while Alpenrose uses 0.13 elsewhere.
    static CLIENT: tokio::sync::OnceCell<reqwest_marta::Client> =
        tokio::sync::OnceCell::const_new();
    let client = match CLIENT
        .get_or_try_init(|| async {
            reqwest_marta::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .connect_timeout(std::time::Duration::from_secs(5))
                .build()
        })
        .await
    {
        Ok(client) => client,
        Err(e) => {
            eprintln!("{feed_id}: failed to build MARTA client: {e}");
            return;
        }
    };

    // fetch joins arrivals with rail consists. Offline process_rows skips that lookup.
    let realtime = match converter.fetch(client, api_key.as_str()).await {
        Ok(realtime) => realtime,
        Err(e) => {
            eprintln!("{feed_id}: failed to fetch MARTA realtime data: {e}");
            return;
        }
    };

    // The converter returns decoded feeds on success without exposing the HTTP status.
    let http_status = reqwest_marta::StatusCode::OK.as_u16();
    let aspen_client =
        match catenary::aspen::lib::spawn_aspen_client_from_ip(&worker_metadata.socket).await {
            Ok(client) => client,
            Err(e) => {
                eprintln!(
                    "{}: failed to connect to Aspen at {}: {}",
                    feed_id, worker_metadata.socket, e
                );
                return;
            }
        };

    let worker_id = worker_metadata.worker_id;
    let send_result = aspen_client
        .from_alpenrose(
            tarpc::context::current(),
            worker_metadata.chateau_id.clone(),
            String::from(feed_id),
            Some(realtime.vehicle_positions.encode_to_vec()),
            Some(realtime.trip_updates.encode_to_vec()),
            Some(realtime.alerts.encode_to_vec()),
            true,
            true,
            true,
            Some(http_status),
            Some(http_status),
            Some(http_status),
            duration_since_unix_epoch().as_millis() as u64,
        )
        .await;

    if let Err(e) = send_result {
        eprintln!(
            "{}: error sending MARTA data to {}: {}",
            feed_id, worker_id, e
        );
    }
}
