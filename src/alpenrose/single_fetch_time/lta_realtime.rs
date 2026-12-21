//! DataMall's realtime endpoints return JSON with a temporary protobuf URL.
//! Resolve each endpoint on every poll; do not keep signed URLs or keys in etcd.

use super::{FeedResponse, RealtimeFeedFetch, UrlType};
use prost::Message;
use reqwest::{Client, Request, StatusCode, Url, header::HeaderValue, redirect::Policy};
use serde::Deserialize;
use std::{error::Error, sync::LazyLock, time::Duration};

pub(super) const FEED_ID: &str = "f-w21z-lta~trains~rt";
const TRIPS_URL: &str =
    "https://datamall2.mytransport.sg/ltaodataservice/GTFSRealtimeTrainTripUpdates";
// Canonical URL from DataMall API guide v6.11, section 2.32. The older Atlas
// spelling GTFSRealtimeTrainAlerts is not the documented endpoint.
const ALERTS_URL: &str =
    "https://datamall2.mytransport.sg/ltaodataservice/GTFSRealTimeTrainServiceAlerts";

type FetchError = Box<dyn Error + Send + Sync>;

static CLIENT: LazyLock<Client> = LazyLock::new(|| {
    Client::builder()
        .https_only(true)
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(10))
        .gzip(true)
        .deflate(true)
        .brotli(true)
        .build()
        .expect("LTA HTTPS client")
});

#[derive(Deserialize)]
struct DownloadLinks {
    value: Vec<DownloadLink>,
}

#[derive(Deserialize)]
struct DownloadLink {
    #[serde(alias = "Link")]
    link: String,
}

fn endpoint(assignment: &RealtimeFeedFetch, kind: UrlType) -> Option<&'static str> {
    if assignment.feed_id != FEED_ID {
        return None;
    }
    match kind {
        UrlType::TripUpdates => assignment.realtime_trip_updates.as_ref().map(|_| TRIPS_URL),
        UrlType::Alerts => assignment.realtime_alerts.as_ref().map(|_| ALERTS_URL),
        UrlType::VehiclePositions => None,
    }
}

fn metadata_request(client: &Client, url: &str, key: &str) -> Result<Request, FetchError> {
    let mut key = HeaderValue::from_str(key).map_err(|_| "Invalid LTA AccountKey header")?;
    key.set_sensitive(true);
    Ok(client
        .get(url)
        .header("AccountKey", key)
        .header("Accept", "application/json")
        .build()
        .map_err(|_| "Could not build LTA metadata request")?)
}

fn download_url(response: DownloadLinks) -> Result<Url, FetchError> {
    let link = response
        .value
        .first()
        .ok_or("LTA metadata contains no download link")?;
    let url = Url::parse(&link.link).map_err(|_| "Invalid LTA download link")?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err("LTA download link must be HTTPS without embedded credentials".into());
    }
    Ok(url)
}

fn validate_feed(bytes: &[u8]) -> Result<(), FetchError> {
    let message = gtfs_realtime::FeedMessage::decode(bytes)
        .map_err(|_| "LTA download is not a valid GTFS-RT protobuf")?;
    if message.header.gtfs_realtime_version.is_empty() {
        return Err("LTA GTFS-RT protobuf is missing its feed version".into());
    }
    // An empty entity list is valid with no disruptions and must reach Aspen.
    Ok(())
}

pub(super) async fn fetch(
    assignment: &RealtimeFeedFetch,
    kind: UrlType,
) -> Option<Result<FeedResponse, FetchError>> {
    let url = endpoint(assignment, kind)?;
    let key = catenary::catenaryconfig::config().lta.api_key()?;
    let response = fetch_protobuf(url, key).await;
    if let Err(error) = &response {
        // All errors from fetch_protobuf are sanitised, with no URLs or keys.
        eprintln!("{FEED_ID}: {error}");
    }
    Some(response)
}

async fn fetch_protobuf(endpoint: &str, key: &str) -> Result<FeedResponse, FetchError> {
    let client = &*CLIENT;
    let metadata = client
        .execute(metadata_request(client, endpoint, key)?)
        .await
        .map_err(|_| "LTA realtime metadata request failed")?;
    let status = metadata.status();
    if status != StatusCode::OK {
        // Preserve 429 for Alpenrose's normal per-feed backoff.
        return Ok(FeedResponse {
            status: status.as_u16(),
            body: Ok(Vec::new()),
        });
    }
    let response = metadata
        .json::<DownloadLinks>()
        .await
        .map_err(|_| "Invalid LTA realtime metadata JSON")?;
    let signed_url = download_url(response)?;

    // The key was set only on the metadata request, not on the client.
    // Do not forward it to the signed storage URL, and do not log that URL.
    let protobuf = client
        .get(signed_url)
        .send()
        .await
        .map_err(|_| "LTA realtime protobuf download failed")?;
    let status = protobuf.status();
    if status != StatusCode::OK {
        return Ok(FeedResponse {
            status: status.as_u16(),
            body: Ok(Vec::new()),
        });
    }
    let bytes = protobuf
        .bytes()
        .await
        .map_err(|_| "Could not read LTA realtime protobuf")?;
    validate_feed(&bytes)?;
    Ok(FeedResponse {
        status: status.as_u16(),
        body: Ok(bytes.to_vec()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assignment() -> RealtimeFeedFetch {
        RealtimeFeedFetch {
            feed_id: FEED_ID.into(),
            realtime_vehicle_positions: None,
            realtime_trip_updates: Some(TRIPS_URL.into()),
            realtime_alerts: Some(
                "https://datamall2.mytransport.sg/ltaodataservice/GTFSRealtimeTrainAlerts".into(),
            ),
            key_formats: vec![],
            passwords: None,
            fetch_interval_ms: Some(30_000),
        }
    }

    #[test]
    fn selects_only_the_documented_endpoints() {
        let mut assignment = assignment();
        assert_eq!(endpoint(&assignment, UrlType::TripUpdates), Some(TRIPS_URL));
        assert_eq!(endpoint(&assignment, UrlType::Alerts), Some(ALERTS_URL));
        assert_eq!(endpoint(&assignment, UrlType::VehiclePositions), None);
        assert!(
            super::super::make_reqwest_for_url(UrlType::Alerts, &assignment, Client::new())
                .is_none()
        );
        assignment.realtime_alerts = None;
        assert_eq!(endpoint(&assignment, UrlType::Alerts), None);
        assignment.feed_id = "other-feed".into();
        assert_eq!(endpoint(&assignment, UrlType::TripUpdates), None);
    }

    #[test]
    fn key_is_sensitive_and_not_a_client_default() {
        let client = Client::new();
        let request = metadata_request(&client, TRIPS_URL, "dummy-key").unwrap();
        assert_eq!(request.headers()["accountkey"], "dummy-key");
        assert!(request.headers()["accountkey"].is_sensitive());
        assert_eq!(request.headers()["accept"], "application/json");
        assert!(!super::super::wget_eligible(&request));
        let request = client.get("https://example.com/feed.pb").build().unwrap();
        assert!(!request.headers().contains_key("accountkey"));
    }

    #[test]
    fn parses_signed_links_and_rejects_unsafe_links() {
        for name in ["link", "Link"] {
            let response = serde_json::from_value(serde_json::json!({
                "value": [{(name): "https://example.com/gtfs.pb?signature=test"}]
            }))
            .unwrap();
            assert_eq!(
                download_url(response).unwrap().as_str(),
                "https://example.com/gtfs.pb?signature=test"
            );
        }
        for json in [
            r#"{"value":[]}"#,
            r#"{"value":[{"link":""}]}"#,
            r#"{"value":[{"link":"http://example.com/gtfs.pb"}]}"#,
            r#"{"value":[{"link":"https://user:pass@example.com/gtfs.pb"}]}"#,
        ] {
            assert!(download_url(serde_json::from_str(json).unwrap()).is_err());
        }
    }

    #[test]
    fn accepts_empty_disruption_snapshot_but_rejects_invalid_body() {
        let mut message = gtfs_realtime::FeedMessage::default();
        message.header.gtfs_realtime_version = "2.0".into();
        assert!(validate_feed(&message.encode_to_vec()).is_ok());
        assert!(validate_feed(b"").is_err());
        assert!(validate_feed(b"{\"value\":[]}").is_err());
    }
}
