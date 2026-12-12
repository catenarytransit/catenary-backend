//! Applies `cta-gtfs-fixer` to the official CTA GTFS-RT feed.
//!
//! The fixer needs the manifest produced by fixing the static schedule, so this module
//! downloads the official CTA static GTFS, runs the same (deterministic) schedule fix that
//! maple runs at ingest, and keeps a stateful `RtFixer` alive between polls.

use cta_gtfs_fixer::{Config, Feed, RtContext, RtFixer, fix_gtfs};
use gtfs_realtime::FeedMessage;
use prost::Message;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// The official CTA realtime feed, fetched through the generic path.
pub const RT_FEED_ID: &str = "f-dp3-cta~official~rt";
pub const STATIC_GTFS_URL: &str = "https://www.transitchicago.com/downloads/sch_data/google_transit.zip";

const REFRESH_EVERY: Duration = Duration::from_secs(6 * 60 * 60);
const RETRY_AFTER: Duration = Duration::from_secs(5 * 60);

pub type CtaFixerCache = Arc<Mutex<Option<RtFixer>>>;

/// Download the schedule, fix it and swap in a fresh `RtFixer`. Runs forever.
pub async fn refresh_loop(client: reqwest::Client, cache: CtaFixerCache) {
    loop {
        match build_fixer(&client).await {
            Ok(fixer) => {
                *cache.lock().await = Some(fixer);
                println!("CTA fixer: schedule fixed, realtime remapping active.");
                tokio::time::sleep(REFRESH_EVERY).await;
            }
            Err(e) => {
                eprintln!("CTA fixer: failed to build ({e}); retrying");
                tokio::time::sleep(RETRY_AFTER).await;
            }
        }
    }
}

async fn build_fixer(client: &reqwest::Client) -> Result<RtFixer, Box<dyn std::error::Error + Send + Sync>> {
    let bytes = client
        .get(STATIC_GTFS_URL)
        .timeout(Duration::from_secs(300))
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;

    let dir = std::env::temp_dir().join(format!("catenary-cta-fixer-{}", std::process::id()));
    tokio::fs::create_dir_all(&dir).await?;
    let zip_path = dir.join("google_transit.zip");
    tokio::fs::write(&zip_path, &bytes).await?;
    drop(bytes);

    let zip_for_task = zip_path.clone();
    let manifest = tokio::task::spawn_blocking(move || {
        let fixed = fix_gtfs(Feed::open(&zip_for_task)?, &Config::embedded())?;
        for w in &fixed.report.warnings {
            eprintln!("CTA fixer warning: {w}");
        }
        Ok::<_, cta_gtfs_fixer::FixError>(fixed.manifest)
    })
    .await?;
    let _ = tokio::fs::remove_dir_all(&dir).await;

    Ok(RtFixer::new(RtContext::from_manifest(&manifest?)))
}

/// Remap the three feeds of one poll. Trip updates go first so that vehicle positions can
/// reuse their trip assignments. Anything undecodable, or any poll before the schedule is
/// ready, passes through unchanged.
pub async fn fix_poll(
    cache: &CtaFixerCache,
    vehicle_positions: Option<Vec<u8>>,
    trip_updates: Option<Vec<u8>>,
    alerts: Option<Vec<u8>>,
) -> (Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>) {
    let mut guard = cache.lock().await;
    let Some(fixer) = guard.as_mut() else {
        return (vehicle_positions, trip_updates, alerts);
    };
    let mut run = |data: Option<Vec<u8>>| {
        data.map(|raw| match FeedMessage::decode(raw.as_slice()) {
            Ok(msg) => fixer.process(msg).encode_to_vec(),
            Err(_) => raw,
        })
    };
    let tu = run(trip_updates);
    let vp = run(vehicle_positions);
    let al = run(alerts);
    (vp, tu, al)
}
