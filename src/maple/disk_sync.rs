//! PostgreSQL-independent Atlas scheduling. Run once from cron/systemd.
//! No import failure invalidates the previously published generation.
use catenary::maple_store::disk::DiskStore;
use serde::Serialize;
use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    rc::Rc,
};

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Serialize)]
struct Status {
    feed: String,
    chateau: String,
    checked_unix_ms: u128,
    result: &'static str,
    generation: Option<String>,
}

fn save_status(root: &Path, status: &Status) -> anyhow::Result<()> {
    let dir = root.join("sync-status");
    fs::create_dir_all(&dir)?;
    let key = blake3::hash(status.feed.as_bytes()).to_hex().to_string();
    let tmp = dir.join(format!(".{key}-{}.tmp", uuid::Uuid::new_v4()));
    let mut f = File::create_new(&tmp)?;
    serde_json::to_writer(&mut f, status)?;
    f.flush()?;
    f.sync_all()?;
    fs::rename(&tmp, dir.join(format!("{key}.json")))?;
    #[cfg(unix)]
    File::open(&dir)?.sync_all()?;
    Ok(())
}

fn safe_feed_id(feed: &str) -> bool {
    !feed.is_empty() && feed.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_~.".contains(&b))
        && feed != "." && feed != ".."
}

/// Intentionally process one archive at a time, including normalization and
/// reduction. Large nationwide feeds must not multiply peak memory.
pub async fn run(
    root: &Path,
    atlas: &str,
    explicit_feeds: &[String],
    force: bool,
) -> anyhow::Result<()> {
    let _store = DiskStore::open(root)?;
    let root = root.canonicalize()?;
    // A single scheduled writer per disk root; acquire via try_lock so a
    // second service invocation fails promptly instead of blocking Tokio.
    let lock = OpenOptions::new().read(true).write(true).create(true)
        .truncate(false).open(root.join(".atlas-sync.lock"))?;
    lock.try_lock().map_err(|_| anyhow::anyhow!("another Maple disk-sync is running"))?;
    let atlas = crate::delete_overlapping_feeds_dmfr::delete_overlapping_feeds(
        dmfr_dataset_reader::read_folders(atlas).map_err(|e| anyhow::anyhow!("read Atlas: {e}"))?,
    );
    let chateaux = crate::chateau_postprocess::feed_id_to_chateau_id_pivot_table(&chateau::chateau(&atlas));
    let env_filter = std::env::var("ONLY_FEED_IDS").unwrap_or_default();
    let only: HashSet<_> = explicit_feeds.iter().map(String::as_str)
        .chain(env_filter.split(',').map(str::trim).filter(|s| !s.is_empty())).collect();
    let skip_env = std::env::var("SKIP_FEED_IDS").unwrap_or_default();
    let skipped: HashSet<_> = skip_env.split(',').map(str::trim).collect();
    let mut feeds: Vec<_> = atlas.feed_hashmap.values()
        .filter(|f| f.spec == dmfr::FeedSpec::Gtfs && f.urls.static_current.is_some()
            && !f.id.ends_with("~flex") && !skipped.contains(f.id.as_str())
            && (only.is_empty() || only.contains(f.id.as_str())))
        .collect();
    feeds.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    anyhow::ensure!(!feeds.is_empty(), "Atlas contains no eligible static feeds for the selected scope");
    for id in &only {
        anyhow::ensure!(feeds.iter().any(|f| f.id == *id), "requested feed {id} not eligible in Atlas");
    }
    if only.is_empty() {
        anyhow::ensure!(atlas.list_of_bad_files.as_ref().is_none_or(Vec::is_empty), "refusing unscoped sync with malformed Atlas entries");
    }

    let scratch_root = root.join("download-staging");
    fs::create_dir_all(&scratch_root)?;
    // The scheduler lock proves abandoned scratch directories have no live
    // producer. Never touch generation directories here.
    for item in fs::read_dir(&scratch_root)? {
        let item = item?;
        if item.file_type()?.is_dir() && item.file_name().to_str()
            .is_some_and(|name| uuid::Uuid::parse_str(name).is_ok()) {
            fs::remove_dir_all(item.path())?;
        }
    }

    let mut failures = 0usize;
    for feed in feeds {
        let Some(chateau) = chateaux.get(&feed.id) else {
            eprintln!("disk-sync: no château for {}", feed.id);
            failures += 1;
            continue;
        };
        if !safe_feed_id(&feed.id) {
            eprintln!("disk-sync: invalid feed ID");
            failures += 1;
            continue;
        }
        let result: anyhow::Result<Option<String>> = async {
            let scratch = Scratch(scratch_root.join(uuid::Uuid::new_v4().to_string()));
            fs::create_dir(&scratch.0)?;
            let archives = scratch.0.join("archives");
            let unpacked = scratch.0.join("unpacked");
            fs::create_dir(&archives)?;
            let zip = archives.join(format!("{}.zip", feed.id));
            let digest = crate::transitland_download::download_to_disk(
                &feed.id, &feed.urls.static_current.as_ref().unwrap().to_string(), &zip,
            ).await?;
            let a = archives.to_str().ok_or_else(|| io::Error::other("non-UTF8 staging directory"))?;
            let u = unpacked.to_str().ok_or_else(|| io::Error::other("non-UTF8 staging directory"))?;
            // Reuse feed-specific subfolder extraction, fixes and preprocessing.
            crate::gtfs_handlers::flatten::flatten_feed(a, u, &feed.id, Rc::new((*feed).clone()))
                .map_err(|_| anyhow::anyhow!("GTFS flattening failed"))?;
            let input = unpacked.join(&feed.id);
            crate::gtfs_handlers::fix_files::fix_files_in_gtfs_directory(
                input.to_str().ok_or_else(|| io::Error::other("non-UTF8 GTFS directory"))?,
            )?;
            let version = crate::gtfs_handlers::MAPLE_INGESTION_VERSION.to_string();
            let generation = crate::disk_ingest::import_feed(&root, &input, &feed.id, chateau, Some((digest, version)), force)
                .await.map_err(|e| anyhow::anyhow!("{e}"))?;
            Ok(generation.map(|g| g.attempt))
        }.await;
        let (state, generation) = match result {
            Ok(Some(id)) => ("published", Some(id)),
            Ok(None) => ("unchanged", None),
            Err(e) => {
                failures += 1;
                // Do not log download URLs or provider authentication data.
                eprintln!("disk-sync: {} failed: {e}", feed.id);
                ("failed", None)
            }
        };
        save_status(&root, &Status {
            feed: feed.id.clone(), chateau: chateau.clone(),
            checked_unix_ms: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_millis(),
            result: state, generation,
        })?;
    }
    anyhow::ensure!(failures == 0, "{failures} native Atlas imports failed; previously published schedules retained");
    Ok(())
}
