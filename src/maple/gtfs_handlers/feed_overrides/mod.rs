// Copyright Kyler Chin <kyler@catenarymaps.org>
// Catenary Transit Initiatives
// Removal of the attribution is not allowed, as covered under the AGPL license

//! Feed-specific overrides in the order used by Maple ingestion.
//! Only the region containing a matching feed ID changes the feed.

use gtfs_rapide::Gtfs;
use std::error::Error;

mod germany;
mod united_kingdom;
mod united_states;
mod canada;
mod europe;
mod asia;
mod oceania;

pub(crate) async fn preprocess_files(
    feed_id: &str,
    path: &str,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    germany::before_route_colours(feed_id, path)?;
    united_kingdom::before_route_colours(feed_id, path)?;

    // Preserve the best-effort colour fix before any Pfaedle pass.
    let _ = crate::gtfs_handlers::route_file_fixer::fix_gtfs_route_colors(path);
    germany::preprocess_files(feed_id, path).await?;
    united_kingdom::preprocess_files(feed_id, path).await?;
    united_states::preprocess_files(feed_id, path).await?;
    canada::preprocess_files(feed_id, path).await?;
    europe::preprocess_files(feed_id, path).await?;
    asia::preprocess_files(feed_id, path).await?;
    oceania::preprocess_files(feed_id, path).await?;
    asia::after_pfaedle(feed_id, path)?;
    Ok(())
}

pub(crate) fn normalize_gtfs(feed_id: &str, mut gtfs: Gtfs) -> Gtfs {
    gtfs = germany::normalize_gtfs(feed_id, gtfs);
    gtfs = united_states::normalize_gtfs(feed_id, gtfs);
    gtfs = canada::normalize_gtfs(feed_id, gtfs);
    gtfs = europe::normalize_gtfs(feed_id, gtfs);
    gtfs = asia::normalize_gtfs(feed_id, gtfs);
    gtfs = oceania::normalize_gtfs(feed_id, gtfs);
    gtfs
}

// Coach overrides are applied by the caller before this final set of corrections.
pub(crate) fn after_coach_policy(feed_id: &str, gtfs: Gtfs) -> Gtfs {
    let gtfs = united_states::after_coach_policy(feed_id, gtfs);
    europe::after_coach_policy(feed_id, gtfs)
}
