//! Native disk participants in a mixed regional compiler. PostgreSQL still
//! resolves the geographic region and its existing SQL sources.
use anyhow::{Context, Result, ensure};
use catenary::{
    maple_store::{self, disk::DiskGeneration},
    routing_common::routing_regions::{ChateauSource, RegionSelection},
};
use postgres::Client;
use std::collections::HashSet;

pub fn extend_selection(client: &mut Client, selection: &mut RegionSelection, explicit: &[String]) -> Result<()> {
    let configured = maple_store::configured_native_feeds();
    for feed in explicit {
        ensure!(configured.contains(feed), "native feed {feed} not in MAPLE_NATIVE_FEEDS");
    }
    let Some(store) = maple_store::configured_native_store()? else { return Ok(()); };
    let registered: HashSet<String> = client.query(
        "SELECT DISTINCT onestop_feed_id FROM gtfs.source_registry WHERE onestop_feed_id=ANY($1)",
        &[&configured],
    )?.into_iter().map(|r| r.get(0)).collect();
    for feed in configured {
        let forced = explicit.contains(&feed);
        if registered.contains(&feed) {
            ensure!(!forced, "native feed {feed} still has SQL registrations; use its SQL-backed snapshot");
            continue;
        }
        let owners = store.owners(&feed)?;
        ensure!(!forced || !owners.is_empty(), "native feed {feed} has no published date ownership");
        for owner in owners {
            if !forced && !selection.chateaux.contains(&owner.attempt.chateau) { continue; }
            // Exact generation, never a mutable current-file alias.
            selection.sources.push(ChateauSource {
                chateau: owner.attempt.chateau.clone(),
                onestop_feed_id: owner.attempt.feed,
                attempt_id: owner.attempt.attempt,
                service_start_date: Some(owner.start.to_string()),
                service_end_date: Some(owner.end.to_string()),
            });
            if !selection.chateaux.contains(&owner.attempt.chateau) {
                selection.chateaux.push(owner.attempt.chateau);
            }
        }
    }
    selection.chateaux.sort();
    selection.chateaux.dedup();
    selection.sources.sort_by(|a,b| (&a.chateau,&a.onestop_feed_id,&a.attempt_id)
        .cmp(&(&b.chateau,&b.onestop_feed_id,&b.attempt_id)));
    Ok(())
}

pub fn open(source: &ChateauSource) -> Result<DiskGeneration> {
    maple_store::open_native_generation(&source.onestop_feed_id, &source.attempt_id, &source.chateau)?
        .context("native source not configured or not published")
}
