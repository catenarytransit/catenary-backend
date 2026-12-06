//! Deliberately approximate bus-only transfer sparsification.
//!
//! Only compare compiled RAPTOR patterns (including direction, branches and FIFO
//! chains), not public route IDs. A farther stop can still catch a bus missed
//! at a nearer stop: this policy is a quality/performance experiment, not FILTRA.
use super::footpath_spool::{DiskFootpaths, FootpathSpool};
use anyhow::{Context, Result};
use catenary::routing_common::routing_regions::ChateauSource;
use catenary::routing_common::timetable::{Clasz, LocationIdx, TimetableOwned};
use fallible_iterator::FallibleIterator;
use postgres::{Client, types::ToSql};
use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

// OSR seconds at its reference pedestrian speed; thresholds are baked into
// the graph and are never recalculated at request walking/running speeds.
const MIN_FAR_SECONDS: u32 = 180;
const MIN_SAVING_SECONDS: u32 = 120;
const BOARD: u64 = 0;
const ALIGHT: u64 = 1;

// No timing offsets are needed. For v2, bool_and is idempotent: aggregate
// route eligibility once per structure BEFORE expanding structural stops.
// Keep v1 fallback and missing-route/NULL handling identical to the old query.
const ELIGIBILITY_SQL: &str = "
WITH v2_structures AS (
    SELECT t.structure_id, bool_and(COALESCE(r.route_type=3, false)) AS bus_only
    FROM gtfs.maple_v2_trip_major t
    JOIN gtfs.itinerary_pattern_meta m
      USING (onestop_feed_id, attempt_id, itinerary_pattern_id)
    LEFT JOIN gtfs.routes r ON r.onestop_feed_id=m.onestop_feed_id
      AND r.attempt_id=m.attempt_id AND r.route_id=m.route_id
    WHERE t.onestop_feed_id=$1 AND t.attempt_id=$2
    GROUP BY t.structure_id
), occurrences AS (
    SELECT s.stop_id, COALESCE(v.bus_only
        AND (s.metadata->>'stop_headsign_idx')::smallint IS NULL
        AND (s.metadata->>'pickup_type')::smallint=0
        AND (s.metadata->>'drop_off_type')::smallint=0, false) AS eligible
    FROM v2_structures v
    JOIN gtfs.maple_v2_stop_metadata_reader s ON s.structure_id=v.structure_id
    WHERE s.onestop_feed_id=$1 AND s.attempt_id=$2
    UNION ALL
    SELECT p.stop_id, COALESCE(r.route_type=3
        AND p.stop_headsign_idx IS NULL AND p.pickup_type=0
        AND p.drop_off_type=0, false)
    FROM gtfs.itinerary_pattern p
    JOIN gtfs.itinerary_pattern_meta m
      USING (onestop_feed_id, attempt_id, itinerary_pattern_id)
    LEFT JOIN gtfs.routes r ON r.onestop_feed_id=m.onestop_feed_id
      AND r.attempt_id=m.attempt_id AND r.route_id=m.route_id
    WHERE p.onestop_feed_id=$1 AND p.attempt_id=$2
      AND NOT EXISTS (
        SELECT 1 FROM gtfs.maple_v2_trip_major t
        WHERE t.onestop_feed_id=p.onestop_feed_id
          AND t.attempt_id=p.attempt_id AND t.itinerary_pattern_id=p.itinerary_pattern_id
      )
)
SELECT stop_id FROM occurrences GROUP BY stop_id HAVING bool_and(eligible)
";

/// Reuse compile_source's source-scoped stop lookup; no global string index
/// or post-assembly SQL pass. Limit only this optional metadata query.
pub(super) fn load_source_eligibility(
    client: &mut Client,
    source: &ChateauSource,
    tt: &TimetableOwned,
    lookup: &HashMap<String, LocationIdx>,
    eligible: &mut Vec<bool>,
) -> Result<()> {
    let started = Instant::now();
    eligible.resize(tt.coordinates.len(), false);
    eprintln!("Gentian bus coverage: loading structural metadata for {}/{}",
        source.onestop_feed_id, source.attempt_id);
    let mut tx = client.transaction()?;
    tx.batch_execute("SET LOCAL statement_timeout = '15min'")?;
    let params: [&(dyn ToSql + Sync); 2] =
        [&source.onestop_feed_id, &source.attempt_id];
    let mut count = 0usize;
    {
        let mut rows = tx.query_raw(ELIGIBILITY_SQL, params)
            .with_context(|| format!("bus coverage query for {}", source.onestop_feed_id))?;
        while let Some(row) = rows.next()
            .with_context(|| format!("bus coverage rows for {}", source.onestop_feed_id))? {
            let id: String = row.get(0);
            if let Some(location) = lookup.get(&id) {
                let i = location.idx();
                if tt.location_type[i] == 1 && tt.location_parent[i] == LocationIdx::INVALID {
                    eligible[i] = true;
                    count += 1;
                }
            }
        }
    }
    tx.commit()?;
    eprintln!("Gentian bus coverage: feed={} eligible={} elapsed_ms={}",
        source.onestop_feed_id, count, started.elapsed().as_millis());
    Ok(())
}

pub(super) struct BusCoverage {
    offsets: Vec<usize>,
    roles: Vec<u64>,
    protected: Vec<bool>,
}

impl BusCoverage {
    fn roles(&self, stop: usize) -> &[u64] {
        &self.roles[self.offsets[stop]..self.offsets[stop + 1]]
    }

    pub(super) fn from_eligible(tt: &TimetableOwned, mut eligible: Vec<bool>) -> Result<Self> {
        let started = Instant::now();
        let n = tt.coordinates.len();
        anyhow::ensure!(eligible.len() == n, "incomplete bus eligibility");
        let mut protected = vec![false; n];
        for rule in &tt.station_transfer_rules {
            protected[rule.from.idx()] = true;
            protected[rule.to.idx()] = true;
        }
        // Mark all stops on non-bus or repeated-location patterns before
        // allocating role rows. A dense stamp avoids one HashSet per route.
        let mut seen = vec![usize::MAX; n];
        for route in 0..tt.route_transport_ranges.len() {
            let start = tt.route_stop_offsets[route] as usize;
            let end = tt.route_stop_offsets[route + 1] as usize;
            let stops = &tt.route_stops[start..end];
            let looped = stops.iter().any(|s| {
                let i = s.location().idx();
                let repeated = seen[i] == route;
                seen[i] = route;
                repeated
            });
            if looped || tt.route_clasz[route] != Clasz::Bus as u8 {
                for s in stops {
                    eligible[s.location().idx()] = false;
                }
            }
        }
        drop(seen);
        for i in 0..n {
            eligible[i] &= !protected[i];
        }
        // Two linear passes build CSR with no per-stop allocation. Any
        // ineligible route above has no eligible stops left.
        let visit = |emit: &mut dyn FnMut(usize, u64)| {
            for route in 0..tt.route_transport_ranges.len() {
                let start = tt.route_stop_offsets[route] as usize;
                let end = tt.route_stop_offsets[route + 1] as usize;
                let stops = &tt.route_stops[start..end];
                let key = (route as u64) * 2;
                for (pos, s) in stops.iter().enumerate() {
                    let i = s.location().idx();
                    if !eligible[i] { continue; }
                    if pos + 1 < stops.len() && s.outbound() { emit(i, key + BOARD); }
                    if pos > 0 && s.inbound() { emit(i, key + ALIGHT); }
                }
            }
        };
        let mut offsets = vec![0usize; n + 1];
        visit(&mut |i, _| offsets[i + 1] += 1);
        for i in 0..n {
            offsets[i + 1] += offsets[i];
        }
        let mut roles = vec![0u64; offsets[n]];
        let mut cursor = offsets[..n].to_vec();
        visit(&mut |i, role| {
            roles[cursor[i]] = role;
            cursor[i] += 1;
        });
        eprintln!("Gentian bus coverage: locations={} roles={} elapsed_ms={}",
            n, roles.len(), started.elapsed().as_millis());
        Ok(Self { offsets, roles, protected })
    }

    fn prune_row(
        &self,
        from: usize,
        row: impl Iterator<Item = (u32, u32)>,
        kept: &mut Vec<(u32, u32)>,
        best: &mut HashMap<u64, u32>,
    ) -> (u64, u64) {
        kept.clear();
        best.clear();
        for &role in self.roles(from) {
            best.insert(role, 0);
        }
        let mut same_stop = 0;
        let mut nearer_stop = 0;
        // The spool is duration-sorted. Only retained edges are witnesses;
        // a removed candidate must never justify another deletion.
        for (to, seconds) in row {
            let target = to as usize;
            let roles = self.roles(target);
            let covered = !self.protected[from]
                && !roles.is_empty()
                && seconds >= MIN_FAR_SECONDS
                && roles.iter().all(|r| best.get(r).is_some_and(|&near| {
                    seconds.saturating_sub(near) >= MIN_SAVING_SECONDS
                        && u64::from(seconds) * 2 >= u64::from(near) * 3
                }));
            if covered {
                if roles.iter().all(|r| best.get(r) == Some(&0)) {
                    same_stop += 1;
                } else {
                    nearer_stop += 1;
                }
            } else {
                kept.push((to, seconds));
                for &role in roles {
                    best.entry(role).or_insert(seconds);
                }
            }
        }
        (same_stop, nearer_stop)
    }

    pub(super) fn prune(&self, graph: &DiskFootpaths, scratch: &Path) -> Result<DiskFootpaths> {
        let start = std::time::Instant::now();
        let mut spool = FootpathSpool::create(scratch, graph.len())?;
        let mut kept = Vec::new();
        let mut best = HashMap::new();
        let (mut same_stop, mut nearer_stop) = (0, 0);
        let mut last_log = Instant::now();
        for from in 0..graph.len() {
            let (a, b) = self.prune_row(from, graph.row(from), &mut kept, &mut best);
            same_stop += a;
            nearer_stop += b;
            spool.append(&kept)?;
            if from % 1024 == 0 && last_log.elapsed().as_secs() >= 5 {
                eprintln!("Gentian bus footpath pruning: rows={}/{} removed={}", from + 1, graph.len(), same_stop + nearer_stop);
                last_log = Instant::now();
            }
        }
        let result = spool.finish()?;
        eprintln!(
            "Gentian bus footpath pruning: before={} after={} source_witness={} nearer_witness={} elapsed_ms={}",
            graph.edge_count(), result.edge_count(), same_stop, nearer_stop,
            start.elapsed().as_millis(),
        );
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(roles: Vec<Vec<u64>>, protected: Vec<bool>, row: &[(u32, u32)])
        -> (Vec<(u32, u32)>, (u64, u64)) {
        let mut offsets = vec![0];
        let mut flat = Vec::new();
        for row in roles {
            flat.extend(row);
            offsets.push(flat.len());
        }
        let coverage = BusCoverage { offsets, roles: flat, protected };
        let mut kept = Vec::new();
        let counts = coverage.prune_row(0, row.iter().copied(), &mut kept, &mut HashMap::new());
        (kept, counts)
    }

    #[test]
    fn same_pattern_at_source_removes_long_walks_but_keeps_short_crossing() {
        let (kept, counts) = filter(
            vec![vec![0,1], vec![0,1], vec![0,1], vec![0,1], vec![2,3]],
            vec![false;5], &[(1,45),(4,200),(2,404),(3,729)]);
        assert_eq!(kept, vec![(1,45),(4,200)]);
        assert_eq!(counts, (2,0));
    }

    #[test]
    fn opposite_direction_far_stop_uses_nearby_same_direction_witness() {
        let (kept, counts) = filter(
            vec![vec![0,1],vec![2,3],vec![2,3],vec![2,3,4,5],vec![]],
            vec![false;5], &[(1,54),(2,812),(3,850),(4,860)]);
        assert_eq!(kept, vec![(1,54),(3,850),(4,860)]);
        assert_eq!(counts, (0,1));
    }

    #[test]
    fn preserve_unique_roles_protected_sources_and_small_savings() {
        let roles = vec![vec![],vec![0],vec![0,1],vec![0],vec![]];
        let row = [(1,200),(3,300),(2,800),(4,850)];
        assert_eq!(filter(roles.clone(), vec![false;5], &row).0, row);
        assert_eq!(filter(roles, vec![true,false,false,false,false], &row).0, row);
    }
}
