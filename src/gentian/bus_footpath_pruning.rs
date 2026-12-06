//! Deliberately approximate bus-only transfer sparsification.
//!
//! Only compare compiled RAPTOR patterns (including direction, branches and FIFO
//! chains), not public route IDs. A farther stop can still catch a bus missed
//! at a nearer stop: this policy is a quality/performance experiment, not FILTRA.
use super::footpath_spool::{DiskFootpaths, FootpathSpool};
use anyhow::Result;
use catenary::routing_common::routing_regions::ChateauSource;
use catenary::routing_common::timetable::{Clasz, LocationIdx, TimetableOwned};
use fallible_iterator::FallibleIterator;
use postgres::{Client, types::ToSql};
use std::collections::{HashMap, HashSet};
use std::path::Path;

// OSR seconds at its reference pedestrian speed; thresholds are baked into
// the graph and are never recalculated at request walking/running speeds.
const MIN_FAR_SECONDS: u32 = 180;
const MIN_SAVING_SECONDS: u32 = 120;
const BOARD: u64 = 0;
const ALIGHT: u64 = 1;

pub(super) struct BusCoverage {
    roles: Vec<Vec<u64>>,
    protected: Vec<bool>,
}

impl BusCoverage {
    pub(super) fn load(
        client: &mut Client,
        sources: &[ChateauSource],
        tt: &TimetableOwned,
    ) -> Result<Self> {
        let n = tt.coordinates.len();
        let mut eligible = vec![false; n];
        let mut index = HashMap::with_capacity(n);
        for i in 0..n {
            if tt.location_type[i] == 1 && tt.location_parent[i] == LocationIdx::INVALID {
                if let Some(id) = tt.string(tt.location_id[i]) {
                    index.insert((tt.location_source[i].0, id.to_owned()), i);
                }
            }
        }
        for (source_idx, source) in sources.iter().enumerate() {
            let source_idx = u16::try_from(source_idx)?;
            let params: [&(dyn ToSql + Sync); 2] =
                [&source.onestop_feed_id, &source.attempt_id];
            // Use the unified reader so Maple v1 and v2 both preserve the
            // stop_headsign and pickup/dropoff metadata. Exact GTFS type 3,
            // not the broader compiled Clasz::Bus (which includes 700+).
            let mut rows = client.query_raw(
                "SELECT p.stop_id
                 FROM gtfs.itinerary_pattern_trip_reader p
                 JOIN gtfs.itinerary_pattern_meta m
                   USING (onestop_feed_id, attempt_id, itinerary_pattern_id)
                 LEFT JOIN gtfs.routes r ON r.onestop_feed_id=p.onestop_feed_id
                   AND r.attempt_id=p.attempt_id AND r.route_id=m.route_id
                 WHERE p.onestop_feed_id=$1 AND p.attempt_id=$2
                 GROUP BY p.stop_id
                 HAVING bool_and(COALESCE(r.route_type=3
                    AND p.stop_headsign_idx IS NULL
                    AND p.pickup_type=0 AND p.drop_off_type=0, false))",
                params,
            )?;
            while let Some(row) = rows.next()? {
                let id: String = row.get(0);
                if let Some(&i) = index.get(&(source_idx, id)) {
                    eligible[i] = true;
                }
            }
        }
        drop(index);
        let mut protected = vec![false; n];
        for rule in &tt.station_transfer_rules {
            protected[rule.from.idx()] = true;
            protected[rule.to.idx()] = true;
        }
        let mut roles = vec![Vec::new(); n];
        for route in 0..tt.route_transport_ranges.len() {
            let start = tt.route_stop_offsets[route] as usize;
            let end = tt.route_stop_offsets[route + 1] as usize;
            let stops = &tt.route_stops[start..end];
            let mut seen = HashSet::with_capacity(stops.len());
            let looped = stops.iter().any(|s| !seen.insert(s.location()));
            if looped || tt.route_clasz[route] != Clasz::Bus as u8 {
                // Repeated locations can have different useful downstream
                // positions. Keep the whole pattern out of this heuristic.
                for s in stops {
                    eligible[s.location().idx()] = false;
                }
                continue;
            }
            let key = (route as u64) * 2;
            for (pos, s) in stops.iter().enumerate() {
                let i = s.location().idx();
                if !eligible[i] {
                    continue;
                }
                if pos + 1 < stops.len() && s.outbound() {
                    roles[i].push(key + BOARD);
                }
                if pos > 0 && s.inbound() {
                    roles[i].push(key + ALIGHT);
                }
            }
        }
        for i in 0..n {
            if !eligible[i] || protected[i] {
                roles[i].clear();
            }
        }
        Ok(Self { roles, protected })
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
        for &role in &self.roles[from] {
            best.insert(role, 0);
        }
        let mut same_stop = 0;
        let mut nearer_stop = 0;
        // The spool is duration-sorted. Only retained edges are witnesses;
        // a removed candidate must never justify another deletion.
        for (to, seconds) in row {
            let target = to as usize;
            let roles = &self.roles[target];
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
        for from in 0..graph.len() {
            let (a, b) = self.prune_row(from, graph.row(from), &mut kept, &mut best);
            same_stop += a;
            nearer_stop += b;
            spool.append(&kept)?;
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
        let coverage = BusCoverage { roles, protected };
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
