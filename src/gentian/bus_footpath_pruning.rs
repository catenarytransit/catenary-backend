//! Approximate, directional bus-only transfer sparsification.
//! Coverage is independent of FIFO chains, timing profiles and query walking speed.
//! The nearest retained physical platform witnesses each service role. This is
//! deliberately not a Pareto-preserving FILTRA certificate (e.g. a farther
//! platform may catch an earlier departure or a different branch with the same
//! headsign).
use anyhow::{Context, Result, ensure};
use catenary::routing_common::routing_regions::ChateauSource;
use catenary::routing_common::timetable::{Clasz, LocationIdx, TimetableOwned};
use fallible_iterator::FallibleIterator;
use postgres::{Client, types::ToSql};
use std::collections::{HashMap, HashSet};
use std::time::Instant;

const MIN_FAR_SECONDS: u32 = 180;
const MIN_SAVING_SECONDS: u32 = 120;
const MISSING: u32 = u32::MAX;

// Restrict witnesses to itineraries which actually emitted a schedule in the
// compiled horizon. V2 collapses timing variants BEFORE expanding stops. No
// arrival/departure offsets are decoded in this query. V1 uses its existing
// itinerary metadata, with per-itinerary fallback for partially migrated feeds.
const COVERAGE_SQL: &str = "
WITH active AS MATERIALIZED (
    SELECT m.itinerary_pattern_id, m.route_id, m.row_count,
           COALESCE(r.route_type, -1)::smallint AS route_type,
           CASE WHEN d.direction_id IS NOT NULL THEN 'd:' || d.direction_id::text
                WHEN m.direction_pattern_id IS NOT NULL THEN 'p:' || m.direction_pattern_id
                ELSE 'i:' || m.itinerary_pattern_id END AS direction_key,
           COALESCE(NULLIF(m.trip_headsign,''), NULLIF(d.headsign_or_destination,''), '') AS headsign,
           d.stop_headsigns_unique_list AS headsigns
    FROM gtfs.itinerary_pattern_meta m
    LEFT JOIN gtfs.direction_pattern_meta d
      ON d.onestop_feed_id=m.onestop_feed_id AND d.attempt_id=m.attempt_id
      AND d.direction_pattern_id=m.direction_pattern_id
    LEFT JOIN gtfs.routes r ON r.onestop_feed_id=m.onestop_feed_id
      AND r.attempt_id=m.attempt_id AND r.route_id=m.route_id
    WHERE m.onestop_feed_id=$1 AND m.attempt_id=$2
      AND m.itinerary_pattern_id=ANY($3::text[])
), v2_structures AS MATERIALIZED (
    SELECT DISTINCT t.structure_id, a.route_id, a.row_count, a.route_type,
           a.direction_key, a.headsign, a.headsigns
    FROM gtfs.maple_v2_trip_major t
    JOIN active a USING (itinerary_pattern_id)
    WHERE t.onestop_feed_id=$1 AND t.attempt_id=$2
), occurrences AS (
    SELECT s.stop_id, v.route_id, v.route_type, v.direction_key, v.headsign,
           COALESCE(NULLIF(s.metadata->>'stop_headsign',''),
                    v.headsigns[(s.metadata->>'stop_headsign_idx')::integer+1]) AS stop_headsign,
           (s.metadata->>'stop_headsign_idx') IS NOT NULL AS has_stop_headsign,
           s.stop_index AS pos, v.row_count,
           (s.metadata->>'pickup_type')::smallint AS pickup,
           (s.metadata->>'drop_off_type')::smallint AS dropoff
    FROM v2_structures v
    JOIN gtfs.maple_v2_stop_metadata_reader s ON s.structure_id=v.structure_id
    WHERE s.onestop_feed_id=$1 AND s.attempt_id=$2
    UNION ALL
    SELECT p.stop_id, a.route_id, a.route_type, a.direction_key, a.headsign,
           a.headsigns[p.stop_headsign_idx::integer+1],
           p.stop_headsign_idx IS NOT NULL, p.stop_sequence, a.row_count,
           p.pickup_type, p.drop_off_type
    FROM active a
    JOIN gtfs.itinerary_pattern p USING (itinerary_pattern_id)
    WHERE p.onestop_feed_id=$1 AND p.attempt_id=$2
      AND NOT EXISTS (
        SELECT 1 FROM gtfs.maple_v2_trip_major t
        WHERE t.onestop_feed_id=$1 AND t.attempt_id=$2
          AND t.itinerary_pattern_id=p.itinerary_pattern_id
      )
)
SELECT stop_id, route_id, direction_key,
       COALESCE(NULLIF(stop_headsign,''), headsign) AS destination, route_type,
       bool_or(pos+1<row_count AND pickup=0) AS board,
       bool_or(pos>0 AND dropoff=0) AS alight,
       bool_or((has_stop_headsign AND stop_headsign IS NULL)
            OR (pos+1<row_count AND (pickup IS NULL OR pickup NOT IN (0,1)))
            OR (pos>0 AND (dropoff IS NULL OR dropoff NOT IN (0,1)))) AS exceptional
FROM occurrences
GROUP BY 1,2,3,4,5
";

/// Sparse (location, role) tuples only. Route strings live in a single
/// feed-attempt-local interner and are dropped before processing the next feed.
#[derive(Default)]
pub(super) struct CoverageBuilder {
    pairs: Vec<(u32, u32)>,
    non_bus: Vec<bool>,
    exceptional: Vec<bool>,
    next_role: u32,
}

impl CoverageBuilder {
    pub(super) fn load_source(
        &mut self,
        client: &mut Client,
        source: &ChateauSource,
        tt: &TimetableOwned,
        lookup: &HashMap<String, LocationIdx>,
        active: &HashSet<String>,
    ) -> Result<()> {
        let started = Instant::now();
        self.non_bus.resize(tt.coordinates.len(), false);
        self.exceptional.resize(tt.coordinates.len(), false);
        if active.is_empty() {
            return Ok(());
        }
        let ids = active.iter().map(String::as_str).collect::<Vec<_>>();
        let params: [&(dyn ToSql + Sync); 3] =
            [&source.onestop_feed_id, &source.attempt_id, &ids];
        let mut tx = client.transaction()?;
        tx.batch_execute("SET LOCAL statement_timeout = '15min'; SET LOCAL work_mem = '32MB'")?;
        let mut intern = HashMap::<(String, String, String), u32>::new();
        let before = self.pairs.len();
        {
            let mut rows = tx.query_raw(COVERAGE_SQL, params)
                .with_context(|| format!("directional bus coverage query for {}", source.onestop_feed_id))?;
            while let Some(row) = rows.next()? {
                let stop_id: String = row.get(0);
                let Some(&stop) = lookup.get(&stop_id) else { continue };
                let i = stop.idx();
                let route_type: i16 = row.get(4);
                if route_type != 3 {
                    self.non_bus[i] = true;
                    continue;
                }
                let board = row.get::<_, Option<bool>>(5).unwrap_or(false);
                let alight = row.get::<_, Option<bool>>(6).unwrap_or(false);
                let exceptional = row.get::<_, Option<bool>>(7).unwrap_or(true);
                // An exceptional service needs its own edge. Its other ordinary
                // service roles still contribute witnesses at this platform.
                if exceptional {
                    self.exceptional[i] = true;
                }
                if !board && !alight {
                    continue;
                }
                let key = (row.get(1), row.get(2), row.get(3));
                let base = match intern.entry(key) {
                    std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let base = self.next_role;
                        self.next_role = base.checked_add(2).context("too many bus service roles")?;
                        e.insert(base);
                        base
                    }
                };
                if board { self.pairs.push((stop.0, base)); }
                if alight { self.pairs.push((stop.0, base + 1)); }
            }
        }
        tx.commit()?;
        eprintln!("Gentian directional bus coverage: feed={} active_itineraries={} services={} roles={} elapsed_ms={}",
            source.onestop_feed_id, active.len(), intern.len(), self.pairs.len()-before, started.elapsed().as_millis());
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        tt: &TimetableOwned,
        explicit: &HashSet<(usize, usize)>,
    ) -> Result<BusCoverage> {
        let started = Instant::now();
        let n = tt.coordinates.len();
        ensure!(self.non_bus.len() == n && self.exceptional.len() == n, "incomplete bus coverage");
        // Loops have ambiguous direction even when their GTFS direction_id
        // agrees; retain their links and do not use them as witnesses.
        let mut seen = vec![usize::MAX; n];
        for route in 0..tt.route_transport_ranges.len() {
            let stops = &tt.route_stops[tt.route_stop_offsets[route] as usize
                ..tt.route_stop_offsets[route+1] as usize];
            let looped = stops.iter().any(|s| {
                let i = s.location().idx();
                let repeated = seen[i] == route;
                seen[i] = route;
                repeated
            });
            if looped || tt.route_clasz[route] != Clasz::Bus as u8 {
                for s in stops { self.non_bus[s.location().idx()] = true; }
            }
        }
        drop(seen);

        // Parent stations are not boarding witnesses. Their target coverage
        // is the union of actual child platforms, so a long walk to a redundant
        // bus-only station can be dropped while local connectors stay intact.
        let mut group = Vec::with_capacity(n);
        let mut parent = vec![false; n];
        for (i, p) in tt.location_parent.iter().enumerate() {
            parent[i] = tt.location_type[i] == 2;
            group.push(if *p == LocationIdx::INVALID { u32::try_from(i)? } else { p.0 });
        }
        for i in 0..n {
            let p = group[i] as usize;
            if self.non_bus[i] { self.non_bus[p] = true; }
            if self.exceptional[i] { self.exceptional[p] = true; }
        }
        // Do not use any platform of a mixed-mode station as a witness.
        for i in 0..n {
            if self.non_bus[group[i] as usize] { self.non_bus[i] = true; }
        }
        self.pairs.retain(|&(stop, _)| !self.non_bus[stop as usize]);
        let direct_len = self.pairs.len();
        for i in 0..direct_len {
            let (stop, role) = self.pairs[i];
            let p = group[stop as usize];
            if p != stop { self.pairs.push((p, role)); }
        }
        self.pairs.sort_unstable();
        self.pairs.dedup();
        ensure!(self.pairs.len() <= u32::MAX as usize, "bus coverage CSR overflow");
        let mut offsets = vec![0u32; n+1];
        for &(stop, _) in &self.pairs { offsets[stop as usize+1] += 1; }
        for i in 0..n { offsets[i+1] += offsets[i]; }
        let roles = self.pairs.into_iter().map(|(_, role)| role).collect::<Vec<_>>();
        // Transfer recommendations without a minimum also matter. Protect
        // exactly the directed pair, not every unrelated edge of either stop.
        let mut protected_edges = explicit.iter().map(|&(a,b)| (a as u32,b as u32)).collect::<HashSet<_>>();
        protected_edges.extend(tt.station_transfer_rules.iter().map(|r| (r.from.0,r.to.0)));
        eprintln!("Gentian directional bus coverage: locations={} roles={} distinct_roles={} protected_edges={} elapsed_ms={}",
            n, roles.len(), self.next_role, protected_edges.len(), started.elapsed().as_millis());
        Ok(BusCoverage {
            offsets, roles, group, parent, non_bus: self.non_bus, exceptional: self.exceptional,
            protected_edges, role_count: self.next_role as usize,
        })
    }
}

pub(super) struct BusCoverage {
    offsets: Vec<u32>,
    roles: Vec<u32>,
    group: Vec<u32>,
    parent: Vec<bool>,
    non_bus: Vec<bool>,
    exceptional: Vec<bool>,
    protected_edges: HashSet<(u32, u32)>,
    role_count: usize,
}

impl BusCoverage {
    fn roles(&self, stop: usize) -> &[u32] {
        &self.roles[self.offsets[stop] as usize..self.offsets[stop+1] as usize]
    }

    pub(super) fn pruner(&self) -> RowPruner<'_> {
        RowPruner {
            coverage: self, best: vec![MISSING; self.role_count], touched: Vec::new(),
            before: 0, after: 0, source_witness: 0, nearer_witness: 0, elapsed_us: 0,
        }
    }
}

/// Reused dense witness table: O(1) per role, no per-edge hash allocation.
/// Reset only touched role slots, not the region-wide table, per source.
pub(super) struct RowPruner<'a> {
    coverage: &'a BusCoverage,
    best: Vec<u32>,
    touched: Vec<u32>,
    before: u64,
    after: u64,
    source_witness: u64,
    nearer_witness: u64,
    elapsed_us: u128,
}

impl RowPruner<'_> {
    fn witness(&mut self, role: u32, seconds: u32) {
        let slot = &mut self.best[role as usize];
        if *slot == MISSING {
            *slot = seconds;
            self.touched.push(role);
        }
    }

    /// The row is already sorted by (duration, destination). Only retained
    /// physical links may become witnesses. Compact in place before writing
    /// closure scratch; the raw walking graph remains unchanged for Dijkstra.
    pub(super) fn filter(&mut self, from: usize, row: &mut Vec<(u32,u32)>) {
        let started = Instant::now();
        self.before += row.len() as u64;
        for role in self.touched.drain(..) { self.best[role as usize] = MISSING; }
        let c = self.coverage;
        if c.non_bus[from] {
            self.after += row.len() as u64;
            return;
        }
        if !c.parent[from] {
            for &role in c.roles(from) { self.witness(role, 0); }
        }
        row.retain(|&(to, seconds)| {
            let target = to as usize;
            let roles = c.roles(target);
            let explicit = !c.protected_edges.is_empty() && c.protected_edges.contains(&(from as u32,to));
            let covered = !explicit && !c.non_bus[target] && !c.exceptional[target]
                && c.group[from] != c.group[target] && !roles.is_empty()
                && seconds >= MIN_FAR_SECONDS
                && roles.iter().all(|&role| {
                    let near = self.best[role as usize];
                    near != MISSING && seconds.saturating_sub(near) >= MIN_SAVING_SECONDS
                        && u64::from(seconds)*2 >= u64::from(near)*3
                });
            if covered {
                if roles.iter().all(|&role| self.best[role as usize] == 0) {
                    self.source_witness += 1;
                } else {
                    self.nearer_witness += 1;
                }
                false
            } else {
                // An explicit constraint may make the walk unsuitable for a
                // vehicle change; a parent has no directly boardable service.
                if !explicit && !c.non_bus[target] && !c.parent[target] {
                    for &role in roles { self.witness(role, seconds); }
                }
                true
            }
        });
        self.after += row.len() as u64;
        self.elapsed_us += started.elapsed().as_micros();
    }

    pub(super) fn report(&self) {
        eprintln!("Gentian bus footpath pruning: before={} after={} source_witness={} nearer_witness={} elapsed_ms={}",
            self.before, self.after, self.source_witness, self.nearer_witness, self.elapsed_us/1000);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn coverage(roles: &[&[u32]]) -> BusCoverage {
        let mut offsets = vec![0];
        let mut flat = Vec::new();
        for row in roles {
            flat.extend_from_slice(row);
            offsets.push(flat.len() as u32);
        }
        let n = roles.len();
        BusCoverage {
            offsets, roles: flat, group: (0..n as u32).collect(), parent: vec![false;n],
            non_bus: vec![false;n], exceptional: vec![false;n],
            protected_edges: HashSet::new(), role_count: 12,
        }
    }

    #[test]
    fn toulouse_same_direction_and_nearest_opposite_platform() {
        // Pouvourville, nearby opposite platform, Eglise, Esterel, Pastel.
        let c = coverage(&[&[0,1], &[2,3], &[0,1], &[2,3], &[0,1]]);
        let mut row = vec![(1,45),(2,187),(3,393),(4,437)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1,45)]);
    }

    #[test]
    fn preserve_distinct_direction_destination_and_roles() {
        let c = coverage(&[&[0,1], &[2,3], &[0,1,4], &[0,1], &[0,5]]);
        let mut row = vec![(1,190),(2,350),(3,400),(4,450)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1,190),(2,350),(4,450)]);
    }

    #[test]
    fn parent_and_sibling_connectors_and_explicit_pair_are_protected() {
        let mut c = coverage(&[&[0,1], &[0,1], &[0,1], &[0,1], &[0,1]]);
        c.group[1] = 0;
        c.parent[2] = true;
        c.protected_edges.insert((0,3));
        let mut row = vec![(1,187),(2,200),(3,393),(4,437)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1,187),(3,393)]);
    }

    #[test]
    fn exception_retains_its_link_but_ordinary_roles_still_witness() {
        let mut c = coverage(&[&[0,1], &[2,3], &[2,3], &[0,1]]);
        c.exceptional[1] = true;
        c.non_bus[3] = true;
        let mut row = vec![(1,187),(2,437),(3,500)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1,187),(3,500)]);
    }

    #[test]
    fn parent_is_not_a_witness_and_rows_reset() {
        let mut c = coverage(&[&[], &[0,1], &[0,1], &[0,1]]);
        c.parent[1] = true;
        let mut p = c.pruner();
        let mut row = vec![(1,45),(2,437)];
        p.filter(0, &mut row);
        assert_eq!(row.len(),2);
        let mut row = vec![(3,437)];
        p.filter(1, &mut row);
        assert_eq!(row.len(),1);
    }
}
