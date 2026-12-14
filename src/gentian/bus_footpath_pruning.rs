//! Approximate, directional bus-only transfer sparsification.
//! Coverage is independent of FIFO chains, timing profiles and query walking speed.
//! The nearest retained physical platform witnesses each service role. This is
//! deliberately not a Pareto-preserving FILTRA certificate (e.g. a farther
//! platform may catch an earlier departure or a different branch with the same
//! headsign).
use anyhow::{Context, Result, ensure};
use catenary::routing_common::routing_regions::ChateauSource;
use catenary::routing_common::timetable::{Clasz, Coordinate, LocationIdx, TimetableOwned};
use fallible_iterator::FallibleIterator;
use postgres::{Client, types::ToSql};
use std::collections::{HashMap, HashSet};
use std::time::Instant;

const MIN_FAR_SECONDS: u32 = 180;
const MIN_SAVING_SECONDS: u32 = 120;
const MISSING: u32 = u32::MAX;
// Cross-operator substitution is intentionally geographic and approximate.
const OVERLAP_METERS: f64 = 60.0;
const OVERLAP_CELL: f64 = 2.0 * OVERLAP_METERS;
const MAX_OVERLAP_CANDIDATES: usize = 128;
const EARTH_RADIUS: f64 = 6_371_000.0;

// Restrict witnesses to itineraries which actually emitted a schedule in the
// compiled horizon. V2 collapses timing variants BEFORE expanding stops. No
// arrival/departure offsets are decoded in this query. V1 uses its existing
// itinerary metadata, with per-itinerary fallback for partially migrated feeds.
const COVERAGE_SQL: &str = "
WITH active AS MATERIALIZED (
    SELECT m.itinerary_pattern_id, m.route_id, m.row_count,
           COALESCE(r.route_type, -1)::smallint AS route_type,
           COALESCE(r.agency_id,'') AS agency_id,
           CASE WHEN d.direction_id IS NOT NULL THEN 'd:' || d.direction_id::text
                WHEN m.direction_pattern_id IS NOT NULL THEN 'p:' || m.direction_pattern_id
                ELSE 'i:' || m.itinerary_pattern_id END AS direction_key,
           COALESCE(NULLIF(m.trip_headsign,''), NULLIF(d.headsign_or_destination,''), '') AS headsign,
           d.stop_headsigns_unique_list AS headsigns
    FROM gtfs.source_itinerary_pattern_meta m
    LEFT JOIN gtfs.source_direction_pattern_meta d
      ON d.source_id=m.source_id
      AND d.direction_pattern_id=m.direction_pattern_id
    LEFT JOIN gtfs.source_routes r ON r.source_id=m.source_id AND r.route_id=m.route_id
    WHERE m.source_id=$1
      AND m.itinerary_pattern_id=ANY($2::text[])
), v2_structures AS MATERIALIZED (
    SELECT DISTINCT t.structure_id, a.route_id, a.row_count, a.route_type,
           a.direction_key, a.headsign, a.headsigns, a.agency_id
    FROM gtfs.source_maple_v2_trip_major t
    JOIN active a USING (itinerary_pattern_id)
    WHERE t.source_id=$1
), occurrences AS (
    SELECT s.stop_id, v.route_id, v.route_type, v.direction_key, v.headsign,
           COALESCE(NULLIF(s.metadata->>'stop_headsign',''),
                    v.headsigns[(s.metadata->>'stop_headsign_idx')::integer+1]) AS stop_headsign,
           (s.metadata->>'stop_headsign_idx') IS NOT NULL AS has_stop_headsign,
           s.stop_index AS pos, v.row_count, v.agency_id,
           (s.metadata->>'pickup_type')::smallint AS pickup,
           (s.metadata->>'drop_off_type')::smallint AS dropoff
    FROM v2_structures v
    JOIN gtfs.source_maple_v2_stop_metadata_reader s ON s.structure_id=v.structure_id
    WHERE s.source_id=$1
    UNION ALL
    SELECT p.stop_id, a.route_id, a.route_type, a.direction_key, a.headsign,
           a.headsigns[p.stop_headsign_idx::integer+1],
           p.stop_headsign_idx IS NOT NULL, p.stop_sequence, a.row_count, a.agency_id,
           p.pickup_type, p.drop_off_type
    FROM active a
    JOIN gtfs.source_itinerary_pattern p USING (itinerary_pattern_id)
    WHERE p.source_id=$1
      AND NOT EXISTS (
        SELECT 1 FROM gtfs.source_maple_v2_trip_major t
        WHERE t.source_id=$1
          AND t.itinerary_pattern_id=p.itinerary_pattern_id
      )
)
SELECT stop_id, route_id, direction_key,
       COALESCE(NULLIF(stop_headsign,''), headsign) AS destination, route_type,
       bool_or(pos+1<row_count AND pickup=0) AS board,
       bool_or(pos>0 AND dropoff=0) AS alight,
       bool_or((has_stop_headsign AND stop_headsign IS NULL)
            OR (pos+1<row_count AND (pickup IS NULL OR pickup NOT IN (0,1)))
            OR (pos>0 AND (dropoff IS NULL OR dropoff NOT IN (0,1)))) AS exceptional,
       agency_id, min(pos)::bigint, max(pos)::bigint,
       min(row_count)::bigint, max(row_count)::bigint,
       bool_and(pos+1<row_count AND pickup=0),
       bool_and(pos>0 AND dropoff=0),
       bool_or(has_stop_headsign OR stop_headsign IS NOT NULL)
FROM occurrences
GROUP BY 1,2,3,4,5,9
";

/** An ordinary source-scoped direction is only eligible for geographic
 * substitution if all active patterns agree on a complete ordered stop list.
 * The compact token stores a 28-bit LocationIdx and boarding/alighting bits. */
struct PatternBuilder {
    base: u32,
    operator: u32,
    count: Option<u32>,
    entries: Vec<(u32, u32)>,
    valid: bool,
}

impl PatternBuilder {
    fn new(base: u32, operator: u32) -> Self {
        Self {
            base,
            operator,
            count: None,
            entries: Vec::new(),
            valid: true,
        }
    }

    fn add(
        &mut self,
        stop: Option<LocationIdx>,
        min_pos: i64,
        max_pos: i64,
        min_count: i64,
        max_count: i64,
        board: bool,
        alight: bool,
        uniform: bool,
    ) {
        if !self.valid {
            return;
        }
        let (Some(stop), Ok(pos), Ok(count)) =
            (stop, u32::try_from(min_pos), u32::try_from(min_count))
        else {
            self.valid = false;
            self.entries.clear();
            return;
        };
        if !uniform
            || min_pos != max_pos
            || min_count != max_count
            || count < 3
            || pos >= count
            || self.count.is_some_and(|n| n != count)
            || stop.0 > 0x0fff_ffff
        {
            self.valid = false;
            self.entries.clear();
            return;
        }
        self.count = Some(count);
        self.entries.push((
            pos,
            (stop.0 << 2) | u32::from(board) | (u32::from(alight) << 1),
        ));
    }

    fn complete(mut self) -> Option<DirectionalPattern> {
        if !self.valid || self.entries.len() != self.count? as usize {
            return None;
        }
        self.entries.sort_unstable();
        // Duplicate positions (alternative platforms/branches), missing
        // positions and loops fail closed rather than guessing an alignment.
        if !self
            .entries
            .iter()
            .enumerate()
            .all(|(i, &(pos, _))| pos as usize == i)
        {
            return None;
        }
        Some(DirectionalPattern {
            base: self.base,
            operator: self.operator,
            stops: self.entries.into_iter().map(|(_, stop)| stop).collect(),
        })
    }
}

struct DirectionalPattern {
    base: u32,
    operator: u32,
    stops: Vec<u32>,
}

#[derive(Default)]
struct OverlapAliases {
    offsets: Vec<u32>,
    targets: Vec<u32>,
}

impl OverlapAliases {
    fn for_role(&self, role: u32) -> &[u32] {
        if self.targets.is_empty() {
            return &[];
        }
        let i = (role / 2) as usize;
        &self.targets[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }
}

fn xyz(c: Coordinate) -> [f64; 3] {
    let lat = f64::from(c.lat).to_radians();
    let lon = f64::from(c.lon).to_radians();
    [
        EARTH_RADIUS * lat.cos() * lon.cos(),
        EARTH_RADIUS * lat.cos() * lon.sin(),
        EARTH_RADIUS * lat.sin(),
    ]
}

fn cell(point: [f64; 3]) -> [i32; 3] {
    point.map(|x| (x / OVERLAP_CELL).floor() as i32)
}

fn nearby_cells(point: [f64; 3]) -> Vec<[i32; 3]> {
    let lo = cell(point.map(|x| x - OVERLAP_METERS));
    let hi = cell(point.map(|x| x + OVERLAP_METERS));
    let mut cells = Vec::with_capacity(8);
    for x in lo[0]..=hi[0] {
        for y in lo[1]..=hi[1] {
            for z in lo[2]..=hi[2] {
                cells.push([x, y, z]);
            }
        }
    }
    cells
}

fn near(a: Coordinate, b: Coordinate) -> bool {
    let lat_a = f64::from(a.lat).to_radians();
    let lat_b = f64::from(b.lat).to_radians();
    let half_lat = (lat_b - lat_a) * 0.5;
    let limit = OVERLAP_METERS / (2.0 * EARTH_RADIUS);
    if half_lat.abs() > limit {
        return false;
    }
    let half_lon = (f64::from(b.lon) - f64::from(a.lon)).to_radians() * 0.5;
    let h = half_lat.sin().powi(2) + lat_a.cos() * lat_b.cos() * half_lon.sin().powi(2);
    h <= limit.sin().powi(2)
}

fn matches_stop(coords: &[Coordinate], witness: u32, target: u32) -> bool {
    (witness & target & 3) == (target & 3)
        && near(
            coords[(witness >> 2) as usize],
            coords[(target >> 2) as usize],
        )
}

/// Same ordered terminals and an ordered subsequence of all target stops.
/// This permits an operator with more stops to witness an express pattern,
/// but never the reverse, and does not merge a shared trunk with a branch.
fn covers(coords: &[Coordinate], witness: &[u32], target: &[u32]) -> bool {
    if target.len() < 3
        || witness.len() < target.len()
        || !matches_stop(coords, witness[0], target[0])
        || !matches_stop(coords, *witness.last().unwrap(), *target.last().unwrap())
    {
        return false;
    }
    let mut j = 1;
    for &stop in &target[1..target.len() - 1] {
        while j < witness.len() - 1 && !matches_stop(coords, witness[j], stop) {
            j += 1;
        }
        if j == witness.len() - 1 {
            return false;
        }
        j += 1;
    }
    true
}

/// Geographic endpoint index limits comparison to local, same-direction
/// corridors. Dense ambiguous buckets are skipped, not expanded quadratically.
/// The sparse CSR stores direct witness -> target aliases only.
fn overlap_aliases(
    coords: &[Coordinate],
    patterns: &[DirectionalPattern],
    role_count: usize,
) -> OverlapAliases {
    type EndpointKey = ([i32; 3], [i32; 3]);
    let mut index = HashMap::<EndpointKey, Vec<usize>>::new();
    let endpoints = |p: &DirectionalPattern| {
        (
            xyz(coords[(p.stops[0] >> 2) as usize]),
            xyz(coords[(*p.stops.last().unwrap() >> 2) as usize]),
        )
    };
    for (i, p) in patterns.iter().enumerate() {
        let (a, b) = endpoints(p);
        index.entry((cell(a), cell(b))).or_default().push(i);
    }
    let mut pairs = Vec::<(u32, u32)>::new();
    let mut skipped = 0usize;
    let mut candidates = Vec::with_capacity(MAX_OVERLAP_CANDIDATES);
    for p in patterns {
        candidates.clear();
        let (a, b) = endpoints(p);
        let starts = nearby_cells(a);
        let ends = nearby_cells(b);
        let mut dense = false;
        'cells: for start in starts {
            for &end in &ends {
                if let Some(bucket) = index.get(&(start, end)) {
                    if candidates.len() + bucket.len() > MAX_OVERLAP_CANDIDATES {
                        dense = true;
                        break 'cells;
                    }
                    candidates.extend_from_slice(bucket);
                }
            }
        }
        if dense {
            skipped += 1;
            continue;
        }
        for &i in &candidates {
            let target = &patterns[i];
            if p.operator != target.operator && covers(coords, &p.stops, &target.stops) {
                pairs.push((p.base, target.base));
            }
        }
    }
    eprintln!(
        "Gentian cross-agency bus geometry: skipped_dense_directions={}",
        skipped
    );
    if pairs.is_empty() || pairs.len() > u32::MAX as usize {
        return OverlapAliases::default();
    }
    pairs.sort_unstable();
    pairs.dedup();
    let mut offsets = vec![0u32; role_count / 2 + 1];
    for &(base, _) in &pairs {
        offsets[(base / 2) as usize + 1] += 1;
    }
    for i in 0..role_count / 2 {
        offsets[i + 1] += offsets[i];
    }
    OverlapAliases {
        offsets,
        targets: pairs.into_iter().map(|(_, target)| target).collect(),
    }
}

/// Sparse (location, role) tuples and compact directional geometry. Route
/// strings live in a single feed-attempt-local interner.
#[derive(Default)]
pub(super) struct CoverageBuilder {
    pairs: Vec<(u32, u32)>,
    non_bus: Vec<bool>,
    exceptional: Vec<bool>,
    next_role: u32,
    operators: HashMap<(String, String), u32>,
    patterns: Vec<DirectionalPattern>,
}

impl CoverageBuilder {
    pub(super) fn load_source(
        &mut self,
        client: &mut Client,
        source: &ChateauSource,
        source_id: i32,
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
        let params: [&(dyn ToSql + Sync); 2] = [&source_id, &ids];
        let mut tx = client.transaction()?;
        tx.batch_execute("SET LOCAL statement_timeout = '15min'; SET LOCAL work_mem = '32MB'")?;
        let mut intern = HashMap::<(String, String, String), PatternBuilder>::new();
        let before = self.pairs.len();
        {
            let mut rows = tx.query_raw(COVERAGE_SQL, params).with_context(|| {
                format!(
                    "directional bus coverage query for {}",
                    source.onestop_feed_id
                )
            })?;
            while let Some(row) = rows.next()? {
                let stop_id: String = row.get(0);
                let stop = lookup.get(&stop_id).copied();
                let route_type: i16 = row.get(4);
                if route_type != 3 {
                    if let Some(stop) = stop {
                        self.non_bus[stop.idx()] = true;
                    }
                    continue;
                }
                let board = row.get::<_, Option<bool>>(5).unwrap_or(false);
                let alight = row.get::<_, Option<bool>>(6).unwrap_or(false);
                let exceptional = row.get::<_, Option<bool>>(7).unwrap_or(true);
                // An exceptional service needs its own edge. Its other ordinary
                // service roles still contribute witnesses at this platform.
                if exceptional {
                    if let Some(stop) = stop {
                        self.exceptional[stop.idx()] = true;
                    }
                }
                let key = (row.get(1), row.get(2), row.get(3));
                let pattern = match intern.entry(key) {
                    std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let base = self.next_role;
                        self.next_role =
                            base.checked_add(2).context("too many bus service roles")?;
                        let operator_key =
                            (source.onestop_feed_id.clone(), row.get::<_, String>(8));
                        let next = u32::try_from(self.operators.len())?;
                        let operator = *self.operators.entry(operator_key).or_insert(next);
                        e.insert(PatternBuilder::new(base, operator))
                    }
                };
                // A geometry certificate requires a complete, unambiguous
                // structural sequence, with uniform permissions across variants.
                let min_pos: i64 = row.get(9);
                let max_pos: i64 = row.get(10);
                let min_count: i64 = row.get(11);
                let max_count: i64 = row.get(12);
                let uniform = !exceptional
                    && row.get::<_, Option<bool>>(13) == Some(board)
                    && row.get::<_, Option<bool>>(14) == Some(alight)
                    && row.get::<_, Option<bool>>(15) == Some(false);
                pattern.add(
                    stop, min_pos, max_pos, min_count, max_count, board, alight, uniform,
                );
                if let Some(stop) = stop {
                    if board {
                        self.pairs.push((stop.0, pattern.base));
                    }
                    if alight {
                        self.pairs.push((stop.0, pattern.base + 1));
                    }
                }
            }
        }
        tx.commit()?;
        // Destination changes can hide a branch outside a role's headsign
        // subset. Keep all original role IDs; only certify unambiguous directions.
        let mut directions = HashMap::<(String, String), usize>::new();
        for (route, direction, _) in intern.keys() {
            *directions
                .entry((route.clone(), direction.clone()))
                .or_default() += 1;
        }
        let services = intern.len();
        for ((route, direction, _), pattern) in intern {
            if directions.get(&(route, direction)) == Some(&1) {
                if let Some(pattern) = pattern.complete() {
                    self.patterns.push(pattern);
                }
            }
        }
        eprintln!(
            "Gentian directional bus coverage: feed={} active_itineraries={} services={} roles={} elapsed_ms={}",
            source.onestop_feed_id,
            active.len(),
            services,
            self.pairs.len() - before,
            started.elapsed().as_millis()
        );
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        tt: &TimetableOwned,
        explicit: &HashSet<(usize, usize)>,
    ) -> Result<BusCoverage> {
        let started = Instant::now();
        let n = tt.coordinates.len();
        ensure!(
            self.non_bus.len() == n && self.exceptional.len() == n,
            "incomplete bus coverage"
        );
        let aliases = if self.operators.len() > 1 {
            overlap_aliases(&tt.coordinates, &self.patterns, self.next_role as usize)
        } else {
            OverlapAliases::default()
        };
        eprintln!(
            "Gentian cross-agency bus coverage: operators={} eligible_directions={} directed_aliases={}",
            self.operators.len(),
            self.patterns.len(),
            aliases.targets.len()
        );
        drop(self.patterns);
        drop(self.operators);
        // Loops have ambiguous direction even when their GTFS direction_id
        // agrees; retain their links and do not use them as witnesses.
        let mut seen = vec![usize::MAX; n];
        for route in 0..tt.route_transport_ranges.len() {
            let stops = &tt.route_stops
                [tt.route_stop_offsets[route] as usize..tt.route_stop_offsets[route + 1] as usize];
            let looped = stops.iter().any(|s| {
                let i = s.location().idx();
                let repeated = seen[i] == route;
                seen[i] = route;
                repeated
            });
            if looped || tt.route_clasz[route] != Clasz::Bus as u8 {
                for s in stops {
                    self.non_bus[s.location().idx()] = true;
                }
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
            group.push(if *p == LocationIdx::INVALID {
                u32::try_from(i)?
            } else {
                p.0
            });
        }
        for i in 0..n {
            let p = group[i] as usize;
            if self.non_bus[i] {
                self.non_bus[p] = true;
            }
            if self.exceptional[i] {
                self.exceptional[p] = true;
            }
        }
        // Do not use any platform of a mixed-mode station as a witness.
        for i in 0..n {
            if self.non_bus[group[i] as usize] {
                self.non_bus[i] = true;
            }
        }
        self.pairs.retain(|&(stop, _)| !self.non_bus[stop as usize]);
        let direct_len = self.pairs.len();
        for i in 0..direct_len {
            let (stop, role) = self.pairs[i];
            let p = group[stop as usize];
            if p != stop {
                self.pairs.push((p, role));
            }
        }
        self.pairs.sort_unstable();
        self.pairs.dedup();
        ensure!(
            self.pairs.len() <= u32::MAX as usize,
            "bus coverage CSR overflow"
        );
        let mut offsets = vec![0u32; n + 1];
        for &(stop, _) in &self.pairs {
            offsets[stop as usize + 1] += 1;
        }
        for i in 0..n {
            offsets[i + 1] += offsets[i];
        }
        let roles = self
            .pairs
            .into_iter()
            .map(|(_, role)| role)
            .collect::<Vec<_>>();
        // Transfer recommendations without a minimum also matter. Protect
        // exactly the directed pair, not every unrelated edge of either stop.
        let mut protected_edges = explicit
            .iter()
            .map(|&(a, b)| (a as u32, b as u32))
            .collect::<HashSet<_>>();
        protected_edges.extend(tt.station_transfer_rules.iter().map(|r| (r.from.0, r.to.0)));
        eprintln!(
            "Gentian directional bus coverage: locations={} roles={} distinct_roles={} protected_edges={} elapsed_ms={}",
            n,
            roles.len(),
            self.next_role,
            protected_edges.len(),
            started.elapsed().as_millis()
        );
        Ok(BusCoverage {
            offsets,
            roles,
            group,
            parent,
            non_bus: self.non_bus,
            exceptional: self.exceptional,
            protected_edges,
            role_count: self.next_role as usize,
            aliases,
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
    aliases: OverlapAliases,
}

impl BusCoverage {
    fn roles(&self, stop: usize) -> &[u32] {
        &self.roles[self.offsets[stop] as usize..self.offsets[stop + 1] as usize]
    }

    pub(super) fn pruner(&self) -> RowPruner<'_> {
        RowPruner {
            coverage: self,
            best: vec![MISSING; self.role_count],
            touched: Vec::new(),
            overlap: if self.aliases.targets.is_empty() {
                Vec::new()
            } else {
                vec![MISSING; self.role_count]
            },
            overlap_touched: Vec::new(),
            cross_agency: 0,
            before: 0,
            after: 0,
            source_witness: 0,
            nearer_witness: 0,
            elapsed_us: 0,
        }
    }
}

/// Reused dense witness table: O(1) per role, no per-edge hash allocation.
/// Reset only touched role slots, not the region-wide table, per source.
pub(super) struct RowPruner<'a> {
    coverage: &'a BusCoverage,
    best: Vec<u32>,
    touched: Vec<u32>,
    overlap: Vec<u32>,
    overlap_touched: Vec<u32>,
    cross_agency: u64,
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
            // Expand only an actual, retained service; never propagate an
            // alias transitively. Containment is directed.
            for &base in self.coverage.aliases.for_role(role) {
                let alias = base + (role & 1);
                let slot = &mut self.overlap[alias as usize];
                if *slot == MISSING {
                    *slot = seconds;
                    self.overlap_touched.push(alias);
                }
            }
        }
    }

    fn effective(&self, role: u32) -> u32 {
        self.best[role as usize].min(self.overlap.get(role as usize).copied().unwrap_or(MISSING))
    }

    fn sufficient(near: u32, seconds: u32) -> bool {
        near != MISSING
            && seconds.saturating_sub(near) >= MIN_SAVING_SECONDS
            && u64::from(seconds) * 2 >= u64::from(near) * 3
    }

    /// The row is already sorted by (duration, destination). Only retained
    /// physical links may become witnesses. Compact in place before writing
    /// closure scratch; the raw walking graph remains unchanged for Dijkstra.
    pub(super) fn filter(&mut self, from: usize, row: &mut Vec<(u32, u32)>) {
        let started = Instant::now();
        self.before += row.len() as u64;
        for role in self.touched.drain(..) {
            self.best[role as usize] = MISSING;
        }
        for role in self.overlap_touched.drain(..) {
            self.overlap[role as usize] = MISSING;
        }
        let c = self.coverage;
        if c.non_bus[from] {
            self.after += row.len() as u64;
            return;
        }
        if !c.parent[from] {
            for &role in c.roles(from) {
                self.witness(role, 0);
            }
        }
        row.retain(|&(to, seconds)| {
            let target = to as usize;
            let roles = c.roles(target);
            let explicit =
                !c.protected_edges.is_empty() && c.protected_edges.contains(&(from as u32, to));
            let covered = !explicit
                && !c.non_bus[target]
                && !c.exceptional[target]
                && c.group[from] != c.group[target]
                && !roles.is_empty()
                && seconds >= MIN_FAR_SECONDS
                && roles
                    .iter()
                    .all(|&role| Self::sufficient(self.effective(role), seconds));
            if covered {
                if !roles
                    .iter()
                    .all(|&role| Self::sufficient(self.best[role as usize], seconds))
                {
                    self.cross_agency += 1;
                }
                if roles.iter().all(|&role| self.effective(role) == 0) {
                    self.source_witness += 1;
                } else {
                    self.nearer_witness += 1;
                }
                false
            } else {
                // An explicit constraint may make the walk unsuitable for a
                // vehicle change; a parent has no directly boardable service.
                if !explicit && !c.non_bus[target] && !c.parent[target] {
                    for &role in roles {
                        self.witness(role, seconds);
                    }
                }
                true
            }
        });
        self.after += row.len() as u64;
        self.elapsed_us += started.elapsed().as_micros();
    }

    pub(super) fn report(&self) {
        eprintln!(
            "Gentian bus footpath pruning: before={} after={} source_witness={} nearer_witness={} elapsed_ms={}",
            self.before,
            self.after,
            self.source_witness,
            self.nearer_witness,
            self.elapsed_us / 1000
        );
        eprintln!(
            "Gentian cross-agency bus footpath pruning: removed={}",
            self.cross_agency
        );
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
            offsets,
            roles: flat,
            group: (0..n as u32).collect(),
            parent: vec![false; n],
            non_bus: vec![false; n],
            exceptional: vec![false; n],
            protected_edges: HashSet::new(),
            role_count: 12,
            aliases: OverlapAliases::default(),
        }
    }

    #[test]
    fn toulouse_same_direction_and_nearest_opposite_platform() {
        // Pouvourville, nearby opposite platform, Eglise, Esterel, Pastel.
        let c = coverage(&[&[0, 1], &[2, 3], &[0, 1], &[2, 3], &[0, 1]]);
        let mut row = vec![(1, 45), (2, 187), (3, 393), (4, 437)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1, 45)]);
    }

    #[test]
    fn preserve_distinct_direction_destination_and_roles() {
        let c = coverage(&[&[0, 1], &[2, 3], &[0, 1, 4], &[0, 1], &[0, 5]]);
        let mut row = vec![(1, 190), (2, 350), (3, 400), (4, 450)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1, 190), (2, 350), (4, 450)]);
    }

    #[test]
    fn parent_and_sibling_connectors_and_explicit_pair_are_protected() {
        let mut c = coverage(&[&[0, 1], &[0, 1], &[0, 1], &[0, 1], &[0, 1]]);
        c.group[1] = 0;
        c.parent[2] = true;
        c.protected_edges.insert((0, 3));
        let mut row = vec![(1, 187), (2, 200), (3, 393), (4, 437)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1, 187), (3, 393)]);
    }

    #[test]
    fn exception_retains_its_link_but_ordinary_roles_still_witness() {
        let mut c = coverage(&[&[0, 1], &[2, 3], &[2, 3], &[0, 1]]);
        c.exceptional[1] = true;
        c.non_bus[3] = true;
        let mut row = vec![(1, 187), (2, 437), (3, 500)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1, 187), (3, 500)]);
    }

    #[test]
    fn parent_is_not_a_witness_and_rows_reset() {
        let mut c = coverage(&[&[], &[0, 1], &[0, 1], &[0, 1]]);
        c.parent[1] = true;
        let mut p = c.pruner();
        let mut row = vec![(1, 45), (2, 437)];
        p.filter(0, &mut row);
        assert_eq!(row.len(), 2);
        let mut row = vec![(3, 437)];
        p.filter(1, &mut row);
        assert_eq!(row.len(), 1);
    }

    fn point(lon: f32) -> Coordinate {
        Coordinate { lat: 43.6, lon }
    }

    fn pattern(base: u32, operator: u32, locations: &[u32]) -> DirectionalPattern {
        DirectionalPattern {
            base,
            operator,
            stops: locations
                .iter()
                .enumerate()
                .map(|(i, &s)| {
                    (s << 2) | u32::from(i + 1 < locations.len()) | (u32::from(i > 0) << 1)
                })
                .collect(),
        }
    }

    #[test]
    fn cross_agency_geometry_is_directed_and_requires_every_stop() {
        // A and B use different stop IDs and slightly different coordinates.
        // A serves an additional intermediate stop. C has a distinct branch;
        // D runs in the opposite direction. E belongs to the same operator.
        let coords = vec![
            point(1.4000),
            point(1.4100),
            point(1.4200),
            point(1.4300),
            point(1.4002),
            point(1.4202),
            point(1.4302),
            point(1.4600),
        ];
        let patterns = vec![
            pattern(0, 0, &[0, 1, 2, 3]),
            pattern(2, 1, &[4, 5, 6]),
            pattern(4, 2, &[4, 7, 6]),
            pattern(6, 3, &[6, 5, 4]),
            pattern(8, 0, &[0, 2, 3]),
        ];
        let aliases = overlap_aliases(&coords, &patterns, 12);
        assert_eq!(aliases.for_role(0), &[2]);
        assert_eq!(aliases.for_role(1), &[2]);
        assert_eq!(aliases.for_role(2), &[8]);
        assert!(aliases.for_role(4).is_empty());
        assert!(aliases.for_role(6).is_empty());
        // Alias A -> B cannot recursively witness E, despite B -> E.
        let mut c = coverage(&[&[0, 1], &[2, 3], &[4, 5], &[8, 9], &[2, 3, 10]]);
        c.aliases = aliases;
        let mut row = vec![(1, 200), (2, 300), (3, 400), (4, 450)];
        let mut p = c.pruner();
        p.filter(0, &mut row);
        assert_eq!(row, vec![(2, 300), (3, 400), (4, 450)]);
        assert_eq!(p.cross_agency, 1);
        // Retained closer stop from a different operator can also witness.
        let mut row = vec![(0, 30), (1, 350)];
        p.filter(2, &mut row);
        assert_eq!(row, vec![(0, 30)]);
        assert_eq!(p.cross_agency, 2);
        // No cross-agency witness survives a row reset.
        let mut row = vec![(1, 350)];
        p.filter(2, &mut row);
        assert_eq!(row, vec![(1, 350)]);
    }

    #[test]
    fn overlap_requires_matching_permissions_and_respects_protection() {
        let coords = vec![point(1.4), point(1.41), point(1.42)];
        let mut a = pattern(0, 0, &[0, 1, 2]);
        let b = pattern(2, 1, &[0, 1, 2]);
        a.stops[1] &= !1;
        let aliases = overlap_aliases(&coords, &[a, b], 12);
        assert!(aliases.for_role(0).is_empty());
        assert_eq!(aliases.for_role(2), &[0]);
        let mut c = coverage(&[&[2, 3], &[0, 1], &[0, 1], &[0, 1], &[0, 1]]);
        c.aliases = aliases;
        c.non_bus[1] = true;
        c.exceptional[2] = true;
        c.protected_edges.insert((0, 3));
        let mut row = vec![(1, 300), (2, 310), (3, 320), (4, 330)];
        c.pruner().filter(0, &mut row);
        assert_eq!(row, vec![(1, 300), (2, 310), (3, 320)]);
    }

    #[test]
    fn ambiguous_geometry_is_not_certified() {
        let mut p = PatternBuilder::new(0, 0);
        p.add(Some(LocationIdx(0)), 0, 0, 3, 3, true, false, true);
        p.add(Some(LocationIdx(1)), 1, 1, 3, 3, true, true, true);
        p.add(Some(LocationIdx(2)), 1, 1, 3, 3, true, true, true);
        assert!(p.complete().is_none()); // alternative platform, missing last position
        let mut p = PatternBuilder::new(0, 0);
        p.add(Some(LocationIdx(0)), 0, 0, 3, 4, true, false, true);
        assert!(p.complete().is_none()); // variants with different lengths
        let mut p = PatternBuilder::new(0, 0);
        p.add(Some(LocationIdx(0)), 0, 2, 3, 3, true, true, true);
        assert!(p.complete().is_none()); // repeated stop / loop
        let mut p = PatternBuilder::new(0, 0);
        p.add(Some(LocationIdx(0)), 0, 0, 3, 3, true, false, true);
        p.add(Some(LocationIdx(1)), 1, 1, 3, 3, true, true, true);
        p.add(Some(LocationIdx(2)), 2, 2, 3, 3, false, true, true);
        assert!(p.complete().is_some());
    }
}
