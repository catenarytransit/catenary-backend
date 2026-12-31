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

// Metadata is narrow and keyed by chateau where available. Keep the complete
// physical feed/attempt key: route and itinerary IDs are not globally unique.
// Maple V2 payload tables have no chateau column; use their existing keys.
const METADATA_SQL: &str = "
SELECT m.itinerary_pattern_id, m.route_id, m.row_count,
       COALESCE(r.route_type, -1)::smallint,
       COALESCE(r.agency_id,''),
       CASE WHEN d.direction_id IS NOT NULL THEN 'd:' || d.direction_id::text
            WHEN m.direction_pattern_id IS NOT NULL THEN 'p:' || m.direction_pattern_id
            ELSE 'i:' || m.itinerary_pattern_id END,
       COALESCE(NULLIF(m.trip_headsign,''), NULLIF(d.headsign_or_destination,''), ''),
       d.stop_headsigns_unique_list, t.structure_id
FROM unnest($3::text[]) AS k(id)
CROSS JOIN LATERAL (
    SELECT itinerary_pattern_id, route_id, row_count, direction_pattern_id,
           trip_headsign, chateau
    FROM gtfs.itinerary_pattern_meta
    WHERE onestop_feed_id=$1 AND attempt_id=$2 AND itinerary_pattern_id=k.id
    /*chateau*/
    OFFSET 0
) m
LEFT JOIN LATERAL (
    SELECT direction_id, headsign_or_destination, stop_headsigns_unique_list
    FROM gtfs.direction_pattern_meta
    WHERE onestop_feed_id=$1 AND attempt_id=$2
      AND direction_pattern_id=m.direction_pattern_id
    OFFSET 0
) d ON true
LEFT JOIN LATERAL (
    SELECT route_type, agency_id FROM gtfs.routes
    WHERE onestop_feed_id=$1 AND attempt_id=$2 AND route_id=m.route_id
    OFFSET 0
) r ON true
LEFT JOIN LATERAL (
    SELECT structure_id FROM gtfs.maple_v2_trip_major
    WHERE onestop_feed_id=$1 AND attempt_id=$2 AND itinerary_pattern_id=k.id
    OFFSET 0
) t ON true
";

const V2_STOPS_SQL: &str = "
SELECT k.id, s.stop_id, s.stop_index,
       NULLIF(s.metadata->>'stop_headsign',''),
       (s.metadata->>'stop_headsign_idx')::integer,
       (s.metadata->>'pickup_type')::smallint,
       (s.metadata->>'drop_off_type')::smallint
FROM unnest($3::text[]) AS k(id)
CROSS JOIN LATERAL (
    SELECT stop_id, stop_index, metadata
    FROM gtfs.maple_v2_stop_unified
    WHERE onestop_feed_id=$1 AND attempt_id=$2 AND structure_id=k.id
    OFFSET 0
) s
";

// Only pass legacy itinerary IDs. The usual access path is the existing
// (chateau, itinerary_pattern_id) index. Reassigned/malformed sources fall
// back to the full physical key if the scoped rows disagree with row_count.
const LEGACY_STOPS_SQL: &str = "
SELECT k.id, p.stop_id, p.stop_sequence, NULL::text,
       p.stop_headsign_idx::integer, p.pickup_type, p.drop_off_type
FROM unnest($3::text[], $5::integer[]) AS k(id, expected_count)
CROSS JOIN LATERAL (
    WITH scoped AS MATERIALIZED (
        SELECT stop_id, stop_sequence, stop_headsign_idx, pickup_type, drop_off_type
        FROM gtfs.itinerary_pattern
        WHERE chateau=$4 AND onestop_feed_id=$1 AND attempt_id=$2
          AND itinerary_pattern_id=k.id
    ), complete AS (
        SELECT count(*) = k.expected_count AS ok FROM scoped
    )
    SELECT scoped.* FROM scoped, complete WHERE complete.ok
    UNION ALL
    SELECT p.stop_id, p.stop_sequence, p.stop_headsign_idx, p.pickup_type, p.drop_off_type
    FROM gtfs.itinerary_pattern p
    WHERE p.onestop_feed_id=$1 AND p.attempt_id=$2 AND p.itinerary_pattern_id=k.id
      AND NOT (SELECT ok FROM complete)
    OFFSET 0
) p
";

#[derive(Debug, PartialEq, Eq, Hash)]
struct CoverageMeta {
    route: String,
    count: i32,
    route_type: i16,
    agency: String,
    direction: String,
    headsign: String,
    headsigns: Option<Vec<Option<String>>>,
}

// Track SQL bool_or/bool_and semantics: NULL inputs are ignored, and an
// entirely NULL group must not certify a uniform permission.
#[derive(Default)]
struct Permission {
    any_true: bool,
    any_false: bool,
}

impl Permission {
    fn add(&mut self, value: Option<bool>) {
        match value {
            Some(true) => self.any_true = true,
            Some(false) => self.any_false = true,
            None => {}
        }
    }

    fn uniform(&self) -> bool {
        self.any_true != self.any_false
    }
}

struct CoverageAggregate {
    min_pos: i32,
    max_pos: i32,
    min_count: i32,
    max_count: i32,
    board: Permission,
    alight: Permission,
    exceptional: bool,
    headsign_override: bool,
}

impl CoverageAggregate {
    fn new(pos: i32, count: i32) -> Self {
        Self {
            min_pos: pos,
            max_pos: pos,
            min_count: count,
            max_count: count,
            board: Permission::default(),
            alight: Permission::default(),
            exceptional: false,
            headsign_override: false,
        }
    }

    fn add(
        &mut self,
        pos: i32,
        count: i32,
        pickup: Option<i16>,
        dropoff: Option<i16>,
        has_index: bool,
        stop_headsign: Option<&str>,
    ) {
        self.min_pos = self.min_pos.min(pos);
        self.max_pos = self.max_pos.max(pos);
        self.min_count = self.min_count.min(count);
        self.max_count = self.max_count.max(count);
        let can_board = i64::from(pos) + 1 < i64::from(count);
        let can_alight = pos > 0;
        self.board.add(if can_board {
            pickup.map(|v| v == 0)
        } else {
            Some(false)
        });
        self.alight.add(if can_alight {
            dropoff.map(|v| v == 0)
        } else {
            Some(false)
        });
        self.exceptional |= (has_index && stop_headsign.is_none())
            || (can_board && !matches!(pickup, Some(0 | 1)))
            || (can_alight && !matches!(dropoff, Some(0 | 1)));
        self.headsign_override |= has_index || stop_headsign.is_some();
    }

    fn uniform(&self) -> bool {
        !self.exceptional
            && !self.headsign_override
            && self.board.uniform()
            && self.alight.uniform()
    }
}

#[derive(Default)]
struct SourceCoverage {
    // Numeric service and location IDs keep the hot aggregation map compact.
    services: HashMap<(String, String, String), usize>,
    patterns: Vec<PatternBuilder>,
    groups: HashMap<(usize, u32), CoverageAggregate>,
}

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
    /// Common coverage certification used by both SQL and native schedules.
    fn add_occurrence(
        &mut self, source: &ChateauSource, local: &mut SourceCoverage,
        meta: &CoverageMeta, stop: Option<LocationIdx>, pos: i32,
        explicit: Option<&str>, index: Option<i32>, pickup: Option<i16>, dropoff: Option<i16>,
    ) -> Result<()> {
        if meta.route_type != 3 {
            if let Some(stop) = stop {
                self.non_bus[stop.idx()] = true;
            }
            return Ok(());
        }
        let indexed = index
            .and_then(|i| usize::try_from(i).ok())
            .and_then(|i| meta.headsigns.as_ref()?.get(i)?.as_deref());
        let stop_headsign = explicit.or(indexed);
        let destination = stop_headsign
            .filter(|s| !s.is_empty())
            .unwrap_or(&meta.headsign);
        let service_key = (
            meta.route.clone(),
            meta.direction.clone(),
            destination.to_owned(),
        );
        let service = match local.services.entry(service_key) {
            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let base = self.next_role;
                self.next_role =
                    base.checked_add(2).context("too many bus service roles")?;
                let operator_key =
                    (source.onestop_feed_id.clone(), meta.agency.clone());
                let next = u32::try_from(self.operators.len())?;
                let operator = *self.operators.entry(operator_key).or_insert(next);
                let service = local.patterns.len();
                local.patterns.push(PatternBuilder::new(base, operator));
                e.insert(service);
                service
            }
        };
        // Unknown locations invalidate geographic certificates,
        // but contribute no boarding/alighting witness.
        let location = stop.map_or(MISSING, |s| s.0);
        local
            .groups
            .entry((service, location))
            .or_insert_with(|| CoverageAggregate::new(pos, meta.count))
            .add(
                pos,
                meta.count,
                pickup,
                dropoff,
                index.is_some(),
                stop_headsign,
            );
        Ok(())
    }

    fn finish_source(&mut self, mut local: SourceCoverage) -> usize {
        for ((service, location), group) in local.groups {
            let stop = (location != MISSING).then_some(LocationIdx(location));
            let board = group.board.any_true;
            let alight = group.alight.any_true;
            let pattern = &mut local.patterns[service];
            pattern.add(
                stop,
                i64::from(group.min_pos),
                i64::from(group.max_pos),
                i64::from(group.min_count),
                i64::from(group.max_count),
                board,
                alight,
                group.uniform(),
            );
            if let Some(stop) = stop {
                if group.exceptional {
                    self.exceptional[stop.idx()] = true;
                }
                if board {
                    self.pairs.push((stop.0, pattern.base));
                }
                if alight {
                    self.pairs.push((stop.0, pattern.base + 1));
                }
            }
        }
        let mut directions = HashMap::<(&str, &str), usize>::new();
        for (route, direction, _) in local.services.keys() {
            *directions
                .entry((route.as_str(), direction.as_str()))
                .or_default() += 1;
        }
        let services = local.services.len();
        let mut eligible = vec![false; services];
        for ((route, direction, _), &service) in &local.services {
            eligible[service] = directions.get(&(route.as_str(), direction.as_str())) == Some(&1);
        }
        for (service, pattern) in local.patterns.into_iter().enumerate() {
            if eligible[service] {
                if let Some(pattern) = pattern.complete() {
                    self.patterns.push(pattern);
                }
            }
        }
        services
    }

    pub(super) fn load_native(
        &mut self, source: &ChateauSource,
        generation: &catenary::maple_store::disk::DiskGeneration,
        tt: &TimetableOwned, lookup: &HashMap<String, LocationIdx>,
        active: &HashSet<String>,
    ) -> Result<()> {
        self.non_bus.resize(tt.coordinates.len(), false);
        self.exceptional.resize(tt.coordinates.len(), false);
        let mut local = SourceCoverage::default();
        let mut occurrences = 0usize;
        generation.visit_coverage_patterns(active, |m, route, direction, headsigns, rows| {
            let string = |value: &serde_json::Value, key: &str| value.get(key).and_then(|x| x.as_str()).unwrap_or_default().to_owned();
            let route_type = route.get("route_type").and_then(|v| v.as_i64())
                .and_then(|v| i16::try_from(v).ok()).unwrap_or(-1);
            let dir = direction.as_ref().and_then(|d| d.get("direction_id")).and_then(|d| d.as_bool())
                .map(|id| format!("d:{id}"))
                .or_else(|| m.direction_pattern_id.as_ref().map(|id| format!("p:{id}")))
                .unwrap_or_else(|| format!("i:{}", m.itinerary_pattern_id));
            let mut headsign = m.trip_headsign.unwrap_or_default();
            if headsign.is_empty() {
                headsign = direction.as_ref().map(|d| string(d, "headsign_or_destination")).unwrap_or_default();
            }
            let meta = CoverageMeta {
                route: m.route_id.to_string(), count: m.row_count, route_type,
                agency: string(&route, "agency_id"), direction: dir, headsign, headsigns,
            };
            for row in rows {
                occurrences += 1;
                self.add_occurrence(source, &mut local, &meta, lookup.get(row.stop_id.as_str()).copied(),
                    row.stop_sequence, None, row.stop_headsign_idx.map(i32::from),
                    Some(row.pickup_type), Some(row.drop_off_type))
                    .map_err(|e| std::io::Error::other(e.to_string()))?;
            }
            Ok(())
        })?;
        let services = self.finish_source(local);
        eprintln!("Gentian native directional coverage: feed={} active_itineraries={} services={} occurrences={}",
            source.onestop_feed_id, active.len(), services, occurrences);
        Ok(())
    }

    pub(super) fn load_source(
        &mut self,
        client: &mut Client,
        source: &ChateauSource,
        _source_id: i32,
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
        let mut tx = client.transaction()?;
        tx.batch_execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ; SET LOCAL statement_timeout = '15min'")?;
        let read_started = Instant::now();
        let scoped_sql = METADATA_SQL.replace("/*chateau*/", "AND chateau=$4");
        let mut metadata = Vec::new();
        eprintln!(
            "Gentian coverage stage: feed={} attempt={} stage=metadata active_itineraries={}",
            source.onestop_feed_id,
            source.attempt_id,
            ids.len()
        );
        for chunk in ids.chunks(256) {
            let chunk = chunk.to_vec();
            let mut rows = tx.query(
                scoped_sql.as_str(),
                &[
                    &source.onestop_feed_id,
                    &source.attempt_id,
                    &chunk,
                    &source.chateau,
                ],
            )?;
            // Older attempts can predate a chateau reassignment. The source
            // identity remains authoritative; never silently omit metadata.
            if rows.len() != chunk.len() {
                rows = tx.query(
                    METADATA_SQL,
                    &[&source.onestop_feed_id, &source.attempt_id, &chunk],
                )?;
            }
            metadata.extend(rows);
        }
        let mut db_time = read_started.elapsed();
        let mut v2 = HashMap::<String, HashSet<CoverageMeta>>::new();
        let mut legacy = HashMap::<String, HashSet<CoverageMeta>>::new();
        for row in metadata {
            let meta = CoverageMeta {
                route: row.get(1),
                count: row.get(2),
                route_type: row.get(3),
                agency: row.get(4),
                direction: row.get(5),
                headsign: row.get(6),
                headsigns: row.get(7),
            };
            if let Some(structure) = row.get::<_, Option<String>>(8) {
                v2.entry(structure).or_default().insert(meta);
            } else {
                legacy.entry(row.get(0)).or_default().insert(meta);
            }
        }
        let unique_structures = v2.len();
        let legacy_itineraries = legacy.len();
        let mut local = SourceCoverage::default();
        let mut occurrences = 0usize;
        let before = self.pairs.len();
        for (sql, structures) in [(V2_STOPS_SQL, v2), (LEGACY_STOPS_SQL, legacy)] {
            if structures.is_empty() {
                continue;
            }
            let keys = structures.keys().map(String::as_str).collect::<Vec<_>>();
            let is_legacy = sql == LEGACY_STOPS_SQL;
            eprintln!(
                "Gentian coverage stage: feed={} attempt={} stage={} keys={}",
                source.onestop_feed_id,
                source.attempt_id,
                if is_legacy {
                    "legacy_stops"
                } else {
                    "v2_stops"
                },
                keys.len()
            );
            for chunk in keys.chunks(256) {
                let chunk = chunk.to_vec();
                let expected = if is_legacy {
                    chunk
                        .iter()
                        .map(|id| structures[*id].iter().next().unwrap().count)
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                let mut params: Vec<&(dyn ToSql + Sync)> =
                    vec![&source.onestop_feed_id, &source.attempt_id, &chunk];
                if is_legacy {
                    params.push(&source.chateau);
                    params.push(&expected);
                }
                let read_started = Instant::now();
                let mut rows = tx.query_raw(sql, params).with_context(|| {
                    format!("directional bus stop read for {}", source.onestop_feed_id)
                })?;
                db_time += read_started.elapsed();
                loop {
                    let read_started = Instant::now();
                    let row = rows.next()?;
                    db_time += read_started.elapsed();
                    let Some(row) = row else { break };
                    let key: &str = row.get(0);
                    let stop_id: &str = row.get(1);
                    let stop = lookup.get(stop_id).copied();
                    let pos: i32 = row.get(2);
                    let explicit: Option<&str> = row.get(3);
                    let index: Option<i32> = row.get(4);
                    let pickup: Option<i16> = row.get(5);
                    let dropoff: Option<i16> = row.get(6);
                    for meta in &structures[key] {
                        occurrences += 1;
                        self.add_occurrence(source, &mut local, meta, stop, pos, explicit, index, pickup, dropoff)?;
                    }
                }
            }
        }
        tx.commit()?;
        let services = self.finish_source(local);
        let elapsed = started.elapsed();
        eprintln!(
            "Gentian directional bus coverage: feed={} active_itineraries={} services={} roles={} elapsed_ms={} chateau={} structures={} legacy_itineraries={} occurrences={} db_read_ms={} rust_other_ms={}",
            source.onestop_feed_id,
            active.len(),
            services,
            self.pairs.len() - before,
            elapsed.as_millis(),
            source.chateau,
            unique_structures,
            legacy_itineraries,
            occurrences,
            db_time.as_millis(),
            elapsed.saturating_sub(db_time).as_millis(),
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

    #[test]
    fn shared_native_coverage_marks_non_bus_and_unknown_headsigns() {
        let source = ChateauSource { chateau: "test".into(), onestop_feed_id: "feed".into(), attempt_id: "native".into(),
            service_start_date: None, service_end_date: None };
        let mut builder = CoverageBuilder::default();
        builder.non_bus.resize(3,false);
        builder.exceptional.resize(3,false);
        let mut local = SourceCoverage::default();
        let mut meta = CoverageMeta { route: "r".into(), count: 3, route_type: 3, agency: "a".into(),
            direction: "d:0".into(), headsign: "Terminal".into(), headsigns: None };
        for pos in 0..3 {
            builder.add_occurrence(&source,&mut local,&meta,Some(LocationIdx(pos as u32)),pos,None,
                (pos==1).then_some(0),Some(0),Some(0)).unwrap();
        }
        meta.route_type=2;
        builder.add_occurrence(&source,&mut local,&meta,Some(LocationIdx(2)),2,None,None,Some(0),Some(0)).unwrap();
        assert_eq!(builder.finish_source(local),1);
        assert!(builder.exceptional[1]);
        assert!(builder.non_bus[2]);
    }

    #[test]
    fn directional_aggregation_preserves_permissions_and_exceptions() {
        let mut group = CoverageAggregate::new(1, 3);
        group.add(1, 3, Some(0), Some(0), false, None);
        group.add(1, 3, Some(0), Some(0), false, None);
        assert!(group.uniform());
        assert!(group.board.any_true && group.alight.any_true);
        group.add(1, 3, Some(1), Some(0), false, None);
        assert!(!group.uniform());
        assert!(group.board.any_true && group.board.any_false);
        assert!(!group.exceptional);
        group.add(2, 4, None, Some(2), true, None);
        assert!(group.exceptional);
        assert!(group.headsign_override);
        assert_eq!((group.min_pos, group.max_pos), (1, 2));
        assert_eq!((group.min_count, group.max_count), (3, 4));
    }

    #[test]
    fn terminal_permissions_and_explicit_headsigns_match_sql() {
        let mut first = CoverageAggregate::new(0, 3);
        first.add(0, 3, Some(0), None, false, None);
        assert!(first.uniform());
        assert!(first.board.any_true && first.alight.any_false);
        let mut last = CoverageAggregate::new(2, 3);
        last.add(2, 3, None, Some(0), false, None);
        assert!(last.uniform());
        assert!(last.board.any_false && last.alight.any_true);
        last.add(2, 3, None, Some(0), false, Some("Downtown"));
        assert!(!last.uniform());
        assert!(!last.exceptional);
        let mut unknown = CoverageAggregate::new(1, 3);
        unknown.add(1, 3, None, Some(0), false, None);
        assert!(unknown.exceptional);
        assert!(!unknown.board.any_true && !unknown.board.uniform());
    }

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
