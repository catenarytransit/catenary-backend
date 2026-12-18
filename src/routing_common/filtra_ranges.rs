//! FILTRA with transfer-speed ranges, in the spirit of Delay-ULTRA.
//!
//! Instead of one footpath mask per speed bucket, every footpath gets one
//! inclusive range of transfer speeds `[min, max]` (integer mm/s) for which it
//! may be required. A query at speed `v` uses the footpaths with
//! `min <= v <= max`. One search covers the whole range `[lo, hi]`.
//!
//! The cost of a footpath at speed `v` is the engine's own
//! `max(floor, walk(v))`, where `walk(v) = ceil(nominal * 1200 / v)` and
//! `floor` collects station change times and pair rules (`transfer_duration`
//! with a zero walk). It never increases with `v`.
//!
//! Per source stop and departure (one-hop model, as in [`super::filtra`]):
//!
//! * round 1 boards at the source and does not depend on the speed;
//! * a candidate walks `x -> y` from a round-1 trip arrival and boards trip
//!   `k` of a FIFO chain at `y`. It catches `k` exactly for `v >= s_k`, where
//!   `s_k` is the minimum speed computed in closed form. Once `v` reaches the
//!   minimum speed of the previous trip `k - 1`, that earlier trip is boarded
//!   instead, so trip `k` matters only for `v` in `[s_k, s_(k-1) - 1]`. The
//!   footpath that catches `k` at the lowest speed is credited.
//! * witnesses are evaluated pessimistically at a few grid speeds; a piece
//!   `[a, b]` of a candidate range is tested against the witnesses at the
//!   largest grid speed `g <= a`, with the candidate's own final walk at `b`.
//!   A candidate beaten in every end state there is beaten at every speed of
//!   the piece. The grid only changes how strong the pruning is.
//! * a trip that the first-trip arrival at `y` plus the same-stop change can
//!   already catch needs no footpath.
//!
//! The range of a footpath is the hull of its surviving pieces. Only the
//! strict egress model is supported (trip arrivals are the only egress
//! witnesses), so any egress offsets are safe. Correctness is checked
//! empirically by profile parity tests; there is no completeness proof.
use super::filtra::{FiltraOptions, Network};
use super::nigiri_raptor::transfer_duration;
use super::pruning_experiment::walk_seconds_at;
use super::timetable::{LocationIdx, ZeroCopyTimetable};
use rayon::prelude::*;
use std::sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering};

const NEVER: i32 = i32::MAX;
const NONE: u32 = u32::MAX;
/// Supported transfer speeds, as in the request API (0.3..=10 m/s).
pub const MIN_SPEED_MM_S: u32 = 300;
pub const MAX_SPEED_MM_S: u32 = 10_000;

/// Inclusive speed range per `footpaths_out` entry; `(0, 0)` = never needed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SpeedRanges {
    pub lo: u32,
    pub hi: u32,
    pub min: Vec<u16>,
    pub max: Vec<u16>,
    pub searches: u64,
    pub trip_instances: usize,
}

impl SpeedRanges {
    pub fn contains(&self, edge: usize, speed_mm_s: u32) -> bool {
        self.max[edge] != 0
            && u32::from(self.min[edge]) <= speed_mm_s
            && speed_mm_s <= u32::from(self.max[edge])
    }
    /// Footpaths used by a query at `speed_mm_s`.
    pub fn keep_at(&self, speed_mm_s: u32) -> Vec<bool> {
        (0..self.min.len())
            .map(|e| self.contains(e, speed_mm_s))
            .collect()
    }
    /// Footpaths needed at some speed of the range.
    pub fn annotated(&self) -> usize {
        self.max.iter().filter(|&&m| m != 0).count()
    }
}

/// `count` witness speeds, geometric between `lo` and `hi` (first = `lo`).
pub fn default_witness_speeds(lo: u32, hi: u32, count: usize) -> Vec<u32> {
    let count = count.max(1);
    let ratio = f64::from(hi) / f64::from(lo);
    let mut grid: Vec<u32> = (0..count)
        .map(|i| (f64::from(lo) * ratio.powf(i as f64 / count as f64)).round() as u32)
        .map(|g| g.clamp(lo, hi))
        .collect();
    grid.dedup();
    grid
}

/// Footpath cost model, independent of the network expansion.
#[derive(Clone, Copy)]
struct Edge {
    to: u32,
    nominal: u32,
    /// Change times and pair rules, or NONE if the transfer is prohibited.
    floor: u32,
}

impl Edge {
    fn cost(self, speed: u32) -> u32 {
        if self.floor == NONE {
            NONE
        } else {
            self.floor.max(walk_seconds_at(self.nominal, speed))
        }
    }
    /// Smallest speed in `[lo, hi]` whose cost fits into `slack`.
    fn min_speed(self, slack: i64, lo: u32, hi: u32) -> Option<u32> {
        if self.floor == NONE || slack < i64::from(self.floor) {
            return None;
        }
        if self.nominal == 0 {
            return Some(lo);
        }
        if slack <= 0 {
            return None;
        }
        // ceil(n * 1200 / v) <= s  <=>  v >= ceil(n * 1200 / s)
        let need = (u64::from(self.nominal) * 1200).div_ceil(slack as u64);
        let v = need.max(u64::from(lo));
        if v > u64::from(hi) {
            return None;
        }
        let v = v as u32;
        debug_assert!(i64::from(self.cost(v)) <= slack);
        debug_assert!(v == lo || i64::from(self.cost(v - 1)) > slack);
        Some(v)
    }
}

struct Ctx<'n, 'a> {
    net: &'n Network<'a>,
    edges: Vec<Edge>,
    lo: u32,
    hi: u32,
    grid: Vec<u32>,
    /// Edge costs at every grid speed (witnesses).
    grid_cost: Vec<Vec<u32>>,
    min: Vec<AtomicU16>,
    max: Vec<AtomicU16>,
}

impl Ctx<'_, '_> {
    /// Witnesses at the largest grid speed not above `a`.
    fn grid_index(&self, a: u32) -> usize {
        self.grid.partition_point(|&g| g <= a).saturating_sub(1)
    }
    fn covered(&self, e: usize, a: u32, b: u32) -> bool {
        let max = u32::from(self.max[e].load(Ordering::Relaxed));
        max != 0 && u32::from(self.min[e].load(Ordering::Relaxed)) <= a && b <= max
    }
    fn add(&self, e: usize, a: u32, b: u32) {
        self.min[e].fetch_min(a as u16, Ordering::Relaxed);
        self.max[e].fetch_max(b as u16, Ordering::Relaxed);
    }
}

struct Search {
    source: usize,
    g_count: usize,
    r1: Vec<i32>,
    /// Per grid speed, location-major: `[x * g_count + g]`.
    t1: Vec<i32>,
    r2: Vec<i32>,
    best2t: Vec<i32>,
    best2e: Vec<i32>,
    touched_flag: Vec<bool>,
    touched: Vec<u32>,
    in1: Vec<bool>,
    reached1: Vec<u32>,
    in_board2: Vec<bool>,
    board2: Vec<u32>,
    in2: Vec<bool>,
    reached2: Vec<u32>,
    line_start: Vec<u32>,
    marked_lines: Vec<u32>,
    /// (boarding stop, base time at the tail, edge)
    incoming: Vec<(u32, i32, u32)>,
    front: Vec<(i32, u32)>,
}

impl Search {
    fn new(locations: usize, lines: usize, g_count: usize) -> Self {
        let n = locations * g_count;
        Self {
            source: 0,
            g_count,
            r1: vec![NEVER; locations],
            t1: vec![NEVER; n],
            r2: vec![NEVER; n],
            best2t: vec![NEVER; n],
            best2e: vec![NEVER; n],
            touched_flag: vec![false; locations],
            touched: Vec::new(),
            in1: vec![false; locations],
            reached1: Vec::new(),
            in_board2: vec![false; locations],
            board2: Vec::new(),
            in2: vec![false; locations],
            reached2: Vec::new(),
            line_start: vec![NONE; lines],
            marked_lines: Vec::new(),
            incoming: Vec::new(),
            front: Vec::new(),
        }
    }

    fn touch(&mut self, x: usize) {
        if !self.touched_flag[x] {
            self.touched_flag[x] = true;
            self.touched.push(x as u32);
        }
    }

    fn reset(&mut self) {
        let g_count = self.g_count;
        for &x in &self.touched {
            let x = x as usize;
            self.r1[x] = NEVER;
            for i in x * g_count..(x + 1) * g_count {
                self.t1[i] = NEVER;
                self.r2[i] = NEVER;
                self.best2t[i] = NEVER;
                self.best2e[i] = NEVER;
            }
            self.touched_flag[x] = false;
            self.in1[x] = false;
            self.in_board2[x] = false;
            self.in2[x] = false;
        }
        self.touched.clear();
        self.reached1.clear();
        self.board2.clear();
        self.reached2.clear();
        self.incoming.clear();
    }

    fn mark_lines(&mut self, net: &Network<'_>, x: usize, ready: i32) {
        if ready == NEVER {
            return;
        }
        for &(l, p) in net.lines_at(x) {
            let line = &net.lines[l as usize];
            let p = p as usize;
            if !line.board[p] || line.dep(line.count - 1, p) < ready {
                continue;
            }
            let start = &mut self.line_start[l as usize];
            if *start == NONE {
                self.marked_lines.push(l);
                *start = p as u32;
            } else {
                *start = (*start).min(p as u32);
            }
        }
    }

    /// Round 1 (`g == None`, boards at the source) or round 2 at grid speed `g`.
    fn scan(&mut self, net: &Network<'_>, g: Option<usize>, departure: i32) {
        let marked = std::mem::take(&mut self.marked_lines);
        for &l in &marked {
            let line = &net.lines[l as usize];
            let start = std::mem::replace(&mut self.line_start[l as usize], NONE) as usize;
            let mut current: Option<usize> = None;
            for p in start..line.stops.len() {
                let x = line.stops[p] as usize;
                if let Some(i) = current
                    && line.alight[p]
                {
                    let t = line.arr(i, p);
                    match g {
                        None => {
                            if t < self.r1[x] {
                                self.touch(x);
                                self.r1[x] = t;
                                if !self.in1[x] {
                                    self.in1[x] = true;
                                    self.reached1.push(x as u32);
                                }
                            }
                        }
                        Some(g) => {
                            let i2 = x * self.g_count + g;
                            if t < self.r2[i2] {
                                self.touch(x);
                                self.r2[i2] = t;
                                if !self.in2[x] {
                                    self.in2[x] = true;
                                    self.reached2.push(x as u32);
                                }
                            }
                        }
                    }
                }
                if !line.board[p] {
                    continue;
                }
                let ready = match g {
                    None if x == self.source => departure,
                    None => continue,
                    Some(_) if !self.in_board2[x] => continue,
                    Some(g) => self.t1[x * self.g_count + g],
                };
                let Some(j) = line.earliest(p, ready) else {
                    continue;
                };
                if current.is_none_or(|i| j < i) {
                    current = Some(j);
                }
            }
        }
        self.marked_lines = marked;
        self.marked_lines.clear();
    }

    fn add_board2(&mut self, x: usize) {
        if !self.in_board2[x] {
            self.in_board2[x] = true;
            self.board2.push(x as u32);
        }
    }

    fn run(&mut self, ctx: &Ctx<'_, '_>, departure: i32) {
        let net = ctx.net;
        let gc = self.g_count;
        self.reset();
        let source = self.source;
        self.touch(source);
        for g in 0..gc {
            self.t1[source * gc + g] = departure;
        }
        self.mark_lines(net, source, departure);
        self.scan(net, None, departure);
        if self.reached1.is_empty() {
            return;
        }

        // Witness transfers at every grid speed; candidates are collected once.
        for k in 0..self.reached1.len() {
            let x = self.reached1[k] as usize;
            let r = self.r1[x];
            let change = net.change[x].map(|c| r.saturating_add(c as i32));
            for g in 0..gc {
                self.r2[x * gc + g] = r;
                if let Some(t) = change {
                    let slot = &mut self.t1[x * gc + g];
                    *slot = (*slot).min(t);
                }
            }
            if change.is_some() {
                self.add_board2(x);
            }
        }
        for k in 0..self.reached1.len() {
            let x = self.reached1[k] as usize;
            let base = self.r1[x];
            for e in net.footpaths(x) {
                let edge = ctx.edges[e];
                let y = edge.to as usize;
                if edge.floor == NONE || y == x || y == source {
                    continue;
                }
                self.touch(y);
                for g in 0..gc {
                    let t = base.saturating_add(ctx.grid_cost[g][e] as i32);
                    let slot = &mut self.t1[y * gc + g];
                    *slot = (*slot).min(t);
                }
                self.add_board2(y);
                self.incoming.push((y as u32, base, e as u32));
            }
        }
        if self.incoming.is_empty() {
            return;
        }

        // Pessimistic second round and end states per grid speed.
        for g in 0..gc {
            for k in 0..self.board2.len() {
                let x = self.board2[k] as usize;
                self.mark_lines(net, x, self.t1[x * gc + g]);
            }
            for &z in &self.reached2 {
                self.in2[z as usize] = false;
            }
            self.reached2.clear();
            self.scan(net, Some(g), departure);
            for k in 0..self.reached2.len() {
                self.relax(ctx, g, self.reached2[k] as usize);
            }
            for k in 0..self.reached1.len() {
                let x = self.reached1[k] as usize;
                if !self.in2[x] {
                    self.relax(ctx, g, x);
                }
            }
        }
        self.candidates(ctx);
    }

    fn relax(&mut self, ctx: &Ctx<'_, '_>, g: usize, z: usize) {
        let net = ctx.net;
        let gc = self.g_count;
        let base = self.r2[z * gc + g];
        let slot = &mut self.best2e[z * gc + g];
        *slot = (*slot).min(base);
        if let Some(c) = net.change[z] {
            let slot = &mut self.best2t[z * gc + g];
            *slot = (*slot).min(base.saturating_add(c as i32));
        }
        for e in net.footpaths(z) {
            let d = ctx.grid_cost[g][e];
            if d == NONE {
                continue;
            }
            let w = ctx.edges[e].to as usize;
            let t = base.saturating_add(d as i32);
            if t < self.best2t[w * gc + g] {
                self.touch(w);
                self.best2t[w * gc + g] = t;
            }
        }
    }

    fn candidates(&mut self, ctx: &Ctx<'_, '_>) {
        let mut incoming = std::mem::take(&mut self.incoming);
        incoming.sort_unstable_by_key(|&(y, base, e)| {
            let edge = ctx.edges[e as usize];
            (y, base, edge.nominal, edge.floor, e)
        });
        let mut begin = 0;
        while begin < incoming.len() {
            let y = incoming[begin].0 as usize;
            let mut end = begin;
            while end < incoming.len() && incoming[end].0 as usize == y {
                end += 1;
            }
            // Pareto front in (base, nominal, floor): a dominated footpath
            // never catches a trip at a lower speed than its dominator.
            self.front.clear();
            for &(_, base, e) in &incoming[begin..end] {
                let edge = ctx.edges[e as usize];
                let dominated = self.front.iter().any(|&(b, f)| {
                    let other = ctx.edges[f as usize];
                    b <= base && other.nominal <= edge.nominal && other.floor <= edge.floor
                });
                if !dominated {
                    self.front.push((base, e));
                }
            }
            self.boarding_stop(ctx, y);
            begin = end;
        }
        incoming.clear();
        self.incoming = incoming;
    }

    fn boarding_stop(&self, ctx: &Ctx<'_, '_>, y: usize) {
        let net = ctx.net;
        // Trips at or after `free` are caught by the first-trip arrival at
        // `y` plus the same-stop change: no footpath is needed for them.
        let free = match net.change[y] {
            Some(c) if self.r1[y] != NEVER => self.r1[y].saturating_add(c as i32),
            _ => NEVER,
        };
        let earliest = self
            .front
            .iter()
            .map(|&(base, e)| {
                base.saturating_add(ctx.edges[e as usize].cost(ctx.hi).min(i32::MAX as u32) as i32)
            })
            .min()
            .unwrap_or(NEVER);
        if earliest >= free {
            return;
        }
        for &(l, p) in net.lines_at(y) {
            let line = &net.lines[l as usize];
            let p = p as usize;
            if !line.board[p] {
                continue;
            }
            let Some(first) = line.earliest(p, earliest) else {
                continue;
            };
            // Highest speed for which trip k is still the earliest catchable.
            let mut upper = ctx.hi;
            for k in first..line.count {
                let dep = line.dep(k, p);
                if dep >= free {
                    break;
                }
                let mut best: Option<(u32, u32)> = None;
                for &(base, e) in &self.front {
                    let slack = i64::from(dep) - i64::from(base);
                    if let Some(v) = ctx.edges[e as usize].min_speed(slack, ctx.lo, ctx.hi)
                        && best.is_none_or(|(bv, be)| (v, e) < (bv, be))
                    {
                        best = Some((v, e));
                    }
                }
                let Some((s_k, e)) = best else {
                    continue;
                };
                if s_k <= upper {
                    self.credit(ctx, line, p, k, e as usize, s_k, upper);
                }
                if s_k <= ctx.lo {
                    break;
                }
                upper = upper.min(s_k - 1);
            }
        }
    }

    /// Test `[a, upper]` piecewise between grid speeds; credit surviving pieces.
    #[allow(clippy::too_many_arguments)]
    fn credit(
        &self,
        ctx: &Ctx<'_, '_>,
        line: &super::filtra::Line,
        p: usize,
        k: usize,
        e: usize,
        a: u32,
        upper: u32,
    ) {
        let mut low = a;
        loop {
            let g = ctx.grid_index(low);
            let next = ctx.grid.get(g + 1).copied().unwrap_or(u32::MAX);
            let high = upper.min(next.saturating_sub(1)).max(low);
            if !ctx.covered(e, low, high) && self.piece_survives(ctx, line, p, k, g, high) {
                ctx.add(e, low, high);
            }
            if high >= upper {
                break;
            }
            low = high + 1;
        }
    }

    fn piece_survives(
        &self,
        ctx: &Ctx<'_, '_>,
        line: &super::filtra::Line,
        p: usize,
        k: usize,
        g: usize,
        speed: u32,
    ) -> bool {
        (p + 1..line.stops.len())
            .filter(|&q| line.alight[q])
            .any(|q| self.survives(ctx, g, line.stops[q] as usize, line.arr(k, q), speed))
    }

    /// Unbeaten in some end state: strictly earlier than every journey with
    /// at most one trip, no later than every journey with two trips.
    fn survives(&self, ctx: &Ctx<'_, '_>, g: usize, z: usize, t: i32, speed: u32) -> bool {
        let net = ctx.net;
        let gc = self.g_count;
        // Egress at z (strict: only trip arrivals are egress witnesses).
        if t < self.r1[z] && t <= self.best2e[z * gc + g] {
            return true;
        }
        if let Some(c) = net.change[z] {
            let r = t.saturating_add(c as i32);
            if r < self.t1[z * gc + g] && r <= self.best2t[z * gc + g] {
                return true;
            }
        }
        net.footpaths(z).any(|e| {
            let d = ctx.edges[e].cost(speed);
            if d == NONE {
                return false;
            }
            let w = ctx.edges[e].to as usize;
            let r = t.saturating_add(d as i32);
            r < self.t1[w * gc + g] && r <= self.best2t[w * gc + g]
        })
    }
}

/// Annotate every `footpaths_out` entry with the speeds in `[lo, hi]` for
/// which it may be required. `witness_speeds` (clamped to the range, `lo`
/// added) only control how strong the pruning is.
pub fn compute(
    tt: ZeroCopyTimetable<'_>,
    opts: &FiltraOptions,
    lo: u32,
    hi: u32,
    witness_speeds: &[u32],
) -> SpeedRanges {
    assert!(MIN_SPEED_MM_S <= lo && lo <= hi && hi <= MAX_SPEED_MM_S);
    let net = Network::build(tt, opts, lo);
    let locations = tt.coordinates().len();
    let mut edges = Vec::with_capacity(tt.footpaths_out().len());
    for x in 0..locations {
        for path in tt.footpaths_from(LocationIdx(x as u32)) {
            let y = path.target().idx();
            edges.push(Edge {
                to: y as u32,
                nominal: path.seconds(),
                floor: transfer_duration(&tt, x, y, 0).unwrap_or(NONE),
            });
        }
    }
    let mut grid: Vec<u32> = witness_speeds
        .iter()
        .map(|&g| g.clamp(lo, hi))
        .chain([lo])
        .collect();
    grid.sort_unstable();
    grid.dedup();
    let grid_cost = grid
        .iter()
        .map(|&g| edges.iter().map(|e| e.cost(g)).collect())
        .collect();
    let n = edges.len();
    let ctx = Ctx {
        net: &net,
        edges,
        lo,
        hi,
        grid_cost,
        min: (0..n).map(|_| AtomicU16::new(u16::MAX)).collect(),
        max: (0..n).map(|_| AtomicU16::new(0)).collect(),
        grid,
    };
    let from = (opts.from_unix - net.origin) as i32;
    let to = (opts.to_unix - net.origin) as i32;
    let searches = AtomicU64::new(0);
    let done = AtomicUsize::new(0);
    let started = std::time::Instant::now();
    let g_count = ctx.grid.len();
    (0..locations).into_par_iter().for_each_init(
        || Search::new(locations, net.lines.len(), g_count),
        |s, source| {
            let mut departures: Vec<i32> = Vec::new();
            for &(l, p) in net.lines_at(source) {
                let line = &net.lines[l as usize];
                let p = p as usize;
                if !line.board[p] {
                    continue;
                }
                for i in 0..line.count {
                    let t = line.dep(i, p);
                    if t >= from && t < to {
                        departures.push(t);
                    }
                }
            }
            departures.sort_unstable();
            departures.dedup();
            s.source = source;
            for &d in &departures {
                s.run(&ctx, d);
            }
            searches.fetch_add(departures.len() as u64, Ordering::Relaxed);
            let n = done.fetch_add(1, Ordering::Relaxed) + 1;
            if n % 5000 == 0 {
                eprintln!(
                    "FILTRA ranges: {n}/{locations} sources, {} searches, {:.0}s",
                    searches.load(Ordering::Relaxed),
                    started.elapsed().as_secs_f64()
                );
            }
        },
    );
    let max: Vec<u16> = ctx.max.iter().map(|m| m.load(Ordering::Relaxed)).collect();
    let min = ctx
        .min
        .iter()
        .zip(&max)
        .map(|(m, &x)| if x == 0 { 0 } else { m.load(Ordering::Relaxed) })
        .collect();
    SpeedRanges {
        lo,
        hi,
        min,
        max,
        searches: searches.into_inner(),
        trip_instances: net.lines.iter().map(|l| l.count).sum(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_form_minimum_speed_is_exact() {
        for nominal in [0u32, 1, 7, 59, 60, 61, 300, 1234] {
            for floor in [0u32, 30, 120, NONE] {
                let edge = Edge {
                    to: 0,
                    nominal,
                    floor,
                };
                for slack in [-5i64, 0, 1, 29, 30, 60, 119, 120, 500, 4000] {
                    let brute = (300..=10_000).find(|&v| i64::from(edge.cost(v)) <= slack);
                    assert_eq!(
                        edge.min_speed(slack, 300, 10_000),
                        brute,
                        "nominal={nominal} floor={floor} slack={slack}"
                    );
                }
            }
        }
    }

    #[test]
    fn witness_grid_is_geometric_and_starts_at_lo() {
        let grid = default_witness_speeds(500, 2000, 4);
        assert_eq!(grid, vec![500, 707, 1000, 1414]);
        assert_eq!(default_witness_speeds(1200, 1200, 8), vec![1200]);
    }
}
