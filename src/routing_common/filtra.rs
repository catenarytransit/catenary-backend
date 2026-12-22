//! FILTRA: drop intermediate footpaths that no optimal journey needs.
//!
//! Catenary's RAPTOR uses footpaths in the one-hop model: a footpath is only
//! relaxed from a stop reached by a trip (`tmp_`), and leads to a stop where the
//! next trip may be boarded. Access and egress are separate OSR offsets. So a
//! footpath `x -> y` matters only as the middle of `trip -> walk -> trip`.
//!
//! For every source stop and every departure time at it, a two-round search
//! finds candidate journeys `trip, footpath, trip`, and keeps the footpath if
//! the journey is not beaten by a witness in some end state. This is the
//! state-aware variant of the ULTRA/FILTRA shortcut search:
//!
//! * `R(v)`: reached by a trip. May walk one footpath, board, or egress.
//! * `T(v)`: ready at `v` (after a footpath or the same-stop change). May only
//!   board. A walk arrival never dominates a trip arrival.
//!
//! End states of a candidate that arrives at `z` with its second trip:
//! * egress at `z`, compared with trip arrivals at `z` (and, with
//!   `egress_witness`, with walk arrivals: this assumes egress offsets are
//!   closed under footpaths, i.e. `egress(x) <= walk(x, z) + egress(z)`);
//! * ready at `w` (`w == z` after the change time, or one footpath away),
//!   compared with every journey with at most one trip, and no later than every
//!   other journey with two trips.
//!
//! Ties keep the footpath. Transfer durations are the engine's own
//! (`transfer_duration`: walk, station change times and pair rules).
//! Correctness is checked empirically (tests and benchmark parity); there is no
//! completeness proof. The set is computed for the static timetable only, for
//! all modes, and for source departures inside a time window.
use crate::routing_common::nigiri_raptor::transfer_duration;
use crate::routing_common::timetable::{LocationIdx, RouteIdx, ZeroCopyTimetable};
use crate::routing_common::transport_index::TransportIndex;
use rayon::prelude::*;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const DAY: i64 = 86_400;
const NEVER: i32 = i32::MAX;
const NONE: u32 = u32::MAX;

#[derive(Clone, Copy, Debug)]
pub struct FiltraOptions {
    /// Source departures in `[from_unix, to_unix)` are searched.
    pub from_unix: i64,
    pub to_unix: i64,
    /// Trips departing up to this long after `to_unix` are expanded.
    pub horizon_seconds: i64,
    /// Treat walk arrivals as egress witnesses (see module docs).
    pub egress_witness: bool,
}

#[derive(Debug, Default)]
pub struct FiltraResult {
    /// One flag per entry of `footpaths_out`.
    pub keep: Vec<bool>,
    pub searches: u64,
    pub trip_instances: usize,
}

impl FiltraResult {
    pub fn kept(&self) -> usize {
        self.keep.iter().filter(|&&k| k).count()
    }
}

/// One FIFO transport chain, expanded to concrete vehicle instances.
pub(super) struct Line {
    pub(super) stops: Vec<u32>,
    pub(super) board: Vec<bool>,
    pub(super) alight: Vec<bool>,
    /// Events per instance: `[dep 0, arr 1, dep 1, ..., arr n-1]`.
    pub(super) width: usize,
    /// Instance-major, seconds relative to `Network::origin`, sorted by
    /// departure (FIFO within a chain).
    pub(super) times: Vec<i32>,
    pub(super) count: usize,
}

impl Line {
    pub(super) fn dep(&self, instance: usize, pos: usize) -> i32 {
        self.times[instance * self.width + 2 * pos]
    }
    pub(super) fn arr(&self, instance: usize, pos: usize) -> i32 {
        self.times[instance * self.width + 2 * pos - 1]
    }
    /// Earliest instance departing `pos` at or after `t`.
    pub(super) fn earliest(&self, pos: usize, t: i32) -> Option<usize> {
        let (mut lo, mut hi) = (0, self.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.dep(mid, pos) < t {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        (lo < self.count).then_some(lo)
    }
}

pub(super) struct Network<'a> {
    pub(super) tt: ZeroCopyTimetable<'a>,
    pub(super) origin: i64,
    pub(super) speed_mm_s: u32,
    pub(super) lines: Vec<Line>,
    /// CSR: location -> (line, position).
    pub(super) at_offsets: Vec<u32>,
    pub(super) at: Vec<(u32, u32)>,
    /// Same-stop change time, or `None` if prohibited.
    pub(super) change: Vec<Option<u32>>,
    pub(super) fp_offsets: Vec<u32>,
    /// Per footpath: (target, effective duration or NONE if prohibited).
    pub(super) fp: Vec<(u32, u32)>,
}

impl<'a> Network<'a> {
    pub(super) fn build(tt: ZeroCopyTimetable<'a>, opts: &FiltraOptions, speed_mm_s: u32) -> Self {
        let base = i64::from(tt.header().first_utc_day) * DAY;
        let origin = opts.from_unix - DAY;
        let latest = opts.to_unix + opts.horizon_seconds;
        let index = TransportIndex::build(&tt);
        let mut lines = Vec::new();
        for r in 0..tt.route_transport_ranges().len() {
            let route = RouteIdx(r as u32);
            let packed = tt.stops_on(route);
            if packed.len() < 2 {
                continue;
            }
            let n = packed.len();
            for chain in index.chains(route) {
                let mut instances: Vec<Vec<i32>> = Vec::new();
                for col in 0..chain.transports.len() {
                    let transport = chain.transports[col];
                    let Some(events) = tt.events_for_transport(transport) else {
                        continue;
                    };
                    if events.len() != 2 * n - 2 {
                        continue;
                    }
                    let first = i64::from(chain.first_departures[col]);
                    let calendar = &tt.bitfields()[chain.calendars[col].idx()];
                    let span = i64::from(events.last().unwrap().seconds());
                    for day in 0..tt.header().day_count as usize {
                        if !calendar.test(day) {
                            continue;
                        }
                        let start = base + day as i64 * DAY + first;
                        if start > latest || start + span < opts.from_unix {
                            continue;
                        }
                        instances.push(
                            events
                                .iter()
                                .map(|e| (start + i64::from(e.seconds()) - origin) as i32)
                                .collect(),
                        );
                    }
                }
                if instances.is_empty() {
                    continue;
                }
                instances.sort();
                lines.push(Line {
                    stops: packed.iter().map(|s| s.location().0).collect(),
                    board: packed
                        .iter()
                        .enumerate()
                        .map(|(p, s)| s.outbound() && p + 1 < n)
                        .collect(),
                    alight: packed
                        .iter()
                        .enumerate()
                        .map(|(p, s)| s.inbound() && p > 0)
                        .collect(),
                    width: 2 * n - 2,
                    count: instances.len(),
                    times: instances.concat(),
                });
            }
        }
        let locations = tt.coordinates().len();
        let mut counts = vec![0u32; locations + 1];
        for line in &lines {
            for &s in &line.stops {
                counts[s as usize + 1] += 1;
            }
        }
        for i in 0..locations {
            counts[i + 1] += counts[i];
        }
        let mut fill = counts.clone();
        let mut at = vec![(0, 0); counts[locations] as usize];
        for (l, line) in lines.iter().enumerate() {
            for (p, &s) in line.stops.iter().enumerate() {
                at[fill[s as usize] as usize] = (l as u32, p as u32);
                fill[s as usize] += 1;
            }
        }
        let change = (0..locations)
            .map(|x| transfer_duration(&tt, x, x, 0))
            .collect();
        let mut fp_offsets = Vec::with_capacity(locations + 1);
        let mut fp = Vec::with_capacity(tt.footpaths_out().len());
        fp_offsets.push(0);
        for x in 0..locations {
            for path in tt.footpaths_from(LocationIdx(x as u32)) {
                let y = path.target().idx();
                let walk = crate::routing_common::pruning_experiment::walk_seconds_at(path.seconds(), speed_mm_s);
                let d = transfer_duration(&tt, x, y, walk).unwrap_or(NONE);
                fp.push((y as u32, d));
            }
            fp_offsets.push(fp.len() as u32);
        }
        Self {
            tt,
            origin,
            speed_mm_s,
            lines,
            at_offsets: counts,
            at,
            change,
            fp_offsets,
            fp,
        }
    }

    pub(super) fn lines_at(&self, x: usize) -> &[(u32, u32)] {
        &self.at[self.at_offsets[x] as usize..self.at_offsets[x + 1] as usize]
    }
    pub(super) fn footpaths(&self, x: usize) -> std::ops::Range<usize> {
        self.fp_offsets[x] as usize..self.fp_offsets[x + 1] as usize
    }
}

#[derive(Clone, Copy)]
struct Tied {
    key: u32,
    value: u32,
    time: i32,
}

struct Search {
    source: usize,
    r1: Vec<i32>,
    t1: Vec<i32>,
    /// Earliest walk-or-trip arrival with one trip (egress witness).
    e1: Vec<i32>,
    r2: Vec<i32>,
    best2t: Vec<i32>,
    best2e: Vec<i32>,
    /// Footpath index realising `t1`, or NONE for a witness.
    origin: Vec<u32>,
    parent: Vec<u32>,
    emitted: Vec<bool>,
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
    tied_origins: Vec<Tied>,
    tied_parents: Vec<Tied>,
    pending: Vec<u32>,
    keep: Vec<u32>,
}

impl Search {
    fn new(locations: usize, lines: usize) -> Self {
        Self {
            source: 0,
            r1: vec![NEVER; locations],
            t1: vec![NEVER; locations],
            e1: vec![NEVER; locations],
            r2: vec![NEVER; locations],
            best2t: vec![NEVER; locations],
            best2e: vec![NEVER; locations],
            origin: vec![NONE; locations],
            parent: vec![NONE; locations],
            emitted: vec![false; locations],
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
            tied_origins: Vec::new(),
            tied_parents: Vec::new(),
            pending: Vec::new(),
            keep: Vec::new(),
        }
    }

    fn touch(&mut self, x: usize) {
        if !self.touched_flag[x] {
            self.touched_flag[x] = true;
            self.touched.push(x as u32);
        }
    }

    fn reset(&mut self) {
        for &x in &self.touched {
            let x = x as usize;
            self.r1[x] = NEVER;
            self.t1[x] = NEVER;
            self.e1[x] = NEVER;
            self.r2[x] = NEVER;
            self.best2t[x] = NEVER;
            self.best2e[x] = NEVER;
            self.origin[x] = NONE;
            self.parent[x] = NONE;
            self.emitted[x] = false;
            self.touched_flag[x] = false;
            self.in1[x] = false;
            self.in_board2[x] = false;
            self.in2[x] = false;
        }
        self.touched.clear();
        self.reached1.clear();
        self.board2.clear();
        self.reached2.clear();
        self.tied_origins.clear();
        self.tied_parents.clear();
    }

    fn mark_lines(&mut self, net: &Network<'_>, x: usize, ready: i32) {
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

    fn can_board(&self, round: u8, x: usize) -> bool {
        if round == 1 {
            x == self.source
        } else {
            self.in_board2[x]
        }
    }

    fn scan(&mut self, net: &Network<'_>, round: u8) {
        let marked = std::mem::take(&mut self.marked_lines);
        for &l in &marked {
            let line = &net.lines[l as usize];
            let start = std::mem::replace(&mut self.line_start[l as usize], NONE) as usize;
            let mut current: Option<usize> = None;
            let mut parent_pos = start;
            self.pending.clear();
            for p in start..line.stops.len() {
                let x = line.stops[p] as usize;
                if let Some(i) = current
                    && line.alight[p]
                {
                    let t = line.arr(i, p);
                    if round == 1 {
                        if t < self.r1[x] {
                            self.touch(x);
                            self.r1[x] = t;
                            if !self.in1[x] {
                                self.in1[x] = true;
                                self.reached1.push(x as u32);
                            }
                        }
                    } else {
                        let boarding = line.stops[parent_pos];
                        let candidate = self.origin[boarding as usize] != NONE;
                        if t < self.r2[x] {
                            self.touch(x);
                            self.r2[x] = t;
                            self.parent[x] = if candidate { boarding } else { NONE };
                            if !self.in2[x] {
                                self.in2[x] = true;
                                self.reached2.push(x as u32);
                            }
                        } else if t == self.r2[x] && t < self.r1[x] && candidate {
                            if self.parent[x] == NONE {
                                self.parent[x] = boarding;
                            } else if self.parent[x] != boarding {
                                self.tied_parents.push(Tied {
                                    key: x as u32,
                                    value: boarding,
                                    time: t,
                                });
                            }
                        }
                        if t == self.r2[x] && t < self.r1[x] {
                            for k in 0..self.pending.len() {
                                let other = self.pending[k];
                                if other != self.parent[x] {
                                    self.tied_parents.push(Tied {
                                        key: x as u32,
                                        value: other,
                                        time: t,
                                    });
                                }
                            }
                        }
                    }
                }
                if !line.board[p] || !self.can_board(round, x) {
                    continue;
                }
                let ready = self.t1[x];
                let Some(j) = line.earliest(p, ready) else {
                    continue;
                };
                match current {
                    None => {
                        current = Some(j);
                        parent_pos = p;
                    }
                    Some(i) if j < i => {
                        current = Some(j);
                        parent_pos = p;
                        self.pending.clear();
                    }
                    Some(i) if j == i && round == 2 && self.origin[x] != NONE => {
                        // Same vehicle also boardable here: prefer a candidate
                        // boarding stop, remember further candidates (ties).
                        if self.origin[line.stops[parent_pos] as usize] == NONE {
                            parent_pos = p;
                        } else {
                            self.pending.push(x as u32);
                        }
                    }
                    _ => {}
                }
            }
        }
        self.marked_lines = marked;
        self.marked_lines.clear();
    }

    fn run(&mut self, net: &Network<'_>, departure: i32, egress_witness: bool, emit: bool) {
        self.reset();
        let source = self.source;
        self.touch(source);
        self.t1[source] = departure;

        self.mark_lines(net, source, departure);
        self.scan(net, 1);
        if self.reached1.is_empty() {
            return;
        }

        // Transfers after the first trip: same-stop change, then footpaths.
        for k in 0..self.reached1.len() {
            let x = self.reached1[k] as usize;
            self.r2[x] = self.r1[x];
            self.e1[x] = self.e1[x].min(self.r1[x]);
            if let Some(c) = net.change[x] {
                let t = self.r1[x].saturating_add(c as i32);
                if t < self.t1[x] {
                    self.t1[x] = t;
                    self.origin[x] = NONE;
                    self.add_board2(x);
                }
            }
        }
        for k in 0..self.reached1.len() {
            let x = self.reached1[k] as usize;
            let base = self.r1[x];
            for e in net.footpaths(x) {
                let (y, d) = net.fp[e];
                let y = y as usize;
                if d == NONE || y == x {
                    continue;
                }
                let t = base.saturating_add(d as i32);
                if egress_witness {
                    let walk = crate::routing_common::pruning_experiment::walk_seconds_at(net.tt.footpaths_out()[e].seconds(), net.speed_mm_s) as i32;
                    let w = base.saturating_add(walk);
                    if w < self.e1[y] {
                        self.touch(y);
                        self.e1[y] = w;
                    }
                }
                if t < self.t1[y] {
                    self.touch(y);
                    self.t1[y] = t;
                    self.origin[y] = e as u32;
                    self.add_board2(y);
                } else if t == self.t1[y] && y != source {
                    if self.origin[y] == NONE {
                        self.origin[y] = e as u32;
                        self.add_board2(y);
                    } else {
                        self.tied_origins.push(Tied {
                            key: y as u32,
                            value: e as u32,
                            time: t,
                        });
                    }
                }
            }
        }
        if emit && !self.board2.iter().any(|&x| self.origin[x as usize] != NONE) {
            return;
        }

        for k in 0..self.board2.len() {
            let x = self.board2[k] as usize;
            self.mark_lines(net, x, self.t1[x]);
        }
        self.scan(net, 2);
        if emit && !self
            .reached2
            .iter()
            .any(|&z| self.parent[z as usize] != NONE)
        {
            return;
        }
        self.final_phase(net, egress_witness, emit);
    }

    fn add_board2(&mut self, x: usize) {
        if !self.in_board2[x] {
            self.in_board2[x] = true;
            self.board2.push(x as u32);
        }
    }

    fn final_phase(&mut self, net: &Network<'_>, egress_witness: bool, emit: bool) {
        // Best end states over all journeys with at most two trips.
        let relax = |s: &mut Self, z: usize| {
            let base = s.r2[z];
            if base < s.best2e[z] {
                s.best2e[z] = base;
            }
            if let Some(c) = net.change[z] {
                let t = base.saturating_add(c as i32);
                if t < s.best2t[z] {
                    s.best2t[z] = t;
                }
            }
            for e in net.footpaths(z) {
                let (w, d) = net.fp[e];
                let w = w as usize;
                if d == NONE {
                    continue;
                }
                let t = base.saturating_add(d as i32);
                if t < s.best2t[w] {
                    s.touch(w);
                    s.best2t[w] = t;
                }
                if egress_witness {
                    let walk = base.saturating_add(crate::routing_common::pruning_experiment::walk_seconds_at(net.tt.footpaths_out()[e].seconds(), net.speed_mm_s) as i32);
                    if walk < s.best2e[w] {
                        s.touch(w);
                        s.best2e[w] = walk;
                    }
                }
            }
        };
        for k in 0..self.reached2.len() {
            relax(self, self.reached2[k] as usize);
        }
        for k in 0..self.reached1.len() {
            let x = self.reached1[k] as usize;
            if !self.in2[x] {
                relax(self, x);
            }
        }
        if !emit {return;}
        self.tied_origins.sort_unstable_by_key(|t| t.key);
        self.tied_parents.sort_unstable_by_key(|t| t.key);
        for k in 0..self.reached2.len() {
            let z = self.reached2[k] as usize;
            if self.parent[z] == NONE || self.all_parents_emitted(z) {
                continue;
            }
            if self.survives(net, z) {
                self.emit_parents(z);
            }
        }
    }

    fn ties(list: &[Tied], key: u32) -> impl Iterator<Item = &Tied> {
        let start = list.partition_point(|t| t.key < key);
        list[start..].iter().take_while(move |t| t.key == key)
    }

    fn all_parents_emitted(&self, z: usize) -> bool {
        self.emitted[self.parent[z] as usize]
            && Self::ties(&self.tied_parents, z as u32)
                .all(|t| t.time != self.r2[z] || self.emitted[t.value as usize])
    }

    fn survives(&self, net: &Network<'_>, z: usize) -> bool {
        let base = self.r2[z];
        // Egress at z.
        if base < self.e1[z] && base <= self.best2e[z] {
            return true;
        }
        // Ready at z after the change time, or one footpath away.
        if let Some(c) = net.change[z] {
            let t = base.saturating_add(c as i32);
            if t < self.t1[z] && t <= self.best2t[z] {
                return true;
            }
        }
        net.footpaths(z).any(|e| {
            let (w, d) = net.fp[e];
            let w = w as usize;
            if d == NONE {
                return false;
            }
            let t = base.saturating_add(d as i32);
            t < self.t1[w] && t <= self.best2t[w]
        })
    }

    fn emit_parents(&mut self, z: usize) {
        self.emit_boarding(self.parent[z] as usize);
        let time = self.r2[z];
        let start = self.tied_parents.partition_point(|t| t.key < z as u32);
        let mut k = start;
        while k < self.tied_parents.len() && self.tied_parents[k].key == z as u32 {
            let t = self.tied_parents[k];
            if t.time == time {
                self.emit_boarding(t.value as usize);
            }
            k += 1;
        }
    }

    fn emit_boarding(&mut self, b: usize) {
        if self.emitted[b] {
            return;
        }
        self.emitted[b] = true;
        if self.origin[b] != NONE {
            self.keep.push(self.origin[b]);
        }
        let time = self.t1[b];
        let start = self.tied_origins.partition_point(|t| t.key < b as u32);
        let mut k = start;
        while k < self.tied_origins.len() && self.tied_origins[k].key == b as u32 {
            if self.tied_origins[k].time == time {
                self.keep.push(self.tied_origins[k].value);
            }
            k += 1;
        }
    }
}

/// Conservative envelope of exact-speed FILTRA. For a fixed source departure,
/// first-trip arrivals are independent of walking speed. The slow-endpoint
/// search gives feasible (upper) bounds on the exact ready and end-state
/// times at EVERY faster speed; the fast endpoint gives lower bounds on
/// candidate arrival times. Do not use an endpoint's winning mask as a
/// certificate: a candidate may become optimal only inside the interval.
///
/// If an exact search emits an edge, its ready time at the boarding stop
/// equals the earliest ready label there. Its fastest possible ready time
/// cannot exceed the slow search's ready label. Its second trip is no
/// earlier than the earliest boardable instance in its FIFO chain at the
/// fast bound. Finally, the emitted arrival must survive at least one
/// strict one-trip and weak two-trip comparison. Testing optimistic
/// candidate times against pessimistic witness times can only retain
/// additional candidates. Ties and uncertain states are retained.
/// This bounds the existing strict-egress algorithm, not a new proof
/// of that algorithm's overall completeness.
struct IntervalScratch {
    ready: Vec<i32>,
    viable: Vec<bool>,
    boarding: Vec<usize>,
    candidates: Vec<(u32,usize)>,
    threshold: Vec<i64>,
    threshold_touched: Vec<usize>,
}
impl IntervalScratch {
    fn new(n:usize)->Self {
        Self { ready:vec![NEVER;n], viable:vec![false;n], boarding:Vec::new(),
            candidates:Vec::new(), threshold:vec![i64::MIN;n], threshold_touched:Vec::new() }
    }
    /// Latest optimistic arrival at z which could survive any exact end-state
    /// comparison. NEVER is an unknown witness: it cannot justify removal.
    fn threshold(&mut self, slow:&Search, net:&Network<'_>, fast:&[u32], z:usize)->i64 {
        if self.threshold[z]!=i64::MIN { return self.threshold[z]; }
        let bound=|one:i32,two:i32| (i64::from(one)-1).min(i64::from(two));
        let mut latest=bound(slow.e1[z],slow.best2e[z]);
        if let Some(c)=net.change[z] {
            latest=latest.max(bound(slow.t1[z],slow.best2t[z])-i64::from(c));
        }
        for e in net.footpaths(z) {
            let d=fast[e];
            if d==NONE {continue;}
            let w=net.fp[e].0 as usize;
            latest=latest.max(bound(slow.t1[w],slow.best2t[w])-i64::from(d));
        }
        self.threshold[z]=latest;
        self.threshold_touched.push(z);
        latest
    }
    fn run(&mut self, slow:&mut Search, net:&Network<'_>, fast:&[u32], departure:i32,
        keep:&[AtomicU64]) {
        slow.run(net,departure,false,false);
        // The exact slow mask is not the interval result. Only its feasible
        // labels are used. A missing end-state label is conservative.
        slow.keep.clear();
        for &x in &slow.reached1 {
            let x=x as usize;
            for e in net.footpaths(x) {
                // The union is monotone. A globally retained edge needs no
                // further candidate proof; remaining candidates keep their
                // own optimistic readiness even if that edge is skipped.
                if keep[e/64].load(Ordering::Relaxed)&(1 << (e%64))!=0 {continue;}
                let y=net.fp[e].0 as usize;
                let d=fast[e];
                if d==NONE || y==x {continue;}
                let ready=slow.r1[x].saturating_add(d.min(i32::MAX as u32) as i32);
                if ready==NEVER || ready>slow.t1[y] {continue;}
                if self.ready[y]==NEVER {self.boarding.push(y);}
                self.ready[y]=self.ready[y].min(ready);
                self.candidates.push((e as u32,y));
            }
        }
        // Group by boarding stop, but consider every occurrence and every
        // FIFO chain (including repeated stops and overnight instances).
        // A fast-only best parent is insufficient: another parent can win
        // at an intermediate speed.
        for i in 0..self.boarding.len() {
            let y=self.boarding[i];
            let ready=self.ready[y];
            'lines: for &(l,p) in net.lines_at(y) {
                let line=&net.lines[l as usize];
                let p=p as usize;
                if !line.board[p] {continue;}
                let Some(j)=line.earliest(p,ready) else {continue;};
                for q in p+1..line.stops.len() {
                    if !line.alight[q] {continue;}
                    let z=line.stops[q] as usize;
                    let arrival=i64::from(line.arr(j,q));
                    if arrival<=self.threshold(slow,net,fast,z) {
                        self.viable[y]=true;
                        break 'lines;
                    }
                }
            }
        }
        for (e,y) in self.candidates.drain(..) {
            if self.viable[y] {
                keep[e as usize/64].fetch_or(1 << (e%64),Ordering::Relaxed);
            }
        }
        for y in self.boarding.drain(..) {self.ready[y]=NEVER;self.viable[y]=false;}
        for z in self.threshold_touched.drain(..) {self.threshold[z]=i64::MIN;}
    }
}

fn effective_costs(net:&Network<'_>,speed:u32)->Vec<u32> {
    let mut result=Vec::with_capacity(net.fp.len());
    for x in 0..net.tt.coordinates().len() {
        for e in net.footpaths(x) {
            let walk=crate::routing_common::pruning_experiment::walk_seconds_at(net.tt.footpaths_out()[e].seconds(),speed);
            result.push(transfer_duration(&net.tt,x,net.fp[e].0 as usize,walk).unwrap_or(NONE));
        }
    }
    result
}

/// Compute which `footpaths_out` entries are needed (see module docs).
pub fn compute(tt: ZeroCopyTimetable<'_>, opts: &FiltraOptions) -> FiltraResult {
    compute_at_speed(tt, opts, 1200)
}

/// Original two-round search, with exact integer query transfer costs.
pub(crate) fn compute_at_speed(tt: ZeroCopyTimetable<'_>, opts: &FiltraOptions, speed_mm_s: u32) -> FiltraResult {
    compute_interval(tt, opts, speed_mm_s, speed_mm_s)
}

/// Inclusive integer-mm/s certificate. Singleton intervals use the
/// original exact algorithm; wider intervals conservatively bound it.
pub(crate) fn compute_interval(tt: ZeroCopyTimetable<'_>, opts: &FiltraOptions, lo:u32, hi:u32)->FiltraResult {
    assert!(300<=lo && lo<=hi && hi<=10_000);
    assert!(lo==hi || !opts.egress_witness,"interval FILTRA requires strict egress");
    let net = Network::build(tt, opts, lo);
    let fast=(lo!=hi).then(||effective_costs(&net,hi));
    let locations = tt.coordinates().len();
    let from = (opts.from_unix - net.origin) as i32;
    let to = (opts.to_unix - net.origin) as i32;
    let keep: Vec<AtomicU64> = (0..tt.footpaths_out().len().div_ceil(64))
        .map(|_| AtomicU64::new(0))
        .collect();
    let searches = AtomicU64::new(0);
    let done = AtomicUsize::new(0);
    let started = std::time::Instant::now();
    // One reusable scratch arena per worker, rather than per Rayon split.
    // Dynamic batches balance dense hubs against empty sources without
    // multiplying scratch memory. The network and union bitset are shared.
    let available = std::thread::available_parallelism().map_or(1, |n| n.get());
    let workers = std::env::var("FILTRA_THREADS").ok()
        .and_then(|s| s.parse::<usize>().ok()).filter(|&n| n > 0)
        .unwrap_or(available.min(8)).min(available).max(1);
    let next = AtomicUsize::new(0);
    let pool = rayon::ThreadPoolBuilder::new().num_threads(workers).build()
        .expect("FILTRA worker pool");
    eprintln!("FILTRA: {workers} workers, 16-source dynamic batches");
    pool.install(|| (0..workers).into_par_iter().for_each(|_| {
        let mut s = Search::new(locations, net.lines.len());
        let mut interval=fast.as_ref().map(|_|IntervalScratch::new(locations));
        loop {
            let first = next.fetch_add(16, Ordering::Relaxed);
            if first >= locations { break; }
            for source in first..(first+16).min(locations) {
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
                if let (Some(interval),Some(fast))=(&mut interval,&fast) {
                    interval.run(&mut s,&net,fast,d,&keep);
                } else {
                    s.run(&net,d,opts.egress_witness,true);
                }
            }
            searches.fetch_add(departures.len() as u64, Ordering::Relaxed);
            for e in s.keep.drain(..) {
                keep[e as usize / 64].fetch_or(1 << (e % 64), Ordering::Relaxed);
            }
            let n = done.fetch_add(1, Ordering::Relaxed) + 1;
            if n % 5000 == 0 {
                eprintln!(
                    "FILTRA: {n}/{locations} sources, {} searches, {:.0}s",
                    searches.load(Ordering::Relaxed),
                    started.elapsed().as_secs_f64()
                );
            }
            }
        }
    }));
    let total = tt.footpaths_out().len();
    FiltraResult {
        keep: (0..total)
            .map(|e| keep[e / 64].load(Ordering::Relaxed) & (1 << (e % 64)) != 0)
            .collect(),
        searches: searches.into_inner(),
        trip_instances: net.lines.iter().map(|l| l.count).sum(),
    }
}

/// Rewrite the footpath columns of an encoded timetable in place, keeping only
/// `keep`-flagged `footpaths_out` entries and their `footpaths_in` mirrors.
/// The column layout is unchanged; the sections just get shorter.
pub fn rewrite_footpaths(bytes: &mut [u8], keep: &[bool]) -> anyhow::Result<(usize, usize)> {
    use crate::routing_common::timetable::{PackedFootpath, TimetableHeader};
    use std::collections::HashSet;
    let tt = ZeroCopyTimetable::new(bytes)?;
    anyhow::ensure!(
        keep.len() == tt.footpaths_out().len(),
        "keep length mismatch"
    );
    let locations = tt.coordinates().len();
    let mut kept_pairs = HashSet::new();
    let mut out_offsets = vec![0u32];
    let mut out = Vec::new();
    let mut e = 0;
    for x in 0..locations {
        for path in tt.footpaths_from(LocationIdx(x as u32)) {
            if keep[e] {
                out.push(*path);
                kept_pairs.insert((x as u32, path.target().0, path.seconds()));
            }
            e += 1;
        }
        out_offsets.push(out.len() as u32);
    }
    let mut in_offsets = vec![0u32];
    let mut inbound: Vec<PackedFootpath> = Vec::new();
    for y in 0..locations {
        for path in tt.footpaths_to(LocationIdx(y as u32)) {
            if kept_pairs.contains(&(path.target().0, y as u32, path.seconds())) {
                inbound.push(*path);
            }
        }
        in_offsets.push(inbound.len() as u32);
    }
    anyhow::ensure!(
        inbound.len() == out.len(),
        "footpaths_in does not mirror footpaths_out"
    );
    let mut header: TimetableHeader = tt.header();
    fn put<T: bytemuck::Pod>(
        bytes: &mut [u8],
        section: &mut crate::routing_common::timetable::Section,
        values: &[T],
    ) {
        assert!(values.len() as u64 <= section.count);
        let at = section.offset as usize;
        let len = std::mem::size_of_val(values);
        let old = section.count as usize * std::mem::size_of::<T>();
        bytes[at..at + len].copy_from_slice(bytemuck::cast_slice(values));
        bytes[at + len..at + old].fill(0);
        section.count = values.len() as u64;
    }
    put(bytes, &mut header.footpaths_out_offsets, &out_offsets);
    put(bytes, &mut header.footpaths_out, &out);
    put(bytes, &mut header.footpaths_in_offsets, &in_offsets);
    put(bytes, &mut header.footpaths_in, &inbound);
    bytes[..std::mem::size_of::<TimetableHeader>()].copy_from_slice(bytemuck::bytes_of(&header));
    ZeroCopyTimetable::new(bytes)?;
    Ok((keep.len(), out.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_common::pong::route_pong_with_stats_precomputed;
    use crate::routing_common::profile_compact::LowerBoundTopology;
    use crate::routing_common::profile_search::ProfileOptions;
    use crate::routing_common::raptor_query::{Query, WalkingEndpoint};
    use crate::routing_common::timetable::*;
    use std::collections::BTreeSet;

    const BASE_DAY: i32 = 20_000;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % n
        }
    }

    /// Random network: overlapping routes, two service days, overnight trips,
    /// random change times, footpaths and a few pair rules.
    fn network(seed: u64, locations: usize, routes: usize) -> TimetableOwned {
        let mut rng = Rng(seed);
        let mut tt = TimetableOwned::empty(BASE_DAY, 2);
        tt.add_source("test", "filtra", "attempt").unwrap();
        let mut lines = Vec::new();
        for _ in 0..routes {
            let len = 3 + rng.next(5) as usize;
            let mut stops = Vec::new();
            while stops.len() < len {
                let s = rng.next(locations as u64) as u32;
                if !stops.contains(&s) {
                    stops.push(s);
                }
            }
            lines.push(stops);
        }
        let mut serving = vec![Vec::new(); locations];
        for (r, stops) in lines.iter().enumerate() {
            for &s in stops {
                serving[s as usize].push(RouteIdx(r as u32));
            }
        }
        let mut out = vec![Vec::new(); locations];
        for x in 0..locations {
            for _ in 0..rng.next(6) {
                let y = rng.next(locations as u64) as usize;
                if y != x && !out[x].iter().any(|&(t, _)| t == y) {
                    out[x].push((y, 30 + rng.next(600) as u32));
                }
            }
            out[x].sort_by_key(|&(t, s)| (s, t));
        }
        let mut inbound = vec![Vec::new(); locations];
        for (x, paths) in out.iter().enumerate() {
            for &(y, s) in paths {
                inbound[y].push((x, s));
            }
        }
        for paths in &mut inbound {
            paths.sort_by_key(|&(t, s)| (s, t));
        }
        for x in 0..locations {
            tt.coordinates.push(Default::default());
            tt.location_id.push(Default::default());
            tt.location_name.push(Default::default());
            tt.location_source.push(SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(1);
            tt.location_transfer_seconds.push(rng.next(150) as u32);
            tt.location_routes.extend(serving[x].iter().copied());
            tt.location_routes_offsets
                .push(tt.location_routes.len() as u32);
            for &(y, s) in &out[x] {
                tt.footpaths_out
                    .push(PackedFootpath::new(LocationIdx(y as u32), s).unwrap());
            }
            tt.footpaths_out_offsets.push(tt.footpaths_out.len() as u32);
            for &(y, s) in &inbound[x] {
                tt.footpaths_in
                    .push(PackedFootpath::new(LocationIdx(y as u32), s).unwrap());
            }
            tt.footpaths_in_offsets.push(tt.footpaths_in.len() as u32);
        }
        for _ in 0..3 {
            let from = rng.next(locations as u64) as u32;
            let to = rng.next(locations as u64) as u32;
            tt.station_transfer_rules.push(StationTransferRule {
                from: LocationIdx(from),
                to: LocationIdx(to),
                min_seconds: 60 + rng.next(400) as u32,
                flags: (rng.next(4) == 0) as u32,
            });
        }
        tt.station_transfer_rules
            .sort_by_key(|r| (r.from.0, r.to.0));
        tt.station_transfer_rules
            .dedup_by_key(|r| (r.from.0, r.to.0));
        let mut transport = 0u32;
        for (r, stops) in lines.iter().enumerate() {
            for (p, &s) in stops.iter().enumerate() {
                tt.route_stops.push(
                    PackedStop::new(
                        LocationIdx(s),
                        p == 0 || rng.next(9) != 0,
                        rng.next(9) != 0,
                        true,
                        true,
                    )
                    .unwrap(),
                );
            }
            tt.route_stop_offsets.push(tt.route_stops.len() as u32);
            let trips = 2 + rng.next(6) as u32;
            tt.route_transport_ranges.push(Range {
                from: transport,
                to: transport + trips,
            });
            tt.route_clasz.push(2);
            tt.route_section_clasz_offsets.push(0);
            tt.section_flag_offsets.push(0);
            let mut union = TrafficDays::default();
            let mut start = 5 * 3600 + rng.next(4 * 3600) as u32;
            for _ in 0..trips {
                let mut events = vec![0u32];
                let mut t = 0;
                for p in 1..stops.len() {
                    t += 60 + rng.next(900) as u32;
                    events.push(t);
                    if p + 1 < stops.len() {
                        t += rng.next(60) as u32;
                        events.push(t);
                    }
                }
                tt.timing_profile_events
                    .extend(events.iter().map(|&e| Delta::from_seconds(e).unwrap()));
                tt.timing_profile_offsets
                    .push(tt.timing_profile_events.len() as u32);
                tt.transport_timing_profile
                    .push(TimingProfileIdx(transport));
                tt.transport_first_dep_offset
                    .push(Delta::from_seconds(start).unwrap());
                tt.transport_route.push(RouteIdx(r as u32));
                tt.transport_initial_day_offset.push(0);
                tt.transport_to_trip_section_offsets.push(0);
                let mut calendar = TrafficDays::default();
                match rng.next(3) {
                    0 => calendar.set(0, true).unwrap(),
                    1 => calendar.set(1, true).unwrap(),
                    _ => {
                        calendar.set(0, true).unwrap();
                        calendar.set(1, true).unwrap();
                    }
                }
                union.or_assign(&calendar);
                tt.transport_traffic_days
                    .push(BitfieldIdx(tt.bitfields.len() as u32));
                tt.bitfields.push(calendar);
                transport += 1;
                start += 300 + rng.next(5400) as u32;
                start = start.min(25 * 3600);
            }
            tt.route_traffic_days
                .push(BitfieldIdx(tt.bitfields.len() as u32));
            tt.bitfields.push(union);
        }
        tt
    }

    /// Shortest multi-hop walk from every stop to `target` (an egress set
    /// closed under footpaths).
    fn closed_egress(tt: &ZeroCopyTimetable<'_>, target: usize) -> Vec<WalkingEndpoint> {
        let n = tt.coordinates().len();
        let mut dist = vec![u32::MAX; n];
        dist[target] = 0;
        let mut heap = std::collections::BinaryHeap::new();
        heap.push(std::cmp::Reverse((0u32, target)));
        while let Some(std::cmp::Reverse((d, y))) = heap.pop() {
            if d > dist[y] {
                continue;
            }
            for path in tt.footpaths_to(LocationIdx(y as u32)) {
                let x = path.target().idx();
                let nd = d + path.seconds();
                if nd < dist[x] {
                    dist[x] = nd;
                    heap.push(std::cmp::Reverse((nd, x)));
                }
            }
        }
        (0..n)
            .filter(|&x| dist[x] != u32::MAX)
            .map(|x| WalkingEndpoint {
                stop: LocationIdx(x as u32),
                seconds: dist[x],
            })
            .collect()
    }

    fn frontier(
        tt: &ZeroCopyTimetable<'_>,
        topology: &LowerBoundTopology,
        q: &Query,
        arrive_by: bool,
    ) -> BTreeSet<(i64, i64, usize)> {
        let options = ProfileOptions {
            search_window_seconds: 2 * 3600,
            min_itineraries: 1,
            timeout_seconds: 60,
            ..ProfileOptions::default()
        };
        route_pong_with_stats_precomputed(tt, q, options, arrive_by, Some(topology))
            .unwrap()
            .0
            .iter()
            .filter(|j| j.boardings > 0)
            .map(|j| {
                (
                    j.departure_unix_seconds,
                    j.arrival_unix_seconds,
                    j.boardings,
                )
            })
            .collect()
    }

    fn check(egress_witness: bool) {
        let base = i64::from(BASE_DAY) * DAY;
        let (mut total, mut kept, mut compared, mut nonempty) = (0, 0, 0, 0);
        for seed in 0..12u64 {
            let bytes = network(seed + 1, 36, 30).encode().unwrap();
            let tt = ZeroCopyTimetable::new(&bytes).unwrap();
            let opts = FiltraOptions {
                from_unix: base,
                to_unix: base + 2 * DAY,
                horizon_seconds: DAY,
                egress_witness,
            };
            let result = compute(tt, &opts);
            let mut reduced = bytes.clone();
            let (before, after) = rewrite_footpaths(&mut reduced, &result.keep).unwrap();
            total += before;
            kept += after;
            let small = ZeroCopyTimetable::new(&reduced).unwrap();
            let full_topology = LowerBoundTopology::build(&tt);
            let small_topology = LowerBoundTopology::build(&small);
            let mut rng = Rng(seed * 7919 + 3);
            for _ in 0..40 {
                let o = rng.next(36) as usize;
                let d = rng.next(36) as usize;
                if o == d {
                    continue;
                }
                let egress = if egress_witness {
                    closed_egress(&tt, d)
                } else {
                    vec![WalkingEndpoint {
                        stop: LocationIdx(d as u32),
                        seconds: rng.next(200) as u32,
                    }]
                };
                let departure = base + 4 * 3600 + rng.next(20 * 3600) as i64;
                let q = Query {
                    allowed_modes: u16::MAX,
                    departure_unix_seconds: departure,
                    access: vec![WalkingEndpoint {
                        stop: LocationIdx(o as u32),
                        seconds: rng.next(200) as u32,
                    }],
                    egress,
                    direct_walk_seconds: Some(10 * DAY as u32),
                    max_boardings: 5,
                    max_duration_seconds: DAY as u32,
                };
                for reverse in [false, true] {
                    let mut q = q.clone();
                    if reverse {
                        q.departure_unix_seconds += 4 * 3600;
                    }
                    let full = frontier(&tt, &full_topology, &q, reverse);
                    let filtered = frontier(&small, &small_topology, &q, reverse);
                    assert_eq!(
                        full, filtered,
                        "seed={seed} o={o} d={d} reverse={reverse} egress_witness={egress_witness}"
                    );
                    compared += 1;
                    nonempty += usize::from(!full.is_empty());
                }
            }
        }
        eprintln!(
            "egress_witness={egress_witness}: kept {kept}/{total} footpaths, {compared} profiles ({nonempty} non-empty)"
        );
        assert!(kept < total, "nothing was filtered");
        assert!(nonempty * 3 > compared, "too few journeys to be meaningful");
    }

    #[test]
    fn interval_contains_exact_masks_at_interior_speeds() {
        let base=i64::from(BASE_DAY)*DAY;
        let opts=FiltraOptions{from_unix:base,to_unix:base+2*DAY,horizon_seconds:DAY,egress_witness:false};
        for seed in 1..=8 {
            let bytes=network(seed,36,30).encode().unwrap();
            let tt=ZeroCopyTimetable::new(&bytes).unwrap();
            for (lo,hi) in [(500,1000),(1000,1400),(1400,2000)] {
                let interval=compute_interval(tt,&opts,lo,hi);
                for speed in [lo,lo+1,(lo+hi)/2,hi-1,hi,730,910,1190,1370,1630,1810].into_iter().filter(|s|(lo..=hi).contains(s)) {
                    let exact=compute_at_speed(tt,&opts,speed);
                    assert_eq!(exact.keep.len(),interval.keep.len());
                    for (e,(&required,&retained)) in exact.keep.iter().zip(&interval.keep).enumerate() {
                        assert!(!required || retained,"seed={seed} edge={e} speed={speed} interval=[{lo},{hi}]");
                    }
                }
            }
        }
    }

    #[test]
    fn interval_views_share_adjacency_and_preserve_profiles() {
        use crate::routing_common::filtra_sidecar::Persisted;
        use crate::routing_common::precomputed_pruning::Window;
        use crate::routing_common::pruning_experiment::{Config,scoped};
        use std::sync::Arc;
        let base=i64::from(BASE_DAY)*DAY;
        let opts=FiltraOptions{from_unix:base,to_unix:base+2*DAY,horizon_seconds:DAY,egress_witness:false};
        let mut used=0u64;
        for seed in 1..=3 {
            let bytes=network(seed,36,30).encode().unwrap();
            let tt=ZeroCopyTimetable::new(&bytes).unwrap();
            let topology=LowerBoundTopology::build(&tt);
            let transports=topology.transport_index();
            let prep=transports.precomputed_pruning.get_or_init(Default::default);
            let view=prep.prepare(&tt,Window{from:base,to:base+2*DAY},Persisted{
                result:compute_interval(tt,&opts,1000,1400),build_ms:0.0,bytes:0,speed_from:1000,speed_to:1400
            }).unwrap();
            assert!(Arc::ptr_eq(&view,&prep.get(1190)[0]));
            assert!(Arc::ptr_eq(&view,&prep.get(1370)[0]));
            assert!(prep.get(999).is_empty());
            assert!(prep.get(1401).is_empty());
            let mut rng=Rng(seed*7919+3);
            for _ in 0..12 {
                let o=rng.next(36) as u32;
                let d=rng.next(36) as u32;
                if o==d {continue;}
                let q=Query{allowed_modes:u16::MAX,
                    departure_unix_seconds:base+6*3600+rng.next(10*3600) as i64,
                    access:vec![WalkingEndpoint{stop:LocationIdx(o),seconds:0}],
                    egress:vec![WalkingEndpoint{stop:LocationIdx(d),seconds:0}],
                    direct_walk_seconds:None,max_boardings:5,max_duration_seconds:12*3600};
                for speed in [0.999,1.0,1.19,1.37,1.4,1.401] {
                    for reverse in [false,true] {
                        let mut q=q.clone();
                        if reverse {q.departure_unix_seconds+=4*3600;}
                        let full=scoped(Config::production(speed,false).unwrap(),||
                            frontier(&tt,&topology,&q,reverse));
                        let (filtered,stats)=scoped(Config::production(speed,true).unwrap(),||
                            route_pong_with_stats_precomputed(&tt,&q,ProfileOptions{
                                search_window_seconds:2*3600,min_itineraries:1,timeout_seconds:60,
                                ..ProfileOptions::default()
                            },reverse,Some(&topology)).unwrap());
                        let filtered:BTreeSet<_>=filtered.iter().filter(|j|j.boardings>0)
                            .map(|j|(j.departure_unix_seconds,j.arrival_unix_seconds,j.boardings)).collect();
                        assert_eq!(full,filtered,"seed={seed} speed={speed} reverse={reverse} o={o} d={d}");
                        if !(1.0..=1.4).contains(&speed) {assert_eq!(stats.filtra_graph_points,0);}
                        used+=stats.filtra_graph_points;
                    }
                }
            }
        }
        assert!(used>0,"interval view was never exercised");
    }

    #[test]
    fn filtered_footpaths_keep_profiles_with_closed_egress() {
        check(true);
    }

    #[test]
    fn filtered_footpaths_keep_profiles_for_any_egress() {
        check(false);
    }

    fn random_query(rng: &mut Rng, base: i64) -> Option<Query> {
        let o = rng.next(36) as u32;
        let d = rng.next(36) as u32;
        (o != d).then(|| Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: base + 5 * 3600 + rng.next(12 * 3600) as i64,
            access: vec![WalkingEndpoint { stop: LocationIdx(o), seconds: rng.next(200) as u32 }],
            egress: vec![WalkingEndpoint { stop: LocationIdx(d), seconds: rng.next(200) as u32 }],
            direct_walk_seconds: Some(10 * DAY as u32),
            max_boardings: 5,
            max_duration_seconds: 12 * 3600,
        })
    }

    /// Speed ranges (Delay-ULTRA style): at every speed of the range, the
    /// footpaths with `min <= v <= max` give the full graph's profiles.
    #[test]
    fn speed_ranges_preserve_profiles_at_every_speed() {
        use crate::routing_common::filtra_ranges;
        use crate::routing_common::pruning_experiment::{Config, scoped};
        let base = i64::from(BASE_DAY) * DAY;
        let opts = FiltraOptions { from_unix: base, to_unix: base + 2 * DAY, horizon_seconds: DAY, egress_witness: false };
        let (lo, hi) = (500, 2000);
        let speeds = [500u32, 501, 730, 999, 1000, 1200, 1370, 1811, 1999, 2000];
        let (mut total, mut needed, mut used, mut exact, mut compared, mut nonempty) = (0, 0, 0, 0, 0, 0);
        for seed in 1..=8u64 {
            let bytes = network(seed, 36, 30).encode().unwrap();
            let tt = ZeroCopyTimetable::new(&bytes).unwrap();
            let grid = filtra_ranges::default_witness_speeds(lo, hi, 4);
            let ranges = filtra_ranges::compute(tt, &opts, lo, hi, &grid);
            total += ranges.min.len() * speeds.len();
            needed += ranges.annotated();
            let full_topology = LowerBoundTopology::build(&tt);
            for &speed in &speeds {
                let keep = ranges.keep_at(speed);
                used += keep.iter().filter(|&&k| k).count();
                exact += compute_at_speed(tt, &opts, speed).kept();
                let mut reduced = bytes.clone();
                rewrite_footpaths(&mut reduced, &keep).unwrap();
                let small = ZeroCopyTimetable::new(&reduced).unwrap();
                let small_topology = LowerBoundTopology::build(&small);
                let cfg = Config::production(speed as f32 / 1000.0, false).unwrap();
                assert_eq!(cfg.speed_mm_s, speed);
                let mut rng = Rng(seed * 7919 + u64::from(speed));
                for _ in 0..12 {
                    let Some(q) = random_query(&mut rng, base) else { continue };
                    for reverse in [false, true] {
                        let mut q = q.clone();
                        if reverse {
                            q.departure_unix_seconds += 4 * 3600;
                        }
                        let full = scoped(cfg, || frontier(&tt, &full_topology, &q, reverse));
                        let filtered = scoped(cfg, || frontier(&small, &small_topology, &q, reverse));
                        assert_eq!(full, filtered, "seed={seed} speed={speed} reverse={reverse}");
                        compared += 1;
                        nonempty += usize::from(!full.is_empty());
                    }
                }
            }
        }
        eprintln!(
            "speed ranges: {needed} edges needed at some speed; per query speed {used} used vs {exact} exact, of {total}; {compared} profiles ({nonempty} non-empty)"
        );
        assert!(used < total, "nothing was filtered");
        assert!(nonempty * 3 > compared, "too few journeys to be meaningful");
    }

    /// The production path: range annotations materialise one adjacency per
    /// requested speed, are used inside the range and fall back outside it.
    #[test]
    fn speed_range_views_are_used_inside_the_range_only() {
        use crate::routing_common::filtra_ranges;
        use crate::routing_common::filtra_sidecar::PersistedRanges;
        use crate::routing_common::precomputed_pruning::Window;
        use crate::routing_common::pruning_experiment::{Config, scoped};
        let base = i64::from(BASE_DAY) * DAY;
        let opts = FiltraOptions { from_unix: base, to_unix: base + 2 * DAY, horizon_seconds: DAY, egress_witness: false };
        let mut used = 0u64;
        for seed in 1..=3u64 {
            let bytes = network(seed, 36, 30).encode().unwrap();
            let tt = ZeroCopyTimetable::new(&bytes).unwrap();
            let topology = LowerBoundTopology::build(&tt);
            let transports = topology.transport_index();
            let prep = transports.precomputed_pruning.get_or_init(Default::default);
            let ranges = filtra_ranges::compute(tt, &opts, 700, 1800, &[700, 1000, 1400]);
            prep.prepare_ranges(&tt, Window { from: base, to: base + 2 * DAY },
                PersistedRanges { ranges, build_ms: 0.0, bytes: 0 }).unwrap();
            assert_eq!(prep.get_at(&tt, 699).len(), 0);
            assert_eq!(prep.get_at(&tt, 1801).len(), 0);
            let a = prep.get_at(&tt, 1190);
            let b = prep.get_at(&tt, 1190);
            assert!(std::sync::Arc::ptr_eq(&a[0], &b[0]), "views are cached per speed");
            let mut rng = Rng(seed * 104_729 + 11);
            for _ in 0..10 {
                let Some(q) = random_query(&mut rng, base) else { continue };
                for speed in [0.699f32, 0.7, 0.91, 1.19, 1.37, 1.8, 1.801] {
                    for reverse in [false, true] {
                        let mut q = q.clone();
                        if reverse {
                            q.departure_unix_seconds += 4 * 3600;
                        }
                        let full = scoped(Config::production(speed, false).unwrap(), || frontier(&tt, &topology, &q, reverse));
                        let (filtered, stats) = scoped(Config::production(speed, true).unwrap(), || {
                            route_pong_with_stats_precomputed(&tt, &q, ProfileOptions {
                                search_window_seconds: 2 * 3600, min_itineraries: 1, timeout_seconds: 60,
                                ..ProfileOptions::default()
                            }, reverse, Some(&topology)).unwrap()
                        });
                        let filtered: BTreeSet<_> = filtered.iter().filter(|j| j.boardings > 0)
                            .map(|j| (j.departure_unix_seconds, j.arrival_unix_seconds, j.boardings)).collect();
                        assert_eq!(full, filtered, "seed={seed} speed={speed} reverse={reverse}");
                        if !(0.7..=1.8).contains(&speed) {
                            assert_eq!(stats.filtra_graph_points, 0);
                        }
                        used += stats.filtra_graph_points;
                    }
                }
            }
        }
        assert!(used > 0, "range views were never used");
    }
}
