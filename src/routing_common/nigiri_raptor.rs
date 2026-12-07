//! Static and realtime no-via CPU RAPTOR translated from Nigiri 82e55ced's
//! include/nigiri/routing/raptor/{raptor.h,raptor_state.h}.
//! MIT license: third_party/nigiri-LICENSE. The wire adapter uses seconds.
//! Search labels are best_, tmp_, and round_times_; no predecessor labels
//! or journey reconstruction participate in route/transfer relaxation.
use crate::routing_common::profile_compact::{LowerBoundTopology, point_lower_bounds};
use crate::routing_common::raptor_query::{Query, RaptorStats, WalkingEndpoint};
use crate::routing_common::realtime_region::RegionRealtimeSnapshot;
use crate::routing_common::timetable::{DayIdx, Delta, LocationIdx, RouteIdx, ZeroCopyTimetable};
use crate::routing_common::transport_index::TransportIndex;
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use std::sync::Arc;
use std::time::Instant;

// Nigiri's delta_t is relative minutes in i16. Gentian stores seconds;
// i32 relative seconds preserves that precision and the 512-day calendar.
pub(crate) type DeltaTime = i32;
pub(crate) const INF: DeltaTime = i32::MAX;
pub(crate) const NEG_INF: DeltaTime = i32::MIN;

pub(crate) fn better<T: Ord>(a: T, b: T, reverse: bool) -> bool {
    if reverse { a > b } else { a < b }
}
pub(crate) fn shift(t: i64, d: u32, reverse: bool) -> i64 {
    if reverse {
        t - i64::from(d)
    } else {
        t + i64::from(d)
    }
}
fn shift_delta(t: DeltaTime, d: u32, reverse: bool) -> DeltaTime {
    shift(i64::from(t), d, reverse).clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as DeltaTime
}
fn best(a: DeltaTime, b: DeltaTime, reverse: bool) -> DeltaTime {
    if better(a, b, reverse) { a } else { b }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PointJourney {
    pub start_time: i64,
    pub dest_time: i64,
    pub boardings: usize,
}

// Two-level bitmap: inspect only nonempty 64-stop blocks, in stable ID order.
fn set_bits(mut bits: u64) -> impl Iterator<Item = usize> {
    std::iter::from_fn(move || {
        if bits == 0 { return None; }
        let bit = bits.trailing_zeros() as usize;
        bits &= bits - 1;
        Some(bit)
    })
}

struct Marks {
    blocks: Vec<u64>,
    summary: Vec<u64>,
    count: usize,
}
impl Marks {
    fn new(n: usize) -> Self {
        Self {
            blocks: vec![0; n.div_ceil(64)],
            summary: vec![0; n.div_ceil(4096)],
            count: 0,
        }
    }
    fn set(&mut self, i: usize) {
        let block = i / 64;
        let bit = 1u64 << (i % 64);
        if self.blocks[block] & bit == 0 {
            self.count += 1;
            self.blocks[block] |= bit;
            self.summary[block / 64] |= 1 << (block % 64);
        }
    }
    fn test(&self, i: usize) -> bool {
        self.blocks[i / 64] & (1 << (i % 64)) != 0
    }
    fn clear(&mut self) {
        for (group, summary) in self.summary.iter_mut().enumerate() {
            for bit in set_bits(*summary) {
                self.blocks[group * 64 + bit] = 0;
            }
            *summary = 0;
        }
        self.count = 0;
    }
    fn iter(&self) -> impl Iterator<Item = usize> + '_ {
        self.summary.iter().enumerate().flat_map(move |(group, &summary)| {
            set_bits(summary).flat_map(move |bit| {
                let block = group * 64 + bit;
                set_bits(self.blocks[block]).map(move |i| block * 64 + i)
            })
        })
    }
    fn indices(&self) -> Vec<usize> {
        let mut indices = Vec::with_capacity(self.count);
        indices.extend(self.iter());
        indices
    }
    fn reset_labels(&mut self, values: &mut [DeltaTime], invalid: DeltaTime) {
        if self.count > values.len() / 4 {
            values.fill(invalid);
        } else {
            for i in self.iter() { values[i] = invalid; }
        }
        self.clear();
    }
}

pub(crate) struct PingBounds {
    rows: Vec<Vec<DeltaTime>>,
}

pub(crate) struct NigiriRaptor {
    // Names and lifetimes follow Nigiri: best/tmp are reset for each start;
    // round_times persist between the pongs of a sweep.
    pub(crate) best_: Vec<DeltaTime>,
    pub(crate) tmp_: Vec<DeltaTime>,
    pub(crate) round_times_: Vec<Vec<DeltaTime>>,
    time_at_dest_: Vec<DeltaTime>,
    station_mark_: Marks,
    prev_station_mark_: Marks,
    route_mark_: Marks,
    round_marks_: Vec<Marks>,
    best_mark_: Marks,
    tmp_mark_: Marks,
    route_first_: Vec<usize>,
    spare_bounds_: Vec<Vec<DeltaTime>>,
    pub(crate) reverse: bool,
    pub(crate) target: usize,
    pub(crate) allowed_modes: u16,
    base_: i64,
    lb_: Vec<u32>,
    dist_to_end_: Vec<u32>,
    dist_to_start_: Vec<u32>,
    transports: Arc<TransportIndex>,
    transfer_sensitive: Arc<Vec<bool>>,
    bounds_: Option<PingBounds>,
    bounds_last_k_: usize,
    pub(crate) importance: Arc<crate::routing_common::transfer_optimizer::StationImportance>,
    pub(crate) stats_: RaptorStats,
    route_workers: usize,
    route_buffers: Vec<RouteBuffer>,
    route_plan: RoutePlan,
    /// Footpath early pruning (see `update_footpaths`); only disabled by tests/benchmarks.
    early_prune: bool,
    /// Pinned for the whole PING/PONG sweep, including lower bounds.
    pub(crate) realtime: Option<Arc<RegionRealtimeSnapshot>>,
}

impl NigiriRaptor {
    pub(crate) fn new(
        tt: &ZeroCopyTimetable<'_>,
        q: &Query,
        reverse: bool,
        topology: Option<&LowerBoundTopology>,
    ) -> Result<Self> {
        Self::new_with_realtime(tt, q, reverse, topology, None)
    }

    pub(crate) fn new_with_realtime(
        tt: &ZeroCopyTimetable<'_>,
        q: &Query,
        reverse: bool,
        topology: Option<&LowerBoundTopology>,
        realtime: Option<Arc<RegionRealtimeSnapshot>>,
    ) -> Result<Self> {
        if let Some(region) = &realtime {
            ensure!(
                region.is_published(),
                "realtime region has not been published"
            );
            ensure!(
                region.event_epoch == i64::from(tt.header().first_utc_day) * 86_400,
                "realtime timetable epoch mismatch"
            );
        }
        ensure!(
            q.max_boardings <= 15,
            "max boardings exceeds Nigiri's limit"
        );
        let route_workers = match std::env::var("EDELWEISS_RAPTOR_WORKERS") {
            Ok(value) => value
                .parse::<usize>()
                .context("EDELWEISS_RAPTOR_WORKERS must be a positive integer")?,
            Err(std::env::VarError::NotPresent) => 4,
            Err(error) => return Err(error.into()),
        };
        ensure!(
            route_workers > 0,
            "EDELWEISS_RAPTOR_WORKERS must be positive"
        );
        let target = tt.coordinates().len();
        ensure!(
            q.access
                .iter()
                .chain(&q.egress)
                .all(|ep| ep.stop.idx() < target),
            "OSR endpoint index out of bounds"
        );
        let mut stats = RaptorStats::default();
        stats.profile_searches = 1;
        let start = Instant::now();
        let owned = topology.is_none().then(|| LowerBoundTopology::build(tt));
        let topology = topology.or(owned.as_ref()).unwrap();
        // Compute admissible bounds with the same pinned snapshot as RAPTOR.
        let lb = point_lower_bounds(tt, q, reverse, topology, realtime.as_deref(), &mut stats);
        stats.profile_lower_bounds_ms = start.elapsed().as_secs_f64() * 1000.0;
        let n = target + 1; // Nigiri's special intermodal destination.
        let offsets = |endpoints: &[WalkingEndpoint]| {
            let mut values = vec![u32::MAX; n];
            for ep in endpoints {
                values[ep.stop.idx()] = values[ep.stop.idx()].min(ep.seconds);
            }
            values
        };
        let (starts, ends) = if reverse {
            (&q.egress, &q.access)
        } else {
            (&q.access, &q.egress)
        };
        let invalid = if reverse { NEG_INF } else { INF };
        Ok(Self {
            best_: vec![invalid; n],
            tmp_: vec![invalid; n],
            round_times_: vec![vec![invalid; n]; q.max_boardings + 1],
            time_at_dest_: vec![invalid; q.max_boardings + 1],
            station_mark_: Marks::new(n),
            prev_station_mark_: Marks::new(n),
            route_mark_: Marks::new(tt.route_transport_ranges().len()),
            round_marks_: (0..=q.max_boardings).map(|_| Marks::new(n)).collect(),
            best_mark_: Marks::new(n),
            tmp_mark_: Marks::new(n),
            route_first_: vec![0; tt.route_transport_ranges().len()],
            spare_bounds_: Vec::new(),
            reverse,
            target,
            allowed_modes: q.allowed_modes,
            base_: i64::from(tt.header().first_utc_day) * 86_400,
            lb_: lb,
            dist_to_end_: offsets(ends),
            dist_to_start_: offsets(starts),
            transports: topology.transport_index(),
            transfer_sensitive: topology.transfer_sensitive(),
            importance: topology.station_importance(),
            bounds_: None,
            bounds_last_k_: 0,
            stats_: stats,
            route_workers,
            early_prune: true,
            route_buffers: Vec::new(),
            route_plan: RoutePlan::new(),
            realtime,
        })
    }

    pub(crate) fn invalid(&self) -> DeltaTime {
        if self.reverse { NEG_INF } else { INF }
    }
    pub(crate) fn stats(&self) -> &RaptorStats {
        &self.stats_
    }
    pub(crate) fn transport_index(&self) -> Arc<TransportIndex> {
        Arc::clone(&self.transports)
    }
    pub(crate) fn reset_point_arrivals(&mut self) {
        let invalid = self.invalid();
        self.time_at_dest_.fill(invalid);
        for (row, marks) in self.round_times_.iter_mut().zip(&mut self.round_marks_) {
            marks.reset_labels(row, invalid);
        }
        if let Some(bounds) = self.bounds_.take() {
            self.spare_bounds_ = bounds.rows;
        }
        self.bounds_last_k_ = 0;
    }
    pub(crate) fn flip_point_direction(&mut self, other_lb: &mut Vec<u32>) {
        self.reverse = !self.reverse;
        // The unreachable sentinel changes sign. Refresh dense storage only
        // on direction changes; same-direction resets use touched bitmaps.
        let invalid = self.invalid();
        self.best_.fill(invalid);
        self.tmp_.fill(invalid);
        self.best_mark_.clear();
        self.tmp_mark_.clear();
        for (row, marks) in self.round_times_.iter_mut().zip(&mut self.round_marks_) {
            row.fill(invalid);
            marks.clear();
        }
        std::mem::swap(&mut self.lb_, other_lb);
        std::mem::swap(&mut self.dist_to_end_, &mut self.dist_to_start_);
        self.reset_point_arrivals();
    }
    pub(crate) fn fill_ping_bounds(&mut self, n_rows: usize) -> PingBounds {
        let mut rows = std::mem::take(&mut self.spare_bounds_);
        rows.resize_with(n_rows, Vec::new);
        for k in 0..n_rows {
            let (previous, current) = rows.split_at_mut(k);
            let row = &mut current[0];
            row.resize(self.round_times_[k].len(), self.invalid());
            row.copy_from_slice(&self.round_times_[k]);
            if k != 0 {
                for (value, &prior) in row.iter_mut().zip(&previous[k - 1]) {
                    *value = best(*value, prior, self.reverse);
                }
            }
        }
        PingBounds { rows }
    }
    pub(crate) fn set_ping_bounds(&mut self, bounds: PingBounds) {
        // Like Nigiri, PING and PONG share the same pinned RT snapshot, so
        // these PING-derived arrival bounds are valid in either direction.
        // Only time-dependent footpaths require selectively disabling bounds;
        // the current Gentian graph contains none.
        self.bounds_ = Some(bounds);
    }
    pub(crate) fn to_delta(&self, time: i64) -> DeltaTime {
        (time - self.base_).clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as DeltaTime
    }
    pub(crate) fn to_unix(&self, time: DeltaTime) -> i64 {
        self.base_ + i64::from(time)
    }
    pub(crate) fn limit_time_at_dest(&mut self, k: usize, time: i64) {
        self.update_time_at_dest(k, self.to_delta(time));
    }
    fn update_time_at_dest(&mut self, k: usize, t: DeltaTime) {
        for value in self.time_at_dest_.iter_mut().skip(k) {
            *value = best(*value, t, self.reverse);
        }
    }
    fn next_start_time(&mut self) {
        let invalid = self.invalid();
        self.best_mark_.reset_labels(&mut self.best_, invalid);
        self.tmp_mark_.reset_labels(&mut self.tmp_, invalid);
        self.station_mark_.clear();
        self.prev_station_mark_.clear();
        self.route_mark_.clear();
    }
    fn add_start(&mut self, stop: usize, time: DeltaTime) {
        self.best_[stop] = best(time, self.best_[stop], self.reverse);
        self.round_times_[0][stop] = best(time, self.round_times_[0][stop], self.reverse);
        self.round_marks_[0].set(stop);
        self.best_mark_.set(stop);
        self.station_mark_.set(stop);
    }
    fn lb_reachable(&self, stop: usize) -> bool {
        self.lb_[stop] != u32::MAX
    }
    fn within_bounds(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        k: usize,
        stop: usize,
        time: DeltaTime,
    ) -> bool {
        let Some(bounds) = &self.bounds_ else {
            return true;
        };
        let bound = bounds.rows[self.bounds_last_k_ - k][stop];
        let compensated = shift_delta(
            bound,
            bound_transfer_seconds(tt, stop, self.transfer_sensitive[stop]),
            self.reverse,
        );
        !better(compensated, time, self.reverse)
    }
    fn reachable(&self, k: usize, stop: usize, time: DeltaTime) -> bool {
        self.lb_reachable(stop)
            && !better(
                self.time_at_dest_[k],
                shift_delta(time, self.lb_[stop], self.reverse),
                self.reverse,
            )
    }

    pub(crate) fn execute_point(
        &mut self,
        tt: &ZeroCopyTimetable<'_>,
        q: &Query,
        anchor: i64,
        max_boardings: usize,
        worst_time_at_dest: i64,
    ) -> Result<Vec<PointJourney>> {
        ensure!(
            max_boardings < self.round_times_.len(),
            "point boarding budget exceeds buffers"
        );
        self.bounds_last_k_ = if self.bounds_.is_some() {
            max_boardings
        } else {
            0
        };
        self.next_start_time();
        let starts = if self.reverse { &q.egress } else { &q.access };
        for ep in starts {
            self.add_start(
                ep.stop.idx(),
                shift_delta(self.to_delta(anchor), ep.seconds, self.reverse),
            );
        }
        self.stats_.profile_anchor_events += 1;
        self.stats_.profile_start_labels += starts.len() as u64;
        let worst = self.to_delta(worst_time_at_dest);
        for time in &mut self.time_at_dest_ {
            *time = best(*time, worst, self.reverse);
        }
        let start = Instant::now();
        for k in 1..=max_boardings {
            // raptor::execute: fold retained round times into global best.
            if self.round_marks_[k].count > self.best_.len() / 4 {
                for (at, value) in self.best_.iter_mut().enumerate() {
                    *value = best(self.round_times_[k][at], *value, self.reverse);
                }
                for at in self.round_marks_[k].iter() { self.best_mark_.set(at); }
            } else {
                for at in self.round_marks_[k].iter() {
                    self.best_[at] = best(self.round_times_[k][at], self.best_[at], self.reverse);
                    self.best_mark_.set(at);
                }
            }
            self.update_time_at_dest(k, self.best_[self.target]);
            self.route_mark_.clear();
            let marked = self.station_mark_.indices();
            let mut any_marked = false;
            for &stop in &marked {
                if stop == self.target {
                    continue;
                }
                for occurrence in self.transports.occurrences(stop) {
                    let route = occurrence.route;
                    let step = if self.reverse { occurrence.reverse } else { occurrence.forward };
                    if step == u32::MAX { continue; }
                    let id = route.idx();
                    if !self.route_mark_.test(id) {
                        if self.allowed_modes != u16::MAX
                            && !crate::routing_common::mode_filter::allows_route(tt, route, self.allowed_modes)
                        { continue; }
                        self.route_mark_.set(id);
                        self.route_first_[id] = step as usize;
                    } else {
                        self.route_first_[id] = self.route_first_[id].min(step as usize);
                    }
                    any_marked = true;
                }
            }
            if !any_marked
                && self.realtime.as_ref().is_none_or(|rt| {
                    !marked.iter().any(|&stop| {
                        stop < self.target && !rt.patterns_at(LocationIdx(stop as u32)).is_empty()
                    })
                })
            {
                break;
            }
            self.stats_.rounds += 1;
            self.stats_.marked_stops += marked.len() as u64;
            std::mem::swap(&mut self.prev_station_mark_, &mut self.station_mark_);
            self.station_mark_.clear();
            let scan = Instant::now();
            // Scan live run instances before static transport chains, as in Nigiri.
            // Suppressed transport-days are excluded by the static scanner.
            self.scan_realtime(tt, k);
            self.scan_routes(tt, k);
            for at in self.station_mark_.iter() { self.tmp_mark_.set(at); }
            self.stats_.route_scan_ms += scan.elapsed().as_secs_f64() * 1000.0;
            self.route_mark_.clear();
            std::mem::swap(&mut self.prev_station_mark_, &mut self.station_mark_);
            self.station_mark_.clear();
            let walking = Instant::now();
            let arrived = self.prev_station_mark_.indices();
            self.update_transfers(tt, k, &arrived);
            self.update_intermodal_footpaths(k, &arrived);
            self.update_footpaths(tt, k, &arrived);
            self.stats_.walking_ms += walking.elapsed().as_secs_f64() * 1000.0;
        }
        self.stats_.profile_compact_ms += start.elapsed().as_secs_f64() * 1000.0;
        // Upstream adds scalar destination/boarding candidates after execute.
        let mut result = Vec::<PointJourney>::new();
        for k in 1..=max_boardings {
            let t = self.round_times_[k][self.target];
            if t == self.invalid() {
                continue;
            }
            let destination = self.to_unix(t);
            if result
                .iter()
                .any(|old| !better(destination, old.dest_time, self.reverse))
            {
                continue;
            }
            result.push(PointJourney {
                start_time: anchor,
                dest_time: destination,
                boardings: k,
            });
        }
        Ok(result)
    }

    fn scan_realtime(&mut self, tt: &ZeroCopyTimetable<'_>, k: usize) {
        let Some(snapshot) = self.realtime.as_ref() else {
            return;
        };
        let marked = self.prev_station_mark_.indices();
        let previous = &self.round_times_[k - 1];
        let base = self.base_;
        let reverse = self.reverse;
        let tmp = &mut self.tmp_;
        let station_mark = &mut self.station_mark_;
        let stats = &mut self.stats_;
        let lower_bounds = &self.lb_;
        let destination_bound = self.time_at_dest_[k];
        let ping_bounds = self
            .bounds_
            .as_ref()
            .map(|b| &b.rows[self.bounds_last_k_ - k][..]);
        let transfer_sensitive = &self.transfer_sensitive;
        let reachable = |loc: usize, time: DeltaTime| {
            lower_bounds[loc] != u32::MAX
                && !better(
                    destination_bound,
                    shift_delta(time, lower_bounds[loc], reverse),
                    reverse,
                )
        };
        crate::routing_common::realtime_scan::scan_realtime_round_bounded(
            tt,
            snapshot,
            &marked,
            reverse,
            self.allowed_modes,
            |loc| {
                let t = *previous.get(loc)?;
                (t != (if reverse { NEG_INF } else { INF }) && reachable(loc, t))
                    .then_some(base + i64::from(t))
            },
            |loc, event| i32::try_from(event - base).is_ok_and(|time| reachable(loc, time)),
            |candidate| {
                stats.realtime_ride_candidates += 1;
                let (loc, event) = if reverse {
                    (
                        candidate.from_stop as usize,
                        candidate.departure_unix_seconds,
                    )
                } else {
                    (candidate.to_stop as usize, candidate.arrival_unix_seconds)
                };
                let Ok(time) = i32::try_from(event - base) else {
                    return;
                };
                // Match static route scanning: prune before marking the stop
                // and expanding any of its transfer edges.
                stats.stop_events_scanned += 1;
                if !reachable(loc, time)
                    || ping_bounds.is_some_and(|row| {
                        better(
                            shift_delta(
                                row[loc],
                                bound_transfer_seconds(tt, loc, transfer_sensitive[loc]),
                                reverse,
                            ),
                            time,
                            reverse,
                        )
                    })
                {
                    stats.realtime_candidates_pruned_by_bounds += 1;
                    return;
                }
                if better(time, tmp[loc], reverse) {
                    tmp[loc] = time;
                    station_mark.set(loc);
                    stats.labels_improved += 1;
                    stats.realtime_label_improvements += 1;
                }
            },
        );
    }

    fn scan_routes(&mut self, tt: &ZeroCopyTimetable<'_>, k: usize) {
        let routes = self.route_mark_.indices();
        // Limit memory and scheduling overhead. Each worker keeps one i32 per
        // stop, reset/merged only at touched stops, and shares all input labels.
        let workers = self
            .route_workers
            .min(rayon::current_num_threads())
            .min(routes.len());
        // Small rounds cannot pass the existing parallel threshold; skip
        // their work estimate entirely. Compute the parallel weights once.
        let parallel = if workers > 1 && routes.len() >= workers * 8 {
            self.route_plan.work.clear();
            let mut total = 0usize;
            for &r in &routes {
                let route = RouteIdx(r as u32);
                let item = RouteWork {
                    route: r,
                    remaining_stops: tt.stops_on(route).len().saturating_sub(self.route_first_[r]),
                    chains: self.transports.chains(route).len(),
                };
                total = total.saturating_add(item.weight());
                self.route_plan.work.push(item);
            }
            if total >= 32_768 {
                self.route_plan.assign(workers, total);
                true
            } else {
                false
            }
        } else {
            false
        };
        let route_first = &self.route_first_;
        let scan = RouteScan {
            reverse: self.reverse,
            base: self.base_,
            previous: &self.round_times_[k - 1],
            marked: &self.prev_station_mark_,
            lower_bounds: &self.lb_,
            destination_bound: self.time_at_dest_[k],
            ping_bounds: self
                .bounds_
                .as_ref()
                .map(|b| &b.rows[self.bounds_last_k_ - k][..]),
            transports: &self.transports,
            transfer_sensitive: &self.transfer_sensitive,
            realtime: self.realtime.as_deref(),
        };
        if !parallel {
            let tmp = &mut self.tmp_;
            let marks = &mut self.station_mark_;
            for route in routes {
                let id = RouteIdx(route as u32);
                scan.update_route(
                    tt, id, route_first[route], 0..self.transports.chains(id).len(),
                    &mut self.stats_, |loc, time| {
                        tmp[loc] = best(time, tmp[loc], scan.reverse);
                        marks.set(loc);
                    },
                );
            }
            return;
        }
        self.stats_.parallel_route_scan_rounds += 1;
        self.stats_.route_scan_workers = self.stats_.route_scan_workers.max(workers as u64);
        while self.route_buffers.len() < workers {
            self.route_buffers.push(RouteBuffer::new(self.tmp_.len()));
        }
        // The immutable snapshot includes the previous round, station marks,
        // calendars and pruning bounds. No label/bound changes until the join.
        // Expensive tasks are assigned first. Only independent FIFO chains
        // may be split; an onboard vehicle scan is never interrupted.
        let assignments = &self.route_plan.assignments;
        self.route_buffers[..workers]
            .par_iter_mut()
            .enumerate()
            .for_each(|(worker, buffer)| {
                buffer.reset(scan.reverse);
                let RouteBuffer {
                    arrivals,
                    touched,
                    stats,
                    ..
                } = buffer;
                for task in &assignments[worker] {
                    scan.update_route(
                        tt, RouteIdx(task.route as u32), route_first[task.route],
                        task.chain_from..task.chain_to, stats, |loc, time| {
                            if arrivals[loc] == if scan.reverse { NEG_INF } else { INF } {
                                touched.push(loc);
                            }
                            arrivals[loc] = best(time, arrivals[loc], scan.reverse);
                        },
                    );
                }
            });
        let merge = Instant::now();
        for buffer in &self.route_buffers[..workers] {
            for &loc in &buffer.touched {
                self.tmp_[loc] = best(buffer.arrivals[loc], self.tmp_[loc], self.reverse);
                self.station_mark_.set(loc);
            }
            buffer.add_stats(&mut self.stats_);
        }
        self.stats_.route_scan_merge_ms += merge.elapsed().as_secs_f64() * 1000.0;
    }
    fn transfer_duration(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        from: usize,
        to: usize,
        walk: u32,
    ) -> Option<u32> {
        if !self.transfer_sensitive[from] || !self.transfer_sensitive[to] {
            Some(
                walk.max(tt.station_change_seconds(from))
                    .max(tt.station_change_seconds(to)),
            )
        } else {
            transfer_duration(tt, from, to, walk)
        }
    }
    fn update_transfers(&mut self, tt: &ZeroCopyTimetable<'_>, k: usize, arrived: &[usize]) {
        for &stop in arrived {
            let tmp = self.tmp_[stop];
            if tmp == self.invalid() {
                continue;
            }
            let Some(change) = self.transfer_duration(tt, stop, stop, 0) else {
                continue;
            };
            let t = shift_delta(tmp, change, self.reverse);
            self.update_ready(tt, k, stop, t);
        }
    }
    fn update_ready(
        &mut self,
        tt: &ZeroCopyTimetable<'_>,
        k: usize,
        target: usize,
        time: DeltaTime,
    ) {
        let improves = better(time, self.best_[target], self.reverse);
        // Save ping round labels before destination/LB pruning, as upstream.
        if self.bounds_last_k_ == 0 && improves {
            self.round_times_[k][target] = best(time, self.round_times_[k][target], self.reverse);
            self.round_marks_[k].set(target);
        }
        if improves && self.reachable(k, target, time) && self.within_bounds(tt, k, target, time) {
            self.round_times_[k][target] = time;
            self.round_marks_[k].set(target);
            self.best_[target] = time;
            self.best_mark_.set(target);
            self.station_mark_.set(target);
            self.stats_.labels_improved += 1;
        }
    }
    fn update_intermodal_footpaths(&mut self, k: usize, arrived: &[usize]) {
        for &stop in arrived {
            let duration = self.dist_to_end_[stop];
            if duration == u32::MAX || self.tmp_[stop] == self.invalid() {
                continue;
            }
            let time = shift_delta(self.tmp_[stop], duration, self.reverse);
            if !better(self.time_at_dest_[k], time, self.reverse) {
                self.round_times_[k][self.target] = time;
                self.round_marks_[k].set(self.target);
                self.best_[self.target] = time;
                self.best_mark_.set(self.target);
                self.update_time_at_dest(k, time);
            }
        }
    }
    fn update_footpaths(&mut self, tt: &ZeroCopyTimetable<'_>, k: usize, arrived: &[usize]) {
        let prune = self.early_prune;
        for &from in arrived {
            let tmp = self.tmp_[from];
            if tmp == self.invalid() {
                continue;
            }
            let paths = if self.reverse {
                tt.footpaths_to(LocationIdx(from as u32))
            } else {
                tt.footpaths_from(LocationIdx(from as u32))
            };
            for fp in paths {
                // Early pruning: footpaths are stored sorted by ascending walk
                // time (validated on load), and every effective transfer
                // duration is >= the raw walk time. Once even the raw walk
                // cannot beat the destination bound for this round, neither
                // this edge nor any later (longer) one can pass `reachable()`
                // in `update_ready`, so the rest of the list is skipped.
                //
                // Also applied in the PING pass. There `update_ready` retains
                // round labels before destination pruning (for the pong
                // bounds), so skipping only drops labels strictly worse than
                // `time_at_dest_[k]`. Those feed bound rows >= k, used only by
                // pongs with >= k boardings whose anchor (a ping destination
                // time) is no worse than that bound; every pong label is no
                // worse than its anchor, so it is rejected at such a stop with
                // or without the dropped label. Pong results are unchanged.
                if prune
                    && better(
                        self.time_at_dest_[k],
                        shift_delta(tmp, fp.seconds(), self.reverse),
                        self.reverse,
                    )
                {
                    break;
                }
                self.stats_.footpath_edges_examined += 1;
                let to = fp.target().idx();
                // Raw walk duration is a lower bound on the effective transfer.
                // A non-improving raw label cannot improve even the PING row.
                if !better(shift_delta(tmp, fp.seconds(), self.reverse), self.best_[to], self.reverse) {
                    continue;
                }
                let (a, b) = if self.reverse { (to, from) } else { (from, to) };
                let Some(duration) = self.transfer_duration(tt, a, b, fp.seconds()) else {
                    continue;
                };
                self.update_ready(tt, k, to, shift_delta(tmp, duration, self.reverse));
            }
        }
    }
}

/// Nigiri within_bounds compensates for the station change already in the
/// PING label. Gentian also stores reflexive GTFS minima separately: use the
/// same finite change as update_transfers, rather than disabling the bound.
pub(crate) fn bound_transfer_seconds(
    tt: &ZeroCopyTimetable<'_>,
    stop: usize,
    has_rule: bool,
) -> u32 {
    let station = tt.station_change_seconds(stop);
    if !has_rule {
        return station;
    }
    tt.station_transfer_rule(LocationIdx(stop as u32), LocationIdx(stop as u32))
        .filter(|rule| !rule.prohibited())
        .map_or(station, |rule| station.max(rule.min_seconds))
}

/// Wire adapter: put pair-specific GTFS minima/prohibitions into the same
/// single transfer duration consumed by Nigiri's scalar round labels.
pub(crate) fn transfer_duration(
    tt: &ZeroCopyTimetable<'_>,
    from: usize,
    to: usize,
    walk: u32,
) -> Option<u32> {
    let rule = tt.station_transfer_rule(LocationIdx(from as u32), LocationIdx(to as u32));
    if rule.is_some_and(|r| r.prohibited()) {
        return None;
    }
    Some(
        walk.max(tt.station_change_seconds(from))
            .max(tt.station_change_seconds(to))
            .max(rule.map_or(0, |r| r.min_seconds)),
    )
}

pub(crate) fn sorted_offsets(offsets: &[WalkingEndpoint]) -> Vec<WalkingEndpoint> {
    let mut result = offsets.to_vec();
    result.sort_by_key(|ep| (ep.seconds, ep.stop.0));
    result
}

// Read-only input for one route-scan phase. Routes never consume another
// route's same-round arrivals; the min/max reduction is order independent.
struct RouteScan<'a> {
    reverse: bool,
    base: i64,
    previous: &'a [DeltaTime],
    marked: &'a Marks,
    lower_bounds: &'a [u32],
    destination_bound: DeltaTime,
    ping_bounds: Option<&'a [DeltaTime]>,
    transports: &'a TransportIndex,
    transfer_sensitive: &'a [bool],
    realtime: Option<&'a RegionRealtimeSnapshot>,
}
impl RouteScan<'_> {
    fn update_route(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        route: RouteIdx,
        first_step: usize,
        chain_range: std::ops::Range<usize>,
        stats: &mut RaptorStats,
        emit: impl FnMut(usize, DeltaTime),
    ) {
        // Dispatch outside the chain and stop loops.
        match (self.reverse, self.realtime.is_some(), self.ping_bounds.is_some()) {
            (false, false, false) => self.update_route_inner::<false, false, false>(tt, route, first_step, chain_range, stats, emit),
            (false, false, true) => self.update_route_inner::<false, false, true>(tt, route, first_step, chain_range, stats, emit),
            (false, true, false) => self.update_route_inner::<false, true, false>(tt, route, first_step, chain_range, stats, emit),
            (false, true, true) => self.update_route_inner::<false, true, true>(tt, route, first_step, chain_range, stats, emit),
            (true, false, false) => self.update_route_inner::<true, false, false>(tt, route, first_step, chain_range, stats, emit),
            (true, false, true) => self.update_route_inner::<true, false, true>(tt, route, first_step, chain_range, stats, emit),
            (true, true, false) => self.update_route_inner::<true, true, false>(tt, route, first_step, chain_range, stats, emit),
            (true, true, true) => self.update_route_inner::<true, true, true>(tt, route, first_step, chain_range, stats, emit),
        }
    }

    fn update_route_inner<const REVERSE: bool, const RT: bool, const BOUNDS: bool>(
        &self,
        tt: &ZeroCopyTimetable<'_>,
        route: RouteIdx,
        first_step: usize,
        chain_range: std::ops::Range<usize>,
        stats: &mut RaptorStats,
        mut emit: impl FnMut(usize, DeltaTime),
    ) {
        // A route split across workers is still counted once.
        stats.routes_scanned += u64::from(chain_range.start == 0);
        let stops = tt.stops_on(route);
        // Gentian coalesces FIFO chains under a public route. Each chain is
        // an independent Nigiri loader route for transport selection.
        let transports = self.transports;
        for chain in &transports.chains(route)[chain_range] {
            let mut onboard: Option<(DeltaTime, &[Delta])> = None;
            for step in first_step..stops.len() {
                let pos = if REVERSE {
                    stops.len() - step - 1
                } else {
                    step
                };
                let stop = stops[pos];
                let loc = stop.location().idx();
                stats.stop_events_scanned += 1;
                let finish = if REVERSE {
                    stop.outbound() && pos + 1 < stops.len()
                } else {
                    stop.inbound() && pos > 0
                };
                if finish && let Some((first, events)) = &onboard {
                    let slot = if REVERSE { pos * 2 } else { pos * 2 - 1 };
                    let by_transport = first + events[slot].seconds() as DeltaTime;
                    if self.lower_bounds[loc] != u32::MAX
                        && !better(
                            self.destination_bound,
                            shift_delta(by_transport, self.lower_bounds[loc], REVERSE),
                            REVERSE,
                        )
                        && (!BOUNDS || self.ping_bounds.is_none_or(|row| {
                            !better(
                                shift_delta(
                                    row[loc],
                                    bound_transfer_seconds(tt, loc, self.transfer_sensitive[loc]),
                                    REVERSE,
                                ),
                                by_transport,
                                REVERSE,
                            )
                        }))
                    {
                        emit(loc, by_transport);
                        stats.labels_improved += 1;
                    }
                }
                let start = if REVERSE {
                    stop.inbound() && pos > 0
                } else {
                    stop.outbound() && pos + 1 < stops.len()
                };
                if !start || !self.marked.test(loc) {
                    continue;
                }
                if self.lower_bounds[loc] == u32::MAX {
                    break;
                }
                let ready = self.previous[loc];
                let slot = if REVERSE { pos * 2 - 1 } else { pos * 2 };
                let onboard_time = onboard
                    .as_ref()
                    .map(|(first, events)| first + events[slot].seconds() as DeltaTime);
                if ready == if REVERSE { NEG_INF } else { INF }
                    || onboard_time.is_some_and(|t| better(t, ready, REVERSE))
                {
                    stats.transport_lookup_skipped_onboard += 1;
                    continue;
                }
                let Some(selected) = chain.select_filtered(
                    tt,
                    slot,
                    self.base + i64::from(ready),
                    REVERSE,
                    self.base + i64::from(self.destination_bound),
                    self.lower_bounds[loc],
                    stats,
                    |transport, day| {
                        !RT || self.realtime.is_none_or(|rt| {
                            u16::try_from(day)
                                .ok()
                                .is_some_and(|d| !rt.is_static_suppressed(transport, DayIdx(d)))
                        })
                    },
                ) else {
                    continue;
                };
                if onboard_time.is_none_or(|old| {
                    !better(
                        old,
                        (selected.event - self.base).clamp(i64::from(i32::MIN), i64::from(i32::MAX))
                            as DeltaTime,
                        REVERSE,
                    )
                }) {
                    let first = selected.start_day as DeltaTime * 86_400
                        + tt.transport_first_dep_offset()[selected.transport.idx()].seconds()
                            as DeltaTime;
                    onboard = Some((first, tt.events_for_transport(selected.transport).unwrap()));
                }
            }
        }
    }
}

/// O(1) estimate of directional suffix stop visits for this route. Actual
/// work also depends on calendar selection and pruning.
#[derive(Clone, Copy, Debug)]
struct RouteWork {
    route: usize,
    remaining_stops: usize,
    chains: usize,
}
impl RouteWork {
    fn weight(self) -> usize {
        self.remaining_stops.saturating_mul(self.chains)
    }
}

#[derive(Clone, Copy, Debug)]
struct RouteTask {
    route: usize,
    chain_from: usize,
    chain_to: usize,
    weight: usize,
}

/// Reusable, request-local planner. Group tasks by integer log2 weight and
/// visit large bins first, avoiding an O(R log R) comparison sort. Within a
/// bin retain route order. Least-loaded assignment is O(tasks * workers).
struct RoutePlan {
    work: Vec<RouteWork>,
    bins: [Vec<RouteTask>; usize::BITS as usize + 1],
    assignments: Vec<Vec<RouteTask>>,
    loads: Vec<usize>,
}
impl RoutePlan {
    fn new() -> Self {
        Self {
            work: Vec::new(),
            bins: std::array::from_fn(|_| Vec::new()),
            assignments: Vec::new(),
            loads: Vec::new(),
        }
    }

    fn assign(&mut self, workers: usize, total: usize) {
        debug_assert!(workers > 0);
        // Split only oversized routes, never a chain's stop sequence.
        // The number of extra tasks is O(workers); no per-stop tasks.
        let target = total.div_ceil(workers).max(1);
        for item in &self.work {
            let chunk = if item.weight() > target {
                (target / item.remaining_stops.max(1)).max(1)
            } else {
                item.chains.max(1)
            };
            let mut from = 0usize;
            loop {
                let to = from.saturating_add(chunk).min(item.chains);
                let weight = item.remaining_stops.saturating_mul(to - from);
                let bin = (usize::BITS - weight.leading_zeros()) as usize;
                self.bins[bin].push(RouteTask {
                    route: item.route, chain_from: from, chain_to: to, weight,
                });
                // An empty route also receives one task for accounting.
                if to == item.chains {
                    break;
                }
                from = to;
            }
        }
        while self.assignments.len() < workers {
            self.assignments.push(Vec::new());
        }
        for assignment in &mut self.assignments[..workers] {
            assignment.clear();
        }
        self.loads.resize(workers, 0);
        self.loads.fill(0);
        for bin in self.bins.iter_mut().rev() {
            for task in bin.drain(..) {
                let worker = (0..workers).min_by_key(|&w| self.loads[w]).unwrap();
                self.loads[worker] = self.loads[worker].saturating_add(task.weight);
                self.assignments[worker].push(task);
            }
        }
    }
}

struct RouteBuffer {
    reverse: bool,
    arrivals: Vec<DeltaTime>,
    touched: Vec<usize>,
    stats: RaptorStats,
}
impl RouteBuffer {
    fn new(stops: usize) -> Self {
        Self {
            reverse: false,
            arrivals: vec![INF; stops],
            touched: Vec::new(),
            stats: RaptorStats::default(),
        }
    }
    fn reset(&mut self, reverse: bool) {
        // Fill on direction switches too: untouched slots must use the new
        // sentinel. Normal rounds reset only the sparse touched set.
        let invalid = if reverse { NEG_INF } else { INF };
        if self.reverse != reverse {
            self.arrivals.fill(invalid);
        } else {
            for &loc in &self.touched {
                self.arrivals[loc] = invalid;
            }
        }
        self.reverse = reverse;
        self.touched.clear();
        self.stats = RaptorStats::default();
    }
    fn add_stats(&self, to: &mut RaptorStats) {
        let from = &self.stats;
        to.routes_scanned += from.routes_scanned;
        to.stop_events_scanned += from.stop_events_scanned;
        to.labels_improved += from.labels_improved;
        to.transport_lookup_calls += from.transport_lookup_calls;
        to.transport_lookup_probes += from.transport_lookup_probes;
        to.transport_lookup_skipped_onboard += from.transport_lookup_skipped_onboard;
        to.transport_days_tested += from.transport_days_tested;
        to.active_transport_days += from.active_transport_days;
        to.transport_bound_prunes += from.transport_bound_prunes;
    }
}

#[cfg(test)]
mod parallel_tests {
    use super::*;
    use crate::routing_common::timetable::*;

    #[test]
    fn weighted_plan_balances_a_late_heavy_route_and_reuses_scratch() {
        let mut plan = RoutePlan::new();
        // ID-order greedy loads: [40, 8, 8, 8].
        for route in 0..4 {
            plan.work.push(RouteWork { route, remaining_stops: 8, chains: 1 });
        }
        plan.work.push(RouteWork { route: 4, remaining_stops: 8, chains: 4 });
        plan.assign(4, 64);
        assert_eq!(plan.loads, vec![16; 4]);
        let mut tasks: Vec<_> = plan.assignments.iter().flatten().map(|t|
            (t.route, t.chain_from, t.chain_to)).collect();
        tasks.sort_unstable();
        assert_eq!(tasks, vec![(0,0,1), (1,0,1), (2,0,1), (3,0,1), (4,0,2), (4,2,4)]);
        plan.work.clear();
        plan.work.push(RouteWork { route: 9, remaining_stops: 7, chains: 1 });
        plan.work.push(RouteWork { route: 10, remaining_stops: 7, chains: 0 });
        plan.assign(2, 7);
        assert_eq!(plan.loads, vec![7, 0]);
        assert_eq!(plan.assignments[..2].iter().map(Vec::len).sum::<usize>(), 2);
        assert!(plan.assignments[..2].iter().flatten().any(|t| t.route == 10 && t.chain_from == 0 && t.chain_to == 0));
        assert!(plan.bins.iter().all(Vec::is_empty));
    }

    #[test]
    fn weighted_plan_schedules_indivisible_heavy_route_first() {
        let mut plan = RoutePlan::new();
        for route in 0..8 {
            plan.work.push(RouteWork { route, remaining_stops: 4, chains: 1 });
        }
        plan.work.push(RouteWork { route: 8, remaining_stops: 32, chains: 1 });
        plan.assign(4, 64);
        assert_eq!(plan.loads.iter().copied().max(), Some(32));
        assert_eq!(plan.assignments[0][0].route, 8);
        assert_eq!(plan.assignments.iter().map(Vec::len).sum::<usize>(), 9);
    }

    #[test]
    fn independent_chain_slices_match_whole_route_in_both_directions() {
        let bytes = network(16, 256).encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let transports = TransportIndex::build(&tt);
        let route = (0..16).map(RouteIdx)
            .find(|&r| transports.chains(r).len() > 1)
            .expect("fixture must contain overtaking/overnight FIFO chains");
        let n = tt.coordinates().len();
        let mut marked = Marks::new(n);
        for stop in 0..n {
            marked.set(stop);
        }
        let lower = vec![0; n];
        let sensitive = vec![false; n];
        for reverse in [false, true] {
            let invalid = if reverse { NEG_INF } else { INF };
            let previous = vec![if reverse { 28 * 3600 } else { 22 * 3600 }; n];
            let scan = RouteScan {
                reverse, base: 20_000 * 86_400,
                previous: &previous, marked: &marked, lower_bounds: &lower,
                destination_bound: invalid, ping_bounds: None, transports: &transports,
                transfer_sensitive: &sensitive, realtime: None,
            };
            let count = transports.chains(route).len();
            let mut whole = vec![invalid; n];
            let mut split = whole.clone();
            let mut whole_stats = RaptorStats::default();
            let mut split_stats = RaptorStats::default();
            scan.update_route(&tt, route, 0, 0..count, &mut whole_stats, |loc, time| {
                whole[loc] = best(whole[loc], time, reverse);
            });
            for i in (0..count).rev() {
                scan.update_route(&tt, route, 0, i..i + 1, &mut split_stats, |loc, time| {
                    split[loc] = best(split[loc], time, reverse);
                });
            }
            assert_eq!(whole, split);
            assert!(whole.iter().any(|&t| t != invalid));
            assert_eq!(whole_stats.routes_scanned, 1);
            assert_eq!(split_stats.routes_scanned, 1);
            assert_eq!(whole_stats.stop_events_scanned, split_stats.stop_events_scanned);
            assert_eq!(whole_stats.transport_lookup_probes, split_stats.transport_lookup_probes);
            assert_eq!(whole_stats.labels_improved, split_stats.labels_improved);
        }
    }

    // Enough intersecting routes to exercise the production parallel threshold.
    // Different running times, service days and departures produce overtaking
    // alternatives, including services whose events cross midnight.
    fn network(routes: usize, stops: usize) -> TimetableOwned {
        let mut tt = TimetableOwned::empty(20_000, 4);
        tt.add_source("test", "parallel", "attempt").unwrap();
        for stop in 0..stops {
            tt.coordinates.push(Default::default());
            tt.location_id.push(Default::default());
            tt.location_name.push(Default::default());
            tt.location_source.push(SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(1);
            tt.location_transfer_seconds.push(30 + (stop % 3) as u32);
            tt.location_routes
                .extend((0..routes).map(|r| RouteIdx(r as u32)));
            tt.location_routes_offsets
                .push(tt.location_routes.len() as u32);
            if stop + 1 < stops {
                tt.footpaths_out
                    .push(PackedFootpath::new(LocationIdx((stop + 1) as u32), 90).unwrap());
            }
            tt.footpaths_out_offsets.push(tt.footpaths_out.len() as u32);
            if stop > 0 {
                tt.footpaths_in
                    .push(PackedFootpath::new(LocationIdx((stop - 1) as u32), 90).unwrap());
            }
            tt.footpaths_in_offsets.push(tt.footpaths_in.len() as u32);
        }
        for day in 0..4 {
            let mut calendar = TrafficDays::default();
            calendar.set(day, true).unwrap();
            tt.bitfields.push(calendar);
        }
        for r in 0..routes {
            for stop in 0..stops {
                // Include pickup/dropoff restrictions at intermediate stops.
                tt.route_stops.push(
                    PackedStop::new(
                        LocationIdx(stop as u32),
                        stop % 11 != 5,
                        stop % 13 != 7,
                        true,
                        true,
                    )
                    .unwrap(),
                );
            }
            tt.route_stop_offsets.push(tt.route_stops.len() as u32);
            tt.route_transport_ranges.push(Range {
                from: (r * 4) as u32,
                to: ((r + 1) * 4) as u32,
            });
            tt.route_clasz.push(2);
            tt.route_section_clasz_offsets.push(0);
            tt.section_flag_offsets.push(0);
            let mut union = TrafficDays::default();
            for day in 0..4 {
                union.set(day, true).unwrap();
            }
            tt.bitfields.push(union);
            tt.route_traffic_days
                .push(BitfieldIdx((tt.bitfields.len() - 1) as u32));
            for trip in 0..4 {
                tt.transport_route.push(RouteIdx(r as u32));
                tt.transport_timing_profile
                    .push(TimingProfileIdx((r * 4 + trip) as u32));
                let departure = 23 * 3600 + (r % 60) as u32 * 30 + trip as u32 * 300;
                tt.transport_first_dep_offset
                    .push(Delta::from_seconds(departure).unwrap());
                tt.transport_initial_day_offset.push(0);
                tt.transport_traffic_days.push(BitfieldIdx(trip as u32 + 1));
                tt.transport_to_trip_section_offsets.push(0);
                tt.timing_profile_events
                    .push(Delta::from_seconds(0).unwrap());
                for stop in 1..stops {
                    let arrival = stop as u32 * (20 + ((r + trip) % 7) as u32);
                    tt.timing_profile_events
                        .push(Delta::from_seconds(arrival).unwrap());
                    if stop + 1 < stops {
                        tt.timing_profile_events
                            .push(Delta::from_seconds(arrival + 5).unwrap());
                    }
                }
                tt.timing_profile_offsets
                    .push(tt.timing_profile_events.len() as u32);
            }
        }
        tt.station_transfer_rules.push(StationTransferRule {
            from: LocationIdx(40),
            to: LocationIdx(41),
            min_seconds: 180,
            flags: 0,
        });
        tt.station_transfer_rules.push(StationTransferRule {
            from: LocationIdx(90),
            to: LocationIdx(90),
            min_seconds: 0,
            flags: 1,
        });
        tt
    }

    fn query(stops: usize) -> Query {
        Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: 20_000 * 86_400 + 22 * 3600,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 17,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx((stops - 1) as u32),
                seconds: 23,
            }],
            direct_walk_seconds: None,
            max_boardings: 3,
            max_duration_seconds: 2 * 86_400,
        }
    }

    fn frontier(points: &[PointJourney]) -> Vec<(i64, i64, usize)> {
        points
            .iter()
            .map(|j| (j.start_time, j.dest_time, j.boardings))
            .collect()
    }

    fn assert_labels(a: &NigiriRaptor, b: &NigiriRaptor) {
        assert_eq!(a.best_, b.best_);
        assert_eq!(a.tmp_, b.tmp_);
        assert_eq!(a.round_times_, b.round_times_);
        assert_eq!(a.time_at_dest_, b.time_at_dest_);
        assert_eq!(a.station_mark_.blocks, b.station_mark_.blocks);
        // Algorithmic work must match too; time and worker diagnostics differ.
        let x = &a.stats_;
        let y = &b.stats_;
        assert_eq!(
            (
                x.routes_scanned,
                x.stop_events_scanned,
                x.labels_improved,
                x.transport_lookup_calls,
                x.transport_lookup_probes,
                x.transport_days_tested,
                x.active_transport_days,
                x.transport_bound_prunes,
                x.transport_lookup_skipped_onboard
            ),
            (
                y.routes_scanned,
                y.stop_events_scanned,
                y.labels_improved,
                y.transport_lookup_calls,
                y.transport_lookup_probes,
                y.transport_days_tested,
                y.active_transport_days,
                y.transport_bound_prunes,
                y.transport_lookup_skipped_onboard
            )
        );
    }

    #[test]
    fn static_transfer_rules_keep_finite_folded_ping_bounds() {
        let mut owned = network(2, 4);
        owned.station_transfer_rules.clear();
        owned.station_transfer_rules.extend([
            StationTransferRule {
                from: LocationIdx(1),
                to: LocationIdx(1),
                min_seconds: 480,
                flags: 0,
            },
            StationTransferRule {
                from: LocationIdx(1),
                to: LocationIdx(2),
                min_seconds: 900,
                flags: 0,
            },
            StationTransferRule {
                from: LocationIdx(2),
                to: LocationIdx(3),
                min_seconds: 0,
                flags: 1,
            },
        ]);
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        for reverse in [false, true] {
            let mut state = NigiriRaptor::new(&tt, &query(4), reverse, None).unwrap();
            state.round_times_[0].fill(1_000);
            state.round_times_[1].fill(if reverse { 900 } else { 1_100 });
            let bounds = state.fill_ping_bounds(2);
            // Row zero is copied, higher rows fold by min/max. Neither a
            // finite minimum nor a prohibition is a TD-footpath exception.
            assert!(
                bounds
                    .rows
                    .iter()
                    .all(|row| row.iter().all(|&t| t == 1_000))
            );
            state.set_ping_bounds(bounds);
            state.reverse = !reverse;
            state.bounds_last_k_ = 2;
            let edge = shift_delta(1_000, 480, state.reverse);
            assert!(state.within_bounds(&tt, 1, 1, edge));
            assert!(!state.within_bounds(&tt, 1, 1, shift_delta(edge, 1, state.reverse)));
        }
    }

    #[test]
    fn parallel_rounds_match_serial_labels_with_reuse_bounds_and_direction_changes() {
        let bytes = network(160, 256).encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let topology = LowerBoundTopology::build(&tt);
        let q = query(256);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        pool.install(|| {
            let mut serial = NigiriRaptor::new(&tt, &q, false, Some(&topology)).unwrap();
            serial.route_workers = 1;
            let mut parallel = NigiriRaptor::new(&tt, &q, false, Some(&topology)).unwrap();
            parallel.route_workers = 4;
            let mut serial_lb = vec![0; tt.coordinates().len()];
            let mut parallel_lb = serial_lb.clone();
            for reverse in [false, true, false, true] {
                if serial.reverse != reverse {
                    serial.flip_point_direction(&mut serial_lb);
                    parallel.flip_point_direction(&mut parallel_lb);
                }
                for day in 0..3 {
                    serial.reset_point_arrivals();
                    parallel.reset_point_arrivals();
                    let anchor = q.departure_unix_seconds
                        + day * 86_400
                        + if reverse { 4 * 3600 } else { 0 };
                    // Execute twice without resetting, as retained PONG labels do.
                    for offset in [0, 60] {
                        let anchor = anchor + offset;
                        let limit = step_limit(anchor, reverse);
                        let a = serial
                            .execute_point(&tt, &q, anchor, q.max_boardings, limit)
                            .unwrap();
                        let b = parallel
                            .execute_point(&tt, &q, anchor, q.max_boardings, limit)
                            .unwrap();
                        assert!(!a.is_empty());
                        assert_eq!(frontier(&a), frontier(&b));
                        assert_labels(&serial, &parallel);
                    }
                    let a = serial.fill_ping_bounds(3);
                    let b = parallel.fill_ping_bounds(3);
                    serial.flip_point_direction(&mut serial_lb);
                    parallel.flip_point_direction(&mut parallel_lb);
                    serial.set_ping_bounds(a);
                    parallel.set_ping_bounds(b);
                    let anchor = anchor + if reverse { -1800 } else { 3 * 3600 };
                    let direction = serial.reverse;
                    let a = serial
                        .execute_point(&tt, &q, anchor, 3, step_limit(anchor, direction))
                        .unwrap();
                    let b = parallel
                        .execute_point(&tt, &q, anchor, 3, step_limit(anchor, direction))
                        .unwrap();
                    assert_eq!(frontier(&a), frontier(&b));
                    assert_labels(&serial, &parallel);
                    serial.flip_point_direction(&mut serial_lb);
                    parallel.flip_point_direction(&mut parallel_lb);
                }
            }
            assert!(parallel.stats_.parallel_route_scan_rounds > 0);
            assert_eq!(parallel.stats_.route_scan_workers, 4);
            assert_eq!(serial.stats_.parallel_route_scan_rounds, 0);
        });
    }

    // Several footpaths per stop, stored by ascending duration as the compiler
    // and `validate()` require. Long edges that early pruning skips go to
    // targets that also have shorter alternatives or are simply far away.
    fn with_dense_footpaths(mut tt: TimetableOwned, stops: usize) -> TimetableOwned {
        tt.footpaths_out.clear();
        tt.footpaths_in.clear();
        tt.footpaths_out_offsets = vec![0];
        tt.footpaths_in_offsets = vec![0];
        let mut incoming = vec![Vec::<(u32, u32)>::new(); stops];
        for from in 0..stops {
            let mut edges: Vec<(u32, u32)> = (1..=6u32)
                .map(|d| {
                    (
                        (from as u32 + d * 7) % stops as u32,
                        60 + d * 75 + (from as u32 % 5),
                    )
                })
                .filter(|&(to, _)| to as usize != from)
                .collect();
            edges.sort_by_key(|&(to, secs)| (secs, to));
            for &(to, secs) in &edges {
                tt.footpaths_out
                    .push(PackedFootpath::new(LocationIdx(to), secs).unwrap());
                incoming[to as usize].push((from as u32, secs));
            }
            tt.footpaths_out_offsets.push(tt.footpaths_out.len() as u32);
        }
        for edges in &mut incoming {
            edges.sort_by_key(|&(from, secs)| (secs, from));
            for &(from, secs) in edges.iter() {
                tt.footpaths_in
                    .push(PackedFootpath::new(LocationIdx(from), secs).unwrap());
            }
            tt.footpaths_in_offsets.push(tt.footpaths_in.len() as u32);
        }
        tt
    }

    #[test]
    fn early_pruning_preserves_labels_and_skips_footpaths() {
        let stops = 256;
        let bytes = with_dense_footpaths(network(160, stops), stops)
            .encode()
            .unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let topology = LowerBoundTopology::build(&tt);
        let q = query(stops);
        let mut pruned = NigiriRaptor::new(&tt, &q, false, Some(&topology)).unwrap();
        let mut full = NigiriRaptor::new(&tt, &q, false, Some(&topology)).unwrap();
        full.early_prune = false;
        let mut pruned_lb = vec![0; tt.coordinates().len()];
        let mut full_lb = pruned_lb.clone();
        for reverse in [false, true] {
            if pruned.reverse != reverse {
                pruned.flip_point_direction(&mut pruned_lb);
                full.flip_point_direction(&mut full_lb);
            }
            let anchor = q.departure_unix_seconds + if reverse { 4 * 3600 } else { 0 };
            pruned.reset_point_arrivals();
            full.reset_point_arrivals();
            // Ping pass (no bounds): pruning is active. Search state and
            // results are identical; retained round labels may only differ
            // where both are strictly worse than the destination bound.
            let ping_examined = (
                pruned.stats_.footpath_edges_examined,
                full.stats_.footpath_edges_examined,
            );
            let limit = step_limit(anchor, reverse);
            let ping = pruned
                .execute_point(&tt, &q, anchor, q.max_boardings, limit)
                .unwrap();
            let b = full
                .execute_point(&tt, &q, anchor, q.max_boardings, limit)
                .unwrap();
            assert!(!ping.is_empty());
            assert_eq!(frontier(&ping), frontier(&b));
            assert_eq!(pruned.best_, full.best_);
            assert_eq!(pruned.time_at_dest_, full.time_at_dest_);
            for k in 0..pruned.round_times_.len() {
                let bound = pruned.time_at_dest_[k];
                for (&x, &y) in pruned.round_times_[k].iter().zip(&full.round_times_[k]) {
                    assert!(
                        x == y || (better(bound, x, reverse) && better(bound, y, reverse)),
                        "ping label within the destination bound changed: reverse={reverse} k={k}"
                    );
                }
            }
            assert!(
                pruned.stats_.footpath_edges_examined - ping_examined.0
                    < full.stats_.footpath_edges_examined - ping_examined.1,
                "ping pass did not prune any footpath: reverse={reverse}"
            );
            // Pong passes exactly as pong.rs drives them: one per ping result,
            // most boardings first, retaining arrivals between pongs.
            let mut ping = ping;
            ping.sort_by_key(|j| std::cmp::Reverse(j.boardings));
            let bounds_a = pruned.fill_ping_bounds(ping[0].boardings);
            let bounds_b = full.fill_ping_bounds(ping[0].boardings);
            pruned.flip_point_direction(&mut pruned_lb);
            full.flip_point_direction(&mut full_lb);
            pruned.set_ping_bounds(bounds_a);
            full.set_ping_bounds(bounds_b);
            for j in &ping {
                let a = pruned
                    .execute_point(&tt, &q, j.dest_time, j.boardings, j.start_time)
                    .unwrap();
                let b = full
                    .execute_point(&tt, &q, j.dest_time, j.boardings, j.start_time)
                    .unwrap();
                assert!(!a.is_empty(), "pong lost ping result: reverse={reverse}");
                assert_eq!(frontier(&a), frontier(&b));
                assert_eq!(pruned.best_, full.best_);
                assert_eq!(pruned.round_times_, full.round_times_);
                assert_eq!(pruned.time_at_dest_, full.time_at_dest_);
            }
            pruned.flip_point_direction(&mut pruned_lb);
            full.flip_point_direction(&mut full_lb);
        }
        assert!(pruned.stats_.footpath_edges_examined < full.stats_.footpath_edges_examined);
    }

    #[test]
    fn unsorted_footpaths_fail_validation() {
        for reverse in [false, true] {
            let mut tt = with_dense_footpaths(network(4, 16), 16);
            // Swap the first stop's two shortest edges in either direction.
            if reverse {
                tt.footpaths_in.swap(0, 1);
            } else {
                tt.footpaths_out.swap(0, 1);
            }
            // Encoding validates the timetable before writing its bytes.
            assert!(tt.encode().is_err());
        }
    }

    fn step_limit(anchor: i64, reverse: bool) -> i64 {
        anchor + if reverse { -2 * 86_400 } else { 2 * 86_400 }
    }

    #[test]
    fn small_rounds_stay_serial() {
        let bytes = network(4, 128).encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let q = query(128);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        pool.install(|| {
            let mut state = NigiriRaptor::new(&tt, &q, false, None).unwrap();
            state.route_workers = 4;
            state
                .execute_point(
                    &tt,
                    &q,
                    q.departure_unix_seconds,
                    3,
                    step_limit(q.departure_unix_seconds, false),
                )
                .unwrap();
            assert_eq!(state.stats_.parallel_route_scan_rounds, 0);
            assert!(state.route_buffers.is_empty());
        });
    }

    #[test]
    fn pong_profiles_match_serial_itineraries_in_both_directions() {
        use crate::routing_common::profile_search::ProfileOptions;
        let mut owned = network(160, 256);
        owned.location_transfer_seconds.fill(0);
        owned.station_transfer_rules.clear();
        owned.footpaths_out.clear();
        owned.footpaths_in.clear();
        owned.footpaths_out_offsets.fill(0);
        owned.footpaths_in_offsets.fill(0);
        for stop in &mut owned.route_stops {
            *stop = PackedStop::new(stop.location(), true, true, true, true).unwrap();
        }
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let topology = LowerBoundTopology::build(&tt);
        let serial = rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .build()
            .unwrap();
        let parallel = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        for reverse in [false, true] {
            let mut q = query(256);
            if reverse {
                q.departure_unix_seconds += 5 * 3600;
            }
            let run = || {
                crate::routing_common::pong::route_pong_with_stats_precomputed(
                    &tt,
                    &q,
                    ProfileOptions {
                        search_window_seconds: 900,
                        min_itineraries: 1,
                        timeout_seconds: 60,
                        ..ProfileOptions::default()
                    },
                    reverse,
                    Some(&topology),
                )
                .unwrap()
            };
            let (a, stats_a) = serial.install(run);
            let (b, stats_b) = parallel.install(run);
            assert!(!a.is_empty());
            assert_eq!(format!("{a:?}"), format!("{b:?}"));
            assert!(!stats_a.profile_budget_exhausted && !stats_b.profile_budget_exhausted);
            assert_eq!(stats_a.pong_iterations, stats_b.pong_iterations);
            assert_eq!(stats_a.pong_interval_from, stats_b.pong_interval_from);
            assert_eq!(stats_a.pong_interval_to, stats_b.pong_interval_to);
            assert_eq!(stats_a.parallel_route_scan_rounds, 0);
            assert!(stats_b.parallel_route_scan_rounds > 0);
        }
    }

    /// Synthetic microbenchmark, not a prediction for the LA production query.
    /// cargo test --release --manifest-path tools/raptor-check/Cargo.toml \
    ///   benchmark_parallel_route_scans -- --ignored --nocapture
    #[test]
    #[ignore]
    fn benchmark_parallel_route_scans() {
        let bytes = network(1024, 256).encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let topology = LowerBoundTopology::build(&tt);
        let q = query(256);
        let mut baseline = None;
        for workers in [1, 2, 4, 8] {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(workers)
                .build()
                .unwrap();
            pool.install(|| {
                let mut state = NigiriRaptor::new(&tt, &q, false, Some(&topology)).unwrap();
                state.route_workers = workers;
                let mut samples = Vec::new();
                let mut scans = Vec::new();
                for run in 0..11 {
                    state.reset_point_arrivals();
                    let old = state.stats_.route_scan_ms;
                    let start = Instant::now();
                    let points = state.execute_point(&tt, &q, q.departure_unix_seconds, 3, step_limit(q.departure_unix_seconds, false)).unwrap();
                    let elapsed = start.elapsed().as_secs_f64() * 1000.0;
                    let signature = frontier(&points);
                    assert!(!signature.is_empty());
                    if let Some(expected) = &baseline { assert_eq!(&signature, expected); }
                    else { baseline = Some(signature); }
                    if run >= 2 {
                        samples.push(elapsed);
                        scans.push(state.stats_.route_scan_ms - old);
                    }
                }
                samples.sort_by(f64::total_cmp);
                scans.sort_by(f64::total_cmp);
                eprintln!("workers={workers} median_point_ms={:.3} median_route_scan_ms={:.3} parallel_rounds={}", samples[4], scans[4], state.stats_.parallel_route_scan_rounds);
            });
        }
    }
}
