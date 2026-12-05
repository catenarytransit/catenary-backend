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
use crate::routing_common::pruning_experiment::{self as pruning, Variant};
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

struct Marks {
    blocks: Vec<u64>,
}
impl Marks {
    fn new(n: usize) -> Self {
        Self {
            blocks: vec![0; n.div_ceil(64)],
        }
    }
    fn set(&mut self, i: usize) {
        self.blocks[i / 64] |= 1 << (i % 64);
    }
    fn test(&self, i: usize) -> bool {
        self.blocks[i / 64] & (1 << (i % 64)) != 0
    }
    fn clear(&mut self) {
        self.blocks.fill(0);
    }
    fn indices(&self) -> Vec<usize> {
        let mut indices = Vec::new();
        for (block, &value) in self.blocks.iter().enumerate() {
            let mut bits = value;
            while bits != 0 {
                indices.push(block * 64 + bits.trailing_zeros() as usize);
                bits &= bits - 1;
            }
        }
        indices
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
    route_start_: Vec<usize>,
    speed_views: Option<Arc<crate::routing_common::precomputed_pruning::SpeedViews>>,
    filtra_point_valid: bool,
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
    /// Footpath early pruning (see `update_footpaths`); only disabled by tests/benchmarks.
    early_prune: bool,
    /// Experimental static same-vehicle certificates; fail open for realtime.
    use_footpath_dominance: bool,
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
            route_start_: vec![0;tt.route_transport_ranges().len()],
            speed_views: if realtime.is_none() && pruning::config().precomputed_graph() {
                topology.transport_index().precomputed_pruning.get().and_then(|p|p.get(pruning::config().speed_mm_s))
            } else {None},
            filtra_point_valid:false,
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
            use_footpath_dominance: realtime.is_none() && if pruning::config().active {
                pruning::config().variant == Variant::Legacy
            } else { std::env::var("EDELWEISS_FOOTPATH_DOMINANCE").as_deref() == Ok("1") },
            route_buffers: Vec::new(),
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
        for row in &mut self.round_times_ {
            row.fill(invalid);
        }
        self.bounds_ = None;
        self.bounds_last_k_ = 0;
    }
    pub(crate) fn flip_point_direction(&mut self, other_lb: &mut Vec<u32>) {
        self.reverse = !self.reverse;
        std::mem::swap(&mut self.lb_, other_lb);
        std::mem::swap(&mut self.dist_to_end_, &mut self.dist_to_start_);
        self.reset_point_arrivals();
    }
    pub(crate) fn fill_ping_bounds(&self, n_rows: usize) -> PingBounds {
        let mut rows: Vec<Vec<DeltaTime>> = Vec::with_capacity(n_rows);
        for k in 0..n_rows {
            let mut row = self.round_times_[k].clone();
            if k != 0 {
                for (at, value) in row.iter_mut().enumerate() {
                    *value = best(*value, rows[k - 1][at], self.reverse);
                }
            }
            // Nigiri fill_bounds only disables bounds for realtime,
            // direction/profile-specific time-dependent footpaths. This
            // static adapter has none; finite GTFS rules are not TD paths.
            rows.push(row);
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
        self.best_.fill(invalid);
        self.tmp_.fill(invalid);
        self.station_mark_.clear();
        self.prev_station_mark_.clear();
        self.route_mark_.clear();
    }
    fn add_start(&mut self, stop: usize, time: DeltaTime) {
        self.best_[stop] = best(time, self.best_[stop], self.reverse);
        self.round_times_[0][stop] = best(time, self.round_times_[0][stop], self.reverse);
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
        let cfg=pruning::config();
        self.filtra_point_valid=false;
        if cfg.precomputed_graph() {
            if self.realtime.is_some() { self.stats_.precomputed_realtime_fallbacks+=1; }
            else if let Some(v)=&self.speed_views {
                debug_assert_eq!(v.speed,cfg.speed_mm_s);
                self.stats_.precomputed_graph_points+=1;
                if cfg.wants_filtra() {
                    if self.allowed_modes!=u16::MAX {self.stats_.filtra_mode_fallbacks+=1;}
                    else if v.window.is_some_and(|w|w.contains(anchor,worst_time_at_dest)) && v.filtra.is_some() {
                        self.filtra_point_valid=true;
                        self.stats_.filtra_graph_points+=1;
                    } else { self.stats_.filtra_window_fallbacks+=1; }
                }
            } else { self.stats_.precomputed_speed_fallbacks+=1; }
        }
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
        // Lazily initialize outside the timed point-search and walking phases.
        // The benchmark prewarms the same cache before any query starts.
        if self.use_footpath_dominance && self.realtime.is_none() {
            self.transports.dominance.get_or_init(||
                crate::routing_common::footpath_dominance::DominanceIndex::build(tt));
        }
        if (pruning::config().gap() || self.use_footpath_dominance) && self.realtime.is_none() {
            self.transports.pruning_gaps.get_or_init(|| pruning::GapIndex::build(tt));
        }
        let start = Instant::now();
        for k in 1..=max_boardings {
            // raptor::execute: fold retained round times into global best.
            for (at, value) in self.best_.iter_mut().enumerate() {
                *value = best(self.round_times_[k][at], *value, self.reverse);
            }
            self.update_time_at_dest(k, self.best_[self.target]);
            self.route_mark_.clear();
            let mark_started=Instant::now();
            let marked = self.station_mark_.indices();
            let occurrences=if cfg.positions() {self.transports.precomputed_pruning.get().and_then(|p|p.occurrences.as_ref())} else {None};
            let mut any_marked = false;
            for &stop in &marked {
                if stop == self.target {
                    continue;
                }
                if let Some(occurrences)=occurrences {
                    for occ in occurrences.at(LocationIdx(stop as u32)) {
                        if !(if self.reverse {occ.reverse}else{occ.forward}) ||
                            !crate::routing_common::mode_filter::allows_route(tt,occ.route,self.allowed_modes) {continue;}
                        let r=occ.route.idx();
                        let step=if self.reverse {tt.stops_on(occ.route).len()-1-occ.position as usize}else{occ.position as usize};
                        if !self.route_mark_.test(r) {self.route_start_[r]=step;}
                        else {self.route_start_[r]=self.route_start_[r].min(step);}
                        any_marked=true;
                        self.route_mark_.set(r);
                        self.stats_.route_occurrences_marked+=1;
                    }
                    continue;
                }
                for &route in tt.routes_at(LocationIdx(stop as u32)) {
                    if !crate::routing_common::mode_filter::allows_route(
                        tt,
                        route,
                        self.allowed_modes,
                    ) {
                        continue;
                    }
                    any_marked = true;
                    self.route_mark_.set(route.idx());
                }
            }
            self.stats_.route_mark_ms+=mark_started.elapsed().as_secs_f64()*1000.0;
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
            self.stats_.route_scan_ms += scan.elapsed().as_secs_f64() * 1000.0;
            self.route_mark_.clear();
            std::mem::swap(&mut self.prev_station_mark_, &mut self.station_mark_);
            self.station_mark_.clear();
            let walking = Instant::now();
            self.update_transfers(tt, k);
            self.update_intermodal_footpaths(k);
            self.update_footpaths(tt, k);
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
        let setup_started=Instant::now();
        let routes = self.route_mark_.indices();
        // Limit memory and scheduling overhead. Each worker keeps one i32 per
        // stop, reset/merged only at touched stops, and shares all input labels.
        let workers = self
            .route_workers
            .min(rayon::current_num_threads())
            .min(routes.len());
        let work: usize = routes
            .iter()
            .map(|&r| {
                let route = RouteIdx(r as u32);
                tt.stops_on(route)
                    .len()
                    .saturating_mul(self.transports.chains(route).len())
            })
            .sum();
        let parallel = workers > 1 && routes.len() >= workers * 8 && work >= 32_768;
        let scan = RouteScan {
            reverse: self.reverse,
            base: self.base_,
            previous: &self.round_times_[k - 1],
            marked: &self.prev_station_mark_,
            route_starts: (pruning::config().positions() && self.transports.precomputed_pruning.get().is_some_and(|p|p.occurrences.is_some())).then_some(&self.route_start_[..]),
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
        self.stats_.route_scan_setup_ms+=setup_started.elapsed().as_secs_f64()*1000.0;
        if !parallel {
            let tmp = &mut self.tmp_;
            let marks = &mut self.station_mark_;
            for route in routes {
                scan.update_route(tt, RouteIdx(route as u32), &mut self.stats_, |loc, time| {
                    tmp[loc] = best(time, tmp[loc], scan.reverse);
                    marks.set(loc);
                });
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
        let pruning_config = pruning::config();
        self.route_buffers[..workers]
            .par_iter_mut()
            .enumerate()
            .for_each(|(worker, buffer)| pruning::scoped(pruning_config, || {
                buffer.reset(scan.reverse);
                let RouteBuffer {
                    arrivals,
                    touched,
                    stats,
                    ..
                } = buffer;
                for &route in routes.iter().skip(worker).step_by(workers) {
                    scan.update_route(tt, RouteIdx(route as u32), stats, |loc, time| {
                        if arrivals[loc] == if scan.reverse { NEG_INF } else { INF } {
                            touched.push(loc);
                        }
                        arrivals[loc] = best(time, arrivals[loc], scan.reverse);
                    });
                }
            }));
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
                walk.max(tt.location_transfer_seconds()[from])
                    .max(tt.location_transfer_seconds()[to]),
            )
        } else {
            transfer_duration(tt, from, to, walk)
        }
    }
    fn update_transfers(&mut self, tt: &ZeroCopyTimetable<'_>, k: usize) {
        for stop in self.prev_station_mark_.indices() {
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
        }
        if improves && self.reachable(k, target, time) && self.within_bounds(tt, k, target, time) {
            self.round_times_[k][target] = time;
            self.best_[target] = time;
            self.station_mark_.set(target);
            self.stats_.labels_improved += 1;
        }
    }
    fn update_intermodal_footpaths(&mut self, k: usize) {
        for stop in self.prev_station_mark_.indices() {
            let duration = self.dist_to_end_[stop];
            if duration == u32::MAX || self.tmp_[stop] == self.invalid() {
                continue;
            }
            let time = shift_delta(self.tmp_[stop], duration, self.reverse);
            if !better(self.time_at_dest_[k], time, self.reverse) {
                self.round_times_[k][self.target] = time;
                self.best_[self.target] = time;
                self.update_time_at_dest(k, time);
            }
        }
    }
    /// A replacement is an actual ready label marked for the next route scan,
    /// never merely another candidate which may itself be removed. This keeps
    /// certificates acyclic and distinguishes repeated visits by occurrence.
    fn transfer_witness(&self, tt: &ZeroCopyTimetable<'_>, k: usize,
        from: usize, fp: crate::routing_common::timetable::PackedFootpath,
        paths: &[crate::routing_common::timetable::PackedFootpath], ready: DeltaTime,
        mode: Variant) -> (bool, u64, u64) {
        let b = fp.target();
        let reverse = self.reverse;
        let gap_mode = matches!(mode, Variant::Single | Variant::Multi | Variant::Combined);
        let gaps = if gap_mode { self.transports.pruning_gaps.get() } else { None };
        if gap_mode && gaps.is_none() { return (false,0,0); }
        let candidates: Vec<_> = paths.iter().take(16).copied().filter(|a| {
            a.target() != b && a.target().idx() != from &&
                self.station_mark_.test(a.target().idx()) &&
                self.round_times_[k][a.target().idx()] != self.invalid()
        }).collect();
        if gap_mode && candidates.is_empty() { return (false,0,0); }
        let mut common = (1u32 << candidates.len())-1;
        let mut invalid_speed = 0;
        let mut probes = 0;
        let mut occurrences = 0;
        for &route in tt.routes_at(b) {
            if !crate::routing_common::mode_filter::allows_route(tt,route,self.allowed_modes) { continue; }
            let stops = tt.stops_on(route);
            for (j,stop) in stops.iter().enumerate() {
                if stop.location()!=b || !(if reverse { stop.inbound() && j>0 }
                    else { stop.outbound() && j+1<stops.len() }) { continue; }
                occurrences += 1;
                // Bound work; failure to finish a proof always retains the edge.
                if occurrences > 32 { return (false,invalid_speed,probes); }
                if gap_mode {
                    let mut mask = 0u32;
                    for (ci,a) in candidates.iter().enumerate() {
                        for (i,earlier) in stops.iter().enumerate() {
                            if earlier.location()!=a.target() ||
                                !(if reverse { i>j && earlier.inbound() && (!stop.wheelchair_in() || earlier.wheelchair_in()) }
                                  else { i<j && earlier.outbound() && (!stop.wheelchair_out() || earlier.wheelchair_out()) }) { continue; }
                            let Some(gap) = gaps.and_then(|g|g.gap(route,i,j,reverse)) else { continue; };
                            let ar = self.round_times_[k][a.target().idx()];
                            let saving = if reverse { i64::from(ar)-i64::from(ready) } else { i64::from(ready)-i64::from(ar) };
                            if saving >= 0 && saving as u64 >= gap { mask |= 1<<ci; break; }
                            // Instrument nominal witnesses invalidated by the requested transfer cost.
                            let (sa,ta,sb,tb) = if reverse {(a.target().idx(),from,b.idx(),from)}
                                else {(from,a.target().idx(),from,b.idx())};
                            if let (Some(na),Some(nb))=(transfer_duration(tt,sa,ta,a.seconds()),transfer_duration(tt,sb,tb,fp.seconds())) {
                                if nb.checked_sub(na).is_some_and(|v|u64::from(v)>=gap) && pruning::config().speed_mm_s!=1200 {
                                    invalid_speed += 1;
                                }
                            }
                        }
                    }
                    if mask==0 { return (false,invalid_speed,probes); }
                    common &= mask;
                    if mode==Variant::Single && common==0 { return (false,invalid_speed,probes); }
                    continue;
                }
                let slot = if reverse { j*2-1 } else { j*2 };
                for chain in self.transports.chains(route) {
                    let mut stats = RaptorStats::default();
                    let selected = chain.select(tt,slot,self.to_unix(ready),reverse,
                        self.to_unix(self.time_at_dest_[k]),0,&mut stats);
                    probes += stats.transport_lookup_probes;
                    if probes > 2048 { return (false,invalid_speed,probes); }
                    let Some(selected)=selected else { continue; };
                    let Some(events)=tt.events_for_transport(selected.transport) else { return (false,invalid_speed,probes); };
                    let first = self.base_ + selected.start_day as i64*86_400
                        + i64::from(tt.transport_first_dep_offset()[selected.transport.idx()].seconds());
                    if mode==Variant::Window {
                        let covered = stops.iter().enumerate().any(|(i,a)| {
                            if !(if reverse { i>j && a.inbound() && (!stop.wheelchair_in() || a.wheelchair_in()) }
                                else { i<j && a.outbound() && (!stop.wheelchair_out() || a.wheelchair_out()) }) { return false; }
                            let loc=a.location().idx();
                            if !candidates.iter().any(|x|x.target()==a.location()) {return false;}
                            let event=first+i64::from(events[if reverse {i*2-1} else {i*2}].seconds());
                            !better(event,self.to_unix(self.round_times_[k][loc]),reverse)
                        });
                        if !covered { return (false,invalid_speed,probes); }
                    } else {
                        // ULTRA-inspired two-ride witness: the current round
                        // already reaches EVERY alighting state of the next
                        // FIFO vehicle no later, with one fewer boarding.
                        // FILTRA also permits separate ready and egress witnesses.
                        for (i,a) in stops.iter().enumerate() {
                            if !(if reverse { i<j && a.outbound() } else { i>j && a.inbound() }) {continue;}
                            let loc=a.location().idx();
                            let event=first+i64::from(events[if reverse {i*2} else {i*2-1}].seconds());
                            let Ok(t)=i32::try_from(event-self.base_) else {return (false,invalid_speed,probes);};
                            if self.tmp_[loc]!=self.invalid() && !better(t,self.tmp_[loc],reverse) {continue;}
                            if mode!=Variant::Filtra || !self.state_witness(tt,k,loc,t) {
                                return (false,invalid_speed,probes);
                            }
                        }
                    }
                }
            }
        }
        (occurrences!=0,invalid_speed,probes)
    }

    /// State-aware witness: arbitrary egress must be covered independently
    /// from boarding-ready states. Check reflexive and every one-hop edge.
    fn state_witness(&self, tt: &ZeroCopyTimetable<'_>, k: usize, loc: usize, t: DeltaTime) -> bool {
        let reverse=self.reverse;
        let egress=self.dist_to_end_[loc];
        if egress!=u32::MAX && !better(self.time_at_dest_[k],shift_delta(t,egress,reverse),reverse) {
            // Retain equality and any candidate that could improve egress.
            return false;
        }
        let ready_covered=|to:usize,d:u32| self.station_mark_.test(to) &&
            better(self.round_times_[k][to],shift_delta(t,d,reverse),reverse);
        if let Some(d)=self.transfer_duration(tt,loc,loc,0) {
            if !ready_covered(loc,d) {return false;}
        }
        let paths=if reverse {tt.footpaths_to(LocationIdx(loc as u32))} else {tt.footpaths_from(LocationIdx(loc as u32))};
        if paths.len()>64 {return false;}
        for fp in paths {
            let to=fp.target().idx();
            let (a,b)=if reverse {(to,loc)} else {(loc,to)};
            if let Some(d)=self.transfer_duration(tt,a,b,fp.query_seconds()) {
                if !ready_covered(to,d) {return false;}
            }
        }
        true
    }

    fn update_footpaths(&mut self, tt: &ZeroCopyTimetable<'_>, k: usize) {
        let prune = self.early_prune;
        let cfg = pruning::config();
        let transports = Arc::clone(&self.transports);
        // A static same-vehicle proof is a candidate, not permission to erase
        // a stop label. PING exports intermediate rows to the opposite search,
        // and a forward boarding proof does not certify reverse ready states.
        // Only bounded forward PONG may suppress a candidate, after checking
        // that every replacement is actually marked in this round.
        let guarded = self.bounds_last_k_ != 0 && !self.reverse && self.realtime.is_none();
        let dominance = (guarded && self.use_footpath_dominance)
            .then(|| transports.dominance.get().expect("dominance initialized before point search"));
        let dynamic = self.bounds_last_k_ != 0 && (cfg.gap() || cfg.event());
        let view=self.speed_views.clone();
        // FILTRA has its own two-ride proof and window checks. Hybrid starts
        // from this graph, never from the unconditional same-vehicle mask.
        let filtra = view.as_ref().and_then(|v| {
            if cfg.wants_filtra() && self.filtra_point_valid { v.filtra.as_ref() } else { None }
        });
        let candidate_view = if guarded { view.as_ref().and_then(|v|match cfg.variant {
            Variant::ParametricLegacy=>v.single.as_ref().map(|x|(x,Variant::ParametricLegacy)),
            Variant::PrecomputedMulti=>v.multi.as_ref().map(|x|(x,Variant::PrecomputedMulti)),
            Variant::Hybrid|Variant::AllPrecomputed if self.filtra_point_valid=>
                v.hybrid.as_ref().map(|x|(x,Variant::Hybrid)),
            Variant::Hybrid|Variant::AllPrecomputed=>v.multi.as_ref().map(|x|(x,Variant::PrecomputedMulti)),
            _=>None,
        }) } else { None };
        let froms = self.prev_station_mark_.indices();
        for from in froms {
            let tmp = self.tmp_[from];
            if tmp == self.invalid() { continue; }
            let full = if self.reverse { tt.footpaths_to(LocationIdx(from as u32)) }
                else { tt.footpaths_from(LocationIdx(from as u32)) };
            let paths = if let Some(index)=filtra {
                let paths=index.paths(LocationIdx(from as u32),self.reverse);
                self.stats_.filtra_edges_avoided+=full.len().saturating_sub(paths.len()) as u64;
                paths
            } else { full };
            let candidates = candidate_view.map(|(index,variant)|
                (index.paths(LocationIdx(from as u32),false),variant))
                .or_else(||dominance.map(|index|(index.paths(LocationIdx(from as u32),false),Variant::Legacy)));
            'blocks: for block in paths.chunks(16) {
                if cfg.blocks() && self.bounds_last_k_ != 0 {
                    let min_lb = block.iter().map(|fp|self.lb_[fp.target().idx()]).min().unwrap_or(u32::MAX);
                    if min_lb==u32::MAX || better(self.time_at_dest_[k],
                        shift_delta(tmp,block[0].query_seconds().saturating_add(min_lb),self.reverse),self.reverse) {
                        self.stats_.footpath_blocks_skipped += 1;
                        self.stats_.footpath_edges_skipped_by_blocks += block.len() as u64;
                        continue;
                    }
                }
                for &fp in block {
                    let walk = fp.query_seconds();
                    if prune && better(self.time_at_dest_[k],shift_delta(tmp,walk,self.reverse),self.reverse) {break 'blocks;}
                    self.stats_.footpath_edges_examined += 1;
                    let to = fp.target().idx();
                    let (a,b) = if self.reverse {(to,from)} else {(from,to)};
                    let Some(duration) = self.transfer_duration(tt,a,b,walk) else {continue;};
                    let ready=shift_delta(tmp,duration,self.reverse);
                    // A retained witness can itself have been rejected by a
                    // destination bound. In that case B must still be relaxed.
                    // Preserve endpoint labels and require actual ready labels
                    // for every boardable occurrence (including repeat visits).
                    if let Some((retained,variant))=candidates {
                        if self.dist_to_end_[to]==u32::MAX && self.dist_to_start_[to]==u32::MAX
                            && better(ready,self.best_[to],self.reverse)
                            && self.reachable(k,to,ready) && self.within_bounds(tt,k,to,ready)
                            && !retained_has_edge(retained,fp)
                        {
                            let mode=if matches!(variant,Variant::Legacy|Variant::ParametricLegacy) {
                                Variant::Single
                            } else { Variant::Multi };
                            let (skip,invalid,probes)=self.transfer_witness(tt,k,from,fp,retained,ready,mode);
                            self.stats_.certificates_invalidated_by_speed+=invalid;
                            self.stats_.certificate_transport_probes+=probes;
                            if skip {
                                match variant {
                                    Variant::Legacy=>self.stats_.footpaths_pruned_by_certificate+=1,
                                    Variant::ParametricLegacy=>self.stats_.precomputed_single_edges_avoided+=1,
                                    Variant::PrecomputedMulti=>self.stats_.precomputed_multi_edges_avoided+=1,
                                    Variant::Hybrid=>self.stats_.hybrid_edges_avoided+=1,
                                    _=>{}
                                }
                                continue;
                            }
                        }
                    }
                    if dynamic && self.realtime.is_some() {
                        self.stats_.certificates_invalidated_by_realtime += 1;
                    } else if dynamic && better(ready,self.best_[to],self.reverse) &&
                        self.reachable(k,to,ready) && self.within_bounds(tt,k,to,ready) {
                        let (skip,invalid,probes)=self.transfer_witness(tt,k,from,fp,paths,ready,cfg.variant);
                        self.stats_.certificates_invalidated_by_speed += invalid;
                        self.stats_.certificate_transport_probes += probes;
                        if skip {
                            match cfg.variant {
                                Variant::Single => self.stats_.footpaths_pruned_by_certificate += 1,
                                Variant::Multi | Variant::Combined => self.stats_.footpaths_pruned_by_multiple_witnesses += 1,
                                Variant::Window => self.stats_.footpaths_pruned_by_window += 1,
                                Variant::Ultra => self.stats_.ultra_witness_prunes += 1,
                                Variant::Filtra => self.stats_.filtra_witness_prunes += 1,
                                _=>{}
                            }
                            continue;
                        }
                    }
                    self.update_ready(tt,k,to,ready);
                }
            }
        }
    }
}

// Rows retain the timetable's duration order. Restrict the equality scan to
// the tied duration group; target order within that group is not assumed.
fn retained_has_edge(row: &[crate::routing_common::timetable::PackedFootpath],
    edge: crate::routing_common::timetable::PackedFootpath) -> bool {
    let first=row.partition_point(|p|p.seconds()<edge.seconds());
    row[first..].iter().take_while(|p|p.seconds()==edge.seconds()).any(|p|*p==edge)
}

/// Nigiri within_bounds compensates for the station change already in the
/// PING label. Gentian also stores reflexive GTFS minima separately: use the
/// same finite change as update_transfers, rather than disabling the bound.
pub(crate) fn bound_transfer_seconds(
    tt: &ZeroCopyTimetable<'_>,
    stop: usize,
    has_rule: bool,
) -> u32 {
    let station = tt.location_transfer_seconds()[stop];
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
        walk.max(tt.location_transfer_seconds()[from])
            .max(tt.location_transfer_seconds()[to])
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
    route_starts: Option<&'a [usize]>,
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
        stats: &mut RaptorStats,
        mut emit: impl FnMut(usize, DeltaTime),
    ) {
        stats.routes_scanned += 1;
        let stops = tt.stops_on(route);
        // Gentian coalesces FIFO chains under a public route. Each chain is
        // an independent Nigiri loader route for transport selection.
        let transports = self.transports;
        let pos_at = |step: usize| if self.reverse { stops.len()-1-step } else { step };
        let (start_step, end_step) = if let Some(starts)=self.route_starts {
            let start=starts[route.idx()];
            stats.route_prefix_events_skipped+=(start*transports.chains(route).len()) as u64;
            (start,stops.len())
        } else if pruning::config().range() {
            let start = (0..stops.len()).find(|&step| {
                let p = pos_at(step); let stop = stops[p]; let loc = stop.location().idx();
                (if self.reverse { stop.inbound() && p > 0 } else { stop.outbound() && p+1 < stops.len() })
                    && self.marked.test(loc) && self.previous[loc] != if self.reverse { NEG_INF } else { INF }
            }).unwrap_or(stops.len());
            let end = (start..stops.len()).rfind(|&step| {
                let p = pos_at(step); let stop = stops[p];
                (if self.reverse { stop.outbound() && p+1 < stops.len() } else { stop.inbound() && p>0 })
                    && self.lower_bounds[stop.location().idx()] != u32::MAX
            }).map_or(start, |step| step+1);
            stats.route_prefix_events_skipped += (start * transports.chains(route).len()) as u64;
            stats.route_suffix_events_skipped += ((stops.len()-end)*transports.chains(route).len()) as u64;
            (start,end)
        } else { (0,stops.len()) };
        for chain in transports.chains(route) {
            let mut onboard: Option<(DeltaTime, &[Delta])> = None;
            for step in start_step..end_step {
                let pos = if self.reverse {
                    stops.len() - step - 1
                } else {
                    step
                };
                let stop = stops[pos];
                let loc = stop.location().idx();
                stats.stop_events_scanned += 1;
                let finish = if self.reverse {
                    stop.outbound() && pos + 1 < stops.len()
                } else {
                    stop.inbound() && pos > 0
                };
                if finish && let Some((first, events)) = &onboard {
                    let slot = if self.reverse { pos * 2 } else { pos * 2 - 1 };
                    let by_transport = first + events[slot].seconds() as DeltaTime;
                    if self.lower_bounds[loc] != u32::MAX
                        && !better(
                            self.destination_bound,
                            shift_delta(by_transport, self.lower_bounds[loc], self.reverse),
                            self.reverse,
                        )
                        && self.ping_bounds.is_none_or(|row| {
                            !better(
                                shift_delta(
                                    row[loc],
                                    bound_transfer_seconds(tt, loc, self.transfer_sensitive[loc]),
                                    self.reverse,
                                ),
                                by_transport,
                                self.reverse,
                            )
                        })
                    {
                        emit(loc, by_transport);
                        stats.labels_improved += 1;
                    }
                }
                let start = if self.reverse {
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
                let slot = if self.reverse { pos * 2 - 1 } else { pos * 2 };
                let onboard_time = onboard
                    .as_ref()
                    .map(|(first, events)| first + events[slot].seconds() as DeltaTime);
                if ready == if self.reverse { NEG_INF } else { INF }
                    || onboard_time.is_some_and(|t| better(t, ready, self.reverse))
                {
                    stats.transport_lookup_skipped_onboard += 1;
                    continue;
                }
                let Some(selected) = chain.select_filtered(
                    tt,
                    slot,
                    self.base + i64::from(ready),
                    self.reverse,
                    self.base + i64::from(self.destination_bound),
                    self.lower_bounds[loc],
                    stats,
                    |transport, day| {
                        self.realtime.is_none_or(|rt| {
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
                        self.reverse,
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
        to.active_column_mask_probes+=from.active_column_mask_probes;
        to.active_columns_skipped+=from.active_columns_skipped;
        to.route_prefix_events_skipped += from.route_prefix_events_skipped;
        to.route_suffix_events_skipped += from.route_suffix_events_skipped;
        to.transport_calendar_days_skipped += from.transport_calendar_days_skipped;
        to.transport_columns_skipped_by_calendar += from.transport_columns_skipped_by_calendar;
    }
}

#[cfg(test)]
mod parallel_tests {
    use super::*;
    use crate::routing_common::timetable::*;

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
    fn same_trip_dominance_preserves_point_frontiers() {
        let stops = 128;
        let mut owned = network(3, stops);
        // Make every source offer an upstream boarding and a much longer
        // downstream boarding, with exact mirrored inbound CSR.
        owned.footpaths_out.clear();
        owned.footpaths_in.clear();
        owned.footpaths_out_offsets = vec![0];
        owned.footpaths_in_offsets = vec![0];
        let mut incoming = vec![Vec::new(); stops];
        for s in 0..stops {
            for (t, secs) in [(s + 1, 60), (s + 2, 600)] {
                if t < stops {
                    owned.footpaths_out.push(PackedFootpath::new(LocationIdx(t as u32), secs).unwrap());
                    incoming[t].push((s, secs));
                }
            }
            owned.footpaths_out_offsets.push(owned.footpaths_out.len() as u32);
        }
        for row in &mut incoming {
            row.sort_by_key(|&(s, secs)| (secs, s));
            for &(s, secs) in row.iter() {
                owned.footpaths_in.push(PackedFootpath::new(LocationIdx(s as u32), secs).unwrap());
            }
            owned.footpaths_in_offsets.push(owned.footpaths_in.len() as u32);
        }
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let topo = LowerBoundTopology::build(&tt);
        let index = topo.transports.dominance.get_or_init(|| crate::routing_common::footpath_dominance::DominanceIndex::build(&tt));
        assert!(!index.certificates.is_empty());
        for cert in &index.certificates {
            assert!(index.paths(cert.source, false).contains(&cert.replacement));
            assert!(!index.paths(cert.source, false).contains(&cert.removed));
            assert!(!index.paths(cert.removed.target(), true).contains(
                &PackedFootpath::new(cert.source, cert.removed.seconds()).unwrap()));
            for w in &cert.witnesses {
                assert!(w.upstream < w.downstream);
                assert_eq!(tt.stops_on(w.route)[w.upstream].location(), cert.replacement.target());
            }
        }
        let q = query(stops);
        for reverse in [false, true] {
            let anchor = q.departure_unix_seconds + if reverse { 4 * 3600 } else { 0 };
            let mut baseline = NigiriRaptor::new(&tt, &q, reverse, Some(&topo)).unwrap();
            let mut reduced = NigiriRaptor::new(&tt, &q, reverse, Some(&topo)).unwrap();
            baseline.use_footpath_dominance = false;
            reduced.use_footpath_dominance = true;
            let limit = shift(anchor, q.max_duration_seconds, reverse);
            let a = baseline.execute_point(&tt, &q, anchor, q.max_boardings, limit).unwrap();
            let b = reduced.execute_point(&tt, &q, anchor, q.max_boardings, limit).unwrap();
            assert_eq!(frontier(&a), frontier(&b), "reverse={reverse}");
            // Unbounded PING/point search must never suppress an intermediate
            // label using a same-vehicle boarding certificate.
            assert_eq!(reduced.stats_.footpaths_pruned_by_certificate, 0);
        }
    }

    #[test]
    fn guarded_dominance_requires_marked_ready_witness() {
        let bytes=network(3,128).encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let topo=LowerBoundTopology::build(&tt);
        topo.transports.pruning_gaps.get_or_init(||pruning::GapIndex::build(&tt));
        let q=query(128);
        let mut state=NigiriRaptor::new(&tt,&q,false,Some(&topo)).unwrap();
        let a=PackedFootpath::new(LocationIdx(1),60).unwrap();
        let b=PackedFootpath::new(LocationIdx(2),600).unwrap();
        // A can replace B on all routes, but only if A is actually marked
        // with a sufficiently early label in this boarding round.
        state.round_times_[1][1]=100;
        assert!(!state.transfer_witness(&tt,1,0,b,&[a],600,Variant::Single).0);
        state.station_mark_.set(1);
        state.round_times_[1][1]=599;
        assert!(!state.transfer_witness(&tt,1,0,b,&[a],600,Variant::Single).0);
        state.round_times_[1][1]=100;
        assert!(state.transfer_witness(&tt,1,0,b,&[a],600,Variant::Single).0);
    }

    #[test]
    fn retained_candidate_lookup_handles_equal_costs() {
        let a=PackedFootpath::new(LocationIdx(3),60).unwrap();
        let b=PackedFootpath::new(LocationIdx(1),60).unwrap();
        let c=PackedFootpath::new(LocationIdx(2),90).unwrap();
        assert!(retained_has_edge(&[a,b,c],b));
        assert!(!retained_has_edge(&[a,c],b));
        assert!(retained_has_edge(&[a,c],c));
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
