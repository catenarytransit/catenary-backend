use crate::routing_common::realtime_region::{RegionRtPattern, RegionRtRun};
use crate::routing_common::timetable::{LocationIdx, RouteIdx, TransportIdx, ZeroCopyTimetable};
use anyhow::{Result, ensure};
use serde::Serialize;

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::time::Instant;

const INF: i64 = i64::MAX / 4;

/// Detailed diagnostics are opt-in and are collected in separate, untimed
/// benchmark passes. Worker-local counters merge after parallel scanning.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct DiagnosticWork {
    pub route_scans: u64,
    pub stop_slots: u64,
    pub lookup_calls: u64,
    pub lookup_probes: u64,
    pub label_emissions_or_improvements: u64,
    pub footpaths_examined: u64,
    pub rounds: u64,
    pub chain_scans: u64,
    pub slots_onboard: u64,
    pub slots_before_boarding: u64,
    pub boarding_attempts: u64,
    pub route_scan_ms: f64,
    pub route_mark_ms: f64,
    pub walking_ms: f64,
    pub elapsed_ms: f64,
}
impl DiagnosticWork {
    pub(crate) fn snapshot(s:&RaptorStats)->Self {
        Self{route_scans:s.routes_scanned,stop_slots:s.stop_events_scanned,
            lookup_calls:s.transport_lookup_calls,lookup_probes:s.transport_lookup_probes,
            label_emissions_or_improvements:s.labels_improved,footpaths_examined:s.footpath_edges_examined,
            rounds:s.rounds,route_scan_ms:s.route_scan_ms,route_mark_ms:s.mhypraptor_route_mark_ms,
            walking_ms:s.walking_ms,..Self::default()}
    }
    pub(crate) fn difference(self,before:Self)->Self {
        Self{
            route_scans:self.route_scans.saturating_sub(before.route_scans),
            stop_slots:self.stop_slots.saturating_sub(before.stop_slots),
            lookup_calls:self.lookup_calls.saturating_sub(before.lookup_calls),
            lookup_probes:self.lookup_probes.saturating_sub(before.lookup_probes),
            label_emissions_or_improvements:self.label_emissions_or_improvements.saturating_sub(before.label_emissions_or_improvements),
            footpaths_examined:self.footpaths_examined.saturating_sub(before.footpaths_examined),
            rounds:self.rounds.saturating_sub(before.rounds),
            chain_scans:self.chain_scans.saturating_sub(before.chain_scans),
            slots_onboard:self.slots_onboard.saturating_sub(before.slots_onboard),
            slots_before_boarding:self.slots_before_boarding.saturating_sub(before.slots_before_boarding),
            boarding_attempts:self.boarding_attempts.saturating_sub(before.boarding_attempts),
            route_scan_ms:(self.route_scan_ms-before.route_scan_ms).max(0.0),
            route_mark_ms:(self.route_mark_ms-before.route_mark_ms).max(0.0),
            walking_ms:(self.walking_ms-before.walking_ms).max(0.0),
            elapsed_ms:(self.elapsed_ms-before.elapsed_ms).max(0.0),
        }
    }
    pub(crate) fn add(&mut self,other:&Self){
        self.route_scans += other.route_scans;
        self.stop_slots += other.stop_slots;
        self.lookup_calls += other.lookup_calls;
        self.lookup_probes += other.lookup_probes;
        self.label_emissions_or_improvements += other.label_emissions_or_improvements;
        self.footpaths_examined += other.footpaths_examined;
        self.rounds += other.rounds;
        self.chain_scans += other.chain_scans;
        self.slots_onboard += other.slots_onboard;
        self.slots_before_boarding += other.slots_before_boarding;
        self.boarding_attempts += other.boarding_attempts;
        self.route_scan_ms += other.route_scan_ms;
        self.route_mark_ms += other.route_mark_ms;
        self.walking_ms += other.walking_ms;
        self.elapsed_ms += other.elapsed_ms;
    }
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct DiagnosticLookup {
    pub binary_search_probes: u64,
    pub candidate_probes: u64,
    pub original_calendar_rejected: u64,
    pub retained_calendar_rejected: u64,
    pub partition_rejected: u64,
    pub realtime_rejected: u64,
    pub other_filter_rejected: u64,
    pub invalid_service_day: u64,
    pub successes: u64,
    pub exhausted: u64,
    pub bound_prunes: u64,
    pub inactive_event_days: u64,
}
impl DiagnosticLookup{
    fn add(&mut self,other:&Self){
        self.binary_search_probes += other.binary_search_probes;
        self.candidate_probes += other.candidate_probes;
        self.original_calendar_rejected += other.original_calendar_rejected;
        self.retained_calendar_rejected += other.retained_calendar_rejected;
        self.partition_rejected += other.partition_rejected;
        self.realtime_rejected += other.realtime_rejected;
        self.other_filter_rejected += other.other_filter_rejected;
        self.invalid_service_day += other.invalid_service_day;
        self.successes += other.successes;
        self.exhausted += other.exhausted;
        self.bound_prunes += other.bound_prunes;
        self.inactive_event_days += other.inactive_event_days;
    }
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct DiagnosticMark {
    pub entries: u64,
    pub partition_rejected: u64,
    pub calendar_rejected: u64,
    pub direction_rejected: u64,
    pub mode_rejected: u64,
    pub duplicates: u64,
    pub new_marks: u64,
    pub elapsed_ms:f64,
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct DetailedRaptorDiagnostics {
    pub endpoint_activation:Option<serde_json::Value>,
    pub original_routes:std::collections::BTreeMap<u32,DiagnosticWork>,
    pub compressed_routes:std::collections::BTreeMap<u32,DiagnosticWork>,
    pub phases:std::collections::BTreeMap<String,DiagnosticWork>,
    pub original_lookup:DiagnosticLookup,
    pub compressed_lookup:DiagnosticLookup,
    pub original_mark:DiagnosticMark,
    pub compressed_mark:DiagnosticMark,
    pub cross_cell_footpaths_examined:u64,
    pub same_cell_or_unserved_footpaths_examined:u64,
    pub transfer_labels_improved:u64,
    pub transfer_labels_dominated:u64,
    pub transfer_labels_bound_pruned:u64,
    pub reconstruction_ms:f64,
}
impl DetailedRaptorDiagnostics{
    pub(crate) fn merge_worker(&mut self,other:&Self){
        for (&route,work) in &other.original_routes{
            self.original_routes.entry(route).or_default().add(work);
        }
        for (&route,work) in &other.compressed_routes{
            self.compressed_routes.entry(route).or_default().add(work);
        }
        self.original_lookup.add(&other.original_lookup);
        self.compressed_lookup.add(&other.compressed_lookup);
    }
}
impl RaptorStats{
    pub(crate) fn diagnostic_lookup(&mut self,compressed:bool)->Option<&mut DiagnosticLookup>{
        self.detailed.as_deref_mut().map(|d|if compressed{&mut d.compressed_lookup}else{&mut d.original_lookup})
    }
    pub(crate) fn record_diagnostic_scan(&mut self,route:u32,compressed:bool,
        before:Option<(DiagnosticWork,Instant)>,chain_scans:u64,onboard:u64,
        before_boarding:u64,boarding_attempts:u64){
        let Some((before,started))=before else{return;};
        let mut work=DiagnosticWork::snapshot(self).difference(before);
        work.elapsed_ms=started.elapsed().as_secs_f64()*1000.0;
        work.chain_scans=chain_scans;
        work.slots_onboard=onboard;
        work.slots_before_boarding=before_boarding;
        work.boarding_attempts=boarding_attempts;
        if let Some(d)=self.detailed.as_deref_mut(){
            let routes=if compressed{&mut d.compressed_routes}else{&mut d.original_routes};
            routes.entry(route).or_default().add(&work);
        }
    }
}

/// Work counters describe the search, not allocations in OSR or metadata hydration.
/// Keep the fields additive so production logs remain comparable across revisions.
#[derive(Clone, Debug, Default, Serialize)]
pub struct RaptorStats {
    pub rounds: u64,
    pub marked_stops: u64,
    pub routes_scanned: u64,
    pub mhypraptor_allowed_routes: Option<u64>,
    pub mhypraptor_total_routes: u64,
    pub mhypraptor_setup_ms: f64,
    pub mhypraptor_total_cells: u64,
    pub mhypraptor_active_cells: Option<u64>,
    pub mhypraptor_restricted_routes: u64,
    pub mhypraptor_groups_considered: u64,
    pub mhypraptor_groups_scanned: u64,
    pub mhypraptor_source_cells: u64,
    pub mhypraptor_target_cells: u64,
    pub mhypraptor_expanded_routes: u64,
    pub mhypraptor_compressed_stop_events: u64,
    /// Masked stop slots processed through the original FIFO kernel.
    pub mhypraptor_native_stop_events: u64,
    pub mhypraptor_route_mark_ms: f64,
    pub transport_days_tested: u64,
    pub active_transport_days: u64,
    pub stop_events_scanned: u64,
    /// RT run sections tested in the per-run bidirectional scanner.
    pub realtime_ride_candidates: u64,
    /// RT ride endpoint relaxations improving a previous-round label.
    pub realtime_label_improvements: u64,
    pub footpath_edges_examined: u64,
    pub mhypraptor_footpaths_no_boarding:u64,
    pub mhypraptor_footpaths_pruned:u64,
    pub walking_heap_pushes: u64,
    pub labels_improved: u64,
    pub labels_dominated: u64,
    pub round_copy_bytes: u64,
    pub route_scan_ms: f64,
    /// Rounds whose routes were scanned concurrently (PONG remains ordered).
    pub parallel_route_scan_rounds: u64,
    /// Largest number of route-scan workers used by this query; zero if serial.
    pub route_scan_workers: u64,
    /// Included in route_scan_ms; excludes worker execution.
    pub route_scan_merge_ms: f64,
    pub walking_ms: f64,
    /// Time spent constructing the destination-directed admissible lower
    /// bounds from Gentian's compressed route timing profiles and footpaths.
    pub profile_lower_bounds_ms: f64,
    pub profile_lower_bound_nodes: u64,
    pub profile_lower_bound_edges: u64,
    /// Number of point solves executed over timetable start events.
    pub profile_searches: u64,
    /// Shared-state timetable events processed (not full point searches).
    pub profile_anchor_events: u64,
    /// Timetable anchors enumerated from real reachable boarding/alighting events.
    pub profile_events_enumerated: u64,
    /// Full transit journeys reconstructed by the incremental engine.
    pub profile_journeys_reconstructed: u64,
    /// Reconstructed journeys discarded by strict timetable validation.
    pub profile_journeys_rejected: u64,
    /// Terminal snapshots reused after early validation during route scanning.
    pub profile_terminal_reconstruction_reused: u64,
    /// One-shot reference RAPTOR searches used to recover empty profiles.
    pub profile_fallback_searches: u64,
    /// Geometric expansions of the requested departure/arrival interval.
    pub profile_interval_extensions: u64,
    /// True when the event interval scan was interrupted by its work/time budget.
    pub profile_budget_exhausted: bool,
    /// Pareto journeys excluded by the post-search journey-quality policy.
    pub profile_duration_filtered: u64,
    /// Number of FIFO binary-search probes and inactive-service skips.
    pub transport_lookup_probes: u64,
    pub transport_lookup_calls: u64,
    pub transport_lookup_skipped_onboard: u64,
    pub transport_bound_prunes: u64,
    pub profile_start_labels: u64,
    pub profile_boundary_events: u64,
    pub profile_compact_ms: f64,
    pub profile_fallback_ms: f64,
    /// PONG cursor advances (each iteration contains one ping and its pongs).
    pub pong_iterations: u64,
    pub pong_forward_searches: u64,
    pub pong_backward_searches: u64,
    /// PONG executions skipped because the matching result is already known.
    pub pong_known_result_hits: u64,
    /// Prior-result destination limits supplied to subsequent PING executions.
    pub pong_seeded_destination_bounds: u64,
    /// Completed half-open PONG departure/arrival interval in Unix seconds.
    pub pong_interval_from: Option<i64>,
    pub pong_interval_to: Option<i64>,
    #[serde(skip_serializing_if="Option::is_none")]
    pub detailed:Option<Box<DetailedRaptorDiagnostics>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WalkingEndpoint {
    pub stop: LocationIdx,
    pub seconds: u32,
}

#[derive(Clone, Debug)]
pub struct Query {
    pub departure_unix_seconds: i64,
    pub access: Vec<WalkingEndpoint>,
    pub egress: Vec<WalkingEndpoint>,
    pub direct_walk_seconds: Option<u32>,
    pub max_boardings: usize,
    pub max_duration_seconds: u32,
    /// Allowed compiled transport class mask (all classes when unfiltered).
    pub allowed_modes: u16,
}

/// A realtime run handle is valid ONLY within one pinned regional snapshot.
/// Do not serialize or reuse it after the publication sequence changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct RtRideRef {
    pub publication_seq: u64,
    pub run: RegionRtRun,
    pub pattern: RegionRtPattern,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Leg {
    Access {
        to_stop: u32,
        seconds: u32,
    },
    Transfer {
        from_stop: u32,
        to_stop: u32,
        seconds: u32,
    },
    Ride {
        from_stop: u32,
        to_stop: u32,
        route: u32,
        transport: u32,
        service_day: u16,
        board_stop_index: usize,
        alight_stop_index: usize,
        departure_unix_seconds: i64,
        arrival_unix_seconds: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        realtime: Option<RtRideRef>,
    },
    Egress {
        from_stop: u32,
        seconds: u32,
    },
    DirectWalk {
        seconds: u32,
    },
}

#[derive(Clone, Debug, Serialize)]
pub struct Journey {
    pub boardings: usize,
    pub departure_unix_seconds: i64,
    pub arrival_unix_seconds: i64,
    pub legs: Vec<Leg>,
}

#[derive(Clone, Copy)]
enum Parent {
    Access {
        seconds: u32,
    },
    Carry {
        previous_round: usize,
    },
    Walk {
        from: usize,
        seconds: u32,
    },
    Ride {
        from: usize,
        route: u32,
        transport: u32,
        service_day: u16,
        board_stop_index: usize,
        alight_stop_index: usize,
        departure: i64,
        arrival: i64,
    },
}

#[derive(Clone, Copy)]
struct Label {
    time: i64,
    parent: Option<Parent>,
    // Last transit alighting event, retained across walking/carry labels.
    // Absent for origin access so first boarding is not treated as a transfer.
    last_alight: Option<(usize, i64)>,
}

fn improve(
    labels: &mut [Label],
    loc: usize,
    time: i64,
    parent: Parent,
    last_alight: Option<(usize, i64)>,
) -> bool {
    if time < labels[loc].time {
        labels[loc] = Label {
            time,
            parent: Some(parent),
            last_alight,
        };
        true
    } else {
        false
    }
}

/// Transfer rules affect boarding after a ride, not initial access or egress.
/// Use max(walk arrival, source/destination change time after alighting),
/// rather than adding a station penalty to the physical walking time.
fn can_board(tt: &ZeroCopyTimetable<'_>, label: Label, stop: usize, departure: i64) -> bool {
    if label.time > departure {
        return false;
    }
    let Some((from, alight_time)) = label.last_alight else {
        return true;
    };
    let rule = tt.station_transfer_rule(LocationIdx(from as u32), LocationIdx(stop as u32));
    if rule.is_some_and(|r| r.prohibited()) {
        return false;
    }
    let change_time = tt.location_transfer_seconds()[from]
        .max(tt.location_transfer_seconds()[stop])
        .max(rule.map_or(0, |r| r.min_seconds));
    alight_time + i64::from(change_time) <= departure
}

// Only newly improved labels need to start a Dijkstra relaxation: the
// previous round already contains the shortest walking closure for every
// unchanged label. Footpath weights are positive and time-independent.
/// Apply one-hop relaxations over Gentian's bounded, transitively closed
/// walking graph. Seeds must be transit improvements only; initial OSR
/// access offsets are already complete and must not be chained.
fn relax_walks_from(
    tt: &ZeroCopyTimetable<'_>,
    labels: &mut [Label],
    seeds: &[usize],
    max_time: i64,
    stats: &mut RaptorStats,
    stop_at: Option<Instant>,
) {
    let started = std::time::Instant::now();
    let updates: Vec<_> = seeds
        .iter()
        .filter_map(|&from| {
            let label = labels[from];
            (label.time < INF && label.time <= max_time).then_some((
                from,
                label.time,
                label.last_alight,
            ))
        })
        .collect();
    for (from, t, last_alight) in updates {
        if stop_at.is_some_and(|limit| Instant::now() >= limit) {
            stats.profile_budget_exhausted = true;
            break;
        }
        for edge in tt.footpaths_from(LocationIdx(from as u32)) {
            stats.footpath_edges_examined += 1;
            if (stats.footpath_edges_examined & 1023) == 0
                && stop_at.is_some_and(|limit| Instant::now() >= limit)
            {
                stats.profile_budget_exhausted = true;
                break;
            }
            let to = edge.target().idx();
            let seconds = edge.seconds();
            if seconds == 0 {
                continue;
            }
            let next = t + i64::from(seconds);
            if next <= max_time
                && improve(
                    labels,
                    to,
                    next,
                    Parent::Walk { from, seconds },
                    last_alight,
                )
            {
                stats.labels_improved += 1;
            }
        }
    }
    stats.walking_ms += started.elapsed().as_secs_f64() * 1000.0;
}

fn relax_walks_profiled(
    tt: &ZeroCopyTimetable<'_>,
    labels: &mut [Label],
    max_time: i64,
    stats: &mut RaptorStats,
) {
    let seeds: Vec<_> = labels
        .iter()
        .enumerate()
        .filter_map(|(i, label)| (label.time < INF).then_some(i))
        .collect();
    relax_walks_from(tt, labels, &seeds, max_time, stats, None);
}

#[cfg(test)]
fn relax_walks(tt: &ZeroCopyTimetable<'_>, labels: &mut [Label], max_time: i64) {
    relax_walks_profiled(tt, labels, max_time, &mut RaptorStats::default());
}

/// RAPTOR's route marking: only routes incident to a newly improved
/// location can produce new labels in the next round. The CSR index was
/// built during Gentian compilation, so no global route scan is necessary.
///
/// A bitmap deduplicates looped stops and routes shared by several marked
/// locations. Sorting the resulting route indices preserves the deterministic
/// tie-breaking order of the previous exhaustive scan.
fn routes_from_marked(
    tt: &ZeroCopyTimetable<'_>,
    marked_stops: &[usize],
    seen_epoch: &mut [u8],
    epoch: u8,
) -> Vec<RouteIdx> {
    debug_assert_eq!(seen_epoch.len(), tt.route_transport_ranges().len());
    let mut routes = Vec::new();
    for &stop in marked_stops {
        for &route in tt.routes_at(LocationIdx(stop as u32)) {
            if seen_epoch[route.idx()] != epoch {
                seen_epoch[route.idx()] = epoch;
                routes.push(route);
            }
        }
    }
    routes.sort_unstable_by_key(|r| r.0);
    routes
}

/// Absolute event time on the given timetable service day. Compare seconds,
/// never packed Delta integers (which are not chronologically ordered).
pub(crate) fn transport_event_second(
    tt: &ZeroCopyTimetable<'_>,
    route: RouteIdx,
    transport: TransportIdx,
    stop: usize,
    arrival: bool,
    midnight: i64,
) -> Option<i64> {
    Some(
        midnight
            + i64::from(
                tt.transport_first_dep_offset()
                    .get(transport.idx())?
                    .seconds(),
            )
            + i64::from(tt.event_time(route, transport, stop, arrival)?.seconds()),
    )
}

/// Earliest service-active transport departing at or after the ready time.
/// Gentian partitions schedules into FIFO chains, so every stop has a sorted
/// transport column. Skipping inactive services happens only AFTER lower_bound.
pub(crate) fn get_earliest_transport(
    tt: &ZeroCopyTimetable<'_>,
    route: RouteIdx,
    stop: usize,
    service_day: usize,
    ready_at: i64,
    stats: &mut RaptorStats,
) -> Option<(TransportIdx, i64)> {
    let range = *tt.route_transport_ranges().get(route.idx())?;
    let midnight = (i64::from(tt.header().first_utc_day) + service_day as i64) * 86_400;
    let (mut lo, mut hi) = (range.from, range.to);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        stats.transport_lookup_probes += 1;
        let t = transport_event_second(tt, route, TransportIdx(mid), stop, false, midnight)?;
        if t < ready_at {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    for idx in lo..range.to {
        stats.transport_lookup_probes += 1;
        let transport = TransportIdx(idx);
        if tt.bitfields()[tt.transport_traffic_days()[transport.idx()].idx()].test(service_day) {
            let t = transport_event_second(tt, route, transport, stop, false, midnight)?;
            return Some((transport, t));
        }
    }
    None
}

/// Latest service-active transport arriving by the deadline: upper_bound in
/// the same FIFO transport column, then backwards across inactive services.
pub(crate) fn get_latest_transport(
    tt: &ZeroCopyTimetable<'_>,
    route: RouteIdx,
    stop: usize,
    service_day: usize,
    latest_at: i64,
    stats: &mut RaptorStats,
) -> Option<(TransportIdx, i64)> {
    let range = *tt.route_transport_ranges().get(route.idx())?;
    let midnight = (i64::from(tt.header().first_utc_day) + service_day as i64) * 86_400;
    let (mut lo, mut hi) = (range.from, range.to);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        stats.transport_lookup_probes += 1;
        let t = transport_event_second(tt, route, TransportIdx(mid), stop, true, midnight)?;
        if t <= latest_at {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    while lo > range.from {
        lo -= 1;
        stats.transport_lookup_probes += 1;
        let transport = TransportIdx(lo);
        if tt.bitfields()[tt.transport_traffic_days()[transport.idx()].idx()].test(service_day) {
            let t = transport_event_second(tt, route, transport, stop, true, midnight)?;
            return Some((transport, t));
        }
    }
    None
}

/// A FIFO route's first and last transports bound its event span. Its traffic
/// bitmap is the union of transport calendars. This retains long overnight
/// service while avoiding a per-transport scan to discover active days.
pub(crate) fn for_each_route_service_day(
    tt: &ZeroCopyTimetable<'_>,
    route: RouteIdx,
    earliest: i64,
    latest: i64,
    stats: &mut RaptorStats,
    mut visit: impl FnMut(usize, &mut RaptorStats),
) {
    let range = tt.route_transport_ranges()[route.idx()];
    if range.from == range.to || tt.header().day_count == 0 {
        return;
    }
    let first = TransportIdx(range.from);
    let last = TransportIdx(range.to - 1);
    let (Some(first_events), Some(last_events)) = (
        tt.events_for_transport(first),
        tt.events_for_transport(last),
    ) else {
        return;
    };
    let first_offset = i64::from(tt.transport_first_dep_offset()[first.idx()].seconds())
        + i64::from(first_events.first().map_or(0, |e| e.seconds()));
    let last_offset = i64::from(tt.transport_first_dep_offset()[last.idx()].seconds())
        + i64::from(last_events.last().map_or(0, |e| e.seconds()));
    let base = i64::from(tt.header().first_utc_day);
    let from_day = ((earliest - last_offset).div_euclid(86_400) - base).max(0);
    let to_day = ((latest - first_offset).div_euclid(86_400) - base)
        .min(i64::from(tt.header().day_count) - 1);
    if from_day > to_day {
        return;
    }
    let active = &tt.bitfields()[tt.route_traffic_days()[route.idx()].idx()];
    let first_word = from_day as usize / 64;
    let last_word = to_day as usize / 64;
    for word in first_word..=last_word {
        let lo = if word == first_word {
            from_day as usize % 64
        } else {
            0
        };
        let hi = if word == last_word {
            to_day as usize % 64
        } else {
            63
        };
        stats.transport_days_tested += (hi - lo + 1) as u64;
        let mut mask = active.words[word] & (u64::MAX << lo) & (u64::MAX >> (63 - hi));
        while mask != 0 {
            let bit = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            stats.active_transport_days += 1;
            visit(word * 64 + bit, stats);
        }
    }
}

fn boarding_ready_time(tt: &ZeroCopyTimetable<'_>, label: Label, stop: usize) -> Option<i64> {
    if label.time == INF {
        return None;
    }
    let Some((from, alight_time)) = label.last_alight else {
        return Some(label.time);
    };
    let rule = tt.station_transfer_rule(LocationIdx(from as u32), LocationIdx(stop as u32));
    if rule.is_some_and(|r| r.prohibited()) {
        return None;
    }
    let change = tt.location_transfer_seconds()[from]
        .max(tt.location_transfer_seconds()[stop])
        .max(rule.map_or(0, |r| r.min_seconds));
    Some(label.time.max(alight_time + i64::from(change)))
}

/// Traverse each route only once per active service day, choosing the earliest
/// eligible transport per stop using a FIFO lower bound. A better earlier
/// transport at a downstream stop can replace the currently carried trip.
fn traverse_routes_profiled(
    tt: &ZeroCopyTimetable<'_>,
    prev: &[Label],
    curr: &mut [Label],
    marked_routes: &[RouteIdx],
    departure: i64,
    max_time: i64,
    stats: &mut RaptorStats,
    deadline: Option<Instant>,
) -> Result<()> {
    let started = std::time::Instant::now();
    for &route in marked_routes {
        if deadline.is_some_and(|limit| Instant::now() >= limit) {
            stats.profile_budget_exhausted = true;
            break;
        }
        stats.routes_scanned += 1;
        let stops = tt.stops_on(route);
        if stops.len() < 2 {
            continue;
        }
        for_each_route_service_day(tt, route, departure, max_time, stats, |day, stats| {
            let midnight = (i64::from(tt.header().first_utc_day) + day as i64) * 86_400;
            let mut onboard: Option<(TransportIdx, usize, i64, usize)> = None;
            for (position, stop) in stops.iter().enumerate() {
                stats.stop_events_scanned += 1;
                if (stats.stop_events_scanned & 127) == 0
                    && deadline.is_some_and(|limit| Instant::now() >= limit)
                {
                    stats.profile_budget_exhausted = true;
                    break;
                }
                let loc = stop.location().idx();
                if let Some((transport, from, board_time, board_index)) = onboard {
                    if stop.inbound() {
                        if let Some(arrival) =
                            transport_event_second(tt, route, transport, position, true, midnight)
                        {
                            if arrival <= max_time
                                && improve(
                                    curr,
                                    loc,
                                    arrival,
                                    Parent::Ride {
                                        from,
                                        route: route.0,
                                        transport: transport.0,
                                        service_day: day as u16,
                                        board_stop_index: board_index,
                                        alight_stop_index: position,
                                        departure: board_time,
                                        arrival,
                                    },
                                    Some((loc, arrival)),
                                )
                            {
                                stats.labels_improved += 1;
                            }
                        }
                    }
                }
                if !stop.outbound() || position + 1 >= stops.len() {
                    continue;
                }
                let Some(ready) = boarding_ready_time(tt, prev[loc], loc) else {
                    continue;
                };
                if ready > max_time {
                    continue;
                }
                if let Some((candidate, board_time)) =
                    get_earliest_transport(tt, route, position, day, ready, stats)
                {
                    if board_time <= max_time
                        && onboard.is_none_or(|(t, _, _, _)| candidate.0 < t.0)
                    {
                        onboard = Some((candidate, loc, board_time, position));
                    }
                }
            }
        });
    }
    stats.route_scan_ms += started.elapsed().as_secs_f64() * 1000.0;
    Ok(())
}

#[cfg(test)]
fn traverse_routes(
    tt: &ZeroCopyTimetable<'_>,
    prev: &[Label],
    curr: &mut [Label],
    marked_routes: &[RouteIdx],
    departure: i64,
    max_time: i64,
) -> Result<()> {
    traverse_routes_profiled(
        tt,
        prev,
        curr,
        marked_routes,
        departure,
        max_time,
        &mut RaptorStats::default(),
        None,
    )
}

/// Improve walking without changing the selected scheduled vehicle. RAPTOR's
/// earliest-arrival label is intentionally one-dimensional: the first feasible
/// boarding of a trip is kept even if a later stop has a shorter access walk.
/// Nigiri solves this in journey reconstruction (optimize_initial_departure).
///
/// Only use direct OSR offsets supplied with this query; never estimate walking
/// from straight-line distances or invent a footpath. The scheduled trip, route,
/// service day, and downstream arrival remain unchanged.
fn optimize_initial_walk_on_trip(
    tt: &ZeroCopyTimetable<'_>,
    request: &Query,
    journey: &mut Journey,
) {
    let Some(ride_idx) = journey
        .legs
        .iter()
        .position(|leg| matches!(leg, Leg::Ride { .. }))
    else {
        return;
    };
    if ride_idx == 0 {
        return;
    }

    // An initial walk may consist of one OSR access followed by compiled
    // footpaths. Replacing this chain with a direct OSR access is only valid
    // when everything before the first ride is pedestrian.
    let mut old_walk_seconds = 0u32;
    for (idx, leg) in journey.legs[..ride_idx].iter().enumerate() {
        let seconds = match leg {
            Leg::Access { seconds, .. } if idx == 0 => *seconds,
            Leg::Transfer { seconds, .. } if idx != 0 => *seconds,
            _ => return,
        };
        let Some(sum) = old_walk_seconds.checked_add(seconds) else {
            return;
        };
        old_walk_seconds = sum;
    }

    let (route, transport, board_idx, alight_idx, ride_departure) = match &journey.legs[ride_idx] {
        Leg::Ride {
            route,
            transport,
            board_stop_index,
            alight_stop_index,
            departure_unix_seconds,
            ..
        } => (
            *route,
            *transport,
            *board_stop_index,
            *alight_stop_index,
            *departure_unix_seconds,
        ),
        _ => return,
    };
    let stops = tt.stops_on(RouteIdx(route));
    let Some(events) = tt.events_for_transport(TransportIdx(transport)) else {
        return;
    };
    let Some(initial_offset) = board_idx.checked_mul(2).and_then(|i| events.get(i)) else {
        return;
    };
    let trip_start = ride_departure - i64::from(initial_offset.seconds());

    let mut best: Option<(usize, u32, u32, i64)> = None;
    // Must still ride at least one segment of exactly the same vehicle.
    for pos in board_idx.saturating_add(1)..alight_idx.min(stops.len()) {
        let stop = stops[pos];
        if !stop.outbound() {
            continue;
        }
        let Some(event) = pos.checked_mul(2).and_then(|i| events.get(i)) else {
            continue;
        };
        let boarding_time = trip_start + i64::from(event.seconds());
        for access in request.access.iter().filter(|a| a.stop == stop.location()) {
            let walk = access.seconds;
            if walk >= old_walk_seconds
                || request.departure_unix_seconds + i64::from(walk) > boarding_time
                || best.is_some_and(|(_, _, best_walk, _)| walk >= best_walk)
            {
                continue;
            }
            best = Some((pos, stop.location().0, walk, boarding_time));
        }
    }
    let Some((new_board_idx, new_board_stop, seconds, new_departure)) = best else {
        return;
    };

    journey.legs.splice(
        0..ride_idx,
        [Leg::Access {
            to_stop: new_board_stop,
            seconds,
        }],
    );
    if let Leg::Ride {
        from_stop,
        board_stop_index,
        departure_unix_seconds,
        ..
    } = &mut journey.legs[1]
    {
        *from_stop = new_board_stop;
        *board_stop_index = new_board_idx;
        *departure_unix_seconds = new_departure;
    }
}

/// As with the initial access, a later or earlier alighting stop on the *same*
/// trip can reduce the final OSR walk. Only accept an alternative which does
/// not worsen the final arrival time; do not cross a transit transfer.
fn optimize_final_walk_on_trip(tt: &ZeroCopyTimetable<'_>, request: &Query, journey: &mut Journey) {
    if journey.legs.len() < 2 {
        return;
    }
    let ride_idx = journey.legs.len() - 2;
    let old_egress = match &journey.legs[ride_idx + 1] {
        Leg::Egress { seconds, .. } => *seconds,
        _ => return,
    };
    let (route, transport, board_idx, alight_idx, ride_arrival) = match &journey.legs[ride_idx] {
        Leg::Ride {
            route,
            transport,
            board_stop_index,
            alight_stop_index,
            arrival_unix_seconds,
            ..
        } => (
            *route,
            *transport,
            *board_stop_index,
            *alight_stop_index,
            *arrival_unix_seconds,
        ),
        _ => return,
    };
    let stops = tt.stops_on(RouteIdx(route));
    let Some(events) = tt.events_for_transport(TransportIdx(transport)) else {
        return;
    };
    let Some(original_event) = alight_idx
        .checked_mul(2)
        .and_then(|n| n.checked_sub(1))
        .and_then(|i| events.get(i))
    else {
        return;
    };
    let trip_start = ride_arrival - i64::from(original_event.seconds());
    let mut best: Option<(usize, u32, u32, i64, i64)> = None;
    for pos in board_idx.saturating_add(1)..stops.len() {
        if pos == alight_idx || !stops[pos].inbound() {
            continue;
        }
        let Some(event) = pos
            .checked_mul(2)
            .and_then(|n| n.checked_sub(1))
            .and_then(|i| events.get(i))
        else {
            continue;
        };
        let stop = stops[pos].location();
        let alight_time = trip_start + i64::from(event.seconds());
        for egress in request.egress.iter().filter(|e| e.stop == stop) {
            let walk = egress.seconds;
            let arrival = alight_time + i64::from(walk);
            if walk >= old_egress
                || arrival > journey.arrival_unix_seconds
                || best.is_some_and(|(_, _, best_walk, _, _)| walk >= best_walk)
            {
                continue;
            }
            best = Some((pos, stop.0, walk, alight_time, arrival));
        }
    }
    let Some((new_alight_idx, new_stop, walk, alight_time, arrival)) = best else {
        return;
    };
    if let Leg::Ride {
        to_stop,
        alight_stop_index,
        arrival_unix_seconds,
        ..
    } = &mut journey.legs[ride_idx]
    {
        *to_stop = new_stop;
        *alight_stop_index = new_alight_idx;
        *arrival_unix_seconds = alight_time;
    }
    journey.legs[ride_idx + 1] = Leg::Egress {
        from_stop: new_stop,
        seconds: walk,
    };
    journey.arrival_unix_seconds = arrival;
}

/// Depart from the origin as late as possible while still boarding the
/// *same* scheduled first vehicle. RAPTOR starts access walking at the search
/// time to find the earliest arrival, but that is not the actual time the
/// passenger needs to leave. Match Nigiri's optimized initial departure:
/// shift the pedestrian prefix to end at the first boarding event.
///
/// Only shift a complete access + footpath chain before the first ride.
/// Direct walks and walk-only journeys must still start at the request time.
/// The scheduled boarding, transfers, and destination arrival stay unchanged.
fn optimize_initial_departure(journey: &mut Journey) {
    let mut walking_seconds = 0i64;
    for (index, leg) in journey.legs.iter().enumerate() {
        match leg {
            Leg::Access { seconds, .. } if index == 0 => {
                let Some(total) = walking_seconds.checked_add(i64::from(*seconds)) else {
                    return;
                };
                walking_seconds = total;
            }
            Leg::Transfer { seconds, .. } if index > 0 => {
                let Some(total) = walking_seconds.checked_add(i64::from(*seconds)) else {
                    return;
                };
                walking_seconds = total;
            }
            Leg::Ride {
                departure_unix_seconds,
                ..
            } if index > 0 => {
                if let Some(latest_start) = departure_unix_seconds.checked_sub(walking_seconds) {
                    // Never make an infeasible itinerary appear feasible by
                    // moving its departure earlier than the query time.
                    if latest_start >= journey.departure_unix_seconds {
                        journey.departure_unix_seconds = latest_start;
                    }
                }
                return;
            }
            _ => return,
        }
    }
}

pub(crate) fn optimize_same_trip_endpoint_walks(
    tt: &ZeroCopyTimetable<'_>,
    request: &Query,
    journey: &mut Journey,
) {
    optimize_initial_walk_on_trip(tt, request, journey);
    optimize_final_walk_on_trip(tt, request, journey);
    optimize_initial_departure(journey);
    crate::routing_common::transfer_optimizer::optimize_internal_transfers(tt, journey);
}

fn reconstruct(
    all: &[Vec<Label>],
    round: usize,
    destination: usize,
    egress: u32,
    departure: i64,
) -> Option<Journey> {
    let arrival = all[round][destination].time + i64::from(egress);
    let mut steps = vec![Leg::Egress {
        from_stop: destination as u32,
        seconds: egress,
    }];
    let mut loc = destination;
    let mut level = round;
    let mut boarded = 0;
    let mut guard = 0;
    loop {
        guard += 1;
        if guard > all.len() * all[0].len() + 1 {
            return None;
        }
        let label = all[level][loc];
        match label.parent? {
            Parent::Access { seconds } => {
                steps.push(Leg::Access {
                    to_stop: loc as u32,
                    seconds,
                });
                break;
            }
            Parent::Carry { previous_round } => level = previous_round,
            Parent::Walk { from, seconds } => {
                steps.push(Leg::Transfer {
                    from_stop: from as u32,
                    to_stop: loc as u32,
                    seconds,
                });
                loc = from;
            }
            Parent::Ride {
                from,
                route,
                transport,
                service_day,
                board_stop_index,
                alight_stop_index,
                departure,
                arrival,
            } => {
                steps.push(Leg::Ride {
                    from_stop: from as u32,
                    to_stop: loc as u32,
                    route,
                    transport,
                    service_day,
                    board_stop_index,
                    alight_stop_index,
                    departure_unix_seconds: departure,
                    arrival_unix_seconds: arrival,

                    realtime: None,
                });
                loc = from;
                if level == 0 {
                    return None;
                }
                level -= 1;
                boarded += 1;
            }
        }
    }
    steps.reverse();
    Some(Journey {
        boardings: boarded,
        departure_unix_seconds: departure,
        arrival_unix_seconds: arrival,
        legs: steps,
    })
}

pub fn route(tt: &ZeroCopyTimetable<'_>, request: &Query) -> Result<Vec<Journey>> {
    route_with_stats(tt, request).map(|(journeys, _)| journeys)
}

pub fn route_with_stats(
    tt: &ZeroCopyTimetable<'_>,
    request: &Query,
) -> Result<(Vec<Journey>, RaptorStats)> {
    route_with_stats_impl(tt, request, None)
}

/// Point-RAPTOR recovery within the remaining profile-search wall budget.
/// Returns validated partial results if the deadline is exceeded.
pub(crate) fn route_with_stats_deadline(
    tt: &ZeroCopyTimetable<'_>,
    request: &Query,
    deadline: Instant,
) -> Result<(Vec<Journey>, RaptorStats)> {
    route_with_stats_impl(tt, request, Some(deadline))
}
fn route_with_stats_impl(
    tt: &ZeroCopyTimetable<'_>,
    request: &Query,
    deadline: Option<Instant>,
) -> Result<(Vec<Journey>, RaptorStats)> {
    let mut stats = RaptorStats::default();
    ensure!(
        request.max_boardings <= 16,
        "max_boardings exceeds supported query limit"
    );
    ensure!(
        (1..=7 * 86_400).contains(&request.max_duration_seconds),
        "max_duration_seconds must be between 1 second and 7 days"
    );
    let n = tt.coordinates().len();
    for endpoint in request.access.iter().chain(&request.egress) {
        ensure!(
            endpoint.stop.idx() < n,
            "access or egress stop out of range"
        );
    }
    let departure = request.departure_unix_seconds;
    let max_time = departure + i64::from(request.max_duration_seconds);
    let mut round0 = vec![
        Label {
            time: INF,
            parent: None,
            last_alight: None
        };
        n
    ];
    for endpoint in &request.access {
        let time = departure + i64::from(endpoint.seconds);
        if time <= max_time {
            improve(
                &mut round0,
                endpoint.stop.idx(),
                time,
                Parent::Access {
                    seconds: endpoint.seconds,
                },
                None,
            );
        }
    }
    // Equivalent to MOTIS/Nigiri intermodal use_start_footpaths_ = false.
    // OSR has already completed the entire origin-to-platform walk.
    // Deliberately do not call relax_walks_from on the access-seeded round.
    let mut marked_stops = round0
        .iter()
        .enumerate()
        .filter_map(|(idx, label)| (label.time < INF).then_some(idx))
        .collect::<Vec<_>>();
    let mut labels = vec![round0];
    // A single route-sized bitmap is sufficient for the whole search.
    // Rounds are limited to 16, so a u8 epoch never wraps.
    let mut seen_epoch = vec![0u8; tt.route_transport_ranges().len()];
    for round in 1..=request.max_boardings {
        if deadline.is_some_and(|limit| Instant::now() >= limit) {
            stats.profile_budget_exhausted = true;
            break;
        }
        stats.rounds += 1;
        stats.marked_stops += marked_stops.len() as u64;
        let prev = &labels[round - 1];
        let mut curr: Vec<Label> = prev
            .iter()
            .map(|label| Label {
                time: label.time,
                parent: if label.time == INF {
                    None
                } else {
                    Some(Parent::Carry {
                        previous_round: round - 1,
                    })
                },
                last_alight: label.last_alight,
            })
            .collect();
        stats.round_copy_bytes += (n * std::mem::size_of::<Label>()) as u64;
        let routes = routes_from_marked(tt, &marked_stops, &mut seen_epoch, round as u8)
            .into_iter()
            .filter(|&route| {
                crate::routing_common::mode_filter::allows_route(tt, route, request.allowed_modes)
            })
            .collect::<Vec<_>>();
        if routes.is_empty() {
            break;
        }
        traverse_routes_profiled(
            tt, prev, &mut curr, &routes, departure, max_time, &mut stats, deadline,
        )?;
        let transit_seeds: Vec<usize> = curr
            .iter()
            .zip(prev)
            .enumerate()
            .filter_map(|(idx, (new, old))| (new.time < old.time).then_some(idx))
            .collect();
        relax_walks_from(
            tt,
            &mut curr,
            &transit_seeds,
            max_time,
            &mut stats,
            deadline,
        );
        marked_stops = curr
            .iter()
            .zip(prev)
            .enumerate()
            .filter_map(|(idx, (new, old))| (new.time < old.time).then_some(idx))
            .collect();
        labels.push(curr);
        if marked_stops.is_empty() {
            break;
        }
    }

    let mut journeys = Vec::new();
    if let Some(seconds) = request.direct_walk_seconds {
        if seconds <= request.max_duration_seconds {
            journeys.push(Journey {
                boardings: 0,
                departure_unix_seconds: request.departure_unix_seconds,
                arrival_unix_seconds: request.departure_unix_seconds + i64::from(seconds),
                legs: vec![Leg::DirectWalk { seconds }],
            });
        }
    }
    // The previous deadline check exited before reconstructing ANY destination
    // when route scanning used the allotted time. Nigiri retains journeys
    // already reached at the destination on bounded searches. Always inspect
    // the best reachable terminal cells, but cap post-deadline reconstruction.
    const MAX_POST_DEADLINE_RECONSTRUCTIONS: usize = 64;
    let mut post_deadline_attempts = 0usize;
    'terminals: for (round, layer) in labels.iter().enumerate() {
        let mut candidates = request
            .egress
            .iter()
            .filter(|ep| {
                layer[ep.stop.idx()]
                    .time
                    .saturating_add(i64::from(ep.seconds))
                    <= max_time
            })
            .collect::<Vec<_>>();
        candidates.sort_unstable_by_key(|ep| {
            (
                layer[ep.stop.idx()]
                    .time
                    .saturating_add(i64::from(ep.seconds)),
                ep.stop.idx(),
            )
        });
        for dest in candidates {
            if deadline.is_some_and(|limit| Instant::now() >= limit) {
                stats.profile_budget_exhausted = true;
                if post_deadline_attempts >= MAX_POST_DEADLINE_RECONSTRUCTIONS {
                    break 'terminals;
                }
                post_deadline_attempts += 1;
            }
            if let Some(journey) =
                reconstruct(&labels, round, dest.stop.idx(), dest.seconds, departure)
            {
                journeys.push(journey);
            }
        }
    }
    // Prefer shorter OSR access/egress to the same scheduled trip before
    // journey ordering/deduplication. No new trip or service day is introduced.
    for journey in &mut journeys {
        optimize_same_trip_endpoint_walks(tt, request, journey);
    }
    // A minimum-arrival-only reduction loses alternatives when the departure
    // was optimized after reconstruction. Keep the full three-dimensional
    // Pareto frontier (departure, arrival, number of boardings).
    let frontier = crate::routing_common::profile_search::departure_aware_pareto(journeys);
    Ok((frontier, stats))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_common::timetable::{
        BitfieldIdx, Delta, PackedStop, Range, TimetableOwned, TrafficDays,
    };

    #[test]
    fn deadline_already_expired_does_not_scan_all_point_routes() {
        let bytes = fixture().encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let q = Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: 20_000_i64 * 86_400 + 8 * 3600,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 0,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 5,
            max_duration_seconds: 3 * 3600,
        };
        let (journeys, stats) = route_with_stats_deadline(&tt, &q, Instant::now()).unwrap();
        assert!(stats.profile_budget_exhausted);
        assert_eq!(stats.routes_scanned, 0);
        assert!(journeys.is_empty());
    }

    #[test]
    fn delays_origin_walk_until_first_boarding_including_initial_footpaths() {
        let searched_at = 86_400 - 1_000;
        let first_boarding = 86_400 + 500;
        let final_arrival = first_boarding + 900;
        let mut journey = Journey {
            boardings: 1,
            departure_unix_seconds: searched_at,
            arrival_unix_seconds: final_arrival,
            legs: vec![
                Leg::Access {
                    to_stop: 0,
                    seconds: 180,
                },
                Leg::Transfer {
                    from_stop: 0,
                    to_stop: 1,
                    seconds: 120,
                },
                Leg::Ride {
                    from_stop: 1,
                    to_stop: 2,
                    route: 0,
                    transport: 0,
                    service_day: 0,
                    board_stop_index: 1,
                    alight_stop_index: 2,
                    departure_unix_seconds: first_boarding,
                    arrival_unix_seconds: final_arrival,
                    realtime: None,
                },
                Leg::Egress {
                    from_stop: 2,
                    seconds: 0,
                },
            ],
        };
        optimize_initial_departure(&mut journey);
        assert_eq!(journey.departure_unix_seconds, first_boarding - 300);
        assert_eq!(journey.arrival_unix_seconds, final_arrival);
        assert!(matches!(
            journey.legs[2],
            Leg::Ride {
                departure_unix_seconds,
                ..
            } if departure_unix_seconds == first_boarding
        ));
    }

    #[test]
    fn keeps_requested_departure_for_direct_walk_or_unreachable_late_start() {
        let searched_at = 10_000;
        let mut direct = Journey {
            boardings: 0,
            departure_unix_seconds: searched_at,
            arrival_unix_seconds: searched_at + 120,
            legs: vec![Leg::DirectWalk { seconds: 120 }],
        };
        optimize_initial_departure(&mut direct);
        assert_eq!(direct.departure_unix_seconds, searched_at);

        let mut too_late = Journey {
            boardings: 1,
            departure_unix_seconds: searched_at,
            arrival_unix_seconds: searched_at + 300,
            legs: vec![
                Leg::Access {
                    to_stop: 0,
                    seconds: 240,
                },
                Leg::Ride {
                    from_stop: 0,
                    to_stop: 1,
                    route: 0,
                    transport: 0,
                    service_day: 0,
                    board_stop_index: 0,
                    alight_stop_index: 1,
                    departure_unix_seconds: searched_at + 100,
                    arrival_unix_seconds: searched_at + 300,
                    realtime: None,
                },
            ],
        };
        optimize_initial_departure(&mut too_late);
        assert_eq!(too_late.departure_unix_seconds, searched_at);
    }

    #[test]
    fn prefers_closer_downstream_boarding_on_identical_bus() {
        let tt = fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let departure = 20_000_i64 * 86_400 + 7 * 3_600 + 50 * 60;
        let query = Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: departure,
            access: vec![
                WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 600,
                },
                WalkingEndpoint {
                    stop: LocationIdx(1),
                    seconds: 120,
                },
            ],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 3_600,
        };
        let shorter = route(&view, &query).unwrap();
        let original = route(
            &view,
            &Query {
                access: vec![query.access[0]],
                ..query.clone()
            },
        )
        .unwrap();
        assert_eq!(shorter.len(), 1);
        assert_eq!(original.len(), 1);
        // Stop 1 departs at 08:12:25 and is two minutes away on foot.
        // The original boarding at stop 0 departs at 08:00:20.
        let service_midnight = 20_000_i64 * 86_400;
        assert_eq!(
            shorter[0].departure_unix_seconds,
            service_midnight + 8 * 3_600 + 10 * 60 + 25
        );
        assert_eq!(
            original[0].departure_unix_seconds,
            service_midnight + 7 * 3_600 + 50 * 60 + 20
        );
        assert_eq!(
            shorter[0].arrival_unix_seconds,
            original[0].arrival_unix_seconds
        );
        assert!(matches!(
            shorter[0].legs[0],
            Leg::Access {
                to_stop: 1,
                seconds: 120
            }
        ));
        assert!(matches!(
            shorter[0].legs[1],
            Leg::Ride {
                from_stop: 1,
                to_stop: 2,
                board_stop_index: 1,
                alight_stop_index: 2,
                transport: 0,
                service_day: 0,
                ..
            }
        ));
        assert!(matches!(
            original[0].legs[1],
            Leg::Ride { from_stop: 0, .. }
        ));
    }

    #[test]
    fn does_not_board_at_downstream_stop_without_boarding_permission() {
        let mut tt = fixture();
        tt.route_stops[1] = PackedStop::new(LocationIdx(1), true, false, true, true).unwrap();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let departure = 20_000_i64 * 86_400 + 7 * 3_600 + 50 * 60;
        let journeys = route(
            &view,
            &Query {
                allowed_modes: u16::MAX,
                departure_unix_seconds: departure,
                access: vec![
                    WalkingEndpoint {
                        stop: LocationIdx(0),
                        seconds: 600,
                    },
                    WalkingEndpoint {
                        stop: LocationIdx(1),
                        seconds: 120,
                    },
                ],
                egress: vec![WalkingEndpoint {
                    stop: LocationIdx(2),
                    seconds: 0,
                }],
                direct_walk_seconds: None,
                max_boardings: 1,
                max_duration_seconds: 3_600,
            },
        )
        .unwrap();
        assert_eq!(journeys.len(), 1);
        assert!(matches!(
            journeys[0].legs[1],
            Leg::Ride { from_stop: 0, .. }
        ));
    }

    #[test]
    fn does_not_invent_osr_access_to_downstream_stop() {
        let tt = fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let departure = 20_000_i64 * 86_400 + 7 * 3_600 + 50 * 60;
        let journeys = route(
            &view,
            &Query {
                allowed_modes: u16::MAX,
                departure_unix_seconds: departure,
                access: vec![WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 600,
                }],
                egress: vec![WalkingEndpoint {
                    stop: LocationIdx(2),
                    seconds: 0,
                }],
                direct_walk_seconds: None,
                max_boardings: 1,
                max_duration_seconds: 3_600,
            },
        )
        .unwrap();
        assert_eq!(journeys.len(), 1);
        assert!(matches!(
            journeys[0].legs[1],
            Leg::Ride { from_stop: 0, .. }
        ));
    }

    #[test]
    fn equal_destination_arrival_prefers_shorter_egress_on_same_trip() {
        let tt = fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let departure = 20_000_i64 * 86_400 + 7 * 3_600 + 59 * 60;
        let journeys = route(
            &view,
            &Query {
                allowed_modes: u16::MAX,
                departure_unix_seconds: departure,
                access: vec![WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                }],
                // Stop 1: 08:10:50 + 14:15; stop 2: 08:23:05 + 02:00.
                // Both reach the destination at exactly 08:25:05.
                egress: vec![
                    WalkingEndpoint {
                        stop: LocationIdx(1),
                        seconds: 855,
                    },
                    WalkingEndpoint {
                        stop: LocationIdx(2),
                        seconds: 120,
                    },
                ],
                direct_walk_seconds: None,
                max_boardings: 1,
                max_duration_seconds: 3_600,
            },
        )
        .unwrap();
        assert_eq!(journeys.len(), 1);
        assert!(matches!(
            journeys[0].legs[1],
            Leg::Ride {
                to_stop: 2,
                alight_stop_index: 2,
                ..
            }
        ));
        assert!(matches!(
            journeys[0].legs[2],
            Leg::Egress {
                from_stop: 2,
                seconds: 120
            }
        ));
        assert_eq!(
            journeys[0].arrival_unix_seconds,
            20_000_i64 * 86_400 + 8 * 3_600 + 25 * 60 + 5
        );
    }

    fn fixture() -> TimetableOwned {
        let mut tt = TimetableOwned::empty(20_000, 2);
        tt.add_source("test", "feed", "attempt").unwrap();
        for _ in 0..3 {
            tt.coordinates.push(Default::default());
            tt.location_id.push(Default::default());
            tt.location_name.push(Default::default());
            tt.location_source
                .push(crate::routing_common::timetable::SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(1);
            tt.location_transfer_seconds.push(0);
            tt.location_routes_offsets
                .push((tt.location_routes_offsets.len()) as u32);
            tt.location_routes.push(RouteIdx(0));
            tt.footpaths_out_offsets.push(0);
            tt.footpaths_in_offsets.push(0);
        }
        for i in 0..3 {
            tt.route_stops
                .push(PackedStop::new(LocationIdx(i), true, true, true, true).unwrap());
        }
        tt.route_stop_offsets.push(3);
        tt.route_transport_ranges.push(Range { from: 0, to: 1 });
        tt.timing_profile_offsets.push(4);
        tt.timing_profile_events = vec![
            Delta::from_seconds(0).unwrap(),
            Delta::from_seconds(10 * 60 + 30).unwrap(),
            Delta::from_seconds(12 * 60 + 5).unwrap(),
            Delta::from_seconds(22 * 60 + 45).unwrap(),
        ];
        tt.route_clasz.push(10);
        tt.transport_route.push(RouteIdx(0));
        tt.transport_timing_profile
            .push(crate::routing_common::timetable::TimingProfileIdx(0));
        tt.transport_first_dep_offset
            .push(Delta::from_seconds(480 * 60 + 20).unwrap());
        tt.transport_initial_day_offset.push(0);
        let mut days = TrafficDays::default();
        days.set(0, true).unwrap();
        tt.bitfields.push(days);
        tt.transport_traffic_days.push(BitfieldIdx(1));
        tt.route_traffic_days.push(BitfieldIdx(1));
        tt.route_section_clasz_offsets.push(0);
        tt.section_flag_offsets.push(0);
        tt.transport_to_trip_section_offsets.push(0);
        tt
    }

    fn multi_route_fixture() -> TimetableOwned {
        let mut tt = fixture();
        tt.coordinates.push(Default::default());
        tt.location_id.push(Default::default());
        tt.location_name.push(Default::default());
        tt.location_source
            .push(crate::routing_common::timetable::SourceIdx(0));
        tt.location_parent.push(LocationIdx::INVALID);
        tt.location_type.push(1);
        tt.location_transfer_seconds.push(0);
        tt.footpaths_out_offsets.push(0);
        tt.footpaths_in_offsets.push(0);

        // First trip 0 -> 1 -> 2 arrives at 08:23:05.
        // Second trip 2 -> 3 departs at 08:30 and arrives 08:35.
        tt.route_stops.extend([
            PackedStop::new(LocationIdx(2), true, true, true, true).unwrap(),
            PackedStop::new(LocationIdx(3), true, true, true, true).unwrap(),
        ]);
        tt.route_stop_offsets.push(5);
        tt.route_transport_ranges.push(Range { from: 1, to: 2 });
        tt.timing_profile_offsets.push(6);
        tt.timing_profile_events.extend([
            Delta::from_seconds(0).unwrap(),
            Delta::from_seconds(5 * 60).unwrap(),
        ]);
        tt.route_clasz.push(10);
        tt.route_traffic_days.push(BitfieldIdx(1));
        tt.transport_route.push(RouteIdx(1));
        tt.transport_timing_profile
            .push(crate::routing_common::timetable::TimingProfileIdx(1));
        tt.transport_first_dep_offset
            .push(Delta::from_seconds(510 * 60).unwrap());
        tt.transport_initial_day_offset.push(0);
        tt.transport_traffic_days.push(BitfieldIdx(1));
        tt.route_section_clasz_offsets.push(0);
        tt.section_flag_offsets.push(0);
        tt.transport_to_trip_section_offsets.push(0);
        // CSR rows: 0->[0], 1->[0], 2->[0,1], 3->[1].
        tt.location_routes_offsets = vec![0, 1, 2, 4, 5];
        tt.location_routes = vec![
            RouteIdx(0),
            RouteIdx(0),
            RouteIdx(0),
            RouteIdx(1),
            RouteIdx(1),
        ];
        tt
    }

    #[test]
    fn fifo_lower_and_upper_bound_respect_calendar_and_exact_seconds() {
        let mut tt = fixture();
        tt.day_count = 3;
        // Three vehicles in FIFO order: 08:00:20, 08:10:20, 08:20:20.
        let first = tt.transport_first_dep_offset[0].seconds();
        for (i, offset) in [600u32, 1200u32].into_iter().enumerate() {
            tt.transport_route.push(RouteIdx(0));
            tt.transport_first_dep_offset
                .push(Delta::from_seconds(first + offset).unwrap());
            tt.transport_timing_profile
                .push(crate::routing_common::timetable::TimingProfileIdx(0));
            tt.transport_initial_day_offset.push(0);
            tt.transport_to_trip_section_offsets.push(0);
            // Last service runs only on day 1.
            tt.transport_traffic_days.push(if i == 0 {
                BitfieldIdx(2)
            } else {
                BitfieldIdx(1)
            });
        }
        tt.route_transport_ranges[0].to = 3;
        // Original and third trip run on day zero, middle trip only on day one.
        let mut day_one = TrafficDays::default();
        day_one.set(1, true).unwrap();
        tt.bitfields.push(day_one);
        let mut union = TrafficDays::default();
        union.set(0, true).unwrap();
        union.set(1, true).unwrap();
        tt.bitfields.push(union);
        tt.route_traffic_days[0] = BitfieldIdx(3);
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000_i64 * 86_400;
        let t0 = base + i64::from(first);
        let mut stats = RaptorStats::default();

        assert_eq!(
            get_earliest_transport(&view, RouteIdx(0), 0, 0, t0, &mut stats)
                .unwrap()
                .0,
            TransportIdx(0)
        );
        assert_eq!(
            get_earliest_transport(&view, RouteIdx(0), 0, 0, t0 + 1, &mut stats)
                .unwrap()
                .0,
            TransportIdx(2)
        );
        assert_eq!(
            get_latest_transport(
                &view,
                RouteIdx(0),
                2,
                0,
                t0 + 1200 + 22 * 60 + 45,
                &mut stats
            )
            .unwrap()
            .0,
            TransportIdx(2)
        );
        assert_eq!(
            get_latest_transport(
                &view,
                RouteIdx(0),
                2,
                0,
                t0 + 1200 + 22 * 60 + 44,
                &mut stats
            )
            .unwrap()
            .0,
            TransportIdx(0)
        );
        assert!(stats.transport_lookup_probes > 0);
    }

    #[test]
    fn active_day_window_skips_outside_service_days() {
        let mut tt = fixture();
        // A three-day calendar with service only on day zero. Starting a
        // search on day two must not traverse stale day-zero transports.
        tt.day_count = 3;
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let departure = 20_002_i64 * 86_400 + 8 * 3_600;
        let (_journeys, stats) = route_with_stats(
            &view,
            &Query {
                allowed_modes: u16::MAX,
                departure_unix_seconds: departure,
                access: vec![WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                }],
                egress: vec![WalkingEndpoint {
                    stop: LocationIdx(2),
                    seconds: 0,
                }],
                direct_walk_seconds: None,
                max_boardings: 1,
                max_duration_seconds: 3_600,
            },
        )
        .unwrap();
        assert_eq!(stats.active_transport_days, 0);
        assert_eq!(stats.stop_events_scanned, 0);
    }

    #[test]
    fn day_window_keeps_exact_second_departures() {
        let tt = fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let scheduled = 20_000_i64 * 86_400 + 480 * 60 + 20;
        let (journeys, stats) = route_with_stats(
            &view,
            &Query {
                allowed_modes: u16::MAX,
                departure_unix_seconds: scheduled,
                access: vec![WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                }],
                egress: vec![WalkingEndpoint {
                    stop: LocationIdx(2),
                    seconds: 0,
                }],
                direct_walk_seconds: None,
                max_boardings: 1,
                max_duration_seconds: 3_600,
            },
        )
        .unwrap();
        assert_eq!(journeys.len(), 1);
        assert_eq!(stats.active_transport_days, 1);
        assert_eq!(stats.stop_events_scanned, 3);
    }

    #[test]
    fn marked_routes_select_only_incident_routes_without_duplicates() {
        let tt = multi_route_fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut stamps = vec![0; view.route_transport_ranges().len()];
        assert!(routes_from_marked(&view, &[], &mut stamps, 1).is_empty());
        assert_eq!(
            routes_from_marked(&view, &[0, 1, 0], &mut stamps, 1),
            vec![RouteIdx(0)]
        );
        assert_eq!(
            routes_from_marked(&view, &[3], &mut stamps, 2),
            vec![RouteIdx(1)]
        );
        assert_eq!(
            routes_from_marked(&view, &[2, 2], &mut stamps, 3),
            vec![RouteIdx(0), RouteIdx(1)]
        );
    }

    #[test]
    fn marked_scan_matches_exhaustive_rounds_and_reconstructs_connection() {
        let tt = multi_route_fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let dep = 20_000_i64 * 86_400 + 7 * 3_600 + 59 * 60;
        let max = dep + 2 * 3_600;
        let mut init = vec![
            Label {
                time: INF,
                parent: None,
                last_alight: None
            };
            4
        ];
        improve(&mut init, 0, dep, Parent::Access { seconds: 0 }, None);
        relax_walks(&view, &mut init, max);

        let mut marked = vec![0];
        let mut stamps = vec![0; view.route_transport_ranges().len()];
        let mut optimized = init.clone();
        let mut exhaustive = init;
        for round in 1..=3 {
            let mut next_optimized = optimized
                .iter()
                .map(|l| Label {
                    time: l.time,
                    parent: Some(Parent::Carry {
                        previous_round: round - 1,
                    }),
                    last_alight: l.last_alight,
                })
                .collect::<Vec<_>>();
            let mut next_exhaustive = exhaustive
                .iter()
                .map(|l| Label {
                    time: l.time,
                    parent: Some(Parent::Carry {
                        previous_round: round - 1,
                    }),
                    last_alight: l.last_alight,
                })
                .collect::<Vec<_>>();
            let selected = routes_from_marked(&view, &marked, &mut stamps, round as u8);
            traverse_routes(&view, &optimized, &mut next_optimized, &selected, dep, max).unwrap();
            let all = [RouteIdx(0), RouteIdx(1)];
            traverse_routes(&view, &exhaustive, &mut next_exhaustive, &all, dep, max).unwrap();
            relax_walks(&view, &mut next_optimized, max);
            relax_walks(&view, &mut next_exhaustive, max);
            marked = next_optimized
                .iter()
                .zip(&optimized)
                .enumerate()
                .filter_map(|(i, (new, old))| (new.time < old.time).then_some(i))
                .collect();
            assert_eq!(
                next_optimized
                    .iter()
                    .map(|l| (l.time, l.last_alight))
                    .collect::<Vec<_>>(),
                next_exhaustive
                    .iter()
                    .map(|l| (l.time, l.last_alight))
                    .collect::<Vec<_>>(),
                "round {round} differs from exhaustive route scanning"
            );
            optimized = next_optimized;
            exhaustive = next_exhaustive;
        }
        let journeys = route(
            &view,
            &Query {
                allowed_modes: u16::MAX,
                departure_unix_seconds: dep,
                access: vec![WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                }],
                egress: vec![WalkingEndpoint {
                    stop: LocationIdx(3),
                    seconds: 0,
                }],
                direct_walk_seconds: None,
                max_boardings: 3,
                max_duration_seconds: 7200,
            },
        )
        .unwrap();
        assert_eq!(journeys.len(), 1);
        assert_eq!(journeys[0].boardings, 2);
        assert_eq!(
            journeys[0].arrival_unix_seconds,
            20_000_i64 * 86_400 + 8 * 3_600 + 35 * 60
        );
    }

    #[test]
    fn station_change_time_applies_after_ride_but_not_first_access() {
        let mut tt = fixture();
        tt.location_transfer_seconds[1] = 120;
        tt.location_transfer_seconds[2] = 150;
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let ride_arrival = Label {
            time: 1000,
            parent: None,
            last_alight: Some((1, 1000)),
        };
        assert!(!can_board(&view, ride_arrival, 1, 1119));
        assert!(can_board(&view, ride_arrival, 1, 1120));
        assert!(!can_board(&view, ride_arrival, 2, 1149));
        assert!(can_board(&view, ride_arrival, 2, 1150));
        let first_access = Label {
            time: 1000,
            parent: None,
            last_alight: None,
        };
        assert!(can_board(&view, first_access, 1, 1000));
    }

    #[test]
    fn gtfs_stop_pair_override_and_prohibition_are_directional() {
        use crate::routing_common::timetable::StationTransferRule;
        let mut tt = fixture();
        tt.station_transfer_rules.push(StationTransferRule {
            from: LocationIdx(0),
            to: LocationIdx(1),
            min_seconds: 0,
            flags: 1,
        });
        tt.station_transfer_rules.push(StationTransferRule {
            from: LocationIdx(1),
            to: LocationIdx(2),
            min_seconds: 240,
            flags: 0,
        });
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let from_zero = Label {
            time: 1000,
            parent: None,
            last_alight: Some((0, 1000)),
        };
        assert!(!can_board(&view, from_zero, 1, 2000));
        let from_one = Label {
            time: 1000,
            parent: None,
            last_alight: Some((1, 1000)),
        };
        assert!(!can_board(&view, from_one, 2, 1239));
        assert!(can_board(&view, from_one, 2, 1240));
        let from_two = Label {
            time: 1000,
            parent: None,
            last_alight: Some((2, 1000)),
        };
        assert!(can_board(&view, from_two, 1, 1120));
    }

    #[test]
    fn walking_transfer_retains_subminute_seconds() {
        use crate::routing_common::timetable::PackedFootpath;
        let mut tt = fixture();
        // Directed 75-second footpath 0 -> 1. No rounding to two minutes.
        tt.footpaths_out_offsets = vec![0, 1, 1, 1];
        tt.footpaths_out = vec![PackedFootpath::new(LocationIdx(1), 75).unwrap()];
        tt.footpaths_in_offsets = vec![0, 0, 1, 1];
        tt.footpaths_in = vec![PackedFootpath::new(LocationIdx(0), 75).unwrap()];
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let departure = 20_000_i64 * 86_400 + 3;
        // Exercise a transfer after transit. Access walking is supplied by
        // OSR; use_start_footpaths=false intentionally does not expand round 0.
        let mut labels = vec![
            Label {
                time: INF,
                parent: None,
                last_alight: None
            };
            3
        ];
        labels[0] = Label {
            time: departure + 17,
            parent: None,
            last_alight: Some((0, departure + 17)),
        };
        relax_walks_from(
            &view,
            &mut labels,
            &[0],
            departure + 180,
            &mut RaptorStats::default(),
            None,
        );
        assert_eq!(labels[1].time, departure + 17 + 75);
        assert_eq!(labels[1].last_alight, Some((0, departure + 17)));
    }

    #[test]
    fn walking_preserves_alighting_provenance_for_pair_rules() {
        use crate::routing_common::timetable::{PackedFootpath, StationTransferRule};
        let mut tt = fixture();
        tt.footpaths_out_offsets = vec![0, 0, 1, 1];
        tt.footpaths_out = vec![PackedFootpath::new(LocationIdx(2), 25).unwrap()];
        tt.footpaths_in_offsets = vec![0, 0, 0, 1];
        tt.footpaths_in = vec![PackedFootpath::new(LocationIdx(1), 25).unwrap()];
        tt.station_transfer_rules.push(StationTransferRule {
            from: LocationIdx(0),
            to: LocationIdx(2),
            min_seconds: 0,
            flags: 1,
        });
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut labels = vec![
            Label {
                time: INF,
                parent: None,
                last_alight: None
            };
            3
        ];
        labels[1] = Label {
            time: 1000,
            parent: None,
            last_alight: Some((0, 1000)),
        };
        relax_walks(&view, &mut labels, 2000);
        assert_eq!(labels[2].time, 1025);
        assert_eq!(labels[2].last_alight, Some((0, 1000)));
        assert!(!can_board(&view, labels[2], 2, 2000));
    }

    #[test]
    fn boarding_uses_exact_departure_second() {
        let tt = fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let first_departure = 20_000_i64 * 86_400 + 480 * 60 + 20;
        let search = |departure, access| {
            route(
                &view,
                &Query {
                    allowed_modes: u16::MAX,
                    departure_unix_seconds: departure,
                    access: vec![WalkingEndpoint {
                        stop: LocationIdx(0),
                        seconds: access,
                    }],
                    egress: vec![WalkingEndpoint {
                        stop: LocationIdx(2),
                        seconds: 0,
                    }],
                    direct_walk_seconds: None,
                    max_boardings: 1,
                    max_duration_seconds: 3_600,
                },
            )
            .unwrap()
        };
        assert_eq!(search(first_departure - 17, 17).len(), 1);
        assert!(search(first_departure - 17, 18).is_empty());
    }

    #[test]
    fn arrive_by_finds_latest_origin_departure_and_keeps_real_arrival() {
        let tt = fixture();
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        // The train departs stop 0 at 08:00:20, arrives stop 2 at 08:23:05.
        // With 2 min access and 3 min egress, we depart at 07:58:20,
        // arrive at 08:26:05 (not the later requested 09:00 deadline).
        let midnight = 20_000_i64 * 86_400;
        let deadline = midnight + 9 * 3600;
        let query = Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: deadline,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 120,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 180,
            }],
            direct_walk_seconds: None,
            max_boardings: 2,
            max_duration_seconds: 2 * 3600,
        };
        let (journeys, stats) =
            crate::routing_common::raptor_arrive_by::route_arrive_by_with_stats(&view, &query)
                .unwrap();
        assert!(!journeys.is_empty());
        assert_eq!(
            journeys[0].departure_unix_seconds,
            midnight + 8 * 3600 + 20 - 120
        );
        assert_eq!(
            journeys[0].arrival_unix_seconds,
            midnight + 8 * 3600 + 23 * 60 + 5 + 180
        );
        assert_eq!(journeys[0].boardings, 1);
        assert!(stats.active_transport_days > 0);
    }

    #[test]
    fn arrive_by_rejects_deadlines_before_egress_is_possible() {
        let bytes = fixture().encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let query = Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: 20_000_i64 * 86_400 + 8 * 3600 + 23 * 60,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 0,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 180,
            }],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 3600,
        };
        assert!(
            crate::routing_common::raptor_arrive_by::route_arrive_by_with_stats(&view, &query)
                .unwrap()
                .0
                .is_empty()
        );
    }

    #[test]
    fn arrive_by_handles_two_transit_legs_and_directional_footpaths() {
        use crate::routing_common::timetable::PackedFootpath;
        let mut tt = multi_route_fixture();
        // A directed footpath 1 -> 2; reverse search MUST traverse the
        // inbound CSR at stop 2, not assume symmetrical footpaths.
        tt.footpaths_out_offsets = vec![0, 0, 1, 1, 1];
        tt.footpaths_out = vec![PackedFootpath::new(LocationIdx(2), 75).unwrap()];
        tt.footpaths_in_offsets = vec![0, 0, 0, 1, 1];
        tt.footpaths_in = vec![PackedFootpath::new(LocationIdx(1), 75).unwrap()];
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let deadline = 20_000_i64 * 86_400 + 8 * 3600 + 40 * 60;
        let query = Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: deadline,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 0,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(3),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 2,
            max_duration_seconds: 7200,
        };
        let journeys =
            crate::routing_common::raptor_arrive_by::route_arrive_by_with_stats(&view, &query)
                .unwrap()
                .0;
        assert_eq!(journeys.len(), 1);
        assert_eq!(journeys[0].boardings, 2);
        assert_eq!(
            journeys[0].arrival_unix_seconds,
            20_000_i64 * 86_400 + 8 * 3600 + 35 * 60
        );
        // The last ride is 2 -> 3, and the first is 0 -> 2.
        assert!(
            journeys[0]
                .legs
                .iter()
                .filter(|leg| matches!(leg, Leg::Ride { .. }))
                .count()
                == 2
        );
    }

    #[test]
    fn arrive_by_direct_walk_uses_deadline_as_actual_arrival() {
        let bytes = fixture().encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let deadline = 20_000_i64 * 86_400 + 72000;
        let query = Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: deadline,
            access: vec![],
            egress: vec![],
            direct_walk_seconds: Some(95),
            max_boardings: 1,
            max_duration_seconds: 180,
        };
        let journeys =
            crate::routing_common::raptor_arrive_by::route_arrive_by_with_stats(&view, &query)
                .unwrap()
                .0;
        assert_eq!(journeys.len(), 1);
        assert_eq!(journeys[0].departure_unix_seconds, deadline - 95);
        assert_eq!(journeys[0].arrival_unix_seconds, deadline);
    }

    #[test]
    fn route_with_one_vehicle_returns_one_boarding() {
        let tt = fixture();
        let binary = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&binary).unwrap();
        let input = Query {
            allowed_modes: u16::MAX,
            departure_unix_seconds: 20_000_i64 * 86_400 + 475 * 60 + 33,
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 2 * 60 + 10,
            }],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(2),
                seconds: 3 * 60 + 15,
            }],
            direct_walk_seconds: None,
            max_boardings: 3,
            max_duration_seconds: 120 * 60,
        };
        let journeys = route(&view, &input).unwrap();
        assert_eq!(journeys.len(), 1);
        assert_eq!(journeys[0].boardings, 1);
        assert_eq!(
            journeys[0].arrival_unix_seconds,
            20_000_i64 * 86_400 + 505 * 60 + 80
        );
    }
}
