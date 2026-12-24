//! Optimize inter-vehicle footpaths after RAPTOR reconstruction.
//!
//! The timetable search keeps its Pareto criteria (departure, arrival, boardings).
//! Once the *same two vehicles* have been chosen, nearby alighting and
//! boarding positions can be re-linked through a shorter legal directed footpath.
//! This is Nigiri's optimize_transfers idea, kept outside the hot route scan.
//!
//! Port of Nigiri 82e55ced src/routing/raptor/optimize_footpaths.cc and
//! src/loader/init_finish.cc::assign_importance. MIT: third_party/nigiri-LICENSE.
//! Boarding occurrences are indexed by stop; ties preserve position order.
//! Catenary retains exact seconds and directed GTFS minimum/prohibited rules.

use crate::routing_common::raptor_query::{
    Journey, Leg, Query, RtRideRef, WalkingEndpoint, transport_event_second,
};
use crate::routing_common::realtime_region::RegionRealtimeSnapshot;
use crate::routing_common::timetable::{
    LocationIdx, PackedStop, RouteIdx, TransportIdx, ZeroCopyTimetable,
};
use std::collections::HashMap;

/// Nigiri's assign_importance, derived once alongside the loaded topology.
/// Keep this outside the wire format so existing Gentian files remain usable.
#[derive(Debug)]
pub(crate) struct StationImportance {
    pub(crate) roots: Vec<usize>,
    pub(crate) values: Vec<u64>,
    pub(crate) maximum: u64,
}

impl StationImportance {
    pub(crate) fn build(tt: &ZeroCopyTimetable<'_>) -> Self {
        // Literal upstream array, including the implicitly zero-initialized
        // final three entries. Use enum indices, not its stale class comments:
        // index 5 is RideSharing, index 12 is ODM in this Nigiri revision.
        const PRIORITY: [u64; 16] = [20, 20, 20, 20, 20, 16, 15, 10, 10, 3, 2, 10, 1, 0, 0, 0];
        let mut route_importance = Vec::with_capacity(tt.route_transport_ranges().len());
        for (r, range) in tt.route_transport_ranges().iter().enumerate() {
            let first_section = tt.route_section_clasz_offsets()[r] as usize;
            let section_end = tt.route_section_clasz_offsets()[r + 1] as usize;
            let clasz = if first_section < section_end {
                tt.route_section_clasz()[first_section]
            } else {
                tt.route_clasz()[r]
            };
            let active_days: u64 = (range.from..range.to)
                .map(|t| {
                    tt.bitfields()[tt.transport_traffic_days()[t as usize].idx()]
                        .words
                        .iter()
                        .map(|w| u64::from(w.count_ones()))
                        .sum::<u64>()
                })
                .sum();
            route_importance.push(active_days * PRIORITY.get(clasz as usize).copied().unwrap_or(0));
        }
        let parents = tt.location_parent();
        let mut values = vec![0u64; parents.len()];
        let mut roots = Vec::with_capacity(parents.len());
        for (i, &parent) in parents.iter().enumerate() {
            // assign_importance aggregates at the immediate parent.
            let at = if parent == LocationIdx::INVALID {
                i
            } else {
                parent.idx()
            };
            for route in tt.routes_at(LocationIdx(i as u32)) {
                values[at] = values[at].saturating_add(route_importance[route.idx()]);
            }
            // timetable::locations::get_root_idx, including its cycle guard.
            let mut root = i;
            let mut steps = 0;
            while parents[root] != LocationIdx::INVALID {
                let p = parents[root].idx();
                if p == i || steps > 20 {
                    root = parent.idx();
                    break;
                }
                root = p;
                steps += 1;
            }
            roots.push(root);
        }
        let maximum = values.iter().copied().max().unwrap_or(0);
        Self {
            roots,
            values,
            maximum,
        }
    }

    /// get_penalty in seconds: duration - station reward - buffer reward.
    fn penalty(&self, duration: u32, buffer: i64, from: u32, to: u32) -> f64 {
        let mut weight = f64::from(duration);
        let root = self.roots[from as usize];
        if root == self.roots[to as usize] && self.maximum != 0 {
            weight -= self.values[root] as f64 / self.maximum as f64 * 180.0;
        }
        weight -= 0.2 * buffer.clamp(0, 900) as f64;
        weight
    }
}

#[derive(Default, Clone, Copy, Debug)]
pub(crate) struct OptimizationStats {
    pub(crate) edges_examined: u64,
    pub(crate) transfers_improved: u64,
}

#[derive(Clone, Copy)]
struct Ride {
    route: RouteIdx,
    transport: TransportIdx,
    service_day: u16,
    board_position: usize,
    alight_position: usize,
    from_stop: u32,
    to_stop: u32,
    departure: i64,
    arrival: i64,
    realtime: Option<RtRideRef>,
}

fn ride(leg: &Leg) -> Option<Ride> {
    if let Leg::Ride {
        route,
        transport,
        service_day,
        board_stop_index,
        alight_stop_index,
        from_stop,
        to_stop,
        departure_unix_seconds,
        arrival_unix_seconds,
        realtime,
    } = *leg
    {
        Some(Ride {
            route: RouteIdx(route),
            transport: TransportIdx(transport),
            service_day,
            board_position: board_stop_index,
            alight_position: alight_stop_index,
            from_stop,
            to_stop,
            departure: departure_unix_seconds,
            arrival: arrival_unix_seconds,
            realtime,
        })
    } else {
        None
    }
}

// Resolve realtime patterns against the exact pinned search snapshot, rather
// than interpreting their stop occurrences using the static route.
impl Ride {
    fn stops<'a>(
        self,
        tt: &'a ZeroCopyTimetable<'_>,
        snapshot: Option<&'a RegionRealtimeSnapshot>,
    ) -> Option<&'a [PackedStop]> {
        if let Some(rt) = self.realtime {
            let snapshot = snapshot?;
            if !snapshot.is_published()
                || snapshot.publication_seq != rt.publication_seq
                || rt.run.chateau_slot != rt.pattern.chateau_slot
                || snapshot.run(rt.run)?.pattern != rt.pattern.pattern
            {
                return None;
            }
            snapshot.stops(tt, rt.pattern)
        } else {
            let range = tt.route_transport_ranges().get(self.route.idx())?;
            if self.transport.0 < range.from || self.transport.0 >= range.to {
                return None;
            }
            Some(tt.stops_on(self.route))
        }
    }

    fn event(
        self,
        tt: &ZeroCopyTimetable<'_>,
        snapshot: Option<&RegionRealtimeSnapshot>,
        position: usize,
        arrival: bool,
    ) -> Option<i64> {
        if let Some(rt) = self.realtime {
            let slot = position.checked_mul(2)?.checked_sub(arrival as usize)?;
            snapshot?.run_event_time(rt.run, slot)
        } else {
            let midnight =
                (i64::from(tt.header().first_utc_day) + i64::from(self.service_day)) * 86_400;
            transport_event_second(tt, self.route, self.transport, position, arrival, midnight)
        }
    }

    fn checked_stops<'a>(
        self,
        tt: &'a ZeroCopyTimetable<'_>,
        snapshot: Option<&'a RegionRealtimeSnapshot>,
    ) -> Option<&'a [PackedStop]> {
        let stops = self.stops(tt, snapshot)?;
        let board = stops.get(self.board_position)?;
        let alight = stops.get(self.alight_position)?;
        if self.board_position >= self.alight_position
            || board.location().0 != self.from_stop
            || !board.outbound()
            || alight.location().0 != self.to_stop
            || !alight.inbound()
            || self.event(tt, snapshot, self.board_position, false) != Some(self.departure)
            || self.event(tt, snapshot, self.alight_position, true) != Some(self.arrival)
        {
            return None;
        }
        Some(stops)
    }
}

/// Vehicle-change time runs in parallel with walking, not in addition to it.
/// A forbidden directed stop pair cannot be used even if OSR can walk it.
fn change_seconds(tt: &ZeroCopyTimetable<'_>, from: u32, to: u32) -> Option<u32> {
    let a = from as usize;
    let b = to as usize;
    let from_change = tt.scale_station_change_seconds(*tt.location_transfer_seconds().get(a)?);
    let to_change = tt.scale_station_change_seconds(*tt.location_transfer_seconds().get(b)?);
    let rule = tt.station_transfer_rule(LocationIdx(from), LocationIdx(to));
    if rule.is_some_and(|r| r.prohibited()) {
        return None;
    }
    Some(
        from_change
            .max(to_change)
            .max(rule.map_or(0, |r| r.min_seconds)),
    )
}

#[derive(Clone, Copy)]
struct Choice {
    from_stop: u32,
    to_stop: u32,
    from_position: usize,
    to_position: usize,
    arrival: i64,
    departure: i64,
    walking_seconds: u32,
}

// Flat occurrence storage avoids a heap allocation per distinct boarding stop.
// The index maps a stop to a linked list of positions, including loop routes.
#[derive(Clone, Copy)]
struct BoardingOccurrence {
    position: usize,
    departure: i64,
    next: Option<usize>,
}

fn best_transfer(
    tt: &ZeroCopyTimetable<'_>,
    importance: &StationImportance,
    snapshot: Option<&RegionRealtimeSnapshot>,
    previous: Ride,
    from_stop: u32,
    to_stop: u32,
    walking_seconds: u32,
    next: Ride,
    stats: &mut OptimizationStats,
) -> Option<Choice> {
    let first = previous.checked_stops(tt, snapshot)?;
    let second = next.checked_stops(tt, snapshot)?;
    if from_stop != previous.to_stop || to_stop != next.from_stop {
        return None;
    }

    let original_buffer = change_seconds(tt, from_stop, to_stop).and_then(|change| {
        let gap = next.departure - previous.arrival;
        (gap >= i64::from(walking_seconds.max(change))).then_some(gap - i64::from(walking_seconds))
    });
    let mut penalty_best = original_buffer
        .map(|buffer| importance.penalty(walking_seconds, buffer, from_stop, to_stop))
        .unwrap_or(f64::INFINITY);
    let mut best: Option<Choice> = None;

    let mut boarding = HashMap::<u32, usize>::with_capacity(next.alight_position);
    let mut occurrences = Vec::<BoardingOccurrence>::with_capacity(next.alight_position);
    let mut latest_departure = i64::MIN;
    for (position, stop) in second[..next.alight_position].iter().enumerate().rev() {
        if !stop.outbound() {
            continue;
        }
        let Some(departure) = next.event(tt, snapshot, position, false) else {
            continue;
        };
        if departure > next.arrival {
            continue;
        }
        latest_departure = latest_departure.max(departure);
        let next_occurrence = boarding.insert(stop.location().0, occurrences.len());
        occurrences.push(BoardingOccurrence {
            position,
            departure,
            next: next_occurrence,
        });
    }

    // Enumerate all feasible alighting occurrences on the first run. Each
    // adjacency list is scanned once, rather than once per boarding position.
    for (from_position, stop) in first.iter().enumerate().skip(previous.board_position + 1) {
        if !stop.inbound() {
            continue;
        }
        let Some(arrival) = previous.event(tt, snapshot, from_position, true) else {
            continue;
        };
        if arrival < previous.departure || arrival > latest_departure {
            continue;
        }
        let from = stop.location().0;
        let mut consider = |to: u32, walking: u32, change: u32, head: usize| {
            let mut current = Some(head);
            while let Some(index) = current {
                let occurrence = occurrences[index];
                current = occurrence.next;
                let gap = occurrence.departure - arrival;
                if gap < i64::from(walking.max(change)) {
                    continue;
                }
                let penalty = importance.penalty(walking, gap - i64::from(walking), from, to);
                // Preserve the original on a tie; for improving candidates,
                // preserve the old lexicographic stop-position iteration order.
                if penalty < penalty_best
                    || (penalty == penalty_best
                        && best.is_some_and(|old| {
                            (from_position, occurrence.position)
                                < (old.from_position, old.to_position)
                        }))
                {
                    penalty_best = penalty;
                    best = Some(Choice {
                        from_stop: from,
                        to_stop: to,
                        from_position,
                        to_position: occurrence.position,
                        arrival,
                        departure: occurrence.departure,
                        walking_seconds: walking,
                    });
                }
            }
        };

        // The kernel permits same-stop interchanges without a self-edge.
        // Store the reflexive station/GTFS minimum in the transfer leg, as
        // reconstruction and validation already expect.
        if let Some(&head) = boarding.get(&from) {
            if let Some(change) = change_seconds(tt, from, from) {
                consider(from, change, change, head);
            }
        }
        for fp in tt.footpaths_from(stop.location()) {
            stats.edges_examined += 1;
            let walking = fp.seconds();
            // The timetable validates ascending walk durations. Even the
            // latest possible departure cannot use this or any longer edge.
            if i64::from(walking) > latest_departure - arrival {
                break;
            }
            let to = fp.target().0;
            let Some(&head) = boarding.get(&to) else {
                continue;
            };
            if let Some(change) = change_seconds(tt, from, to) {
                consider(to, walking, change, head);
            }
        }
    }
    best
}

/// Re-link the walking connection between adjacent rides without changing
/// either scheduled vehicle, any service day, or journey departure/arrival.
/// Caller must run this before Pareto reduction and journey serialization.
pub(crate) fn optimize_internal_transfers(
    tt: &ZeroCopyTimetable<'_>,
    journey: &mut Journey,
) -> OptimizationStats {
    if !journey.legs.windows(3).any(|legs| {
        matches!(
            (&legs[0], &legs[1], &legs[2]),
            (Leg::Ride { .. }, Leg::Transfer { .. }, Leg::Ride { .. })
        )
    }) {
        return OptimizationStats::default();
    }
    let importance = StationImportance::build(tt);
    optimize_internal_transfers_with_importance(tt, &importance, journey)
}

pub(crate) fn optimize_internal_transfers_with_importance(
    tt: &ZeroCopyTimetable<'_>,
    importance: &StationImportance,
    journey: &mut Journey,
) -> OptimizationStats {
    optimize_transfers(tt, importance, None, journey)
}

fn optimize_transfers(
    tt: &ZeroCopyTimetable<'_>,
    importance: &StationImportance,
    snapshot: Option<&RegionRealtimeSnapshot>,
    journey: &mut Journey,
) -> OptimizationStats {
    let mut stats = OptimizationStats::default();
    if journey.legs.len() < 3 {
        return stats;
    }
    for i in 1..journey.legs.len() - 1 {
        let (
            Some(previous),
            Leg::Transfer {
                from_stop,
                to_stop,
                seconds,
            },
            Some(next),
        ) = (
            ride(&journey.legs[i - 1]),
            &journey.legs[i],
            ride(&journey.legs[i + 1]),
        )
        else {
            continue;
        };
        let Some(best) = best_transfer(
            tt, importance, snapshot, previous, *from_stop, *to_stop, *seconds, next, &mut stats,
        ) else {
            continue;
        };
        if let Leg::Ride {
            to_stop,
            alight_stop_index,
            arrival_unix_seconds,
            ..
        } = &mut journey.legs[i - 1]
        {
            *to_stop = best.from_stop;
            *alight_stop_index = best.from_position;
            *arrival_unix_seconds = best.arrival;
        }
        if let Leg::Transfer {
            from_stop,
            to_stop,
            seconds,
        } = &mut journey.legs[i]
        {
            *from_stop = best.from_stop;
            *to_stop = best.to_stop;
            *seconds = best.walking_seconds;
        }
        if let Leg::Ride {
            from_stop,
            board_stop_index,
            departure_unix_seconds,
            ..
        } = &mut journey.legs[i + 1]
        {
            *from_stop = best.to_stop;
            *board_stop_index = best.to_position;
            *departure_unix_seconds = best.departure;
        }
        stats.transfers_improved += 1;
    }
    stats
}

// Endpoint durations are already computed by the street router for the query.
// Use the shortest provided offset for each stop, without another OSR call.
fn endpoint_index(endpoints: &[WalkingEndpoint]) -> HashMap<u32, u32> {
    let mut result = HashMap::<u32, u32>::with_capacity(endpoints.len());
    for ep in endpoints {
        result
            .entry(ep.stop.0)
            .and_modify(|seconds| *seconds = (*seconds).min(ep.seconds))
            .or_insert(ep.seconds);
    }
    result
}

fn optimize_access(
    tt: &ZeroCopyTimetable<'_>,
    q: &Query,
    snapshot: Option<&RegionRealtimeSnapshot>,
    j: &mut Journey,
) {
    let [Leg::Access { seconds, .. }, first, ..] = j.legs.as_slice() else {
        return;
    };
    let Some(r) = ride(first) else { return };
    let Some(stops) = r.checked_stops(tt, snapshot) else {
        return;
    };
    let access = endpoint_index(&q.access);
    let mut best = None;
    let mut best_walk = *seconds;
    let mut best_start = j.departure_unix_seconds;
    for (position, stop) in stops.iter().enumerate().take(r.alight_position) {
        if !stop.outbound() {
            continue;
        }
        let Some(&walk) = access.get(&stop.location().0) else {
            continue;
        };
        let Some(event) = r.event(tt, snapshot, position, false) else {
            continue;
        };
        let Some(start) = event.checked_sub(i64::from(walk)) else {
            continue;
        };
        if event > r.arrival || start < j.departure_unix_seconds {
            continue;
        }
        if walk < best_walk || (walk == best_walk && start > best_start) {
            best_walk = walk;
            best_start = start;
            best = Some((position, stop.location().0, event));
        }
    }
    if let Some((position, stop, event)) = best {
        j.legs[0] = Leg::Access {
            to_stop: stop,
            seconds: best_walk,
        };
        if let Leg::Ride {
            from_stop,
            board_stop_index,
            departure_unix_seconds,
            ..
        } = &mut j.legs[1]
        {
            *from_stop = stop;
            *board_stop_index = position;
            *departure_unix_seconds = event;
        }
        j.departure_unix_seconds = best_start;
    }
}

fn optimize_egress(
    tt: &ZeroCopyTimetable<'_>,
    q: &Query,
    snapshot: Option<&RegionRealtimeSnapshot>,
    j: &mut Journey,
) {
    let [.., last, Leg::Egress { seconds, .. }] = j.legs.as_slice() else {
        return;
    };
    let Some(r) = ride(last) else { return };
    let Some(stops) = r.checked_stops(tt, snapshot) else {
        return;
    };
    let egress = endpoint_index(&q.egress);
    let mut best = None;
    let mut best_walk = *seconds;
    let mut best_end = j.arrival_unix_seconds;
    for (position, stop) in stops.iter().enumerate().skip(r.board_position + 1) {
        if !stop.inbound() {
            continue;
        }
        let Some(&walk) = egress.get(&stop.location().0) else {
            continue;
        };
        let Some(event) = r.event(tt, snapshot, position, true) else {
            continue;
        };
        let Some(end) = event.checked_add(i64::from(walk)) else {
            continue;
        };
        if event < r.departure || end > j.arrival_unix_seconds {
            continue;
        }
        if walk < best_walk || (walk == best_walk && end < best_end) {
            best_walk = walk;
            best_end = end;
            best = Some((position, stop.location().0, event));
        }
    }
    if let Some((position, stop, event)) = best {
        let i = j.legs.len() - 2;
        if let Leg::Ride {
            to_stop,
            alight_stop_index,
            arrival_unix_seconds,
            ..
        } = &mut j.legs[i]
        {
            *to_stop = stop;
            *alight_stop_index = position;
            *arrival_unix_seconds = event;
        }
        j.legs[i + 1] = Leg::Egress {
            from_stop: stop,
            seconds: best_walk,
        };
        j.arrival_unix_seconds = best_end;
    }
}

/// Finalize an already validated run chain without changing its vehicles or
/// worsening the origin departure or destination arrival. No search labels,
/// timetable data, or street-routing calls are added.
pub(crate) fn optimize_journey_with_realtime(
    tt: &ZeroCopyTimetable<'_>,
    importance: &StationImportance,
    q: &Query,
    snapshot: Option<&RegionRealtimeSnapshot>,
    journey: &mut Journey,
) -> OptimizationStats {
    // Match Nigiri: optimize the outer offsets first. They can expose
    // additional legal boarding/alighting occurrences for an inner transfer,
    // particularly on a modified realtime pattern.
    optimize_access(tt, q, snapshot, journey);
    optimize_egress(tt, q, snapshot, journey);
    optimize_transfers(tt, importance, snapshot, journey)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing_common::timetable::{
        BitfieldIdx, Delta, PackedFootpath, PackedStop, Range, StationTransferRule, TimetableOwned,
        TimingProfileIdx, TrafficDays,
    };

    fn fixture() -> TimetableOwned {
        let mut tt = TimetableOwned::empty(20_000, 1);
        tt.add_source("test", "feed", "attempt").unwrap();
        for _ in 0..7 {
            tt.coordinates.push(Default::default());
            tt.location_id.push(Default::default());
            tt.location_name.push(Default::default());
            tt.location_source.push(Default::default());
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(1);
            tt.location_transfer_seconds.push(120);
            tt.location_routes_offsets.push(0);
            tt.footpaths_out_offsets.push(0);
            tt.footpaths_in_offsets.push(0);
        }
        for i in 0..4 {
            tt.route_stops
                .push(PackedStop::new(LocationIdx(i), true, true, true, true).unwrap());
        }
        for i in 4..7 {
            tt.route_stops
                .push(PackedStop::new(LocationIdx(i), true, true, true, true).unwrap());
        }
        tt.route_stop_offsets.extend([4, 7]);
        tt.route_transport_ranges
            .extend([Range { from: 0, to: 1 }, Range { from: 1, to: 2 }]);
        tt.route_clasz.extend([10, 10]);
        tt.route_section_clasz_offsets.extend([0, 0]);
        tt.section_flag_offsets.extend([0, 0]);
        tt.transport_to_trip_section_offsets.extend([0, 0]);
        tt.timing_profile_events.extend(
            [0, 300, 300, 600, 600, 780, 0, 300, 300, 900]
                .into_iter()
                .map(|n| Delta::from_seconds(n).unwrap()),
        );
        tt.timing_profile_offsets.extend([6, 10]);
        tt.transport_route.extend([RouteIdx(0), RouteIdx(1)]);
        tt.transport_timing_profile
            .extend([TimingProfileIdx(0), TimingProfileIdx(1)]);
        tt.transport_first_dep_offset.extend([
            Delta::from_seconds(8 * 3600).unwrap(),
            Delta::from_seconds(8 * 3600 + 20 * 60).unwrap(),
        ]);
        tt.transport_initial_day_offset.extend([0, 0]);
        let mut days = TrafficDays::default();
        days.set(0, true).unwrap();
        tt.bitfields.push(days);
        tt.transport_traffic_days
            .extend([BitfieldIdx(1), BitfieldIdx(1)]);
        tt.route_traffic_days
            .extend([BitfieldIdx(1), BitfieldIdx(1)]);
        // 1 -> 4 is the long walk; 2 -> 5 is the 149-second shortcut.
        let edges = [
            vec![],
            vec![(4, 524)],
            vec![(5, 149)],
            vec![],
            vec![],
            vec![],
            vec![],
        ];
        let mut inbound = vec![Vec::new(); 7];
        for (from, outgoing) in edges.iter().enumerate() {
            for &(to, duration) in outgoing {
                tt.footpaths_out
                    .push(PackedFootpath::new(LocationIdx(to), duration).unwrap());
                inbound[to as usize].push((from as u32, duration));
            }
            tt.footpaths_out_offsets[from + 1] = tt.footpaths_out.len() as u32;
        }
        for (to, incoming) in inbound.into_iter().enumerate() {
            for (from, duration) in incoming {
                tt.footpaths_in
                    .push(PackedFootpath::new(LocationIdx(from), duration).unwrap());
            }
            tt.footpaths_in_offsets[to + 1] = tt.footpaths_in.len() as u32;
        }
        tt.location_routes_offsets = vec![0, 1, 2, 3, 4, 5, 6, 7];
        tt.location_routes = (0..7).map(|i| RouteIdx(u32::from(i >= 4))).collect();
        tt
    }

    fn journey() -> Journey {
        let midnight = 20_000_i64 * 86_400;
        Journey {
            boardings: 2,
            departure_unix_seconds: midnight + 8 * 3600,
            arrival_unix_seconds: midnight + 8 * 3600 + 35 * 60,
            legs: vec![
                Leg::Access {
                    to_stop: 0,
                    seconds: 0,
                },
                Leg::Ride {
                    from_stop: 0,
                    to_stop: 1,
                    route: 0,
                    transport: 0,
                    service_day: 0,
                    board_stop_index: 0,
                    alight_stop_index: 1,
                    departure_unix_seconds: midnight + 8 * 3600,
                    arrival_unix_seconds: midnight + 8 * 3600 + 300,
                    realtime: None,
                },
                Leg::Transfer {
                    from_stop: 1,
                    to_stop: 4,
                    seconds: 524,
                },
                Leg::Ride {
                    from_stop: 4,
                    to_stop: 6,
                    route: 1,
                    transport: 1,
                    service_day: 0,
                    board_stop_index: 0,
                    alight_stop_index: 2,
                    departure_unix_seconds: midnight + 8 * 3600 + 20 * 60,
                    arrival_unix_seconds: midnight + 8 * 3600 + 35 * 60,
                    realtime: None,
                },
                Leg::Egress {
                    from_stop: 6,
                    seconds: 0,
                },
            ],
        }
    }

    #[test]
    fn replaces_524_second_transfer_with_149_seconds_on_the_same_vehicles() {
        let bytes = fixture().encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        let before = (
            j.departure_unix_seconds,
            j.arrival_unix_seconds,
            j.boardings,
        );
        let stats = optimize_internal_transfers(&tt, &mut j);
        assert_eq!(stats.transfers_improved, 1);
        assert!(stats.edges_examined >= 2);
        assert_eq!(
            before,
            (
                j.departure_unix_seconds,
                j.arrival_unix_seconds,
                j.boardings
            )
        );
        assert!(matches!(
            j.legs[1],
            Leg::Ride {
                to_stop: 2,
                alight_stop_index: 2,
                transport: 0,
                ..
            }
        ));
        assert!(matches!(
            j.legs[2],
            Leg::Transfer {
                from_stop: 2,
                to_stop: 5,
                seconds: 149
            }
        ));
        assert!(matches!(
            j.legs[3],
            Leg::Ride {
                from_stop: 5,
                board_stop_index: 1,
                transport: 1,
                ..
            }
        ));
        // Idempotent; a second optimization must not oscillate the stop pair.
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
    }

    #[test]
    fn does_not_choose_short_walk_if_the_next_vehicle_has_already_left() {
        let mut owned = fixture();
        // Arrival at stop 2 at 08:24:00, short walk finishes after 08:25:00.
        owned.timing_profile_events[3] = Delta::from_seconds(24 * 60).unwrap();
        owned.timing_profile_events[4] = Delta::from_seconds(24 * 60).unwrap();
        owned.timing_profile_events[5] = Delta::from_seconds(25 * 60).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
        assert!(matches!(j.legs[2], Leg::Transfer { seconds: 524, .. }));
    }

    #[test]
    fn respects_directional_gtfs_transfer_prohibitions() {
        let mut owned = fixture();
        owned.station_transfer_rules.push(StationTransferRule {
            from: LocationIdx(2),
            to: LocationIdx(5),
            min_seconds: 0,
            flags: 1,
        });
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
    }

    #[test]
    fn rejects_non_alighting_and_non_boarding_stops() {
        let mut owned = fixture();
        owned.route_stops[2] = PackedStop::new(LocationIdx(2), false, true, true, true).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
        // Reinstate alighting; disallow boarding at the shorter target instead.
        let mut owned = fixture();
        owned.route_stops[5] = PackedStop::new(LocationIdx(5), true, false, true, true).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
    }

    #[test]
    fn larger_minimum_change_time_can_rule_out_a_short_transfer() {
        let mut owned = fixture();
        owned.station_transfer_rules.push(StationTransferRule {
            from: LocationIdx(2),
            to: LocationIdx(5),
            min_seconds: 1000,
            flags: 0,
        });
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
    }

    #[test]
    fn importance_counts_active_days_and_aggregates_at_station_parent() {
        let mut owned = fixture();
        owned.location_parent[2] = LocationIdx(3);
        owned.location_parent[5] = LocationIdx(3);
        // Bus weight 2: one route at each of 2, 3 and 5, one active day.
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let importance = StationImportance::build(&tt);
        assert_eq!(importance.values[3], 6);
        assert_eq!(importance.maximum, 6);
        assert_eq!(importance.penalty(200, 0, 2, 5), 20.0);
        assert_eq!(importance.penalty(200, 0, 1, 4), 200.0);
        assert_eq!(importance.penalty(200, 900, 1, 4), 20.0);
        assert_eq!(importance.penalty(200, 1800, 1, 4), 20.0);

        // Twice the service days doubles the contribution. First-section
        // class takes precedence over the route's fallback class.
        owned.bitfields[1].set(1, true).unwrap();
        owned.route_section_clasz = vec![1]; // HighSpeed: weight 20
        owned.route_section_clasz_offsets = vec![0, 1, 1];
        owned.section_flag_offsets = vec![0, 1, 1];
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let importance = StationImportance::build(&tt);
        assert_eq!(importance.values[3], 84); // 40 + 40 + 4
        assert_eq!(importance.maximum, 84);
    }

    #[test]
    fn station_reward_can_prefer_a_longer_walk_and_remains_idempotent() {
        let mut owned = fixture();
        owned.location_parent[2] = LocationIdx(3);
        owned.location_parent[5] = LocationIdx(3);
        owned.footpaths_out[1] = PackedFootpath::new(LocationIdx(5), 600).unwrap();
        owned.footpaths_in[1] = PackedFootpath::new(LocationIdx(2), 600).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            1
        );
        assert!(matches!(
            j.legs[2],
            Leg::Transfer {
                from_stop: 2,
                to_stop: 5,
                seconds: 600
            }
        ));
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
    }

    #[test]
    fn zero_importance_is_finite_and_negative_buffer_is_not_rewarded() {
        let mut owned = fixture();
        owned.bitfields[1] = TrafficDays::default();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let importance = StationImportance::build(&tt);
        assert_eq!(importance.maximum, 0);
        assert_eq!(importance.penalty(200, 0, 2, 2), 200.0);
        assert_eq!(importance.penalty(200, -10, 2, 2), 200.0);
    }

    #[test]
    fn equal_penalty_keeps_original_and_allows_boarding_at_exact_walk_arrival() {
        let mut owned = fixture();
        // Both transfer pairs have the same walk and buffer: keep original.
        owned.transport_first_dep_offset[1] = Delta::from_seconds(8 * 3600 + 1200).unwrap();
        owned.footpaths_out[1] = PackedFootpath::new(LocationIdx(5), 524).unwrap();
        owned.footpaths_in[1] = PackedFootpath::new(LocationIdx(2), 524).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            0
        );
        assert!(matches!(
            j.legs[2],
            Leg::Transfer {
                from_stop: 1,
                to_stop: 4,
                ..
            }
        ));

        // Exact boundary at 08:25:00: arrival 08:22:31 plus 149 seconds.
        let mut owned = fixture();
        owned.timing_profile_events[3] = Delta::from_seconds(1351).unwrap();
        owned.timing_profile_events[4] = Delta::from_seconds(1351).unwrap();
        owned.timing_profile_events[5] = Delta::from_seconds(1400).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            1
        );
        assert!(matches!(j.legs[2], Leg::Transfer { seconds: 149, .. }));
    }

    #[test]
    fn live_pong_uses_later_alighting_shortcut_in_both_query_directions() {
        use crate::routing_common::pong::route_pong_with_stats_precomputed;
        use crate::routing_common::profile_compact_reconstruct::valid_journey;
        use crate::routing_common::profile_search::ProfileOptions;
        use crate::routing_common::raptor_query::{Query, WalkingEndpoint};
        for walk in [149, 600] {
            let mut owned = fixture();
            if walk == 600 {
                owned.location_parent[2] = LocationIdx(3);
                owned.location_parent[5] = LocationIdx(3);
                owned.footpaths_out[1] = PackedFootpath::new(LocationIdx(5), walk).unwrap();
                owned.footpaths_in[1] = PackedFootpath::new(LocationIdx(2), walk).unwrap();
            }
            let bytes = owned.encode().unwrap();
            let tt = ZeroCopyTimetable::new(&bytes).unwrap();
            let base = i64::from(tt.header().first_utc_day) * 86_400;
            for arrive_by in [false, true] {
                let q = Query {
                    departure_unix_seconds: base + if arrive_by { 9 * 3600 } else { 8 * 3600 - 60 },
                    access: vec![WalkingEndpoint {
                        stop: LocationIdx(0),
                        seconds: 0,
                    }],
                    egress: vec![WalkingEndpoint {
                        stop: LocationIdx(6),
                        seconds: 0,
                    }],
                    direct_walk_seconds: None,
                    max_boardings: 2,
                    max_duration_seconds: 3600,
                    allowed_modes: u16::MAX,
                };
                let (journeys, _) = route_pong_with_stats_precomputed(
                    &tt,
                    &q,
                    ProfileOptions {
                        min_itineraries: 1,
                        ..ProfileOptions::default()
                    },
                    arrive_by,
                    None,
                )
                .unwrap();
                assert_eq!(journeys.len(), 1, "arrive_by={arrive_by}");
                let j = &journeys[0];
                assert!(valid_journey(&tt, &q, j));
                assert_eq!(
                    (
                        j.departure_unix_seconds,
                        j.arrival_unix_seconds,
                        j.boardings
                    ),
                    (base + 8 * 3600, base + 8 * 3600 + 35 * 60, 2)
                );
                assert!(
                    matches!(
                        j.legs[1],
                        Leg::Ride {
                            to_stop: 2,
                            alight_stop_index: 2,
                            transport: 0,
                            ..
                        }
                    ),
                    "{j:?}"
                );
                assert!(
                    matches!(
                        j.legs[2],
                        Leg::Transfer {
                            from_stop: 2,
                            to_stop: 5,
                            seconds
                        } if seconds == walk
                    ),
                    "{j:?}"
                );
                assert!(
                    matches!(
                        j.legs[3],
                        Leg::Ride {
                            from_stop: 5,
                            board_stop_index: 1,
                            transport: 1,
                            ..
                        }
                    ),
                    "{j:?}"
                );
            }
        }
    }
    #[test]
    fn indexed_scan_visits_each_outgoing_edge_once() {
        let bytes = fixture().encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        let stats = optimize_internal_transfers(&tt, &mut j);
        assert_eq!(stats.edges_examined, 2);
        assert_eq!(stats.transfers_improved, 1);
    }

    #[test]
    fn finds_downstream_same_stop_without_self_footpath() {
        let mut owned = fixture();
        owned.route_stops[5] = PackedStop::new(LocationIdx(2), true, true, true, true).unwrap();
        owned.location_routes = vec![
            RouteIdx(0),
            RouteIdx(0),
            RouteIdx(0),
            RouteIdx(1),
            RouteIdx(0),
            RouteIdx(1),
            RouteIdx(1),
        ];
        owned.location_routes_offsets = vec![0, 1, 2, 4, 5, 6, 6, 7];
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let mut j = journey();
        assert_eq!(
            optimize_internal_transfers(&tt, &mut j).transfers_improved,
            1
        );
        assert!(matches!(
            j.legs[2],
            Leg::Transfer {
                from_stop: 2,
                to_stop: 2,
                seconds: 120
            }
        ));
        assert!(matches!(
            j.legs[1],
            Leg::Ride {
                alight_stop_index: 2,
                ..
            }
        ));
        assert!(matches!(
            j.legs[3],
            Leg::Ride {
                board_stop_index: 1,
                ..
            }
        ));
    }

    #[test]
    fn indexed_transfer_checks_later_repeated_boarding_occurrence() {
        let mut owned = fixture();
        owned.route_stops[4] = PackedStop::new(LocationIdx(5), true, true, true, true).unwrap();
        owned.location_routes = vec![
            RouteIdx(0),
            RouteIdx(0),
            RouteIdx(0),
            RouteIdx(0),
            RouteIdx(1),
            RouteIdx(1),
        ];
        owned.location_routes_offsets = vec![0, 1, 2, 3, 4, 4, 5, 6];
        owned.transport_first_dep_offset[1] = Delta::from_seconds(8 * 3600 + 500).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000_i64 * 86_400 + 8 * 3600;
        let importance = StationImportance::build(&tt);
        let previous = ride(&journey().legs[1]).unwrap();
        let mut next = ride(&journey().legs[3]).unwrap();
        next.from_stop = 5;
        next.departure = base + 500;
        next.arrival = base + 1400;
        // At stop 2 (08:10), the first visit to stop 5 (08:08:20)
        // has departed. The second visit (08:13:20) is feasible.
        let best = best_transfer(
            &tt,
            &importance,
            None,
            previous,
            1,
            5,
            524,
            next,
            &mut OptimizationStats::default(),
        )
        .unwrap();
        assert_eq!((best.from_position, best.to_position), (2, 1));
    }

    fn endpoint_query(base: i64, arrive_by: bool) -> Query {
        Query {
            departure_unix_seconds: base + if arrive_by { 780 } else { -60 },
            access: vec![WalkingEndpoint {
                stop: LocationIdx(0),
                seconds: 0,
            }],
            egress: vec![
                WalkingEndpoint {
                    stop: LocationIdx(1),
                    seconds: 420,
                },
                WalkingEndpoint {
                    stop: LocationIdx(2),
                    seconds: 120,
                },
            ],
            direct_walk_seconds: None,
            max_boardings: 1,
            max_duration_seconds: 3600,
            allowed_modes: u16::MAX,
        }
    }

    #[test]
    fn endpoint_optimizer_alights_later_without_arriving_later() {
        use crate::routing_common::profile_compact_reconstruct::valid_journey;
        let bytes = fixture().encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000_i64 * 86_400 + 8 * 3600;
        let q = endpoint_query(base, false);
        let mut j = journey();
        j.boardings = 1;
        j.legs.truncate(2);
        j.legs.push(Leg::Egress {
            from_stop: 1,
            seconds: 420,
        });
        j.arrival_unix_seconds = base + 720;
        assert!(valid_journey(&tt, &q, &j));
        optimize_journey_with_realtime(&tt, &StationImportance::build(&tt), &q, None, &mut j);
        assert!(matches!(
            j.legs[1],
            Leg::Ride {
                to_stop: 2,
                alight_stop_index: 2,
                ..
            }
        ));
        assert!(matches!(
            j.legs[2],
            Leg::Egress {
                from_stop: 2,
                seconds: 120
            }
        ));
        assert_eq!(j.arrival_unix_seconds, base + 720);
        assert!(valid_journey(&tt, &q, &j));
    }

    #[test]
    fn live_pong_prefers_shorter_egress_in_both_directions() {
        use crate::routing_common::pong::route_pong_with_stats_precomputed;
        use crate::routing_common::profile_compact_reconstruct::valid_journey;
        use crate::routing_common::profile_search::ProfileOptions;
        let bytes = fixture().encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000_i64 * 86_400 + 8 * 3600;
        for arrive_by in [false, true] {
            let q = endpoint_query(base, arrive_by);
            let (journeys, _) = route_pong_with_stats_precomputed(
                &tt,
                &q,
                ProfileOptions {
                    min_itineraries: 1,
                    ..ProfileOptions::default()
                },
                arrive_by,
                None,
            )
            .unwrap();
            assert!(!journeys.is_empty());
            for j in journeys {
                assert!(valid_journey(&tt, &q, &j));
                assert!(matches!(
                    j.legs.last(),
                    Some(Leg::Egress {
                        from_stop: 2,
                        seconds: 120
                    })
                ));
                assert_eq!(j.arrival_unix_seconds, base + 720);
            }
        }
    }

    #[test]
    fn live_pong_optimizes_added_dynamic_and_delayed_runs() {
        use crate::routing_common::pong::{PongControl, route_pong_observed};
        use crate::routing_common::profile_compact_reconstruct::valid_journey_with_realtime;
        use crate::routing_common::profile_search::ProfileOptions;
        use crate::routing_common::realtime_overlay::{
            RealtimeOverlayBuilder, RtPatternInput, RtRunInput,
        };
        use crate::routing_common::realtime_region::ChateauRealtimeShard;
        use crate::routing_common::timetable::{DayIdx, SourceIdx};
        use std::collections::BTreeSet;
        use std::sync::Arc;

        for later_arrival in [660, 1540] {
            let bytes = fixture().encode().unwrap();
            let tt = ZeroCopyTimetable::new(&bytes).unwrap();
            let base = 20_000_i64 * 86_400 + 8 * 3600;
            let mut builder = RealtimeOverlayBuilder::new_sparse(&tt, [4; 32], 1);
            // Cancel the scheduled run. The replacement is an ADDED trip
            // with a shorter, dynamic stop pattern and no static route ID.
            builder.cancel_static(TransportIdx(0), DayIdx(0)).unwrap();
            builder
                .add_run(RtRunInput {
                    source: SourceIdx(0),
                    original: None,
                    service_date: 20_000,
                    external_id: Some("5:extra::20000".into()),
                    pattern: RtPatternInput::Stops(tt.stops_on(RouteIdx(0))[..3].to_vec()),
                    event_times: vec![base + 60, base + 360, base + 360, base + later_arrival],
                    metadata: None,
                })
                .unwrap();
            builder
                .add_run(RtRunInput {
                    source: SourceIdx(0),
                    original: Some((TransportIdx(1), DayIdx(0))),
                    service_date: 20_000,
                    external_id: None,
                    pattern: RtPatternInput::Static(RouteIdx(1)),
                    event_times: vec![base + 1260, base + 1560, base + 1560, base + 2160],
                    metadata: None,
                })
                .unwrap();
            let snapshot = Arc::new(
                RegionRealtimeSnapshot::compose(
                    &tt,
                    [4; 32],
                    1,
                    &BTreeSet::from(["test".to_owned()]),
                    vec![ChateauRealtimeShard {
                        chateau: "test".into(),
                        overlay: Arc::new(builder.finish().unwrap()),
                    }],
                )
                .unwrap(),
            );
            for arrive_by in [false, true] {
                let q = Query {
                    departure_unix_seconds: base + if arrive_by { 3600 } else { -60 },
                    access: vec![WalkingEndpoint {
                        stop: LocationIdx(0),
                        seconds: 0,
                    }],
                    egress: vec![WalkingEndpoint {
                        stop: LocationIdx(6),
                        seconds: 0,
                    }],
                    direct_walk_seconds: None,
                    max_boardings: 2,
                    max_duration_seconds: 3600,
                    allowed_modes: u16::MAX,
                };
                let expected = if later_arrival == 660 {
                    (2, 5, 149)
                } else {
                    (1, 4, 524)
                };
                let check = |j: &Journey| {
                    assert!(valid_journey_with_realtime(&tt, &q, j, Some(&snapshot)));
                    assert_eq!(j.boardings, 2);
                    assert_eq!(j.departure_unix_seconds, base + 60);
                    assert_eq!(j.arrival_unix_seconds, base + 2160);
                    assert!(matches!(&j.legs[1], Leg::Ride {
                        transport: u32::MAX, realtime: Some(_), to_stop, .. } if *to_stop == expected.0));
                    assert!(
                        matches!(&j.legs[2], Leg::Transfer { from_stop, to_stop, seconds }
                        if (*from_stop, *to_stop, *seconds) == expected)
                    );
                    assert!(matches!(&j.legs[3], Leg::Ride {
                        transport: 1, realtime: Some(_), from_stop, .. } if *from_stop == expected.1));
                };
                let mut emitted = 0;
                let (journeys, _) = route_pong_observed(
                    &tt,
                    &q,
                    ProfileOptions {
                        min_itineraries: 1,
                        ..Default::default()
                    },
                    arrive_by,
                    None,
                    &PongControl {
                        realtime: Some(Arc::clone(&snapshot)),
                        emit_updates: true,
                        ..Default::default()
                    },
                    &mut |journeys, _| {
                        for j in journeys {
                            check(j);
                            emitted += 1;
                        }
                        Ok(())
                    },
                )
                .unwrap();
                assert!(
                    !journeys.is_empty(),
                    "arrive_by={arrive_by}, later_arrival={later_arrival}"
                );
                assert!(emitted > 0);
                for j in &journeys {
                    check(j);
                }
            }
        }
    }

    #[test]
    fn realtime_access_optimization_exposes_an_earlier_alighting() {
        use crate::routing_common::profile_compact_reconstruct::valid_journey_with_realtime;
        use crate::routing_common::realtime_overlay::{
            RealtimeOverlayBuilder, RtPatternInput, RtRunInput,
        };
        use crate::routing_common::realtime_region::ChateauRealtimeShard;
        use crate::routing_common::timetable::{DayIdx, SourceIdx};
        use std::collections::BTreeSet;
        use std::sync::Arc;

        let mut owned = fixture();
        owned.footpaths_out[0] = PackedFootpath::new(LocationIdx(4), 10).unwrap();
        owned.footpaths_in[0] = PackedFootpath::new(LocationIdx(1), 10).unwrap();
        let bytes = owned.encode().unwrap();
        let tt = ZeroCopyTimetable::new(&bytes).unwrap();
        let base = 20_000_i64 * 86_400 + 8 * 3600;
        let mut builder = RealtimeOverlayBuilder::new_sparse(&tt, [4; 32], 1);
        builder
            .add_run(RtRunInput {
                source: SourceIdx(0),
                original: Some((TransportIdx(0), DayIdx(0))),
                service_date: 20_000,
                external_id: None,
                pattern: RtPatternInput::Stops(tt.stops_on(RouteIdx(0))[..3].to_vec()),
                event_times: vec![base + 60, base + 360, base + 360, base + 660],
                metadata: None,
            })
            .unwrap();
        let snapshot = RegionRealtimeSnapshot::compose(
            &tt,
            [4; 32],
            1,
            &BTreeSet::from(["test".to_owned()]),
            vec![ChateauRealtimeShard {
                chateau: "test".into(),
                overlay: Arc::new(builder.finish().unwrap()),
            }],
        )
        .unwrap();
        let handle = snapshot.original_run(TransportIdx(0), DayIdx(0)).unwrap();
        let pattern = snapshot.patterns_at(LocationIdx(0)).next().unwrap();
        let mut j = journey();
        j.departure_unix_seconds = base - 60;
        j.legs[0] = Leg::Access {
            to_stop: 1,
            seconds: 420,
        };
        j.legs[1] = Leg::Ride {
            from_stop: 1,
            to_stop: 2,
            route: 0,
            transport: 0,
            service_day: 0,
            board_stop_index: 1,
            alight_stop_index: 2,
            departure_unix_seconds: base + 360,
            arrival_unix_seconds: base + 660,
            realtime: Some(RtRideRef {
                publication_seq: snapshot.publication_seq,
                run: handle,
                pattern,
            }),
        };
        j.legs[2] = Leg::Transfer {
            from_stop: 2,
            to_stop: 5,
            seconds: 149,
        };
        if let Leg::Ride {
            from_stop,
            board_stop_index,
            departure_unix_seconds,
            ..
        } = &mut j.legs[3]
        {
            *from_stop = 5;
            *board_stop_index = 1;
            *departure_unix_seconds = base + 1500;
        }
        let q = Query {
            departure_unix_seconds: base - 60,
            access: vec![
                WalkingEndpoint {
                    stop: LocationIdx(1),
                    seconds: 420,
                },
                WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                },
            ],
            egress: vec![WalkingEndpoint {
                stop: LocationIdx(6),
                seconds: 0,
            }],
            direct_walk_seconds: None,
            max_boardings: 2,
            max_duration_seconds: 3600,
            allowed_modes: u16::MAX,
        };
        assert!(valid_journey_with_realtime(&tt, &q, &j, Some(&snapshot)));
        let stats = optimize_journey_with_realtime(
            &tt,
            &StationImportance::build(&tt),
            &q,
            Some(&snapshot),
            &mut j,
        );
        assert_eq!(stats.transfers_improved, 1);
        assert!(matches!(
            &j.legs[0],
            Leg::Access {
                to_stop: 0,
                seconds: 0
            }
        ));
        assert!(
            matches!(&j.legs[1], Leg::Ride { board_stop_index: 0, alight_stop_index: 1, realtime: Some(rt), .. } if rt.run == handle)
        );
        assert!(matches!(
            &j.legs[2],
            Leg::Transfer {
                from_stop: 1,
                to_stop: 4,
                seconds: 10
            }
        ));
        assert!(valid_journey_with_realtime(&tt, &q, &j, Some(&snapshot)));
    }

    #[test]
    fn realtime_run_optimizes_transfers_and_respects_actual_events() {
        use crate::routing_common::realtime_overlay::{
            RealtimeOverlayBuilder, RtPatternInput, RtRunInput,
        };
        use crate::routing_common::realtime_region::ChateauRealtimeShard;
        use crate::routing_common::timetable::{DayIdx, SourceIdx};
        use std::collections::BTreeSet;
        use std::sync::Arc;
        for later_arrival in [660, 1480] {
            let bytes = fixture().encode().unwrap();
            let tt = ZeroCopyTimetable::new(&bytes).unwrap();
            let base = 20_000_i64 * 86_400 + 8 * 3600;
            let mut builder = RealtimeOverlayBuilder::new_sparse(&tt, [4; 32], 1);
            builder
                .add_run(RtRunInput {
                    source: SourceIdx(0),
                    original: Some((TransportIdx(0), DayIdx(0))),
                    service_date: 20_000,
                    external_id: None,
                    pattern: RtPatternInput::Static(RouteIdx(0)),
                    event_times: vec![
                        base + 60,
                        base + 360,
                        base + 360,
                        base + later_arrival,
                        base + later_arrival,
                        base + later_arrival + 180,
                    ],
                    metadata: None,
                })
                .unwrap();
            let snapshot = RegionRealtimeSnapshot::compose(
                &tt,
                [4; 32],
                1,
                &BTreeSet::from(["test".to_owned()]),
                vec![ChateauRealtimeShard {
                    chateau: "test".into(),
                    overlay: Arc::new(builder.finish().unwrap()),
                }],
            )
            .unwrap();
            let handle = snapshot.original_run(TransportIdx(0), DayIdx(0)).unwrap();
            let pattern = snapshot.patterns_at(LocationIdx(0)).next().unwrap();
            let mut j = journey();
            j.departure_unix_seconds = base + 60;
            if let Leg::Ride {
                departure_unix_seconds,
                arrival_unix_seconds,
                realtime,
                ..
            } = &mut j.legs[1]
            {
                *departure_unix_seconds = base + 60;
                *arrival_unix_seconds = base + 360;
                *realtime = Some(RtRideRef {
                    publication_seq: snapshot.publication_seq,
                    run: handle,
                    pattern,
                });
            }
            let q = Query {
                departure_unix_seconds: base,
                access: vec![WalkingEndpoint {
                    stop: LocationIdx(0),
                    seconds: 0,
                }],
                egress: vec![WalkingEndpoint {
                    stop: LocationIdx(6),
                    seconds: 0,
                }],
                direct_walk_seconds: None,
                max_boardings: 2,
                max_duration_seconds: 3600,
                allowed_modes: u16::MAX,
            };
            let valid =
                crate::routing_common::profile_compact_reconstruct::valid_journey_with_realtime;
            assert!(valid(&tt, &q, &j, Some(&snapshot)));
            let stats = optimize_journey_with_realtime(
                &tt,
                &StationImportance::build(&tt),
                &q,
                Some(&snapshot),
                &mut j,
            );
            assert_eq!(
                stats.transfers_improved,
                if later_arrival == 660 { 1 } else { 0 }
            );
            assert!(valid(&tt, &q, &j, Some(&snapshot)));
            if later_arrival == 660 {
                assert!(
                    matches!(j.legs[1], Leg::Ride { arrival_unix_seconds, alight_stop_index: 2, realtime: Some(_), .. } if arrival_unix_seconds == base + 660)
                );
            }
        }
    }
}
