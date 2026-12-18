//! Deferred reconstruction for Nigiri-style compact RAPTOR rounds.
//!
//! Every cell contains an arrival/boarding-ready time and one predecessor
//! index. Route scanning never allocates a node for a dominated alternative.
use crate::routing_common::profile_compact::{Parent, PathLink, Round, Stage};
use crate::routing_common::raptor_query::{
    Journey, Leg, Query, RaptorStats, optimize_same_trip_endpoint_walks, transport_event_second,
};
use crate::routing_common::realtime_region::RegionRealtimeSnapshot;
use crate::routing_common::timetable::{
    DayIdx, LocationIdx, RouteIdx, TransportIdx, ZeroCopyTimetable,
};

pub(super) fn reconstruct(
    rounds: &[Round],
    parents: &[PathLink],
    generation: u32,
    arrive_by: bool,
    k: usize,
    at: usize,
    stage: Stage,
    last_seconds: u32,
) -> Option<Journey> {
    let cell = rounds.get(k)?.get(stage, at, generation)?;
    reconstruct_snapshot(parents, cell.parent, cell.time, at, arrive_by, last_seconds)
}

/// A terminal snapshot must be validated before its time can prune other
/// paths. Callers cache this result, including None, until round finalization.
pub(super) fn reconstruct_validated_snapshot(
    tt: &ZeroCopyTimetable<'_>,
    q: &Query,
    parents: &[PathLink],
    snapshot: u32,
    event: i64,
    stop: usize,
    reverse: bool,
    seconds: u32,
    point_mode: bool,
    stats: &mut RaptorStats,
) -> Option<Journey> {
    stats.profile_journeys_reconstructed += 1;
    let journey = reconstruct_snapshot(parents, snapshot, event, stop, reverse, seconds).and_then(
        |mut journey| {
            if !point_mode {
                optimize_same_trip_endpoint_walks(tt, q, &mut journey);
            }
            valid_journey(tt, q, &journey).then_some(journey)
        },
    );
    if journey.is_none() {
        stats.profile_journeys_rejected += 1;
    }
    journey
}

/// Follow immutable predecessor snapshots; no lookup of a mutable round cell
/// is allowed after the terminal snapshot is selected. This is the essential
/// correctness property of Nigiri's deferred journey reconstruction.
pub(super) fn reconstruct_snapshot(
    parents: &[PathLink],
    mut cursor: u32,
    terminal_time: i64,
    terminal_stop: usize,
    arrive_by: bool,
    last_seconds: u32,
) -> Option<Journey> {
    let mut legs = vec![if arrive_by {
        Leg::Access {
            to_stop: terminal_stop as u32,
            seconds: last_seconds,
        }
    } else {
        Leg::Egress {
            from_stop: terminal_stop as u32,
            seconds: last_seconds,
        }
    }];
    for _ in 0..parents.len().min(256) {
        let node = *parents.get(cursor as usize)?;
        match node.step {
            Parent::Root { seconds } => {
                legs.push(if arrive_by {
                    Leg::Egress {
                        from_stop: parent_root_stop(&legs, arrive_by)?,
                        seconds,
                    }
                } else {
                    Leg::Access {
                        to_stop: parent_root_stop(&legs, arrive_by)?,
                        seconds,
                    }
                });
                if !arrive_by {
                    legs.reverse();
                }
                let departure = if arrive_by {
                    terminal_time.checked_sub(i64::from(last_seconds))?
                } else {
                    let first_boarding = legs.iter().find_map(|leg| match leg {
                        Leg::Ride {
                            departure_unix_seconds,
                            ..
                        } => Some(*departure_unix_seconds),
                        _ => None,
                    })?;
                    let access = match legs.first()? {
                        Leg::Access { seconds, .. } => i64::from(*seconds),
                        _ => return None,
                    };
                    first_boarding.checked_sub(access)?
                };
                let mut time = departure;
                let mut stop = None;
                for leg in &legs {
                    match leg {
                        Leg::Access { to_stop, seconds } => {
                            stop = Some(*to_stop);
                            time = time.checked_add(i64::from(*seconds))?;
                        }
                        Leg::Transfer {
                            from_stop,
                            to_stop,
                            seconds,
                        } => {
                            if stop != Some(*from_stop) {
                                return None;
                            }
                            stop = Some(*to_stop);
                            time = time.checked_add(i64::from(*seconds))?;
                        }
                        Leg::Ride {
                            from_stop,
                            to_stop,
                            departure_unix_seconds,
                            arrival_unix_seconds,
                            ..
                        } => {
                            if stop != Some(*from_stop)
                                || time > *departure_unix_seconds
                                || arrival_unix_seconds < departure_unix_seconds
                            {
                                return None;
                            }
                            stop = Some(*to_stop);
                            time = *arrival_unix_seconds;
                        }
                        Leg::Egress { from_stop, seconds } => {
                            if stop != Some(*from_stop) {
                                return None;
                            }
                            time = time.checked_add(i64::from(*seconds))?;
                        }
                        Leg::DirectWalk { .. } => return None,
                    }
                }
                let boardings = legs
                    .iter()
                    .filter(|l| matches!(l, Leg::Ride { .. }))
                    .count();
                return (boardings > 0).then_some(Journey {
                    departure_unix_seconds: departure,
                    arrival_unix_seconds: time,
                    boardings,
                    legs,
                });
            }
            Parent::Ride {
                from,
                to,
                route,
                transport,
                day,
                board_pos,
                alight_pos,
                departure,
                arrival,
            } => {
                legs.push(Leg::Ride {
                    from_stop: from as u32,
                    to_stop: to as u32,
                    route,
                    transport,
                    service_day: day,
                    board_stop_index: board_pos,
                    alight_stop_index: alight_pos,
                    departure_unix_seconds: departure,
                    arrival_unix_seconds: arrival,

                    realtime: None,
                });
            }
            Parent::Walk { from, to, seconds } => {
                legs.push(Leg::Transfer {
                    from_stop: from as u32,
                    to_stop: to as u32,
                    seconds,
                });
            }
            Parent::ReadyRide => {}
        }
        cursor = node.previous?;
    }
    None
}

/// The stop at the root depends on the orientation of reconstructed legs.
fn parent_root_stop(legs: &[Leg], arrive_by: bool) -> Option<u32> {
    let preceding = legs.last()?;
    match (arrive_by, preceding) {
        (false, Leg::Ride { from_stop, .. }) => Some(*from_stop),
        (false, Leg::Transfer { from_stop, .. }) => Some(*from_stop),
        (true, Leg::Ride { to_stop, .. }) => Some(*to_stop),
        (true, Leg::Transfer { to_stop, .. }) => Some(*to_stop),
        _ => None,
    }
}

pub(super) fn valid_journey(tt: &ZeroCopyTimetable<'_>, q: &Query, j: &Journey) -> bool {
    valid_journey_with_realtime(tt, q, j, None)
}

/// Validate the actual run, events and boarding permissions in the exact
/// pinned snapshot used by PONG. Static legs from cancelled or replaced
/// transport-days are rejected, even if their original calendar is active.
pub(super) fn valid_journey_with_realtime(
    tt: &ZeroCopyTimetable<'_>,
    q: &Query,
    j: &Journey,
    realtime_snapshot: Option<&RegionRealtimeSnapshot>,
) -> bool {
    let elapsed = j
        .arrival_unix_seconds
        .saturating_sub(j.departure_unix_seconds);
    if elapsed < 0 || elapsed > i64::from(q.max_duration_seconds) {
        return false;
    }
    let mut time = j.departure_unix_seconds;
    let mut stop = None;
    let mut previous_alight: Option<(usize, i64)> = None;
    let mut rides = 0;
    for (i, leg) in j.legs.iter().enumerate() {
        match leg.clone() {
            Leg::Access { to_stop, seconds } if i == 0 => {
                if !q
                    .access
                    .iter()
                    .any(|ep| ep.stop.0 == to_stop && ep.seconds == seconds)
                {
                    return false;
                }
                stop = Some(to_stop);
                time += i64::from(seconds);
            }
            Leg::Transfer {
                from_stop,
                to_stop,
                seconds,
            } => {
                let reflexive_rule =
                    tt.station_transfer_rule(LocationIdx(from_stop), LocationIdx(to_stop));
                let reflexive_change = from_stop == to_stop
                    && tt
                        .location_transfer_seconds()
                        .get(from_stop as usize)
                        .is_some_and(|&change| {
                            tt.scale_station_change_seconds(change)
                                .max(reflexive_rule.map_or(0, |rule| rule.min_seconds))
                                == seconds
                        })
                    && !reflexive_rule.is_some_and(|rule| rule.prohibited());
                if stop != Some(from_stop)
                    || !(reflexive_change
                        || tt
                            .footpaths_from(LocationIdx(from_stop))
                            .iter()
                            .any(|f| f.target().0 == to_stop && f.query_seconds() == seconds))
                {
                    return false;
                }
                stop = Some(to_stop);
                time += i64::from(seconds);
            }
            Leg::Ride {
                from_stop,
                to_stop,
                route,
                transport,
                service_day,
                board_stop_index,
                alight_stop_index,
                departure_unix_seconds,
                arrival_unix_seconds,
                realtime,
            } => {
                if stop != Some(from_stop)
                    || time > departure_unix_seconds
                    || board_stop_index >= alight_stop_index
                {
                    return false;
                }
                if let Some(rt) = realtime {
                    let Some(snapshot) = realtime_snapshot else {
                        return false;
                    };
                    if snapshot.publication_seq != rt.publication_seq || !snapshot.is_published() {
                        return false;
                    }
                    let Some(run) = snapshot.run(rt.run) else {
                        return false;
                    };
                    if run.pattern != rt.pattern.pattern
                        || rt.pattern.chateau_slot != rt.run.chateau_slot
                    {
                        return false;
                    }
                    let Some(stops) = snapshot.stops(tt, rt.pattern) else {
                        return false;
                    };
                    if stops
                        .get(board_stop_index)
                        .is_none_or(|s| s.location().0 != from_stop || !s.outbound())
                        || stops
                            .get(alight_stop_index)
                            .is_none_or(|s| s.location().0 != to_stop || !s.inbound())
                        || snapshot.run_event_time(rt.run, board_stop_index * 2)
                            != Some(departure_unix_seconds)
                        || snapshot.run_event_time(rt.run, alight_stop_index * 2 - 1)
                            != Some(arrival_unix_seconds)
                    {
                        return false;
                    }
                    if let Some(original) = run.original {
                        if transport != original.transport
                            || service_day != original.day
                            || !snapshot.is_static_suppressed(
                                TransportIdx(original.transport),
                                DayIdx(original.day),
                            )
                        {
                            return false;
                        }
                    } else if transport != u32::MAX {
                        return false;
                    }
                } else {
                    let r = RouteIdx(route);
                    let t = TransportIdx(transport);
                    let Some(range) = tt.route_transport_ranges().get(r.idx()) else {
                        return false;
                    };
                    let stops = tt.stops_on(r);
                    if t.0 < range.from
                        || t.0 >= range.to
                        || stops
                            .get(board_stop_index)
                            .is_none_or(|s| s.location().0 != from_stop || !s.outbound())
                        || stops
                            .get(alight_stop_index)
                            .is_none_or(|s| s.location().0 != to_stop || !s.inbound())
                        || !tt
                            .transport_traffic_days()
                            .get(t.idx())
                            .and_then(|b| tt.bitfields().get(b.idx()))
                            .is_some_and(|bits| bits.test(service_day as usize))
                        || realtime_snapshot.is_some_and(|snapshot| {
                            snapshot.is_static_suppressed(t, DayIdx(service_day))
                        })
                    {
                        return false;
                    }
                    let midnight =
                        (i64::from(tt.header().first_utc_day) + i64::from(service_day)) * 86_400;
                    if transport_event_second(tt, r, t, board_stop_index, false, midnight)
                        != Some(departure_unix_seconds)
                        || transport_event_second(tt, r, t, alight_stop_index, true, midnight)
                            != Some(arrival_unix_seconds)
                    {
                        return false;
                    }
                }
                if let Some((last, last_time)) = previous_alight {
                    let to = from_stop as usize;
                    let rule =
                        tt.station_transfer_rule(LocationIdx(last as u32), LocationIdx(from_stop));
                    if rule.is_some_and(|x| x.prohibited()) {
                        return false;
                    }
                    let seconds = tt
                        .station_change_seconds(last)
                        .max(tt.station_change_seconds(to))
                        .max(rule.map_or(0, |x| x.min_seconds));
                    if last_time + i64::from(seconds) > departure_unix_seconds {
                        return false;
                    }
                }
                stop = Some(to_stop);
                time = arrival_unix_seconds;
                previous_alight = Some((to_stop as usize, time));
                rides += 1;
            }
            Leg::Egress { from_stop, seconds } if i + 1 == j.legs.len() => {
                if stop != Some(from_stop)
                    || !q
                        .egress
                        .iter()
                        .any(|ep| ep.stop.0 == from_stop && ep.seconds == seconds)
                {
                    return false;
                }
                time += i64::from(seconds);
            }
            _ => return false,
        }
    }
    rides > 0 && rides == j.boardings && time == j.arrival_unix_seconds
}
