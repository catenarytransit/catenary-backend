//! Scheduled stop events directly from Gentian's immutable FIFO route chains.
//! Algorithm inspired by MOTIS stop_times.cc (route iterators + chronological
//! merge); independently implemented for Catenary's second-based timetable.
//! A caller supplies exact location IDs and pins the mapped generation.
//! This is a static kernel, not yet a replacement for Birch's response API.
use crate::routing_common::timetable::{DayIdx, LocationIdx, RouteIdx, TransportIdx, ZeroCopyTimetable};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, BTreeSet};

const DAY: i64 = 86_400;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct StopDeparture {
    pub unix_seconds: i64,
    pub route: u32,
    pub transport: u32,
    pub stop_position: usize,
    pub location: u32,
    /// UTC start day relative to the compiled timetable epoch.
    pub start_day: u16,
}

#[derive(Clone, Copy, Debug)]
pub struct DepartureQuery {
    pub from: i64,
    pub to: i64,
    pub reverse: bool,
    pub arrivals: bool,
    pub limit: usize,
}

struct Stream {
    route: RouteIdx,
    location: LocationIdx,
    stop: usize,
    day: u16,
    next: i64,
    end: i64,
}

fn offset(tt: &ZeroCopyTimetable<'_>, route: RouteIdx, t: u32, stop: usize, arrivals: bool) -> i64 {
    let transport = TransportIdx(t);
    i64::from(tt.transport_first_dep_offset()[transport.idx()].seconds())
        + i64::from(tt.event_time(route, transport, stop, arrivals)
            .expect("validated FIFO route event").seconds())
}

impl Stream {
    fn advance(
        &mut self, tt: &ZeroCopyTimetable<'_>, q: DepartureQuery,
        base: i64, allow: &impl Fn(TransportIdx, DayIdx) -> bool,
    ) -> Option<StopDeparture> {
        while self.next != self.end {
            let t = self.next as u32;
            self.next += if q.reverse { -1 } else { 1 };
            let unix_seconds = base + i64::from(self.day) * DAY
                + offset(tt, self.route, t, self.stop, q.arrivals);
            if (q.reverse && unix_seconds < q.from) || (!q.reverse && unix_seconds > q.to) {
                self.next = self.end;
                return None;
            }
            if unix_seconds < q.from || unix_seconds > q.to {
                continue;
            }
            if tt.is_transport_active(TransportIdx(t), DayIdx(self.day))
                && allow(TransportIdx(t), DayIdx(self.day))
            {
                return Some(StopDeparture { unix_seconds, route: self.route.0,
                    transport: t, stop_position: self.stop, location: self.location.0,
                    start_day: self.day });
            }
        }
        None
    }
}

// Binary search in Gentian's elapsed-time non-overtaking chains. The
// compiler guarantees that first departure + event offset is nondecreasing
// for every stop in a route. Do not use this on arbitrary untrusted files.
fn lower_bound(mut lo: u32, mut hi: u32, pred: impl Fn(u32) -> bool) -> u32 {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(mid) { lo = mid + 1; } else { hi = mid; }
    }
    lo
}

fn key(event: StopDeparture, reverse: bool) -> (i64, u32, usize, u32, u16) {
    (if reverse { -event.unix_seconds } else { event.unix_seconds },
        event.route, event.stop_position, if reverse { u32::MAX - event.transport } else { event.transport }, event.start_day)
}

/// Inclusive time window. No allocation proportional to the whole timetable,
/// no duplicate trip/day expansion. Working memory is per relevant
/// route/stop/start-day stream. Equal-time events remain distinct.
/// The predicate permits a pinned realtime overlay to suppress replaced runs;
/// callers must separately merge realtime events before enabling this in Birch.
pub fn departures(
    tt: &ZeroCopyTimetable<'_>, locations: &[LocationIdx], q: DepartureQuery,
    allow: impl Fn(TransportIdx, DayIdx) -> bool,
) -> Vec<StopDeparture> {
    if q.limit == 0 || q.from > q.to || tt.header().day_count == 0 {
        return Vec::new();
    }
    let base = i64::from(tt.header().first_utc_day) * DAY;
    let day_count = i64::from(tt.header().day_count);
    let mut occurrences = BTreeSet::new();
    let mut streams = Vec::new();
    let mut heap = BinaryHeap::new();
    let mut heads = Vec::new();

    for &location in locations {
        for &route in tt.routes_at(location) {
            let stops = tt.stops_on(route);
            let range = tt.route_transport_ranges()[route.idx()];
            if range.from == range.to { continue; }
            for (pos, stop) in stops.iter().enumerate() {
                if stop.location() != location
                    || (q.arrivals && (pos == 0 || !stop.inbound()))
                    || (!q.arrivals && (pos + 1 == stops.len() || !stop.outbound()))
                    || !occurrences.insert((route.0, pos))
                { continue; }
                let event_offset = |t| offset(tt, route, t, pos, q.arrivals);
                let first = event_offset(range.from);
                let last = event_offset(range.to - 1);
                // A service can start on the previous UTC day (or several
                // days earlier). Intersect start-day range with the window.
                let earliest = q.from.saturating_sub(base).saturating_sub(last);
                let first_day = (earliest.div_euclid(DAY)
                    + if earliest.rem_euclid(DAY) != 0 { 1 } else { 0 }).max(0);
                let last_day = q.to.saturating_sub(base).saturating_sub(first)
                    .div_euclid(DAY).min(day_count - 1);
                for day in first_day..=last_day {
                    if !tt.is_route_active(route, DayIdx(day as u16)) { continue; }
                    let day_base = base + day * DAY;
                    let next = if q.reverse {
                        i64::from(lower_bound(range.from, range.to, |t| {
                            day_base + event_offset(t) <= q.to
                        })) - 1
                    } else {
                        i64::from(lower_bound(range.from, range.to, |t| {
                            day_base + event_offset(t) < q.from
                        }))
                    };
                    let mut stream = Stream { route, location, stop: pos, day: day as u16,
                        next, end: if q.reverse { i64::from(range.from) - 1 } else { i64::from(range.to) } };
                    if let Some(event) = stream.advance(tt, q, base, &allow) {
                        let i = streams.len();
                        streams.push(stream);
                        heads.push(event);
                        heap.push(Reverse((key(event, q.reverse), i)));
                    }
                }
            }
        }
    }
    let mut result = Vec::with_capacity(q.limit.min(256));
    while let Some(Reverse((_, i))) = heap.pop() {
        result.push(heads[i]);
        if result.len() == q.limit { break; }
        if let Some(event) = streams[i].advance(tt, q, base, &allow) {
            heads[i] = event;
            heap.push(Reverse((key(event, q.reverse), i)));
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lower_bound_keeps_equal_time_events() {
        let values = [1, 2, 2, 3];
        assert_eq!(lower_bound(0, 4, |i| values[i as usize] < 2), 1);
        assert_eq!(lower_bound(0, 4, |i| values[i as usize] <= 2), 3);
        assert_eq!(lower_bound(0, 4, |i| values[i as usize] < 0), 0);
        assert_eq!(lower_bound(0, 4, |i| values[i as usize] <= 4), 4);
    }

    #[test]
    fn overnight_calendar_and_ties() {
        use crate::routing_common::timetable::*;
        let mut tt = TimetableOwned::empty(20_000, 3);
        tt.add_source("c", "f", "a").unwrap();
        for loc in 0..2 {
            tt.coordinates.push(Coordinate::default());
            tt.location_id.push(StringRef::default());
            tt.location_name.push(StringRef::default());
            tt.location_source.push(SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(0);
            tt.location_transfer_seconds.push(120);
            tt.location_routes.push(RouteIdx(0));
            tt.location_routes_offsets.push(loc + 1);
            tt.footpaths_out_offsets.push(0);
            tt.footpaths_in_offsets.push(0);
            tt.route_stops.push(PackedStop::new(LocationIdx(loc), true, true, true, true).unwrap());
        }
        tt.route_stop_offsets.push(2);
        tt.route_transport_ranges.push(Range { from: 0, to: 3 });
        tt.route_clasz.push(Clasz::Bus as u8);
        let mut active = TrafficDays::default();
        active.set(0, true).unwrap();
        active.set(2, true).unwrap();
        tt.bitfields.push(active);
        tt.route_traffic_days.push(BitfieldIdx(1));
        tt.route_section_clasz_offsets.push(0);
        tt.section_flag_offsets.push(0);
        tt.timing_profile_events.extend([Delta::from_seconds(0).unwrap(), Delta::from_seconds(600).unwrap()]);
        tt.timing_profile_offsets.push(2);
        for start in [86_400 + 60, 86_400 + 60, 86_400 + 120] {
            tt.transport_route.push(RouteIdx(0));
            tt.transport_timing_profile.push(TimingProfileIdx(0));
            tt.transport_traffic_days.push(BitfieldIdx(1));
            tt.transport_first_dep_offset.push(Delta::from_seconds(start).unwrap());
            tt.transport_initial_day_offset.push(0);
            tt.transport_to_trip_section_offsets.push(0);
        }
        let bytes = tt.encode().unwrap();
        let view = ZeroCopyTimetable::new(&bytes).unwrap();
        let epoch = 20_000 * DAY;
        let mut q = DepartureQuery { from: epoch + DAY, to: epoch + DAY + 120,
            reverse: false, arrivals: false, limit: 10 };
        let events = departures(&view, &[LocationIdx(0), LocationIdx(0)], q, |_, _| true);
        assert_eq!(events.iter().map(|x| x.unix_seconds).collect::<Vec<_>>(),
            vec![epoch + DAY + 60, epoch + DAY + 60, epoch + DAY + 120]);
        assert!(events.iter().all(|x| x.start_day == 0));
        q.reverse = true;
        q.limit = 2;
        let events = departures(&view, &[LocationIdx(0)], q, |t, _| t.0 != 1);
        assert_eq!(events.iter().map(|x| x.transport).collect::<Vec<_>>(), vec![2, 0]);
        q.arrivals = true;
        q.from += 600;
        q.to += 600;
        assert_eq!(departures(&view, &[LocationIdx(1)], q, |_, _| true).len(), 2);
    }
}
