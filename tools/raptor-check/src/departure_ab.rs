//! A/B kernel benchmark. Baseline uses the exact same main timetable API
//! and exhaustive event enumeration; candidate uses the FIFO iterator.
//! Not an HTTP/Postgres benchmark; the baseline reference is recorded by CI.
use crate::routing_common::{
    departure_iterator::{departures, DepartureQuery, StopDeparture},
    timetable::{DayIdx, LocationIdx, TransportIdx, ZeroCopyTimetable},
    timetable_mmap::MappedTimetable,
};
use std::{collections::BTreeSet, path::Path, time::Instant};

fn reference(tt: &ZeroCopyTimetable<'_>, locations: &[LocationIdx], q: DepartureQuery) -> Vec<StopDeparture> {
    let base = i64::from(tt.header().first_utc_day) * 86400;
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    for &location in locations {
        for &route in tt.routes_at(location) {
            let range = tt.route_transport_ranges()[route.idx()];
            let stops = tt.stops_on(route);
            for (pos, stop) in stops.iter().enumerate() {
                if stop.location() != location || !seen.insert((route.0, pos))
                    || (q.arrivals && !stop.inbound()) || (!q.arrivals && !stop.outbound()) { continue; }
                for transport in range.from..range.to {
                    let t = TransportIdx(transport);
                    let Some(event) = tt.event_time(route, t, pos, q.arrivals) else { continue; };
                    let offset = i64::from(event.seconds()) + i64::from(tt.transport_first_dep_offset()[t.idx()].seconds());
                    let first = (q.from - base - offset).div_euclid(86400).max(0);
                    let last = (q.to - base - offset).div_euclid(86400).min(i64::from(tt.header().day_count)-1);
                    for day in first..=last {
                        let unix_seconds = base + day * 86400 + offset;
                        if unix_seconds >= q.from && unix_seconds <= q.to && tt.is_transport_active(t, DayIdx(day as u16)) {
                            result.push(StopDeparture { unix_seconds, route: route.0, transport,
                                stop_position: pos, location: location.0, start_day: day as u16 });
                        }
                    }
                }
            }
        }
    }
    result.sort_unstable_by_key(|e| (if q.reverse { -e.unix_seconds } else { e.unix_seconds },
        e.route, e.stop_position, if q.reverse { u32::MAX - e.transport } else { e.transport }, e.start_day));
    result.truncate(q.limit);
    result
}

fn percentile(samples: &mut [u128], p: usize) -> u128 {
    samples.sort_unstable();
    samples[(samples.len() - 1) * p / 100]
}

#[test]
#[ignore = "requires a real Gentian timetable"]
fn departure_ab() {
    let path = std::env::var("SWISS_TIMETABLE").unwrap();
    let mapped = MappedTimetable::open_fast(Path::new(&path)).unwrap();
    let tt = mapped.view().unwrap();
    let mut served: Vec<_> = (0..tt.coordinates().len()).map(|i| LocationIdx(i as u32))
        .filter(|&l| !tt.routes_at(l).is_empty()).collect();
    assert!(served.len() > 1000);
    served.sort_unstable_by_key(|&l| tt.routes_at(l).len());
    let base = i64::from(tt.header().first_utc_day) * 86400;
    let mut baseline = Vec::new();
    let mut candidate = Vec::new();
    let mut populated = 0;
    for i in 0..1020 {
        // Sample across route-density percentiles, both directions and event kinds.
        let location = served[(i * 7919) % served.len()];
        let day = 7 + (i % 7) as i64;
        let from = base + day * 86400 + (i % 24) as i64 * 3600;
        let q = DepartureQuery { from, to: from + if i % 3 == 0 { 86400 } else { 7200 },
            reverse: i % 2 == 0, arrivals: i % 5 == 0, limit: 40 };
        let old = || reference(&tt, &[location], q);
        let new = || departures(&tt, &[location], q, |_, _| true);
        let (a, b, ns_a, ns_b) = if i % 2 == 0 {
            let t = Instant::now(); let a = old(); let ns_a = t.elapsed().as_nanos();
            let t = Instant::now(); let b = new(); let ns_b = t.elapsed().as_nanos();
            (a,b,ns_a,ns_b)
        } else {
            let t = Instant::now(); let b = new(); let ns_b = t.elapsed().as_nanos();
            let t = Instant::now(); let a = old(); let ns_a = t.elapsed().as_nanos();
            (a,b,ns_a,ns_b)
        };
        assert_eq!(a,b,"query {i} location {:?}",location);
        if i < 20 { continue; }
        populated += usize::from(!a.is_empty());
        baseline.push(ns_a); candidate.push(ns_b);
        println!("{}", serde_json::json!({"id":i-20,"location":location.0,"from":q.from,
            "reverse":q.reverse,"arrivals":q.arrivals,"events":a.len(),"baseline_ns":ns_a,"candidate_ns":ns_b}));
    }
    assert!(populated >= 100, "fixture has too few populated queries");
    for p in [50,95,99] {
        println!("p{p}: baseline={} ns candidate={} ns", percentile(&mut baseline,p),percentile(&mut candidate,p));
    }
}
