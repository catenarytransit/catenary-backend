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

// A rolling GTFS snapshot can end inside Gentian's compiled date range.
// Choose dates from calendar data alone, before timing either implementation.
fn benchmark_days(tt: &ZeroCopyTimetable<'_>) -> [i64; 7] {
    let active: Vec<usize> = (0..tt.header().day_count).map(|day| {
        let day = DayIdx(u16::try_from(day).unwrap());
        (0..tt.transport_first_dep_offset().len())
            .filter(|&t| tt.is_transport_active(TransportIdx(t as u32), day))
            .count()
    }).collect();
    let days = select_days(&active);
    eprintln!("Active transports by day offset: {active:?}, benchmark offsets: {days:?}");
    days
}

fn select_days(active: &[usize]) -> [i64; 7] {
    let peak = active.iter().copied().max().unwrap_or(0);
    assert!(peak > 0, "no active transports in Swiss timetable");
    // Avoid sparse service tails. Prefer the original date, then the closest
    // covered date, breaking ties toward the earlier one.
    std::array::from_fn(|i| {
        (0..active.len())
            .filter(|&day| active[day] >= peak.div_ceil(2))
            .min_by_key(|&day| day.abs_diff(7 + i))
            .unwrap() as i64
    })
}

#[test]
fn benchmark_calendar_coverage() {
    assert_eq!(select_days(&[100; 35]), [7, 8, 9, 10, 11, 12, 13]);
    let mut active = [0; 35];
    active[5..9].fill(100);
    active[9] = 1;
    assert_eq!(select_days(&active), [7, 8, 8, 8, 8, 8, 8]);
    assert_eq!(select_days(&[42]), [0; 7]);
}

#[test]
#[should_panic(expected = "no active transports")]
fn benchmark_requires_service() {
    select_days(&[0; 35]);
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
    let days = benchmark_days(&tt);
    let mut populated = 0;
    for i in 0..1020 {
        // Sample across route-density percentiles, both directions and event kinds.
        let location = served[(i * 7919) % served.len()];
        let day = days[i % 7];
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

#[derive(serde::Deserialize)]
struct Landmark {
    id: String,
    name: String,
    lat: f64,
    lon: f64,
}

// Same served-location eligibility and great-circle metric as the candidate,
// but a linear scan, comparable to main's routing_common/route_manager.rs
// nearest_stops. No PostGIS, metadata, or HTTP overhead is included.
fn reference_radius(tt: &ZeroCopyTimetable<'_>, lat: f64, lon: f64, radius: f64) -> Vec<LocationIdx> {
    use crate::routing_common::nearby_departure_index::distance_meters;
    let delta = (radius / 6_371_000.0).to_degrees() + 1e-9;
    tt.coordinates().iter().enumerate().filter_map(|(i, c)| {
        let id = LocationIdx(i as u32);
        let (a, b) = (f64::from(c.lat), f64::from(c.lon));
        ((a - lat).abs() <= delta && (-90.0..=90.0).contains(&a)
            && (-180.0..=180.0).contains(&b) && !tt.routes_at(id).is_empty()
            && distance_meters(lat, lon, a, b) <= radius).then_some(id)
    }).collect()
}

fn measure_nearby(
    spatial: impl FnOnce() -> Vec<LocationIdx>,
    events: impl FnOnce(&[LocationIdx]) -> Vec<StopDeparture>,
) -> (Vec<LocationIdx>, Vec<StopDeparture>, u128, u128) {
    let t = Instant::now();
    let locations = spatial();
    let spatial_ns = t.elapsed().as_nanos();
    let t = Instant::now();
    let results = events(&locations);
    let event_ns = t.elapsed().as_nanos();
    (locations, results, spatial_ns, event_ns)
}

#[test]
#[ignore = "requires a real Gentian timetable"]
fn nearby_landmark_ab() {
    use crate::routing_common::nearby_departure_index::NearbyStopIndex;
    let path = std::env::var("SWISS_TIMETABLE").unwrap();
    let mapped = MappedTimetable::open_fast(Path::new(&path)).unwrap();
    let tt = mapped.view().unwrap();
    let start = Instant::now();
    let index = NearbyStopIndex::new(&tt);
    println!("{}", serde_json::json!({"kind":"index","served_locations":index.len(),
        "allocated_id_bytes":index.index_bytes(),"build_ns":start.elapsed().as_nanos()}));
    assert!(index.len() > 1000);
    let mut landmarks: Vec<Landmark> = serde_json::from_str(include_str!("../../../benchmarks/swiss_landmarks.json")).unwrap();
    landmarks.extend(serde_json::from_str::<Vec<Landmark>>(include_str!("../../../benchmarks/swiss_tourist_landmarks.json")).unwrap());
    let base = i64::from(tt.header().first_utc_day) * 86400;
    let mut summaries = std::collections::BTreeMap::<u32, [Vec<u128>; 6]>::new();
    let days = benchmark_days(&tt);
    let mut populated = 0;
    let mut count = 0;
    for landmark in &landmarks {
        for radius in [500u32, 1500, 5000] {
            for (day, hour) in [(days[0], 7), (days[2], 12), (days[5], 17)] {
                let from = base + day * 86400 + hour * 3600;
                let q = DepartureQuery { from, to: from + 7200, reverse: false, arrivals: false, limit: 100 };
                for round in 0..6 {
                    let old = || measure_nearby(
                        || reference_radius(&tt, landmark.lat, landmark.lon, f64::from(radius)),
                        |locations| reference(&tt, locations, q));
                    let new = || measure_nearby(
                        || index.within_radius(landmark.lat, landmark.lon, f64::from(radius)),
                        |locations| departures(&tt, locations, q, |_, _| true));
                    let (a,b) = if (round + count / 5) % 2 == 0 {
                        (old(),new())
                    } else {
                        let b = new(); let a = old(); (a,b)
                    };
                    assert_eq!(a.0,b.0,"stop parity {} radius {}",landmark.id,radius);
                    assert_eq!(a.1,b.1,"event parity {} radius {} time {}",landmark.id,radius,from);
                    if round == 0 { continue; }
                    count += 1;
                    populated += usize::from(!a.1.is_empty());
                    let entry = summaries.entry(radius).or_default();
                    for (i,ns) in [a.2,b.2,a.3,b.3,a.2+a.3,b.2+b.3].into_iter().enumerate() {
                        entry[i].push(ns);
                    }
                    println!("{}", serde_json::json!({"kind":"nearby","landmark":landmark.id,
                        "name":landmark.name,"lat":landmark.lat,"lon":landmark.lon,"radius_m":radius,
                        "from":from,"round":round,"stops":a.0.len(),"events":a.1.len(),
                        "baseline_spatial_ns":a.2,"candidate_spatial_ns":b.2,
                        "baseline_events_ns":a.3,"candidate_events_ns":b.3,
                        "baseline_total_ns":a.2+a.3,"candidate_total_ns":b.2+b.3}));
                }
            }
        }
    }
    assert_eq!(count, landmarks.len()*3*3*5);
    assert!(populated > count / 2, "too few populated nearby queries ({populated}/{count}), offsets {days:?}");
    for (radius, samples) in &mut summaries {
        for p in [50,95,99] {
            println!("{}", serde_json::json!({"kind":"nearby_summary","radius_m":radius,"percentile":p,
                "baseline_spatial_ns":percentile(&mut samples[0],p),
                "candidate_spatial_ns":percentile(&mut samples[1],p),
                "baseline_events_ns":percentile(&mut samples[2],p),
                "candidate_events_ns":percentile(&mut samples[3],p),
                "baseline_total_ns":percentile(&mut samples[4],p),
                "candidate_total_ns":percentile(&mut samples[5],p)}));
        }
    }
}
