//! Same fixture, exact-second production PONG kernel, separate A/B binaries.
use crate::routing_common::{
    pong::route_pong_with_stats_precomputed,
    profile_search::ProfileOptions,
    raptor_query::{Query, WalkingEndpoint},
    routing_index,
    timetable::LocationIdx,
    timetable_mmap::MappedTimetable,
};
use std::{collections::{BTreeMap, BTreeSet}, fs::File, io::{BufWriter, Write}, path::Path, time::Instant};

fn random(state: &mut u64) -> usize {
    *state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    (*state >> 32) as usize
}
fn km(a: (f32, f32), b: (f32, f32)) -> f64 {
    let (a_lat, b_lat) = (f64::from(a.0).to_radians(), f64::from(b.0).to_radians());
    let dlat = b_lat - a_lat;
    let dlon = (f64::from(b.1) - f64::from(a.1)).to_radians();
    let h = (dlat / 2.).sin().powi(2) + a_lat.cos() * b_lat.cos() * (dlon / 2.).sin().powi(2);
    12742. * h.clamp(0., 1.).sqrt().asin()
}

#[test]
#[ignore = "requires a compiled Swiss Gentian timetable"]
fn swiss_ab() {
    let timetable = std::env::var("SWISS_TIMETABLE").unwrap();
    let out = std::env::var("SWISS_RESULTS").unwrap();
    let count = std::env::var("SWISS_QUERY_COUNT").ok().map(|s| s.parse::<usize>().unwrap()).unwrap_or(1000);
    assert!(count > 0 && count % 5 == 0);
    let mapped = MappedTimetable::open_fast(Path::new(&timetable)).unwrap();
    let tt = mapped.view().unwrap();
    let init = Instant::now();
    let topology = routing_index::load(Path::new(&timetable), &tt).unwrap();
    eprintln!("routing index load: {:.3}s", init.elapsed().as_secs_f64());
    // Group served platforms into their station. Preserve all platform offsets
    // (zero at the station) so both binaries receive the same endpoint sets.
    let mut stations = BTreeMap::<usize, Vec<usize>>::new();
    for i in 0..tt.coordinates().len() {
        if !tt.routes_at(LocationIdx(i as u32)).is_empty() {
            stations.entry(topology.stations[i]).or_default().push(i);
        }
    }
    let pool: Vec<_> = stations.into_iter().filter(|(root, _)| {
        let c = tt.coordinates()[*root];
        (45.7..=48.).contains(&c.lat) && (5.8..=10.7).contains(&c.lon)
    }).collect();
    assert!(pool.len() > 1000, "not a full Swiss fixture");
    let coord = |i: usize| {
        let c = tt.coordinates()[pool[i].0];
        (c.lat, c.lon)
    };
    let mut rng = 0x53_57_49_53_53u64;
    let mut pairs = Vec::new();
    let mut seen = BTreeSet::new();
    let mut bands = [0usize; 5];
    for _ in 0..4_000_000 {
        if pairs.len() == count { break; }
        let a = random(&mut rng) % pool.len();
        let b = random(&mut rng) % pool.len();
        if a == b { continue; }
        let distance = km(coord(a), coord(b));
        if distance < 0.1 { continue; }
        let band = if distance < 5. { 0 } else if distance < 20. { 1 }
            else if distance < 50. { 2 } else if distance < 100. { 3 } else { 4 };
        if bands[band] == count / 5 || !seen.insert((a.min(b), a.max(b))) { continue; }
        bands[band] += 1;
        pairs.push((a, b, distance, band));
    }
    assert_eq!(pairs.len(), count);
    let mut writer = BufWriter::new(File::create(out).unwrap());
    let stamp = (i64::from(tt.header().first_utc_day) + 7) * 86400 + 7 * 3600;
    let offsets = |i: usize| pool[i].1.iter().map(|&stop| WalkingEndpoint {
        stop: LocationIdx(stop as u32), seconds: 0,
    }).collect();
    let opts = ProfileOptions {
        search_window_seconds: 900, min_itineraries: 3,
        timeout_seconds: 120, ..ProfileOptions::default()
    };
    for i in 0..(count + 20) {
        let warmup = i < 20;
        let id = if warmup { i * 47 % count } else { i - 20 };
        let (a, b, distance, band) = pairs[id];
        let reverse = id % 2 == 1;
        let q = Query {
            departure_unix_seconds: stamp + (id % 4) as i64 * 3600,
            access: offsets(a), egress: offsets(b),
            direct_walk_seconds: None, max_boardings: 8,
            max_duration_seconds: opts.max_journey_duration_seconds,
            allowed_modes: u16::MAX,
        };
        let start = Instant::now();
        let (journeys, stats) = route_pong_with_stats_precomputed(
            &tt, &q, opts, reverse, Some(&topology),
        ).unwrap();
        let ns = start.elapsed().as_nanos() as u64;
        if warmup { continue; }
        let frontier: BTreeSet<_> = journeys.iter().map(|j|
            (j.departure_unix_seconds, j.arrival_unix_seconds, j.boardings)).collect();
        writeln!(writer, "{}", serde_json::json!({
            "id": id, "origin": pool[a].0, "destination": pool[b].0,
            "distance_km": distance, "band": band, "arrive_by": reverse,
            "time": q.departure_unix_seconds, "ns": ns, "frontier": frontier,
            "stats": stats,
        })).unwrap();
        writer.flush().unwrap();
        if id % 100 == 0 { eprintln!("Swiss benchmark {id}/{count}"); }
    }
}
