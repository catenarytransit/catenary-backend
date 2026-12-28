//! Compare logical source-trip schedules, independently of transport numbering.
use crate::routing_common::timetable_mmap::MappedTimetable;
use sha2::{Digest, Sha256};
use std::{fs, path::Path};

#[test]
#[ignore = "requires a compiled Gentian timetable"]
fn calendar_ab() {
    let input = std::env::var("SWISS_TIMETABLE").unwrap();
    let output = std::env::var("CALENDAR_RESULTS").unwrap();
    let mapped = MappedTimetable::open_fast(Path::new(&input)).unwrap();
    let tt = mapped.view().unwrap();
    let mut hashes = Vec::<[u8; 32]>::new();
    let mut active_instances = 0u64;
    for id in tt.trip_ids() {
        let trip = id.trip.idx();
        let route = &tt.route_ids()[tt.trip_public_route_ids()[trip].idx()];
        for i in tt.trip_transport_offsets()[trip] as usize..tt.trip_transport_offsets()[trip + 1] as usize {
            let range = &tt.trip_transport_ranges()[i];
            let t = range.transport;
            let days = tt.trip_range_days(i).unwrap(); // BASELINE_COMPAT
            let mut h = Sha256::new();
            // Length-prefix strings to avoid ambiguous concatenation.
            let (chateau, feed, attempt) = tt.source(id.source).unwrap();
            for s in [chateau, feed, attempt, tt.get_string(id.id).unwrap(), tt.get_string(route.id).unwrap()] {
                h.update((s.len() as u64).to_le_bytes());
                h.update(s.as_bytes());
            }
            h.update(range.stop_from.to_le_bytes());
            h.update(range.stop_to.to_le_bytes());
            h.update(tt.transport_first_dep_offset()[t.idx()].seconds().to_le_bytes());
            h.update(bytemuck::cast_slice(tt.events_for_transport(t).unwrap()));
            let stops = tt.stops_on(tt.transport_route()[t.idx()]);
            h.update((stops.len() as u64).to_le_bytes());
            for stop in stops {
                let loc = stop.location().idx();
                let name = tt.get_string(tt.location_id()[loc]).unwrap();
                h.update((name.len() as u64).to_le_bytes());
                h.update(name.as_bytes());
                h.update((stop.0 & !crate::routing_common::timetable::PackedStop::LOCATION_MASK).to_le_bytes());
            }
            h.update(bytemuck::cast_slice(&days.words));
            active_instances += days.words.iter().map(|x| u64::from(x.count_ones())).sum::<u64>();
            hashes.push(h.finalize().into());
        }
    }
    hashes.sort_unstable();
    let hash = Sha256::digest(bytemuck::cast_slice(&hashes));
    let topology = crate::routing_common::routing_index::load(Path::new(&input), &tt).unwrap();
    let day_count = tt.header().day_count as usize;
    let mut full_mask_bytes = 0usize;
    let mut retained_mask_bytes = 0usize;
    for chain in topology.transports.routes.iter().flatten().filter(|c| c.transports.len() >= 128) {
        let dense_bytes = chain.transports.len().div_ceil(64) * day_count * 8;
        full_mask_bytes += dense_bytes;
        retained_mask_bytes += crate::routing_common::transport_index::DayMasks::build(&chain.calendars, tt.bitfields(), day_count).storage_bytes(); // MASK_BASELINE_COMPAT
    }
    let result = serde_json::json!({
        "logical_schedule_hash": hex::encode(hash),
        "trip_ranges": hashes.len(),
        "active_instances": active_instances,
        "transports": tt.transport_route().len(),
        "routes": tt.route_transport_ranges().len(),
        "dense_mask_payload_bytes": full_mask_bytes,
        "retained_mask_payload_bytes": retained_mask_bytes,
        "unique_calendars": tt.bitfields().len(),
        "first_utc_day": tt.header().first_utc_day,
        "day_count": tt.header().day_count,
        "timetable_bytes": fs::metadata(&input).unwrap().len(),
        "routing_index_bytes": fs::metadata(Path::new(&input).with_extension("routing-index.bin")).unwrap().len(),
        "identity_bytes": fs::metadata(Path::new(&input).with_extension("rt-identities.bin")).unwrap().len(),
    });
    fs::write(output, serde_json::to_vec_pretty(&result).unwrap()).unwrap();
}
