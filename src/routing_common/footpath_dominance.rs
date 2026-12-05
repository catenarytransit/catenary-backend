//! Conservative same-vehicle transfer certificates. Experimental, opt-in.
//! No schedule search: for every boardable occurrence of B, find an
//! upstream occurrence of A on the identical route pattern, preserving
//! all downstream alighting states on the identical transport instance.
//! If W(S,B)-W(S,A) >= max_t(dep_t(B)-dep_t(A)), every feasible boarding
//! via B can be replaced by A, with unchanged downstream event times.
//! The original graph is retained for reconstruction, optimistic bounds,
//! and realtime fallback. The reduced graph is a candidate index only;
//! forward bounded PONG must validate actual marked replacement labels.
use crate::routing_common::nigiri_raptor::transfer_duration;
use crate::routing_common::timetable::{LocationIdx, PackedFootpath, RouteIdx, TransportIdx, ZeroCopyTimetable};
use std::collections::{HashMap, HashSet};

#[derive(Debug)]
pub(crate) struct OccurrenceWitness {
    pub(crate) route: RouteIdx,
    pub(crate) upstream: usize,
    pub(crate) downstream: usize,
    pub(crate) max_departure_gap: u32,
}

#[derive(Debug)]
pub(crate) struct Certificate {
    pub(crate) source: LocationIdx,
    pub(crate) replacement: PackedFootpath,
    pub(crate) removed: PackedFootpath,
    pub(crate) witnesses: Vec<OccurrenceWitness>,
}

impl Certificate {
    // Costs must be the actual effective transfer durations, including
    // rounding and GTFS/station minima, not raw distances or speed buckets.
    pub(crate) fn valid_for(&self, replacement_seconds: u32, removed_seconds: u32) -> bool {
        removed_seconds.checked_sub(replacement_seconds).is_some_and(|saving|
            !self.witnesses.is_empty()
                && self.witnesses.iter().all(|w| saving >= w.max_departure_gap))
    }
}

#[derive(Default)]
struct Adjacency {
    offsets: Vec<usize>,
    edges: Vec<PackedFootpath>,
}
impl Adjacency {
    fn at(&self, stop: LocationIdx) -> &[PackedFootpath] {
        &self.edges[self.offsets[stop.idx()]..self.offsets[stop.idx() + 1]]
    }
    fn finish_row(&mut self) { self.offsets.push(self.edges.len()); }
}

pub(crate) struct DominanceIndex {
    forward: Adjacency,
    reverse: Adjacency,
    pub(crate) certificates: Vec<Certificate>,
}

type GapCache = HashMap<(RouteIdx, usize, usize), Option<u32>>;

pub(crate) fn max_gap(tt: &ZeroCopyTimetable<'_>, route: RouteIdx, a: usize, b: usize) -> Option<u32> {
    let range = tt.route_transport_ranges()[route.idx()];
    let mut max = None;
    let mut seen = HashSet::new();
    for i in range.from..range.to {
        let t = TransportIdx(i);
        if !seen.insert(tt.transport_timing_profile()[t.idx()]) {
            continue;
        }
        // The first-departure and service-day offsets cancel on the same trip.
        let events = tt.events_for_transport(t)?;
        let gap = events.get(2*b)?.seconds().checked_sub(events.get(2*a)?.seconds())?;
        max = Some(max.map_or(gap, |old: u32| old.max(gap)));
    }
    max
}

fn certify(
    tt: &ZeroCopyTimetable<'_>,
    source: LocationIdx,
    a: PackedFootpath,
    b: PackedFootpath,
    gaps: &mut GapCache,
) -> Option<Certificate> {
    if a.target() == b.target() || a.target() == source || b.target() == source {
        return None;
    }
    let cost_a = transfer_duration(tt, source.idx(), a.target().idx(), a.seconds())?;
    let cost_b = transfer_duration(tt, source.idx(), b.target().idx(), b.seconds())?;
    let saving = cost_b.checked_sub(cost_a)?;
    let mut witnesses = Vec::new();
    for &route in tt.routes_at(b.target()) {
        let stops = tt.stops_on(route);
        for (j, stop) in stops.iter().enumerate() {
            // Do not require a witness for non-boardable occurrences.
            if stop.location() != b.target() || !stop.outbound() || j + 1 == stops.len() {
                continue;
            }
            let mut witness = None;
            for i in (0..j).rev() {
                let earlier = stops[i];
                if earlier.location() != a.target() || !earlier.outbound()
                    || (stop.wheelchair_out() && !earlier.wheelchair_out()) {
                    continue;
                }
                let gap = *gaps.entry((route, i, j)).or_insert_with(|| max_gap(tt, route, i, j));
                if let Some(gap) = gap.filter(|&g| g <= saving) {
                    witness = Some(OccurrenceWitness { route, upstream: i, downstream: j, max_departure_gap: gap });
                    break;
                }
            }
            witnesses.push(witness?);
        }
    }
    let cert = Certificate { source, replacement: a, removed: b, witnesses };
    cert.valid_for(cost_a, cost_b).then_some(cert)
}

impl DominanceIndex {
    pub(crate) fn build(tt: &ZeroCopyTimetable<'_>) -> Self {
        let started = std::time::Instant::now();
        let n = tt.coordinates().len();
        let mut forward = Adjacency { offsets: vec![0], edges: Vec::new() };
        let mut reverse = Adjacency { offsets: vec![0], edges: Vec::new() };
        let mut certificates = Vec::new();
        let mut removed = HashSet::new();
        let mut gaps = GapCache::new();
        for s in 0..n {
            let source = LocationIdx(s as u32);
            let start = forward.edges.len();
            for &b in tt.footpaths_from(source) {
                // Only retained edges can witness another removal: no cycles
                // or transitive dependency on an edge which is itself removed.
                // Bound work conservatively: missing a witness only costs speed.
                let cert = forward.edges[start..].iter().take(32)
                    .find_map(|&a| certify(tt, source, a, b, &mut gaps));
                if let Some(cert) = cert {
                    removed.insert((source, b.target(), b.seconds()));
                    certificates.push(cert);
                } else {
                    forward.edges.push(b);
                }
            }
            forward.finish_row();
        }
        for t in 0..n {
            let target = LocationIdx(t as u32);
            for &fp in tt.footpaths_to(target) {
                if !removed.contains(&(fp.target(), target, fp.seconds())) {
                    reverse.edges.push(fp);
                }
            }
            reverse.finish_row();
        }
        // Fail closed if the input contained asymmetric duplicate edge records.
        if reverse.edges.len() != forward.edges.len() {
            eprintln!("footpath dominance: mirror mismatch; retaining full graph");
            return Self { forward: Adjacency {
                offsets: tt.footpaths_out_offsets().iter().map(|&x| x as usize).collect(),
                edges: tt.footpaths_out().to_vec(),
            }, reverse: Adjacency {
                offsets: tt.footpaths_in_offsets().iter().map(|&x| x as usize).collect(),
                edges: tt.footpaths_in().to_vec(),
            }, certificates: Vec::new() };
        }
        eprintln!("footpath dominance: {} -> {} edges; {} certificates; {:.3}s preprocessing",
            tt.footpaths_out().len(), forward.edges.len(), certificates.len(), started.elapsed().as_secs_f64());
        Self { forward, reverse, certificates }
    }

    pub(crate) fn paths(&self, stop: LocationIdx, reverse: bool) -> &[PackedFootpath] {
        if reverse { self.reverse.at(stop) } else { self.forward.at(stop) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn certificate_rechecks_effective_costs() {
        let cert = Certificate {
            source: LocationIdx(0),
            replacement: PackedFootpath::new(LocationIdx(1), 180).unwrap(),
            removed: PackedFootpath::new(LocationIdx(2), 420).unwrap(),
            witnesses: vec![OccurrenceWitness { route: RouteIdx(0), upstream: 1,
                downstream: 2, max_departure_gap: 180 }],
        };
        assert!(cert.valid_for(180, 420));
        assert!(cert.valid_for(180, 360));
        assert!(!cert.valid_for(180, 359));
        // Faster walks or a larger fixed minimum at A can invalidate it.
        assert!(!cert.valid_for(90, 210));
        assert!(!cert.valid_for(300, 420));
        assert!(!cert.valid_for(500, 420));
    }
}
