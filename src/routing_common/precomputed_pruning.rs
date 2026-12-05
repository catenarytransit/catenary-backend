//! Static experiment: precompute occurrence coverage, then customize compact
//! adjacency at an exact transfer speed. Never mutate the source timetable.
//! Speed keys, finite FILTRA coverage, mode restrictions and absence of RT
//! are explicit validity conditions, rather than assumptions in a hot loop.
use crate::routing_common::filtra_sidecar::Persisted;
use crate::routing_common::footpath_dominance::max_gap;
use crate::routing_common::nigiri_raptor::transfer_duration;
use crate::routing_common::pruning_experiment::walk_seconds_at;
use crate::routing_common::timetable::{LocationIdx, PackedFootpath, RouteIdx, ZeroCopyTimetable};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

const NONE: u32 = u32::MAX;
const CANDIDATES: usize = 48;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Occurrence {
    pub route: RouteIdx,
    pub position: u32,
    pub forward: bool,
    pub reverse: bool,
}

/// Every boardable occurrence (including repeat visits) is represented.
pub(crate) struct OccurrenceIndex {
    offsets: Vec<usize>,
    entries: Vec<Occurrence>,
}
impl OccurrenceIndex {
    pub(crate) fn build(tt: &ZeroCopyTimetable<'_>) -> Self {
        let n = tt.coordinates().len();
        let mut rows = vec![Vec::new(); n];
        for r in 0..tt.route_transport_ranges().len() {
            let route = RouteIdx(r as u32);
            let stops = tt.stops_on(route);
            for (i, stop) in stops.iter().enumerate() {
                let forward = stop.outbound() && i + 1 < stops.len();
                let reverse = stop.inbound() && i > 0;
                if forward || reverse {
                    rows[stop.location().idx()].push(Occurrence { route, position: i as u32, forward, reverse });
                }
            }
        }
        let mut offsets = vec![0];
        let mut entries = Vec::new();
        for row in rows {
            entries.extend(row);
            offsets.push(entries.len());
        }
        Self { offsets, entries }
    }
    pub(crate) fn at(&self, stop: LocationIdx) -> &[Occurrence] {
        &self.entries[self.offsets[stop.idx()]..self.offsets[stop.idx()+1]]
    }
    pub(crate) fn bytes(&self) -> usize {
        self.offsets.capacity()*std::mem::size_of::<usize>() + self.entries.capacity()*std::mem::size_of::<Occurrence>()
    }
}

/// One option for the same vehicle, upstream of a boardable occurrence.
struct Witness { edge: u32, upstream: u32, gap: u32 }
struct Group { route: RouteIdx, downstream: u32, witnesses: Vec<Witness> }
struct Proof { edge: usize, source: usize, groups: Vec<Group> }
pub(crate) struct Coverage { proofs: Vec<Proof>, original: usize }

fn cost(tt: &ZeroCopyTimetable<'_>, from: usize, fp: PackedFootpath, speed: u32) -> Option<u32> {
    transfer_duration(tt, from, fp.target().idx(), walk_seconds_at(fp.seconds(), speed))
}
impl Coverage {
    pub(crate) fn build(tt: &ZeroCopyTimetable<'_>, occurrences: &OccurrenceIndex) -> Self {
        let mut proofs = Vec::new();
        let mut gaps = HashMap::<(RouteIdx,usize,usize),Option<u32>>::new();
        let mut at = 0;
        for source in 0..tt.coordinates().len() {
            let paths = tt.footpaths_from(LocationIdx(source as u32));
            let costs_fast: Vec<_> = paths.iter().take(CANDIDATES).map(|&p| cost(tt,source,p,2000)).collect();
            for (bi, &b) in paths.iter().enumerate() {
                if bi == 0 || b.target().idx() == source { continue; }
                let Some(max_b) = cost(tt, source, b, 500) else { continue; };
                let mut groups = Vec::new();
                let mut complete = true;
                for occ in occurrences.at(b.target()).iter().filter(|o| o.forward) {
                    let j = occ.position as usize;
                    let stops = tt.stops_on(occ.route);
                    let mut witnesses = Vec::new();
                    for (ai, &a) in paths[..bi.min(CANDIDATES)].iter().enumerate() {
                        if a.target() == b.target() || a.target().idx() == source { continue; }
                        let Some(min_a) = costs_fast[ai] else { continue; };
                        let Some(max_saving) = max_b.checked_sub(min_a) else { continue; };
                        let mut best: Option<(u32, usize)> = None;
                        for i in (0..j).rev() {
                            let earlier = stops[i];
                            if earlier.location() != a.target() || !earlier.outbound() ||
                                (stops[j].wheelchair_out() && !earlier.wheelchair_out()) { continue; }
                            let gap = *gaps.entry((occ.route,i,j)).or_insert_with(|| max_gap(tt,occ.route,i,j));
                            if let Some(g) = gap.filter(|&g| g <= max_saving) {
                                if best.is_none_or(|(old,_)| g < old) { best=Some((g,i)); }
                            }
                        }
                        if let Some((gap,i)) = best {
                            witnesses.push(Witness { edge: ai as u32, upstream:i as u32, gap });
                        }
                    }
                    if witnesses.is_empty() { complete=false; break; }
                    groups.push(Group { route:occ.route, downstream:occ.position, witnesses });
                }
                if complete && !groups.is_empty() {
                    proofs.push(Proof { edge:at+bi, source, groups });
                }
            }
            at += paths.len();
        }
        Self { proofs, original:at }
    }
    pub(crate) fn bytes(&self) -> usize {
        self.proofs.capacity()*std::mem::size_of::<Proof>() + self.proofs.iter().map(|p|
            p.groups.capacity()*std::mem::size_of::<Group>() + p.groups.iter().map(|g|
                g.witnesses.capacity()*std::mem::size_of::<Witness>()).sum::<usize>()).sum::<usize>()
    }
    fn counts(&self) -> (usize, usize, usize) {
        (self.proofs.len(),self.proofs.iter().map(|p|p.groups.len()).sum(),
            self.proofs.iter().flat_map(|p|&p.groups).map(|g|g.witnesses.len()).sum())
    }
    fn costs(tt: &ZeroCopyTimetable<'_>, speed: u32) -> Vec<u32> {
        let mut result = Vec::with_capacity(tt.footpaths_out().len());
        for from in 0..tt.coordinates().len() {
            result.extend(tt.footpaths_from(LocationIdx(from as u32)).iter().map(|&p| cost(tt,from,p,speed).unwrap_or(NONE)));
        }
        result
    }
    /// Greedy order is fixed by the original CSR. A witness must remain in
    /// this particular view, so no cycles or dependency on FILTRA-deleted edges.
    fn customize(&self, tt: &ZeroCopyTimetable<'_>, costs: &[u32], mut keep: Vec<bool>, multi: bool) -> (Vec<bool>, usize) {
        assert_eq!(keep.len(), self.original);
        let mut invalid = 0;
        for p in &self.proofs {
            if !keep[p.edge] { continue; }
            let b = costs[p.edge];
            let start = tt.footpaths_out_offsets()[p.source] as usize;
            let mut common = u64::MAX;
            let mut complete = true;
            for g in &p.groups {
                let mut mask=0u64;
                for w in &g.witnesses {
                    debug_assert!(w.upstream < g.downstream);
                    debug_assert!(g.route.idx() < tt.route_transport_ranges().len());
                    let a = start+w.edge as usize;
                    if keep[a] && b != NONE && costs[a]!=NONE && b.checked_sub(costs[a]).is_some_and(|saving| saving>=w.gap) {
                        mask |= 1u64 << w.edge;
                    }
                }
                if mask==0 { complete=false; break; }
                common &= mask;
                if !multi && common==0 { complete=false; break; }
            }
            if complete { keep[p.edge]=false; } else { invalid+=1; }
        }
        (keep,invalid)
    }
}

pub(crate) struct Adjacency {
    offsets_out: Vec<usize>, out: Vec<PackedFootpath>,
    offsets_in: Vec<usize>, inbound: Vec<PackedFootpath>,
}
impl Adjacency {
    fn from_mask(tt: &ZeroCopyTimetable<'_>, keep: &[bool]) -> anyhow::Result<Self> {
        anyhow::ensure!(keep.len()==tt.footpaths_out().len(),"bad pruning mask length");
        let mut offsets_out=vec![0];
        let mut offsets_in=vec![0];
        let mut out=Vec::new();
        let mut inbound=Vec::new();
        let mut kept=HashSet::new();
        let mut at=0;
        for from in 0..tt.coordinates().len() {
            for &p in tt.footpaths_from(LocationIdx(from as u32)) {
                if keep[at] {
                    out.push(p);
                    kept.insert((from as u32,p.target().0,p.seconds()));
                }
                at+=1;
            }
            offsets_out.push(out.len());
        }
        for to in 0..tt.coordinates().len() {
            for &p in tt.footpaths_to(LocationIdx(to as u32)) {
                if kept.contains(&(p.target().0,to as u32,p.seconds())) { inbound.push(p); }
            }
            offsets_in.push(inbound.len());
        }
        anyhow::ensure!(inbound.len()==out.len(),"pruning mirror mismatch");
        Ok(Self {offsets_out,out,offsets_in,inbound})
    }
    pub(crate) fn paths(&self, stop:LocationIdx, reverse:bool)->&[PackedFootpath] {
        let i=stop.idx();
        if reverse { &self.inbound[self.offsets_in[i]..self.offsets_in[i+1]] }
        else { &self.out[self.offsets_out[i]..self.offsets_out[i+1]] }
    }
    fn bytes(&self)->usize {
        (self.offsets_out.capacity()+self.offsets_in.capacity())*std::mem::size_of::<usize>()
            +(self.out.capacity()+self.inbound.capacity())*std::mem::size_of::<PackedFootpath>()
    }
    fn retained(&self)->usize { self.out.len() }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Window { pub from: i64, pub to: i64 }
impl Window {
    pub(crate) fn contains(self, a:i64,b:i64)->bool { self.from<=a.min(b) && a.max(b)<self.to }
}

pub(crate) struct SpeedViews {
    pub speed: u32,
    pub single: Option<Adjacency>,
    pub multi: Option<Adjacency>,
    pub filtra: Option<Adjacency>,
    pub hybrid: Option<Adjacency>,
    pub window: Option<Window>,
    // Retained even after materializing adjacency; exact speed/window/graph
    // identity is the certificate, and no result at another speed is reused.
    filtra_keep: Option<Vec<bool>>,
    pub report: serde_json::Value,
}
pub(crate) struct Precomputed {
    pub occurrences: Option<OccurrenceIndex>,
    coverage: Option<Coverage>,
    views: Mutex<HashMap<u32,Arc<SpeedViews>>>,
    pub preparation_ms: f64,
}
impl Precomputed {
    pub(crate) fn build(tt: &ZeroCopyTimetable<'_>)->Self {
        let start=Instant::now();
        let occurrences=OccurrenceIndex::build(tt);
        let coverage=Coverage::build(tt,&occurrences);
        Self {occurrences:Some(occurrences),coverage:Some(coverage),views:Mutex::new(HashMap::new()),preparation_ms:start.elapsed().as_secs_f64()*1000.0}
    }
    pub(crate) fn filtra_only()->Self {
        Self {occurrences:None,coverage:None,views:Mutex::new(HashMap::new()),preparation_ms:0.0}
    }
    pub(crate) fn get(&self,speed:u32)->Option<Arc<SpeedViews>> {
        self.views.lock().unwrap().get(&speed).cloned()
    }
    pub(crate) fn prepare(&self, tt:&ZeroCopyTimetable<'_>, speed:u32, window:Option<Window>, persisted:Option<Persisted>)->anyhow::Result<Arc<SpeedViews>> {
        if let Some(v)=self.get(speed) {
            anyhow::ensure!(v.window==window,"speed already prepared for a different FILTRA window");
            return Ok(v);
        }
        let start=Instant::now();
        let costs=self.coverage.as_ref().map(|_|Coverage::costs(tt,speed));
        let (single,multi,invalid_single,invalid_multi)=if let (Some(coverage),Some(costs))=(&self.coverage,&costs) {
            let (single,a)=coverage.customize(tt,costs,vec![true;coverage.original],false);
            let (multi,b)=coverage.customize(tt,costs,vec![true;coverage.original],true);
            (Some(Adjacency::from_mask(tt,&single)?),Some(Adjacency::from_mask(tt,&multi)?),a,b)
        } else {(None,None,0,0)};
        let customize_ms=start.elapsed().as_secs_f64()*1000.0;
        let mut filtra_keep=None;
        let mut speed_interval=None;
        // Never run FILTRA's two-round search in Edelweiss. A missing or
        // invalid compiler artifact leaves FILTRA unavailable for this speed.
        let (filtra,hybrid,filtra_ms,filtra_materialize_ms,sidecar_bytes,hybrid_ms,searches,instances,invalid_hybrid)=if let Some(persisted)=persisted {
            anyhow::ensure!(window.is_some(),"persisted FILTRA requires a window");
            let start=Instant::now();
            speed_interval=Some((persisted.speed_from,persisted.speed_to));
            let result=persisted.result;
            let filtra=Adjacency::from_mask(tt,&result.keep)?;
            let filtra_materialize_ms=start.elapsed().as_secs_f64()*1000.0;
            let start=Instant::now();
            // Do NOT intersect two independently pruned graphs: specialize
            // the same-vehicle proofs only against FILTRA's surviving edges.
            let (hybrid,invalid)=if let (Some(coverage),Some(costs))=(&self.coverage,&costs) {
                let (mask,invalid)=coverage.customize(tt,costs,result.keep.clone(),true);
                (Some(Adjacency::from_mask(tt,&mask)?),invalid)
            } else {(None,0)};
            let hybrid_ms=start.elapsed().as_secs_f64()*1000.0;
            if self.coverage.is_some() {filtra_keep=Some(result.keep);}
            (Some(filtra),hybrid,persisted.build_ms,filtra_materialize_ms,persisted.bytes,hybrid_ms,result.searches,result.trip_instances,invalid)
        } else {(None,None,0.0,0.0,0,0.0,0,0,0)};
        let (proofs,groups,witnesses)=self.coverage.as_ref().map_or((0,0,0),Coverage::counts);
        let report=serde_json::json!({
            "speed_mm_s":speed, "original_edges":tt.footpaths_out().len(), "filtra_speed_interval":speed_interval,
            "proofs":proofs,"occurrence_groups":groups,"witnesses":witnesses,
            "coverage_heap_bytes":self.coverage.as_ref().map_or(0,Coverage::bytes),"occurrence_heap_bytes":self.occurrences.as_ref().map_or(0,OccurrenceIndex::bytes),
            "coverage_preprocessing_ms":self.preparation_ms,"customization_ms":customize_ms,
            "single_edges":single.as_ref().map_or(0,Adjacency::retained),"single_heap_bytes":single.as_ref().map_or(0,Adjacency::bytes),"single_uncovered":invalid_single,
            "multi_edges":multi.as_ref().map_or(0,Adjacency::retained),"multi_heap_bytes":multi.as_ref().map_or(0,Adjacency::bytes),"multi_uncovered":invalid_multi,
            "filtra_edges":filtra.as_ref().map(Adjacency::retained),"filtra_heap_bytes":filtra.as_ref().map(Adjacency::bytes),
            "filtra_mask_estimated_bytes":filtra_keep.as_ref().map(|v|v.capacity()*std::mem::size_of::<bool>()),
            "filtra_ms":filtra_ms,"filtra_materialize_ms":filtra_materialize_ms,"filtra_sidecar_bytes":sidecar_bytes,"filtra_searches":searches,"filtra_trip_instances":instances,
            "filtra_from":window.map(|w|w.from),"filtra_to":window.map(|w|w.to),
            "hybrid_edges":hybrid.as_ref().map(Adjacency::retained),"hybrid_heap_bytes":hybrid.as_ref().map(Adjacency::bytes),
            "hybrid_ms":hybrid_ms,"hybrid_uncovered":invalid_hybrid
        });
        let result=Arc::new(SpeedViews{speed,single,multi,filtra,hybrid,window,filtra_keep,report});
        self.views.lock().unwrap().insert(speed,Arc::clone(&result));
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn window_and_integer_costs() {
        assert!(Window{from:1,to:10}.contains(9,1));
        assert!(!Window{from:1,to:10}.contains(0,9));
        assert!(!Window{from:1,to:10}.contains(1,10));
        assert_eq!(walk_seconds_at(101,2000),61);
        assert_eq!(walk_seconds_at(101,500),243);
    }
}
