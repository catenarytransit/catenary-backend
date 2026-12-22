//! Immutable FILTRA adjacency views, shared by all certified speeds.
use super::filtra_sidecar::{Persisted, PersistedRanges};
use super::filtra_ranges::SpeedRanges;
use std::collections::HashMap;
use super::timetable::{LocationIdx, PackedFootpath, ZeroCopyTimetable};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Instant;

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
    /// Footpaths whose speed range contains `speed`; `in_to_out` maps every
    /// `footpaths_in` entry to its `footpaths_out` twin.
    fn from_ranges(tt: &ZeroCopyTimetable<'_>, ranges: &SpeedRanges, in_to_out: &[u32], speed: u32) -> Self {
        let mut offsets_out=vec![0];
        let mut offsets_in=vec![0];
        let mut out=Vec::new();
        let mut inbound=Vec::new();
        let (mut at,mut pos)=(0,0);
        for from in 0..tt.coordinates().len() {
            for &p in tt.footpaths_from(LocationIdx(from as u32)) {
                if ranges.contains(at,speed) { out.push(p); }
                at+=1;
            }
            offsets_out.push(out.len());
        }
        for to in 0..tt.coordinates().len() {
            for &p in tt.footpaths_to(LocationIdx(to as u32)) {
                if ranges.contains(in_to_out[pos] as usize,speed) { inbound.push(p); }
                pos+=1;
            }
            offsets_in.push(inbound.len());
        }
        Self {offsets_out,out,offsets_in,inbound}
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
    pub(crate) fn retained(&self)->usize { self.out.len() }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Window { pub from: i64, pub to: i64 }
impl Window {
    pub(crate) fn contains(self, a:i64,b:i64)->bool { self.from<=a.min(b) && a.max(b)<self.to }
}


pub(crate) struct SpeedViews {
    pub speed_from: u32,
    pub speed_to: u32,
    pub filtra: Adjacency,
    pub window: Window,
    pub report: serde_json::Value,
}
/// Speed-range annotations; one adjacency per requested speed, built on
/// first use (a linear pass) and cached.
pub(crate) struct RangeViews {
    pub ranges: SpeedRanges,
    pub window: Window,
    in_to_out: Vec<u32>,
    pub report: serde_json::Value,
    cache: Mutex<Vec<Arc<SpeedViews>>>,
}
const RANGE_CACHE: usize = 32;
impl RangeViews {
    fn view(&self, tt:&ZeroCopyTimetable<'_>, speed:u32) -> Arc<SpeedViews> {
        let mut cache=self.cache.lock().unwrap();
        if let Some(v)=cache.iter().find(|v|v.speed_from==speed) { return Arc::clone(v); }
        let start=Instant::now();
        let filtra=Adjacency::from_ranges(tt,&self.ranges,&self.in_to_out,speed);
        let report=serde_json::json!({
            "speed_mm_s":speed, "filtra_speed_range":[self.ranges.lo,self.ranges.hi],
            "filtra_edges":filtra.retained(), "filtra_materialize_ms":start.elapsed().as_secs_f64()*1000.0,
        });
        let v=Arc::new(SpeedViews{speed_from:speed,speed_to:speed,filtra,window:self.window,report});
        if cache.len()>=RANGE_CACHE { cache.remove(0); }
        cache.push(Arc::clone(&v));
        v
    }
}

#[derive(Default)]
pub(crate) struct Precomputed {
    views: Mutex<Vec<Arc<SpeedViews>>>,
    ranges: Mutex<Vec<Arc<RangeViews>>>,
}
impl Precomputed {
    pub(crate) fn get(&self, speed: u32) -> Vec<Arc<SpeedViews>> {
        self.views.lock().unwrap().iter()
            .filter(|v| (v.speed_from..=v.speed_to).contains(&speed))
            .cloned().collect()
    }
    /// Mask views covering `speed`, plus the exact-speed view of every range
    /// annotation covering it.
    pub(crate) fn get_at(&self, tt:&ZeroCopyTimetable<'_>, speed: u32) -> Vec<Arc<SpeedViews>> {
        let mut views=self.get(speed);
        let ranges:Vec<_>=self.ranges.lock().unwrap().iter()
            .filter(|r|(r.ranges.lo..=r.ranges.hi).contains(&speed)).cloned().collect();
        views.extend(ranges.iter().map(|r|r.view(tt,speed)));
        views
    }
    pub(crate) fn prepare_ranges(&self, tt:&ZeroCopyTimetable<'_>, window:Window, persisted:PersistedRanges) -> anyhow::Result<Arc<RangeViews>> {
        let ranges=persisted.ranges;
        anyhow::ensure!(ranges.min.len()==tt.footpaths_out().len(),"bad FILTRA range count");
        let mut all=self.ranges.lock().unwrap();
        if let Some(r)=all.iter().find(|r|r.ranges.lo==ranges.lo && r.ranges.hi==ranges.hi && r.window==window) {
            return Ok(Arc::clone(r));
        }
        let start=Instant::now();
        let mut twins:HashMap<(u32,u32,u32),Vec<u32>>=HashMap::new();
        let mut at=0u32;
        for from in 0..tt.coordinates().len() {
            for &p in tt.footpaths_from(LocationIdx(from as u32)) {
                twins.entry((from as u32,p.target().0,p.seconds())).or_default().push(at);
                at+=1;
            }
        }
        let mut in_to_out=Vec::with_capacity(tt.footpaths_out().len());
        for to in 0..tt.coordinates().len() {
            for &p in tt.footpaths_to(LocationIdx(to as u32)) {
                let twin=twins.get_mut(&(p.target().0,to as u32,p.seconds())).and_then(|v|v.pop());
                in_to_out.push(twin.ok_or_else(||anyhow::anyhow!("footpath mirror mismatch"))?);
            }
        }
        anyhow::ensure!(in_to_out.len()==ranges.min.len(),"footpath mirror mismatch");
        let report=serde_json::json!({
            "filtra_speed_range":[ranges.lo,ranges.hi], "original_edges":ranges.min.len(),
            "filtra_edges_any_speed":ranges.annotated(),
            "filtra_ms":persisted.build_ms, "filtra_index_ms":start.elapsed().as_secs_f64()*1000.0,
            "filtra_sidecar_bytes":persisted.bytes, "filtra_searches":ranges.searches,
            "filtra_from":window.from, "filtra_to":window.to
        });
        let r=Arc::new(RangeViews{ranges,window,in_to_out,report,cache:Mutex::new(Vec::new())});
        all.push(Arc::clone(&r));
        Ok(r)
    }
    pub(crate) fn prepare(&self, tt:&ZeroCopyTimetable<'_>, window:Window, persisted:Persisted) -> anyhow::Result<Arc<SpeedViews>> {
        let mut views=self.views.lock().unwrap();
        let (lo,hi)=(persisted.speed_from,persisted.speed_to);
        if let Some(v)=views.iter().find(|v|v.speed_from==lo && v.speed_to==hi && v.window==window) {
            return Ok(Arc::clone(v));
        }
        let start=Instant::now();
        let filtra=Adjacency::from_mask(tt,&persisted.result.keep)?;
        let report=serde_json::json!({
            "speed_mm_s":lo, "original_edges":tt.footpaths_out().len(),
            "filtra_speed_interval":[lo,hi],
            "filtra_edges":filtra.retained(), "filtra_heap_bytes":filtra.bytes(),
            "filtra_ms":persisted.build_ms, "filtra_materialize_ms":start.elapsed().as_secs_f64()*1000.0,
            "filtra_sidecar_bytes":persisted.bytes, "filtra_searches":persisted.result.searches,
            "filtra_from":window.from, "filtra_to":window.to
        });
        let v=Arc::new(SpeedViews{speed_from:lo,speed_to:hi,filtra,window,report});
        views.push(Arc::clone(&v));
        Ok(v)
    }
}
