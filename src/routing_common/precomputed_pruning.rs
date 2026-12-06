//! Immutable FILTRA adjacency views, shared by all certified speeds.
use super::filtra_sidecar::Persisted;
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
#[derive(Default)]
pub(crate) struct Precomputed {
    views: Mutex<Vec<Arc<SpeedViews>>>,
}
impl Precomputed {
    pub(crate) fn get(&self, speed: u32) -> Vec<Arc<SpeedViews>> {
        self.views.lock().unwrap().iter()
            .filter(|v| (v.speed_from..=v.speed_to).contains(&speed))
            .cloned().collect()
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
