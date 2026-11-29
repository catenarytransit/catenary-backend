//! Timetable-dependent route fill-in for experimental multilevel HypRAPTOR.
//! See Agarwal and Rambha, arXiv:2111.06654v2, section 4.2 and appendix B.
//! Route witnesses retain original timetable events, not synthetic rides.
//! Full-calendar one-to-many backward sweeps are bounded in wall time;
//! incomplete cells retain ALL their routes. The spatially seeded Sc3
//! partitioner is a local refinement heuristic, not KaHyPar.
use super::nigiri_raptor::transfer_duration;
use super::raptor_query::{Query, RaptorStats, WalkingEndpoint, transport_event_second};
use super::timetable::{DayIdx, LocationIdx, RouteIdx, TransportIdx, ZeroCopyTimetable};
use super::transport_index::{SelectedTransport, TransportIndex};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const VERSION: u32 = 2;
const BOARDINGS: usize = 15;
const NEVER: i64 = i64::MAX;

#[derive(Serialize, Deserialize, Debug)]
struct Fill {
    routes: Vec<u32>,
    complete: bool,
    cutstops: usize,
    sources_completed: usize,
    anchors: u64,
}

#[derive(Serialize, Deserialize)]
struct Level {
    cells: Vec<u8>,
    cell_count: usize,
    // All children cutstops, including inherited boundaries, within this cell.
    fill: Vec<Fill>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Index {
    version: u32,
    timetable_digest: String,
    levels: Vec<Level>,
    // All ordered top-level boundary pairs across the full network.
    root: Fill,
}

fn fingerprint(path: &Path) -> Result<String> {
    let mut reader = std::io::BufReader::new(std::fs::File::open(path)?);
    let mut buf = vec![0u8; 1024 * 1024];
    let mut h = blake3::Hasher::new();
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 { break; }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().to_hex().to_string())
}

#[derive(Clone)]
struct Vertex {
    route: usize,
    lat: f64,
    lon: f64,
    weight: u64,
    stops: Vec<usize>,
}

fn vertices(tt: &ZeroCopyTimetable<'_>) -> Vec<Vertex> {
    (0..tt.route_transport_ranges().len()).map(|route| {
        let stops = tt.stops_on(RouteIdx(route as u32));
        let mut ids: Vec<_> = stops.iter().map(|s| s.location().idx()).collect();
        ids.sort_unstable();
        ids.dedup();
        let (lat, lon) = ids.iter().fold((0.0, 0.0), |(a,b), &s| {
            let c = tt.coordinates()[s];
            (a + f64::from(c.lat), b + f64::from(c.lon))
        });
        let n = ids.len().max(1) as f64;
        let range = tt.route_transport_ranges()[route];
        // Add incidence of both ends of every directed walking transfer.
        // These hyperedges penalize splits that would manufacture cutstops.
        let mut incident = ids.clone();
        for &s in &ids {
            let loc = LocationIdx(s as u32);
            incident.extend(tt.footpaths_from(loc).iter().map(|p| p.target().idx()));
            incident.extend(tt.footpaths_to(loc).iter().map(|p| p.target().idx()));
        }
        incident.sort_unstable();
        incident.dedup();
        Vertex { route, lat: lat/n, lon: lon/n,
            weight: (stops.len() as u64).saturating_mul(u64::from(range.to-range.from)).max(1),
            stops: incident }
    }).collect()
}

// Weighted spatial seed followed by local hyperedge-cut refinement. A route
// stays indivisible; stops are hyperedges. This is not hMETIS. The boundary
// construction below also includes walking transfers across different cells.
fn bisect(mut group: Vec<usize>, vertices: &[Vertex], edge_weights: &[i64]) -> (Vec<usize>, Vec<usize>) {
    if group.len() < 2 { return (group, Vec::new()); }
    let (mut min_lat, mut max_lat, mut min_lon, mut max_lon) =
        (f64::INFINITY, f64::NEG_INFINITY, f64::INFINITY, f64::NEG_INFINITY);
    for &r in &group {
        let v = &vertices[r];
        min_lat = min_lat.min(v.lat); max_lat = max_lat.max(v.lat);
        min_lon = min_lon.min(v.lon); max_lon = max_lon.max(v.lon);
    }
    let longitude = (max_lon-min_lon) * ((max_lat+min_lat)/2.0).to_radians().cos().abs()
        > max_lat-min_lat;
    group.sort_unstable_by(|&a,&b| {
        let coord = |r: usize| if longitude { vertices[r].lon } else { vertices[r].lat };
        coord(a).total_cmp(&coord(b)).then(a.cmp(&b))
    });
    let total: u64 = group.iter().map(|&r| vertices[r].weight).sum();
    let mut sum = 0;
    let mut split = 1;
    for (i,&r) in group.iter().take(group.len()-1).enumerate() {
        sum += vertices[r].weight;
        split = i+1;
        if sum >= total/2 { break; }
    }
    let mut side = vec![false; group.len()];
    side[split..].fill(true);
    let mut counts: HashMap<usize, [u32;2]> = HashMap::new();
    let mut weights = [0u64;2];
    let mut sizes = [0usize;2];
    for (i,&r) in group.iter().enumerate() {
        let s = usize::from(side[i]);
        weights[s] += vertices[r].weight; sizes[s] += 1;
        for &stop in &vertices[r].stops {
            counts.entry(stop).or_default()[s] += 1;
        }
    }
    for _ in 0..6 {
        for (i,&r) in group.iter().enumerate() {
            let a = usize::from(side[i]); let b = 1-a;
            let v = &vertices[r];
            // Avoid empty cells and excessive imbalance; very heavy routes
            // are indivisible, so the seed may already exceed this bound.
            if sizes[a] <= 1 || weights[b].saturating_add(v.weight) > total.saturating_mul(60)/100 { continue; }
            let mut gain = 0i64;
            for stop in &v.stops {
                let c = counts[stop];
                let before = c[0] > 0 && c[1] > 0;
                let mut after = c;
                after[a] -= 1; after[b] += 1;
                gain += edge_weights[*stop] * (i64::from(before) - i64::from(after[0]>0 && after[1]>0));
            }
            if gain <= 0 { continue; }
            side[i] = !side[i];
            weights[a] -= v.weight; weights[b] += v.weight;
            sizes[a] -= 1; sizes[b] += 1;
            for stop in &v.stops {
                let c = counts.get_mut(stop).expect("incident stop");
                c[a] -= 1; c[b] += 1;
            }
        }
    }
    let (mut left, mut right) = (Vec::new(),Vec::new());
    for (r,s) in group.into_iter().zip(side) {
        if s { right.push(r); } else { left.push(r); }
    }
    (left,right)
}


fn edge_weights(tt: &ZeroCopyTimetable<'_>) -> Vec<i64> {
    let events: Vec<u64> = (0..tt.coordinates().len()).map(|s| {
        tt.routes_at(LocationIdx(s as u32)).iter().map(|r| {
            let range = tt.route_transport_ranges()[r.idx()];
            u64::from(range.to - range.from)
        }).sum()
    }).collect();
    (0..events.len()).map(|s| {
        let loc = LocationIdx(s as u32);
        let mut neighbors = vec![s];
        neighbors.extend(tt.footpaths_from(loc).iter().map(|p| p.target().idx()));
        neighbors.extend(tt.footpaths_to(loc).iter().map(|p| p.target().idx()));
        neighbors.sort_unstable();
        neighbors.dedup();
        let n = neighbors.into_iter().map(|p| events[p]).sum::<u64>();
        ((n.max(2) as f64).ln() * 100.0).round() as i64
    }).collect()
}

// Every boarding/alighting stop of a cross-cell transfer is a boundary.
// Include both ends of directed walks so a replacement subjourney can begin
// at the actual boarding stop and end at the actual alighting stop. Walks
// between the segments remain in the real query, including GTFS minima and
// prohibitions. This avoids changing transfer context at a cutstop.
fn cutstops(tt: &ZeroCopyTimetable<'_>, cells: &[u8]) -> Vec<usize> {
    let masks: Vec<u64> = (0..tt.coordinates().len()).map(|s| {
        tt.routes_at(LocationIdx(s as u32)).iter().fold(0, |m,r| m | (1u64 << cells[r.idx()]))
    }).collect();
    let mut cut = vec![false; masks.len()];
    for (s,&own) in masks.iter().enumerate() {
        if own.count_ones() > 1 { cut[s] = true; }
        if own == 0 { continue; }
        for fp in tt.footpaths_from(LocationIdx(s as u32)) {
            let t = fp.target().idx();
            if masks[t] != 0 && (own | masks[t]).count_ones() > 1 {
                cut[s] = true;
                cut[t] = true;
            }
        }
    }
    cut.iter().enumerate().filter_map(|(s,&yes)| yes.then_some(s)).collect()
}

#[derive(Clone)]
struct PathNode {
    route: usize,
    previous: Option<Arc<PathNode>>,
}
#[derive(Clone)]
struct Label {
    time: i64,
    path: Option<Arc<PathNode>>,
}
impl Default for Label {
    fn default() -> Self { Self { time: NEVER, path: None } }
}

fn retain_path(path: &Arc<PathNode>, retained: &mut [bool], count: &mut usize) {
    let mut next = Some(path.as_ref());
    while let Some(p) = next {
        if !retained[p.route] {
            retained[p.route] = true;
            *count += 1;
        }
        next = p.previous.as_deref();
    }
}

struct CellNetwork {
    routes: Vec<usize>,
    allowed: Vec<bool>,
    // Dense, cell-local labels; global route and location IDs are preserved.
    local: Vec<usize>,
    stops: Vec<usize>,
    boundary: Vec<bool>,
    sources: Vec<usize>,
}

impl CellNetwork {
    fn new(tt: &ZeroCopyTimetable<'_>, routes: Vec<usize>, cuts: &[usize]) -> Self {
        let mut allowed = vec![false; tt.route_transport_ranges().len()];
        let mut local = vec![usize::MAX; tt.coordinates().len()];
        let mut stops = Vec::new();
        for &r in &routes {
            allowed[r] = true;
            for stop in tt.stops_on(RouteIdx(r as u32)) {
                let s = stop.location().idx();
                if local[s] == usize::MAX {
                    local[s] = stops.len();
                    stops.push(s);
                }
            }
        }
        let sources: Vec<_> = cuts.iter().copied().filter(|&s| local[s] != usize::MAX).collect();
        let mut boundary = vec![false; stops.len()];
        for &s in &sources { boundary[local[s]] = true; }
        Self { routes, allowed, local, stops, boundary, sources }
    }
}

// All service-active departures, including exact seconds and overnight
// offsets. Sweeping latest-first reuses the round labels of later departures.
fn anchors(tt: &ZeroCopyTimetable<'_>, net: &CellNetwork, source: usize, deadline: Instant) -> Option<Vec<i64>> {
    let mut times = Vec::new();
    let base = i64::from(tt.header().first_utc_day) * 86_400;
    for &route in tt.routes_at(LocationIdx(source as u32)) {
        if !net.allowed[route.idx()] { continue; }
        let stops = tt.stops_on(route);
        let range = tt.route_transport_ranges()[route.idx()];
        for (pos,stop) in stops.iter().enumerate() {
            if stop.location().idx() != source || !stop.outbound() || pos+1 == stops.len() { continue; }
            for t in range.from..range.to {
                if Instant::now() >= deadline { return None; }
                let t = TransportIdx(t);
                let event = transport_event_second(tt, route, t, pos, false, base)?;
                for day in 0..tt.header().day_count {
                    if tt.is_transport_active(t, DayIdx(day as u16)) {
                        times.push(event + i64::from(day)*86_400);
                    }
                }
            }
        }
    }
    times.sort_unstable_by(|a,b| b.cmp(a));
    times.dedup();
    Some(times)
}

// One-to-many rRAPTOR, using the existing compressed FIFO chains and
// service calendars. Each physical arrival and transfer-ready label has an
// immutable route witness. The earlier anchor can reuse a later anchor's
// labels because waiting at the source is permitted. A boundary improvement
// at no more boardings adds its witness to the fill-in. No destination
// heuristic, max journey duration, sampled day, or response-quality filter.
fn profile_source(
    tt: &ZeroCopyTimetable<'_>, transports: &TransportIndex, net: &CellNetwork,
    source: usize, horizon: i64, deadline: Instant, retained: &mut [bool],
    retained_count: &mut usize, anchor_count: &mut u64,
) -> bool {
    let Some(times) = anchors(tt, net, source, deadline) else { return false; };
    let n = net.stops.len();
    let mut ready = vec![vec![Label::default(); n]; BOARDINGS+1];
    let mut arrival = vec![vec![NEVER; n]; BOARDINGS+1];
    let mut marked = vec![false; n];
    let mut scan_routes = Vec::new();
    let mut stats = RaptorStats::default();
    for anchor in times {
        if Instant::now() >= deadline { return false; }
        *anchor_count += 1;
        let src = net.local[source];
        ready[0][src] = Label { time: anchor, path: None };
        arrival[0][src] = anchor;
        let mut changed = vec![src];
        for k in 1..=BOARDINGS {
            if changed.is_empty() { break; }
            if Instant::now() >= deadline { return false; }
            for &s in &changed {
                marked[s] = true;
                scan_routes.extend(tt.routes_at(LocationIdx(net.stops[s] as u32)).iter()
                    .map(|r| r.idx()).filter(|&r| net.allowed[r]));
            }
            scan_routes.sort_unstable();
            scan_routes.dedup();
            // Keep best physical arrival at each stop in this round, before
            // applying any same-platform or inter-platform transfer minima.
            let mut improved: HashMap<usize, Label> = HashMap::new();
            for (i,&r) in scan_routes.iter().enumerate() {
                if i % 128 == 0 && Instant::now() >= deadline { return false; }
                let route = RouteIdx(r as u32);
                let stops = tt.stops_on(route);
                for chain in transports.chains(route) {
                    let mut onboard: Option<(SelectedTransport, Arc<PathNode>)> = None;
                    for (pos,stop) in stops.iter().enumerate() {
                        let loc = net.local[stop.location().idx()];
                        if pos > 0 && stop.inbound() {
                            if let Some((selected,path)) = &onboard {
                                let midnight = (i64::from(tt.header().first_utc_day) + selected.start_day as i64)*86_400;
                                let Some(time) = transport_event_second(tt,route,selected.transport,pos,true,midnight) else { return false; };
                                if time <= horizon && (0..=k).all(|j| time < arrival[j][loc])
                                    && improved.get(&loc).is_none_or(|old| time < old.time) {
                                    improved.insert(loc, Label { time, path: Some(Arc::clone(path)) });
                                }
                            }
                        }
                        if !marked[loc] || !stop.outbound() || pos+1 == stops.len() { continue; }
                        let previous = &ready[k-1][loc];
                        if previous.time == NEVER { continue; }
                        if let Some((on,_)) = &onboard {
                            let midnight = (i64::from(tt.header().first_utc_day) + on.start_day as i64)*86_400;
                            let Some(dep) = transport_event_second(tt,route,on.transport,pos,false,midnight) else { return false; };
                            if dep <= previous.time { continue; }
                        }
                        let Some(selected) = chain.select(tt,pos*2,previous.time,false,horizon,0,&mut stats) else { continue; };
                        onboard = Some((selected, Arc::new(PathNode {
                            route: r, previous: previous.path.clone(),
                        })));
                    }
                }
            }
            for s in changed.drain(..) { marked[s] = false; }
            scan_routes.clear();
            // All arrivals were computed from the immutable previous round.
            // Relax directed footpaths with the exact online transfer rules.
            for (loc,label) in improved {
                arrival[k][loc] = label.time;
                let path = label.path.as_ref().expect("ride witness");
                if net.boundary[loc] && net.stops[loc] != source {
                    retain_path(path,retained,retained_count);
                }
                let global = net.stops[loc];
                let mut relax = |to: usize, walk: u32| {
                    let local = net.local[to];
                    if local == usize::MAX { return; }
                    let Some(duration) = transfer_duration(tt,global,to,walk) else { return; };
                    let time = label.time.saturating_add(i64::from(duration));
                    if (0..=k).all(|j| time < ready[j][local].time) {
                        ready[k][local] = Label { time, path: Some(Arc::clone(path)) };
                        changed.push(local);
                    }
                };
                relax(global,0);
                for fp in tt.footpaths_from(LocationIdx(global as u32)) {
                    relax(fp.target().idx(), fp.seconds());
                }
            }
            changed.sort_unstable();
            changed.dedup();
            if *retained_count == net.routes.len() { return true; }
        }
    }
    true
}

// Partition refinement orders routes geographically, not by numeric ID.
// The serialized route set must be canonical irrespective of cell order,
// including when a preprocessing deadline forces full-cell retention.
fn retained_routes(routes: &[usize], retained: &[bool], complete: bool) -> Vec<u32> {
    let mut selected: Vec<u32> = routes.iter()
        .filter(|&&r| !complete || retained[r])
        .map(|&r| r as u32)
        .collect();
    selected.sort_unstable();
    selected.dedup();
    selected
}

fn compute_fill(
    tt: &ZeroCopyTimetable<'_>, transports: &TransportIndex, routes: Vec<usize>,
    cuts: &[usize], horizon: i64, deadline: Instant,
) -> Fill {
    let net = CellNetwork::new(tt,routes,cuts);
    let mut retained = vec![false; net.allowed.len()];
    let mut count = 0;
    let mut sources_completed = 0;
    let mut anchor_count = 0;
    let mut complete = true;
    // If the cell has at most one boundary, no positive-time transit
    // excursion can improve a same-stop zero-boarding path.
    if net.sources.len() > 1 {
        for &source in &net.sources {
            if !profile_source(tt,transports,&net,source,horizon,deadline,&mut retained,&mut count,&mut anchor_count) {
                complete = false;
                break;
            }
            sources_completed += 1;
            if count == net.routes.len() {
                // Saturation is itself a complete conservative route cover.
                break;
            }
        }
    }
    let routes = retained_routes(&net.routes, &retained, complete);
    Fill { routes, complete, cutstops: net.sources.len(), sources_completed, anchors: anchor_count }
}

pub fn build_for_timetable(timetable: &Path, output: &Path) -> Result<()> {
    let mapped = super::timetable_mmap::MappedTimetable::open(timetable)?;
    let tt = mapped.view()?;
    let topology = super::routing_index::load(timetable,&tt)?;
    let transports = topology.transport_index();
    let v = vertices(&tt);
    ensure!(!v.is_empty(),"no routes to partition");
    let weights = edge_weights(&tt);
    let mut groups = vec![(0..v.len()).collect::<Vec<_>>()];
    let mut partitions = Vec::new();
    for depth in 1..=6 {
        groups = groups.into_iter().flat_map(|g| {
            let (a,b)=bisect(g,&v,&weights);
            [a,b].into_iter().filter(|x| !x.is_empty())
        }).collect();
        if depth%2 != 0 { continue; }
        let mut cells=vec![0u8;v.len()];
        for (c,group) in groups.iter().enumerate() {
            for &r in group { cells[v[r].route]=c as u8; }
        }
        let cuts = cutstops(&tt,&cells);
        eprintln!("mhypraptor partition cells={} cutstops={} route_counts={:?}",
            groups.len(),cuts.len(),groups.iter().map(Vec::len).collect::<Vec<_>>());
        partitions.push((cells,groups.clone(),cuts));
    }
    let max_offset = (0..tt.transport_route().len()).filter_map(|t| {
        let events=tt.events_for_transport(TransportIdx(t as u32))?;
        Some(i64::from(tt.transport_first_dep_offset()[t].seconds())+
             i64::from(events.last()?.seconds()))
    }).max().unwrap_or(0);
    let horizon = (i64::from(tt.header().first_utc_day)+i64::from(tt.header().day_count))*86_400+max_offset;
    let setting = |name: &str, default: u64| -> Result<u64> {
        match std::env::var(name) {
            Ok(s) => { let n=s.parse::<u64>()?; ensure!(n>0,"{name} must be positive"); Ok(n) },
            Err(std::env::VarError::NotPresent) => Ok(default),
            Err(e) => Err(e.into()),
        }
    };
    let total_budget = setting("MHYPRAPTOR_FILL_BUDGET_SECONDS",1800)?;
    let cell_budget = setting("MHYPRAPTOR_CELL_BUDGET_SECONDS",90)?;
    let root_budget = setting("MHYPRAPTOR_ROOT_BUDGET_SECONDS",300)?;
    let deadline = Instant::now()+Duration::from_secs(total_budget);
    let pool = rayon::ThreadPoolBuilder::new().num_threads(4).build()?;
    // Leaf-local boundary profiles also provide an independent, safe fallback
    // if global top-level preprocessing is too expensive. Compute them first.
    let mut levels = Vec::new();
    for l in (0..partitions.len()).rev() {
        let (cells,groups,cuts) = &partitions[l];
        let targets = if l+1<partitions.len() { &partitions[l+1].2 } else { cuts };
        let fill: Vec<Fill> = pool.install(|| groups.par_iter().enumerate().map(|(cell,routes)| {
            let start=Instant::now();
            let f=compute_fill(&tt,&transports,routes.clone(),targets,horizon,
                deadline.min(start+Duration::from_secs(cell_budget)));
            eprintln!("mhypraptor fill level={} cell={} complete={} cutstops={} sources={} anchors={} routes={}/{} seconds={:.2}",
                l,cell,f.complete,f.cutstops,f.sources_completed,f.anchors,f.routes.len(),routes.len(),start.elapsed().as_secs_f64());
            f
        }).collect());
        levels.push(Level { cells:cells.clone(),cell_count:groups.len(),fill });
    }
    levels.reverse();
    // The paper's top-level fill-in: all ordered cutstop pairs, including
    // routes through any intervening parent partition.
    let start=Instant::now();
    let root=compute_fill(&tt,&transports,(0..v.len()).collect(),&partitions[0].2,horizon,
        deadline.min(start+Duration::from_secs(root_budget)));
    eprintln!("mhypraptor root complete={} cutstops={} sources={} anchors={} routes={}/{} seconds={:.2}",
        root.complete,root.cutstops,root.sources_completed,root.anchors,root.routes.len(),v.len(),start.elapsed().as_secs_f64());
    let idx=Index {version:VERSION,timetable_digest:fingerprint(timetable)?,levels,root};
    // Reject invalid producer output here, before publishing a sidecar or starting queries.
    idx.validate(v.len()).context("validating generated MhypRAPTOR fill-in")?;
    let tmp=output.with_extension("building");
    std::fs::write(&tmp,serde_json::to_vec(&idx)?)?;
    std::fs::rename(&tmp,output)?;
    Ok(())
}

fn endpoint_cells(tt: &ZeroCopyTimetable<'_>, level: &Level, endpoints: &[WalkingEndpoint]) -> u64 {
    let mut result=0;
    for ep in endpoints {
        let s=ep.stop;
        for p in std::iter::once(s)
            .chain(tt.footpaths_from(s).iter().map(|fp| fp.target()))
            .chain(tt.footpaths_to(s).iter().map(|fp| fp.target())) {
            for r in tt.routes_at(p) { result |= 1u64 << level.cells[r.idx()]; }
        }
    }
    result
}

fn activate(mask: &mut [bool], fill: &Fill) {
    for &r in &fill.routes { mask[r as usize]=true; }
}

impl Index {
    fn validate(&self, n: usize) -> Result<()> {
        ensure!(self.version==VERSION && !self.levels.is_empty(),"invalid fill-in version/levels");
        ensure!(self.root.routes.iter().all(|&r| (r as usize)<n)
            && self.root.routes.windows(2).all(|w| w[0]<w[1]),"invalid root fill-in route set");
        ensure!(self.root.complete || self.root.routes.len()==n,
            "incomplete root must retain all {n} routes");
        for (i,l) in self.levels.iter().enumerate() {
            ensure!(l.cell_count>0 && l.cell_count<=64 && l.cells.len()==n && l.fill.len()==l.cell_count
                && l.cells.iter().all(|&c| usize::from(c)<l.cell_count),"invalid partition dimensions");
            let mut counts = vec![0usize; l.cell_count];
            for &c in &l.cells { counts[usize::from(c)] += 1; }
            for (c,f) in l.fill.iter().enumerate() {
                ensure!(f.routes.iter().all(|&r| (r as usize)<n && usize::from(l.cells[r as usize])==c)
                    && f.routes.windows(2).all(|w|w[0]<w[1]),
                    "invalid cell fill-in route set: level={i} cell={c}");
                if !f.complete {
                    ensure!(f.routes.len()==counts[c],
                        "incomplete cell must retain all routes: level={i} cell={c} got={} expected={}",f.routes.len(),counts[c]);
                }
            }
            if i>0 {
                let parent=&self.levels[i-1];
                let mut parents=vec![None;l.cell_count];
                for r in 0..n {
                    let c=usize::from(l.cells[r]);
                    ensure!(parents[c].is_none_or(|p|p==parent.cells[r]),"non-nested partition");
                    parents[c]=Some(parent.cells[r]);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn mask(&self,tt:&ZeroCopyTimetable<'_>,q:&Query)->Vec<bool> {
        let n=tt.route_transport_ranges().len();
        // A fill-in found using unrestricted modes cannot substitute for a
        // mode-restricted Pareto profile. Keep full search for those queries.
        if q.allowed_modes!=u16::MAX || q.max_boardings>BOARDINGS { return vec![true;n]; }
        let leaf=self.levels.last().expect("validated hierarchy");
        let src=endpoint_cells(tt,leaf,&q.access);
        let dst=endpoint_cells(tt,leaf,&q.egress);
        if src==0 || dst==0 { return vec![true;n]; }
        let active=src|dst;
        // Exact cell-local decomposition: every maximal journey segment
        // inside an inactive leaf can be replaced by a stored boundary
        // witness. Source/destination leaves are never restricted.
        let mut local=vec![false;n];
        for (r,&c) in leaf.cells.iter().enumerate() {
            if active&(1u64<<c)!=0 { local[r]=true; }
        }
        for (c,f) in leaf.fill.iter().enumerate() {
            if active&(1u64<<c)==0 { activate(&mut local,f); }
        }
        if !self.root.complete { return local; }
        // Multilevel scheme: root fill-in + bridge fill-ins in the
        // endpoint ancestors + unrestricted endpoint leaves. The global
        // witness may traverse any intervening cell.
        let mut hierarchical=vec![false;n];
        activate(&mut hierarchical,&self.root);
        for l in &self.levels[..self.levels.len()-1] {
            let active=endpoint_cells(tt,l,&q.access)|endpoint_cells(tt,l,&q.egress);
            for (c,f) in l.fill.iter().enumerate() {
                if active&(1u64<<c)!=0 { activate(&mut hierarchical,f); }
            }
        }
        for (r,&c) in leaf.cells.iter().enumerate() {
            if active&(1u64<<c)!=0 { hierarchical[r]=true; }
        }
        // Choose one complete cover, never intersect the two covers:
        // independent optimal witnesses can use different routes.
        if hierarchical.iter().filter(|&&v|v).count()<local.iter().filter(|&&v|v).count() {
            hierarchical
        } else { local }
    }
}

pub(crate) fn load_for_timetable(timetable:&Path,tt:&ZeroCopyTimetable<'_>)->Result<Option<Arc<Index>>> {
    let Some(path)=std::env::var_os("EDELWEISS_MHYPRAPTOR_INDEX") else {return Ok(None);};
    let start=Instant::now();
    let idx:Index=serde_json::from_slice(&std::fs::read(&path).context("read MhypRAPTOR sidecar")?)?;
    ensure!(idx.timetable_digest==fingerprint(timetable)?,"stale timetable-dependent MhypRAPTOR sidecar");
    idx.validate(tt.route_transport_ranges().len())?;
    eprintln!("Edelweiss startup: MhypRAPTOR fill-in loaded in {:.3}s; root_complete={}",start.elapsed().as_secs_f64(),idx.root.complete);
    Ok(Some(Arc::new(idx)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn path_retention_preserves_every_ride_and_counts_once() {
        let a=Arc::new(PathNode{route:1,previous:None});
        let b=Arc::new(PathNode{route:3,previous:Some(a)});
        let c=Arc::new(PathNode{route:1,previous:Some(b)});
        let mut mask=vec![false;5];
        let mut count=0;
        retain_path(&c,&mut mask,&mut count);
        retain_path(&c,&mut mask,&mut count);
        assert_eq!(mask,vec![false,true,false,true,false]);
        assert_eq!(count,2);
    }
    #[test]
    fn geographically_ordered_timeout_fill_is_canonical() {
        let cell = vec![4,1,3];
        let seen = vec![false,true,false,false,true];
        assert_eq!(retained_routes(&cell,&seen,false),vec![1,3,4]);
        assert_eq!(retained_routes(&cell,&seen,true),vec![1,4]);
        let f=|routes,complete| Fill{routes,complete,cutstops:2,sources_completed:0,anchors:0};
        let idx=Index{version:VERSION,timetable_digest:String::new(),
            root:f((0..5).collect(),false),
            levels:vec![Level{cells:vec![0,1,0,1,1],cell_count:2,
                fill:vec![f(vec![0,2],false),f(retained_routes(&cell,&seen,false),false)]}]};
        let bytes=serde_json::to_vec(&idx).unwrap();
        let roundtrip: Index=serde_json::from_slice(&bytes).unwrap();
        assert!(roundtrip.validate(5).is_ok());
    }
    #[test]
    fn incomplete_root_cannot_drop_routes() {
        let f=|routes,complete| Fill{routes,complete,cutstops:2,sources_completed:0,anchors:0};
        let idx=Index{version:VERSION,timetable_digest:String::new(),root:f(vec![0],false),
            levels:vec![Level{cells:vec![0,0],cell_count:1,fill:vec![f(vec![0,1],false)]}]};
        assert!(idx.validate(2).is_err());
    }
    #[test]
    fn incomplete_cell_cannot_drop_routes() {
        let f=|routes,complete| Fill{routes,complete,cutstops:2,sources_completed:0,anchors:0};
        let mut idx=Index{version:VERSION,timetable_digest:String::new(),root:f(vec![0,1,2],false),
            levels:vec![Level{cells:vec![0,1,1],cell_count:2,fill:vec![f(vec![0],true),f(vec![1],false)]}]};
        assert!(idx.validate(3).is_err());
        idx.levels[0].fill[1].routes.push(2);
        assert!(idx.validate(3).is_ok());
    }
}
