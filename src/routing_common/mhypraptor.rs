//! Timetable-dependent route fill-in for experimental multilevel HypRAPTOR.
//! See Agarwal and Rambha, arXiv:2111.06654v2, section 4.2 and appendix B.
//! Route witnesses retain original timetable events, not synthetic rides.
//! One-to-many latest-first profiles are bounded in wall time; incomplete
//! cells retain ALL their routes. KaHyPar runs only during preprocessing.
use super::nigiri_raptor::transfer_duration;
use super::raptor_query::{Query, RaptorStats, WalkingEndpoint, transport_event_second};
use super::timetable::{DayIdx, LocationIdx, RouteIdx, TransportIdx, ZeroCopyTimetable};
use super::transport_index::{SelectedTransport, TransportIndex};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, BTreeMap, HashSet};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const VERSION: u32 = 4;
const DAY: i64 = 86_400;
const MAX_PROFILE_DURATION: i64 = 5 * DAY;
// The benchmark CLI RouterSettings already limits queries to five boardings.
// Wider queries must fall back to unrestricted routing (see Index::mask).
const BOARDINGS: usize = 5;
const NEVER: i64 = i64::MAX;

#[derive(Serialize, Deserialize, Debug)]
struct Fill {
    routes: Vec<u32>,
    complete: bool,
    cutstops: usize,
    sources_completed: usize,
    // Real witnesses collected before a timeout, not the fallback route count.
    witnessed_routes: usize,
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

#[derive(Serialize)]
struct Hypergraph {
    node_weights: Vec<u64>,
    edges: Vec<(Vec<usize>, i64)>,
}

// Sc3: route vertices weighted by stop events; stop hyperedges contain only
// incident routes, not routes at every pair of walking-neighbor stops. A
// separate hyperedge for each legal directed transfer penalizes a walk
// crossing cells, without coupling two unrelated neighbors of a hub.
fn hypergraph(tt: &ZeroCopyTimetable<'_>) -> Hypergraph {
    let weights = edge_weights(tt);
    let node_weights = (0..tt.route_transport_ranges().len()).map(|r| {
        let range=tt.route_transport_ranges()[r];
        (tt.stops_on(RouteIdx(r as u32)).len() as u64 * u64::from(range.to-range.from)).max(1)
    }).collect();
    let n=tt.coordinates().len();
    let mut board=vec![Vec::new();n];
    let mut alight=vec![Vec::new();n];
    for r in 0..tt.route_transport_ranges().len() {
        let stops=tt.stops_on(RouteIdx(r as u32));
        for (pos,stop) in stops.iter().enumerate() {
            let loc=stop.location().idx();
            if pos+1<stops.len() && stop.outbound() { board[loc].push(r); }
            if pos>0 && stop.inbound() { alight[loc].push(r); }
        }
    }
    let mut edges=BTreeMap::<Vec<usize>,i64>::new();
    let mut add=|mut pins:Vec<usize>, weight:i64| {
        pins.sort_unstable(); pins.dedup();
        if pins.len()>1 { *edges.entry(pins).or_default() += weight.max(1); }
    };
    for loc in 0..n {
        let own=tt.routes_at(LocationIdx(loc as u32)).iter().map(|r|r.idx()).collect();
        add(own,weights[loc]);
        if alight[loc].is_empty() { continue; }
        for fp in tt.footpaths_from(LocationIdx(loc as u32)) {
            let to=fp.target().idx();
            if to==loc || board[to].is_empty()
                || transfer_duration(tt,loc,to,fp.seconds()).is_none() { continue; }
            let mut pins=alight[loc].clone();
            pins.extend(&board[to]);
            // Keep each directed edge separate in the objective, merging
            // identical pin sets by addition. No transitive walk cliques.
            add(pins,weights[loc].min(weights[to]));
        }
    }
    Hypergraph{node_weights,edges:edges.into_iter().collect()}
}

fn kahypar_partitions(tt:&ZeroCopyTimetable<'_>, output:&Path)->Result<Vec<Vec<u8>>> {
    let graph=hypergraph(tt);
    let input=output.with_extension("hypergraph.json");
    let result=output.with_extension("partitions.json");
    let helper=std::env::var_os("MHYPRAPTOR_KAHYPAR_HELPER")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from("benchmarks/kahypar_partition.py"));
    let python=std::env::var_os("MHYPRAPTOR_PYTHON").unwrap_or_else(|| "python3".into());
    serde_json::to_writer(std::io::BufWriter::new(std::fs::File::create(&input)?),&graph)?;
    let status=std::process::Command::new(python).arg(helper).arg(&input).arg(&result)
        .status().context("launching KaHyPar partitioner")?;
    ensure!(status.success(),"KaHyPar partitioner failed: {status}");
    let levels:Vec<Vec<u8>>=serde_json::from_reader(std::io::BufReader::new(std::fs::File::open(&result)?))?;
    ensure!(!levels.is_empty() && levels.len()<=3,"invalid KaHyPar hierarchy");
    let n=graph.node_weights.len();
    for cells in &levels {
        ensure!(cells.len()==n && cells.iter().all(|&c|c<64),"invalid KaHyPar route assignments");
        let count=usize::from(*cells.iter().max().context("empty partition")?)+1;
        let mut present=vec![false;count];
        for &c in cells { present[usize::from(c)]=true; }
        ensure!(present.iter().all(|&p|p),"empty KaHyPar cell");
    }
    Ok(levels)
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
    let n=tt.coordinates().len();
    let mut board=vec![0u64;n];
    let mut alight=vec![0u64;n];
    for (r,&cell) in cells.iter().enumerate() {
        let stops=tt.stops_on(RouteIdx(r as u32));
        for (pos,stop) in stops.iter().enumerate() {
            let loc=stop.location().idx();
            if pos+1<stops.len() && stop.outbound() {board[loc] |= 1u64<<cell;}
            if pos>0 && stop.inbound() {alight[loc] |= 1u64<<cell;}
        }
    }
    let cross=|a:u64,b:u64| a!=0 && b!=0 && (a|b).count_ones()>1;
    let mut cut=vec![false;n];
    for loc in 0..n {
        if cross(alight[loc],board[loc]) && transfer_duration(tt,loc,loc,0).is_some() {
            cut[loc]=true;
        }
        if alight[loc]==0 {continue;}
        for fp in tt.footpaths_from(LocationIdx(loc as u32)) {
            let to=fp.target().idx();
            if cross(alight[loc],board[to]) && transfer_duration(tt,loc,to,fp.seconds()).is_some() {
                cut[loc]=true; cut[to]=true;
            }
        }
    }
    cut.iter().enumerate().filter_map(|(s,&yes)|yes.then_some(s)).collect()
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

// Every UTC departure day with the same sequence of service-day bitsets
// has identical feasible journeys up to MAX_PROFILE_DURATION after shifting
// by whole days. Include preceding service days for overnight events and
// following days for multi-day journeys. Compare full vectors, not hashes.
fn representative_days(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork)->Vec<bool> {
    let days=tt.header().day_count as usize;
    let transports:Vec<TransportIdx>=net.routes.iter().flat_map(|&r| {
        let range=tt.route_transport_ranges()[r];
        (range.from..range.to).map(TransportIdx)
    }).collect();
    let back=transports.iter().filter_map(|&t| {
        Some((i64::from(tt.transport_first_dep_offset()[t.idx()].seconds())
            +i64::from(tt.events_for_transport(t)?.last()?.seconds())).div_euclid(DAY) as usize)
    }).max().unwrap_or(0);
    let mut ids=Vec::with_capacity(days);
    let zero=vec![0u64;transports.len().div_ceil(64)];
    let mut intern=HashMap::from([(zero.clone(),0usize)]);
    for day in 0..days {
        let mut bits=zero.clone();
        for (i,&t) in transports.iter().enumerate() {
            if tt.is_transport_active(t,DayIdx(day as u16)) {bits[i/64] |= 1u64<<(i%64);}
        }
        let next=intern.len();
        ids.push(*intern.entry(bits).or_insert(next));
    }
    let mut representatives=vec![false;days+back];
    let mut seen=HashSet::new();
    for day in (0..representatives.len()).rev() {
        let signature:Vec<_>=(-(back as i64)..=MAX_PROFILE_DURATION/DAY)
            .map(|offset|usize::try_from(day as i64+offset).ok()
                .and_then(|d|ids.get(d)).copied().unwrap_or(0)).collect();
        if seen.insert(signature) { representatives[day]=true; }
    }
    representatives
}

// All service-active departures on representative days, including exact
// seconds and overnight offsets. Sweeping latest-first reuses the round labels of later departures.
fn anchors(tt: &ZeroCopyTimetable<'_>, net: &CellNetwork, source: usize, days: &[bool], deadline: Instant) -> Option<Vec<i64>> {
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
                        let actual=event+i64::from(day)*DAY;
                        let utc_day=(actual-base).div_euclid(DAY);
                        if usize::try_from(utc_day).ok().and_then(|d|days.get(d)).copied().unwrap_or(false) {
                            times.push(actual);
                        }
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
// Optimistic schedule-independent reachability, with the same boarding
// and transfer permissions as the profile scanner. An unreachable boundary
// must not keep the one-to-many destination bound at infinity forever.
// Each round explores all possible rides from the newly reachable stops.
fn possible_targets(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork,source:usize)->Vec<usize> {
    let n=net.stops.len();
    let mut ready=vec![false;n];
    let mut arrived=vec![false;n];
    let mut frontier=vec![net.local[source]];
    ready[net.local[source]]=true;
    for _ in 0..BOARDINGS {
        if frontier.is_empty(){break;}
        let mut marked=vec![false;n];
        let mut routes=Vec::new();
        for &loc in &frontier {
            marked[loc]=true;
            routes.extend(tt.routes_at(LocationIdx(net.stops[loc] as u32)).iter()
                .map(|r|r.idx()).filter(|&r|net.allowed[r]));
        }
        routes.sort_unstable();routes.dedup();
        let mut fresh=Vec::new();
        for r in routes {
            let stops=tt.stops_on(RouteIdx(r as u32));
            let mut aboard=false;
            for (pos,stop) in stops.iter().enumerate() {
                let loc=net.local[stop.location().idx()];
                if aboard && stop.inbound() && !arrived[loc] {
                    arrived[loc]=true;fresh.push(loc);
                }
                if pos+1<stops.len() && stop.outbound() && marked[loc] {aboard=true;}
            }
        }
        frontier.clear();
        for loc in fresh {
            let from=net.stops[loc];
            let mut relax=|to:usize,walk:u32| {
                let dest=net.local[to];
                if dest!=usize::MAX && !ready[dest] && transfer_duration(tt,from,to,walk).is_some() {
                    ready[dest]=true;frontier.push(dest);
                }
            };
            relax(from,0);
            for fp in tt.footpaths_from(LocationIdx(from as u32)) {relax(fp.target().idx(),fp.seconds());}
        }
    }
    net.sources.iter().filter(|&&s|s!=source && arrived[net.local[s]])
        .map(|&s|net.local[s]).collect()
}

fn profile_source(
    tt: &ZeroCopyTimetable<'_>, transports: &TransportIndex, net: &CellNetwork,
    source: usize, days: &[bool], horizon: i64, deadline: Instant, retained: &mut [bool],
    retained_count: &mut usize, anchor_count: &mut u64,
) -> bool {
    if Instant::now() >= deadline {return false;}
    let targets=possible_targets(tt,net,source);
    if targets.is_empty(){return true;}
    let Some(times) = anchors(tt, net, source, days, deadline) else { return false; };
    let n = net.stops.len();
    let mut ready = vec![vec![Label::default(); n]; BOARDINGS+1];
    let mut arrival = vec![vec![NEVER; n]; BOARDINGS+1];
    let mut marked = vec![false; n];
    let mut scan_routes = Vec::new();
    let mut stats = RaptorStats::default();
    // Reuse dense arrival scratch space; do not allocate a hash table per round.
    let mut improved=vec![Label::default();n];
    let mut touched=Vec::new();
    let mut remaining=Vec::with_capacity(targets.len());
    for anchor in times {
        if Instant::now() >= deadline { return false; }
        *anchor_count += 1;
        let anchor_horizon=horizon.min(anchor.saturating_add(MAX_PROFILE_DURATION));
        let src = net.local[source];
        ready[0][src] = Label { time: anchor, path: None };
        arrival[0][src] = anchor;
        let mut changed = vec![src];
        remaining.clear();remaining.extend_from_slice(&targets);
        for k in 1..=BOARDINGS {
            if changed.is_empty() { break; }
            if Instant::now() >= deadline { return false; }
            // Appendix B destination bound: all destinations already have
            // a witness using fewer boardings. A later arrival cannot
            // improve any of those Pareto objectives. Unreachable targets
            // retain the ordinary horizon.
            let earliest=changed.iter().map(|&loc|ready[k-1][loc].time).min().unwrap_or(NEVER);
            // Remove already-dominated destinations for this anchor only.
            // All future rides and transfers have nonnegative durations.
            remaining.retain(|&loc|(0..k).map(|j|arrival[j][loc]).min().unwrap_or(NEVER)>earliest);
            if remaining.is_empty(){break;}
            let bound=remaining.iter().map(|&loc| (0..k).map(|j|arrival[j][loc]).min().unwrap_or(NEVER))
                .max().unwrap_or(NEVER).min(anchor_horizon);
            changed.retain(|&loc|ready[k-1][loc].time<=bound);
            if changed.is_empty() {break;}
            for &s in &changed {
                marked[s] = true;
                scan_routes.extend(tt.routes_at(LocationIdx(net.stops[s] as u32)).iter()
                    .map(|r| r.idx()).filter(|&r| net.allowed[r]));
            }
            scan_routes.sort_unstable();
            scan_routes.dedup();
            // Keep best physical arrival at each stop in this round, before
            // applying any same-platform or inter-platform transfer minima.
            debug_assert!(touched.is_empty());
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
                                if time <= bound && (0..=k).all(|j| time < arrival[j][loc])
                                    && time < improved[loc].time {
                                    if improved[loc].time==NEVER {touched.push(loc);}
                                    improved[loc]=Label { time, path: Some(Arc::clone(path)) };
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
                        let Some(selected) = chain.select(tt,pos*2,previous.time,false,bound,0,&mut stats) else { continue; };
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
            // Stable tie handling, sparse reset of just the improved stops.
            touched.sort_unstable();
            for loc in touched.drain(..) {
                let label=std::mem::take(&mut improved[loc]);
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
        let days=representative_days(tt,&net);
        eprintln!("mhypraptor calendar representative_days={}/{} routes={}",days.iter().filter(|&&x|x).count(),days.len(),net.routes.len());
        // Independent source profiles can be distributed across the same
        // Rayon pool, including the previously single-threaded global fill.
        // Batch to bound memory and stop early on a saturated union.
        let batch_size=rayon::current_num_threads().max(1)*2;
        for batch in net.sources.chunks(batch_size) {
            if Instant::now()>=deadline {complete=false;break;}
            let results:Vec<_>=batch.par_iter().map(|&source| {
                let mut mask=vec![false;net.allowed.len()];
                let mut found=0;
                let mut anchors=0;
                let done=profile_source(tt,transports,&net,source,&days,horizon,deadline,&mut mask,&mut found,&mut anchors);
                (done,retained_routes(&net.routes,&mask,true),anchors)
            }).collect();
            for (done,routes,anchors) in results {
                anchor_count+=anchors;
                sources_completed+=usize::from(done);
                complete &= done;
                for r in routes {
                    let r=r as usize;
                    if !retained[r]{retained[r]=true;count+=1;}
                }
            }
            if count==net.routes.len(){complete=true;break;}
            if !complete{break;}
        }
    }
    let routes = retained_routes(&net.routes, &retained, complete);
    Fill { routes, complete, cutstops: net.sources.len(), sources_completed, witnessed_routes:count, anchors: anchor_count }
}

pub fn build_for_timetable(timetable: &Path, output: &Path) -> Result<()> {
    let mapped = super::timetable_mmap::MappedTimetable::open(timetable)?;
    let tt = mapped.view()?;
    let topology = super::routing_index::load(timetable,&tt)?;
    let transports = topology.transport_index();
    let route_count=tt.route_transport_ranges().len();
    ensure!(route_count>0,"no routes to partition");
    let mut partitions=Vec::new();
    for cells in kahypar_partitions(&tt,output)? {
        let count=usize::from(*cells.iter().max().unwrap())+1;
        let mut groups=vec![Vec::new();count];
        for (r,&c) in cells.iter().enumerate() {groups[usize::from(c)].push(r);}
        let cuts=cutstops(&tt,&cells);
        eprintln!("mhypraptor KaHyPar partition cells={} cutstops={} route_counts={:?}",
            count,cuts.len(),groups.iter().map(Vec::len).collect::<Vec<_>>());
        partitions.push((cells,groups,cuts));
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
    let total_budget = setting("MHYPRAPTOR_FILL_BUDGET_SECONDS",10_800)?;
    let cell_budget = setting("MHYPRAPTOR_CELL_BUDGET_SECONDS",1800)?;
    let root_budget = setting("MHYPRAPTOR_ROOT_BUDGET_SECONDS",1200)?;
    let deadline = Instant::now()+Duration::from_secs(total_budget);
    let local_deadline=deadline-Duration::from_secs(root_budget.min(total_budget/3));
    let workers=setting("MHYPRAPTOR_FILL_WORKERS",std::thread::available_parallelism().map_or(4,|n|n.get().min(8)) as u64)?;
    let pool = rayon::ThreadPoolBuilder::new().num_threads(usize::try_from(workers)?).build()?;
    // Finish leaf covers first. Parent bridge sets are unusable until the
    // global cover is complete; don't exhaust the budget computing them.
    let leaf_index=partitions.len()-1;
    let compute_level=|l:usize,until:Instant| {
        let (cells,groups,cuts)=&partitions[l];
        let targets=if l+1<partitions.len(){&partitions[l+1].2}else{cuts};
        let fill:Vec<Fill>=pool.install(||groups.par_iter().enumerate().map(|(cell,routes)|{
            let start=Instant::now();
            let f=compute_fill(&tt,&transports,routes.clone(),targets,horizon,
                until.min(start+Duration::from_secs(cell_budget)));
            eprintln!("mhypraptor fill level={} cell={} complete={} cutstops={} sources={} anchors={} witnessed={} routes={}/{} seconds={:.2}",
                l,cell,f.complete,f.cutstops,f.sources_completed,f.anchors,f.witnessed_routes,f.routes.len(),routes.len(),start.elapsed().as_secs_f64());
            f
        }).collect());
        Level{cells:cells.clone(),cell_count:groups.len(),fill}
    };
    let leaf=compute_level(leaf_index,local_deadline);
    let start=Instant::now();
    let root=pool.install(||compute_fill(&tt,&transports,(0..route_count).collect(),&partitions[0].2,horizon,
        deadline.min(start+Duration::from_secs(root_budget))));
    eprintln!("mhypraptor root complete={} cutstops={} sources={} anchors={} witnessed={} routes={}/{} seconds={:.2}",
        root.complete,root.cutstops,root.sources_completed,root.anchors,root.witnessed_routes,root.routes.len(),route_count,start.elapsed().as_secs_f64());
    let mut levels=Vec::new();
    for l in 0..leaf_index {
        if root.complete {
            levels.push(compute_level(l,deadline));
        } else {
            let (cells,groups,_)=&partitions[l];
            // Uncomputed parent sets are explicitly conservative, not zero
            // route covers. Leaf-local cover remains independently usable.
            let fill=groups.iter().map(|routes|Fill{
                routes:routes.iter().map(|&r|r as u32).collect(),
                complete:false,cutstops:0,sources_completed:0,witnessed_routes:0,anchors:0,
            }).collect();
            levels.push(Level{cells:cells.clone(),cell_count:groups.len(),fill});
        }
    }
    levels.push(leaf);
    let idx=Index {version:VERSION,timetable_digest:fingerprint(timetable)?,levels,root};
    // Reject invalid producer output here, before publishing a sidecar or starting queries.
    idx.validate(route_count).context("validating generated MhypRAPTOR fill-in")?;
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

// A tiny reduction is unlikely to repay the extra branch in the scan loop.
// This is an experimental policy, not a guarantee of wall-clock speedup.
fn useful_mask(mask:Vec<bool>)->Option<Vec<bool>> {
    let excluded=mask.iter().filter(|&&keep|!keep).count();
    (excluded>0 && excluded.saturating_mul(20)>=mask.len()).then_some(mask)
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

    pub(crate) fn mask(&self,tt:&ZeroCopyTimetable<'_>,q:&Query)->Option<Vec<bool>> {
        let n=tt.route_transport_ranges().len();
        // A fill-in found using unrestricted modes cannot substitute for a
        // mode-restricted Pareto profile. Keep full search for those queries.
        if q.allowed_modes!=u16::MAX || q.max_boardings>BOARDINGS || i64::from(q.max_duration_seconds)>MAX_PROFILE_DURATION { return None; }
        let leaf=self.levels.last().expect("validated hierarchy");
        // A saturated index must use the ordinary scanner with no per-route mask.
        if leaf.fill.iter().map(|f|f.routes.len()).sum::<usize>()==n
            && (!self.root.complete || self.root.routes.len()==n) {return None;}
        let src=endpoint_cells(tt,leaf,&q.access);
        let dst=endpoint_cells(tt,leaf,&q.egress);
        if src==0 || dst==0 { return None; }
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
        if !self.root.complete { return useful_mask(local); }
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
            useful_mask(hierarchical)
        } else { useful_mask(local) }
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
    fn saturated_or_tiny_masks_use_unrestricted_search() {
        assert!(useful_mask(vec![true;100]).is_none());
        let mut m=vec![true;100];m[0]=false;
        assert!(useful_mask(m.clone()).is_none());
        m[..5].fill(false);
        assert_eq!(useful_mask(m.clone()),Some(m));
    }
    #[test]
    fn geographically_ordered_timeout_fill_is_canonical() {
        let cell = vec![4,1,3];
        let seen = vec![false,true,false,false,true];
        assert_eq!(retained_routes(&cell,&seen,false),vec![1,3,4]);
        assert_eq!(retained_routes(&cell,&seen,true),vec![1,4]);
        let f=|routes,complete| Fill{routes,complete,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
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
        let f=|routes,complete| Fill{routes,complete,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let idx=Index{version:VERSION,timetable_digest:String::new(),root:f(vec![0],false),
            levels:vec![Level{cells:vec![0,0],cell_count:1,fill:vec![f(vec![0,1],false)]}]};
        assert!(idx.validate(2).is_err());
    }
    #[test]
    fn incomplete_cell_cannot_drop_routes() {
        let f=|routes,complete| Fill{routes,complete,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let mut idx=Index{version:VERSION,timetable_digest:String::new(),root:f(vec![0,1,2],false),
            levels:vec![Level{cells:vec![0,1,1],cell_count:2,fill:vec![f(vec![0],true),f(vec![1],false)]}]};
        assert!(idx.validate(3).is_err());
        idx.levels[0].fill[1].routes.push(2);
        assert!(idx.validate(3).is_ok());
    }
}
