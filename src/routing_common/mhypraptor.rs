//! Flat cell-local HypRAPTOR fill-in (Delling et al., ATMOS 2017, section 4).
//! Preserve original route/trip IDs; group individual witnessed trips by
//! retained stop sequence and map dense event-major columns for inactive cells.
//! One-to-many latest-first profiles are bounded in wall time; incomplete
//! cells retain ALL their routes. KaHyPar runs only during preprocessing.
use super::nigiri_raptor::transfer_duration;
use super::raptor_query::{Query, RaptorStats, WalkingEndpoint, transport_event_second};
use super::timetable::{LocationIdx, RouteIdx, TransportIdx, ZeroCopyTimetable};
use super::routing_index::{IndexArray, Section, read_slice, write_slice};
use bytemuck::{Pod, Zeroable};
use memmap2::{Mmap, MmapOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use super::transport_index::{SelectedTransport, TransportChain, TransportIndex};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, BTreeMap, BTreeSet, HashSet};
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const VERSION: u32 = 7;
const DAY: i64 = 86_400;
const MAX_PROFILE_DURATION: i64 = 5 * DAY;
// The benchmark CLI RouterSettings already limits queries to five boardings.
// Wider queries must fall back to unrestricted routing (see Index::mask).
const BOARDINGS: usize = 5;
const FILL_BOARDINGS: usize = BOARDINGS - 2;
const NEVER: i64 = i64::MAX;

#[derive(Serialize, Deserialize, Debug)]
struct Fill {
    routes: Vec<u32>,
    events: Vec<RouteEvents>,
    complete: bool,
    cutstops: usize,
    sources_completed: usize,
    // Real witnesses collected before a timeout, not the fallback route count.
    witnessed_routes: usize,
    anchors: u64,
}

#[derive(Serialize, Deserialize, Debug)]
struct RouteEvents {
    route: u32,
    groups: Vec<TripGroup>,
}
#[derive(Serialize, Deserialize, Debug)]
struct TripGroup {
    positions: Vec<u32>,
    transports: Vec<u32>,
}
type Witnesses = BTreeMap<usize, BTreeMap<u32, BTreeSet<u32>>>;

fn group_witnesses(route:usize, trips:BTreeMap<u32,BTreeSet<u32>>)->RouteEvents {
    let mut groups=BTreeMap::<Vec<u32>,Vec<u32>>::new();
    for (t,positions) in trips { groups.entry(positions.into_iter().collect()).or_default().push(t); }
    RouteEvents{route:route as u32, groups:groups.into_iter().map(|(positions,transports)|TripGroup{positions,transports}).collect()}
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
    #[serde(skip)]
    sparse: Arc<Vec<Option<SparseRoute>>>,
    #[serde(skip)]
    endpoint_masks: Vec<u64>,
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

// One vertex per route and directed footpath; one hyperedge per stop.
// A footpath vertex is incident to both endpoint edges, not a merged
// hyperedge containing all routes on both sides.
fn hypergraph(tt: &ZeroCopyTimetable<'_>) -> Hypergraph {
    let instances=route_instances(tt);
    let weights = edge_weights(tt,&instances);
    let mut node_weights: Vec<u64> = (0..tt.route_transport_ranges().len()).map(|r| {
        (tt.stops_on(RouteIdx(r as u32)).len() as u64 * instances[r]).max(1)
    }).collect();
    let n=tt.coordinates().len();
    let mut pins:Vec<Vec<usize>>=(0..n).map(|s|tt.routes_at(LocationIdx(s as u32)).iter().map(|r|r.idx()).collect()).collect();
    for loc in 0..n {
        if pins[loc].is_empty() {continue;}
        for fp in tt.footpaths_from(LocationIdx(loc as u32)) {
            let to=fp.target().idx();
            if to==loc || tt.routes_at(LocationIdx(to as u32)).is_empty()
                || transfer_duration(tt,loc,to,fp.seconds()).is_none() {continue;}
            let v=node_weights.len();
            node_weights.push(1); // KaHyPar requires positive weights.
            pins[loc].push(v);
            pins[to].push(v);
        }
    }
    let mut edges=BTreeMap::<Vec<usize>,i64>::new();
    for (s,mut edge) in pins.into_iter().enumerate() {
        edge.sort_unstable();edge.dedup();
        if edge.len()>1 {*edges.entry(edge).or_default()+=weights[s];}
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
    let mut levels:Vec<Vec<u8>>=serde_json::from_reader(std::io::BufReader::new(std::fs::File::open(&result)?))?;
    ensure!(!levels.is_empty() && levels.len()<=3,"invalid KaHyPar hierarchy");
    let n=graph.node_weights.len();
    ensure!(levels.len()==1,"flat HypRAPTOR requires exactly one partition level");
    for cells in &mut levels {
        ensure!(cells.len()==n && cells.iter().all(|&c|c<64),"invalid KaHyPar vertex assignments");
        let vertex_cells=cells.iter().copied().collect::<BTreeSet<_>>().len();
        cells.truncate(tt.route_transport_ranges().len());
        let ids:BTreeSet<_>=cells.iter().copied().collect();
        let remap:BTreeMap<_,_>=ids.into_iter().enumerate().map(|(i,c)|(c,i as u8)).collect();
        for c in cells.iter_mut(){*c=remap[c];}
        let count=usize::from(*cells.iter().max().context("empty partition")?)+1;
        ensure!(count>=2 && count==vertex_cells,"KaHyPar produced a footpath-only cell: transit cells={count}, vertex cells={vertex_cells}");
        let mut present=vec![false;count];
        for &c in cells.iter() { present[usize::from(c)]=true; }
        ensure!(present.iter().all(|&p|p),"empty KaHyPar cell");
        eprintln!("HypRAPTOR actual transit cells={count}, hypergraph vertices={}",graph.node_weights.len());
    }
    Ok(levels)
}

fn route_instances(tt:&ZeroCopyTimetable<'_>)->Vec<u64> {
    let counts:Vec<u64>=tt.bitfields().iter().map(|cal|
        (0..tt.header().day_count as usize).filter(|&d|cal.test(d)).count() as u64).collect();
    tt.route_transport_ranges().iter().map(|r| (r.from..r.to).map(|t|
        counts[tt.transport_traffic_days()[t as usize].idx()]).sum()).collect()
}
fn edge_weights(tt: &ZeroCopyTimetable<'_>, instances:&[u64]) -> Vec<i64> {
    let mut events=vec![0u64;tt.coordinates().len()];
    for (r,&count) in instances.iter().enumerate() {
        for stop in tt.stops_on(RouteIdx(r as u32)) { events[stop.location().idx()]+=count; }
    }
    events.into_iter().map(|n|((n.max(2) as f64).ln()*100.0).round() as i64).collect()
}

// Every boarding/alighting stop of a cross-cell transfer is a boundary.
// Include both ends of directed walks so a replacement subjourney can begin
// at the actual boarding stop and end at the actual alighting stop. Walks
// between the segments remain in the real query, including GTFS minima and
// prohibitions. This avoids changing transfer context at a cutstop.
fn cross_members(a:u64,b:u64)->u64 {
    if b==0 {0} else if b.count_ones()>1 {a} else {a & !b}
}
fn cutstops(tt: &ZeroCopyTimetable<'_>, cells: &[u8]) -> Vec<u64> {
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
    // Include only cell memberships involved in an actual cross-cell transfer.
    let mut cut=vec![0u64;n];
    for loc in 0..n {
        if transfer_duration(tt,loc,loc,0).is_some() {
            cut[loc] |= cross_members(alight[loc],board[loc]) | cross_members(board[loc],alight[loc]);
        }
        if alight[loc]==0 {continue;}
        for fp in tt.footpaths_from(LocationIdx(loc as u32)) {
            let to=fp.target().idx();
            if transfer_duration(tt,loc,to,fp.seconds()).is_some() {
                cut[loc] |= cross_members(alight[loc],board[to]);
                cut[to] |= cross_members(board[to],alight[loc]);
            }
        }
    }
    cut
}

#[derive(Clone,Copy,Default)]
struct Ride { route:u32, transport:u32, board:u32, alight:u32 }
#[derive(Clone,Copy,Default)]
struct PathWitness { rides:[Ride;BOARDINGS], len:usize }
impl PathWitness {
    fn append(mut self, ride:Ride)->Self {
        debug_assert!(self.len<BOARDINGS);
        self.rides[self.len]=ride; self.len+=1; self
    }
}
#[derive(Clone,Copy)]
struct Label { time:i64, path:PathWitness }
impl Default for Label {
    fn default()->Self { Self { time:NEVER, path:PathWitness::default() } }
}
fn retain_path(path:&PathWitness, retained:&mut [bool], count:&mut usize, witnesses:&mut Witnesses) {
    for p in &path.rides[..path.len] {
        let route=p.route as usize;
        if !retained[route] { retained[route]=true; *count+=1; }
        let positions=witnesses.entry(route).or_default().entry(p.transport).or_default();
        positions.insert(p.board);positions.insert(p.alight);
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
    stop_routes: Vec<Vec<usize>>,
    transfers: Vec<Vec<(usize,u32)>>,
    active_days: HashMap<usize,Vec<usize>>,
}

impl CellNetwork {
    fn new(tt: &ZeroCopyTimetable<'_>, routes: Vec<usize>, cuts: &[u64], cell: usize) -> Self {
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
        let sources: Vec<_> = stops.iter().copied().filter(|&s| cuts[s] & (1u64<<cell) != 0).collect();
        let mut boundary = vec![false; stops.len()];
        for &s in &sources { boundary[local[s]] = true; }
        let stop_routes = stops.iter().map(|&s| tt.routes_at(LocationIdx(s as u32)).iter()
            .map(|r| r.idx()).filter(|&r| allowed[r]).collect()).collect();
        let transfers = stops.iter().map(|&s| {
            std::iter::once((s,0)).chain(tt.footpaths_from(LocationIdx(s as u32)).iter()
                .map(|fp| (fp.target().idx(),fp.seconds())))
                .filter_map(|(to,walk)| {
                    let dest=local[to];
                    if dest == usize::MAX { return None; }
                    transfer_duration(tt,s,to,walk).map(|duration|(dest,duration))
                }).collect()
        }).collect();
        let mut active_days = HashMap::new();
        for &r in &routes {
            let range=tt.route_transport_ranges()[r];
            for t in range.from..range.to {
                let calendar=tt.transport_traffic_days()[t as usize].idx();
                active_days.entry(calendar).or_insert_with(|| (0..tt.header().day_count as usize)
                    .filter(|&d| tt.bitfields()[calendar].test(d)).collect());
            }
        }
        Self { routes, allowed, local, stops, boundary, sources, stop_routes, transfers, active_days }
    }
}

// Every UTC departure day with the same sequence of service-day bitsets
// has identical feasible journeys up to MAX_PROFILE_DURATION after shifting
// by whole days. Include preceding service days for overnight events and
// following days for multi-day journeys. Compare full vectors, not hashes.
fn representative_days(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork)->Vec<usize> {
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
    // One bit per distinct internal calendar, not per vehicle.
    let mut calendars:Vec<_>=net.active_days.keys().copied().collect();
    calendars.sort_unstable();
    let zero=vec![0u64;calendars.len().div_ceil(64)];
    let mut intern=HashMap::from([(zero.clone(),0usize)]);
    for day in 0..days {
        let mut bits=zero.clone();
        for (i,&cal) in calendars.iter().enumerate() {
            if tt.bitfields()[cal].test(day) {bits[i/64] |= 1u64<<(i%64);}
        }
        let next=intern.len();
        ids.push(*intern.entry(bits).or_insert(next));
    }
    let mut representatives=vec![0usize;days+back];
    let mut seen=HashMap::new();
    for day in (0..representatives.len()).rev() {
        let signature:Vec<_>=(-(back as i64)..=MAX_PROFILE_DURATION/DAY)
            .map(|offset|usize::try_from(day as i64+offset).ok()
                .and_then(|d|ids.get(d)).copied().unwrap_or(0)).collect();
        representatives[day]=*seen.entry(signature).or_insert(day);
    }
    representatives
}

// Enumerate actual internal boarding events on representative UTC days.
// External arrivals between consecutive internal departures have identical
// first-ride options. Sweeping the internal departures is a conservative
// superset of external-arrival profiles and avoids expanding the many incoming
// footpaths/trips. A trip on an equivalent day is represented by its original
// transport ID, not by a new calendar or sampled service.
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
struct BoardingEvent {
    time:i64, route:RouteIdx, transport:TransportIdx, pos:usize, start_day:usize,
}
fn anchors(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork,source:usize,days:&[usize],deadline:Instant)->Option<Vec<BoardingEvent>> {
    let mut events=Vec::new();
    let base=i64::from(tt.header().first_utc_day)*DAY;
    for &r in &net.stop_routes[net.local[source]] {
        let route=RouteIdx(r as u32);
        let stops=tt.stops_on(route);
        let range=tt.route_transport_ranges()[r];
        for (pos,stop) in stops.iter().enumerate() {
            if pos+1==stops.len() || stop.location().idx()!=source || !stop.outbound() {continue;}
            for t in range.from..range.to {
                if Instant::now()>=deadline {return None;}
                let transport=TransportIdx(t);
                let event=transport_event_second(tt,route,transport,pos,false,base)?;
                let calendar=tt.transport_traffic_days()[transport.idx()].idx();
                for &start_day in &net.active_days[&calendar] {
                    let time=event+start_day as i64*DAY;
                    let utc_day=(time-base).div_euclid(DAY);
                    if let Ok(day)=usize::try_from(utc_day) {
                        if days.get(day)==Some(&day) {
                            events.push(BoardingEvent{time,route,transport,pos,start_day});
                        }
                    }
                }
            }
        }
    }
    events.sort_unstable_by_key(|e|(std::cmp::Reverse(e.time),e.route.0,e.transport.0,e.pos,e.start_day));
    events.dedup();
    Some(events)
}

// One-to-many rRAPTOR, using the existing compressed FIFO chains and
// service calendars. Each physical arrival and transfer-ready label has an
// immutable route witness. The earlier anchor can reuse a later anchor's
// labels because waiting at the source is permitted. A boundary improvement
// at no more boardings adds its witness to the fill-in. No destination
// heuristic, sampled day, or response-quality filter within the supported query duration.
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
    for _ in 0..FILL_BOARDINGS {
        if frontier.is_empty(){break;}
        let mut marked=vec![false;n];
        let mut routes=Vec::new();
        for &loc in &frontier {
            marked[loc]=true;
            routes.extend_from_slice(&net.stop_routes[loc]);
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
            for &(dest,_) in &net.transfers[loc] {
                if !ready[dest] { ready[dest]=true;frontier.push(dest); }
            }
        }
    }
    net.sources.iter().filter(|&&s|s!=source && arrived[net.local[s]])
        .map(|&s|net.local[s]).collect()
}

fn profile_source(
    tt: &ZeroCopyTimetable<'_>, transports: &TransportIndex, net: &CellNetwork,
    source: usize, days: &[usize], horizon: i64, deadline: Instant, retained: &mut [bool],
    retained_count: &mut usize, anchor_count: &mut u64, witnesses:&mut Witnesses,
) -> bool {
    if Instant::now() >= deadline {return false;}
    let Some(times) = anchors(tt, net, source, days, deadline) else { return false; };
    if times.is_empty(){return true;}
    let targets=possible_targets(tt,net,source);
    if targets.is_empty(){return true;}
    let n = net.stops.len();
    let mut ready = vec![vec![Label::default(); n]; FILL_BOARDINGS+1];
    let mut arrival = vec![vec![NEVER; n]; FILL_BOARDINGS+1];
    let mut marked = vec![false; n];
    let mut scan_routes = Vec::new();
    let mut stats = RaptorStats::default();
    // Reuse dense arrival scratch space; do not allocate a hash table per round.
    let mut improved=vec![Label::default();n];
    let mut touched=Vec::new();
    let mut remaining=Vec::with_capacity(targets.len());
    let mut changed=Vec::new();
    // All simultaneous departures must enter the first round together.
    // Later departure labels have already been propagated by rRAPTOR.
    for departures in times.chunk_by(|a,b|a.time==b.time) {
        if Instant::now() >= deadline { return false; }
        let anchor=departures[0].time;
        *anchor_count += 1;
        let anchor_horizon=horizon.min(anchor.saturating_add(MAX_PROFILE_DURATION));
        let src = net.local[source];
        ready[0][src] = Label { time: anchor, path: PathWitness::default() };
        arrival[0][src] = anchor;
        changed.clear(); changed.push(src);
        remaining.clear();remaining.extend_from_slice(&targets);
        for k in 1..=FILL_BOARDINGS {
            if changed.is_empty() { break; }
            if Instant::now() >= deadline { return false; }
            // Appendix B destination bound: all destinations already have
            // a witness using fewer boardings. A later arrival cannot
            // improve any of those Pareto objectives. Unreachable targets
            // retain the ordinary horizon.
            let bound=if k==1 {
                // No all-target scan and no FIFO search for first-round
                // boarding: only departures at this exact anchor are new.
                anchor_horizon
            } else {
                let earliest=changed.iter().map(|&loc|ready[k-1][loc].time).min().unwrap_or(NEVER);
                remaining.retain(|&loc|(0..k).map(|j|arrival[j][loc]).min().unwrap_or(NEVER)>earliest);
                if remaining.is_empty(){break;}
                remaining.iter().map(|&loc|(0..k).map(|j|arrival[j][loc]).min().unwrap_or(NEVER))
                    .max().unwrap_or(NEVER).min(anchor_horizon)
            };
            debug_assert!(touched.is_empty());
            if k==1 {
                for e in departures {
                    let stops=tt.stops_on(e.route);
                    let midnight=(i64::from(tt.header().first_utc_day)+e.start_day as i64)*DAY;
                    for (pos,stop) in stops.iter().enumerate().skip(e.pos+1) {
                        if !stop.inbound(){continue;}
                        let loc=net.local[stop.location().idx()];
                        let Some(time)=transport_event_second(tt,e.route,e.transport,pos,true,midnight) else{return false;};
                        if time>bound || time>=arrival[0][loc] || time>=arrival[1][loc] || time>=improved[loc].time {continue;}
                        if improved[loc].time==NEVER {touched.push(loc);}
                        improved[loc]=Label{time,path:PathWitness::default().append(Ride{
                            route:e.route.0,transport:e.transport.0,board:e.pos as u32,alight:pos as u32
                        })};
                    }
                }
                changed.clear();
            } else {
                changed.retain(|&loc|ready[k-1][loc].time<=bound);
                if changed.is_empty(){break;}
                for &loc in &changed {
                    marked[loc]=true;
                    scan_routes.extend_from_slice(&net.stop_routes[loc]);
                }
                scan_routes.sort_unstable();scan_routes.dedup();
                for (i,&r) in scan_routes.iter().enumerate() {
                    if i%128==0 && Instant::now()>=deadline{return false;}
                    let route=RouteIdx(r as u32);
                    let stops=tt.stops_on(route);
                    for chain in transports.chains(route) {
                        let mut onboard:Option<(SelectedTransport,u32,PathWitness)>=None;
                        for (pos,stop) in stops.iter().enumerate() {
                            let loc=net.local[stop.location().idx()];
                            if pos>0 && stop.inbound() {
                                if let Some((selected,board,previous))=&onboard {
                                    let midnight=(i64::from(tt.header().first_utc_day)+selected.start_day as i64)*DAY;
                                    let Some(time)=transport_event_second(tt,route,selected.transport,pos,true,midnight) else{return false;};
                                    if time<=bound && (0..=k).all(|j|time<arrival[j][loc]) && time<improved[loc].time {
                                        if improved[loc].time==NEVER{touched.push(loc);}
                                        improved[loc]=Label{time,path:(*previous).append(Ride{route:r as u32,transport:selected.transport.0,board:*board,alight:pos as u32})};
                                    }
                                }
                            }
                            if !marked[loc] || !stop.outbound() || pos+1==stops.len(){continue;}
                            let previous=&ready[k-1][loc];
                            if previous.time==NEVER{continue;}
                            if let Some((on,_,_))=&onboard {
                                let midnight=(i64::from(tt.header().first_utc_day)+on.start_day as i64)*DAY;
                                let Some(dep)=transport_event_second(tt,route,on.transport,pos,false,midnight) else{return false;};
                                if dep<=previous.time{continue;}
                            }
                            let Some(selected)=chain.select(tt,pos*2,previous.time,false,bound,0,&mut stats) else{continue;};
                            onboard=Some((selected,pos as u32,previous.path));
                        }
                    }
                }
                for loc in changed.drain(..){marked[loc]=false;}
                scan_routes.clear();
            }
            // All arrivals were computed from the immutable previous round.
            // Relax directed footpaths with the exact online transfer rules.
            // Stable tie handling, sparse reset of just the improved stops.
            touched.sort_unstable();
            for loc in touched.drain(..) {
                let label=std::mem::take(&mut improved[loc]);
                arrival[k][loc] = label.time;
                let path = &label.path;
                if net.boundary[loc] && net.stops[loc] != source {
                    retain_path(path,retained,retained_count,witnesses);
                }
                for &(local,duration) in &net.transfers[loc] {
                    let time=label.time.saturating_add(i64::from(duration));
                    if (0..=k).all(|j|time<ready[j][local].time) {
                        ready[k][local]=Label{time,path:*path};
                        changed.push(local);
                    }
                }
            }
            changed.sort_unstable();
            changed.dedup();
            // Route saturation does not imply event saturation.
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
    cuts: &[u64], cell: usize, horizon: i64, deadline: Instant,
) -> Fill {
    let net = CellNetwork::new(tt,routes,cuts,cell);
    let mut retained = vec![false; net.allowed.len()];
    let mut count = 0;
    let mut sources_completed = 0;
    let mut anchor_count = 0;
    let mut complete = true;
    let mut witnesses=Witnesses::new();
    // If the cell has at most one boundary, no positive-time transit
    // excursion can improve a same-stop zero-boarding path.
    if net.sources.len() > 1 {
        let days=representative_days(tt,&net);
        eprintln!("mhypraptor internal-departure sweep: representative_days={}/{} routes={}",days.iter().enumerate().filter(|(i,x)|*i==**x).count(),days.len(),net.routes.len());
        // Independent source profiles can be distributed across the same
        // Rayon pool, including the previously single-threaded global fill.
        // Batch to bound memory and stop early on a saturated union.
        let batch_size=rayon::current_num_threads().max(1)*2;
        let mut last_log=Instant::now();
        for batch in net.sources.chunks(batch_size) {
            if Instant::now()>=deadline {complete=false;break;}
            let results:Vec<_>=batch.par_iter().map(|&source| {
                let mut mask=vec![false;net.allowed.len()];
                let mut found=0;
                let mut anchors=0;
                let mut events=Witnesses::new();
                let done=profile_source(tt,transports,&net,source,&days,horizon,deadline,&mut mask,&mut found,&mut anchors,&mut events);
                (done,retained_routes(&net.routes,&mask,true),anchors,events)
            }).collect();
            for (done,routes,anchors,events) in results {
                for (r,trips) in events {
                    let dst=witnesses.entry(r).or_default();
                    for (t,positions) in trips { dst.entry(t).or_default().extend(positions); }
                }
                anchor_count+=anchors;
                sources_completed+=usize::from(done);
                complete &= done;
                for r in routes {
                    let r=r as usize;
                    if !retained[r]{retained[r]=true;count+=1;}
                }
            }
            if last_log.elapsed() >= Duration::from_secs(10) || !complete || sources_completed == net.sources.len() {
                last_log=Instant::now();
                eprintln!("HypRAPTOR fill progress: {sources_completed}/{} sources, {anchor_count} anchors, {count}/{} witnessed routes",net.sources.len(),net.routes.len());
            }
            if !complete{break;}
        }
    }
    let routes = retained_routes(&net.routes, &retained, complete);
    let events=if complete {witnesses.into_iter().map(|(route,trips)|group_witnesses(route,trips)).collect()}else{Vec::new()};
    Fill { routes, events, complete, cutstops: net.sources.len(), sources_completed, witnessed_routes:count, anchors: anchor_count }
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
        eprintln!("mhypraptor KaHyPar partition cells={} unique_cutstops={} route_counts={:?}",
            count,cuts.iter().filter(|&&m|m!=0).count(),groups.iter().map(Vec::len).collect::<Vec<_>>());
        eprintln!("HypRAPTOR cut memberships per cell={:?}",(0..count).map(|c|cuts.iter().filter(|&&m|m&(1u64<<c)!=0).count()).collect::<Vec<_>>());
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
    let total_budget = setting("MHYPRAPTOR_FILL_BUDGET_SECONDS",1_800)?;
    let deadline=Instant::now()+Duration::from_secs(total_budget);
    let workers=setting("MHYPRAPTOR_FILL_WORKERS",std::thread::available_parallelism().map_or(4,|n|n.get().min(8)) as u64)?;
    let pool=rayon::ThreadPoolBuilder::new().num_threads(usize::try_from(workers)?).build()?;
    let (cells,groups,cuts)=partitions.pop().context("missing flat partition")?;
    let mut order:Vec<_>=(0..groups.len()).collect();
    order.sort_by_key(|&c|std::cmp::Reverse(groups[c].len()));
    let mut fills:Vec<Option<Fill>>=(0..groups.len()).map(|_|None).collect();
    for c in order {
        let start=Instant::now();
        let f=pool.install(||compute_fill(&tt,&transports,groups[c].clone(),&cuts,c,horizon,deadline));
        eprintln!("HypRAPTOR cell={c} complete={} boundaries={} sources={} anchors={} witnessed={} routes={}/{} seconds={:.2}",
            f.complete,f.cutstops,f.sources_completed,f.anchors,f.witnessed_routes,f.routes.len(),groups[c].len(),start.elapsed().as_secs_f64());
        fills[c]=Some(f);
    }
    // Keep the old stats schema for comparison; no global profile is run.
    let root=Fill{routes:(0..route_count as u32).collect(),events:Vec::new(),complete:false,cutstops:0,sources_completed:0,witnessed_routes:0,anchors:0};
    let levels=vec![Level{cells,cell_count:groups.len(),fill:fills.into_iter().map(Option::unwrap).collect()}];
    let idx=Index{version:VERSION,timetable_digest:fingerprint(timetable)?,levels,root,sparse:Default::default(),endpoint_masks:Vec::new()};
    // Reject invalid producer output here, before publishing a sidecar or starting queries.
    idx.validate(route_count).context("validating generated MhypRAPTOR fill-in")?;
    let tmp=output.with_extension("building");
    let metadata=serde_json::to_vec(&idx)?;
    write_cr(output,&metadata,&idx,&tt,&transports)?;
    let verified=map_cr(output,&metadata,&idx,&tt).context("validate compressed fill-in")?;
    for route in verified.iter().flatten() {
        for g in &route.groups {
            for chain in &g.chains {
                for (col,&t) in chain.transports.iter().enumerate() {
                    let events=tt.events_for_transport(t).context("missing source timing profile")?;
                    let first=i64::from(tt.transport_first_dep_offset()[t.idx()].seconds());
                    let mut slot=0;
                    for (i,&p) in g.positions.iter().enumerate() {
                        if i>0 {
                            ensure!(chain.event_offset(col,slot)==first+i64::from(events[p as usize*2-1].seconds()),"compressed arrival changed");
                            slot+=1;
                        }
                        if i+1<g.positions.len() {
                            ensure!(chain.event_offset(col,slot)==first+i64::from(events[p as usize*2].seconds()),"compressed departure changed");
                            slot+=1;
                        }
                    }
                }
            }
        }
    }
    drop(verified);
    std::fs::write(&tmp,&metadata)?;
    std::fs::rename(&tmp,output)?;
    Ok(())
}

// A tiny reduction is unlikely to repay the extra branch in the scan loop.
// This is an experimental policy, not a guarantee of wall-clock speedup.
fn useful_mask(mask:Vec<bool>)->Option<Vec<bool>> {
    let excluded=mask.iter().filter(|&&keep|!keep).count();
    (excluded>0 && excluded.saturating_mul(20)>=mask.len()).then_some(mask)
}

#[repr(C)]
#[derive(Clone,Copy,Pod,Zeroable)]
struct CrHeader {
    magic:u32, version:u32, metadata_digest:[u8;32],
    file_size:u64, cells:Section,
}
#[repr(C)]
#[derive(Clone,Copy,Pod,Zeroable)]
struct CrCell { full_routes:Section, groups:Section }
#[repr(C)]
#[derive(Clone,Copy,Pod,Zeroable)]
struct CrGroup { route:u32, reserved:u32, positions:Section, stops:Section, chains:Section }
#[repr(C)]
#[derive(Clone,Copy,Pod,Zeroable)]
struct CrChain {
    transports:Section, first_departures:Section, patterns:Section,
    offsets:Section, calendars:Section, event_days:Section, n_patterns:u64,
}
const CR_MAGIC:u32=0x4352_5948; // HYRC
fn cr_path(path:&Path)->std::path::PathBuf {path.with_extension("bin")}

pub(crate) struct SparseGroup {
    pub(crate) positions:IndexArray<u32>,
    pub(crate) stops:IndexArray<super::timetable::PackedStop>,
    pub(crate) chains:Vec<TransportChain>,
}
pub(crate) struct SparseRoute {
    pub(crate) groups:Vec<SparseGroup>,
    locations:Vec<u32>,
}
impl SparseRoute {
    pub(crate) fn transport_allowed(&self,t:TransportIdx)->bool {
        self.groups.iter().any(|g|g.chains.iter().any(|c|c.transports.binary_search_by_key(&t.0,|v|v.0).is_ok()))
    }
    pub(crate) fn ride_allowed(&self,t:TransportIdx,start:usize,finish:usize)->bool {
        self.groups.iter().any(|g|g.positions.binary_search(&(start as u32)).is_ok()
            && g.positions.binary_search(&(finish as u32)).is_ok()
            && g.chains.iter().any(|c|c.transports.binary_search_by_key(&t.0,|v|v.0).is_ok()))
    }
    pub(crate) fn serves(&self,loc:usize)->bool {self.locations.binary_search(&(loc as u32)).is_ok()}
}
fn write_cr(path:&Path,metadata:&[u8],idx:&Index,tt:&ZeroCopyTimetable<'_>,transports:&TransportIndex)->Result<()> {
    ensure!(cfg!(target_endian="little") && std::mem::size_of::<usize>()==8,"HypRAPTOR-cr requires 64-bit little-endian");
    let path=cr_path(path);
    let tmp=path.with_extension("bin.building");
    let mut out=BufWriter::new(std::fs::File::create(&tmp)?);
    out.write_all(&vec![0u8;std::mem::size_of::<CrHeader>()])?;
    let level=&idx.levels[0];
    let mut cells=Vec::new();
    for (cell,fill) in level.fill.iter().enumerate() {
        let full:Vec<u32>=level.cells.iter().enumerate().filter(|(_,c)|**c as usize==cell).map(|(r,_)|r as u32).collect();
        let full_routes=write_slice(&mut out,&full)?;
        let mut groups=Vec::new();
        for e in &fill.events {
            let r=RouteIdx(e.route);
            let original=tt.stops_on(r);
            for g in &e.groups {
                let positions=write_slice(&mut out,&g.positions)?;
                let stops:Vec<_>=g.positions.iter().map(|&p|original[p as usize]).collect();
                let stops=write_slice(&mut out,&stops)?;
                let mut chains=Vec::new();
                for c in transports.chains(r) {
                    if let Some(c)=c.retained_columns(&g.positions,|t|g.transports.binary_search(&t.0).is_ok()) {
                        chains.push(CrChain{
                            transports:write_slice(&mut out,&c.transports)?,
                            first_departures:write_slice(&mut out,&c.first_departures)?,
                            patterns:write_slice(&mut out,&c.patterns)?,
                            offsets:write_slice(&mut out,&c.offsets)?,
                            calendars:write_slice(&mut out,&c.calendars)?,
                            event_days:write_slice(&mut out,&c.event_days)?,
                            n_patterns:c.n_patterns as u64,
                        });
                    }
                }
                ensure!(!chains.is_empty(),"empty compressed group");
                groups.push(CrGroup{route:e.route,reserved:0,positions,stops,chains:write_slice(&mut out,&chains)?});
            }
        }
        cells.push(CrCell{full_routes,groups:write_slice(&mut out,&groups)?});
    }
    let cells=write_slice(&mut out,&cells)?;
    let h=CrHeader{magic:CR_MAGIC,version:VERSION,metadata_digest:*blake3::hash(metadata).as_bytes(),file_size:out.stream_position()?,cells};
    out.seek(SeekFrom::Start(0))?;out.write_all(bytemuck::bytes_of(&h))?;
    let file=out.into_inner().map_err(|e|e.into_error())?;file.sync_all()?;
    std::fs::rename(tmp,path)?;
    Ok(())
}
fn map_cr(path:&Path,metadata:&[u8],idx:&Index,tt:&ZeroCopyTimetable<'_>)->Result<Vec<Option<SparseRoute>>> {
    ensure!(cfg!(target_endian="little") && std::mem::size_of::<usize>()==8,"HypRAPTOR-cr requires 64-bit little-endian");
    let file=std::fs::File::open(cr_path(path)).context("open compressed fill-in binary")?;
    let bytes:Arc<Mmap>=Arc::new(unsafe{MmapOptions::new().map(&file)?});
    let h:CrHeader=bytemuck::pod_read_unaligned(bytes.get(..std::mem::size_of::<CrHeader>()).context("truncated HypRAPTOR-cr header")?);
    ensure!(h.magic==CR_MAGIC && h.version==VERSION && h.file_size==bytes.len() as u64
        && h.metadata_digest==*blake3::hash(metadata).as_bytes(),"stale or invalid compressed fill-in binary");
    let cells=read_slice::<CrCell>(&bytes,h.cells)?;
    let level=&idx.levels[0];
    ensure!(cells.len()==level.cell_count,"compressed cell count mismatch");
    let mut sparse:Vec<Option<SparseRoute>>=(0..level.cells.len()).map(|_|None).collect();
    for (cell,desc) in cells.iter().enumerate() {
        let full=read_slice::<u32>(&bytes,desc.full_routes)?;
        ensure!(full.iter().copied().eq(level.cells.iter().enumerate().filter(|(_,c)|**c as usize==cell).map(|(r,_)|r as u32)),"cell route list mismatch");
        let groups=read_slice::<CrGroup>(&bytes,desc.groups)?;
        let expected=level.fill[cell].events.iter().flat_map(|e|e.groups.iter().map(move |g|(e.route,g)));
        ensure!(groups.len()==expected.clone().count(),"compressed group count mismatch");
        for (desc,(route,g)) in groups.iter().zip(expected) {
            ensure!(desc.route==route && desc.reserved==0,"compressed group route mismatch");
            let original=tt.stops_on(RouteIdx(route));
            let positions=IndexArray::<u32>::mapped(Arc::clone(&bytes),desc.positions)?;
            let stops=IndexArray::<super::timetable::PackedStop>::mapped(Arc::clone(&bytes),desc.stops)?;
            ensure!(&*positions==g.positions.as_slice() && positions.len()==stops.len()
                && positions.iter().zip(stops.iter()).all(|(&p,s)|original.get(p as usize)==Some(s)),"compressed stop mismatch");
            let mut chains=Vec::new();
            let mut actual=Vec::new();
            let range=tt.route_transport_ranges()[route as usize];
            for c in read_slice::<CrChain>(&bytes,desc.chains)? {
                let chain=TransportChain{
                    transports:IndexArray::mapped(Arc::clone(&bytes),c.transports)?,
                    first_departures:IndexArray::mapped(Arc::clone(&bytes),c.first_departures)?,
                    patterns:IndexArray::mapped(Arc::clone(&bytes),c.patterns)?,
                    offsets:IndexArray::mapped(Arc::clone(&bytes),c.offsets)?,
                    calendars:IndexArray::mapped(Arc::clone(&bytes),c.calendars)?,
                    event_days:IndexArray::mapped(Arc::clone(&bytes),c.event_days)?,
                    n_patterns:usize::try_from(c.n_patterns)?,
                };
                let n=chain.transports.len();
                ensure!(n>0 && chain.n_patterns>0 && chain.first_departures.len()==n && chain.patterns.len()==n
                    && chain.calendars.len()==n && chain.offsets.len()==(positions.len()*2-2).checked_mul(chain.n_patterns).context("event count overflow")?
                    && chain.patterns.iter().all(|&p|p<chain.n_patterns)
                    && chain.transports.windows(2).all(|w|w[0].0<w[1].0)
                    && chain.transports.iter().all(|t|t.0>=range.from && t.0<range.to)
                    && chain.calendars.iter().all(|c|c.idx()<tt.bitfields().len()),"invalid compressed FIFO columns");
                actual.extend(chain.transports.iter().map(|t|t.0));
                chains.push(chain);
            }
            actual.sort_unstable();
            ensure!(actual==g.transports,"compressed transport list mismatch");
            let entry=sparse[route as usize].get_or_insert_with(||SparseRoute{groups:Vec::new(),locations:Vec::new()});
            entry.locations.extend(stops.iter().map(|s|s.location().0));
            entry.groups.push(SparseGroup{positions,stops,chains});
        }
    }
    for route in sparse.iter_mut().flatten(){route.locations.sort_unstable();route.locations.dedup();}
    Ok(sparse)
}

pub(crate) struct QueryMask {
    pub(crate) routes:Vec<bool>,
    restricted:Vec<bool>,
    sparse:Arc<Vec<Option<SparseRoute>>>,
}
impl QueryMask {
    pub(crate) fn sparse_route(&self,route:RouteIdx)->Option<&SparseRoute> {
        if self.restricted[route.idx()] {self.sparse[route.idx()].as_ref()}else{None}
    }
}

impl Index {
    fn validate(&self, n: usize) -> Result<()> {
        ensure!(self.version==VERSION && self.levels.len()==1,"invalid flat fill-in version/levels");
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
                ensure!((f.complete && f.events.len()==f.routes.len()) || (!f.complete && f.events.is_empty()),"invalid sparse fill dimensions");
                for (e,&r) in f.events.iter().zip(&f.routes) {
                    ensure!(e.route==r && !e.groups.is_empty(),"invalid event witness route");
                    let mut seen=HashSet::new();
                    for g in &e.groups {
                        ensure!(g.positions.len()>=2 && !g.transports.is_empty()
                            && g.positions.windows(2).all(|p|p[0]<p[1])
                            && g.transports.windows(2).all(|p|p[0]<p[1])
                            && g.transports.iter().all(|&t|seen.insert(t)),"invalid or overlapping trip group");
                    }
                }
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

    pub(crate) fn mask(&self,tt:&ZeroCopyTimetable<'_>,q:&Query)->Option<QueryMask> {
        let n=tt.route_transport_ranges().len();
        if q.allowed_modes!=u16::MAX || q.max_boardings>BOARDINGS || i64::from(q.max_duration_seconds)>MAX_PROFILE_DURATION {return None;}
        let level=self.levels.last().expect("validated partition");
        let mask=|eps:&[WalkingEndpoint]|eps.iter().fold(0u64,|m,e|m|self.endpoint_masks[e.stop.idx()]);
        let src=mask(&q.access);
        let dst=mask(&q.egress);
        if src==0 || dst==0 {return None;}
        let active=src|dst;
        let mut routes=vec![false;n];
        let mut restricted=vec![false;n];
        for (r,&c) in level.cells.iter().enumerate() {
            if active&(1u64<<c)!=0 || !level.fill[c as usize].complete {routes[r]=true;}
        }
        for (c,f) in level.fill.iter().enumerate() {
            if active&(1u64<<c)!=0 || !f.complete {continue;}
            for e in &f.events {let r=e.route as usize;routes[r]=true;restricted[r]=true;}
        }
        if routes.iter().all(|&v|v) && restricted.iter().all(|&v|!v) {return None;}
        Some(QueryMask{routes,restricted,sparse:Arc::clone(&self.sparse)})
    }
}

pub(crate) fn load_for_timetable(timetable:&Path,tt:&ZeroCopyTimetable<'_>)->Result<Option<Arc<Index>>> {
    let Some(path)=std::env::var_os("EDELWEISS_MHYPRAPTOR_INDEX") else {return Ok(None);};
    let path=Path::new(&path);
    let start=Instant::now();
    let metadata=std::fs::read(path).context("read HypRAPTOR metadata")?;
    let mut idx:Index=serde_json::from_slice(&metadata)?;
    ensure!(idx.timetable_digest==fingerprint(timetable)?,"stale timetable-dependent HypRAPTOR sidecar");
    idx.validate(tt.route_transport_ranges().len())?;
    idx.sparse=Arc::new(map_cr(path,&metadata,&idx,tt)?);
    let level=&idx.levels[0];
    let direct:Vec<u64>=(0..tt.coordinates().len()).map(|s|tt.routes_at(LocationIdx(s as u32)).iter()
        .fold(0u64,|mask,r|mask|(1u64<<level.cells[r.idx()]))).collect();
    idx.endpoint_masks=(0..direct.len()).map(|s|{
        let p=LocationIdx(s as u32);
        tt.footpaths_from(p).iter().chain(tt.footpaths_to(p).iter())
            .fold(direct[s],|mask,fp|mask|direct[fp.target().idx()])
    }).collect();
    eprintln!("Edelweiss startup: MhypRAPTOR fill-in loaded (compressed mmap) in {:.3}s",start.elapsed().as_secs_f64());
    Ok(Some(Arc::new(idx)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn simultaneous_internal_boarding_events_are_processed_as_one_anchor() {
        let event=|time,route|BoardingEvent{time,route:RouteIdx(route),transport:TransportIdx(route),pos:0,start_day:0};
        let mut events=vec![event(10,1),event(20,2),event(20,1),event(20,1)];
        events.sort_unstable_by_key(|e|(std::cmp::Reverse(e.time),e.route.0,e.transport.0,e.pos,e.start_day));
        events.dedup();
        let groups:Vec<_>=events.chunk_by(|a,b|a.time==b.time).map(|g|g.len()).collect();
        assert_eq!(groups,vec![2,1]);
    }
    #[test]
    fn directed_cut_memberships_only_include_cross_cell_transfers() {
        assert_eq!(cross_members(0b001,0b001),0);
        assert_eq!(cross_members(0b011,0b001),0b010);
        assert_eq!(cross_members(0b001,0b110),0b001);
        assert_eq!(cross_members(0b100,0),0);
        assert_eq!(cross_members(0b011,0b011),0b011);
    }
    #[test]
    fn path_retention_preserves_every_ride_and_counts_once() {
        let c=PathWitness::default()
            .append(Ride{route:1,transport:7,board:0,alight:2})
            .append(Ride{route:3,transport:9,board:1,alight:3})
            .append(Ride{route:1,transport:8,board:2,alight:4});
        let mut mask=vec![false;5];
        let mut count=0;
        let mut events=Witnesses::new();
        retain_path(&c,&mut mask,&mut count,&mut events);
        retain_path(&c,&mut mask,&mut count,&mut events);
        assert_eq!(events[&1][&7].iter().copied().collect::<Vec<_>>(),vec![0,2]);
        assert_eq!(events[&1][&8].iter().copied().collect::<Vec<_>>(),vec![2,4]);
        let grouped=group_witnesses(1,events.remove(&1).unwrap());
        assert_eq!(grouped.groups.len(),2);
        assert_eq!(grouped.groups[0].transports,vec![7]);
        assert_eq!(grouped.groups[1].transports,vec![8]);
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
        let f=|routes:Vec<u32>,complete| Fill{events:if complete {routes.iter().map(|&route|RouteEvents{route,groups:vec![TripGroup{positions:vec![0,1],transports:vec![0]}]}).collect()}else{Vec::new()},routes,complete,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let idx=Index{version:VERSION,timetable_digest:String::new(),sparse:Default::default(),endpoint_masks:Vec::new(),
            root:f((0..5).collect(),false),
            levels:vec![Level{cells:vec![0,1,0,1,1],cell_count:2,
                fill:vec![f(vec![0,2],false),f(retained_routes(&cell,&seen,false),false)]}]};
        let bytes=serde_json::to_vec(&idx).unwrap();
        let roundtrip: Index=serde_json::from_slice(&bytes).unwrap();
        assert!(roundtrip.validate(5).is_ok());
    }
    #[test]
    fn incomplete_root_cannot_drop_routes() {
        let f=|routes:Vec<u32>,complete| Fill{events:if complete {routes.iter().map(|&route|RouteEvents{route,groups:vec![TripGroup{positions:vec![0,1],transports:vec![0]}]}).collect()}else{Vec::new()},routes,complete,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let idx=Index{version:VERSION,timetable_digest:String::new(),sparse:Default::default(),endpoint_masks:Vec::new(),root:f(vec![0],false),
            levels:vec![Level{cells:vec![0,0],cell_count:1,fill:vec![f(vec![0,1],false)]}]};
        assert!(idx.validate(2).is_err());
    }
    #[test]
    fn incomplete_cell_cannot_drop_routes() {
        let f=|routes:Vec<u32>,complete| Fill{events:if complete {routes.iter().map(|&route|RouteEvents{route,groups:vec![TripGroup{positions:vec![0,1],transports:vec![0]}]}).collect()}else{Vec::new()},routes,complete,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let mut idx=Index{version:VERSION,timetable_digest:String::new(),sparse:Default::default(),endpoint_masks:Vec::new(),root:f(vec![0,1,2],false),
            levels:vec![Level{cells:vec![0,1,1],cell_count:2,fill:vec![f(vec![0],true),f(vec![1],false)]}]};
        assert!(idx.validate(3).is_err());
        idx.levels[0].fill[1].routes.push(2);
        assert!(idx.validate(3).is_ok());
    }
}
