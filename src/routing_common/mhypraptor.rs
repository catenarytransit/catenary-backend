//! Flat cell-local HypRAPTOR fill-in (Delling et al., ATMOS 2017, section 4).
//! Keep original routes and FIFO order; use day-specific masked scan lanes.
//! Preserve original transport IDs for calendar checks, realtime, and reconstruction;
//! scan only compact stop events in inactive cells.
//! One-to-many latest-first profiles are bounded in wall time; unfinished
//! sources retain structural coverage. Mt-KaHyPar runs only during preprocessing.
use super::nigiri_raptor::transfer_duration;
use super::raptor_query::{DiagnosticMark, Query, RaptorStats, WalkingEndpoint, transport_event_second};
use super::timetable::{LocationIdx, RouteIdx, TransportIdx, TrafficDays, ZeroCopyTimetable, MAX_DAYS};
use super::routing_index::{IndexArray, Section, read_slice, write_slice};
use bytemuck::{Pod, Zeroable};
use memmap2::{Mmap, MmapOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use super::transport_index::{SelectedTransport, TransportChain, TransportIndex, event_days_intersect};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, BTreeMap, BTreeSet, HashSet};
use std::io::Read;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

const VERSION: u32 = 15;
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
    // True only when every timetable profile was completed.
    complete: bool,
    // A separately proved, schedule-independent superset of all feasible
    // bounded-boarding boundary-to-boundary journeys. Not profile completion.
    structural_coverage: bool,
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
    // Parallel to transports: exact retained UTC transport-start days,
    // not local GTFS dates, query anchor dates, or event dates at a stop.
    service_days: Vec<[u64;8]>,
}
// Route -> original transport -> original stop position -> service-day mask.
// Union only at the same position AND day. Avoid allocating a BTreeSet for
// every transport-day pair while profiles are running.
type TripWitnesses = BTreeMap<u32,BTreeMap<u32,TrafficDays>>;
type Witnesses = BTreeMap<usize,TripWitnesses>;

fn merge_days(dst:&mut TrafficDays,src:&TrafficDays,count:bool)->(u64,u64){
    let (mut total,mut new)=(0,0);
    if count{
        for (&a,&b) in dst.words.iter().zip(&src.words){
            total+=u64::from(b.count_ones());
            new+=u64::from((b&!a).count_ones());
        }
    }
    dst.or_assign(src);
    (total,new)
}
fn merge_trip_witnesses(dst:&mut TripWitnesses,src:TripWitnesses,count:bool)->(u64,u64){
    let (mut total,mut new)=(0,0);
    for (t,positions) in src{
        let target=dst.entry(t).or_default();
        for (pos,days) in positions{
            let (a,b)=merge_days(target.entry(pos).or_default(),&days,count);
            total+=a;new+=b;
        }
    }
    (total,new)
}

fn add_group_witnesses_counted(dst:&mut TripWitnesses,g:&TripGroup,count:bool)->(u64,u64){
    let (mut total,mut new)=(0,0);
    for (&t,&words) in g.transports.iter().zip(&g.service_days){
        let days=TrafficDays{words};
        let target=dst.entry(t).or_default();
        for &pos in &g.positions{
            let (a,b)=merge_days(target.entry(pos).or_default(),&days,count);
            total+=a;new+=b;
        }
    }
    (total,new)
}
fn add_group_witnesses(dst:&mut TripWitnesses,g:&TripGroup){
    add_group_witnesses_counted(dst,g,false);
}

fn group_witnesses(route:usize,trips:TripWitnesses)->RouteEvents{
    // First derive each actual transport-day's reduced positions; then merge
    // dates with an identical reduced pattern into one calendar mask.
    let mut groups=BTreeMap::<Vec<u32>,Vec<(u32,[u64;8])>>::new();
    for (t,positions) in trips{
        let mut by_day=BTreeMap::<usize,Vec<u32>>::new();
        for (pos,days) in positions{
            for (wi,mut bits) in days.words.into_iter().enumerate(){
                while bits!=0{
                    let bit=bits.trailing_zeros() as usize;
                    by_day.entry(wi*64+bit).or_default().push(pos);
                    bits&=bits-1;
                }
            }
        }
        let mut patterns=BTreeMap::<Vec<u32>,TrafficDays>::new();
        for (day,positions) in by_day{
            assert!(positions.len()>=2,"witness day must retain a complete ride");
            patterns.entry(positions).or_default().set(day,true).expect("valid service day");
        }
        for (positions,days) in patterns{
            groups.entry(positions).or_default().push((t,days.words));
        }
    }
    RouteEvents{route:route as u32,groups:groups.into_iter().map(|(positions,entries)|{
        let (transports,service_days)=entries.into_iter().unzip();
        TripGroup{positions,transports,service_days}
    }).collect()}
}

#[derive(Serialize, Deserialize)]
struct Level {
    cells: Vec<u8>,
    cell_count: usize,
    // Optional always-full interregional separator. Never a timed-out fill.
    core_cell: Option<u8>,
    // All children cutstops, including inherited boundaries, within this cell.
    fill: Vec<Fill>,
    // Only standard departure-profile preprocessing may certify cut endpoints.
    // Empty for legacy sidecars and the external-arrival-only variant.
    #[serde(default)]
    endpoint_cutstops: Vec<u32>,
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
    // Completely separate, globally regrouped pure fill-in route IDs.
    // Each pure route groups reduced trip patterns across original routes.
    #[serde(skip)]
    pure_routes:Arc<Vec<PureRoute>>,
    #[serde(skip)]
    pure_at:Arc<DirectionalOccurrences>,
    #[serde(skip)]
    endpoint_masks: Arc<Vec<(u64,u64)>>,
    #[serde(skip)]
    retained_masks:Arc<Vec<(u64,u64)>>,
    #[serde(skip)]
    footpath_policy:FootpathPolicy,
    // Original route is cheaper than its fragmented retained groups. Computed at load.
    #[serde(skip)]
    prefer_full:Vec<bool>,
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
    route_count: usize,
    // Preserve both ID mappings in the exported graph so the partition can
    // be audited independently of the subsequent route-only sidecar.
    local_to_global:Vec<usize>,
    stop_routes: Vec<Vec<usize>>,
    // Soft station affinity is a partitioning objective only. Keep every
    // platform and transfer in the physical stop graph.
    station_groups:Vec<Vec<usize>>,
    // Vertex route_count+i represents precisely footpath_vertices[i].
    // Opposite directions are separate zero-weight vertices.
    footpath_vertices:Vec<(usize,usize)>,
    full_directed_footpath_count:usize,
    // One logical hyperedge per stop. Parallel edges are combined by adding
    // their weights; empty/singleton edges cannot contribute to a cut.
    stop_hyperedges:Vec<Option<usize>>,
    // Undirected endpoint pairs are only a diagnostic view of transfers.
    transfer_pairs: Vec<(usize,usize)>,
    partition_transfer_pairs:Vec<(usize,usize)>,
}

// Delling et al., ATMOS 2017, section 4.1.2: a vertex for every route and
// footpath, with each stop's hyperedge incident to all of its route/footpath
// vertices. A footpath never becomes a hyperedge merging its endpoint routes.
fn assemble_hypergraph(
    mut node_weights:Vec<u64>, stop_routes:Vec<Vec<usize>>,
    footpath_vertices:Vec<(usize,usize)>, stop_weights:Vec<i64>,
)->Hypergraph {
    let route_count=node_weights.len();
    let mut pins=stop_routes.clone();
    assert_eq!(pins.len(),stop_weights.len());
    for &(from,to) in &footpath_vertices {
        let vertex=node_weights.len();
        node_weights.push(0); // Footpaths carry no transit scan workload.
        pins[from].push(vertex);
        if to!=from {pins[to].push(vertex);}
    }
    let mut parallel=BTreeMap::<Vec<usize>,(i64,Vec<usize>)>::new();
    for (stop,mut incident) in pins.into_iter().enumerate() {
        incident.sort_unstable();incident.dedup();
        if incident.len()<2 {continue;}
        let edge=parallel.entry(incident).or_default();
        edge.0+=stop_weights[stop];
        edge.1.push(stop);
    }
    let mut edges=Vec::with_capacity(parallel.len());
    let mut stop_hyperedges=vec![None;stop_routes.len()];
    for (pins,(weight,stops)) in parallel {
        for stop in stops {stop_hyperedges[stop]=Some(edges.len());}
        edges.push((pins,weight));
    }
    let pairs:Vec<_>=footpath_vertices.iter().filter(|(a,b)|a!=b)
        .map(|&(a,b)|(a.min(b),a.max(b))).collect::<BTreeSet<_>>().into_iter().collect();
    Hypergraph {
        node_weights,edges,route_count,local_to_global:(0..route_count).collect(),
        stop_routes,station_groups:Vec::new(),full_directed_footpath_count:footpath_vertices.len(),
        footpath_vertices,stop_hyperedges,
        transfer_pairs:pairs.clone(),partition_transfer_pairs:pairs,
    }
}

// An optional global backbone decouples local route communities from
// interregional routes. Selection only affects layout, never route eligibility.
// Cap the full-backbone service-event mass at 15% of the input.
fn backbone_routes(tt:&ZeroCopyTimetable<'_>,weights:&[u64],min_km:f64)->Vec<bool>{
    let mut core=vec![false;weights.len()];
    if min_km<=0.0{return core;}
    let mut candidates=Vec::new();
    for r in 0..weights.len(){
        let (mut min_lat,mut max_lat,mut min_lon,mut max_lon)=(90.0f64,-90.0f64,180.0f64,-180.0f64);
        let mut count=0;
        for stop in tt.stops_on(RouteIdx(r as u32)){
            let c=tt.coordinates()[stop.location().idx()];
            let (lat,lon)=(f64::from(c.lat),f64::from(c.lon));
            if !lat.is_finite()||!lon.is_finite()||lat.abs()>90.0||lon.abs()>180.0{continue;}
            min_lat=min_lat.min(lat);max_lat=max_lat.max(lat);
            min_lon=min_lon.min(lon);max_lon=max_lon.max(lon);count+=1;
        }
        if count<2{continue;}
        let dy=(max_lat-min_lat)*111.2;
        let dx=(max_lon-min_lon).min(360.0-(max_lon-min_lon))*111.2*((min_lat+max_lat)*0.5).to_radians().cos();
        let span=dx.hypot(dy);
        if span>=min_km{candidates.push((span,r));}
    }
    candidates.sort_by(|a,b|b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    let total=weights.iter().sum::<u64>();
    let cap=total/100*15;
    let mut mass=0u64;
    let mut selected=0;
    for (_,r) in candidates{
        if selected>=weights.len()/10{break;}
        if mass.saturating_add(weights[r])<=cap{
            core[r]=true;mass+=weights[r];selected+=1;
        }
    }
    eprintln!("HypRAPTOR backbone min_span_km={min_km} routes={selected}/{} service_event_mass={mass}/{total}",weights.len());
    core
}
// Distances here are geographic straight-line distances, not walking
// durations or OSR route lengths. A missing coordinate is not assumed near.
fn geographic_meters(a:super::timetable::Coordinate,b:super::timetable::Coordinate)->Option<f64>{
    let (lat1,lon1,lat2,lon2)=(f64::from(a.lat),f64::from(a.lon),f64::from(b.lat),f64::from(b.lon));
    if ![lat1,lon1,lat2,lon2].iter().all(|v|v.is_finite())
        || lat1.abs()>90.0 || lat2.abs()>90.0 || lon1.abs()>180.0 || lon2.abs()>180.0{return None;}
    let (a,b)=(lat1.to_radians(),lat2.to_radians());
    let h=((b-a)*0.5).sin().powi(2)+a.cos()*b.cos()*((lon2-lon1).to_radians()*0.5).sin().powi(2);
    Some(12_742_000.0*h.clamp(0.0,1.0).sqrt().asin())
}
fn parse_partition_footpath_limit(value:&str)->Result<Option<f64>>{
    if value.eq_ignore_ascii_case("all"){return Ok(None);}
    let meters=value.parse::<f64>().context("partition footpath limit must be all or nonnegative meters")?;
    ensure!(meters.is_finite() && meters>=0.0,"invalid partition footpath limit");
    Ok(Some(meters))
}
fn partition_footpath_limit()->Result<Option<f64>>{
    parse_partition_footpath_limit(&std::env::var("MHYPRAPTOR_PARTITION_FOOTPATH_METERS").unwrap_or_else(|_|"all".into()))
}
fn include_partition_footpath(limit:Option<f64>,distance:Option<f64>)->bool{
    match limit{
        None=>true,
        Some(m) if m>0.0=>distance.is_some_and(|d|d<=m),
        Some(_)=>false,
    }
}
#[cfg(test)]
fn hypergraph(tt: &ZeroCopyTimetable<'_>,min_core_km:f64,footpath_limit:Option<f64>) -> Hypergraph {
    let instances=route_instances(tt);
    let weights=edge_weights(tt,&instances);
    let full_weights=(0..tt.route_transport_ranges().len()).map(|r|
        (tt.stops_on(RouteIdx(r as u32)).len() as u64 * instances[r]).max(1)).collect();
    hypergraph_weighted(tt,min_core_km,footpath_limit,full_weights,weights)
}

fn route_vertex_weights(tt:&ZeroCopyTimetable<'_>,transports:&TransportIndex,instances:&[u64],
    scheme:&str,alpha:f64)->Result<Vec<u64>>{
    ensure!(matches!(scheme,"stops"|"trips"|"trip-instances"|"stop-events"|"fifo-slots"|"fifo-lookup"),
        "invalid MHYPRAPTOR_VERTEX_WEIGHT {scheme}");
    ensure!(alpha.is_finite() && (0.0..=10.0).contains(&alpha),"invalid FIFO lookup weight");
    Ok((0..instances.len()).map(|r|{
        let route=RouteIdx(r as u32);
        let stops=tt.stops_on(route).len() as u64;
        let chains=transports.chains(route);
        match scheme{
            "stops"=>stops,
            "trips"=>u64::from(tt.route_transport_ranges()[r].to-tt.route_transport_ranges()[r].from),
            "trip-instances"=>instances[r],
            "stop-events"=>stops.saturating_mul(instances[r]),
            "fifo-slots"=>stops.saturating_mul(chains.len() as u64),
            "fifo-lookup"=>(10.0*stops as f64*chains.iter().map(|c|
                1.0+alpha*(1.0+c.transports.len() as f64).log2()).sum::<f64>()).round() as u64,
            _=>unreachable!(),
        }.max(1)
    }).collect())
}

fn hypergraph_weighted(tt:&ZeroCopyTimetable<'_>,min_core_km:f64,footpath_limit:Option<f64>,
    full_weights:Vec<u64>,weights:Vec<i64>)->Hypergraph{
    let core=backbone_routes(tt,&full_weights,min_core_km);
    let local_to_global:Vec<_>=(0..full_weights.len()).filter(|&r|!core[r]).collect();
    let mut local_id=vec![usize::MAX;full_weights.len()];
    for (l,&r) in local_to_global.iter().enumerate(){local_id[r]=l;}
    let node_weights:Vec<u64>=local_to_global.iter().map(|&r|full_weights[r]).collect();
    let n=tt.coordinates().len();
    let stop_routes:Vec<Vec<usize>>=(0..n).map(|s|{
        let mut routes:Vec<_>=tt.routes_at(LocationIdx(s as u32)).iter().map(|r|local_id[r.idx()]).filter(|&r|r!=usize::MAX).collect();
        routes.sort_unstable();routes.dedup();routes
    }).collect();
    let mut footpaths=Vec::new();
    for loc in 0..n {
        for fp in tt.footpaths_from(LocationIdx(loc as u32)) {
            let to=fp.target().idx();
            if transfer_duration(tt,loc,to,fp.seconds()).is_some() {footpaths.push((loc,to));}
        }
    }
    let transfer_pairs:Vec<_>=footpaths.iter().filter(|(a,b)|a!=b)
        .map(|&(a,b)|(a.min(b),a.max(b))).collect::<BTreeSet<_>>().into_iter().collect();
    let selected:Vec<_>=footpaths.iter().copied().filter(|&(a,b)|
        include_partition_footpath(footpath_limit,geographic_meters(tt.coordinates()[a],tt.coordinates()[b]))).collect();
    let mut graph=assemble_hypergraph(node_weights,stop_routes,selected,weights);
    graph.local_to_global=local_to_global;
    graph.transfer_pairs=transfer_pairs;
    graph.full_directed_footpath_count=footpaths.len();
    eprintln!("HypRAPTOR Mt-KaHyPar graph local_routes={} full_directed_footpaths={} partition_footpath_vertices={} partition_footpath_limit_m={footpath_limit:?} logical_stop_hyperedges={} nontrivial_merged_hyperedges={} transit_weight={} footpath_weight=0",graph.route_count,graph.full_directed_footpath_count,graph.footpath_vertices.len(),n,graph.edges.len(),graph.node_weights.iter().sum::<u64>());
    graph
}

// Gentian records source-local GTFS parent IDs. Follow nested boarding
// areas/platforms to a real station; missing, cyclic and cross-source
// parents never contract unrelated locations.
fn station_groups(tt:&ZeroCopyTimetable<'_>)->Vec<Vec<usize>>{
    let n=tt.coordinates().len();
    let mut groups=BTreeMap::<usize,Vec<usize>>::new();
    for loc in 0..n{
        let mut root=loc;
        for _ in 0..8{
            if tt.location_type()[root]==2{
                groups.entry(root).or_default().push(loc);
                break;
            }
            let parent=tt.location_parent()[root].idx();
            if parent>=n || parent==root
                || tt.location_source()[parent]!=tt.location_source()[loc]{break;}
            root=parent;
        }
    }
    groups.into_values().filter(|members|members.len()>1).collect()
}

fn add_station_affinity(graph:&mut Hypergraph,groups:Vec<Vec<usize>>,
    stop_weights:&[i64],multiplier:f64){
    graph.station_groups=groups;
    if multiplier==0.0{return;}
    // Weight by existing platform importance; additional edges are soft,
    // not hard route co-location constraints. Merge identical pin sets
    // without changing the original stop-to-hyperedge mapping.
    let mut extra=BTreeMap::<Vec<usize>,i64>::new();
    for members in &graph.station_groups{
        let mut pins=members.iter().flat_map(|&s|graph.stop_routes[s].iter().copied())
            .collect::<Vec<_>>();
        pins.sort_unstable();pins.dedup();
        if pins.len()<2{continue;}
        let weight=(members.iter().map(|&s|stop_weights[s]).sum::<i64>() as f64*multiplier)
            .round().max(1.0) as i64;
        *extra.entry(pins).or_default()+=weight;
    }
    let edges=extra.len();
    for (pins,weight) in &mut graph.edges{
        if let Some(add)=extra.remove(pins){*weight+=add;}
    }
    graph.edges.extend(extra);
    eprintln!("HypRAPTOR station affinity multiplier={multiplier} station_groups={} weighted_pin_sets={edges}",
        graph.station_groups.len());
}

fn kahypar_partitions(tt:&ZeroCopyTimetable<'_>,transports:&TransportIndex, output:&Path)->Result<Vec<(Vec<u8>,Option<u8>,Vec<bool>)>> {
    let min_core_km=std::env::var("MHYPRAPTOR_BACKBONE_KM").unwrap_or_else(|_|"0".into()).parse::<f64>()?;
    ensure!(min_core_km.is_finite()&&min_core_km>=0.0,"invalid backbone distance");
    let affinity=std::env::var("MHYPRAPTOR_STATION_AFFINITY").unwrap_or_else(|_|"1".into()).parse::<f64>()?;
    ensure!(affinity.is_finite() && (0.0..=8.0).contains(&affinity),"station affinity must be in [0,8]");
    let scheme=std::env::var("MHYPRAPTOR_VERTEX_WEIGHT").unwrap_or_else(|_|"stop-events".into());
    let alpha=std::env::var("MHYPRAPTOR_FIFO_LOOKUP_ALPHA").unwrap_or_else(|_|"1".into()).parse::<f64>()?;
    let instances=route_instances(tt);
    let stop_weights=edge_weights(tt,&instances);
    let vertex_weights=route_vertex_weights(tt,transports,&instances,&scheme,alpha)?;
    let mut graph=hypergraph_weighted(tt,min_core_km,partition_footpath_limit()?,vertex_weights,stop_weights.clone());
    add_station_affinity(&mut graph,station_groups(tt),&stop_weights,affinity);
    eprintln!("HypRAPTOR vertex weighting={scheme} lookup_alpha={alpha} weight_total={}",graph.node_weights.iter().sum::<u64>());
    let input=output.with_extension("hypergraph.json");
    let vertices=output.with_extension("vertex-partitions.json");
    let result=output.with_extension("partitions.json");
    let helper=std::env::var_os("MHYPRAPTOR_KAHYPAR_HELPER")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::path::PathBuf::from("benchmarks/kahypar_partition.py"));
    let python=std::env::var_os("MHYPRAPTOR_PYTHON").unwrap_or_else(|| "python3".into());
    serde_json::to_writer(std::io::BufWriter::new(std::fs::File::create(&input)?),&graph)?;
    let status=std::process::Command::new(python).arg(helper).arg(&input).arg(&vertices)
        .status().context("launching Mt-KaHyPar partitioner")?;
    ensure!(status.success(),"Mt-KaHyPar partitioner failed: {status}");
    // Keep the raw vertex assignment separate from the route-only result,
    // including if route validation fails before it can publish that result.
    let mut levels:Vec<Vec<u8>>=serde_json::from_reader(std::io::BufReader::new(std::fs::File::open(&vertices)?))?;
    ensure!(!levels.is_empty() && levels.len()<=3,"invalid Mt-KaHyPar hierarchy");
    let n=graph.node_weights.len();
    ensure!(levels.len()==1,"flat HypRAPTOR requires exactly one partition level");
    let mut expanded=Vec::new();
    for cells in &mut levels {
        ensure!(cells.len()==n && cells.iter().all(|&c|c<64),"invalid Mt-KaHyPar vertex assignments");
        let vertex_cells=cells.iter().copied().collect::<BTreeSet<_>>().len();
        // Read cut hyperedges before discarding footpath vertex assignments.
        let hypergraph_cuts=graph.stop_hyperedges.iter().map(|edge|{
            edge.is_some_and(|e|{
                let mask=graph.edges[e].0.iter().fold(0u64,|m,&v|m|(1u64<<cells[v]));
                mask.count_ones()>1
            })
        }).collect::<Vec<_>>();
        cells.truncate(graph.route_count);
        let ids:BTreeSet<_>=cells.iter().copied().collect();
        let remap:BTreeMap<_,_>=ids.into_iter().enumerate().map(|(i,c)|(c,i as u8)).collect();
        for c in cells.iter_mut(){*c=remap[c];}
        let count=usize::from(*cells.iter().max().context("empty partition")?)+1;
        ensure!(count>=2 && count==vertex_cells,"Mt-KaHyPar produced a footpath-only cell: transit cells={count}, vertex cells={vertex_cells}");
        let mut present=vec![false;count];
        for &c in cells.iter() { present[usize::from(c)]=true; }
        ensure!(present.iter().all(|&p|p),"empty Mt-KaHyPar cell");
        let has_core=graph.route_count<tt.route_transport_ranges().len();
        ensure!(!has_core||count<64,"backbone requires one extra cell bit");
        let core_cell=has_core.then_some(count as u8);
        let mut global=vec![count as u8;tt.route_transport_ranges().len()];
        for (l,&r) in graph.local_to_global.iter().enumerate(){global[r]=cells[l];}
        eprintln!("HypRAPTOR actual local cells={count}, core_cell={core_cell:?}, hypergraph vertices={}",graph.node_weights.len());
        expanded.push((global,core_cell,hypergraph_cuts));
    }
    // The published assignment uses original route IDs, not auxiliary vertices.
    serde_json::to_writer(std::io::BufWriter::new(std::fs::File::create(&result)?),&expanded.iter().map(|(cells,_,_)|cells).collect::<Vec<_>>())?;
    Ok(expanded)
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
struct CutStops {
    entry:Vec<u64>,
    exit:Vec<u64>,
    diagnostics:serde_json::Value,
}
fn cutstops(tt: &ZeroCopyTimetable<'_>, cells: &[u8]) -> CutStops {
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
    let mut same_entry=vec![0u64;n];
    let mut same_exit=vec![0u64;n];
    let mut walk_entry=vec![0u64;n];
    let mut walk_exit=vec![0u64;n];
    let mut all_by_distance=[0u64;6];
    let mut cross_by_distance=[0u64;6];
    let mut cross_arcs=0u64;
    // Core classification is computed by the caller separately; distances
    // count the real directed transfers, even when KaHyPar ignored them.
    let cell_count=cells.iter().copied().max().map_or(0,|c|c as usize+1);
    let mut cell_pairs=vec![vec![0u64;cell_count];cell_count];
    for loc in 0..n {
        if transfer_duration(tt,loc,loc,0).is_some() {
            same_exit[loc] |= cross_members(alight[loc],board[loc]);
            same_entry[loc] |= cross_members(board[loc],alight[loc]);
        }
        if alight[loc]==0 {continue;}
        for fp in tt.footpaths_from(LocationIdx(loc as u32)) {
            let to=fp.target().idx();
            if to==loc || board[to]==0 || transfer_duration(tt,loc,to,fp.seconds()).is_none(){continue;}
            let distance=geographic_meters(tt.coordinates()[loc],tt.coordinates()[to]);
            let bucket=distance.map_or(5,|d|if d<=200.0{0}else if d<=400.0{1}else if d<=800.0{2}else if d<=1200.0{3}else{4});
            all_by_distance[bucket]+=1;
            let from_mask=cross_members(alight[loc],board[to]);
            let to_mask=cross_members(board[to],alight[loc]);
            if from_mask==0{continue;}
            walk_exit[loc]|=from_mask;
            walk_entry[to]|=to_mask;
            cross_by_distance[bucket]+=1;
            cross_arcs+=1;
            for a in 0..cell_count{
                if from_mask&(1u64<<a)==0{continue;}
                for b in 0..cell_count{
                    if a!=b && to_mask&(1u64<<b)!=0{cell_pairs[a][b]+=1;}
                }
            }
        }
    }
    let entry:Vec<_>=same_entry.iter().zip(&walk_entry).map(|(a,b)|*a|*b).collect();
    let exit:Vec<_>=same_exit.iter().zip(&walk_exit).map(|(a,b)|*a|*b).collect();
    let mut same_stops=0;
    let mut walk_stops=0;
    let mut walk_only_stops=0;
    let mut walk_only_memberships=0u64;
    let mut membership_per_cell=vec![[0u64;3];cell_count];
    let mut bbox=vec![[f64::INFINITY,f64::INFINITY,f64::NEG_INFINITY,f64::NEG_INFINITY];cell_count];
    let mut shared_stops=0;
    let mut max_cells_at_stop=0;
    let mut overlap=vec![vec![0u64;cell_count];cell_count];
    for loc in 0..n{
        let same=same_entry[loc]|same_exit[loc];
        let walk=walk_entry[loc]|walk_exit[loc];
        same_stops+=usize::from(same!=0);
        walk_stops+=usize::from(walk!=0);
        walk_only_stops+=usize::from(same==0 && walk!=0);
        walk_only_memberships+=u64::from((walk&!same).count_ones());
        let incident=board[loc]|alight[loc];
        let count=incident.count_ones();
        shared_stops+=usize::from(count>1);
        max_cells_at_stop=max_cells_at_stop.max(count);
        let coord=tt.coordinates()[loc];
        for c in 0..cell_count{
            let bit=1u64<<c;
            membership_per_cell[c][0]+=u64::from(same&bit!=0);
            membership_per_cell[c][1]+=u64::from(walk&bit!=0);
            membership_per_cell[c][2]+=u64::from((walk&!same)&bit!=0);
            if incident&bit==0{continue;}
            for b in 0..cell_count{if incident&(1u64<<b)!=0{overlap[c][b]+=1;}}
            if geographic_meters(coord,coord).is_some(){
                let r=&mut bbox[c];
                r[0]=r[0].min(f64::from(coord.lat));r[1]=r[1].min(f64::from(coord.lon));
                r[2]=r[2].max(f64::from(coord.lat));r[3]=r[3].max(f64::from(coord.lon));
            }
        }
    }
    let diagnostics=serde_json::json!({
        "same_stop_boundary_locations":same_stops,"footpath_boundary_locations":walk_stops,
        "footpath_only_boundary_locations":walk_only_stops,"footpath_only_boundary_memberships":walk_only_memberships,
        "membership_columns":["same_stop","footpath","footpath_only"],
        "memberships_per_cell":membership_per_cell,"distance_buckets_m":["0-200","200-400","400-800","800-1200","over1200","unknown"],
        "usable_directed_footpaths_by_distance":all_by_distance,"cross_cell_directed_footpaths_by_distance":cross_by_distance,
        "cross_cell_directed_footpaths":cross_arcs,"cross_cell_pair_arc_counts":cell_pairs,
        "cell_bbox_lat_lon":bbox,"shared_route_stop_locations":shared_stops,
        "max_cells_at_stop":max_cells_at_stop,"cell_shared_stop_counts":overlap
    });
    CutStops{entry,exit,diagnostics}
}

// Use actual cut hyperedges, plus operational transfer boundaries (including
// footpaths omitted by partition ablations). Each incident route cell must
// cover both endpoint directions, even without an external arrival/departure.
fn endpoint_boundaries(tt:&ZeroCopyTimetable<'_>,cells:&[u8],cuts:&mut CutStops,
    hypergraph_cuts:&[bool])->Vec<u32>{
    assert_eq!(hypergraph_cuts.len(),tt.coordinates().len());
    let mut endpoints=Vec::new();
    for (loc,&hypergraph_cut) in hypergraph_cuts.iter().enumerate(){
        let incident=tt.routes_at(LocationIdx(loc as u32)).iter()
            .fold(0u64,|m,r|m|(1u64<<cells[r.idx()]));
        if hypergraph_cut || incident.count_ones()>1 || (cuts.entry[loc]|cuts.exit[loc])!=0{
            cuts.entry[loc]|=incident;
            cuts.exit[loc]|=incident;
            if incident!=0{endpoints.push(loc as u32);}
        }
    }
    endpoints
}

#[derive(Clone,Copy,Default)]
struct Ride { route:u32, transport:u32, service_day:u16, board:u32, alight:u32 }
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
        for pos in [p.board,p.alight]{
            positions.entry(pos).or_default().set(usize::from(p.service_day),true)
                .expect("transport start day within timetable");
        }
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
    // Local stop -> (original route, exact boarding position).
    board_routes:Vec<Vec<(usize,usize)>>,
    // Min rides before boarding and after physical arrival, ignoring times.
    entry_ready:Vec<usize>,
    exit_ready:Vec<usize>,
    exit_arrival:Vec<usize>,
    // Last useful alighting position by number of rides left after this ride.
    last_alight:Vec<[Option<usize>;BOARDINGS]>,
    max_boardings:usize,
    cut_count:usize,
}

impl CellNetwork {
    fn new(tt: &ZeroCopyTimetable<'_>, routes: Vec<usize>, cuts: &CutStops, cell: usize) -> Self {
        Self::with_boardings(tt,routes,cuts,cell,FILL_BOARDINGS)
    }

    fn with_boardings(tt:&ZeroCopyTimetable<'_>,routes:Vec<usize>,cuts:&CutStops,cell:usize,max_boardings:usize)->Self{
        assert!((1..=BOARDINGS).contains(&max_boardings));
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
        let bit=1u64<<cell;
        let sources:Vec<_>=stops.iter().copied().filter(|&s|cuts.entry[s]&bit!=0).collect();
        let boundary:Vec<_>=stops.iter().map(|&s|cuts.exit[s]&bit!=0).collect();
        let cut_count=stops.iter().filter(|&&s|(cuts.entry[s]|cuts.exit[s])&bit!=0).count();
        let stop_routes = stops.iter().map(|&s| tt.routes_at(LocationIdx(s as u32)).iter()
            .map(|r| r.idx()).filter(|&r| allowed[r]).collect()).collect();
        let transfers:Vec<Vec<(usize,u32)>> = stops.iter().map(|&s| {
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
        let (entry_ready,exit_ready,exit_arrival)=boundary_distances(tt,&routes,&local,&transfers,&sources,&boundary,max_boardings);
        let mut board_routes=vec![Vec::new();stops.len()];
        let mut last_alight=vec![[None;BOARDINGS];allowed.len()];
        for &r in &routes {
            let pattern=tt.stops_on(RouteIdx(r as u32));
            for (pos,stop) in pattern.iter().enumerate() {
                let loc=local[stop.location().idx()];
                if pos+1<pattern.len() && stop.outbound() {
                    board_routes[loc].push((r,pos));
                }
                if pos>0 && stop.inbound() {
                    for left in 0..max_boardings {
                        if exit_arrival[loc]<=left {last_alight[r][left]=Some(pos);}
                    }
                }
            }
        }
        Self { routes, allowed, local, stops, boundary, sources, stop_routes, transfers, active_days,
            board_routes,entry_ready,exit_ready,exit_arrival,last_alight,cut_count,max_boardings }
    }
}

// Compute optimistic minimum ride counts, respecting directed footpaths and
// stop boarding/alighting permissions but ignoring all timetable times.
// Each pass uses only the previous round's ready labels, so no same-round
// transfer can accidentally consume an extra ride.
const UNREACHABLE:usize=usize::MAX;
fn boundary_distances(tt:&ZeroCopyTimetable<'_>,routes:&[usize],local:&[usize],
    transfers:&[Vec<(usize,u32)>],sources:&[usize],boundary:&[bool],max_boardings:usize)->(Vec<usize>,Vec<usize>,Vec<usize>) {
    let n=boundary.len();
    let mut entry_ready=vec![UNREACHABLE;n];
    let mut entry_arrival=vec![UNREACHABLE;n];
    let mut exit_ready=vec![UNREACHABLE;n];
    let mut exit_arrival=vec![UNREACHABLE;n];
    for &s in sources {entry_ready[local[s]]=0;}
    for (loc,&yes) in boundary.iter().enumerate(){if yes{exit_arrival[loc]=0;}}
    for k in 1..=max_boardings {
        for &r in routes {
            let pattern=tt.stops_on(RouteIdx(r as u32));
            let mut aboard=false;
            for (pos,s) in pattern.iter().enumerate() {
                let loc=local[s.location().idx()];
                if aboard && s.inbound(){entry_arrival[loc]=entry_arrival[loc].min(k);}
                if pos+1<pattern.len() && s.outbound() && entry_ready[loc]<k{aboard=true;}
            }
            let mut can_exit=false;
            for (pos,s) in pattern.iter().enumerate().rev(){
                let loc=local[s.location().idx()];
                if can_exit && s.outbound(){exit_ready[loc]=exit_ready[loc].min(k);}
                if pos>0 && s.inbound() && exit_arrival[loc]<k{can_exit=true;}
            }
        }
        for (from,links) in transfers.iter().enumerate(){
            for &(to,_) in links{
                entry_ready[to]=entry_ready[to].min(entry_arrival[from]);
                exit_arrival[from]=exit_arrival[from].min(exit_ready[to]);
            }
        }
    }
    (entry_ready,exit_ready,exit_arrival)
}

// Retain every position belonging to a ride with a possible entry prefix
// and exit suffix within the boarding budget. This is a necessary condition
// for every feasible internal ride, irrespective of service day or timing.
// We intentionally keep all transports on a surviving pattern. It is a
// certified superset, not a timetable-Pareto-minimal fill.
fn envelope_positions(board:&[usize],alight:&[usize])->Vec<u32>{
    debug_assert_eq!(board.len(),alight.len());
    let n=board.len();
    let mut keep=vec![false;n];
    let mut suffix=UNREACHABLE;
    for i in (0..n).rev(){
        if board[i].saturating_add(1).saturating_add(suffix)<=FILL_BOARDINGS{keep[i]=true;}
        suffix=suffix.min(alight[i]);
    }
    let mut prefix=UNREACHABLE;
    for i in 0..n{
        if prefix.saturating_add(1).saturating_add(alight[i])<=FILL_BOARDINGS{keep[i]=true;}
        prefix=prefix.min(board[i]);
    }
    keep.iter().enumerate().filter_map(|(i,&v)|v.then_some(i as u32)).collect()
}
fn structural_fill(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork,entry_ready:&[usize])->Vec<RouteEvents>{
    let mut events=Vec::new();
    for &r in &net.routes{
        let pattern=tt.stops_on(RouteIdx(r as u32));
        let board:Vec<_>=pattern.iter().enumerate().map(|(i,s)|
            if i+1<pattern.len() && s.outbound(){entry_ready[net.local[s.location().idx()]]}else{UNREACHABLE}).collect();
        let alight:Vec<_>=pattern.iter().enumerate().map(|(i,s)|
            if i>0 && s.inbound(){net.exit_arrival[net.local[s.location().idx()]]}else{UNREACHABLE}).collect();
        let positions=envelope_positions(&board,&alight);
        let range=tt.route_transport_ranges()[r];
        if positions.len()>=2 && range.from<range.to{
            // An unfinished-source structural envelope is valid on ALL
            // original operating days, never only on completed profile days.
            let (transports,service_days):(Vec<_>,Vec<_>)=(range.from..range.to)
                .filter_map(|t|{
                    let words=tt.bitfields()[tt.transport_traffic_days()[t as usize].idx()].words;
                    words.iter().any(|&word|word!=0).then_some((t,words))
                }).unzip();
            if !transports.is_empty(){
                events.push(RouteEvents{route:r as u32,groups:vec![TripGroup{positions,transports,service_days}]});
            }
        }
    }
    events.sort_unstable_by_key(|e|e.route);
    events
}

// Union completed temporal witnesses with the structural envelope of only
// the unfinished sources. Merge per original transport (not Cartesian
// products), then group equal stop sequences for the compressed index.
fn merge_source_coverage(mut witnesses:Witnesses,envelope:Vec<RouteEvents>)->Vec<RouteEvents>{
    for event in envelope{
        let trips=witnesses.entry(event.route as usize).or_default();
        for group in &event.groups{add_group_witnesses(trips,group);}
    }
    witnesses.into_iter().map(|(route,trips)|group_witnesses(route,trips)).collect()
}

// Every UTC departure day with the same sequence of service-day bitsets
// has identical feasible journeys up to MAX_PROFILE_DURATION after shifting
// by whole days. Include preceding service days for overnight events and
// following days for multi-day journeys. Compare full vectors, not hashes.
fn profile_day_count(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork)->usize{
    let days=tt.header().day_count as usize;
    let transports:Vec<TransportIdx>=net.routes.iter().flat_map(|&r| {
        let range=tt.route_transport_ranges()[r];
        (range.from..range.to).map(TransportIdx)
    }).collect();
    let back=transports.iter().filter_map(|&t| {
        Some((i64::from(tt.transport_first_dep_offset()[t.idx()].seconds())
            +i64::from(tt.events_for_transport(t)?.last()?.seconds())).div_euclid(DAY) as usize)
    }).max().unwrap_or(0);
    days+back
}

// Keep the previous equivalence implementation for tests and a future
// class-local sweep. A persistent cross-date rRAPTOR label cannot safely
// be lifted into every equivalent day without tracking its anchor class.
#[cfg(test)]
fn representative_days(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork)->Vec<usize> {
    let days=tt.header().day_count as usize;
    let back=profile_day_count(tt,net)-days;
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

// Section 4.2 of Delling et al. (ATMOS 2017): a fill-in ride must be
// preceded by an arrival on a route outside this cell. Initialize the source
// profile from THOSE arrival events, not departures of cell-local routes.
//
// We also include outside arrivals connected to the entry through a single
// directed footpath. The transfer cost uses the same minimum/prohibition rules
// as the online router; the resulting anchor is a ready-to-board time.
// Both same-platform and walking transfers are treated as entries.
//
// Calendar equivalence is applied only AFTER expanding real service dates.
// This can add conservative witnesses, but never invents a source entry by
// sampling an internal departure.
fn representative_external_arrival(
    arrival:i64, base:i64, days:&[usize],
) -> Option<i64> {
    let relative=arrival.checked_sub(base)?;
    let actual_day=usize::try_from(relative.div_euclid(DAY)).ok()?;
    let representative=*days.get(actual_day)?;
    base.checked_add(i64::try_from(representative).ok()?.checked_mul(DAY)?)?
        .checked_add(relative.rem_euclid(DAY))
}

// Build the mapping from outside arrival locations to cut-stop sources once.
// Only predecessor locations shared by multiple sources are worth caching.
// Physical arrival timestamps are independent of transfer costs and can be
// reused without accidentally treating walking as a free or repeated transfer.
fn incoming_predecessors(tt:&ZeroCopyTimetable<'_>,source:usize)->Vec<(usize,u32)> {
    let mut incoming=Vec::new();
    if let Some(d)=transfer_duration(tt,source,source,0){incoming.push((source,d));}
    for fp in tt.footpaths_to(LocationIdx(source as u32)){
        let from=fp.target().idx();
        if from==source{continue;}
        if let Some(d)=transfer_duration(tt,from,source,fp.seconds()){
            incoming.push((from,d));
        }
    }
    incoming.sort_unstable_by_key(|&(stop,duration)|(stop,duration));
    incoming.dedup_by_key(|v|v.0);
    incoming
}
fn outside_arrivals_at(
    tt:&ZeroCopyTimetable<'_>,net:&CellNetwork,from:usize,deadline:Instant,
)->Option<Vec<i64>>{
    let base=i64::from(tt.header().first_utc_day)*DAY;
    let mut arrivals=Vec::new();
    let mut active_days=HashMap::<usize,Vec<usize>>::new();
    for &route in tt.routes_at(LocationIdx(from as u32)){
        if net.allowed[route.idx()]{continue;}
        let stops=tt.stops_on(route);
        let range=tt.route_transport_ranges()[route.idx()];
        for (pos,stop) in stops.iter().enumerate().skip(1){
            if stop.location().idx()!=from || !stop.inbound(){continue;}
            for t in range.from..range.to{
                if Instant::now()>=deadline{return None;}
                let transport=TransportIdx(t);
                let event=transport_event_second(tt,route,transport,pos,true,base)?;
                let calendar=tt.transport_traffic_days()[transport.idx()].idx();
                let active=active_days.entry(calendar).or_insert_with(||{
                    (0..tt.header().day_count as usize)
                        .filter(|&day|tt.bitfields()[calendar].test(day)).collect()
                });
                for &day in active.iter(){
                    if let Some(arrival)=event.checked_add(day as i64*DAY){
                        arrivals.push(arrival);
                    }
                }
            }
        }
    }
    arrivals.sort_unstable();arrivals.dedup();
    Some(arrivals)
}
struct ExternalArrivalIndex {
    predecessors:HashMap<usize,Vec<(usize,u32)>>,
    cached:HashMap<usize,Vec<i64>>,
    shared_predecessors:usize,
    cached_events:usize,
}
impl ExternalArrivalIndex {
    fn build(tt:&ZeroCopyTimetable<'_>,net:&CellNetwork,deadline:Instant)->Self{
        let mut predecessors=HashMap::new();
        let mut frequency=HashMap::<usize,usize>::new();
        for &source in &net.sources{
            let incoming=incoming_predecessors(tt,source);
            for &(from,_) in &incoming{*frequency.entry(from).or_default()+=1;}
            predecessors.insert(source,incoming);
        }
        let mut shared:Vec<_>=frequency.into_iter().filter(|&(_,f)|f>1).collect();
        shared.sort_unstable_by_key(|&(from,f)|(std::cmp::Reverse(f),from));
        // Limit memory held alongside the per-worker label arrays. If a stop
        // exceeds this budget, its arrivals are computed on demand as before.
        let capacity=std::env::var("MHYPRAPTOR_EXTERNAL_CACHE_EVENTS").ok()
            .and_then(|s|s.parse::<usize>().ok()).unwrap_or(3_000_000);
        let mut cached=HashMap::new();
        let mut cached_events=0usize;
        for (from,_) in &shared{
            if cached_events>=capacity || Instant::now()>=deadline{break;}
            let Some(times)=outside_arrivals_at(tt,net,*from,deadline) else{break;};
            if times.len()>capacity-cached_events{continue;}
            cached_events+=times.len();
            cached.insert(*from,times);
        }
        eprintln!("HypRAPTOR outside-arrival cache: sources={} shared_predecessors={} cached_stops={} cached_physical_arrivals={} budget={}",
            net.sources.len(),shared.len(),cached.len(),cached_events,capacity);
        Self{predecessors,cached,shared_predecessors:shared.len(),cached_events}
    }
}
// The source-specific collection does not revisit external route/vehicle
// calendars for predecessor locations already present in the bounded cache.
fn external_arrival_anchors(
    tt:&ZeroCopyTimetable<'_>,net:&CellNetwork,source:usize,days:&[usize],
    cache:Option<&ExternalArrivalIndex>,deadline:Instant,
)->Option<Vec<i64>> {
    let mut times=Vec::new();
    let base=i64::from(tt.header().first_utc_day)*DAY;
    let incoming=cache.and_then(|i|i.predecessors.get(&source)).cloned()
        .unwrap_or_else(||incoming_predecessors(tt,source));
    for (from,duration) in incoming{
        if Instant::now()>=deadline{return None;}
        let raw=match cache.and_then(|i|i.cached.get(&from)){
            Some(events)=>std::borrow::Cow::Borrowed(events.as_slice()),
            None=>std::borrow::Cow::Owned(outside_arrivals_at(tt,net,from,deadline)?),
        };
        for &arrival in raw.iter(){
            if let Some(ready)=arrival.checked_add(i64::from(duration)){
                if let Some(anchor)=representative_external_arrival(ready,base,days){
                    times.push(anchor);
                }
            }
        }
    }
    times.sort_unstable_by(|a,b|b.cmp(a));times.dedup();
    Some(times)
}
// rRAPTOR dominance optimization: if an earlier external arrival allows
// exactly the same first internal boarding events as a later arrival, it
// cannot contribute a new nondominated internal journey. No source labels
// are discarded: the caller still sweeps retained anchors latest first.
fn first_boarding_breakpoints(
    external_desc:&[i64], departures_asc:&[i64],
)->Vec<i64>{
    let mut kept=Vec::new();
    let mut later=i64::MAX;
    for &anchor in external_desc{
        let a=departures_asc.partition_point(|&t|t<anchor);
        let b=departures_asc.partition_point(|&t|t<later);
        if a<b{
            kept.push(anchor);
            later=anchor;
        }
    }
    kept
}
fn internal_departure_times(
    tt:&ZeroCopyTimetable<'_>,net:&CellNetwork,source:usize,days:&[usize],deadline:Instant,
)->Option<Vec<i64>>{
    let base=i64::from(tt.header().first_utc_day)*DAY;
    let mut events=Vec::new();
    for &r in &net.stop_routes[net.local[source]]{
        let route=RouteIdx(r as u32);
        let stops=tt.stops_on(route);
        let transports=tt.route_transport_ranges()[r];
        for (pos,stop) in stops.iter().enumerate(){
            if pos+1==stops.len()||stop.location().idx()!=source||!stop.outbound(){continue;}
            for t in transports.from..transports.to{
                if Instant::now()>=deadline{return None;}
                let transport=TransportIdx(t);
                let Some(event)=transport_event_second(tt,route,transport,pos,false,base) else{return None;};
                let calendar=tt.transport_traffic_days()[transport.idx()].idx();
                if let Some(active)=net.active_days.get(&calendar){
                    for &day in active{
                        if let Some(departure)=event.checked_add(day as i64*DAY)
                            .and_then(|t|representative_external_arrival(t,base,days)){
                            events.push(departure);
                        }
                    }
                }
            }
        }
    }
    events.sort_unstable();events.dedup();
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
    for _ in 0..net.max_boardings {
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
    net.boundary.iter().enumerate().filter_map(|(loc,&exit)|(exit && arrived[loc]).then_some(loc)).collect()
}

// Scratch capacity is reused by Rayon workers across many independent
// cut-stop sources. Only labels within the SAME source persist across the
// descending rRAPTOR anchors. Cross-source labels are explicitly reset.
// Prefix minimum arrival time by number of boardings, persisted across
// descending anchor times. This avoids an O(boardings) reduction per target
// on every RAPTOR round.
fn record_profile_arrival(prefix:&mut [Vec<i64>],round:usize,stop:usize,time:i64){
    for row in prefix.iter_mut().skip(round){row[stop]=row[stop].min(time);}
}
struct ProfileWorkspace {
    ready:Vec<Vec<Label>>,
    arrival:Vec<Vec<i64>>,
    best_prefix:Vec<Vec<i64>>,
    marked:Vec<bool>,
    scan_routes:Vec<usize>,
    first_mark:Vec<usize>,
    stats:RaptorStats,
    improved:Vec<Label>,
    touched:Vec<usize>,
    remaining:Vec<usize>,
    changed:Vec<usize>,
    // Incremental first-ride selection, isolated to one source profile.
    // k=1 uses only the source's ready label, hence the selected trip for
    // (route, FIFO chain, boarding position) changes monotonically as
    // external arrivals are swept latest first.
    first_selected:HashMap<(usize,usize,usize),(u32,usize)>,
    first_round_scans:u64,
    first_round_reused:u64,
    raw_anchors:u64,
    skipped_anchors:u64,
}
impl ProfileWorkspace {
    fn new(stops:usize,routes:usize)->Self{
        Self::with_boardings(stops,routes,FILL_BOARDINGS)
    }
    fn with_boardings(stops:usize,routes:usize,max_boardings:usize)->Self{
        Self{
            ready:vec![vec![Label::default();stops];max_boardings+1],
            arrival:vec![vec![NEVER;stops];max_boardings+1],
            best_prefix:vec![vec![NEVER;stops];max_boardings+1],
            marked:vec![false;stops],
            scan_routes:Vec::new(),
            first_mark:vec![UNREACHABLE;routes],
            stats:RaptorStats::default(),
            improved:vec![Label::default();stops],
            touched:Vec::new(),
            remaining:Vec::new(),
            changed:Vec::new(),
            first_selected:HashMap::new(),
            first_round_scans:0,
            first_round_reused:0,
            raw_anchors:0,
            skipped_anchors:0,
        }
    }
    fn reset(&mut self){
        for row in &mut self.ready{row.fill(Label::default());}
        for row in &mut self.arrival{row.fill(NEVER);}
        for row in &mut self.best_prefix{row.fill(NEVER);}
        self.marked.fill(false);
        self.scan_routes.clear();
        self.first_mark.fill(UNREACHABLE);
        self.stats=RaptorStats::default();
        self.improved.fill(Label::default());
        self.touched.clear();
        self.remaining.clear();
        self.changed.clear();
        self.first_selected.clear();
        self.first_round_scans=0;
        self.first_round_reused=0;
        self.raw_anchors=0;
        self.skipped_anchors=0;
    }
}
fn profile_source(
    tt: &ZeroCopyTimetable<'_>, transports: &TransportIndex, net: &CellNetwork,
    source: usize, days: &[usize], horizon: i64, deadline: Instant,
    cache:Option<&ExternalArrivalIndex>,incident:bool,workspace:&mut ProfileWorkspace,
    retained: &mut [bool], retained_count: &mut usize, anchor_count: &mut u64, witnesses:&mut Witnesses,
) -> bool {
    workspace.reset();
    if Instant::now() >= deadline {return false;}
    // Paper §4.2: the evaluated incident-cell variant initializes regular
    // rRAPTOR at the source's internal departure events. Arrival-based
    // initialization applies to the separate one-cell variant.
    let Some(mut times)= (if incident {
        internal_departure_times(tt,net,source,days,deadline)
    }else{
        external_arrival_anchors(tt,net,source,days,cache,deadline)
    }) else{return false;};
    if incident {times.sort_unstable_by(|a,b|b.cmp(a));times.dedup();}
    workspace.raw_anchors=times.len() as u64;
    if times.is_empty(){return true;}
    let times=if !incident && times.len()>=64{
        let Some(boardings)=internal_departure_times(tt,net,source,days,deadline) else{return false;};
        let reduced=first_boarding_breakpoints(&times,&boardings);
        workspace.skipped_anchors=(times.len()-reduced.len()) as u64;
        reduced
    }else{times};
    if times.is_empty(){return true;}
    let targets=possible_targets(tt,net,source);
    if targets.is_empty(){return true;}
    let ProfileWorkspace {ready,arrival,best_prefix,marked,scan_routes,first_mark,stats,
        improved,touched,remaining,changed,first_selected,first_round_scans,first_round_reused,..}=workspace;
    remaining.reserve(targets.len());
    // rRAPTOR processes externally reachable ready times latest first and
    // reuses all previous-round labels across anchors. Waiting is permitted.
    for &anchor in &times {
        if Instant::now() >= deadline { return false; }
        *anchor_count += 1;
        let anchor_horizon=horizon.min(anchor.saturating_add(MAX_PROFILE_DURATION));
        let src = net.local[source];
        ready[0][src] = Label { time: anchor, path: PathWitness::default() };
        // A physical return to the entry may enable an outgoing transfer
        // which is not possible from the previous external platform.
        // Only transfer-ready round zero is initialized; physical arrival is not.
        changed.clear(); changed.push(src);
        remaining.clear();remaining.extend_from_slice(&targets);
        for k in 1..=net.max_boardings {
            if changed.is_empty() { break; }
            if Instant::now() >= deadline { return false; }
            // Appendix B destination bound: all destinations already have
            // a witness using fewer boardings. A later arrival cannot
            // improve any of those Pareto objectives. Unreachable targets
            // retain the ordinary horizon.
            let bound=if k==1 {
                anchor_horizon
            } else {
                let earliest=changed.iter().map(|&loc|ready[k-1][loc].time).min().unwrap_or(NEVER);
                remaining.retain(|&loc|best_prefix[k-1][loc]>earliest);
                if remaining.is_empty(){break;}
                remaining.iter().map(|&loc|best_prefix[k-1][loc])
                    .max().unwrap_or(NEVER).min(anchor_horizon)
            };
            let left=net.max_boardings-k;
            // All rounds, including the first, use the same FIFO RAPTOR
            // scanner. At k=1 the only ready label is the external-arrival
            // source; at later rounds the marked labels come from transfers.
            debug_assert!(touched.is_empty());
            if k==1 {
                // rRAPTOR latest-first sweep: only newly enabled first rides
                // can improve a one-boarding profile. An unchanged selected
                // trip has already propagated every downstream arrival in
                // a later (more restrictive) source profile, so rescan only
                // its newly selected predecessor when the anchor decreases.
                //
                // Use the same calendar-aware FIFO selector as the ordinary
                // scanner. The source is the sole marked stop in round one;
                // later rounds keep the original route scanner and transfers.
                for &(r,pos) in &net.board_routes[src] {
                    let Some(last)=net.last_alight[r][left] else{continue;};
                    if last<=pos{continue;}
                    let route=RouteIdx(r as u32);
                    let stops=tt.stops_on(route);
                    for (chain_id,chain) in transports.chains(route).iter().enumerate() {
                        if Instant::now()>=deadline{return false;}
                        let Some(selected)=chain.select(
                            tt,pos*2,anchor,false,bound,0,stats
                        ) else {continue;};
                        let key=(r,chain_id,pos);
                        let identity=(selected.transport.0,selected.start_day);
                        if first_selected.get(&key)==Some(&identity){
                            *first_round_reused+=1;
                            continue;
                        }
                        first_selected.insert(key,identity);
                        *first_round_scans+=1;
                        stats.routes_scanned+=1;
                        let midnight=(i64::from(tt.header().first_utc_day)
                            +selected.start_day as i64)*DAY;
                        for (alight,stop) in stops.iter().enumerate()
                            .take(last+1).skip(pos+1) {
                            stats.stop_events_scanned+=1;
                            if !stop.inbound(){continue;}
                            let loc=net.local[stop.location().idx()];
                            if net.exit_arrival[loc]>left{continue;}
                            let Some(time)=transport_event_second(
                                tt,route,selected.transport,alight,true,midnight
                            ) else{return false;};
                            if time>bound || time>=arrival[0][loc]
                                || time>=arrival[1][loc]
                                || time>=improved[loc].time {continue;}
                            if improved[loc].time==NEVER{touched.push(loc);}
                            improved[loc]=Label{
                                time,
                                path:PathWitness::default().append(Ride{
                                    route:r as u32,
                                    transport:selected.transport.0,
                                    service_day:u16::try_from(selected.start_day).expect("valid service day"),
                                    board:pos as u32,
                                    alight:alight as u32,
                                }),
                            };
                            stats.labels_improved+=1;
                        }
                    }
                }
                changed.clear();
            } else {
                changed.retain(|&loc|ready[k-1][loc].time<=bound);
                if changed.is_empty(){break;}
                for &loc in changed.iter() {
                    if net.exit_ready[loc]>left+1{continue;}
                    marked[loc]=true;
                    for &(r,pos) in &net.board_routes[loc]{
                        if net.last_alight[r][left].is_none_or(|last|last<=pos){continue;}
                        if first_mark[r]==UNREACHABLE{scan_routes.push(r);}
                        first_mark[r]=first_mark[r].min(pos);
                    }
                }
                // Canonical tie order, but no sorting repeated route IDs.
                scan_routes.sort_unstable();
                for (i,&r) in scan_routes.iter().enumerate() {
                    if i%128==0 && Instant::now()>=deadline{return false;}
                    stats.routes_scanned+=1;
                    let route=RouteIdx(r as u32);
                    let stops=tt.stops_on(route);
                    let first=std::mem::replace(&mut first_mark[r],UNREACHABLE);
                    let last=net.last_alight[r][left].expect("marked route has useful exit");
                    for chain in transports.chains(route) {
                        let mut onboard:Option<(SelectedTransport,u32,PathWitness)>=None;
                        for (pos,stop) in stops.iter().enumerate().take(last+1).skip(first) {
                            stats.stop_events_scanned+=1;
                            let loc=net.local[stop.location().idx()];
                            if pos>0 && stop.inbound() && net.exit_arrival[loc]<=left {
                                if let Some((selected,board,previous))=&onboard {
                                    let midnight=(i64::from(tt.header().first_utc_day)+selected.start_day as i64)*DAY;
                                    let Some(time)=transport_event_second(tt,route,selected.transport,pos,true,midnight) else{return false;};
                                    if time<=bound && (0..=k).all(|j|time<arrival[j][loc]) && time<improved[loc].time {
                                        if improved[loc].time==NEVER{touched.push(loc);}
                                        improved[loc]=Label{time,path:(*previous).append(Ride{route:r as u32,transport:selected.transport.0,service_day:u16::try_from(selected.start_day).expect("valid service day"),board:*board,alight:pos as u32})};
                                        stats.labels_improved+=1;
                                    }
                                }
                            }
                            if !marked[loc] || !stop.outbound() || pos>=last{continue;}
                            let previous=&ready[k-1][loc];
                            if previous.time==NEVER{continue;}
                            if let Some((on,_,_))=&onboard {
                                let midnight=(i64::from(tt.header().first_utc_day)+on.start_day as i64)*DAY;
                                let Some(dep)=transport_event_second(tt,route,on.transport,pos,false,midnight) else{return false;};
                                if dep<=previous.time{continue;}
                            }
                            let Some(selected)=chain.select(tt,pos*2,previous.time,false,bound,0,stats) else{continue;};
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
                record_profile_arrival(best_prefix,k,loc,label.time);
                let path = &label.path;
                if net.boundary[loc] {
                    retain_path(path,retained,retained_count,witnesses);
                }
                // No transfer expansion after the last allowed ride.
                if left==0{continue;}
                for &(local,duration) in &net.transfers[loc] {
                    stats.footpath_edges_examined+=1;
                    if net.exit_ready[local]>left{continue;}
                    let time=label.time.saturating_add(i64::from(duration));
                    if (0..=k).all(|j|time<ready[j][local].time) {
                        ready[k][local]=Label{time,path:*path};
                        changed.push(local);
                        stats.labels_improved+=1;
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
    cuts: &CutStops, cell: usize, horizon: i64, deadline: Instant, incident:bool,diagnostic_mask:u64,max_boardings:usize,
) -> Fill {
    let detailed=std::env::var("MHYPRAPTOR_FILL_DIAGNOSTICS").as_deref()==Ok("1");
    let net = CellNetwork::with_boardings(tt,routes,cuts,cell,max_boardings);
    let envelope=if incident{Vec::new()}else{structural_fill(tt,&net,&net.entry_ready)};
    let envelope_routes=envelope.len();
    let envelope_events:u64=envelope.iter().flat_map(|e|&e.groups).map(|g|g.positions.len() as u64*g.transports.len() as u64).sum();
    eprintln!("HypRAPTOR structural cell={cell} routes={envelope_routes}/{} retained_trip_events={envelope_events} entries={} exits={}",net.routes.len(),net.sources.len(),net.boundary.iter().filter(|&&x|x).count());
    struct Accumulator {
        retained:Vec<bool>,
        count:usize,
        completed:HashSet<usize>,
        attempted:usize,
        anchors:u64,
        witnesses:Witnesses,
        scans:u64,
        events:u64,
        lookups:u64,
        probes:u64,
        labels:u64,
        walks:u64,
        raw_anchors:u64,
        skipped_anchors:u64,
        first_round_scans:u64,
        first_round_reused:u64,
        last_log:Instant,
    }
    let accumulator=Mutex::new(Accumulator{
        retained:vec![false;net.allowed.len()],count:0,completed:HashSet::new(),
        attempted:0,anchors:0,witnesses:Witnesses::new(),
        scans:0,events:0,lookups:0,probes:0,labels:0,walks:0,
        raw_anchors:0,skipped_anchors:0,
        first_round_scans:0,first_round_reused:0,last_log:Instant::now(),
    });
    // Even a single shared entry/exit can require a ride: preserve physical
    // arrivals separately from entry readiness (directed transfer context).
    if !net.sources.is_empty() && net.boundary.iter().any(|&v|v) && (incident || !envelope.is_empty()) {
        // Exact service days are required for the persistent profile sweep:
        // equivalent-day compression alone would omit witnesses for skipped
        // dates. An identity mapping preserves real UTC anchor timestamps.
        let days=(0..profile_day_count(tt,&net)).collect::<Vec<_>>();
        eprintln!("mhypraptor {} profiles: exact_utc_days={} service_days={} routes={}",if incident{"incident-departure"}else{"external-arrival"},days.len(),tt.header().day_count,net.routes.len());
        let arrival_cache=(!incident).then(||ExternalArrivalIndex::build(tt,&net,deadline));
        // Source profiles are independent. Rayon dynamically schedules the
        // entire source iterator rather than waiting for a fixed-size batch's
        // slowest source. for_each_init amortizes workspace allocations across
        // tasks; only completed per-source witnesses are published.
        net.sources.par_iter().for_each_init(
            ||ProfileWorkspace::with_boardings(net.stops.len(),net.allowed.len(),net.max_boardings),
            |workspace,&source|{
                let mut mask=vec![false;net.allowed.len()];
                let mut found=0;
                let mut anchors=0;
                let mut events=Witnesses::new();
                let done=profile_source(tt,transports,&net,source,&days,horizon,
                    deadline,arrival_cache.as_ref(),incident,workspace,&mut mask,&mut found,&mut anchors,&mut events);
                let mut acc=accumulator.lock().expect("HypRAPTOR fill accumulator poisoned");
                acc.attempted+=1;
                acc.anchors+=anchors;
                acc.raw_anchors+=workspace.raw_anchors;
                acc.skipped_anchors+=workspace.skipped_anchors;
                acc.first_round_scans+=workspace.first_round_scans;
                acc.first_round_reused+=workspace.first_round_reused;
                acc.scans+=workspace.stats.routes_scanned;
                acc.events+=workspace.stats.stop_events_scanned;
                acc.lookups+=workspace.stats.transport_lookup_calls;
                acc.probes+=workspace.stats.transport_lookup_probes;
                acc.labels+=workspace.stats.labels_improved;
                acc.walks+=workspace.stats.footpath_edges_examined;
                if done{
                    acc.completed.insert(source);
                    let (mut tuples,mut added)=(0u64,0u64);
                    for (r,trips) in events{
                        let (a,b)=merge_trip_witnesses(acc.witnesses.entry(r).or_default(),trips,detailed);
                        tuples+=a;added+=b;
                    }
                    if detailed{
                        eprintln!("HypRAPTOR source diagnostics: {}",serde_json::json!({
                            "source":source,"name":tt.get_string(tt.location_name()[source]),
                            "incident_mask":format!("{diagnostic_mask:#x}"),"complete":true,
                            "retained_tuples":tuples,"new_tuples_within_group":added,
                            "overlap_tuples":tuples-added,"anchors":anchors,"routes":found,
                            "scans":workspace.stats.routes_scanned,"slots":workspace.stats.stop_events_scanned,
                            "lookups":workspace.stats.transport_lookup_calls,"probes":workspace.stats.transport_lookup_probes}));
                    }
                    for &r in &net.routes{
                        if mask[r] && !acc.retained[r]{
                            acc.retained[r]=true;
                            acc.count+=1;
                        }
                    }
                }
                if acc.last_log.elapsed()>=Duration::from_secs(10)
                    || acc.attempted==net.sources.len(){
                    acc.last_log=Instant::now();
                    eprintln!("HypRAPTOR fill progress: attempted={}/{} completed={} anchors={} raw_anchors={} skipped_first_boarding={} first_round_new={} first_round_reused={} routes={}/{} scans={} stop_events={} lookups={} probes={} improved_labels={} transfers={}",
                        acc.attempted,net.sources.len(),acc.completed.len(),acc.anchors,
                        acc.raw_anchors,acc.skipped_anchors,acc.first_round_scans,
                        acc.first_round_reused,acc.count,net.routes.len(),
                        acc.scans,acc.events,acc.lookups,acc.probes,acc.labels,acc.walks);
                }
            }
        );
    }
    let acc=accumulator.into_inner().expect("HypRAPTOR fill accumulator poisoned");
    let sources_completed=acc.completed.len();
    let anchor_count=acc.anchors;
    let count=acc.count;
    let complete=sources_completed==net.sources.len();
    let completed_sources=acc.completed;
    let witnesses=acc.witnesses;
    let events=if complete {
        witnesses.into_iter().map(|(route,trips)|group_witnesses(route,trips)).collect::<Vec<_>>()
    }else{
        // Completed sources retain their timetable witnesses. Only sources
        // without a finished profile need the broader structural certificate.
        let pending:Vec<_>=net.sources.iter().copied().filter(|s|!completed_sources.contains(s)).collect();
        let residual=if incident{Vec::new()}else if completed_sources.is_empty(){envelope}else{
            let (entry,_,_)=boundary_distances(tt,&net.routes,&net.local,&net.transfers,&pending,&net.boundary,net.max_boardings);
            structural_fill(tt,&net,&entry)
        };
        eprintln!("HypRAPTOR source coverage cell={cell} temporal_sources={} structural_sources={} residual_routes={}",completed_sources.len(),pending.len(),residual.len());
        merge_source_coverage(witnesses,residual)
    };
    let routes=events.iter().map(|e|e.route).collect();
    Fill { routes, events, complete, structural_coverage:!complete, cutstops:net.cut_count, sources_completed, witnessed_routes:count, anchors:anchor_count }
}

// Paper §4.2, first/evaluated variant: one rRAPTOR profile per cut stop,
// restricted to the union of *all cells incident to that cut stop*.
// Group sources by identical incident-cell masks to amortize the expensive
// route/footpath adjacency and timetable-calendar preprocessing.
//
// This is deliberately distinct from the optional one-cell/arrival variant.
// Each cut stop is processed in exactly one incident group, not once per cell.
// A failed group conservatively leaves each affected cell fully available.
fn compute_incident_fills(
    tt:&ZeroCopyTimetable<'_>,transports:&TransportIndex,
    cells:&[u8],groups:&[Vec<usize>],cuts:&CutStops,
    horizon:i64,deadline:Instant,pool:&rayon::ThreadPool,
    group_parallelism:usize,
)->Vec<Fill>{
    let n=groups.len();
    let detailed=std::env::var("MHYPRAPTOR_FILL_DIAGNOSTICS").as_deref()==Ok("1");
    let mut by_mask=BTreeMap::<u64,Vec<usize>>::new();
    for stop in 0..tt.coordinates().len(){
        let mut incident=cuts.entry[stop]|cuts.exit[stop];
        if incident==0{continue;}
        // Include every cell containing a route at this stop, as in §4.3.
        // This also handles cut stops at interchanges/major hubs.
        for &route in tt.routes_at(LocationIdx(stop as u32)){
            incident|=1u64<<cells[route.idx()];
        }
        by_mask.entry(incident).or_default().push(stop);
    }
    let tasks=by_mask.into_iter().map(|(mask,sources)|{
        let mut routes=Vec::new();
        for (c,rs) in groups.iter().enumerate(){
            if mask&(1u64<<c)!=0{routes.extend_from_slice(rs);}
        }
        routes.sort_unstable();
        let mut entry=vec![0u64;tt.coordinates().len()];
        for &stop in &sources{entry[stop]=1;}
        let exit=(0..entry.len()).map(|stop|{
            u64::from((cuts.entry[stop]|cuts.exit[stop])&mask!=0)
        }).collect();
        (mask,routes,CutStops{entry,exit,diagnostics:serde_json::Value::Null},sources.len())
    }).collect::<Vec<_>>();
    eprintln!("HypRAPTOR incident-cell rRAPTOR: cut_sources={} incident_groups={} parallel_groups={}",
        tasks.iter().map(|t|t.3).sum::<usize>(),tasks.len(),group_parallelism);
    let mut merged=(0..n).map(|_|Witnesses::new()).collect::<Vec<_>>();
    let mut complete=vec![true;n];
    let mut completed_sources=vec![0usize;n];
    let mut anchors=vec![0u64;n];
    for chunk in tasks.chunks(group_parallelism.max(1)){
        let done=pool.install(||chunk.par_iter().map(|(mask,routes,local_cuts,expected)|{
            let begin=Instant::now();
            let f=compute_fill(tt,transports,routes.clone(),local_cuts,0,horizon,deadline,true,*mask,FILL_BOARDINGS);
            (*mask,*expected,f,begin.elapsed().as_secs_f64())
        }).collect::<Vec<_>>());
        for (mask,expected,f,seconds) in done{
            eprintln!("HypRAPTOR incident group mask={mask:#x} sources={}/{} complete={} witnesses={} routes={} seconds={seconds:.2}",
                f.sources_completed,expected,f.complete,f.witnessed_routes,f.routes.len());
            for c in 0..n{
                if mask&(1u64<<c)==0{continue;}
                complete[c]&=f.complete && f.sources_completed==expected;
                completed_sources[c]+=f.sources_completed;
                anchors[c]+=f.anchors;
            }
            // We keep witnesses only from fully computed groups. If any
            // incident group failed, its cells retain every original route
            // instead of publishing a speculative incomplete certificate.
            if !f.complete{continue;}
            let (mut tuples,mut added)=(0u64,0u64);
            for event in f.events{
                let c=cells[event.route as usize] as usize;
                let by_route=merged[c].entry(event.route as usize).or_default();
                for g in &event.groups{
                    let (a,b)=add_group_witnesses_counted(by_route,g,detailed);
                    tuples+=a;added+=b;
                }
            }
            if detailed{
                eprintln!("HypRAPTOR group diagnostics: {}",serde_json::json!({
                    "incident_mask":format!("{mask:#x}"),"sources":expected,"retained_tuples":tuples,
                    "new_tuples_global_merge":added,"overlap_tuples":tuples-added,"seconds":seconds}));
            }
        }
    }
    (0..n).map(|c|{
        let cutstops=cuts.entry.iter().zip(&cuts.exit).filter(|(a,b)|(**a|**b)&(1u64<<c)!=0).count();
        if !complete[c]{
            // Retain all original routes in the incomplete cell: the runtime
            // selects a full scan and never trusts partial incident profiles.
            let routes=groups[c].iter().map(|&r|r as u32).collect();
            return Fill{routes,events:Vec::new(),complete:false,structural_coverage:false,
                cutstops,sources_completed:completed_sources[c],
                witnessed_routes:merged[c].len(),anchors:anchors[c]};
        }
        let events=std::mem::take(&mut merged[c]).into_iter()
            .map(|(r,trips)|group_witnesses(r,trips)).collect::<Vec<_>>();
        let routes=events.iter().map(|e|e.route).collect::<Vec<_>>();
        Fill{witnessed_routes:routes.len(),routes,events,complete:true,
            structural_coverage:false,cutstops,sources_completed:completed_sources[c],
            anchors:anchors[c]}
    }).collect()
}

// Daily slots count chains active on each UTC transport-start day.
// A globally shared consolidated chain is counted only once.
fn write_fragmentation_diagnostics(output:&Path,tt:&ZeroCopyTimetable<'_>,
    transports:&TransportIndex,idx:&Index,sparse:&[Option<SparseRoute>],
    pure:&[PureRoute],shared:&[bool],costs:&[usize],cuts:&CutStops)->Result<()>{
    let level=&idx.levels[0];
    let days=tt.header().day_count as usize;
    let mut full_daily=vec![vec![0u64;days];level.cell_count];
    let mut group_daily=vec![vec![0u64;days];level.cell_count];
    let mut rows=Vec::new();
    let mut ranked=Vec::new();
    let instances=route_instances(tt);
    for (r,&cell) in level.cells.iter().enumerate(){
        let route=RouteIdx(r as u32);
        let stops=tt.stops_on(route);
        let chains=transports.chains(route);
        let full=stops.len()*chains.len();
        for c in chains{
            let mut mask=TrafficDays::default();
            for &calendar in c.calendars.iter(){mask.or_assign(&tt.bitfields()[calendar.idx()]);}
            for day in 0..days{if mask.test(day){full_daily[cell as usize][day]+=stops.len() as u64;}}
        }
        let (mut groups,mut compact,mut group_chains)=(0usize,0usize,0usize);
        let mut unique=HashSet::<u32>::new();
        let (mut retained_instances,mut retained_events)=(0u64,0u64);
        if let Some(s)=&sparse[r]{
            groups=s.groups.len();
            for (g_id,g) in s.groups.iter().enumerate(){
                compact+=g.stops.len()*g.chains.len();
                group_chains+=g.chains.len();
                for c in &g.chains{
                    let mut chain_days=TrafficDays::default();
                    for &t in c.transports.iter(){
                        unique.insert(t.0);
                        let mask=&s.service_days[s.group_mask_id(t,g_id).expect("group calendar") as usize];
                        chain_days.or_assign(mask);
                        let active=mask.words.iter().map(|w|u64::from(w.count_ones())).sum::<u64>();
                        retained_instances+=active;
                        retained_events+=active*g.stops.len() as u64;
                    }
                    for day in 0..days{if chain_days.test(day){group_daily[cell as usize][day]+=g.stops.len() as u64;}}
                }
            }
        }
        let boundaries=stops.iter().filter(|s|{
            let loc=s.location().idx();
            (cuts.entry[loc]|cuts.exit[loc])&(1u64<<cell)!=0
        }).count();
        rows.push(serde_json::json!({"route":r,"cell":cell,"stops":stops.len(),
            "boundary_positions":boundaries,"full_chains":chains.len(),"full_slots":full,
            "original_trip_instances":instances[r],"original_transport_columns":tt.route_transport_ranges()[r].to-tt.route_transport_ranges()[r].from,
            "retained_transports":unique.len(),"retained_trip_instances":retained_instances,
            "retained_service_stop_events":retained_events,"reduced_groups":groups,"preconsolidation_chains":group_chains,
            "preconsolidation_slots":compact,"shared_origin":shared[r],
            "two_day_consolidated_slots_if_unshared":if shared[r]{None}else{Some(costs[r])},
            "cost_guard_expands":!shared[r] && sparse[r].is_some() && prefer_full_scan(full,costs[r])}));
        ranked.push((compact as i64-full as i64,r));
    }
    ranked.sort_unstable_by(|a,b|b.cmp(a));
    let top=ranked.iter().take(100).map(|&(extra,r)|{
        let stops=tt.stops_on(RouteIdx(r as u32)).iter().map(|s|{
            let loc=s.location().idx();
            serde_json::json!({"location":loc,"name":tt.get_string(tt.location_name()[loc])})
        }).collect::<Vec<_>>();
        serde_json::json!({"route":r,"extra_preconsolidation_slots":extra,"stop_sequence":stops})
    }).collect::<Vec<_>>();
    let mut pure_daily=vec![0u64;days];
    let mut columns=BTreeMap::<usize,u64>::new();
    let mut pure_origins=Vec::new();
    for (id,r) in pure.iter().enumerate(){
        let mut origins=r.members.iter().map(|m|m.route.0).collect::<Vec<_>>();
        origins.sort_unstable();origins.dedup();
        pure_origins.push(serde_json::json!({"id":id,"origins":origins,"cells":format!("{:#x}",r.cells),
            "stops":r.stop_count,"chains":r.chains.len()}));
        for chain in &r.chains{
            *columns.entry(chain.transport.transports.len()).or_default()+=1;
            let mut mask=TrafficDays::default();
            for &id in chain.mask_ids.iter(){mask.or_assign(&chain.service_days[id as usize]);}
            for day in 0..days{if mask.test(day){pure_daily[day]+=chain.positions.len() as u64;}}
        }
    }
    let report=serde_json::json!({"first_utc_day":tt.header().first_utc_day,"day_count":days,
        "per_cell_original_daily_chain_slots":full_daily,
        "per_cell_reduced_group_daily_chain_slots_before_global_consolidation":group_daily,
        "global_consolidated_daily_chain_slots":pure_daily,"consolidated_columns_histogram":columns,
        "singleton_chains":columns.get(&1).copied().unwrap_or(0),
        "routes":rows,"top_100_preconsolidation_expansions":top,"pure_route_provenance":pure_origins});
    std::fs::write(output.with_extension("fragmentation-diagnostics.json"),serde_json::to_vec(&report)?)?;
    Ok(())
}

// Fail before partitioning or an hours-long fill if Gentian produced a
// malformed v6 timing profile. Validate each interned profile only once,
// using decoded elapsed seconds (not the packed Delta representation).
fn validate_profile_event_order(offsets:&[u32],events:&[super::timetable::Delta])->Result<()>{
    for (profile,range) in offsets.windows(2).enumerate(){
        let row=events.get(range[0] as usize..range[1] as usize)
            .context("invalid timing profile range")?;
        for (slot,pair) in row.windows(2).enumerate(){
            ensure!(pair[0].seconds()<=pair[1].seconds(),
                "timing profile {profile} events {slot}/{} run backwards: {} > {} seconds; rebuild timetable with corrected Gentian (arrival before departure at intermediate stops)",
                slot+1,pair[0].seconds(),pair[1].seconds());
        }
    }
    Ok(())
}

pub fn build_for_timetable(timetable: &Path, output: &Path) -> Result<()> {
    let mapped = super::timetable_mmap::MappedTimetable::open(timetable)?;
    let tt = mapped.view()?;
    validate_profile_event_order(tt.timing_profile_offsets(),tt.timing_profile_events())
        .context("validate timetable before HypRAPTOR preprocessing")?;
    let topology = super::routing_index::load(timetable,&tt)?;
    let transports = topology.transport_index();
    let route_count=tt.route_transport_ranges().len();
    ensure!(route_count>0,"no routes to partition");
    let mut partitions=Vec::new();
    for (cells,core_cell,hypergraph_cuts) in kahypar_partitions(&tt,&transports,output)? {
        let count=usize::from(*cells.iter().max().unwrap())+1;
        let mut groups=vec![Vec::new();count];
        for (r,&c) in cells.iter().enumerate() {groups[usize::from(c)].push(r);}
        let cuts=cutstops(&tt,&cells);
        let boundary_report=serde_json::json!({"partition_footpath_limit_m":partition_footpath_limit()?,"core_cell":core_cell,"boundary":&cuts.diagnostics});
        eprintln!("HypRAPTOR boundary diagnostics: {boundary_report}");
        std::fs::write(output.with_extension("boundary-diagnostics.json"),serde_json::to_vec_pretty(&boundary_report)?)?;
        eprintln!("mhypraptor KaHyPar partition cells={} unique_cutstops={} route_counts={:?}",
            count,cuts.entry.iter().zip(&cuts.exit).filter(|(a,b)|**a|**b!=0).count(),groups.iter().map(Vec::len).collect::<Vec<_>>());
        eprintln!("HypRAPTOR cut memberships per cell={:?}",(0..count).map(|c|cuts.entry.iter().zip(&cuts.exit).filter(|(a,b)|(**a|**b)&(1u64<<c)!=0).count()).collect::<Vec<_>>());
        partitions.push((cells,groups,cuts,core_cell,hypergraph_cuts));
    }
    if std::env::var("MHYPRAPTOR_PARTITION_ONLY").as_deref()==Ok("1"){
        eprintln!("HypRAPTOR partition-only diagnostic complete");
        return Ok(());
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
    // 0 disables the application-level deadline. GitHub Actions itself still
    // enforces its maximum job execution time (six hours on hosted runners).
    let total_budget=std::env::var("MHYPRAPTOR_FILL_BUDGET_SECONDS")
        .ok().map(|s|s.parse::<u64>()).transpose()?.unwrap_or(0);
    let unlimited=total_budget==0;
    let deadline=Instant::now()+Duration::from_secs(
        if unlimited {100*365*24*60*60} else {total_budget}
    );
    let workers=setting("MHYPRAPTOR_FILL_WORKERS",std::thread::available_parallelism().map_or(4,|n|n.get().min(8)) as u64)?;
    let pool=rayon::ThreadPoolBuilder::new().num_threads(usize::try_from(workers)?).build()?;
    let (cells,groups,mut cuts,core_cell,hypergraph_cuts)=partitions.pop().context("missing flat partition")?;
    let mut order:Vec<_>=(0..groups.len()).filter(|&c|Some(c as u8)!=core_cell).collect();
    order.sort_by_key(|&c|std::cmp::Reverse(groups[c].len()));
    let mut fills:Vec<Option<Fill>>=(0..groups.len()).map(|_|None).collect();
    if let Some(c)=core_cell{
        let c=c as usize;
        fills[c]=Some(Fill{routes:groups[c].iter().map(|&r|r as u32).collect(),events:Vec::new(),complete:false,structural_coverage:false,cutstops:0,sources_completed:0,witnessed_routes:0,anchors:0});
        eprintln!("HypRAPTOR intentional full backbone cell={c} routes={}",groups[c].len());
    }
    let cell_parallelism=setting("MHYPRAPTOR_CELL_WORKERS",2)? as usize;
    let fill_variant=std::env::var("MHYPRAPTOR_FILL_VARIANT")
        .unwrap_or_else(|_|"incident".into());
    eprintln!("HypRAPTOR fill variant={fill_variant} cell_workers={cell_parallelism} rayon_workers={workers} unlimited={unlimited}");
    let endpoint_cutstops=if fill_variant=="one-cell-departure"{
        let stops=endpoint_boundaries(&tt,&cells,&mut cuts,&hypergraph_cuts);
        eprintln!("HypRAPTOR endpoint departure profiles: cut_stops={} max_boardings={BOARDINGS} memberships={:?}",
            stops.len(),(0..groups.len()).map(|c|cuts.entry.iter().filter(|&&m|m&(1u64<<c)!=0).count()).collect::<Vec<_>>());
        stops
    }else{Vec::new()};
    if fill_variant=="incident"{
        let incident=compute_incident_fills(&tt,&transports,&cells,&groups,&cuts,
            horizon,deadline,&pool,cell_parallelism);
        for (c,f) in incident.into_iter().enumerate(){
            if Some(c as u8)==core_cell{continue;}
            eprintln!("HypRAPTOR cell={c} profile_complete={} structural_coverage={} boundaries={} sources={} anchors={} witnessed={} routes={}/{}",
                f.complete,f.structural_coverage,f.cutstops,f.sources_completed,f.anchors,
                f.witnessed_routes,f.routes.len(),groups[c].len());
            fills[c]=Some(f);
        }
    }else if fill_variant=="one-cell" || fill_variant=="one-cell-departure"{
        let departure=fill_variant=="one-cell-departure";
        for chunk in order.chunks(cell_parallelism.max(1)){
            let completed=pool.install(||chunk.par_iter().map(|&c|{
                let start=Instant::now();
                let mut f=compute_fill(&tt,&transports,groups[c].clone(),&cuts,c,horizon,deadline,
                     departure,1u64<<c,if departure{BOARDINGS}else{FILL_BOARDINGS});
                 if departure && !f.complete{
                     // A partial standard profile is not an endpoint certificate.
                     f.routes=groups[c].iter().map(|&r|r as u32).collect();
                     f.events.clear();
                     f.structural_coverage=false;
                 }
                (c,f,start.elapsed().as_secs_f64())
            }).collect::<Vec<_>>());
            for (c,f,seconds) in completed {
                eprintln!("HypRAPTOR cell={c} profile_complete={} structural_coverage={} boundaries={} sources={} anchors={} witnessed={} routes={}/{} seconds={:.2}",
                    f.complete,f.structural_coverage,f.cutstops,f.sources_completed,f.anchors,
                    f.witnessed_routes,f.routes.len(),groups[c].len(),seconds);
                fills[c]=Some(f);
            }
        }
    }else{
        anyhow::bail!("MHYPRAPTOR_FILL_VARIANT must be incident, one-cell or one-cell-departure");
    }
    // Keep the old stats schema for comparison; no global profile is run.
    let root=Fill{routes:(0..route_count as u32).collect(),events:Vec::new(),complete:false,structural_coverage:false,cutstops:0,sources_completed:0,witnessed_routes:0,anchors:0};
    let levels=vec![Level{cells,cell_count:groups.len(),core_cell,fill:fills.into_iter().map(Option::unwrap).collect(),endpoint_cutstops}];
    let idx=Index{version:VERSION,timetable_digest:fingerprint(timetable)?,levels,root,sparse:Default::default(),pure_routes:Default::default(),pure_at:Default::default(),endpoint_masks:Default::default(),retained_masks:Default::default(),prefer_full:Default::default(),footpath_policy:Default::default() };
    // Reject invalid producer output here, before publishing a sidecar or starting queries.
    idx.validate(route_count).context("validating generated MhypRAPTOR fill-in")?;
    let tmp=output.with_extension("building");
    let metadata=serde_json::to_vec(&idx)?;
    write_cr(output,&metadata,&idx,&tt,&transports)?;
    let verified=map_cr(output,&metadata,&idx,&tt).context("validate compressed fill-in")?;
    let (consolidated,_)=original_masked_routes(&verified,&idx.levels[0].cells,&tt,false);
    let original_group_chains=verified.iter().flatten().flat_map(|r|&r.groups)
        .map(|g|g.chains.len()).sum::<usize>();
    let consolidated_chains=consolidated.iter().map(|r|r.chains.len()).sum::<usize>();
    let consolidated_slots=consolidated.iter().flat_map(|r|&r.chains).map(|c|c.positions.len()).sum::<usize>();
    let original_group_slots=verified.iter().flatten().flat_map(|r|&r.groups)
        .map(|g|g.stops.len()*g.chains.len()).sum::<usize>();
    let (shared_routes,consolidated_costs)=consolidation_costs(&consolidated,route_count);
    if std::env::var("MHYPRAPTOR_FILL_DIAGNOSTICS").as_deref()==Ok("1"){
        write_fragmentation_diagnostics(output,&tt,&transports,&idx,&verified,&consolidated,
            &shared_routes,&consolidated_costs,&cuts)?;
    }
    eprintln!("HypRAPTOR original FIFO lanes: chains={original_group_chains}->{consolidated_chains} chain_stop_slots={original_group_slots}->{consolidated_slots} shared_origins={}",
        shared_routes.iter().filter(|&&v|v).count());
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
    let instances=route_instances(&tt);
    let mut diagnostics=Vec::new();
    for (c,fill) in idx.levels[0].fill.iter().enumerate(){
        let mut full_slots=0u64;
        let mut full_events=0u64;
        let mut compressed_slots=0u64;
        let mut expanded=0u64;
        let mut retained_events=0u64;
        for &r in &groups[c]{
            let route=RouteIdx(r as u32);
            let slots=tt.stops_on(route).len() as u64*transports.chains(route).len() as u64;
            full_slots+=slots;
            full_events+=tt.stops_on(route).len() as u64*instances[r];
            if let Some(s)=&verified[r]{
                let compact=s.groups.iter().map(|g|g.stops.len() as u64*g.chains.len() as u64).sum::<u64>();
                compressed_slots+=compact;
                if !shared_routes[r] && prefer_full_scan(slots as usize,consolidated_costs[r]){expanded+=1;}
                for (group_id,g) in s.groups.iter().enumerate(){
                    for chain in &g.chains{
                        for &t in chain.transports.iter(){
                            let id=s.group_mask_id(t,group_id).expect("validated group mask");
                            let days=&s.service_days[id as usize];
                            retained_events+=g.stops.len() as u64*days.words.iter()
                                .map(|word|u64::from(word.count_ones())).sum::<u64>();
                        }
                    }
                }
            }
        }
        diagnostics.push(serde_json::json!({"cell":c,"core":core_cell==Some(c as u8),"full_routes":groups[c].len(),"retained_routes":fill.routes.len(),"full_chain_stop_slots":full_slots,"compressed_chain_stop_slots":compressed_slots,"full_service_stop_events":full_events,"retained_service_stop_events":retained_events,"expanded_routes":expanded,"profile_complete":fill.complete,"structural_coverage":fill.structural_coverage}));
    }
    let mut histogram=[0u64;6];
    for loc in 0..tt.coordinates().len(){
        for fp in tt.footpaths_from(LocationIdx(loc as u32)){
            let bucket=match fp.seconds(){0..=120=>0,121..=200=>1,201..=300=>2,301..=600=>3,601..=900=>4,_=>5};
            histogram[bucket]+=1;
        }
    }
    let diagnostics=serde_json::json!({"day_count":tt.header().day_count,"locations":tt.coordinates().len(),"directed_footpaths_by_seconds":histogram,"footpath_bucket_upper_seconds":[120,200,300,600,900,u32::MAX],"original_group_fifo_chains":original_group_chains,"consolidated_fifo_chains":consolidated_chains,"original_group_chain_stop_slots":original_group_slots,"consolidated_chain_stop_slots":consolidated_slots,"shared_original_routes":shared_routes.iter().filter(|&&v|v).count(),"service_day_specific":true,"cells":diagnostics});
    eprintln!("HypRAPTOR layout diagnostics: {diagnostics}");
    std::fs::write(output.with_extension("diagnostics.json"),serde_json::to_vec_pretty(&diagnostics)?)?;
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
    file_size:u64, cells:Section, service_days:Section,
}
#[repr(C)]
#[derive(Clone,Copy,Pod,Zeroable)]
struct CrCell { full_routes:Section, groups:Section }
#[repr(C)]
#[derive(Clone,Copy,Pod,Zeroable)]
struct CrGroup { route:u32, reserved:u32, positions:Section, stops:Section, chains:Section, mask_ids:Section }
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
    groups_at:Vec<(u32,Vec<(usize,usize)>)>,
    // (transport, group, interned day mask); one transport may appear in
    // multiple groups, but their operating dates are disjoint.
    transport_group:Vec<(u32,usize,u32)>,
    service_days:Arc<IndexArray<TrafficDays>>,
    pub(crate) group_base:usize,
}
impl SparseRoute {
    fn groups_for_transport(&self,t:TransportIdx)->impl Iterator<Item=&(u32,usize,u32)>{
        let i=self.transport_group.partition_point(|v|v.0<t.0);
        self.transport_group[i..].iter().take_while(move |v|v.0==t.0)
    }
    fn group_mask_id(&self,t:TransportIdx,group:usize)->Option<u32>{
        self.groups_for_transport(t).find(|v|v.1==group).map(|v|v.2)
    }
    pub(crate) fn transport_allowed(&self,t:TransportIdx)->bool {
        self.groups_for_transport(t).next().is_some()
    }
    pub(crate) fn ride_allowed(&self,t:TransportIdx,start:usize,finish:usize,day:usize)->bool {
        self.groups_for_transport(t).any(|&(_,group,mask)|{
            let g=&self.groups[group];
            self.service_days[mask as usize].test(day)
                && g.positions.binary_search(&(start as u32)).is_ok()
                && g.positions.binary_search(&(finish as u32)).is_ok()
        })
    }
    fn groups_at(&self,loc:usize)->&[(usize,usize)]{
        self.groups_at.binary_search_by_key(&(loc as u32),|v|v.0).ok()
            .map_or(&[],|i|self.groups_at[i].1.as_slice())
    }
    fn boardable(&self,g:usize,pos:usize,reverse:bool)->bool{
        let stops=&self.groups[g].stops;
        if reverse {pos>0 && stops[pos].inbound()}else{pos+1<stops.len() && stops[pos].outbound()}
    }
    // Mark the actual compressed routes incident to the improved stop.
    // No original-route scan, allocation, sort or second membership lookup.
    pub(crate) fn mark_groups_at(&self,loc:usize,reverse:bool,first:&mut [usize],touched:&mut Vec<usize>)->bool{
        let mut any=false;
        for &(g,pos) in self.groups_at(loc){
            if !self.boardable(g,pos,reverse){continue;}
            let id=self.group_base+g;
            let step=if reverse{self.groups[g].stops.len()-pos-1}else{pos};
            if first[id]==usize::MAX{touched.push(id);}
            first[id]=first[id].min(step);
            any=true;
        }
        any
    }
}
/// A masked scan task retains exactly one original timetable route.
pub(crate) struct PureMember {
    pub(crate) route:RouteIdx,
    pub(crate) group:usize,
    pub(crate) cell:u8,
}
// Original-chain metadata only. No event times or stop geometry are copied.
// Two directional masks avoid reversing a word or allocating scan positions
// in the hot loop. Bits encode original scan steps (not location IDs).
#[derive(Debug)]
pub(crate) struct PositionBits {
    words: [Vec<u64>; 2],
    len: usize,
}
impl PositionBits {
    fn new(positions: &[u32], len: usize) -> Self {
        let mut words = [vec![0; len.div_ceil(64)], vec![0; len.div_ceil(64)]];
        for &p in positions {
            let p = p as usize;
            let reverse = len - 1 - p;
            words[0][p / 64] |= 1u64 << (p % 64);
            words[1][reverse / 64] |= 1u64 << (reverse % 64);
        }
        Self { words, len }
    }
    pub(crate) fn iter(&self, first: usize, reverse: bool) -> impl Iterator<Item = usize> + '_ {
        let words = &self.words[usize::from(reverse)];
        let mut word = first / 64;
        let mut bits = words.get(word).copied().unwrap_or(0) & (u64::MAX << (first % 64));
        std::iter::from_fn(move || {
            while bits == 0 {
                word = word.checked_add(1)?;
                bits = *words.get(word)?;
            }
            let step = word * 64 + bits.trailing_zeros() as usize;
            bits &= bits - 1;
            Some(if reverse { self.len - 1 - step } else { step })
        })
    }
}

pub(crate) struct NativeLane {
    pub(crate) chain: usize,
    pub(crate) positions: Arc<PositionBits>,
    // Indexed by the ORIGINAL chain column. MAX means not retained.
    mask_ids: Vec<u32>,
    pub(crate) calendar_columns: Vec<u64>,
}

pub(crate) struct PureChain {
    pub(crate) transport:TransportChain,
    // All FIFO lanes of one retained pattern share the same contiguous arrays.
    pub(crate) positions:Arc<IndexArray<u32>>,
    pub(crate) stops:Arc<IndexArray<super::timetable::PackedStop>>,
    pub(crate) eligible_columns:Vec<u64>,
    pub(crate) native: Option<NativeLane>,
    mask_ids:IndexArray<u32>,
    service_days:Arc<IndexArray<TrafficDays>>,
}
impl PureChain {
    pub(crate) fn first_step(&self,first:usize,original_len:usize,reverse:bool)->usize{
        if reverse{
            self.positions.len()-self.positions.partition_point(|&p|
                p as usize<=original_len-1-first)
        }else{
            self.positions.partition_point(|&p|(p as usize)<first)
        }
    }
    pub(crate) fn native_active_on(&self, native: &NativeLane, column: usize, day: usize) -> bool {
        let id = native.mask_ids[column];
        id != u32::MAX && self.service_days[id as usize].test(day)
    }
    pub(crate) fn active_on(&self,column:usize,day:usize)->bool{
        self.service_days[self.mask_ids[column] as usize].test(day)
    }
}
pub(crate) struct PureRoute {
    pub(crate) stop_count:usize,
    pub(crate) members:Vec<PureMember>,
    pub(crate) chains:Vec<PureChain>,
    cells:u64,
    event_days:Vec<u64>,
}
impl PureRoute{
    fn rebuild_event_days(&mut self){
        self.event_days.clear();
        for chain in &self.chains{
            let words=&chain.transport.event_days;
            if self.event_days.len()<words.len(){self.event_days.resize(words.len(),0);}
            for (out,&word) in self.event_days.iter_mut().zip(words.iter()){*out|=word;}
        }
    }
}
// Contiguous, direction-specific stop incidence. Store scan steps rather than
// original positions so marking does not dereference route geometry.
#[derive(Default)]
struct DirectionalOccurrences {
    offsets: [Vec<usize>;2],
    entries: [Vec<(u32,u32)>;2],
}
impl DirectionalOccurrences {
    fn from_lists(lists:[Vec<Vec<(u32,u32)>>;2])->Self {
        let mut result=Self::default();
        for (direction,stops) in lists.into_iter().enumerate(){
            result.offsets[direction].push(0);
            for list in stops{
                result.entries[direction].extend(list);
                result.offsets[direction].push(result.entries[direction].len());
            }
        }
        result
    }
    // Compact the CSR once at index load, preserving route IDs, scan steps,
    // order and empty stop ranges. Full-guard routes never use this adjacency.
    fn retain_routes(&mut self, keep: impl Fn(usize) -> bool) {
        for direction in 0..2 {
            let offsets = &mut self.offsets[direction];
            let entries = &mut self.entries[direction];
            let mut start = 0;
            let mut out = 0;
            for end in offsets.iter_mut().skip(1) {
                let old_end = *end;
                for i in start..old_end {
                    let entry = entries[i];
                    if keep(entry.0 as usize) {
                        entries[out] = entry;
                        out += 1;
                    }
                }
                *end = out;
                start = old_end;
            }
            entries.truncate(out);
            entries.shrink_to_fit();
        }
    }
    fn len(&self)->usize{self.offsets[0].len().saturating_sub(1)}
    fn at(&self,stop:usize,reverse:bool)->&[(u32,u32)]{
        let d=usize::from(reverse);
        &self.entries[d][self.offsets[d][stop]..self.offsets[d][stop+1]]
    }
}
// One task per original route, with lanes that are subsequences of original
// FIFO chains. Different retained position patterns must have separate
// onboard labels: an earlier trip may lack a later trip's alighting event.
fn original_masked_routes(
    sparse:&[Option<SparseRoute>],cells:&[u8],tt:&ZeroCopyTimetable<'_>,
    legacy_calendar:bool,
)->(Vec<PureRoute>,DirectionalOccurrences){
    let mut routes=Vec::new();
    let mut at:[Vec<Vec<(u32,u32)>>;2]=std::array::from_fn(|_|vec![Vec::new();tt.coordinates().len()]);
    for (r,original) in sparse.iter().enumerate(){
        let Some(original)=original else{continue;};
        let stops=tt.stops_on(RouteIdx(r as u32));
        let mut route=PureRoute{stop_count:stops.len(),members:Vec::new(),chains:Vec::new(),
            cells:1u64<<cells[r],event_days:Vec::new()};
        let mut positions=BTreeSet::new();
        for (g,group) in original.groups.iter().enumerate(){
            route.members.push(PureMember{route:RouteIdx(r as u32),group:g,cell:cells[r]});
            positions.extend(group.positions.iter().copied());
            let shared_positions=Arc::new(group.positions.clone());
            let shared_stops=Arc::new(group.stops.clone());
            for chain in &group.chains{
                let ids=chain.transports.iter().map(|&t|
                    original.group_mask_id(t,g).expect("validated retained mask")).collect::<Vec<_>>();
                let eligible_columns=if legacy_calendar {
                    calendar_columns(&ids,&original.service_days,tt.header().day_count as usize)
                }else{Vec::new()};
                route.chains.push(PureChain{transport:chain.clone(),
                    positions:Arc::clone(&shared_positions),stops:Arc::clone(&shared_stops),eligible_columns,
                    native: None, mask_ids:IndexArray::owned(ids),service_days:Arc::clone(&original.service_days)});
            }
        }
        route.rebuild_event_days();
        let id=routes.len() as u32;
        for p in positions{
            let pos=p as usize;
            let stop=stops[pos];
            let loc=stop.location().idx();
            if pos+1<stops.len() && stop.outbound(){at[0][loc].push((id,p));}
            if pos>0 && stop.inbound(){at[1][loc].push((id,(stops.len()-pos-1) as u32));}
        }
        routes.push(route);
    }
    (routes,DirectionalOccurrences::from_lists(at))
}

// Bind retained lanes to original FIFO columns once at index load. The
// writer created each retained lane from one original chain; reject stale
// or incompatible metadata rather than merging different onboard states.
fn attach_native_lanes(routes: &mut [PureRoute], transports: &TransportIndex,
                       days: usize, calendar: bool) -> Result<()> {
    for route in routes {
        let original = route.members.first().context("empty masked route")?.route;
        ensure!(route.members.iter().all(|m| m.route == original), "native lane spans original routes");
        let chains = transports.chains(original);
        let columns: HashMap<u32, (usize, usize)> = chains.iter().enumerate()
            .flat_map(|(c, chain)| chain.transports.iter().enumerate().map(move |(i, t)| (t.0, (c, i))))
            .collect();
        // Reuse the mask across lanes of the same retained stop pattern.
        let mut masks: HashMap<Vec<u32>, Arc<PositionBits>> = HashMap::new();
        for lane in &mut route.chains {
            let first = lane.transport.transports.first().context("empty retained chain")?;
            let (chain, _) = *columns.get(&first.0).context("retained transport missing from original chain")?;
            let mut ids = vec![u32::MAX; chains[chain].transports.len()];
            let mut previous = None;
            for (i, t) in lane.transport.transports.iter().enumerate() {
                let (c, col) = *columns.get(&t.0).context("retained transport missing from original chain")?;
                ensure!(c == chain && previous.is_none_or(|p| p < col),
                    "retained FIFO columns differ from original order");
                ids[col] = lane.mask_ids[i];
                previous = Some(col);
            }
            let positions = masks.entry(lane.positions.to_vec())
                .or_insert_with(|| Arc::new(PositionBits::new(&lane.positions, route.stop_count)))
                .clone();
            let calendar_columns = if calendar {
                calendar_columns(&ids, &lane.service_days, days)
            } else { Vec::new() };
            lane.native = Some(NativeLane { chain, positions, mask_ids: ids, calendar_columns });
        }
    }
    Ok(())
}

// Exact service-start-day eligibility, indexed in original FIFO column order.
fn calendar_columns(ids:&[u32],masks:&[TrafficDays],days:usize)->Vec<u64>{
    let width=ids.len().div_ceil(64);
    let mut result=vec![0u64;days*width];
    for (column,&id) in ids.iter().enumerate(){
        if id == u32::MAX { continue; }
        for (wi,&bits) in masks[id as usize].words.iter().enumerate(){
            let mut bits=bits;
            while bits!=0{
                let day=wi*64+bits.trailing_zeros() as usize;
                if day>=days{break;}
                result[day*width+column/64]|=1u64<<(column%64);
                bits&=bits-1;
            }
        }
    }
    result
}

// Shift retained start-day masks by each distinct retained event-day offset.
fn retained_event_days(chain:&TransportChain,positions:usize,ids:&[u32],
    masks:&[TrafficDays],days:usize)->Vec<u64>{
    let mut calendar=TrafficDays::default();
    for &id in ids{calendar.or_assign(&masks[id as usize]);}
    let shifts=(0..positions*2-2).map(|slot|
        (chain.event_offset(0,slot)/DAY) as usize).collect::<BTreeSet<_>>();
    let max=shifts.iter().copied().max().unwrap_or(0);
    let mut result=vec![0u64;(days+max).div_ceil(64)];
    for shift in shifts{
        for (wi,&word) in calendar.words.iter().enumerate(){
            let out=wi+shift/64;
            let bits=shift%64;
            if out<result.len(){result[out]|=word<<bits;}
            if bits!=0 && out+1<result.len(){result[out+1]|=word>>(64-bits);}
        }
    }
    result
}

fn write_chain(out:&mut BufWriter<std::fs::File>,c:&TransportChain)->Result<CrChain>{
    Ok(CrChain{
        transports:write_slice(out,&c.transports)?,
        first_departures:write_slice(out,&c.first_departures)?,
        patterns:write_slice(out,&c.patterns)?,
        offsets:write_slice(out,&c.offsets)?,
        calendars:write_slice(out,&c.calendars)?,
        event_days:write_slice(out,&c.event_days)?,
        n_patterns:c.n_patterns as u64,
    })
}

fn write_cr(path:&Path,metadata:&[u8],idx:&Index,tt:&ZeroCopyTimetable<'_>,transports:&TransportIndex)->Result<()> {
    ensure!(cfg!(target_endian="little") && std::mem::size_of::<usize>()==8,"HypRAPTOR-cr requires 64-bit little-endian");
    let path=cr_path(path);
    let tmp=path.with_extension("bin.building");
    let mut out=BufWriter::new(std::fs::File::create(&tmp)?);
    out.write_all(&vec![0u8;std::mem::size_of::<CrHeader>()])?;
    let level=&idx.levels[0];
    // Intern identical day masks across all provenance groups and pure
    // chains. The binary stores one 512-bit mask and u32 references to it.
    let mut day_ids=HashMap::<TrafficDays,u32>::new();
    let mut day_masks=Vec::<TrafficDays>::new();
    for group in level.fill.iter().flat_map(|f|&f.events).flat_map(|e|&e.groups){
        for &words in &group.service_days{
            let mask=TrafficDays{words};
            day_ids.entry(mask).or_insert_with(||{
                let id=u32::try_from(day_masks.len()).expect("day mask ID");
                day_masks.push(mask);id
            });
        }
    }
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
                    if let Some(mut c)=c.retained_columns(&g.positions,|t|g.transports.binary_search(&t.0).is_ok()) {
                        let ids=c.transports.iter().map(|t|{
                            let col=g.transports.binary_search(&t.0).expect("retained column");
                            day_ids[&TrafficDays{words:g.service_days[col]}]
                        }).collect::<Vec<_>>();
                        c.event_days=IndexArray::owned(retained_event_days(&c,g.positions.len(),
                            &ids,&day_masks,tt.header().day_count as usize));
                        chains.push(write_chain(&mut out,&c)?);
                    }
                }
                ensure!(!chains.is_empty(),"empty compressed group");
                let ids=g.service_days.iter().map(|&words|day_ids[&TrafficDays{words}]).collect::<Vec<_>>();
                groups.push(CrGroup{route:e.route,reserved:0,positions,stops,chains:write_slice(&mut out,&chains)?,mask_ids:write_slice(&mut out,&ids)?});
            }
        }
        cells.push(CrCell{full_routes,groups:write_slice(&mut out,&groups)?});
    }
    let cells=write_slice(&mut out,&cells)?;
    let service_days=write_slice(&mut out,&day_masks)?;
    let h=CrHeader{magic:CR_MAGIC,version:VERSION,metadata_digest:*blake3::hash(metadata).as_bytes(),file_size:out.stream_position()?,cells,service_days};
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
    let service_days=Arc::new(IndexArray::<TrafficDays>::mapped(Arc::clone(&bytes),h.service_days)?);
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
            let ids=read_slice::<u32>(&bytes,desc.mask_ids)?;
            ensure!(ids.len()==actual.len(),"compressed group calendar count mismatch");
            for ((&t,&id),&words) in actual.iter().zip(ids).zip(&g.service_days){
                let mask=service_days.get(id as usize).context("invalid retained mask ID")?;
                ensure!(mask.words==words,"retained calendar differs from metadata");
                let original=&tt.bitfields()[tt.transport_traffic_days()[t as usize].idx()];
                ensure!(mask.words.iter().zip(&original.words).all(|(&a,&b)|a&!b==0)
                    && (tt.header().day_count as usize..MAX_DAYS).all(|day|!mask.test(day)),
                    "retained calendar extends outside original service");
            }
            let entry=sparse[route as usize].get_or_insert_with(||SparseRoute{groups:Vec::new(),groups_at:Vec::new(),transport_group:Vec::new(),service_days:Arc::clone(&service_days),group_base:0});
            let group_id=entry.groups.len();
            entry.transport_group.extend(actual.iter().zip(ids).map(|(&t,&id)|(t,group_id,id)));
            entry.groups.push(SparseGroup{positions,stops,chains});
        }
    }
    let mut next_group=0;
    for route in sparse.iter_mut().flatten(){
        route.group_base=next_group;
        next_group+=route.groups.len();
        let mut by_stop=BTreeMap::<u32,Vec<(usize,usize)>>::new();
        for (g,group) in route.groups.iter().enumerate(){
            for (pos,stop) in group.stops.iter().enumerate(){
                by_stop.entry(stop.location().0).or_default().push((g,pos));
            }
        }
        route.groups_at=by_stop.into_iter().collect();
        route.transport_group.sort_unstable();
        ensure!(route.transport_group.windows(2).all(|w|(w[0].0,w[0].1)<(w[1].0,w[1].1)),
            "duplicate compressed transport/group");
    }
    Ok(sparse)
}

fn consolidation_costs(routes:&[PureRoute],n:usize)->(Vec<bool>,Vec<usize>){
    let mut shared=vec![false;n];
    // A reduced stop pattern on Tuesday and another on Saturday should
    // not both be charged to every query. Estimate the maximum simultaneous
    // scan slots over a two-UTC-day window. This is a cost heuristic only:
    // long queries still scan all eligible chains, and expansion is a
    // conservative superset. Per-round bounds determine actual eligibility.
    let mut chains=vec![Vec::<(usize,&TransportChain)>::new();n];
    for pure in routes{
        let Some(first)=pure.members.first() else{continue;};
        if pure.members.iter().any(|m|m.route!=first.route){
            for m in &pure.members{shared[m.route.idx()]=true;}
        }else{
            chains[first.route.idx()].extend(pure.chains.iter()
                .map(|c|(c.positions.len(),&c.transport)));
        }
    }
    let mut costs=vec![0usize;n];
    let mut day_costs=Vec::<usize>::new();
    for (r,chains) in chains.into_iter().enumerate(){
        if shared[r] || chains.is_empty(){continue;}
        let days=chains.iter().map(|(_,c)|c.event_days.len()*64).max().unwrap_or(0);
        day_costs.clear();day_costs.resize(days,0);
        for (slots,c) in chains{
            for (day,cost) in day_costs.iter_mut().enumerate().take(c.event_days.len()*64){
                if c.has_event_days(day as i64,day as i64+1){
                    *cost=cost.saturating_add(slots);
                }
            }
        }
        costs[r]=day_costs.iter().copied().max().unwrap_or(0);
    }
    (shared,costs)
}

#[derive(Clone,Copy,Default,PartialEq,Eq)]
pub(crate) enum FootpathPolicy{
    #[default]
    Off,
    Count,
    Prune,
}
impl FootpathPolicy{
    fn parse(value:&str)->Result<Self>{
        match value{
            "off"=>Ok(Self::Off),"count"=>Ok(Self::Count),"prune"=>Ok(Self::Prune),
            _=>anyhow::bail!("MHYPRAPTOR_FOOTPATH_POLICY must be off, count or prune"),
        }
    }
}
// Require 20% fewer chain-stop slots to offset extra group marking and lookup.
fn prefer_full_scan(full:usize,compact:usize)->bool{
    compact.saturating_mul(5)>=full.saturating_mul(4)
}
fn eligible_at(full:(u64,u64),retained:(u64,u64),full_cells:u64,reverse:bool)->bool{
    let (f,r)=if reverse{(full.1,retained.1)}else{(full.0,retained.0)};
    (f&full_cells)|(r&!full_cells)!=0
}
pub(crate) struct QueryMask {
    pub(crate) routes:Vec<bool>,
    restricted:Vec<bool>,
    sparse:Arc<Vec<Option<SparseRoute>>>,
    pure_routes:Arc<Vec<PureRoute>>,
    pure_at:Arc<DirectionalOccurrences>,
    pure_enabled:Vec<u64>,
    // Query-local, direction-specific adjacency. Only visited stops are
    // filtered, and each list is reused across rounds and profile anchors.
    filtered_at:Option<[Vec<OnceLock<Vec<(u32,u32)>>>;2]>,
    any_pure_enabled:bool,
    pub(crate) active_cells:u64,
    pub(crate) source_cells:u64,
    pub(crate) target_cells:u64,
    pub(crate) expanded_routes:u64,
    full_cells:u64,
    full_masks:Arc<Vec<(u64,u64)>>,
    retained_masks:Arc<Vec<(u64,u64)>>,
    pub(crate) footpath_policy:FootpathPolicy,
}
impl QueryMask {
    pub(crate) fn pure_routes_at(&self,stop:usize,reverse:bool)->&[(u32,u32)]{
        if !self.any_pure_enabled{return &[];}
        let entries=self.pure_at.at(stop,reverse);
        let Some(cache)=&self.filtered_at else{return entries;};
        cache[usize::from(reverse)][stop].get_or_init(||{
            entries.iter().copied().filter(|&(id,_)|self.pure_enabled[id as usize]!=0).collect()
        }).as_slice()
    }
    pub(crate) fn pure_route(&self,id:usize)->&PureRoute{
        &self.pure_routes[id]
    }
    pub(crate) fn enabled_chains(&self,id:usize,window:(i64,i64))->impl Iterator<Item=usize> + '_ {
        let enabled = self.pure_enabled[id] != 0;
        self.pure_routes[id].chains.iter().enumerate()
            .filter_map(move |(i,c)|(enabled && c.transport.has_event_days(window.0,window.1)).then_some(i))
    }
    // Mark each original masked route once using original stop positions.
    pub(crate) fn mark_pure_at(&self,stop:usize,reverse:bool,
        window:(i64,i64),first:&mut [usize],touched:&mut Vec<usize>,
        mut diagnostic:Option<&mut DiagnosticMark>)->bool{
        let mut any=false;
        for &(id,step) in self.pure_routes_at(stop,reverse){
            let id=id as usize;
            if let Some(d)=diagnostic.as_deref_mut(){d.entries+=1;}
            if self.pure_enabled[id]==0{
                if let Some(d)=diagnostic.as_deref_mut(){d.partition_rejected+=1;}
                continue;
            }
            // The boarding window is constant for the entire round. Once
            // marked, the route has already passed its calendar test.
            let step=step as usize;
            if first[id]==usize::MAX{
                if !event_days_intersect(&self.pure_routes[id].event_days,window.0,window.1){
                    if let Some(d)=diagnostic.as_deref_mut(){d.calendar_rejected+=1;}
                    continue;
                }
                touched.push(id);
                if let Some(d)=diagnostic.as_deref_mut(){d.new_marks+=1;}
            }else if let Some(d)=diagnostic.as_deref_mut(){d.duplicates+=1;}
            first[id]=first[id].min(step);
            any=true;
        }
        any
    }
    pub(crate) fn can_board_at(&self,loc:usize,reverse:bool)->bool{
        // Individual expanded routes cannot be represented by cell masks.
        // Use a conservative superset of boarding locations in that case.
        let cells=if self.expanded_routes>0{u64::MAX}else{self.full_cells};
        eligible_at(self.full_masks[loc],self.retained_masks[loc],cells,reverse)
    }
    pub(crate) fn has_pure_routes(&self)->bool{self.any_pure_enabled}
    pub(crate) fn group_count(&self)->usize{if self.any_pure_enabled{self.pure_routes.len()}else{0}}
    pub(crate) fn restricted_routes(&self)->u64 {
        self.restricted.iter().filter(|&&v|v).count() as u64
    }
    pub(crate) fn sparse_route(&self,route:RouteIdx)->Option<&SparseRoute> {
        if self.restricted[route.idx()] {self.sparse[route.idx()].as_ref()}else{None}
    }
}

impl Index {
    pub(crate) fn cell_count(&self)->u64 {self.levels[0].cell_count as u64}
    fn validate(&self, n: usize) -> Result<()> {
        ensure!(self.version==VERSION && self.levels.len()==1,"invalid flat fill-in version/levels");
        ensure!(self.root.routes.iter().all(|&r| (r as usize)<n)
            && self.root.routes.windows(2).all(|w| w[0]<w[1]),"invalid root fill-in route set");
        ensure!(self.root.complete || self.root.routes.len()==n,
            "incomplete root must retain all {n} routes");
        for (i,l) in self.levels.iter().enumerate() {
            ensure!(l.cell_count>0 && l.cell_count<=64 && l.cells.len()==n && l.fill.len()==l.cell_count
                && l.cells.iter().all(|&c| usize::from(c)<l.cell_count),"invalid partition dimensions");
            ensure!(l.endpoint_cutstops.windows(2).all(|w|w[0]<w[1]),"invalid endpoint cut-stop IDs");
            ensure!(l.core_cell.is_none_or(|c|usize::from(c)<l.cell_count),"invalid backbone cell");
            let mut counts = vec![0usize; l.cell_count];
            for &c in &l.cells { counts[usize::from(c)] += 1; }
            for (c,f) in l.fill.iter().enumerate() {
                let covered=f.complete || f.structural_coverage;
                if l.core_cell==Some(c as u8){
                    ensure!(!covered && f.events.is_empty(),"backbone must remain full");
                }
                ensure!(!(f.complete && f.structural_coverage),"ambiguous fill certification");
                ensure!((covered && f.events.len()==f.routes.len()) || (!covered && f.events.is_empty()),"invalid sparse fill dimensions");
                for (e,&r) in f.events.iter().zip(&f.routes) {
                    ensure!(e.route==r && !e.groups.is_empty(),"invalid event witness route");
                    let mut seen=HashMap::<u32,TrafficDays>::new();
                    for g in &e.groups {
                        ensure!(g.positions.len()>=2 && !g.transports.is_empty()
                            && g.positions.windows(2).all(|p|p[0]<p[1])
                            && g.transports.windows(2).all(|p|p[0]<p[1])
                            && g.transports.len()==g.service_days.len(),"invalid trip group");
                        for (&t,&words) in g.transports.iter().zip(&g.service_days){
                            ensure!(words.iter().any(|&word|word!=0),"empty retained calendar");
                            let prior=seen.entry(t).or_default();
                            ensure!(prior.words.iter().zip(&words).all(|(&a,&b)|a&b==0),
                                "overlapping retained transport service days");
                            prior.or_assign(&TrafficDays{words});
                        }
                    }
                }
                ensure!(f.routes.iter().all(|&r| (r as usize)<n && usize::from(l.cells[r as usize])==c)
                    && f.routes.windows(2).all(|w|w[0]<w[1]),
                    "invalid cell fill-in route set: level={i} cell={c}");
                if !covered {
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

    pub(crate) fn diagnostic_endpoint_masks(&self)->Arc<Vec<(u64,u64)>>{
        Arc::clone(&self.endpoint_masks)
    }

    // A complete standard cell profile covers all cut-to-cut subjourneys
    // within the full query boarding budget, including ordinary ready times.
    fn complete_endpoint_cells(&self)->u64{
        let level=&self.levels[0];
        if level.endpoint_cutstops.is_empty() ||
            std::env::var("MHYPRAPTOR_CUT_ENDPOINTS").as_deref()==Ok("0"){return 0;}
        level.fill.iter().enumerate().filter(|(_,f)|f.complete)
            .fold(0u64,|m,(c,_)|m|(1u64<<c))
    }

    fn active_endpoint_mask(&self,loc:usize,access:bool,certified:u64)->u64{
        let raw=if access{self.endpoint_masks[loc].0}else{self.endpoint_masks[loc].1};
        cut_endpoint_mask(raw,self.levels[0].endpoint_cutstops.binary_search(&(loc as u32)).is_ok(),certified)
    }

    pub(crate) fn endpoint_trace(&self,tt:&ZeroCopyTimetable<'_>,q:&Query)->serde_json::Value{
        let level=self.levels.last().expect("validated partition");
        let certified=self.complete_endpoint_cells();
        let describe=|endpoints:&[WalkingEndpoint],access:bool|{
            let mut endpoints=endpoints.to_vec();
            endpoints.sort_by_key(|e|(e.seconds,e.stop.0));
            let mut combined=0u64;
            let mut rows=Vec::new();
            for ep in endpoints{
                let loc=ep.stop.idx();
                let masks=self.endpoint_masks[loc];
                let raw=if access{masks.0}else{masks.1};
                let mask=self.active_endpoint_mask(loc,access,certified);
                let new=mask&!combined;combined|=mask;
                let coords=tt.coordinates()[loc];
                let routes=tt.routes_at(ep.stop).iter().copied().filter(|&r|{
                    let stops=tt.stops_on(r);
                    stops.iter().enumerate().any(|(pos,s)|s.location()==ep.stop &&
                        if access{pos+1<stops.len() && s.outbound()}else{pos>0 && s.inbound()})
                }).map(|r|serde_json::json!({"route":r.0,"cell":level.cells[r.idx()]})).collect::<Vec<_>>();
                rows.push(serde_json::json!({"location":loc,"stop_id":tt.get_string(tt.location_id()[loc]),
                    "name":tt.get_string(tt.location_name()[loc]),"parent":tt.location_parent()[loc].0,
                    "lat":coords.lat,"lon":coords.lon,"walking_seconds":ep.seconds,
                    "cells":mask,"raw_cells":raw,"cut_endpoint":level.endpoint_cutstops.binary_search(&(loc as u32)).is_ok(),"omitted_cells":raw&!mask,"new_cells":new,"cumulative_cells":combined,"routes":routes}));
            }
            (combined,rows)
        };
        let (src,access)=describe(&q.access,true);
        let (dst,egress)=describe(&q.egress,false);
        serde_json::json!({"source_mask":src,"target_mask":dst,
            "active_mask":src|dst|level.core_cell.map_or(0,|c|1u64<<c),
            "cell_count":level.cell_count,"certified_endpoint_cells":certified,"access":access,"egress":egress})
    }

    pub(crate) fn mask(&self,tt:&ZeroCopyTimetable<'_>,q:&Query)->Option<QueryMask>{
        self.mask_mode(tt,q,"cr")
    }

    // The extra modes are diagnostic controls, not the paper's event-flag
    // variant. Retained-routes restores full original timing and calendars.
    pub(crate) fn mask_mode(&self,tt:&ZeroCopyTimetable<'_>,q:&Query,mode:&str)->Option<QueryMask> {
        let n=tt.route_transport_ranges().len();
        // Experiment H: deliberately restore the complete network for short
        // queries. Distance is a profitability heuristic, never a prune.
        if matches!(mode, "native" | "native-calendar") {
            let min_km = std::env::var("MHYPRAPTOR_MIN_DISTANCE_KM").ok()
                .and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
            if min_km > 0.0 {
                let endpoints = q.access.iter().min_by_key(|e| e.seconds)
                    .zip(q.egress.iter().min_by_key(|e| e.seconds));
                if let Some((a,b)) = endpoints {
                    let a = tt.coordinates()[a.stop.idx()];
                    let b = tt.coordinates()[b.stop.idx()];
                    let lat1 = f64::from(a.lat).to_radians();
                    let lat2 = f64::from(b.lat).to_radians();
                    let dlon = (f64::from(b.lon) - f64::from(a.lon)).to_radians();
                    let h = ((lat2-lat1)*0.5).sin().powi(2)
                        + lat1.cos()*lat2.cos()*(dlon*0.5).sin().powi(2);
                    let km = 12742.0*h.clamp(0.0,1.0).sqrt().asin();
                    if !km.is_finite() || km < min_km {
                        eprintln!("HypRAPTOR distance fallback km={km:.2} threshold={min_km}");
                        return None;
                    }
                } else { return None; }
            }
        }
        if q.allowed_modes!=u16::MAX || q.max_boardings>BOARDINGS || i64::from(q.max_duration_seconds)>MAX_PROFILE_DURATION {
            eprintln!("HypRAPTOR query-mask fallback: unsupported query modes={} boardings={} duration={}",
                q.allowed_modes,q.max_boardings,q.max_duration_seconds);
            return None;
        }
        let level=self.levels.last().expect("validated partition");
        let raw_src=q.access.iter().fold(0u64,|m,e|m|self.endpoint_masks[e.stop.idx()].0);
        let raw_dst=q.egress.iter().fold(0u64,|m,e|m|self.endpoint_masks[e.stop.idx()].1);
        if raw_src==0 || raw_dst==0 {
            eprintln!("HypRAPTOR query-mask fallback: no source/destination route cell src={raw_src:#x} dst={raw_dst:#x} access={} egress={}",
                q.access.len(),q.egress.len());
            return None;
        }
        let certified=self.complete_endpoint_cells();
        let src=q.access.iter().fold(0u64,|m,e|m|self.active_endpoint_mask(e.stop.idx(),true,certified));
        let dst=q.egress.iter().fold(0u64,|m,e|m|self.active_endpoint_mask(e.stop.idx(),false,certified));
        // Both may legitimately be zero: a cut-to-cut query is fill-in only.
        let active=src|dst|level.core_cell.map_or(0,|c|1u64<<c);
        // A saturated query cannot benefit from the compressed index.
        // Return before allocating route masks or visiting pure members.
        if mode!="mask-only" && active.count_ones() as usize==level.cell_count{
            eprintln!("HypRAPTOR query-mask fallback: all endpoint cells active src={src:#x} dst={dst:#x}");
            return None;
        }
        let mut routes=vec![false;n];
        let mut restricted=vec![false;n];
        for (r,&c) in level.cells.iter().enumerate() {
            if active&(1u64<<c)!=0 || !(level.fill[c as usize].complete || level.fill[c as usize].structural_coverage) {routes[r]=true;}
        }
        let mut full_cells=active;
        for (c,f) in level.fill.iter().enumerate(){
            if !(f.complete||f.structural_coverage){full_cells|=1u64<<c;}
        }
        // Masked original routes replace full scans in inactive certified cells.
        // Preserve original FIFO chains if fragmentation makes CR more expensive.
        // Expanded routes are a conservative superset, never a second copy.
        let mut expanded_routes=0;
        for (c,f) in level.fill.iter().enumerate(){
            if full_cells&(1u64<<c)!=0 {continue;}
            for e in &f.events{
                let r=e.route as usize;
                if mode=="retained-routes" || self.prefer_full.get(r).copied().unwrap_or(false){
                    routes[r]=true;
                    expanded_routes+=1;
                }else{
                    restricted[r]=true;
                }
            }
        }
        if mode=="mask-only"{routes.fill(true);restricted.fill(false);expanded_routes=0;}
        let mut pure_enabled=Vec::new();
        if restricted.iter().any(|&keep|keep){
            pure_enabled.resize(self.pure_routes.len(),0u64);
            for (id,pure) in self.pure_routes.iter().enumerate(){
                // original_masked_routes creates exactly one original route
                // per task. All its groups share eligibility and cell.
                // Do not traverse every service-day/position-pattern member.
                if restricted[pure.members[0].route.idx()] {
                    pure_enabled[id]=pure.cells;
                }
            }
        }
        if mode!="mask-only" && routes.iter().all(|&v|v) && pure_enabled.iter().all(|&m|m==0) {
            // An unrestricted scan is faster without the mask branch. This is
            // a safety fallback, not proof that all eight cells must be active.
            // Separate saturated hub memberships from incomplete cells so the
            // next benchmark can identify the actual cause.
            let incomplete=level.fill.iter().enumerate()
                .filter(|(c,f)|active&(1u64<<c)==0 && !f.complete && !f.structural_coverage)
                .count();
            eprintln!("HypRAPTOR query-mask fallback: all_routes_unrestricted src={src:#x} dst={dst:#x} active={active:#x} active_cells={} incomplete_cells={} compressed_enabled={} access={} egress={}",
                active.count_ones(),incomplete,pure_enabled.iter().filter(|&&m|m!=0).count(),
                q.access.len(),q.egress.len());
            return None;
        }
        let any_pure_enabled=pure_enabled.iter().any(|&m|m!=0);
        let filtered_at=(any_pure_enabled && std::env::var("MHYPRAPTOR_FILTERED_ADJACENCY").as_deref()==Ok("1"))
            .then(||std::array::from_fn(|_|(0..self.pure_at.len()).map(|_|OnceLock::new()).collect()));
        Some(QueryMask{routes,restricted,sparse:Arc::clone(&self.sparse),
            pure_routes:Arc::clone(&self.pure_routes),pure_at:Arc::clone(&self.pure_at),
            pure_enabled,filtered_at,any_pure_enabled,active_cells:active.count_ones() as u64,source_cells:src.count_ones() as u64,target_cells:dst.count_ones() as u64,expanded_routes,full_cells,full_masks:Arc::clone(&self.endpoint_masks),retained_masks:Arc::clone(&self.retained_masks),footpath_policy:if mode=="retained-routes" || mode=="mask-only"{FootpathPolicy::Off}else{self.footpath_policy}})
    }
}

fn cut_endpoint_mask(raw:u64,cut:bool,certified:u64)->u64{
    if cut{raw&!certified}else{raw}
}

fn add_endpoint_route(masks:&mut [(u64,u64)],stops:&[super::timetable::PackedStop],cell:u8) {
    let bit=1u64<<cell;
    for (pos,stop) in stops.iter().enumerate() {
        let entry=&mut masks[stop.location().idx()];
        if pos+1<stops.len() && stop.outbound(){entry.0|=bit;}
        if pos>0 && stop.inbound(){entry.1|=bit;}
    }
}

pub(crate) fn load_for_timetable(timetable:&Path,tt:&ZeroCopyTimetable<'_>,transports:&TransportIndex)->Result<Option<Arc<Index>>> {
    let Some(path)=std::env::var_os("EDELWEISS_MHYPRAPTOR_INDEX") else {return Ok(None);};
    let path=Path::new(&path);
    let start=Instant::now();
    let metadata=std::fs::read(path).context("read HypRAPTOR metadata")?;
    let mut idx:Index=serde_json::from_slice(&metadata)?;
    ensure!(idx.timetable_digest==fingerprint(timetable)?,"stale timetable-dependent HypRAPTOR sidecar");
    idx.validate(tt.route_transport_ranges().len())?;
    ensure!(idx.levels[0].endpoint_cutstops.iter().all(|&s|(s as usize)<tt.coordinates().len()),"invalid endpoint cut-stop location");
    idx.sparse=Arc::new(map_cr(path,&metadata,&idx,tt)?);
    let mode = std::env::var("MHYPRAPTOR_QUERY_MODE").unwrap_or_default();
    let native = matches!(mode.as_str(), "native" | "native-calendar");
    let (mut pure_routes,mut pure_at)=original_masked_routes(&idx.sparse,&idx.levels[0].cells,tt,
        !native && !matches!(mode.as_str(), "retained-routes" | "unrestricted" | "mask-only"));
    if native {
        attach_native_lanes(&mut pure_routes, transports, tt.header().day_count as usize, mode == "native-calendar")?;
        eprintln!("HypRAPTOR native FIFO lanes={} calendar={}",
            pure_routes.iter().map(|r| r.chains.len()).sum::<usize>(), mode == "native-calendar");
    }
    let (shared,costs)=consolidation_costs(&pure_routes,tt.route_transport_ranges().len());
    let cost_guard=std::env::var("MHYPRAPTOR_CR_COST_GUARD").as_deref()!=Ok("0");
    idx.prefer_full=idx.sparse.iter().enumerate().map(|(r,s)|{
        if s.is_none() || shared[r]{return false;}
        let route=RouteIdx(r as u32);
        let full=tt.stops_on(route).len().saturating_mul(transports.chains(route).len());
        cost_guard && prefer_full_scan(full,costs[r])
    }).collect();
    eprintln!("HypRAPTOR-cr consolidated cost guard={} expanded_candidates={} shared_origins={}",cost_guard,
        idx.prefer_full.iter().filter(|&&x|x).count(),shared.iter().filter(|&&x|x).count());
    eprintln!("HypRAPTOR original masked routes={} retained position groups={}",
        pure_routes.len(),idx.sparse.iter().flatten().map(|r|r.groups.len()).sum::<usize>());
    // Every route marked prefer_full is scanned through original adjacency
    // for every query in which it is eligible. Remove its permanently dead
    // pure-route occurrences, rather than rejecting them at every marked stop.
    // No timetable routes, footpaths, calendars or witnesses are discarded.
    let before = pure_at.entries.iter().map(Vec::len).sum::<usize>();
    pure_at.retain_routes(|id| !idx.prefer_full[pure_routes[id].members[0].route.idx()]);
    let after = pure_at.entries.iter().map(Vec::len).sum::<usize>();
    eprintln!("HypRAPTOR guarded pure adjacency occurrences={before}->{after}");
    idx.pure_routes=Arc::new(pure_routes);
    idx.pure_at=Arc::new(pure_at);
    let level=&idx.levels[0];
    // OSR access/egress are already explicit walking endpoints. execute_point
    // initializes round zero at those locations, and applies transit footpaths
    // only after a ride. Expanding them through the transfer graph here makes
    // unrelated cells active and defeats HypRAPTOR (particularly at rail hubs).
    idx.footpath_policy=FootpathPolicy::parse(&std::env::var("MHYPRAPTOR_FOOTPATH_POLICY").unwrap_or_else(|_|"off".into()))?;
    let mut full_masks=vec![(0,0);tt.coordinates().len()];
    let mut retained_masks=vec![(0,0);tt.coordinates().len()];
    for (r,&cell) in level.cells.iter().enumerate() {
        let stops=tt.stops_on(RouteIdx(r as u32));
        add_endpoint_route(&mut full_masks,stops,cell);
        if let Some(s)=&idx.sparse[r]{
            for group in &s.groups{
                add_endpoint_route(&mut retained_masks,&group.stops,cell);
            }
        }
    }
    idx.endpoint_masks=Arc::new(full_masks);
    idx.retained_masks=Arc::new(retained_masks);
    eprintln!("Edelweiss startup: MhypRAPTOR fill-in loaded (compressed mmap) in {:.3}s",start.elapsed().as_secs_f64());
    Ok(Some(Arc::new(idx)))
}

// A strict test-only reference: mask each original full route independently. Retain every
// original stop, transport, timing column and calendar. Its RAPTOR labels must
// exactly match unpartitioned RAPTOR in both directions.
#[cfg(test)]
pub(crate) fn all_pure_routes_for_test(
    tt:&ZeroCopyTimetable<'_>,transports:&TransportIndex,native_calendar:Option<bool>,sparse_positions:bool,
)->QueryMask{
    let n=tt.route_transport_ranges().len();
    let mut sparse=Vec::with_capacity(n);
    let service_days=Arc::new(IndexArray::owned(tt.bitfields().to_vec()));
    for r in 0..n{
        let route=RouteIdx(r as u32);
        let stops=tt.stops_on(route);
        let range=tt.route_transport_ranges()[r];
        // Alternate original columns across two retained position patterns.
        // Keep first/last stops, but remove different intermediate positions,
        // including positions across a 64-bit mask word boundary.
        let mut groups=Vec::new();
        let mut transport_group=Vec::new();
        let patterns=if sparse_positions {2}else{1};
        for g in 0..patterns {
            let positions=(0..stops.len() as u32).filter(|&p|
                !sparse_positions || p==0 || p as usize+1==stops.len() ||
                p as usize%2==g).collect::<Vec<_>>();
            let keep=|t:TransportIdx| !sparse_positions || (t.0-range.from) as usize%patterns==g;
            let chains=transports.chains(route).iter()
                .filter_map(|chain|chain.retained_columns(&positions,keep))
                .collect::<Vec<_>>();
            if chains.is_empty(){continue;}
            let group=groups.len();
            transport_group.extend((range.from..range.to).filter(|&t|keep(TransportIdx(t)))
                .map(|t|(t,group,tt.transport_traffic_days()[t as usize].0)));
            let retained_stops=positions.iter().map(|&p|stops[p as usize]).collect();
            groups.push(SparseGroup{
                positions:IndexArray::owned(positions),
                stops:IndexArray::owned(retained_stops),
                chains,
            });
        }
        transport_group.sort_unstable();
        sparse.push(Some(SparseRoute{
            groups,
            groups_at:Vec::new(),transport_group,
            service_days:Arc::clone(&service_days),group_base:0
        }));
    }
    let (mut pure_routes,pure_at)=original_masked_routes(&sparse,&vec![0;n],tt,native_calendar.is_none());
    if let Some(calendar)=native_calendar {
        attach_native_lanes(&mut pure_routes,transports,tt.header().day_count as usize,calendar).unwrap();
    }
    let count=pure_routes.len();
    QueryMask{
        routes:vec![false;n],restricted:vec![true;n],
        sparse:Arc::new(sparse),pure_routes:Arc::new(pure_routes),
        pure_at:Arc::new(pure_at),pure_enabled:vec![1;count],
        filtered_at:Some(std::array::from_fn(|_|(0..tt.coordinates().len()).map(|_|OnceLock::new()).collect())),
        any_pure_enabled:count!=0,
        active_cells:0,source_cells:0,target_cells:0,expanded_routes:0,
        full_cells:0,
        full_masks:Arc::new(vec![(0,0);tt.coordinates().len()]),
        retained_masks:Arc::new(vec![(0,0);tt.coordinates().len()]),
        footpath_policy:FootpathPolicy::Off,
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn guarded_pure_adjacency_preserves_direction_steps_and_empty_stops() {
        let mut at = DirectionalOccurrences::from_lists([
            vec![vec![(0, 2), (1, 4)], vec![], vec![(1, 7)], vec![(2, 3), (0, 8)]],
            vec![vec![(1, 9)], vec![(2, 5), (0, 1)], vec![], vec![(1, 2)]],
        ]);
        at.retain_routes(|id| id != 1);
        assert_eq!(at.len(), 4);
        assert_eq!(at.at(0, false), &[(0, 2)]);
        assert!(at.at(1, false).is_empty());
        assert!(at.at(2, false).is_empty());
        assert_eq!(at.at(3, false), &[(2, 3), (0, 8)]);
        assert!(at.at(0, true).is_empty());
        assert_eq!(at.at(1, true), &[(2, 5), (0, 1)]);
        assert!(at.at(2, true).is_empty());
        assert!(at.at(3, true).is_empty());
        at.retain_routes(|_| false);
        assert_eq!(at.len(), 4);
        for stop in 0..4 {
            assert!(at.at(stop, false).is_empty());
            assert!(at.at(stop, true).is_empty());
        }
    }

    #[test]
    fn native_position_bits_skip_word_boundaries_in_both_directions() {
        let mask = PositionBits::new(&[0, 1, 63, 64, 65, 129, 130], 131);
        assert_eq!(mask.iter(0, false).collect::<Vec<_>>(), vec![0,1,63,64,65,129,130]);
        assert_eq!(mask.iter(64, false).collect::<Vec<_>>(), vec![64,65,129,130]);
        assert_eq!(mask.iter(2, true).collect::<Vec<_>>(), vec![65,64,63,1,0]);
        assert_eq!(mask.iter(131, false).next(), None);
        assert_eq!(mask.iter(131, true).next(), None);
        let ids = [u32::MAX, 0, u32::MAX, 1];
        let masks = [TrafficDays{words:[1,0,0,0,0,0,0,0]},
                     TrafficDays{words:[2,0,0,0,0,0,0,0]}];
        assert_eq!(calendar_columns(&ids,&masks,2), vec![2,8]);
    }

    #[test]
    fn diagnostic_day_union_counts_only_new_transport_stop_days(){
        let mut a=TrafficDays{words:[5,0,0,0,0,0,0,0]};
        let b=TrafficDays{words:[6,1,0,0,0,0,0,0]};
        assert_eq!(merge_days(&mut a,&b,true),(3,2));
        assert_eq!(a.words,[7,1,0,0,0,0,0,0]);
    }

    #[test]
    fn cost_guard_keeps_full_fifo_when_fragmentation_is_expensive(){
        assert!(prefer_full_scan(100,172));
        assert!(prefer_full_scan(100,80));
        assert!(!prefer_full_scan(100,79));
        assert!(!prefer_full_scan(100,0));
    }

    #[test]
    fn retained_calendar_columns_are_day_specific(){
        let masks=[TrafficDays{words:[5,0,0,0,0,0,0,0]},
                   TrafficDays{words:[2,0,0,0,0,0,0,0]}];
        assert_eq!(calendar_columns(&[0,1,0],&masks,4),vec![5,2,5,0]);
    }
    #[test]
    fn footpath_is_a_zero_weight_vertex_in_both_stop_hyperedges() {
        let graph=assemble_hypergraph(vec![100,100],vec![vec![0],vec![1]],
            vec![(0,1)],vec![5,7]);
        assert_eq!(graph.node_weights,vec![100,100,0]);
        assert_eq!(graph.edges,vec![(vec![0,2],5),(vec![1,2],7)]);
        assert_eq!(graph.stop_hyperedges,vec![Some(0),Some(1)]);
        // With the route vertices in distinct cells the footpath chooses a
        // cell; precisely one endpoint hyperedge needs to be cut. Merging
        // the two stops into a route-to-route hyperedge would change this cost.
        let cut=|cells:[u8;3]| graph.edges.iter().filter(|(pins,_)|
            pins.iter().any(|&v|cells[v]!=cells[pins[0]])).map(|(_,w)|*w).sum::<i64>();
        assert_eq!(cut([0,1,0]),7);
        assert_eq!(cut([0,1,1]),5);
    }

    #[test]
    fn every_directed_footpath_keeps_its_identity_and_incidence() {
        let graph=assemble_hypergraph(vec![11,13],
            vec![vec![0],vec![0],vec![1],vec![]],
            vec![(0,1),(1,0),(1,2),(2,3),(3,3)],vec![2,3,5,7]);
        assert_eq!(graph.node_weights,vec![11,13,0,0,0,0,0]);
        assert_eq!(graph.full_directed_footpath_count,5);
        let incident=|stop:usize| &graph.edges[graph.stop_hyperedges[stop].unwrap()].0;
        // Reciprocal transfers and identical route incidences remain explicit.
        assert_eq!(incident(0),&vec![0,2,3]);
        assert_eq!(incident(1),&vec![0,2,3,4]);
        assert_eq!(incident(2),&vec![1,4,5]);
        // A stop without a route still contributes its footpath incidence;
        // a self footpath is incident once, not twice, to its stop hyperedge.
        assert_eq!(incident(3),&vec![5,6]);
    }

    #[test]
    fn parallel_stop_hyperedges_preserve_cut_weight_and_stop_mapping() {
        let graph=assemble_hypergraph(vec![10,20],
            vec![vec![0,1],vec![1,0],vec![0],vec![]],vec![],vec![3,7,100,200]);
        assert_eq!(graph.edges,vec![(vec![0,1],10)]);
        assert_eq!(graph.stop_hyperedges,vec![Some(0),Some(0),None,None]);
        assert_eq!(graph.stop_hyperedges.iter().filter(|x|x.is_some()).count(),2);
    }

    fn graph_test_timetable()->super::super::timetable::TimetableOwned {
        use super::super::timetable::*;
        let mut tt=TimetableOwned::empty(20_000,1);
        tt.add_source("test","hypergraph","attempt").unwrap();
        let mut active=TrafficDays::default();
        active.set(0,true).unwrap();
        tt.bitfields.push(active);
        // Include a transfer longer than 200m, reciprocal transfers, a
        // stop with no incident route, a self transfer, and a prohibition.
        let walks=[(0,1),(1,0),(1,2),(2,3),(2,4),(3,0),(3,3)];
        for stop in 0..5 {
            tt.coordinates.push(Coordinate{lat:47.0,lon:8.0+stop as f32*0.01});
            tt.location_id.push(StringRef::default());
            tt.location_name.push(StringRef::default());
            tt.location_source.push(SourceIdx(0));
            tt.location_parent.push(LocationIdx::INVALID);
            tt.location_type.push(0);
            tt.location_transfer_seconds.push(0);
            if stop<4 {tt.location_routes.push(RouteIdx((stop/2) as u32));}
            tt.location_routes_offsets.push(tt.location_routes.len() as u32);
            for &(a,b) in &walks {
                if a==stop {tt.footpaths_out.push(PackedFootpath::new(LocationIdx(b as u32),100).unwrap());}
                if b==stop {tt.footpaths_in.push(PackedFootpath::new(LocationIdx(a as u32),100).unwrap());}
            }
            tt.footpaths_out_offsets.push(tt.footpaths_out.len() as u32);
            tt.footpaths_in_offsets.push(tt.footpaths_in.len() as u32);
        }
        for route in 0..2 {
            for stop in route*2..route*2+2 {
                tt.route_stops.push(PackedStop::new(LocationIdx(stop),true,true,true,true).unwrap());
            }
            tt.route_stop_offsets.push(tt.route_stops.len() as u32);
            tt.route_transport_ranges.push(Range{from:route,to:route+1});
            tt.route_clasz.push(Clasz::Bus as u8);
            tt.route_traffic_days.push(BitfieldIdx(1));
            tt.route_section_clasz_offsets.push(0);
            tt.section_flag_offsets.push(0);
            tt.transport_route.push(RouteIdx(route));
            tt.transport_timing_profile.push(TimingProfileIdx(route));
            tt.transport_first_dep_offset.push(Delta::from_seconds(1000).unwrap());
            tt.transport_initial_day_offset.push(0);
            tt.transport_traffic_days.push(BitfieldIdx(1));
            tt.transport_to_trip_section_offsets.push(0);
            tt.timing_profile_events.extend([Delta::from_seconds(0).unwrap(),Delta::from_seconds(100).unwrap()]);
            tt.timing_profile_offsets.push(tt.timing_profile_events.len() as u32);
        }
        tt.station_transfer_rules.push(StationTransferRule{
            from:LocationIdx(3),to:LocationIdx(0),min_seconds:0,flags:1,
        });
        tt
    }

    #[test]
    fn reversed_dwell_slots_are_rejected_before_fill_in() {
        use super::super::timetable::Delta;
        let encode=|seconds:&[u32]|seconds.iter().map(|&s|Delta::from_seconds(s).unwrap()).collect::<Vec<_>>();
        let valid=encode(&[0,120,180,400,0,86_390,86_410,86_600]);
        assert!(validate_profile_event_order(&[0,4,8],&valid).is_ok());
        let inverted=encode(&[0,180,120,400]);
        let error=validate_profile_event_order(&[0,4],&inverted).unwrap_err().to_string();
        assert!(error.contains("timing profile 0 events 1/2"));
        assert!(error.contains("180 > 120"));
    }

    #[test]
    fn station_affinity_adds_soft_edges_without_contracting_platforms(){
        let mut owned=graph_test_timetable();
        owned.location_type[4]=2;
        owned.location_parent[0]=LocationIdx(4);
        owned.location_parent[2]=LocationIdx(4);
        let bytes=owned.encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let groups=station_groups(&tt);
        assert_eq!(groups,vec![vec![0,2,4]]);
        let mut graph=hypergraph(&tt,0.0,None);
        let original_routes=graph.stop_routes.clone();
        let original_walks=graph.transfer_pairs.clone();
        let original_mapping=graph.stop_hyperedges.clone();
        add_station_affinity(&mut graph,groups,&[10,10,20,20,5],2.0);
        assert_eq!(graph.station_groups,vec![vec![0,2,4]]);
        assert!(graph.edges.iter().any(|(pins,w)|pins==&vec![0,1] && *w==70));
        assert_eq!(graph.stop_routes,original_routes);
        assert_eq!(graph.transfer_pairs,original_walks);
        assert_eq!(graph.stop_hyperedges,original_mapping);
    }

    #[test]
    fn timetable_hypergraph_includes_all_usable_footpaths_by_default() {
        let bytes=graph_test_timetable().encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let graph=hypergraph(&tt,0.0,None);
        assert_eq!(graph.route_count,2);
        assert_eq!(graph.local_to_global,vec![0,1]);
        assert_eq!(graph.footpath_vertices,vec![(0,1),(1,0),(1,2),(2,3),(2,4),(3,3)]);
        assert_eq!(graph.node_weights,vec![2,2,0,0,0,0,0,0]);
        assert_eq!(graph.stop_hyperedges.len(),5);
        let limited=hypergraph(&tt,0.0,Some(200.0));
        assert_eq!(limited.full_directed_footpath_count,6);
        assert_eq!(limited.footpath_vertices,vec![(3,3)]);
        assert_eq!(limited.transfer_pairs,graph.transfer_pairs);
        // Filtering the partition input cannot alter the complete routing
        // transfer graph used later by boundary discovery.
        let boundaries=cutstops(&tt,&[0,1]);
        assert_eq!(boundaries.exit[1],1);
        assert_eq!(boundaries.entry[2],2);
    }

    #[test]
    #[ignore = "requires the pinned Mt-KaHyPar Python dependency"]
    fn mt_kahypar_partitions_the_rust_exported_hypergraph() {
        let folder=std::env::temp_dir().join(format!("catenary-mtkahypar-{}",std::process::id()));
        std::fs::create_dir_all(&folder).unwrap();
        let input=folder.join("fixture.hypergraph.json");
        let output=folder.join("fixture.vertex-partitions.json");
        let bytes=graph_test_timetable().encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let graph=hypergraph(&tt,0.0,None);
        std::fs::write(&input,serde_json::to_vec(&graph).unwrap()).unwrap();
        let python=std::env::var_os("MHYPRAPTOR_PYTHON").unwrap_or_else(||"python3".into());
        let helper=std::env::var_os("MHYPRAPTOR_KAHYPAR_HELPER")
            .expect("set MHYPRAPTOR_KAHYPAR_HELPER to the absolute helper path");
        let result=std::process::Command::new(python).arg(helper).arg(&input).arg(&output)
            .env("MHYPRAPTOR_PARTITION_FACTORS","2").output().unwrap();
        assert!(result.status.success(),"{}\n{}",String::from_utf8_lossy(&result.stdout),String::from_utf8_lossy(&result.stderr));
        let levels:Vec<Vec<u8>>=serde_json::from_slice(&std::fs::read(&output).unwrap()).unwrap();
        assert_eq!(levels.len(),1);
        assert_eq!(levels[0].len(),graph.node_weights.len());
        assert_ne!(levels[0][0],levels[0][1]);
        assert!(levels[0].iter().all(|&cell|cell<2));
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn partition_footpath_limits_do_not_treat_zero_as_same_station(){
        use super::super::timetable::Coordinate;
        let a=Coordinate{lat:0.0,lon:0.0};
        let b=Coordinate{lat:0.0,lon:0.001};
        let distance=geographic_meters(a,b).unwrap();
        assert!((distance-111.2).abs()<0.2);
        assert!(!include_partition_footpath(Some(0.0),Some(0.0)));
        assert!(include_partition_footpath(Some(200.0),Some(distance)));
        assert!(!include_partition_footpath(Some(100.0),Some(distance)));
        assert!(!include_partition_footpath(Some(200.0),None));
        assert!(include_partition_footpath(None,None));
        assert!(parse_partition_footpath_limit("all").unwrap().is_none());
        assert!(parse_partition_footpath_limit("-1").is_err());
        assert!(parse_partition_footpath_limit("NaN").is_err());
    }
    #[test]
    fn footpath_eligibility_uses_direction_and_active_representation(){
        let full=(0b011,0b100);
        let retained=(0b010,0b001);
        assert!(eligible_at(full,retained,0b001,false));
        assert!(eligible_at(full,retained,0,false));
        assert!(!eligible_at(full,retained,0b010|0b001,true));
        assert!(eligible_at(full,retained,0b100,true));
        assert!(!eligible_at(full,retained,0b001,true));
    }
    #[test]
    fn certified_cut_endpoints_omit_only_completed_cells(){
        assert_eq!(cut_endpoint_mask(0b111,true,0b111),0);
        assert_eq!(cut_endpoint_mask(0b111,true,0b101),0b010);
        assert_eq!(cut_endpoint_mask(0b111,false,0b111),0b111);
        assert_eq!(cut_endpoint_mask(0b010,true,0),0b010);
        assert_eq!(cut_endpoint_mask(0b111,true,0b111)|cut_endpoint_mask(0b100,false,0b111),0b100);
    }

    #[test]
    fn endpoint_profiles_cover_departures_without_external_arrival(){
        let mut owned=graph_test_timetable();
        owned.station_transfer_rules.clear();
        let bytes=owned.encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let cells=[0u8,1u8];
        let mut cuts=cutstops(&tt,&cells);
        let endpoints=endpoint_boundaries(&tt,&cells,&mut cuts,&[true,true,false,false,false]);
        assert!(endpoints.contains(&0) && endpoints.contains(&1));
        let index=TransportIndex::build(&tt);
        let f=compute_fill(&tt,&index,vec![0],&cuts,0,20_001*DAY,
            Instant::now()+Duration::from_secs(20),true,1,BOARDINGS);
        assert!(f.complete);
        assert!(f.events.iter().any(|e|e.route==0 && e.groups.iter().any(|g|
            g.positions==vec![0,1] && g.transports.contains(&0))));
        let late=compute_fill(&tt,&index,vec![0],&cuts,0,20_001*DAY,
            Instant::now(),true,1,BOARDINGS);
        assert!(!late.complete);
    }

    #[test]
    fn endpoint_cells_respect_direction_and_terminal_positions(){
        use super::super::timetable::PackedStop;
        let stop=|loc,alight,board|PackedStop::new(LocationIdx(loc),alight,board,true,true).unwrap();
        let mut masks=vec![(0,0);4];
        add_endpoint_route(&mut masks,&[stop(0,true,true),stop(1,true,false),stop(2,true,true)],1);
        add_endpoint_route(&mut masks,&[stop(1,true,true),stop(3,true,true)],2);
        assert_eq!(masks,vec![(2,0),(4,2),(0,2),(0,4)]);
    }
    #[test]
    fn unfinished_source_envelope_merges_by_original_transport(){
        let mut witnesses=Witnesses::new();
        let days=TrafficDays{words:[1,0,0,0,0,0,0,0]};
        witnesses.entry(1).or_default().insert(10,BTreeMap::from([(0,days),(3,days)]));
        witnesses.entry(2).or_default().insert(20,BTreeMap::from([(0,days),(1,days)]));
        let fill=merge_source_coverage(witnesses,vec![RouteEvents{route:1,groups:vec![TripGroup{positions:vec![1,2],transports:vec![10,11],service_days:vec![days.words;2]}]}]);
        assert_eq!(fill.len(),2);
        assert_eq!(fill[0].groups[0].positions,vec![0,1,2,3]);
        assert_eq!(fill[0].groups[0].transports,vec![10]);
        assert_eq!(fill[0].groups[1].positions,vec![1,2]);
        assert_eq!(fill[0].groups[1].transports,vec![11]);
        assert_eq!(fill[1].route,2);
    }
    #[test]
    fn structural_envelope_keeps_only_rides_that_fit_both_boundaries() {
        let inf=UNREACHABLE;
        assert_eq!(envelope_positions(&[0,inf,inf,inf],&[inf,inf,0,inf]),vec![0,2]);
        assert_eq!(envelope_positions(&[2,inf,0,inf],&[inf,1,inf,0]),vec![0,2,3]);
        assert!(envelope_positions(&[inf,0],&[0,inf]).is_empty());
        assert!(envelope_positions(&[2,inf],&[inf,1]).is_empty());
        assert_eq!(envelope_positions(&[1,inf],&[inf,1]),vec![0,1]);
    }
    #[test]
    fn incident_cell_fill_preserves_cut_stop_journey_and_original_cell_ids(){
        use super::super::timetable::*;
        let mut owned=graph_test_timetable();
        owned.transport_first_dep_offset[1]=Delta::from_seconds(1300).unwrap();
        owned.station_transfer_rules.clear();
        let bytes=owned.encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let cells=[0u8,1u8];
        let cuts=cutstops(&tt,&cells);
        let index=TransportIndex::build(&tt);
        let pool=rayon::ThreadPoolBuilder::new().num_threads(2).build().unwrap();
        let base=20_000*DAY;
        let fills=compute_incident_fills(&tt,&index,&cells,
            &[vec![0],vec![1]],&cuts,base+DAY,
            Instant::now()+Duration::from_secs(20),&pool,2);
        assert_eq!(fills.len(),2);
        assert!(fills.iter().all(|f|f.complete),"incident profiles must finish");
        assert!(fills[1].routes.contains(&1),"route serving exit must be in fill-in");
        assert!(fills[1].events.iter().all(|e|e.route==1));
        assert!(fills[0].events.iter().all(|e|e.route==0));
    }
    #[test]
    fn external_arrival_initialization_uses_actual_incoming_trip_and_minimum_walk(){
        use super::super::timetable::*;
        let mut owned=graph_test_timetable();
        // Route 0: stop 0 departing at 1000, arriving at stop 1 at 1100.
        // An incoming 1 -> 2 footpath costs 100 seconds.
        // Route 1: stop 2 at 1300, arriving at stop 3 at 1400.
        owned.transport_first_dep_offset[1]=Delta::from_seconds(1300).unwrap();
        owned.station_transfer_rules.clear();
        let bytes=owned.encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let cuts=cutstops(&tt,&[0,1]);
        assert_ne!(cuts.entry[2] & (1<<1),0);
        assert_ne!(cuts.exit[3] & (1<<1),0);
        let net=CellNetwork::new(&tt,vec![1],&cuts,1);
        let days=representative_days(&tt,&net);
        let deadline=Instant::now()+Duration::from_secs(10);
        let base=20_000*DAY;
        let times=external_arrival_anchors(&tt,&net,2,&days,None,deadline).unwrap();
        assert_eq!(times,vec![base+1200]);
        let index=TransportIndex::build(&tt);
        let mut retained=vec![false;2];
        let mut count=0;
        let mut anchor_count=0;
        let mut witnesses=Witnesses::new();
        let mut workspace=ProfileWorkspace::new(net.stops.len(),net.allowed.len());
        assert!(profile_source(&tt,&index,&net,2,&days,base+DAY,deadline,
            None,false,&mut workspace,&mut retained,&mut count,&mut anchor_count,&mut witnesses));
        assert_eq!(anchor_count,1);
        assert_eq!(retained,vec![false,true]);
        assert_eq!(witnesses[&1][&1].keys().copied().collect::<Vec<_>>(),vec![0,1]);
    }
    #[test]
    fn unchanged_first_boarding_selection_reuses_prior_profile_labels(){
        use super::super::timetable::*;
        // Two external arrival times enable the same internal trip.
        // rRAPTOR must retain its witness without redundant downstream scans.
        let mut owned=graph_test_timetable();
        owned.transport_first_dep_offset[1]=Delta::from_seconds(1300).unwrap();
        owned.station_transfer_rules.clear();
        let bytes=owned.encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let cuts=cutstops(&tt,&[0,1]);
        let net=CellNetwork::new(&tt,vec![1],&cuts,1);
        let days=representative_days(&tt,&net);
        let deadline=Instant::now()+Duration::from_secs(10);
        let base=20_000*DAY;
        let mut cache=ExternalArrivalIndex::build(&tt,&net,deadline);
        cache.cached.insert(1,vec![base+1000,base+1100]);
        let mut workspace=ProfileWorkspace::new(net.stops.len(),net.allowed.len());
        let index=TransportIndex::build(&tt);
        let mut retained=vec![false;2];
        let mut found=0;
        let mut anchors=0;
        let mut witnesses=Witnesses::new();
        assert!(profile_source(&tt,&index,&net,2,&days,base+DAY,deadline,
            Some(&cache),false,&mut workspace,&mut retained,&mut found,&mut anchors,
            &mut witnesses));
        assert_eq!(anchors,2);
        assert_eq!(workspace.first_round_scans,1);
        assert_eq!(workspace.first_round_reused,1);
        assert_eq!(retained,vec![false,true]);
        assert_eq!(witnesses[&1][&1].keys().copied().collect::<Vec<_>>(),vec![0,1]);
    }
    #[test]
    fn external_arrival_initializer_rejects_prohibited_incoming_footpaths(){
        use super::super::timetable::*;
        let mut owned=graph_test_timetable();
        owned.station_transfer_rules.push(StationTransferRule{
            from:LocationIdx(1),to:LocationIdx(2),min_seconds:0,flags:1
        });
        // Timetable::validate requires transfer rules in strict (from, to)
        // order. The fixture already contains (3, 0).
        owned.station_transfer_rules.sort_unstable_by_key(|rule|(rule.from.0,rule.to.0));
        let bytes=owned.encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        assert!(tt.station_transfer_rule(LocationIdx(1),LocationIdx(2))
            .is_some_and(|rule|rule.prohibited()));
        let cuts=cutstops(&tt,&[0,1]);
        let net=CellNetwork::new(&tt,vec![1],&cuts,1);
        let days=representative_days(&tt,&net);
        let times=external_arrival_anchors(&tt,&net,2,&days,None,
            Instant::now()+Duration::from_secs(10)).unwrap();
        assert!(times.is_empty());
    }
    #[test]
    fn external_arrivals_preserve_time_of_day_and_rollover(){
        let base=20_000*DAY;
        let mut representative=(0..6).collect::<Vec<_>>();
        representative[2]=4;
        // A vehicle arriving after midnight must use the arrival's UTC day,
        // rather than the day on which the vehicle began its trip.
        assert_eq!(representative_external_arrival(base+2*DAY+105,base,&representative),
            Some(base+4*DAY+105));
        assert_eq!(representative_external_arrival(base+2*DAY-20,base,&representative),
            Some(base+DAY*1+DAY-20));
        assert_eq!(representative_external_arrival(base-DAY,base,&representative),None);
        assert_eq!(representative_external_arrival(base+6*DAY,base,&representative),None);
    }
    #[test]
    fn first_boarding_breakpoints_skip_dominated_external_arrivals(){
        let departures=vec![72,96,105];
        let external=vec![110,100,95,80,70];
        assert_eq!(first_boarding_breakpoints(&external,&departures),vec![100,95,70]);
        assert_eq!(first_boarding_breakpoints(&[110,100,90],&[100]),vec![100]);
        assert!(first_boarding_breakpoints(&[110,100,90],&[]).is_empty());
    }
    #[test]
    fn first_boarding_filter_preserves_each_distinct_first_boarding_choice(){
        // Independent brute-force equivalence on small timetables with
        // duplicate/overnight events. A discarded anchor must not expose a
        // first boardable service that no retained anchor exposes.
        for mask in 0u16..128 {
            let mut departures=Vec::new();
            for i in 0..7{if mask&(1<<i)!=0{departures.push(i as i64*10+5);}}
            let external=vec![72,65,59,50,46,30,29,10,0,-10];
            let kept=first_boarding_breakpoints(&external,&departures);
            let next=|a:i64|departures.iter().copied().find(|&t|t>=a);
            let mut earlier=std::collections::BTreeSet::new();
            let mut later=std::collections::BTreeSet::new();
            for &a in &external{if let Some(t)=next(a){earlier.insert(t);}}
            for &a in &kept{if let Some(t)=next(a){later.insert(t);}}
            assert_eq!(earlier,later,"mask={mask}");
        }
    }
    #[test]
    fn persistent_prefix_bounds_match_all_prior_round_arrivals(){
        let mut prefix=vec![vec![NEVER;3];FILL_BOARDINGS+1];
        let mut arrivals=vec![vec![NEVER;3];FILL_BOARDINGS+1];
        for (round,stop,time) in [(3usize,2usize,90i64),(1,2,140),(2,2,110),
            (1,0,50),(3,2,80),(2,0,120),(2,1,75)]{
            arrivals[round][stop]=arrivals[round][stop].min(time);
            record_profile_arrival(&mut prefix,round,stop,time);
            for k in 0..=FILL_BOARDINGS{
                for loc in 0..3{
                    assert_eq!(prefix[k][loc],(0..=k).map(|r|arrivals[r][loc]).min().unwrap());
                }
            }
        }
    }
    #[test]
    fn external_arrival_cache_preserves_fixture_anchors(){
        let bytes=graph_test_timetable().encode().unwrap();
        let tt=ZeroCopyTimetable::new(&bytes).unwrap();
        let cuts=cutstops(&tt,&[0,1]);
        let net=CellNetwork::new(&tt,vec![1],&cuts,1);
        let days=representative_days(&tt,&net);
        let deadline=Instant::now()+Duration::from_secs(10);
        let uncached=external_arrival_anchors(&tt,&net,2,&days,None,deadline).unwrap();
        let cache=ExternalArrivalIndex::build(&tt,&net,deadline);
        let cached=external_arrival_anchors(&tt,&net,2,&days,Some(&cache),deadline).unwrap();
        assert_eq!(cached,uncached);
    }
    #[test]
    fn profile_workspace_is_cleared_between_sources(){
        let mut workspace=ProfileWorkspace::new(4,3);
        workspace.ready[1][2].time=123;
        workspace.arrival[2][3]=456;
        record_profile_arrival(&mut workspace.best_prefix,2,3,456);
        workspace.improved[1].time=789;
        workspace.first_mark[1]=2;
        workspace.raw_anchors=10;
        workspace.first_selected.insert((1,0,2),(7,3));
        workspace.first_round_reused=5;
        workspace.reset();
        assert_eq!(workspace.ready[1][2].time,NEVER);
        assert_eq!(workspace.arrival[2][3],NEVER);
        assert_eq!(workspace.best_prefix[2][3],NEVER);
        assert_eq!(workspace.improved[1].time,NEVER);
        assert_eq!(workspace.first_mark[1],UNREACHABLE);
        assert_eq!(workspace.raw_anchors,0);
        assert!(workspace.first_selected.is_empty());
        assert_eq!(workspace.first_round_reused,0);
    }
    #[test]
    fn external_arrival_profile_accepts_duplicate_times_once(){
        let mut arrivals=vec![100,220,100,400,220,300];
        arrivals.sort_unstable_by(|a,b|b.cmp(a));arrivals.dedup();
        assert_eq!(arrivals,vec![400,300,220,100]);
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
    fn service_day_patterns_do_not_union_different_dates(){
        let mut events=Witnesses::new();
        let mut mask=vec![false;1];
        let mut count=0;
        for (day,board,alight) in [(0,0,2),(1,1,3),(2,0,2),(64,1,3)]{
            let path=PathWitness::default().append(Ride{route:0,transport:7,service_day:day,board,alight});
            retain_path(&path,&mut mask,&mut count,&mut events);
        }
        let grouped=group_witnesses(0,events.remove(&0).unwrap());
        assert_eq!(grouped.groups.len(),2);
        assert_eq!(grouped.groups[0].positions,vec![0,2]);
        assert_eq!(grouped.groups[0].transports,vec![7]);
        assert_eq!(grouped.groups[0].service_days,vec![[5,0,0,0,0,0,0,0]]);
        assert_eq!(grouped.groups[1].positions,vec![1,3]);
        assert_eq!(grouped.groups[1].service_days,vec![[2,1,0,0,0,0,0,0]]);
        assert_eq!(count,1);

        // Reconstruction must reject a ride's retained positions on the
        // wrong service day, even when that original trip operates that day.
        let days=Arc::new(IndexArray::owned(grouped.groups.iter().map(|g|
            TrafficDays{words:g.service_days[0]}).collect()));
        let sparse=SparseRoute{
            groups:grouped.groups.iter().map(|g|SparseGroup{
                positions:IndexArray::owned(g.positions.clone()),
                stops:IndexArray::owned(Vec::new()),chains:Vec::new(),
            }).collect(),
            groups_at:Vec::new(),transport_group:vec![(7,0,0),(7,1,1)],
            service_days:days,group_base:0,
        };
        assert!(sparse.ride_allowed(TransportIdx(7),0,2,0));
        assert!(!sparse.ride_allowed(TransportIdx(7),0,2,1));
        assert!(sparse.ride_allowed(TransportIdx(7),1,3,64));
        assert!(!sparse.ride_allowed(TransportIdx(7),0,3,0));
    }

    #[test]
    fn path_retention_preserves_every_ride_and_counts_once() {
        let c=PathWitness::default()
            .append(Ride{route:1,transport:7,service_day:0,board:0,alight:2})
            .append(Ride{route:3,transport:9,service_day:0,board:1,alight:3})
            .append(Ride{route:1,transport:8,service_day:0,board:2,alight:4});
        let mut mask=vec![false;5];
        let mut count=0;
        let mut events=Witnesses::new();
        retain_path(&c,&mut mask,&mut count,&mut events);
        retain_path(&c,&mut mask,&mut count,&mut events);
        assert_eq!(events[&1][&7].keys().copied().collect::<Vec<_>>(),vec![0,2]);
        assert_eq!(events[&1][&8].keys().copied().collect::<Vec<_>>(),vec![2,4]);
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
        let f=|routes:Vec<u32>,complete| Fill{events:if complete {routes.iter().map(|&route|RouteEvents{route,groups:vec![TripGroup{positions:vec![0,1],transports:vec![0],service_days:vec![[1,0,0,0,0,0,0,0]]}]}).collect()}else{Vec::new()},routes,complete,structural_coverage:false,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let idx=Index{version:VERSION,timetable_digest:String::new(),sparse:Default::default(),pure_routes:Default::default(),pure_at:Default::default(),endpoint_masks:Default::default(),retained_masks:Default::default(),prefer_full:Default::default(),footpath_policy:Default::default() ,
            root:f((0..5).collect(),false),
            levels:vec![Level{cells:vec![0,1,0,1,1],cell_count:2,core_cell:None,endpoint_cutstops:Vec::new(),
                fill:vec![f(vec![0,2],false),f(retained_routes(&cell,&seen,false),false)]}]};
        let bytes=serde_json::to_vec(&idx).unwrap();
        let roundtrip: Index=serde_json::from_slice(&bytes).unwrap();
        assert!(roundtrip.validate(5).is_ok());
    }
    #[test]
    fn incomplete_root_cannot_drop_routes() {
        let f=|routes:Vec<u32>,complete| Fill{events:if complete {routes.iter().map(|&route|RouteEvents{route,groups:vec![TripGroup{positions:vec![0,1],transports:vec![0],service_days:vec![[1,0,0,0,0,0,0,0]]}]}).collect()}else{Vec::new()},routes,complete,structural_coverage:false,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let idx=Index{version:VERSION,timetable_digest:String::new(),sparse:Default::default(),pure_routes:Default::default(),pure_at:Default::default(),endpoint_masks:Default::default(),retained_masks:Default::default(),prefer_full:Default::default(),footpath_policy:Default::default() ,root:f(vec![0],false),
            levels:vec![Level{cells:vec![0,0],cell_count:1,core_cell:None,endpoint_cutstops:Vec::new(),fill:vec![f(vec![0,1],false)]}]};
        assert!(idx.validate(2).is_err());
    }
    #[test]
    fn incomplete_cell_cannot_drop_routes() {
        let f=|routes:Vec<u32>,complete| Fill{events:if complete {routes.iter().map(|&route|RouteEvents{route,groups:vec![TripGroup{positions:vec![0,1],transports:vec![0],service_days:vec![[1,0,0,0,0,0,0,0]]}]}).collect()}else{Vec::new()},routes,complete,structural_coverage:false,cutstops:2,sources_completed:0,witnessed_routes:0,anchors:0};
        let mut idx=Index{version:VERSION,timetable_digest:String::new(),sparse:Default::default(),pure_routes:Default::default(),pure_at:Default::default(),endpoint_masks:Default::default(),retained_masks:Default::default(),prefer_full:Default::default(),footpath_policy:Default::default() ,root:f(vec![0,1,2],false),
            levels:vec![Level{cells:vec![0,1,1],cell_count:2,core_cell:None,endpoint_cutstops:Vec::new(),fill:vec![f(vec![0],true),f(vec![1],false)]}]};
        assert!(idx.validate(3).is_err());
        idx.levels[0].fill[1].routes.push(2);
        assert!(idx.validate(3).is_ok());
    }
}
