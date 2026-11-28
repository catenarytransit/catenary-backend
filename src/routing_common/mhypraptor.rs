//! Experimental multi-level route hypergraph partitioning for static RAPTOR.
//! The fill-in is a conservative boarding-count relaxation, NOT the paper's
//! timetable-exact boundary profile fill-in. Never remove events or footpaths.
use super::raptor_query::Query;
use super::timetable::{LocationIdx, RouteIdx, ZeroCopyTimetable};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;

const VERSION: u32 = 1;
const UNREACHABLE: u16 = u16::MAX;

#[derive(Serialize, Deserialize)]
struct Level {
    cells: Vec<u8>,
    cell_count: usize,
    // Minimum number of routes from a boundary to this route, inclusive.
    boundary_distance: Vec<u16>,
    // Optimistic undirected cell graph distances, row-major.
    cell_distance: Vec<u16>,
    cut_stops: usize,
}

#[derive(Serialize, Deserialize)]
struct Index {
    version: u32,
    topology: String,
    levels: Vec<Level>,
}

fn fingerprint(tt: &ZeroCopyTimetable<'_>) -> String {
    let mut h = blake3::Hasher::new();
    h.update(bytemuck::cast_slice(tt.route_stop_offsets()));
    h.update(bytemuck::cast_slice(tt.route_stops()));
    h.update(bytemuck::cast_slice(tt.location_routes_offsets()));
    h.update(bytemuck::cast_slice(tt.location_routes()));
    h.update(bytemuck::cast_slice(tt.footpaths_out_offsets()));
    h.update(bytemuck::cast_slice(tt.footpaths_out()));
    h.update(bytemuck::cast_slice(tt.footpaths_in_offsets()));
    h.update(bytemuck::cast_slice(tt.footpaths_in()));
    h.update(bytemuck::cast_slice(tt.coordinates()));
    h.finalize().to_hex().to_string()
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
        Vertex { route, lat: lat/n, lon: lon/n,
            weight: (stops.len() as u64).saturating_mul(u64::from(range.to-range.from)).max(1),
            stops: ids }
    }).collect()
}

// Weighted spatial seed followed by local hyperedge-cut refinement. A route
// stays indivisible; stops are hyperedges. This is not hMETIS. The boundary
// construction below also includes walking transfers across different cells.
fn bisect(mut group: Vec<usize>, vertices: &[Vertex]) -> (Vec<usize>, Vec<usize>) {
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
    for _ in 0..2 {
        for (i,&r) in group.iter().enumerate() {
            let a = usize::from(side[i]); let b = 1-a;
            let v = &vertices[r];
            // Avoid empty cells and excessive imbalance; very heavy routes
            // are indivisible, so the seed may already exceed this bound.
            if sizes[a] <= 1 || weights[b].saturating_add(v.weight) > total.saturating_mul(65)/100 { continue; }
            let mut gain = 0i32;
            for stop in &v.stops {
                let c = counts[stop];
                let before = c[0] > 0 && c[1] > 0;
                let mut after = c;
                after[a] -= 1; after[b] += 1;
                gain += i32::from(before) - i32::from(after[0]>0 && after[1]>0);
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

fn connect(mask: u64, adjacency: &mut [u64]) {
    let mut bits = mask;
    while bits != 0 {
        let c = bits.trailing_zeros() as usize;
        adjacency[c] |= mask;
        bits &= bits-1;
    }
}

fn build_level(tt: &ZeroCopyTimetable<'_>, cells: Vec<u8>, count: usize) -> Level {
    let n = tt.coordinates().len();
    let mut masks = vec![0u64;n];
    for (s,m) in masks.iter_mut().enumerate() {
        for r in tt.routes_at(LocationIdx(s as u32)) { *m |= 1u64 << cells[r.idx()]; }
    }
    let mut adjacency = vec![0u64;count];
    let mut cut = vec![false;n];
    for s in 0..n {
        let own = masks[s];
        if own.count_ones()>1 { cut[s]=true; connect(own,&mut adjacency); }
        // A walking edge can cross the route partition without a shared stop.
        // Ignore direction for the lower bound, but retain both endpoints.
        for fp in tt.footpaths_from(LocationIdx(s as u32)) {
            let t = fp.target().idx();
            let other = masks[t];
            if own != 0 && other != 0 && (own|other).count_ones()>1 {
                cut[s]=true; cut[t]=true; connect(own|other,&mut adjacency);
            }
        }
    }
    let mut distance = vec![UNREACHABLE;cells.len()];
    let mut queue = VecDeque::new();
    for (s,&boundary) in cut.iter().enumerate() {
        if boundary {
            for r in tt.routes_at(LocationIdx(s as u32)) {
                if distance[r.idx()] == UNREACHABLE {
                    distance[r.idx()]=1; queue.push_back(r.idx());
                }
            }
        }
    }
    // Multi-source BFS through a relaxed, undirected route-transfer graph.
    // Scan each (cell, stop) once, including incoming and outgoing footpaths.
    let mut visited = HashSet::new();
    while let Some(r) = queue.pop_front() {
        let cell = cells[r];
        let next = distance[r].saturating_add(1);
        for stop in tt.stops_on(RouteIdx(r as u32)) {
            let s = stop.location();
            if !visited.insert((cell,s.idx())) { continue; }
            let adjacent = std::iter::once(s)
                .chain(tt.footpaths_from(s).iter().map(|fp| fp.target()))
                .chain(tt.footpaths_to(s).iter().map(|fp| fp.target()));
            for p in adjacent {
                for rr in tt.routes_at(p) {
                    let i = rr.idx();
                    if cells[i]==cell && distance[i]==UNREACHABLE {
                        distance[i]=next; queue.push_back(i);
                    }
                }
            }
        }
    }
    let mut cell_distance = vec![UNREACHABLE; count*count];
    for source in 0..count {
        let row = &mut cell_distance[source*count..(source+1)*count];
        row[source]=0;
        let mut q=VecDeque::from([source]);
        while let Some(c)=q.pop_front() {
            let mut bits=adjacency[c];
            while bits!=0 {
                let next=bits.trailing_zeros() as usize; bits &= bits-1;
                if row[next]==UNREACHABLE { row[next]=row[c]+1; q.push_back(next); }
            }
        }
    }
    Level { cells, cell_count: count, boundary_distance: distance, cell_distance,
        cut_stops: cut.iter().filter(|&&x| x).count() }
}

pub fn build_for_timetable(timetable: &Path, output: &Path) -> Result<()> {
    let mapped = super::timetable_mmap::MappedTimetable::open(timetable)?;
    let tt = mapped.view()?;
    let v = vertices(&tt);
    ensure!(!v.is_empty(), "no routes to partition");
    let mut groups = vec![(0..v.len()).collect::<Vec<_>>()];
    let mut levels = Vec::new();
    // Nested 4/16/64 route partitions (or fewer for tiny networks).
    for depth in 1..=6 {
        groups = groups.into_iter().flat_map(|g| {
            let (a,b)=bisect(g,&v);
            [a,b].into_iter().filter(|x| !x.is_empty())
        }).collect();
        if depth%2 != 0 { continue; }
        let mut cells=vec![0u8;v.len()];
        for (c,group) in groups.iter().enumerate() {
            for &r in group { cells[v[r].route]=c as u8; }
        }
        let level=build_level(&tt,cells,groups.len());
        eprintln!("mhypraptor preprocess cells={} cut_stops={} boundary_reachable_routes={}",
            level.cell_count,level.cut_stops,level.boundary_distance.iter().filter(|&&d| d!=UNREACHABLE).count());
        levels.push(level);
    }
    let index=Index { version: VERSION, topology:fingerprint(&tt), levels };
    let bytes=serde_json::to_vec(&index)?;
    std::fs::write(output,bytes).with_context(|| format!("write {}",output.display()))?;
    Ok(())
}

fn endpoint_cells(tt: &ZeroCopyTimetable<'_>, level: &Level, endpoints: &[super::raptor_query::WalkingEndpoint]) -> u64 {
    let mut result=0;
    for ep in endpoints {
        // Include every OSR candidate, plus incident walk neighbors in both
        // directions as an over-approximation of endpoint attachment.
        let s=ep.stop;
        for p in std::iter::once(s)
            .chain(tt.footpaths_from(s).iter().map(|fp| fp.target()))
            .chain(tt.footpaths_to(s).iter().map(|fp| fp.target())) {
            for r in tt.routes_at(p) { result |= 1u64 << level.cells[r.idx()]; }
        }
    }
    result
}

fn min_cell_distance(level: &Level, mut cells: u64, target: usize) -> usize {
    let mut best=usize::MAX;
    while cells!=0 {
        let c=cells.trailing_zeros() as usize; cells &= cells-1;
        let d=level.cell_distance[c*level.cell_count+target];
        if d!=UNREACHABLE { best=best.min(usize::from(d)); }
    }
    best
}

fn keep_route(active: bool, boundary: u16, from: usize, to: usize, budget: usize) -> bool {
    // A cell-to-cell transition requires at least one additional boarding.
    if from.saturating_add(to).saturating_add(1)>budget { return false; }
    if active { return true; }
    // Any journey through an inactive cell has a boarding before entry and
    // after exit. Both internal subpaths to this route need at least d
    // boardings, with the selected route counted once (2*d+1 overall).
    boundary!=UNREACHABLE && usize::from(boundary).saturating_mul(2).saturating_add(1)<=budget
}

pub(crate) fn load_mask(tt: &ZeroCopyTimetable<'_>, q: &Query) -> Result<Option<Vec<bool>>> {
    let Some(path)=std::env::var_os("EDELWEISS_MHYPRAPTOR_INDEX") else { return Ok(None); };
    let index: Index=serde_json::from_slice(&std::fs::read(&path).context("read MhypRAPTOR sidecar")?)?;
    ensure!(index.version==VERSION && index.topology==fingerprint(tt),"stale MhypRAPTOR sidecar");
    let n=tt.route_transport_ranges().len();
    let mut mask=vec![true;n];
    for level in &index.levels {
        let count=level.cell_count;
        ensure!(count>0 && count<=64 && level.cells.len()==n && level.boundary_distance.len()==n
            && level.cell_distance.len()==count*count && level.cells.iter().all(|&c| usize::from(c)<count),
            "invalid MhypRAPTOR partition dimensions");
        let source=endpoint_cells(tt,level,&q.access);
        let target=endpoint_cells(tt,level,&q.egress);
        if source==0 || target==0 { continue; }
        let active=source|target;
        let from: Vec<_>=(0..count).map(|c|min_cell_distance(level,source,c)).collect();
        let to: Vec<_>=(0..count).map(|c|min_cell_distance(level,target,c)).collect();
        for (r,keep) in mask.iter_mut().enumerate() {
            let c=usize::from(level.cells[r]);
            *keep &= keep_route(active&(1u64<<c)!=0,level.boundary_distance[r],from[c],to[c],q.max_boardings);
        }
    }
    Ok(Some(mask))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn conservative_fill_in_boarding_bound() {
        assert!(keep_route(true,UNREACHABLE,0,0,1));
        assert!(keep_route(false,1,1,1,3));
        assert!(!keep_route(false,1,1,1,2));
        assert!(keep_route(false,2,1,1,5));
        assert!(!keep_route(false,2,1,1,4));
        assert!(!keep_route(false,UNREACHABLE,1,1,15));
        assert!(!keep_route(true,1,0,usize::MAX,15));
    }
}
