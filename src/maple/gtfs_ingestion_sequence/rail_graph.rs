//! Route-local geometric multigraph for low-zoom rail rendering.
//! All output vertices are copied from a source polyline (plus interpolated cut
//! points). This is not a routing graph: a geometric crossing is not a transfer.
use rstar::{AABB, RTree, RTreeObject};
use std::collections::{BTreeMap, BTreeSet};

pub type Point = [f64; 2];
const METRES_PER_DEGREE: f64 = 111_195.0;
const CUT_EPSILON: f64 = 0.5;
// Experimental, display-only supplement. The original overlap rules are unchanged.
const PARALLEL_RADIUS: f64 = 30.0;
const PARALLEL_MIN_RUN: f64 = 1_000.0;
const PARALLEL_SAMPLE: f64 = 10.0;
// Spatial partition size in degrees; matching uses metric halos per section.
const PARTITION_DEGREES: f64 = 0.5;
const SECTION_LENGTH_M: f64 = 2_000.0;
// Bounds are per connected overlap component, not per feed. A component that
// exceeds either limit is emitted without partial geometric consolidation.
const MAX_CUTS_PER_PATH: usize = 512;
const MAX_COMPONENT_CUT_WORK: usize = 4_000_000;

#[derive(Clone)]
struct IndexedBox {
    bounds: AABB<Point>,
    index: usize,
}

impl RTreeObject for IndexedBox {
    type Envelope = AABB<Point>;
    fn envelope(&self) -> Self::Envelope {
        self.bounds.clone()
    }
}

fn delta(a: Point, b: Point) -> Point {
    let scale = ((a[1] + b[1]) * 0.5).to_radians().cos().abs();
    [
        (b[0] - a[0]) * METRES_PER_DEGREE * scale,
        (b[1] - a[1]) * METRES_PER_DEGREE,
    ]
}

fn distance(a: Point, b: Point) -> f64 {
    let d = delta(a, b);
    d[0].hypot(d[1])
}

fn interpolate(a: Point, b: Point, t: f64) -> Point {
    [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t]
}

fn valid_point(p: Point) -> bool {
    p[0].is_finite() && p[1].is_finite() && p[0].abs() <= 180.0 && p[1].abs() <= 90.0
}

fn query_bounds(p: Point, radius: f64) -> AABB<Point> {
    let dy = radius / METRES_PER_DEGREE;
    let dx = dy / (p[1].abs() + dy).min(90.0).to_radians().cos().max(1e-8);
    AABB::from_corners([p[0] - dx, p[1] - dy], [p[0] + dx, p[1] + dy])
}

struct Path {
    points: Vec<Point>,
    measures: Vec<f64>,
    index: RTree<IndexedBox>,
}

#[derive(Clone, Copy, Debug)]
struct Projection {
    measure: f64,
    error: f64,
}

impl Path {
    fn new(mut points: Vec<Point>) -> Option<Self> {
        if points.iter().any(|&p| !valid_point(p)) {
            return None;
        }
        points.dedup_by(|a, b| distance(*a, *b) < 0.001);
        if points.len() < 2 || points.windows(2).any(|p| (p[0][0] - p[1][0]).abs() > 180.0) {
            return None;
        }
        let mut measures = Vec::with_capacity(points.len());
        measures.push(0.0);
        let mut boxes = Vec::with_capacity(points.len() - 1);
        for (i, pair) in points.windows(2).enumerate() {
            measures.push(measures[i] + distance(pair[0], pair[1]));
            boxes.push(IndexedBox {
                bounds: AABB::from_corners(
                    [pair[0][0].min(pair[1][0]), pair[0][1].min(pair[1][1])],
                    [pair[0][0].max(pair[1][0]), pair[0][1].max(pair[1][1])],
                ),
                index: i,
            });
        }
        Some(Self {
            points,
            measures,
            index: RTree::bulk_load(boxes),
        })
    }

    fn length(&self) -> f64 {
        *self.measures.last().unwrap()
    }

    fn bounds(&self, radius: f64) -> AABB<Point> {
        let mut lo = [f64::INFINITY; 2];
        let mut hi = [f64::NEG_INFINITY; 2];
        for p in &self.points {
            for i in 0..2 {
                lo[i] = lo[i].min(p[i]);
                hi[i] = hi[i].max(p[i]);
            }
        }
        let dy = radius / METRES_PER_DEGREE;
        let dx = dy
            / (lo[1].abs().max(hi[1].abs()) + dy)
                .min(90.0)
                .to_radians()
                .cos()
                .max(1e-8);
        AABB::from_corners([lo[0] - dx, lo[1] - dy], [hi[0] + dx, hi[1] + dy])
    }

    fn point(&self, measure: f64) -> Point {
        let m = measure.clamp(0.0, self.length());
        let i = self.measures.partition_point(|&v| v <= m).saturating_sub(1);
        if i + 1 == self.points.len() {
            return self.points[i];
        }
        interpolate(
            self.points[i],
            self.points[i + 1],
            (m - self.measures[i]) / (self.measures[i + 1] - self.measures[i]),
        )
    }

    fn slice(&self, from: f64, to: f64) -> Vec<Point> {
        if from > to {
            let mut points = self.slice(to, from);
            points.reverse();
            return points;
        }
        let first = self.measures.partition_point(|&v| v <= from);
        let last = self.measures.partition_point(|&v| v < to);
        let mut out = vec![self.point(from)];
        if first < last {
            out.extend_from_slice(&self.points[first..last]);
        }
        out.push(self.point(to));
        out
    }

    fn tangent(&self, m: f64) -> Point {
        delta(
            self.point((m - 5.0).max(0.0)),
            self.point((m + 5.0).min(self.length())),
        )
    }

    fn projections(
        &self,
        point: Point,
        radius: f64,
        lo: f64,
        hi: f64,
        tangent: Option<Point>,
    ) -> Vec<Projection> {
        let mut out: Vec<_> = {
            let mut v = Vec::new();
            self.visit_projections(point, radius, lo, hi, tangent, |p| v.push(p));
            v
        };
        out.sort_by(|a, b| {
            a.measure
                .total_cmp(&b.measure)
                .then(a.error.total_cmp(&b.error))
        });
        out
    }

    fn visit_projections(
        &self,
        point: Point,
        radius: f64,
        lo: f64,
        hi: f64,
        tangent: Option<Point>,
        mut visit: impl FnMut(Projection),
    ) {
        for entry in self
            .index
            .locate_in_envelope_intersecting(&query_bounds(point, radius))
        {
            let i = entry.index;
            let start = self.measures[i];
            let end = self.measures[i + 1];
            if end < lo || start > hi {
                continue;
            }
            let a = self.points[i];
            let b = self.points[i + 1];
            let v = delta(a, b);
            let w = delta(a, point);
            let len_sq = v[0] * v[0] + v[1] * v[1];
            if len_sq <= 0.0 {
                continue;
            }
            if let Some(t) = tangent {
                let denom = len_sq.sqrt() * t[0].hypot(t[1]);
                // A mere crossing does not constitute a common corridor.
                if denom > 0.0 && (v[0] * t[0] + v[1] * t[1]).abs() / denom < 0.8 {
                    continue;
                }
            }
            let min_t = ((lo - start) / (end - start)).clamp(0.0, 1.0);
            let max_t = ((hi - start) / (end - start)).clamp(0.0, 1.0);
            let t = ((w[0] * v[0] + w[1] * v[1]) / len_sq).clamp(min_t, max_t);
            let error = distance(point, interpolate(a, b, t));
            if error <= radius {
                visit(Projection {
                    measure: start + t * (end - start),
                    error,
                });
            }
        }
    }

    fn nearest(
        &self,
        point: Point,
        radius: f64,
        lo: f64,
        hi: f64,
        tangent: Option<Point>,
    ) -> Option<Projection> {
        let mut best: Option<Projection> = None;
        self.visit_projections(point, radius, lo, hi, tangent, |p| {
            if best.is_none_or(|b| {
                p.error
                    .total_cmp(&b.error)
                    .then(p.measure.total_cmp(&b.measure))
                    .is_lt()
            }) {
                best = Some(p);
            }
        });
        best
    }
}

#[derive(Clone, Debug)]
pub struct Station {
    pub id: String,
    pub point: Point,
}

/// Find the minimum-error monotone sequence, trying both shape directions.
/// Searching all nearby occurrences (rather than independent nearest points)
/// handles repeated stations, loops and self-intersections.
fn locate_stations(path: &Path, stations: &[Station], radius: f64) -> Option<Vec<f64>> {
    let candidates: Vec<Vec<Projection>> = stations
        .iter()
        .map(|s| {
            let mut v = path.projections(s.point, radius, 0.0, path.length(), None);
            // Collapse projections onto adjacent vertices without dropping a distant
            // occurrence of the same station on a loop.
            let mut distinct: Vec<Projection> = Vec::new();
            for p in v.drain(..) {
                if let Some(last) = distinct.last_mut() {
                    if (p.measure - last.measure).abs() < CUT_EPSILON {
                        if p.error < last.error {
                            *last = p;
                        }
                        continue;
                    }
                }
                distinct.push(p);
            }
            distinct
        })
        .collect();
    if candidates.iter().any(Vec::is_empty) || candidates.len() < 2 {
        return None;
    }
    let solve = |reverse: bool| -> Option<(f64, Vec<f64>)> {
        let ordered: Vec<Vec<Projection>> = candidates
            .iter()
            .map(|v| {
                if reverse {
                    v.iter()
                        .rev()
                        .map(|p| Projection {
                            measure: path.length() - p.measure,
                            error: p.error,
                        })
                        .collect()
                } else {
                    v.clone()
                }
            })
            .collect();
        let mut costs: Vec<f64> = ordered[0]
            .iter()
            .map(|p| p.error * p.error + p.measure * 0.001)
            .collect();
        let mut parents = Vec::new();
        for i in 1..ordered.len() {
            let mut best = None;
            let mut j = 0;
            let mut next = Vec::with_capacity(ordered[i].len());
            let mut prev = Vec::with_capacity(ordered[i].len());
            for p in &ordered[i] {
                while j < ordered[i - 1].len() && ordered[i - 1][j].measure + 0.001 <= p.measure {
                    if costs[j].is_finite() && best.is_none_or(|k: usize| costs[j] < costs[k]) {
                        best = Some(j);
                    }
                    j += 1;
                }
                prev.push(best);
                next.push(best.map_or(f64::INFINITY, |k| costs[k] + p.error * p.error));
            }
            parents.push(prev);
            costs = next;
        }
        let last = ordered.len() - 1;
        let mut k = (0..costs.len())
            .filter(|&k| costs[k].is_finite())
            .min_by(|&a, &b| {
                (costs[a] + (path.length() - ordered[last][a].measure) * 0.001)
                    .total_cmp(&(costs[b] + (path.length() - ordered[last][b].measure) * 0.001))
            })?;
        let score = costs[k] + (path.length() - ordered[last][k].measure) * 0.001;
        let mut result = vec![0.0; ordered.len()];
        for i in (0..ordered.len()).rev() {
            result[i] = if reverse {
                path.length() - ordered[i][k].measure
            } else {
                ordered[i][k].measure
            };
            if i > 0 {
                k = parents[i - 1][k]?;
            }
        }
        Some((score, result))
    };
    let (_, result) = [solve(false), solve(true)]
        .into_iter()
        .flatten()
        .min_by(|a, b| a.0.total_cmp(&b.0))?;
    // A single-station loop with ambiguous projections must not be truncated.
    if stations.first()?.id == stations.last()?.id
        && path.length() > radius * 2.0
        && (result[0] - result[result.len() - 1]).abs() < path.length() * 0.5
    {
        return None;
    }
    Some(result)
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Endpoint {
    pub station: Option<String>,
    pub node: String,
}

impl Endpoint {
    fn station(id: &str) -> Self {
        Self {
            station: Some(id.to_owned()),
            node: format!("station:{id}"),
        }
    }

    fn virtual_at(p: Point) -> Self {
        // This is a graph identity, not a coordinate adjustment.
        Self {
            station: None,
            node: format!("junction:{:.7}:{:.7}", p[0], p[1]),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Edge {
    pub from: Endpoint,
    pub to: Endpoint,
    pub points: Vec<Point>,
    pub routes: BTreeSet<String>,
    pub source_shape_id: Option<String>,
    pub source_shape_ids: BTreeSet<String>,
    pub pattern_length_m: f64,
    pub generated: bool,
    // Unprojectable shapes remain visible as independent full source shapes.
    pub opaque: bool,
}

impl Edge {
    pub fn length(&self) -> f64 {
        self.points.windows(2).map(|p| distance(p[0], p[1])).sum()
    }

    fn normalize(&mut self) {
        if self.from > self.to
            || (self.from == self.to
                && self.points.first().partial_cmp(&self.points.last())
                    == Some(std::cmp::Ordering::Greater))
        {
            std::mem::swap(&mut self.from, &mut self.to);
            self.points.reverse();
        }
    }

    pub fn id(&self) -> String {
        let mut hash = blake3::Hasher::new();
        for node in [&self.from.node, &self.to.node] {
            hash.update(&(node.len() as u64).to_le_bytes());
            hash.update(node.as_bytes());
        }
        for p in &self.points {
            hash.update(&p[0].to_bits().to_le_bytes());
            hash.update(&p[1].to_bits().to_le_bytes());
        }
        hash.finalize().to_hex().to_string()
    }
}

/// Slice raw geometry at the observed stop projections. A failed projection
/// returns the original geometry rather than hiding the route.
pub fn pattern_edges(
    route: &str,
    source_shape_id: Option<&str>,
    points: Vec<Point>,
    stations: &[Station],
    radius: f64,
) -> Option<Vec<Edge>> {
    // Never build graph edges from synthetic straight lines between stops.
    let source_shape_id = source_shape_id?;
    let path = Path::new(points)?;
    let route_ids = BTreeSet::from([route.to_owned()]);
    let make = |from, to, points, opaque| Edge {
        from,
        to,
        points,
        routes: route_ids.clone(),
        source_shape_id: Some(source_shape_id.to_owned()),
        source_shape_ids: BTreeSet::from([source_shape_id.to_owned()]),
        pattern_length_m: path.length(),
        generated: false,
        opaque,
    };
    let Some(measures) = locate_stations(&path, stations, radius) else {
        return Some(vec![make(
            Endpoint::virtual_at(path.points[0]),
            Endpoint::virtual_at(*path.points.last().unwrap()),
            path.points.clone(),
            true,
        )]);
    };
    let mut out = Vec::new();
    for (i, pair) in measures.windows(2).enumerate() {
        if (pair[1] - pair[0]).abs() < 0.001 {
            continue;
        }
        out.push(make(
            Endpoint::station(&stations[i].id),
            Endpoint::station(&stations[i + 1].id),
            path.slice(pair[0], pair[1]),
            false,
        ));
    }
    if out.is_empty() {
        out.push(make(
            Endpoint::virtual_at(path.points[0]),
            Endpoint::virtual_at(*path.points.last().unwrap()),
            path.points.clone(),
            true,
        ));
    }
    Some(out)
}

#[derive(Clone, Copy, Debug)]
struct Overlap {
    a: usize,
    b: usize,
    a0: f64,
    a1: f64,
    b0: f64,
    b1: f64,
}

// The paired arclength test deliberately errs toward keeping distinct geometry.
// It verifies both traversals against one another, including direction and length.
fn equivalent(a: &Path, a0: f64, a1: f64, b: &Path, b0: f64, b1: f64, tolerance: f64) -> bool {
    let al = (a1 - a0).abs();
    let bl = (b1 - b0).abs();
    if al.min(bl) < 0.001 || al.max(bl) > al.min(bl) * 1.25 + tolerance {
        return false;
    }
    let n = (al.max(bl) / (tolerance * 0.35).max(5.0)).ceil() as usize;
    if n > 100_000 {
        return false;
    }
    (0..=n.max(1)).all(|i| {
        let t = i as f64 / n.max(1) as f64;
        distance(a.point(a0 + (a1 - a0) * t), b.point(b0 + (b1 - b0) * t)) <= tolerance
    })
}

// Check both traversals with ordered nearest projections instead of requiring
// equal fractional arclength. Bound projection to the candidate subpath.
fn parallel_equivalent(a: &Path, a0: f64, a1: f64, b: &Path, b0: f64, b1: f64) -> bool {
    fn directed(a: &Path, a0: f64, a1: f64, b: &Path, b0: f64, b1: f64) -> bool {
        let n = ((a1 - a0).abs() / PARALLEL_SAMPLE).ceil() as usize;
        if n == 0 || n > 100_000 {
            return false;
        }
        let sign = (b1 - b0).signum();
        if sign == 0.0 {
            return false;
        }
        let mut previous = b0;
        let mut previous_sample: Option<(f64, f64)> = None;
        for i in 0..=n {
            let m = a0 + (a1 - a0) * i as f64 / n as f64;
            let Some(p) = b.nearest(
                a.point(m), PARALLEL_RADIUS, b0.min(b1), b0.max(b1), Some(a.tangent(m)),
            ) else { return false; };
            // Permit very small numerical reversals, but not jumps across loops.
            if (p.measure - previous) * sign < -CUT_EPSILON
                || (p.measure - previous).abs() > PARALLEL_SAMPLE * 3.0 + PARALLEL_RADIUS
            {
                return false;
            }
            if (i == 0 && (p.measure - b0).abs() > PARALLEL_RADIUS)
                || (i == n && (p.measure - b1).abs() > PARALLEL_RADIUS)
            {
                return false;
            }
            // The distance to a fixed polyline is 1-Lipschitz along a
            // path. If both endpoint errors and interval length cannot
            // certify the radius, refine the interval instead of accepting
            // a potentially missed narrow divergence.
            fn certify(a: &Path, b: &Path, left: (f64,f64), right: (f64,f64), lo: f64, hi: f64, depth: u8) -> bool {
                if left.1 + right.1 + (right.0-left.0).abs() <= 2.0*PARALLEL_RADIUS {
                    return true;
                }
                if depth == 12 { return false; }
                let m = (left.0+right.0)*0.5;
                let Some(p) = b.nearest(a.point(m),PARALLEL_RADIUS,lo,hi,None) else { return false; };
                certify(a,b,left,(m,p.error),lo,hi,depth+1)
                    && certify(a,b,(m,p.error),right,lo,hi,depth+1)
            }
            if let Some(prev) = previous_sample {
                if !certify(a,b,prev,(m,p.error),b0.min(b1),b0.max(b1),0) {
                    return false;
                }
            }
            previous_sample = Some((m,p.error));
            previous = p.measure;
        }
        true
    }
    distance(a.point(a0), b.point(b0)) <= PARALLEL_RADIUS
        && distance(a.point(a1), b.point(b1)) <= PARALLEL_RADIUS
        && directed(a, a0, a1, b, b0, b1)
        && directed(b, b0, b1, a, a0, a1)
}

/// Find common, ordered runs of geometry, not just identical station pairs.
/// Samples of the shorter path plus projected endpoints make this work for
/// express/local overlaps and branches diverging between stations.
fn overlaps(a: &Path, b: &Path, ai: usize, bi: usize, tolerance: f64) -> Vec<Overlap> {
    overlaps_impl(a, b, ai, bi, tolerance, false)
}

fn overlaps_impl(a: &Path, b: &Path, ai: usize, bi: usize, tolerance: f64, parallel: bool) -> Vec<Overlap> {
    if a.length() > b.length() {
        return overlaps_impl(b, a, bi, ai, tolerance, parallel);
    }
    let al = a.length();
    let bl = b.length();
    let matches = |a0: f64, a1: f64, b0: f64, b1: f64| {
        if parallel {
            (a1 - a0).abs().min((b1 - b0).abs()) >= PARALLEL_MIN_RUN
                && parallel_equivalent(a, a0, a1, b, b0, b1)
        } else {
            equivalent(a, a0, a1, b, b0, b1, tolerance)
        }
    };
    for (b0, b1) in [(0.0, bl), (bl, 0.0)] {
        if matches(0.0, al, b0, b1) {
            return vec![Overlap {
                a: ai,
                b: bi,
                a0: 0.0,
                a1: al,
                b0,
                b1,
            }];
        }
    }
    let step = if parallel { 50.0 } else { (tolerance * 0.35).max(5.0) };
    let n = (al / step).ceil() as usize;
    if n > 100_000 {
        return Vec::new();
    }
    let mut samples: Vec<f64> = (0..=n.max(1))
        .map(|i| al * i as f64 / n.max(1) as f64)
        .collect();
    let anchors = [b.point(0.0), b.point(bl)].map(|p| a.nearest(p, tolerance, 0.0, al, None));
    for p in anchors.iter().flatten() {
        samples.push(p.measure);
    }
    samples.sort_by(f64::total_cmp);
    samples.dedup_by(|a, b| (*a - *b).abs() < 0.001);
    let mut result = Vec::new();
    let mut run: Vec<(f64, f64)> = Vec::new();
    let flush = |run: &mut Vec<(f64, f64)>, out: &mut Vec<Overlap>| {
        if let (Some(&(a0, b0)), Some(&(a1, b1))) = (run.first(), run.last()) {
            // Full short spans may still be a genuine shared station interval.
            let full_short = a0 < CUT_EPSILON && al - a1 < CUT_EPSILON;
            if (a1 - a0 >= tolerance * 2.0 || full_short)
                && matches(a0, a1, b0, b1)
            {
                out.push(Overlap {
                    a: ai,
                    b: bi,
                    a0,
                    a1,
                    b0,
                    b1,
                });
            }
        }
        run.clear();
    };
    for m in samples {
        let p = b.nearest(a.point(m), tolerance, 0.0, bl, Some(a.tangent(m)));
        let Some(p) = p else {
            flush(&mut run, &mut result);
            continue;
        };
        // Do not extend the overlap beyond an endpoint merely because the
        // closest point is clamped there.
        if (p.measure < CUT_EPSILON
            && anchors[0].is_some_and(|q| (q.measure - m).abs() > CUT_EPSILON))
            || (bl - p.measure < CUT_EPSILON
                && anchors[1].is_some_and(|q| (q.measure - m).abs() > CUT_EPSILON))
        {
            flush(&mut run, &mut result);
            continue;
        }
        if let Some(&(previous_a, previous_b)) = run.last() {
            let step = p.measure - previous_b;
            let forward = run
                .first()
                .map_or(0.0, |&(_, start_b)| previous_b - start_b);
            if step.abs() < 0.001
                || step.abs() > (m - previous_a) * 3.0 + tolerance
                || (forward.abs() > 0.001 && step.signum() != forward.signum())
            {
                flush(&mut run, &mut result);
            }
        }
        run.push((m, p.measure));
    }
    flush(&mut run, &mut result);
    result
}

#[derive(Clone)]
struct Cut {
    measure: f64,
    endpoint: Endpoint,
}

// Return the actual stored cut (including its canonical measure) only when
// the destination changed. Station promotions must also be propagated.
fn add_cut(cuts: &mut Vec<Cut>, measure: f64, endpoint: Endpoint) -> Option<Cut> {
    let i = cuts.partition_point(|c| c.measure < measure - CUT_EPSILON);
    if let Some(c) = cuts
        .get_mut(i)
        .filter(|c| (c.measure - measure).abs() <= CUT_EPSILON)
    {
        if c.endpoint.station.is_none() && endpoint.station.is_some() {
            c.endpoint = endpoint;
            return Some(c.clone());
        }
        return None;
    }
    let i = cuts.partition_point(|c| c.measure < measure);
    let cut = Cut { measure, endpoint };
    cuts.insert(i, cut.clone());
    Some(cut)
}

fn project_cut(
    measure: f64,
    point: Point,
    to: &Path,
    f0: f64,
    f1: f64,
    t0: f64,
    t1: f64,
    tolerance: f64,
) -> Option<f64> {
    if (measure - f0).abs() <= CUT_EPSILON {
        Some(t0)
    } else if (measure - f1).abs() <= CUT_EPSILON {
        Some(t1)
    } else {
        to.nearest(point, tolerance, t0.min(t1), t0.max(t1), None)
            .map(|p| p.measure)
    }
}

// Each queued event represents a new cut or a station promotion. Previously
// processed cuts are not cloned and reprojected merely because a different
// cut was added to the same path.
fn propagate_component(
    members: &[usize],
    overlaps: &[usize],
    incident: &[Vec<usize>],
    common: &[Overlap],
    paths: &[Path],
    cuts: &mut [Vec<Cut>],
    tolerance: f64,
    max_cuts: usize,
    max_work: usize,
) -> Result<usize, (usize, &'static str)> {
    use std::collections::VecDeque;
    // Seed all overlap endpoints before scheduling propagation. Check the
    // per-path bound even during initialization, before allocating a queue.
    for &k in overlaps {
        let o = &common[k];
        for (i, m) in [(o.a, o.a0), (o.a, o.a1), (o.b, o.b0), (o.b, o.b1)] {
            add_cut(&mut cuts[i], m, Endpoint::virtual_at(paths[i].point(m)));
            if cuts[i].len() > max_cuts {
                return Err((0, "initial cut limit"));
            }
        }
    }
    let mut queue = VecDeque::new();
    for &i in members {
        // Even a very large component must not allocate an unbounded event
        // queue before the work budget starts.
        if queue.len().saturating_add(cuts[i].len()) > max_work {
            return Err((0, "initial event limit"));
        }
        queue.extend(cuts[i].iter().cloned().map(|c| (i, c)));
    }
    let mut work = 0usize;
    while let Some((i, event)) = queue.pop_front() {
        let point = paths[i].point(event.measure);
        for &k in &incident[i] {
            // Count all examined incident edges, including rejected ranges.
            if work >= max_work {
                return Err((work, "propagation work limit"));
            }
            work += 1;
            let o = &common[k];
            let (j, f0, f1, t0, t1) = if o.a == i {
                (o.b, o.a0, o.a1, o.b0, o.b1)
            } else {
                (o.a, o.b0, o.b1, o.a0, o.a1)
            };
            if event.measure < f0.min(f1) - CUT_EPSILON || event.measure > f0.max(f1) + CUT_EPSILON
            {
                continue;
            }
            if let Some(m) = project_cut(event.measure, point, &paths[j], f0, f1, t0, t1, tolerance)
            {
                if let Some(cut) = add_cut(&mut cuts[j], m, event.endpoint.clone()) {
                    if cuts[j].len() > max_cuts {
                        return Err((work, "propagated cut limit"));
                    }
                    queue.push_back((j, cut));
                }
            }
        }
    }
    Ok(work)
}

// Discover overlap-connected components using adjacency lists. If closure
// exceeds a budget, discard *all* cuts of that component, so no partially
// aligned pieces can enter endpoint grouping. Other components still merge.
fn propagate_cuts(
    common: &mut Vec<Overlap>,
    paths: &[Path],
    cuts: &mut [Vec<Cut>],
    tolerance: f64,
    max_cuts: usize,
    max_work: usize,
) {
    let started = std::time::Instant::now();
    let mut incident = vec![Vec::new(); paths.len()];
    for (k, o) in common.iter().enumerate() {
        incident[o.a].push(k);
        incident[o.b].push(k);
    }
    let mut visited = vec![false; paths.len()];
    let mut components = 0usize;
    let mut fallback_paths = 0usize;
    let mut total_work = 0usize;
    for root in 0..paths.len() {
        if visited[root] || incident[root].is_empty() {
            continue;
        }
        components += 1;
        let mut members = vec![root];
        let mut overlaps = Vec::new();
        visited[root] = true;
        let mut pos = 0;
        while pos < members.len() {
            let i = members[pos];
            pos += 1;
            for &k in &incident[i] {
                let o = &common[k];
                let j = if o.a == i {
                    overlaps.push(k);
                    o.b
                } else {
                    o.a
                };
                if !visited[j] {
                    visited[j] = true;
                    members.push(j);
                }
            }
        }
        // Keep overlap anchor insertion deterministic in original discovery order.
        overlaps.sort_unstable();
        match propagate_component(
            &members, &overlaps, &incident, common, paths, cuts, tolerance, max_cuts, max_work,
        ) {
            Ok(work) => total_work = total_work.saturating_add(work),
            Err((work, reason)) => {
                total_work = total_work.saturating_add(work);
                fallback_paths += members.len();
                eprintln!(
                    "Rail graph cut propagation fallback: reason={reason} paths={} overlaps={} work={work}; retaining original edges",
                    members.len(),
                    overlaps.len()
                );
                for i in members {
                    cuts[i].clear();
                }
            }
        }
    }
    common.retain(|o| !cuts[o.a].is_empty() && !cuts[o.b].is_empty());
    eprintln!(
        "Rail graph cuts: components={components} work={total_work} cuts={} fallback_paths={fallback_paths} overlaps={} elapsed={:.2}s",
        cuts.iter().map(Vec::len).sum::<usize>(),
        common.len(),
        started.elapsed().as_secs_f64()
    );
}

struct Nodes {
    parents: Vec<usize>,
    endpoints: Vec<Endpoint>,
}

impl Nodes {
    fn root(&mut self, i: usize) -> usize {
        // Joins choose the canonical station/virtual endpoint, not a root
        // by rank. A large overlap component can therefore form a very deep
        // parent chain. Find and compress it iteratively: stack use is O(1)
        // and the canonical representative is unchanged.
        let mut root = i;
        while self.parents[root] != root {
            root = self.parents[root];
        }
        let mut current = i;
        while self.parents[current] != current {
            let parent = self.parents[current];
            self.parents[current] = root;
            current = parent;
        }
        root
    }

    fn join(&mut self, i: usize, j: usize) {
        let a = self.root(i);
        let b = self.root(j);
        if a == b {
            return;
        }
        if self.endpoints[a].station.is_some()
            && self.endpoints[b].station.is_some()
            && self.endpoints[a].station != self.endpoints[b].station
        {
            return;
        }
        let (keep, drop) =
            if self.endpoints[a].station.is_some() && self.endpoints[b].station.is_none() {
                (a, b)
            } else if self.endpoints[b].station.is_some() && self.endpoints[a].station.is_none() {
                (b, a)
            } else if self.endpoints[a] <= self.endpoints[b] {
                (a, b)
            } else {
                (b, a)
            };
        self.parents[drop] = keep;
    }

    fn endpoint(&mut self, i: usize) -> Endpoint {
        let root = self.root(i);
        self.endpoints[root].clone()
    }
}

#[derive(Clone, Copy)]
struct OrderedLength(f64);
impl PartialEq for OrderedLength {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for OrderedLength {}
impl PartialOrd for OrderedLength {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for OrderedLength {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0)
    }
}

// Index bounded arclength sections, not entire diagonal country-scale envelopes.
// The original path remains intact for overlap verification and station cuts.
fn section_boxes(path: &Path, index: usize, radius: f64) -> Vec<IndexedBox> {
    let count = (path.length() / SECTION_LENGTH_M).ceil().max(1.0) as usize;
    (0..count)
        .map(|i| {
            let from = i as f64 * SECTION_LENGTH_M;
            let to = ((i + 1) as f64 * SECTION_LENGTH_M).min(path.length());
            let points = path.slice(from, to);
            let mut lo = [f64::INFINITY; 2];
            let mut hi = [f64::NEG_INFINITY; 2];
            for p in points {
                for axis in 0..2 {
                    lo[axis] = lo[axis].min(p[axis]);
                    hi[axis] = hi[axis].max(p[axis]);
                }
            }
            let dy = radius / METRES_PER_DEGREE;
            let dx = dy
                / (lo[1].abs().max(hi[1].abs()) + dy)
                    .min(90.0)
                    .to_radians()
                    .cos()
                    .max(1e-8);
            IndexedBox {
                bounds: AABB::from_corners([lo[0] - dx, lo[1] - dy], [hi[0] + dx, hi[1] + dy]),
                index,
            }
        })
        .collect()
}

#[cfg(test)]
fn local_candidates(
    path: &Path,
    i: usize,
    index: &RTree<IndexedBox>,
    tolerance: f64,
) -> BTreeSet<usize> {
    filtered_candidates(path, i, index, tolerance, |_| true)
}

fn filtered_candidates(
    path: &Path,
    i: usize,
    index: &RTree<IndexedBox>,
    tolerance: f64,
    include: impl Fn(usize) -> bool,
) -> BTreeSet<usize> {
    let mut candidates = BTreeSet::new();
    for section in section_boxes(path, i, tolerance) {
        for hit in index.locate_in_envelope_intersecting(&section.bounds) {
            if hit.index > i && include(hit.index) {
                candidates.insert(hit.index);
            }
        }
    }
    candidates
}

/// Consolidate a route or an operator's routes. The same algorithm is used for
/// both scopes. Route memberships are unioned, never overwritten.
pub fn consolidate(input: Vec<Edge>, tolerance: f64) -> Vec<Edge> {
    consolidate_impl(input, tolerance, false)
}

/// Route inputs have already been consolidated individually. Avoid repeating
/// expensive overlap discovery for edges belonging exclusively to the same
/// route; the final endpoint grouping still merges newly cut pieces.
pub fn consolidate_routes(input: Vec<Edge>, tolerance: f64) -> Vec<Edge> {
    consolidate_impl(input, tolerance, true)
}

// Fixed representatives: match directly against existing source geometry,
 // record memberships as intervals, then split only once. No overlap-component
 // closure or recursive cut propagation is needed.
#[derive(Clone)]
struct CoverageInterval {
    start: f64,
    end: f64,
    routes: BTreeSet<String>,
    shapes: BTreeSet<String>,
}

struct Representative {
    edge: Edge,
    path: Path,
    coverage: Vec<CoverageInterval>,
}

fn geometry_key(points: &[Point]) -> String {
    // Direction-independent, exact geometry identity, independent of station IDs.
    // Only used in the display graph; route-local station identities are untouched.
    fn hash(points: impl Iterator<Item = Point>) -> String {
        let mut h = blake3::Hasher::new();
        for p in points {
            h.update(&p[0].to_bits().to_le_bytes());
            h.update(&p[1].to_bits().to_le_bytes());
        }
        h.finalize().to_hex().to_string()
    }
    hash(points.iter().copied()).min(hash(points.iter().rev().copied()))
}

fn display_piece(edge: &Edge, path: &Path, start: f64, end: f64) -> Edge {
    let mut out = edge.clone();
    out.points = path.slice(start, end);
    if start > 0.001 {
        out.from = Endpoint::virtual_at(out.points[0]);
    }
    if end < path.length() - 0.001 {
        out.to = Endpoint::virtual_at(*out.points.last().unwrap());
    }
    out
}

// A lower-cost discovery pass locates candidates; the existing bidirectional
// 10 m verification still decides whether to accept them.
fn representative_overlaps(input: &Path, rep: &Path, id: usize) -> Vec<(f64, f64, f64, f64)> {
    // Most local services are fully contained in a longer representative.
    // Try both endpoint projections before scanning partial overlaps.
    let end = input.length();
    let project = |m| rep.nearest(input.point(m), PARALLEL_RADIUS, 0.0, rep.length(), Some(input.tangent(m)));
    if let (Some(a),Some(b)) = (project(0.0),project(end)) {
        if (b.measure-a.measure).abs() >= PARALLEL_MIN_RUN
            && parallel_equivalent(input,0.0,end,rep,a.measure,b.measure) {
            return vec![(0.0,end,a.measure,b.measure)];
        }
    }
    overlaps_impl(input, rep, usize::MAX, id, PARALLEL_RADIUS, true)
        .into_iter()
        .map(|o| {
            if o.a == usize::MAX {
                (o.a0, o.a1, o.b0, o.b1)
            } else if o.b0 <= o.b1 {
                (o.b0, o.b1, o.a0, o.a1)
            } else {
                (o.b1, o.b0, o.a1, o.a0)
            }
        })
        .collect()
}

fn add_representative(
    edge: Edge,
    path: Path,
    reps: &mut Vec<Representative>,
    index: &mut RTree<IndexedBox>,
) {
    let id = reps.len();
    for section in section_boxes(&path, id, 0.0) {
        index.insert(section);
    }
    reps.push(Representative { edge, path, coverage: Vec::new() });
}

fn adjust_members(counts: &mut BTreeMap<String, usize>, members: &BTreeSet<String>, add: bool) {
    for member in members {
        if add {
            *counts.entry(member.clone()).or_default() += 1;
        } else if let Some(count) = counts.get_mut(member) {
            *count -= 1;
            if *count == 0 {
                counts.remove(member);
            }
        }
    }
}

fn emit_representative(rep: Representative, out: &mut Vec<Edge>) {
    if rep.coverage.is_empty() {
        let mut e = rep.edge;
        e.normalize();
        out.push(e);
        return;
    }
    let mut events = Vec::with_capacity(rep.coverage.len() * 2 + 2);
    // Sentinel endpoints ensure the whole representative is retained.
    events.push((0.0, usize::MAX, true));
    events.push((rep.path.length(), usize::MAX, false));
    for (i, c) in rep.coverage.iter().enumerate() {
        events.push((c.start, i, true));
        events.push((c.end, i, false));
    }
    events.sort_by(|a,b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
    let mut routes: BTreeMap<_,_> = rep.edge.routes.iter().cloned().map(|r| (r,1usize)).collect();
    let mut shapes: BTreeMap<_,_> = rep.edge.source_shape_ids.iter().cloned().map(|r| (r,1usize)).collect();
    let mut previous = 0.0;
    let mut runs: Vec<(f64,f64,BTreeSet<String>,BTreeSet<String>)> = Vec::new();
    let mut i = 0;
    while i < events.len() {
        let at = events[i].0;
        if at > previous {
            let rs: BTreeSet<_> = routes.keys().cloned().collect();
            let ss: BTreeSet<_> = shapes.keys().cloned().collect();
            // Only remove boundaries when memberships and provenance agree.
            // Never round a station or shrink a genuine membership interval.
            if let Some(last) = runs.last_mut().filter(|r| r.2 == rs && r.3 == ss) {
                last.1 = at;
            } else {
                runs.push((previous,at,rs,ss));
            }
        }
        while i < events.len() && events[i].0 == at {
            let (_, id, add) = events[i];
            if id != usize::MAX {
                let c = &rep.coverage[id];
                adjust_members(&mut routes, &c.routes, add);
                adjust_members(&mut shapes, &c.shapes, add);
            }
            i += 1;
        }
        previous = at;
    }
    for (start,end,routes,shapes) in runs {
        let mut e = display_piece(&rep.edge, &rep.path, start, end);
        e.routes = routes;
        e.source_shape_ids = shapes;
        e.normalize();
        out.push(e);
    }
}

/// SNCB display experiment: exact deduplication, longest-first spatial
/// matching, direct interval attribution, and a single event sweep.
pub fn consolidate_routes_parallel(input: Vec<Edge>, _tolerance: f64) -> Vec<Edge> {
    let started = std::time::Instant::now();
    let input_count = input.len();
    let mut exact: BTreeMap<String, Edge> = BTreeMap::new();
    let mut out = Vec::new();
    let mut exact_merges = 0usize;
    for mut e in input {
        e.normalize();
        if e.opaque || e.generated {
            out.push(e);
            continue;
        }
        let key = geometry_key(&e.points);
        if let Some(old) = exact.get_mut(&key) {
            old.routes.extend(e.routes);
            old.source_shape_ids.extend(e.source_shape_ids);
            exact_merges += 1;
        } else {
            exact.insert(key,e);
        }
    }
    let mut ordered: Vec<_> = exact.into_values().collect();
    ordered.sort_by_cached_key(|e| (std::cmp::Reverse(OrderedLength(e.length())), e.id()));
    let mut reps = Vec::<Representative>::new();
    let mut index = RTree::<IndexedBox>::new();
    let mut comparisons = 0usize;
    let mut detected = 0usize;
    let mut accepted = 0usize;
    let mut matched_m = 0.0;
    let mut unmatched_m = 0.0;
    for edge in ordered {
        let Some(path) = Path::new(edge.points.clone()) else {
            out.push(edge);
            continue;
        };
        let length = path.length();
        let mut nearby = BTreeSet::new();
        if length >= PARALLEL_MIN_RUN {
            for section in section_boxes(&path, 0, PARALLEL_RADIUS) {
                for hit in index.locate_in_envelope_intersecting(&section.bounds) {
                    if reps[hit.index].path.length() >= PARALLEL_MIN_RUN {
                        nearby.insert(hit.index);
                    }
                }
            }
        }
        let mut candidates = Vec::new();
        for id in nearby {
            comparisons += 1;
            for (a0,a1,b0,b1) in representative_overlaps(&path, &reps[id].path, id) {
                candidates.push((id,a0,a1,b0,b1));
                detected += 1;
            }
            if candidates.last().is_some_and(|c| c.1 == 0.0 && c.2 == length) {
                break;
            }
        }
        candidates.sort_by(|a,b| (b.2-b.1).total_cmp(&(a.2-a.1))
            .then(a.0.cmp(&b.0)).then(a.1.total_cmp(&b.1)).then(a.3.total_cmp(&b.3)));
        let mut remaining = vec![(0.0,length)];
        for (id,a0,a1,b0,b1) in candidates {
            let mut next = Vec::new();
            for (lo,hi) in remaining {
                let start = lo.max(a0);
                let end = hi.min(a1);
                if end-start < PARALLEL_MIN_RUN {
                    next.push((lo,hi));
                    continue;
                }
                let rep = &reps[id].path;
                // Overlapping candidate runs can be clipped by an earlier
                // assignment. Reproject and verify the clipped run directly.
                let project = |m: f64| {
                    rep.nearest(path.point(m), PARALLEL_RADIUS, b0.min(b1), b0.max(b1),
                        Some(path.tangent(m))).map(|p| p.measure)
                };
                let full = start == a0 && end == a1;
                let mapped = if full { Some((b0,b1)) } else { project(start).zip(project(end)) };
                let Some((u,v)) = mapped else {
                    next.push((lo,hi));
                    continue;
                };
                if (v-u).abs() < PARALLEL_MIN_RUN
                    || (v-u).signum() != (b1-b0).signum()
                    || (!full && !parallel_equivalent(&path,start,end,rep,u,v)) {
                    next.push((lo,hi));
                    continue;
                }
                reps[id].coverage.push(CoverageInterval {
                    start: u.min(v), end: u.max(v),
                    routes: edge.routes.clone(), shapes: edge.source_shape_ids.clone(),
                });
                matched_m += end-start;
                accepted += 1;
                if start > lo { next.push((lo,start)); }
                if end < hi { next.push((end,hi)); }
            }
            remaining = next;
            if remaining.is_empty() { break; }
        }
        // Only unmatched geometry becomes a new immutable representative.
        // This prevents transitive snapping and retains all uncovered tails.
        if remaining.as_slice() == [(0.0,length)] {
            unmatched_m += length;
            add_representative(edge,path,&mut reps,&mut index);
            continue;
        }
        for (lo,hi) in remaining {
            unmatched_m += hi-lo;
            let piece = display_piece(&edge,&path,lo,hi);
            if let Some(p) = Path::new(piece.points.clone()) {
                add_representative(piece,p,&mut reps,&mut index);
            } else {
                // A tiny residual must not silently disappear.
                let mut piece = piece;
                piece.normalize();
                out.push(piece);
            }
        }
    }
    let representatives = reps.len();
    let match_seconds = started.elapsed().as_secs_f64();
    for rep in reps {
        emit_representative(rep,&mut out);
    }
    // Different representatives can acquire identical output pieces after
    // slicing. Union exact IDs before the database primary key sees them.
    let mut unique: BTreeMap<String,Edge> = BTreeMap::new();
    for e in out {
        let key = e.id();
        if let Some(old) = unique.get_mut(&key) {
            old.routes.extend(e.routes);
            old.source_shape_ids.extend(e.source_shape_ids);
        } else {
            unique.insert(key,e);
        }
    }
    eprintln!("Rail representative graph: input={input_count} exact_merges={exact_merges} representatives={representatives} comparisons={comparisons} detected={detected} accepted={accepted} matched_m={matched_m:.2} unmatched_m={unmatched_m:.2} output={} match_seconds={match_seconds:.2} elapsed={:.2}",
        unique.len(),started.elapsed().as_secs_f64());
    unique.into_values().collect()
}

fn consolidate_impl(input: Vec<Edge>, tolerance: f64, route_first: bool) -> Vec<Edge> {
    consolidate_impl_with_limits(
        input,
        tolerance,
        route_first,
        MAX_CUTS_PER_PATH,
        MAX_COMPONENT_CUT_WORK,
    )
}

fn consolidate_impl_with_limits(
    input: Vec<Edge>,
    tolerance: f64,
    route_first: bool,
    max_cuts: usize,
    max_work: usize,
) -> Vec<Edge> {
    consolidate_impl_mode(input, tolerance, route_first, max_cuts, max_work, false)
}

fn consolidate_impl_mode(
    mut input: Vec<Edge>,
    tolerance: f64,
    route_first: bool,
    max_cuts: usize,
    max_work: usize,
    parallel: bool,
) -> Vec<Edge> {
    for e in &mut input {
        e.normalize();
    }
    input.sort_by_cached_key(|e| {
        (
            e.generated,
            std::cmp::Reverse(OrderedLength(e.pattern_length_m)),
            e.source_shape_id.clone(),
            e.id(),
        )
    });
    let mut exact: BTreeMap<String, Edge> = BTreeMap::new();
    for e in input {
        let key = e.id();
        if let Some(old) = exact.get_mut(&key) {
            old.routes.extend(e.routes);
            old.source_shape_ids.extend(e.source_shape_ids);
        } else {
            exact.insert(key, e);
        }
    }
    let mut opaque = Vec::new();
    let mut edges = Vec::new();
    let mut paths = Vec::new();
    for e in exact.into_values() {
        if e.opaque {
            opaque.push(e);
        } else if let Some(p) = Path::new(e.points.clone()) {
            paths.push(p);
            edges.push(e);
        } else {
            opaque.push(e);
        }
    }
    let started = std::time::Instant::now();
    // Index short sections into geographic cells. Query each section with a
    // metric halo, including neighboring cells; a path pair is verified once.
    fn cells(bounds: &AABB<Point>) -> impl Iterator<Item = (i32, i32)> {
        let lo = bounds.lower();
        let hi = bounds.upper();
        let x = |v: f64| (v.clamp(-180.0, 180.0) / PARTITION_DEGREES).floor() as i32;
        let y = |v: f64| (v.clamp(-90.0, 90.0) / PARTITION_DEGREES).floor() as i32;
        (x(lo[0])..=x(hi[0])).flat_map(move |i| (y(lo[1])..=y(hi[1])).map(move |j| (i, j)))
    }
    let mut partitions: BTreeMap<(i32, i32), Vec<IndexedBox>> = BTreeMap::new();
    let mut station_pairs: BTreeMap<(String, String), Vec<usize>> = BTreeMap::new();
    for (i, p) in paths.iter().enumerate() {
        for section in section_boxes(p, i, 0.0) {
            for cell in cells(&section.bounds) {
                partitions.entry(cell).or_default().push(section.clone());
            }
        }
        if let (Some(a), Some(b)) = (&edges[i].from.station, &edges[i].to.station) {
            let key = if a <= b {
                (a.clone(), b.clone())
            } else {
                (b.clone(), a.clone())
            };
            station_pairs.entry(key).or_default().push(i);
        }
    }
    let partitions: BTreeMap<_, _> = partitions
        .into_iter()
        .map(|(cell, sections)| (cell, RTree::bulk_load(sections)))
        .collect();
    let mut common = Vec::new();
    let mut comparisons = 0usize;
    let mut station_candidates = 0usize;
    let mut supplemental_overlaps = 0usize;
    for (i, a) in paths.iter().enumerate() {
        let include = |j: usize| {
            j > i
                && (!route_first
                    || edges[i].routes.len() != 1
                    || edges[i].routes != edges[j].routes)
        };
        let mut nearby = BTreeSet::new();
        if let (Some(a), Some(b)) = (&edges[i].from.station, &edges[i].to.station) {
            let key = if a <= b {
                (a.clone(), b.clone())
            } else {
                (b.clone(), a.clone())
            };
            if let Some(indices) = station_pairs.get(&key) {
                nearby.extend(indices.iter().copied().filter(|&j| include(j)));
            }
        }
        station_candidates += nearby.len();
        for section in section_boxes(a, i, tolerance) {
            for cell in cells(&section.bounds) {
                if let Some(index) = partitions.get(&cell) {
                    for hit in index.locate_in_envelope_intersecting(&section.bounds) {
                        if include(hit.index) {
                            nearby.insert(hit.index);
                        }
                    }
                }
            }
        }
        for j in nearby {
            comparisons += 1;
            let ordinary = overlaps(a, &paths[j], i, j, tolerance);
            if parallel && a.length().min(paths[j].length()) >= PARALLEL_MIN_RUN {
                for candidate in overlaps_impl(a, &paths[j], i, j, PARALLEL_RADIUS, true) {
                    // Both detectors orient pairs by the shorter path. Do not
                    // introduce additional cuts for already-covered intervals.
                    let covered = ordinary.iter().any(|o| {
                        o.a == candidate.a && o.b == candidate.b
                            && o.a0 <= candidate.a0 + PARALLEL_SAMPLE
                            && o.a1 >= candidate.a1 - PARALLEL_SAMPLE
                            && o.b0.min(o.b1) <= candidate.b0.min(candidate.b1) + PARALLEL_SAMPLE
                            && o.b0.max(o.b1) >= candidate.b0.max(candidate.b1) - PARALLEL_SAMPLE
                    });
                    if !covered {
                        common.push(candidate);
                        supplemental_overlaps += 1;
                    }
                }
            }
            common.extend(ordinary);
        }
    }
    eprintln!(
        "Rail graph: paths={} partitions={} station_candidates={} comparisons={} overlaps={} elapsed={:.2}s",
        paths.len(),
        partitions.len(),
        station_candidates,
        comparisons,
        common.len(),
        started.elapsed().as_secs_f64()
    );
    if parallel {
        eprintln!("Rail graph supplemental parallel overlaps={supplemental_overlaps}");
    }
    let mut cuts: Vec<Vec<Cut>> = edges
        .iter()
        .zip(&paths)
        .map(|(e, p)| {
            vec![
                Cut {
                    measure: 0.0,
                    endpoint: e.from.clone(),
                },
                Cut {
                    measure: p.length(),
                    endpoint: e.to.clone(),
                },
            ]
        })
        .collect();
    propagate_cuts(
        &mut common,
        &paths,
        &mut cuts,
        tolerance,
        max_cuts,
        max_work,
    );
    let join_started = std::time::Instant::now();
    let mut offsets = Vec::new();
    let mut endpoints = Vec::new();
    for c in &cuts {
        offsets.push(endpoints.len());
        endpoints.extend(c.iter().map(|c| c.endpoint.clone()));
    }
    let mut nodes = Nodes {
        parents: (0..endpoints.len()).collect(),
        endpoints,
    };
    let mut by_node = BTreeMap::new();
    for i in 0..nodes.endpoints.len() {
        // Station identity is feed-scoped. Virtual endpoints are only joined
        // through confirmed common geometry, except already canonical hints.
        if let Some(j) = by_node.insert(nodes.endpoints[i].node.clone(), i) {
            nodes.join(i, j);
        }
    }
    for o in &common {
        let start = cuts[o.a].partition_point(|c| c.measure < o.a0 - CUT_EPSILON);
        let end = cuts[o.a].partition_point(|c| c.measure <= o.a1 + CUT_EPSILON);
        for (offset, c) in cuts[o.a][start..end].iter().enumerate() {
            let i = start + offset;
            let m = project_cut(
                c.measure,
                paths[o.a].point(c.measure),
                &paths[o.b],
                o.a0,
                o.a1,
                o.b0,
                o.b1,
                tolerance,
            );
            if let Some(m) = m {
                let j = cuts[o.b].partition_point(|c| c.measure < m - CUT_EPSILON);
                if cuts[o.b]
                    .get(j)
                    .is_some_and(|c| (c.measure - m).abs() <= CUT_EPSILON)
                {
                    nodes.join(offsets[o.a] + i, offsets[o.b] + j);
                }
            }
        }
    }
    eprintln!(
        "Rail graph node joins: nodes={} elapsed={:.2}s",
        nodes.endpoints.len(),
        join_started.elapsed().as_secs_f64()
    );
    let grouping_started = std::time::Instant::now();
    let mut pieces = Vec::new();
    for (i, e) in edges.into_iter().enumerate() {
        if cuts[i].is_empty() {
            // The entire overlap component fell back. Preserve the exact
            // normalized source edge and all route/source memberships.
            opaque.push(e);
            continue;
        }
        for (j, pair) in cuts[i].windows(2).enumerate() {
            if pair[1].measure - pair[0].measure < 0.001 {
                continue;
            }
            let mut piece = Edge {
                from: nodes.endpoint(offsets[i] + j),
                to: nodes.endpoint(offsets[i] + j + 1),
                points: paths[i].slice(pair[0].measure, pair[1].measure),
                routes: e.routes.clone(),
                source_shape_id: e.source_shape_id.clone(),
                source_shape_ids: e.source_shape_ids.clone(),
                pattern_length_m: e.pattern_length_m,
                generated: e.generated,
                opaque: false,
            };
            piece.normalize();
            pieces.push(piece);
        }
    }
    pieces.sort_by_cached_key(|e| {
        (
            e.generated,
            std::cmp::Reverse(OrderedLength(e.pattern_length_m)),
            e.source_shape_id.clone(),
            e.id(),
        )
    });
    let mut groups: BTreeMap<(Endpoint, Endpoint), Vec<(Edge, Path)>> = BTreeMap::new();
    for piece in pieces {
        let Some(path) = Path::new(piece.points.clone()) else {
            opaque.push(piece);
            continue;
        };
        let group = groups
            .entry((piece.from.clone(), piece.to.clone()))
            .or_default();
        let matched = group.iter_mut().find(|(e, p)| {
            equivalent(&path, 0.0, path.length(), p, 0.0, p.length(), tolerance)
                || (parallel && path.length().min(p.length()) >= PARALLEL_MIN_RUN
                    && parallel_equivalent(&path, 0.0, path.length(), p, 0.0, p.length()))
                || (e.from == e.to
                    && equivalent(&path, 0.0, path.length(), p, p.length(), 0.0, tolerance))
        });
        if let Some((e, _)) = matched {
            e.routes.extend(piece.routes);
            e.source_shape_ids.extend(piece.source_shape_ids);
        } else {
            group.push((piece, path));
        }
    }
    opaque.extend(groups.into_values().flatten().map(|(e, _)| e));
    opaque.sort_by_key(Edge::id);
    eprintln!(
        "Rail graph grouping: output={} elapsed={:.2}s",
        opaque.len(),
        grouping_started.elapsed().as_secs_f64()
    );
    opaque
}

pub fn projection_radius(route_type: i16) -> f64 {
    match route_type {
        0 | 5 => 150.0,
        2 => 500.0,
        _ => 250.0,
    }
}

pub fn corridor_tolerance(route_type: i16) -> f64 {
    match route_type {
        0 | 5 => 40.0,
        2 => 100.0,
        _ => 60.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn station(id: &str, x: f64, y: f64) -> Station {
        Station {
            id: id.into(),
            point: [x, y],
        }
    }
    fn edge(route: &str, from: &str, to: &str, points: Vec<Point>) -> Edge {
        Edge {
            from: Endpoint::station(from),
            to: Endpoint::station(to),
            pattern_length_m: 100_000.0,
            points,
            routes: BTreeSet::from([route.into()]),
            source_shape_id: Some(route.into()),
            source_shape_ids: BTreeSet::from([route.into()]),
            generated: false,
            opaque: false,
        }
    }
    #[test]
    fn propagation_budget_retains_original_edges_and_unrelated_merges() {
        let a = edge("a", "A", "B", vec![[0.0, 0.0], [0.01, 0.0]]);
        let b = edge("b", "A", "B", vec![[0.0, 0.0], [0.005, 0.0], [0.01, 0.0]]);
        let c = edge("c", "C", "D", vec![[1.0, 0.0], [1.01, 0.0]]);
        let d = edge("d", "C", "D", vec![[1.0, 0.0], [1.01, 0.0]]);
        let original = [a.id(), b.id()];
        let out = consolidate_impl_with_limits(vec![a, b, c, d], 20.0, false, 512, 0);
        assert_eq!(out.len(), 3);
        for id in original {
            assert!(out.iter().any(|e| e.id() == id));
        }
        let merged = out.iter().find(|e| e.routes.contains("c")).unwrap();
        assert_eq!(
            merged.routes,
            BTreeSet::from(["c".to_owned(), "d".to_owned()])
        );
        assert_eq!(merged.source_shape_ids, merged.routes);
    }

    #[test]
    fn incremental_propagation_moves_station_cut_across_multiple_overlaps() {
        let paths: Vec<_> = (0..3)
            .map(|_| Path::new(vec![[0.0, 0.0], [0.01, 0.0]]).unwrap())
            .collect();
        let length = paths[0].length();
        let mut cuts: Vec<_> = paths
            .iter()
            .map(|p| {
                vec![
                    Cut {
                        measure: 0.0,
                        endpoint: Endpoint::station("A"),
                    },
                    Cut {
                        measure: p.length(),
                        endpoint: Endpoint::station("B"),
                    },
                ]
            })
            .collect();
        add_cut(&mut cuts[0], length * 0.5, Endpoint::station("middle"));
        let mut common = vec![
            Overlap {
                a: 0,
                b: 1,
                a0: 0.0,
                a1: length,
                b0: length,
                b1: 0.0,
            },
            Overlap {
                a: 1,
                b: 2,
                a0: 0.0,
                a1: length,
                b0: 0.0,
                b1: length,
            },
        ];
        propagate_cuts(&mut common, &paths, &mut cuts, 20.0, 32, 100);
        assert_eq!(common.len(), 2);
        assert!(cuts.iter().all(|c| c.iter().any(|c| {
            (c.measure - length * 0.5).abs() <= CUT_EPSILON
                && c.endpoint.station.as_deref() == Some("middle")
        })));
    }

    #[test]
    fn deep_canonical_parent_chain_is_stack_safe() {
        // A descending sequence of canonical virtual endpoints is allowed by
        // join(). Exercise a chain much deeper than a small worker stack.
        std::thread::Builder::new()
            .stack_size(128 * 1024)
            .spawn(|| {
                let n = 200_000usize;
                let mut nodes = Nodes {
                    parents: (0..n).map(|i| i.saturating_sub(1)).collect(),
                    endpoints: (0..n)
                        .map(|i| Endpoint {
                            node: format!("v{i:06}"),
                            station: None,
                        })
                        .collect(),
                };
                assert_eq!(nodes.root(n - 1), 0);
                assert!(nodes.parents.iter().all(|&p| p == 0));
                assert_eq!(nodes.endpoint(n - 1).node, "v000000");
                // Preserve the station identity preference and the refusal
                // to join different real stations after path compression.
                nodes.parents.extend([n, n + 1]);
                nodes.endpoints.push(Endpoint::station("A"));
                nodes.endpoints.push(Endpoint::station("B"));
                nodes.join(n - 1, n);
                assert_eq!(nodes.endpoint(n - 1).station.as_deref(), Some("A"));
                nodes.join(n - 1, n + 1);
                assert_eq!(nodes.endpoint(n + 1).station.as_deref(), Some("B"));
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn section_index_rejects_disjoint_diagonal_corridors() {
        let a = Path::new(vec![[0.0, 45.0], [1.0, 46.0]]).unwrap();
        let b = Path::new(vec![[0.0, 45.2], [0.8, 46.0]]).unwrap();
        let index = RTree::bulk_load(section_boxes(&b, 1, 0.0));
        assert!(local_candidates(&a, 0, &index, 100.0).is_empty());
    }
    #[test]
    fn section_index_detects_overlap_across_section_boundary() {
        let a = Path::new(vec![[0.0, 45.0], [0.1, 45.0]]).unwrap();
        let b = Path::new(vec![[0.025, 45.0], [0.075, 45.0]]).unwrap();
        let index = RTree::bulk_load(section_boxes(&b, 1, 0.0));
        assert_eq!(local_candidates(&a, 0, &index, 100.0), BTreeSet::from([1]));
    }
    #[test]
    fn generated_stop_to_stop_patterns_do_not_enter_graph() {
        let a = station("A", 0.0, 45.0);
        let b = station("B", 0.02, 45.0);
        let points = vec![a.point, b.point];
        assert!(pattern_edges("R", None, points.clone(), &[a.clone(), b.clone()], 100.0).is_none());
        let edges = pattern_edges("R", Some("real"), points, &[a, b], 100.0).unwrap();
        assert!(edges.iter().all(|edge| !edge.generated));
    }
    #[test]
    fn opposite_directions_and_short_turns() {
        let a = [0.0, 45.0];
        let b = [0.02, 45.0];
        let c = [0.04, 45.0];
        let local = pattern_edges(
            "R",
            Some("long"),
            vec![a, b, c],
            &[
                station("A", a[0], a[1]),
                station("B", b[0], b[1]),
                station("C", c[0], c[1]),
            ],
            100.0,
        )
        .unwrap();
        let mut input = local;
        input.push(edge("R", "C", "B", vec![c, b]));
        let result = consolidate(input, 40.0);
        assert_eq!(result.len(), 2);
    }
    #[test]
    fn express_is_cut_at_local_station_and_keeps_membership() {
        let a = [0.0, 45.0];
        let b = [0.02, 45.0];
        let c = [0.04, 45.0];
        let out = consolidate(
            vec![
                edge("express", "A", "C", vec![a, b, c]),
                edge("local", "A", "B", vec![a, b]),
                edge("local", "B", "C", vec![b, c]),
            ],
            40.0,
        );
        assert_eq!(out.len(), 2, "{out:?}");
        assert!(out.iter().all(|e| e.routes.len() == 2));
        assert!(out.iter().all(
            |e| e.from.station.as_deref() == Some("B") || e.to.station.as_deref() == Some("B")
        ));
    }
    #[test]
    fn route_first_operator_merge_preserves_cross_route_membership() {
        let a = [0.0, 45.0];
        let b = [0.02, 45.0];
        let c = [0.04, 45.0];
        let mut input = consolidate(
            vec![
                edge("local", "A", "B", vec![a, b]),
                edge("local", "B", "C", vec![b, c]),
            ],
            40.0,
        );
        input.extend(consolidate(
            vec![edge("express", "A", "C", vec![a, b, c])],
            40.0,
        ));
        let out = consolidate_routes(input, 40.0);
        assert_eq!(out.len(), 2);
        assert!(out.iter().all(|e| e.routes.len() == 2));
    }
    #[test]
    fn distinct_paths_between_same_stations_survive() {
        let out = consolidate(
            vec![
                edge(
                    "R",
                    "A",
                    "B",
                    vec![[0.0, 45.0], [0.02, 45.02], [0.04, 45.0]],
                ),
                edge(
                    "R",
                    "A",
                    "B",
                    vec![[0.0, 45.0], [0.02, 44.98], [0.04, 45.0]],
                ),
            ],
            40.0,
        );
        assert!(out.iter().map(Edge::length).sum::<f64>() > 7_000.0);
    }
    #[test]
    fn branching_trunk_is_shared() {
        let a = [0.0, 45.0];
        let j = [0.03, 45.0];
        let out = consolidate(
            vec![
                edge("R", "A", "B", vec![a, j, [0.06, 45.02]]),
                edge("R", "A", "C", vec![a, j, [0.06, 44.98]]),
            ],
            40.0,
        );
        assert!(
            out.iter()
                .any(|e| e.from.station.is_none() || e.to.station.is_none())
        );
        assert!(out.iter().map(Edge::length).sum::<f64>() < 10_000.0);
    }
    #[test]
    fn repeated_station_is_not_shortcut() {
        let a = station("A", 0.0, 45.0);
        let b = station("B", 0.02, 45.0);
        let c = station("C", 0.02, 45.02);
        let out = pattern_edges(
            "R",
            Some("loop"),
            vec![a.point, b.point, c.point, a.point],
            &[a.clone(), b, c, a],
            100.0,
        )
        .unwrap();
        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|e| !e.opaque));
    }
    #[test]
    fn crossing_is_not_a_shared_edge() {
        let out = consolidate(
            vec![
                edge("R", "A", "B", vec![[0.0, 45.0], [0.04, 45.0]]),
                edge("R", "C", "D", vec![[0.02, 44.98], [0.02, 45.02]]),
            ],
            40.0,
        );
        assert_eq!(out.len(), 2);
    }
}

/// Contract compatible degree-two chains for rendering, not routing.
/// Never interpolate, snap or bridge a gap. Keep source identity to preserve
/// source-specific filtering (e.g. UNGL) and exact route memberships.
pub fn compact_map_corridors(input: Vec<Edge>, route_type: i16) -> Vec<Edge> {
    compact_corridors(input, route_type, false)
}

/// Display-only contraction may cross source shape boundaries; keep all provenance.
pub fn compact_corridors(input: Vec<Edge>, route_type: i16, cross_source: bool) -> Vec<Edge> {
    use std::collections::HashMap;
    let max_length = match (route_type, cross_source) {
        (2, true) => 100_000.0,
        (2, false) => 20_000.0,
        (0 | 5, _) => 3_000.0,
        _ => 5_000.0,
    };
    const MAX_VERTICES: usize = 1024;
    let mut incidence: HashMap<&str, Vec<(usize, usize)>> = HashMap::new();
    for (i, e) in input.iter().enumerate() {
        incidence.entry(&e.from.node).or_default().push((i, 0));
        incidence.entry(&e.to.node).or_default().push((i, 1));
    }
    let mut links = vec![[None; 2]; input.len()];
    for ends in incidence.values() {
        if ends.len() != 2 {
            continue;
        }
        let (a, sa) = ends[0];
        let (b, sb) = ends[1];
        if a == b {
            continue;
        }
        let (ea, eb) = (&input[a], &input[b]);
        if ea.opaque
            || eb.opaque
            || ea.generated
            || eb.generated
            || ea.routes != eb.routes
            || (!cross_source && ea.source_shape_id != eb.source_shape_id)
        {
            continue;
        }
        let endpoint = |e: &Edge, side: usize| {
            if side == 0 {
                e.points.first().copied()
            } else {
                e.points.last().copied()
            }
        };
        let pa = endpoint(ea, sa);
        if pa.is_none() || pa != endpoint(eb, sb) {
            continue;
        }
        links[a][sa] = Some((b, sb));
        links[b][sb] = Some((a, sa));
    }
    drop(incidence);
    let lengths: Vec<_> = input.iter().map(Edge::length).collect();
    let mut edges: Vec<_> = input.into_iter().map(Some).collect();
    let mut output = Vec::new();
    // Start at natural chain boundaries first, then handle cycles and chains
    // split by size limits. Every edge is consumed exactly once.
    for boundary_pass in [true, false] {
        for i in 0..edges.len() {
            if edges[i].is_none() {
                continue;
            }
            let start = if links[i][0].is_none() {
                0
            } else if links[i][1].is_none() {
                1
            } else if boundary_pass {
                continue;
            } else {
                0
            };
            let mut corridor = edges[i].take().unwrap();
            if start == 1 {
                std::mem::swap(&mut corridor.from, &mut corridor.to);
                corridor.points.reverse();
            }
            let mut length = lengths[i];
            let mut next = links[i][1 - start];
            while let Some((j, side)) = next {
                let Some(edge) = edges[j].as_ref() else {
                    break;
                };
                if length + lengths[j] > max_length
                    || corridor
                        .points
                        .len()
                        .saturating_add(edge.points.len().saturating_sub(1))
                        > MAX_VERTICES
                {
                    break;
                }
                let mut edge = edges[j].take().unwrap();
                if side == 1 {
                    std::mem::swap(&mut edge.from, &mut edge.to);
                    edge.points.reverse();
                }
                corridor.source_shape_ids.extend(edge.source_shape_ids);
                corridor.points.extend(edge.points.into_iter().skip(1));
                corridor.to = edge.to;
                length += lengths[j];
                corridor.pattern_length_m = corridor.pattern_length_m.max(edge.pattern_length_m);
                next = links[j][1 - side];
            }
            corridor.normalize();
            output.push(corridor);
        }
    }
    output
}

#[cfg(test)]
mod corridor_compaction_tests {
    use super::*;
    fn edge(a: &str, b: &str, x: f64, y: f64, route: &str) -> Edge {
        Edge {
            from: Endpoint::station(a),
            to: Endpoint::station(b),
            points: vec![[x, 51.0], [y, 51.0]],
            routes: BTreeSet::from([route.to_owned()]),
            source_shape_id: Some("source".into()),
            source_shape_ids: BTreeSet::from(["source".into()]),
            pattern_length_m: 1000.0,
            generated: false,
            opaque: false,
        }
    }
    #[test]
    fn joins_reversed_edges_without_changing_coordinates() {
        let result = compact_map_corridors(
            vec![
                edge("a", "b", 0., 0.01, "r"),
                edge("c", "b", 0.02, 0.01, "r"),
            ],
            2,
        );
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].points, vec![[0., 51.], [0.01, 51.], [0.02, 51.]]);
    }
    #[test]
    fn keeps_branches_membership_changes_and_gaps() {
        let a = edge("a", "b", 0., 0.01, "r");
        let b = edge("b", "c", 0.01, 0.02, "r");
        assert_eq!(
            compact_map_corridors(
                vec![a.clone(), b.clone(), edge("b", "d", 0.01, 0.03, "r")],
                2
            )
            .len(),
            3
        );
        assert_eq!(
            compact_map_corridors(vec![a.clone(), edge("b", "c", 0.01, 0.02, "s")], 2).len(),
            2
        );
        assert_eq!(
            compact_map_corridors(vec![a, edge("b", "c", 0.011, 0.02, "r")], 2).len(),
            2
        );
    }
    #[test]
    fn length_limit_and_closed_cycle() {
        assert_eq!(
            compact_map_corridors(
                vec![
                    edge("a", "b", 0., 0.04, "r"),
                    edge("b", "c", 0.04, 0.08, "r")
                ],
                0
            )
            .len(),
            2
        );
        let result = compact_map_corridors(
            vec![
                edge("a", "b", 0., 0.01, "r"),
                edge("b", "c", 0.01, 0.02, "r"),
                edge("c", "a", 0.02, 0., "r"),
            ],
            2,
        );
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].points.first(), result[0].points.last());
    }
}

#[cfg(test)]
mod shared_corridor_regression {
    use super::*;
    fn e(a: &str, b: &str, points: Vec<Point>, route: &str, source: &str) -> Edge {
        Edge {
            from: Endpoint::station(a),
            to: Endpoint::station(b),
            points,
            routes: BTreeSet::from([route.into()]),
            source_shape_id: Some(source.into()),
            source_shape_ids: BTreeSet::from([source.into()]),
            pattern_length_m: 10_000.0,
            generated: false,
            opaque: false,
        }
    }
    #[test]
    fn shared_path_across_partition_boundary() {
        let b = [0.49, 51.0];
        let c = [0.51, 51.0];
        let edges = consolidate_routes(
            vec![
                e("A", "B", vec![[0.48, 51.01], b], "IC", "one"),
                e("B", "C", vec![b, c], "IC", "one"),
                e("C", "D", vec![c, [0.52, 51.01]], "IC", "one"),
                e("E", "B", vec![[0.48, 50.99], b], "EC", "two"),
                e("B", "C", vec![b, c], "EC", "two"),
                e("C", "F", vec![c, [0.52, 50.99]], "EC", "two"),
            ],
            40.0,
        );
        assert_eq!(edges.len(), 5);
        let shared = edges.iter().find(|e| e.routes.len() == 2).unwrap();
        assert_eq!(shared.source_shape_ids.len(), 2);
    }
    #[test]
    fn contraction_across_sources_keeps_provenance() {
        let edges = compact_corridors(
            vec![
                e("A", "B", vec![[0.0, 51.0], [0.01, 51.0]], "IC", "one"),
                e("B", "C", vec![[0.01, 51.0], [0.02, 51.0]], "IC", "two"),
            ],
            2,
            true,
        );
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].source_shape_ids.len(), 2);
    }
}

#[cfg(test)]
mod parallel_overlap_tests {
    use super::*;

    #[test]
    fn supplemental_overlap_is_long_close_and_direction_independent() {
        let a = Path::new(vec![[4.0, 50.0], [4.04, 50.0]]).unwrap();
        let b = Path::new(vec![[4.03, 50.0001], [4.01, 50.0001]]).unwrap();
        let runs = overlaps_impl(&a, &b, 0, 1, PARALLEL_RADIUS, true);
        assert!(!runs.is_empty());
        assert!(runs.iter().all(|r| (r.a1-r.a0).abs().min((r.b1-r.b0).abs()) >= PARALLEL_MIN_RUN));
        let short = Path::new(vec![[4.01, 50.0], [4.015, 50.0]]).unwrap();
        assert!(overlaps_impl(&a, &short, 0, 1, PARALLEL_RADIUS, true).is_empty());
        let far = Path::new(vec![[4.01, 50.0004], [4.03, 50.0004]]).unwrap();
        assert!(overlaps_impl(&a, &far, 0, 1, PARALLEL_RADIUS, true).is_empty());
        let crossing = Path::new(vec![[4.02, 49.98], [4.02, 50.02]]).unwrap();
        assert!(overlaps_impl(&a, &crossing, 0, 1, PARALLEL_RADIUS, true).is_empty());
    }
}

#[cfg(test)]
mod representative_tests {
    use super::*;
    fn edge(route: &str, points: Vec<Point>) -> Edge {
        Edge {
            from: Endpoint::station(&format!("{route}-start")),
            to: Endpoint::station(&format!("{route}-end")),
            points,
            routes: BTreeSet::from([route.to_owned()]),
            source_shape_id: Some(route.to_owned()),
            source_shape_ids: BTreeSet::from([route.to_owned()]),
            pattern_length_m: 5000.0,
            generated: false,
            opaque: false,
        }
    }
    #[test]
    fn contained_parallel_reversed_path_has_exact_memberships_and_provenance() {
        let a = edge("a",vec![[4.0,50.0],[4.08,50.0]]);
        let b = edge("b",vec![[4.06,50.0001],[4.02,50.0001]]);
        let out = consolidate_routes_parallel(vec![a,b],100.0);
        let shared: Vec<_> = out.iter().filter(|e| e.routes.len()==2).collect();
        assert_eq!(shared.len(),1);
        assert_eq!(shared[0].source_shape_ids,BTreeSet::from(["a".to_owned(),"b".to_owned()]));
        assert!(shared[0].length()>2500.0);
        assert!(out.iter().filter(|e| e.routes.contains("b")).all(|e| e.routes.contains("a")));
        assert!(out.iter().all(|e| e.points.iter().all(|p| p[1]==50.0)));
    }
    #[test]
    fn exact_short_reversed_geometry_is_deduplicated() {
        let a=edge("a",vec![[4.0,50.0],[4.001,50.0]]);
        let b=edge("b",vec![[4.001,50.0],[4.0,50.0]]);
        let out=consolidate_routes_parallel(vec![a,b],100.0);
        assert_eq!(out.len(),1);
        assert_eq!(out[0].routes.len(),2);
    }
    #[test]
    fn fixed_representative_prevents_transitive_drift() {
        let a=edge("a",vec![[4.0,50.0],[4.09,50.0]]);
        let b=edge("b",vec![[4.01,50.00020],[4.08,50.00020]]);
        let c=edge("c",vec![[4.02,50.00040],[4.07,50.00040]]);
        let out=consolidate_routes_parallel(vec![c,b,a],100.0);
        assert!(out.iter().any(|e| e.routes.contains("a") && e.routes.contains("b")));
        assert!(out.iter().any(|e| e.routes.contains("c")));
        assert!(!out.iter().any(|e| e.routes.contains("a") && e.routes.contains("c")));
    }
    #[test]
    fn uncovered_branch_and_short_parallel_track_survive() {
        let a=edge("a",vec![[4.0,50.0],[4.1,50.0]]);
        let b=edge("b",vec![[4.01,50.0001],[4.05,50.0001],[4.055,50.01]]);
        let c=edge("c",vec![[4.02,50.00015],[4.025,50.00015]]);
        let out=consolidate_routes_parallel(vec![a,b,c],100.0);
        assert!(out.iter().any(|e| e.routes.contains("a") && e.routes.contains("b")));
        assert!(out.iter().any(|e| e.routes.contains("b") && !e.routes.contains("a")
            && e.points.iter().any(|p| p[1]>50.005)));
        assert!(out.iter().any(|e| e.routes.len()==1 && e.routes.contains("c")));
    }
    #[test]
    fn sweep_reference_counts_preserve_overlapping_same_route_intervals() {
        let e=edge("a",vec![[4.0,50.0],[4.09,50.0]]);
        let path=Path::new(e.points.clone()).unwrap();
        let coverage=vec![
            CoverageInterval{start:1000.0,end:3000.0,routes:BTreeSet::from(["b".into()]),shapes:BTreeSet::from(["b".into()])},
            CoverageInterval{start:2000.0,end:4000.0,routes:BTreeSet::from(["b".into()]),shapes:BTreeSet::from(["b".into()])},
        ];
        let mut out=Vec::new();
        emit_representative(Representative{edge:e,path,coverage},&mut out);
        let shared: Vec<_>=out.iter().filter(|e|e.routes.contains("b")).collect();
        assert_eq!(shared.len(),1);
        assert!((shared[0].length()-3000.0).abs()<1.0);
    }
}
