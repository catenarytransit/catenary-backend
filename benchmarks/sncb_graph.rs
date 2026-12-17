mod rail_graph;
use rail_graph::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};

fn stats(stage: &str, edges: &[Edge]) {
    let mut nodes = BTreeMap::new();
    for e in edges {
        for node in [&e.from.node, &e.to.node] {
            nodes.entry(node).or_insert_with(Vec::new).push(e);
        }
    }
    let mut counts = BTreeMap::new();
    for group in nodes.values() {
        let key = match group.as_slice() {
            [_] => "terminal",
            [a,b] if std::ptr::eq(*a,*b) => "loop",
            [a,b] if a.opaque || b.opaque || a.generated || b.generated => "excluded",
            [a,b] if a.routes != b.routes => "different_routes",
            [_,_] => "eligible_before_endpoint_check",
            _ => "degree_3_plus",
        };
        *counts.entry(key).or_insert(0usize) += 1;
    }
    println!("{stage} edges={} km={:.3} nodes={counts:?}", edges.len(),
             edges.iter().map(Edge::length).sum::<f64>() / 1000.);
}

fn main() {
    let mut groups: BTreeMap<String, BTreeMap<String, Vec<Edge>>> = BTreeMap::new();
    let mut rows = std::io::stdin().lock().lines();
    let mut skipped = 0;
    while let Some(line) = rows.next() {
        let (agency, route, name, count): (String,String,String,usize) =
            serde_json::from_str(&line.unwrap()).unwrap();
        let mut input = vec![];
        let mut complete = true;
        for _ in 0..count {
            let (shape, points, stops): (String,Vec<Point>,Vec<(String,Point)>) =
                serde_json::from_str(&rows.next().unwrap().unwrap()).unwrap();
            let stations: Vec<_> = stops.into_iter().map(|(id,point)| Station{id,point}).collect();
            match pattern_edges(&route, Some(&shape), points, &stations, projection_radius(2)) {
                Some(edges) => input.extend(edges),
                None => complete = false,
            }
        }
        if !complete || input.is_empty() {
            skipped += 1;
            continue;
        }
        let key = if name.trim().is_empty() {String::new()} else {name};
        groups.entry(agency).or_default().entry(key).or_default()
            .extend(consolidate(input, corridor_tolerance(2)));
    }
    eprintln!("skipped_routes={skipped}");
    let mut display = vec![];
    for (agency, names) in groups {
        println!("route stage edges={} km={:.3}", names.values().map(Vec::len).sum::<usize>(),
                 names.values().flatten().map(Edge::length).sum::<f64>() / 1000.);
        let mut combined = vec![];
        for (name, edges) in names {
            if name.is_empty() { combined.extend(edges); }
            else { combined.extend(consolidate_routes(edges, corridor_tolerance(2))); }
        }
        stats("short name", &combined);
        let operator = consolidate_routes(combined, corridor_tolerance(2));
        stats("operator", &operator);
        display.push((agency, operator));
    }
    for cap in [1024,4096] {
        let mut out = std::io::BufWriter::new(std::fs::File::create(format!("{cap}.jsonl")).unwrap());
        for (agency, edges) in &display {
            for e in rail_graph::bench_compact(edges.clone(), cap) {
                if e.generated || e.length() <= 0. {continue;}
                let row: Value = json!([agency,e.id(),e.routes,e.from.station,e.to.station,
                    e.from.node,e.to.node,e.source_shape_id,e.length(),e.points]);
                writeln!(out,"{row}").unwrap();
            }
        }
    }
}
