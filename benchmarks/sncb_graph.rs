mod rail_graph;
use rail_graph::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};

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
        let mut combined = vec![];
        for (name, edges) in names {
            if name.is_empty() { combined.extend(edges); }
            else { combined.extend(consolidate_routes(edges, corridor_tolerance(2))); }
        }
        display.push((agency, consolidate_routes(combined, corridor_tolerance(2))));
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
