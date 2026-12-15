//! Compile the actual metadata fetch/decoding implementation from each revision
//! into separate modules so dependencies, driver, machine and input are identical.
use anyhow::{Context, Result, ensure};
use postgres::{Client, NoTls};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufWriter, Write};
use std::time::Instant;

#[derive(Clone)]
struct Key {
    chateau: String,
    feed: String,
    attempt: String,
    trip: String,
    route: String,
}

mod baseline {
    include!(concat!(env!("METADATA_AB_DIR"), "/baseline.rs"));
}
mod candidate {
    include!(concat!(env!("METADATA_AB_DIR"), "/candidate.rs"));
}
type Run = fn(&str, &[Key], bool) -> Result<(u64, Value)>;

fn random(seed: &mut u64, n: usize) -> usize {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    (*seed % n as u64) as usize
}

// Compare exactly the fields the first snapshot promises; defer only
// timing payloads/sequence offsets and geometry. Include known colours.
fn presentation(value: &Value) -> Value {
    let mut copy = value.clone();
    for entry in copy.as_array_mut().expect("metadata entries") {
        let obj = entry[1].as_object_mut().expect("TripInfo");
        for field in ["shape", "stop_sequences", "first_departure_offset"] {
            obj.remove(field);
        }
    }
    copy
}

fn main() -> Result<()> {
    let url = std::env::var("DATABASE_URL")?;
    let output = std::env::var("METADATA_RESULTS")?;
    let mut db = Client::connect(&url, NoTls)?;
    // Fixture sampling is outside timed work. One real Swiss import, no
    // synthetic rows, and deterministic ordering even across query plans.
    let rows = db.query(
        "SELECT t.chateau,s.onestop_feed_id,s.attempt_id,t.trip_id,t.route_id
         FROM gtfs.trips_compressed t JOIN gtfs.source_registry s USING(source_id)
         WHERE s.onestop_feed_id=$1
         AND t.trip_id<>'' AND t.route_id<>'' ORDER BY md5(t.trip_id),t.trip_id,s.attempt_id LIMIT 20000",
        &[&"f-u0-switzerland"],
    )?;
    let mut chateaux: BTreeMap<String, Vec<Key>> = BTreeMap::new();
    let mut imports = BTreeSet::new();
    for row in rows {
        let key = Key { chateau: row.get(0), feed: row.get(1), attempt: row.get(2),
            trip: row.get(3), route: row.get(4) };
        imports.insert((key.feed.clone(), key.attempt.clone()));
        chateaux.entry(key.chateau.clone()).or_default().push(key);
    }
    ensure!(imports.len()==1, "expected one Swiss import, got {:?}", imports);
    let (chateau, sample) = chateaux.into_iter().max_by_key(|(_, v)| v.len())
        .context("no Swiss trips")?;
    let unique: BTreeSet<_> = sample.iter().map(|k| &k.trip).collect();
    ensure!(unique.len()==sample.len() && sample.len()>=5000, "Swiss sample too small or duplicate IDs");
    let mut routes: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (i, k) in sample.iter().enumerate() {
        routes.entry(&k.route).or_default().push(i);
    }
    let local: Vec<_> = routes.values().filter(|v| v.len()>=32).collect();
    ensure!(!local.is_empty(), "Swiss fixture lacks shared-route trip batches");
    eprintln!("Swiss chateau={chateau}, trips={}, routes={}, shared-route groups={}", sample.len(),routes.len(),local.len());
    drop(db);

    let all: Vec<_> = (0..sample.len()).collect();
    let mut seed = 0xb1357a11u64;
    let cases: Vec<_> = (0..1000).map(|id| {
        let size = [1,4,8,16,32][id%5];
        let detailed = id/5%2==1;
        let route_local = id/10%2==1;
        let source = if route_local { local[random(&mut seed,local.len())].as_slice() } else { all.as_slice() };
        let mut indices = BTreeSet::new();
        while indices.len()<size { indices.insert(source[random(&mut seed,source.len())]); }
        let keys: Vec<_> = indices.into_iter().map(|i| sample[i].clone()).collect();
        (keys,detailed,route_local)
    }).collect();

    let b: Run = baseline::run;
    let c: Run = candidate::run;
    // Warm prepared statements and the database for both variants.
    for (keys, detailed, _) in cases.iter().take(30) {
        b(&url,keys,*detailed)?;
        c(&url,keys,*detailed)?;
        baseline::run_first(&url,keys,false)?;
        candidate::run_first(&url,keys,false)?;
    }
    let mut out = BufWriter::new(std::fs::File::create(output)?);
    let mut errors = 0;
    for (id,(keys,detailed,route_local)) in cases.iter().enumerate() {
        let (b1,c1,c2,b2) = if id%2==0 {
            let b1=b(&url,keys,*detailed)?;
            let c1=c(&url,keys,*detailed)?;
            let c2=c(&url,keys,*detailed)?;
            let b2=b(&url,keys,*detailed)?;
            (b1,c1,c2,b2)
        } else {
            let c1=c(&url,keys,*detailed)?;
            let b1=b(&url,keys,*detailed)?;
            let b2=b(&url,keys,*detailed)?;
            let c2=c(&url,keys,*detailed)?;
            (b1,c1,c2,b2)
        };
        let parity = b1.1==b2.1 && b1.1==c1.1 && b1.1==c2.1
            && b1.1.as_array().is_some_and(|a| a.len()==keys.len());
        let (fb1,fc1,fc2,fb2) = if id%2==0 {
            let a=baseline::run_first(&url,keys,false)?;
            let b=candidate::run_first(&url,keys,false)?;
            let c=candidate::run_first(&url,keys,false)?;
            let d=baseline::run_first(&url,keys,false)?;
            (a,b,c,d)
        } else {
            let b=candidate::run_first(&url,keys,false)?;
            let a=baseline::run_first(&url,keys,false)?;
            let d=baseline::run_first(&url,keys,false)?;
            let c=candidate::run_first(&url,keys,false)?;
            (a,b,c,d)
        };
        let expected=presentation(&b1.1);
        let first_parity = expected==presentation(&fb1.1)
            && expected==presentation(&fb2.1)
            && expected==presentation(&fc1.1)
            && expected==presentation(&fc2.1)
            && fc1.1.as_array().is_some_and(|entries| entries.iter().all(|entry|
                entry[1]["shape"].as_array().is_some_and(|a| a.is_empty())
                && entry[1]["stop_sequences"].as_array().is_some_and(|a| a.is_empty())
                && entry[1]["first_departure_offset"].is_null()));
        let known_colors = expected.as_array().unwrap().iter()
            .filter(|entry| entry[1]["route_color"].is_string()).count();
        if !parity || !first_parity {
            errors+=1;
            if errors<=5 {
                std::fs::write(format!("benchmark-results/parity-{id}.json"),
                    serde_json::to_vec_pretty(&json!({"baseline":b1.1,"candidate":c1.1,"first_baseline":fb1.1,"first_candidate":fc1.1}))?)?;
            }
        }
        writeln!(out,"{}",json!({"id":id,"chateau":chateau,"size":keys.len(),
            "trip_ids":keys.iter().map(|k|&k.trip).collect::<Vec<_>>(),
            "detailed":detailed,"route_local":route_local,"parity":parity,
            "baseline_ns":[b1.0,b2.0],"candidate_ns":[c1.0,c2.0],
            "first_parity":first_parity,"known_colors":known_colors,
            "baseline_first_ns":[fb1.0,fb2.0],"candidate_first_ns":[fc1.0,fc2.0]}))?;
        if id%100==99 { out.flush()?; eprintln!("measured {} / 1000 ({} parity errors)",id+1,errors); }
    }
    out.flush()?;
    ensure!(errors==0, "{errors} metadata parity errors");
    Ok(())
}
