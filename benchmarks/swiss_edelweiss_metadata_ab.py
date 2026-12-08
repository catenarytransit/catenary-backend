#!/usr/bin/env python3
"""Prepare a real Swiss import; extract exactly the production metadata code; report A/B."""
import hashlib
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
import zipfile

OUT = Path("benchmark-results")
FEED = "f-u0-switzerland"

def prepare():
    OUT.mkdir(exist_ok=True)
    atlas = Path("transitland-atlas")
    manifest = atlas / "feeds/opentransportdata.swiss.dmfr.json"
    document = json.loads(manifest.read_text())
    feed, = [f for f in document["feeds"] if f["id"] == FEED and f["spec"] == "gtfs"]
    url = feed["urls"]["static_current"]
    work = Path("temp/swiss-metadata")
    work.mkdir(parents=True, exist_ok=True)
    archive = work / "switzerland.zip"
    subprocess.run(["curl", "-fL", "--retry", "8", "--retry-all-errors", "--connect-timeout", "60",
                    "--max-time", "2400", "-o", str(archive), url], check=True)
    with zipfile.ZipFile(archive) as z:
        assert {"trips.txt", "routes.txt", "stop_times.txt", "stops.txt"} <= set(z.namelist())
        assert z.testzip() is None
    with archive.open("rb") as f:
        sha = hashlib.file_digest(f, "sha256").hexdigest()
    (OUT / "inputs.json").write_text(json.dumps({
        "feed": FEED, "url": url, "gtfs_sha256": sha,
        "atlas_revision": subprocess.check_output(["git","-C",str(atlas),"rev-parse","HEAD"],text=True).strip(),
    }, indent=2))
    feed["urls"]["static_current"] = "http://127.0.0.1:8765/switzerland.zip"
    manifest.write_text(json.dumps(document))
    Path("temp/gtfs_zip").mkdir(parents=True, exist_ok=True)
    Path("temp/gtfs_uncompressed").mkdir(parents=True, exist_ok=True)
    Path("catenaryconfig.toml").write_text("""[maple]
transitland = "./transitland-atlas"
use_girolle = false
no_elastic = true
delete_before_ingest = false
threads_gtfs = 2
force_ingest_all = true
bypass_temp_delete = false
gtfs_zip_temp = "./temp/gtfs_zip"
gtfs_uncompressed_temp = "./temp/gtfs_uncompressed"
only_feed_ids = ["f-u0-switzerland"]

[postgres]
database_url = """ + json.dumps(os.environ["DATABASE_URL"]) + "\nmax_connections = 8\n")

def extract(revision, destination):
    source = subprocess.check_output(["git", "show", f"{revision}:src/edelweiss/motis_response.rs"], text=True)
    # Deliberately fail on source layout drift rather than accidentally
    # benchmarking a mock implementation. Only derive Serialize for parity.
    sql = source[source.index("const METADATA_SQL:"):source.index("#[derive(Clone, Default)]")]
    types = source[source.index("#[derive(Clone, Default)]"):source.index("fn ride_identity(")]
    assert "struct TripInfo" in types and "struct TripKey" in types
    types = types.replace("#[derive(Clone, Default)]", "#[derive(Clone, Default, serde::Serialize)]", 1)
    functions = source[source.index("fn metadata_for_chateau("):source.index("fn projection(")]
    assert "fn parse_linestring(" in functions and "fn first_normalized_color(" in functions
    wrapper = """pub(super) fn run(url: &str, input: &[super::Key], detailed: bool) -> Result<(u64, Value)> {
    let keys: Vec<_> = input.iter().map(|k| TripKey {
        chateau:k.chateau.clone(), feed:k.feed.clone(), attempt:k.attempt.clone(),
        trip:k.trip.clone(), route:k.route.clone(),
    }).collect();
    let start = Instant::now();
    let data = metadata_for_chateau(url, &keys[0].chateau, &keys, detailed, start)?;
    let ns = start.elapsed().as_nanos() as u64;
    // Exclude the benchmark-only full-response parity serialization.
    Ok((ns, serde_json::to_value(data.into_iter().collect::<Vec<_>>())?))
}
"""
    if "fn metadata_for_chateau_mode(" in functions:
        wrapper += """pub(super) fn run_first(url: &str, input: &[super::Key], _: bool) -> Result<(u64, Value)> {
    let keys: Vec<_> = input.iter().map(|k| TripKey {
        chateau:k.chateau.clone(), feed:k.feed.clone(), attempt:k.attempt.clone(),
        trip:k.trip.clone(), route:k.route.clone(),
    }).collect();
    let start = Instant::now();
    let data = metadata_for_chateau_mode(url, &keys[0].chateau, &keys, false, false, start)?;
    let ns = start.elapsed().as_nanos() as u64;
    Ok((ns, serde_json::to_value(data.into_iter().collect::<Vec<_>>())?))
}
"""
    else:
        # Main's WS sends no metadata, so compare against its equivalent
        # non-detailed hydration, not a misleading zero-cost empty response.
        wrapper += """pub(super) fn run_first(url: &str, input: &[super::Key], _: bool) -> Result<(u64, Value)> {
    run(url, input, false)
}
"""
    destination.write_text("use anyhow::{Context, Result};\nuse postgres::{Client, NoTls, Statement};\n"
                           "use std::collections::{BTreeMap, HashMap};\nuse std::time::Instant;\n"
                           "use serde_json::Value;\n"+sql+types+functions+wrapper)

def generate():
    directory = Path(os.environ["METADATA_AB_DIR"])
    directory.mkdir(parents=True, exist_ok=True)
    for variant, revision in (("baseline", os.environ["BASELINE_REV"]), ("candidate", os.environ["CANDIDATE_REV"])):
        extract(revision, directory / f"{variant}.rs")
    (OUT / "revisions.json").write_text(json.dumps({v:os.environ[v] for v in ("BASELINE_REV","CANDIDATE_REV")}, indent=2))

def p95(xs):
    return sorted(xs)[math.ceil(.95*len(xs))-1]

def report():
    rows = [json.loads(l) for l in (OUT/"metadata.jsonl").read_text().splitlines()]
    assert len(rows)==1000 and {r["id"] for r in rows}==set(range(1000)), "incomplete query pairs"
    def stats(group):
        b = [statistics.median(r["baseline_ns"])/1e6 for r in group]
        c = [statistics.median(r["candidate_ns"])/1e6 for r in group]
        speed = math.exp(statistics.mean(math.log(x/y) for x,y in zip(b,c)))
        return b,c,speed
    lines = ["# Swiss Edelweiss first-snapshot metadata A/B", "",
             "Real Swiss GTFS; 1000 identical batches; ABBA/BAAB; no result caching.",
             "Main first-presentation comparator is its existing non-detailed full metadata read (main actually sends empty WS metadata).",
             "Candidate uses its real first-snapshot metadata function. Full-response metadata is measured separately.",
             "Times include DB round trips and Rust decoding, exclude fixture prep, RAPTOR, worker queues and WS delivery.",
             "", "| Group | Batches | Main p50 ms | PR p50 ms | Main p95 ms | PR p95 ms | Geomean speedup |",
             "|---|---:|---:|---:|---:|---:|"]
    groups = [("All full",rows),("Detailed full",[r for r in rows if r["detailed"]]),
              ("Non-detailed full",[r for r in rows if not r["detailed"]]),
              ("Shared route full",[r for r in rows if r["route_local"]]),
              ("Mixed routes full",[r for r in rows if not r["route_local"]])]
    first = [dict(r,baseline_ns=r["baseline_first_ns"],candidate_ns=r["candidate_first_ns"]) for r in rows]
    first_groups = [("First presentation (all)", first)] + [
        (f"First presentation ({n} trips)",[r for r in first if r["size"]==n])
        for n in (1,4,8,16,32)]
    for name, group in groups + first_groups:
        b,c,speed = stats(group)
        lines.append(f"| {name} | {len(group)} | {statistics.median(b):.3f} | {statistics.median(c):.3f} | {p95(b):.3f} | {p95(c):.3f} | {speed:.3f}x |")
    errors = sum(not r["parity"] or not r["first_parity"] for r in rows)
    b,c,speed = stats(first)
    bf,cf,full_speed = stats(rows)
    nd_b,nd_c,_ = stats(groups[2][1])
    known_colors = sum(r["known_colors"] for r in rows)
    lines += ["",f"Metadata field parity errors: {errors}. Required: 0.",
              f"Known route colours verified on first response: {known_colors}.",
              f"First presentation p95: {p95(c):.3f} ms (required <1.000 ms); geometric speedup: {speed:.3f}x (required >=1.25x).",
              f"Full metadata p95 ratio: {p95(cf)/p95(bf):.3f} (required <=1.05); full geometric speedup: {full_speed:.3f}x.",
              f"Non-detailed full p95: {p95(nd_c):.3f} ms (required <1.000 ms)."]
    summary = "\n".join(lines)+"\n"
    (OUT/"summary.md").write_text(summary)
    print(summary)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"],"a") as f: f.write(summary)
    assert errors==0, "metadata parity regression"
    assert known_colors>0, "fixture did not exercise actual route colours"
    assert p95(c)<1.0, "first snapshot presentation metadata p95 must be below 1 ms"
    assert speed>=1.25, "first presentation geometric speedup below 1.25x"
    assert p95(nd_c)<1.0, "full non-detailed metadata p95 must be below 1 ms"
    for name, group in groups[:3]:
        x,y,_=stats(group)
        assert p95(y)<=1.05*p95(x), f"{name} p95 regressed more than 5%"

if __name__ == "__main__":
    {"prepare": prepare, "generate": generate, "report": report}[sys.argv[1]]()
