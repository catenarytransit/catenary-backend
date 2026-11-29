#!/usr/bin/env python3
"""Render raw observations without rewarding incorrect/unreachable routes."""
import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path


def percentile(values, quantile):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, min(len(ordered) - 1, math.ceil(len(ordered) * quantile) - 1))]


def geometric_mean(values):
    return math.exp(sum(math.log(value) for value in values) / len(values)) if values else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    results = args.results
    results.mkdir(parents=True, exist_ok=True)
    manifest_path = results / "run-manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    rows, datasets = [], []
    groups = defaultdict(list)
    for path in sorted(results.glob("*.json")):
        document = json.loads(path.read_text())
        if "observations" not in document:
            continue
        meta = document["metadata"]
        datasets.append(meta)
        names = [p["name"] for p in meta["city"]["landmarks"]]
        for observation in document["observations"]:
            query = observation["query"]
            measurements = observation["measurements"]
            for item in measurements:
                row = {
                    "city": meta["city"]["id"], "profile": meta["profile"],
                    "suite": observation["suite"], "shape": query["shape"],
                    "origin": names[query["origin"]],
                    "destinations": " | ".join(names[index] for index in query["destinations"]),
                    "beeline_distances_m": json.dumps(query["beeline_distances_m"]),
                    "engine": item["engine"], "agrees_with_osr": item["agrees_with_osr"],
                    "all_reachable": item["all_reachable"],
                    "p50_us": item["p50_us"], "p95_us": item["p95_us"],
                    "speedup_vs_osr_p50": item["speedup_vs_osr_p50"],
                    "outcomes": json.dumps(item["outcomes"], separators=(",", ":")),
                }
                for key, value in (item.get("search_stats") or {}).items():
                    row[key] = value
                rows.append(row)
                groups[(meta["profile"], observation["suite"], query["shape"], item["engine"])].append(item)
    with (results / "queries.csv").open("w", newline="") as stream:
        fields = list(dict.fromkeys(key for row in rows for key in row))
        writer = csv.DictWriter(stream, fieldnames=fields or ["city", "profile", "suite"])
        writer.writeheader()
        writer.writerows(rows)
    report = ["# Aster / osr-ffi Germany experiment", ""]
    if manifest.get("graph_scope") == "germany":
        report += ["**Graph coverage: the full Germany PBF.** OSR is extracted once; walking and cycling each use "
            "one countrywide IFC graph. City names select landmark queries only. Their bounding boxes do not clip "
            "the dataset or restrict routes. All query cities reuse the same graph files for each profile.", "",
            "Successfully built `foot.aster`, `bike.aster`, and the native OSR dataset are retained for the routing artifacts. "
            "Inspect failed stages below if a profile did not finish building.", ""]
    report += [
        "All latency values are measured observations from this run. "
        "The primary **matched** suite uses the same native endpoint attachments and generalized cost cutoff. "
        "The **coordinates** suite includes each engine's own matching and can choose different attachments.", "",
        "A speed ratio is included only when every destination's reachability, cost, and duration agree with OSR "
        "and at least one destination is reachable. Ratios are geometric means over eligible queries, "
        "with their coverage shown. All unreachable queries and every disagreement remain in `queries.csv` and raw JSON.", "",
        "| Profile | Suite | Query | Engine | Queries | Equal to OSR | Eligible ratios | Warm p50 (µs) | Warm p95 (µs) | OSR / engine |",
        "|---|---|---|---|---:|---:|---:|---:|---:|---:|"]
    for (profile, suite, shape, engine), items in sorted(groups.items()):
        samples = [sample for item in items for sample in item["samples_us"]]
        ratios = [item["speedup_vs_osr_p50"] for item in items if item["speedup_vs_osr_p50"] is not None]
        mean = geometric_mean(ratios)
        ratio = f"{mean:.3f}×" if mean is not None else "—"
        equal = sum(item["agrees_with_osr"] for item in items)
        report.append(f"| {profile} | {suite} | {shape} | {engine} | {len(items)} | {equal} | {len(ratios)} | "
            f"{percentile(samples, 0.5):.1f} | {percentile(samples, 0.95):.1f} | {ratio} |")
    report += ["", "P50 and P95 above pool the recorded warm samples for the stated workload group. "
        "The ratio uses paired per-query medians, so it is not the quotient of pooled percentiles. "
        "Each query runs on one thread, with rotated/reversed engine order and independent reusable Aster workspaces.", "",
        "## Partition layout comparison", "",
        "This compares the same Rust Dijkstra implementation and endpoint attachments. "
        "The identity layout retains the exporter's unpermuted state order; the IFC layout uses actual InertialFlowCutter ordering. "
        "Both use partition-local label storage. The ratio isolates ordering/partition effects more closely than the C++/Rust comparison.", "",
        "| Profile | Suite | Query | Comparable queries | Identity / IFC Dijkstra |", "|---|---|---|---:|---:|"]
    layout_groups = defaultdict(list)
    for path in sorted(results.glob("*.json")):
        document = json.loads(path.read_text())
        if "observations" not in document:
            continue
        for observation in document["observations"]:
            by_engine = {item["engine"]: item for item in observation["measurements"]}
            identity, ifc = by_engine["aster_identity_dijkstra"], by_engine["aster_ifc_dijkstra"]
            if identity["outcomes"] == ifc["outcomes"] and any(outcome["found"] for outcome in ifc["outcomes"]):
                layout_groups[(document["metadata"]["profile"], observation["suite"], observation["query"]["shape"])].append(
                    identity["p50_us"] / ifc["p50_us"])
    for key, ratios in sorted(layout_groups.items()):
        report.append(f"| {' | '.join(key)} | {len(ratios)} | {geometric_mean(ratios):.3f}× |")
    report += ["", "## Dataset and loading", "",
        "Opening is timed once per engine and profile process, shared across the query cities below; "
        "repeated opening values are the same measurement. Filesystem caches are uncontrolled, "
        "and import has just read the data; these are **not cold-page latency measurements**.", "",
        "| City | Profile | Aster nodes | Arcs | IFC partitions | IFC file MiB | OSR first open ms | IFC first open ms | Matched disagreements | Coordinate disagreements |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for meta in datasets:
        graph, opened = meta["graphs"], meta["first_open_ms"]
        report.append(f"| {meta['city']['name']} | {meta['profile']} | {graph['aster_nodes']} | {graph['aster_arcs']} | "
            f"{graph['aster_ifc_partitions']} | {graph['aster_ifc_file_bytes'] / (1024 ** 2):.1f} | "
            f"{opened['osr_ffi']:.1f} | {opened['aster_ifc']:.1f} | "
            f"{meta['matched_mismatched_measurements']} | {meta['coordinate_mismatched_measurements']} |")
    failures = list(manifest.get("failures", []))
    for status_path in sorted(results.glob("*-benchmark-status.json")):
        failures.extend(json.loads(status_path.read_text()).get("failures", []))
    interrupted = [command["name"] for command in manifest.get("commands", [])
                   if command.get("status") == "running"]
    failures += [{"stage": stage, "error": "command started but no completion was recorded"}
                 for stage in interrupted]
    if failures:
        report += ["", "## Failed stages", ""]
        report += [f"- `{failure['stage']}`: {failure['error']}" for failure in failures]
    if not datasets:
        report += ["", "**No completed benchmark result files were produced. Inspect the uploaded build/run logs.**"]
    report += ["", "Native extraction, export, IFC, import, and whole-process benchmark peak RSS and wall time "
        "are recorded separately in `run-manifest.json` and `logs/*.resource.txt`. "
        "The benchmark process maps both Aster graphs and OSR, so its process peak is not attributed to any single engine. "
        "Machine/compiler details, the Germany download digest, country graph digests, and all "
        "upstream revisions are in the other uploaded metadata files.", ""]
    (results / "summary.md").write_text("\n".join(report))
    print("\n".join(report))


if __name__ == "__main__":
    main()
