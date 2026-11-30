#!/usr/bin/env python3
"""Render raw observations without rewarding incorrect/unreachable routes."""
import argparse
import csv
import json
import math
import re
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
    parser.add_argument("--recursive", action="store_true", help="merge the extraction and profile job artifacts")
    args = parser.parse_args()
    results = args.results
    results.mkdir(parents=True, exist_ok=True)
    paths = sorted(results.rglob("*.json") if args.recursive else results.glob("*.json"))
    latest = {}
    job_directories = []
    if args.recursive:
        for directory in results.iterdir():
            match = re.fullmatch(r"aster-germany-results-(\d+)-(\d+)-(extract|build|foot|bike)", directory.name)
            if directory.is_dir() and match:
                run, attempt, role = match.groups()
                key = (run, role)
                job_directories.append((directory.name, key, int(attempt)))
                latest[key] = max(latest.get(key, 0), int(attempt))
    superseded = {name for name, key, attempt in job_directories if attempt < latest[key]}
    # The extraction artifact also contains small synthetic smoke results. They
    # must never enter the measurements from the real Germany dataset.
    paths = [path for path in paths if "smoke" not in path.relative_to(results).parts
             and path.relative_to(results).parts[0] not in superseded]
    documents = [(path, json.loads(path.read_text())) for path in paths]
    manifests = [document for path, document in documents if path.name == "run-manifest.json"]
    digests = {manifest["source"]["sha256"] for manifest in manifests if manifest.get("source")}
    if len(digests) > 1:
        raise ValueError("cannot combine measurements from different Germany snapshots")
    shared_graphs = [graph for manifest in manifests for graph in manifest.get("graphs", [])
                     if graph.get("profile") == "shared" and graph.get("layout") == "ifc" and graph.get("retained")]
    if len({graph["sha256"] for graph in shared_graphs}) > 1:
        raise ValueError("cannot combine measurements from different shared routing snapshots")
    shared = next(iter(shared_graphs), None)
    failures = [failure for manifest in manifests for failure in manifest.get("failures", [])]
    for directory, (_, role), _attempt in job_directories:
        if directory not in superseded and not (results / directory / "run-manifest.json").is_file():
            failures.append({"stage": f"{role}-setup",
                             "error": "job did not reach the country pipeline; inspect its build/setup logs"})
    for manifest in manifests:
        failures += [{"stage": command["name"], "error": "command started but no completion was recorded"}
                     for command in manifest.get("commands", []) if command.get("status") == "running"]
    for path, document in documents:
        if path.name.endswith("-benchmark-status.json"):
            failures.extend(document.get("failures", []))
    rows, datasets = [], []
    distance_rows = []
    groups = defaultdict(list)
    for path, document in documents:
        if "observations" not in document:
            continue
        meta = document["metadata"]
        workload = meta.get("workload", "local")
        datasets.append(meta)
        if meta.get("status") == "running":
            failures.append({"stage": f"{meta['city']['id']}-{meta['profile']}",
                             "error": f"unfinished benchmark: {meta.get('completed_observations', 0)} / "
                                      f"{meta.get('planned_observations', '?')} observations saved"})
        for kind in ("query_failures", "long_distance_validation_failures"):
            for failure in meta.get(kind, []):
                failures.append({"stage": f"{meta['city']['id']}-{meta['profile']}",
                                 "error": json.dumps(failure, ensure_ascii=False) if not isinstance(failure, str) else failure})
        names = [p["name"] for p in meta["city"]["landmarks"]]
        for observation in document["observations"]:
            query = observation["query"]
            measurements = observation["measurements"]
            verification = observation.get("distance_verification") or {}
            if workload == "long_distance":
                native = next(item for item in measurements if item["engine"] == "osr_ffi")
                distance_rows.append({"query": query.get("id", f"{query['origin']}->{query['destinations']}"),
                    "suite": observation["suite"], "beeline": query["beeline_distances_m"],
                    "routed": native.get("route_distances_m", []), "passed": verification.get("passed", False)})
            for item in measurements:
                row = {
                    "workload": workload, "city": meta["city"]["id"], "profile": meta["profile"],
                    "suite": observation["suite"], "shape": query["shape"],
                    "query_id": query.get("id", ""),
                    "origin": names[query["origin"]],
                    "destinations": " | ".join(names[index] for index in query["destinations"]),
                    "beeline_distances_m": json.dumps(query["beeline_distances_m"]),
                    "route_distances_m": json.dumps(item.get("route_distances_m", [])),
                    "distance_validation_passed": verification.get("passed"),
                    "max_generalized_cost_exclusive": meta.get("max_generalized_cost_exclusive"),
                    "engine": item["engine"], "agrees_with_osr": item["agrees_with_osr"],
                    "all_reachable": item["all_reachable"],
                    "p50_us": item["p50_us"], "p95_us": item["p95_us"],
                    "speedup_vs_osr_p50": item["speedup_vs_osr_p50"],
                    "outcomes": json.dumps(item["outcomes"], separators=(",", ":")),
                }
                for key, value in (item.get("search_stats") or {}).items():
                    row[key] = value
                rows.append(row)
                groups[(workload, meta["profile"], observation["suite"], query["shape"], item["engine"])].append(item)
    with (results / "queries.csv").open("w", newline="") as stream:
        fields = list(dict.fromkeys(key for row in rows for key in row))
        writer = csv.DictWriter(stream, fieldnames=fields or ["city", "profile", "suite"])
        writer.writeheader()
        writer.writerows(rows)
    report = ["# Aster / osr-ffi Germany experiment", ""]
    if any(manifest.get("graph_scope") == "germany" for manifest in manifests):
        report += ["**Graph coverage: the full Germany PBF.** Walking and cycling are profile views of one "
            "shared countrywide routing file. Genuine IFC partitions the union physical network once, and its "
            "ordering is projected to each profile's states. Directed cross-partition edges remain available. "
            "City names select landmark queries only; their bounding boxes never clip the dataset or restrict routes."
            if shared else "**Graph coverage: the full Germany PBF.** City names select landmark queries only; "
            "their bounding boxes never clip the dataset or restrict routes.", "",
            "Only completed, validated and fingerprinted files listed below are available as routing artifacts. "
            "The identity-layout experimental control is reported separately from production storage.", "",
            "| Completed output | Bytes | SHA-256 |", "|---|---:|---|"]
        retained = {graph["profile"]: graph for manifest in manifests for graph in manifest.get("graphs", [])
                    if graph.get("retained") and graph.get("layout") == "ifc"}
        for profile, graph in sorted(retained.items()):
            filename = "germany.aster" if profile == "shared" else f"{profile}.aster"
            report.append(f"| `{filename}` | {graph['bytes']} | `{graph['sha256']}` |")
        native = next((manifest["native_osr"] for manifest in manifests if manifest.get("native_osr")), None)
        if native:
            report.append(f"| Native country OSR bundle | {native['bytes']} | Per-file digests in extraction manifest |")
        if not native and not retained:
            report.append("| No completed routing outputs recorded | — | — |")
        report += ["", "| Job profile | Recorded status |", "|---|---|"]
        for manifest in manifests:
            stage = manifest.get("job_stage")
            label = "shared construction" if stage == "build" else ", ".join(manifest.get("profiles", [])) or "country extraction"
            status = manifest.get("status", "unknown")
            if status == "running":
                status = "unfinished (last checkpoint)"
            report.append(f"| {label} | {status} |")
        report.append("")
        if shared:
            storage = shared["storage"]
            profile_storage = {item["profile"]: item for item in storage["profiles"]}
            report += ["## Shared file storage", "",
                "These are raw file bytes, not ZIP sizes or resident memory. Geometry and spatial indexes "
                "are stored once. Profile tables retain their own access, costs, states and endpoint attachments. "
                "The full shared file is counted once even though both benchmark processes map it.", "",
                "| Scope | Bytes | MiB |", "|---|---:|---:|"]
            totals = [("Shared geometry and indexes", storage["shared_bytes"])]
            totals += [(f"{profile} profile tables", item["bytes"]) for profile, item in sorted(profile_storage.items())]
            totals += [("Headers and alignment", storage["overhead_bytes"]),
                       ("Total germany.aster", storage["file_bytes"])]
            for label, size in totals:
                report.append(f"| {label} | {size} | {size / (1024 ** 2):.2f} |")
            if native:
                report += ["", f"Shared Aster / complete native OSR bundle: **{shared['bytes'] / native['bytes']:.3f}×**. "
                    "The native total includes the retained raw cycling-policy sidecar."]
            controls = {graph["sha256"]: graph for manifest in manifests for graph in manifest.get("graphs", [])
                        if graph.get("profile") == "shared" and graph.get("layout") == "identity"}
            for control in controls.values():
                report += ["", f"Temporary shared identity control: {control['bytes']} bytes; excluded from production storage."]
            sections = set(storage["shared_sections"])
            for item in profile_storage.values():
                sections.update(item["sections"])
            report += ["", "| Section | Shared bytes | Foot bytes | Bike bytes |", "|---|---:|---:|---:|"]
            for section in sorted(sections):
                values = [storage["shared_sections"].get(section, 0)]
                values += [profile_storage.get(profile, {}).get("sections", {}).get(section, 0)
                           for profile in ("foot", "bike")]
                report.append(f"| {section} | " + " | ".join(str(value) if value else "—" for value in values) + " |")
            report.append("")
    report += [
        "All latency values are measured observations from this run. "
        "The primary **matched** suite uses the same native endpoint attachments and generalized cost cutoff. "
        "The **coordinates** suite includes each engine's own matching and can choose different attachments.", "",
        "A speed ratio is included only when every destination's reachability, cost, and duration agree with OSR "
        "and at least one destination is reachable. Ratios are geometric means over eligible queries, "
        "with their coverage shown. All unreachable queries and every disagreement remain in `queries.csv` and raw JSON.", "",
        "Local and long-distance measurements are grouped separately. Long-distance cycling has its own "
        "repetition count and cost bound; unreachable routes and failed 50–300 km routed-distance validation "
        "do not earn speed ratios.", "",
        "| Workload | Profile | Suite | Query | Engine | Queries | Equal to OSR | Eligible ratios | Warm p50 (µs) | Warm p95 (µs) | OSR / engine |",
        "|---|---|---|---|---|---:|---:|---:|---:|---:|---:|"]
    for (workload, profile, suite, shape, engine), items in sorted(groups.items()):
        samples = [sample for item in items for sample in item["samples_us"]]
        ratios = [item["speedup_vs_osr_p50"] for item in items if item["speedup_vs_osr_p50"] is not None]
        mean = geometric_mean(ratios)
        ratio = f"{mean:.3f}×" if mean is not None else "—"
        equal = sum(item["agrees_with_osr"] for item in items)
        report.append(f"| {workload} | {profile} | {suite} | {shape} | {engine} | {len(items)} | {equal} | {len(ratios)} | "
            f"{percentile(samples, 0.5):.1f} | {percentile(samples, 0.95):.1f} | {ratio} |")
    report += ["", "P50 and P95 above pool the recorded warm samples for the stated workload group. "
        "The ratio uses paired per-query medians, so it is not the quotient of pooled percentiles. "
        "Each query runs on one thread, with rotated/reversed engine order and independent reusable Aster workspaces.", "",
        "## Partition layout comparison", "",
        "This compares the same Rust Dijkstra implementation and endpoint attachments. "
        "The identity layout retains the exporter's unpermuted state order; the IFC layout uses actual InertialFlowCutter ordering. "
        "Both use partition-local label storage. In the shared build, IFC bounds physical nodes per leaf while the identity "
        "control bounds profile states per block; a physical node can have multiple states. The ratio includes ordering "
        "and block-boundary effects and isolates them more closely than the C++/Rust comparison.", "",
        "| Workload | Profile | Suite | Query | Comparable queries | Identity / IFC Dijkstra |", "|---|---|---|---|---:|---:|"]
    layout_groups = defaultdict(list)
    for path, document in documents:
        if "observations" not in document:
            continue
        for observation in document["observations"]:
            if (observation.get("distance_verification") or {}).get("passed") is False:
                continue
            by_engine = {item["engine"]: item for item in observation["measurements"]}
            identity, ifc = by_engine["aster_identity_dijkstra"], by_engine["aster_ifc_dijkstra"]
            if identity["outcomes"] == ifc["outcomes"] and any(outcome["found"] for outcome in ifc["outcomes"]):
                layout_groups[(document["metadata"].get("workload", "local"), document["metadata"]["profile"], observation["suite"], observation["query"]["shape"])].append(
                    identity["p50_us"] / ifc["p50_us"])
    for key, ratios in sorted(layout_groups.items()):
        report.append(f"| {' | '.join(key)} | {len(ratios)} | {geometric_mean(ratios):.3f}× |")
    if distance_rows:
        report += ["", "## Long-distance cycling validation", "",
            "Pairs are selected using straight-line distance; actual native route lengths are verified outside "
            "the timed cost-only samples. Every engine must find a route of 50–300 km. "
            "The shared native-compatible generalized-cost bound is recorded in each report and CSV; "
            "a bounded unreachable result is a validation failure, not proof that no route exists.", "",
            "| Query | Suite | Straight-line km | Native routed km | Routed-distance check |", "|---|---|---:|---:|---|"]
        def kilometres(values):
            return ", ".join("unreachable" if value is None else f"{value / 1000:.2f}" for value in values) or "unavailable"
        for item in distance_rows:
            report.append(f"| {item['query']} | {item['suite']} | {kilometres(item['beeline'])} | "
                          f"{kilometres(item['routed'])} | {'passed' if item['passed'] else 'FAILED'} |")
    report += ["", "## Dataset and loading", "",
        "Opening is timed once per engine and profile process, shared across the query cities below; "
        "repeated opening values are the same measurement. Filesystem caches are uncontrolled, "
        "and validation has just read the files; these are **not cold-page latency measurements**. "
        "For a shared file, the table reports exclusive profile-table bytes; shared geometry is counted only in the storage table above.", "",
        "| Corpus | Workload | Profile | Aster nodes | Arcs | IFC partitions | "
        + ("Profile tables MiB" if shared else "IFC file MiB")
        + " | OSR first open ms | IFC first open ms | Matched disagreements | Coordinate disagreements |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for meta in datasets:
        graph, opened = meta["graphs"], meta["first_open_ms"]
        profile_bytes = (next(item["bytes"] for item in shared["storage"]["profiles"] if item["profile"] == meta["profile"])
                         if shared else graph["aster_ifc_file_bytes"])
        report.append(f"| {meta['city']['name']} | {meta.get('workload', 'local')} | {meta['profile']} | {graph['aster_nodes']} | {graph['aster_arcs']} | "
            f"{graph['aster_ifc_partitions']} | {profile_bytes / (1024 ** 2):.1f} | "
            f"{opened['osr_ffi']:.1f} | {opened['aster_ifc']:.1f} | "
            f"{meta['matched_mismatched_measurements']} | {meta['coordinate_mismatched_measurements']} |")
    if failures:
        report += ["", "## Failed stages", ""]
        report += [f"- `{failure['stage']}`: {failure['error']}" for failure in failures]
    if not datasets:
        if manifests and all(manifest.get("job_stage") in ("extract", "build")
                             and manifest.get("status") == "succeeded" for manifest in manifests):
            report += ["", "This job prepares datasets; query measurements are produced by the dependent profile jobs."]
        else:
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
