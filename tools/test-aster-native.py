#!/usr/bin/env python3
"""Run the small native OSR -> IFC -> Aster fixture before country experiments.

Requires built osr-extract, aster-osr-export, aster-ifc-order, aster, and
catenary-aster-bench executables. The reviewable synthetic XML is converted to
PBF using only Python's standard library. This deliberately small converter
accepts nodes and ways only; it is not a general OSM import implementation.
"""

from __future__ import annotations

import argparse
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import xml.etree.ElementTree as ET
import zlib

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "src" / "aster" / "testdata"


def varint(value: int) -> bytes:
    if not 0 <= value < 1 << 64:
        raise ValueError("protobuf integer outside u64")
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)


def zigzag(value: int) -> int:
    return (value << 1) ^ (value >> 63)


def integer(field: int, value: int) -> bytes:
    return varint(field << 3) + varint(value)


def message(field: int, payload: bytes) -> bytes:
    return varint((field << 3) | 2) + varint(len(payload)) + payload


def blob(kind: str, payload: bytes) -> bytes:
    compressed = integer(2, len(payload)) + message(3, zlib.compress(payload))
    header = message(1, kind.encode()) + integer(3, len(compressed))
    return struct.pack(">I", len(header)) + header + compressed


def xml_to_pbf(source: Path, destination: Path) -> None:
    """Encode the node/way subset used by street.osm, with 1e-7 degree units.

    Field numbers follow the OSM PBF schema also used in the pinned OSR
    dependency's osm/tags.h and osm/decoder.h. Non-dense nodes keep this small
    fixture writer simple, and zlib is supported by OSR's raw_reader.
    """
    root = ET.parse(source).getroot()
    elements = list(root)
    if root.tag != "osm" or any(e.tag not in {"node", "way"} for e in elements):
        raise ValueError("fixture converter supports only OSM node/way elements")
    strings = {"": 0}
    for element in elements:
        for tag in element.findall("tag"):
            for key in ("k", "v"):
                strings.setdefault(tag.attrib[key], len(strings))

    def tags(element: ET.Element) -> bytes:
        keys = b"".join(varint(strings[t.attrib["k"]]) for t in element.findall("tag"))
        values = b"".join(varint(strings[t.attrib["v"]]) for t in element.findall("tag"))
        return message(2, keys) + message(3, values)

    nodes = []
    ways = []
    node_ids = {int(n.attrib["id"]) for n in elements if n.tag == "node"}
    for element in elements:
        object_id = int(element.attrib["id"])
        if object_id <= 0:
            raise ValueError("fixture requires positive object IDs")
        if element.tag == "node":
            lat = int(Decimal(element.attrib["lat"]) * 10_000_000)
            lon = int(Decimal(element.attrib["lon"]) * 10_000_000)
            payload = integer(1, zigzag(object_id)) + tags(element)
            payload += integer(8, zigzag(lat)) + integer(9, zigzag(lon))
            nodes.append(message(1, payload))
        else:
            previous = 0
            references = bytearray()
            for nd in element.findall("nd"):
                reference = int(nd.attrib["ref"])
                if reference not in node_ids:
                    raise ValueError(f"missing fixture node {reference}")
                references.extend(varint(zigzag(reference - previous)))
                previous = reference
            payload = integer(1, object_id) + tags(element) + message(8, bytes(references))
            ways.append(message(3, payload))
    string_table = b"".join(message(1, value.encode()) for value in strings)
    primitive = message(1, string_table)
    primitive += message(2, b"".join(nodes)) + message(2, b"".join(ways))
    primitive += integer(17, 100)
    header = message(4, b"OsmSchema-V0.6") + message(16, b"aster-native-smoke")
    destination.write_bytes(blob("OSMHeader", header) + blob("OSMData", primitive))


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run(stage: str, arguments: list[str | Path], results: Path) -> str:
    command = [str(value) for value in arguments]
    print(f"[{stage}] " + " ".join(command), flush=True)
    process = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, check=False)
    log = results / f"{stage}.log"
    log.write_text(json.dumps(command) + "\n\nSTDOUT\n" + process.stdout + "\nSTDERR\n" + process.stderr)
    if process.returncode:
        raise RuntimeError(f"{stage} exited {process.returncode}; see {log}")
    return process.stdout


def records(path: Path, layout: str) -> list[tuple]:
    data = path.read_bytes()
    if len(data) % struct.calcsize(layout):
        raise RuntimeError(f"truncated native record: {path}")
    return list(struct.iter_unpack(layout, data))


def inspect_export(export: Path, profile: str) -> dict:
    metadata = json.loads((export / "metadata.json").read_text())
    if metadata.get("native_way_components") is not True:
        raise RuntimeError("native way component metadata missing from export")
    if metadata.get("cycling_policy") is not True or metadata.get("cycling_policy_version") != 1:
        raise RuntimeError("source cycling policy was not retained in the export")
    nodes = records(export / "nodes.bin", "<ddIIII")
    arcs = records(export / "arcs.bin", "<IIIIIIII")
    segments = records(export / "segments.bin", "<IIIIIIddII")
    points = records(export / "points.bin", "<dd")
    endpoints = records(export / "endpoints.bin", "<IIII")
    main_segments = set()
    for i, segment in enumerate(segments):
        first, last = points[segment[0]], points[segment[0] + segment[1] - 1]
        if (abs(first[0] - 52.0) < 1e-7 and abs(last[0] - 52.0) < 1e-7
                and 13.0 - 1e-7 <= first[1] < last[1] <= 13.004 + 1e-7):
            main_segments.add(i)
    if not nodes or not arcs or not main_segments:
        raise RuntimeError(f"{profile}: fixture street missing from export")
    components_by_way = {}
    for segment in segments:
        previous = components_by_way.setdefault(segment[2], segment[9])
        if previous != segment[9]:
            raise RuntimeError("segments of one native way have different components")
    connected_components, loop_components = set(), set()
    for segment in segments:
        geometry = points[segment[0]:segment[0] + segment[1]]
        if all(abs(p[0] - 52.02) < 1e-7 for p in geometry):
            connected_components.add(segment[9])
        if all(52.02004 < p[0] < 52.02016 and 13.00094 < p[1] < 13.00106 for p in geometry):
            loop_components.add(segment[9])
    if len(connected_components) != 1:
        raise RuntimeError("connected matching fixture lost its native component")
    if profile == "foot" and (len(loop_components) != 1 or connected_components == loop_components):
        raise RuntimeError("native components failed to distinguish nearby disconnected ways")
    if profile == "bike" and loop_components:
        raise RuntimeError("cycling exporter retained a bicycle=no way")
    main_arcs = [arc for arc in arcs if arc[5] in main_segments]
    reverse = sum(bool(arc[6] & 1) for arc in main_arcs)
    if profile == "bike" and (reverse or not main_arcs):
        raise RuntimeError("cycling exporter did not preserve the east-only street")
    if profile == "bike":
        if metadata.get("canonical_bike_states") is not True:
            raise RuntimeError("static bicycle direction twins were not canonicalized")
        if any(node[3] != 0 for node in nodes) or len({node[2] for node in nodes}) != len(nodes):
            raise RuntimeError("cycling export retained duplicate directional states")
    if len({(endpoint[0], endpoint[1], endpoint[3]) for endpoint in endpoints}) != len(endpoints):
        raise RuntimeError("endpoint roles were not coalesced")
    if profile == "foot":
        if not reverse or reverse == len(main_arcs):
            raise RuntimeError("walking exporter did not retain both street directions")
        if not any(arc[2] > arc[3] for arc in arcs):
            raise RuntimeError("walking generalized cost penalties were lost")
        if not any(node[3] not in {0, 33} for node in nodes):
            raise RuntimeError("walking upper-floor/elevator states were not exported")
        elevated = [i for i, segment in enumerate(segments)
                    if (all(abs(a - b) < 1e-7 for a, b in
                            zip(points[segment[0]], (52.01, 13.002))) and
                        all(abs(a - b) < 1e-7 for a, b in
                            zip(points[segment[0] + segment[1] - 1], (52.01, 13.004))))]
        if not elevated:
            raise RuntimeError("walking elevated matching fixture was not exported")
        for segment_id in elevated:
            if not segments[segment_id][5] & 4:
                raise RuntimeError("unspecified coordinate level excluded an elevated footway")
            for side in (0, 1):
                attached = [e for e in endpoints if e[0] == segment_id and e[3] == side]
                if not any(e[2] & 1 and nodes[e[1]][3] not in {0, 33} for e in attached):
                    raise RuntimeError("elevated native origin endpoint was omitted or forced to floor zero")
                if not any(e[2] & 2 for e in attached):
                    raise RuntimeError("elevated native destination endpoint was omitted")
    return {"nodes": len(nodes), "arcs": len(arcs), "segments": len(segments),
            "main_street_reverse_arcs": reverse, "state_codes": sorted({n[3] for n in nodes})}


def outcome(route: dict | None) -> tuple | None:
    return None if route is None else (route["cost"], route["duration_seconds"])


def check_parity(report: dict, label: str) -> None:
    for suite in ("matched", "coordinate"):
        mismatches = report["metadata"][f"{suite}_mismatched_measurements"]
        if mismatches:
            raise RuntimeError(f"{label}: {mismatches} {suite} OSR parity disagreements")


def check_matching_regressions(aster: Path, bench: Path, osr: Path, identity: Path,
                              partitioned: Path, profile: str, results: Path) -> dict:
    """Compare real OSR matching with Aster on the cases missed by street-only smoke.

    The nearest loop has no path to the larger street, but the street remains
    within the initial matching radius. The distant origin is more than 100m
    from every way and requires the native repeated-radius search. Level tests
    use no requested floor, which OSR explicitly resolves on nonzero levels.
    """
    regressions = {}
    corpora = ("matching", "radius", "levels") if profile == "foot" else ("matching", "radius")
    for corpus in corpora:
        target = results / f"{profile}-{corpus}-benchmark.json"
        # Matched preparation deliberately has a strict radius. Obtain its
        # native reference at the radius which repeated 20m retries reach;
        # below, compare the public CLI's 20m expanding search to that result.
        radius = "160" if corpus == "radius" else "20"
        run(f"{profile}-{corpus}-benchmark", [bench, "--osr-dir", osr,
            "--ifc-graph", partitioned, "--identity-graph", identity,
            "--cities", FIXTURE / f"{corpus}-cities.json", "--city", corpus,
            "--profile", profile, "--output", target, "--repetitions", "3",
            "--warmups", "0", "--max-match-distance-m", radius,
            "--fail-on-matched-mismatch", "--fail-on-coordinate-mismatch"], results)
        report = json.loads(target.read_text())
        check_parity(report, f"{profile}/{corpus}")
        required_pairs = [(0, 1), (1, 0)]
        for origin, destination in required_pairs:
            queries = [o for o in report["observations"]
                       if o["suite"] == "coordinates" and
                       o["query"]["shape"] == "point_to_point" and
                       o["query"]["origin"] == origin and
                       o["query"]["destinations"] == [destination]]
            if len(queries) != 1 or not all(
                    m["outcomes"][0]["found"] for m in queries[0]["measurements"]):
                raise RuntimeError(f"{profile}/{corpus}: fallback route {origin}->{destination} missing")
            if corpus == "radius":
                landmarks = report["metadata"]["city"]["landmarks"]
                start, finish = landmarks[origin], landmarks[destination]
                routes = json.loads(run(f"{profile}-expanded-radius-{origin}-{destination}",
                    [aster, "route", "--graph", partitioned, "--profile", profile,
                     "--from", f"{start['lat']},{start['lon']}",
                     "--to", f"{finish['lat']},{finish['lon']}",
                     "--max-cost", "3599" if profile == "foot" else "1799",
                     "--match-radius", "20"], results))["routes"]
                expected = next(m["outcomes"][0] for m in queries[0]["measurements"]
                                if m["engine"] == "osr_ffi")
                if outcome(routes[0]) != (expected["cost"], expected["duration_seconds"]):
                    raise RuntimeError(f"{profile}: expanded radius differs from native reference")
        regressions[corpus] = {
            "matched_mismatched_measurements": report["metadata"]["matched_mismatched_measurements"],
            "coordinate_mismatched_measurements": report["metadata"]["coordinate_mismatched_measurements"],
            "required_reachable_pairs": required_pairs,
            "observations": len(report["observations"]),
        }
    return regressions


def check_routes(aster: Path, graph: Path, profile: str, results: Path) -> dict:
    def query(name: str, start: str, destinations: list[str], algorithm: str = "dijkstra") -> list:
        command = [aster, "route", "--graph", graph, "--profile", profile, "--from", start,
                   "--algorithm", algorithm, "--max-cost", "3600", "--match-radius", "20"]
        for destination in destinations:
            command.extend(["--to", destination])
        return json.loads(run(f"{profile}-{name}", command, results))["routes"]

    west, east = "52.0,13.0006", "52.0,13.0034"
    forward = query("forward", west, [east])[0]
    backward = query("reverse", east, [west])[0]
    if forward is None or backward is None:
        raise RuntimeError(f"{profile}: connected street route was lost")
    if profile == "bike" and backward["cost"] <= forward["cost"] * 1.5:
        raise RuntimeError("cycling reverse route failed to take the one-way detour")
    if profile == "foot" and abs(forward["cost"] - backward["cost"]) > 1:
        raise RuntimeError("walking incorrectly obeyed the cycling one-way restriction")
    astar = query("astar", west, [east], "astar")[0]
    if outcome(astar) != outcome(forward):
        raise RuntimeError(f"{profile}: A* disagrees with Dijkstra")
    many = query("one-to-many", west, [east, "52.002,13.001", "52.007,13.001"])
    if outcome(many[0]) != outcome(forward) or many[1] is None or many[2] is not None:
        raise RuntimeError(f"{profile}: one-to-many reachability differs from the fixture")
    barrier = query("barrier", west, ["52.0055,13.002"])[0]
    if barrier is not None:
        raise RuntimeError(f"{profile}: a route crossed the access=no barrier")
    return {"forward": outcome(forward), "reverse": outcome(backward),
            "one_to_many": [outcome(value) for value in many], "barrier": None}


def check_policy(exporter: Path, osr: Path, results: Path) -> dict:
    expected = json.loads((FIXTURE / "cycling-policy-cases.json").read_text())
    policy = json.loads(run("cycling-policy-inspect", [exporter, "--osr-dir", osr,
                            "--inspect-cycling-policy"], results))
    for kind in ("way", "node"):
        actual = {item["osm_id"]: item for item in policy[kind + "s"]}
        for item in expected[kind + "_expectations"]:
            key = item["osm_" + kind]
            if key not in actual:
                raise RuntimeError(f"native policy lost fixture {kind} {key}")
            for name, flag in expected["flags"].items():
                if name in item and bool(actual[key]["flags"] & flag) != item[name]:
                    raise RuntimeError(f"wrong {name} policy for {kind} {key}: {actual[key]}")
    return policy


def check_bicycle_routes(aster: Path, graph: Path, policy: dict, results: Path) -> dict:
    cases = json.loads((FIXTURE / "cycling-policy-cases.json").read_text())["mixed_routes"]
    ways = {item["native"]: item["osm_id"] for item in policy["ways"]}
    outcomes = {}
    for case in cases:
        route = json.loads(run("mixed-" + case["id"], [aster, "route", "--graph", graph,
            "--profile", "bike-with-dismount", "--from", ",".join(map(str, case["origin"])),
            "--to", ",".join(map(str, case["destination"])), "--match-radius", "20",
            "--match-radius-doublings", "0", "--predecessors"], results))["routes"][0]
        if bool(route is not None) != case["reachable"]:
            raise RuntimeError(f"mixed bicycle reachability differs for {case['id']}: {route}")
        if route is None:
            outcomes[case["id"]] = None
            continue
        steps = route["steps"]
        modes = {step["mode"] for step in steps if step["type"] == "travel"}
        # A route can be entirely within a snapped segment. Its endpoint modes
        # still state whether the bicycle is being ridden or pushed.
        modes.update((route["origin_mode"], route["destination_mode"]))
        if not set(case.get("required_modes", [])) <= modes or set(case.get("forbidden_modes", [])) & modes:
            raise RuntimeError(f"mixed bicycle modes differ for {case['id']}: {route}")
        native_ways = {ways[step["way"]] for step in steps if step.get("way") in ways}
        for endpoint in ("origin_connector", "destination_connector"):
            connector = route.get(endpoint) or {}
            if connector.get("way") in ways:
                native_ways.add(ways[connector["way"]])
        if not set(case.get("required_osm_ways", [])) <= native_ways:
            raise RuntimeError(f"mixed route omitted expected ways for {case['id']}: {route}")
        if case["id"] == "ride-push-ride":
            transitions = [step["type"] for step in steps if step["type"] != "travel"]
            if "dismount" not in transitions or "remount" not in transitions:
                raise RuntimeError("mixed route omitted dismount/remount instructions")
        outcomes[case["id"]] = route
    return outcomes


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native-dir", type=Path, required=True, help="directory containing the three native executables")
    parser.add_argument("--aster-bin", type=Path, required=True)
    parser.add_argument("--bench-bin", type=Path, required=True)
    parser.add_argument("--work-dir", type=Path, required=True, help="empty directory for derived fixture files")
    parser.add_argument("--results-dir", type=Path, required=True, help="empty directory for logs and summary.json")
    args = parser.parse_args()
    native, aster, bench = args.native_dir.resolve(), args.aster_bin.resolve(), args.bench_bin.resolve()
    work, results = args.work_dir.resolve(), args.results_dir.resolve()
    executables = {name: native / name for name in ("osr-extract", "aster-osr-export", "aster-ifc-order")}
    executables.update({"aster": aster, "catenary-aster-bench": bench})
    for name, path in executables.items():
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"executable {name} unavailable: {path}")
    for directory in (work, results):
        if directory.exists() and any(directory.iterdir()):
            parser.error(f"output directory must be empty: {directory}")
    work.mkdir(parents=True, exist_ok=True)
    results.mkdir(parents=True, exist_ok=True)
    summary = {"status": "running", "fixture_sha256": sha256(FIXTURE / "street.osm"),
               "corpus_sha256": sha256(FIXTURE / "cities.json"),
               "regression_corpus_sha256": {
                   name: sha256(FIXTURE / f"{name}-cities.json") for name in ("matching", "radius", "levels")},
               "long_distance_corpus_sha256": sha256(FIXTURE / "long-distance-cycling.json"),
               "executables": {name: {"path": str(path), "sha256": sha256(path)} for name, path in executables.items()},
               "profiles": {}}
    try:
        pbf = work / "street.osm.pbf"
        xml_to_pbf(FIXTURE / "street.osm", pbf)
        summary["pbf_sha256"] = sha256(pbf)
        osr = work / "osr"
        run("extract", [executables["osr-extract"], "-i", pbf, "-o", osr], results)
        run("cycling-policy", [executables["aster-osr-export"], "--osr-dir", osr,
            "--source-osm", pbf, "--write-cycling-policy", osr / "aster-cycling-policy.bin"], results)
        policy = check_policy(executables["aster-osr-export"], osr, results)
        summary["cycling_policy"] = {"nodes": len(policy["nodes"]), "ways": len(policy["ways"])}
        # Multiple query corpora must reuse the exact same opened graphs. Bboxes
        # are metadata: making the second one exclude its landmarks must not
        # affect routing or cause a new extraction.
        multi_corpus = json.loads((FIXTURE / "cities.json").read_text())
        second_city = json.loads(json.dumps(multi_corpus["cities"][0]))
        second_city.update(id="fixture-second", name="Second query corpus", bbox=[0, 0, 1, 1])
        multi_corpus["cities"].append(second_city)
        multi_cities = work / "multi-cities.json"
        multi_cities.write_text(json.dumps(multi_corpus))
        for profile in ("foot", "bike"):
            export = work / f"{profile}-export"
            run(f"{profile}-export", [executables["aster-osr-export"], "--osr-dir", osr,
                "--output", export, "--profile", profile], results)
            profile_result = inspect_export(export, profile)
            summary["profiles"][profile] = profile_result
            metadata_path = export / "metadata.json"
            metadata = json.loads(metadata_path.read_text())
            metadata.update(source_pbf_sha256=sha256(pbf), graph_scope="fixture-country")
            metadata_path.write_text(json.dumps(metadata, indent=2) + "\n")
        orders = work / "shared-order"
        run("shared-order", [executables["aster-ifc-order"],
            "--profile-input", f"foot={work / 'foot-export'}",
            "--profile-input", f"bike={work / 'bike-export'}", "--output", orders,
            "--leaf-size", "4", "--threads", "1"], results)
        for profile in ("foot", "bike"):
            export, order = work / f"{profile}-export", orders / profile
            profile_result = summary["profiles"][profile]
            profile_result["ordering"] = json.loads((order / "metadata.json").read_text())
            identity, partitioned = work / f"{profile}-identity.aster", work / f"{profile}-ifc.aster"
            run(f"{profile}-import-identity", [aster, "import", "--input", export,
                "--output", identity, "--identity-order", "--partition-size", "4"], results)
            run(f"{profile}-import-ifc", [aster, "import", "--input", export,
                "--output", partitioned, "--order", order / "order.u32",
                "--partitions", order / "partitions.u32"], results)
        identity, partitioned = work / "identity.aster", work / "germany.aster"
        for layout, destination in (("identity", identity), ("ifc", partitioned)):
            run(f"pack-{layout}", [aster, "pack", "--foot", work / f"foot-{layout}.aster",
                "--bike", work / f"bike-{layout}.aster", "--output", destination], results)
        shared_info = json.loads(run("shared-info", [aster, "info", "--graph", partitioned], results))
        summary["shared_storage"] = shared_info["storage"]
        if sorted(shared_info["profiles"]) != ["bike", "foot"]:
            raise RuntimeError("published file does not contain both country profiles")
        if partitioned.stat().st_size >= sum((work / f"{p}-ifc.aster").stat().st_size for p in ("foot", "bike")):
            raise RuntimeError("shared fixture did not reduce duplicated profile storage")
        for profile in ("foot", "bike"):
            profile_result = summary["profiles"][profile]
            profile_result["info"] = json.loads(run(f"{profile}-info", [aster, "info", "--graph", partitioned,
                "--profile", profile], results))
            profile_result["routes"] = check_routes(aster, partitioned, profile, results)
            benchmark = results / f"{profile}-benchmark.json"
            run(f"{profile}-benchmark", [bench, "--osr-dir", osr, "--ifc-graph", partitioned,
                "--identity-graph", identity, "--cities", FIXTURE / "cities.json", "--city", "fixture",
                "--profile", profile, "--output", benchmark, "--repetitions", "3", "--warmups", "0",
                "--max-match-distance-m", "20", "--fail-on-matched-mismatch",
                "--fail-on-coordinate-mismatch"], results)
            report = json.loads(benchmark.read_text())
            check_parity(report, f"{profile}/street")
            profile_result["matched_mismatched_measurements"] = report["metadata"]["matched_mismatched_measurements"]
            profile_result["coordinate_mismatched_measurements"] = report["metadata"]["coordinate_mismatched_measurements"]
            all_results = results / f"{profile}-all-cities"
            long_arguments = [] if profile == "foot" else [
                "--long-distance-cycling", FIXTURE / "long-distance-cycling.json",
                "--long-distance-repetitions", "3", "--long-distance-warmups", "0"]
            run(f"{profile}-all-cities", [bench, "--osr-dir", osr, "--ifc-graph", partitioned,
                "--identity-graph", identity, "--cities", multi_cities, "--city", "all",
                "--profile", profile, "--output", all_results, "--repetitions", "3", "--warmups", "0",
                "--max-match-distance-m", "20", "--fail-on-matched-mismatch",
                "--fail-on-coordinate-mismatch", *long_arguments], results)
            first = json.loads((all_results / f"fixture-{profile}.json").read_text())
            second = json.loads((all_results / f"fixture-second-{profile}.json").read_text())
            if first["metadata"]["graph_paths"] != second["metadata"]["graph_paths"]:
                raise RuntimeError("all-cities benchmark did not reuse the same graphs")
            if first["metadata"]["first_open_ms"] != second["metadata"]["first_open_ms"]:
                raise RuntimeError("all-cities benchmark reopened graphs per city")
            if first["metadata"]["query_cities_sharing_graphs"] != 2:
                raise RuntimeError("all-cities benchmark lost a query corpus")
            for first_query, second_query in zip(first["observations"], second["observations"], strict=True):
                if ([m["outcomes"] for m in first_query["measurements"]] !=
                        [m["outcomes"] for m in second_query["measurements"]]):
                    raise RuntimeError("descriptive city bounds changed routing outcomes")
            profile_result["shared_graph_query_corpora"] = 2
            if profile == "bike":
                long_report = json.loads((all_results / "fixture-long-distance-bike.json").read_text())
                check_parity(long_report, "bike/long-distance")
                if long_report["metadata"]["long_distance_validation_failures"]:
                    raise RuntimeError("long cycling fixture did not validate its 50–300km routes")
                if long_report["metadata"]["graph_paths"] != first["metadata"]["graph_paths"]:
                    raise RuntimeError("long cycling benchmark did not reuse the country graph")
                profile_result["long_distance"] = {
                    "observations": len(long_report["observations"]),
                    "validation_failures": [],
                }
            profile_result["matching_regressions"] = check_matching_regressions(
                aster, bench, osr, identity, partitioned, profile, results)
        summary["mixed_bicycle_routes"] = check_bicycle_routes(aster, partitioned, policy, results)
        summary["status"] = "passed"
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        summary["status"] = "failed"
        summary["error"] = str(error)
        print(f"test-aster-native: {error}", file=sys.stderr)
    finally:
        (results / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Aster native fixture: {summary['status']}; results: {results / 'summary.json'}")
    return 0 if summary["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
