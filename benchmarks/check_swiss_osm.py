#!/usr/bin/env python3
"""Validate way-node geometry in a regional PBF, without inventing coordinates.

If a provider extract contains incomplete ways, omit those entire ways only.
Do not splice around missing nodes (that creates fictitious street segments).
Keep the original snapshot and explicitly report any exclusions. Refuse a
large repair: it could distort the routing benchmark. Relation references
outside the geographic extract are permitted, as in ordinary OSM extracts.
"""
import argparse
import json
import os
from pathlib import Path
import sys

import osmium

MAX_BAD_WAY_FRACTION = 0.001


def inspect(source):
    counts = {"nodes": 0, "ways": 0, "relations": 0,
              "invalid_nodes": 0, "invalid_ways": 0, "invalid_highway_ways": 0}
    bad_ways = set()
    samples = []
    past_nodes = False
    past_ways = False
    for obj in osmium.FileProcessor(str(source)).with_locations():
        if obj.is_node():
            if past_nodes:
                raise ValueError("input is not ordered nodes, ways, relations")
            counts["nodes"] += 1
            if not obj.location.valid():
                counts["invalid_nodes"] += 1
        elif obj.is_way():
            if past_ways:
                raise ValueError("input is not ordered nodes, ways, relations")
            past_nodes = True
            counts["ways"] += 1
            missing = [n.ref for n in obj.nodes if not n.location.valid()]
            if missing:
                bad_ways.add(obj.id)
                counts["invalid_ways"] += 1
                if "highway" in obj.tags:
                    counts["invalid_highway_ways"] += 1
                if len(samples) < 100:
                    samples.append({"way": obj.id, "invalid_node_refs": missing[:20],
                                    "highway": obj.tags.get("highway")})
        elif obj.is_relation():
            past_nodes = past_ways = True
            counts["relations"] += 1
    counts["sample_invalid_ways"] = samples
    return counts, bad_ways


def check(source, output, report, max_fraction=MAX_BAD_WAY_FRACTION):
    source, output, report = map(Path, (source, output, report))
    if source.resolve() == output.resolve():
        raise ValueError("input and checked output must differ")
    output.unlink(missing_ok=True)
    temporary = output.with_name(output.stem + ".tmp.osm.pbf")
    temporary.unlink(missing_ok=True)
    counts, bad = inspect(source)
    counts["max_bad_way_fraction"] = max_fraction
    counts["bad_way_fraction"] = len(bad) / max(1, counts["ways"])
    counts["status"] = "inspected"
    def publish_report():
        report.write_text(json.dumps(counts, indent=2) + "\n")
        print(json.dumps(counts), flush=True)
    publish_report()
    try:
        if not counts["nodes"] or not counts["ways"]:
            raise ValueError("empty or non-routable OSM input")
        if counts["invalid_nodes"]:
            raise ValueError("invalid coordinates on source nodes: refusing to repair")
        if counts["bad_way_fraction"] > max_fraction:
            raise ValueError("too many incomplete ways: refusing to alter benchmark network")
        if not bad:
            os.link(source, output)
        else:
            processor = osmium.FileProcessor(str(source))
            with osmium.SimpleWriter(str(temporary), header=processor.header) as writer:
                for obj in processor:
                    if obj.is_way() and obj.id in bad:
                        continue
                    # Retain original relations, including regional boundary
                    # relations. OSR tolerates absent relation members; it does
                    # not tolerate missing locations on a retained way.
                    writer.add(obj)
            verified, remaining = inspect(temporary)
            counts["retained_ways"] = verified["ways"]
            if (remaining or verified["invalid_nodes"] or
                    verified["ways"] != counts["ways"] - len(bad) or
                    verified["nodes"] != counts["nodes"] or
                    verified["relations"] != counts["relations"]):
                raise ValueError("checked PBF verification failed")
            temporary.replace(output)
        counts["status"] = "repaired" if bad else "unchanged"
        counts["retained_ways"] = counts["ways"] - len(bad)
        publish_report()
    except Exception:
        counts["status"] = "rejected"
        publish_report()
        raise
    finally:
        temporary.unlink(missing_ok=True)
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    check(args.source, args.output, args.report)
