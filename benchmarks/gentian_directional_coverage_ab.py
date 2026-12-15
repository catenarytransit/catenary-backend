#!/usr/bin/env python3
"""Compare two Gentian binaries against the same imported DB and OSR graph.

Example: python3 benchmarks/gentian_directional_coverage_ab.py \
  --baseline /tmp/gentian-main --candidate target/release/gentian \
  --results /tmp/gentian-ab -- --region us --regions-config routing_regions.toml \
  --first-utc-day 20799 --day-count 35 --osr-dir /data/osr/us --build
Pass identical build arguments, excluding output and scratch-dir.
"""
import argparse
import collections
import pathlib
import re
import subprocess
import time

LINE = re.compile(r"^Gentian directional bus coverage: feed=(\S+) active_itineraries=(\d+) services=(\d+) roles=(\d+) elapsed_ms=(\d+)")
def parse(path):
    feeds = collections.defaultdict(list)
    for line in path.read_text().splitlines():
        match = LINE.match(line)
        if match:
            feed, active, services, roles, ms = match.groups()
            feeds[feed].append(tuple(map(int, (active, services, roles, ms))))
    if not feeds:
        raise RuntimeError(f"No source coverage metrics in {path}")
    return feeds

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--baseline", required=True)
    p.add_argument("--candidate", required=True)
    p.add_argument("--results", type=pathlib.Path, required=True)
    p.add_argument("--repeats", type=int, default=2)
    p.add_argument("args", nargs=argparse.REMAINDER)
    a = p.parse_args()
    args = a.args[1:] if a.args[:1] == ["--"] else a.args
    if a.repeats < 1 or any(x.split("=")[0] in {"--output", "--scratch-dir"} for x in args):
        p.error("positive repeats required; output and scratch paths are managed by benchmark")
    a.results.mkdir(parents=True, exist_ok=True)
    for repeat in range(a.repeats):
        results = {}
        order = [("baseline", a.baseline), ("candidate", a.candidate)]
        if repeat % 2:
            order.reverse()
        for label, binary in order:
            folder = a.results / f"{repeat}-{label}"
            folder.mkdir(exist_ok=True)
            scratch = folder / "scratch"
            scratch.mkdir(exist_ok=True)
            log = folder / "gentian.log"
            start = time.monotonic()
            with log.open("w") as out:
                subprocess.run(["/usr/bin/time", "-v", binary, *args,
                                "--prune-redundant-bus-footpaths", "--output",
                                str(folder / "timetable.bin"), "--scratch-dir",
                                str(scratch)], stdout=out, stderr=subprocess.STDOUT, check=True)
            results[label] = parse(log)
            print(f"{repeat} {label} wall_seconds={time.monotonic()-start:.2f}", flush=True)
        old, new = results["baseline"], results["candidate"]
        if old.keys() != new.keys():
            raise RuntimeError("Different source sets")
        totals = [0, 0]
        for feed in sorted(old):
            x, y = old[feed], new[feed]
            if sorted(r[:3] for r in x) != sorted(r[:3] for r in y):
                raise RuntimeError(f"Coverage count mismatch: {feed}: {x} != {y}")
            before, after = sum(r[3] for r in x), sum(r[3] for r in y)
            totals[0] += before
            totals[1] += after
            print(f"{feed}: {before} -> {after} ms")
        print(f"total coverage: {totals[0]} -> {totals[1]} ms")
        # Counts alone cannot establish complete footpath equivalence; inspect
        # the resulting timetables and existing directional pruning tests too.

if __name__ == "__main__":
    main()
