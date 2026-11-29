#!/usr/bin/env python3
"""Run native extraction, actual IFC, both layouts, and the Rust benchmark serially."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import time


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--work-dir", type=Path, required=True)
    parser.add_argument("--native-dir", type=Path, required=True, help="directory containing native executables")
    parser.add_argument("--aster", type=Path, required=True)
    parser.add_argument("--bench", type=Path, required=True)
    parser.add_argument("--repetitions", type=int, default=25)
    parser.add_argument("--warmups", type=int, default=3)
    parser.add_argument("--leaf-size", type=int, default=4096)
    parser.add_argument("--ifc-threads", type=int, default=1)
    parser.add_argument("--fail-on-matched-mismatch", action="store_true")
    args = parser.parse_args()
    if args.repetitions < 3 or args.warmups < 0 or args.leaf_size < 16 or args.ifc_threads < 1:
        parser.error("invalid repetitions/warmups/leaf-size/ifc-threads")
    work = args.work_dir.resolve()
    native = args.native_dir.resolve()
    aster, bench = args.aster.resolve(), args.bench.resolve()
    corpus_path = work / "selected-cities.json"
    corpus = json.loads(corpus_path.read_text())
    results = work / "results"
    logs = results / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    jobs = work / "jobs"
    jobs.mkdir(exist_ok=True)
    manifest = {"commands": [], "city_extracts": [], "graphs": [], "failures": []}

    def checkpoint():
        (results / "run-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    def run(name, command):
        print(f"[{name}] {' '.join(map(str, command))}", flush=True)
        started = time.monotonic()
        # Per-command RSS is measured in a fresh child process; no global process
        # peak is mislabeled as memory for one of the routing implementations.
        wrapped = ["/usr/bin/time", "-v", "-o", str(logs / f"{name}.resource.txt")]
        with (logs / f"{name}.log").open("w") as output:
            result = subprocess.run(wrapped + list(map(str, command)), stdout=output, stderr=subprocess.STDOUT)
        manifest["commands"].append({"name": name, "command": list(map(str, command)),
            "wall_seconds": time.monotonic() - started, "returncode": result.returncode,
            "log": f"logs/{name}.log", "resource_log": f"logs/{name}.resource.txt"})
        checkpoint()
        if result.returncode:
            print((logs / f"{name}.log").read_text(errors="replace")[-12000:], flush=True)
            raise RuntimeError(f"{name}: exit {result.returncode}")

    for city in corpus["cities"]:
        city_id = city["id"]
        city_work = jobs / city_id
        city_work.mkdir(exist_ok=True)
        pbf = work / "data" / f"{city_id}.osm.pbf"
        osr = city_work / "osr"
        try:
            manifest["city_extracts"].append({"city": city_id, "bbox": city["bbox"],
                "bytes": pbf.stat().st_size, "sha256": sha256(pbf)})
            run(f"{city_id}-extract", [native / "osr-extract", "-i", pbf, "-o", osr])
        except Exception as error:
            manifest["failures"].append({"stage": f"{city_id}-extract", "error": str(error)})
            checkpoint()
            continue
        osr_bytes = sum(path.stat().st_size for path in osr.rglob("*") if path.is_file())
        for profile in ("foot", "bike"):
            name = f"{city_id}-{profile}"
            profile_work = city_work / profile
            exported, order = profile_work / "export", profile_work / "order"
            identity, ifc = profile_work / "identity.aster", profile_work / "ifc.aster"
            profile_work.mkdir(exist_ok=True)
            try:
                run(f"{name}-export", [native / "aster-osr-export", "--osr-dir", osr,
                    "--output", exported, "--profile", profile])
                run(f"{name}-ifc", [native / "aster-ifc-order", "--input", exported,
                    "--output", order, "--leaf-size", args.leaf_size, "--threads", args.ifc_threads])
                run(f"{name}-identity-import", [aster, "import", "--input", exported,
                    "--output", identity, "--identity-order", "--partition-size", args.leaf_size])
                run(f"{name}-ifc-import", [aster, "import", "--input", exported,
                    "--output", ifc, "--order", order / "order.u32", "--partitions", order / "partitions.u32"])
                for kind, graph in (("identity", identity), ("ifc", ifc)):
                    manifest["graphs"].append({"city": city_id, "profile": profile, "layout": kind,
                        "bytes": graph.stat().st_size, "sha256": sha256(graph), "native_osr_bytes": osr_bytes})
                # Preserve small import/provenance manifests, not hundreds of MB of binaries.
                for kind, directory in (("export", exported), ("ifc", order)):
                    for meta in directory.glob("*.json"):
                        shutil.copyfile(meta, results / f"{name}-{kind}-{meta.name}")
                command = [bench, "--osr-dir", osr, "--ifc-graph", ifc, "--identity-graph", identity,
                    "--cities", corpus_path, "--city", city_id, "--profile", profile,
                    "--output", results / f"{name}.json", "--repetitions", args.repetitions,
                    "--warmups", args.warmups]
                if args.fail_on_matched_mismatch:
                    command.append("--fail-on-matched-mismatch")
                run(f"{name}-benchmark", command)
            except Exception as error:
                manifest["failures"].append({"stage": name, "error": str(error)})
                checkpoint()
            finally:
                # Only remove this runner's generated graph files, after recording
                # hashes and saving outcomes; the downloaded city PBF is retained.
                shutil.rmtree(profile_work)
        shutil.rmtree(osr)
    checkpoint()
    if manifest["failures"]:
        raise SystemExit(f"{len(manifest['failures'])} experiment stages failed; inspect run-manifest.json and logs")


if __name__ == "__main__":
    main()
