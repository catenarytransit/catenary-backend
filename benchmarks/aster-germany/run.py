#!/usr/bin/env python3
"""Build Germany once, partition each full profile, and benchmark shared graphs."""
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
    parser.add_argument("--time-bin", default="/usr/bin/time", help="GNU time executable")
    parser.add_argument("--keep-source", action="store_true", help="keep the PBF after successful OSR extraction")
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
    country = work / "germany"
    previous = []
    if country.exists() and (not country.is_dir() or next(country.iterdir(), None) is not None):
        previous.append(country)
    if (results / "run-manifest.json").exists():
        previous.append(results / "run-manifest.json")
    for pattern in ("*-foot.json", "*-bike.json", "*-benchmark-status.json"):
        previous.extend(results.glob(pattern))
    if previous:
        parser.error("previous country graphs or benchmark results exist; use a fresh --work-dir. "
                     "Existing files were left untouched: " + ", ".join(map(str, previous)))
    logs = results / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    country.mkdir(exist_ok=True)
    pbf, osr = work / "germany-latest.osm.pbf", country / "osr"
    cities = [city["id"] for city in corpus["cities"]]
    if not cities:
        parser.error("selected-cities.json contains no query cities")
    shutil.copyfile(corpus_path, results / corpus_path.name)
    manifest = {"graph_scope": "germany", "query_cities": cities, "status": "running",
                "commands": [], "graphs": [], "failures": []}
    active_stage = "germany-source"

    def checkpoint():
        temporary = results / "run-manifest.json.tmp"
        temporary.write_text(json.dumps(manifest, indent=2) + "\n")
        temporary.replace(results / "run-manifest.json")

    def save_provenance(name, exported, order):
        for kind, directory in (("export", exported), ("ifc", order)):
            for meta in directory.glob("*.json"):
                shutil.copyfile(meta, results / f"{name}-{kind}-{meta.name}")

    def run(name, command):
        nonlocal active_stage
        active_stage = name
        print(f"[{name}] {' '.join(map(str, command))}", flush=True)
        started = time.monotonic()
        record = {"name": name, "command": list(map(str, command)), "status": "running",
                  "log": f"logs/{name}.log", "resource_log": f"logs/{name}.resource.txt"}
        manifest["commands"].append(record)
        checkpoint()
        # Per-command RSS is measured in a fresh child process; no global process
        # peak is mislabeled as memory for one of the routing implementations.
        wrapped = [args.time_bin, "-v", "-o", str(results / record["resource_log"])]
        try:
            with (results / record["log"]).open("w") as output:
                with subprocess.Popen(wrapped + record["command"], stdout=subprocess.PIPE,
                                      stderr=subprocess.STDOUT, text=True, bufsize=1) as process:
                    for line in process.stdout:
                        print(line, end="", flush=True)
                        output.write(line)
                        output.flush()
                    record["returncode"] = process.wait()
            if record["returncode"]:
                raise RuntimeError(f"{name}: exit {record['returncode']}")
            record["status"] = "succeeded"
        except Exception as error:
            record.update(status="failed", error=str(error))
            raise
        finally:
            record["wall_seconds"] = time.monotonic() - started
            checkpoint()

    checkpoint()
    try:
        print(f"Fingerprinting country source: {pbf}", flush=True)
        manifest["source"] = {"path": str(pbf), "bytes": pbf.stat().st_size, "sha256": sha256(pbf),
                              "url": corpus["source_url"], "retained": True}
        run("germany-extract", [native / "osr-extract", "-i", pbf, "-o", osr])
        osr_bytes = sum(path.stat().st_size for path in osr.rglob("*") if path.is_file())
        if not osr_bytes:
            raise RuntimeError("OSR extraction produced an empty country bundle")
        manifest["native_osr"] = {"path": str(osr), "bytes": osr_bytes, "retained": True}
        checkpoint()
        (results / "native-osr-complete.json").write_text(json.dumps({
            "graph_scope": "germany", "native_osr": manifest["native_osr"],
            "source": {key: manifest["source"][key] for key in ("bytes", "sha256", "url")}
        }, indent=2) + "\n")
        if not args.keep_source:
            active_stage = "germany-source-cleanup"
            pbf.unlink()
            manifest["source"]["retained"] = False
            checkpoint()
    except Exception as error:
        manifest["failures"].append({"stage": active_stage, "error": str(error)})
        manifest["status"] = "failed"
        checkpoint()
        raise SystemExit(str(error)) from error

    for profile in ("foot", "bike"):
        name = f"germany-{profile}"
        profile_work = country / f"build-{profile}"
        exported, order = profile_work / "export", profile_work / "order"
        identity, ifc = profile_work / "identity.aster", country / f"{profile}.aster"
        profile_work.mkdir(exist_ok=True)
        try:
            run(f"{name}-export", [native / "aster-osr-export", "--osr-dir", osr,
                "--output", exported, "--profile", profile])
            active_stage = f"{name}-provenance"
            metadata_path = exported / "metadata.json"
            metadata = json.loads(metadata_path.read_text())
            metadata.update(graph_scope="germany", source_pbf_sha256=manifest["source"]["sha256"],
                            source_url=manifest["source"]["url"])
            metadata_path.write_text(json.dumps(metadata, indent=2) + "\n")
            run(f"{name}-ifc", [native / "aster-ifc-order", "--input", exported,
                "--output", order, "--leaf-size", args.leaf_size, "--threads", args.ifc_threads])
            run(f"{name}-identity-import", [aster, "import", "--input", exported,
                "--output", identity, "--identity-order", "--partition-size", args.leaf_size])
            run(f"{name}-ifc-import", [aster, "import", "--input", exported,
                "--output", ifc, "--order", order / "order.u32", "--partitions", order / "partitions.u32"])
            active_stage = f"{name}-graph-provenance"
            for kind, graph in (("identity", identity), ("ifc", ifc)):
                manifest["graphs"].append({"graph_scope": "germany", "query_cities": cities,
                    "profile": profile, "layout": kind, "path": str(graph), "retained": kind == "ifc",
                    "bytes": graph.stat().st_size, "sha256": sha256(graph), "native_osr_bytes": osr_bytes})
            checkpoint()
            active_stage = f"{name}-intermediate-cleanup"
            save_provenance(name, exported, order)
            # The imported layouts now contain everything needed for comparison.
            # Release country-sized temporary arrays before starting the benchmark.
            shutil.rmtree(exported)
            shutil.rmtree(order)
            command = [bench, "--osr-dir", osr, "--ifc-graph", ifc, "--identity-graph", identity,
                "--cities", corpus_path, "--city", "all", "--profile", profile,
                "--output", results, "--repetitions", args.repetitions, "--warmups", args.warmups]
            if args.fail_on_matched_mismatch:
                command.append("--fail-on-matched-mismatch")
            run(f"{name}-benchmark", command)
        except Exception as error:
            manifest["failures"].append({"stage": active_stage, "error": str(error)})
            checkpoint()
        finally:
            # Keep the country OSR bundle and final IFC graphs even if comparison
            # fails. Only temporary exports, ordering and the control are removed.
            try:
                save_provenance(name, exported, order)
                shutil.rmtree(profile_work)
            except Exception as error:
                manifest["failures"].append({"stage": f"{name}-cleanup", "error": str(error)})
                checkpoint()
    manifest["status"] = "failed" if manifest["failures"] else "succeeded"
    checkpoint()
    if manifest["failures"]:
        raise SystemExit(f"{len(manifest['failures'])} experiment stages failed; inspect run-manifest.json and logs")


if __name__ == "__main__":
    main()
