#!/usr/bin/env python3
"""Build Germany once, partition each full profile, and benchmark shared graphs."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import time


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def bundle_files(directory):
    """Fingerprint the completed OSR bundle before sharing it across profile jobs."""
    files = []
    for path in sorted(directory.rglob("*")):
        if path.is_symlink():
            raise ValueError(f"OSR bundle contains a symlink: {path}")
        if path.is_file():
            files.append({"path": path.relative_to(directory).as_posix(),
                          "bytes": path.stat().st_size, "sha256": sha256(path)})
    if not files or not sum(item["bytes"] for item in files):
        raise ValueError("OSR extraction produced an empty country bundle")
    return files


class RunInterrupted(BaseException):
    def __init__(self, signum):
        self.signum = signum
        super().__init__(f"interrupted by signal {signum}")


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
    parser.add_argument("--profiles", default="foot,bike", help="foot, bike, or foot,bike; graphs always cover Germany")
    parser.add_argument("--extract-only", action="store_true", help="produce a verified country OSR bundle for profile jobs")
    parser.add_argument("--reuse-osr-manifest", type=Path,
                        help="reuse work/germany/osr after verifying the completed extraction manifest")
    parser.add_argument("--long-distance-cycling", type=Path, help="additional 50–300 km cycling query corpus")
    parser.add_argument("--long-distance-repetitions", type=int, default=3)
    parser.add_argument("--long-distance-warmups", type=int, default=1)
    parser.add_argument("--time-bin", default="/usr/bin/time", help="GNU time executable")
    parser.add_argument("--keep-source", action="store_true", help="keep the PBF after successful OSR extraction")
    parser.add_argument("--fail-on-matched-mismatch", action="store_true")
    parser.add_argument("--fail-on-coordinate-mismatch", action="store_true")
    args = parser.parse_args()
    if args.repetitions < 3 or args.warmups < 0 or args.leaf_size < 16 or args.ifc_threads < 1:
        parser.error("invalid repetitions/warmups/leaf-size/ifc-threads")
    profiles = args.profiles.split(",")
    if not profiles or len(set(profiles)) != len(profiles) or set(profiles) - {"foot", "bike"}:
        parser.error("--profiles must select foot, bike, or foot,bike without duplicates")
    if args.extract_only and args.reuse_osr_manifest:
        parser.error("--extract-only and --reuse-osr-manifest are mutually exclusive")
    if args.long_distance_repetitions < 3 or args.long_distance_warmups < 0:
        parser.error("long-distance repetitions must be at least 3 and warmups nonnegative")
    if args.long_distance_cycling and not args.long_distance_cycling.is_file():
        parser.error("--long-distance-cycling corpus does not exist")
    work = args.work_dir.resolve()
    native = args.native_dir.resolve()
    aster, bench = args.aster.resolve(), args.bench.resolve()
    corpus_path = work / "selected-cities.json"
    corpus = json.loads(corpus_path.read_text())
    results = work / "results"
    country = work / "germany"
    previous = []
    if country.exists():
        allowed = {country / "osr"}
        if args.reuse_osr_manifest:
            allowed.add(args.reuse_osr_manifest.resolve())
        if not country.is_dir() or any(
                not args.reuse_osr_manifest or item not in allowed for item in country.iterdir()):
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
                "profiles": [] if args.extract_only else profiles,
                "commands": [], "graphs": [], "failures": []}
    active_stage = "germany-source"
    active_process = None

    def checkpoint():
        temporary = results / "run-manifest.json.tmp"
        temporary.write_text(json.dumps(manifest, indent=2) + "\n")
        temporary.replace(results / "run-manifest.json")

    def save_provenance(name, exported, order):
        for kind, directory in (("export", exported), ("ifc", order)):
            for meta in directory.glob("*.json"):
                shutil.copyfile(meta, results / f"{name}-{kind}-{meta.name}")

    def run(name, command):
        nonlocal active_stage, active_process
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
                                      stderr=subprocess.STDOUT, text=True, bufsize=1,
                                      start_new_session=True) as process:
                    active_process = process
                    for line in process.stdout:
                        print(line, end="", flush=True)
                        output.write(line)
                        output.flush()
                    record["returncode"] = process.wait()
            if record["returncode"]:
                raise RuntimeError(f"{name}: exit {record['returncode']}")
            record["status"] = "succeeded"
        except RunInterrupted as error:
            record.update(status="interrupted", error=str(error))
            raise
        except Exception as error:
            record.update(status="failed", error=str(error))
            raise
        finally:
            active_process = None
            record["wall_seconds"] = time.monotonic() - started
            checkpoint()

    def interrupt(signum, _frame):
        # Stop the active native process too, so cancellation can publish the
        # checkpoint instead of waiting for a country-sized IFC computation.
        if active_process is not None and active_process.poll() is None:
            try:
                os.killpg(active_process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                active_process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(active_process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        manifest["status"] = "interrupted"
        manifest["failures"].append({"stage": active_stage, "error": f"interrupted by signal {signum}"})
        checkpoint()
        raise RunInterrupted(signum)

    signal.signal(signal.SIGINT, interrupt)
    signal.signal(signal.SIGTERM, interrupt)

    checkpoint()
    try:
        if args.reuse_osr_manifest:
            active_stage = "germany-verify-osr"
            completed = json.loads(args.reuse_osr_manifest.read_text())
            if completed.get("format_version") != 2 or completed.get("graph_scope") != "germany":
                raise ValueError("reused extraction must have a version 2 countrywide OSR manifest")
            source = completed["source"]
            if (not isinstance(source.get("bytes"), int) or source["bytes"] <= 0
                    or len(source.get("sha256", "")) != 64
                    or any(c not in "0123456789abcdef" for c in source["sha256"])
                    or source.get("url") != corpus["source_url"]):
                raise ValueError("reused extraction source provenance does not match the country corpus")
            print(f"Verifying shared Germany OSR bundle: {osr}", flush=True)
            files = bundle_files(osr)
            if files != completed["native_osr"].get("files"):
                raise ValueError("reused OSR bundle differs from its completed extraction manifest")
            manifest["source"] = dict(source, path=str(pbf), retained=False)
            manifest["reused_osr_manifest"] = str(args.reuse_osr_manifest.resolve())
        else:
            print(f"Fingerprinting country source: {pbf}", flush=True)
            manifest["source"] = {"path": str(pbf), "bytes": pbf.stat().st_size, "sha256": sha256(pbf),
                                  "url": corpus["source_url"], "retained": True}
            run("germany-extract", [native / "osr-extract", "-i", pbf, "-o", osr])
            files = bundle_files(osr)
        osr_bytes = sum(item["bytes"] for item in files)
        manifest["native_osr"] = {"path": str(osr), "bytes": osr_bytes, "retained": True, "files": files}
        checkpoint()
        completed = {
            "format_version": 2, "graph_scope": "germany", "native_osr": manifest["native_osr"],
            "source": {key: manifest["source"][key] for key in ("bytes", "sha256", "url")}
        }
        for output in (results / "native-osr-complete.json", country / "native-osr-complete.json"):
            output.write_text(json.dumps(completed, indent=2) + "\n")
        if not args.keep_source and not args.reuse_osr_manifest:
            active_stage = "germany-source-cleanup"
            pbf.unlink()
            manifest["source"]["retained"] = False
            checkpoint()
    except Exception as error:
        manifest["failures"].append({"stage": active_stage, "error": str(error)})
        manifest["status"] = "failed"
        checkpoint()
        raise SystemExit(str(error)) from error

    if args.extract_only:
        manifest["status"] = "succeeded"
        checkpoint()
        print("Completed verified countrywide OSR extraction; profile jobs can reuse the bundle", flush=True)
        return

    if args.long_distance_cycling:
        shutil.copyfile(args.long_distance_cycling, results / "long-distance-cycling.json")
    for profile in profiles:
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
            # Artifact upload must not mistake an interrupted import's partial
            # file for a completed, fingerprinted routing graph.
            (results / f"{name}-graph-complete.json").write_text(
                json.dumps(manifest["graphs"][-1], indent=2) + "\n")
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
            if args.fail_on_coordinate_mismatch:
                command.append("--fail-on-coordinate-mismatch")
            if profile == "bike" and args.long_distance_cycling:
                command += ["--long-distance-cycling", args.long_distance_cycling.resolve(),
                            "--long-distance-repetitions", args.long_distance_repetitions,
                            "--long-distance-warmups", args.long_distance_warmups]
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
    try:
        main()
    except RunInterrupted as error:
        raise SystemExit(128 + error.signum) from None
