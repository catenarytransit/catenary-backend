#!/usr/bin/env python3
"""Build one shared Germany routing file and benchmark its profile views."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import time

PROFILES = ("foot", "bike")
POLICY_FILE = "aster-cycling-policy.bin"


def write_json(path, document):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(document, indent=2) + "\n")
    temporary.replace(path)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def bundle_files(directory):
    """Fingerprint every native and raw-policy file before sharing the bundle."""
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


def verify_file(path, record):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"completed routing file is missing or a symlink: {path}")
    if path.stat().st_size != record.get("bytes") or sha256(path) != record.get("sha256"):
        raise ValueError(f"routing file differs from its completed manifest: {path}")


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
    parser.add_argument("--leaf-size", type=int, default=4096,
                        help="maximum physical nodes per IFC leaf; the identity control uses this many profile states")
    parser.add_argument("--ifc-threads", type=int, default=1)
    parser.add_argument("--profiles", default="foot,bike", help="benchmark profiles; the shared file always includes foot and bike")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--extract-only", action="store_true", help="produce a verified country OSR and cycling-policy bundle")
    mode.add_argument("--build-only", action="store_true", help="build the shared routing file and benchmark control, without querying")
    mode.add_argument("--benchmark-only", action="store_true", help="verify and query completed shared files without rebuilding")
    parser.add_argument("--reuse-osr-manifest", type=Path,
                        help="reuse work/germany/osr after verifying the completed extraction manifest")
    parser.add_argument("--reuse-routing-manifest", type=Path,
                        help="completed shared routing/control manifest; required by --benchmark-only")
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
    if args.benchmark_only != bool(args.reuse_routing_manifest):
        parser.error("--benchmark-only and --reuse-routing-manifest must be supplied together")
    if args.benchmark_only and not args.reuse_osr_manifest:
        parser.error("--benchmark-only requires --reuse-osr-manifest")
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
        if args.benchmark_only:
            allowed.update({country / "germany.aster", country / "benchmark-control",
                            args.reuse_routing_manifest.resolve()})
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
    stage = "extract" if args.extract_only else "build" if args.build_only else "benchmark" if args.benchmark_only else "all"
    manifest = {"graph_scope": "germany", "query_cities": cities, "status": "running", "job_stage": stage,
                "profiles": [] if args.extract_only else profiles,
                "commands": [], "graphs": [], "failures": []}
    active_stage = "germany-source"
    active_process = None

    def checkpoint():
        write_json(results / "run-manifest.json", manifest)

    def save_provenance(name, exported, order):
        for kind, directory in (("export", exported), ("ifc", order)):
            for meta in directory.glob("*.json"):
                shutil.copyfile(meta, results / f"{name}-{kind}-{meta.name}")

    def run(name, command, json_output=False):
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
        captured = []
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
                        if json_output:
                            captured.append(line)
                    record["returncode"] = process.wait()
            if record["returncode"]:
                raise RuntimeError(f"{name}: exit {record['returncode']}")
            value = json.loads("".join(captured)) if json_output else None
            record["status"] = "succeeded"
            return value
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
            # Native OSR's static cycling profile does not preserve dismount and
            # bicycle-carrying policy. Capture the original tags before removing
            # the PBF, then fingerprint this sidecar with the native dataset.
            run("germany-cycling-policy", [native / "aster-osr-export", "--osr-dir", osr,
                "--source-osm", pbf, "--write-cycling-policy", osr / POLICY_FILE])
            files = bundle_files(osr)
        if not any(item["path"] == POLICY_FILE and item["bytes"] > 0 for item in files):
            raise ValueError("country bundle lacks the raw cycling-policy sidecar; extract again from the PBF")
        osr_bytes = sum(item["bytes"] for item in files)
        manifest["native_osr"] = {"path": str(osr), "bytes": osr_bytes, "retained": True, "files": files}
        checkpoint()
        completed = {
            "format_version": 2, "graph_scope": "germany", "native_osr": manifest["native_osr"],
            "source": {key: manifest["source"][key] for key in ("bytes", "sha256", "url")}
        }
        for output in (results / "native-osr-complete.json", country / "native-osr-complete.json"):
            write_json(output, completed)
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
        print("Completed verified countrywide OSR and cycling-policy extraction", flush=True)
        return

    shared = country / "germany.aster"
    control_dir = country / "benchmark-control"
    identity = control_dir / "identity.aster"
    routing_marker = country / "germany-routing-complete.json"
    build = country / "build"
    orders = build / "order"

    def record_graph(path, layout, storage):
        if (storage.get("format_version") != 2
                or sorted(item["profile"] for item in storage["profiles"]) != sorted(PROFILES)):
            raise ValueError("packed graph must contain both profiles in the shared format")
        if (storage["shared_bytes"] != sum(storage["shared_sections"].values())
                or any(item["bytes"] != sum(item["sections"].values()) for item in storage["profiles"])
                or storage["shared_bytes"] + storage["overhead_bytes"]
                + sum(item["bytes"] for item in storage["profiles"]) != storage["file_bytes"]):
            raise ValueError("shared storage section accounting does not add up to the complete file")
        if storage["file_bytes"] != path.stat().st_size:
            raise ValueError("shared storage report does not match the completed file size")
        return {"graph_scope": "germany", "query_cities": cities, "profile": "shared",
                "profiles": list(PROFILES), "layout": layout, "path": str(path), "retained": False,
                "bytes": path.stat().st_size, "sha256": sha256(path), "native_osr_bytes": osr_bytes,
                "storage": storage}

    try:
        if args.benchmark_only:
            active_stage = "germany-verify-routing"
            completed = json.loads(args.reuse_routing_manifest.read_text())
            expected_source = {key: manifest["source"][key] for key in ("bytes", "sha256", "url")}
            if (completed.get("format_version") != 1 or completed.get("graph_scope") != "germany"
                    or completed.get("profiles") != list(PROFILES) or completed.get("source") != expected_source):
                raise ValueError("shared routing manifest does not match the country source and both profiles")
            if completed.get("native_files") != files:
                raise ValueError("shared routing files were built from a different native or policy bundle")
            if control_dir.is_symlink() or sorted(control_dir.iterdir()) != [identity]:
                raise ValueError("benchmark control directory must contain only the completed identity.aster")
            for path, key in ((shared, "routing"), (identity, "control")):
                record = completed[key]
                verify_file(path, record)
                manifest["graphs"].append(dict(record, path=str(path), query_cities=cities))
            shutil.copyfile(args.reuse_routing_manifest, results / routing_marker.name)
            manifest["reused_routing_manifest"] = str(args.reuse_routing_manifest.resolve())
            manifest["storage"] = completed["routing"]["storage"]
            (results / "germany-storage.json").write_text(json.dumps(manifest["storage"], indent=2) + "\n")
            checkpoint()
        else:
            build.mkdir()
            control_dir.mkdir()
            exported = {}
            for profile in PROFILES:
                exported[profile] = build / profile / "export"
                run(f"germany-{profile}-export", [native / "aster-osr-export", "--osr-dir", osr,
                    "--output", exported[profile], "--profile", profile])
                active_stage = f"germany-{profile}-provenance"
                metadata_path = exported[profile] / "metadata.json"
                metadata = json.loads(metadata_path.read_text())
                if metadata.get("format_version") != 1 or metadata.get("profile") != profile:
                    raise ValueError(f"{profile} export has an unexpected interchange version or profile")
                if any(not isinstance(metadata.get(key), int) or metadata[key] <= 0
                       for key in ("node_count", "arc_count", "segment_count")):
                    raise ValueError(f"countrywide {profile} export is empty or lacks routing counts")
                metadata.update(graph_scope="germany", source_pbf_sha256=manifest["source"]["sha256"],
                                source_url=manifest["source"]["url"])
                metadata_path.write_text(json.dumps(metadata, indent=2) + "\n")
            # One genuine IFC pass on the union physical topology. The native
            # adapter projects its order to both profile-state graphs; it never
            # removes directed edges or clips searches at partition boundaries.
            run("germany-shared-ifc", [native / "aster-ifc-order",
                "--profile-input", f"foot={exported['foot']}", "--profile-input", f"bike={exported['bike']}",
                "--output", orders, "--leaf-size", args.leaf_size, "--threads", args.ifc_threads])
            for profile in PROFILES:
                profile_work, order = build / profile, orders / profile
                run(f"germany-{profile}-identity-import", [aster, "import", "--input", exported[profile],
                    "--output", profile_work / "identity.aster", "--identity-order", "--partition-size", args.leaf_size])
                run(f"germany-{profile}-ifc-import", [aster, "import", "--input", exported[profile],
                    "--output", profile_work / "ifc.aster", "--order", order / "order.u32",
                    "--partitions", order / "partitions.u32"])
                save_provenance(f"germany-{profile}", exported[profile], order)
                # Both imported layouts now include these temporary arrays.
                shutil.rmtree(exported[profile])
            physical_metadata = orders / "physical" / "metadata.json"
            shutil.copyfile(physical_metadata, results / "germany-physical-ifc-metadata.json")
            for path, layout in ((shared, "ifc"), (identity, "identity")):
                run(f"germany-{layout}-pack", [aster, "pack", "--foot", build / "foot" / f"{layout}.aster",
                    "--bike", build / "bike" / f"{layout}.aster", "--output", path])
                info = run(f"germany-{layout}-info", [aster, "info", "--graph", path], json_output=True)
                active_stage = f"germany-{layout}-graph-provenance"
                manifest["graphs"].append(record_graph(path, layout, info["storage"]))
                checkpoint()
                # Release old per-profile containers as soon as their shared
                # replacement has been validated and fingerprinted.
                for profile in PROFILES:
                    (build / profile / f"{layout}.aster").unlink()
            for graph in manifest["graphs"]:
                graph["retained"] = True
            manifest["storage"] = manifest["graphs"][0]["storage"]
            (results / "germany-storage.json").write_text(json.dumps(manifest["storage"], indent=2) + "\n")
            completed = {"format_version": 1, "graph_scope": "germany", "profiles": list(PROFILES),
                         "source": {key: manifest["source"][key] for key in ("bytes", "sha256", "url")},
                         "native_files": files, "routing": manifest["graphs"][0], "control": manifest["graphs"][1]}
            # Mark complete only after both packed files were opened, validated,
            # and hashed. Interrupted imports/packs cannot publish a valid marker.
            for output in (routing_marker, results / routing_marker.name):
                write_json(output, completed)
            checkpoint()
    except Exception as error:
        manifest["failures"].append({"stage": active_stage, "error": str(error)})
        manifest["status"] = "failed"
        checkpoint()
        raise SystemExit(str(error)) from error
    finally:
        if build.exists():
            for profile in PROFILES:
                save_provenance(f"germany-{profile}", build / profile / "export", orders / profile)
            shutil.rmtree(build)

    if args.build_only:
        manifest["status"] = "succeeded"
        checkpoint()
        print("Completed one shared Germany routing file and its temporary benchmark control", flush=True)
        return

    if args.long_distance_cycling:
        shutil.copyfile(args.long_distance_cycling, results / "long-distance-cycling.json")
    for profile in profiles:
        try:
            command = [bench, "--osr-dir", osr, "--ifc-graph", shared, "--identity-graph", identity,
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
            run(f"germany-{profile}-benchmark", command)
        except Exception as error:
            manifest["failures"].append({"stage": active_stage, "error": str(error)})
            checkpoint()
    # Shared routing and native snapshots survive benchmark failures. Identity
    # is a transient experimental control, never a second production artifact.
    identity.unlink()
    control_dir.rmdir()
    for graph in manifest["graphs"]:
        if graph["layout"] == "identity":
            graph["retained"] = False
    manifest["status"] = "failed" if manifest["failures"] else "succeeded"
    checkpoint()
    if manifest["failures"]:
        raise SystemExit(f"{len(manifest['failures'])} experiment stages failed; inspect run-manifest.json and logs")


if __name__ == "__main__":
    try:
        main()
    except RunInterrupted as error:
        raise SystemExit(128 + error.signum) from None
