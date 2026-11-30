#!/usr/bin/env python3
"""Check countrywide orchestration, graph reuse, retention and failure reporting."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest


HERE = Path(__file__).resolve().parent
SOURCE = b"one Germany snapshot, including nodes outside every selected city bbox"
FAKE_NATIVE = '''import json, os, pathlib, sys
name = pathlib.Path(sys.argv[0]).name
args = sys.argv[1:]
def arg(key):
    return args[args.index(key) + 1]
work = pathlib.Path(os.environ["ASTER_TEST_WORK"])
manifest = json.loads((work / "results/run-manifest.json").read_text())
record = manifest["commands"][-1]
assert record["status"] == "running", "stage must be checkpointed before launching"
with (work / "calls.jsonl").open("a") as log:
    log.write(json.dumps({"stage": record["name"], "name": name, "args": args}) + "\\n")
if not (name == "aster" and args[0] == "info"):
    print("running " + record["name"], flush=True)
if record["name"] == os.environ.get("ASTER_TEST_WAIT_STAGE"):
    import time
    time.sleep(60)
if record["name"] == os.environ.get("ASTER_TEST_FAIL_STAGE"):
    print("injected failure", flush=True)
    sys.exit(42)
if name == "osr-extract":
    assert pathlib.Path(arg("-i")) == work / "germany-latest.osm.pbf"
    output = pathlib.Path(arg("-o"))
    output.mkdir(parents=True, exist_ok=True)
    (output / "ways.bin").write_bytes(pathlib.Path(arg("-i")).read_bytes())
elif name == "aster-osr-export":
    assert pathlib.Path(arg("--osr-dir")) == work / "germany/osr"
    if "--write-cycling-policy" in args:
        assert pathlib.Path(arg("--source-osm")).read_bytes()
        pathlib.Path(arg("--write-cycling-policy")).write_bytes(b"raw dismount policy")
    else:
        assert (work / "germany/osr/aster-cycling-policy.bin").is_file()
        output = pathlib.Path(arg("--output"))
        output.mkdir(parents=True)
        count = 0 if arg("--profile") == os.environ.get("ASTER_TEST_EMPTY_PROFILE") else 2
        (output / "metadata.json").write_text(json.dumps({"format_version": 1, "profile": arg("--profile"),
             "cycling_policy": True, "node_count": count, "arc_count": count, "segment_count": count}))
        (output / "nodes.bin").write_bytes(b"whole country")
elif name == "aster-ifc-order":
    inputs = [args[i + 1].split("=", 1) for i, item in enumerate(args) if item == "--profile-input"]
    assert {profile for profile, path in inputs} == {"foot", "bike"}
    assert all(pathlib.Path(path).is_dir() for profile, path in inputs)
    output = pathlib.Path(arg("--output"))
    for profile in ("foot", "bike", "physical"):
        directory = output / profile
        directory.mkdir(parents=True)
        for item in ("order.u32", "partitions.u32"):
            (directory / item).write_bytes(b"whole country ordering")
        (directory / "metadata.json").write_text(json.dumps({"algorithm": "actual IFC", "profile": profile}))
elif name == "aster":
    if args[0] == "import":
        metadata = json.loads((pathlib.Path(arg("--input")) / "metadata.json").read_text())
        assert metadata["graph_scope"] == "germany"
        assert metadata["source_pbf_sha256"] == manifest["source"]["sha256"]
        assert metadata["source_url"] == manifest["source"]["url"]
        pathlib.Path(arg("--output")).write_text(json.dumps(metadata))
    elif args[0] == "pack":
        profiles = {profile: json.loads(pathlib.Path(arg("--" + profile)).read_text()) for profile in ("foot", "bike")}
        assert all(profiles[profile]["profile"] == profile for profile in profiles)
        pathlib.Path(arg("--output")).write_text(json.dumps({"profiles": profiles}))
    elif args[0] == "info":
        graph = pathlib.Path(arg("--graph"))
        assert set(json.loads(graph.read_text())["profiles"]) == {"foot", "bike"}
        size = graph.stat().st_size
        foot = (size - 112) // 2
        bike = size - 112 - foot
        print(json.dumps({"storage": {"format_version": 2, "file_bytes": size,
              "shared_bytes": 80, "overhead_bytes": 32, "shared_sections": {"geometry": 60, "spatial": 20},
              "profiles": [{"profile": "foot", "bytes": foot, "sections": {"nodes": foot}},
                           {"profile": "bike", "bytes": bike, "sections": {"nodes": bike}}]}}))
    else:
        raise AssertionError("unexpected aster command")
elif name == "bench":
    assert arg("--city") == "all"
    for flag in ("--osr-dir", "--ifc-graph", "--identity-graph"):
        assert pathlib.Path(arg(flag)).exists()
    assert not (work / "germany/build").exists()
    assert pathlib.Path(arg("--ifc-graph")) == work / "germany/germany.aster"
    assert set(json.loads(pathlib.Path(arg("--ifc-graph")).read_text())["profiles"]) == {"foot", "bike"}
    assert (work / "results/germany-routing-complete.json").is_file()
    corpus = json.loads(pathlib.Path(arg("--cities")).read_text())
    for city in corpus["cities"]:
        output = pathlib.Path(arg("--output")) / (city["id"] + "-" + arg("--profile") + ".json")
        output.write_text(json.dumps({"city": city["id"], "osr": arg("--osr-dir"),
                                     "ifc": arg("--ifc-graph"), "identity": arg("--identity-graph")}))
else:
    raise AssertionError("unexpected executable " + name)
'''
FAKE_TIME = '''import pathlib, subprocess, sys
assert sys.argv[1:3] == ["-v", "-o"]
pathlib.Path(sys.argv[3]).write_text("fixture resource report\\n")
sys.exit(subprocess.run(sys.argv[4:]).returncode)
'''


class CountryRunTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.work = Path(temporary.name)
        self.native = self.work / "native"
        self.native.mkdir()
        for name in ("osr-extract", "aster-osr-export", "aster-ifc-order", "aster", "bench", "time"):
            path = self.native / name
            path.write_text(f"#!{sys.executable}\n" + (FAKE_TIME if name == "time" else FAKE_NATIVE))
            path.chmod(0o755)
        (self.work / "germany-latest.osm.pbf").write_bytes(SOURCE)
        self.corpus = {"source_url": "https://example.test/germany.osm.pbf", "graph_scope": "germany",
                      "cities": [{"id": "west", "name": "West", "bbox": [0, 0, 1, 1]},
                                 {"id": "east", "name": "East", "bbox": [10, 0, 11, 1]}]}
        (self.work / "selected-cities.json").write_text(json.dumps(self.corpus))

    def run_pipeline(self, fail=None, *extra, empty_profile=None):
        environment = dict(os.environ, ASTER_TEST_WORK=str(self.work))
        environment.pop("ASTER_TEST_FAIL_STAGE", None)
        environment.pop("ASTER_TEST_EMPTY_PROFILE", None)
        if fail:
            environment["ASTER_TEST_FAIL_STAGE"] = fail
        if empty_profile:
            environment["ASTER_TEST_EMPTY_PROFILE"] = empty_profile
        return subprocess.run([sys.executable, str(HERE / "run.py"), "--work-dir", str(self.work),
            "--native-dir", str(self.native), "--aster", str(self.native / "aster"),
            "--bench", str(self.native / "bench"), "--time-bin", str(self.native / "time"),
            "--fail-on-matched-mismatch", *extra], env=environment, capture_output=True, text=True)

    def manifest(self):
        return json.loads((self.work / "results/run-manifest.json").read_text())

    def test_builds_country_once_and_reuses_profile_graphs_for_all_cities(self):
        # Build/smoke outputs from earlier workflow steps are allowed in results.
        results = self.work / "results"
        (results / "smoke").mkdir(parents=True)
        (results / "environment.json").write_text("{}")
        (results / "native-build.log").write_text("native build passed")
        (results / "smoke/fixture-foot.json").write_text("{}")
        result = self.run_pipeline()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        manifest = self.manifest()
        self.assertEqual(manifest["status"], "succeeded")
        self.assertEqual(manifest["graph_scope"], "germany")
        self.assertEqual(manifest["source"]["sha256"], hashlib.sha256(SOURCE).hexdigest())
        calls = [json.loads(line) for line in (self.work / "calls.jsonl").read_text().splitlines()]
        self.assertEqual(sum(call["name"] == "osr-extract" for call in calls), 1)
        self.assertEqual(sum(call["name"] == "aster-ifc-order" for call in calls), 1)
        self.assertEqual(sum(call["name"] == "aster-osr-export" for call in calls), 3)
        self.assertEqual(sum(call["name"] == "aster" for call in calls), 8)
        self.assertEqual(sum(call["name"] == "bench" for call in calls), 2)
        self.assertTrue(all("--bbox" not in call["args"] and "osmium" not in call["name"] for call in calls))
        for profile in ("foot", "bike"):
            west = json.loads((self.work / f"results/west-{profile}.json").read_text())
            east = json.loads((self.work / f"results/east-{profile}.json").read_text())
            self.assertEqual(west["ifc"], east["ifc"])
            self.assertEqual(west["osr"], east["osr"])
            self.assertEqual(Path(west["ifc"]), self.work / "germany/germany.aster")
            self.assertTrue(Path(west["ifc"]).is_file())
            self.assertFalse(Path(west["identity"]).exists())
            self.assertFalse((self.work / "germany/build").exists())
            self.assertTrue((self.work / f"results/germany-{profile}-export-metadata.json").is_file())
        self.assertEqual((self.work / "germany/osr/ways.bin").read_bytes(), SOURCE)
        self.assertTrue((self.work / "results/native-osr-complete.json").is_file())
        self.assertFalse((self.work / "germany-latest.osm.pbf").exists())
        self.assertFalse(manifest["source"]["retained"])
        self.assertEqual(len(manifest["graphs"]), 2)
        self.assertTrue(all(graph["query_cities"] == ["west", "east"] for graph in manifest["graphs"]))
        self.assertIn("running germany-shared-ifc", result.stdout)

    def test_benchmark_failure_keeps_country_graphs_and_runs_other_profile(self):
        result = self.run_pipeline("germany-foot-benchmark")
        self.assertNotEqual(result.returncode, 0)
        manifest = self.manifest()
        self.assertEqual(manifest["status"], "failed")
        self.assertEqual([failure["stage"] for failure in manifest["failures"]], ["germany-foot-benchmark"])
        for profile in ("foot", "bike"):
            self.assertTrue((self.work / "germany/germany.aster").is_file())
            self.assertTrue((self.work / "results/germany-routing-complete.json").is_file())
        self.assertTrue((self.work / "germany/osr/ways.bin").is_file())
        self.assertTrue((self.work / "results/east-bike.json").is_file())
        failed = next(record for record in manifest["commands"] if record["name"] == "germany-foot-benchmark")
        self.assertEqual(failed["returncode"], 42)
        self.assertIn("injected failure", (self.work / "results" / failed["log"]).read_text())

    def test_shared_partition_failure_stops_before_packing_or_benchmarking(self):
        result = self.run_pipeline("germany-shared-ifc")
        self.assertNotEqual(result.returncode, 0)
        manifest = self.manifest()
        self.assertEqual(manifest["failures"][0]["stage"], "germany-shared-ifc")
        self.assertFalse((self.work / "germany/germany.aster").exists())
        self.assertFalse((self.work / "results/germany-routing-complete.json").exists())
        self.assertNotIn("germany-foot-benchmark", [record["name"] for record in manifest["commands"]])

    def test_empty_country_profile_is_rejected_before_expensive_partitioning(self):
        result = self.run_pipeline(None, "--build-only", empty_profile="bike")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("countrywide bike export is empty", result.stderr)
        self.assertNotIn("germany-shared-ifc", [item["name"] for item in self.manifest()["commands"]])
        self.assertFalse((self.work / "results/germany-routing-complete.json").exists())

    def test_extraction_failure_keeps_source_and_stops_before_profile_builds(self):
        result = self.run_pipeline("germany-extract")
        self.assertNotEqual(result.returncode, 0)
        manifest = self.manifest()
        self.assertEqual(manifest["status"], "failed")
        self.assertEqual(len(manifest["commands"]), 1)
        self.assertEqual(manifest["failures"][0]["stage"], "germany-extract")
        self.assertFalse((self.work / "results/native-osr-complete.json").exists())
        self.assertEqual((self.work / "germany-latest.osm.pbf").read_bytes(), SOURCE)
        self.assertEqual(json.loads((self.work / "results/selected-cities.json").read_text()), self.corpus)

    def test_policy_failure_keeps_source_and_cannot_publish_native_bundle(self):
        result = self.run_pipeline("germany-cycling-policy", "--extract-only")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.manifest()["failures"][0]["stage"], "germany-cycling-policy")
        self.assertEqual((self.work / "germany-latest.osm.pbf").read_bytes(), SOURCE)
        self.assertFalse((self.work / "germany/native-osr-complete.json").exists())

    def test_keep_source_preserves_original_input(self):
        result = self.run_pipeline(None, "--keep-source")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual((self.work / "germany-latest.osm.pbf").read_bytes(), SOURCE)
        self.assertTrue(self.manifest()["source"]["retained"])

    def prepare_reused_bundle(self):
        result = self.run_pipeline(None, "--extract-only")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual([record["name"] for record in self.manifest()["commands"]], ["germany-extract", "germany-cycling-policy"])
        self.assertEqual(self.manifest()["graphs"], [])
        shared = self.work / "germany"
        self.work = self.work / "profile-job"
        self.work.mkdir()
        shutil.copytree(shared, self.work / "germany")
        (self.work / "selected-cities.json").write_text(json.dumps(self.corpus))
        return self.work / "germany/native-osr-complete.json"

    def test_profile_job_reuses_verified_country_bundle_without_extracting(self):
        marker = self.prepare_reused_bundle()
        result = self.run_pipeline(None, "--profiles", "bike", "--reuse-osr-manifest", str(marker))
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        manifest = self.manifest()
        self.assertEqual(manifest["profiles"], ["bike"])
        self.assertEqual(manifest["status"], "succeeded")
        self.assertTrue((self.work / "germany/germany.aster").is_file())
        self.assertEqual(json.loads((self.work / "germany/germany.aster").read_text())["profiles"].keys(), {"foot", "bike"})
        self.assertNotIn("germany-extract", [record["name"] for record in manifest["commands"]])
        self.assertEqual(manifest["source"]["sha256"], hashlib.sha256(SOURCE).hexdigest())

    def test_reuse_rejects_corrupted_country_bundle_before_export(self):
        marker = self.prepare_reused_bundle()
        (self.work / "germany/osr/ways.bin").write_bytes(b"different country snapshot")
        result = self.run_pipeline(None, "--profiles", "foot", "--reuse-osr-manifest", str(marker))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("differs from its completed extraction manifest", result.stderr)
        self.assertEqual(self.manifest()["failures"][0]["stage"], "germany-verify-osr")
        self.assertEqual(self.manifest()["commands"], [])

    def prepare_reused_routing(self):
        result = self.run_pipeline(None, "--build-only")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.manifest()["job_stage"], "build")
        self.assertNotIn("germany-foot-benchmark", [item["name"] for item in self.manifest()["commands"]])
        self.assertTrue((self.work / "germany/benchmark-control/identity.aster").is_file())
        shared = self.work / "germany"
        self.work = self.work / "benchmark-job"
        self.work.mkdir()
        shutil.copytree(shared, self.work / "germany")
        (self.work / "selected-cities.json").write_text(json.dumps(self.corpus))
        return ("--benchmark-only", "--reuse-osr-manifest", str(self.work / "germany/native-osr-complete.json"),
                "--reuse-routing-manifest", str(self.work / "germany/germany-routing-complete.json"))

    def test_benchmark_job_verifies_shared_files_without_export_or_partition(self):
        flags = self.prepare_reused_routing()
        result = self.run_pipeline(None, *flags, "--profiles", "bike")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        manifest = self.manifest()
        self.assertEqual([item["name"] for item in manifest["commands"]], ["germany-bike-benchmark"])
        self.assertEqual(manifest["job_stage"], "benchmark")
        self.assertEqual(manifest["storage"]["file_bytes"], (self.work / "germany/germany.aster").stat().st_size)
        self.assertTrue((self.work / "germany/germany.aster").is_file())
        self.assertFalse((self.work / "germany/benchmark-control").exists())

    def test_corrupt_shared_file_is_rejected_before_benchmark(self):
        flags = self.prepare_reused_routing()
        (self.work / "germany/germany.aster").write_bytes(b"incorrect shared graph")
        result = self.run_pipeline(None, *flags)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("routing file differs from its completed manifest", result.stderr)
        self.assertEqual(self.manifest()["commands"], [])
        self.assertEqual(self.manifest()["failures"][0]["stage"], "germany-verify-routing")

    def test_control_from_another_build_is_rejected_before_benchmark(self):
        flags = self.prepare_reused_routing()
        (self.work / "germany/benchmark-control/identity.aster").write_bytes(b"wrong control")
        result = self.run_pipeline(None, *flags)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("routing file differs from its completed manifest", result.stderr)
        self.assertEqual(self.manifest()["commands"], [])

    def test_graph_reuse_requires_the_same_raw_cycling_policy(self):
        flags = self.prepare_reused_routing()
        policy = self.work / "germany/osr/aster-cycling-policy.bin"
        policy.write_bytes(b"another policy extraction from the same PBF")
        marker = self.work / "germany/native-osr-complete.json"
        native = json.loads(marker.read_text())
        for item in native["native_osr"]["files"]:
            if item["path"] == policy.name:
                item.update(bytes=policy.stat().st_size, sha256=hashlib.sha256(policy.read_bytes()).hexdigest())
        marker.write_text(json.dumps(native))
        result = self.run_pipeline(None, *flags)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("different native or policy bundle", result.stderr)
        self.assertEqual(self.manifest()["commands"], [])

    def test_incomplete_pack_cannot_publish_a_completion_marker(self):
        result = self.run_pipeline("germany-identity-pack", "--build-only")
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue((self.work / "germany/germany.aster").is_file())
        self.assertFalse((self.work / "germany/germany-routing-complete.json").exists())
        self.assertFalse((self.work / "results/germany-routing-complete.json").exists())
        self.assertTrue(all(not graph["retained"] for graph in self.manifest()["graphs"]))

    def test_long_cycling_uses_country_graph_and_separate_measurement_budget(self):
        long_corpus = self.work / "long.json"
        long_corpus.write_text('{"format_version": 1}')
        result = self.run_pipeline(None, "--long-distance-cycling", str(long_corpus),
                                   "--long-distance-repetitions", "5", "--long-distance-warmups", "1",
                                   "--fail-on-coordinate-mismatch")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        commands = {item["name"]: item["command"] for item in self.manifest()["commands"]}
        foot, bike = commands["germany-foot-benchmark"], commands["germany-bike-benchmark"]
        self.assertNotIn("--long-distance-cycling", foot)
        self.assertEqual(bike[bike.index("--long-distance-cycling") + 1], str(long_corpus))
        self.assertEqual(bike[bike.index("--long-distance-repetitions") + 1], "5")
        self.assertEqual(bike[bike.index("--ifc-graph") + 1], str(self.work / "germany/germany.aster"))
        self.assertIn("--fail-on-coordinate-mismatch", bike)
        self.assertEqual((self.work / "results/long-distance-cycling.json").read_bytes(), long_corpus.read_bytes())

    def test_cancellation_checkpoints_interrupted_stage_and_stops_native_child(self):
        command = [sys.executable, str(HERE / "run.py"), "--work-dir", str(self.work),
                   "--native-dir", str(self.native), "--aster", str(self.native / "aster"),
                   "--bench", str(self.native / "bench"), "--time-bin", str(self.native / "time")]
        environment = dict(os.environ, ASTER_TEST_WORK=str(self.work), ASTER_TEST_WAIT_STAGE="germany-shared-ifc")
        process = subprocess.Popen(command, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        self.addCleanup(lambda: process.kill() if process.poll() is None else None)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            path = self.work / "results/run-manifest.json"
            if path.is_file():
                manifest = json.loads(path.read_text())
                if manifest["commands"] and manifest["commands"][-1]["name"] == "germany-shared-ifc":
                    break
            time.sleep(0.02)
        else:
            self.fail("native IFC fixture did not start")
        process.send_signal(signal.SIGTERM)
        stdout, stderr = process.communicate(timeout=10)
        self.assertEqual(process.returncode, 143, stdout + stderr)
        self.assertEqual(self.manifest()["status"], "interrupted")
        self.assertEqual(self.manifest()["commands"][-1]["status"], "interrupted")
        self.assertFalse((self.work / "germany/germany.aster").exists())

    def test_rejects_each_kind_of_previous_output_without_modifying_it(self):
        for relative in ("germany/foot.aster", "results/run-manifest.json", "results/west-foot.json",
                         "results/west-bike.json", "results/foot-benchmark-status.json"):
            with self.subTest(previous=relative):
                existing = self.work / relative
                existing.parent.mkdir(parents=True, exist_ok=True)
                existing.write_bytes(b"previous result")
                result = self.run_pipeline("germany-extract")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("use a fresh --work-dir", result.stderr)
                self.assertEqual(existing.read_bytes(), b"previous result")
                self.assertFalse((self.work / "calls.jsonl").exists())
                self.assertEqual((self.work / "germany-latest.osm.pbf").read_bytes(), SOURCE)
                existing.unlink()

    def test_failed_retry_cannot_reuse_or_overwrite_retained_graphs_and_results(self):
        initial = self.run_pipeline(None, "--keep-source")
        self.assertEqual(initial.returncode, 0, initial.stdout + initial.stderr)
        paths = [self.work / relative for relative in (
            "germany/germany.aster", "germany/osr/ways.bin",
            "results/run-manifest.json", "results/west-foot.json", "results/east-bike.json", "calls.jsonl")]
        originals = {path: path.read_bytes() for path in paths}
        retry = self.run_pipeline("germany-shared-ifc")
        self.assertNotEqual(retry.returncode, 0)
        self.assertIn("use a fresh --work-dir", retry.stderr)
        self.assertEqual({path: path.read_bytes() for path in paths}, originals)
        self.assertEqual(self.manifest()["status"], "succeeded")

    def test_prepare_selects_queries_without_creating_an_extraction_plan(self):
        config = self.work / "corpus.json"
        config.write_text(json.dumps(self.corpus))
        selected = self.work / "selected"
        subprocess.run([sys.executable, str(HERE / "prepare.py"), "--config", str(config),
                        "--work-dir", str(selected), "--cities", "east"], check=True, capture_output=True)
        output = json.loads((selected / "selected-cities.json").read_text())
        self.assertEqual([city["id"] for city in output["cities"]], ["east"])
        self.assertEqual(output["graph_scope"], "germany")
        self.assertEqual(output["bbox_role"], "query_metadata_only")
        self.assertFalse((selected / "extracts.json").exists())
        self.assertFalse((selected / "data").exists())


class SummaryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.results = Path(temporary.name)

    def report(self, workload, status="succeeded"):
        city = {"id": workload, "name": workload, "landmarks": [{"name": "A"}, {"name": "B"}]}
        meta = {"city": city, "profile": "bike", "workload": workload, "status": status,
                "planned_observations": 2, "completed_observations": 1,
                "matched_mismatched_measurements": 0, "coordinate_mismatched_measurements": 0,
                "graphs": {"aster_nodes": 10, "aster_arcs": 20, "aster_ifc_partitions": 3,
                           "aster_ifc_file_bytes": 1000},
                "first_open_ms": {"osr_ffi": 1, "aster_ifc": 2}}
        measurements = [{"engine": engine, "outcomes": [{"found": True, "cost": 100}],
                         "agrees_with_osr": True, "all_reachable": True, "samples_us": [10, 20, 30],
                         "p50_us": 20, "p95_us": 30, "speedup_vs_osr_p50": None,
                         "route_distances_m": [60000], "search_stats": None}
                        for engine in ("osr_ffi", "aster_identity_dijkstra", "aster_ifc_dijkstra")]
        observation = {"suite": "matched", "query": {"id": "a-b", "origin": 0, "destinations": [1],
                       "shape": "point_to_point", "beeline_distances_m": [55000]}, "measurements": measurements,
                       "distance_verification": {"passed": True} if workload == "long_distance" else None}
        return {"metadata": meta, "observations": [observation]}

    def summarize(self, *extra):
        return subprocess.run([sys.executable, str(HERE / "summarize.py"), str(self.results), *extra],
                              capture_output=True, text=True)

    def test_recursive_summary_keeps_workloads_separate_and_excludes_fixture_results(self):
        bike = self.results / "bike"
        (bike / "smoke").mkdir(parents=True)
        for workload in ("local", "long_distance"):
            (bike / f"{workload}-bike.json").write_text(json.dumps(self.report(workload)))
        (bike / "smoke/fixture-bike.json").write_text(json.dumps(self.report("fixture")))
        (bike / "run-manifest.json").write_text(json.dumps({
            "graph_scope": "germany", "profiles": ["bike"], "status": "succeeded",
            "graphs": [{"profile": "bike", "layout": "ifc", "retained": True, "bytes": 1000, "sha256": "abc"}],
            "native_osr": {"bytes": 500}}))
        result = self.summarize("--recursive")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("| local | bike | matched |", result.stdout)
        self.assertIn("| long_distance | bike | matched |", result.stdout)
        self.assertIn("| a-b | matched | 55.00 | 60.00 | passed |", result.stdout)
        self.assertIn("`bike.aster`", result.stdout)
        self.assertNotIn("`foot.aster`", result.stdout)
        self.assertNotIn("fixture", (self.results / "queries.csv").read_text())

    def test_partial_query_checkpoint_is_reported_as_unfinished(self):
        (self.results / "long-bike.json").write_text(json.dumps(self.report("long_distance", "running")))
        result = self.summarize()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("unfinished benchmark: 1 / 2 observations saved", result.stdout)

    def test_refuses_to_pool_different_country_snapshots(self):
        for profile, digest in (("foot", "aaa"), ("bike", "bbb")):
            directory = self.results / profile
            directory.mkdir()
            (directory / "run-manifest.json").write_text(json.dumps({"source": {"sha256": digest}}))
        result = self.summarize("--recursive")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("different Germany snapshots", result.stderr)

    def test_retry_uses_latest_profile_results_without_pooling_stale_success(self):
        for attempt in (1, 2):
            directory = self.results / f"aster-germany-results-123-{attempt}-bike"
            directory.mkdir()
            (directory / "bike.json").write_text(json.dumps(self.report(
                "local" if attempt == 1 else "long_distance", "running")))
        result = self.summarize("--recursive")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("| local | bike | matched |", result.stdout)
        self.assertIn("| long_distance | bike | matched |", result.stdout)

    def test_profile_setup_failure_is_visible_without_a_pipeline_manifest(self):
        directory = self.results / "aster-germany-results-123-1-bike"
        directory.mkdir()
        (directory / "bench-build.log").write_text("compiler failed")
        result = self.summarize("--recursive")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("`bike-setup`", result.stdout)
        self.assertIn("job did not reach the country pipeline", result.stdout)

    def shared_graph(self, digest="shared"):
        return {"profile": "shared", "profiles": ["foot", "bike"], "layout": "ifc", "retained": True,
                "bytes": 1000, "sha256": digest,
                "storage": {"format_version": 2, "file_bytes": 1000, "shared_bytes": 500, "overhead_bytes": 50,
                            "shared_sections": {"geometry": 400, "spatial": 100},
                            "profiles": [{"profile": "foot", "bytes": 200, "sections": {"nodes": 200}},
                                         {"profile": "bike", "bytes": 250, "sections": {"nodes": 250}}]}}

    def test_shared_file_is_counted_once_across_build_and_both_profile_jobs(self):
        for role in ("build", "foot", "bike"):
            directory = self.results / f"aster-germany-results-123-1-{role}"
            directory.mkdir()
            (directory / "run-manifest.json").write_text(json.dumps({
                "graph_scope": "germany", "status": "succeeded", "job_stage": "build" if role == "build" else "benchmark",
                "profiles": ["foot", "bike"] if role == "build" else [role],
                "graphs": [self.shared_graph()], "native_osr": {"bytes": 500}}))
            if role != "build":
                document = self.report("local")
                document["metadata"]["profile"] = role
                (directory / f"local-{role}.json").write_text(json.dumps(document))
        result = self.summarize("--recursive")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.count("| `germany.aster` | 1000 |"), 1)
        self.assertIn("| nodes | — | 200 | 250 |", result.stdout)
        self.assertIn("**2.000×**", result.stdout)
        self.assertIn("Profile tables MiB", result.stdout)
        self.assertNotIn("`foot.aster`", result.stdout)
        self.assertNotIn("`bike.aster`", result.stdout)

    def test_retry_selects_latest_build_artifact(self):
        for attempt in (1, 2):
            directory = self.results / f"aster-germany-results-123-{attempt}-build"
            directory.mkdir()
            (directory / "run-manifest.json").write_text(json.dumps({
                "graph_scope": "germany", "status": "succeeded", "job_stage": "build",
                "graphs": [self.shared_graph(f"graph-{attempt}")]}))
        result = self.summarize("--recursive")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("graph-2", result.stdout)
        self.assertNotIn("graph-1", result.stdout)
        self.assertIn("query measurements are produced by the dependent profile jobs", result.stdout)

    def test_refuses_different_shared_graphs_even_with_the_same_source(self):
        for role in ("foot", "bike"):
            directory = self.results / role
            directory.mkdir()
            (directory / "run-manifest.json").write_text(json.dumps({
                "source": {"sha256": "same-PBF"}, "graphs": [self.shared_graph(role)]}))
        result = self.summarize("--recursive")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("different shared routing snapshots", result.stderr)


if __name__ == "__main__":
    unittest.main()
