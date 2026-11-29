#!/usr/bin/env python3
"""Check countrywide orchestration, graph reuse, retention and failure reporting."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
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
print("running " + record["name"], flush=True)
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
    output = pathlib.Path(arg("--output"))
    output.mkdir(parents=True)
    (output / "metadata.json").write_text(json.dumps({"profile": arg("--profile")}))
    (output / "nodes.bin").write_bytes(b"whole country")
elif name == "aster-ifc-order":
    output = pathlib.Path(arg("--output"))
    output.mkdir(parents=True)
    for item in ("order.u32", "partitions.u32"):
        (output / item).write_bytes(b"whole country ordering")
    (output / "metadata.json").write_text(json.dumps({"algorithm": "actual IFC"}))
elif name == "aster":
    metadata = json.loads((pathlib.Path(arg("--input")) / "metadata.json").read_text())
    assert metadata["graph_scope"] == "germany"
    assert metadata["source_pbf_sha256"] == manifest["source"]["sha256"]
    assert metadata["source_url"] == manifest["source"]["url"]
    pathlib.Path(arg("--output")).write_text(json.dumps(metadata))
elif name == "bench":
    assert arg("--city") == "all"
    for flag in ("--osr-dir", "--ifc-graph", "--identity-graph"):
        assert pathlib.Path(arg(flag)).exists()
    temporary = pathlib.Path(arg("--identity-graph")).parent
    assert not (temporary / "export").exists() and not (temporary / "order").exists()
    for kind in ("export", "ifc"):
        assert (work / "results" / ("germany-" + arg("--profile") + "-" + kind + "-metadata.json")).is_file()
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

    def run_pipeline(self, fail=None, *extra):
        environment = dict(os.environ, ASTER_TEST_WORK=str(self.work))
        environment.pop("ASTER_TEST_FAIL_STAGE", None)
        if fail:
            environment["ASTER_TEST_FAIL_STAGE"] = fail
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
        self.assertEqual(sum(call["name"] == "aster-ifc-order" for call in calls), 2)
        self.assertEqual(sum(call["name"] == "aster-osr-export" for call in calls), 2)
        self.assertEqual(sum(call["name"] == "aster" for call in calls), 4)
        self.assertEqual(sum(call["name"] == "bench" for call in calls), 2)
        self.assertTrue(all("--bbox" not in call["args"] and "osmium" not in call["name"] for call in calls))
        for profile in ("foot", "bike"):
            west = json.loads((self.work / f"results/west-{profile}.json").read_text())
            east = json.loads((self.work / f"results/east-{profile}.json").read_text())
            self.assertEqual(west["ifc"], east["ifc"])
            self.assertEqual(west["osr"], east["osr"])
            self.assertEqual(Path(west["ifc"]), self.work / f"germany/{profile}.aster")
            self.assertTrue(Path(west["ifc"]).is_file())
            self.assertFalse(Path(west["identity"]).exists())
            self.assertFalse((self.work / f"germany/build-{profile}").exists())
            self.assertTrue((self.work / f"results/germany-{profile}-export-metadata.json").is_file())
        self.assertEqual((self.work / "germany/osr/ways.bin").read_bytes(), SOURCE)
        self.assertTrue((self.work / "results/native-osr-complete.json").is_file())
        self.assertFalse((self.work / "germany-latest.osm.pbf").exists())
        self.assertFalse(manifest["source"]["retained"])
        self.assertEqual(len(manifest["graphs"]), 4)
        self.assertTrue(all(graph["query_cities"] == ["west", "east"] for graph in manifest["graphs"]))
        self.assertIn("running germany-foot-ifc", result.stdout)

    def test_benchmark_failure_keeps_country_graphs_and_runs_other_profile(self):
        result = self.run_pipeline("germany-foot-benchmark")
        self.assertNotEqual(result.returncode, 0)
        manifest = self.manifest()
        self.assertEqual(manifest["status"], "failed")
        self.assertEqual([failure["stage"] for failure in manifest["failures"]], ["germany-foot-benchmark"])
        for profile in ("foot", "bike"):
            self.assertTrue((self.work / f"germany/{profile}.aster").is_file())
        self.assertTrue((self.work / "germany/osr/ways.bin").is_file())
        self.assertTrue((self.work / "results/east-bike.json").is_file())
        failed = next(record for record in manifest["commands"] if record["name"] == "germany-foot-benchmark")
        self.assertEqual(failed["returncode"], 42)
        self.assertIn("injected failure", (self.work / "results" / failed["log"]).read_text())

    def test_partition_failure_is_recorded_without_benchmarking_failed_profile(self):
        result = self.run_pipeline("germany-foot-ifc")
        self.assertNotEqual(result.returncode, 0)
        manifest = self.manifest()
        self.assertEqual(manifest["failures"][0]["stage"], "germany-foot-ifc")
        self.assertFalse((self.work / "germany/foot.aster").exists())
        self.assertTrue((self.work / "germany/bike.aster").is_file())
        self.assertNotIn("germany-foot-benchmark", [record["name"] for record in manifest["commands"]])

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

    def test_keep_source_preserves_original_input(self):
        result = self.run_pipeline(None, "--keep-source")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual((self.work / "germany-latest.osm.pbf").read_bytes(), SOURCE)
        self.assertTrue(self.manifest()["source"]["retained"])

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
            "germany/foot.aster", "germany/bike.aster", "germany/osr/ways.bin",
            "results/run-manifest.json", "results/west-foot.json", "results/east-bike.json", "calls.jsonl")]
        originals = {path: path.read_bytes() for path in paths}
        retry = self.run_pipeline("germany-foot-ifc")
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


if __name__ == "__main__":
    unittest.main()
