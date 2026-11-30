#!/usr/bin/env python3
import copy
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parent


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


run = load("run")
prepare = load("prepare")
instrument_main = load("instrument_main")


def observations():
    rows = []
    for name, rss, seconds in [("main-osr", 100_000, 10), ("candidate-osr", 70_000, 11),
                               ("candidate-avens", 60_000, 6)]:
        for repetition in range(3):
            rows.append({"variant": name, "repetition": repetition, "measured": repetition > 0,
                         "exit_code": 0, "wall_seconds": seconds,
                         "maximum_resident_set_kib": rss,
                         "sampled_peak_kib": {"RssAnon": rss // 2, "RssFile": rss // 3},
                         "scratch_peak_bytes_sampled": 100, "scratch_remaining_bytes": 0,
                         "report": {"schema_version": 1, "scope": "gentian-footpath-stage",
                                    "backend": name, "timetable_version": 6,
                                    "complete": True, "stops": 2, "footpaths": 1,
                                    "direct_edges": 1, "direct_edges_sha256": "ef" * 32,
                                    "direct_edges_hash_format": run.DIRECT_HASH_FORMAT,
                                    "source_stops_sha256": "00" * 32,
                                    "footpaths_sha256": "ab" * 32, "footpaths_hash_format": run.HASH_FORMAT,
                                    "output_bytes": 1024}})
    return rows


class ComparisonTests(unittest.TestCase):
    def test_correctness_precedes_memory_and_time_improvement(self):
        rows = observations()
        metrics, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertEqual(failures, [])
        self.assertEqual(metrics["candidate-avens"]["rss_ratio_to_main"], .6)
        rows[-1]["report"]["footpaths_sha256"] = "cd" * 32
        _, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertTrue(any("differs from main" in failure for failure in failures))

    def test_fast_empty_or_missing_results_cannot_pass(self):
        for modification in [lambda row: row.pop("report"),
                             lambda row: row["report"].update(footpaths=0),
                             lambda row: row["report"].update(stops=1)]:
            rows = observations()
            modification(rows[-1])
            _, failures = run.compare(rows, 2, 1.05, 1.25)
            self.assertTrue(failures)

    def test_oom_and_scratch_leak_fail_even_if_report_says_complete(self):
        rows = observations()
        rows[-1]["cgroup"] = {"memory.events": {"oom_kill": 1}}
        rows[-1]["scratch_remaining_bytes"] = 12
        _, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertTrue(any("OOM" in failure for failure in failures))
        self.assertTrue(any("scratch" in failure for failure in failures))

    def test_regression_limits_apply_to_measured_medians(self):
        rows = observations()
        for row in rows:
            if row["variant"] == "candidate-avens" and row["measured"]:
                row["maximum_resident_set_kib"] = 110_000
                row["wall_seconds"] = 13
        _, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertTrue(any("RSS ratio" in failure for failure in failures))
        self.assertTrue(any("time ratio" in failure for failure in failures))

    def test_missing_baseline_never_produces_a_speedup_claim(self):
        rows = [row for row in observations() if row["variant"] != "main-osr"]
        metrics, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertTrue(any("no successful main" in failure for failure in failures))
        self.assertNotIn("rss_ratio_to_main", metrics["candidate-avens"])

    def test_warmup_failure_is_retained_and_fails(self):
        rows = observations()
        rows[0]["exit_code"] = -9
        _, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertTrue(any("repetition 0" in failure for failure in failures))

    def test_wrong_backend_and_wire_change_fail(self):
        rows = observations()
        rows[-1]["report"]["backend"] = "candidate-osr"
        rows[-1]["report"]["timetable_version"] = 7
        _, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertTrue(any("backend" in failure for failure in failures))
        self.assertTrue(any("wire version" in failure for failure in failures))

    def test_closed_parity_cannot_hide_direct_edge_regression(self):
        rows = observations()
        rows[-1]["report"]["direct_edges_sha256"] = "12" * 32
        _, failures = run.compare(rows, 2, 1.05, 1.25)
        self.assertTrue(any("before closure differ" in failure for failure in failures))
        self.assertFalse(any("closure differs" in failure for failure in failures))


class InstrumentationTests(unittest.TestCase):
    def test_preserves_original_algorithms_and_fails_if_reapplied(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            path = repo / "src/gentian"
            path.mkdir(parents=True)
            main = "use anyhow::Result;\nfn main() -> Result<()> {\n    Ok(())\n}\n"
            compile_rs = "fn add_footpaths() { /* original algorithm */ }\n"
            footpaths = "pub fn compute() {}\npub fn bounded_closure() {}\n"
            (path / "main.rs").write_text(main)
            (path / "compile.rs").write_text(compile_rs)
            (path / "footpaths.rs").write_text(footpaths)
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
            subprocess.run(["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                            "commit", "-qm", "fixture"], check=True)
            result = instrument_main.instrument(repo, ROOT / "baseline.rs")
            self.assertFalse(result["algorithm_modified"])
            self.assertEqual((path / "footpaths.rs").read_text(), footpaths)
            self.assertTrue((path / "compile.rs").read_text().startswith(compile_rs))
            self.assertIn('if std::env::args_os()', (path / "main.rs").read_text())
            with self.assertRaises(ValueError):
                instrument_main.instrument(repo, ROOT / "baseline.rs")

    def test_unrecognized_main_is_not_silently_patched(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "src/gentian"
            path.mkdir(parents=True)
            for name in ("main.rs", "compile.rs", "footpaths.rs"):
                (path / name).write_text("changed upstream source\n")
            with self.assertRaises(ValueError):
                instrument_main.instrument(Path(directory), ROOT / "baseline.rs")


class PreparationTests(unittest.TestCase):
    def test_extraction_explicitly_enables_and_checks_platform_data(self):
        command = prepare.extraction_command(Path("extractor"), Path("source.pbf"), Path("osr"))
        self.assertIn("--with_platforms=true", command)
        self.assertNotIn("-p", command)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            with self.assertRaisesRegex(ValueError, "platform matching"):
                prepare.verify_platform_files(path)
            for name in prepare.PLATFORM_FILES:
                (path / name).touch()
            prepare.verify_platform_files(path)

    def test_real_stops_are_filtered_sorted_and_deterministically_sampled(self):
        with tempfile.TemporaryDirectory() as directory:
            xml = Path(directory) / "stops.osm"
            xml.write_text('''<osm>
              <node id="9" lat="52" lon="13"><tag k="highway" v="bus_stop"/><tag k="name" v="Bus"/></node>
              <node id="4" lat="52" lon="13"><tag k="public_transport" v="platform"/><tag k="local_ref" v="A"/></node>
              <node id="2" lat="52" lon="13"><tag k="railway" v="station"/><tag k="route_ref" v="1; 2"/></node>
              <node id="1" lat="52" lon="13"><tag k="highway" v="crossing"/></node>
            </osm>''')
            stops, total = prepare.extract_stops(xml, 2)
            self.assertEqual(total, 3)
            self.assertEqual([stop["osm_node_id"] for stop in stops], [2, 4])
            self.assertEqual(stops[0]["route_names"], ["1", "2"])
            self.assertEqual(stops[1]["platform_code"], "A")

    def test_nonfinite_source_coordinates_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            xml = Path(directory) / "stops.osm"
            xml.write_text('<osm><node id="2" lat="NaN" lon="13"><tag k="highway" v="bus_stop"/></node></osm>')
            with self.assertRaises(ValueError):
                prepare.extract_stops(xml, 0)


@unittest.skipUnless(sys.platform == "linux", "Linux RSS accounting")
class ProcessMeasurementTests(unittest.TestCase):
    def test_real_allocation_peak_and_exit_code_are_measured(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            result = run.measured_process(
                [sys.executable, "-c", "import time; data=bytearray(24*1024*1024); time.sleep(.15)"],
                path / "child.log", path / "scratch", 5, .02)
            self.assertEqual(result["exit_code"], 0)
            self.assertGreater(result["maximum_resident_set_kib"], 24 * 1024)
            self.assertGreater(result["sampled_peak_kib"].get("RssAnon", 0), 24 * 1024)
            self.assertGreater(result["wall_seconds"], .1)

    def test_timeout_is_a_failure_with_a_preserved_measurement(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            result = run.measured_process([sys.executable, "-c", "import time; time.sleep(20)"],
                                          path / "child.log", path, .1, .02)
            self.assertTrue(result["timed_out"])
            self.assertEqual(result["exit_code"], -9)
            self.assertLess(result["wall_seconds"], 2)

    def test_requested_hard_limit_cannot_silently_fall_back(self):
        with self.assertRaises(ValueError):
            run.Cgroup(None, 64, "test")
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(RuntimeError):
                run.Cgroup(Path(directory), 64, "test")


if __name__ == "__main__":
    unittest.main()
