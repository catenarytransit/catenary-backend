import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import swiss_mhypraptor as benchmark


class PreprocessingArtifactTests(unittest.TestCase):
    def test_current_artifacts_survive_success_failure_and_timeout(self):
        for failure in (None, RuntimeError("partitioner failed"),
                        subprocess.TimeoutExpired("mhypraptor-index", 10)):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                out = root / "results"
                out.mkdir()
                sidecar = root / "switzerland.mhypraptor.json"
                with patch.object(benchmark, "OUT", out):
                    artifacts = list(benchmark.preprocessing_artifacts(sidecar))
                    # A previous attempt produced everything. This attempt
                    # stops before layout diagnostics, which must not survive.
                    for source, target in artifacts:
                        source.write_text("stale")
                        target.write_text("stale")

                    def fake_run(*args, **kwargs):
                        for source, _ in artifacts[:-1]:
                            source.write_text(json.dumps({"attempt": "current"}))
                        if failure is not None:
                            raise failure

                    with patch.object(benchmark, "run", fake_run):
                        if failure is None:
                            benchmark.preprocess_timetable(root / "timetable.bin", sidecar)
                        else:
                            with self.assertRaises(type(failure)) as raised:
                                benchmark.preprocess_timetable(root / "timetable.bin", sidecar)
                            self.assertIs(raised.exception, failure)
                    for _, target in artifacts[:-1]:
                        self.assertEqual(json.loads(target.read_text()), {"attempt": "current"})
                    self.assertFalse(artifacts[-1][1].exists())
                    self.assertTrue((out / "mt-kahypar-vertex-partitions.json").is_file())
                    self.assertTrue((out / "mt-kahypar-partition-diagnostics.json").is_file())


class ExperimentManifestTests(unittest.TestCase):
    def test_prepared_inputs_record_and_enforce_experiment_settings(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            work, out = root / "work", root / "results"
            settings = {"partition": {"engine": "Mt-KaHyPar", "version": "1.7.1",
                                      "threads": 2, "epsilon": 0.03},
                        "partition_footpath_meters": "all", "backbone_km": 0,
                        "footpath_policy": "off"}

            def prepare_osm():
                inputs = {"osm_source": "bbbike",
                          "boundary_url": benchmark.OSM_SOURCES["bbbike"][0],
                          "pbf_url": benchmark.OSM_SOURCES["bbbike"][1]}
                for name, field in (("switzerland.osm.pbf", "pbf_sha256"),
                                    ("switzerland.checked.osm.pbf", "checked_pbf_sha256"),
                                    ("switzerland.boundary", "boundary_sha256"),
                                    ("switzerland.geojson", "boundary_geojson_sha256")):
                    path = work / name
                    path.write_text(name)
                    inputs[field] = benchmark.digest(path)
                return inputs

            def download_snapshot(atlas, path):
                path.write_text("fixed GTFS snapshot")
                return {"gtfs_sha256": benchmark.digest(path)}

            with patch.object(benchmark, "WORK", work), \
                 patch.object(benchmark, "OUT", out), \
                 patch.object(benchmark, "prepare_osm", prepare_osm), \
                 patch.object(benchmark, "download_snapshot", download_snapshot), \
                 patch.object(benchmark, "experiment_settings", return_value=settings) as effective, \
                 patch.dict(os.environ, {"BENCH_SERVICE_DATE": "2026-11-30"}, clear=True):
                benchmark.prepare_inputs()
                manifest = json.loads((out / "inputs.json").read_text())
                self.assertEqual(manifest["experiment"], settings)
                self.assertEqual(manifest["geometry"]["days"], 35)
                self.assertEqual(manifest["geometry"]["candidate_meters"], 1200)
                self.assertEqual(benchmark.prepared_inputs()[0].isoformat(), "2026-11-30")
                effective.return_value = {**settings, "partition_footpath_meters": 200}
                with self.assertRaisesRegex(ValueError, "prepared experiment settings differ"):
                    benchmark.prepared_inputs()
                self.assertEqual(benchmark.prepared_inputs(shared=True)[0].isoformat(), "2026-11-30")
                bound = json.loads((out / "inputs.json").read_text())
                self.assertEqual(bound["experiment"]["partition_footpath_meters"], 200)
                self.assertEqual(bound["shared_preparation_experiment"], settings)
                (work / "switzerland.zip").write_text("tampered")
                with self.assertRaisesRegex(ValueError, "prepared input changed"):
                    benchmark.prepared_inputs(shared=True)

    def test_cell_workload_counts_only_original_routes(self):
        detailed = {"endpoint_activation": {"active_mask": 1},
                    "original_routes": {"0": {"stop_slots": 90}, "1": {"stop_slots": 10}},
                    "compressed_routes": {"0": {"stop_slots": 1000}}}
        result = benchmark.cell_workload(detailed, [0,1])
        self.assertEqual(result["original_stop_slots"], 100)
        self.assertEqual(result["original_fraction_in_endpoint_cells"], .9)


if __name__ == "__main__":
    unittest.main()
