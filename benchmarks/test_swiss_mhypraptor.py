import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from datetime import date
import zipfile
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
                 patch.object(benchmark, "generate_station_pairs", return_value=[]), \
                 patch.object(benchmark, "experiment_settings", return_value=settings) as effective, \
                 patch.dict(os.environ, {"BENCH_SERVICE_DATE": "2026-11-30"}, clear=True):
                benchmark.prepare_inputs()
                manifest = json.loads((out / "inputs.json").read_text())
                self.assertEqual(manifest["experiment"], settings)
                self.assertEqual(manifest["geometry"]["days"], 35)
                self.assertEqual(manifest["geometry"]["candidate_meters"], 1200)
                self.assertEqual(manifest["geometry"]["max_bus_transfer_meters"], 500)
                self.assertTrue(manifest["geometry"]["prune_redundant_bus_footpaths"])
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

    def test_gentian_bus_policy_enabled_for_both_geometries(self):
        for profile in ("production", "paper-style"):
            with self.subTest(profile=profile), patch.dict(os.environ, {"BENCH_GEOMETRY": profile}):
                geometry = benchmark.benchmark_geometry()
                self.assertEqual(benchmark.gentian_bus_args(geometry), [
                    "--max-bus-transfer-meters", "500", "--prune-redundant-bus-footpaths"
                ])

    def test_cell_workload_counts_only_original_routes(self):
        detailed = {"endpoint_activation": {"active_mask": 1},
                    "original_routes": {"0": {"stop_slots": 90}, "1": {"stop_slots": 10}},
                    "compressed_routes": {"0": {"stop_slots": 1000}}}
        result = benchmark.cell_workload(detailed, [0,1])
        self.assertEqual(result["original_stop_slots"], 100)
        self.assertEqual(result["original_fraction_in_endpoint_cells"], .9)


class StationPairTests(unittest.TestCase):
    def test_seeded_corpus_has_all_distance_bands_and_unique_pairs(self):
        with tempfile.TemporaryDirectory() as temporary:
            archive = Path(temporary) / "feed.zip"
            with zipfile.ZipFile(archive, "w") as z:
                stops = ["stop_id,stop_lat,stop_lon,parent_station"]
                times = ["stop_id"]
                for i in range(150):
                    sid = str(i)
                    stops.append(f"{sid},{46+i%10*.12},{6+i//10*.25},")
                    times.append(sid)
                for i in range(20):
                    sid = f"near{i}"
                    stops.append(f"{sid},{46+i%10*.12+.005},{6+i//10*.25},")
                    times.append(sid)
                z.writestr("stops.txt", "\n".join(stops))
                z.writestr("stop_times.txt", "\n".join(times))
            a = benchmark.generate_station_pairs(archive, date(2026,12,7), count=50)
            b = benchmark.generate_station_pairs(archive, date(2026,12,7), count=50)
            self.assertEqual(a,b)
            self.assertEqual(len({tuple(sorted((p["origin"]["id"],p["destination"]["id"]))) for p in a}),50)
            for band in set(p["distance_band"] for p in a):
                self.assertEqual(sum(p["distance_band"]==band for p in a),10)
            self.assertEqual(len(set(p["distance_band"] for p in a)),5)

    def test_distance_report_uses_paired_ratios_and_counts_empty_results(self):
        pairs = [{"name":"random-0000","distance_band":"0-5 km"}]
        samples = [{"route":"random-0000","variant":v,"raptor_ms":ms,
                    "stop_events_scanned":events,"journey_count":0}
                   for v,ms,events in (("main",20,100),("mhypraptor",10,50),
                                       ("same-engine-unpartitioned",15,100))]
        row = benchmark.random_distance_report(samples,pairs,[])[0]
        self.assertEqual(row["speedup"],2)
        self.assertEqual(row["same_binary_speedup"],1.5)
        self.assertEqual(row["event_ratio"],.5)
        self.assertEqual(row["unreachable_baseline"],1)

    def test_random_outside_region_discards_partial_pair_and_continues(self):
        pairs = [{"name":f"random-{i:04d}","distance_band":"0-5 km","distance_km":2,
                  "origin":{"id":"a"},"destination":{"id":"b"}} for i in range(2)]
        def query(mode, name, request, iteration, partition_enabled=True):
            if name == pairs[0]["name"] and mode == "mhypraptor":
                raise benchmark.OutsideTransitRegion("outside")
            variant = mode if partition_enabled else "same-engine-unpartitioned"
            return [], {"route":name,"variant":variant,"raptor_ms":10,
                        "journey_count":0,"stop_events_scanned":1}
        with tempfile.TemporaryDirectory() as temporary:
            out = Path(temporary)
            (out / "station-pairs.json").write_text(json.dumps(pairs))
            with patch.object(benchmark,"OUT",out), \
                 patch.object(benchmark,"random_queries",return_value=iter((p,None) for p in pairs)), \
                 patch.object(benchmark,"query",side_effect=query), \
                 patch.dict(os.environ,{},clear=True):
                self.assertEqual(benchmark.benchmark_random_pairs(),[])
            samples=json.loads((out / "random-samples.json").read_text())
            self.assertEqual(len(samples),3)
            self.assertTrue(all(r["route"]==pairs[1]["name"] for r in samples))
            self.assertEqual(len(json.loads((out / "random-skipped.json").read_text())),1)

    def test_random_budget_exhaustion_is_failure_and_later_pairs_run(self):
        pairs = [{"name":f"random-{i:04d}","distance_band":"0-5 km","distance_km":2,
                  "origin":{"id":"a"},"destination":{"id":"b"}} for i in range(2)]
        def query(mode, name, request, iteration, partition_enabled=True):
            if name == pairs[0]["name"] and mode == "mhypraptor" and partition_enabled:
                raise benchmark.QueryBudgetExhausted("budget")
            variant = mode if partition_enabled else "same-engine-unpartitioned"
            return [], {"route":name,"variant":variant,"raptor_ms":10,
                        "journey_count":0,"stop_events_scanned":1}
        with tempfile.TemporaryDirectory() as temporary:
            out = Path(temporary)
            (out / "station-pairs.json").write_text(json.dumps(pairs))
            with patch.object(benchmark,"OUT",out), \
                 patch.object(benchmark,"random_queries",return_value=iter((p,None) for p in pairs)), \
                 patch.object(benchmark,"query",side_effect=query), \
                 patch.dict(os.environ,{},clear=True):
                errors = benchmark.benchmark_random_pairs()
            self.assertEqual(len(errors),1)
            self.assertEqual(errors[0]["kind"],"query_budget_exhausted")
            self.assertEqual(len(json.loads((out / "random-samples.json").read_text())),3)
            self.assertEqual(json.loads((out / "random-skipped.json").read_text()),[])

if __name__ == "__main__":
    unittest.main()
