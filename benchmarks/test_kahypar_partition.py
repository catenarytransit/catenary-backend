import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import mtkahypar

from kahypar_partition import (LIMIT, choose_partition, diagnostics_path, native_hypergraph,
                              partition, partition_metrics, partition_quality,
                              partition_settings, validate_graph, weighted_cut)


class PartitionTests(unittest.TestCase):
    @staticmethod
    def footpath_graph():
        # Footpaths 0->1 and 1->0 are distinct vertices; so are 0->2 and
        # 2->0 even though their endpoint stops have identical route incidence.
        return {"node_weights": [100]*4 + [0]*4, "route_count": 4,
                "edges": [([0,1,4,5,6,7], 7), ([2,3,4,5], 11), ([0,1,6,7], 100)],
                "stop_routes": [[0,1], [2,3], [0,1]],
                "transfer_pairs": [(0,1), (0,2)],
                "footpath_vertices": [(0,1), (1,0), (0,2), (2,0)],
                "stop_hyperedges": [0,1,2]}

    def test_recursive_bisection_publishes_only_flat_leaf_assignment(self):
        from kahypar_partition import canonical_assignment_sha, recursive_balance_bound
        graph = {"node_weights": [10]*8, "edges": [], "route_count": 8,
                 "stop_routes": [[r] for r in range(8)], "transfer_pairs": []}
        levels = [[0]*4+[1]*4, [0,0,1,1,2,2,3,3]]
        report = {}
        with patch("kahypar_partition.partition", return_value=levels):
            result = choose_partition(graph, (2,2), diagnostics=report)
        self.assertEqual(result, [levels[-1]])
        self.assertEqual(report["final_cells"], 4)
        self.assertEqual(report["partition_method"], "recursive")
        self.assertEqual(report["selected"]["intermediate_level_weights"], [[40,40]])
        self.assertEqual(canonical_assignment_sha([0,0,1]),canonical_assignment_sha([3,3,2]))
        self.assertEqual(recursive_balance_bound(80, (2,2), 0.5),45)

    def test_weighted_communities_and_nested_levels(self):
        # Two strong local communities joined by one cheap cut.
        graph = {"node_weights": [1]*8, "edges": [
            ([0,1,2,3],100), ([4,5,6,7],100), ([3,4],1),
            ([0,1],10), ([2,3],10), ([4,5],10), ([6,7],10),
        ]}
        first, second = partition(graph, (2,2))
        self.assertEqual(len(set(first)),2)
        self.assertEqual(len(set(second)),4)
        self.assertEqual(len(set(first[:4])),1)
        self.assertEqual(len(set(first[4:])),1)
        self.assertNotEqual(first[0],first[4])
        for child in set(second):
            self.assertEqual(len({first[i] for i,c in enumerate(second) if c==child}),1)

    def test_disconnected_nodes(self):
        self.assertEqual(len(set(partition({"node_weights":[1]*8,"edges":[]},(2,2))[-1])),4)

    def test_partition_quality_prefers_local_endpoint_cells(self):
        graph = {"node_weights":[10]*4, "route_count":4,
                 "stop_routes":[[0,1],[2,3]], "transfer_pairs":[]}
        local=partition_quality(graph,[0,0,1,1])
        scattered=partition_quality(graph,[0,1,0,1])
        self.assertLess(local["score"],scattered["score"])
        self.assertEqual(local["boundary_memberships"],0)
        self.assertEqual(scattered["boundary_memberships"],4)

    def test_station_and_walk_catchments_reveal_endpoint_saturation(self):
        graph = {"node_weights": [10]*4, "route_count": 4,
                 "stop_routes": [[0], [1], [2], [3]],
                 "station_groups": [[0,1], [2,3]],
                 "transfer_pairs": []}
        local = partition_quality(graph, [0,0,1,1])
        scattered = partition_quality(graph, [0,1,0,1])
        self.assertEqual(local["expected_active_mass"], scattered["expected_active_mass"])
        self.assertLess(local["expected_access_active_mass"], scattered["expected_access_active_mass"])
        self.assertEqual(scattered["saturated_access_stops"], 4)
        graph["transfer_pairs"] = [(0,2)]
        walking = partition_quality(graph, [0,0,1,1])
        self.assertGreater(walking["expected_access_active_mass"], local["expected_access_active_mass"])

    def test_ignored_partition_footpaths_still_report_full_boundary(self):
        graph = {"node_weights":[10,10], "route_count":2,
                 "stop_routes":[[0],[1]], "transfer_pairs":[(0,1)],
                 "partition_transfer_pairs":[]}
        cells=[0,1]
        self.assertEqual(partition_quality(graph,cells,selected_only=True)["boundary_memberships"],0)
        self.assertEqual(partition_quality(graph,cells)["boundary_memberships"],2)

    def test_choose_partition_reports_quality_of_selected_final_level(self):
        # The chooser stores a list of levels. Its final diagnostic must pass
        # the last assignment vector, not that nested list, to the scorer.
        graph = {"node_weights": [10]*4, "route_count": 4,
                 "edges": [([0,1], 7), ([2,3], 11)],
                 "stop_routes": [[0,1], [2,3]], "transfer_pairs": []}
        local = [[0,0,1,1]]
        scattered = [[0,1,0,1]]
        output = io.StringIO()
        report = {}
        with patch("kahypar_partition.partition",
                   side_effect=[scattered, local, scattered]) as run_partition, \
                contextlib.redirect_stdout(output):
            result = choose_partition(graph, (2,), diagnostics=report)
        self.assertEqual(result, local)
        self.assertEqual([call.kwargs["seed"] for call in run_partition.call_args_list],
                         [42, 73, 101])
        self.assertEqual(report["selected_seed"], 73)
        self.assertEqual(report["selected"]["weighted_cut"], 0)
        selected_line = output.getvalue().splitlines()[-1]
        self.assertTrue(selected_line.startswith("Mt-KaHyPar selected seed="))
        self.assertIn(f"full_transfer_quality={partition_quality(graph, local[-1])}",
                      selected_line)

    def test_cli_writes_flat_eight_cell_partition(self):
        # Exercise the actual entry point and Mt-KaHyPar, including diagnostics
        # and JSON serialization, before an expensive Swiss preprocessing run.
        graph = {"node_weights": [100]*16 + [0,0], "route_count": 16,
                 "edges": [([2*c, 2*c+1] + ([16,17] if c < 2 else []), 100)
                           for c in range(8)],
                 "stop_routes": [[2*c, 2*c+1] for c in range(8)],
                 "transfer_pairs": [(0,1)], "footpath_vertices": [(0,1), (1,0)],
                 "stop_hyperedges": list(range(8))}
        with tempfile.TemporaryDirectory() as temporary:
            input_path = Path(temporary) / "graph.json"
            output_path = Path(temporary) / "switzerland.mhypraptor.vertex-partitions.json"
            input_path.write_text(json.dumps(graph))
            env = dict(os.environ, MHYPRAPTOR_PARTITION_FACTORS="8",
                       MHYPRAPTOR_PARTITION_THREADS="2",
                       MHYPRAPTOR_PARTITION_EPSILON="0.03",
                       MHYPRAPTOR_PARTITION_PRESET="deterministic")
            completed = subprocess.run(
                [sys.executable, str(Path(__file__).with_name("kahypar_partition.py")),
                 str(input_path), str(output_path)],
                env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(completed.returncode, 0,
                             msg=completed.stdout + completed.stderr)
            levels = json.loads(output_path.read_text())
            report_path = Path(temporary) / "switzerland.mhypraptor.partition-diagnostics.json"
            report = json.loads(report_path.read_text())
        self.assertEqual(len(levels), 1)
        self.assertEqual(len(levels[0]), len(graph["node_weights"]))
        self.assertEqual(set(levels[0]), set(range(8)))
        for c in range(8):
            self.assertEqual(levels[0][2*c], levels[0][2*c+1])
        self.assertIn("Mt-KaHyPar selected seed=", completed.stdout)
        self.assertEqual(report["engine"], "Mt-KaHyPar")
        self.assertEqual(report["version"], "1.7.1")
        self.assertEqual(report["preset"], "deterministic")
        self.assertEqual(report["objective"], "CUT")
        self.assertEqual(report["epsilon"], 0.03)
        self.assertEqual(report["seeds"], [42, 73, 101])
        self.assertEqual(len(report["candidates"]), 3)
        self.assertEqual(report["zero_weight_vertices"], 2)
        self.assertEqual(report["selected"]["weighted_cut"], 100)
        self.assertEqual(report["selected"]["cut_stops"], 1)
        self.assertEqual(report["selected"]["cell_weights"], [200]*8)

    def test_native_hypergraph_retains_zero_weight_directed_footpaths(self):
        graph = self.footpath_graph()
        validate_graph(graph)
        context, native = native_hypergraph(graph["node_weights"], graph["edges"],
                                            2, 42, partition_settings())
        self.assertEqual(context.objective, mtkahypar.Objective.CUT)
        self.assertEqual(native.num_nodes(), 8)
        self.assertEqual(native.total_weight(), 400)
        self.assertEqual([native.node_weight(n) for n in range(8)], graph["node_weights"])
        self.assertEqual([sorted(native.pins(e)) for e in range(3)],
                         [pins for pins, _ in graph["edges"]])
        result = native.partition(context)
        cells = [result.block_id(n) for n in range(8)]
        self.assertEqual(result.cut(), weighted_cut(graph["edges"], cells))
        self.assertEqual(result.cut(), 7)
        self.assertEqual([result.block_weight(c) for c in range(2)], [200,200])
        metrics = partition_metrics(graph, cells, 2, 0.03)
        self.assertEqual(metrics["cut_stops"], 1)

    def test_cut_objective_counts_a_multicell_hyperedge_once(self):
        # A net spanning three cells has cut=7 and km1=14. Checking only
        # two-cell examples would not catch accidental KM1 optimization.
        settings = partition_settings()
        context, native = native_hypergraph([10,10,10,0], [([0,1,2,3],7)],
                                            3, 42, settings)
        result = native.create_partitioned_hypergraph(context, 3, [0,1,2,0])
        self.assertEqual(context.objective, mtkahypar.Objective.CUT)
        self.assertEqual(result.cut(), 7)
        self.assertEqual(result.km1(), 14)

    def test_cut_stop_count_survives_parallel_hyperedge_compaction(self):
        graph = {"node_weights": [10,10], "edges": [([0,1],7)],
                 "stop_hyperedges": [0,0,None]}
        metrics = partition_metrics(graph, [0,1], 2, 0.03)
        self.assertEqual(metrics["weighted_cut"], 7)
        self.assertEqual(metrics["cut_hyperedges"], 1)
        self.assertEqual(metrics["cut_stops"], 2)

    def test_candidate_selection_prefers_actual_boundary_burden(self):
        graph = {"node_weights": [10]*4, "route_count": 4,
                 "edges": [([0,1],7), ([2,3],11)],
                 "stop_routes": [[0,2], [1,3]], "transfer_pairs": []}
        low_cut, low_proxy = [[0,0,1,1]], [[0,1,0,1]]
        self.assertGreater(partition_quality(graph, low_cut[-1])["boundary_memberships"],
                           partition_quality(graph, low_proxy[-1])["boundary_memberships"])
        with patch("kahypar_partition.partition", side_effect=[low_proxy, low_cut, low_proxy]):
            self.assertEqual(choose_partition(graph, (2,)), low_proxy)

    def test_rejects_invalid_candidate_and_keeps_valid_candidate(self):
        graph = {"node_weights": [100]*16 + [0], "route_count": 16,
                 "edges": [], "stop_routes": [[r] for r in range(16)], "transfer_pairs": []}
        good = [[r//2 for r in range(16)] + [0]]
        unbalanced = [[0]*9 + list(range(1,8)) + [0]]
        footpath_only = [[r%7 for r in range(16)] + [7]]
        report = {}
        with patch("kahypar_partition.partition", side_effect=[unbalanced, good, footpath_only]):
            self.assertEqual(choose_partition(graph, (8,), diagnostics=report), good)
        self.assertEqual([c["valid"] for c in report["candidates"]], [False,True,False])
        self.assertEqual(report["selected_seed"], 73)
        self.assertIn("balance bound", report["candidates"][0]["error"])
        self.assertIn("without positive transit weight", report["candidates"][2]["error"])

    def test_balance_guard_rejects_logged_pathological_cells(self):
        weights = [5138866,7970137,10549862,10676946,762046,10857996,7330466,14400]
        with self.assertRaisesRegex(ValueError, "balance bound"):
            partition_metrics({"node_weights": weights, "edges": []}, list(range(8)), 8, 0.03)

    def test_infeasible_heavy_route_is_rejected_before_native_partitioning(self):
        graph = {"node_weights": [99,1,0], "edges": [([0,1,2],1)]}
        # Pin the epsilon explicitly: this test checks the infeasible-heavy-
        # vertex guard, not whichever balance allowance happens to be default.
        # Both settings must reject the graph before invoking native code.
        for epsilon, maximum in (("0.03", 51), ("0.20", 60)):
            with self.subTest(epsilon=epsilon), patch.dict(
                os.environ, {"MHYPRAPTOR_PARTITION_EPSILON": epsilon}
            ), patch("kahypar_partition.native_hypergraph") as native:
                with self.assertRaisesRegex(
                    ValueError, rf"weight 99.*maximum cell weight {maximum}"
                ):
                    partition(graph, (2,))
                native.assert_not_called()

    def test_overflow_and_positive_footpath_weights_are_not_silently_scaled(self):
        with self.assertRaisesRegex(ValueError, "not rescaled"):
            validate_graph({"node_weights": [LIMIT,1,0], "edges": []})
        graph = self.footpath_graph()
        graph["node_weights"][-1] = 1
        with self.assertRaisesRegex(ValueError, "footpath vertices zero"):
            validate_graph(graph)

    def test_flow_preset_is_rejected_for_zero_weight_model(self):
        with patch.dict(os.environ, {"MHYPRAPTOR_PARTITION_PRESET": "quality"}):
            with self.assertRaisesRegex(ValueError, "zero-weight footpaths"):
                partition_settings()

    def test_canonical_diagnostics_path(self):
        self.assertEqual(diagnostics_path(Path("switzerland.mhypraptor.partitions.json")),
                         Path("switzerland.mhypraptor.partition-diagnostics.json"))
        self.assertEqual(diagnostics_path(Path("switzerland.mhypraptor.vertex-partitions.json")),
                         Path("switzerland.mhypraptor.partition-diagnostics.json"))

    def test_deterministic_native_partition_with_zero_footpaths(self):
        graph = self.footpath_graph()
        settings = dict(partition_settings(), preset="deterministic")
        first = partition(graph, (2,), seed=42, settings=settings)
        second = partition(graph, (2,), seed=42, settings=settings)
        self.assertEqual(first, second)


class PartitionSelectionSettingsTests(unittest.TestCase):
    def test_rejects_invalid_minimum_transit_cell_fraction(self):
        for value in ("0", "-1", "nan", "1.1"):
            with self.subTest(value=value), patch.dict(os.environ,
                {"MHYPRAPTOR_MIN_CELL_FRACTION": value}):
                with self.assertRaisesRegex(ValueError, "MIN_CELL_FRACTION"):
                    partition_settings()

    def test_relaxed_cell_fraction_accepts_nonempty_uneven_communities(self):
        graph = {"node_weights": [1,19,10,10], "route_count": 4,
                 "edges": [], "stop_routes": [[0],[1],[2],[3]], "transfer_pairs": []}
        assignment = [[0,1,2,3]]
        settings = dict(partition_settings(), epsilon=0.9, seeds=[42],
                        minimum_cell_fraction_of_average=0.05)
        with patch("kahypar_partition.partition", return_value=assignment):
            self.assertEqual(choose_partition(graph, (4,), settings=settings), assignment)
            settings["minimum_cell_fraction_of_average"] = 0.25
            with self.assertRaisesRegex(ValueError, "no valid balanced"):
                choose_partition(graph, (4,), settings=settings)

    def test_minimum_fraction_is_recorded_in_settings(self):
        with patch.dict(os.environ, {"MHYPRAPTOR_MIN_CELL_FRACTION":"0.35"}):
            self.assertEqual(partition_settings()["minimum_cell_fraction_of_average"],0.35)
