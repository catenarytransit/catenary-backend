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

from kahypar_partition import choose_partition, partition, partition_quality


class PartitionTests(unittest.TestCase):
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
                 "stop_routes": [[0,1], [2,3]], "transfer_pairs": []}
        local = [[0,0,1,1]]
        scattered = [[0,1,0,1]]
        output = io.StringIO()
        with patch("kahypar_partition.partition",
                   side_effect=[scattered, local, scattered]), \
                contextlib.redirect_stdout(output):
            result = choose_partition(graph, (2,))
        self.assertEqual(result, local)
        selected_line = output.getvalue().splitlines()[-1]
        self.assertTrue(selected_line.startswith("KaHyPar selected quality="))
        self.assertIn(f"full_transfer_quality={partition_quality(graph, local[-1])}",
                      selected_line)

    def test_cli_writes_flat_eight_cell_partition(self):
        # Exercise the actual entry point and KaHyPar, including diagnostics
        # and JSON serialization, before an expensive Swiss preprocessing run.
        graph = {"node_weights": [100]*16, "route_count": 16,
                 "edges": [([2*c, 2*c+1], 100) for c in range(8)],
                 "stop_routes": [[2*c, 2*c+1] for c in range(8)],
                 "transfer_pairs": [(c, c+1) for c in range(7)]}
        with tempfile.TemporaryDirectory() as temporary:
            input_path = Path(temporary) / "graph.json"
            output_path = Path(temporary) / "partition.json"
            input_path.write_text(json.dumps(graph))
            env = dict(os.environ, MHYPRAPTOR_PARTITION_FACTORS="8")
            completed = subprocess.run(
                [sys.executable, str(Path(__file__).with_name("kahypar_partition.py")),
                 str(input_path), str(output_path)],
                env=env, capture_output=True, text=True, timeout=30)
            self.assertEqual(completed.returncode, 0,
                             msg=completed.stdout + completed.stderr)
            levels = json.loads(output_path.read_text())
        self.assertEqual(len(levels), 1)
        self.assertEqual(len(levels[0]), len(graph["node_weights"]))
        self.assertEqual(set(levels[0]), set(range(8)))
        for c in range(8):
            self.assertEqual(levels[0][2*c], levels[0][2*c+1])
        self.assertIn("KaHyPar selected quality=", completed.stdout)
