import unittest
from kahypar_partition import partition, partition_quality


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
