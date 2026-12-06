import unittest
from datetime import date
import uk_raptor_compression as uk


class UKBenchmarkTests(unittest.TestCase):
    def test_atlas_filters_realtime(self):
        document = {"feeds": [
            {"id": "f-bus~dft~gov~uk~a", "spec": "gtfs",
             "urls": {"static_current": uk.ASSET_ROOT + "a.zip"}},
            {"id": "f-bus~dft~gov~uk~rt", "spec": "gtfs-rt", "urls": {}},
        ]}
        self.assertEqual([f["id"] for f in uk.atlas_static(document)],
                         ["f-bus~dft~gov~uk~a"])
        document["feeds"][0]["urls"]["static_current"] = "https://example.com/a.zip"
        with self.assertRaises(ValueError):
            uk.atlas_static(document)

    def test_same_seed_exact_1000_distinct_pairs_and_bins(self):
        coords = [(51 + i * .025, -3 + j * .035)
                  for i in range(100) for j in range(100)]
        day = date(2026, 12, 7)
        a = uk.make_queries(coords, day, 42)
        b = uk.make_queries(list(reversed(coords)), day, 42)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 1000)
        pairs = {(q["request"]["from"]["lat"], q["request"]["from"]["lon"],
                  q["request"]["to"]["lat"], q["request"]["to"]["lon"]) for q in a}
        self.assertEqual(len(pairs), 1000)
        for lo, hi in uk.BINS:
            rows = [q for q in a if q["distance_bin"] == f"{lo}-{hi}"]
            self.assertEqual(len(rows), 200)
            self.assertTrue(all(lo <= q["distance_km"] <= hi for q in rows))
        self.assertNotEqual(a, uk.make_queries(coords, day, 43))


if __name__ == "__main__":
    unittest.main()
