import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from swiss_mhypraptor import normalize_boundary, osm_candidates, prepare_osm
import swiss_mhypraptor as benchmark


class OsmProviderTests(unittest.TestCase):
    def test_default_candidates_skip_rejected_provider(self):
        with patch.dict(os.environ, {"BENCH_OSM_SOURCE": "auto"}):
            self.assertEqual(osm_candidates(), ("bbbike", "geofabrik"))

    def test_explicit_provider(self):
        with patch.dict(os.environ, {"BENCH_OSM_SOURCE": "sosm"}):
            self.assertEqual(osm_candidates(), ("sosm",))

    def test_geojson_feature_collection(self):
        ring = [[7, 46], [8, 46], [8, 47], [7, 46]]
        with tempfile.TemporaryDirectory() as tmp:
            src, dest = Path(tmp) / "boundary.json", Path(tmp) / "normalized.json"
            src.write_text(json.dumps({"type": "FeatureCollection", "features": [
                {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [ring]}}
            ]}))
            normalize_boundary(src, dest)
            self.assertEqual(json.loads(dest.read_text()), {"type": "MultiPolygon", "coordinates": [[ring]]})

    def normalize(self, value):
        with tempfile.TemporaryDirectory() as tmp:
            src, dest = Path(tmp) / "boundary.json", Path(tmp) / "normalized.json"
            src.write_text(json.dumps(value))
            normalize_boundary(src, dest)
            return json.loads(dest.read_text())["coordinates"]

    def test_top_level_feature_array(self):
        ring = [[7, 46], [8, 46], [8, 47], [7, 46]]
        self.assertEqual(self.normalize([
            {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [ring]}}
        ]), [[ring]])

    def test_bare_coordinate_array_and_axis_order(self):
        ring = [[7, 46], [8, 46], [8, 47], [7, 46]]
        for value in (ring[:-1], [ring], [[ring]],
                      [[p[1], p[0]] for p in ring[:-1]],
                      [{"lat": p[1], "lon": p[0]} for p in ring]):
            with self.subTest(value=value):
                self.assertEqual(self.normalize(value), [[ring]])

    def test_bare_polygon_holes_and_multiple_polygons(self):
        outer = [[7, 46], [8, 46], [8, 47], [7, 46]]
        hole = [[7.1, 46.1], [7.2, 46.1], [7.2, 46.2], [7.1, 46.1]]
        second = [[9, 46], [10, 46], [10, 47], [9, 46]]
        self.assertEqual(self.normalize([[outer, hole], [second]]), [[outer, hole], [second]])

    def test_malformed_arrays_rejected_as_value_error(self):
        for value in ([], [1, 2], [{"type": "Point", "coordinates": [7, 46]}],
                      [[7, 46], [8, 46], [7, 46]], [[7, 46], [46, 8], [8, 47]],
                      [[0, 0], [1, 0], [1, 1]]):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.normalize(value)

    def test_malformed_first_provider_falls_back(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out = root / "out"
            out.mkdir()
            attempted = []

            def fake_download(url, path):
                attempted.append(url)
                path.write_text("[]" if "bbbike" in url else "not a valid poly")

            with patch.object(benchmark, "WORK", root / "work"), \
                 patch.object(benchmark, "OUT", out), \
                 patch.object(benchmark, "download", fake_download), \
                 patch.dict(os.environ, {"BENCH_OSM_SOURCE": "auto"}):
                with self.assertRaisesRegex(RuntimeError, "All selected OSM providers failed"):
                    prepare_osm()
            self.assertEqual(len(attempted), 2)
            self.assertIn("bbbike", attempted[0])
            self.assertIn("geofabrik", attempted[1])
            reports = json.loads((out / "osm-source-attempts.json").read_text())
            self.assertEqual([r["status"] for r in reports], ["rejected", "rejected"])
