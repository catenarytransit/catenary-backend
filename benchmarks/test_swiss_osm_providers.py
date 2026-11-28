import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from swiss_mhypraptor import normalize_boundary, osm_candidates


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
