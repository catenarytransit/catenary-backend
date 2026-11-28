import os
from pathlib import Path
import tempfile
import unittest

from check_swiss_osm import check, inspect


class OsmIntegrityTests(unittest.TestCase):
    def fixture(self, folder, broken):
        source = Path(folder) / "fixture.osm"
        extra = '<way id="11"><nd ref="1"/><nd ref="999"/><tag k="highway" v="footway"/></way>' if broken else ''
        source.write_text(
            '<osm version="0.6" generator="test">'
            '<node id="1" lat="46.9" lon="7.4" version="1"/>'
            '<node id="2" lat="46.91" lon="7.41" version="1"/>'
            '<way id="10" version="1"><nd ref="1"/><nd ref="2"/>'
            '<tag k="highway" v="footway"/></way>'
            + extra + '</osm>'
        )
        return source

    def test_complete_input_is_unchanged(self):
        with tempfile.TemporaryDirectory() as folder:
            # Use PBF input, since the unchanged path is a hard link.
            import osmium
            xml = self.fixture(folder, False)
            source = Path(folder) / "input.osm.pbf"
            with osmium.SimpleWriter(str(source)) as writer:
                for obj in osmium.FileProcessor(str(xml)):
                    writer.add(obj)
            output = Path(folder) / "checked.osm.pbf"
            result = check(source, output, Path(folder) / "report.json")
            self.assertEqual(result["status"], "unchanged")
            self.assertTrue(os.path.samefile(source, output))

    def test_incomplete_way_removed_without_splicing(self):
        with tempfile.TemporaryDirectory() as folder:
            source = self.fixture(folder, True)
            output = Path(folder) / "checked.osm.pbf"
            result = check(source, output, Path(folder) / "report.json", max_fraction=0.5)
            self.assertEqual(result["status"], "repaired")
            self.assertEqual(result["invalid_highway_ways"], 1)
            counts, bad = inspect(output)
            self.assertEqual(counts["ways"], 1)
            self.assertEqual(counts["nodes"], 2)
            self.assertFalse(bad)
            import osmium
            ways = [(o.id, [n.ref for n in o.nodes])
                    for o in osmium.FileProcessor(str(output)) if o.is_way()]
            self.assertEqual(ways, [(10, [1, 2])])

    def test_excessive_repair_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            source = self.fixture(folder, True)
            output = Path(folder) / "checked.osm.pbf"
            with self.assertRaisesRegex(ValueError, "too many incomplete ways"):
                check(source, output, Path(folder) / "report.json")
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
