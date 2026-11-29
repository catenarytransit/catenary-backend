# Native extraction fixture

`street.osm` is synthetic data authored for Aster. It contains an east-only
cycling street, two detours, a cycling-only way with OSR's walking cost penalty,
stairs, an inaccessible barrier, a disconnected accessible block, and a
separate walking component with explicit levels and an elevator. The seven
outdoor landmarks in `cities.json` avoid ambiguous junction snaps and pairs
closer than OSR's special short-distance shortcut.
The west/east approaches are deliberate dead ends: their geometry has only
one routing junction, which checks terminal segment export and matching.

After building the Rust and native executables, run:

```sh
python3 tools/test-aster-native.py \
  --native-dir work/native/bin \
  --aster-bin .aster-target/release/aster \
  --bench-bin .aster-target/release/catenary-aster-bench \
  --work-dir work/smoke \
  --results-dir work/results/smoke
```

Both output directories must be empty. No downloaded OSM extract is needed.
The script writes a small PBF using Python's standard library, invokes the
actual OSR extractor and profile exporter, runs the actual IFC adapter with
four-state leaves, imports both IFC and identity layouts, and maps the result
through the Rust CLI. It checks cycling direction, walking direction, partial
coordinate routes, A*/Dijkstra equality, one-to-many reachability, inaccessible
barriers, generalized costs, and the presence of non-ground walking states.

Finally it runs the experiment harness over every eligible ordered landmark
pair and one-to-many group for both profiles. Identical native endpoint matches
must agree with OSR. Separate coordinate-matching differences are retained in
the reports because Aster and OSR have different candidate policies. Indoor
route parity is not asserted: the level component exercises native state
export, while the parity corpus contains outdoor endpoints only.

`summary.json` records source and executable hashes, IFC metadata, route
outcomes, and comparison counts. Every subprocess has a corresponding log,
and each profile has the complete benchmark JSON. This is a correctness smoke
test; its tiny timings are not evidence of country-scale routing performance.
