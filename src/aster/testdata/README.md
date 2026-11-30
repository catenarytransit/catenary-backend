# Native extraction fixture

`street.osm` is synthetic data authored for Aster. It contains an east-only
cycling street, two detours, a cycling-only way with OSR's walking cost penalty,
stairs, an inaccessible barrier, a disconnected accessible block, and a
separate walking component with explicit levels and an elevator. A second
connected street has a closer disconnected walking-only loop beside it, so
matching only the nearest way loses valid walking routes. Cycling endpoint
preparation must discard the loop's profile-infeasible raw candidates and
verify the actual way returned by native matching. An eight-junction cycleway also supplies a
route over 50km without a large dataset. The seven
outdoor landmarks in `cities.json` avoid ambiguous junction snaps and pairs
closer than OSR's special short-distance shortcut.
The west/east approaches are deliberate dead ends: their geometry has only
one routing junction, which checks terminal segment export and matching.

`cycling-policy-cases.json` describes additional isolated components in
`street.osm`: a ride → push → ride journey, the reverse direction of its
one-way cycleways, an explicit pushing prohibition, a gate which pedestrians
can cross but bicycles cannot, and a degree-two dismount node removed by native
OSR. It also checks explicit `bicycle:pushing=yes` and the distinction between
genuine foot access and OSR's penalized bike-only walking fallback. The mixed
queries use a strict 20 m matching radius so a distant alternative coordinate
snap cannot cross a prohibited section. Mode assertions concern nonzero
travel; zero-distance endpoint connectors need no movement instruction.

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
barriers, generalized costs, and matching endpoints on non-ground walking
states. Elevated origin endpoints must retain their native floor state.

Finally it runs the experiment harness over every eligible ordered landmark
pair and one-to-many group for both profiles. Identical native endpoint matches
must agree with OSR, as must the independent coordinate queries. Both disagreement
counts are fatal in this fixture. `matching-cities.json` adds the disconnected
nearest-loop case. `radius-cities.json` adds a coordinate more than 100m from
every way. Its strict matched reference is prepared with a 160m radius; the
public CLI must obtain the same native costs starting at 20m and retrying at the
native doubled distances. Both profiles must find routes to the connected street
in both directions. `levels-cities.json`
adds elevated footways and a floor-zero approach with the request level left
unspecified. These cases check native endpoint preparation and independent
matching together; they do not claim general indoor routing parity.

The cycling all-cities process also runs `long-distance-cycling.json`, two
explicit directions along the synthetic 62km cycleway. It reuses the same
opened graphs as the small queries, enforces cost and duration parity, and
checks the actual routed length is 50–300km. Its tiny timings are useful only
for exercising the benchmark and distance validation, not for performance
claims about a real national graph.

`summary.json` records source and executable hashes, IFC metadata, route
outcomes, and comparison counts. Every subprocess has a corresponding log,
and each profile has the complete benchmark JSON. This is a correctness smoke
test; its tiny timings are not evidence of country-scale routing performance.
