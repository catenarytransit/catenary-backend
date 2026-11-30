# Countrywide Aster / osr-ffi Germany experiment

This experiment measures the independent Rust Aster module against the repository's
pinned `osr-ffi` dependency. It does not invoke transit routing or calculate transit
access, egress, or footpaths.

The workflow builds **one native OSR dataset for the whole Germany PBF**, then one
countrywide IFC-ordered Aster file for walking and one for cycling. City selection
controls benchmark queries only. There are no city PBF extracts or city boundaries
in the routing graph.

Relevant pushes to `experiment/aster-partitioned-routing` run this experiment. The
workflow also accepts an explicit `aster-germany-*` tag, including before the workflow
exists on the default branch:

```bash
git switch experiment/aster-partitioned-routing
git tag aster-germany-first-run
git push origin aster-germany-first-run
```

The `aster-germany-*` tag trigger uses all six cities, 25 local repetitions, three
long-distance cycling repetitions, leaf size 4096, and strict matched and coordinate
parity. Other branches do not automatically run the Germany
experiment. Use a new tag name for a later opt-in run.

Once the workflow exists on the default branch, run **Aster Germany routing
experiment** from GitHub Actions and select the desired branch. Select `all` (the
default) or a comma-separated subset of
`berlin,hamburg,munich,cologne,frankfurt,dresden`. Selecting one city reduces benchmark
queries; it still builds the full country. The `runner` input can select an existing
larger Linux runner when additional preprocessing RAM or disk is needed. GitHub
requires a workflow to exist on the default branch
for manual dispatch; see [GitHub's workflow dispatch documentation](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow).
The tag trigger and equivalent local commands below work without merging this branch.

## Inputs and graph construction

The workflow uses `wget` to download exactly:

<https://download.geofabrik.de/europe/germany/germany-latest.osm.pbf>

It saves the download's SHA-256, size, HTTP log, download timestamp, and OSM header.
`latest` is mutable: reproducing a previous run requires retaining a copy with the
recorded digest, not downloading `latest` again. OSM data is © OpenStreetMap
contributors, distributed by Geofabrik; see [OpenStreetMap copyright and attribution](https://www.openstreetmap.org/copyright).

`cities.json` contains five approximate outdoor landmark coordinates in each of six
major German cities. It is a deterministic input corpus, not a list of surveyed
building entrances. The benchmark records selected native ways, endpoint node IDs,
and snap distances. Every ordered pair whose straight-line distance is 0.5–5 km is
queried in both directions, so bicycle directionality is exercised. One-to-many
queries group all eligible destinations for each origin. Five landmarks are a small
and inspectable starting corpus; they do not establish performance for all German
street-network queries.

`osr-extract` consumes the full Germany download once and writes
`work/germany/osr/`. Each profile exports every supported routing state and arc from
that country dataset. Genuine InertialFlowCutter recursively partitions the complete
profile topology, including its disconnected components. The importer remaps the
entire directed graph into partition-ordered CSR; cross-partition edges remain
present, so searches can leave any partition and continue across the country.
The `bbox` values in the query corpus are descriptive metadata and are never passed
to an extractor or used to restrict a search.

OSR and both Aster layouts use the **same country dataset and profile export**.
All selected cities and the additional long-distance cycling corpus share those
graphs. The benchmark opens the native dataset and both Aster files once per profile
and reuses them for every corpus. Local and long-distance measurements are reported
separately rather than pooled into a single speed ratio.

The full PBF is removed only after successful native extraction, a nonempty output
check, and a saved source digest. Use `--keep-source` to retain it locally. In CI,
one extraction job publishes the dataset and a manifest with each file's size and
SHA-256. Independent walking and cycling jobs verify and reuse it; each receives its
own six-hour job budget. This prevents walking preprocessing from consuming the
cycling job's time. The local runner can still process both profiles sequentially.
Temporary exports, orderings, and identity controls are removed
after their metadata and results are saved. **The native country dataset and the
final `foot.aster` / `bike.aster` files are retained**, even if a benchmark comparison
fails. They can be used for coordinates anywhere covered by the input and supported
by the chosen walking/cycling profile.

Countrywide preprocessing still needs substantial RAM and disk. The IFC adapter
evaluates its eight inertial cutters sequentially to bound cutter working memory;
the importer avoids duplicate record and node arrays. The default hosted runner's
capacity is not a guarantee for future Germany snapshots. The run records per-stage
peak RSS, elapsed time, and live progress so capacity failures can be identified.

The immutable native profile graphs come from:

- `osr-ffi`: `25374c7a136531ecca56ff938a0c3fb7237d7113`.
- OSR: `d53c174408a859f29be7bd5cfbf176cf9649cd06`, the exact revision pinned by that FFI.
- InertialFlowCutter: `f3730a164dfd2731914a51a5be791a22e8265f72`.

Profiles are ordinary walking (`foot<false>`, default 1.2 m/s) and fast cycling
(`bike<kFast,0>`, default 4.2 m/s). Walking generalized cost can differ from duration.
The local benchmark queries use a generalized-cost cutoff of 3600 for walking and
1800 for cycling. These bounds apply to the benchmark, not the country graph or
public routing API, and do not promise a particular journey duration. Aster uses the equivalent
inclusive bound one unit below OSR's strict bound. No elevation penalty, dynamic
blocking, custom profile speed, or time-dependent access is enabled in this experiment.

## Additional 50–300 km cycling benchmark

`long-distance-cycling.json` defines twelve directed point-to-point queries on the
same full-country cycling graph. Each pair runs in both directions:

| Pair | Approximate straight-line separation |
|---|---:|
| Berlin – Dresden | 165 km |
| Hamburg – Bremen | 95 km |
| Munich – Augsburg | 56 km |
| Cologne – Frankfurt | 153 km |
| Leipzig – Dresden | 100 km |
| Stuttgart – Freiburg | 131 km |

The corpus checks the 50–300 km straight-line selection range before opening the
graphs. After each query's timed samples, the benchmark reconstructs the native path
once, checks that reconstruction preserves its cost/duration, and records the actual
routed distance. Aster records distance from its search labels. **Every engine must
find a route whose routed distance is between 50 and 300 km.** Unreachable routes,
missing distances, changed native reconstruction outcomes, and out-of-range lengths
are retained as explicit validation failures; they are never silently excluded to
make the corpus pass. Distance is kept separate from cost/duration parity because
equal-cost alternatives may have different lengths.

The defaults are one warm-up and three timed repetitions per query/engine, for both
matched and coordinate suites. `--long-distance-repetitions` and
`--long-distance-warmups` control that budget independently of local queries. Native
path reconstruction is outside the timed cost-only workload.

`--long-distance-max-cost` defaults to 65535, the largest exclusive generalized-cost
bound supported by the pinned native one-to-many API. Aster uses the equivalent
inclusive bound 65534. This is separate from the local cycling cutoff of 1800. At
the default 4.2 m/s, 65535 corresponds to about 275 km before other costs; the accepted
50–300 km distance range does not imply that every 300 km trip fits the pinned FFI's
bound. A bounded unreachable result is reported as a failure to validate
that case, rather than proof of disconnection. Aster's public routing API still uses
64-bit accumulated costs and has no default cost bound.

The additional report is `germany-long-distance-bike.json`. Its `workload` is
`long_distance`; local reports use `local`. Both include atomic checkpoints after
each completed query, so interruption preserves finished observations. Raw JSON and
CSV include straight-line and routed distances, cost bounds, parity, and distance
validation. The summary keeps local and long-distance timing tables distinct.

## Comparisons

| Suite / engine | What is inside the timer? | Purpose |
|---|---|---|
| Matched / OSR | Cached `route_one_to_many_cached`, cost and duration results | Native reference on fixed endpoint attachments |
| Matched / Aster identity | One Rust Dijkstra on the unpermuted exported state order | Control for reordering |
| Matched / Aster IFC | The same Rust Dijkstra on IFC-ordered CSR | Measure locality/partition effect |
| Matched / Aster A* | A* on IFC-ordered CSR, one destination only | Measure the exact point-to-point alternative |
| Coordinates / each engine | Its own coordinate matching and cost-only routing | Measure API workload including snapping |

The primary matched suite asks OSR for **one feasible way per landmark and endpoint
role**. Its cached matches supply exactly the same generalized endpoint costs and
distances to Aster, translated into the exported profile state IDs. The benchmark
checks partial-cost agreement before timing. The identity and IFC graphs differ only
in permutation and partition boundaries. Both use partition-local labels; this is an
ordering experiment, not an ablation of every Aster optimization. The identity layout
preserves the exporter's state insertion order; it does not reproduce native OSR's
different adjacency and label-storage structures.

Both point-to-point and one-to-many native comparisons use OSR's one-to-many Dijkstra
API; point-to-point supplies a single destination. That API can omit path and geometry
reconstruction, as does Aster in the benchmark. Native `one_to_one` reconstructs paths
and would add work to only the native side. The pinned Rust FFI exposes an `AStar = 2`
enum variant that its native adapter rejects; this experiment does not call it.

The coordinate suite calls each engine's own matching implementation. Aster retains
profile-feasible candidate ways, supports native-style radius retries, and preserves
candidate priority when selecting reachable attachments. Its exporter includes
unspecified-level attachments on elevated ways, as permitted by the pinned native
profile. The matched suite verifies the exact candidate identity and endpoints after
native lookup; a fallback to a different way cannot be mistaken for a successful
single-candidate match. The fixture suite covers an unusable nearest candidate,
a disconnected nearby loop, elevated ways, and radius expansion.

## Timing, correctness, and output

Correctness is checked before collecting timing samples. Every result is compared
by reachability, generalized cost, and elapsed duration. Aster's identity Dijkstra,
IFC Dijkstra, and IFC A* must agree exactly or the benchmark fails. Each engine must
also return a stable result on repeated execution. Each query is warmed three times
and then timed 25 times by default; engine order rotates and reverses between rounds.
Long-distance queries instead use one warm-up and three repetitions by default.
One thread performs the queries. Each Aster engine retains its own workspace between
queries, while native call-local search allocation remains part of `osr-ffi` latency.

The summary shows a speed ratio only when the entire query result agrees with native
OSR and at least one destination is reachable. A mismatch stays visible in the raw
observations and CSV. Ratios are geometric means of paired per-query medians, with
coverage shown. P50/P95 columns pool warm samples for the indicated workload group;
they are not tail-latency guarantees for a production service. The default workflow
fails after saving results if either matched or coordinate comparisons differ from
OSR. The corresponding manual inputs can permit exploratory parity failures, but
never enable ratios for incorrect results. Long-distance reachability and distance
validation remain mandatory.

The uploaded artifact includes:

- Raw per-query samples, outputs, native matches, search counters, touched partitions,
  and active/retained label bytes in each `<city>-<profile>.json`.
- `germany-long-distance-bike.json`, including untimed reconstructed native route
  distances and the separate long-distance validation results.
- `queries.csv` and `summary.md`, also rendered in the GitHub job summary.
- `environment.json`, source/download metadata, country graph SHA-256 digests,
  pinned revisions, and native export/partition manifests.
- Command wall times and `/usr/bin/time -v` logs for extraction, export, partitioning,
  both imports, and the benchmark process.
- `run-manifest.json`, with `graph_scope: germany`, selected query cities, retained
  graph paths, and a checkpoint before each build or benchmark command.
- Build and execution logs even if a stage fails.

The final `aster-germany-<run>-<attempt>` artifact combines extraction and profile
measurements while preserving their separate directories. The reusable outputs are:

| Artifact | Contents | Use |
|---|---|---|
| `aster-germany-routing-foot-<run>-<attempt>` | `foot.aster` | One countrywide walking mmap file |
| `aster-germany-routing-bike-<run>-<attempt>` | `bike.aster` | One countrywide cycling mmap file |
| `aster-germany-osr-<run>-<attempt>` | `osr/` and `native-osr-complete.json` | The verified shared native dataset used by both profile jobs |

Only successfully imported and fingerprinted profile graphs are uploaded; an
interrupted partial file is not advertised as complete. The summary lists actual
completed outputs and unfinished query checkpoints.

These large binary artifacts use no ZIP compression and are retained for seven days.
Measurements and logs are retained for fourteen days. Download the routing artifact
and load either profile with `aster::load_graph`, or use the CLI:

```bash
aster info --graph foot.aster
aster route --graph foot.aster --from 52.516275,13.377704 \
  --to 53.550341,9.992233 --algorithm astar
```

This example asks for a Berlin-to-Hamburg walk on the same graph. Reachability depends
on the OSM network and access rules. The CLI and library have no default cost cap;
set `--max-cost` when a bounded search is desired. IFC provides layout locality and
partition-local labels; it does not add contraction-hierarchy shortcuts.

Graph opening is timed once per engine in each process, with filesystem cache state
uncontrolled. Import has recently touched these files. The output explicitly labels
these as **first-process-open timings, not cold-page timings**. Process peak RSS for
the combined benchmark includes OSR and both Aster layouts; it is not labeled as the
memory consumption of one engine. Aster's per-query label allocation is measured
separately. Map-file size alone does not measure resident memory.

## Running the same experiment locally

Start with a fresh `work` directory; the runner rejects existing graph/result outputs
to avoid reporting stale files after a failed rebuild. Use Linux with GCC 14, Rust,
CMake, Ninja, oneTBB development files, zlib/bzip2/Expat,
`osmium`, `wget`, and GNU `time`. Build the isolated crates, without building the
backend's transit/database dependency stack:

```bash
export CARGO_TARGET_DIR="$PWD/.aster-target"
export CC=gcc-14 CXX=g++-14 OSR_BUILD_JOBS=2
cargo test --locked --manifest-path src/aster/Cargo.toml
python3 benchmarks/aster-germany/test_run.py -v
cargo build --release --locked --manifest-path tools/aster-bench/Cargo.toml
cargo build --release --locked --manifest-path src/aster/Cargo.toml --bin aster
```

Find the `osr-ffi` Cargo `OUT_DIR` containing `build/CMakeCache.txt` (Cargo versions
have used both `release/build/osr-ffi-<hash>/out` and
`release/build/osr-ffi/<hash>/out`), then run:

```bash
python3 tools/build-aster-native.py --ffi-build-dir PATH_TO_OSR_FFI_OUT \
  --output-dir work/native --jobs 2
mkdir -p work/results
wget --continue --tries=3 --timeout=60 \
  -O work/germany-latest.osm.pbf \
  https://download.geofabrik.de/europe/germany/germany-latest.osm.pbf
sha256sum work/germany-latest.osm.pbf > work/results/germany.sha256
osmium fileinfo --json work/germany-latest.osm.pbf > work/results/germany-header.json
python3 benchmarks/aster-germany/prepare.py --cities berlin --work-dir work
python3 benchmarks/aster-germany/run.py --work-dir work --native-dir work/native/bin \
  --aster "$CARGO_TARGET_DIR/release/aster" \
  --bench "$CARGO_TARGET_DIR/release/catenary-aster-bench" \
  --repetitions 25 --leaf-size 4096 --ifc-threads 1 \
  --long-distance-cycling benchmarks/aster-germany/long-distance-cycling.json \
  --long-distance-repetitions 3 --long-distance-warmups 1 \
  --fail-on-matched-mismatch --fail-on-coordinate-mismatch
python3 benchmarks/aster-germany/summarize.py work/results
```

For separate machines or jobs, first run `run.py --extract-only` with the same
required executable/work arguments. Copy its `work/germany/` directory to a fresh
profile work directory, select the query corpus with `prepare.py`, then run
`run.py --profiles bike --reuse-osr-manifest work/germany/native-osr-complete.json`
with the executable and benchmark options above. `--profiles foot` selects walking.
Reuse verifies every OSR file against the extraction manifest and rejects stale
graph/result outputs. It never clips the country dataset.

No speedup is asserted by adding this workflow. A run must produce comparable results
before any performance conclusion can be drawn.
