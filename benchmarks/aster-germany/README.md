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

The `aster-germany-*` tag trigger uses all six cities, 25 repetitions, leaf size 4096,
and strict matched parity. Other branches do not automatically run the Germany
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
All selected cities share those graphs. The benchmark opens the native dataset and
both Aster files once per profile and reuses them for every selected city. Its local
landmark queries measure local searches within a countrywide working set. They do
not establish latency for long cross-country journeys.

The full PBF is removed only after successful native extraction, a nonempty output
check, and a saved source digest. Use `--keep-source` to retain it locally. Profiles
are built serially. Temporary exports, orderings, and identity controls are removed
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

The coordinate suite deliberately calls each engine's matching implementation.
OSR's retry/candidate policy and Aster's nearest-usable-way policy can select different
attachments, and Aster handles direct travel within one segment explicitly. Those
differences are reported, rather than silently counted as a faster equivalent route.
The matched suite isolates the search comparison from those policies.

## Timing, correctness, and output

Correctness is checked before collecting timing samples. Every result is compared
by reachability, generalized cost, and elapsed duration. Aster's identity Dijkstra,
IFC Dijkstra, and IFC A* must agree exactly or the benchmark fails. Each engine must
also return a stable result on repeated execution. Each query is warmed three times
and then timed 25 times by default; engine order rotates and reverses between rounds.
One thread performs the queries. Each Aster engine retains its own workspace between
queries, while native call-local search allocation remains part of `osr-ffi` latency.

The summary shows a speed ratio only when the entire query result agrees with native
OSR and at least one destination is reachable. A mismatch stays visible in the raw
observations and CSV. Ratios are geometric means of paired per-query medians, with
coverage shown. P50/P95 columns pool warm samples for the indicated workload group;
they are not tail-latency guarantees for a production service. The default workflow
fails after saving results if any matched comparison differs from OSR. Turning off
that input lets an exploratory run finish; it does not enable ratios for wrong results.

The uploaded artifact includes:

- Raw per-query samples, outputs, native matches, search counters, touched partitions,
  and active/retained label bytes in each `<city>-<profile>.json`.
- `queries.csv` and `summary.md`, also rendered in the GitHub job summary.
- `environment.json`, source/download metadata, country graph SHA-256 digests,
  pinned revisions, and native export/partition manifests.
- Command wall times and `/usr/bin/time -v` logs for extraction, export, partitioning,
  both imports, and the benchmark process.
- `run-manifest.json`, with `graph_scope: germany`, selected query cities, retained
  graph paths, and a checkpoint before each build or benchmark command.
- Build and execution logs even if a stage fails.

Two additional artifacts retain the reusable countrywide outputs:

| Artifact | Contents | Use |
|---|---|---|
| `aster-germany-routing-<run>-<attempt>` | `foot.aster`, `bike.aster` | One mmap file per profile, each covering the full Germany input |
| `aster-germany-osr-<run>-<attempt>` | Native OSR directory | The shared native dataset used by the comparator |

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
  --repetitions 25 --leaf-size 4096 --ifc-threads 1 --fail-on-matched-mismatch
python3 benchmarks/aster-germany/summarize.py work/results
```

No speedup is asserted by adding this workflow. A run must produce comparable results
before any performance conclusion can be drawn.
