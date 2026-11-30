# Gentian transfer-stage memory experiment

This experiment compares the **actual Gentian footpath stage** in three forms:

| Variant | Routing backend | Footpath storage/assembly |
|---|---|---|
| `main-osr` | Frozen `main` native OSR implementation | Original in-memory directed edges, closure and incoming/outgoing assembly |
| `candidate-osr` | Candidate native OSR adapter | Bounded preparation batches and external footpath sorting/closure |
| `candidate-avens` | Candidate partitioned Aster/Avens graph | The same external pipeline with partition-local routing labels |

The third backend uses the existing `src/aster` implementation and `.aster`
file format. `avens` names the Gentian backend selection; it does not rename
the independent routing crate or change the timetable wire version.

## Scope and comparability

The benchmark measures matching/preparation, one-to-many street routing,
bounded directed transitive closure, outgoing/incoming column assembly and
validated timetable publication. It **does not** measure PostgreSQL loading,
GTFS service expansion or transit schedule assembly, and does not claim that
its memory numbers are the total for a full Gentian production compile.

All variants receive the same immutable OSM snapshot, stop order, coordinates,
platform hints, 900-second transfer limit and 1,200-metre geographic candidate
radius. The input is a real sample of OSM public-transport stop nodes, not a
complete GTFS feed. The default region is Berlin; Bremen and Hamburg are
available for dispatch. At most 10,000 nodes are selected by evenly sampling
sorted OSM node IDs. `max_stops=0` uses every stop node. No synthetic duplicates
are introduced to manufacture a speedup or memory reduction.

The build first resolves `main` to a commit SHA. `instrument_main.py` inserts
an early benchmark-only CLI dispatch, appends a visibility wrapper around the
original private `add_footpaths` function, and installs `baseline.rs`. The
original `compute`, `bounded_closure`, `add_footpaths` and publication code are
unchanged. The instrumenter rejects an unexpected source shape and records
source hashes plus the complete patch. The baseline uses its own main source
tree; it does not call the candidate external-storage implementation.

Before the regional comparison, CI runs real native regression fixtures through
the production Gentian modules. The platform fixture contains an upper-level
detour and a shorter overlapping ground route. All four native platform matches
must retain their levels, the upper pair must take its longer route, and the
two floors must stay disconnected. Direct and closed hashes and complete V6
output bytes must agree between the candidate OSR and Avens modes.

The source PBF is extracted once with `--with_platforms=true`, matching OSM
Manager's production behavior. The preparer verifies all eight platform-index
files; the extractor's default without this option would silently omit the
platform-matching path the experiment needs to exercise.
Foot and bike are exported from that same
native snapshot, partitioned together, then packed into the shared regional
`.aster` file. The completion manifest includes the source PBF hash, shared
file hash/size and every native file's hash/size. Gentian checks this manifest
before translating prepared native endpoint identities into Avens states.
Downloads, extraction, graph packing and compilation are outside the timed
transfer processes and have separate preparation logs/timings.

## Measurements

Each observation starts a fresh Gentian process. One excluded warm-up runs for
each variant, then the measured order rotates between repetitions. The host
OS page cache remains warm; the experiment does not flush global caches.

The monitor records:

- **Kernel high-water process RSS** from Linux `wait4`, including resident
  mapped pages. This is the primary memory comparison.
- Sampled `/proc/PID/status` peaks for anonymous RSS, file-backed RSS, shared
  memory and swap. Sampling defaults to 100 ms. These component peaks may
  happen at different times and must not be added together.
- Wall time, user CPU time, system CPU time, exit status and timeout state.
- Per-phase times reported by Gentian, output file size and transfer count.
- Scratch bytes sampled once per second, plus remaining bytes after exit.
  Brief peaks can be missed; compiler-reported allocation/merge statistics
  remain in each raw report.
- Dedicated cgroup `memory.peak`, `memory.stat`, `memory.events`, and OOM counts
  where cgroup v2 is writable. File-cache charging depends on page ownership,
  so cgroup peaks are diagnostic and are not used for cross-variant ratios.

`memory_limit_mib` optionally sets `memory.max` on each disposable cgroup. If
a nonzero cap was requested and cannot be applied, the experiment fails
instead of silently running without the cap. With the default zero value,
unavailable cgroups are reported and process RSS measurement still works.
Parent cgroup limits and global cache settings are never changed.

`--footpath-memory-mib`, `--matching-memory-mib` and `--routing-memory-mib`
describe individual compiler buffers/caches. They are **not a process-wide
RSS guarantee**: stop metadata, output validation, mappings and allocator
retention also contribute. The measured ratio is the evidence for whether
the migration reduces memory on the chosen input.

## Correctness and regression gates

Every successful warm-up and measured run must have the same input stop hash,
stop count, direct-edge count/hash, closed-footpath count/hash and timetable
wire version as main. Direct edges are checked before transitive closure,
because closure can hide a changed direct route. The direct digest streams
little-endian `u32` records `(from, to, seconds)` sorted by
`(from, to, seconds)`. The baseline makes a temporary copy of one source row
for hashing and leaves its original traversal order unchanged; that work is
reported as `direct_edge_verification` and included in measured wall time.
The external pipeline hashes its already sorted direct CSR.

The closed-footpath digest streams
little-endian `u32` records `(from, to, seconds)` in the timetable's canonical
`(from, seconds, to)` order. This includes exact durations and reachability,
not merely matching coordinates or total counts. Empty footpath results,
missing reports, nondeterminism, uncleaned scratch files, OOMs and timeouts
fail the experiment.

By default both streaming modes must have median peak RSS at most **1.05×**
main, and Avens wall time must be at most **1.25×** main. These are regression
tolerances, not a claim of a measured improvement. The artifact records
actual values and ratios. Tighten the dispatch thresholds after collecting
representative runs; do not loosen parity checks to obtain a green result.

The same compiler supports real GTFS input in the normal regional compile
path. This controlled stage experiment is the initial gate; whole-region
Gentian and Edelweiss journey/reconstruction/realtime checks remain separate
rollout requirements. See [the migration plan](../../docs/gentian-avens-migration.md).

## GitHub Actions

Run **Gentian Avens footpath memory experiment** on
`experiment/gentian-avens-transfers`. The workflow also runs on relevant
changes to that experiment branch and on relevant pull requests. The workflow
resolves the baseline ref once, compiles both revisions on the same runner,
and uses the same generated data for all observations.

Artifacts include revisions, baseline instrumentation, input hashes, the
frozen stop corpus, native preparation logs, every process log, every raw
Gentian report, every measurement record, and `summary.json`/`summary.md`.
Failed gates preserve these files. Large routing datasets and duplicate
output timetables are excluded from the artifact; their hashes and sizes are
retained.

## Local reproduction

After compiling the candidate Gentian, the independent Aster CLI/native tools,
and the instrumented baseline Gentian:

```sh
python3 benchmarks/gentian-avens/prepare.py \
  --source-pbf /data/berlin-latest.osm.pbf \
  --native-dir work/native/bin \
  --aster-bin .gentian-target/release/aster \
  --output-dir work/input --max-stops 10000

python3 benchmarks/gentian-avens/run.py \
  --baseline-bin work/bin/main-gentian \
  --candidate-bin work/bin/candidate-gentian \
  --baseline-sha BASELINE_COMMIT --candidate-sha CANDIDATE_COMMIT \
  --stops work/input/stops.json --osr-dir work/input/osr \
  --avens-graph work/input/region.aster \
  --avens-manifest work/input/manifest.json \
  --output-dir work/measurements --repetitions 3 \
  --footpath-memory-mib 32 --matching-memory-mib 32 \
  --routing-memory-mib 64 --transfer-batch-size 256
```

Run as a user allowed to create a child cgroup and add
`--cgroup-root /sys/fs/cgroup --memory-limit-mib 4096` to apply an optional
4 GiB cgroup charge limit. Root is not needed when cgroup measurements are
disabled. Output directories must be empty so stale successful reports
cannot hide a failed invocation.
