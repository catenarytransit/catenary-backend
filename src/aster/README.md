# Aster

Aster is an independent Rust street-routing module based on MOTIS OSR's
extraction and static walking/cycling profiles. The existing `src/avens`
command and transit routing code are unchanged.

The initial implementation provides:

- Genuine upstream **InertialFlowCutter** preprocessing, with recursive
  component and separator leaves recorded as explicit partitions.
- **Partition-ordered CSR**: routing states are renumbered into contiguous
  partition ranges; outgoing arcs, incoming references, and endpoint attachments
  are remapped to that numbering.
- Immutable **memory-mapped** graph, geometry, partition, and spatial-index
  arrays. All large runtime arrays remain in the map.
- A **shared v2 dataset** containing walking and cycling profile views with
  one physical geometry, spatial lookup, and way index. Profile costs, state
  graphs, and partition boundaries remain explicit.
- Owned-bicycle routing across both views, with explicit riding/pushing modes,
  walking-speed sections, and dismount/remount instructions. See [BICYCLE.md](BICYCLE.md).
- **Partition-local label arrays**, allocated lazily per query worker, reused
  using epochs, with a configurable retention budget.
- One-to-many Dijkstra and point-to-point Dijkstra/A*, in either search
  direction, with optional predecessor arc IDs.
- Unspecified-level coordinate matching to way geometry, partial-edge endpoint costs,
  and the pinned native closest-reachable candidate policy.
- An experiment against the repository's pinned `osr-ffi`, including a control
  using the original node order to separate layout effects from other changes.

This branch does **not yet establish that Aster is faster than OSR**. Run the
experiment and inspect both agreement and latency before drawing that conclusion.
Elevation, contraction hierarchies, dynamic closures, turn-restricted driving,
arbitrary indoor endpoint matching, and transit integration are not implemented.

## Architecture

```mermaid
flowchart TD
  PBF["OSM PBF"] --> OSR["Pinned OSR extractor"]
  OSR --> Export["Static profile state export"]
  Export --> IFC["IFC cuts on physical node union"]
  Export --> Base["Original-order control"]
  IFC --> CSR["Partition-ordered profile views"]
  CSR --> Map["Shared country file and read-only map"]
  Map --> Search["Foot, bike and riding/pushing queries"]
```

**Partitioning is offline.** The runtime speed benefit being tested comes from
using the resulting layout during searches; it does not run flow cuts per query.
Contiguous file offsets and virtual addresses improve the opportunity for cache
and page locality. Actual physical page placement remains the operating system's
responsibility.

Only the partitioner's topology projection is symmetrized and deduplicated.
The routing graph preserves directed profile connections, their costs and
durations, parallel ways, level transitions, and geometry references. The
static bike profile shares the identical outgoing arcs of its two native
direction states; bounded coordinate queries retain virtual direction labels
where native retry semantics require them.
The order is for runtime locality; it is not a contraction-hierarchy rank.

## Build and test without the transit backend

```bash
cargo test --locked --manifest-path src/aster/Cargo.toml
cargo clippy --locked --manifest-path src/aster/Cargo.toml --all-targets -- -D warnings
cargo build --release --locked --manifest-path src/aster/Cargo.toml --bin aster
```

The standalone package is `catenary-aster`, and its library name is `aster`.
The backend reexports it as `catenary::aster`. A root-package `aster` binary is
also registered, but the standalone manifest avoids building database and
transit dependencies when developing the street router.

The runtime has no dependency on OSR, C++, InertialFlowCutter, or an OSM parser.
Those are offline build/import tools. The formats are designed and tested on little-endian
64-bit Linux.

## Build an OSR-derived routing file

Install GCC 14, CMake, oneTBB development files, zlib, bzip2, Expat, and the
normal native dependencies used by `osr-ffi`. The experiment workflow records
the complete installation command.

```bash
export CARGO_TARGET_DIR="$PWD/.aster-target"
export CC=gcc-14 CXX=g++-14 OSR_BUILD_JOBS=2
cargo build --release --locked --manifest-path tools/aster-bench/Cargo.toml
cargo build --release --locked --manifest-path src/aster/Cargo.toml --bin aster
```

The first build configures the exact OSR revision used by the comparator. Locate
its Cargo output directory; Cargo versions have used both of these layouts:

```text
.aster-target/release/build/osr-ffi-<hash>/out/
.aster-target/release/build/osr-ffi/<hash>/out/
```

The desired directory contains `build/CMakeCache.txt`. Pass it to the helper:

```bash
python3 tools/build-aster-native.py \
  --ffi-build-dir <osr-ffi-output-directory> --output-dir work/native --jobs 2
```

The helper reuses `osr-ffi`'s configured, compatibility-patched native build and
compiles the exporter and upstream IFC adapter. It checks dependency pins and
subprocess failures. If the FFI build used `OSR_SOURCE_DIR`, also supply that
original checkout as `--osr-source-dir` so the source pin can be verified.

For an input PBF:

```bash
work/native/bin/osr-extract -i region.osm.pbf -o work/region/osr

work/native/bin/aster-osr-export \
  --osr-dir work/region/osr --output work/region/foot-export --profile foot

work/native/bin/aster-ifc-order \
  --input work/region/foot-export --output work/region/foot-order \
  --leaf-size 4096 --threads 1

.aster-target/release/aster import \
  --input work/region/foot-export --output work/region/foot.aster \
  --order work/region/foot-order/order.u32 \
  --partitions work/region/foot-order/partitions.u32

.aster-target/release/aster info --graph work/region/foot.aster
```

Use `--profile bike` to export OSR's **BikeFast** profile. Defaults are OSR's
1.2 m/s walking and 4.2 m/s cycling. The exporter supports `--speed`; changing a
profile or speed requires reexporting its weights. Walking generalized cost
can include road preferences and fixed penalties in addition to travel time.

After importing both profiles from the same native dataset, publish one file:

```bash
.aster-target/release/aster pack \
  --foot work/region/foot.aster --bike work/region/bike.aster \
  --output work/region/germany.aster

.aster-target/release/aster info --graph work/region/germany.aster
.aster-target/release/aster info --graph work/region/germany.aster --profile bike
```

Packing compares the native revision and available source hashes, validates
native node coordinates across profiles, and shares only exact geometry. It
preserves f64 coordinates, profile weights, directed arcs, policy flags, and
partition orders. Identical endpoint roles are combined and stored in compact
8-byte records. Spatial leaves hold up to eight segments. The emitted storage
report separates shared bytes, each profile's bytes, and headers/alignment.

`--identity-order --partition-size 4096` produces the experimental control;
it does not run or pretend to implement IFC. An IFC order always has
`order[new_id] = old_id`. Import rejects non-bijections, invalid indices, and
incomplete or overlapping partition ranges.

The importer and native partitioner are offline tools and retain substantial
working state. Runtime mmap usage does not imply that preprocessing Germany
fits in the memory needed by one city. The workflow downloads Germany once,
extracts one countrywide OSR graph, and applies IFC once to the union of physical
native nodes and connections. It projects that order into each complete profile
graph. City landmarks select benchmark queries; they do not cut the routing
graph into city files. The final shared file contains both complete profiles
and all of their cross-partition arcs. The profile-specific files are build
intermediates and remain readable for compatibility. Preprocessing requires enough RAM and disk for the
national export, partitioner, indexes, and graph files. Import reads each native
array directly into aligned records and permutes nodes in place to avoid
retaining duplicate multi-gigabyte buffers.

## Public Rust API

### Load once and share the graph

```rust,no_run
use std::sync::Arc;
use aster::{GraphBundle, SearchWorkspace};

fn example() -> anyhow::Result<()> {
    let dataset = GraphBundle::open("work/region/germany.aster")?;
    let foot = Arc::new(dataset.graph("foot")?);
    let bike = Arc::new(dataset.graph("bike")?);
    let mut workspace = SearchWorkspace::with_cache_limit(64 * 1024 * 1024);
    // Both views share one mmap. Give each worker its own workspace.
    Ok(())
}
```

`Graph::open_profile(path, "foot")` and `Graph::open_profile(path, "bike")`
are convenient when only one view is needed. `Graph::open`/`load_graph` still
open legacy v1 and single-profile v2 files; a multi-profile file requires an
explicit selection. The CLI accepts `route --profile foot|bike`, or
`route --profile bike-with-dismount` to use both views in one query.
`Graph::states_for_osr_node` uses a mapped index in v2, so cross-profile state
lookup does not allocate a country-sized hash map. A shared file alone does
not make every pedestrian edge legal for someone pushing a bicycle; mode
changes must respect the recorded bicycle and pedestrian access policy.
`BicycleRouter` implements those mode changes; [BICYCLE.md](BICYCLE.md) covers
the API, costs, route instructions, and conservative access cases.

`Graph::open`/`load_graph` validate the header, all section bounds, every CSR and
partition index, the spatial tree, reverse-edge uniqueness, and the stored A*
lower bound. This scan is O(V + E + geometry) and touches mapped pages; it is
not a lazy constant-time open. Its temporary reverse-edge validation bitmap
uses one bit per arc and is discarded. Graph arrays are not deserialized into
heap-owned copies.

Treat the graph file as immutable while readers hold mappings. `Graph::write`
writes and syncs a complete temporary sibling before atomically replacing the
destination. Never truncate or overwrite a live mapped file in place.

### Route coordinates

```rust,no_run
use aster::{Algorithm, Coordinate, MatchOptions, SearchOptions,
            SearchWorkspace, load_graph, route_coordinates,
            route_coordinates_one_to_many};

fn example() -> anyhow::Result<()> {
    let graph = load_graph("work/berlin/foot.aster")?;
    let mut workspace = SearchWorkspace::new();
    let origin = Coordinate { lat: 52.5163, lon: 13.3777 };
    let destinations = [
        Coordinate { lat: 52.5219, lon: 13.4132 },
        Coordinate { lat: 52.5076, lon: 13.3904 },
    ];

    let routes = route_coordinates_one_to_many(
        &graph, &mut workspace, origin, &destinations, MatchOptions::default(),
        SearchOptions { max_cost: 3600, ..Default::default() },
    )?;

    let point_to_point = route_coordinates(
        &graph, &mut workspace, origin, destinations[0], MatchOptions::default(),
        SearchOptions {
            algorithm: Algorithm::AStar,
            max_cost: 3600,
            keep_predecessors: true,
            ..Default::default()
        },
    )?;
    Ok(())
}
```

The equivalent command accepts repeated `--to` options for one-to-many:

```bash
.aster-target/release/aster route --graph work/berlin/foot.aster \
  --from 52.5163,13.3777 --to 52.5219,13.4132 --to 52.5076,13.3904 \
  --max-cost 3600
```

The CLI and library default to no explicit cost limit. Use `--max-cost` when a
bounded local search is wanted; the one-hour value in this example is not a
countrywide routing limit.

### Route already matched endpoints or graph nodes

`match_coordinate` returns reusable `MatchedLocation` values containing origin
`source_seeds`, destination `target` connectors, and snapping information.
`search_one_to_many` and `search_point_to_point` accept those connector arrays
directly, without repeating geometry matching. A pure node endpoint is simply
`Seed { node, ..Seed::default() }`.

```rust,no_run
use aster::{SearchOptions, SearchWorkspace, Seed, Target,
            load_graph, search_one_to_many};

fn example() -> anyhow::Result<()> {
    let graph = load_graph("work/region/foot.aster")?;
    let mut workspace = SearchWorkspace::new();
    let origin = [Seed { node: 12, ..Default::default() }];
    let targets: Vec<_> = [50, 91, 120].into_iter().map(|node| Target {
        connectors: vec![Seed { node, ..Default::default() }],
    }).collect();
    let routes = search_one_to_many(
        &graph, &mut workspace, &origin, &targets,
        SearchOptions { max_cost: 3600, ..Default::default() },
    )?;
    Ok(())
}
```

Node and arc IDs belong to one imported ordering. They are not OSM IDs. Cached
matches must be discarded when replacing the graph. The workspace detects a
change of graph instance automatically and clears its labels. A* accepts one
target, which can have multiple legal endpoint connectors; multi-target A* is
rejected explicitly.

## Search contract and limits

The low-level fixed-seed objective is lexicographic `(generalized cost, duration)`.
Coordinate routing first selects the closest reachable candidate ways using the
pinned native policy, then minimizes that pair within their endpoint connections.
The result includes `cost`, `duration` in seconds, `distance_mm`, and optionally original
directed `arcs` in forward travel order. `None` means no route within the
matching/cost constraints. Arithmetic overflow cannot create a cheap path.

`max_cost` is inclusive and includes both endpoint legs. Native OSR's compared
final-result bound is exclusive; the benchmark translates `max_cost - 1`
explicitly. `max_duration` filters the resulting optimum; it does **not** ask
for a more expensive route satisfying a resource constraint. Such a constrained
search would need multiple labels per state.

Backward search traverses incoming references using the original forward
edge weights. For low-level searches, supply destination-side seeds and
origin-side target connectors. For coordinate one-to-many backward queries,
`from` is the common destination and the target list contains the origins.

Predecessor storage is optional. Coordinate pairs less than eight metres apart
use native OSR's fixed 60-cost, 60-second proximity result when the query root
has a usable match, even if the other endpoint has none. This native shortcut
bypasses the graph cost bound; its
`arcs` vector is empty and connector indices are `usize::MAX`. Other coordinate
routes go through endpoint attachments, including two positions on the same
segment. No additional same-segment shortcut is invented. The current result
is a routing-cost and graph-arc API, not a complete turn-by-turn or
rendered-polyline API. `Graph::segment_points`
exposes the geometry for full graph arcs, respecting each arc's reverse flag.

Each workspace retains up to 64 MiB of label arrays by default, trimming least
recently used partitions between calls. A single active query can exceed that
retention budget. The partition lookup table uses O(number of partitions)
entries, while active labels use O(nodes in touched partitions). Query epochs
avoid clearing a graph-wide label array. `workspace.stats()` reports touched
partitions, active/retained label bytes, pops, relaxations, and queue peak.

A* uses a conservative cost-per-metre bound verified against **every directed
arc**, combined with spherical chord distance and endpoint costs. OSR rounds
short edges to integer costs; a zero-cost moving edge can make the global
bound zero. A* then safely falls back to Dijkstra ordering. The experiment
records the bound so a degenerate heuristic is visible.

## Compatibility boundaries

The exporter directly calls pinned OSR `foot<false>::adjacent` or
`bike<kFast, 0>::adjacent`. It does not duplicate OSM tag interpretation in Rust.
Walking states contain raw indoor level codes. The static cycling export
stores one canonical state per native node because both incoming directions
have identical future edges and destination feasibility. A work queue closes newly discovered level/elevator
states during export.

The pinned OSR walking key aliases unspecified level and explicit level zero,
although some native transition tests distinguish their raw values. Aster
preserves distinct raw states. It therefore does not promise exact parity for
every indoor/ground-level interaction. The benchmark reports discrepancies and
does not publish a speedup for a query whose reachability, cost, or duration
differs.

Coordinate matching follows the pinned native candidate policy: consider every
profile-feasible way within the initial radius (100 m by default). Match origins
and destinations independently, and retry an unmatched role at doubled radii up
to four times. A matchable but disconnected nearest way does not hide another
feasible way in the same radius. The routing layer adds origin candidates in
distance order, freezes each target
at its first reachable stage, and selects its first reachable destination way.
It does not substitute a farther road solely for a cheaper route. Failed routing
does not cause the matching radius to expand.

`MatchOptions::radius_doublings = 0` enforces a strict radius; a finite
`max_candidates` explicitly caps the nearest usable ways per endpoint role.
The CLI exposes these as `--match-radius-doublings 0` and `--match-candidates N`.
An explicit limit of one is useful when the application requires nearest-way
snapping, but can report no route from a small disconnected component despite
nearby connected streets. Geometry projection and endpoint distances use the
pinned OSR planar metric, then round endpoint distances through native `float`
storage before whole-metre cost truncation.

Coordinates carry no explicit indoor level, matching OSR's unspecified-level
requests. Profile-feasible ways at non-ground levels can supply attachments;
their exported routing states retain native level transitions. Explicit indoor
level selection is still unsupported. Native component IDs are stored in the
existing segment record only when the `native_way_components` metadata flag is
set; older graph files remain readable without component pruning.

Bounded coordinate stages reproduce native OSR's minimum search horizon and
component retry rules. They scan the bounded frontier even when an individual
target settles earlier, so A* does not prune that compatibility scan. Unbounded
coordinate queries and fixed-seed A* can still use the admissible geographic
heuristic. Candidate stages currently repeat searches over origin seed prefixes;
query work counters aggregate all stages, touched partitions count their union,
and active label bytes report the peak stage before cache trimming.

For canonical cycling graphs, bounded strict-native coordinate stages keep
two virtual incoming-direction labels per physical state in the touched
partitions. A higher-cost native direction can reach the search limit even
when the minimum-cost direction does not; this affects native candidate
retry decisions. Virtual labels preserve that behavior without duplicating
stored states or arcs. Ordinary fixed-seed searches, unbounded coordinate
queries, and the mixed riding/pushing profile use one label per mode/state.

End-to-end coordinate parity and search-kernel parity remain separate experiment
suites, and every disagreement remains visible. The primary matched suite feeds
equivalent native OSR attachments to both graph layouts and the comparator.

Geometry includes dangling approaches beyond a way's first or last routing
node. Such a terminal segment has only the endpoint connectors that actually
exist; its non-routing end is marked with `u32::MAX`. No invented connection is
added at the street tip. Ways with no native routing node remain unmatchable,
as they are in the underlying OSR graph.

V1 keeps OSR's integer metre edge distances and per-edge duration saturation,
but accumulates query cost/duration in checked `u64` arithmetic. Native OSR's
total duration saturates at 65,535 seconds. The local experiment's cost limits
and distances are intended for minutes-long journeys, not multi-day routes.

## Format and extension points

A shared v2 `.aster` file contains a dataset header, profile directory, shared
segment geometry/points/spatial lookup, and profile-specific routing arrays.
Segment costs use a small per-profile dictionary. Endpoint records contain a
state and role/side bits; their segment is implicit in the offset index.
The legacy v1 loader is retained, and standalone import still produces v1
intermediates. See [FORMAT.md](FORMAT.md) for exact record sizes and accounting.
All integer records are fixed-width little-endian. Pointers and Rust container
layouts are never serialized. Unknown format versions are rejected.

Elevation can later attach to stable way segments and produce new directional
weights. A hierarchy can later be a separate index over this graph, with its
own rank, shortcut-unpacking data, and snapshot identity. Neither extension
should overload the locality permutation or silently reinterpret v1 weights.

The current profile and partition provenance include these pins:

| Component | Revision |
|---|---|
| [osr-ffi](https://github.com/catenarytransit/osr-ffi) | `25374c7a136531ecca56ff938a0c3fb7237d7113` |
| [MOTIS OSR](https://github.com/motis-project/osr) | `d53c174408a859f29be7bd5cfbf176cf9649cd06` |
| [InertialFlowCutter](https://github.com/kit-algo/InertialFlowCutter) | `f3730a164dfd2731914a51a5be791a22e8265f72` |

The offline native directory contains the OSR MIT and IFC BSD-3-Clause notices.
See [native/README.md](native/README.md) for exact interchange records and
[the Germany experiment](../../benchmarks/aster-germany/README.md) for corpus,
benchmark methodology, reproducibility, and output interpretation.
