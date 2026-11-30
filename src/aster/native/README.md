# ASTER offline native adapters

The runtime routing engine is Rust. These tools run only while importing data:

* `aster-osr-export` calls the pinned OSR walking or BikeFast profile to emit a
  directed graph of routing **states** with the original integer costs.
* `aster-ifc-order` calls the genuine accelerated InertialFlowCutter separator,
  recursively separates connected components, and records explicit contiguous
  leaf partitions. Directed routing arcs are never symmetrized in the export;
  only the temporary partitioning topology is undirected.

## Build

First build the `tools/aster-bench` consumer in release mode. This builds the
repository's pinned `osr-ffi`, including its patched native OSR checkout and
dependencies. Then locate its `target/release/build/osr-ffi-*/out` directory:

```sh
python3 tools/build-aster-native.py \
  --ffi-build-dir /path/to/osr-ffi-build/out \
  --output-dir /path/to/aster-native --jobs 2
```

The directory can also be the `out/build` CMake build directory. When the FFI
was built with `OSR_SOURCE_DIR`, supply that same environment variable or
`--osr-source-dir /path/to/original/osr`: FFI source staging deliberately omits
Git metadata. The script verifies the revision and unmodified routing sources.
`--ifc-source-dir` optionally reuses a clean checkout at the required IFC pin.

The outputs are `bin/osr-extract`, `bin/aster-osr-export`,
`bin/aster-ifc-order`, their licenses, and `manifest.json` with SHA-256 hashes.
The builder preserves the existing FFI CMake hook and adds the exporter through
a wrapper hook. It does not modify the original OSR checkout. Rebuilding the
FFI may replace its generated hook; rerunning this builder restores the target.

The tools require a C++23 compiler for OSR (GCC 14 is used in the experiment),
CMake, and oneTBB development files. The IFC adapter does not need KaHiP,
RoutingKit, or readline. It compiles the small set of upstream implementation
files actually used by the separator.

```sh
/path/to/aster-native/bin/osr-extract -i germany-latest.osm.pbf -o osr-germany
/path/to/aster-native/bin/aster-osr-export \
  --osr-dir osr-germany --source-osm germany-latest.osm.pbf \
  --write-cycling-policy osr-germany/aster-cycling-policy.bin
/path/to/aster-native/bin/aster-osr-export \
  --osr-dir osr-germany --output foot-export --profile foot
/path/to/aster-native/bin/aster-osr-export \
  --osr-dir osr-germany --output bike-export --profile bike
/path/to/aster-native/bin/aster-ifc-order \
  --profile-input foot=foot-export --profile-input bike=bike-export \
  --output shared-order --leaf-size 4096 --threads 1
```

This runs genuine IFC once on the physical native-node union, then writes
`shared-order/foot` and `shared-order/bike` permutations and partition offsets.
`shared-order/physical` records the common physical order and cut provenance.
Each level/profile state remains in its directed routing graph; projection
changes locality only. Leaf size counts physical nodes, so a profile leaf may
contain more routing states. The older `--input EXPORT --output ORDER` form
remains supported for standalone single-profile experiments.

Profile speed is fixed at import time: defaults are native OSR floats 1.2 and 4.2 m/s; `--speed`
supports the same ranges as osr-ffi. Output directories must be empty. Metadata
is written last, so failed exports cannot look like complete graphs.

Generate the cycling policy before deleting the source PBF or fingerprinting
the shared native bundle. Each subsequent profile export automatically reads
`aster-cycling-policy.bin` from its native directory; `--cycling-policy FILE`
can supply an explicit path. A missing policy remains supported for strict
native foot/bike comparisons, but the metadata then has `cycling_policy: false`
and mixed bicycle/pushing routing must reject the graph.

## Interchange format, version 1

Files contain headerless, little-endian fixed records. The exporter checks its
host byte order and floating-point representation. IDs are zero-based.
`u32::MAX` marks an absent native node on a dangling geometry segment; it is
never an actual graph/segment/point ID. Padding and reserved fields are zero,
except the segment's final field when `native_way_components` is true.

| File | Record fields, in order | Bytes |
|---|---|---:|
| `nodes.bin` | `f64 lat, lon; u32 osr_node, state, flags, reserved` | 32 |
| `arcs.bin` | `u32 source, target, cost, duration, distance_mm, segment_id, flags, reserved` | 32 |
| `segments.bin` | `u32 first_point, point_count, way, from_osr_node, to_osr_node, flags; f64 cost_speed_mps, duration_speed_mps; u32 fixed_cost, reserved` | 48 |
| `points.bin` | `f64 lat, lon` | 16 |
| `endpoints.bin` | `u32 segment, node, roles, side` | 16 |

Node state is the raw native foot level code, or canonical bike state 0.
With `canonical_bike_states: true`, both native bicycle direction labels map
to that single state. The pinned static BikeFast profile never reads incoming
direction in adjacency or destination feasibility; outgoing directed arcs
still preserve bicycle one-way restrictions. This removes duplicate states
and duplicate outgoing arcs without changing native costs or durations. Old
exports without this metadata retain direction codes 0 and 1. Native foot
level code 0 is **unspecified**, and code 33 is floor zero.
The bounded strict-native coordinate adapter retains two virtual direction
labels over the compact bicycle CSR: native retry decisions inspect whether
either directional frontier reaches its search limit, including dominated
alternatives. This runtime compatibility detail does not duplicate stored
states or arcs. Ordinary shortest paths and mixed bicycle routing use one
label lane per graph state.
Arc flag bit 0 means the geometry is traversed backward. Arc costs, durations,
and lengths come directly from `Profile::adjacent`; lengths convert checked
whole metres to millimetres. Native duration is saturating u16 seconds, stored
in a u32 field without changing its value. Costs are generalized costs, not
necessarily elapsed seconds.

Segment flags are forward allowed (1), backward allowed (2), and unspecified-level
coordinate matching eligible (4). Geometry is ordered by increasing native way
position. Besides segments between routing nodes, leading/trailing way geometry
is retained, including ways with just one routing node. An absent routing node
at a dangling end is `u32::MAX`, with no endpoint record for that side. Ways with
no routing nodes cannot attach to the OSR graph and are omitted. Partial-edge
cost is `fixed_cost + round(floor(distance_metres) /
cost_speed_mps)` and duration uses `duration_speed_mps`, matching the native
profile's distance truncation and positive-number rounding. Endpoint attachments
do not add the entry node's full-arc cost. Endpoint roles are origin (1) and
destination (2); side 0 is the segment's first point and side 1 its last point.
Source and destination roles for the same segment, node and side are combined
into bitmask 3. Endpoint consumers must test role bits, not compare the entire
role value to 1 or 2.
With metadata `native_way_components: true`, the segment's final `reserved`
field carries OSR's native `way_component_` ID. Matching uses these IDs to
apply native component filtering while trying candidates in distance order.
The flag preserves compatibility with older files whose zero reserved field
did not describe a component.

### Bicycle pushing policy

The native bicycle profile has no owned-bicycle dismounting state. Its pinned
tag parser also does not distinguish `bicycle=dismount` from a missing bicycle
override, so the original PBF supplies a separate policy. This does not alter
the strict native graph used for performance/parity comparisons. Instead,
`cycling_policy: true` and `cycling_policy_version: 1` mark policy bits embedded
in the existing node, arc and segment flag fields:

| Bit | Value | Meaning |
|---|---:|---|
| 8 | 256 | Pushing a bicycle is allowed |
| 9 | 512 | Riding a bicycle is allowed, subject to the existing directed arc |
| 10 | 1024 | A way or incident node explicitly requires dismounting |
| 11 | 2048 | Genuine native foot access, without the bike-only walking fallback |

Segment bits describe the native way. Node bits describe the native node.
Arc permissions intersect the way and both incident nodes; dismount reasons
are combined. Partial-coordinate connectors must check both segment and
endpoint-node permissions. A foot arc's existence alone is insufficient:
native foot routing can use some bike-only ways with a 90-unit penalty.

`bicycle=dismount` disables riding. `bicycle:pushing=no` disables pushing even
where the way otherwise permits walking. Explicit pushing permission can
allow pushing on a `bicycle=no` way; otherwise ambiguous bicycle prohibitions
are conservatively excluded from pushing. Walking permission is always
required. Unknown or narrow barriers require an explicit passability tag;
ordinary gates, bollards and entrances retain native access restrictions.
These static policies do not interpret time-dependent access conditions.

Native OSR may discard a degree-two node whose only additional restriction is
`bicycle=dismount` or `bicycle:pushing=no`. The policy pass retains such raw
node restrictions and applies them conservatively to containing ways. This
can extend a required walking section beyond the original node; it prevents a
contracted edge from silently bypassing the instruction. Source-object order
does not affect this pass. Every native way must occur in the source PBF.

The sidecar has a 40-byte little-endian header (`ASTRCY01`, four `u64` values:
node count, way count, node-ID fingerprint, way-ID fingerprint), followed by
one byte per native node and one byte per native way. Each byte is the flag
word shifted right by eight. ID fingerprints are deterministic FNV-1a over
little-endian native OSM IDs and detect an index-map mismatch; they are not a
replacement for the bundle's SHA-256 verification. The extraction manifest
records the source PBF SHA-256 and includes this file in its per-file hashes.
Malformed, truncated or mismatched sidecars fail export. Output is published
by rename only after generation and source-way coverage checks succeed.

The ordered output contains:

* `order.u32`: `new_state_id -> original_state_id`.
* `partitions.u32`: exclusive leaf boundaries, starting at 0 and ending at N.
* `metadata.json`: revision, partition method, seed, threads, leaf size, actual
  IFC cut count, and recursion depth.

Disconnected components are separated before invoking IFC. For each connected
region larger than the leaf size, the adapter calls
`flow_cutter::ComputeSeparator<aster::sequential_ifc_factory, ...>`. The factory
uses the pinned upstream accelerated IFC implementation and all eight upstream
inertial projection orders. It visits those cutters serially, retaining one
flow/search state at a time. Setting a single thread in upstream `MultiCutter`
alone does not achieve this: it still allocates all cutter states. The wrapper
preserves the upstream node-minimum-expansion objective, balance test, per-cutter
seed and deterministic `(score, cut size, cutter ID)` tie-break. It changes the
cutters' scheduling, so historical permutations are not a compatibility promise.
`--threads` bounds upstream work such as projection construction; flow cutter
states remain serial. The metadata records both settings.

The adapter passes views of the existing topology into IFC rather than allocating
duplicate tail/head/weight arrays, and releases parent component labels and
topology before recursive descent. These changes reduce preprocessing memory;
the current connected component and its projection orders still reside in RAM.
It recursively emits the components first and the separator last. A separator
larger than the leaf size is itself subdivided with the same procedure. Small
terminal regions may contain several disconnected vertices. No graph-sized
degree-two-chain or biconnected-core CCH reordering is applied. The metadata
states the actual number of cuts: graphs fitting into a leaf legitimately need
no cut. A non-progressing separator is an error, never a geometric fallback.

## Scope and limitations

This first importer covers static walking and BikeFast, fixed speeds, no
blocked nodes, no sharing, and no elevation. Walking, cycling, access,
direction, barriers, stairs, and elevator expansion come from OSR itself.
State discovery continues until all emitted neighboring states are present.

Coordinate endpoints use native `kNoLevel`, which means the caller did not
specify a floor. Accessible elevated footways retain matching geometry and
origin/destination endpoint records; the native profile selects the initial
level from the matched way. Raw foot level states remain distinct: native OSR's
hash key aliases unspecified and explicit floor zero, even though expansion
can inspect the original code. This is an acknowledged difference for some
indoor/level cases; the experiment must report mismatches rather than assuming
general indoor parity. OSR's whole-way matching, candidate stopping rules, and
same-way shortcuts are separate from the exported state graph and must also be
considered when interpreting coordinate-query differences.

The export/import uses u32 IDs and millimetre lengths. IFC internally uses signed
int indexes, including its vertex-split flow network; the adapter rejects a
graph exceeding that representation. Both steps need substantial preprocessing
memory on a country graph. They are not run as part of each routing request.

## Provenance

* OSR: `d53c174408a859f29be7bd5cfbf176cf9649cd06`, as pinned by osr-ffi
  `25374c7a136531ecca56ff938a0c3fb7237d7113`.
  <https://github.com/motis-project/osr/tree/d53c174408a859f29be7bd5cfbf176cf9649cd06>
* InertialFlowCutter: `f3730a164dfd2731914a51a5be791a22e8265f72`.
  <https://github.com/kit-algo/InertialFlowCutter/tree/f3730a164dfd2731914a51a5be791a22e8265f72>
* OSR profile rules: `include/osr/routing/profiles/foot.h` and `bike.h`.
* IFC algorithm: `src/flow_cutter_accelerated.h` and `src/separator.h`.

Full upstream license notices accompany these adapters in `licenses/` and are
copied next to the built tools. The adapters link/include upstream source; they
do not claim the native graph is the same format as OSR's mapped files.
