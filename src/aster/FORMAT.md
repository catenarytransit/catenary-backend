# Aster shared routing dataset, version 2

The published dataset contains complete walking and cycling state graphs in
one immutable file. The physical street geometry and coordinate lookup are
stored once. Each profile retains its own weights, state numbering, directed
CSR, reverse references, partition boundaries, and endpoint attachments.
Sharing storage does not change legal movement or introduce mode switches.

`GraphBundle::open` validates and owns one read-only mmap. `graph("foot")` and
`graph("bike")` return views that retain the same backing map. A view remains
usable after the `GraphBundle` handle is dropped. The dataset must not be
overwritten or truncated while any view is alive; writers publish complete
files by atomic replacement.

## Dataset sections

All records use fixed-width little-endian values. Section starts are aligned
to eight bytes. No Rust collection or pointer representation is serialized.
All byte counts and offsets are unsigned 64-bit values; local routing and
geometry indexes remain unsigned 32-bit values.

The 128-byte dataset header contains `ASTER002`, version 2, endianness,
complete file length, profile count, and six `(offset, bytes)` pairs:

| Section | Record size | Contents |
|---|---:|---|
| Profile headers | 256 bytes | One directory entry per profile |
| Physical segments | 24 bytes | First point, point count, native way, from/to native nodes, native component |
| Geometry points | 16 bytes | Exact `f64` latitude and longitude |
| Spatial tree | 48 bytes | Bounds, child indexes or leaf range |
| Spatial segment IDs | 4 bytes | Permutation of shared segment IDs |
| Way segment IDs | 4 bytes | Shared segment IDs sorted by native way |

A spatial leaf references at most eight segments in the spatial segment-ID
array. Its `segment` field is the start of that range and its `reserved` field
is its length. An internal node has `segment = u32::MAX`, two forward child
indexes, and a zero `reserved` field. Bounds preserve the original f64 values.
The loader verifies tree ownership, coverage, range bounds, and geometry
containment.

Each physical segment is identified during packing by its native way,
native endpoints, component, and exact point sequence. Multiple profiles
share the segment only when those values agree. Adjacent stored polylines
also share an identical boundary point where possible. Neither operation
quantizes coordinates or merges routing states.

## Profile sections

Each 256-byte profile header begins with `ASTPR002` and contains version,
endianness, complete dataset length, the profile's conservative A* bound,
and fourteen section descriptors. The last descriptor is reserved and zero.

| Index | Section | Record size |
|---:|---|---:|
| 0 | JSON metadata | Bytes |
| 1 | Routing states | 32 bytes |
| 2 | Directed arcs | 32 bytes |
| 3 | Outgoing CSR offsets | 4 bytes |
| 4 | Incoming CSR offsets | 4 bytes |
| 5 | Incoming arc IDs | 4 bytes |
| 6 | Partition starts | 4 bytes |
| 7 | State-to-partition IDs | 4 bytes |
| 8 | Shared segment weight codes | 4 bytes |
| 9 | Segment weight dictionary | 24 bytes |
| 10 | Endpoint connectors | 8 bytes |
| 11 | Endpoint offsets by shared segment | 4 bytes |
| 12 | Native-node state lookup | 4 bytes |

A segment weight contains its f64 cost and duration speeds, a fixed cost, and
flags. Every shared segment has one dictionary code per profile. A segment
absent from a profile uses inactive flags and has no endpoint connectors in
that profile. Matching skips it. The public `Graph::segment` reconstructs the
existing `Segment` value from physical geometry and profile weights.

An endpoint connector stores its profile state ID and `role_side`: bits 0–1
represent origin/destination roles and bit 2 selects the first or last
physical endpoint. Its segment comes from the endpoint-offset array. Origin
and destination entries for the same segment, state, and side are combined
with bitwise OR. `Graph::segment_endpoints` yields decoded `Endpoint` values.

State and arc records retain every public field, including mode policy bits,
reserved values, generalized cost, duration, and directed geometry flags.
Packing remaps segment references but preserves state and arc IDs, profile
partition order, edge direction, and all cross-partition connections.

The native-node lookup is a permutation of state IDs sorted by
`(osr_node, state, state_id)`. `Graph::states_for_osr_node` binary-searches this
mapped array. No graph-sized runtime hash map is needed for cross-profile
lookup. Legacy v1 or heap-owned graphs construct the same compact index
lazily when this API is used.

The static bicycle exporter canonicalizes native direction twins in storage.
Bounded strict-native coordinate queries reconstruct those two label lanes
inside touched partition workspaces because native frontier detection uses
both directions. The file continues to store each physical directed arc once;
ordinary fixed-seed and mixed riding/pushing queries do not allocate these
compatibility lanes.

## Build, validation, and compatibility

```bash
aster pack --foot foot.aster --bike bike.aster --output germany.aster
aster info --graph germany.aster
aster info --graph germany.aster --profile bike
aster route --graph germany.aster --profile foot \
  --from 52.5163,13.3777 --to 52.5219,13.4132
```

Both input profiles must have distinct names, the same native revision, and
matching source hashes when present. Common native node IDs must identify
identical coordinates. The Germany pipeline stamps the source PBF SHA-256
on both profile exports before import.

The packer streams routing arrays from the source graphs and writes geometry
points through a temporary file. It retains geometry descriptors, spatial
construction buffers, and old/new segment permutations, rather than cloning
both countrywide graphs onto the heap. Large arrays remain mapped on open.
Validation scans the graph and geometry, so opening is not a constant-time
operation. All profiles are validated before any view is returned.

The completed temporary dataset is reopened and checked before publication.
The loader rejects overlapping sections, invalid lengths or records,
out-of-range dictionary codes, corrupt CSR and partition indexes, duplicate
spatial leaves, invalid endpoint roles, and invalid native-state indexes.
`Graph::open` retains the v1 reader and accepts single-profile v2 files. A
multi-profile v2 file requires `Graph::open_profile` or `GraphBundle`.

## Reporting storage

`aster info` and `aster pack` emit `storage` with:

- `file_bytes`: complete physical file length, counted once.
- `shared_bytes` and `shared_sections`: geometry and lookup contributions.
- `profiles`: each profile's byte count and section breakdown, including its
  JSON metadata.
- `overhead_bytes`: dataset/profile headers and alignment padding.

The accounting identity is:

```text
file_bytes = shared_bytes + sum(profile.bytes) + overhead_bytes
```

Every view's `mapped_bytes` reports the same complete dataset size. Summing
that number across profiles would count the shared file repeatedly.

V1's full binary spatial tree stored `2 × segments − 1` records, costing
approximately 96 bytes per segment before geometry or endpoint data. V2's
bucket leaves remove most of those records. Shared point sequences and
weight dictionaries remove repeated geometry and per-segment profile
coefficients; 8-byte combined endpoint records remove redundant role and
segment fields. Country-scale savings must be measured from the rebuilt
dataset rather than inferred solely from these record sizes.
