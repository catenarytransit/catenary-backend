# Gentian and Edelweiss migration to Avens

## Scope and naming

Avens is the opt-in Gentian transfer backend built on the existing Rust
`aster` crate and its shared `.aster` routing format. The source directory,
crate, import tools, and country files retain their existing names in this
experiment. A repository-wide rename is independent of the routing change.

The first migration is **offline transfer computation**. It does not switch
Edelweiss's live access, egress, direct routing, geometry, or bicycle routing.
Gentian's default backend remains OSR. Candidate builds use an explicit backend
selection and a separate output directory.

The transfer experiment has two independent questions:

1. Does external assembly reduce the cost of retaining, closing, sorting, and
   serializing all footpaths?
2. Does the partitioned Avens graph reduce the memory and time of street
   searches while preserving the transfer set?

Compare main/OSR, candidate/OSR, and candidate/Avens on the same inputs to keep
those effects distinguishable. The experiment's commands, metrics, and gates
belong with its [benchmark harness](../benchmarks/gentian-avens/).

## Compatibility contract

| Concern | Existing contract | First migration |
|---|---|---|
| Timetable reader | Gentian V6 columns, offsets, and packed footpath seconds | Preserve the V6 layout and directed transfer semantics |
| Transfer engine | OSR computes directed stop-to-stop durations | Allow explicit Avens computation during an offline build |
| Live street engine | Edelweiss owns `Arc<NativeOsr>` | Keep OSR serving live requests |
| Stop match cache | OSR-specific native way/node IDs and graph fingerprint | Retain only genuinely OSR-derived caches, or leave all OSR match columns empty |
| Realtime identity | Catalog tied to transit schedule/identity columns | Build and validate the catalog for the candidate timetable |
| Routing companion | Index tied to the installed timetable file identity | Rebuild after copying the timetable onto its serving filesystem |
| Platform metadata | Positional array checked against stop count | Package it with the exact timetable generation |
| Deployment | Static router loaded at process startup | Start a separate candidate process/pool and switch traffic after validation |

The key separation is between a footpath's **result** and its **preparation
data**. A directed `(from_stop, to_stop, seconds)` footpath is usable by RAPTOR
regardless of which verified street router produced it. Native match candidates
are meaningful only to their own graph, profile preparation, and snapshot.

`OsrMatchGraph`, `OsrLocationMatch`, and `OsrWayCandidate` are explicitly OSR
records. An Avens state ID must never be written into an OSR node field. If a
candidate build does not preserve valid native OSR preparation data, all four
OSR match columns must be empty, including the offsets column. V6 explicitly
accepts this state. Edelweiss then obtains fresh native OSR matches using the
stop's platform metadata. Missing caches may increase initial matching work;
they do not justify accepting a fingerprint mismatch.

The streaming compiler currently clears these persisted cache columns for
**both** candidate/OSR and candidate/Avens builds. Its on-disk preparation cache
is temporary build data, not a timetable cache. Therefore the default backend
retains OSR transfer semantics but changes the amount of matching done by live
Edelweiss. Canary gates must measure fresh-match latency and load, including
cold and warmed requests. Whole-file timetable hashes are not the parity metric
when the old compiler includes native caches and the new compiler omits them.

The source contracts are in
[the V6 records and validator](../src/routing_common/timetable.rs),
[native candidate validation and fresh matching](../src/routing_common/native_osr.rs),
and [Edelweiss startup](../src/edelweiss/main.rs).

## Preserve platform and endpoint semantics

Gentian's existing compiler uses stop ID, stop name, platform code, and route
names to find the native platform. A successful match supplies an explicit
level before endpoint preparation. Ordinary Avens coordinate matching currently
has an unspecified-level API; nearest coordinates alone do not replace this
preparation step.

The transfer adapter preserves native platform/level-aware preparation against
an explicitly verified matching snapshot. It translates the completed native
candidate buckets into graph-local Avens seeds, retaining candidate order and
source/destination roles. Explicit destination levels select only that level;
raw unspecified and explicit zero remain equivalent where native OSR treats
those keys as equal. A missing exported level state or mismatched endpoint cost
fails the build. The source-role state follows native `resolve_start_node`
semantics rather than replacing the way's state with the requested platform
level.

This first stage still uses the native OSR graph for platform preparation. The
completed match records are placed on disk; Avens searches consume a bounded
cache of translated prepared endpoints. The native graph can be closed before
Avens routing begins. A completely native-independent platform matcher is a
later migration step. A platform must never silently fall back to an
unspecified level merely because an adapter lacks a preparation capability.
Countrywide street-coordinate parity does not establish station-platform
parity.

The native snapshot and Avens routing file must be immutable for the build.
The pairing manifest binds their content hashes. Avens retains the verified
open file handle through native preparation and maps that handle for routing,
so an atomic replacement of the path cannot select a different graph after
verification. Native snapshot identity is checked again at the end of the
transfer stage. See [snapshot verification and disk preparation](../src/gentian/transfer_matching.rs)
and [the mapped graph loader](../src/aster/graph.rs).

Test direct transfer edges and their bounded transitive closure separately.
The candidate radius, maximum seconds, endpoint match radius and retry policy,
walking speed, fixed penalties, and source snapshot must match for a parity
comparison. Preserve these rules:

- Transfers are directed and expressed in seconds.
- Duplicate direct pairs retain the minimum duration.
- The closure contains only directed paths within the configured duration.
- Incoming and outgoing lists retain their runtime-required duration order.
- Do not add parent/child beelines that bypass tracks, walls, barriers, or levels.
- A missing route remains missing; no straight-line duration is substituted.
- GTFS pair prohibitions and minimum-transfer rules remain separately applied
  by the timetable/RAPTOR code.

Strict native parity also retains OSR's existing fixed 60-second proximity
result for endpoints less than eight metres apart, which needs only a usable
root match and does not compare explicit levels. This is not a newly added
station shortcut. Platform/level test pairs must include distances beyond that
shortcut so they exercise graph routing. Changing the proximity policy should
be a separate, explicitly measured behavior change.

See [existing Gentian preparation and closure](../src/gentian/footpaths.rs),
[Avens prepared and coordinate matching](../src/aster/matching.rs),
[the native-to-Avens adapter](../src/gentian/avens.rs), and
[transfer rules](../src/gentian/transfer_rules.rs).

## Bounded memory is a pipeline property

Writing direct edges to disk is insufficient if closure or final serialization
recreates all edge vectors. The implemented pipeline streams the edge stages:

1. Prepare native endpoints one stop at a time into disk records, then execute
   one-to-many street searches with a bounded endpoint cache and target batches.
2. Append direct `(from, to, seconds)` records to bounded sort runs.
3. Merge and deduplicate those runs, retaining the minimum duration per pair.
4. Read a disk-backed directed CSR for closure, using one bounded search
   workspace at a time and spilling completed sources immediately.
5. Externally sort the closed edges into outgoing and incoming duration order.
6. Stream both edge columns and their offsets into a normal V6 timetable.

Increasing the worker count multiplies mutable search workspaces and endpoint
buffers even when workers share one graph mapping. Start with one worker and
measure before adding concurrency. Do not create a queue of all origins or an
unbounded queue of completed results. Budgets apply to resident sort/preparation
buffers. The routing budget limits retained partition labels between searches;
active labels for a search are not silently discarded to meet that setting.
Active label bytes and queue peaks are reported separately. Stop indexes,
schedule columns, native endpoint preparation, allocator retention, mapped
pages, and the routing-index construction phase also contribute to process
memory. These buffer budgets do not impose a process RSS cap.

Use a real disk-backed scratch directory. A tmpfs directory charges scratch
files to memory and defeats the intended bound. External runs also require
free disk for input and output runs to coexist during merging. Failed or
interrupted builds must leave the previous published generation untouched.

Report process high-water RSS, sampled anonymous/file-backed residency, elapsed
time, scratch peak, and output bytes. A reduction in anonymous allocation can
coexist with substantial page-cache usage. A sampled RSS series can miss peaks;
retain a kernel high-water measurement. A cgroup memory limit is an independent
enforcement mechanism, not a property implied by the sort-buffer setting.

## Publish complete immutable generations

The publisher atomically installs the timetable file, then Gentian writes its
companions. There is no transaction spanning the timetable, realtime identity
catalog, routing index, and platform metadata. The platform JSON is checked
for length only, so two generations with the same number of stops are
particularly easy to mix accidentally.

Full Avens builds now require an unused output path and refuse to run if the
timetable, any companion, or the transfer-build completion marker already
exists. An exclusive per-output reservation prevents two cooperating builds
from passing the empty-path check concurrently. This protects an existing
generation; it does not make the individual writes a multi-file transaction.
An interrupted staging generation must not be served. Candidate/OSR builds
must also use a separate output directory: their compatibility behavior still
allows writing an existing path.

After all four artifacts have been written, the full compiler writes
`<region>.transfer-build.json` last. This implemented schema-1 marker records:

- A generation UUID, `complete: true`, and `timetable_version: 6`.
- Timetable horizon, stop count, and closed-footpath count.
- Transfer backend, search bounds, batch size, and the three memory settings.
- Native snapshot fingerprint, Avens content hash when selected, and measured
  transfer/preparation/external-storage statistics.
- Filenames, byte counts, and SHA-256 hashes for the timetable, realtime
  identity catalog, platform metadata, and routing index.
- `routing_index_portable: false`.

The marker proves which bytes finished together when its hashes are verified;
it does not certify service parity or make an index portable. Existing
Edelweiss readers do not enforce this marker automatically. A deployment
promoter must require it, verify all required artifacts, and run reader and
canary checks before enabling traffic. See [full-build publication](../src/gentian/compile.rs)
and [streaming timetable publication](../src/routing_common/timetable_mmap.rs).

Build a candidate under a new generation directory instead:

```text
releases/<generation-id>/routing_regions.toml
releases/<generation-id>/<region>.bin
releases/<generation-id>/<region>.rt-identities.bin
releases/<generation-id>/<region>.platforms.json
releases/<generation-id>/<region>.routing-index.bin
releases/<generation-id>/<region>.transfer-build.json
releases/<generation-id>/manifest.json
```

These are proposed deployment paths, not a new reader format. Existing regional
configuration supports an explicit timetable path. Resolve that path to the
immutable generation before starting the serving process. Avoid repeatedly
resolving a mutable `current` symlink while loading separate companions.

The deployment manifest should retain the original transfer-build marker and
add the provenance and promotion evidence not yet supplied by that marker:

- Deployment schema and installed generation ID, linked to the build UUID and
  original build-marker hash; compiler commit and GTFS source/feed/attempt IDs.
- Region, profile costs, endpoint preparation policy, closure policy, source-PBF
  hash, and native extraction revision.
- Installed artifacts' byte counts and hashes, including any regenerated
  routing index and its installed timetable identity.
- Stop, trip, direct-edge, and closed-edge counts; parity/test reports,
  readiness results, and promotion state.

This additional deployment contract is still required before automated
promotion. It does not replace existing reader validation. Mark the installed
generation ready only after all mandatory artifacts and reports pass checks.
A build completion marker and an approved installed generation are distinct
states.

### Routing-index portability

The current routing-index identity includes the timetable's header, size,
modification time, filesystem device, and inode. A copied timetable has a
different identity even if its bytes and timestamps are preserved. Copy the
candidate timetable and portable companions onto the serving filesystem, then
run:

```sh
gentian --precompute-routing-index /absolute/releases/<generation-id>/<region>.bin
```

Regenerating the routing index changes its bytes and hash. The original
`transfer-build.json` therefore no longer describes the complete installed set
without an installation record. First verify the portable artifact hashes
against the original build marker. Then validate the regenerated index against
the installed timetable and either write an installed-generation manifest with
the new index hash/identity linked to the original build UUID and marker hash,
or refresh a copy of the marker while preserving that build provenance. The
deployment verifier must check this installed index generation. Never claim
that the unchanged original marker validates a rewritten index.

Validate and mark the installed generation ready afterward. A same-filesystem
directory rename preserves the relevant inode identity; a cross-filesystem copy
does not. The index can be rebuilt without a database or street graph. Do not
disable identity checking to make an uploaded CI artifact load. A later index
format can use a portable content-based generation identity.

The ordinary serving default rejects an absent or stale routing index. Retain
that behavior. `EDELWEISS_ALLOW_ROUTING_INDEX_REBUILD=1` is an explicit migration
escape hatch with startup and memory cost, not the normal promotion procedure.
See [routing-index identity and publisher](../src/routing_common/routing_index.rs)
and [the startup loader](../src/routing_common/route_manager.rs).

### Realtime identity is a separate identity

The realtime catalog fingerprint covers transit identity and schedule columns;
it deliberately does not hash every timetable byte or the footpaths. Use it for
matching realtime updates to the correct transit structures. Do not treat it as
the full deployment-generation identifier. Even when two compilations share a
realtime identity fingerprint, their street graphs and transfer sets may differ.

The candidate pool must fetch and resolve its own realtime overlays against its
own static timetable and identity catalog. Do not copy a RAM overlay from the
old process into the candidate process. Existing realtime publication pins an
immutable `Arc` for a request and reclaims older revisions after readers finish;
retain that design. See [catalog identity](../src/routing_common/realtime_identity.rs),
[source synchronization](../src/edelweiss/realtime_sync.rs), and
[realtime reclamation](edelweiss-realtime-rebuild-gc.md).

## Deployment phases and gates

| Phase | Compiler | Timetable served | Live street routing | Promotion gate |
|---|---|---|---|---|
| 0: Baseline | Pinned main/OSR | Existing generation | OSR | Capture memory, time, hashes, and representative journeys |
| 1: External assembly | Candidate/OSR | Shadow output only | OSR | Exact transfer parity and bounded-memory stress checks |
| 2: Avens transfers | Candidate/Avens | Shadow output only | OSR | Direct/closed transfer parity, platform coverage, better measured resource use |
| 3: Timetable canary | Candidate/Avens | One verified region/generation in a separate pool | OSR | End-to-end journeys, realtime, latency, and rollback drill pass |
| 4: Street shadow | Candidate/Avens | Accepted generation | OSR serves; Avens sampled separately | Access/egress/direct/geometry and API-option parity |
| 5: Street canary | Candidate/Avens | Accepted generation | Explicit Avens selection for one eligible region/profile | Production shadow gates pass and the old pool is ready |
| 6: Broader rollout | Candidate/Avens | Accepted generations | Avens for supported contracts | Gradual traffic expansion; keep old artifacts through rollback window |

Phases after the offline experiment are a rollout plan. This change does not
activate an Edelweiss Avens adapter or perform a production cutover.

### Timetable canary without a service gap

1. Keep the existing Edelweiss pool serving its current immutable generation.
2. Install the complete candidate generation at a new path and regenerate the
   routing index on the target filesystem. Verify the installed index and record
   its new hash/identity in the installation manifest linked to the build marker.
3. Start a candidate Edelweiss pool with a configuration pointing at that exact
   generation and the existing compatible OSR graphs.
4. Run strict timetable validation and representative forward/arrive-by,
   station-transfer, midnight, cancellation, added-trip, and detailed-leg
   queries. Check realtime source coverage and age against the serving pool.
5. Admit a small deterministic cohort for one region. Retain the same public
   URLs and JSON/WebSocket protocols.
6. Increase traffic only after route availability, duration, error, latency,
   memory, and realtime comparisons pass an agreed observation window.
7. On regression, send new requests back to the old pool. Drain candidate
   requests and WebSocket sessions before stopping it. Retain both generations
   until the rollback window and timetable-horizon requirements are satisfied.

The current `/health` endpoint reports that the process is running. It does not
report generation hashes or realtime freshness. Promotion must also inspect
build evidence and execute canary queries; a future readiness endpoint should
report the loaded generation, street backend, required graph availability,
validation state, and realtime freshness policy.

Existing static `Router` and `NativeOsr` instances are loaded at startup and
stored in `Arc`s. Replacing files does not reload those objects. This is why a
separate pool is the first deployment mechanism. If hot reload is added later,
publish one `Arc<RoutingGeneration>` containing the static timetable, companions,
street backend, and compatible realtime state. Each request must pin it once
through access/egress searches, RAPTOR, and reconstruction. Swapping individual
members independently could mix incompatible stop and graph IDs.

Existing page cursors contain a query hash and time anchor, not raw graph or
timetable indexes. Keep that portability, but use cohort stickiness across a
paged query where practical to avoid visibly changing journeys between
generations. Existing WebSocket sessions should remain on their original pool
while draining; cancellation must continue to reach their original worker.
See [pagination](../src/edelweiss/pagination.rs) and
[WebSocket transport](../src/edelweiss/websocket.rs).

## Live Edelweiss adapter: next implementation

Introduce a backend-neutral street routing interface beneath the existing
access, egress, direct-route, and geometry calls. It should accept endpoint
metadata, direction, profile, duration budget, speed policy, and geometry needs,
and return stable duration/distance/geometry data. It should not expose
`osr_ffi` candidate IDs to Avens or Avens state IDs to OSR.

Select a backend once for the request/region and use it consistently throughout
the journey. Configuration should explicitly identify an artifact, its supported
profiles/options, and its generation. Unsupported options should select the
known-compatible backend before routing begins; a partial journey should not
silently mix engines after a search error.

Before Avens serves live traffic, close these compatibility gaps:

- Platform identity, explicit indoor levels, and station entrance handling.
- Forward and backward one-to-many access/egress, direct routing, endpoint
  snapping/radius retries, and complete endpoint connector geometry.
- API walking/cycling speed overrides. Current Avens weights are imported for
  fixed profile speeds; scaling total generalized cost is not automatically
  equivalent when fixed penalties or access decisions are involved.
- Walking and bicycle profile semantics. Owned-bicycle dismount routing must
  be an explicit behavior change with its own tests, rather than changing the
  strict bicycle benchmark contract during a backend replacement.
- Route details, duration bounds, distance, mode instructions, empty results,
  cancellation, concurrency limits, and region/coastal selection.
- Existing metadata fields and realtime reconstruction behavior remain stable.

During shadow testing, return the OSR result to the client and run a bounded
sample through Avens in separate workers. Record discrepancies by category:
reachability, endpoint selection, duration, distance, geometry, platform/level,
and instructions. Cap sampling and concurrency so a shadow workload cannot
exhaust the production request pool or double all query work.

## Release criteria

Treat these as acceptance conditions, not measurements already demonstrated by
the small fixture:

- External OSR assembly matches main's directed direct and closed transfer sets
  for identical sources/options, with stable output ordering.
- Avens transfer preparation matches verified OSR platforms/levels and rejects
  unsupported or mismatched snapshots before publication.
- A representative real-region experiment reports lower peak memory without
  losing reachable transfers; elapsed time and disk use are reported alongside
  memory. An OOM, timeout, truncated sample, or missing parity report fails the
  experiment rather than disappearing from the summary.
- The old Edelweiss binary loads and queries the candidate V6 file with its
  proper companions. Empty native match caches exercise fresh-match fallback.
- A malformed or incomplete candidate cannot replace the serving generation.
- A standby candidate consumes an acceptable amount of total host memory while
  the old pool remains alive. Mmap sharing is measured; it is not assumed for
  different artifact inodes.
- Realtime identity/catalog checks, added trips, cancellations, and source
  freshness pass against the candidate generation.
- The rollback drill restores the old pool without requiring a rebuild or
  download, and in-flight requests retain their original generation.

Only after these checks should the default compiler backend or live street
backend change. The initial experiment leaves both production defaults on OSR.
