# Immutable Maple snapshot migration

This is the shadow-export and indexed-read phase of the file-backed storage transition. PostgreSQL is still
the authority for successful production attempts, and Maple still performs its
existing ingestion. A shadow export after production assignment builds an
immutable generation. No schema migration or destructive active-row deletion
is included.

## Try on one server

Set the same absolute `MAPLE_SNAPSHOT_DIR` for Maple and each reader (Birch,
Ramonda, Aspen, Spruce and Gentian). Leave it unset for unchanged SQL reads.
Use a local filesystem with atomic rename and enough temporary space for the
new generation. Run Maple normally. New successful imports export snapshots;
existing attempts remain in PostgreSQL until they are naturally reimported.
A failed export leaves the successful SQL import usable. To disable the pilot,
unset the variable and restart readers. Do not remove the PostgreSQL tables.

The directory contains hashed feed and attempt names with a JSON manifest,
sorted table files and per-object BLAKE3 hashes and byte lengths. The file names
are immutable per generation. To replicate, copy into a staging directory on
the destination filesystem, check all hashes and sizes, flush and atomically
rename into the final generation path. Never rsync in place to a mapped file.
This PR does not provide an object-store distributor or a distributed catalog.
The offline `maple_store::verify_complete_attempt` API streams every declared
object, checks required section presence, identity, length and BLAKE3 digest,
and returns the manifest digest for a future replica-acknowledgment protocol.
A successful verification does not authorize SQL deletion.

## File layout and memory

`MAPLET01`: 8-byte magic, little-endian u64 payload length, sorted records
(u32 key length, UTF-8 key, bincode payload), followed by Elias–Fano row offsets
(including the final sentinel). Elias–Fano stores the sequence count, maximum,
low-bit width, low bits, unary high bits and select checkpoints every 64
entries. The trip directory is indexed by trip ID; an additional keyed table
indexes itinerary IDs using Elias–Fano ordinal lists. `departure_starts.bin`
indexes each itinerary by nondecreasing GTFS start seconds (Elias–Fano) and
aligned little-endian u64 trip ordinals. The seek iterator performs binary
lower-bound search on the encoded timestamp sequence and only decodes
selected trip records. Equal times and >24-hour GTFS times are preserved.
A static nearby request derives conservative inclusive start windows from
each selected stop offset and all existing service-day anchors (local noon
minus 12 hours). Realtime requests deliberately retain complete candidates.
Shared stop structures
and packed timing variations retain Maple v2's existing encoding.
Château and feed-attempt provenance live in the manifest. Calendar weekdays
use a seven-bit mask.

New exports additionally write:

| Object | Key / layout | Purpose |
| --- | --- | --- |
| `stop_columns.bin` | stop ID → packed stop-major columns | Native stop lookup, retaining repeated occurrences |
| `structure_patterns.bin` | structure ID → timing index and itinerary ID | Join only matching timing variants |
| `pattern_metadata.bin` | itinerary ID → metadata and route type | Exact-source route/direction/coach filters |
| `legacy_patterns.bin` | itinerary ID → packed legacy rows | Legacy-only and dual-written patterns |
| `legacy_stop_postings.bin` | stop ID → Elias–Fano pattern ordinals | Reverse lookup without an itinerary scan |
| `directions.bin` | direction ID → rows | Direction-pattern lookup |
| `stop_directions.bin` | stop ID → Elias–Fano direction ordinals | Reverse direction lookup and nearby selection |
| `shapes.rtree` | packed STR R-tree | Bounding-box candidate queries |

Earlier snapshots have none of these optional objects and fall back for those
reads. Reimport to produce the new sections; never modify a published
generation in place.

### Shapes and LOOM

`shapes.bin` is the canonical shape table, including source-independent
geometry and route memberships. `shapes.rtree` has an eight-byte
`MAPLERT1` magic, little-endian u64 node count and root ordinal (u64::MAX for
an empty tree). Each 48-byte node contains four little-endian f64 coordinates
(min x, min y, max x, max y), a u64 first ordinal, and a u64 child count.
Leaves have zero children and point to shape ordinals; internal nodes point
to contiguous child ranges. The root is last and fanout is at most 32.
STR bulk loading sorts envelopes rather than geometries. Empty geometries
are still present in the shape file, but absent from the tree. Use two
envelopes for a dateline-crossing query.

`ShapeSnapshot::open(feed, attempt, chateau, source_id)` pins one immutable
generation. `rows()` yields one decoded shape at a time in shape ID order;
`row(ordinal)` supports random access; `visit_intersecting(bounds, callback)`
streams envelope candidates without materializing a result vector. A LOOM
adapter can feed these rows to a graph builder, or serialize them to its
input stream. Preserve the shape's route associations and exact feed/attempt
identity. Spatial candidates require exact geometry refinement, and the
caller applies mode and `allowed_spatial_query` policies. The tree does not
replace PostGIS clipping, simplification, geography distances or MVT encoding
yet. No LOOM executable integration or benchmark is included.

Readers use read-only file-backed mmap without prefaulting or copying the
mapped bytes to a Vec. The bounded weak mapping cache shares mappings across
overlapping requests but cannot keep unlinked generations alive after the
last reader finishes. Readers decode only matching records and the existing
API result DTOs. Across Linux processes, the same local inode shares physical
file-cache pages. Separate copies of the same file do not necessarily share
pages.

RSS counts shared pages in every process and cannot be summed as physical
memory. Compare PSS, private dirty, shared clean, cgroup memory and cold/warm
page faults. Example (run as the appropriate user):

```bash
for pid in $(pgrep -x 'birch|ramonda|aspen|spruce|gentian'); do
    echo "PID $pid"
    grep -E '^(Rss|Pss|Shared_Clean|Private_Clean|Private_Dirty):' /proc/"$pid"/smaps_rollup
done
```

Test with multiple readers concurrently and repeated imports. Ensure retired
files disappear from `lsof +L1` after in-flight requests finish.

## Transition behaviour

* A reader resolves the active source attempts using the PostgreSQL catalog.
  It excludes SQL rows only for the exact feed-attempt/table it successfully
  queried from disk. Missing or unreadable files fall back to SQL. IDs reused
  across retained timetable attempts must not be globally deduplicated.
* New imports publish a full directory atomically. Existing snapshot
  directories are never overwritten. Successful cleanup prunes retired
  snapshot generations for that feed under the existing feed lock. It uses the
  same retained-attempt set as SQL cleanup; future/historical date ownership
  remains unchanged.
* Birch's ID-based shape endpoints, route geometry and stop board shape lookups
  use the shared reader. Tile/spatial-geometry queries still use PostGIS.
* Nearby and stop departure handlers use mapped trip/calendar reads where
  available. The trip-major v2 timing reader also has a file-backed path.
  Native stop-major and legacy stop/itinerary queries and direction rows now
  resolve through mapped indexes, including nearby priority direction
  selection. Spruce uses the same stop-first itinerary metadata reader as
  Birch. Station discovery, direction metadata, route/agency lookup and
  final departure enumeration/sorting remain in existing code. Static nearby
  start-time seeks use the new index; realtime and frequency-aware boards
  retain complete candidate selection.
* Aspen's principal trip-ID resolution, selected provider paths and shape
  trajectory lookup use the transition reader. Special short-name/block/
  substring matching, other SQL readers and realtime cache invalidation remain.
* Gentian streams the mapped trip postings and reads native/legacy timings
  one pattern at a time for an exact input attempt. It retains PostgreSQL for
  stops, metadata, calendar/transfer and other compilation stages. The legacy
  compiler fallback is preserved for incomplete chateau-scoped patterns.
  If a mapped source fails partway through enumeration, abort compilation
  rather than emit duplicate transports via a mid-stream retry.

## Before deleting live SQL rows

Keep this as a shadow/dual-write pilot until all direct SQL readers have been
migrated. Per-feed retirement must be coordinated with reader deployment,
schema integrity and publication to every required replica. A local file
existing on Maple's machine is insufficient proof that other services can
read it. There is deliberately no flag that deletes active SQL rows yet.

Measure parity on Network Rail, Swiss national rail, SNCB and an urban bus feed,
including future-date overlapping imports, cancelled and additional trips,
after-midnight and DST service days, frequency services, skipped stops,
duplicate IDs across attempts, and missing/corrupt snapshot fallback. Run the
existing nearby PostgreSQL benchmarks with and without the pilot. Record file
bytes, import throughput, peak build RSS, per-process PSS/private dirty, query
p50/p95/p99, and Gentian build time. Validate a retired generation while a
reader still has it mapped.

### Remaining retirement blockers (active source rows)

| SQL data | Known remaining consumers / operations |
| --- | --- |
| Trips | Aspen route/name and provider-specific reconciliation; Birch block queries; Globeflower; Edelweiss SQL metadata |
| Native/legacy timing | Gentian bus footpath pruning; Edelweiss SQL metadata; OSM ranking; Globeflower and provider-specific paths |
| Calendar / exceptions | Gentian compilation and other direct readers, including Birch block API |
| Directions / pattern metadata | Direction metadata and route membership queries, provider-specific matching, compiler metadata |
| Shapes / stops / routes | PostGIS tile generation, spatial discovery, route hit testing, rail corridor processing, metadata dictionaries |

The above is a deployment gate, not an allowlist. A complete transitive
reader audit, parity checks (including corrupt or unavailable replicas),
and verified replica readiness are required before deleting any active SQL
rows. Never convert an unreadable retired generation into an empty result.
Retired *non-production* attempts continue to use existing Maple cleanup.
PostgreSQL DELETE still leaves dead tuples for vacuum; this phase does not
claim immediate reclamation of existing heap or index disk space.

Next steps: native direct ingestion writers, file-backed route/station
indexes, realtime-correct departure merge iterators and frequency seeking,
remaining SQL consumer migrations, regional catalog/replication, and a
separately reviewed per-source live-row retirement migration. Drop the old
tables only after the migration audit and parity benchmarks pass.


## Native disk ingestion (no database connection)

Maple now also has an explicitly isolated native-ingestion pilot. It shares
the ordinary feed normalization, service optimization, pattern reduction
and raw-shape rules, but does not construct a PostgreSQL connection pool,
reserve a database source ID, insert into SQL, or query Elasticsearch. It
accepts an already downloaded and unpacked directory of GTFS tables:

```sh
export MAPLE_DISK_DIR=/srv/catenary/maple-disk
maple disk-ingest --feed-id f-example --chateau example \
  --gtfs-dir /srv/gtfs/unpacked/example
maple disk-list --feed-id f-example
maple disk-list
maple disk-verify --feed-id f-example --attempt <UUID>
maple disk-verify --feed-id f-example --attempt <UUID> --trip-id <GTFS trip ID>
```

The input is copied into a private working directory before feed-specific
preprocessing; it is never modified in place. Store paths must be absolute
and on a local filesystem supporting kernel file locks, fsync, and atomic
rename. The native layout is **separate** from `MAPLE_SNAPSHOT_DIR` even if both
variables name the same enclosing directory:

```text
MAPLE_DISK_DIR/native-v1/
  <BLAKE3(feed)>/
    .writer.lock
    catalog.json
    <BLAKE3(attempt UUID)>/
      manifest.json
      trips.bin
      departure_starts.bin
      pattern_postings.bin
      legacy_patterns.bin
      legacy_stop_postings.bin
      pattern_metadata.bin
      directions.bin
      stop_directions.bin
      direction_metadata.native.bin
      calendars.bin
      calendar_dates.bin
      shapes.bin
      shapes.rtree
      routes.native.bin
      stops.native.bin
      agencies.native.bin
      ...retained GTFS tables and valid empty V2 objects...
```

The UUID, feed, château, publication timestamp, feed-info date range, object
counts and acknowledged manifest digest are recorded in a per-feed atomic
catalog. This is a durable registry independent of `gtfs.source_registry`.
The existing wire manifest reserves `source_id=0` for the unregistered native
layout; this is not a physical source ID and cannot authorize SQL exclusion
or retirement. All generations are retained; catalog publication order is
**not** date ownership. No existing SQL data or published generation is
deleted. An abandoned staged transaction is removed while holding the same
kernel-managed lock on the next import. A crash after generation rename but
before catalog rename may leave an unreferenced generation; it never makes
a partial generation visible. Leave these orphaned generations alone until
an audited garbage collector is implemented.

Ingestion writes trips, exact pattern timings and stop/direction postings,
calendars, and canonical shapes directly using the same sorted MAPLET01
tables and Elias–Fano/STR indexes, without the PostgreSQL export round trip.
At this stage native timing storage uses the canonical legacy pattern
representation (not the packed V2 column encoder). Lightweight route, stop,
agency and direction metadata are directly indexed. Full GTFS working
tables, including transfers, pathways and translations when present, are
retained and verified as immutable objects so later native adapters can
migrate their additional semantics without losing the inputs. These tables
are not yet a replacement for the SQL-derived enrichments.

Publication fsyncs and hashes all objects, then verifies those hashes and
publishes the manifest digest through the catalog. `DiskStore::open_attempt`
checks the complete generation against the acknowledged digest once when
activating a generation. Its `DiskGeneration` API reads trips, stop/itinerary
and direction rows, calendars, metadata, and streaming or bounded R-tree
shape candidates directly without SQL. Native reads fail on an invalid
generation and never silently produce empty schedules. These APIs are not
wired into the previously SQL-authoritative service paths.

### Remaining steps before normal Maple can run without PostgreSQL

1. Move Atlas discovery/downloading, download deduplication, feed expiry and
   date-range retention into this catalog; schedule periodic imports against
   the disk registry.
2. Write packed V2 timing sections directly from the reducer in bounded
   batches rather than using PostgreSQL as the sort/staging engine.
3. Add complete disk-native routes, stops, OSM station matching, transfers,
   agencies, rail corridor and spatial enrichment. Preserve service-date
   ownership and separate mutable spatial eligibility from immutable rows.
4. Switch Aspen, Gentian, Birch, Spruce and all other consumers to the
   disk-authoritative catalog with pinned generation identities. Add
   replication acknowledgments, recovery and explicit retention before
   enabling retirement.

Do not use `disk-ingest` as a production replacement for the scheduled
Maple job yet: it does not update any PostgreSQL service and is not a drop-in
replacement for Atlas or the downstream spatial/search pipelines. Continue
to run the existing scheduled ingestion until the reader migration and
parity checks have passed. The native integration fixture exercises direct
publication and retrieval, repeated imports, failed imports and corruption
rejection without a database server.
