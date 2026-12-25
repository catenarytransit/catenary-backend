# Immutable Maple snapshot migration

This is phase one of the file-backed storage transition. PostgreSQL is still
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

## File layout and memory

`MAPLET01`: 8-byte magic, little-endian u64 payload length, sorted records
(u32 key length, UTF-8 key, bincode payload), followed by Elias–Fano row offsets
(including the final sentinel). Elias–Fano stores the sequence count, maximum,
low-bit width, low bits, unary high bits and select checkpoints every 64
entries. The trip directory is indexed by trip ID; an additional keyed table
indexes itinerary IDs using Elias–Fano ordinal lists. Shared stop structures
and packed timing variations retain Maple v2's existing encoding.
Château and feed-attempt provenance live in the manifest. Calendar weekdays
use a seven-bit mask.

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
  Stop-major lookup, station discovery, direction metadata, route/agency
  lookup and final departure enumeration/sorting are still existing code.
* Aspen's principal trip-ID resolution, selected provider paths and shape
  trajectory lookup use the transition reader. Special short-name/block/
  substring matching, other SQL readers and realtime cache invalidation remain.
* Gentian streams the mapped trip postings for an exact input attempt and
  retains PostgreSQL for stops, timing/transfer and other compilation stages.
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

Next steps: native direct writing from ingestion, file-backed stop-major and
direction/route/station indexes, stop-to-pattern seek/merge iterators, other
SQL consumer migration, regional catalog/replication, and a separately reviewed
per-source live-row retirement migration. Drop the old tables only after the
migration audit and parity benchmarks pass.
