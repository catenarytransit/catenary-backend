# Phase 2b: finish direction-pattern reader migration

Direction patterns are the first physical compaction candidate. This change
moves the remaining Diesel readers onto the existing source_direction_pattern
view, with the numeric primary key modeled in Diesel and a projection preserving
the existing DirectionPatternRow DTO and wire format. Nearby priority joins use
source_id for the exact route/direction keys. Globeflower and OSM station ranking
use source-scoped views for their existing exact joins and partition keys.
Existing chateau-only spatial discovery semantics are unchanged; this is not a
behavior-changing deduplication or routing project.

## Deployment and preflight

No additional schema migration or GTFS import is required. Apply #346 and #347
first. As with their source views, every retained row must have a mapping in
source_registry. Run before replacing binaries:

    psql "$DATABASE_URL" -f scripts/source_id_direction_preflight.sql

This reports current heap/index size, index definitions, constraints,
dependencies and up to 20 unmapped feed/attempt keys. The unmapped-row
result must be empty. The query is read-only but can scan the full table;
run at low load. It does not create scratch data or modify production.
If other service roles exist, grant SELECT on existing source views as needed.

Compare results and latency with the current production binaries: nearby,
station departures, route info/export, Globeflower and station ranking.
Keep a rollback copy of the old binaries. No storage is reclaimed by this PR.

## Next physical migration (separate PR, not automatic)

Maple still performs plain batched INSERTs into direction_pattern, exact and
stale attempt deletes, whole-feed deletes and chateau reassignment. Move
these writers to a stable numeric-key storage interface before retiring the
legacy heap. Audit any external SQL consumers, constraints and dependencies
from the preflight. Build a durable compact table on the external mounted
tablespace, with PRIMARY KEY(source_id,direction_pattern_id,stop_sequence)
and equivalent secondary indexes. Keep chateau and all timing/headsign data.

Copy and validate one source at a time using a bounded transaction and
coordinating with Maple's feed lock. A compact source cannot become visible
until both readers and writers agree on its representation and row parity
is proven; avoid dual-write of the entire database. Account for WAL on
PGDATA separately from external table bytes. Do not delete the current
physical relation until the switch is validated and rollback is tested.
With 5 GB free, do not run VACUUM FULL/CLUSTER/repack on the primary volume.

Remaining scope: Maple writer/cleanup cutover and numeric physical layout
for direction_pattern; other tables' Diesel and in-memory joins are not
changed by this focused PR.
