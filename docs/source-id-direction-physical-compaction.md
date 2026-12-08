# Phase 3b: physical direction-pattern compaction

This PR is intentionally **operator-driven**, not a Diesel migration. Merging
and running diesel migration run will not move or drop any large table.

Prerequisites: #346–349 applied; successful writer/reader CI and a real feed
import; all Maple instances and maintenance/reassignment jobs stopped; tested
backup; local PostgreSQL operator access; registry reconciliation completed.
Readers, APIs, Gentian and routing services can keep reading the old heap.
The database installs a statement-level write freeze for the duration of
copy and verification to avoid lost updates and expensive dual writes.
Maple ingestion downtime lasts through the copy, so schedule this during a
maintenance window. The active timetable data remains readable. Do not start
other GTFS mutating jobs (including legacy writers) while the freeze is held.

## 1. External disk (durable storage, not disposable scratch)

Check free blocks and inodes for PGDATA, the actual pg_wal location and the
mounted disk; inspect WAL retention, archiver and replication. Create a
PostgreSQL-owned empty directory on the actual persistent mounted disk:

    sudo install -d -o postgres -g postgres -m 700 /mnt/sdb1/pg-source-compact
    df -h /mnt/sdb1
    df -i /mnt/sdb1

As a database administrator, outside a transaction:

    CREATE TABLESPACE source_id_compact LOCATION '/mnt/sdb1/pg-source-compact';

Ensure sufficient room for the compact heap, all indexes, growth and temp
spill. Until measured, reserve at least the original 15 GB plus headroom on
the external filesystem. Make the mount persistent, monitor it and include
it in backups/replica tablespace provisioning. Do not unplug or unmount it.
The runner refuses same-filesystem placement. PostgreSQL tablespaces do not
relocate WAL. On the primary volume, keep at least 2 GiB (increase as normal
workload requires); check replication slots and archiving to avoid unbounded
WAL retention. Batch gates are not a hard byte quota: a single transaction,
checkpoint or unrelated write can consume more than the headroom.

## 2. Registry repair and prepare

Suspend every Maple ingest/cleanup/reassignment job before proceeding. Verify
the #349 writer regression/real-feed tests and deploy the #349 binary before
compaction, but do not run it during copy. As the legacy table owner/migration
owner, with DATABASE_URL set:

    psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -f scripts/source_id_reconcile_writers.sql
    psql "$DATABASE_URL" -X -v compact_tablespace=source_id_compact \
      -f scripts/source_id_direction_compact_prepare.sql

The prepare transaction validates the existing table layout and expected
indexes, checks **all** legacy source keys (including unregistered historical
attempts), freezes writes and creates an empty logged numeric heap. It rejects
unexpected FKs, user triggers, column ACLs, indexes or schema differences.
No existing timetable rows are updated or deleted. Readers remain available
apart from short DDL lock acquisition. If prepare fails, the transaction rolls
back. The default-tablespace override is only for disposable CI fixtures.

## 3. Copy and verify in bounded transactions

On the DB host as an operator who can stat the database filesystems, run:

    BATCH_ROWS=25000 MAX_BATCHES=100 \
      bash scripts/source_id_direction_compact_run.sh

Rerun until state is verified. MAX_BATCHES=0 continues until verified or a
disk gate/error interrupts it; choose a conservative row cap initially.
Each batch uses the legacy composite PK keyset cursor and the checkpoint
commits atomically with copied rows. The copy uses no ON CONFLICT or silent
skip: unknown keys/duplicates abort. Verification independently scans the
same legacy PK in bounded pages and probes the numeric PK, comparing every
value including nullable offsets and headsigns. A final independent count
proves no additional rows. Both tables are frozen by the verified state.

The logged heap and all three indexes are external; WAL remains on its own
filesystem. The runner checks free blocks/inodes before each transaction,
sets bounded work_mem/statement_timeout and uses the external temp tablespace.
Use MIN_FREE_BYTES, MIN_WAL_FREE_BYTES, MIN_EXTERNAL_FREE_BYTES to increase
the safety floors (defaults 2 GiB each). A batch may exceed its free-space
margin: monitor disk, WAL and replica/archiver lag separately. No guarantees
about your live filesystem capacity are inferred by the PR.

Inspect progress:

    psql "$DATABASE_URL" -X -f scripts/source_id_direction_compact_status.sql

After state becomes verified, run ANALYZE gtfs.direction_pattern_compact;
on the database before cutover. Compare plans/timings for chateau+stop,
chateau+direction and numeric PK queries. Report heap, index and total sizes.

## 4. Read-only cutover and rollback window

    psql "$DATABASE_URL" -X -f scripts/source_id_direction_compact_cutover.sql

This short transaction renames the old physical table to
gtfs.direction_pattern_legacy, switches the existing numeric reader and
writer views/rule and maintenance functions, and creates a read-only
legacy-name view that reconstructs text identities from source_registry.
It copies legacy table read grants and maintenance permissions, preserves
existing source view ACLs and retains all columns and indexes. If a lock times
out, retry; no long parity scan under exclusive lock. Existing legacy readers
can still query the old table name; legacy physical writers must not be used.
Do not create new DB dependencies on the legacy-name view during canary.

Both heaps remain frozen during this canary. Check actual departures, nearby
results, route details, geometry exports and graph queries. Validate access
using your runtime DB roles. Compare EXPLAIN (ANALYZE, BUFFERS) for typical
readers. If there is a regression before enabling writes:

    psql "$DATABASE_URL" -X -f scripts/source_id_direction_compact_rollback.sql

The rollback restores original table name, views, writer rule, and functions;
the old heap is writable again. The candidate is frozen and marked rolled_back.
Before a new attempt, discard the candidate explicitly:

    psql "$DATABASE_URL" -X -v confirm=DISCARD_CANDIDATE \
      -f scripts/source_id_direction_compact_reset.sql

Reset is also safe before cutover; it abandons the candidate, removes the
legacy freeze, and never removes the original heap.

## 5. Resume numeric Maple writers

After the read-only canary and backup validation:

    psql "$DATABASE_URL" -X -v confirm=ENABLE_NUMERIC_WRITES \
      -f scripts/source_id_direction_compact_enable_writes.sql

Resume only the #349-or-newer Maple. Validate a normal ingest, cleanup and
chateau update. The compact table is now the sole writable direction-pattern
store; no permanent dual-write. Source IDs stay stable. The original 15 GB
heap remains frozen but is **stale after writes resume**; physical rollback
to that heap is intentionally prohibited. A post-write recovery would need
a fresh reverse migration or restore/replay, not a table rename. Old reader
binaries can still use the compatibility view; old writers cannot.

## 6. Explicit retirement (releases old allocation)

When normal live writes and query latency have been accepted, confirm the
backup and dependencies and run:

    psql "$DATABASE_URL" -X -v confirm=DROP_LEGACY_DIRECTION_PATTERN \
      -f scripts/source_id_direction_compact_retire.sql

The script uses DROP TABLE RESTRICT, in a transaction, only in live state.
It cannot drop the original by accident on merge, prepare, copy, cutover or
rollback. PostgreSQL releases the old heap, TOAST and indexes at commit
(subject to normal filesystem/snapshot behavior). If the old relation lives
on the almost-full primary disk, roughly its existing allocated 15 GB can
be returned there. The new compact storage continues living externally.
Do not VACUUM FULL, CLUSTER or pg_repack the old relation.

## Scope

Only direction_pattern is compacted in this PR. Preserve direction pattern
ID, stop ID, chateau, OID sequence, timing values and headsign fields; only
replace the physical feed/attempt strings with int4 and a registry FK.
Other schedule relations remain unchanged. No changes to Gentian format,
GTFS reimport requirements or public API identifiers. New physical
compaction scripts for trips, itinerary and v2 require their own FK and
dependency review. Tests use a disposable PostgreSQL database and an
explicit test-only default tablespace override. Production disk/WAL capacity,
query performance and end-to-end Maple ingestion remain deployment gates.

## Reuse a candidate after read-only rollback

Do not reset if the retained compact heap is useful. Stop every writer and
maintenance job again, confirm backups and disk/WAL headroom, and reconcile
source keys. Run as the migration/table owner on the database host:

    psql "$DATABASE_URL" -X -f scripts/source_id_reconcile_writers.sql
    psql "$DATABASE_URL" -X -f scripts/source_id_direction_compact_refresh_prepare.sql
    BATCH_ROWS=25000 MAX_BATCHES=10 bash scripts/source_id_direction_compact_refresh_run.sh
    BATCH_ROWS=25000 MAX_BATCHES=0 bash scripts/source_id_direction_compact_refresh_run.sh

The refresh driver is specifically for an existing candidate, including one
moved back to pg_default. It checks actual relation/index and WAL paths;
the old state tablespace must still be mounted. It does not rebuild a heap.
A bounded legacy PK scan upserts only missing or differing rows, followed by
a bounded compact PK scan that removes rows absent from the legacy heap.
Both heaps remain frozen between transactions. Each batch locks the compact
heap against concurrent writes and restores its freeze before committing.
Never edit source registry identities during the operation. Keep writers
stopped until explicit enable or an intentional reset/rollback. Resume the
same runner after interruption; do not rerun prepare when already refreshing.
Check disk/WAL retention and autovacuum; updates/deletes can consume extra
space even though no second full copy is built. Disk gates are not quotas.
After independent verification reaches verified, ANALYZE, cut over, check
Directory and other readers, enable writes, validate ingestion and retire as
above. Do not use the original external-only copy runner for refresh.
