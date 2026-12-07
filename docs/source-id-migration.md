# Low-disk GTFS source ID migration

## Phase 1 (this PR)

A positive PostgreSQL int4 source_id identifies exactly (onestop_feed_id,
attempt_id). It is stable across chateau changes, multiple overlapping retained
attempts, and ordinary cleanup. The registry is seeded from the small
ingested_static catalog, including deleted attempts, and a database trigger
registers new Maple attempts atomically. It is not the timetable's dense u16
SourceIdx; Gentian still emits the existing feed/attempt/chateau strings and
assigns SourceIdx in the same order, preserving Edelweiss/realtime compatibility.

The migration only creates the registry, two small indexes and read-only
source-scoped views. It does not copy, update, delete, cluster, rewrite or
reindex any schedule rows. There is no default dual-write of timetable data.
Existing Maple, API and cleanup binaries can run unchanged. Gentian now resolves
all selected source IDs before creating scratch files and reads stops,
calendars, transfers, routes, itinerary metadata, v1/v2 timing, compressed trips,
platform metadata and bus coverage using numeric predicates. Region selection
and service-date ownership still use the existing production metadata.
Missing source IDs abort rather than silently excluding a retained attempt.

This phase does **not** shrink the existing large relations. The views still
join the registry to legacy text keys. Physical compaction and other API
reader/writer cutovers are subsequent steps; do not drop the original tables.

## Deploy safely with ~5 GB free

1. On the database host, check available blocks AND inodes on PGDATA, pg_wal
   (which may be a separate filesystem), and the external scratch mount:
   inspect replication slots, archiver backlog, and WAL generation. Keep a
   conservative operational free-space floor (at least 2 GiB, more if normal
   ingest/WAL needs it). A tablespace does not relocate pg_wal.
2. Confirm a restorable database backup and record production attempt keys
   (all retained attempts, not merely the newest attempt of each feed).
   Apply only this additive migration with the existing Diesel migration runner
   after reviewing any other pending migrations. The small metadata lock has
   a three-second timeout; retry at a quiet moment if blocked.
3. Check active registry coverage:
   
   ~~~sql
   SELECT i.onestop_feed_id, i.attempt_id
   FROM gtfs.ingested_static i
   LEFT JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id)
   WHERE i.production AND NOT i.deleted AND s.source_id IS NULL;
   ~~~
   
   Must return zero rows. If reader or writer roles differ from the migration
   owner, grant SELECT on gtfs.source_registry and the source_* views to the
   existing authorized Gentian role. The registration trigger is a tightly
   scoped SECURITY DEFINER function; do not grant direct registry write access
   to runtime roles. Existing readers continue using their original grants.
4. Build new Gentian on a different filesystem/CI and test a small region
   first. Keep old binaries and the currently published timetable and routing
   index. Put the new output **and** scratch on a sufficiently large external
   filesystem; scratch alone does not relocate final output. For example:
   
   ~~~sh
   gentian --region switzerland --build \
     --osr-dir /mnt/sdb1/osr/switzerland \
     --scratch-dir /mnt/sdb1/gentian-scratch \
     --output /mnt/sdb1/staging/switzerland.bin
   ~~~
   
   Use the same region settings, first day, day count, walking limits and OSR
   graph for baseline and candidate; compare selected sources, trip/stop
   identities, service dates, footpaths and deterministic routing results.
   Validate candidate/index before publishing through the existing deployment
   procedure; do not overwrite a live mmap or assume cross-device rename is
   atomic. Old Gentian remains compatible with the expanded database.

## Measure physical savings without duplicating the live DB

Use a permanent PostgreSQL tablespace on an independent scratch mount. On the
database server, create an empty postgres-owned directory and ensure the disk
is mounted and monitored. Example commands for the operator (adjust paths):
   
~~~sh
sudo install -d -o postgres -g postgres -m 700 /mnt/sdb1/pg-source-id-scratch
df -h /mnt/sdb1/pg-source-id-scratch
df -i /mnt/sdb1/pg-source-id-scratch
~~~

~~~sql
-- Run outside a transaction; grant CREATE only to the benchmarking role.
CREATE TABLESPACE source_id_scratch LOCATION '/mnt/sdb1/pg-source-id-scratch';
SELECT source_id,onestop_feed_id,attempt_id
FROM gtfs.source_registry WHERE onestop_feed_id='f-u0-switzerland';
~~~

~~~sh
psql "$DATABASE_URL" -v source_id=123 -v table=trips_compressed \
  -v scratch_tablespace=source_id_scratch -v max_rows=100000 \
  -f scripts/source_id_storage_probe.sql
~~~

Repeat for itinerary_pattern, direction_pattern, trips_compressed, their meta
tables and the three physical Maple v2 tables. Use the actual registry ID.
A v2-only attempt can legitimately have zero legacy itinerary rows; select a
legacy attempt for that probe. The script copies at most max_rows of one
physical table for one source, creates a unique index with the same logical
primary key (replacing the pair by source_id), measures heap, index and total
including TOAST, drops that sample, then builds the alternative. A repeatable
read snapshot keeps the selected rows identical. No permanent relation writes
and no WAL for temp row data; catalog activity and unrelated WAL still exist.
The probe is bounded by row count, not by bytes: monitor free scratch space,
start with a small cap, and cancel before either filesystem reaches its
operational floor. It measures sample heap + primary-key-equivalent index,
not all secondary indexes, global production bloat, or chateau compression.
Do not run it concurrently for multiple large sources. It is not a production
backfill. A scratch tablespace must remain mounted until dropped via SQL.

## Phase 2+ (separate reviewed PRs)

- Migrate high-volume tables in order of measured total savings, starting with
  direction_pattern, itinerary_pattern and trips_compressed as appropriate,
  then Maple v2 structure/trip-major/unified and their dependent readers.
  Keep chateau and public GTFS IDs intact initially; chateau is mutable and
  must not be blindly inferred from the historical source. Preserve original
  row keys, uniqueness, nullability, OID/time types, metadata and FKs.
- Build compact source_id-keyed physical tables on the external durable
  tablespace (not unlogged production tables). Use source-at-a-time resumable
  copies and small transactions with explicit progress and disk/WAL gates.
  Capture concurrent changes or hold the existing per-feed ingestion lock
  during the final reconciliation; validate exact rows in both directions.
  Keep all active date-owning attempts, including overlapping GTFS vintages.
- Convert Maple publication/cleanup and all native Diesel/SQL callers before
  contracting. PostgreSQL views cannot transparently support every existing
  INSERT ON CONFLICT path; do not rename live tables behind incompatible
  writers. Atomically switch numeric readers only after parity, keep old
  readers/writers compatible and retain a tested rollback window.
- Reclaim old physical relations only in a later explicitly approved contract
  migration. DELETE/VACUUM normally makes pages reusable, not OS-free space;
  do not use VACUUM FULL, CLUSTER, pg_repack or a full concurrent reindex on
  the nearly full primary volume. Logged scratch-table copies still generate
  WAL on the WAL filesystem. Do not assume a 5 GB primary margin is sufficient
  without measured WAL/replication headroom.

## Rollback and testing

Roll back the application first (old Gentian reads the original tables).
Normally leave the small registry installed so IDs stay stable. The SQL down
migration is for pre-physical-migration rollback only and requires that no
source-ID consumers remain; rerunning it can assign different IDs. The fixture
test exercises seed coverage, multiple attempts, same GTFS IDs in different
feeds, atomic registration, transaction rollback, cleanup and chateau changes.
Run the existing Rust build and Swiss GTFS integration benchmark before
production deployment; the fixture is not a full GTFS or query performance test.
