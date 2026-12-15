# In-place trips_compressed source ID conversion

Final primary key: (source_id, trip_id). A source is an exact feed attempt,
never a chateau. All trip payload fields and chateau indexes remain.

## Rollout (do not run cutover until all checks pass)

1. Verify a backup/PITR recovery point and available heap, index and WAL
   space. Backfill updates rows and generates WAL; both PK indexes coexist
   until cutover. Avoid peak ingestion. Apply the additive Diesel migration.
2. Run the bounded scripts (psql autocommit; not --single-transaction):

       psql "$DATABASE_URL" -X -v batch_size=50000 -f scripts/source_id_trips_compressed_backfill.sql
       psql "$DATABASE_URL" -X -f scripts/source_id_trips_compressed_verify.sql

   The backfill commits each batch and prints progress. Rerunning scans the
   old PK again but does not rewrite rows with correct source IDs. The
   validation proves exact registry correspondence and non-null coverage;
   the concurrent unique index proves uniqueness. If verification left an
   INVALID concurrent index, inspect it and drop only the invalid candidate
   index CONCURRENTLY before retrying. Keep writers paused if fixing old
   inconsistent mappings. No hardcoded tablespace is used.
3. Before deploying Stage 2 numeric readers, run the catalog-only preflight
   against the target database using each actual application reader role:

       psql "$DATABASE_URL" -X -f scripts/source_id_trips_compressed_reader_preflight.sql

   Do not deploy Stage 2 until this succeeds: an incomplete backfill would
   omit unpopulated source IDs from numeric reads. The check accepts both the
   expanded/validated and final physical layouts. Grant SELECT on
   gtfs.source_registry to authorized reader roles if needed; never to PUBLIC.
   Stage 2 reads the physical table by source_id or existing chateau indexes,
   recovering textual provenance through the registry for existing DTOs.
   The serialized CompressedTrip format and Maple writer interface are unchanged.
   Stop remaining old readers/writers, ingestion, cleanup and reassignment
   during the later physical cutover. Check external SQL consumers, dependent
   objects, grants and replication.
4. Explicitly authorize the physical PK switch and column removal:

       psql "$DATABASE_URL" -X -v confirm=DROP_LEGACY_TRIP_IDS -f scripts/source_id_trips_compressed_cutover.sql

   A short transaction uses the existing validated index, preserves table
   identity and ordinary indexes, and refuses unexpected dependencies.
5. Inspect the schema, compare known departures and run a small Maple
   ingest/cleanup before resuming normal traffic.

       psql "$DATABASE_URL" -X -c '\d+ gtfs.trips_compressed'
       psql "$DATABASE_URL" -X -c "SELECT pg_size_pretty(pg_total_relation_size('gtfs.trips_compressed'))"

DROP COLUMN does not shrink the heap file. The old PK index allocation is
released; VACUUM makes dead tuple space reusable and pg_repack or a planned
VACUUM FULL can reclaim heap space separately (check free space and locks).
No automatic full heap rewrite or destructive Diesel migration is performed.

Before cutover the additive migration can be rolled back with older binaries
deployed. After cutover old binaries must not be deployed; restoring the old
physical schema requires a reviewed reverse migration or backup/PITR.
