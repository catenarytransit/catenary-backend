# In-place trips_compressed source ID conversion

Final primary key: (source_id, trip_id). A source is an exact feed attempt,
never a chateau. All trip payload fields and chateau indexes remain.

## Rollout

1. Verify backup/PITR and free heap/index/WAL space. Apply the additive
   migration and run the bounded backfill (autocommit):

       psql "$DATABASE_URL" -X -v batch_size=50000 -f scripts/source_id_trips_compressed_backfill.sql

   Restarting rescans old keys but writes only absent or incorrect mappings.
2. Run `diesel migration run` to install the two numeric indexes. They are
   separate nontransactional migrations, each with one concurrent statement.
   Existing manually created indexes are reused. A subsequent catalog
   migration refuses invalid or incorrectly defined indexes (IF NOT EXISTS
   alone is insufficient). If a concurrent build fails, inspect pg_index;
   drop only an invalid candidate CONCURRENTLY, rebuild it with the
   corresponding up.sql under psql autocommit, and retry Diesel. Do not
   revert the additive migration on a live installation. Apply the new index
   migrations before the physical cutover. On a database already cut over by
   the older scripts, the new unique candidate may be redundant with the
   numeric PK; inspect and remove only that redundant candidate CONCURRENTLY
   after the index migrations have been recorded.

       psql "$DATABASE_URL" -X -f scripts/source_id_trips_compressed_verify.sql

   No registry composite index, exact-mapping FK or other constraint DDL is
   needed for reader readiness. Validation scans the table and checks the
   exact mapping; analyze refreshes statistics.
3. Before deploying numeric readers, run as each application reader role:

       psql "$DATABASE_URL" -X -f scripts/source_id_trips_compressed_reader_preflight.sql

   The preflight validates index definitions, permissions and exact data
   mappings, accepts both expanded and final schemas, and does not install
   constraints. It may scan the table. Grant SELECT on the registry only to
   authorized roles. Keep all readers and Maple on cutover-compatible binaries
   and audit external SQL consumers, grants, dependencies and replication.
4. Prepare final integrity independently:

       psql "$DATABASE_URL" -X -f scripts/source_id_trips_compressed_prepare_cutover.sql

   Installs/validates the single-column FK against the existing registry PK
   and a non-null CHECK. FK addition is compatible with reads; validation
   scans without exclusive read blocking. Installing the CHECK takes a short
   NOWAIT exclusive lock on trips only; if readers never drain, briefly
   gate the affected requests and retry. Preparation is resumable. Do not
   interrupt a successful concurrent index build just to retry DDL.
5. Pause all ingestion, cleanup, reassignment and registry writers. Verify
   backup/PITR and explicitly authorize the physical switch:

       psql "$DATABASE_URL" -X -v confirm=DROP_LEGACY_TRIP_IDS -f scripts/source_id_trips_compressed_cutover.sql

   The transaction takes NOWAIT writer-blocking locks to verify exact mapping
   while reads continue, then tries a NOWAIT exclusive trips lock for the
   metadata-only switch. The full validation scan does not hold an exclusive
   lock. If the exclusive lock cannot be obtained, the transaction aborts
   without changes. In a continuously busy installation, coordinate an
   explicit request drain for the exclusive switch; there is no guarantee
   of zero downtime. The existing unique index becomes the primary key;
   compatibility views, writer rule and maintenance functions are switched
   atomically. No new composite registry constraint is installed. If an
   old rollout installed one, leave it for optional separate cleanup; the
   legacy exact FK is removed if present. That legacy path may also require
   registry locks. Unexpected dependencies fail with RESTRICT, never CASCADE.
6. Inspect schema, compare known departures/routing, test Maple ingest and
   cleanup, and resume traffic.

       psql "$DATABASE_URL" -X -c '\d+ gtfs.trips_compressed'
       psql "$DATABASE_URL" -X -c "SELECT pg_size_pretty(pg_total_relation_size('gtfs.trips_compressed'))"

DROP COLUMN does not shrink the heap. VACUUM makes dead space reusable; a
planned pg_repack or VACUUM FULL can reclaim heap files separately. No
automatic destructive Diesel migration or full heap rewrite is performed.

Before cutover older binaries can be used with the expanded schema. After
cutover do not deploy old binaries; restoring legacy physical columns
requires a reviewed reverse migration or backup/PITR.
