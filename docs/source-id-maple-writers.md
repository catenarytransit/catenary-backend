# Phase 3a: numeric Maple writer interface

Deploy after #346–348. This PR changes the source-scoped schedule writers,
not their physical backing. Source IDs are reserved before the first schedule
write; successful ingestion still creates the lifecycle record and runs the
same date-retention policy. Old and new readers remain compatible. V2 writes
its structures, trip-major payloads and a numeric session-local stop stage;
the new publisher preserves coverage validation, stop-ID ordering and the
existing cascading foreign keys. The original publisher remains available.

The typed bulk INSERT views are set-based rewrite rules, with no per-row
trigger, permanent shadow table, large ALTER TABLE or JSON geometry encoding.
The insert models borrow the existing native Rust fields, keeping payload
copies bounded. Strict writes check the affected row count. Duplicate-tolerant
raw shapes and rail corridors retain their existing conflict policy through
separate write rules. The physical migration can replace these stable rules
and functions without changing the importer again. There is no new source_id
column on existing large heaps yet.

## Deploy
1. Wait for Rust build and PostgreSQL tests, and review Swiss real-GTFS ingest
   benchmark. Check free space (including pg_wal). Stop/suspend all Maple
   ingestion, cleanup and reassignment jobs for registry reconciliation and
   rollout; API readers may remain live.
2. Apply the additive Diesel migration. It only creates views, rules and
   functions. It does not scan schedule tables or start a migration copy.
3. As the migration owner run:
   
   ```sh
   psql "$DATABASE_URL" -f scripts/source_id_reconcile_writers.sql
   ```
   
   The script walks the existing composite indexes across every source-scoped
   physical schedule relation, including v2 and orphaned attempts without
   ingested_static metadata. It adds only missing registry rows. Each table
   is handled in a separate transaction; no production flags are changed.
   Repeat after legacy writers stop; a second run should report zero.
4. If Maple has a different role, grant SELECT on source_registry, INSERT
   on the write_source_* views, EXECUTE on ensure_source_id(text,text) to
   that authorized role, and existing underlying table privileges for
   invoker maintenance functions. Never grant write access to public roles.
5. Install/restart Maple with the new binary, validate a single noncritical
   feed (v1 and v2) then resume normal ingestion. No forced reimport, Gentian
   rebuild, PG restart or pg_repack is needed. Normal feed imports still
   generate WAL and use disk, so monitor headroom.
6. Rollback: stop the new Maple, restart the old binary; additive SQL can
   stay installed. Down migration removes only these new interfaces, not
   registered IDs or schedule rows. Do not run it after physical cutover.

Cleanup is source-scoped and uses the original exact-attempt table list;
stale and whole-feed cleanup now also remove trip_frequencies and
stopsforroute for explicitly discarded sources. V2 rows are deleted by
the existing FK cascade on itinerary metadata. Never infer source identity
from chateau. Feed-level/global metadata (static download records,
ingested_static lifecycle identity, unified agency catalog, chateau catalog,
realtime feeds) remains textual by design. Reconciliation must precede
deployment: otherwise unregistered historical rows would be skipped by
feed-wide numeric cleanup/reassignment. No destructive physical cutover
or space reclamation is in this PR.
