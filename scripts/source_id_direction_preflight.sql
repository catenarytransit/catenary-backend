\set ON_ERROR_STOP on
-- Read-only audit. Run in a quiet period; coverage can scan the whole heap.
BEGIN TRANSACTION READ ONLY;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '10min';
SET LOCAL work_mem = '8MB';

SELECT current_database(), pg_size_pretty(pg_total_relation_size('gtfs.direction_pattern')) AS total,
       pg_size_pretty(pg_table_size('gtfs.direction_pattern')) AS heap_and_toast,
       pg_size_pretty(pg_indexes_size('gtfs.direction_pattern')) AS indexes;

SELECT indexname, indexdef
FROM pg_indexes WHERE schemaname='gtfs' AND tablename='direction_pattern'
ORDER BY indexname;

SELECT conname, contype, conrelid::regclass AS relation,
       CASE WHEN confrelid <> 0 THEN confrelid::regclass::text END AS references_relation,
       pg_get_constraintdef(oid) AS definition
FROM pg_constraint
WHERE conrelid='gtfs.direction_pattern'::regclass
   OR confrelid='gtfs.direction_pattern'::regclass
ORDER BY conname;

SELECT DISTINCT pg_describe_object(d.classid, d.objid, d.objsubid) AS dependent,
       d.deptype
FROM pg_depend d WHERE d.refclassid='pg_class'::regclass
AND d.refobjid='gtfs.direction_pattern'::regclass
ORDER BY dependent, d.deptype;

-- All rows, not only active ingested_static records: compatibility views
-- use an inner join. A single missing registry key is a rollout blocker.
-- LIMIT avoids sorting/grouping the entire schedule.
SELECT p.onestop_feed_id, p.attempt_id
FROM gtfs.direction_pattern p
WHERE NOT EXISTS (
    SELECT 1 FROM gtfs.source_registry s
    WHERE s.onestop_feed_id=p.onestop_feed_id AND s.attempt_id=p.attempt_id
)
LIMIT 20;

-- Each indexed source/view lookup must preserve the source key. Registry
-- uniqueness enforces at most one match; the previous query checks existence.
SELECT s.source_id, s.onestop_feed_id, s.attempt_id
FROM gtfs.source_registry s
JOIN gtfs.ingested_static i USING (onestop_feed_id, attempt_id)
WHERE i.production AND NOT i.deleted
ORDER BY s.source_id LIMIT 20;

ROLLBACK;
