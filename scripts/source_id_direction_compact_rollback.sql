\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='30s';
LOCK TABLE gtfs.direction_compaction_state IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT phase FROM gtfs.direction_compaction_state)<>'cutover' THEN
        RAISE EXCEPTION 'Physical rollback is allowed only in read-only cutover before enabling numeric writes';
    END IF;
END $$;
LOCK TABLE gtfs.direction_pattern_legacy,gtfs.direction_pattern_compact IN ACCESS EXCLUSIVE MODE;
DROP VIEW gtfs.direction_pattern RESTRICT;
ALTER TABLE gtfs.direction_pattern_legacy RENAME TO direction_pattern;
\ir source_id_direction_compact_legacy_interfaces.sql
DROP TRIGGER direction_compaction_frozen ON gtfs.direction_pattern;
-- Leave the candidate frozen for inspection; it is no longer authoritative.
UPDATE gtfs.direction_compaction_state SET phase='rolled_back',updated_at=clock_timestamp();
COMMIT;
