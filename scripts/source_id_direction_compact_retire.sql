\set ON_ERROR_STOP on
\if :{?confirm}
\else
    \echo 'Specify -v confirm=DROP_LEGACY_DIRECTION_PATTERN after backups and live validation'
    \quit 3
\endif
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='30s';
SELECT set_config('gtfs.compaction_confirm',:'confirm',true);
LOCK TABLE gtfs.direction_compaction_state IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF current_setting('gtfs.compaction_confirm')<>'DROP_LEGACY_DIRECTION_PATTERN'
       OR (SELECT phase FROM gtfs.direction_compaction_state)<>'live' THEN
        RAISE EXCEPTION 'Live validated cutover and explicit retirement confirmation required';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='gtfs.direction_pattern_legacy'::regclass
                   AND tgname='direction_compaction_frozen' AND tgenabled IN ('O','A')) THEN
        RAISE EXCEPTION 'Legacy write freeze is missing';
    END IF;
END $$;
SELECT pg_size_pretty(pg_total_relation_size('gtfs.direction_pattern_legacy')) AS legacy_allocation_to_release;
-- RESTRICT: unexpected dependent objects abort instead of cascading.
DROP TABLE gtfs.direction_pattern_legacy RESTRICT;
UPDATE gtfs.direction_compaction_state SET phase='retired',updated_at=clock_timestamp();
COMMIT;
