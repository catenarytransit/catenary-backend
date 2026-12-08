\set ON_ERROR_STOP on
\if :{?confirm}
\else
    \echo 'Specify -v confirm=DISCARD_CANDIDATE to abandon pre-cutover copy'
    \quit 3
\endif
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='30s';
SELECT set_config('gtfs.compaction_confirm',:'confirm',true);
LOCK TABLE gtfs.direction_compaction_state IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF current_setting('gtfs.compaction_confirm')<>'DISCARD_CANDIDATE'
       OR (SELECT phase FROM gtfs.direction_compaction_state) NOT IN ('copy','refresh','prune','verify','count','verified','rolled_back') THEN
        RAISE EXCEPTION 'Reset cannot run after cutover; roll back first if still read-only';
    END IF;
END $$;
DROP TRIGGER IF EXISTS direction_compaction_frozen ON gtfs.direction_pattern;
DROP FUNCTION IF EXISTS gtfs.direction_compact_refresh_batch(integer);
DROP FUNCTION gtfs.direction_compact_batch(integer);
DROP FUNCTION gtfs.direction_compact_finish_verification();
DROP TABLE gtfs.direction_pattern_compact RESTRICT;
DROP TABLE gtfs.direction_compaction_state RESTRICT;
DROP FUNCTION gtfs.direction_compaction_freeze() RESTRICT;
DROP FUNCTION gtfs.direction_compaction_check_dependencies(regclass);
COMMIT;
