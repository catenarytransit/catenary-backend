\set ON_ERROR_STOP on
\if :{?confirm}
\else
    \echo 'Specify -v confirm=ENABLE_NUMERIC_WRITES after read-only canary'
    \quit 3
\endif
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='30s';
SELECT set_config('gtfs.compaction_confirm',:'confirm',true);
LOCK TABLE gtfs.direction_compaction_state IN EXCLUSIVE MODE;
DO $$
BEGIN
    IF current_setting('gtfs.compaction_confirm')<>'ENABLE_NUMERIC_WRITES'
       OR (SELECT phase FROM gtfs.direction_compaction_state)<>'cutover' THEN
        RAISE EXCEPTION 'Read-only cutover and explicit confirmation required';
    END IF;
END $$;
-- After this commit the old heap can become stale. Do not physically roll
-- back to it. Old read binaries still have the legacy compatibility view.
DROP TRIGGER direction_compaction_frozen ON gtfs.direction_pattern_compact;
UPDATE gtfs.direction_compaction_state SET phase='live',updated_at=clock_timestamp();
COMMIT;
