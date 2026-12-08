\set ON_ERROR_STOP on
-- Reuse a retained candidate after a successful read-only rollback.
-- All ingest/cleanup/reassignment jobs must be stopped. Run registry
-- reconciliation first; do not change registry identities while frozen.
BEGIN;
SET LOCAL lock_timeout='30s';
SET LOCAL statement_timeout='10min';
LOCK TABLE gtfs.direction_compaction_state IN EXCLUSIVE MODE;
LOCK TABLE gtfs.direction_pattern, gtfs.direction_pattern_compact IN SHARE ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF (SELECT phase FROM gtfs.direction_compaction_state)<>'rolled_back'
       OR to_regclass('gtfs.direction_pattern_legacy') IS NOT NULL
       OR NOT EXISTS (SELECT 1 FROM pg_class WHERE oid='gtfs.direction_pattern'::regclass AND relkind='r')
       OR NOT EXISTS (SELECT 1 FROM pg_class WHERE oid='gtfs.direction_pattern_compact'::regclass AND relkind='r')
    THEN RAISE EXCEPTION 'Refresh requires a successfully rolled-back physical migration'; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger WHERE tgrelid='gtfs.direction_pattern_compact'::regclass
        AND tgname='direction_compaction_frozen' AND tgenabled='A'
        AND tgfoid='gtfs.direction_compaction_freeze()'::regprocedure
    ) THEN RAISE EXCEPTION 'Retained candidate is not frozen'; END IF;
    IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='gtfs.direction_pattern'::regclass
               AND tgname='direction_compaction_frozen')
    THEN RAISE EXCEPTION 'Unexpected freeze on authoritative heap'; END IF;
END $$;
SELECT gtfs.direction_compaction_check_dependencies('gtfs.direction_pattern');
CREATE TRIGGER direction_compaction_frozen
BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON gtfs.direction_pattern
FOR EACH STATEMENT EXECUTE FUNCTION gtfs.direction_compaction_freeze();
ALTER TABLE gtfs.direction_pattern ENABLE ALWAYS TRIGGER direction_compaction_frozen;

ALTER TABLE gtfs.direction_compaction_state ADD COLUMN IF NOT EXISTS last_source integer;
ALTER TABLE gtfs.direction_compaction_state DROP CONSTRAINT direction_compaction_state_phase_check;
ALTER TABLE gtfs.direction_compaction_state ADD CONSTRAINT direction_compaction_state_phase_check
CHECK (phase IN ('copy','refresh','prune','verify','count','verified','cutover','live','retired','rolled_back'));

-- Only this bounded routine temporarily disables the candidate's freeze.
-- The table-level lock excludes other writers until it is re-enabled;
-- cancellation rolls back both the changes and the trigger state.
CREATE OR REPLACE FUNCTION gtfs.direction_compact_refresh_batch(p_limit integer)
RETURNS TABLE(phase text,batch_rows bigint,changed_rows bigint,copied bigint,verified bigint)
LANGUAGE plpgsql AS $$
DECLARE st gtfs.direction_compaction_state%ROWTYPE; res record;
    q text; n bigint; modified bigint;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100000 THEN
        RAISE EXCEPTION 'Batch limit must be 1..100000';
    END IF;
    SELECT * INTO STRICT st FROM gtfs.direction_compaction_state FOR UPDATE;
    IF st.phase NOT IN ('refresh','prune') THEN
        RAISE EXCEPTION 'Not a refresh/prune phase: %',st.phase;
    END IF;
    LOCK TABLE gtfs.direction_pattern_compact IN SHARE ROW EXCLUSIVE MODE;
    IF (SELECT count(*) FROM pg_trigger
        WHERE tgrelid IN ('gtfs.direction_pattern'::regclass,'gtfs.direction_pattern_compact'::regclass)
          AND tgname='direction_compaction_frozen' AND tgenabled='A'
          AND tgfoid='gtfs.direction_compaction_freeze()'::regprocedure)<>2
    THEN RAISE EXCEPTION 'Both heaps must be frozen'; END IF;
    ALTER TABLE gtfs.direction_pattern_compact DISABLE TRIGGER direction_compaction_frozen;
    IF st.phase='refresh' THEN
        q := 'WITH batch AS MATERIALIZED (
            SELECT p.* FROM gtfs.direction_pattern p ' ||
            CASE WHEN st.last_feed IS NULL THEN ''
                 ELSE 'WHERE (p.onestop_feed_id,p.attempt_id,p.direction_pattern_id,p.stop_sequence)>($1,$2,$3,$4)' END ||
            ' ORDER BY p.onestop_feed_id,p.attempt_id,p.direction_pattern_id,p.stop_sequence LIMIT $5),
        tail AS (SELECT onestop_feed_id,attempt_id,direction_pattern_id,stop_sequence FROM batch
                 ORDER BY onestop_feed_id DESC,attempt_id DESC,direction_pattern_id DESC,stop_sequence DESC LIMIT 1),
        changed AS (
            INSERT INTO gtfs.direction_pattern_compact AS dst
                (source_id,chateau,direction_pattern_id,stop_id,stop_sequence,
                 arrival_time_since_start,departure_time_since_start,interpolated_time_since_start,stop_headsign_idx)
            SELECT s.source_id,b.chateau,b.direction_pattern_id,b.stop_id,b.stop_sequence,
                   b.arrival_time_since_start,b.departure_time_since_start,b.interpolated_time_since_start,b.stop_headsign_idx
            FROM batch b LEFT JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id)
            LEFT JOIN LATERAL (
                SELECT * FROM gtfs.direction_pattern_compact c WHERE c.source_id=s.source_id
                AND c.direction_pattern_id=b.direction_pattern_id AND c.stop_sequence=b.stop_sequence OFFSET 0
            ) c ON true
            WHERE c.source_id IS NULL OR ROW(c.chateau,c.stop_id,c.arrival_time_since_start,
                c.departure_time_since_start,c.interpolated_time_since_start,c.stop_headsign_idx)
                IS DISTINCT FROM ROW(b.chateau,b.stop_id,b.arrival_time_since_start,
                b.departure_time_since_start,b.interpolated_time_since_start,b.stop_headsign_idx)
            ON CONFLICT(source_id,direction_pattern_id,stop_sequence) DO UPDATE
            SET chateau=EXCLUDED.chateau,stop_id=EXCLUDED.stop_id,
                arrival_time_since_start=EXCLUDED.arrival_time_since_start,
                departure_time_since_start=EXCLUDED.departure_time_since_start,
                interpolated_time_since_start=EXCLUDED.interpolated_time_since_start,
                stop_headsign_idx=EXCLUDED.stop_headsign_idx
            RETURNING 1
        ), stats AS (SELECT (SELECT count(*) FROM batch) AS n,(SELECT count(*) FROM changed) AS modified)
        SELECT stats.*,tail.* FROM stats LEFT JOIN tail ON true';
        -- Unmapped source keys fail the NOT NULL constraint, not silently skip.
        EXECUTE q INTO STRICT res USING st.last_feed,st.last_attempt,st.last_pattern,st.last_sequence,p_limit;
        n:=res.n; modified:=res.modified;
        IF n=0 THEN
            UPDATE gtfs.direction_compaction_state SET phase='prune',
                last_feed=NULL,last_attempt=NULL,last_pattern=NULL,last_sequence=NULL,last_source=NULL,
                updated_at=clock_timestamp() RETURNING * INTO st;
        ELSE
            UPDATE gtfs.direction_compaction_state SET last_feed=res.onestop_feed_id,
                last_attempt=res.attempt_id,last_pattern=res.direction_pattern_id,last_sequence=res.stop_sequence,
                copied=st.copied+n,updated_at=clock_timestamp() RETURNING * INTO st;
        END IF;
    ELSE
        q := 'WITH batch AS MATERIALIZED (
            SELECT source_id,direction_pattern_id,stop_sequence FROM gtfs.direction_pattern_compact ' ||
            CASE WHEN st.last_source IS NULL THEN ''
                 ELSE 'WHERE (source_id,direction_pattern_id,stop_sequence)>($1,$2,$3)' END ||
            ' ORDER BY source_id,direction_pattern_id,stop_sequence LIMIT $4),
        tail AS (SELECT * FROM batch ORDER BY source_id DESC,direction_pattern_id DESC,stop_sequence DESC LIMIT 1),
        stale AS MATERIALIZED (
            SELECT b.* FROM batch b JOIN gtfs.source_registry s USING(source_id)
            LEFT JOIN LATERAL (
                SELECT 1 AS present FROM gtfs.direction_pattern p
                WHERE p.onestop_feed_id=s.onestop_feed_id AND p.attempt_id=s.attempt_id
                AND p.direction_pattern_id=b.direction_pattern_id AND p.stop_sequence=b.stop_sequence OFFSET 0
            ) p ON true WHERE p.present IS NULL
        ), removed AS (
            DELETE FROM gtfs.direction_pattern_compact c USING stale b
            WHERE (c.source_id,c.direction_pattern_id,c.stop_sequence)=
                  (b.source_id,b.direction_pattern_id,b.stop_sequence) RETURNING 1
        ), stats AS (SELECT (SELECT count(*) FROM batch) AS n,(SELECT count(*) FROM removed) AS modified)
        SELECT stats.*,tail.* FROM stats LEFT JOIN tail ON true';
        EXECUTE q INTO STRICT res USING st.last_source,st.last_pattern,st.last_sequence,p_limit;
        n:=res.n; modified:=res.modified;
        IF n=0 THEN
            UPDATE gtfs.direction_compaction_state SET phase='verify',
                last_source=NULL,last_feed=NULL,last_attempt=NULL,last_pattern=NULL,last_sequence=NULL,
                updated_at=clock_timestamp() RETURNING * INTO st;
        ELSE
            UPDATE gtfs.direction_compaction_state SET last_source=res.source_id,
                last_pattern=res.direction_pattern_id,last_sequence=res.stop_sequence,
                updated_at=clock_timestamp() RETURNING * INTO st;
        END IF;
    END IF;
    ALTER TABLE gtfs.direction_pattern_compact ENABLE ALWAYS TRIGGER direction_compaction_frozen;
    RETURN QUERY SELECT st.phase,n,modified,st.copied,st.verified;
END $$;
REVOKE ALL ON FUNCTION gtfs.direction_compact_refresh_batch(integer) FROM PUBLIC;

-- Verification uses the original exact bounded PK comparison. The candidate
-- is already frozen after every refresh/prune batch; finalization must not
-- attempt to create a second trigger of the same name.
CREATE OR REPLACE FUNCTION gtfs.direction_compact_finish_verification() RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE st gtfs.direction_compaction_state%ROWTYPE; n bigint;
BEGIN
    SELECT * INTO STRICT st FROM gtfs.direction_compaction_state FOR UPDATE;
    IF st.phase<>'count' THEN RAISE EXCEPTION 'Finish all verification batches first'; END IF;
    LOCK TABLE gtfs.direction_pattern_compact IN SHARE MODE;
    IF (SELECT count(*) FROM pg_trigger
        WHERE tgrelid IN ('gtfs.direction_pattern'::regclass,'gtfs.direction_pattern_compact'::regclass)
          AND tgname='direction_compaction_frozen' AND tgenabled='A'
          AND tgfoid='gtfs.direction_compaction_freeze()'::regprocedure)<>2
    THEN RAISE EXCEPTION 'Both heaps must remain frozen'; END IF;
    SELECT count(*) INTO n FROM gtfs.direction_pattern_compact;
    IF n<>st.verified OR n<>st.copied THEN
        RAISE EXCEPTION 'Count mismatch: compact %, verified %, scanned %',n,st.verified,st.copied;
    END IF;
    UPDATE gtfs.direction_compaction_state SET phase='verified',updated_at=clock_timestamp();
    RETURN n;
END $$;
REVOKE ALL ON FUNCTION gtfs.direction_compact_finish_verification() FROM PUBLIC;

UPDATE gtfs.direction_compaction_state SET phase='refresh',copied=0,verified=0,
    last_feed=NULL,last_attempt=NULL,last_pattern=NULL,last_sequence=NULL,last_source=NULL,
    legacy_bytes=pg_total_relation_size('gtfs.direction_pattern'),updated_at=clock_timestamp();
COMMIT;
SELECT phase,copied,verified FROM gtfs.direction_compaction_state;
