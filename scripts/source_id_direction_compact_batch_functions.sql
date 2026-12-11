-- The state row serializes all batches. Keyset progress and inserted rows
-- commit together; a canceled transaction cannot advance the cursor.
CREATE FUNCTION gtfs.direction_compact_batch(p_limit integer)
RETURNS TABLE(phase text, batch_rows bigint, copied bigint, verified bigint)
LANGUAGE plpgsql AS $$
DECLARE st gtfs.direction_compaction_state%ROWTYPE; res record;
    batch_sql text; suffix text; n bigint;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 100000 THEN
        RAISE EXCEPTION 'Batch limit must be 1..100000';
    END IF;
    SELECT * INTO STRICT st FROM gtfs.direction_compaction_state FOR UPDATE;
    IF st.phase NOT IN ('copy','verify') THEN
        RETURN QUERY SELECT st.phase,0::bigint,st.copied,st.verified; RETURN;
    END IF;
    -- Separate the first-page plan from later pages, avoiding a generic OR
    -- plan that scans from the beginning on every batch. Dynamic SQL here
    -- consists entirely of constant fragments; cursor values are bound.
    batch_sql := 'WITH batch AS MATERIALIZED (
        SELECT p.* FROM gtfs.direction_pattern p ' ||
        CASE WHEN st.last_feed IS NULL THEN ''
             ELSE 'WHERE (p.onestop_feed_id,p.attempt_id,p.direction_pattern_id,p.stop_sequence)>($1,$2,$3,$4)' END ||
        ' ORDER BY p.onestop_feed_id,p.attempt_id,p.direction_pattern_id,p.stop_sequence LIMIT $5),
      tail AS (SELECT onestop_feed_id,attempt_id,direction_pattern_id,stop_sequence FROM batch
               ORDER BY onestop_feed_id DESC,attempt_id DESC,direction_pattern_id DESC,stop_sequence DESC LIMIT 1)';
    IF st.phase='copy' THEN
        suffix := ', changed AS (
            INSERT INTO gtfs.direction_pattern_compact(source_id,chateau,direction_pattern_id,stop_id,
                stop_sequence,arrival_time_since_start,departure_time_since_start,interpolated_time_since_start,stop_headsign_idx)
            SELECT s.source_id,b.chateau,b.direction_pattern_id,b.stop_id,b.stop_sequence,
                b.arrival_time_since_start,b.departure_time_since_start,b.interpolated_time_since_start,b.stop_headsign_idx
            FROM batch b LEFT JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id)
            RETURNING 1
        ), stats AS (SELECT (SELECT count(*) FROM batch) AS n,(SELECT count(*) FROM changed) AS checked)';
    ELSE
        -- Parameterized PK probes; OFFSET 0 keeps the planner from rescanning
        -- the entire compact heap in a hash join for every tiny page.
        suffix := ', stats AS (
            SELECT count(*) AS n,count(*) FILTER (WHERE c.source_id IS NOT NULL AND
               ROW(c.chateau,c.stop_id,c.arrival_time_since_start,c.departure_time_since_start,
                   c.interpolated_time_since_start,c.stop_headsign_idx)
               IS NOT DISTINCT FROM
               ROW(b.chateau,b.stop_id,b.arrival_time_since_start,b.departure_time_since_start,
                   b.interpolated_time_since_start,b.stop_headsign_idx)) AS checked
            FROM batch b LEFT JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id)
            LEFT JOIN LATERAL (
                SELECT * FROM gtfs.direction_pattern_compact c WHERE c.source_id=s.source_id
                AND c.direction_pattern_id=b.direction_pattern_id AND c.stop_sequence=b.stop_sequence OFFSET 0
            ) c ON true
        )';
    END IF;
    EXECUTE batch_sql || suffix ||
        ' SELECT stats.*,tail.* FROM stats LEFT JOIN tail ON true'
    INTO STRICT res USING st.last_feed,st.last_attempt,st.last_pattern,st.last_sequence,p_limit;
    IF res.n<>res.checked THEN
        RAISE EXCEPTION 'Direction compaction % mismatch: scanned %, checked % after %/%/%/%',
            st.phase,res.n,res.checked,st.last_feed,st.last_attempt,st.last_pattern,st.last_sequence;
    END IF;
    n := res.n;
    IF n=0 THEN
        UPDATE gtfs.direction_compaction_state SET
            phase=CASE WHEN st.phase='copy' THEN 'verify' ELSE 'count' END,
            last_feed=NULL,last_attempt=NULL,last_pattern=NULL,last_sequence=NULL,updated_at=clock_timestamp()
        RETURNING * INTO st;
    ELSE
        UPDATE gtfs.direction_compaction_state SET
            last_feed=res.onestop_feed_id,last_attempt=res.attempt_id,last_pattern=res.direction_pattern_id,
            last_sequence=res.stop_sequence,
            copied=st.copied+CASE WHEN st.phase='copy' THEN n ELSE 0 END,
            verified=st.verified+CASE WHEN st.phase='verify' THEN n ELSE 0 END,updated_at=clock_timestamp()
        RETURNING * INTO st;
    END IF;
    RETURN QUERY SELECT st.phase,n,st.copied,st.verified;
END $$;

-- One independent count after row-by-row parity. Equal counts and PK
-- uniqueness prove that there are no additional rows in the compact heap.
CREATE FUNCTION gtfs.direction_compact_finish_verification() RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE st gtfs.direction_compaction_state%ROWTYPE; n bigint;
BEGIN
    SELECT * INTO STRICT st FROM gtfs.direction_compaction_state FOR UPDATE;
    IF st.phase<>'count' THEN RAISE EXCEPTION 'Finish all copy and verification batches first'; END IF;
    LOCK TABLE gtfs.direction_pattern_compact IN SHARE MODE;
    SELECT count(*) INTO n FROM gtfs.direction_pattern_compact;
    IF n<>st.verified OR n<>st.copied THEN
        RAISE EXCEPTION 'Count mismatch: compact %, verified %, copied %',n,st.verified,st.copied;
    END IF;
    -- Prevent mutation between parity check and read-only cutover.
    CREATE TRIGGER direction_compaction_frozen
    BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON gtfs.direction_pattern_compact
    FOR EACH STATEMENT EXECUTE FUNCTION gtfs.direction_compaction_freeze();
    ALTER TABLE gtfs.direction_pattern_compact ENABLE ALWAYS TRIGGER direction_compaction_frozen;
    UPDATE gtfs.direction_compaction_state SET phase='verified',updated_at=clock_timestamp();
    RETURN n;
END $$;
REVOKE ALL ON FUNCTION gtfs.direction_compact_batch(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION gtfs.direction_compact_finish_verification() FROM PUBLIC;
