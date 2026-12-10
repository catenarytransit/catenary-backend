\set ON_ERROR_STOP on
\if :{?batch_size}
\else
  \set batch_size 50000
\endif
-- Autocommit required (CALL commits each bounded batch). Do not use -1.
SET lock_timeout='5s';
SET statement_timeout=0;
SET plan_cache_mode=force_custom_plan;
SELECT pg_advisory_lock(hashtext('gtfs.trips_compressed source migration'));
SELECT gtfs.source_reconcile_legacy_table('trips_compressed') AS newly_registered;
CREATE OR REPLACE PROCEDURE gtfs.backfill_trips_compressed_source_id(p_batch integer)
LANGUAGE plpgsql AS $$
DECLARE
    last_feed text; last_attempt text; last_trip text;
    next_feed text; next_attempt text; next_trip text;
    n bigint; total bigint:=0;
BEGIN
    IF p_batch IS NULL OR p_batch<1 OR p_batch>500000 THEN
        RAISE EXCEPTION 'batch_size must be in 1..500000';
    END IF;
    LOOP
        -- Walk the original PK in order. Restarting scans already-completed
        -- keys but only writes rows whose stored source is absent/incorrect.
        WITH batch AS MATERIALIZED (
            SELECT onestop_feed_id,attempt_id,trip_id
            FROM gtfs.trips_compressed
            WHERE last_feed IS NULL OR
                (onestop_feed_id,attempt_id,trip_id)>(last_feed,last_attempt,last_trip)
            ORDER BY onestop_feed_id,attempt_id,trip_id LIMIT p_batch
        ), changed AS (
            UPDATE gtfs.trips_compressed t SET source_id=s.source_id
            FROM batch b JOIN gtfs.source_registry s USING(onestop_feed_id,attempt_id)
            WHERE (t.onestop_feed_id,t.attempt_id,t.trip_id)=(b.onestop_feed_id,b.attempt_id,b.trip_id)
              AND t.source_id IS DISTINCT FROM s.source_id RETURNING 1
        )
        SELECT b.onestop_feed_id,b.attempt_id,b.trip_id,(SELECT count(*) FROM changed)
        INTO next_feed,next_attempt,next_trip,n
        FROM batch b ORDER BY onestop_feed_id DESC,attempt_id DESC,trip_id DESC LIMIT 1;
        EXIT WHEN NOT FOUND;
        last_feed:=next_feed; last_attempt:=next_attempt; last_trip:=next_trip;
        total:=total+n;
        COMMIT;
        RAISE NOTICE 'trips source backfill: updated %, total %, cursor (%,%,%)',n,total,last_feed,last_attempt,last_trip;
    END LOOP;
END $$;
CALL gtfs.backfill_trips_compressed_source_id(:'batch_size'::integer);
DROP PROCEDURE gtfs.backfill_trips_compressed_source_id(integer);
SELECT pg_advisory_unlock(hashtext('gtfs.trips_compressed source migration'));
