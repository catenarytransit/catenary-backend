-- Read-only exact validation, including NULL and orphan IDs.
DO $mapping_check$
DECLARE expanded boolean;
BEGIN
    expanded := EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.trips_compressed'::regclass
        AND attname='onestop_feed_id' AND NOT attisdropped);
    IF expanded THEN
        IF EXISTS (SELECT 1 FROM gtfs.trips_compressed t
            LEFT JOIN gtfs.source_registry s ON s.source_id=t.source_id
            WHERE s.source_id IS NULL
               OR t.onestop_feed_id IS DISTINCT FROM s.onestop_feed_id
               OR t.attempt_id IS DISTINCT FROM s.attempt_id) THEN
            RAISE EXCEPTION 'Missing or incorrect trip source mapping; finish/repair backfill';
        END IF;
    ELSE
        IF EXISTS (SELECT 1 FROM gtfs.trips_compressed t
            LEFT JOIN gtfs.source_registry s ON s.source_id=t.source_id
            WHERE s.source_id IS NULL) THEN
            RAISE EXCEPTION 'Missing trip source mapping';
        END IF;
    END IF;
END $mapping_check$;
