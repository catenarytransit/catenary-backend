-- IF NOT EXISTS does not validate an interrupted or incorrectly defined index.
DO $index_check$
DECLARE
    trips regclass := 'gtfs.trips_compressed'::regclass;
    expanded boolean;
    trip_idx regclass;
BEGIN
    expanded := EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=trips
        AND attname='onestop_feed_id' AND NOT attisdropped);
    trip_idx := CASE WHEN expanded THEN to_regclass('gtfs.trips_compressed_source_trip_uidx')
        ELSE to_regclass('gtfs.trips_compressed_pkey') END;
    IF NOT EXISTS (
        SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
        JOIN pg_am a ON a.oid=c.relam
        WHERE i.indexrelid=trip_idx AND i.indrelid=trips
          AND i.indisvalid AND i.indisready AND i.indislive AND i.indisunique
          AND (expanded OR i.indisprimary)
          AND i.indpred IS NULL AND i.indexprs IS NULL
          AND i.indnatts=2 AND i.indnkeyatts=2 AND a.amname='btree'
          AND pg_get_indexdef(i.indexrelid,1,true)='source_id'
          AND pg_get_indexdef(i.indexrelid,2,true)='trip_id'
    ) THEN RAISE EXCEPTION 'Missing/invalid numeric trip index; inspect, drop only an invalid candidate CONCURRENTLY, rebuild, then retry'; END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
        JOIN pg_am a ON a.oid=c.relam
        WHERE i.indexrelid=to_regclass('gtfs.trips_compressed_source_itin_trip_idx')
          AND i.indrelid=trips AND i.indisvalid AND i.indisready AND i.indislive
          AND i.indpred IS NULL AND i.indexprs IS NULL
          AND i.indnatts=3 AND i.indnkeyatts=3 AND a.amname='btree'
          AND pg_get_indexdef(i.indexrelid,1,true)='source_id'
          AND pg_get_indexdef(i.indexrelid,2,true)='itinerary_pattern_id'
          AND pg_get_indexdef(i.indexrelid,3,true)='trip_id'
    ) THEN RAISE EXCEPTION 'Missing/invalid source itinerary index; inspect and repair before retry'; END IF;
END $index_check$;
