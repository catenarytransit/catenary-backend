-- Dispatch by actual physical layout so direction and trips can be cut over in either order.
-- to_regclass is deliberately NULL-safe: SQL may evaluate both sides of AND
-- or OR even when p_table names another relation. A missing relation must
-- never be mistaken for a migrated table.
CREATE OR REPLACE FUNCTION gtfs.source_delete_rows(p_table text,p_sources integer[])
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; feed_col text;
BEGIN
    IF p_table IS NULL OR NOT p_table=ANY(ARRAY['trips_compressed','trip_frequencies','itinerary_pattern','itinerary_pattern_meta','direction_pattern','direction_pattern_meta','calendar_dates','calendar','stopsforroute','transfers','rail_map_corridors','shapes','stops','routes','agencies','feed_info']) THEN
        RAISE EXCEPTION 'Unsupported source delete relation %',p_table;
    END IF;
    IF p_table='trips_compressed' AND EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('gtfs.trips_compressed') AND attname='source_id' AND NOT attisdropped) AND NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('gtfs.trips_compressed') AND attname='onestop_feed_id' AND NOT attisdropped) THEN
        DELETE FROM gtfs.trips_compressed WHERE source_id=ANY(p_sources);
        GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
    END IF;
    IF p_table='direction_pattern' AND EXISTS (SELECT 1 FROM pg_class WHERE oid=to_regclass('gtfs.direction_pattern') AND relkind='v') THEN
        DELETE FROM gtfs.direction_pattern_compact WHERE source_id=ANY(p_sources);
        GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
    END IF;
    feed_col := CASE WHEN p_table='agencies' THEN 'static_onestop_id' ELSE 'onestop_feed_id' END;
    EXECUTE format('DELETE FROM gtfs.%I t USING gtfs.source_registry s
        WHERE s.source_id=ANY($1) AND t.%I=s.onestop_feed_id AND t.attempt_id=s.attempt_id',
        p_table,feed_col) USING p_sources;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE OR REPLACE FUNCTION gtfs.source_set_chateau(p_table text,p_sources integer[],p_chateau text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; feed_col text;
BEGIN
    IF p_table IS NULL OR NOT p_table=ANY(ARRAY['agencies','routes','shapes','rail_map_corridors','stops','calendar','calendar_dates','feed_info','trips_compressed','itinerary_pattern','itinerary_pattern_meta','direction_pattern','direction_pattern_meta']) THEN
        RAISE EXCEPTION 'Unsupported source reassignment relation %',p_table;
    END IF;
    IF p_table='trips_compressed' AND EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('gtfs.trips_compressed') AND attname='source_id' AND NOT attisdropped) AND NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('gtfs.trips_compressed') AND attname='onestop_feed_id' AND NOT attisdropped) THEN
        UPDATE gtfs.trips_compressed SET chateau=p_chateau
        WHERE source_id=ANY(p_sources) AND chateau IS DISTINCT FROM p_chateau;
        GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
    END IF;
    IF p_table='direction_pattern' AND EXISTS (SELECT 1 FROM pg_class WHERE oid=to_regclass('gtfs.direction_pattern') AND relkind='v') THEN
        UPDATE gtfs.direction_pattern_compact SET chateau=p_chateau
        WHERE source_id=ANY(p_sources) AND chateau IS DISTINCT FROM p_chateau;
        GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
    END IF;
    feed_col := CASE WHEN p_table='agencies' THEN 'static_onestop_id' ELSE 'onestop_feed_id' END;
    EXECUTE format('UPDATE gtfs.%I t SET chateau=$2 FROM gtfs.source_registry s
        WHERE s.source_id=ANY($1) AND t.%I=s.onestop_feed_id AND t.attempt_id=s.attempt_id
          AND t.chateau IS DISTINCT FROM $2',p_table,feed_col) USING p_sources,p_chateau;
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;

CREATE OR REPLACE FUNCTION gtfs.source_reconcile_legacy_table(p_table text)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint; feed_col text;
BEGIN
    IF p_table IS NULL OR NOT p_table=ANY(ARRAY['trips_compressed','trip_frequencies','itinerary_pattern','itinerary_pattern_meta','direction_pattern','direction_pattern_meta','calendar_dates','calendar','stopsforroute','transfers','rail_map_corridors','shapes','stops','routes','agencies','feed_info','maple_v2_structure','maple_v2_trip_major','maple_v2_stop_unified']) THEN
        RAISE EXCEPTION 'Unsupported legacy source relation %',p_table;
    END IF;
    -- Every compact row has a validated registry foreign key.
    IF (p_table='trips_compressed' AND EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('gtfs.trips_compressed') AND attname='source_id' AND NOT attisdropped) AND NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('gtfs.trips_compressed') AND attname='onestop_feed_id' AND NOT attisdropped)) OR (p_table='direction_pattern' AND EXISTS (SELECT 1 FROM pg_class WHERE oid=to_regclass('gtfs.direction_pattern') AND relkind='v')) THEN RETURN 0; END IF;
    feed_col := CASE WHEN p_table='agencies' THEN 'static_onestop_id' ELSE 'onestop_feed_id' END;
    EXECUTE format($q$
        WITH RECURSIVE keys(feed,attempt) AS (
            (SELECT %1$I,attempt_id FROM gtfs.%2$I ORDER BY %1$I,attempt_id LIMIT 1)
            UNION ALL
            SELECT k2.feed,k2.attempt FROM keys k
            CROSS JOIN LATERAL (
                SELECT p.%1$I AS feed,p.attempt_id AS attempt FROM gtfs.%2$I p
                WHERE (p.%1$I,p.attempt_id)>(k.feed,k.attempt)
                ORDER BY p.%1$I,p.attempt_id LIMIT 1
            ) k2
        )
        INSERT INTO gtfs.source_registry(onestop_feed_id,attempt_id)
        SELECT feed,attempt FROM keys k WHERE NOT EXISTS (
            SELECT 1 FROM gtfs.source_registry s WHERE s.onestop_feed_id=k.feed AND s.attempt_id=k.attempt
        ) ON CONFLICT (onestop_feed_id,attempt_id) DO NOTHING
    $q$,feed_col,p_table);
    GET DIAGNOSTICS n=ROW_COUNT; RETURN n;
END $$;
