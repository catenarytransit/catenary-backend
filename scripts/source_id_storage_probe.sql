-- One physical table, one attempt, bounded sample. No production writes.
-- Run only against a local, independently mounted scratch tablespace:
-- psql "$DATABASE_URL" -v source_id=123 -v table=trips_compressed \
--     -v scratch_tablespace=source_id_scratch -v max_rows=100000 \
--     -f scripts/source_id_storage_probe.sql
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '10min';
SET LOCAL work_mem = '16MB';
SET LOCAL jit = off;

CREATE TEMP TABLE source_probe_config ON COMMIT DROP AS
SELECT :'source_id'::integer AS source_id, :'table'::text AS table_name,
       :'scratch_tablespace'::text AS scratch, :'max_rows'::bigint AS max_rows;

DO $$
DECLARE
    cfg record;
BEGIN
    SELECT * INTO STRICT cfg FROM source_probe_config;
    IF cfg.max_rows <= 0 OR cfg.source_id <= 0 THEN
        RAISE EXCEPTION 'source_id and max_rows must be positive';
    END IF;
    IF cfg.table_name NOT IN ('itinerary_pattern','direction_pattern',
        'trips_compressed','itinerary_pattern_meta','direction_pattern_meta',
        'maple_v2_structure','maple_v2_trip_major','maple_v2_stop_unified') THEN
        RAISE EXCEPTION 'Unsupported source-key storage probe table';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_tablespace
                   WHERE spcname=cfg.scratch AND pg_tablespace_location(oid) <> '')
       THEN RAISE EXCEPTION 'A non-default, external scratch tablespace is required'; END IF;
    IF NOT EXISTS (SELECT 1 FROM gtfs.source_registry WHERE source_id=cfg.source_id)
       THEN RAISE EXCEPTION 'Unknown source_id %', cfg.source_id; END IF;
END $$;

SELECT set_config('temp_tablespaces', quote_ident(:'scratch_tablespace'), true);

CREATE TEMP TABLE source_probe_result (
    representation text, rows bigint, heap_bytes bigint, index_bytes bigint,
    total_bytes bigint
) ON COMMIT DROP;

DO $$
DECLARE
    cfg record;
    src record;
    relation regclass;
    all_keys text;
    compact_keys text;
    compact_cols text;
    count_rows bigint;
    legacy_count bigint;
    layout text;
    selected_cols text;
    index_keys text;
BEGIN
    SELECT * INTO STRICT cfg FROM source_probe_config;
    SELECT * INTO STRICT src FROM gtfs.source_registry WHERE source_id=cfg.source_id;
    relation := format('gtfs.%I', cfg.table_name)::regclass;
    SELECT string_agg(format('%I', a.attname), ', ' ORDER BY k.ord),
           string_agg(format('%I', a.attname), ', ' ORDER BY k.ord)
               FILTER (WHERE a.attname NOT IN ('onestop_feed_id','attempt_id'))
      INTO all_keys, compact_keys
    FROM pg_constraint c
    CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum,ord)
    JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum
    WHERE c.conrelid=relation AND c.contype='p';
    IF all_keys IS NULL OR compact_keys IS NULL THEN
        RAISE EXCEPTION 'Expected source-scoped primary key on %', relation;
    END IF;
    SELECT string_agg(format('%I', attname), ', ' ORDER BY attnum)
      INTO compact_cols
    FROM pg_attribute
    WHERE attrelid=relation AND attnum > 0 AND NOT attisdropped
      AND attname NOT IN ('onestop_feed_id','attempt_id');

    -- Build and measure one sample at a time. Temp heap, TOAST and unique
    -- index are on scratch; temp data is not WAL logged. Same deterministic
    -- sample in one snapshot. Keep chateau and all GTFS IDs unchanged.
    FOREACH layout IN ARRAY ARRAY['legacy','source_id'] LOOP
        IF layout='legacy' THEN
            selected_cols := '*';
            index_keys := all_keys;
        ELSE
            selected_cols := format('%s::integer AS source_id, %s', cfg.source_id, compact_cols);
            index_keys := 'source_id, ' || compact_keys;
        END IF;
        EXECUTE format(
            'CREATE TEMP TABLE source_probe_rows ON COMMIT DROP TABLESPACE %I AS
             SELECT %s FROM %s
             WHERE onestop_feed_id=$1 AND attempt_id=$2
             ORDER BY %s LIMIT $3',
             cfg.scratch, selected_cols, relation, all_keys)
        USING src.onestop_feed_id, src.attempt_id, cfg.max_rows;
        EXECUTE format('CREATE UNIQUE INDEX ON pg_temp.source_probe_rows (%s) TABLESPACE %I',
                       index_keys, cfg.scratch);
        SELECT count(*) INTO count_rows FROM pg_temp.source_probe_rows;
        IF layout='legacy' THEN legacy_count := count_rows;
        ELSIF count_rows IS DISTINCT FROM legacy_count THEN
            RAISE EXCEPTION 'Sample coverage mismatch';
        END IF;
        INSERT INTO source_probe_result
        SELECT layout, count_rows,
               pg_relation_size('pg_temp.source_probe_rows'),
               pg_indexes_size('pg_temp.source_probe_rows'),
               pg_total_relation_size('pg_temp.source_probe_rows');
        DROP TABLE pg_temp.source_probe_rows;
    END LOOP;
    IF legacy_count=0 THEN
        RAISE EXCEPTION 'No physical rows for this source/table (possibly Maple v2-only)';
    END IF;
END $$;

SELECT *, pg_size_pretty(total_bytes) AS total_pretty FROM source_probe_result
ORDER BY representation;
SELECT l.rows, l.total_bytes - n.total_bytes AS bytes_saved,
       round(100.0*(l.total_bytes-n.total_bytes)/NULLIF(l.total_bytes,0),2) AS percent_saved
FROM source_probe_result l CROSS JOIN source_probe_result n
WHERE l.representation='legacy' AND n.representation='source_id';
ROLLBACK;
