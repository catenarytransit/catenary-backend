\set ON_ERROR_STOP on
\if :{?compact_tablespace}
\else
  \echo 'Specify -v compact_tablespace=source_id_scratch (external durable tablespace)'
  \quit 3
\endif
\if :{?allow_default_tablespace_for_test}
\else
  \set allow_default_tablespace_for_test false
\endif
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout='10min';
SET LOCAL work_mem='16MB';
SELECT set_config('gtfs.compact_tablespace', :'compact_tablespace', true);
SELECT set_config('gtfs.compact_allow_default_for_test', :'allow_default_tablespace_for_test', true);

-- This lock drains pending writers, permits SELECT, and serializes installing
-- the write freeze. Stop all Maple/maintenance jobs BEFORE running this file.
LOCK TABLE gtfs.direction_pattern IN SHARE ROW EXCLUSIVE MODE;
-- Only the two documented view/rule dependencies may reference the old
-- heap at cutover; otherwise a retained dependent could serve stale data.
CREATE FUNCTION gtfs.direction_compaction_check_dependencies(p_relation regclass)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE dep text;
BEGIN
    SELECT pg_describe_object(d.classid,d.objid,d.objsubid) INTO dep
    FROM pg_depend d
    LEFT JOIN pg_rewrite rw ON d.classid='pg_rewrite'::regclass AND rw.oid=d.objid
    WHERE d.refclassid='pg_class'::regclass AND d.refobjid=p_relation
      AND d.deptype='n'
      AND NOT coalesce(rw.ev_class IN ('gtfs.source_direction_pattern'::regclass,'gtfs.write_source_direction_pattern'::regclass),false)
    LIMIT 1;
    IF FOUND THEN RAISE EXCEPTION 'Unexpected dependency on legacy heap: %',dep; END IF;
    -- Physical replication is supported; logical publication membership
    -- requires its own replication/subscriber migration, not a rename.
    IF EXISTS (SELECT 1 FROM pg_publication WHERE puballtables)
       OR EXISTS (SELECT 1 FROM pg_publication_rel WHERE prrelid=p_relation)
       OR EXISTS (SELECT 1 FROM pg_publication_namespace pn JOIN pg_class c ON c.relnamespace=pn.pnnspid WHERE c.oid=p_relation)
    THEN RAISE EXCEPTION 'Logical publication requires a separate subscriber migration'; END IF;
END $$;
REVOKE ALL ON FUNCTION gtfs.direction_compaction_check_dependencies(regclass) FROM PUBLIC;

SELECT gtfs.direction_compaction_check_dependencies('gtfs.direction_pattern');
DO $$
DECLARE cols text[]; expected text[]; missing record; ix record;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_tablespace
        WHERE spcname=current_setting('gtfs.compact_tablespace')
          AND (pg_tablespace_location(oid)<>'' OR
               current_setting('gtfs.compact_allow_default_for_test')::boolean)
    ) THEN RAISE EXCEPTION 'An explicitly chosen external durable tablespace is required'; END IF;
    IF to_regclass('gtfs.direction_pattern_legacy') IS NOT NULL
       OR to_regclass('gtfs.direction_pattern_compact') IS NOT NULL
       OR to_regclass('gtfs.direction_compaction_state') IS NOT NULL THEN
        RAISE EXCEPTION 'Existing migration state; inspect and resume/reset explicitly';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_class WHERE oid='gtfs.direction_pattern'::regclass
                   AND relkind='r' AND relpersistence='p' AND NOT relrowsecurity
                   AND relowner=(SELECT oid FROM pg_roles WHERE rolname=current_user)) THEN
        RAISE EXCEPTION 'Run as legacy table owner; unexpected relation/RLS';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.direction_pattern'::regclass
               AND attnum>0 AND NOT attisdropped AND attacl IS NOT NULL) THEN
        RAISE EXCEPTION 'Column ACLs require manual migration review';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='gtfs.direction_pattern'::regclass AND NOT tgisinternal)
       OR EXISTS (SELECT 1 FROM pg_constraint WHERE contype='f' AND
                  (conrelid='gtfs.direction_pattern'::regclass OR confrelid='gtfs.direction_pattern'::regclass))
       OR EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid='gtfs.direction_pattern'::regclass
                  OR inhparent='gtfs.direction_pattern'::regclass) THEN
        RAISE EXCEPTION 'Unexpected triggers, foreign keys or inheritance; review manually';
    END IF;
    SELECT array_agg(attname::text||':'||format_type(atttypid,atttypmod) ORDER BY attnum)
        INTO cols FROM pg_attribute WHERE attrelid='gtfs.direction_pattern'::regclass AND attnum>0 AND NOT attisdropped;
    expected := ARRAY['chateau:text','direction_pattern_id:text','stop_id:text','stop_sequence:oid',
        'arrival_time_since_start:integer','departure_time_since_start:integer','interpolated_time_since_start:integer',
        'onestop_feed_id:text','attempt_id:text','stop_headsign_idx:smallint'];
    IF cols IS DISTINCT FROM expected THEN RAISE EXCEPTION 'Unexpected direction_pattern columns: %',cols; END IF;
    IF EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='gtfs.direction_pattern'::regclass
        AND attnum>0 AND NOT attisdropped AND (atthasdef OR attgenerated<>'' OR attidentity<>''
        OR attcollation<> (SELECT typcollation FROM pg_type WHERE oid=atttypid))) THEN
        RAISE EXCEPTION 'Unexpected column default, generated value or nondefault collation';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='gtfs.direction_pattern'::regclass AND contype NOT IN ('p','n')) THEN
        RAISE EXCEPTION 'Unexpected legacy constraint; review before compaction';
    END IF;
    -- Match the two production secondary indexes and the composite primary key.
    -- Refuse unknown indexes instead of silently losing their semantics.
    FOR ix IN SELECT i.indisprimary, i.indisunique, i.indisvalid, i.indisready,
                i.indpred IS NULL AS full_index, i.indexprs IS NULL AS plain,
                i.indnatts=i.indnkeyatts AS no_include, am.amname,
                ARRAY(SELECT pg_get_indexdef(i.indexrelid,k,true)
                      FROM generate_series(1,i.indnkeyatts::integer) k) AS keys
        FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am am ON am.oid=c.relam
        WHERE i.indrelid='gtfs.direction_pattern'::regclass
    LOOP
        IF NOT (ix.indisvalid AND ix.indisready AND ix.full_index AND ix.plain AND ix.no_include AND ix.amname='btree'
            AND ((ix.indisprimary AND ix.indisunique AND ix.keys=ARRAY['onestop_feed_id','attempt_id','direction_pattern_id','stop_sequence'])
              OR (NOT ix.indisprimary AND NOT ix.indisunique AND
                  (ix.keys=ARRAY['chateau','stop_id'] OR ix.keys=ARRAY['chateau','direction_pattern_id']))))
        THEN RAISE EXCEPTION 'Unexpected legacy index definition: %',ix; END IF;
    END LOOP;
    IF (SELECT count(*) FROM pg_index WHERE indrelid='gtfs.direction_pattern'::regclass)<>3
       OR NOT EXISTS (SELECT 1 FROM pg_index WHERE indrelid='gtfs.direction_pattern'::regclass AND indisprimary)
    THEN RAISE EXCEPTION 'Expected exactly three legacy indexes'; END IF;

    -- Index skip-scan across distinct sources; no 15 GB sort and no missing
    -- historical rows. All sources must be registered, not just active ones.
    WITH RECURSIVE keys(feed,attempt) AS (
        (SELECT onestop_feed_id,attempt_id FROM gtfs.direction_pattern ORDER BY 1,2 LIMIT 1)
        UNION ALL
        SELECT n.onestop_feed_id,n.attempt_id FROM keys k CROSS JOIN LATERAL (
            SELECT p.onestop_feed_id,p.attempt_id FROM gtfs.direction_pattern p
            WHERE (p.onestop_feed_id,p.attempt_id)>(k.feed,k.attempt)
            ORDER BY p.onestop_feed_id,p.attempt_id LIMIT 1
        ) n
    )
    SELECT k.* INTO missing FROM keys k WHERE NOT EXISTS (
        SELECT 1 FROM gtfs.source_registry s WHERE s.onestop_feed_id=k.feed AND s.attempt_id=k.attempt
    ) LIMIT 1;
    IF FOUND THEN RAISE EXCEPTION 'Unmapped legacy source % / %; run registry reconciliation first',missing.feed,missing.attempt; END IF;
END $$;

CREATE FUNCTION gtfs.direction_compaction_freeze() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'direction_pattern is frozen for source-ID compaction; stop Maple/maintenance until explicitly enabled';
END $$;
CREATE TRIGGER direction_compaction_frozen
BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE ON gtfs.direction_pattern
FOR EACH STATEMENT EXECUTE FUNCTION gtfs.direction_compaction_freeze();
ALTER TABLE gtfs.direction_pattern ENABLE ALWAYS TRIGGER direction_compaction_frozen;

-- Heap AND all indexes go to the external tablespace. Logged, not UNLOGGED:
-- crash recovery, backups and replication continue to apply.
CREATE TABLE gtfs.direction_pattern_compact (
    source_id integer NOT NULL REFERENCES gtfs.source_registry(source_id) ON DELETE RESTRICT,
    chateau text NOT NULL,
    direction_pattern_id text NOT NULL,
    stop_id text NOT NULL,
    stop_sequence oid NOT NULL,
    arrival_time_since_start integer,
    departure_time_since_start integer,
    interpolated_time_since_start integer,
    stop_headsign_idx smallint,
    PRIMARY KEY(source_id,direction_pattern_id,stop_sequence)
        USING INDEX TABLESPACE :"compact_tablespace"
) TABLESPACE :"compact_tablespace";
CREATE INDEX direction_pattern_compact_chateau_stop
ON gtfs.direction_pattern_compact(chateau,stop_id) TABLESPACE :"compact_tablespace";
CREATE INDEX direction_pattern_compact_chateau_id
ON gtfs.direction_pattern_compact(chateau,direction_pattern_id) TABLESPACE :"compact_tablespace";
-- Remove any non-owner default grants during copy. Recreate needed grants
-- from the old relation only during cutover.
DO $$
DECLARE a record;
BEGIN
    FOR a IN SELECT DISTINCT x.grantee FROM pg_class c
        CROSS JOIN LATERAL aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) x
        WHERE c.oid='gtfs.direction_pattern_compact'::regclass AND x.grantee<>c.relowner
    LOOP
        EXECUTE format('REVOKE ALL ON gtfs.direction_pattern_compact FROM %s',
            CASE WHEN a.grantee=0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(a.grantee)) END);
    END LOOP;
END $$;

CREATE TABLE gtfs.direction_compaction_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    phase text NOT NULL CHECK(phase IN ('copy','verify','count','verified','cutover','live','retired','rolled_back')),
    tablespace_name text NOT NULL,
    last_feed text, last_attempt text, last_pattern text, last_sequence oid,
    copied bigint NOT NULL DEFAULT 0, verified bigint NOT NULL DEFAULT 0,
    legacy_bytes bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
) TABLESPACE :"compact_tablespace";
REVOKE ALL ON gtfs.direction_compaction_state FROM PUBLIC;
INSERT INTO gtfs.direction_compaction_state(phase,tablespace_name,legacy_bytes)
VALUES('copy',:'compact_tablespace',pg_total_relation_size('gtfs.direction_pattern'));

\ir source_id_direction_compact_batch_functions.sql
COMMIT;
SELECT * FROM gtfs.direction_compaction_state;
