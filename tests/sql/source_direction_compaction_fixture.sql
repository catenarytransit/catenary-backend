\set ON_ERROR_STOP on
-- Run in an EMPTY disposable database. The operator scripts are tested
-- directly, including their psql transaction boundaries, not mocked.
CREATE SCHEMA gtfs;
CREATE TABLE gtfs.source_registry(
    source_id integer PRIMARY KEY, onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    UNIQUE(onestop_feed_id,attempt_id)
);
INSERT INTO gtfs.source_registry VALUES(1,'f','old'),(2,'f','new'),(3,'g','old'),(4,'f','future');
CREATE TABLE gtfs.direction_pattern(
    chateau text NOT NULL, direction_pattern_id text NOT NULL, stop_id text NOT NULL, stop_sequence oid NOT NULL,
    arrival_time_since_start integer, departure_time_since_start integer, interpolated_time_since_start integer,
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL, stop_headsign_idx smallint,
    PRIMARY KEY(onestop_feed_id,attempt_id,direction_pattern_id,stop_sequence)
);
CREATE INDEX direction_pattern_chateau_and_stop ON gtfs.direction_pattern(chateau,stop_id);
CREATE INDEX direction_pattern_chateau_and_id ON gtfs.direction_pattern(chateau,direction_pattern_id);
INSERT INTO gtfs.direction_pattern VALUES
    ('c','p','s',0,10,20,NULL,'f','old',NULL),
    ('c','p','s',1,NULL,NULL,35,'f','old',1),
    ('c','p','s',0,-2,30,NULL,'f','new',NULL),
    ('c','p','s',0,40,50,NULL,'g','old',2),
    ('z','q','other',4294967295,60,NULL,NULL,'f','old',NULL);
\ir ../../scripts/source_id_direction_compact_legacy_interfaces.sql
CREATE TEMP TABLE original_rows AS SELECT * FROM gtfs.direction_pattern;
CREATE ROLE direction_compaction_reader;
GRANT USAGE ON SCHEMA gtfs TO direction_compaction_reader;
GRANT SELECT ON gtfs.direction_pattern,gtfs.source_direction_pattern TO direction_compaction_reader;

\set compact_tablespace pg_default
\set allow_default_tablespace_for_test true
\ir ../../scripts/source_id_direction_compact_prepare.sql

-- Prove the old heap is readable, but insert/update/delete/truncate fail.
DO $$
BEGIN
    IF (SELECT count(*) FROM gtfs.direction_pattern)<>5 THEN RAISE EXCEPTION 'Legacy reads changed'; END IF;
    BEGIN
        DELETE FROM gtfs.direction_pattern;
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='freeze did not block delete';
    EXCEPTION WHEN SQLSTATE 'P0001' THEN
        IF SQLERRM NOT LIKE '%frozen%' THEN RAISE; END IF;
    END;
    BEGIN
        INSERT INTO gtfs.write_source_direction_pattern(source_id,chateau,direction_pattern_id,stop_id,stop_sequence)
        VALUES(4,'c','future','s',0);
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='freeze did not block write rule';
    EXCEPTION WHEN SQLSTATE 'P0001' THEN
        IF SQLERRM NOT LIKE '%frozen%' THEN RAISE; END IF;
    END;
    BEGIN
        TRUNCATE gtfs.direction_pattern;
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='freeze did not block truncate';
    EXCEPTION WHEN SQLSTATE 'P0001' THEN
        IF SQLERRM NOT LIKE '%frozen%' THEN RAISE; END IF;
    END;
END $$;

-- An interrupted transaction cannot advance the checkpoint or leave rows.
BEGIN;
SELECT * FROM gtfs.direction_compact_batch(2);
ROLLBACK;
DO $$
BEGIN
    IF (SELECT copied FROM gtfs.direction_compaction_state)<>0
       OR (SELECT count(*) FROM gtfs.direction_pattern_compact)<>0
    THEN RAISE EXCEPTION 'Batch rollback lost checkpoint atomicity'; END IF;
END $$;
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
DO $$
BEGIN
    IF (SELECT phase FROM gtfs.direction_compaction_state)<>'verify'
       OR (SELECT copied FROM gtfs.direction_compaction_state)<>5 THEN
        RAISE EXCEPTION 'Copy did not advance correctly';
    END IF;
END $$;
-- A corrupt target must prevent even one verification batch committing.
UPDATE gtfs.direction_pattern_compact SET stop_id='corrupt' WHERE source_id=2;
DO $$
BEGIN
    BEGIN
        PERFORM gtfs.direction_compact_batch(2);
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='parity check missed corruption';
    EXCEPTION WHEN SQLSTATE 'P0001' THEN
        IF SQLERRM NOT LIKE '%mismatch%' THEN RAISE; END IF;
    END;
    IF (SELECT verified FROM gtfs.direction_compaction_state)<>0 THEN
        RAISE EXCEPTION 'Failed verification advanced cursor';
    END IF;
END $$;
UPDATE gtfs.direction_pattern_compact SET stop_id='s' WHERE source_id=2;
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT gtfs.direction_compact_finish_verification();
\ir ../../scripts/source_id_direction_compact_cutover.sql

DO $$
BEGIN
    IF EXISTS(
        (SELECT * FROM original_rows EXCEPT ALL SELECT * FROM gtfs.direction_pattern)
        UNION ALL
        (SELECT * FROM gtfs.direction_pattern EXCEPT ALL SELECT * FROM original_rows)
    ) THEN RAISE EXCEPTION 'Legacy compatibility view changed rows'; END IF;
    IF NOT has_table_privilege('direction_compaction_reader','gtfs.direction_pattern','SELECT') THEN
        RAISE EXCEPTION 'Legacy read grant lost';
    END IF;
    BEGIN
        PERFORM gtfs.source_delete_rows('direction_pattern',ARRAY[1]);
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='canary is writable';
    EXCEPTION WHEN SQLSTATE 'P0001' THEN
        IF SQLERRM NOT LIKE '%frozen%' THEN RAISE; END IF;
    END;
END $$;
SET ROLE direction_compaction_reader;
SELECT count(*) FROM gtfs.direction_pattern;
SELECT count(*) FROM gtfs.source_direction_pattern;
RESET ROLE;
\ir ../../scripts/source_id_direction_compact_rollback.sql
DO $$
BEGIN
    IF (SELECT relkind FROM pg_class WHERE oid='gtfs.direction_pattern'::regclass)<>'r'
       OR (SELECT count(*) FROM gtfs.direction_pattern)<>5 THEN
        RAISE EXCEPTION 'Physical rollback did not restore heap';
    END IF;
    UPDATE gtfs.direction_pattern SET chateau='c' WHERE chateau='c';
END $$;
\set confirm DISCARD_CANDIDATE
\ir ../../scripts/source_id_direction_compact_reset.sql

-- Run a second migration and exercise the live source-ID write interfaces.
\ir ../../scripts/source_id_direction_compact_prepare.sql
SELECT * FROM gtfs.direction_compact_batch(100);
SELECT * FROM gtfs.direction_compact_batch(100);
SELECT * FROM gtfs.direction_compact_batch(100);
SELECT * FROM gtfs.direction_compact_batch(100);
SELECT gtfs.direction_compact_finish_verification();
\ir ../../scripts/source_id_direction_compact_cutover.sql
\ir ../../scripts/source_id_direction_compact_rollback.sql
-- Simulate changed, added and removed rows after the rollback. A replacement
-- key keeps the same total row count, so counts alone cannot prove parity.
UPDATE gtfs.direction_pattern SET chateau='changed',arrival_time_since_start=NULL
WHERE onestop_feed_id='f' AND attempt_id='old' AND stop_sequence=0;
DELETE FROM gtfs.direction_pattern WHERE onestop_feed_id='g';
INSERT INTO gtfs.direction_pattern VALUES ('c','p','replacement',1,41,NULL,51,'g','old',2);
CREATE TEMP TABLE refreshed_rows AS SELECT * FROM gtfs.direction_pattern;
\ir ../../scripts/source_id_direction_compact_refresh_prepare.sql
BEGIN;
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
ROLLBACK;
DO $$
BEGIN
    IF (SELECT copied FROM gtfs.direction_compaction_state)<>0 THEN
        RAISE EXCEPTION 'Refresh checkpoint survived rollback'; END IF;
    BEGIN
        UPDATE gtfs.direction_pattern_compact SET stop_id='bad';
        RAISE EXCEPTION USING ERRCODE='P0002',MESSAGE='refresh lost candidate freeze';
    EXCEPTION WHEN SQLSTATE 'P0001' THEN
        IF SQLERRM NOT LIKE '%frozen%' THEN RAISE; END IF;
    END;
    BEGIN
        UPDATE gtfs.direction_pattern SET stop_id='bad';
        RAISE EXCEPTION USING ERRCODE='P0002',MESSAGE='refresh lost authoritative freeze';
    EXCEPTION WHEN SQLSTATE 'P0001' THEN
        IF SQLERRM NOT LIKE '%frozen%' THEN RAISE; END IF;
    END;
END $$;
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
-- Six rows in candidate after the upsert, including one stale row.
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
SELECT * FROM gtfs.direction_compact_refresh_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT * FROM gtfs.direction_compact_batch(2);
SELECT gtfs.direction_compact_finish_verification();
\ir ../../scripts/source_id_direction_compact_cutover.sql
DO $$
BEGIN
    IF EXISTS(
        (SELECT * FROM refreshed_rows EXCEPT ALL SELECT * FROM gtfs.direction_pattern)
        UNION ALL
        (SELECT * FROM gtfs.direction_pattern EXCEPT ALL SELECT * FROM refreshed_rows)
    ) THEN RAISE EXCEPTION 'Refresh lost changes or retained stale rows'; END IF;
END $$;
\set confirm ENABLE_NUMERIC_WRITES
\ir ../../scripts/source_id_direction_compact_enable_writes.sql

DO $$
DECLARE n bigint;
BEGIN
    INSERT INTO gtfs.write_source_direction_pattern(source_id,chateau,direction_pattern_id,stop_id,stop_sequence)
        VALUES (4,'c','future','s',0),(4,'c','future','s',1);
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>2 THEN RAISE EXCEPTION 'Bulk write command count %, expected 2',n; END IF;
    IF (SELECT count(*) FROM gtfs.source_direction_pattern WHERE source_id=4)<>2 THEN
        RAISE EXCEPTION 'New attempt invisible';
    END IF;
    -- Execute the VOLATILE mutation as a separate statement. Subqueries in
    -- a compound IF expression may run as initplans using the pre-write
    -- snapshot, regardless of their textual position after the mutation.
    IF to_regclass('gtfs.trips_compressed') IS NOT NULL THEN
        RAISE EXCEPTION 'Direction-only regression fixture unexpectedly has trips';
    END IF;
    IF gtfs.source_reconcile_legacy_table('direction_pattern')<>0 THEN
        RAISE EXCEPTION 'Numeric direction reconciliation should be a no-op';
    END IF;
    n := gtfs.source_set_chateau('direction_pattern',ARRAY[1],'moved');
    IF n<>3 THEN
        RAISE EXCEPTION 'Chateau update affected % rows, expected 3',n;
    END IF;
    IF (SELECT count(*) FROM gtfs.source_direction_pattern WHERE source_id=1 AND chateau='moved')<>3
       OR EXISTS (SELECT 1 FROM gtfs.source_direction_pattern WHERE source_id<>1 AND chateau='moved') THEN
        RAISE EXCEPTION 'Chateau scope mismatch after update';
    END IF;
    n := gtfs.source_delete_rows('direction_pattern',ARRAY[2]);
    IF n<>1 THEN
        RAISE EXCEPTION 'Cleanup affected % rows, expected 1',n;
    END IF;
    IF EXISTS (SELECT 1 FROM gtfs.source_direction_pattern WHERE source_id=2)
       OR (SELECT count(*) FROM gtfs.source_direction_pattern WHERE source_id=1)<>3
       OR (SELECT count(*) FROM gtfs.source_direction_pattern WHERE source_id=3)<>1
       OR (SELECT count(*) FROM gtfs.source_direction_pattern WHERE source_id=4)<>2 THEN
        RAISE EXCEPTION 'Cleanup scope mismatch after delete';
    END IF;
    BEGIN
        INSERT INTO gtfs.write_source_direction_pattern(source_id,chateau,direction_pattern_id,stop_id,stop_sequence)
        VALUES(999,'c','bad','s',0);
        RAISE EXCEPTION USING ERRCODE='P0002', MESSAGE='unknown source accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL;
    END;
    IF (SELECT count(*) FROM gtfs.direction_pattern_legacy)<>5 THEN
        RAISE EXCEPTION 'Legacy heap was modified after cutover';
    END IF;
END $$;
\set confirm DROP_LEGACY_DIRECTION_PATTERN
\ir ../../scripts/source_id_direction_compact_retire.sql
DO $$
BEGIN
    IF to_regclass('gtfs.direction_pattern_legacy') IS NOT NULL
       OR (SELECT count(*) FROM gtfs.direction_pattern)<>6
       OR (SELECT phase FROM gtfs.direction_compaction_state)<>'retired' THEN
        RAISE EXCEPTION 'Retirement damaged compact rows';
    END IF;
END $$;
