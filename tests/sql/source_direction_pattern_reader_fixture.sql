\set ON_ERROR_STOP on
BEGIN;
CREATE TEMP TABLE source_registry (
    source_id integer PRIMARY KEY,
    onestop_feed_id text NOT NULL,
    attempt_id text NOT NULL,
    UNIQUE (onestop_feed_id, attempt_id)
);
INSERT INTO source_registry VALUES
    (11,'f','old'),(12,'f','new'),(21,'g','old');

CREATE TEMP TABLE direction_pattern (
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    chateau text NOT NULL, direction_pattern_id text NOT NULL,
    stop_id text NOT NULL, stop_sequence oid NOT NULL,
    arrival_time_since_start integer, departure_time_since_start integer,
    interpolated_time_since_start integer, stop_headsign_idx smallint,
    PRIMARY KEY (onestop_feed_id,attempt_id,direction_pattern_id,stop_sequence)
);
CREATE TEMP TABLE direction_pattern_meta (
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    chateau text NOT NULL, direction_pattern_id text NOT NULL, route_id text,
    PRIMARY KEY (onestop_feed_id,attempt_id,direction_pattern_id)
);
CREATE TEMP TABLE routes (
    onestop_feed_id text NOT NULL, attempt_id text NOT NULL,
    chateau text NOT NULL, route_id text NOT NULL, route_type smallint,
    agency_id text, PRIMARY KEY(onestop_feed_id,attempt_id,route_id)
);
INSERT INTO direction_pattern VALUES
    ('f','old','c','p','s',0,1,2,NULL,NULL),
    ('f','old','c','p','s',1,3,4,NULL,1),
    ('f','new','c','p','s',0,5,6,NULL,NULL),
    ('g','old','c','p','s',0,7,8,NULL,NULL);
INSERT INTO direction_pattern_meta VALUES
    ('f','old','c','p','r'),('f','new','c','p','r'),('g','old','c','p','r');
INSERT INTO routes VALUES
    ('f','old','c','r',3,'bus'),('f','new','c','r',2,'rail'),('g','old','c','r',200,'coach');

CREATE TEMP VIEW source_direction_pattern AS
SELECT s.source_id,p.* FROM direction_pattern p JOIN source_registry s USING(onestop_feed_id,attempt_id);
CREATE TEMP VIEW source_direction_pattern_meta AS
SELECT s.source_id,p.* FROM direction_pattern_meta p JOIN source_registry s USING(onestop_feed_id,attempt_id);
CREATE TEMP VIEW source_routes AS
SELECT s.source_id,p.* FROM routes p JOIN source_registry s USING(onestop_feed_id,attempt_id);

CREATE TEMP VIEW legacy_priority AS
SELECT d.stop_id,r.route_id,r.route_type,r.agency_id
FROM direction_pattern d
JOIN direction_pattern_meta m USING(chateau,onestop_feed_id,attempt_id,direction_pattern_id)
JOIN routes r USING(chateau,onestop_feed_id,attempt_id,route_id)
WHERE d.chateau='c' AND d.stop_id='s' AND r.route_type<>200;
CREATE TEMP VIEW numeric_priority AS
SELECT d.stop_id,r.route_id,r.route_type,r.agency_id
FROM source_direction_pattern d
JOIN source_direction_pattern_meta m USING(chateau,source_id,direction_pattern_id)
JOIN source_routes r USING(chateau,source_id,route_id)
WHERE d.chateau='c' AND d.stop_id='s' AND r.route_type<>200;

DO $$
BEGIN
    IF (SELECT count(*) FROM numeric_priority) <> 3 OR EXISTS (
       (SELECT * FROM legacy_priority EXCEPT ALL SELECT * FROM numeric_priority)
       UNION ALL
       (SELECT * FROM numeric_priority EXCEPT ALL SELECT * FROM legacy_priority)
    ) THEN RAISE EXCEPTION 'numeric priority join changed multiplicity or source scope'; END IF;
    IF (SELECT count(*) FROM source_direction_pattern WHERE source_id=11)<>2
    OR (SELECT count(*) FROM source_direction_pattern WHERE source_id=12)<>1
    OR (SELECT count(*) FROM source_direction_pattern WHERE source_id=21)<>1
    THEN RAISE EXCEPTION 'source-specific row counts differ'; END IF;
END $$;
ROLLBACK;
