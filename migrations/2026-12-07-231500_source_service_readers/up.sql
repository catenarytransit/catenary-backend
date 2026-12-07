-- Metadata-only expansion; no schedule row updates or new schedule indexes.
SET LOCAL lock_timeout = '3s';
CREATE VIEW gtfs.source_shapes AS
SELECT s.source_id, t.* FROM gtfs.shapes t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);

CREATE VIEW gtfs.source_agencies AS
SELECT s.source_id, t.* FROM gtfs.agencies t
JOIN gtfs.source_registry s ON s.onestop_feed_id = t.static_onestop_id
 AND s.attempt_id = t.attempt_id;

CREATE VIEW gtfs.source_ingested_static AS
SELECT s.source_id, t.* FROM gtfs.ingested_static t
JOIN gtfs.source_registry s USING (onestop_feed_id, attempt_id);
