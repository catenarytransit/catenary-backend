CREATE OR REPLACE VIEW gtfs.source_direction_pattern AS
SELECT s.source_id, t.* FROM gtfs.direction_pattern t
JOIN gtfs.source_registry s USING (onestop_feed_id,attempt_id);
CREATE OR REPLACE VIEW gtfs.write_source_direction_pattern AS
SELECT s.source_id, t.chateau, t.direction_pattern_id, t.stop_id, t.stop_sequence, t.arrival_time_since_start, t.departure_time_since_start, t.interpolated_time_since_start, t.stop_headsign_idx
FROM gtfs.direction_pattern t JOIN gtfs.source_registry s
ON s.onestop_feed_id=t.onestop_feed_id AND s.attempt_id=t.attempt_id;
CREATE OR REPLACE RULE write_source_direction_pattern_insert AS
ON INSERT TO gtfs.write_source_direction_pattern DO INSTEAD
INSERT INTO gtfs.direction_pattern (onestop_feed_id,attempt_id,chateau,direction_pattern_id,stop_id,stop_sequence,arrival_time_since_start,departure_time_since_start,interpolated_time_since_start,stop_headsign_idx)
SELECT s.onestop_feed_id,s.attempt_id,NEW.chateau,NEW.direction_pattern_id,NEW.stop_id,NEW.stop_sequence,NEW.arrival_time_since_start,NEW.departure_time_since_start,NEW.interpolated_time_since_start,NEW.stop_headsign_idx
FROM gtfs.source_registry s WHERE s.source_id=NEW.source_id;

\ir source_id_physical_maintenance.sql
