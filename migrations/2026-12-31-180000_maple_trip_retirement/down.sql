DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM gtfs.maple_trip_retirement) THEN
        RAISE EXCEPTION 'Restore retired Maple trips before dropping the retirement ledger';
    END IF;
END $$;
DROP TABLE gtfs.maple_trip_retirement;
