-- Keep source_registry and ingestion metadata: source identity remains stable.
-- A row means SQL compressed trips were retired after exact disk verification.
CREATE TABLE gtfs.maple_trip_retirement (
    source_id integer PRIMARY KEY REFERENCES gtfs.source_registry(source_id),
    manifest_digest text NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    trip_count bigint NOT NULL CHECK (trip_count > 0),
    plan_digest text NOT NULL CHECK (plan_digest ~ '^[0-9a-f]{64}$'),
    evidence jsonb NOT NULL,
    retired_at timestamptz NOT NULL DEFAULT now()
);
