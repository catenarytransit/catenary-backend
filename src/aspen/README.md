# Aspen

Default port for Aspen to listen to is 40427

### Leader election

The leader thread / program is used to assigned various chateaux to each aspen worker.

Multiple instances of the Aspen-leader microservice can be spawned. One of them will automatically be elected the leader. Originally, this was bundled with the main process. It could theoretically can be recombined back into the main process though we are seperating it now because tokio is a strange runtime.

### Tarpc

Aspen, similar to the other microservices, uses Tarpc to communicate with other processes. Alpenrose microservices can submit new GTFS-realtime data. Birch

### GTFS-RT update timestamps

Aspen's `get_gtfs_rt_timestamps(realtime_feed_id)` RPC returns the currently
stored GTFS-RT header timestamp for each category without expanding feed entities.
Birch exposes the same result through:

```http
GET /gtfs_rt_timestamps?feed_id=<realtime-feed-id>
```

```json
{
  "vehicle_positions": 1794000000,
  "trip_updates": 1794000010,
  "alerts": null
}
```

Values are publisher timestamps in **Unix seconds**, not download or processing
times. A category is `null` if Aspen has no stored feed for it or its current
header has no timestamp. Empty feeds can still have timestamps. An assigned feed
with no data returns all three fields as `null`. Birch returns 404 when no Aspen
assignment is found and 503 for etcd connection, Aspen connection, or RPC failures;
these failures are not reported as missing timestamps. Responses use `Cache-Control:
no-store`.

Deploy Aspen and Birch together because this adds a method to the tarpc service.

### Processing of data

Data is matched against the GTFS schedules stored in Postgres data, and additional data is often fetched and brought in, such as train formation and platform information. The data is stored actively in RSS memory (DRAM) as it changes extremely frequently, sometimes second-to-second.

### Metrolink GTFS-RT position exclusions

Only the `f-metrolinktrains~rt` vehicle feed loads `metrolink-invalid-positions.txt` (relative to Aspen's working directory) on its first use. Set `ASPEN_METROLINK_INVALID_POSITIONS_FILE` to override the path. Each line contains an exact `latitude,longitude` pair; blank lines and `#` comments are supported.

Deploy the file alongside Aspen and restart after editing it; no rebuild is needed. A missing, unreadable or malformed file logs a warning and disables filtering. Only the GTFS-RT position field is cleared; supplemental PTC processing is unchanged.


### Trenitalia platform assignments

Add the full endpoint URL to the existing `[aspen]` section of
`catenaryconfig.toml` and restart Aspen:

```toml
[aspen]
trenitalia_platforms_url = "http://localhost:8080/platforms"
```

Replace the example host and port with the deployed trenitalia-gtfs-rt service.
Use its dated `/platforms` endpoint (not the retired `/platforms-v2`).
Omitting the setting or leaving it blank disables the integration.

Aspen fetches the full snapshot for the `trenitalia` chateau on realtime
rebuilds, matching the exact GTFS service date, canonical trip ID, stop
sequence and stop ID. Overnight services retain their original service date.
The effective assignment is displayed when present, otherwise the scheduled
assignment; both are preserved in `platform_info` and a change is marked only
when both are known and differ. A platform-only observation creates a dated
scheduled trip update without fabricated times when its static trip and
stop are known. A missing observation or failed snapshot fetch does not retain
stale platform assignments; ordinary GTFS-RT processing continues.
