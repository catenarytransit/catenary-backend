# Directory API service

The directory API runs as a standalone `directory` binary. Birch no longer
registers `/directory/v1/*` or loads the RegionNamesStore.

```sh
cargo build --release --bin directory
REGION_NAMES_DIR=region_config DIRECTORY_LISTEN_ADDR=127.0.0.1:17420 ./target/release/directory
```

The service uses `DATABASE_URL` (or `[postgres].database_url` in shared config),
with its own SQLx pool configured via `DIRECTORY_DB_MAX_CONNECTIONS` (default 16).

## Reverse proxy cutover

Forward `/directory/` to `127.0.0.1:17420` without stripping the prefix.
Birch remains on `127.0.0.1:17419`. Example Nginx block:

```nginx
location /directory/ {
    proxy_pass http://127.0.0.1:17420;
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;
}
```

Deploy the standalone service and reverse-proxy routing before restarting Birch.
Otherwise directory endpoints will return 404. The paths and payloads remain
unchanged for the locales, regions, region, agency and route endpoints. The
existing SQL tests still cover slug and route-list behavior. A service health
check is available at `GET /health` on the standalone listener.

## Route alerts for the Astro landing site

GET `/directory/v1/route-alerts?chateau=<chateau>&route_id=<route_id>`
returns a JSON object with `alert_id_to_alert`, compatible with the alert
field consumed by Astro's route pages. This lightweight endpoint requests
route-level alerts directly from Aspen without querying full route information,
shapes or nearby transfer connections. The full `/route_info_v2` API remains
on Birch for map clients. Directory needs access to Aspen's etcd discovery
(`ETCD_URLS`, `ETCD_USERNAME`, `ETCD_PASSWORD` or shared config), in
addition to PostgreSQL. No assigned Aspen chateau returns an empty set;
upstream Aspen communication failures return HTTP 502.
