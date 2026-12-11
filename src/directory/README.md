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
