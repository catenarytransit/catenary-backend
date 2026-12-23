# How to run

## Configuration

look to `example.catenaryconfig.toml`. Rename it to `catenaryconfig.toml`

To run maple to insert items into Postgres and Elasticsearch, configure the URLs.

If you want maple to only use certain feed ids on insertion, you can write them in such a format like:

```toml
only_feed_ids = ["f-gtfs~de", "f-vvs~de"]
```

You can also configure the discord_log webhook url to ping your discord channel whenever the task starts or finishes.

Girolle is an online automated github action microservice that pre-downloads and calculates hashes for known GTFS files to prevent your system from downloading them. This should be ignored during development. `use_girolle = false` is set to false by default.

To skip elastic search insertion, set `no_elastic = true`

 ### Env flags override

Example of running a task without using the env file:
```bash
 DATABASE_URL=postgresql://postgres:PASSWORD@localhost/postgres THREADS_GTFS=2 GTFS_ZIP_TEMP=./temp-zip/ GTFS_UNCOMPRESSED_TEMP=./temp-uncompressed/ ./target/release/maple
 ```

ingest 1 feed
 `ONLY_FEED_ID = f~myfeedid`
 ingest multiple feeds
 `ONLY_FEED_IDS = f~myfeedid,f~myotherfeedid`

ingest all feeds
`FORCE_INGEST_ALL=true`

delete everything in feed before ingest
`DELETE_BEFORE_INGEST=true`

### Singapore LTA train schedules

The Atlas feed `f-w21z-lta~trains` uses DataMall's authenticated
`GTFSScheduleTrain` endpoint. Set `LTA_API_KEY` in Maple's environment
(e.g. its service environment file), or set `[lta].api_key` in
`catenaryconfig.toml`. The environment variable takes precedence. The key is used only to retrieve the
signed ZIP URL; Maple downloads and validates that archive before the normal
hash/ingestion workflow. Girolle does not fetch this feed.

Install `pfaedle` and place the Singapore OSM extract at
`./singapore.osm.pbf` relative to Maple's working directory. To ingest only
this feed, with the usual Maple configuration and key already set:

```bash
ONLY_FEED_ID='f-w21z-lta~trains' ./target/release/maple
```

If the key is absent or the download fails, Maple reports a failed download
for this feed without ingesting the metadata response.

### Catalina Express ferry shapes

Install Patrick Brosi's `pfaedle` and download the ferry OSM extract into
Maple's working directory before ingesting `f-catalina~express`:

```bash
curl --fail --location --retry 3 \
  https://github.com/catenarytransit/osm-filter/releases/download/latest/catalina-ferry.osm.pbf \
  --output catalina-ferry.osm.pbf

ONLY_FEED_ID='f-catalina~express' ./target/release/maple
```

Maple regenerates ferry shapes in place using `./catalina-ferry.osm.pbf`.
