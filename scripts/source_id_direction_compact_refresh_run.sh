#!/usr/bin/env bash
# Refresh only: unlike the original copy driver, the existing candidate may
# have been moved to PGDATA. Check actual heap/index paths, not the historical
# tablespace_name (which still identifies the temp/state tablespace).
set -euo pipefail
: "${DATABASE_URL:?Set DATABASE_URL for the local PostgreSQL database}"
BATCH_ROWS="${BATCH_ROWS:-25000}"
MAX_BATCHES="${MAX_BATCHES:-100}"
MIN_FREE_BYTES="${MIN_FREE_BYTES:-2147483648}"
MIN_WAL_FREE_BYTES="${MIN_WAL_FREE_BYTES:-2147483648}"
BATCH_TIMEOUT="${BATCH_TIMEOUT:-10min}"
COUNT_TIMEOUT="${COUNT_TIMEOUT:-60min}"
for n in "$BATCH_ROWS" "$MAX_BATCHES" "$MIN_FREE_BYTES" "$MIN_WAL_FREE_BYTES"; do
    [[ "$n" =~ ^[0-9]+$ ]] || exit 2
done
(( BATCH_ROWS >= 1 && BATCH_ROWS <= 100000 && MIN_FREE_BYTES > 0 && MIN_WAL_FREE_BYTES > 0 )) || exit 2
psql_local() { psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -At "$@"; }
PGDATA="$(psql_local -c 'SHOW data_directory')"
[[ -d "$PGDATA" && -d "$PGDATA/pg_wal" ]] || { echo 'Run on the PostgreSQL host as a filesystem-capable operator' >&2; exit 2; }
WAL_PATH="$(readlink -f "$PGDATA/pg_wal")"
TEMP_PATH="$(psql_local -c "SELECT pg_tablespace_location(t.oid) FROM pg_tablespace t JOIN gtfs.direction_compaction_state s ON t.spcname=s.tablespace_name")"
paths=("$PGDATA" "${TEMP_PATH:-$PGDATA}")
relpaths="$(psql_local -c "
WITH heaps AS (
    SELECT oid,reltoastrelid FROM pg_class WHERE oid IN (
        'gtfs.direction_pattern'::regclass,'gtfs.direction_pattern_compact'::regclass,
        'gtfs.direction_compaction_state'::regclass)
), rels AS (
    SELECT oid FROM heaps UNION SELECT reltoastrelid FROM heaps WHERE reltoastrelid<>0
)
SELECT pg_relation_filepath(oid) FROM rels
UNION SELECT pg_relation_filepath(indexrelid) FROM pg_index WHERE indrelid IN (SELECT oid FROM rels)")"
[[ -n "$relpaths" ]] || exit 2
while IFS= read -r path; do
    [[ -e "$PGDATA/$path" ]] || { echo "Cannot verify local relation $path" >&2; exit 2; }
    paths+=("$(readlink -f "$PGDATA/$path")")
done <<< "$relpaths"
check_free() {
    local path="$1" minimum="$2" bytes inodes
    bytes="$(df -PB1 "$path" | awk 'NR==2 {print $4}')"
    inodes="$(df -Pi "$path" | awk 'NR==2 {print $4}')"
    [[ "$bytes" =~ ^[0-9]+$ && "$inodes" =~ ^[0-9]+$ ]] || exit 2
    if (( bytes < minimum || inodes < 1024 )); then
        echo "Disk guard stopped before next batch: $path has $bytes bytes, $inodes inodes free (floor $minimum bytes)" >&2
        exit 3
    fi
}
for (( i=0; MAX_BATCHES==0 || i<MAX_BATCHES; i++ )); do
    phase="$(psql_local -c 'SELECT phase FROM gtfs.direction_compaction_state')"
    if [[ "$phase" == verified ]]; then
        echo 'Exact parity verified. Both heaps remain frozen; ANALYZE and explicitly cut over.'
        exit 0
    fi
    for path in "${paths[@]}"; do check_free "$path" "$MIN_FREE_BYTES"; done
    check_free "$WAL_PATH" "$MIN_WAL_FREE_BYTES"
    case "$phase" in
        refresh|prune|verify)
            if [[ "$phase" == verify ]]; then fn=direction_compact_batch; else fn=direction_compact_refresh_batch; fi
            psql_local -v batch="$BATCH_ROWS" -v timeout="$BATCH_TIMEOUT" -v fn="$fn" <<'SQL'
BEGIN;
SET LOCAL lock_timeout='30s';
SET LOCAL statement_timeout=:'timeout';
SET LOCAL work_mem='16MB';
SELECT set_config('temp_tablespaces',quote_ident(tablespace_name),true) FROM gtfs.direction_compaction_state \gset
SELECT * FROM gtfs.:"fn"(:batch);
COMMIT;
SQL
            ;;
        count)
            psql_local -v timeout="$COUNT_TIMEOUT" <<'SQL'
BEGIN;
SET LOCAL lock_timeout='30s';
SET LOCAL statement_timeout=:'timeout';
SET LOCAL work_mem='16MB';
SELECT gtfs.direction_compact_finish_verification();
COMMIT;
SQL
            ;;
        *) echo "Not a refresh phase: $phase" >&2; exit 2 ;;
    esac
done
echo 'Batch limit reached; rerun to resume.'
