#!/usr/bin/env bash
# Run on the PostgreSQL host with access to PGDATA, pg_wal and the tablespace.
# Each psql invocation commits one bounded batch. Never silently run on a
# remote host or treat the external tablespace as free WAL capacity.
set -euo pipefail
: "${DATABASE_URL:?Set DATABASE_URL for the local PostgreSQL database}"
BATCH_ROWS="${BATCH_ROWS:-25000}"
MAX_BATCHES="${MAX_BATCHES:-100}"
MIN_FREE_BYTES="${MIN_FREE_BYTES:-2147483648}"
MIN_WAL_FREE_BYTES="${MIN_WAL_FREE_BYTES:-2147483648}"
MIN_EXTERNAL_FREE_BYTES="${MIN_EXTERNAL_FREE_BYTES:-2147483648}"
BATCH_TIMEOUT="${BATCH_TIMEOUT:-10min}"
COUNT_TIMEOUT="${COUNT_TIMEOUT:-60min}"
for value in "$BATCH_ROWS" "$MAX_BATCHES" "$MIN_FREE_BYTES" "$MIN_WAL_FREE_BYTES" "$MIN_EXTERNAL_FREE_BYTES"; do
    [[ "$value" =~ ^[0-9]+$ ]] || { echo "Expected nonnegative integer, got $value" >&2; exit 2; }
done
(( BATCH_ROWS >= 1 && BATCH_ROWS <= 100000 )) || exit 2
(( MIN_FREE_BYTES > 0 && MIN_WAL_FREE_BYTES > 0 && MIN_EXTERNAL_FREE_BYTES > 0 )) || exit 2
psql_local() { psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -At "$@"; }
# These are resolved by PostgreSQL, not guessed from the shell cwd.
PGDATA="$(psql_local -c 'SHOW data_directory')"
EXTERNAL="$(psql_local -c "SELECT pg_tablespace_location(t.oid) FROM pg_tablespace t JOIN gtfs.direction_compaction_state s ON t.spcname=s.tablespace_name")"
LEGACY_PATH="$(psql_local -c "SELECT pg_relation_filepath('gtfs.direction_pattern'::regclass)")"
[[ -n "$EXTERNAL" && -d "$PGDATA" && -d "$EXTERNAL" && -e "$PGDATA/$LEGACY_PATH" && -d "$PGDATA/pg_wal" ]] || {
    echo 'Cannot verify local PostgreSQL filesystems; run on DB server with filesystem access' >&2; exit 2; }
WAL_PATH="$(readlink -f "$PGDATA/pg_wal")"
OLD_PATH="$(readlink -f "$PGDATA/$LEGACY_PATH")"
[[ "$(stat -c %d "$EXTERNAL")" != "$(stat -c %d "$PGDATA")" &&
   "$(stat -c %d "$EXTERNAL")" != "$(stat -c %d "$OLD_PATH")" &&
   "$(stat -c %d "$EXTERNAL")" != "$(stat -c %d "$WAL_PATH")" ]] || {
    echo 'External tablespace must be on a distinct filesystem from PGDATA, old heap and WAL' >&2; exit 2; }
check_free() {
    local path="$1" minimum="$2" available inodes
    available="$(df -PB1 "$path" | awk 'NR==2 {print $4}')"
    inodes="$(df -Pi "$path" | awk 'NR==2 {print $4}')"
    [[ "$available" =~ ^[0-9]+$ && "$inodes" =~ ^[0-9]+$ ]] || exit 2
    if (( available < minimum || inodes < 1024 )); then
        echo "Disk guard stopped before next batch: $path has $available bytes, $inodes inodes free (floor $minimum bytes)" >&2
        exit 3
    fi
}
check_disks() {
    check_free "$PGDATA" "$MIN_FREE_BYTES"
    check_free "$OLD_PATH" "$MIN_FREE_BYTES"
    check_free "$WAL_PATH" "$MIN_WAL_FREE_BYTES"
    check_free "$EXTERNAL" "$MIN_EXTERNAL_FREE_BYTES"
}
for (( i=0; MAX_BATCHES==0 || i<MAX_BATCHES; i++ )); do
    check_disks
    state="$(psql_local -c 'SELECT phase FROM gtfs.direction_compaction_state')"
    case "$state" in
        copy|verify)
            # SETs and the function are in one transaction; a failure rolls
            # back both checkpoint and rows. Temp sort spill is external.
            result="$(psql_local -v batch="$BATCH_ROWS" -v timeout="$BATCH_TIMEOUT" <<'SQL'
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout=:'timeout';
SET LOCAL work_mem='16MB';
SELECT set_config('temp_tablespaces',quote_ident(tablespace_name),true) FROM gtfs.direction_compaction_state \gset
SELECT phase,batch_rows,copied,verified FROM gtfs.direction_compact_batch(:batch);
COMMIT;
SQL
)"
            printf '%s\n' "$result"
            ;;
        count)
            psql_local -v timeout="$COUNT_TIMEOUT" <<'SQL'
BEGIN;
SET LOCAL lock_timeout='3s';
SET LOCAL statement_timeout=:'timeout';
SET LOCAL work_mem='16MB';
SELECT gtfs.direction_compact_finish_verification();
COMMIT;
SQL
            ;;
        verified)
            echo 'Exact parity verified. Run ANALYZE and the explicit cutover script; writers remain frozen.'
            exit 0 ;;
        *) echo "Not a copy/verification phase: $state" >&2; exit 2 ;;
    esac
done
echo 'Batch limit reached; rerun to resume from committed checkpoint.'
