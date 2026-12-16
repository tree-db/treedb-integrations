#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${GOMAXPROCS:=4}"
export GOMAXPROCS

: "${PG_PRIVATE_PREFIX:?provide an absolute path to a private PostgreSQL 17 prefix}"
owner_max_connections=${OWNER_MAX_CONNECTIONS:-32}
if ! [[ "$owner_max_connections" =~ ^[0-9]{1,3}$ ]] ||
   ! (( 10#$owner_max_connections >= 4 && 10#$owner_max_connections <= 256 )); then
  echo "replay.sh: OWNER_MAX_CONNECTIONS must be an integer between 4 and 256" >&2
  exit 2
fi
BUILD_DIR=$(mktemp -d "${TMPDIR:-/tmp}/fdw-replay.XXXXXXXX")
trap 'rm -rf -- "$BUILD_DIR"' EXIT
bash build.sh "$PG_PRIVATE_PREFIX" "$BUILD_DIR"

mkdir -p measurements
RUN=$(mktemp -d measurements/sql-XXXXXXXX)
EXTRA_ARGS=(--owner-max-connections "$owner_max_connections")
if [[ -f "$BUILD_DIR/engine.sha" ]]; then
  EXTRA_ARGS+=(--engine-sha "$(<"$BUILD_DIR/engine.sha")")
fi
if [[ "${FOUR_WAY:-0}" == 1 ]]; then
  EXTRA_ARGS+=(--pgwire-bin "$BUILD_DIR/treedb-pgwire" --native-sql-bin "$BUILD_DIR/native-sql-bench" --mixed)
  EXTRA_ARGS+=(--pgwire-durability "${PGWIRE_DURABILITY:-command-wal-durable}")
fi
python3 -u harness/run.py --network "${NETWORK:-unix}" --pg-prefix "$PG_PRIVATE_PREFIX" --owner-bin "$BUILD_DIR/owner" --output "$RUN" --rows "${ROWS:-128000}" --iterations "${ITERATIONS:-1000}" --reps "${REPS:-3}" "${EXTRA_ARGS[@]}" | tee "$RUN.jsonl"
FDW_BUILD_DIR="$BUILD_DIR" python3 -u stock/run.py | tee "$RUN-stock.jsonl"
