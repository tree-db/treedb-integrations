#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
ROOT=$PWD
fail() { echo "build.sh: $*" >&2; exit 2; }

workspace=
trap 'if [[ -n "$workspace" ]]; then rm -rf -- "$workspace"; fi' EXIT
engine=
engine_sha=
export GOWORK=off
if [[ "${FOUR_WAY:-0}" == 1 || -n "${ENGINE_DIR:-}" ]]; then
  [[ "${ENGINE_DIR:-}" == /* ]] || fail "ENGINE_DIR must be an absolute TreeDB checkout path"
  engine=$(cd -- "$ENGINE_DIR" && pwd -P) || fail "ENGINE_DIR does not exist"
  git_root=$(git -C "$engine" rev-parse --show-toplevel) || fail "ENGINE_DIR must be a Git checkout"
  [[ "$engine" == "$git_root" ]] || fail "ENGINE_DIR must be the checkout root"
  engine_status=$(git -C "$engine" status --porcelain --untracked-files=all --ignore-submodules=none)
  [[ -z "$engine_status" ]] || fail "ENGINE_DIR must be clean"
  [[ -f "$engine/go.mod" && -f "$engine/cmd/treedb-pgwire/main.go" ]] &&
    grep -qx 'module treedb.dev' "$engine/go.mod" || fail "ENGINE_DIR must contain treedb.dev and cmd/treedb-pgwire"
  engine_sha=$(git -C "$engine" rev-parse --verify HEAD)
fi

prefix=${1:-${PG_PRIVATE_PREFIX:-}}
[[ "$prefix" == /* ]] || fail "PG_PRIVATE_PREFIX must be an absolute private PostgreSQL 17 prefix"
prefix=$(cd -- "$prefix" && pwd -P) || fail "PostgreSQL prefix does not exist"
[[ "$prefix" != / && -O "$prefix" && -w "$prefix" && $EUID != 0 ]] ||
  fail "PostgreSQL prefix must be privately owned and writable by the non-root caller"

check_inside_prefix() {
  local resolved
  [[ -e "$prefix/$1" ]] || fail "missing PostgreSQL path $1"
  resolved=$(realpath "$prefix/$1") || fail "cannot resolve PostgreSQL path $1"
  [[ "$resolved" == "$prefix/"* ]] || fail "PostgreSQL path resolves outside the private prefix: $1"
}
bindir=usr/lib/postgresql/17/bin
libdir=usr/lib/postgresql/17/lib
includedir=usr/include/postgresql/17/server
sharedir=usr/share/postgresql/17
for rel in "$bindir/postgres" "$bindir/pg_ctl" "$bindir/initdb" "$includedir/postgres.h" "$libdir" "$sharedir/extension"; do
  check_inside_prefix "$rel"
done
for bin in postgres pg_ctl initdb; do
  [[ -f "$prefix/$bindir/$bin" && -x "$prefix/$bindir/$bin" ]] ||
    fail "private PostgreSQL binary must be an executable regular file: $bin"
done
[[ -f "$prefix/$includedir/postgres.h" && -r "$prefix/$includedir/postgres.h" ]] ||
  fail "private PostgreSQL postgres.h must be a readable regular file"
[[ -d "$prefix/$libdir" && -w "$prefix/$libdir" &&
   -d "$prefix/$sharedir/extension" && -w "$prefix/$sharedir/extension" ]] ||
  fail "private PostgreSQL lib and extension directories must be writable"
for target in "$libdir/treedb_ipc.so" "$sharedir/extension/treedb_ipc--0.1.sql" "$sharedir/extension/treedb_ipc.control"; do
  [[ ! -L "$prefix/$target" && ( ! -e "$prefix/$target" || -f "$prefix/$target" ) ]] ||
    fail "unsafe extension destination: $target"
done
pg_version=$("$prefix/$bindir/postgres" --version)
[[ "$pg_version" =~ ^postgres\ \(PostgreSQL\)\ 17([.[:space:]]|$) ]] ||
  fail "PostgreSQL 17 required, got $pg_version"

dest=${2:-$ROOT}
dest=$(cd -- "$dest" && pwd -P) || fail "binary output directory does not exist"
workspace=$(mktemp -d "${TMPDIR:-/tmp}/fdw-build.XXXXXXXX")
if [[ -n "$engine" ]]; then
  mkdir "$workspace/engine"
  git -C "$engine" archive "$engine_sha" | tar -xf - -C "$workspace/engine"
  export GOWORK="$workspace/go.work"
  go work init "$ROOT" "$workspace/engine"
fi

build() {
  local binary=$1 package=$2 directory=$3
  local flags=(-buildvcs=false -trimpath)
  if [[ -n "$engine_sha" ]]; then
    flags+=("-ldflags=-buildid=treedb-engine-${engine_sha}/${binary}")
  fi
  (cd "$directory" && go build "${flags[@]}" -o "$workspace/$binary" "$package")
  if [[ -n "$engine_sha" ]]; then
    [[ $(go tool buildid "$workspace/$binary") == "treedb-engine-${engine_sha}/${binary}" ]] ||
      fail "built $binary without the required engine SHA"
  fi
}

build owner ./src "$ROOT"
build stock-server ./stock "$ROOT"
if [[ "${FOUR_WAY:-0}" == 1 ]]; then
  build treedb-pgwire ./cmd/treedb-pgwire "$workspace/engine"
  build native-sql-bench ./native_sql_bench "$ROOT"
fi
if [[ -n "$engine" ]]; then
  [[ $(git -C "$engine" rev-parse HEAD) == "$engine_sha" &&
      -z $(git -C "$engine" status --porcelain --untracked-files=all --ignore-submodules=none) ]] ||
    fail "ENGINE_DIR changed during build"
  printf '%s\n' "$engine_sha" > "$workspace/engine.sha"
fi
"${CC:-cc}" -O2 -Wall -Wextra -fPIC -shared -Wl,-Bsymbolic \
  -isystem "$prefix/$includedir" -isystem "$prefix/usr/include" -Iext \
  -o "$workspace/treedb_ipc.so" ext/{extension,scan,agg,modify,client,collection}.c -lm
"${CC:-cc}" -O2 -Wall -o "$workspace/stock-probe" stock/client/probe.c
install -m 755 "$workspace/treedb_ipc.so" "$prefix/$libdir/treedb_ipc.so"
install -m 644 ext/{treedb_ipc--0.1.sql,treedb_ipc.control} "$prefix/$sharedir/extension/"
install -m 755 "$workspace/owner" "$workspace/stock-server" "$workspace/stock-probe" "$dest/"
if [[ "${FOUR_WAY:-0}" == 1 ]]; then
  install -m 755 "$workspace/treedb-pgwire" "$workspace/native-sql-bench" "$dest/"
fi
if [[ -n "$engine_sha" ]]; then
  install -m 644 "$workspace/engine.sha" "$dest/"
fi
