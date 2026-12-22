#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="${1:-./dist}"
mkdir -p "$OUT_DIR"
OUT_DIR="$(cd "$OUT_DIR" && pwd)"

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

UNAME_S="$(uname -s)"
case "$UNAME_S" in
  Darwin*) LIB_NAME="libtreedb.dylib" ;;
  *)       LIB_NAME="libtreedb.so" ;;
esac

CGO_ENABLED=1 go build -trimpath -buildvcs=false -buildmode=c-shared -o "${OUT_DIR}/${LIB_NAME}" .
echo "Built ${OUT_DIR}/${LIB_NAME} and ${OUT_DIR}/libtreedb.h"
