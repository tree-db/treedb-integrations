#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 3 ]]; then
  echo "Usage: $0 <luxo-repo-dir> <treedb-repo-dir> <output-dir>" >&2
  exit 2
fi

LUXO_DIR="$(cd "$1" && pwd)"
TREEDB_DIR="$(cd "$2" && pwd)"
mkdir -p "$3"
OUT_DIR="$(cd "$3" && pwd)"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
WORK_DIR="$OUT_DIR/work"

mkdir -p "$WORK_DIR/web"
cp -r "$APP_DIR/origin" "$WORK_DIR/"
cp "$APP_DIR/web/index.html" "$WORK_DIR/web/index.html"
cp "$APP_DIR/main.go" "$WORK_DIR/main.go"

echo "Building luxo CLI from $LUXO_DIR/cmd/luxo..."
(cd "$LUXO_DIR/cmd/luxo" && go build -o "$OUT_DIR/luxo" .)

cat > "$WORK_DIR/go.mod" <<EOF
module fieldnotes2

go 1.26.0

require (
	github.com/light-speak/luxo v0.0.0
	github.com/light-speak/luxo/pkg/lux/pg v0.0.0
	treedb.dev v0.0.0
)
EOF

(
  cd "$WORK_DIR"
  go mod edit \
    -replace "github.com/light-speak/luxo=$LUXO_DIR" \
    -replace "github.com/light-speak/luxo/pkg/lux/pg=$LUXO_DIR/pkg/lux/pg" \
    -replace "treedb.dev=$TREEDB_DIR"
)

echo "Generating Luxo service code..."
(cd "$WORK_DIR" && "$OUT_DIR/luxo" gen && go mod tidy)

echo "Building single binary fieldnotes-v2 (CGO_ENABLED=0)..."
(cd "$WORK_DIR" && CGO_ENABLED=0 go build -trimpath -o "$OUT_DIR/fieldnotes-v2" .)

ls -lh "$OUT_DIR/fieldnotes-v2"
