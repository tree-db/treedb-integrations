# Luxo + Embedded TreeDB Single Binary (`luxo-fieldnotes`)

A self-contained single-binary reference app embedding:

- **[TreeDB](https://github.com/tree-db/treedb)** (`treedb.dev`, `treedb.dev/collections`, `treedb.dev/sql`, `treedb.dev/protocol/pgwire`) with WAL durability (`ProfileCommandWALDurable`) and an in-process loopback PostgreSQL wire listener
- **[Luxo](https://github.com/light-speak/luxo)** (`pkg/lux`, `pkg/lux/pg`, `pkg/lux/luvia`) generated directly from `origin/notes.luxo`
- An embedded web UI (`//go:embed web/index.html`) proxied alongside `/luvia` on a single HTTP port

No external Postgres server, sidecar, or CGO is required (`CGO_ENABLED=0`).

## Verified Revisions

- `light-speak/luxo` `main` @ `573aaa86b8f79d607f5fc454954c9678fa3209b4`
- `tree-db/treedb` `main` @ `d042918111116a09f2f3a70ab941e1c2e3965649`
- Go `1.27.5` (`linux/amd64`, auto-selected from `luxo`'s `go.mod`)

## Build & Run

```bash
# Build against local or freshly cloned checkouts of luxo and treedb
./scripts/build.sh /path/to/luxo /path/to/treedb /tmp/fieldnotes-out

# Run the single binary
LISTEN_ADDR=127.0.0.1:8090 DATA_DIR=/tmp/fieldnotes-data /tmp/fieldnotes-out/fieldnotes-v2
```

Environment variables:

| Variable | Default | Description |
| --- | --- | --- |
| `LISTEN_ADDR` | `127.0.0.1:8090` | Public HTTP address serving `/` and `/luvia` |
| `DATA_DIR` | `data/treedb` | Persistent TreeDB data directory |
| `JWT_SECRET` | random 32-byte hex | JWT signing secret for auth tokens |

## E2E Verification (23/23 Checks)

```bash
python3 ./scripts/smoke_test.py --bin /tmp/fieldnotes-out/fieldnotes-v2 --data-dir /tmp/fieldnotes-e2e-data
```

Covers:

1. Embedded UI (`GET /`)
2. Account registration, sign-in, `me`
3. Notebook and note CRUD
4. Nested `listNotebooks` (`WHERE notebook_id = ANY($1)`)
5. Toggle done / pinned persistence
6. Cross-account isolation (`404` on other user's resources)
7. Clean restart persistence against the same `DATA_DIR` (including `42P07` idempotent DDL skip and auth token `me`)
