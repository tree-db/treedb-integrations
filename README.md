# tree-db/treedb-integrations

Ecosystem connectors and non-Go embedded bindings for [TreeDB](https://github.com/tree-db/treedb) (`treedb.dev`):

- **`cabi/`** — Go 1.26 `-buildmode=c-shared` C ABI (`TDB_CABI_V1`, see [`cabi/ABI.md`](cabi/ABI.md))
- **`rust/`** — Safe idiomatic embedded Rust crate (`treedb-embedded`) over `treedb-sys`
- **`python/treedb/`** — DuckDB-style embedded Python bindings (`treedb-embedded`, `import treedb`) via `PyO3` + `maturin` ([ClickBench & mixed OLTP benchmarks](https://treedb.dev/benchmarks#python-embedded))
- **`geth-ethdb/`** — `go-ethereum/ethdb` KeyValueStore adapter
- **`luxo-fieldnotes/`** — Single-binary [Luxo](https://github.com/light-speak/luxo) + embedded TreeDB + in-process `pgwire` reference app
- **`postgres-fdw/`** — PostgreSQL 17 Foreign Data Wrapper (C extension + Go bridge)
- **`python/treedb_client/`** — Sync (`TreeDBClient`) and stdlib `asyncio` (`AsyncTreeDBClient`) HTTP / `TDB1` native-wire TCP Python client for the TreeDB document service
- **`python/treedb_haystack/`** — Haystack integration package over `treedb-client`
- **`docs/TDB1_WIRE_PROTOCOL.md`** & **`conformance/tdb1/`** — Frozen `TDB1` v1.1 binary wire protocol specification, Go-verified cross-language golden conformance vectors (`vectors.json`), and live HTTP + `TDB1` TCP test server (`cmd/tdb1-testserver`)

## Embedded vs. Networked Access

| Mode | Package / Path | Runtime |
| --- | --- | --- |
| **Embedded (in-process, no server)** | Go (`treedb.dev`), Rust (`rust/treedb/`), Python (`python/treedb/` / `treedb-embedded`) | Local directory (`index.db`, WAL, value log) with exclusive writer lock ([Python benchmarks](https://treedb.dev/benchmarks#python-embedded)) |
| **Client/Server** | Python (`python/treedb_client/` / `treedb-client`, sync + `asyncio`), Haystack (`python/treedb_haystack/`) | Connects over HTTP or `TDB1` `native-wire-tcp` to a running TreeDB document service |

> **Pre-Alpha & Runtime Caveats:** On-disk formats may change between `v0.1.x` pre-alpha releases. Embedded Rust/Python bindings embed the Go runtime in-process, so `os.fork()` (including Linux Python `multiprocessing` default `fork`) is unsupported — use `multiprocessing.get_context("spawn")`.
