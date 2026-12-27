# treedb-embedded (Python, pre-alpha)

DuckDB-style embedded Python bindings for [TreeDB](https://github.com/tree-db/treedb), built with `PyO3` + `maturin` over the safe Rust crate (`rust/treedb/`) and Go `c-shared` C ABI (`cabi/`).

> **Embedded vs. Server:** Use `treedb-embedded` (`import treedb`) for **in-process local-directory** access with no daemon. For networked client access to a running TreeDB document server, use [`treedb-client`](../treedb_client/README.md) instead.

## Quickstart

```python
import treedb

with treedb.open(
    "./my_data",
    profile="command_wal_durable",
    sizing="embedded",
) as db:
    db.set(b"hello", b"world")
    assert db.get(b"hello") == b"world"

    with db.batch() as b:
        b.set(b"a", b"1")
        b.set(b"b", b"2")

    print(db.scan(start=b"a", end=b"z"))

    col = db.create_collection('{"name":"events"}')
    col.ingest_files(["data/*.parquet"], format="auto")

    db.execute("CREATE TABLE notes (_id TEXT PRIMARY KEY, body TEXT NOT NULL) ENGINE = row;")
    db.execute("INSERT INTO notes (_id, body) VALUES ($1, $2)", ["n1", "hello sql"])
    print(db.execute("SELECT _id, body FROM notes").fetchall())
```

## Benchmarks

Measured on a 10-core Intel Core Ultra 5 225F Linux NVMe host (`30.4 GiB` RAM, Python `3.14.4`) in isolated child processes on a warm Linux page cache (dropping OS caches requires root). Full multi-engine ClickBench and `4 GiB` cgroup baselines use released `treedb.dev v0.1.25`; the Bluesky JSONBench suite and ClickBench Arrow-export/compaction-memory updates use unreleased `main` (`treedb@3fb6fc69`, `treedb-integrations@bc2504bf`). Analytical queries report the sum of 3-try warm medians; `WAL-excl` disk excludes TreeDB's `4.0 MiB` write-ahead log.

### Semi-structured JSON analytics (10M Bluesky Firehose events, `main`)

Tested on 10,000,000 valid Bluesky events (`4.52 GiB` / `4,633.4 MiB` NDJSON) with 5/5 UTC result-hash parity against persistent DuckDB. TreeDB preserves every raw JSON document losslessly (`document_format="json"`, `retained_payload="non-column"`) while shredding the five queried paths into typed columns; *forced scan* disables stored aggregate counts.

| Workload (10M JSON events) | TreeDB `main` (forced scan) | TreeDB `main` (stored counts) | Persistent DuckDB `2.0.1` | Polars `2.2.0` (ephemeral) |
| --- | ---: | ---: | ---: | ---: |
| Compacted disk (`WAL-excl` / total) | **1,048.5 MiB** (4.42×) / 1,052.5 MiB | 1,049.7 MiB (4.41×) / 1,053.7 MiB | 2,698.5 MiB (1.72×) | n/a (reads NDJSON) |
| Load / compact time (peak RSS) | **7.34 s** (11.0 GiB) / 1.76 s (2.7 GiB) | **7.04 s** (6.9 GiB) / 3.17 s (7.4 GiB) | 22.05 s (6.5 GiB) / 0.04 s | Lazy scan bind |
| 5 warm JSONBench queries | **0.036 s** (247× vs. DuckDB) | **0.025 s** (358× vs. DuckDB) | 8.873 s | 7.869 s |
| 1M-row warm Arrow export | **0.012 s** | **0.012 s** | 0.333 s | 0.205 s |

At 1M Bluesky events (`458.5 MiB` NDJSON, adding SQLite `3.46.1` `WAL/FULL`), TreeDB forced scan runs all 5 warm queries in **0.0062 s** (`149×` faster than DuckDB `0.919 s`, vs. Polars `0.797 s` and SQLite `5.654 s`) in **103.4 MiB** `WAL-excl` (`4.43×`, vs. DuckDB `241.0 MiB` and SQLite `501.7 MiB`), with 1,000 random lookups / 1,000 durable JSON inserts in `0.021 s` / **0.173 s** (vs. SQLite **0.0026 s** / `0.251 s` and DuckDB `0.273 s` / `0.723 s`).

### Analytical SQL & mixed OLTP (10M ClickBench rows, `v0.1.25` baseline + `main` updates)

Tested on ClickBench `hits.parquet` prefix slices (`1M` rows `113.7 MiB` and `10M` rows `1.37 GiB`). All 43 ClickBench queries passed final-try canonical parity against persistent DuckDB on the `v0.1.25` baseline (`129` uncapped / `86` capped engine-query pairs, with accepted tie-sensitive row-ordering warnings on `LIMIT`/`OFFSET` queries without full tie-breakers, including `Q22` at 1M).

| Workload (10M rows unless noted) | TreeDB `v0.1.25` (durable WAL) | Persistent DuckDB `2.0.1` (durable) | Polars `2.2.0` (ephemeral) |
| --- | ---: | ---: | ---: |
| Compacted disk (`WAL-excl` / total) | **918.4 MiB** / 922.4 MiB | 1.7 GiB (no separate WAL) | n/a (reads Parquet) |
| Parquet load / compact (peak RSS) | 13.83 s (**3.4 GiB**) / 10.48 s (8.45 GiB) | **9.91 s** (8.5 GiB) / no compact | 0.0001 s lazy bind |
| 43 warm ClickBench queries (`Q22`) | **0.563 s** (**0.026 s**, `read_only=True`) | 1.649 s (0.060 s) | 2.546 s (0.119 s) |
| 43 queries under 4 GiB RAM cap (`Swap=0`) | **0.530 s** (`3.5 GiB` RSS, `GOMEMLIMIT=2800MiB`) | 1.719 s (2.1 GiB RSS) | 2.445 s (2.1 GiB RSS) |
| Mixed OLTP (`1k` lookups / `1k` durable inserts) | **0.021 s** / **0.188 s** | 0.260 s / 0.900 s | unsupported |
| 1M-row fresh-process extract | 0.223 s (`execute_arrow`; **0.045 s** on `main`) | 0.073 s (Arrow) | **0.026 s** (`DataFrame`) |

- **Post-`v0.1.25` `main` ClickBench rerun (TreeDB-only on the same host):** Fresh-process 1M-row Arrow export from the 10M table drops `4.98×` to **0.045 s** (faster than persistent DuckDB's `0.073 s`; 1M table drops `1.84×` from `0.084 s` to **0.045 s**), and 10M compaction peak RSS drops **-48.6%** (`-4.11 GiB`, from `8.45 GiB` to **4.34 GiB** at `11.72 s`), while finishing all 43 warm queries in `0.547 s` (`Q22` `0.0265 s`) in `917.8 MiB` `WAL-excl` disk (`-0.66 MiB`).
- **1M ClickBench (`v0.1.25`):** TreeDB loaded Parquet in **1.57 s** (vs. DuckDB `2.97 s`, SQLite `12.86 s`) into **74.5 MiB** `WAL-excl` (`78.5 MiB` total vs. DuckDB `138.3 MiB`, SQLite `615.6 MiB`) and ran all 43 warm queries in **0.158 s** (`0.144 s` / `1.0 GiB` RSS under a 4 GiB cap with default Go GC).

### Trade-offs to note

- **Zero-ETL scans and ClickBench ingest:** Polars and DuckDB file views skip ingest and compaction for one-off Parquet/NDJSON queries, and persistent DuckDB loads 10M ClickBench rows faster in total (`9.91 s` with no separate compaction).
- **Memory footprint and cgroup tuning:** DuckDB and Polars use less ClickBench query RAM (`1.3–2.7 GiB` uncapped vs. TreeDB's `4.9 GiB` at 10M; `2.1 GiB` under a `4 GiB` cap with default settings vs. TreeDB's `3.5 GiB`, which requires `GOMEMLIMIT=2800MiB`), and 10M Bluesky JSON ingest peaks at `11.0 GiB` RSS in forced-scan mode (`6.9 GiB` with stored counts) vs. DuckDB's `6.5 GiB`.
- **Point lookups, 1M writes, and fresh-process ClickBench extraction:** SQLite leads 1,000 random point lookups at 1M (`0.0027 s` ClickBench, `0.0026 s` JSONBench vs. TreeDB `0.021 s`) and edges out TreeDB on 1M ClickBench durable writes (`0.195 s` vs. `0.200 s`). On fresh-process ClickBench extraction, released `v0.1.25` (`0.223 s` / `0.084 s`) trails persistent DuckDB (`0.073 s` / `0.019 s`), Polars (`0.026 s` / `0.018 s`), and DuckDB Parquet View (`0.136 s` / `0.042 s`); on `main`, TreeDB (`0.045 s`) overtakes DuckDB and DuckDB Parquet View at 10M while Polars (`0.026 s` / `0.018 s`), persistent DuckDB at 1M (`0.019 s`), and DuckDB Parquet View at 1M (`0.042 s`) remain faster.
- **Declared JSON paths and `read_only=True`:** JSONBench query speed relies on declaring queried paths as typed columns (undeclared paths reconstruct retained JSON). Open compacted databases with `sizing="columnar"` and `read_only=True` for analytical queries and Arrow streaming (the default `"embedded"` sizing keeps `read_only=True` KV-only); on 64-bit hosts, the columnar block cache defaults to `1.5 GiB` (overridable via `TREEDB_COLUMN_BLOCK_CACHE_MB` and trimmed under `GOMEMLIMIT`), whereas a smaller explicit cap such as `512 MiB` (used by the separate Go-native control binary) can evict decoded string-dictionary blocks between wide queries.

Full methodology, reproduction scripts, and raw JSON artifacts live in [`tree-db/treedb-bench/benchmarks/python_embedded`](https://github.com/tree-db/treedb-bench/tree/main/benchmarks/python_embedded) and the interactive scorecard at [treedb.dev/benchmarks#python-embedded](https://treedb.dev/benchmarks#python-embedded).

## Caveats

- **Pre-Alpha (`v0.1.x`):** On-disk formats and APIs may change without binary backward-compatibility guarantees.
- **Directory storage:** TreeDB stores a directory (`index.db`, WAL, value log) with an exclusive writer lock, not a single `.duckdb` file.
- **Not fork-safe:** Because the Go runtime runs in-process, `os.fork()` (and Linux `multiprocessing` default `fork` start method) is unsupported. Use `multiprocessing.get_context("spawn")`.
- **`COPY FROM` security:** Disabled by default (`allow_copy_from_file=False`). Enabling it requires non-empty `copy_from_roots`.
