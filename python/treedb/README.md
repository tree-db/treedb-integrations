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

Measured on a 10-core Intel Core Ultra 5 225F Linux NVMe workstation (30.4 GiB RAM, Python 3.14.4) against ClickBench `hits.parquet` slices (`cb-1m` 1M rows and `cb-10m` 10M rows) using `treedb.dev v0.1.25` (`strict_durable`, `command_wal_durable`, `sizing="columnar"`), DuckDB `2.0.1` (`strict_durable` persistent and `ephemeral` Parquet view), Polars `2.2.0` (`ephemeral` Parquet scan), and SQLite `3.46.1` (`strict_durable`, `WAL/FULL`). All 43 ClickBench queries passed the harness's final-try parity check against persistent DuckDB (`parity_ok: true`, 129 engine-query pairs per tier, with accepted tie-sensitive row-ordering warnings on `LIMIT`/`OFFSET` queries without full tie-breakers, including `Q22` on `cb-1m`).

| Workload (10M rows unless noted) | TreeDB `v0.1.25` (`strict_durable`) | Persistent DuckDB `2.0.1` (`strict_durable`) | Polars `2.2.0` (`ephemeral`) |
| --- | ---: | ---: | ---: |
| Compacted disk (WAL-excl / total) | **918.4 MiB** / 922.4 MiB | 1.7 GiB / 1.7 GiB | n/a (reads Parquet) |
| Stage 1 Parquet load (time / peak RSS) | 13.83s / **3.4 GiB** | **9.91s** / 8.5 GiB | 0.0001s (lazy) |
| 43 ClickBench queries (warm total / `Q22`) | **0.563s** / **0.026s** (`read_only=True`) | 1.649s / 0.060s | 2.546s / 0.119s |
| 43 queries under 4 GiB RAM cap (`Swap=0`) | **0.530s** (`3.5 GiB` RSS, `GOMEMLIMIT=2800MiB`) | 1.719s (2.1 GiB RSS) | 2.445s (2.1 GiB RSS) |
| Mixed OLTP (`1k` lookups / `1k` durable inserts) | **0.021s** / **0.188s** | 0.260s / 0.900s | unsupported |
| 1M-row projected extract | 0.223s (`execute_arrow`) | 0.073s (Arrow) | **0.026s** (`DataFrame`) |

On 1M rows (`cb-1m`), TreeDB also loaded Parquet in **1.57s** (vs. DuckDB `2.97s` and SQLite `12.86s`) into **74.5 MiB** compacted (`78.5 MiB` total vs. DuckDB `138.3 MiB` and SQLite `615.6 MiB`) and ran all 43 queries in **0.158s** (`0.144s` under a 4 GiB cap without `GOMEMLIMIT`).

Trade-offs to note: zero-ETL engines (Polars and DuckDB `parquet_view`) avoid ingest time altogether when querying Parquet files directly, and DuckDB Arrow export (`0.019s`/`0.073s`) and Polars native `DataFrame` collection (`0.018s`/`0.026s`) remain faster on bulk unaggregated 1M-row extracts than TreeDB's zero-copy Arrow stream (`0.084s`/`0.223s`). Under a 4 GiB Linux cgroup cap at 10M rows, Go's garbage collector requires `GOMEMLIMIT=2800MiB` to avoid exceeding the cgroup limit. Full methodology, reproduction scripts, and raw JSON artifacts live in [`tree-db/treedb-bench/benchmarks/python_embedded`](https://github.com/tree-db/treedb-bench/tree/main/benchmarks/python_embedded) and the interactive scorecard at [treedb.dev/benchmarks#python-embedded](https://treedb.dev/benchmarks#python-embedded).

## Caveats

- **Pre-Alpha (`v0.1.x`):** On-disk formats and APIs may change without binary backward-compatibility guarantees.
- **Directory storage:** TreeDB stores a directory (`index.db`, WAL, value log) with an exclusive writer lock, not a single `.duckdb` file.
- **Not fork-safe:** Because the Go runtime runs in-process, `os.fork()` (and Linux `multiprocessing` default `fork` start method) is unsupported. Use `multiprocessing.get_context("spawn")`.
- **`COPY FROM` security:** Disabled by default (`allow_copy_from_file=False`). Enabling it requires non-empty `copy_from_roots`.
