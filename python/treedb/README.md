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

## Caveats

- **Pre-Alpha (`v0.1.x`):** On-disk formats and APIs may change without binary backward-compatibility guarantees.
- **Directory storage:** TreeDB stores a directory (`index.db`, WAL, value log) with an exclusive writer lock, not a single `.duckdb` file.
- **Not fork-safe:** Because the Go runtime runs in-process, `os.fork()` (and Linux `multiprocessing` default `fork` start method) is unsupported. Use `multiprocessing.get_context("spawn")`.
- **`COPY FROM` security:** Disabled by default (`allow_copy_from_file=False`). Enabling it requires non-empty `copy_from_roots`.
