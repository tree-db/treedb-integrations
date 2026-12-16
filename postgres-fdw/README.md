# TreeDB shared-owner PostgreSQL FDW

The shared-owner FDW installs the `treedb_ipc` extension into a disposable PostgreSQL 17 prefix. The replay starts a private PostgreSQL cluster and a TreeDB owner. See [REPORT.md](REPORT.md) for the historical study and [results/](results) for its raw captures. Replay outputs go under `postgres-fdw/measurements/`.

Run on Linux as a non-root user with Go 1.26+, a C compiler, `libpq`, Python 3.9+, and a private, writable PostgreSQL 17 installation. Use a relocatable build or extracted Debian/PGDG packages with matching server headers and all runtime dependencies. The prefix must be owned by the caller, with binaries in `usr/lib/postgresql/17/bin`, server headers in `usr/include/postgresql/17/server`, and the writable library and extension directories in `usr/lib/postgresql/17/lib` and `usr/share/postgresql/17/extension`. Dependencies of the server headers, such as ICU headers for an ICU-enabled build, can be installed in the system include path or extracted into the prefix's `usr/include`. Set `LD_LIBRARY_PATH` or `LIBPQ` if your installation needs them.

From the integration repository root, run the four-way comparison of PostgreSQL heap, PostgreSQL + TreeDB FDW, TreeDB `pgwire`, and TreeDB Embedded SQL:

```sh
ENGINE_DIR=/absolute/path/to/clean/treedb \
PG_PRIVATE_PREFIX=/absolute/path/to/private/pg17 \
FOUR_WAY=1 NETWORK=tcp ROWS=64000 ITERATIONS=1000 REPS=3 \
PGWIRE_DURABILITY=command-wal-durable bash postgres-fdw/replay.sh
```

For a smoke run, use `ROWS=4000 ITERATIONS=40 REPS=1`. Replay accepts at least 301 rows and positive iteration and repetition counts. Use the parallelism assigned by the compute lease. `GOMAXPROCS` defaults to 4. `NETWORK=unix` is the default for the FDW owner and requires a short scratch path. SQL clients and the stock control connect over loopback TCP. Each run needs an isolated private PG prefix and scratch directories.

The owner allows 32 concurrent FDW connections by default. The replay launcher accepts `OWNER_MAX_CONNECTIONS` from 4 through 256 for its four-client cells and records the limit in replay metadata. Standalone owners accept limits from 1 through 256. Custom harnesses that run 128 clients can set both `Owner(max_connections=140)` and PostgreSQL `Cluster`'s `args.max_connections=140` to leave headroom for setup and verification connections.

Replay uses a temporary Go workspace with a snapshot of the engine commit and checks the clean engine Git SHA stamped into the owner, pgwire, and embedded binaries before startup. Outside checkout-pinned replay, the integration module resolves its tagged `treedb.dev` dependency. To replay only PostgreSQL heap and FDW using that dependency:

```sh
NETWORK=unix PG_PRIVATE_PREFIX=/absolute/path/to/private/pg17 bash postgres-fdw/replay.sh
```

For a direct three-way replay of PostgreSQL heap, FDW and TreeDB Embedded SQL, pass `--pg-prefix`, `--output`, `--owner-bin`, `--native-sql-bin` and `--engine-sha` to `harness/run.py`. The harness verifies the engine stamps on the pinned owner and Embedded SQL binaries before startup. The pgwire flags add a fourth arm.

In update and mixed cells, each writer binds a `BIGINT` key and `BYTEA` payload and changes the final payload byte. The replay verifies the exact last committed payload for every touched key after timing, checks rollback, and compares the write-input digests across arms. It records PostgreSQL's runtime durability settings and the TreeDB durability profiles, versions, source stamps, and separate warmup and timed retry counts. Use `command-wal-durable` for the durable comparison. Any supplied pgwire profile is recorded in the output.

Call `mixed_cell(..., verify_reads=True)` to check every row of each reader's first timed range and every 32nd timed range thereafter. The checks compare ordered IDs, buckets, and payloads against the state at the start of timing and the planned concurrent writes. The `verified_reads` field counts checked range queries. The checks run after the individual query latency measurement and contribute to cell wall time. When reusing a table across write cells, pass the same per-table `write_state` dictionary to each call. A standalone call with omitted state assumes a freshly seeded table.

An invalid prefix or engine checkout fails before installing the extension. Setup errors, write verification errors, retry exhaustion, and cleanup failures return a nonzero status. Treat any JSONL from a failed run as partial. Replay stops and reaps the owner, pgwire, and Embedded SQL processes on normal exit or handled failure. It removes temporary builds and databases, keeping a process's database directory if it cannot confirm exit. The Python replay owns the Embedded SQL scratch directory, so forced child termination still allows cleanup. The extension files and captured logs remain in the private prefix and measurements directory, respectively. The crash and cancellation checks target only the run's own processes. The owner has 30 seconds to start and up to 180 seconds after an attributed crash to reopen the populated store and replay its WAL.

- `src/` implements the shared TreeDB owner and native frame handling.
- `ext/` contains the PostgreSQL C extension and IPC client.
- `stock/` contains the standalone document GetMany control.
- `harness/` contains the PostgreSQL CRUD, throughput, serialization, and crash checks.
- `native_sql_bench/` runs TreeDB Embedded SQL through Go `database/sql`. Existing JSON consumers can continue using the `treedb_native_sql` engine identifier and `native_t` table identifier.
