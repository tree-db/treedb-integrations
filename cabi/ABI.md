# TreeDB Embedded C ABI Specification (`TDB_CABI_V1`)

This document is the human-reviewed contract for `github.com/tree-db/treedb-integrations/cabi`, compiled with Go `1.26.0` using `-buildmode=c-shared`. The `cgo`-generated `libtreedb.h` emitted by `cabi/build.sh` is authoritative for exact C syntax and must match every exported symbol listed below.

> **Status:** Pre-Alpha (`v0.1.x`). On-disk storage formats and APIs may evolve between pre-alpha releases without binary backward-compatibility guarantees.

## 1. Upstream Pin & Package Naming

- **Upstream Go engine module:** `treedb.dev v0.1.25` (note: `geth-ethdb/go.mod` and `postgres-fdw/go.mod` stay on `v0.1.1` outside this graph).
- **ABI version:** `uint32_t treedb_abi_version(void)` returns `1`.
- **Rust workspace (`rust/`):**
  - Low-level FFI crate: `treedb-sys` (`rust/treedb-sys/`)
  - Safe idiomatic crate: `treedb-embedded` (`rust/treedb/`, lib name `treedb_embedded`) — reserving `treedb-client` for the future networked `TDB1` wire SDK.
- **Python package (`python/treedb/`):**
  - Distribution name: `treedb-embedded` (distinct from networked `treedb-client` and `treedb-haystack`)
  - Import module name: `treedb` (`with treedb.open("./data") as db:`)

## 2. Handles & Memory Ownership

- **Opaque handles:** Every live Go object (`DB`, `Batch`, `Iterator`, `Snapshot`, `Collection`) crosses the C ABI strictly as `uint64_t` backed by `runtime/cgo.Handle` (`0` = invalid/null handle). Raw Go pointers must never cross the C boundary.
- **Input buffers:** Caller-supplied slices `(const uint8_t* ptr, size_t len)` and UTF-8 strings `(const char* s)` are borrowed only for the duration of the call. Go copies bytes whenever retaining them. **Note on generated header types:** Go `cgo` does not emit `const` qualifiers on exported Go pointer parameters, so the generated `libtreedb.h` declares `uint8_t*` and `char*` in place of `const uint8_t*` and `const char*` while preserving read-only borrow semantics; callers compiled with `-Wdiscarded-qualifiers` / `-Werror` should cast literals or treat the header as authoritative.
- **Output buffers & JSON strings:** Callee-allocated byte buffers `(uint8_t** out_ptr, size_t* out_len)` and **all** callee-allocated `char**` strings — including `out_err`, `out_json`, `out_meta_json`, `out_stats_json`, and `out_result_json` — are allocated via `C.CBytes` / `C.CString` and **must** be released by `treedb_free_bytes(uint8_t* ptr, size_t len)` or `treedb_free_string(char* s)` whenever non-`NULL` (including on non-`OK` statuses if populated, e.g. partial ingest results). Both free functions are safe no-ops on `NULL`.
- **Empty-value vs. missing rule:**
  - `treedb_kv_get`, `treedb_snapshot_get`, and `treedb_collection_get` return `ERR_NOT_FOUND` (`*out_ptr = NULL, *out_len = 0`) when the key/document does not exist.
  - A present **0-byte** value returns `TREEDB_OK` (`*out_ptr = NULL, *out_len = 0`). Callers must distinguish strictly by status code, never by pointer nullness.
- **`treedb_collection_insert` output rule:** Matches `(*collections.Collection).Insert(id, document []byte) ([]byte, error)` — returns the **stored document ID bytes** in `(out_ptr, out_len)`.
- **Static strings:** `treedb_engine_version(void)` returns a static read-only `const char*` that callers must **not** free.

## 3. Status Codes & Panic Recovery

```c
typedef enum {
    TREEDB_OK              = 0,
    TREEDB_ERR_INVALID_ARG = 1,
    TREEDB_ERR_NOT_FOUND   = 2,
    TREEDB_ERR_CLOSED      = 3,
    TREEDB_ERR_LOCKED      = 4,
    TREEDB_ERR_UNSUPPORTED = 5,
    TREEDB_ERR_IO          = 6,
    TREEDB_ERR_CONFLICT    = 7,
    TREEDB_ERR_SQL         = 8,
    TREEDB_ERR_INTERNAL    = 9,
    TREEDB_ERR_PANIC       = 10,
} treedb_status_t;
```

Every `//export` function returning `int32_t` (`treedb_status_t`) runs under `defer recover()`. Any unexpected Go panic is caught and returned as `TREEDB_ERR_PANIC` with the formatted panic message in `*out_err` (never unwinding into C/Rust/Python).

## 4. Concurrency, Lifecycle & Caveats

- **Thread safety:** A `DB` handle is safe for concurrent calls from multiple OS threads. `Batch` and `Iterator` handles are single-owner (callers synchronize concurrent use).
- **Close semantics:**
  - `treedb_db_close(db, out_err)` is **idempotent**: closing an already-closed handle returns `TREEDB_OK`. The first close returns any real underlying close error (`sqlDB.Close()`, `mgr.Close()`, `db.Close()` joined via `errors.Join`) and invalidates the handle.
  - Child close functions (`treedb_batch_close`, `treedb_iter_close`, `treedb_snapshot_close`, `treedb_collection_close`) are also **idempotent** and always release the child handle (even if the parent `DB` has already closed), returning `TREEDB_OK` on already-closed handles.
  - Every other (non-close) operation on a closed `DB` (or child handle after its parent `DB` closes) returns `TREEDB_ERR_CLOSED`.
- **Close order inside `treedb_db_close`:** `sqlDB.Close()` (if initialized) → `mgr.Close()` (if initialized) → `db.Close()`.
- **Storage layout & lock:** TreeDB stores a **directory** (`index.db`, WAL, value log), not a single file. Opening a second writer on the same directory fails with `TREEDB_ERR_LOCKED`.
- **Non-fork-safety:** Once the Go runtime initializes inside the host process, `os.fork()` (including Linux Python `multiprocessing` default `fork` start method) is **unsupported**. Python callers must use `multiprocessing.get_context("spawn")`.
- **`read_only=true`:**
  - On `sizing="embedded"` and `sizing="semantic"`, skips `cow_btree` activation (because `treedb.Open` rejects `MemtableMode: "cow_btree"` on read-only handles) and remains **KV-only**; collection and SQL calls return `TREEDB_ERR_UNSUPPORTED`.
  - On `sizing="columnar"`, opens the backend read-only via `OpenBackendWithCachedLeafLog` with `Options.ReadOnly = true` and permits read-only collection reads (`get`, `list`) and read-only SQL queries (`SELECT`, `WITH`, `EXPLAIN`, `SHOW`, `DESCRIBE`, `DESC`, `VALUES`). All write/DDL/compact/ingest/checkpoint/compact_storage paths (`treedb_db_checkpoint`, `treedb_db_compact_storage`, `treedb_collection_create`, `treedb_collection_drop`, `treedb_collection_insert`, `treedb_collection_delete`, `treedb_collection_ingest_files_json`, `treedb_collection_column_store_compact`, `treedb_sql_exec_json`, and non-read-only statements passed to query functions) return `TREEDB_ERR_UNSUPPORTED`.

## 5. Exported Symbol Table

### C2 — Lifecycle & Embedded KV

| Function | Signature | Notes |
| --- | --- | --- |
| `treedb_abi_version` | `uint32_t treedb_abi_version(void)` | Always returns `1` |
| `treedb_engine_version` | `const char* treedb_engine_version(void)` | Static string (e.g. `"v0.1.25"`); do not free |
| `treedb_free_bytes` | `void treedb_free_bytes(uint8_t* ptr, size_t len)` | No-op on `NULL` |
| `treedb_free_string` | `void treedb_free_string(char* s)` | No-op on `NULL` |
| `treedb_db_open` | `int32_t treedb_db_open(const char* opts_json, uint64_t* out_db, char** out_err)` | Opens directory using Open Options JSON |
| `treedb_db_close` | `int32_t treedb_db_close(uint64_t db, char** out_err)` | Idempotent close; frees handle |
| `treedb_db_checkpoint` | `int32_t treedb_db_checkpoint(uint64_t db, char** out_err)` | Flushes & checkpoints DB |
| `treedb_db_compact_storage` | `int32_t treedb_db_compact_storage(uint64_t db, char** out_stats_json, char** out_err)` | Runs `CompactStorageFull` and returns JSON stats |
| `treedb_db_stats_json` | `int32_t treedb_db_stats_json(uint64_t db, char** out_json, char** out_err)` | Returns `db.Stats()` JSON object |
| `treedb_kv_get` | `int32_t treedb_kv_get(uint64_t db, const uint8_t* key, size_t key_len, uint8_t** out_val, size_t* out_val_len, char** out_err)` | `ERR_NOT_FOUND` if missing |
| `treedb_kv_has` | `int32_t treedb_kv_has(uint64_t db, const uint8_t* key, size_t key_len, uint8_t* out_exists, char** out_err)` | Sets `*out_exists` to `0` or `1` |
| `treedb_kv_set` | `int32_t treedb_kv_set(uint64_t db, const uint8_t* key, size_t key_len, const uint8_t* val, size_t val_len, char** out_err)` | Writes key/value |
| `treedb_kv_set_sync` | `int32_t treedb_kv_set_sync(uint64_t db, const uint8_t* key, size_t key_len, const uint8_t* val, size_t val_len, char** out_err)` | Sync write |
| `treedb_kv_delete` | `int32_t treedb_kv_delete(uint64_t db, const uint8_t* key, size_t key_len, char** out_err)` | Deletes key |
| `treedb_kv_delete_sync` | `int32_t treedb_kv_delete_sync(uint64_t db, const uint8_t* key, size_t key_len, char** out_err)` | Sync delete |
| `treedb_batch_new` | `int32_t treedb_batch_new(uint64_t db, uint64_t* out_batch, char** out_err)` | Allocates write batch |
| `treedb_batch_set` | `int32_t treedb_batch_set(uint64_t batch, const uint8_t* key, size_t key_len, const uint8_t* val, size_t val_len, char** out_err)` | Buffers set |
| `treedb_batch_delete` | `int32_t treedb_batch_delete(uint64_t batch, const uint8_t* key, size_t key_len, char** out_err)` | Buffers delete |
| `treedb_batch_write` | `int32_t treedb_batch_write(uint64_t batch, char** out_err)` | Commits batch |
| `treedb_batch_write_sync` | `int32_t treedb_batch_write_sync(uint64_t batch, char** out_err)` | Commits batch synchronously |
| `treedb_batch_close` | `int32_t treedb_batch_close(uint64_t batch, char** out_err)` | Idempotent close; frees handle |
| `treedb_iter_new` | `int32_t treedb_iter_new(uint64_t db, const uint8_t* start, size_t start_len, const uint8_t* end, size_t end_len, uint8_t reverse, uint64_t* out_iter, char** out_err)` | Range is `[start, end)` (`start` inclusive, `end` exclusive; `len==0` = unbounded). Initially positioned on the first matching entry (last matching entry when `reverse != 0`); call `treedb_iter_valid` before reading and `treedb_iter_next` to advance |
| `treedb_iter_valid` | `int32_t treedb_iter_valid(uint64_t iter, uint8_t* out_valid, char** out_err)` | `1` if positioned on entry |
| `treedb_iter_next` | `int32_t treedb_iter_next(uint64_t iter, char** out_err)` | Advances iterator |
| `treedb_iter_key` | `int32_t treedb_iter_key(uint64_t iter, uint8_t** out_key, size_t* out_key_len, char** out_err)` | Copies current key |
| `treedb_iter_value` | `int32_t treedb_iter_value(uint64_t iter, uint8_t** out_val, size_t* out_val_len, char** out_err)` | Copies current value |
| `treedb_iter_error` | `int32_t treedb_iter_error(uint64_t iter, char** out_err)` | Returns non-`OK` with message if failed |
| `treedb_iter_close` | `int32_t treedb_iter_close(uint64_t iter, char** out_err)` | Idempotent close; frees handle |
| `treedb_snapshot_acquire` | `int32_t treedb_snapshot_acquire(uint64_t db, uint64_t* out_snap, char** out_err)` | Acquires point-in-time snapshot |
| `treedb_snapshot_get` | `int32_t treedb_snapshot_get(uint64_t snap, const uint8_t* key, size_t key_len, uint8_t** out_val, size_t* out_val_len, char** out_err)` | `ERR_NOT_FOUND` if missing |
| `treedb_snapshot_iter_new` | `int32_t treedb_snapshot_iter_new(uint64_t snap, const uint8_t* start, size_t start_len, const uint8_t* end, size_t end_len, uint8_t reverse, uint64_t* out_iter, char** out_err)` | Snapshot iterator with identical `[start, end)` bounds and initial-position semantics as `treedb_iter_new` |
| `treedb_snapshot_close` | `int32_t treedb_snapshot_close(uint64_t snap, char** out_err)` | Idempotent close; frees handle |

### C3 — Collections & File / Parquet Ingest

| Function | Signature | Notes |
| --- | --- | --- |
| `treedb_collection_create` | `int32_t treedb_collection_create(uint64_t db, const char* meta_json, char** out_meta_json, char** out_err)` | Creates collection; returns canonical `CollectionMeta` JSON |
| `treedb_collection_drop` | `int32_t treedb_collection_drop(uint64_t db, const char* name, uint8_t* out_dropped, char** out_err)` | Wraps `DropCollection` |
| `treedb_collection_list_json` | `int32_t treedb_collection_list_json(uint64_t db, char** out_json, char** out_err)` | Returns JSON array of `CollectionMeta` |
| `treedb_collection_open` | `int32_t treedb_collection_open(uint64_t db, const char* name, uint64_t* out_col, char** out_err)` | Opens collection handle |
| `treedb_collection_close` | `int32_t treedb_collection_close(uint64_t col, char** out_err)` | Idempotent close; frees handle |
| `treedb_collection_insert` | `int32_t treedb_collection_insert(uint64_t col, const uint8_t* id, size_t id_len, const uint8_t* doc, size_t doc_len, uint8_t** out_id, size_t* out_id_len, char** out_err)` | Returns stored document ID bytes |
| `treedb_collection_get` | `int32_t treedb_collection_get(uint64_t col, const uint8_t* id, size_t id_len, uint8_t** out_doc, size_t* out_doc_len, char** out_err)` | `ERR_NOT_FOUND` if missing |
| `treedb_collection_delete` | `int32_t treedb_collection_delete(uint64_t col, const uint8_t* id, size_t id_len, char** out_err)` | Deletes document by ID |
| `treedb_collection_ingest_files_json` | `int32_t treedb_collection_ingest_files_json(uint64_t col, const char* opts_json, char** out_result_json, char** out_err)` | Wraps `Collection.IngestFiles`. On error after partial commits, still populates `out_result_json` when non-zero progress occurred (caller must free it and avoid blind retry) |
| `treedb_collection_column_store_compact` | `int32_t treedb_collection_column_store_compact(uint64_t col, const char* opts_json, char** out_stats_json, char** out_err)` | Wraps `Collection.ColumnStoreCompact` and (by default) `AdvanceColumnAssetDurableFallback` + `ColumnAssetGC`; note `cgo` emits non-`const` pointer types (`char*`) in `libtreedb.h` |

### C4 — Embedded SQL

| Function | Signature | Notes |
| --- | --- | --- |
| `treedb_sql_exec_json` | `int32_t treedb_sql_exec_json(uint64_t db, const char* sql, const char* params_json, char** out_json, char** out_err)` | DDL/DML/`COPY FROM`; returns `{"rows_affected": N}` |
| `treedb_sql_query_json` | `int32_t treedb_sql_query_json(uint64_t db, const char* sql, const char* params_json, char** out_json, char** out_err)` | Returns typed columns & rows envelope |
| `treedb_sql_query_columns` | `int32_t treedb_sql_query_columns(uint64_t db, const char* sql, const char* params_json, uint8_t** out_buf, size_t* out_len, char** out_err)` | Returns zero-JSON binary columnar (`TDBC` v1) buffer |
| `treedb_sql_query_arrow_stream` | `int32_t treedb_sql_query_arrow_stream(uint64_t db, const char* sql, const char* params_json, struct ArrowArrayStream* out_stream, char** out_err)` | Exports standard Arrow C Data Interface `ArrowArrayStream` backed by `sql.QueryColumnBatches`. Returns `TREEDB_ERR_UNSUPPORTED` (with zero emits and `out_stream->release == NULL`) when ineligible for direct column batch streaming |

## 6. JSON Envelope Schemas

### Open Options (`treedb_db_open`)

Durability `profile` (validated strictly via `treedb.ParsePublicProfile`) is separate from `sizing`:

```json
{
  "dir": "/path/to/data",
  "profile": "command_wal_durable",
  "sizing": "embedded",
  "read_only": false,
  "allow_copy_from_file": false,
  "copy_from_roots": []
}
```

- `profile`: `"command_wal_durable"` (default), `"command_wal_relaxed"`, or `"no_wal_fast"`. Deprecated (`"durable"`, `"fast"`) and unknown (`"relaxed"`) values fail with `TREEDB_ERR_INVALID_ARG`.
- `sizing`: `"embedded"` (default — `OptionsForEmbedded` + `MemtableWorkloadSemantic` with bounded embedded COW limits when writable), `"semantic"` (`OptionsForSemantic`), or `"columnar"` (opt-in mode using `OptionsFor` + `OpenBackendWithCachedLeafLog` → `collections.NewCollectionManager(backend)`, required for `ENGINE = column`, `ColumnStoreCompact(merge_insert_only_parts=true)`, `AdvanceColumnAssetDurableFallback`, and `ColumnAssetGC`; supports both writable and `read_only=true` opens). Raw KV operations (`treedb_kv_*`, `treedb_batch_*`, `treedb_iter_*`, `treedb_snapshot_*`) return `TREEDB_ERR_UNSUPPORTED` on `sizing="columnar"`.
- `allow_copy_from_file`: defaults to `false`. Setting `allow_copy_from_file: true` with an empty `copy_from_roots` **must fail closed with `TREEDB_ERR_INVALID_ARG`** (upstream `treedb/sql` permits any readable path when roots are empty).

### Collection Metadata (`treedb_collection_create`)

Matches `collections.CollectionMeta`:

```json
{
  "name": "events",
  "options": {},
  "indexes": [],
  "vector_indexes": [],
  "text_indexes": []
}
```

### Ingest Files Options & Result (`treedb_collection_ingest_files_json`)

`format: ""` and `format: "auto"` both map to `collections.IngestFilesFormatAuto` (`""`); literal `"auto"` must never be passed straight to `col.IngestFiles`.

```json
{
  "patterns": ["data/*.parquet"],
  "format": "auto",
  "parquet_columns": ["_id", "ts", "service"],
  "on_error": "stop",
  "workers": 0,
  "batch_size": 0
}
```

Result:

```json
{
  "files_processed": 1,
  "rows_inserted": 3,
  "rows_skipped": 0,
  "bytes_read": 2048,
  "wall_duration_ns": 1234567
}
```

### Column Store Compact Options & Stats (`treedb_collection_column_store_compact`)

`NULL` or empty `opts_json` is treated as `{}`. Unknown `typed_column_compression` or `auto_codec_profile` values and malformed JSON fail with `TREEDB_ERR_INVALID_ARG`. `ReadIntegrity` and `CompressionGoal` are intentionally omitted (left zero-valued in v1). When `run_asset_gc` is `true` (the default), compaction is immediately followed by `AdvanceColumnAssetDurableFallback` and `ColumnAssetGC` (`MaxStalePlanRetries: 16`); if compaction succeeded and GC fails, the call returns `TREEDB_OK` with `asset_gc_error` populated.

```json
{
  "merge_insert_only_parts": true,
  "target_merged_part_rows": 0,
  "max_windows_per_commit": 0,
  "max_window_workers": 0,
  "window_memory_budget_bytes": 0,
  "typed_column_compression": "auto",
  "auto_codec_profile": "balanced",
  "global_sort_merge": true,
  "global_sort_merge_memory_budget_bytes": 0,
  "force": false,
  "run_asset_gc": true
}
```

- `typed_column_compression`: `""` (default), `"none"`, `"snappy"`, `"lz4"`, `"zstd"`, `"auto"`, or `"minlz"`.
- `auto_codec_profile`: `""` (default), `"balanced"`, `"speed"`, or `"density"`.
- `global_sort_merge`: requires `merge_insert_only_parts: true` and a non-empty collection `SortKey` (otherwise upstream falls back to standard insert-only window merging).

Result:

```json
{
  "compacted": true,
  "previous_generation": 1,
  "new_generation": 2,
  "parts_before": 4,
  "parts_after": 1,
  "mutation_parts_before": 0,
  "mutation_parts_after": 0,
  "rows_scanned": 1000,
  "deleted_rows": 0,
  "rows_compacted": 1000,
  "physical_bytes_read": 65536,
  "asset_gc_ran": true,
  "asset_gc_error": ""
}
```

### SQL Parameters (`params_json`)

Empty string or `"[]"` means zero parameters. Supported tags:

```json
[
  {"t": "null"},
  {"t": "bool", "v": true},
  {"t": "int64", "v": 42},
  {"t": "float64", "v": 3.14},
  {"t": "string", "v": "hello"},
  {"t": "bytes", "v": "aGVsbG8="},
  {"t": "vec_f32", "v": [1.0, 0.0, 0.5]}
]
```

### SQL Exec & Query Results

Exec:

```json
{
  "rows_affected": 1
}
```

Query (`bytes` cells encoded as `{"t": "bytes", "v": "<base64>"}` to avoid silent stringification loss; non-finite floats encoded as `{"t": "float", "v": "NaN"|"Inf"|"-Inf"}`; scalars preserve native JSON types):

> **v0.1.24 Driver Notes:**
> - Column `type` is populated from `database/sql`'s `DatabaseTypeName()`; on `treedb.dev v0.1.24`, driver rows do not yet implement `driver.RowsColumnTypeDatabaseTypeName`, so `type` may be `""`.
> - Each C ABI SQL call runs on the pooled `*sql.DB`. Standalone transaction control statements (`BEGIN`, `START TRANSACTION`, `COMMIT`, `ROLLBACK`, `END`) are rejected with `TREEDB_ERR_UNSUPPORTED` rather than silently resetting on connection return.

```json
{
  "columns": [
    {"name": "_id", "type": "TEXT"},
    {"name": "cnt", "type": "BIGINT"}
  ],
  "rows": [
    ["a", 3]
  ]
}
```

### Arrow C Data Interface (`treedb_sql_query_arrow_stream`)

Exports a standard Arrow C Stream Interface (`struct ArrowArrayStream`) with `get_schema`, `get_next`, `get_last_error`, `release`, and `private_data` (backed by `runtime/cgo.Handle`):

- **Top-level schema:** struct (`format = "+s"`), `n_children = <ncols>`, child flags `ARROW_FLAG_NULLABLE`.
- **Supported column formats:**
  - `ColumnBatchInt64` → `"l"` (2 buffers: `[validity, int64_data]`)
  - `ColumnBatchUint64` → `"L"` (2 buffers: `[validity, uint64_data]`)
  - `ColumnBatchFloat64` → `"g"` (2 buffers: `[validity, float64_data]`)
  - `ColumnBatchBool` → `"b"` (2 buffers: `[validity, packed_lsb_bits]`)
  - `ColumnBatchUTF8` → `"u"` (3 buffers: `[validity, int32_offsets, utf8_bytes]`)
  - `ColumnBatchBytes` → `"z"` (3 buffers: `[validity, int32_offsets, binary_bytes]`)
- **Nullability:** Arrow polarity (`1 = valid`, `0 = NULL`, LSB-first). When a column has no nulls in a batch, `buffers[0]` is `NULL` and `null_count = 0`.
- **Ownership & lifetime:** Each emitted `ArrowArray` holds C-allocated (`malloc` + single `memcpy`) buffers copied once from the borrowed `sql.QueryColumnBatches` emit callback. Consumers own each emitted `ArrowSchema`/`ArrowArray` and must call its `release` callback. Calling `release` on a stream, schema, or array is **idempotent**.
- **Error reporting:** `get_last_error` returns a C-owned borrowed pointer valid until the next stream call or `release()`; freed automatically on the next call and in `release()`.
- **Fallback:** When `sql.QueryColumnBatches` returns `ErrColumnStreamUnsupported`, `treedb_sql_query_arrow_stream` returns `TREEDB_ERR_UNSUPPORTED` with zero batches emitted and `out_stream->release == NULL`, allowing callers to fall back to `treedb_sql_query_columns` or `treedb_sql_query_json`.
- **Early cancellation:** Releasing the stream before end-of-stream cancels the producer context, joins the producer goroutine, and frees all buffered batches and C allocations (`allocs == releases`).
