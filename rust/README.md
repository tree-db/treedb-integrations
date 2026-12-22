# TreeDB Embedded Rust Bindings

This workspace provides Rust bindings over the embedded Go `c-shared` library (`cabi/`):

- `treedb-sys` (`rust/treedb-sys/`) — low-level FFI declarations and build script (`links = "treedb"`, emits `cargo:lib_dir=...`).
- `treedb-embedded` (`rust/treedb/`) — safe RAII wrapper for embedded KV, collections, Parquet/file ingest, and SQL.

## Runtime Library Discovery

Cargo scopes `cargo:rustc-link-arg=-Wl,-rpath,...` to the package whose `build.rs` emits it. While this workspace's own tests and examples run without extra configuration, **downstream Cargo executables** depending on `treedb-embedded` must make `libtreedb.so` (Linux) or `libtreedb.dylib` (macOS) discoverable at runtime via one of:

1. **Environment:** Set `LD_LIBRARY_PATH=<dir>` (Linux) or `DYLD_LIBRARY_PATH=<dir>` (macOS).
2. **System install:** Place `libtreedb.so` in `/usr/local/lib` (and run `ldconfig`) or another standard loader search directory.
3. **Explicit RPATH:** Build with `RUSTFLAGS="-C link-arg=-Wl,-rpath,<dir>"`, or if depending directly on `treedb-sys`, read `DEP_TREEDB_LIB_DIR` in your executable's `build.rs`.

Set `TREEDB_CABI_DIR=<dir>` to reuse a prebuilt `libtreedb.{so,dylib}` instead of invoking `cabi/build.sh`. Set `TREEDB_NO_RPATH=1` when packaging relocatable wheels (`auditwheel` / `delocate`).
