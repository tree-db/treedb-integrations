//! Safe, idiomatic embedded Rust bindings for TreeDB (`TDB_CABI_V1`).
//!
//! TreeDB stores a local **directory** (not a single file) with an exclusive
//! writer lock. Pre-alpha `v0.1.x` on-disk formats may change between releases.

mod collections;
mod db;
mod error;
mod ffi;
mod kv;
mod sql;

pub use collections::{Collection, ColumnStoreCompactOptions, IngestOptions, IngestResult};
pub use db::{Database, OpenOptions, Profile, Sizing};
pub use error::{Error, Result, StatusCode};
pub use ffi::engine_version;
pub use kv::{Batch, Iter, OwnedSnapshot, Snapshot};
pub use sql::{
    ArrowArrayStream, ColumnBatch, ColumnBuffer, ColumnData, ExecResult, OwnedArrowArray,
    OwnedArrowSchema, QueryResult, SqlColumn, SqlParam, SqlValue,
};
pub use treedb_sys::{
    ArrowArray as RawArrowArray, ArrowArrayStream as RawArrowArrayStream,
    ArrowSchema as RawArrowSchema,
};
