//! Raw C ABI declarations for TreeDB (`TDB_CABI_V1`, 45 exported symbols).
//! Matches `cabi/ABI.md` and the `cgo`-generated `libtreedb.h`.

use std::ffi::c_void;
use std::os::raw::{c_char, c_int};

/// Arrow C Data Interface schema struct.
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct ArrowSchema {
    pub format: *const c_char,
    pub name: *const c_char,
    pub metadata: *const c_char,
    pub flags: i64,
    pub n_children: i64,
    pub children: *mut *mut ArrowSchema,
    pub dictionary: *mut ArrowSchema,
    pub release: Option<unsafe extern "C" fn(schema: *mut ArrowSchema)>,
    pub private_data: *mut c_void,
}

impl Default for ArrowSchema {
    fn default() -> Self {
        Self {
            format: std::ptr::null(),
            name: std::ptr::null(),
            metadata: std::ptr::null(),
            flags: 0,
            n_children: 0,
            children: std::ptr::null_mut(),
            dictionary: std::ptr::null_mut(),
            release: None,
            private_data: std::ptr::null_mut(),
        }
    }
}

/// Arrow C Data Interface array struct.
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct ArrowArray {
    pub length: i64,
    pub null_count: i64,
    pub offset: i64,
    pub n_buffers: i64,
    pub n_children: i64,
    pub buffers: *mut *const c_void,
    pub children: *mut *mut ArrowArray,
    pub dictionary: *mut ArrowArray,
    pub release: Option<unsafe extern "C" fn(array: *mut ArrowArray)>,
    pub private_data: *mut c_void,
}

impl Default for ArrowArray {
    fn default() -> Self {
        Self {
            length: 0,
            null_count: 0,
            offset: 0,
            n_buffers: 0,
            n_children: 0,
            buffers: std::ptr::null_mut(),
            children: std::ptr::null_mut(),
            dictionary: std::ptr::null_mut(),
            release: None,
            private_data: std::ptr::null_mut(),
        }
    }
}

/// Arrow C Stream Interface struct.
#[repr(C)]
#[derive(Debug, Copy, Clone)]
pub struct ArrowArrayStream {
    pub get_schema: Option<
        unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut ArrowSchema) -> c_int,
    >,
    pub get_next: Option<
        unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut ArrowArray) -> c_int,
    >,
    pub get_last_error: Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream) -> *const c_char>,
    pub release: Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream)>,
    pub private_data: *mut c_void,
}

impl Default for ArrowArrayStream {
    fn default() -> Self {
        Self {
            get_schema: None,
            get_next: None,
            get_last_error: None,
            release: None,
            private_data: std::ptr::null_mut(),
        }
    }
}

pub const TREEDB_OK: i32 = 0;
pub const TREEDB_ERR_INVALID_ARG: i32 = 1;
pub const TREEDB_ERR_NOT_FOUND: i32 = 2;
pub const TREEDB_ERR_CLOSED: i32 = 3;
pub const TREEDB_ERR_LOCKED: i32 = 4;
pub const TREEDB_ERR_UNSUPPORTED: i32 = 5;
pub const TREEDB_ERR_IO: i32 = 6;
pub const TREEDB_ERR_CONFLICT: i32 = 7;
pub const TREEDB_ERR_SQL: i32 = 8;
pub const TREEDB_ERR_INTERNAL: i32 = 9;
pub const TREEDB_ERR_PANIC: i32 = 10;

extern "C" {
    // Version & memory
    pub fn treedb_abi_version() -> u32;
    pub fn treedb_engine_version() -> *const c_char;
    pub fn treedb_free_bytes(ptr: *mut u8, len: usize);
    pub fn treedb_free_string(s: *mut c_char);

    // DB lifecycle
    pub fn treedb_db_open(opts_json: *const c_char, out_db: *mut u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_db_close(db: u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_db_checkpoint(db: u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_db_compact_storage(
        db: u64,
        out_stats_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_db_stats_json(
        db: u64,
        out_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;

    // KV point ops
    pub fn treedb_kv_get(
        db: u64,
        key: *const u8,
        key_len: usize,
        out_val: *mut *mut u8,
        out_val_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_kv_has(
        db: u64,
        key: *const u8,
        key_len: usize,
        out_exists: *mut u8,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_kv_set(
        db: u64,
        key: *const u8,
        key_len: usize,
        val: *const u8,
        val_len: usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_kv_set_sync(
        db: u64,
        key: *const u8,
        key_len: usize,
        val: *const u8,
        val_len: usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_kv_delete(
        db: u64,
        key: *const u8,
        key_len: usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_kv_delete_sync(
        db: u64,
        key: *const u8,
        key_len: usize,
        out_err: *mut *mut c_char,
    ) -> i32;

    // Batch
    pub fn treedb_batch_new(db: u64, out_batch: *mut u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_batch_set(
        batch: u64,
        key: *const u8,
        key_len: usize,
        val: *const u8,
        val_len: usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_batch_delete(
        batch: u64,
        key: *const u8,
        key_len: usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_batch_write(batch: u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_batch_write_sync(batch: u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_batch_close(batch: u64, out_err: *mut *mut c_char) -> i32;

    // Iterator
    pub fn treedb_iter_new(
        db: u64,
        start: *const u8,
        start_len: usize,
        end: *const u8,
        end_len: usize,
        reverse: u8,
        out_iter: *mut u64,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_iter_valid(iter: u64, out_valid: *mut u8, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_iter_next(iter: u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_iter_key(
        iter: u64,
        out_key: *mut *mut u8,
        out_key_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_iter_value(
        iter: u64,
        out_val: *mut *mut u8,
        out_val_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_iter_error(iter: u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_iter_close(iter: u64, out_err: *mut *mut c_char) -> i32;

    // Snapshot
    pub fn treedb_snapshot_acquire(db: u64, out_snap: *mut u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_snapshot_get(
        snap: u64,
        key: *const u8,
        key_len: usize,
        out_val: *mut *mut u8,
        out_val_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_snapshot_iter_new(
        snap: u64,
        start: *const u8,
        start_len: usize,
        end: *const u8,
        end_len: usize,
        reverse: u8,
        out_iter: *mut u64,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_snapshot_close(snap: u64, out_err: *mut *mut c_char) -> i32;

    // Collections & ingest
    pub fn treedb_collection_create(
        db: u64,
        meta_json: *const c_char,
        out_meta_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_drop(
        db: u64,
        name: *const c_char,
        out_dropped: *mut u8,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_list_json(
        db: u64,
        out_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_open(
        db: u64,
        name: *const c_char,
        out_col: *mut u64,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_close(col: u64, out_err: *mut *mut c_char) -> i32;
    pub fn treedb_collection_insert(
        col: u64,
        id: *const u8,
        id_len: usize,
        doc: *const u8,
        doc_len: usize,
        out_id: *mut *mut u8,
        out_id_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_get(
        col: u64,
        id: *const u8,
        id_len: usize,
        out_doc: *mut *mut u8,
        out_doc_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_delete(
        col: u64,
        id: *const u8,
        id_len: usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_ingest_files_json(
        col: u64,
        opts_json: *const c_char,
        out_result_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_collection_column_store_compact(
        col: u64,
        opts_json: *const c_char,
        out_stats_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;

    // SQL
    pub fn treedb_sql_exec_json(
        db: u64,
        sql: *const c_char,
        params_json: *const c_char,
        out_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_sql_query_json(
        db: u64,
        sql: *const c_char,
        params_json: *const c_char,
        out_json: *mut *mut c_char,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_sql_query_columns(
        db: u64,
        sql: *const c_char,
        params_json: *const c_char,
        out_buf: *mut *mut u8,
        out_len: *mut usize,
        out_err: *mut *mut c_char,
    ) -> i32;
    pub fn treedb_sql_query_arrow_stream(
        db: u64,
        sql: *const c_char,
        params_json: *const c_char,
        out_stream: *mut ArrowArrayStream,
        out_err: *mut *mut c_char,
    ) -> i32;
}
