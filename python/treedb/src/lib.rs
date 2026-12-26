use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyTuple};

use treedb_embedded::{
    ArrowArrayStream, ColumnData, ColumnStoreCompactOptions, Database as RustDB, IngestOptions,
    OpenOptions, Profile, RawArrowArrayStream, Sizing, SqlParam, SqlValue, StatusCode,
};

const ARROW_STREAM_CAPSULE_NAME: &[u8] = b"arrow_array_stream\0";

unsafe extern "C" fn arrow_stream_capsule_destructor(capsule: *mut pyo3::ffi::PyObject) {
    let ptr = pyo3::ffi::PyCapsule_GetPointer(
        capsule,
        ARROW_STREAM_CAPSULE_NAME.as_ptr() as *const std::os::raw::c_char,
    );
    if ptr.is_null() {
        pyo3::ffi::PyErr_Clear();
        return;
    }
    let mut boxed = Box::from_raw(ptr as *mut RawArrowArrayStream);
    if let Some(rel) = boxed.release {
        rel(&mut *boxed);
    }
}

#[pyclass]
pub struct ArrowStream {
    inner: Mutex<Option<ArrowArrayStream>>,
}

#[pymethods]
impl ArrowStream {
    /// Arrow PyCapsule Interface (`__arrow_c_stream__`).
    ///
    /// Transfers ownership of the underlying `ArrowArrayStream` C struct into a
    /// `PyCapsule` named `"arrow_array_stream"` for zero-copy consumption by
    /// `pyarrow.table(stream)`, `pyarrow.RecordBatchReader.from_stream(stream)`,
    /// Polars, or DuckDB.
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__(
        &self,
        py: Python<'_>,
        requested_schema: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyObject> {
        let _ = requested_schema;
        let stream = {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| TreeDBError::new_err("arrow stream mutex poisoned"))?;
            guard
                .take()
                .ok_or_else(|| ClosedError::new_err("arrow stream already consumed or released"))?
        };
        let raw = stream.into_raw();
        let boxed = Box::new(raw);
        let ptr = Box::into_raw(boxed) as *mut std::ffi::c_void;
        let capsule = unsafe {
            let cap = pyo3::ffi::PyCapsule_New(
                ptr,
                ARROW_STREAM_CAPSULE_NAME.as_ptr() as *const std::os::raw::c_char,
                Some(arrow_stream_capsule_destructor),
            );
            if cap.is_null() {
                let mut b = Box::from_raw(ptr as *mut RawArrowArrayStream);
                if let Some(rel) = b.release {
                    rel(&mut *b);
                }
                return Err(PyErr::fetch(py));
            }
            Bound::from_owned_ptr(py, cap)
        };
        Ok(capsule.unbind())
    }

    /// Idempotently releases the stream if it has not been consumed.
    fn release(&self) -> PyResult<()> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| TreeDBError::new_err("arrow stream mutex poisoned"))?;
        if let Some(mut stream) = guard.take() {
            stream.release();
        }
        Ok(())
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _tb = None))]
    fn __exit__(
        &self,
        _exc_type: Option<PyObject>,
        _exc_val: Option<PyObject>,
        _tb: Option<PyObject>,
    ) -> PyResult<bool> {
        self.release()?;
        Ok(false)
    }
}

create_exception!(treedb, TreeDBError, PyException);
create_exception!(treedb, InvalidArgumentError, TreeDBError);
create_exception!(treedb, ClosedError, TreeDBError);
create_exception!(treedb, LockedError, TreeDBError);
create_exception!(treedb, UnsupportedError, TreeDBError);
create_exception!(treedb, TreeDBIOError, TreeDBError);
create_exception!(treedb, ConflictError, TreeDBError);
create_exception!(treedb, SQLError, TreeDBError);

fn map_err(err: treedb_embedded::Error) -> PyErr {
    match err.code {
        StatusCode::InvalidArg => InvalidArgumentError::new_err(err.message),
        StatusCode::Closed => ClosedError::new_err(err.message),
        StatusCode::Locked => LockedError::new_err(err.message),
        StatusCode::Unsupported => UnsupportedError::new_err(err.message),
        StatusCode::Conflict => ConflictError::new_err(err.message),
        StatusCode::Sql => SQLError::new_err(err.message),
        StatusCode::Io => TreeDBIOError::new_err(err.message),
        _ => TreeDBError::new_err(err.to_string()),
    }
}

fn parse_profile(raw: &str) -> PyResult<Profile> {
    match raw {
        "command_wal_durable" => Ok(Profile::CommandWalDurable),
        "command_wal_relaxed" => Ok(Profile::CommandWalRelaxed),
        "no_wal_fast" => Ok(Profile::NoWalFast),
        other => Err(InvalidArgumentError::new_err(format!(
            "unsupported profile {other:?} (expected command_wal_durable, command_wal_relaxed, or no_wal_fast)"
        ))),
    }
}

fn parse_sizing(raw: &str) -> PyResult<Sizing> {
    match raw {
        "embedded" => Ok(Sizing::Embedded),
        "semantic" => Ok(Sizing::Semantic),
        "columnar" => Ok(Sizing::Columnar),
        other => Err(InvalidArgumentError::new_err(format!(
            "unsupported sizing {other:?} (expected embedded, semantic, or columnar)"
        ))),
    }
}

fn with_db<T, F>(inner: &Arc<Mutex<Option<RustDB>>>, py: Python<'_>, f: F) -> PyResult<T>
where
    T: Send,
    F: FnOnce(&RustDB) -> treedb_embedded::Result<T> + Send,
{
    let inner = Arc::clone(inner);
    py.allow_threads(move || {
        let guard = inner
            .lock()
            .map_err(|_| TreeDBError::new_err("database mutex poisoned"))?;
        let db = guard
            .as_ref()
            .ok_or_else(|| ClosedError::new_err("database is closed"))?;
        f(db).map_err(map_err)
    })
}

fn py_to_sql_param(obj: &Bound<'_, PyAny>) -> PyResult<SqlParam> {
    if obj.is_none() {
        Ok(SqlParam::Null)
    } else if let Ok(b) = obj.extract::<bool>() {
        Ok(SqlParam::Bool(b))
    } else if obj.is_instance_of::<pyo3::types::PyInt>() {
        let i = obj.extract::<i64>().map_err(|_| {
            InvalidArgumentError::new_err("SQL integer parameter is outside signed 64-bit range")
        })?;
        Ok(SqlParam::Int64(i))
    } else if let Ok(f) = obj.extract::<f64>() {
        if !f.is_finite() {
            return Err(InvalidArgumentError::new_err(
                "SQL float parameter must be finite",
            ));
        }
        Ok(SqlParam::Float64(f))
    } else if let Ok(s) = obj.extract::<String>() {
        Ok(SqlParam::String(s))
    } else if let Ok(b) = obj.downcast::<PyBytes>() {
        Ok(SqlParam::Bytes(b.as_bytes().to_vec()))
    } else if let Ok(v) = obj.extract::<Vec<f32>>() {
        if v.iter().any(|x| !x.is_finite()) {
            return Err(InvalidArgumentError::new_err(
                "SQL vec_f32 parameter elements must be finite",
            ));
        }
        Ok(SqlParam::VecF32(v))
    } else {
        Err(InvalidArgumentError::new_err(format!(
            "unsupported SQL parameter type: {}",
            obj.get_type().name()?
        )))
    }
}

fn sql_value_to_py(py: Python<'_>, v: SqlValue) -> PyObject {
    match v {
        SqlValue::Null => py.None(),
        SqlValue::Bool(b) => b.into_pyobject(py).unwrap().to_owned().into_any().unbind(),
        SqlValue::Int64(i) => i.into_pyobject(py).unwrap().into_any().unbind(),
        SqlValue::Float64(f) => f.into_pyobject(py).unwrap().into_any().unbind(),
        SqlValue::String(s) => s.into_pyobject(py).unwrap().into_any().unbind(),
        SqlValue::Bytes(b) => PyBytes::new(py, &b).into_any().unbind(),
    }
}

fn strip_leading_sql_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            s = rest.find('\n').map(|i| &rest[i + 1..]).unwrap_or("");
        } else if let Some(rest) = s.strip_prefix("/*") {
            s = rest.find("*/").map(|i| &rest[i + 2..]).unwrap_or("");
        } else {
            return s;
        }
    }
}

#[pyclass]
pub struct QueryResult {
    #[pyo3(get)]
    columns: Vec<(String, String)>,
    rows: Vec<Vec<SqlValue>>,
    #[pyo3(get)]
    rowcount: i64,
    cursor: usize,
}

#[pymethods]
impl QueryResult {
    fn fetchall(&mut self, py: Python<'_>) -> PyResult<Vec<Py<PyTuple>>> {
        let start = self.cursor.min(self.rows.len());
        let mut out = Vec::with_capacity(self.rows.len() - start);
        for row in &self.rows[start..] {
            let items: Vec<PyObject> = row
                .iter()
                .cloned()
                .map(|v| sql_value_to_py(py, v))
                .collect();
            out.push(PyTuple::new(py, items)?.unbind());
        }
        self.cursor = self.rows.len();
        Ok(out)
    }

    fn fetchone(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyTuple>>> {
        if self.cursor >= self.rows.len() {
            return Ok(None);
        }
        let row = &self.rows[self.cursor];
        self.cursor += 1;
        let items: Vec<PyObject> = row
            .iter()
            .cloned()
            .map(|v| sql_value_to_py(py, v))
            .collect();
        Ok(Some(PyTuple::new(py, items)?.unbind()))
    }
}

enum BatchOp {
    Set(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

#[pyclass]
pub struct WriteBatch {
    inner: Arc<Mutex<Option<RustDB>>>,
    ops: Vec<BatchOp>,
    committed: bool,
}

#[pymethods]
impl WriteBatch {
    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> PyResult<()> {
        if self.committed {
            return Err(ClosedError::new_err("batch already written or closed"));
        }
        self.ops.push(BatchOp::Set(key, value));
        Ok(())
    }

    fn delete(&mut self, key: Vec<u8>) -> PyResult<()> {
        if self.committed {
            return Err(ClosedError::new_err("batch already written or closed"));
        }
        self.ops.push(BatchOp::Delete(key));
        Ok(())
    }

    #[pyo3(signature = (sync = false))]
    fn write(&mut self, py: Python<'_>, sync: bool) -> PyResult<()> {
        if self.committed {
            return Err(ClosedError::new_err("batch already written"));
        }
        let ops = std::mem::take(&mut self.ops);
        self.committed = true;
        with_db(&self.inner, py, move |db| {
            let mut b = db.batch()?;
            for op in ops {
                match op {
                    BatchOp::Set(k, v) => b.set(&k, &v)?,
                    BatchOp::Delete(k) => b.delete(&k)?,
                }
            }
            if sync {
                b.write_sync()
            } else {
                b.write()
            }
        })
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (exc_type = None, _exc_val = None, _tb = None))]
    fn __exit__(
        &mut self,
        py: Python<'_>,
        exc_type: Option<PyObject>,
        _exc_val: Option<PyObject>,
        _tb: Option<PyObject>,
    ) -> PyResult<bool> {
        if exc_type.is_some() {
            self.ops.clear();
            self.committed = true;
        } else if !self.committed && !self.ops.is_empty() {
            self.write(py, false)?;
        }
        Ok(false)
    }
}

#[pyclass]
pub struct Snapshot {
    inner: Arc<Mutex<Option<treedb_embedded::OwnedSnapshot>>>,
}

#[pymethods]
impl Snapshot {
    fn get(&self, py: Python<'_>, key: Vec<u8>) -> PyResult<Option<Py<PyBytes>>> {
        let inner = Arc::clone(&self.inner);
        let val = py.allow_threads(move || {
            let guard = inner
                .lock()
                .map_err(|_| TreeDBError::new_err("snapshot mutex poisoned"))?;
            let snap = guard
                .as_ref()
                .ok_or_else(|| ClosedError::new_err("snapshot is closed"))?;
            snap.get(&key).map_err(map_err)
        })?;
        Ok(val.map(|v| PyBytes::new(py, &v).unbind()))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || {
            let mut guard = inner
                .lock()
                .map_err(|_| TreeDBError::new_err("snapshot mutex poisoned"))?;
            if let Some(snap) = guard.take() {
                snap.close().map_err(map_err)?;
            }
            Ok(())
        })
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _tb = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<PyObject>,
        _exc_val: Option<PyObject>,
        _tb: Option<PyObject>,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }
}

#[pyclass]
pub struct Collection {
    inner: Arc<Mutex<Option<RustDB>>>,
    name: String,
    closed: bool,
}

#[pymethods]
impl Collection {
    #[getter]
    fn name(&self) -> &str {
        &self.name
    }

    fn insert(&self, py: Python<'_>, doc_id: Vec<u8>, doc: Vec<u8>) -> PyResult<Py<PyBytes>> {
        if self.closed {
            return Err(ClosedError::new_err("collection handle is closed"));
        }
        let name = self.name.clone();
        let stored = with_db(&self.inner, py, move |db| {
            let col = db.collection(&name)?;
            col.insert(&doc_id, &doc)
        })?;
        Ok(PyBytes::new(py, &stored).unbind())
    }

    fn get(&self, py: Python<'_>, doc_id: Vec<u8>) -> PyResult<Option<Py<PyBytes>>> {
        if self.closed {
            return Err(ClosedError::new_err("collection handle is closed"));
        }
        let name = self.name.clone();
        let got = with_db(&self.inner, py, move |db| {
            let col = db.collection(&name)?;
            col.get(&doc_id)
        })?;
        Ok(got.map(|v| PyBytes::new(py, &v).unbind()))
    }

    fn delete(&self, py: Python<'_>, doc_id: Vec<u8>) -> PyResult<()> {
        if self.closed {
            return Err(ClosedError::new_err("collection handle is closed"));
        }
        let name = self.name.clone();
        with_db(&self.inner, py, move |db| {
            let col = db.collection(&name)?;
            col.delete(&doc_id)
        })
    }

    #[pyo3(signature = (patterns, format = "auto", parquet_columns = None, on_error = "stop", workers = 0, batch_size = 0, literal_paths = false))]
    fn ingest_files(
        &self,
        py: Python<'_>,
        patterns: Vec<String>,
        format: &str,
        parquet_columns: Option<Vec<String>>,
        on_error: &str,
        workers: i32,
        batch_size: i32,
        literal_paths: bool,
    ) -> PyResult<PyObject> {
        if self.closed {
            return Err(ClosedError::new_err("collection handle is closed"));
        }
        let name = self.name.clone();
        let opts = IngestOptions {
            patterns,
            format: Some(format.to_string()),
            parquet_columns: parquet_columns.unwrap_or_default(),
            on_error: Some(on_error.to_string()),
            workers,
            batch_size,
            literal_paths,
        };
        let res = with_db(&self.inner, py, move |db| {
            let col = db.collection(&name)?;
            col.ingest_files(&opts)
        })?;
        let d = pyo3::types::PyDict::new(py);
        d.set_item("files_processed", res.files_processed)?;
        d.set_item("rows_inserted", res.rows_inserted)?;
        d.set_item("rows_skipped", res.rows_skipped)?;
        d.set_item("bytes_read", res.bytes_read)?;
        d.set_item("wall_duration_ns", res.wall_duration_ns)?;
        Ok(d.into_any().unbind())
    }

    #[pyo3(signature = (
        merge_insert_only_parts = true,
        global_sort_merge = true,
        typed_column_compression = "auto",
        auto_codec_profile = "balanced",
        target_merged_part_rows = 0,
        max_window_workers = 0,
        window_memory_budget_bytes = 0,
        global_sort_merge_memory_budget_bytes = 0,
        max_windows_per_commit = 0,
        force = false,
        run_asset_gc = true,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn compact_column_store(
        &self,
        py: Python<'_>,
        merge_insert_only_parts: bool,
        global_sort_merge: bool,
        typed_column_compression: &str,
        auto_codec_profile: &str,
        target_merged_part_rows: i64,
        max_window_workers: i64,
        window_memory_budget_bytes: i64,
        global_sort_merge_memory_budget_bytes: i64,
        max_windows_per_commit: i64,
        force: bool,
        run_asset_gc: bool,
    ) -> PyResult<PyObject> {
        if self.closed {
            return Err(ClosedError::new_err("collection handle is closed"));
        }
        let name = self.name.clone();
        let opts = ColumnStoreCompactOptions {
            merge_insert_only_parts,
            target_merged_part_rows,
            max_windows_per_commit,
            max_window_workers,
            window_memory_budget_bytes,
            typed_column_compression: typed_column_compression.to_string(),
            auto_codec_profile: auto_codec_profile.to_string(),
            global_sort_merge,
            global_sort_merge_memory_budget_bytes,
            force,
            run_asset_gc,
        };
        let stats_json = with_db(&self.inner, py, move |db| {
            let col = db.collection(&name)?;
            col.compact_column_store(&opts)
        })?;
        let json_mod = py.import("json")?;
        let parsed = json_mod.call_method1("loads", (stats_json,))?;
        Ok(parsed.unbind())
    }

    fn close(&mut self) {
        self.closed = true;
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _tb = None))]
    fn __exit__(
        &mut self,
        _exc_type: Option<PyObject>,
        _exc_val: Option<PyObject>,
        _tb: Option<PyObject>,
    ) -> bool {
        self.close();
        false
    }
}

#[pyclass]
pub struct Database {
    inner: Arc<Mutex<Option<RustDB>>>,
}

#[pymethods]
impl Database {
    fn get(&self, py: Python<'_>, key: Vec<u8>) -> PyResult<Option<Py<PyBytes>>> {
        let val = with_db(&self.inner, py, move |db| db.get(&key))?;
        Ok(val.map(|v| PyBytes::new(py, &v).unbind()))
    }

    fn has(&self, py: Python<'_>, key: Vec<u8>) -> PyResult<bool> {
        with_db(&self.inner, py, move |db| db.has(&key))
    }

    #[pyo3(signature = (key, value, sync = false))]
    fn set(&self, py: Python<'_>, key: Vec<u8>, value: Vec<u8>, sync: bool) -> PyResult<()> {
        with_db(&self.inner, py, move |db| {
            if sync {
                db.set_sync(&key, &value)
            } else {
                db.set(&key, &value)
            }
        })
    }

    #[pyo3(signature = (key, sync = false))]
    fn delete(&self, py: Python<'_>, key: Vec<u8>, sync: bool) -> PyResult<()> {
        with_db(&self.inner, py, move |db| {
            if sync {
                db.delete_sync(&key)
            } else {
                db.delete(&key)
            }
        })
    }

    #[pyo3(signature = (start = None, end = None, reverse = false))]
    fn scan(
        &self,
        py: Python<'_>,
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
        reverse: bool,
    ) -> PyResult<Vec<(Py<PyBytes>, Py<PyBytes>)>> {
        let items = with_db(&self.inner, py, move |db| {
            let it = if reverse {
                db.reverse_iter(start.as_deref(), end.as_deref())?
            } else {
                db.iter(start.as_deref(), end.as_deref())?
            };
            let mut out = Vec::new();
            for pair in it {
                out.push(pair?);
            }
            Ok(out)
        })?;
        Ok(items
            .into_iter()
            .map(|(k, v)| (PyBytes::new(py, &k).unbind(), PyBytes::new(py, &v).unbind()))
            .collect())
    }

    fn batch(&self) -> WriteBatch {
        WriteBatch {
            inner: Arc::clone(&self.inner),
            ops: Vec::new(),
            committed: false,
        }
    }

    fn snapshot(&self, py: Python<'_>) -> PyResult<Snapshot> {
        let snap = with_db(&self.inner, py, |db| db.snapshot_owned())?;
        Ok(Snapshot {
            inner: Arc::new(Mutex::new(Some(snap))),
        })
    }

    fn checkpoint(&self, py: Python<'_>) -> PyResult<()> {
        with_db(&self.inner, py, |db| db.checkpoint())
    }

    fn compact_storage(&self, py: Python<'_>) -> PyResult<String> {
        with_db(&self.inner, py, |db| db.compact_storage())
    }

    fn stats_json(&self, py: Python<'_>) -> PyResult<String> {
        with_db(&self.inner, py, |db| db.stats_json())
    }

    fn create_collection(&self, py: Python<'_>, meta_json: String) -> PyResult<Collection> {
        let created_json = with_db(&self.inner, py, move |db| db.create_collection(&meta_json))?;
        let val: serde_json::Value = serde_json::from_str(&created_json)
            .map_err(|e| InvalidArgumentError::new_err(e.to_string()))?;
        let name = val
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| InvalidArgumentError::new_err("missing collection name"))?
            .to_string();
        Ok(Collection {
            inner: Arc::clone(&self.inner),
            name,
            closed: false,
        })
    }

    fn drop_collection(&self, py: Python<'_>, name: String) -> PyResult<bool> {
        with_db(&self.inner, py, move |db| db.drop_collection(&name))
    }

    fn list_collections_json(&self, py: Python<'_>) -> PyResult<String> {
        with_db(&self.inner, py, |db| db.list_collections_json())
    }

    fn collection(&self, name: String) -> Collection {
        Collection {
            inner: Arc::clone(&self.inner),
            name,
            closed: false,
        }
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<QueryResult> {
        let mut decoded_params = Vec::new();
        if let Some(seq) = params {
            if seq.is_instance_of::<pyo3::types::PyString>()
                || seq.is_instance_of::<PyBytes>()
                || seq.is_instance_of::<pyo3::types::PyDict>()
            {
                return Err(InvalidArgumentError::new_err(
                    "SQL params must be a positional sequence (e.g. list or tuple), not str/bytes/dict",
                ));
            }
            for item in seq.try_iter()? {
                decoded_params.push(py_to_sql_param(&item?)?);
            }
        }
        let mut trimmed = strip_leading_sql_comments(&sql);
        while let Some(rest) = trimmed.strip_prefix('(') {
            trimmed = strip_leading_sql_comments(rest);
        }
        let head = trimmed.to_ascii_uppercase();
        let is_query = head.starts_with("SELECT")
            || head.starts_with("WITH")
            || head.starts_with("EXPLAIN")
            || head.starts_with("SHOW")
            || head.starts_with("VALUES")
            || head.starts_with("DESCRIBE")
            || head.starts_with("DESC");
        if is_query {
            let qr = with_db(&self.inner, py, move |db| db.query(&sql, &decoded_params))?;
            Ok(QueryResult {
                columns: qr
                    .columns
                    .into_iter()
                    .map(|c| (c.name, c.col_type))
                    .collect(),
                rowcount: qr.rows.len() as i64,
                rows: qr.rows,
                cursor: 0,
            })
        } else {
            let er = with_db(&self.inner, py, move |db| db.execute(&sql, &decoded_params))?;
            Ok(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rowcount: er.rows_affected,
                cursor: 0,
            })
        }
    }

    /// Execute a SQL query using the zero-JSON binary columnar (`TDBC` v1) path.
    /// Returns a dict with `num_rows` and `columns` (list of column dicts with
    /// `name`, `type`, `kind`, `null_bitmap`, `data`, `offsets`).
    /// Falls back transparently to JSON query (`kind == "mixed"`, `values` list)
    /// if a column contains mixed runtime types.
    #[pyo3(signature = (sql, params = None))]
    fn execute_columns(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyObject> {
        let mut decoded_params = Vec::new();
        if let Some(seq) = params {
            if seq.is_instance_of::<pyo3::types::PyString>()
                || seq.is_instance_of::<PyBytes>()
                || seq.is_instance_of::<pyo3::types::PyDict>()
            {
                return Err(InvalidArgumentError::new_err(
                    "SQL params must be a positional sequence (e.g. list or tuple), not str/bytes/dict",
                ));
            }
            for item in seq.try_iter()? {
                decoded_params.push(py_to_sql_param(&item?)?);
            }
        }
        enum RawColumns {
            Binary(treedb_embedded::ColumnBatch),
            Mixed(treedb_embedded::QueryResult),
        }
        let inner = Arc::clone(&self.inner);
        let result = py.allow_threads(move || {
            let guard = inner
                .lock()
                .map_err(|_| TreeDBError::new_err("database mutex poisoned"))?;
            let db = guard
                .as_ref()
                .ok_or_else(|| ClosedError::new_err("database is closed"))?;
            match db.query_columns(&sql, &decoded_params) {
                Ok(batch) => Ok(RawColumns::Binary(batch)),
                Err(err) if err.code == StatusCode::Unsupported => {
                    db.query(&sql, &decoded_params)
                        .map(RawColumns::Mixed)
                        .map_err(map_err)
                }
                Err(err) => Err(map_err(err)),
            }
        })?;

        let out = pyo3::types::PyDict::new(py);
        match result {
            RawColumns::Binary(batch) => {
                out.set_item("num_rows", batch.num_rows)?;
                let cols = pyo3::types::PyList::empty(py);
                for col in batch.columns {
                    let cd = pyo3::types::PyDict::new(py);
                    cd.set_item("name", col.name)?;
                    cd.set_item("type", col.col_type)?;
                    match col.null_bitmap {
                        Some(bm) => {
                            let valid: Vec<u8> = bm.iter().map(|b| !b).collect();
                            cd.set_item("null_bitmap", PyBytes::new(py, &valid))?
                        }
                        None => cd.set_item("null_bitmap", py.None())?,
                    }
                    match col.data {
                        ColumnData::Int64(vals) => {
                            cd.set_item("kind", "int64")?;
                            let bytes = unsafe {
                                std::slice::from_raw_parts(
                                    vals.as_ptr() as *const u8,
                                    vals.len() * std::mem::size_of::<i64>(),
                                )
                            };
                            cd.set_item("data", PyBytes::new(py, bytes))?;
                            cd.set_item("offsets", py.None())?;
                        }
                        ColumnData::Uint64(vals) => {
                            cd.set_item("kind", "uint64")?;
                            let bytes = unsafe {
                                std::slice::from_raw_parts(
                                    vals.as_ptr() as *const u8,
                                    vals.len() * std::mem::size_of::<u64>(),
                                )
                            };
                            cd.set_item("data", PyBytes::new(py, bytes))?;
                            cd.set_item("offsets", py.None())?;
                        }
                        ColumnData::Float64(vals) => {
                            cd.set_item("kind", "float64")?;
                            let bytes = unsafe {
                                std::slice::from_raw_parts(
                                    vals.as_ptr() as *const u8,
                                    vals.len() * std::mem::size_of::<f64>(),
                                )
                            };
                            cd.set_item("data", PyBytes::new(py, bytes))?;
                            cd.set_item("offsets", py.None())?;
                        }
                        ColumnData::Bool(vals) => {
                            cd.set_item("kind", "bool")?;
                            let mut raw = vec![0u8; vals.len().div_ceil(8)];
                            for (i, &v) in vals.iter().enumerate() {
                                if v {
                                    raw[i / 8] |= 1u8 << (i % 8);
                                }
                            }
                            cd.set_item("data", PyBytes::new(py, &raw))?;
                            cd.set_item("offsets", py.None())?;
                        }
                        ColumnData::Utf8 { offsets, data } => {
                            cd.set_item("kind", "utf8")?;
                            let off_bytes = unsafe {
                                std::slice::from_raw_parts(
                                    offsets.as_ptr() as *const u8,
                                    offsets.len() * std::mem::size_of::<u32>(),
                                )
                            };
                            cd.set_item("offsets", PyBytes::new(py, off_bytes))?;
                            cd.set_item("data", PyBytes::new(py, &data))?;
                        }
                        ColumnData::Bytes { offsets, data } => {
                            cd.set_item("kind", "bytes")?;
                            let off_bytes = unsafe {
                                std::slice::from_raw_parts(
                                    offsets.as_ptr() as *const u8,
                                    offsets.len() * std::mem::size_of::<u32>(),
                                )
                            };
                            cd.set_item("offsets", PyBytes::new(py, off_bytes))?;
                            cd.set_item("data", PyBytes::new(py, &data))?;
                        }
                    }
                    cols.append(cd)?;
                }
                out.set_item("columns", cols)?;
            }
            RawColumns::Mixed(qr) => {
                let num_rows = qr.rows.len();
                let num_cols = qr.columns.len();
                out.set_item("num_rows", num_rows)?;
                let mut col_vecs: Vec<Vec<PyObject>> = (0..num_cols)
                    .map(|_| Vec::with_capacity(num_rows))
                    .collect();
                for row in qr.rows {
                    for (i, cell) in row.into_iter().enumerate() {
                        if let Some(cv) = col_vecs.get_mut(i) {
                            cv.push(sql_value_to_py(py, cell));
                        }
                    }
                }
                let cols = pyo3::types::PyList::empty(py);
                for (c, vals) in qr.columns.into_iter().zip(col_vecs) {
                    let cd = pyo3::types::PyDict::new(py);
                    cd.set_item("name", c.name)?;
                    cd.set_item("type", c.col_type)?;
                    cd.set_item("kind", "mixed")?;
                    cd.set_item("null_bitmap", py.None())?;
                    cd.set_item("values", pyo3::types::PyList::new(py, vals)?)?;
                    cols.append(cd)?;
                }
                out.set_item("columns", cols)?;
            }
        }
        Ok(out.into_any().unbind())
    }

    /// Execute a SQL query and return an `ArrowStream` implementing the Arrow
    /// PyCapsule Interface (`__arrow_c_stream__`) for zero-copy consumption by
    /// `pyarrow.table(stream)` / `pyarrow.RecordBatchReader.from_stream(stream)`.
    ///
    /// Uses `treedb_sql_query_arrow_stream` (backed by `sql.QueryColumnBatches`)
    /// when eligible, and falls back transparently to `treedb_sql_query_columns`
    /// when `StatusCode::Unsupported` is returned.
    #[pyo3(signature = (sql, params = None))]
    fn execute_arrow(
        &self,
        py: Python<'_>,
        sql: String,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<ArrowStream> {
        let mut decoded_params = Vec::new();
        if let Some(seq) = params {
            if seq.is_instance_of::<pyo3::types::PyString>()
                || seq.is_instance_of::<PyBytes>()
                || seq.is_instance_of::<pyo3::types::PyDict>()
            {
                return Err(InvalidArgumentError::new_err(
                    "SQL params must be a positional sequence (e.g. list or tuple), not str/bytes/dict",
                ));
            }
            for item in seq.try_iter()? {
                decoded_params.push(py_to_sql_param(&item?)?);
            }
        }
        let inner = Arc::clone(&self.inner);
        let stream = py.allow_threads(move || {
            let guard = inner
                .lock()
                .map_err(|_| TreeDBError::new_err("database mutex poisoned"))?;
            let db = guard
                .as_ref()
                .ok_or_else(|| ClosedError::new_err("database is closed"))?;
            match db.query_arrow_stream(&sql, &decoded_params) {
                Ok(s) => Ok(s),
                Err(err) if err.code == StatusCode::Unsupported => db
                    .query_columns(&sql, &decoded_params)
                    .and_then(ArrowArrayStream::from_column_batch)
                    .map_err(map_err),
                Err(err) => Err(map_err(err)),
            }
        })?;
        Ok(ArrowStream {
            inner: Mutex::new(Some(stream)),
        })
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let inner = Arc::clone(&self.inner);
        py.allow_threads(move || {
            let mut guard = inner
                .lock()
                .map_err(|_| TreeDBError::new_err("database mutex poisoned"))?;
            if let Some(db) = guard.take() {
                db.close().map_err(map_err)?;
            }
            Ok(())
        })
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type = None, _exc_val = None, _tb = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<PyObject>,
        _exc_val: Option<PyObject>,
        _tb: Option<PyObject>,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }
}

#[pyfunction]
#[pyo3(signature = (path, profile = "command_wal_durable", sizing = "embedded", read_only = false, allow_copy_from_file = false, copy_from_roots = None))]
fn open(
    py: Python<'_>,
    path: String,
    profile: &str,
    sizing: &str,
    read_only: bool,
    allow_copy_from_file: bool,
    copy_from_roots: Option<Vec<String>>,
) -> PyResult<Database> {
    let opts = OpenOptions::new(path)
        .profile(parse_profile(profile)?)
        .sizing(parse_sizing(sizing)?)
        .read_only(read_only)
        .allow_copy_from_file(allow_copy_from_file)
        .copy_from_roots(
            copy_from_roots
                .unwrap_or_default()
                .into_iter()
                .map(PathBuf::from)
                .collect(),
        );
    let db = py
        .allow_threads(move || RustDB::open_with_options(opts))
        .map_err(map_err)?;
    Ok(Database {
        inner: Arc::new(Mutex::new(Some(db))),
    })
}

#[pyfunction]
fn engine_version() -> &'static str {
    treedb_embedded::engine_version()
}

#[pymodule]
fn _treedb(py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(open, m)?)?;
    m.add_function(wrap_pyfunction!(engine_version, m)?)?;
    m.add_class::<Database>()?;
    m.add_class::<WriteBatch>()?;
    m.add_class::<Snapshot>()?;
    m.add_class::<Collection>()?;
    m.add_class::<QueryResult>()?;
    m.add_class::<ArrowStream>()?;
    m.add("TreeDBError", py.get_type::<TreeDBError>())?;
    m.add("InvalidArgumentError", py.get_type::<InvalidArgumentError>())?;
    m.add("ClosedError", py.get_type::<ClosedError>())?;
    m.add("LockedError", py.get_type::<LockedError>())?;
    m.add("UnsupportedError", py.get_type::<UnsupportedError>())?;
    m.add("TreeDBIOError", py.get_type::<TreeDBIOError>())?;
    m.add("ConflictError", py.get_type::<ConflictError>())?;
    m.add("SQLError", py.get_type::<SQLError>())?;
    Ok(())
}
