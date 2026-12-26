use std::ffi::{c_void, CStr, CString};
use std::os::raw::{c_char, c_int};
use std::ptr;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::db::Database;
use crate::error::{Error, Result, StatusCode};
use crate::ffi::{check_status, to_cstring, OwnedBytes, OwnedCString};
use treedb_sys::*;

#[derive(Debug, Clone)]
pub enum SqlParam {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Bytes(Vec<u8>),
    VecF32(Vec<f32>),
}

#[derive(Serialize)]
#[serde(tag = "t", content = "v", rename_all = "snake_case")]
enum SqlParamWire<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    String(&'a str),
    Bytes(String),
    VecF32(&'a [f32]),
}

fn encode_params(params: &[SqlParam]) -> Result<String> {
    if params.is_empty() {
        return Ok("[]".to_string());
    }
    let wire: Vec<SqlParamWire<'_>> = params
        .iter()
        .map(|p| match p {
            SqlParam::Null => SqlParamWire::Null,
            SqlParam::Bool(v) => SqlParamWire::Bool(*v),
            SqlParam::Int64(v) => SqlParamWire::Int64(*v),
            SqlParam::Float64(v) => SqlParamWire::Float64(*v),
            SqlParam::String(s) => SqlParamWire::String(s.as_str()),
            SqlParam::Bytes(b) => SqlParamWire::Bytes(BASE64.encode(b)),
            SqlParam::VecF32(v) => SqlParamWire::VecF32(v.as_slice()),
        })
        .collect();
    serde_json::to_string(&wire).map_err(|e| Error::invalid_arg(e.to_string()))
}

#[derive(Debug, Clone, Deserialize)]
pub struct ExecResult {
    pub rows_affected: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SqlColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub col_type: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    String(String),
    Bytes(Vec<u8>),
}

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub columns: Vec<SqlColumn>,
    pub rows: Vec<Vec<SqlValue>>,
}

/// Typed binary column payload decoded from `TDBC` v1 (`treedb_sql_query_columns`).
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnData {
    Int64(Vec<i64>),
    Uint64(Vec<u64>),
    Float64(Vec<f64>),
    Bool(Vec<bool>),
    Utf8 { offsets: Vec<u32>, data: Vec<u8> },
    Bytes { offsets: Vec<u32>, data: Vec<u8> },
}

#[derive(Debug, Clone)]
pub struct ColumnBuffer {
    pub name: String,
    pub col_type: String,
    /// Optional null bitmap, LSB-first (`1 = NULL, 0 = valid`), length `ceil(num_rows / 8)`.
    pub null_bitmap: Option<Vec<u8>>,
    pub data: ColumnData,
}

#[derive(Debug, Clone)]
pub struct ColumnBatch {
    pub num_rows: usize,
    pub columns: Vec<ColumnBuffer>,
}

const COL_MAGIC: &[u8; 4] = b"TDBC";
const COL_FORMAT_VERSION: u32 = 1;
const COL_KIND_INT64: u8 = 1;
const COL_KIND_FLOAT64: u8 = 2;
const COL_KIND_BOOL: u8 = 3;
const COL_KIND_UTF8: u8 = 4;
const COL_KIND_BYTES: u8 = 5;
const COL_KIND_UINT64: u8 = 6;

fn read_u32_le(buf: &[u8], pos: &mut usize) -> Result<u32> {
    let end = pos
        .checked_add(4)
        .filter(|&e| e <= buf.len())
        .ok_or_else(|| Error::invalid_arg("truncated TDBC header/field"))?;
    let val = u32::from_le_bytes(buf[*pos..end].try_into().unwrap());
    *pos = end;
    Ok(val)
}

fn read_bytes<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(len)
        .filter(|&e| e <= buf.len())
        .ok_or_else(|| Error::invalid_arg("truncated TDBC payload"))?;
    let slice = &buf[*pos..end];
    *pos = end;
    Ok(slice)
}

fn decode_column_batch(buf: &[u8]) -> Result<ColumnBatch> {
    let mut pos = 0usize;
    let magic = read_bytes(buf, &mut pos, 4)?;
    if magic != COL_MAGIC {
        return Err(Error::invalid_arg("invalid TDBC magic header"));
    }
    let version = read_u32_le(buf, &mut pos)?;
    if version != COL_FORMAT_VERSION {
        return Err(Error::invalid_arg(format!(
            "unsupported TDBC version {version}, expected {COL_FORMAT_VERSION}"
        )));
    }
    let num_cols = read_u32_le(buf, &mut pos)? as usize;
    let num_rows = read_u32_le(buf, &mut pos)? as usize;
    let bitmap_len = num_rows.div_ceil(8);

    let mut columns = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let name_len = read_u32_le(buf, &mut pos)? as usize;
        let name = std::str::from_utf8(read_bytes(buf, &mut pos, name_len)?)
            .map_err(|e| Error::invalid_arg(format!("invalid UTF-8 column name: {e}")))?
            .to_string();
        let type_len = read_u32_le(buf, &mut pos)? as usize;
        let col_type = std::str::from_utf8(read_bytes(buf, &mut pos, type_len)?)
            .map_err(|e| Error::invalid_arg(format!("invalid UTF-8 column type: {e}")))?
            .to_string();

        let meta = read_bytes(buf, &mut pos, 2)?;
        let kind = meta[0];
        let has_nulls = meta[1];
        let null_bitmap = match has_nulls {
            0 => None,
            1 => Some(read_bytes(buf, &mut pos, bitmap_len)?.to_vec()),
            other => {
                return Err(Error::invalid_arg(format!(
                    "invalid TDBC has_nulls flag {other}"
                )))
            }
        };

        let data = match kind {
            COL_KIND_INT64 => {
                let raw = read_bytes(
                    buf,
                    &mut pos,
                    num_rows
                        .checked_mul(8)
                        .ok_or_else(|| Error::invalid_arg("TDBC int64 size overflow"))?,
                )?;
                let mut vals = Vec::with_capacity(num_rows);
                for chunk in raw.chunks_exact(8) {
                    vals.push(i64::from_le_bytes(chunk.try_into().unwrap()));
                }
                ColumnData::Int64(vals)
            }
            COL_KIND_UINT64 => {
                let raw = read_bytes(
                    buf,
                    &mut pos,
                    num_rows
                        .checked_mul(8)
                        .ok_or_else(|| Error::invalid_arg("TDBC uint64 size overflow"))?,
                )?;
                let mut vals = Vec::with_capacity(num_rows);
                for chunk in raw.chunks_exact(8) {
                    vals.push(u64::from_le_bytes(chunk.try_into().unwrap()));
                }
                ColumnData::Uint64(vals)
            }
            COL_KIND_FLOAT64 => {
                let raw = read_bytes(
                    buf,
                    &mut pos,
                    num_rows
                        .checked_mul(8)
                        .ok_or_else(|| Error::invalid_arg("TDBC float64 size overflow"))?,
                )?;
                let mut vals = Vec::with_capacity(num_rows);
                for chunk in raw.chunks_exact(8) {
                    vals.push(f64::from_le_bytes(chunk.try_into().unwrap()));
                }
                ColumnData::Float64(vals)
            }
            COL_KIND_BOOL => {
                let raw = read_bytes(buf, &mut pos, num_rows)?;
                let vals = raw.iter().map(|&b| b != 0).collect();
                ColumnData::Bool(vals)
            }
            COL_KIND_UTF8 | COL_KIND_BYTES => {
                let off_len = num_rows
                    .checked_add(1)
                    .and_then(|n| n.checked_mul(4))
                    .ok_or_else(|| Error::invalid_arg("TDBC offset size overflow"))?;
                let raw_off = read_bytes(buf, &mut pos, off_len)?;
                let mut offsets = Vec::with_capacity(num_rows + 1);
                for chunk in raw_off.chunks_exact(4) {
                    offsets.push(u32::from_le_bytes(chunk.try_into().unwrap()));
                }
                let payload_len = *offsets.last().unwrap_or(&0) as usize;
                let payload = read_bytes(buf, &mut pos, payload_len)?.to_vec();
                if kind == COL_KIND_UTF8 {
                    ColumnData::Utf8 {
                        offsets,
                        data: payload,
                    }
                } else {
                    ColumnData::Bytes {
                        offsets,
                        data: payload,
                    }
                }
            }
            other => {
                return Err(Error::invalid_arg(format!(
                    "unsupported TDBC column kind {other}"
                )))
            }
        };

        columns.push(ColumnBuffer {
            name,
            col_type,
            null_bitmap,
            data,
        });
    }

    Ok(ColumnBatch { num_rows, columns })
}

#[derive(Deserialize)]
struct QueryResultWire {
    columns: Vec<SqlColumn>,
    rows: Vec<Vec<Value>>,
}

fn is_float_sql_type(col_type: &str) -> bool {
    let t = col_type.to_ascii_uppercase();
    t.contains("DOUBLE")
        || t.contains("FLOAT")
        || t.contains("REAL")
        || t.contains("DECIMAL")
        || t.contains("NUMERIC")
}

fn decode_value(v: Value, col_type: &str) -> Result<SqlValue> {
    match v {
        Value::Null => Ok(SqlValue::Null),
        Value::Bool(b) => Ok(SqlValue::Bool(b)),
        Value::Number(n) => {
            if is_float_sql_type(col_type) {
                if let Some(f) = n.as_f64() {
                    return Ok(SqlValue::Float64(f));
                }
            }
            if let Some(i) = n.as_i64() {
                Ok(SqlValue::Int64(i))
            } else if let Some(f) = n.as_f64() {
                Ok(SqlValue::Float64(f))
            } else {
                Err(Error::invalid_arg(format!("unsupported JSON number {n}")))
            }
        }
        Value::String(s) => Ok(SqlValue::String(s)),
        Value::Object(map) => {
            match map.get("t").and_then(Value::as_str) {
                Some("bytes") => {
                    if let Some(enc) = map.get("v").and_then(Value::as_str) {
                        let bytes = BASE64
                            .decode(enc)
                            .map_err(|e| Error::invalid_arg(format!("invalid base64 cell: {e}")))?;
                        return Ok(SqlValue::Bytes(bytes));
                    }
                }
                Some("float") => {
                    if let Some(tag) = map.get("v").and_then(Value::as_str) {
                        let f = match tag {
                            "NaN" => f64::NAN,
                            "Inf" => f64::INFINITY,
                            "-Inf" => f64::NEG_INFINITY,
                            other => {
                                return Err(Error::invalid_arg(format!(
                                    "unsupported tagged float value {other:?}"
                                )))
                            }
                        };
                        return Ok(SqlValue::Float64(f));
                    }
                }
                _ => {}
            }
            Ok(SqlValue::String(Value::Object(map).to_string()))
        }
        other => Ok(SqlValue::String(other.to_string())),
    }
}

impl Database {
    pub fn execute(&self, sql: &str, params: &[SqlParam]) -> Result<ExecResult> {
        let c_sql = to_cstring(sql)?;
        let params_json = encode_params(params)?;
        let c_params = to_cstring(&params_json)?;
        let mut out = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_sql_exec_json(
                self.handle,
                c_sql.as_ptr(),
                c_params.as_ptr(),
                &mut out,
                &mut err,
            )
        };
        let guard = OwnedCString::from_raw(out);
        check_status(rc, err)?;
        serde_json::from_str(&guard.into_string()).map_err(|e| Error::invalid_arg(e.to_string()))
    }

    pub fn query(&self, sql: &str, params: &[SqlParam]) -> Result<QueryResult> {
        let c_sql = to_cstring(sql)?;
        let params_json = encode_params(params)?;
        let c_params = to_cstring(&params_json)?;
        let mut out = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_sql_query_json(
                self.handle,
                c_sql.as_ptr(),
                c_params.as_ptr(),
                &mut out,
                &mut err,
            )
        };
        let guard = OwnedCString::from_raw(out);
        check_status(rc, err)?;
        let wire: QueryResultWire = serde_json::from_str(&guard.into_string())
            .map_err(|e| Error::invalid_arg(e.to_string()))?;
        let mut rows = Vec::with_capacity(wire.rows.len());
        for r in wire.rows {
            let mut decoded = Vec::with_capacity(r.len());
            for (idx, cell) in r.into_iter().enumerate() {
                let col_type = wire
                    .columns
                    .get(idx)
                    .map(|c| c.col_type.as_str())
                    .unwrap_or("");
                decoded.push(decode_value(cell, col_type)?);
            }
            rows.push(decoded);
        }
        Ok(QueryResult {
            columns: wire.columns,
            rows,
        })
    }

    /// Execute a SQL query using the zero-JSON binary columnar (`TDBC` v1) path.
    /// Returns `StatusCode::Unsupported` for rare mixed-type columns so callers
    /// can fall back cleanly to [`Database::query`].
    pub fn query_columns(&self, sql: &str, params: &[SqlParam]) -> Result<ColumnBatch> {
        let c_sql = to_cstring(sql)?;
        let params_json = encode_params(params)?;
        let c_params = to_cstring(&params_json)?;
        let mut out_buf = ptr::null_mut();
        let mut out_len = 0usize;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_sql_query_columns(
                self.handle,
                c_sql.as_ptr(),
                c_params.as_ptr(),
                &mut out_buf,
                &mut out_len,
                &mut err,
            )
        };
        let guard = OwnedBytes::from_raw(out_buf, out_len);
        check_status(rc, err)?;
        let raw = guard.into_vec();
        decode_column_batch(&raw)
    }

    /// Execute a SQL query using the zero-copy Arrow C Data Interface
    /// (`ArrowArrayStream`) backed by `sql.QueryColumnBatches`.
    /// Returns `StatusCode::Unsupported` when the query is ineligible for
    /// direct column batch streaming (no partial batches emitted), allowing
    /// callers to fall back to [`Database::query_columns`] or [`Database::query`].
    pub fn query_arrow_stream(&self, sql: &str, params: &[SqlParam]) -> Result<ArrowArrayStream> {
        let c_sql = to_cstring(sql)?;
        let params_json = encode_params(params)?;
        let c_params = to_cstring(&params_json)?;
        let mut raw = treedb_sys::ArrowArrayStream::default();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_sql_query_arrow_stream(
                self.handle,
                c_sql.as_ptr(),
                c_params.as_ptr(),
                &mut raw,
                &mut err,
            )
        };
        check_status(rc, err)?;
        Ok(ArrowArrayStream { raw })
    }
}

/// Safe RAII wrapper around a C ABI [`treedb_sys::ArrowSchema`].
///
/// Dropping this value invokes `schema.release(&mut schema)` idempotently if it
/// has not already been released or transferred via [`OwnedArrowSchema::into_raw`].
pub struct OwnedArrowSchema {
    raw: treedb_sys::ArrowSchema,
}

// SAFETY: ArrowSchema buffers and private_data are self-contained and freed via
// the schema's release callback on drop.
unsafe impl Send for OwnedArrowSchema {}

impl OwnedArrowSchema {
    /// Returns `true` if the schema has not been released or moved out.
    pub fn is_valid(&self) -> bool {
        self.raw.release.is_some()
    }

    /// Borrows the underlying C ABI [`treedb_sys::ArrowSchema`].
    pub fn as_raw(&self) -> &treedb_sys::ArrowSchema {
        &self.raw
    }

    /// Consumes this wrapper and returns the raw C struct without calling `release`.
    /// The caller becomes responsible for invoking `raw.release` when done.
    pub fn into_raw(mut self) -> treedb_sys::ArrowSchema {
        std::mem::take(&mut self.raw)
    }

    /// Explicitly releases the underlying schema idempotently.
    pub fn release(&mut self) {
        if let Some(rel) = self.raw.release {
            unsafe { rel(&mut self.raw) };
        }
        self.raw = treedb_sys::ArrowSchema::default();
    }
}

impl Drop for OwnedArrowSchema {
    fn drop(&mut self) {
        self.release();
    }
}

/// Safe RAII wrapper around a C ABI [`treedb_sys::ArrowArray`].
///
/// Dropping this value invokes `array.release(&mut array)` idempotently if it
/// has not already been released or transferred via [`OwnedArrowArray::into_raw`].
pub struct OwnedArrowArray {
    raw: treedb_sys::ArrowArray,
}

// SAFETY: ArrowArray buffers and private_data are self-contained and freed via
// the array's release callback on drop.
unsafe impl Send for OwnedArrowArray {}

impl OwnedArrowArray {
    /// Returns `true` if the array has not been released or moved out.
    pub fn is_valid(&self) -> bool {
        self.raw.release.is_some()
    }

    /// Borrows the underlying C ABI [`treedb_sys::ArrowArray`].
    pub fn as_raw(&self) -> &treedb_sys::ArrowArray {
        &self.raw
    }

    /// Consumes this wrapper and returns the raw C struct without calling `release`.
    /// The caller becomes responsible for invoking `raw.release` when done.
    pub fn into_raw(mut self) -> treedb_sys::ArrowArray {
        std::mem::take(&mut self.raw)
    }

    /// Explicitly releases the underlying array idempotently.
    pub fn release(&mut self) {
        if let Some(rel) = self.raw.release {
            unsafe { rel(&mut self.raw) };
        }
        self.raw = treedb_sys::ArrowArray::default();
    }
}

impl Drop for OwnedArrowArray {
    fn drop(&mut self) {
        self.release();
    }
}

/// Safe RAII wrapper around a C ABI [`treedb_sys::ArrowArrayStream`].
///
/// Dropping this value calls `stream.release(&mut stream)` idempotently if it
/// has not already been released or transferred via [`ArrowArrayStream::into_raw`].
pub struct ArrowArrayStream {
    raw: treedb_sys::ArrowArrayStream,
}

// SAFETY: The producer implementation in Go protects mutable stream state with
// a mutex and synchronizes buffer lifetimes strictly across release callbacks.
unsafe impl Send for ArrowArrayStream {}

impl ArrowArrayStream {
    /// Returns `true` if the stream has not been released or moved out.
    pub fn is_valid(&self) -> bool {
        self.raw.release.is_some()
    }

    /// Consumes this wrapper and returns the raw C struct without calling `release`.
    /// The caller becomes responsible for invoking `raw.release` when done.
    pub fn into_raw(mut self) -> treedb_sys::ArrowArrayStream {
        std::mem::take(&mut self.raw)
    }

    /// Calls `get_schema` on the underlying stream, returning an RAII-owned schema.
    pub fn get_schema(&mut self) -> Result<OwnedArrowSchema> {
        let f = self
            .raw
            .get_schema
            .ok_or_else(|| Error::new(StatusCode::Closed, "arrow stream is released"))?;
        let mut schema = treedb_sys::ArrowSchema::default();
        let rc = unsafe { f(&mut self.raw, &mut schema) };
        if rc != 0 {
            return Err(Error::new(
                StatusCode::Io,
                self.last_error()
                    .unwrap_or_else(|| format!("arrow stream get_schema failed (errno={rc})")),
            ));
        }
        Ok(OwnedArrowSchema { raw: schema })
    }

    /// Calls `get_next` on the underlying stream, returning an RAII-owned array
    /// batch or `Ok(None)` at end of stream.
    pub fn get_next(&mut self) -> Result<Option<OwnedArrowArray>> {
        let f = self
            .raw
            .get_next
            .ok_or_else(|| Error::new(StatusCode::Closed, "arrow stream is released"))?;
        let mut array = treedb_sys::ArrowArray::default();
        let rc = unsafe { f(&mut self.raw, &mut array) };
        if rc != 0 {
            return Err(Error::new(
                StatusCode::Io,
                self.last_error()
                    .unwrap_or_else(|| format!("arrow stream get_next failed (errno={rc})")),
            ));
        }
        if array.release.is_none() {
            Ok(None)
        } else {
            Ok(Some(OwnedArrowArray { raw: array }))
        }
    }

    /// Returns the last error string reported by the underlying stream, if any.
    pub fn last_error(&mut self) -> Option<String> {
        let f = self.raw.get_last_error?;
        let p = unsafe { f(&mut self.raw) };
        if p.is_null() {
            None
        } else {
            Some(unsafe { CStr::from_ptr(p).to_string_lossy().into_owned() })
        }
    }

    /// Explicitly releases the underlying stream idempotently.
    pub fn release(&mut self) {
        if let Some(rel) = self.raw.release {
            unsafe { rel(&mut self.raw) };
        }
        self.raw = treedb_sys::ArrowArrayStream::default();
    }

    /// Wraps a decoded `TDBC` v1 [`ColumnBatch`] as a single-batch
    /// `ArrowArrayStream` (used for seamless fallback when a SQL query is
    /// ineligible for direct columnar streaming).
    ///
    /// Validates all buffer lengths, validity bitmap sizes, and string/bytes
    /// offset bounds before moving `batch` into the stream without cloning its
    /// payload buffers.
    pub fn from_column_batch(batch: ColumnBatch) -> Result<Self> {
        validate_column_batch(&batch)?;
        let schema_cols = batch
            .columns
            .iter()
            .map(|c| (c.name.clone(), arrow_format_for_column_data(&c.data)))
            .collect();
        let state = Box::new(RustColumnBatchStreamState {
            batch: Some(batch),
            schema_cols,
            emitted: false,
            last_error: None,
        });
        Ok(Self {
            raw: treedb_sys::ArrowArrayStream {
                get_schema: Some(rust_batch_stream_get_schema),
                get_next: Some(rust_batch_stream_get_next),
                get_last_error: Some(rust_batch_stream_get_last_error),
                release: Some(rust_batch_stream_release),
                private_data: Box::into_raw(state) as *mut c_void,
            },
        })
    }
}

fn validate_column_batch(batch: &ColumnBatch) -> Result<()> {
    let rows = batch.num_rows;
    if i64::try_from(rows).is_err() {
        return Err(Error::new(
            StatusCode::InvalidArg,
            format!("column batch num_rows {rows} exceeds i64::MAX"),
        ));
    }
    let need_bitmap_bytes = rows.div_ceil(8);
    for (idx, col) in batch.columns.iter().enumerate() {
        if let Some(bm) = &col.null_bitmap {
            if !bm.is_empty() && bm.len() < need_bitmap_bytes {
                return Err(Error::new(
                    StatusCode::InvalidArg,
                    format!(
                        "column {idx} ({:?}) null_bitmap len {} < required {} for {} rows",
                        col.name,
                        bm.len(),
                        need_bitmap_bytes,
                        rows
                    ),
                ));
            }
        }
        match &col.data {
            ColumnData::Int64(v) if v.len() != rows => {
                return Err(Error::new(
                    StatusCode::InvalidArg,
                    format!(
                        "column {idx} ({:?}) Int64 len {} != num_rows {}",
                        col.name,
                        v.len(),
                        rows
                    ),
                ));
            }
            ColumnData::Uint64(v) if v.len() != rows => {
                return Err(Error::new(
                    StatusCode::InvalidArg,
                    format!(
                        "column {idx} ({:?}) Uint64 len {} != num_rows {}",
                        col.name,
                        v.len(),
                        rows
                    ),
                ));
            }
            ColumnData::Float64(v) if v.len() != rows => {
                return Err(Error::new(
                    StatusCode::InvalidArg,
                    format!(
                        "column {idx} ({:?}) Float64 len {} != num_rows {}",
                        col.name,
                        v.len(),
                        rows
                    ),
                ));
            }
            ColumnData::Bool(v) if v.len() != rows => {
                return Err(Error::new(
                    StatusCode::InvalidArg,
                    format!(
                        "column {idx} ({:?}) Bool len {} != num_rows {}",
                        col.name,
                        v.len(),
                        rows
                    ),
                ));
            }
            ColumnData::Utf8 { offsets, data } | ColumnData::Bytes { offsets, data } => {
                let is_utf8 = matches!(&col.data, ColumnData::Utf8 { .. });
                if rows == 0 {
                    if !offsets.is_empty() && !(offsets.len() == 1 && offsets[0] == 0) {
                        return Err(Error::new(
                            StatusCode::InvalidArg,
                            format!(
                                "column {idx} ({:?}) invalid offsets for 0-row batch (len={})",
                                col.name,
                                offsets.len()
                            ),
                        ));
                    }
                    continue;
                }
                let expected_offsets = rows.checked_add(1).ok_or_else(|| {
                    Error::new(
                        StatusCode::InvalidArg,
                        format!("column {idx} ({:?}) offset count overflow", col.name),
                    )
                })?;
                if offsets.len() != expected_offsets {
                    return Err(Error::new(
                        StatusCode::InvalidArg,
                        format!(
                            "column {idx} ({:?}) offsets len {} != num_rows + 1 ({})",
                            col.name,
                            offsets.len(),
                            expected_offsets
                        ),
                    ));
                }
                let max_data_len = i32::try_from(data.len()).map_err(|_| {
                    Error::new(
                        StatusCode::InvalidArg,
                        format!(
                            "column {idx} ({:?}) payload len {} exceeds 32-bit Arrow offset limit",
                            col.name,
                            data.len()
                        ),
                    )
                })? as u32;
                let mut prev = 0u32;
                for (oi, &off) in offsets.iter().enumerate() {
                    if off > max_data_len || (oi > 0 && off < prev) {
                        return Err(Error::new(
                            StatusCode::InvalidArg,
                            format!(
                                "column {idx} ({:?}) invalid offset[{oi}]={off} (prev={prev}, data_len={max_data_len})",
                                col.name
                            ),
                        ));
                    }
                    prev = off;
                }
                if is_utf8 {
                    for r in 0..rows {
                        let is_null = col
                            .null_bitmap
                            .as_ref()
                            .is_some_and(|bm| !bm.is_empty() && ((bm[r >> 3] >> (r & 7)) & 1 == 1));
                        if is_null {
                            continue;
                        }
                        let start = offsets[r] as usize;
                        let end = offsets[r + 1] as usize;
                        if std::str::from_utf8(&data[start..end]).is_err() {
                            return Err(Error::new(
                                StatusCode::InvalidArg,
                                format!(
                                    "column {idx} ({:?}) row {r} contains invalid UTF-8 bytes [{start}..{end}]",
                                    col.name
                                ),
                            ));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

impl Drop for ArrowArrayStream {
    fn drop(&mut self) {
        self.release();
    }
}

fn arrow_format_for_column_data(data: &ColumnData) -> &'static str {
    match data {
        ColumnData::Int64(_) => "l",
        ColumnData::Uint64(_) => "L",
        ColumnData::Float64(_) => "g",
        ColumnData::Bool(_) => "b",
        ColumnData::Utf8 { .. } => "u",
        ColumnData::Bytes { .. } => "z",
    }
}

struct RustColumnBatchStreamState {
    batch: Option<ColumnBatch>,
    schema_cols: Vec<(String, &'static str)>,
    emitted: bool,
    last_error: Option<CString>,
}

struct RustArrowSchemaPrivate {
    _format: CString,
    _name: Option<CString>,
    _children_ptrs: Vec<*mut treedb_sys::ArrowSchema>,
    _children_boxes: Vec<Box<treedb_sys::ArrowSchema>>,
}

struct RustArrowArrayPrivate {
    _buffers: Vec<*const c_void>,
    _owned_u8: Vec<Vec<u8>>,
    _owned_i64: Vec<Vec<i64>>,
    _owned_u64: Vec<Vec<u64>>,
    _owned_f64: Vec<Vec<f64>>,
    _owned_i32: Vec<Vec<i32>>,
    _children_ptrs: Vec<*mut treedb_sys::ArrowArray>,
    _children_boxes: Vec<Box<treedb_sys::ArrowArray>>,
}

unsafe extern "C" fn rust_arrow_schema_release(schema: *mut treedb_sys::ArrowSchema) {
    if schema.is_null() {
        return;
    }
    let s = &mut *schema;
    if s.release.is_none() {
        return;
    }
    s.release = None;
    if !s.private_data.is_null() {
        let priv_box = Box::from_raw(s.private_data as *mut RustArrowSchemaPrivate);
        for &child in &priv_box._children_ptrs {
            if !child.is_null() {
                if let Some(rel) = (*child).release {
                    rel(child);
                }
            }
        }
        s.private_data = ptr::null_mut();
    }
    s.format = ptr::null();
    s.name = ptr::null();
    s.children = ptr::null_mut();
    s.n_children = 0;
}

unsafe extern "C" fn rust_arrow_array_release(array: *mut treedb_sys::ArrowArray) {
    if array.is_null() {
        return;
    }
    let a = &mut *array;
    if a.release.is_none() {
        return;
    }
    a.release = None;
    if !a.private_data.is_null() {
        let priv_box = Box::from_raw(a.private_data as *mut RustArrowArrayPrivate);
        for &child in &priv_box._children_ptrs {
            if !child.is_null() {
                if let Some(rel) = (*child).release {
                    rel(child);
                }
            }
        }
        a.private_data = ptr::null_mut();
    }
    a.buffers = ptr::null_mut();
    a.children = ptr::null_mut();
    a.n_children = 0;
}

unsafe extern "C" fn rust_batch_stream_get_schema(
    stream: *mut treedb_sys::ArrowArrayStream,
    out: *mut treedb_sys::ArrowSchema,
) -> c_int {
    if stream.is_null() || out.is_null() || (*stream).private_data.is_null() {
        return libc_einval();
    }
    *out = treedb_sys::ArrowSchema::default();
    let st = &mut *((*stream).private_data as *mut RustColumnBatchStreamState);
    st.last_error = None;

    let mut children_boxes = Vec::with_capacity(st.schema_cols.len());
    let mut children_ptrs = Vec::with_capacity(st.schema_cols.len());

    for (name, fmt) in &st.schema_cols {
        let c_fmt = CString::new(*fmt).unwrap();
        let c_name = CString::new(name.as_str()).unwrap_or_else(|_| CString::new("").unwrap());
        let child_priv = Box::new(RustArrowSchemaPrivate {
            _format: c_fmt,
            _name: Some(c_name),
            _children_ptrs: Vec::new(),
            _children_boxes: Vec::new(),
        });
        let child = Box::new(treedb_sys::ArrowSchema {
            format: child_priv._format.as_ptr(),
            name: child_priv._name.as_ref().unwrap().as_ptr(),
            metadata: ptr::null(),
            flags: 2, // ARROW_FLAG_NULLABLE
            n_children: 0,
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: Some(rust_arrow_schema_release),
            private_data: Box::into_raw(child_priv) as *mut c_void,
        });
        let ptr = Box::into_raw(child);
        children_ptrs.push(ptr);
        children_boxes.push(Box::from_raw(ptr));
    }

    let root_fmt = CString::new("+s").unwrap();
    let mut root_priv = Box::new(RustArrowSchemaPrivate {
        _format: root_fmt,
        _name: None,
        _children_ptrs: children_ptrs,
        _children_boxes: children_boxes,
    });
    (*out).format = root_priv._format.as_ptr();
    (*out).name = ptr::null();
    (*out).metadata = ptr::null();
    (*out).flags = 0;
    (*out).n_children = root_priv._children_ptrs.len() as i64;
    (*out).children = if root_priv._children_ptrs.is_empty() {
        ptr::null_mut()
    } else {
        root_priv._children_ptrs.as_mut_ptr()
    };
    (*out).dictionary = ptr::null_mut();
    (*out).release = Some(rust_arrow_schema_release);
    (*out).private_data = Box::into_raw(root_priv) as *mut c_void;
    0
}

unsafe extern "C" fn rust_batch_stream_get_next(
    stream: *mut treedb_sys::ArrowArrayStream,
    out: *mut treedb_sys::ArrowArray,
) -> c_int {
    if stream.is_null() || out.is_null() || (*stream).private_data.is_null() {
        return libc_einval();
    }
    *out = treedb_sys::ArrowArray::default();
    let st = &mut *((*stream).private_data as *mut RustColumnBatchStreamState);
    st.last_error = None;
    if st.emitted {
        return 0;
    }
    st.emitted = true;
    let Some(batch) = st.batch.take() else {
        return 0;
    };
    if batch.num_rows == 0 {
        return 0;
    }

    let rows = batch.num_rows;
    let mut children_boxes = Vec::with_capacity(batch.columns.len());
    let mut children_ptrs = Vec::with_capacity(batch.columns.len());

    for col in batch.columns {
        let mut owned_u8 = Vec::new();
        let mut owned_i64 = Vec::new();
        let mut owned_u64 = Vec::new();
        let mut owned_f64 = Vec::new();
        let mut owned_i32 = Vec::new();

        // TDBC null_bitmap uses 1=NULL, 0=valid; Arrow validity bitmap uses 1=valid, 0=NULL.
        let (validity_ptr, null_count) = match col.null_bitmap {
            Some(bm) if !bm.is_empty() => {
                let valid_bm: Vec<u8> = bm.iter().map(|b| !b).collect();
                let mut nulls = 0usize;
                for r in 0..rows {
                    let is_null = (bm.get(r >> 3).copied().unwrap_or(0) >> (r & 7)) & 1 == 1;
                    if is_null {
                        nulls += 1;
                    }
                }
                let p = valid_bm.as_ptr() as *const c_void;
                owned_u8.push(valid_bm);
                (p, nulls as i64)
            }
            _ => (ptr::null(), 0),
        };

        let buffers = match col.data {
            ColumnData::Int64(v) => {
                let p = if v.is_empty() {
                    ptr::null()
                } else {
                    v.as_ptr() as *const c_void
                };
                owned_i64.push(v);
                vec![validity_ptr, p]
            }
            ColumnData::Uint64(v) => {
                let p = if v.is_empty() {
                    ptr::null()
                } else {
                    v.as_ptr() as *const c_void
                };
                owned_u64.push(v);
                vec![validity_ptr, p]
            }
            ColumnData::Float64(v) => {
                let p = if v.is_empty() {
                    ptr::null()
                } else {
                    v.as_ptr() as *const c_void
                };
                owned_f64.push(v);
                vec![validity_ptr, p]
            }
            ColumnData::Bool(v) => {
                let mut packed = vec![0u8; v.len().div_ceil(8)];
                for (i, &b) in v.iter().enumerate() {
                    if b {
                        packed[i >> 3] |= 1u8 << (i & 7);
                    }
                }
                let p = if packed.is_empty() {
                    ptr::null()
                } else {
                    packed.as_ptr() as *const c_void
                };
                owned_u8.push(packed);
                vec![validity_ptr, p]
            }
            ColumnData::Utf8 { offsets, data } | ColumnData::Bytes { offsets, data } => {
                let i32_off: Vec<i32> = offsets.into_iter().map(|o| o as i32).collect();
                let op = if i32_off.is_empty() {
                    ptr::null()
                } else {
                    i32_off.as_ptr() as *const c_void
                };
                let dp = if data.is_empty() {
                    ptr::null()
                } else {
                    data.as_ptr() as *const c_void
                };
                owned_i32.push(i32_off);
                owned_u8.push(data);
                vec![validity_ptr, op, dp]
            }
        };

        let n_buffers = buffers.len() as i64;
        let mut child_priv = Box::new(RustArrowArrayPrivate {
            _buffers: buffers,
            _owned_u8: owned_u8,
            _owned_i64: owned_i64,
            _owned_u64: owned_u64,
            _owned_f64: owned_f64,
            _owned_i32: owned_i32,
            _children_ptrs: Vec::new(),
            _children_boxes: Vec::new(),
        });
        let child = Box::new(treedb_sys::ArrowArray {
            length: rows as i64,
            null_count,
            offset: 0,
            n_buffers,
            n_children: 0,
            buffers: child_priv._buffers.as_mut_ptr(),
            children: ptr::null_mut(),
            dictionary: ptr::null_mut(),
            release: Some(rust_arrow_array_release),
            private_data: Box::into_raw(child_priv) as *mut c_void,
        });
        let ptr = Box::into_raw(child);
        children_ptrs.push(ptr);
        children_boxes.push(Box::from_raw(ptr));
    }

    let mut root_priv = Box::new(RustArrowArrayPrivate {
        _buffers: vec![ptr::null()],
        _owned_u8: Vec::new(),
        _owned_i64: Vec::new(),
        _owned_u64: Vec::new(),
        _owned_f64: Vec::new(),
        _owned_i32: Vec::new(),
        _children_ptrs: children_ptrs,
        _children_boxes: children_boxes,
    });
    (*out).length = rows as i64;
    (*out).null_count = 0;
    (*out).offset = 0;
    (*out).n_buffers = 1;
    (*out).n_children = root_priv._children_ptrs.len() as i64;
    (*out).buffers = root_priv._buffers.as_mut_ptr();
    (*out).children = if root_priv._children_ptrs.is_empty() {
        ptr::null_mut()
    } else {
        root_priv._children_ptrs.as_mut_ptr()
    };
    (*out).dictionary = ptr::null_mut();
    (*out).release = Some(rust_arrow_array_release);
    (*out).private_data = Box::into_raw(root_priv) as *mut c_void;
    0
}

unsafe extern "C" fn rust_batch_stream_get_last_error(
    stream: *mut treedb_sys::ArrowArrayStream,
) -> *const c_char {
    if stream.is_null() || (*stream).private_data.is_null() {
        return ptr::null();
    }
    let st = &*((*stream).private_data as *mut RustColumnBatchStreamState);
    st.last_error
        .as_ref()
        .map(|s| s.as_ptr())
        .unwrap_or(ptr::null())
}

unsafe extern "C" fn rust_batch_stream_release(stream: *mut treedb_sys::ArrowArrayStream) {
    if stream.is_null() {
        return;
    }
    let s = &mut *stream;
    if s.release.is_none() {
        return;
    }
    s.release = None;
    if !s.private_data.is_null() {
        drop(Box::from_raw(
            s.private_data as *mut RustColumnBatchStreamState,
        ));
        s.private_data = ptr::null_mut();
    }
}

#[inline]
fn libc_einval() -> c_int {
    22
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decodes_tdbc_v1_batch() {
        let mut buf = Vec::new();
        buf.extend_from_slice(b"TDBC");
        buf.extend_from_slice(&1u32.to_le_bytes());
        buf.extend_from_slice(&2u32.to_le_bytes()); // 2 cols
        buf.extend_from_slice(&2u32.to_le_bytes()); // 2 rows
        // col 0: id BIGINT, null row 1
        buf.extend_from_slice(&2u32.to_le_bytes());
        buf.extend_from_slice(b"id");
        buf.extend_from_slice(&6u32.to_le_bytes());
        buf.extend_from_slice(b"BIGINT");
        buf.push(COL_KIND_INT64);
        buf.push(1); // has_nulls
        buf.push(0b10); // row 1 is null
        buf.extend_from_slice(&42i64.to_le_bytes());
        buf.extend_from_slice(&0i64.to_le_bytes());
        // col 1: name TEXT, no nulls
        buf.extend_from_slice(&4u32.to_le_bytes());
        buf.extend_from_slice(b"name");
        buf.extend_from_slice(&4u32.to_le_bytes());
        buf.extend_from_slice(b"TEXT");
        buf.push(COL_KIND_UTF8);
        buf.push(0); // no nulls
        buf.extend_from_slice(&0u32.to_le_bytes());
        buf.extend_from_slice(&2u32.to_le_bytes());
        buf.extend_from_slice(&5u32.to_le_bytes());
        buf.extend_from_slice(b"hifoo");

        let batch = decode_column_batch(&buf).unwrap();
        assert_eq!(batch.num_rows, 2);
        assert_eq!(batch.columns.len(), 2);
        assert_eq!(batch.columns[0].name, "id");
        assert_eq!(batch.columns[0].null_bitmap, Some(vec![0b10]));
        assert_eq!(batch.columns[0].data, ColumnData::Int64(vec![42, 0]));
        assert_eq!(batch.columns[1].name, "name");
        assert_eq!(batch.columns[1].null_bitmap, None);
        assert_eq!(
            batch.columns[1].data,
            ColumnData::Utf8 {
                offsets: vec![0, 2, 5],
                data: b"hifoo".to_vec(),
            }
        );
    }

    #[test]
    fn decodes_tagged_non_finite_floats() {
        match decode_value(json!({"t": "float", "v": "NaN"}), "DOUBLE").unwrap() {
            SqlValue::Float64(f) => assert!(f.is_nan()),
            other => panic!("expected Float64(NaN), got {other:?}"),
        }
        match decode_value(json!({"t": "float", "v": "Inf"}), "DOUBLE").unwrap() {
            SqlValue::Float64(f) => assert!(f.is_infinite() && f.is_sign_positive()),
            other => panic!("expected Float64(Inf), got {other:?}"),
        }
        match decode_value(json!({"t": "float", "v": "-Inf"}), "DOUBLE").unwrap() {
            SqlValue::Float64(f) => assert!(f.is_infinite() && f.is_sign_negative()),
            other => panic!("expected Float64(-Inf), got {other:?}"),
        }
        assert!(decode_value(json!({"t": "float", "v": "bogus"}), "DOUBLE").is_err());

        // Integral-valued finite floats encoded as `1.0` stay Float64 even with empty column type.
        let v: Value = serde_json::from_str("1.0").unwrap();
        assert_eq!(decode_value(v, "").unwrap(), SqlValue::Float64(1.0));
        let iv: Value = serde_json::from_str("1").unwrap();
        assert_eq!(decode_value(iv, "").unwrap(), SqlValue::Int64(1));
    }

    #[test]
    fn arrow_stream_from_column_batch_and_double_release() {
        let batch = ColumnBatch {
            num_rows: 3,
            columns: vec![
                ColumnBuffer {
                    name: "id".to_string(),
                    col_type: "BIGINT".to_string(),
                    null_bitmap: Some(vec![0b010]), // row 1 null
                    data: ColumnData::Int64(vec![10, 0, 30]),
                },
                ColumnBuffer {
                    name: "flag".to_string(),
                    col_type: "BOOLEAN".to_string(),
                    null_bitmap: None,
                    data: ColumnData::Bool(vec![true, false, true]),
                },
                ColumnBuffer {
                    name: "label".to_string(),
                    col_type: "TEXT".to_string(),
                    null_bitmap: Some(vec![0b100]), // row 2 null
                    data: ColumnData::Utf8 {
                        offsets: vec![0, 2, 5, 5],
                        data: b"hifoo".to_vec(),
                    },
                },
            ],
        };

        let mut stream = ArrowArrayStream::from_column_batch(batch).unwrap();
        assert!(stream.is_valid());

        let mut schema = stream.get_schema().unwrap();
        assert!(schema.is_valid());
        assert_eq!(schema.as_raw().n_children, 3);
        unsafe {
            assert_eq!(CStr::from_ptr(schema.as_raw().format).to_str().unwrap(), "+s");
            let c0 = &**schema.as_raw().children;
            assert_eq!(CStr::from_ptr(c0.name).to_str().unwrap(), "id");
            assert_eq!(CStr::from_ptr(c0.format).to_str().unwrap(), "l");
        }
        // Double-release schema idempotency.
        schema.release();
        assert!(!schema.is_valid());
        schema.release();
        assert!(!schema.is_valid());

        let arr = stream.get_next().unwrap().expect("expected first batch");
        assert!(arr.is_valid());
        assert_eq!(arr.as_raw().length, 3);
        assert_eq!(arr.as_raw().n_children, 3);
        unsafe {
            let c0 = &**arr.as_raw().children;
            assert_eq!(c0.null_count, 1);
            let c1 = &**arr.as_raw().children.add(1);
            assert_eq!(c1.null_count, 0);
            let c2 = &**arr.as_raw().children.add(2);
            assert_eq!(c2.null_count, 1);
        }
        // Dropping `arr` releases its Arrow buffers automatically via Drop.
        drop(arr);

        // End of stream.
        assert!(stream.get_next().unwrap().is_none());
        // Double-release stream idempotency.
        stream.release();
        assert!(!stream.is_valid());
        stream.release();
        assert!(!stream.is_valid());
    }

    #[test]
    fn arrow_stream_from_column_batch_rejects_inconsistent_buffers() {
        // Short numeric vector
        let err = ArrowArrayStream::from_column_batch(ColumnBatch {
            num_rows: 3,
            columns: vec![ColumnBuffer {
                name: "x".to_string(),
                col_type: "BIGINT".to_string(),
                null_bitmap: None,
                data: ColumnData::Int64(vec![1, 2]),
            }],
        })
        .err()
        .expect("expected error for short Int64 buffer");
        assert_eq!(err.code, StatusCode::InvalidArg);

        // Short validity bitmap
        let err = ArrowArrayStream::from_column_batch(ColumnBatch {
            num_rows: 9,
            columns: vec![ColumnBuffer {
                name: "x".to_string(),
                col_type: "BIGINT".to_string(),
                null_bitmap: Some(vec![0u8; 1]),
                data: ColumnData::Int64(vec![0; 9]),
            }],
        })
        .err()
        .expect("expected error for short null bitmap");
        assert_eq!(err.code, StatusCode::InvalidArg);

        // Out-of-bounds / non-monotonic string offsets
        let err = ArrowArrayStream::from_column_batch(ColumnBatch {
            num_rows: 2,
            columns: vec![ColumnBuffer {
                name: "s".to_string(),
                col_type: "TEXT".to_string(),
                null_bitmap: None,
                data: ColumnData::Utf8 {
                    offsets: vec![0, 5, 3],
                    data: b"abcde".to_vec(),
                },
            }],
        })
        .err()
        .expect("expected error for non-monotonic offsets");
        assert_eq!(err.code, StatusCode::InvalidArg);

        // UTF-8 offset splitting a multibyte character ("é" = 0xC3 0xA9)
        let err = ArrowArrayStream::from_column_batch(ColumnBatch {
            num_rows: 2,
            columns: vec![ColumnBuffer {
                name: "s".to_string(),
                col_type: "TEXT".to_string(),
                null_bitmap: None,
                data: ColumnData::Utf8 {
                    offsets: vec![0, 1, 2],
                    data: "é".as_bytes().to_vec(),
                },
            }],
        })
        .err()
        .expect("expected error for split multibyte UTF-8");
        assert_eq!(err.code, StatusCode::InvalidArg);

        // Arbitrary non-UTF-8 bytes in ColumnData::Bytes remain allowed
        let mut bytes_stream = ArrowArrayStream::from_column_batch(ColumnBatch {
            num_rows: 1,
            columns: vec![ColumnBuffer {
                name: "raw".to_string(),
                col_type: "BYTEA".to_string(),
                null_bitmap: None,
                data: ColumnData::Bytes {
                    offsets: vec![0, 2],
                    data: vec![0xFF, 0xFE],
                },
            }],
        })
        .expect("Bytes column should accept non-UTF-8 payload");
        bytes_stream.release();
    }

    #[test]
    fn owned_arrow_schema_and_array_drop_invokes_release() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        static SCHEMA_RELEASES: AtomicUsize = AtomicUsize::new(0);
        static ARRAY_RELEASES: AtomicUsize = AtomicUsize::new(0);

        unsafe extern "C" fn schema_rel(s: *mut treedb_sys::ArrowSchema) {
            if !s.is_null() && (*s).release.is_some() {
                (*s).release = None;
                SCHEMA_RELEASES.fetch_add(1, Ordering::SeqCst);
            }
        }
        unsafe extern "C" fn array_rel(a: *mut treedb_sys::ArrowArray) {
            if !a.is_null() && (*a).release.is_some() {
                (*a).release = None;
                ARRAY_RELEASES.fetch_add(1, Ordering::SeqCst);
            }
        }

        SCHEMA_RELEASES.store(0, Ordering::SeqCst);
        ARRAY_RELEASES.store(0, Ordering::SeqCst);
        {
            let _s = OwnedArrowSchema {
                raw: treedb_sys::ArrowSchema {
                    release: Some(schema_rel),
                    ..Default::default()
                },
            };
            let _a = OwnedArrowArray {
                raw: treedb_sys::ArrowArray {
                    release: Some(array_rel),
                    ..Default::default()
                },
            };
        }
        assert_eq!(SCHEMA_RELEASES.load(Ordering::SeqCst), 1);
        assert_eq!(ARRAY_RELEASES.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn arrow_stream_release_invokes_callback_with_non_null_release_field() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        struct Probe {
            calls: AtomicUsize,
            saw_release_set: AtomicBool,
        }

        unsafe extern "C" fn probe_release(stream: *mut treedb_sys::ArrowArrayStream) {
            if stream.is_null() || (*stream).release.is_none() {
                return;
            }
            let probe = &*((*stream).private_data as *const Probe);
            probe.saw_release_set.store(true, Ordering::SeqCst);
            probe.calls.fetch_add(1, Ordering::SeqCst);
            (*stream).release = None;
            (*stream).private_data = ptr::null_mut();
        }

        let probe = Box::new(Probe {
            calls: AtomicUsize::new(0),
            saw_release_set: AtomicBool::new(false),
        });
        let probe_ptr: *const Probe = &*probe;
        let mut stream = ArrowArrayStream {
            raw: treedb_sys::ArrowArrayStream {
                release: Some(probe_release),
                private_data: probe_ptr as *mut c_void,
                ..Default::default()
            },
        };
        stream.release();
        stream.release();
        assert!(unsafe { (*probe_ptr).saw_release_set.load(Ordering::SeqCst) });
        assert_eq!(unsafe { (*probe_ptr).calls.load(Ordering::SeqCst) }, 1);
    }
}
