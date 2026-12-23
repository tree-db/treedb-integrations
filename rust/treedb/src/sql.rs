use std::ptr;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::db::Database;
use crate::error::{Error, Result};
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
}
