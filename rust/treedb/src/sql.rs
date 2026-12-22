use std::ptr;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::db::Database;
use crate::error::{Error, Result};
use crate::ffi::{check_status, to_cstring, OwnedCString};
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
