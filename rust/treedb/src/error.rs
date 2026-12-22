use crate::collections::IngestResult;
use std::fmt;
use treedb_sys::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusCode {
    InvalidArg,
    NotFound,
    Closed,
    Locked,
    Unsupported,
    Io,
    Conflict,
    Sql,
    Internal,
    Panic,
    Unknown(i32),
}

impl StatusCode {
    pub fn from_raw(code: i32) -> Self {
        match code {
            TREEDB_ERR_INVALID_ARG => Self::InvalidArg,
            TREEDB_ERR_NOT_FOUND => Self::NotFound,
            TREEDB_ERR_CLOSED => Self::Closed,
            TREEDB_ERR_LOCKED => Self::Locked,
            TREEDB_ERR_UNSUPPORTED => Self::Unsupported,
            TREEDB_ERR_IO => Self::Io,
            TREEDB_ERR_CONFLICT => Self::Conflict,
            TREEDB_ERR_SQL => Self::Sql,
            TREEDB_ERR_INTERNAL => Self::Internal,
            TREEDB_ERR_PANIC => Self::Panic,
            other => Self::Unknown(other),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Error {
    pub code: StatusCode,
    pub message: String,
    pub partial_ingest: Option<IngestResult>,
    pub partial_compact_json: Option<String>,
}

impl Error {
    pub fn new(code: StatusCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            partial_ingest: None,
            partial_compact_json: None,
        }
    }

    pub fn invalid_arg(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::InvalidArg, msg)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "treedb ({:?}): {}", self.code, self.message)?;
        if let Some(ref p) = self.partial_ingest {
            write!(f, " (partial ingest: {} rows inserted)", p.rows_inserted)?;
        }
        if let Some(ref pc) = self.partial_compact_json {
            write!(f, " (partial compact stats: {pc})")?;
        }
        Ok(())
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
