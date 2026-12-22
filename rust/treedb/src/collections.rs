use std::marker::PhantomData;
use std::ptr;

use serde::{Deserialize, Serialize};

use crate::db::Database;
use crate::error::{Error, Result};
use crate::ffi::{bytes_ptr_len, check_status, to_cstring, OwnedBytes, OwnedCString};
use treedb_sys::*;

#[derive(Debug, Clone, Default, Serialize)]
pub struct IngestOptions {
    pub patterns: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub parquet_columns: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_error: Option<String>,
    pub workers: i32,
    pub batch_size: i32,
    pub literal_paths: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IngestResult {
    pub files_processed: i32,
    pub rows_inserted: i64,
    pub rows_skipped: i64,
    pub bytes_read: i64,
    pub wall_duration_ns: i64,
}

impl Database {
    pub fn create_collection(&self, meta_json: &str) -> Result<String> {
        let c_meta = to_cstring(meta_json)?;
        let mut out = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_collection_create(self.handle, c_meta.as_ptr(), &mut out, &mut err) };
        let guard = OwnedCString::from_raw(out);
        check_status(rc, err)?;
        Ok(guard.into_string())
    }

    pub fn drop_collection(&self, name: &str) -> Result<bool> {
        let c_name = to_cstring(name)?;
        let mut dropped = 0u8;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_collection_drop(self.handle, c_name.as_ptr(), &mut dropped, &mut err) };
        check_status(rc, err)?;
        Ok(dropped != 0)
    }

    pub fn list_collections_json(&self) -> Result<String> {
        let mut out = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_collection_list_json(self.handle, &mut out, &mut err) };
        let guard = OwnedCString::from_raw(out);
        check_status(rc, err)?;
        Ok(guard.into_string())
    }

    pub fn collection(&self, name: &str) -> Result<Collection<'_>> {
        let c_name = to_cstring(name)?;
        let mut handle = 0u64;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_collection_open(self.handle, c_name.as_ptr(), &mut handle, &mut err) };
        check_status(rc, err)?;
        Ok(Collection {
            handle,
            _db: PhantomData,
        })
    }
}

pub struct Collection<'db> {
    handle: u64,
    _db: PhantomData<&'db Database>,
}

impl<'db> Collection<'db> {
    pub fn insert(&self, id: &[u8], doc: &[u8]) -> Result<Vec<u8>> {
        let (ip, il) = bytes_ptr_len(id);
        let (dp, dl) = bytes_ptr_len(doc);
        let mut op = ptr::null_mut();
        let mut ol = 0usize;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_collection_insert(self.handle, ip, il, dp, dl, &mut op, &mut ol, &mut err)
        };
        let guard = OwnedBytes::from_raw(op, ol);
        check_status(rc, err)?;
        Ok(guard.into_vec())
    }

    pub fn get(&self, id: &[u8]) -> Result<Option<Vec<u8>>> {
        let (ip, il) = bytes_ptr_len(id);
        let mut op = ptr::null_mut();
        let mut ol = 0usize;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_collection_get(self.handle, ip, il, &mut op, &mut ol, &mut err) };
        let guard = OwnedBytes::from_raw(op, ol);
        if rc == TREEDB_ERR_NOT_FOUND {
            let _ = OwnedCString::from_raw(err);
            return Ok(None);
        }
        check_status(rc, err)?;
        Ok(Some(guard.into_vec()))
    }

    pub fn delete(&self, id: &[u8]) -> Result<()> {
        let (ip, il) = bytes_ptr_len(id);
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_collection_delete(self.handle, ip, il, &mut err) };
        check_status(rc, err)
    }

    pub fn ingest_files(&self, opts: &IngestOptions) -> Result<IngestResult> {
        let json = serde_json::to_string(opts).map_err(|e| Error::invalid_arg(e.to_string()))?;
        let c_json = to_cstring(&json)?;
        let mut out = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_collection_ingest_files_json(self.handle, c_json.as_ptr(), &mut out, &mut err)
        };
        let guard = OwnedCString::from_raw(out);
        if rc != TREEDB_OK {
            let mut e = check_status(rc, err).unwrap_err();
            let raw = guard.into_string();
            if !raw.is_empty() {
                if let Ok(partial) = serde_json::from_str::<IngestResult>(&raw) {
                    e.partial_ingest = Some(partial);
                }
            }
            return Err(e);
        }
        check_status(rc, err)?;
        serde_json::from_str(&guard.into_string()).map_err(|e| Error::invalid_arg(e.to_string()))
    }
}

impl<'db> Drop for Collection<'db> {
    fn drop(&mut self) {
        if self.handle != 0 {
            let mut err = ptr::null_mut();
            let _ = unsafe { treedb_collection_close(self.handle, &mut err) };
            let _ = OwnedCString::from_raw(err);
            self.handle = 0;
        }
    }
}
