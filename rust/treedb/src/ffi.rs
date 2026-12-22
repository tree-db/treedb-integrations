use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::ptr;

use crate::error::{Error, Result, StatusCode};
use treedb_sys::*;

pub(crate) struct OwnedCString(*mut c_char);

impl OwnedCString {
    pub(crate) fn from_raw(ptr: *mut c_char) -> Self {
        Self(ptr)
    }

    pub(crate) fn into_string(self) -> String {
        if self.0.is_null() {
            return String::new();
        }
        unsafe { CStr::from_ptr(self.0).to_string_lossy().into_owned() }
    }
}

impl Drop for OwnedCString {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { treedb_free_string(self.0) };
            self.0 = ptr::null_mut();
        }
    }
}

pub(crate) struct OwnedBytes {
    ptr: *mut u8,
    len: usize,
}

impl OwnedBytes {
    pub(crate) fn from_raw(ptr: *mut u8, len: usize) -> Self {
        Self { ptr, len }
    }

    pub(crate) fn into_vec(self) -> Vec<u8> {
        if self.ptr.is_null() || self.len == 0 {
            return Vec::new();
        }
        unsafe { std::slice::from_raw_parts(self.ptr, self.len).to_vec() }
    }
}

impl Drop for OwnedBytes {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            unsafe { treedb_free_bytes(self.ptr, self.len) };
            self.ptr = ptr::null_mut();
        }
    }
}

pub(crate) fn to_cstring(s: &str) -> Result<CString> {
    CString::new(s).map_err(|_| Error::invalid_arg("string contains interior NUL byte"))
}

pub(crate) fn check_status(code: i32, err_ptr: *mut c_char) -> Result<()> {
    let err_guard = OwnedCString::from_raw(err_ptr);
    if code == TREEDB_OK {
        return Ok(());
    }
    Err(Error::new(StatusCode::from_raw(code), err_guard.into_string()))
}

pub(crate) fn bytes_ptr_len(b: &[u8]) -> (*const u8, usize) {
    if b.is_empty() {
        (ptr::null(), 0)
    } else {
        (b.as_ptr(), b.len())
    }
}

pub(crate) fn opt_bytes_ptr_len(b: Option<&[u8]>) -> (*const u8, usize) {
    match b {
        Some(slice) if !slice.is_empty() => (slice.as_ptr(), slice.len()),
        _ => (ptr::null(), 0),
    }
}

pub(crate) fn check_abi_version() -> Result<()> {
    let v = unsafe { treedb_abi_version() };
    if v != 1 {
        return Err(Error::new(
            StatusCode::Unsupported,
            format!("unsupported TreeDB C ABI version {v}, expected 1"),
        ));
    }
    Ok(())
}

pub fn engine_version() -> &'static str {
    unsafe {
        let p = treedb_engine_version();
        if p.is_null() {
            ""
        } else {
            CStr::from_ptr(p).to_str().unwrap_or("")
        }
    }
}
