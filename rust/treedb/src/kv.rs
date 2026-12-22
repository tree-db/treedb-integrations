use std::marker::PhantomData;
use std::ptr;

use crate::db::Database;
use crate::error::{Result, StatusCode};
use crate::ffi::{bytes_ptr_len, check_status, opt_bytes_ptr_len, OwnedBytes, OwnedCString};
use treedb_sys::*;

impl Database {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (kp, kl) = bytes_ptr_len(key);
        let mut vp = ptr::null_mut();
        let mut vl = 0usize;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_kv_get(self.handle, kp, kl, &mut vp, &mut vl, &mut err) };
        let guard = OwnedBytes::from_raw(vp, vl);
        if rc == TREEDB_ERR_NOT_FOUND {
            let _ = OwnedCString::from_raw(err);
            return Ok(None);
        }
        check_status(rc, err)?;
        Ok(Some(guard.into_vec()))
    }

    pub fn has(&self, key: &[u8]) -> Result<bool> {
        let (kp, kl) = bytes_ptr_len(key);
        let mut exists = 0u8;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_kv_has(self.handle, kp, kl, &mut exists, &mut err) };
        check_status(rc, err)?;
        Ok(exists != 0)
    }

    pub fn set(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let (kp, kl) = bytes_ptr_len(key);
        let (vp, vl) = bytes_ptr_len(value);
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_kv_set(self.handle, kp, kl, vp, vl, &mut err) };
        check_status(rc, err)
    }

    pub fn set_sync(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let (kp, kl) = bytes_ptr_len(key);
        let (vp, vl) = bytes_ptr_len(value);
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_kv_set_sync(self.handle, kp, kl, vp, vl, &mut err) };
        check_status(rc, err)
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let (kp, kl) = bytes_ptr_len(key);
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_kv_delete(self.handle, kp, kl, &mut err) };
        check_status(rc, err)
    }

    pub fn delete_sync(&self, key: &[u8]) -> Result<()> {
        let (kp, kl) = bytes_ptr_len(key);
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_kv_delete_sync(self.handle, kp, kl, &mut err) };
        check_status(rc, err)
    }

    pub fn batch(&self) -> Result<Batch<'_>> {
        let mut handle = 0u64;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_batch_new(self.handle, &mut handle, &mut err) };
        check_status(rc, err)?;
        Ok(Batch {
            handle,
            _db: PhantomData,
        })
    }

    pub fn iter(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Iter<'_>> {
        self.iter_impl(start, end, false)
    }

    pub fn reverse_iter(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Iter<'_>> {
        self.iter_impl(start, end, true)
    }

    fn iter_impl(&self, start: Option<&[u8]>, end: Option<&[u8]>, reverse: bool) -> Result<Iter<'_>> {
        let (sp, sl) = opt_bytes_ptr_len(start);
        let (ep, el) = opt_bytes_ptr_len(end);
        let mut handle = 0u64;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_iter_new(
                self.handle,
                sp,
                sl,
                ep,
                el,
                u8::from(reverse),
                &mut handle,
                &mut err,
            )
        };
        check_status(rc, err)?;
        Ok(Iter {
            handle,
            started: false,
            done: false,
            _owner: PhantomData,
        })
    }

    pub fn snapshot(&self) -> Result<Snapshot<'_>> {
        let mut handle = 0u64;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_snapshot_acquire(self.handle, &mut handle, &mut err) };
        check_status(rc, err)?;
        Ok(Snapshot {
            handle,
            _db: PhantomData,
        })
    }

    /// Acquires a point-in-time snapshot not tied to a Rust borrow lifetime.
    /// Closing or dropping the parent `Database` invalidates this snapshot.
    pub fn snapshot_owned(&self) -> Result<OwnedSnapshot> {
        let mut handle = 0u64;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_snapshot_acquire(self.handle, &mut handle, &mut err) };
        check_status(rc, err)?;
        Ok(OwnedSnapshot { handle })
    }
}

/// Owned snapshot handle for FFI consumers (such as Python) where the snapshot
/// object cannot hold a Rust lifetime borrow on `Database`.
pub struct OwnedSnapshot {
    handle: u64,
}

unsafe impl Send for OwnedSnapshot {}
unsafe impl Sync for OwnedSnapshot {}

impl OwnedSnapshot {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (kp, kl) = bytes_ptr_len(key);
        let mut vp = ptr::null_mut();
        let mut vl = 0usize;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_snapshot_get(self.handle, kp, kl, &mut vp, &mut vl, &mut err) };
        let guard = OwnedBytes::from_raw(vp, vl);
        if rc == TREEDB_ERR_NOT_FOUND {
            let _ = OwnedCString::from_raw(err);
            return Ok(None);
        }
        check_status(rc, err)?;
        Ok(Some(guard.into_vec()))
    }

    pub fn close(mut self) -> Result<()> {
        let h = self.handle;
        self.handle = 0;
        if h == 0 {
            return Ok(());
        }
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_snapshot_close(h, &mut err) };
        check_status(rc, err)
    }
}

impl Drop for OwnedSnapshot {
    fn drop(&mut self) {
        if self.handle != 0 {
            let mut err = ptr::null_mut();
            let _ = unsafe { treedb_snapshot_close(self.handle, &mut err) };
            let _ = OwnedCString::from_raw(err);
            self.handle = 0;
        }
    }
}

pub struct Batch<'db> {
    handle: u64,
    _db: PhantomData<&'db Database>,
}

impl<'db> Batch<'db> {
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let (kp, kl) = bytes_ptr_len(key);
        let (vp, vl) = bytes_ptr_len(value);
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_batch_set(self.handle, kp, kl, vp, vl, &mut err) };
        check_status(rc, err)
    }

    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        let (kp, kl) = bytes_ptr_len(key);
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_batch_delete(self.handle, kp, kl, &mut err) };
        check_status(rc, err)
    }

    pub fn write(self) -> Result<()> {
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_batch_write(self.handle, &mut err) };
        check_status(rc, err)
    }

    pub fn write_sync(self) -> Result<()> {
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_batch_write_sync(self.handle, &mut err) };
        check_status(rc, err)
    }
}

impl<'db> Drop for Batch<'db> {
    fn drop(&mut self) {
        if self.handle != 0 {
            let mut err = ptr::null_mut();
            let _ = unsafe { treedb_batch_close(self.handle, &mut err) };
            let _ = OwnedCString::from_raw(err);
            self.handle = 0;
        }
    }
}

pub struct Snapshot<'db> {
    handle: u64,
    _db: PhantomData<&'db Database>,
}

impl<'db> Snapshot<'db> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let (kp, kl) = bytes_ptr_len(key);
        let mut vp = ptr::null_mut();
        let mut vl = 0usize;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_snapshot_get(self.handle, kp, kl, &mut vp, &mut vl, &mut err) };
        let guard = OwnedBytes::from_raw(vp, vl);
        if rc == TREEDB_ERR_NOT_FOUND {
            let _ = OwnedCString::from_raw(err);
            return Ok(None);
        }
        check_status(rc, err)?;
        Ok(Some(guard.into_vec()))
    }

    pub fn iter(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Iter<'_>> {
        self.iter_impl(start, end, false)
    }

    pub fn reverse_iter(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<Iter<'_>> {
        self.iter_impl(start, end, true)
    }

    fn iter_impl(&self, start: Option<&[u8]>, end: Option<&[u8]>, reverse: bool) -> Result<Iter<'_>> {
        let (sp, sl) = opt_bytes_ptr_len(start);
        let (ep, el) = opt_bytes_ptr_len(end);
        let mut handle = 0u64;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            treedb_snapshot_iter_new(
                self.handle,
                sp,
                sl,
                ep,
                el,
                u8::from(reverse),
                &mut handle,
                &mut err,
            )
        };
        check_status(rc, err)?;
        Ok(Iter {
            handle,
            started: false,
            done: false,
            _owner: PhantomData,
        })
    }

    pub fn close(mut self) -> Result<()> {
        let h = self.handle;
        self.handle = 0;
        if h == 0 {
            return Ok(());
        }
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_snapshot_close(h, &mut err) };
        check_status(rc, err)
    }
}

impl<'db> Drop for Snapshot<'db> {
    fn drop(&mut self) {
        if self.handle != 0 {
            let mut err = ptr::null_mut();
            let _ = unsafe { treedb_snapshot_close(self.handle, &mut err) };
            let _ = OwnedCString::from_raw(err);
            self.handle = 0;
        }
    }
}

pub struct Iter<'a> {
    handle: u64,
    started: bool,
    done: bool,
    _owner: PhantomData<&'a ()>,
}

impl<'a> Iterator for Iter<'a> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        if self.started {
            let mut err = ptr::null_mut();
            let rc = unsafe { treedb_iter_next(self.handle, &mut err) };
            if let Err(e) = check_status(rc, err) {
                self.done = true;
                return Some(Err(e));
            }
        } else {
            self.started = true;
        }

        let mut valid = 0u8;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_iter_valid(self.handle, &mut valid, &mut err) };
        if let Err(e) = check_status(rc, err) {
            self.done = true;
            return Some(Err(e));
        }
        if valid == 0 {
            self.done = true;
            let mut ierr = ptr::null_mut();
            let irc = unsafe { treedb_iter_error(self.handle, &mut ierr) };
            if let Err(e) = check_status(irc, ierr) {
                return Some(Err(e));
            }
            return None;
        }

        let mut kp = ptr::null_mut();
        let mut kl = 0usize;
        let mut kerr = ptr::null_mut();
        let krc = unsafe { treedb_iter_key(self.handle, &mut kp, &mut kl, &mut kerr) };
        let kguard = OwnedBytes::from_raw(kp, kl);
        if let Err(e) = check_status(krc, kerr) {
            self.done = true;
            return Some(Err(e));
        }

        let mut vp = ptr::null_mut();
        let mut vl = 0usize;
        let mut verr = ptr::null_mut();
        let vrc = unsafe { treedb_iter_value(self.handle, &mut vp, &mut vl, &mut verr) };
        let vguard = OwnedBytes::from_raw(vp, vl);
        if let Err(e) = check_status(vrc, verr) {
            self.done = true;
            return Some(Err(e));
        }

        Some(Ok((kguard.into_vec(), vguard.into_vec())))
    }
}

impl<'a> Drop for Iter<'a> {
    fn drop(&mut self) {
        if self.handle != 0 {
            let mut err = ptr::null_mut();
            let _ = unsafe { treedb_iter_close(self.handle, &mut err) };
            let _ = OwnedCString::from_raw(err);
            self.handle = 0;
        }
    }
}

// Keep StatusCode import used even if warnings tighten.
#[allow(dead_code)]
fn _status_code_marker(_: StatusCode) {}
