use std::path::{Path, PathBuf};
use std::ptr;

use serde::Serialize;

use crate::error::Result;
use crate::ffi::{check_abi_version, check_status, to_cstring, OwnedCString};
use treedb_sys::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Profile {
    #[serde(rename = "command_wal_durable")]
    CommandWalDurable,
    #[serde(rename = "command_wal_relaxed")]
    CommandWalRelaxed,
    #[serde(rename = "no_wal_fast")]
    NoWalFast,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Sizing {
    Embedded,
    Semantic,
    Columnar,
}

#[derive(Debug, Clone)]
pub struct OpenOptions {
    pub dir: PathBuf,
    pub profile: Profile,
    pub sizing: Sizing,
    pub read_only: bool,
    pub allow_copy_from_file: bool,
    pub copy_from_roots: Vec<PathBuf>,
}

impl OpenOptions {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            profile: Profile::CommandWalDurable,
            sizing: Sizing::Embedded,
            read_only: false,
            allow_copy_from_file: false,
            copy_from_roots: Vec::new(),
        }
    }

    pub fn profile(mut self, profile: Profile) -> Self {
        self.profile = profile;
        self
    }

    pub fn sizing(mut self, sizing: Sizing) -> Self {
        self.sizing = sizing;
        self
    }

    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn allow_copy_from_file(mut self, allow: bool) -> Self {
        self.allow_copy_from_file = allow;
        self
    }

    pub fn copy_from_roots(mut self, roots: Vec<PathBuf>) -> Self {
        self.copy_from_roots = roots;
        self
    }
}

#[derive(Serialize)]
struct OpenOptionsWire<'a> {
    dir: &'a str,
    profile: Profile,
    sizing: Sizing,
    read_only: bool,
    allow_copy_from_file: bool,
    copy_from_roots: Vec<String>,
}

/// Embedded TreeDB database handle (thread-safe across OS threads).
pub struct Database {
    pub(crate) handle: u64,
}

// Go `dbHandle` is synchronized via `sync.RWMutex` and underlying `treedb.DB` is goroutine-safe.
unsafe impl Send for Database {}
unsafe impl Sync for Database {}

impl Database {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_options(OpenOptions::new(dir.as_ref()))
    }

    pub fn open_with_options(opts: OpenOptions) -> Result<Self> {
        check_abi_version()?;
        let dir_str = opts.dir.to_string_lossy();
        let wire = OpenOptionsWire {
            dir: &dir_str,
            profile: opts.profile,
            sizing: opts.sizing,
            read_only: opts.read_only,
            allow_copy_from_file: opts.allow_copy_from_file,
            copy_from_roots: opts
                .copy_from_roots
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect(),
        };
        let json = serde_json::to_string(&wire)
            .map_err(|e| crate::error::Error::invalid_arg(e.to_string()))?;
        let c_json = to_cstring(&json)?;
        let mut handle: u64 = 0;
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_db_open(c_json.as_ptr(), &mut handle, &mut err) };
        check_status(rc, err)?;
        Ok(Self { handle })
    }

    pub fn checkpoint(&self) -> Result<()> {
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_db_checkpoint(self.handle, &mut err) };
        check_status(rc, err)
    }

    pub fn compact_storage(&self) -> Result<String> {
        let mut out = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_db_compact_storage(self.handle, &mut out, &mut err) };
        let guard = OwnedCString::from_raw(out);
        check_status(rc, err)?;
        Ok(guard.into_string())
    }

    pub fn stats_json(&self) -> Result<String> {
        let mut out = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_db_stats_json(self.handle, &mut out, &mut err) };
        let guard = OwnedCString::from_raw(out);
        check_status(rc, err)?;
        Ok(guard.into_string())
    }

    /// Explicitly close the database and surface any underlying close error.
    pub fn close(mut self) -> Result<()> {
        let h = self.handle;
        self.handle = 0;
        if h == 0 {
            return Ok(());
        }
        let mut err = ptr::null_mut();
        let rc = unsafe { treedb_db_close(h, &mut err) };
        check_status(rc, err)
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        if self.handle != 0 {
            let mut err = ptr::null_mut();
            let _ = unsafe { treedb_db_close(self.handle, &mut err) };
            let _ = OwnedCString::from_raw(err);
            self.handle = 0;
        }
    }
}
