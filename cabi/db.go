package main

/*
#include <stdint.h>
#include <stdlib.h>
*/
import "C"

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	stdsql "database/sql"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	tdsql "treedb.dev/sql"
)

const (
	treedbEngineVersion             = "v0.1.25"
	defaultColumnarMaxScanDocs      = int64(1 << 40)
	defaultColumnarMaxMemoryBytes   = int64(8 << 30)
)

var engineVersionCStr = C.CString(treedbEngineVersion)

func main() {}

type openOptionsJSON struct {
	Dir               string   `json:"dir"`
	Profile           string   `json:"profile"`
	Sizing            string   `json:"sizing"`
	ReadOnly          bool     `json:"read_only"`
	AllowCopyFromFile bool     `json:"allow_copy_from_file"`
	CopyFromRoots     []string `json:"copy_from_roots"`
	MaxScanDocs       int64    `json:"max_scan_docs,omitempty"`
	MaxMemoryBytes    int64    `json:"max_memory_bytes,omitempty"`
}

var errReadOnly = errors.New("treedb: database is open read-only")

func (h *dbHandle) isReadOnly() bool {
	h.mu.RLock()
	ro := h.readOnly
	h.mu.RUnlock()
	return ro
}

func openDBFromJSON(raw string) (*dbHandle, int32, error) {
	var cfg openOptionsJSON
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, statusErrInvalidArg, fmt.Errorf("treedb: invalid open options JSON: %w", err)
	}
	dir := strings.TrimSpace(cfg.Dir)
	if dir == "" {
		return nil, statusErrInvalidArg, errors.New("treedb: open option 'dir' is required")
	}
	if cfg.MaxScanDocs < 0 {
		return nil, statusErrInvalidArg, errors.New("treedb: max_scan_docs must be >= 0")
	}
	if cfg.MaxMemoryBytes < 0 {
		return nil, statusErrInvalidArg, errors.New("treedb: max_memory_bytes must be >= 0")
	}
	if cfg.AllowCopyFromFile && len(cfg.CopyFromRoots) == 0 {
		return nil, statusErrInvalidArg, errors.New("treedb: allow_copy_from_file requires non-empty copy_from_roots")
	}
	copyFromRoots := make([]string, 0, len(cfg.CopyFromRoots))
	for _, root := range cfg.CopyFromRoots {
		if strings.TrimSpace(root) == "" {
			copyFromRoots = append(copyFromRoots, root)
			continue
		}
		absRoot, err := filepath.Abs(root)
		if err != nil {
			return nil, statusErrInvalidArg, fmt.Errorf("treedb: invalid copy_from_roots entry %q: %w", root, err)
		}
		copyFromRoots = append(copyFromRoots, absRoot)
	}

	profRaw := strings.TrimSpace(cfg.Profile)
	prof, ok := treedb.ParsePublicProfile(profRaw, treedb.ProfileCommandWALDurable)
	if !ok {
		return nil, statusErrInvalidArg, fmt.Errorf("treedb: unsupported public profile %q (expected command_wal_durable, command_wal_relaxed, or no_wal_fast)", cfg.Profile)
	}

	sizing := strings.ToLower(strings.TrimSpace(cfg.Sizing))
	if sizing == "" {
		sizing = "embedded"
	}

	var opts treedb.Options
	switch sizing {
	case "embedded":
		opts = treedb.OptionsForEmbedded(prof, dir)
		if !cfg.ReadOnly {
			opts.MemtableWorkload = treedb.MemtableWorkloadSemantic
			// Keep embedded COW memtable limits at the engine default rather than StandaloneCOWMemtableLimits (4 GiB).
			opts.COWMemtableLimits = treedb.DefaultCOWMemtableLimits()
		}
	case "semantic":
		opts = treedb.OptionsForSemantic(prof, dir)
	case "columnar":
		opts = treedb.OptionsFor(prof, dir)
		opts.ReadOnly = cfg.ReadOnly
		backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			return nil, mapGoErr(err), err
		}
		return &dbHandle{
			readOnly:          cfg.ReadOnly,
			columnar:          true,
			maxScanDocs:       cfg.MaxScanDocs,
			maxMemoryBytes:    cfg.MaxMemoryBytes,
			allowCopyFromFile: cfg.AllowCopyFromFile,
			copyFromRoots:     copyFromRoots,
			backend:           backend,
			closeBackend:      closeBackend,
			mgr:               collections.NewCollectionManager(backend),
		}, statusOK, nil
	default:
		return nil, statusErrInvalidArg, fmt.Errorf("treedb: unsupported sizing preset %q (expected embedded, semantic, or columnar)", cfg.Sizing)
	}
	opts.ReadOnly = cfg.ReadOnly

	database, err := treedb.Open(opts)
	if err != nil {
		return nil, mapGoErr(err), err
	}
	h := &dbHandle{
		readOnly:          cfg.ReadOnly,
		maxScanDocs:       cfg.MaxScanDocs,
		maxMemoryBytes:    cfg.MaxMemoryBytes,
		allowCopyFromFile: cfg.AllowCopyFromFile,
		copyFromRoots:     copyFromRoots,
		db:                database,
	}
	// Activate NativeSemanticBackend eagerly on writable opens before any raw
	// KV write advances logicalSeq (otherwise cow_native_activation refuses later
	// activation with ErrNativeSemanticUnsupported).
	if !cfg.ReadOnly {
		backend, serr := database.NativeSemanticBackend()
		if serr != nil {
			_ = database.Close()
			return nil, statusErrUnsupported, fmt.Errorf("treedb: semantic backend unavailable: %w", serr)
		}
		h.mgr = collections.NewCollectionManager(backend)
	}
	return h, statusOK, nil
}

func (h *dbHandle) close() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	// Cancel and join any live Arrow stream producer goroutines before closing
	// their underlying SQL/collection/backend dependencies. Already-exported
	// C Arrow arrays and schemas remain valid until their consumers release them.
	h.closeArrowStreams()
	var sqlErr, arrowSQLErr, mgrErr, dbErr error
	if h.arrowSQLDB != nil {
		arrowSQLErr = h.arrowSQLDB.Close()
		h.arrowSQLDB = nil
	}
	if h.sqlDB != nil {
		sqlErr = h.sqlDB.Close()
		h.sqlDB = nil
	}
	if h.mgr != nil {
		mgrErr = h.mgr.Close()
		h.mgr = nil
	}
	var backendErr error
	if h.closeBackend != nil {
		backendErr = h.closeBackend()
		h.closeBackend = nil
		h.backend = nil
	}
	if h.db != nil {
		dbErr = h.db.Close()
		h.db = nil
	}
	return errors.Join(sqlErr, arrowSQLErr, mgrErr, backendErr, dbErr)
}

var errColumnarKVUnsupported = errors.New("treedb: raw KV operations are unsupported on sizing=\"columnar\" (use collections or SQL)")

func (h *dbHandle) getDBLocked() (*treedb.DB, error) {
	if h.closed {
		return nil, treedb.ErrClosed
	}
	if h.db == nil {
		if h.backend != nil {
			return nil, errColumnarKVUnsupported
		}
		return nil, treedb.ErrClosed
	}
	return h.db, nil
}

func (h *dbHandle) ensureCollectionManager() (*collections.CollectionManager, int32, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.db == nil && h.backend == nil) {
		return nil, statusErrClosed, treedb.ErrClosed
	}
	if h.mgr != nil {
		return h.mgr, statusOK, nil
	}
	if h.readOnly {
		return nil, statusErrUnsupported, errors.New("treedb: collections and SQL require a writable database in v1 (read_only=true is KV-only)")
	}
	backend, err := h.db.NativeSemanticBackend()
	if err != nil {
		return nil, statusErrUnsupported, fmt.Errorf("treedb: semantic backend unavailable: %w", err)
	}
	h.mgr = collections.NewCollectionManager(backend)
	return h.mgr, statusOK, nil
}

func (h *dbHandle) ensureSQLDB() (*stdsql.DB, int32, error) {
	mgr, code, err := h.ensureCollectionManager()
	if err != nil {
		return nil, code, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.db == nil && h.backend == nil) {
		return nil, statusErrClosed, treedb.ErrClosed
	}
	if h.sqlDB != nil {
		return h.sqlDB, statusOK, nil
	}
	if h.allowCopyFromFile && len(h.copyFromRoots) == 0 {
		return nil, statusErrInvalidArg, errors.New("treedb: allow_copy_from_file requires non-empty copy_from_roots")
	}
	var opts []tdsql.Option
	if h.allowCopyFromFile {
		opts = append(opts, tdsql.WithAllowCopyFromFile(true), tdsql.WithCopyFromRoots(h.copyFromRoots))
	}
	maxScanDocs := h.maxScanDocs
	if maxScanDocs == 0 && h.columnar {
		maxScanDocs = defaultColumnarMaxScanDocs
	}
	if maxScanDocs > 0 {
		opts = append(opts, tdsql.WithMaxScanDocs(maxScanDocs))
	}
	maxMemoryBytes := h.maxMemoryBytes
	if maxMemoryBytes == 0 && h.columnar {
		maxMemoryBytes = defaultColumnarMaxMemoryBytes
	}
	if maxMemoryBytes > 0 {
		opts = append(opts, tdsql.WithMaxMemoryBytes(maxMemoryBytes))
	}
	h.sqlDB = tdsql.OpenDB(mgr, opts...)
	return h.sqlDB, statusOK, nil
}

// ensureArrowSQLDB returns a *sql.DB suitable for tdsql.QueryColumnBatches.
// When the caller explicitly set max_scan_docs or max_memory_bytes, it reuses
// h.sqlDB so QueryColumnBatches honors those limits (failing closed with
// ErrColumnStreamUnsupported). Otherwise it opens a separate handle without the
// synthetic columnar QueryReady defaults that would disable direct streaming.
func (h *dbHandle) ensureArrowSQLDB() (*stdsql.DB, int32, error) {
	h.mu.RLock()
	hasExplicitLimits := h.maxScanDocs > 0 || h.maxMemoryBytes > 0
	h.mu.RUnlock()
	if hasExplicitLimits {
		return h.ensureSQLDB()
	}
	mgr, code, err := h.ensureCollectionManager()
	if err != nil {
		return nil, code, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || (h.db == nil && h.backend == nil) {
		return nil, statusErrClosed, treedb.ErrClosed
	}
	if h.arrowSQLDB != nil {
		return h.arrowSQLDB, statusOK, nil
	}
	var opts []tdsql.Option
	if h.allowCopyFromFile {
		opts = append(opts, tdsql.WithAllowCopyFromFile(true), tdsql.WithCopyFromRoots(h.copyFromRoots))
	}
	h.arrowSQLDB = tdsql.OpenDB(mgr, opts...)
	return h.arrowSQLDB, statusOK, nil
}

//export treedb_abi_version
func treedb_abi_version() C.uint32_t {
	return 1
}

//export treedb_engine_version
func treedb_engine_version() *C.char {
	return engineVersionCStr
}

//export treedb_db_open
func treedb_db_open(optsJSON *C.char, outDB *C.uint64_t, outErr **C.char) C.int32_t {
	if outDB != nil {
		*outDB = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if optsJSON == nil || outDB == nil {
			return statusErrInvalidArg, errors.New("treedb: opts_json and out_db are required")
		}
		h, code, err := openDBFromJSON(C.GoString(optsJSON))
		if err != nil {
			return code, err
		}
		*outDB = newHandle(h)
		return statusOK, nil
	}))
}

//export treedb_db_close
func treedb_db_close(rawDB C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if rawDB == 0 {
			return statusOK, nil
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusOK, nil
			}
			return statusErrInvalidArg, err
		}
		closeErr := h.close()
		deleteHandle(rawDB)
		if closeErr != nil {
			return mapGoErr(closeErr), closeErr
		}
		return statusOK, nil
	}))
}

//export treedb_db_checkpoint
func treedb_db_checkpoint(rawDB C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		if h.closed {
			return statusErrClosed, treedb.ErrClosed
		}
		if h.readOnly {
			return statusErrUnsupported, errReadOnly
		}
		if h.backend != nil {
			if err := h.backend.Checkpoint(); err != nil {
				return mapGoErr(err), err
			}
			return statusOK, nil
		}
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		if err := db.Checkpoint(); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_db_compact_storage
func treedb_db_compact_storage(rawDB C.uint64_t, outStatsJSON **C.char, outErr **C.char) C.int32_t {
	if outStatsJSON != nil {
		*outStatsJSON = nil
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		if h.closed {
			return statusErrClosed, treedb.ErrClosed
		}
		if h.readOnly {
			return statusErrUnsupported, errReadOnly
		}
		if h.backend != nil {
			stats, err := h.backend.CompactStorage(context.Background(), backenddb.CompactStorageOptions{
				Mode: backenddb.CompactStorageFull,
			})
			if err != nil {
				return mapGoErr(err), err
			}
			buf, err := json.Marshal(stats)
			if err != nil {
				return statusErrInternal, err
			}
			writeOutCString(string(buf), outStatsJSON)
			return statusOK, nil
		}
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		stats, err := db.CompactStorage(context.Background(), treedb.CompactStorageOptions{
			Mode: treedb.CompactStorageFull,
		})
		if err != nil {
			return mapGoErr(err), err
		}
		buf, err := json.Marshal(stats)
		if err != nil {
			return statusErrInternal, err
		}
		writeOutCString(string(buf), outStatsJSON)
		return statusOK, nil
	}))
}

//export treedb_db_stats_json
func treedb_db_stats_json(rawDB C.uint64_t, outJSON **C.char, outErr **C.char) C.int32_t {
	if outJSON != nil {
		*outJSON = nil
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		if h.closed {
			return statusErrClosed, treedb.ErrClosed
		}
		if h.backend != nil {
			buf, err := json.Marshal(h.backend.Stats())
			if err != nil {
				return statusErrInternal, err
			}
			writeOutCString(string(buf), outJSON)
			return statusOK, nil
		}
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		buf, err := json.Marshal(db.Stats())
		if err != nil {
			return statusErrInternal, err
		}
		writeOutCString(string(buf), outJSON)
		return statusOK, nil
	}))
}
