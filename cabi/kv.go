package main

/*
#include <stdint.h>
#include <stdlib.h>
*/
import "C"

import (
	"errors"

	treedb "treedb.dev"
)

//export treedb_kv_get
func treedb_kv_get(rawDB C.uint64_t, key *C.uint8_t, keyLen C.size_t, outVal **C.uint8_t, outValLen *C.size_t, outErr **C.char) C.int32_t {
	if outVal != nil {
		*outVal = nil
	}
	if outValLen != nil {
		*outValLen = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		val, err := db.Get(k)
		if err != nil {
			return mapGoErr(err), err
		}
		if val == nil {
			return statusErrNotFound, errors.New("treedb: key not found")
		}
		// Present 0-byte value returns TREEDB_OK with out_val=NULL, out_val_len=0.
		writeOutBytes(val, outVal, outValLen)
		return statusOK, nil
	}))
}

//export treedb_kv_has
func treedb_kv_has(rawDB C.uint64_t, key *C.uint8_t, keyLen C.size_t, outExists *C.uint8_t, outErr **C.char) C.int32_t {
	if outExists != nil {
		*outExists = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		exists, err := db.Has(k)
		if err != nil {
			return mapGoErr(err), err
		}
		if outExists != nil && exists {
			*outExists = 1
		}
		return statusOK, nil
	}))
}

//export treedb_kv_set
func treedb_kv_set(rawDB C.uint64_t, key *C.uint8_t, keyLen C.size_t, val *C.uint8_t, valLen C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		v, err := cBytesSlice(val, valLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		if err := db.Set(k, v); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_kv_set_sync
func treedb_kv_set_sync(rawDB C.uint64_t, key *C.uint8_t, keyLen C.size_t, val *C.uint8_t, valLen C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		v, err := cBytesSlice(val, valLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		if err := db.SetSync(k, v); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_kv_delete
func treedb_kv_delete(rawDB C.uint64_t, key *C.uint8_t, keyLen C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		if err := db.Delete(k); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_kv_delete_sync
func treedb_kv_delete_sync(rawDB C.uint64_t, key *C.uint8_t, keyLen C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		if err := db.DeleteSync(k); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

// Batch

//export treedb_batch_new
func treedb_batch_new(rawDB C.uint64_t, outBatch *C.uint64_t, outErr **C.char) C.int32_t {
	if outBatch != nil {
		*outBatch = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if outBatch == nil {
			return statusErrInvalidArg, errors.New("treedb: out_batch is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		b := db.NewBatch()
		*outBatch = newHandle(&batchHandle{parent: h, batch: b})
		return statusOK, nil
	}))
}

//export treedb_batch_set
func treedb_batch_set(rawBatch C.uint64_t, key *C.uint8_t, keyLen C.size_t, val *C.uint8_t, valLen C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		bh, err := lookupHandle[*batchHandle](rawBatch)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		bh.mu.Lock()
		defer bh.mu.Unlock()
		if bh.closed || bh.batch == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		bh.parent.mu.RLock()
		defer bh.parent.mu.RUnlock()
		if _, err := bh.parent.getDBLocked(); err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		v, err := cBytesSlice(val, valLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		if err := bh.batch.Set(k, v); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_batch_delete
func treedb_batch_delete(rawBatch C.uint64_t, key *C.uint8_t, keyLen C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		bh, err := lookupHandle[*batchHandle](rawBatch)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		bh.mu.Lock()
		defer bh.mu.Unlock()
		if bh.closed || bh.batch == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		bh.parent.mu.RLock()
		defer bh.parent.mu.RUnlock()
		if _, err := bh.parent.getDBLocked(); err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		if err := bh.batch.Delete(k); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_batch_write
func treedb_batch_write(rawBatch C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		bh, err := lookupHandle[*batchHandle](rawBatch)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		bh.mu.Lock()
		defer bh.mu.Unlock()
		if bh.closed || bh.batch == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		bh.parent.mu.RLock()
		defer bh.parent.mu.RUnlock()
		if _, err := bh.parent.getDBLocked(); err != nil {
			return statusErrClosed, err
		}
		if err := bh.batch.Write(); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_batch_write_sync
func treedb_batch_write_sync(rawBatch C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		bh, err := lookupHandle[*batchHandle](rawBatch)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		bh.mu.Lock()
		defer bh.mu.Unlock()
		if bh.closed || bh.batch == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		bh.parent.mu.RLock()
		defer bh.parent.mu.RUnlock()
		if _, err := bh.parent.getDBLocked(); err != nil {
			return statusErrClosed, err
		}
		if err := bh.batch.WriteSync(); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_batch_close
func treedb_batch_close(rawBatch C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if rawBatch == 0 {
			return statusOK, nil
		}
		bh, err := lookupHandle[*batchHandle](rawBatch)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusOK, nil
			}
			return statusErrInvalidArg, err
		}
		bh.mu.Lock()
		var closeErr error
		if !bh.closed {
			bh.closed = true
			if bh.batch != nil {
				closeErr = bh.batch.Close()
				bh.batch = nil
			}
		}
		bh.mu.Unlock()
		deleteHandle(rawBatch)
		if closeErr != nil {
			return mapGoErr(closeErr), closeErr
		}
		return statusOK, nil
	}))
}

// Iterator

//export treedb_iter_new
func treedb_iter_new(rawDB C.uint64_t, start *C.uint8_t, startLen C.size_t, end *C.uint8_t, endLen C.size_t, reverse C.uint8_t, outIter *C.uint64_t, outErr **C.char) C.int32_t {
	if outIter != nil {
		*outIter = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if outIter == nil {
			return statusErrInvalidArg, errors.New("treedb: out_iter is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		s, err := cBytesSlice(start, startLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		e, err := cBytesSlice(end, endLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		var it treedb.Iterator
		if reverse != 0 {
			it, err = db.ReverseIterator(s, e)
		} else {
			it, err = db.Iterator(s, e)
		}
		if err != nil {
			return mapGoErr(err), err
		}
		*outIter = newHandle(&iterHandle{parent: h, iter: it})
		return statusOK, nil
	}))
}

//export treedb_iter_valid
func treedb_iter_valid(rawIter C.uint64_t, outValid *C.uint8_t, outErr **C.char) C.int32_t {
	if outValid != nil {
		*outValid = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ih, err := lookupHandle[*iterHandle](rawIter)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ih.mu.Lock()
		defer ih.mu.Unlock()
		if ih.closed || ih.iter == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		ih.parent.mu.RLock()
		defer ih.parent.mu.RUnlock()
		if _, err := ih.parent.getDBLocked(); err != nil {
			return statusErrClosed, err
		}
		if outValid != nil && ih.iter.Valid() {
			*outValid = 1
		}
		return statusOK, nil
	}))
}

//export treedb_iter_next
func treedb_iter_next(rawIter C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ih, err := lookupHandle[*iterHandle](rawIter)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ih.mu.Lock()
		defer ih.mu.Unlock()
		if ih.closed || ih.iter == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		ih.parent.mu.RLock()
		defer ih.parent.mu.RUnlock()
		if _, err := ih.parent.getDBLocked(); err != nil {
			return statusErrClosed, err
		}
		ih.iter.Next()
		return statusOK, nil
	}))
}

//export treedb_iter_key
func treedb_iter_key(rawIter C.uint64_t, outKey **C.uint8_t, outKeyLen *C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ih, err := lookupHandle[*iterHandle](rawIter)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ih.mu.Lock()
		defer ih.mu.Unlock()
		if ih.closed || ih.iter == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		if !ih.iter.Valid() {
			return statusErrInvalidArg, errors.New("treedb: iterator is not valid")
		}
		writeOutBytes(ih.iter.Key(), outKey, outKeyLen)
		return statusOK, nil
	}))
}

//export treedb_iter_value
func treedb_iter_value(rawIter C.uint64_t, outVal **C.uint8_t, outValLen *C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ih, err := lookupHandle[*iterHandle](rawIter)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ih.mu.Lock()
		defer ih.mu.Unlock()
		if ih.closed || ih.iter == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		if !ih.iter.Valid() {
			return statusErrInvalidArg, errors.New("treedb: iterator is not valid")
		}
		writeOutBytes(ih.iter.Value(), outVal, outValLen)
		return statusOK, nil
	}))
}

//export treedb_iter_error
func treedb_iter_error(rawIter C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ih, err := lookupHandle[*iterHandle](rawIter)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ih.mu.Lock()
		defer ih.mu.Unlock()
		if ih.closed || ih.iter == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		if err := ih.iter.Error(); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}

//export treedb_iter_close
func treedb_iter_close(rawIter C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if rawIter == 0 {
			return statusOK, nil
		}
		ih, err := lookupHandle[*iterHandle](rawIter)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusOK, nil
			}
			return statusErrInvalidArg, err
		}
		ih.mu.Lock()
		var closeErr error
		if !ih.closed {
			ih.closed = true
			if ih.iter != nil {
				closeErr = ih.iter.Close()
				ih.iter = nil
			}
		}
		ih.mu.Unlock()
		deleteHandle(rawIter)
		if closeErr != nil {
			return mapGoErr(closeErr), closeErr
		}
		return statusOK, nil
	}))
}

// Snapshot

//export treedb_snapshot_acquire
func treedb_snapshot_acquire(rawDB C.uint64_t, outSnap *C.uint64_t, outErr **C.char) C.int32_t {
	if outSnap != nil {
		*outSnap = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if outSnap == nil {
			return statusErrInvalidArg, errors.New("treedb: out_snap is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			return statusErrInvalidArg, err
		}
		h.mu.RLock()
		defer h.mu.RUnlock()
		db, err := h.getDBLocked()
		if err != nil {
			return statusErrClosed, err
		}
		snap := db.AcquireSnapshot()
		if snap == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		*outSnap = newHandle(&snapshotHandle{parent: h, snap: snap})
		return statusOK, nil
	}))
}

//export treedb_snapshot_get
func treedb_snapshot_get(rawSnap C.uint64_t, key *C.uint8_t, keyLen C.size_t, outVal **C.uint8_t, outValLen *C.size_t, outErr **C.char) C.int32_t {
	if outVal != nil {
		*outVal = nil
	}
	if outValLen != nil {
		*outValLen = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		sh, err := lookupHandle[*snapshotHandle](rawSnap)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		if sh.closed || sh.snap == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		sh.parent.mu.RLock()
		defer sh.parent.mu.RUnlock()
		if _, err := sh.parent.getDBLocked(); err != nil {
			return statusErrClosed, err
		}
		k, err := cBytesSlice(key, keyLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		val, err := sh.snap.Get(k)
		if err != nil {
			return mapGoErr(err), err
		}
		if val == nil {
			return statusErrNotFound, errors.New("treedb: key not found")
		}
		writeOutBytes(val, outVal, outValLen)
		return statusOK, nil
	}))
}

//export treedb_snapshot_iter_new
func treedb_snapshot_iter_new(rawSnap C.uint64_t, start *C.uint8_t, startLen C.size_t, end *C.uint8_t, endLen C.size_t, reverse C.uint8_t, outIter *C.uint64_t, outErr **C.char) C.int32_t {
	if outIter != nil {
		*outIter = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if outIter == nil {
			return statusErrInvalidArg, errors.New("treedb: out_iter is required")
		}
		sh, err := lookupHandle[*snapshotHandle](rawSnap)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		if sh.closed || sh.snap == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		s, err := cBytesSlice(start, startLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		e, err := cBytesSlice(end, endLen)
		if err != nil {
			return statusErrInvalidArg, err
		}
		var it treedb.Iterator
		if reverse != 0 {
			it, err = sh.snap.ReverseIterator(s, e)
		} else {
			it, err = sh.snap.Iterator(s, e)
		}
		if err != nil {
			return mapGoErr(err), err
		}
		*outIter = newHandle(&iterHandle{parent: sh.parent, snap: sh, iter: it})
		return statusOK, nil
	}))
}

//export treedb_snapshot_close
func treedb_snapshot_close(rawSnap C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if rawSnap == 0 {
			return statusOK, nil
		}
		sh, err := lookupHandle[*snapshotHandle](rawSnap)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusOK, nil
			}
			return statusErrInvalidArg, err
		}
		sh.mu.Lock()
		var closeErr error
		if !sh.closed {
			sh.closed = true
			if sh.snap != nil {
				closeErr = sh.snap.Close()
				sh.snap = nil
			}
		}
		sh.mu.Unlock()
		deleteHandle(rawSnap)
		if closeErr != nil {
			return mapGoErr(closeErr), closeErr
		}
		return statusOK, nil
	}))
}
