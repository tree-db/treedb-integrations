package main

/*
#include <stdint.h>
#include <stdlib.h>
*/
import "C"

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"

	stdsql "database/sql"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

const (
	statusOK             int32 = 0
	statusErrInvalidArg  int32 = 1
	statusErrNotFound    int32 = 2
	statusErrClosed      int32 = 3
	statusErrLocked      int32 = 4
	statusErrUnsupported int32 = 5
	statusErrIO          int32 = 6
	statusErrConflict    int32 = 7
	statusErrSQL         int32 = 8
	statusErrInternal    int32 = 9
	statusErrPanic       int32 = 10
)

func setErrString(outErr **C.char, msg string) {
	if outErr != nil {
		*outErr = C.CString(msg)
	}
}

func fail(outErr **C.char, code int32, msg string) int32 {
	setErrString(outErr, msg)
	return code
}

func mapGoErr(err error) int32 {
	if err == nil {
		return statusOK
	}
	if errors.Is(err, treedb.ErrClosed) {
		return statusErrClosed
	}
	if errors.Is(err, treedb.ErrLocked) {
		return statusErrLocked
	}
	if errors.Is(err, treedb.ErrKeyNotFound) {
		return statusErrNotFound
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "already locked"), strings.Contains(msg, "lock held"), strings.Contains(msg, "resource temporarily unavailable"):
		return statusErrLocked
	case strings.Contains(msg, "closed"):
		return statusErrClosed
	case strings.Contains(msg, "not found"):
		return statusErrNotFound
	case strings.Contains(msg, "unsupported"), strings.Contains(msg, "read-only"):
		return statusErrUnsupported
	case strings.Contains(msg, "conflict"), strings.Contains(msg, "already exists"):
		return statusErrConflict
	default:
		return statusErrIO
	}
}

func runExport(outErr **C.char, fn func() (int32, error)) (code int32) {
	if outErr != nil {
		*outErr = nil
	}
	defer func() {
		if r := recover(); r != nil {
			code = fail(outErr, statusErrPanic, fmt.Sprintf("treedb cabi panic: %v", r))
		}
	}()
	c, err := fn()
	if err != nil {
		if c == statusOK {
			c = mapGoErr(err)
		}
		setErrString(outErr, err.Error())
		return c
	}
	return c
}

func cBytesSlice(ptr *C.uint8_t, n C.size_t) ([]byte, error) {
	if ptr == nil || n == 0 {
		return nil, nil
	}
	if uint64(n) > math.MaxInt32 {
		return nil, fmt.Errorf("treedb: buffer length %d exceeds maximum %d", uint64(n), math.MaxInt32)
	}
	return C.GoBytes(unsafePtr(ptr), C.int(n)), nil
}

func writeOutBytes(data []byte, outPtr **C.uint8_t, outLen *C.size_t) {
	if outPtr != nil {
		*outPtr = nil
	}
	if outLen != nil {
		*outLen = 0
	}
	if len(data) == 0 {
		return
	}
	if outPtr != nil {
		*outPtr = (*C.uint8_t)(C.CBytes(data))
	}
	if outLen != nil {
		*outLen = C.size_t(len(data))
	}
}

func writeOutCString(s string, out **C.char) {
	if out != nil {
		*out = C.CString(s)
	}
}

// Handles

type dbHandle struct {
	mu                sync.RWMutex
	closed            bool
	readOnly          bool
	columnar          bool
	maxScanDocs       int64
	maxMemoryBytes    int64
	allowCopyFromFile bool
	copyFromRoots     []string
	db                *treedb.DB
	backend           *backenddb.DB
	closeBackend      func() error
	// Reserved for C3/C4 lazy semantic & SQL ownership.
	mgr        *collections.CollectionManager
	sqlDB      *stdsql.DB
	arrowSQLDB *stdsql.DB

	streamMu       sync.Mutex
	streamsClosing bool
	activeStreams  map[*arrowStreamState]struct{}
}

func (h *dbHandle) registerArrowStream(st *arrowStreamState) bool {
	if h == nil || st == nil {
		return false
	}
	h.streamMu.Lock()
	defer h.streamMu.Unlock()
	if h.streamsClosing {
		return false
	}
	if h.activeStreams == nil {
		h.activeStreams = make(map[*arrowStreamState]struct{})
	}
	h.activeStreams[st] = struct{}{}
	return true
}

func (h *dbHandle) unregisterArrowStream(st *arrowStreamState) {
	if h == nil || st == nil {
		return
	}
	h.streamMu.Lock()
	delete(h.activeStreams, st)
	h.streamMu.Unlock()
}

func (h *dbHandle) closeArrowStreams() {
	if h == nil {
		return
	}
	h.streamMu.Lock()
	h.streamsClosing = true
	streams := make([]*arrowStreamState, 0, len(h.activeStreams))
	for st := range h.activeStreams {
		streams = append(streams, st)
	}
	h.streamMu.Unlock()
	for _, st := range streams {
		st.cancelForDBClose()
	}
}

type batchHandle struct {
	mu     sync.Mutex
	closed bool
	parent *dbHandle
	batch  treedb.Batch
}

type iterHandle struct {
	mu     sync.Mutex
	closed bool
	parent *dbHandle
	snap   *snapshotHandle
	iter   treedb.Iterator
}

type snapshotHandle struct {
	mu     sync.Mutex
	closed bool
	parent *dbHandle
	snap   treedb.Snapshot
}

type collectionHandle struct {
	mu     sync.Mutex
	closed bool
	parent *dbHandle
	col    *collections.Collection
}

// Handles use monotonic uint64 IDs instead of raw cgo.Handle values so
// closed-handle semantics stay exact forever with O(1) bookkeeping memory.
var (
	handleMu     sync.RWMutex
	nextHandleID uint64 = 1
	liveHandles         = make(map[C.uint64_t]any)
)

func newHandle(v any) C.uint64_t {
	handleMu.Lock()
	id := C.uint64_t(nextHandleID)
	nextHandleID++
	liveHandles[id] = v
	handleMu.Unlock()
	return id
}

func lookupHandle[T any](raw C.uint64_t) (T, error) {
	var zero T
	if raw == 0 {
		return zero, errors.New("treedb: null handle")
	}
	handleMu.RLock()
	defer handleMu.RUnlock()
	val, live := liveHandles[raw]
	if !live {
		if uint64(raw) < nextHandleID {
			return zero, treedb.ErrClosed
		}
		return zero, errors.New("treedb: invalid handle")
	}
	typed, ok := val.(T)
	if !ok {
		return zero, fmt.Errorf("treedb: invalid handle type %T", val)
	}
	return typed, nil
}

func deleteHandle(raw C.uint64_t) {
	if raw == 0 {
		return
	}
	handleMu.Lock()
	delete(liveHandles, raw)
	handleMu.Unlock()
}
