package main

/*
#include <stdint.h>
#include <stdlib.h>
*/
import "C"

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

//export treedb_collection_create
func treedb_collection_create(rawDB C.uint64_t, metaJSON *C.char, outMetaJSON **C.char, outErr **C.char) C.int32_t {
	if outMetaJSON != nil {
		*outMetaJSON = nil
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if metaJSON == nil {
			return statusErrInvalidArg, errors.New("treedb: meta_json is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		if h.isReadOnly() {
			return statusErrUnsupported, errReadOnly
		}
		var meta collections.CollectionMeta
		if err := json.Unmarshal([]byte(C.GoString(metaJSON)), &meta); err != nil {
			return statusErrInvalidArg, fmt.Errorf("treedb: invalid collection metadata JSON: %w", err)
		}
		if strings.TrimSpace(meta.Name) == "" {
			return statusErrInvalidArg, errors.New("treedb: collection name is required")
		}
		mgr, code, err := h.ensureCollectionManager()
		if err != nil {
			return code, err
		}
		created, err := mgr.CreateCollection(&meta)
		if err != nil {
			return mapGoErr(err), err
		}
		buf, err := json.Marshal(created)
		if err != nil {
			return statusErrInternal, err
		}
		writeOutCString(string(buf), outMetaJSON)
		return statusOK, nil
	}))
}

//export treedb_collection_drop
func treedb_collection_drop(rawDB C.uint64_t, name *C.char, outDropped *C.uint8_t, outErr **C.char) C.int32_t {
	if outDropped != nil {
		*outDropped = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if name == nil {
			return statusErrInvalidArg, errors.New("treedb: collection name is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		if h.isReadOnly() {
			return statusErrUnsupported, errReadOnly
		}
		mgr, code, err := h.ensureCollectionManager()
		if err != nil {
			return code, err
		}
		dropped, err := mgr.DropCollection(C.GoString(name))
		if err != nil {
			return mapGoErr(err), err
		}
		if outDropped != nil && dropped {
			*outDropped = 1
		}
		return statusOK, nil
	}))
}

//export treedb_collection_list_json
func treedb_collection_list_json(rawDB C.uint64_t, outJSON **C.char, outErr **C.char) C.int32_t {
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
		mgr, code, err := h.ensureCollectionManager()
		if err != nil {
			return code, err
		}
		list, err := mgr.ListCollections()
		if err != nil {
			return mapGoErr(err), err
		}
		if list == nil {
			list = []collections.CollectionMeta{}
		}
		buf, err := json.Marshal(list)
		if err != nil {
			return statusErrInternal, err
		}
		writeOutCString(string(buf), outJSON)
		return statusOK, nil
	}))
}

//export treedb_collection_open
func treedb_collection_open(rawDB C.uint64_t, name *C.char, outCol *C.uint64_t, outErr **C.char) C.int32_t {
	if outCol != nil {
		*outCol = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if name == nil || outCol == nil {
			return statusErrInvalidArg, errors.New("treedb: name and out_col are required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		mgr, code, err := h.ensureCollectionManager()
		if err != nil {
			return code, err
		}
		col, err := mgr.OpenCollection(C.GoString(name))
		if err != nil {
			return mapGoErr(err), err
		}
		*outCol = newHandle(&collectionHandle{parent: h, col: col})
		return statusOK, nil
	}))
}

//export treedb_collection_close
func treedb_collection_close(rawCol C.uint64_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if rawCol == 0 {
			return statusOK, nil
		}
		ch, err := lookupHandle[*collectionHandle](rawCol)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusOK, nil
			}
			return statusErrInvalidArg, err
		}
		ch.mu.Lock()
		ch.closed = true
		ch.col = nil
		ch.mu.Unlock()
		deleteHandle(rawCol)
		return statusOK, nil
	}))
}

func (ch *collectionHandle) activeCol() (*collections.Collection, error) {
	ch.parent.mu.RLock()
	closedDB := ch.parent.closed
	ch.parent.mu.RUnlock()
	if closedDB || ch.closed || ch.col == nil {
		return nil, treedb.ErrClosed
	}
	return ch.col, nil
}

//export treedb_collection_insert
func treedb_collection_insert(rawCol C.uint64_t, id *C.uint8_t, idLen C.size_t, doc *C.uint8_t, docLen C.size_t, outID **C.uint8_t, outIDLen *C.size_t, outErr **C.char) C.int32_t {
	if outID != nil {
		*outID = nil
	}
	if outIDLen != nil {
		*outIDLen = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ch, err := lookupHandle[*collectionHandle](rawCol)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		col, err := ch.activeCol()
		if err != nil {
			return statusErrClosed, err
		}
		if ch.parent.isReadOnly() {
			return statusErrUnsupported, errReadOnly
		}
		idBytes, err := cBytesSlice(id, idLen)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		docBytes, err := cBytesSlice(doc, docLen)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		storedID, err := col.Insert(idBytes, docBytes)
		if err != nil {
			return mapGoErr(err), err
		}
		writeOutBytes(storedID, outID, outIDLen)
		return statusOK, nil
	}))
}

//export treedb_collection_get
func treedb_collection_get(rawCol C.uint64_t, id *C.uint8_t, idLen C.size_t, outDoc **C.uint8_t, outDocLen *C.size_t, outErr **C.char) C.int32_t {
	if outDoc != nil {
		*outDoc = nil
	}
	if outDocLen != nil {
		*outDocLen = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ch, err := lookupHandle[*collectionHandle](rawCol)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		col, err := ch.activeCol()
		if err != nil {
			return statusErrClosed, err
		}
		idBytes, err := cBytesSlice(id, idLen)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		docBytes, found, err := col.GetInto(idBytes, nil)
		if err != nil {
			return mapGoErr(err), err
		}
		if !found {
			return statusErrNotFound, errors.New("treedb: document not found")
		}
		writeOutBytes(docBytes, outDoc, outDocLen)
		return statusOK, nil
	}))
}

//export treedb_collection_delete
func treedb_collection_delete(rawCol C.uint64_t, id *C.uint8_t, idLen C.size_t, outErr **C.char) C.int32_t {
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ch, err := lookupHandle[*collectionHandle](rawCol)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		col, err := ch.activeCol()
		if err != nil {
			return statusErrClosed, err
		}
		if ch.parent.isReadOnly() {
			return statusErrUnsupported, errReadOnly
		}
		idBytes, err := cBytesSlice(id, idLen)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		if err := col.Delete(idBytes); err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}
