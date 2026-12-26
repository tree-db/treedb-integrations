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
	"strings"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

type ingestFilesOptionsJSON struct {
	Patterns       []string `json:"patterns"`
	Format         string   `json:"format"`
	ParquetColumns []string `json:"parquet_columns"`
	OnError        string   `json:"on_error"`
	Workers        int      `json:"workers"`
	BatchSize      int      `json:"batch_size"`
	LiteralPaths   bool     `json:"literal_paths"`
}

type ingestFilesResultJSON struct {
	FilesProcessed int   `json:"files_processed"`
	RowsInserted   int64 `json:"rows_inserted"`
	RowsSkipped    int64 `json:"rows_skipped"`
	BytesRead      int64 `json:"bytes_read"`
	WallDurationNs int64 `json:"wall_duration_ns"`
}

func parseIngestFormat(raw string) (collections.IngestFilesFormat, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		// collections.IngestFilesFormatAuto is "" — literal "auto" fails closed upstream.
		return collections.IngestFilesFormatAuto, nil
	case "json":
		return collections.IngestFilesFormatJSON, nil
	case "ndjson":
		return collections.IngestFilesFormatNDJSON, nil
	case "jsonl":
		return collections.IngestFilesFormatJSONL, nil
	case "tsv":
		return collections.IngestFilesFormatTSV, nil
	case "parquet":
		return collections.IngestFilesFormatParquet, nil
	default:
		return "", fmt.Errorf("treedb: unsupported ingest format %q", raw)
	}
}

func parseIngestOnError(raw string) (collections.IngestFilesOnError, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "stop":
		return collections.IngestFilesOnErrorStop, nil
	case "ignore":
		return collections.IngestFilesOnErrorIgnore, nil
	default:
		return "", fmt.Errorf("treedb: unsupported ingest on_error %q", raw)
	}
}

//export treedb_collection_ingest_files_json
func treedb_collection_ingest_files_json(rawCol C.uint64_t, optsJSON *C.char, outResultJSON **C.char, outErr **C.char) C.int32_t {
	if outResultJSON != nil {
		*outResultJSON = nil
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if optsJSON == nil {
			return statusErrInvalidArg, errors.New("treedb: opts_json is required")
		}
		ch, err := lookupHandle[*collectionHandle](rawCol)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		var req ingestFilesOptionsJSON
		if err := json.Unmarshal([]byte(C.GoString(optsJSON)), &req); err != nil {
			return statusErrInvalidArg, fmt.Errorf("treedb: invalid ingest options JSON: %w", err)
		}
		if len(req.Patterns) == 0 {
			return statusErrInvalidArg, errors.New("treedb: ingest patterns must be non-empty")
		}
		format, err := parseIngestFormat(req.Format)
		if err != nil {
			return statusErrInvalidArg, err
		}
		onErr, err := parseIngestOnError(req.OnError)
		if err != nil {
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
		res, err := col.IngestFiles(context.Background(), req.Patterns, collections.IngestFilesOptions{
			Format:         format,
			OnError:        onErr,
			ParquetColumns: req.ParquetColumns,
			Workers:        req.Workers,
			BatchSize:      req.BatchSize,
			LiteralPaths:   req.LiteralPaths,
		})
		if err == nil || res.FilesProcessed > 0 || res.RowsInserted > 0 || res.RowsSkipped > 0 || res.BytesRead > 0 {
			out := ingestFilesResultJSON{
				FilesProcessed: res.FilesProcessed,
				RowsInserted:   res.RowsInserted,
				RowsSkipped:    res.RowsSkipped,
				BytesRead:      res.BytesRead,
				WallDurationNs: res.WallDuration.Nanoseconds(),
			}
			if buf, merr := json.Marshal(out); merr == nil {
				writeOutCString(string(buf), outResultJSON)
			} else if err == nil {
				return statusErrInternal, merr
			}
		}
		if err != nil {
			return mapGoErr(err), err
		}
		return statusOK, nil
	}))
}
