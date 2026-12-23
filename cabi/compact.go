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

const defaultColumnAssetGCMaxStalePlanRetries = 16

type columnStoreCompactOptionsJSON struct {
	MergeInsertOnlyParts             bool   `json:"merge_insert_only_parts"`
	TargetMergedPartRows             int    `json:"target_merged_part_rows"`
	MaxWindowsPerCommit              int    `json:"max_windows_per_commit"`
	MaxWindowWorkers                 int    `json:"max_window_workers"`
	WindowMemoryBudgetBytes          int64  `json:"window_memory_budget_bytes"`
	TypedColumnCompression           string `json:"typed_column_compression"`
	AutoCodecProfile                 string `json:"auto_codec_profile"`
	GlobalSortMerge                  bool   `json:"global_sort_merge"`
	GlobalSortMergeMemoryBudgetBytes int64  `json:"global_sort_merge_memory_budget_bytes"`
	Force                            bool   `json:"force"`
	RunAssetGC                       *bool  `json:"run_asset_gc"`
}

type columnStoreCompactStatsJSON struct {
	Compacted             bool   `json:"compacted"`
	PreviousGeneration    uint64 `json:"previous_generation"`
	NewGeneration         uint64 `json:"new_generation"`
	ManifestRecordsBefore int    `json:"manifest_records_before"`
	ManifestRecordsAfter  int    `json:"manifest_records_after"`
	PartsBefore           int    `json:"parts_before"`
	PartsAfter            int    `json:"parts_after"`
	MutationPartsBefore   int    `json:"mutation_parts_before"`
	MutationPartsAfter    int    `json:"mutation_parts_after"`
	RowsScanned           int    `json:"rows_scanned"`
	DeletedRows           int    `json:"deleted_rows"`
	RowsCompacted         int    `json:"rows_compacted"`
	PhysicalBytesRead     int64  `json:"physical_bytes_read"`
	AssetGCRan            bool   `json:"asset_gc_ran"`
	AssetGCError          string `json:"asset_gc_error"`
}

func parseTypedColumnCompression(raw string) (collections.ColumnStoreTypedColumnCompression, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return collections.ColumnStoreTypedColumnCompressionDefault, nil
	case "none":
		return collections.ColumnStoreTypedColumnCompressionNone, nil
	case "snappy":
		return collections.ColumnStoreTypedColumnCompressionSnappy, nil
	case "lz4":
		return collections.ColumnStoreTypedColumnCompressionLZ4, nil
	case "zstd":
		return collections.ColumnStoreTypedColumnCompressionZSTD, nil
	case "auto":
		return collections.ColumnStoreTypedColumnCompressionAuto, nil
	case "minlz":
		return collections.ColumnStoreTypedColumnCompression(collections.TypedColumnCompressionMinLZ), nil
	default:
		return "", fmt.Errorf("treedb: unsupported typed_column_compression %q (expected \"\", \"none\", \"snappy\", \"lz4\", \"zstd\", \"auto\", or \"minlz\")", raw)
	}
}

func parseAutoCodecProfile(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return "", nil
	case "balanced":
		return "balanced", nil
	case "speed":
		return "speed", nil
	case "density":
		return "density", nil
	default:
		return "", fmt.Errorf("treedb: unsupported auto_codec_profile %q (expected \"\", \"balanced\", \"speed\", or \"density\")", raw)
	}
}

func parseColumnStoreCompactOptions(raw string) (collections.ColumnStoreCompactOptions, bool, error) {
	var req columnStoreCompactOptionsJSON
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		trimmed = "{}"
	}
	if err := json.Unmarshal([]byte(trimmed), &req); err != nil {
		return collections.ColumnStoreCompactOptions{}, false, fmt.Errorf("treedb: invalid column store compact options JSON: %w", err)
	}
	compression, err := parseTypedColumnCompression(req.TypedColumnCompression)
	if err != nil {
		return collections.ColumnStoreCompactOptions{}, false, err
	}
	profile, err := parseAutoCodecProfile(req.AutoCodecProfile)
	if err != nil {
		return collections.ColumnStoreCompactOptions{}, false, err
	}
	runAssetGC := true
	if req.RunAssetGC != nil {
		runAssetGC = *req.RunAssetGC
	}
	return collections.ColumnStoreCompactOptions{
		MergeInsertOnlyParts:             req.MergeInsertOnlyParts,
		TargetMergedPartRows:             req.TargetMergedPartRows,
		MaxWindowsPerCommit:              req.MaxWindowsPerCommit,
		MaxWindowWorkers:                 req.MaxWindowWorkers,
		WindowMemoryBudgetBytes:          req.WindowMemoryBudgetBytes,
		TypedColumnCompression:           compression,
		AutoCodecProfile:                 profile,
		GlobalSortMerge:                  req.GlobalSortMerge,
		GlobalSortMergeMemoryBudgetBytes: req.GlobalSortMergeMemoryBudgetBytes,
		Force:                            req.Force,
	}, runAssetGC, nil
}

func compactColumnStore(ctx context.Context, col *collections.Collection, opts collections.ColumnStoreCompactOptions, runAssetGC bool) (columnStoreCompactStatsJSON, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	stats, err := col.ColumnStoreCompact(ctx, opts)
	out := columnStoreCompactStatsJSON{
		Compacted:             stats.Compacted,
		PreviousGeneration:    stats.PreviousGeneration,
		NewGeneration:         stats.NewGeneration,
		ManifestRecordsBefore: stats.ManifestRecordsBefore,
		ManifestRecordsAfter:  stats.ManifestRecordsAfter,
		PartsBefore:           stats.PartsBefore,
		PartsAfter:            stats.PartsAfter,
		MutationPartsBefore:   stats.MutationPartsBefore,
		MutationPartsAfter:    stats.MutationPartsAfter,
		RowsScanned:           stats.RowsScanned,
		DeletedRows:           stats.DeletedRows,
		RowsCompacted:         stats.RowsCompacted,
		PhysicalBytesRead:     stats.PhysicalBytesRead,
	}
	if err != nil {
		return out, err
	}
	if runAssetGC {
		out.AssetGCRan = true
		if gcErr := col.AdvanceColumnAssetDurableFallback(ctx); gcErr != nil {
			out.AssetGCError = gcErr.Error()
		} else if _, gcErr := col.ColumnAssetGC(ctx, collections.ColumnAssetGCOptions{
			MaxStalePlanRetries: defaultColumnAssetGCMaxStalePlanRetries,
		}); gcErr != nil {
			out.AssetGCError = gcErr.Error()
		}
	}
	return out, nil
}

//export treedb_collection_column_store_compact
func treedb_collection_column_store_compact(rawCol C.uint64_t, optsJSON *C.char, outStatsJSON **C.char, outErr **C.char) C.int32_t {
	if outStatsJSON != nil {
		*outStatsJSON = nil
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		ch, err := lookupHandle[*collectionHandle](rawCol)
		if err != nil {
			if errors.Is(err, treedb.ErrClosed) {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		var raw string
		if optsJSON != nil {
			raw = C.GoString(optsJSON)
		}
		opts, runAssetGC, err := parseColumnStoreCompactOptions(raw)
		if err != nil {
			return statusErrInvalidArg, err
		}
		ch.mu.Lock()
		defer ch.mu.Unlock()
		if ch.closed || ch.col == nil || ch.parent == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		ch.parent.mu.RLock()
		defer ch.parent.mu.RUnlock()
		if ch.parent.closed || ch.parent.mgr == nil {
			return statusErrClosed, treedb.ErrClosed
		}
		if ch.parent.readOnly {
			return statusErrUnsupported, errReadOnly
		}
		out, err := compactColumnStore(context.Background(), ch.col, opts, runAssetGC)
		if err != nil {
			if out.Compacted || out.NewGeneration > out.PreviousGeneration || out.RowsCompacted > 0 {
				if buf, merr := json.Marshal(out); merr == nil {
					writeOutCString(string(buf), outStatsJSON)
				}
			}
			return mapGoErr(err), err
		}
		buf, err := json.Marshal(out)
		if err != nil {
			return statusErrInternal, err
		}
		writeOutCString(string(buf), outStatsJSON)
		return statusOK, nil
	}))
}
