package main

/*
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#ifndef ARROW_C_DATA_INTERFACE
#define ARROW_C_DATA_INTERFACE

#define ARROW_FLAG_DICTIONARY_ORDERED 1
#define ARROW_FLAG_NULLABLE 2
#define ARROW_FLAG_MAP_KEYS_SORTED 4

struct ArrowSchema {
  const char* format;
  const char* name;
  const char* metadata;
  int64_t flags;
  int64_t n_children;
  struct ArrowSchema** children;
  struct ArrowSchema* dictionary;

  void (*release)(struct ArrowSchema*);
  void* private_data;
};

struct ArrowArray {
  int64_t length;
  int64_t null_count;
  int64_t offset;
  int64_t n_buffers;
  int64_t n_children;
  const void** buffers;
  struct ArrowArray** children;
  struct ArrowArray* dictionary;

  void (*release)(struct ArrowArray*);
  void* private_data;
};

#endif // ARROW_C_DATA_INTERFACE

#ifndef ARROW_C_STREAM_INTERFACE
#define ARROW_C_STREAM_INTERFACE

struct ArrowArrayStream {
  int (*get_schema)(struct ArrowArrayStream*, struct ArrowSchema* out);
  int (*get_next)(struct ArrowArrayStream*, struct ArrowArray* out);
  const char* (*get_last_error)(struct ArrowArrayStream*);
  void (*release)(struct ArrowArrayStream*);
  void* private_data;
};

#endif // ARROW_C_STREAM_INTERFACE

#ifdef __cplusplus
extern "C" {
#endif
extern int treedbArrowStreamGetSchema(struct ArrowArrayStream* stream, struct ArrowSchema* out);
extern int treedbArrowStreamGetNext(struct ArrowArrayStream* stream, struct ArrowArray* out);
extern char* treedbArrowStreamGetLastError(struct ArrowArrayStream* stream);
extern void treedbArrowStreamRelease(struct ArrowArrayStream* stream);
extern void treedbArrowSchemaRelease(struct ArrowSchema* schema);
extern void treedbArrowArrayRelease(struct ArrowArray* array);
#ifdef __cplusplus
}
#endif

static inline const char* treedb_arrow_stream_get_last_error_cb(struct ArrowArrayStream* stream) {
  return treedbArrowStreamGetLastError(stream);
}

static inline void treedb_init_arrow_stream(struct ArrowArrayStream* stream, uintptr_t handle) {
  stream->get_schema = treedbArrowStreamGetSchema;
  stream->get_next = treedbArrowStreamGetNext;
  stream->get_last_error = treedb_arrow_stream_get_last_error_cb;
  stream->release = treedbArrowStreamRelease;
  stream->private_data = (void*)handle;
}

static inline void treedb_set_arrow_schema_release(struct ArrowSchema* schema, uintptr_t handle) {
  schema->private_data = (void*)handle;
  schema->release = treedbArrowSchemaRelease;
}

static inline void treedb_set_arrow_array_release(struct ArrowArray* array, uintptr_t handle) {
  array->private_data = (void*)handle;
  array->release = treedbArrowArrayRelease;
}
*/
import "C"

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"runtime/cgo"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	treedb "treedb.dev"
	tdsql "treedb.dev/sql"
)

type sqlParamJSON struct {
	T string          `json:"t"`
	V json.RawMessage `json:"v"`
}

type sqlColumnJSON struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type sqlExecResultJSON struct {
	RowsAffected int64 `json:"rows_affected"`
}

type sqlQueryResultJSON struct {
	Columns []sqlColumnJSON `json:"columns"`
	Rows    [][]any         `json:"rows"`
}

func decodeSQLParams(raw string) ([]any, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "[]" {
		return nil, nil
	}
	if !strings.HasPrefix(trimmed, "[") {
		return nil, errors.New("treedb: invalid SQL params JSON: expected JSON array")
	}
	var items []sqlParamJSON
	if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
		return nil, fmt.Errorf("treedb: invalid SQL params JSON: %w", err)
	}
	out := make([]any, len(items))
	for i, item := range items {
		isNull := len(bytes.TrimSpace(item.V)) == 0 || bytes.Equal(bytes.TrimSpace(item.V), []byte("null"))
		switch item.T {
		case "null":
			out[i] = nil
		case "bool":
			if isNull {
				return nil, fmt.Errorf("treedb: param[%d] bool cannot be null", i)
			}
			var v bool
			if err := json.Unmarshal(item.V, &v); err != nil {
				return nil, fmt.Errorf("treedb: param[%d] bool: %w", i, err)
			}
			out[i] = v
		case "int64":
			if isNull {
				return nil, fmt.Errorf("treedb: param[%d] int64 cannot be null", i)
			}
			var v int64
			if err := json.Unmarshal(item.V, &v); err != nil {
				return nil, fmt.Errorf("treedb: param[%d] int64: %w", i, err)
			}
			out[i] = v
		case "float64":
			if isNull {
				return nil, fmt.Errorf("treedb: param[%d] float64 cannot be null", i)
			}
			var v float64
			if err := json.Unmarshal(item.V, &v); err != nil {
				return nil, fmt.Errorf("treedb: param[%d] float64: %w", i, err)
			}
			out[i] = v
		case "string":
			if isNull {
				return nil, fmt.Errorf("treedb: param[%d] string cannot be null", i)
			}
			var v string
			if err := json.Unmarshal(item.V, &v); err != nil {
				return nil, fmt.Errorf("treedb: param[%d] string: %w", i, err)
			}
			out[i] = v
		case "bytes":
			if isNull {
				return nil, fmt.Errorf("treedb: param[%d] bytes cannot be null", i)
			}
			var s string
			if err := json.Unmarshal(item.V, &s); err != nil {
				return nil, fmt.Errorf("treedb: param[%d] bytes: %w", i, err)
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, fmt.Errorf("treedb: param[%d] invalid base64: %w", i, err)
			}
			out[i] = b
		case "vec_f32":
			if isNull {
				return nil, fmt.Errorf("treedb: param[%d] vec_f32 cannot be null", i)
			}
			var rawVec []*float32
			if err := json.Unmarshal(item.V, &rawVec); err != nil {
				return nil, fmt.Errorf("treedb: param[%d] vec_f32: %w", i, err)
			}
			v := make([]float32, len(rawVec))
			for j, elem := range rawVec {
				if elem == nil {
					return nil, fmt.Errorf("treedb: param[%d] vec_f32[%d] cannot be null", i, j)
				}
				v[j] = *elem
			}
			out[i] = v
		default:
			return nil, fmt.Errorf("treedb: param[%d] unsupported type tag %q", i, item.T)
		}
	}
	return out, nil
}

type jsonFloat64 float64

func (f jsonFloat64) MarshalJSON() ([]byte, error) {
	s := strconv.FormatFloat(float64(f), 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return []byte(s), nil
}

func encodeSQLCell(v any) any {
	switch x := v.(type) {
	case nil, bool, int64, string:
		return x
	case float64:
		if math.IsNaN(x) {
			return map[string]string{"t": "float", "v": "NaN"}
		}
		if math.IsInf(x, 1) {
			return map[string]string{"t": "float", "v": "Inf"}
		}
		if math.IsInf(x, -1) {
			return map[string]string{"t": "float", "v": "-Inf"}
		}
		return jsonFloat64(x)
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case float32:
		return encodeSQLCell(float64(x))
	case []byte:
		return map[string]string{
			"t": "bytes",
			"v": base64.StdEncoding.EncodeToString(x),
		}
	default:
		return fmt.Sprint(x)
	}
}

func skipSQLSpaceAndComments(s string) string {
	for {
		s = strings.TrimLeft(s, " \t\r\n\f\v")
		if strings.HasPrefix(s, "--") {
			if idx := strings.IndexByte(s, '\n'); idx >= 0 {
				s = s[idx+1:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "/*") {
			if idx := strings.Index(s[2:], "*/"); idx >= 0 {
				s = s[idx+4:]
				continue
			}
			return ""
		}
		return s
	}
}

func nextSQLKeyword(s string) (kw, rest string) {
	s = skipSQLSpaceAndComments(s)
	if s == "" {
		return "", ""
	}
	end := 0
	for end < len(s) {
		ch := s[end]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' {
			end++
			continue
		}
		break
	}
	if end == 0 {
		return "", s[1:]
	}
	return strings.ToUpper(s[:end]), s[end:]
}

func splitSQLStatements(s string) []string {
	var stmts []string
	start := 0
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if ch == '\'' || ch == '"' || ch == '`' {
			quote := ch
			i++
			for i < len(s) {
				if s[i] == quote {
					if i+1 < len(s) && s[i+1] == quote {
						i += 2
						continue
					}
					break
				}
				i++
			}
			continue
		}
		if ch == '$' {
			// PostgreSQL dollar-quoted string literal: $tag$...$tag$
			j := i + 1
			for j < len(s) && ((s[j] >= 'a' && s[j] <= 'z') || (s[j] >= 'A' && s[j] <= 'Z') || (s[j] >= '0' && s[j] <= '9') || s[j] == '_') {
				j++
			}
			if j < len(s) && s[j] == '$' {
				delim := s[i : j+1]
				if end := strings.Index(s[j+1:], delim); end >= 0 {
					i = j + 1 + end + len(delim) - 1
					continue
				}
				i = len(s)
				break
			}
		}
		if ch == '-' && i+1 < len(s) && s[i+1] == '-' {
			i += 2
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '/' && i+1 < len(s) && s[i+1] == '*' {
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			i++
			continue
		}
		if ch == ';' {
			if stmt := strings.TrimSpace(s[start:i]); stmt != "" {
				stmts = append(stmts, stmt)
			}
			start = i + 1
		}
	}
	if tail := strings.TrimSpace(s[start:]); tail != "" {
		stmts = append(stmts, tail)
	}
	return stmts
}

func isStandaloneTxControl(sqlText string) bool {
	for _, stmt := range splitSQLStatements(sqlText) {
		first, rest := nextSQLKeyword(stmt)
		switch first {
		case "BEGIN", "COMMIT", "ROLLBACK", "END":
			return true
		case "START":
			second, _ := nextSQLKeyword(rest)
			if second == "TRANSACTION" {
				return true
			}
		}
	}
	return false
}

func isReadOnlyExplain(rest string) bool {
	analyze := false
	cur := skipSQLSpaceAndComments(rest)
	if strings.HasPrefix(cur, "(") {
		depth := 0
		end := -1
		for i := 0; i < len(cur); i++ {
			switch cur[i] {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					end = i
				}
			}
			if end >= 0 {
				break
			}
		}
		if end < 0 {
			return false
		}
		opts := cur[1:end]
		cur = skipSQLSpaceAndComments(cur[end+1:])
		for _, opt := range strings.Split(opts, ",") {
			k, rem := nextSQLKeyword(opt)
			if k == "ANALYZE" || k == "ANALYSE" {
				val, _ := nextSQLKeyword(rem)
				if val == "" || val == "TRUE" || val == "ON" || val == "1" {
					analyze = true
				}
			}
		}
	} else {
		for {
			kw, next := nextSQLKeyword(cur)
			switch kw {
			case "ANALYZE", "ANALYSE":
				analyze = true
				cur = next
				continue
			case "VERBOSE", "COSTS", "SETTINGS", "GENERIC_PLAN", "BUFFERS", "WAL", "TIMING", "SUMMARY", "MEMORY", "QUERY", "PLAN":
				cur = next
				continue
			}
			break
		}
	}
	if !analyze {
		return true
	}
	target, _ := nextSQLKeyword(cur)
	switch target {
	case "SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "VALUES":
		return true
	default:
		return false
	}
}

func isReadOnlyParsedStmt(stmt tdsql.Stmt) bool {
	switch s := stmt.(type) {
	case *tdsql.SelectStmt:
		return true
	case *tdsql.ExplainDMLStmt:
		return s.Options == nil || !s.Options.Analyze
	case *tdsql.ShowTablesStmt, *tdsql.ShowCreateTableStmt, *tdsql.ShowSearchPathStmt:
		return true
	case *tdsql.MultiStmt:
		for _, raw := range s.RawStmts {
			if !isReadOnlySQL(raw) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func isReadOnlySQL(sqlText string) bool {
	trimmedAll := skipSQLSpaceAndComments(sqlText)
	if trimmedAll == "" {
		return true
	}
	if parsed, err := tdsql.Parse(trimmedAll); err == nil {
		return isReadOnlyParsedStmt(parsed)
	}
	stmts := splitSQLStatements(sqlText)
	if len(stmts) == 0 {
		return true
	}
	for _, stmt := range stmts {
		trimmed := skipSQLSpaceAndComments(stmt)
		if trimmed == "" {
			continue
		}
		if parsed, err := tdsql.Parse(trimmed); err == nil {
			if !isReadOnlyParsedStmt(parsed) {
				return false
			}
			continue
		}
		// Fallback for session-level read queries intercepted before tdsql.Parse
		// (e.g., SHOW <setting>, DESCRIBE/DESC) or malformed EXPLAIN forms.
		first, rest := nextSQLKeyword(trimmed)
		switch first {
		case "SHOW", "DESCRIBE", "DESC":
		case "EXPLAIN":
			if !isReadOnlyExplain(rest) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (h *dbHandle) withSQLDB(fn func(*sql.DB) (int32, error)) (int32, error) {
	h.mu.RLock()
	if h.closed || (h.db == nil && h.backend == nil) {
		h.mu.RUnlock()
		return statusErrClosed, errors.New("treedb: database is closed")
	}
	if sqlDB := h.sqlDB; sqlDB != nil {
		defer h.mu.RUnlock()
		return fn(sqlDB)
	}
	h.mu.RUnlock()

	if _, code, err := h.ensureSQLDB(); err != nil {
		return code, err
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed || (h.db == nil && h.backend == nil) || h.sqlDB == nil {
		return statusErrClosed, errors.New("treedb: database is closed")
	}
	return fn(h.sqlDB)
}

func (h *dbHandle) withArrowSQLDB(fn func(*sql.DB) (int32, error)) (int32, error) {
	h.mu.RLock()
	if h.closed || (h.db == nil && h.backend == nil) {
		h.mu.RUnlock()
		return statusErrClosed, errors.New("treedb: database is closed")
	}
	useMain := h.maxScanDocs > 0 || h.maxMemoryBytes > 0
	if useMain && h.sqlDB != nil {
		defer h.mu.RUnlock()
		return fn(h.sqlDB)
	}
	if !useMain && h.arrowSQLDB != nil {
		defer h.mu.RUnlock()
		return fn(h.arrowSQLDB)
	}
	h.mu.RUnlock()

	if _, code, err := h.ensureArrowSQLDB(); err != nil {
		return code, err
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed || (h.db == nil && h.backend == nil) {
		return statusErrClosed, errors.New("treedb: database is closed")
	}
	target := h.arrowSQLDB
	if h.maxScanDocs > 0 || h.maxMemoryBytes > 0 {
		target = h.sqlDB
	}
	if target == nil {
		return statusErrClosed, errors.New("treedb: database is closed")
	}
	return fn(target)
}

//export treedb_sql_exec_json
func treedb_sql_exec_json(rawDB C.uint64_t, sqlText *C.char, paramsJSON *C.char, outJSON **C.char, outErr **C.char) C.int32_t {
	if outJSON != nil {
		*outJSON = nil
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if sqlText == nil {
			return statusErrInvalidArg, errors.New("treedb: sql is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if err.Error() == "treedb: closed handle" || strings.Contains(strings.ToLower(err.Error()), "closed") {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		query := C.GoString(sqlText)
		if isStandaloneTxControl(query) {
			return statusErrUnsupported, errors.New("treedb: standalone transaction control statements (BEGIN/COMMIT/ROLLBACK/START TRANSACTION) are unsupported on pooled C ABI calls in v1")
		}
		if h.isReadOnly() {
			return statusErrUnsupported, errReadOnly
		}
		var paramsRaw string
		if paramsJSON != nil {
			paramsRaw = C.GoString(paramsJSON)
		}
		params, err := decodeSQLParams(paramsRaw)
		if err != nil {
			return statusErrInvalidArg, err
		}
		return h.withSQLDB(func(sqlDB *sql.DB) (int32, error) {
			res, err := sqlDB.ExecContext(context.Background(), query, params...)
			if err != nil {
				return statusErrSQL, err
			}
			affected, err := res.RowsAffected()
			if err != nil {
				affected = -1
			}
			buf, err := json.Marshal(sqlExecResultJSON{RowsAffected: affected})
			if err != nil {
				return statusErrInternal, err
			}
			writeOutCString(string(buf), outJSON)
			return statusOK, nil
		})
	}))
}

//export treedb_sql_query_json
func treedb_sql_query_json(rawDB C.uint64_t, sqlText *C.char, paramsJSON *C.char, outJSON **C.char, outErr **C.char) C.int32_t {
	if outJSON != nil {
		*outJSON = nil
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if sqlText == nil {
			return statusErrInvalidArg, errors.New("treedb: sql is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if err.Error() == "treedb: closed handle" || strings.Contains(strings.ToLower(err.Error()), "closed") {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		query := C.GoString(sqlText)
		if isStandaloneTxControl(query) {
			return statusErrUnsupported, errors.New("treedb: standalone transaction control statements (BEGIN/COMMIT/ROLLBACK/START TRANSACTION) are unsupported on pooled C ABI calls in v1")
		}
		var paramsRaw string
		if paramsJSON != nil {
			paramsRaw = C.GoString(paramsJSON)
		}
		params, err := decodeSQLParams(paramsRaw)
		if err != nil {
			return statusErrInvalidArg, err
		}
		return h.withSQLDB(func(sqlDB *sql.DB) (int32, error) {
			if h.readOnly && !isReadOnlySQL(query) {
				return statusErrUnsupported, errReadOnly
			}
			rows, err := sqlDB.QueryContext(context.Background(), query, params...)
			if err != nil {
				return statusErrSQL, err
			}
			defer func() { _ = rows.Close() }()

			colTypes, err := rows.ColumnTypes()
			if err != nil {
				return statusErrSQL, err
			}
			cols := make([]sqlColumnJSON, len(colTypes))
			for i, ct := range colTypes {
				cols[i] = sqlColumnJSON{
					Name: ct.Name(),
					Type: ct.DatabaseTypeName(),
				}
			}

			outRows := make([][]any, 0)
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			for rows.Next() {
				if err := rows.Scan(ptrs...); err != nil {
					return statusErrSQL, err
				}
				row := make([]any, len(cols))
				for i, v := range vals {
					row[i] = encodeSQLCell(v)
				}
				outRows = append(outRows, row)
			}
			if err := rows.Err(); err != nil {
				return statusErrSQL, err
			}
			buf, err := json.Marshal(sqlQueryResultJSON{
				Columns: cols,
				Rows:    outRows,
			})
			if err != nil {
				return statusErrInternal, err
			}
			writeOutCString(string(buf), outJSON)
			return statusOK, nil
		})
	}))
}

const (
	colMagic              = "TDBC"
	colFormatVersion      = uint32(1)
	colKindMixed     byte = 0
	colKindInt64     byte = 1
	colKindFloat64   byte = 2
	colKindBool      byte = 3
	colKindUTF8      byte = 4
	colKindBytes     byte = 5
	colKindUint64    byte = 6
)

type colBuilder struct {
	name       string
	colType    string
	kind       byte
	hasNulls   bool
	nullBitmap []byte
	i64        []int64
	u64        []uint64
	f64        []float64
	b          []byte
	offsets    []uint32
	data       []byte
}

func isUnsignedSQLType(colType string) bool {
	t := strings.ToUpper(strings.TrimSpace(colType))
	return strings.Contains(t, "UINT") || strings.Contains(t, "UBIGINT") ||
		strings.Contains(t, "USMALLINT") || strings.Contains(t, "UTINYINT") ||
		strings.Contains(t, "UNSIGNED")
}

func defaultColKind(colType string) byte {
	t := strings.ToUpper(colType)
	switch {
	case isUnsignedSQLType(t):
		return colKindUint64
	case strings.Contains(t, "INT"):
		return colKindInt64
	case strings.Contains(t, "DOUBLE"), strings.Contains(t, "FLOAT"), strings.Contains(t, "REAL"),
		strings.Contains(t, "DECIMAL"), strings.Contains(t, "NUMERIC"):
		return colKindFloat64
	case strings.Contains(t, "BOOL"):
		return colKindBool
	case strings.Contains(t, "BYTE"), strings.Contains(t, "BLOB"), strings.Contains(t, "BIN"):
		return colKindBytes
	default:
		return colKindUTF8
	}
}

func (c *colBuilder) markNull(rowIdx int) {
	c.hasNulls = true
	byteIdx := rowIdx >> 3
	if byteIdx >= len(c.nullBitmap) {
		need := byteIdx + 1
		if need > cap(c.nullBitmap) {
			newCap := cap(c.nullBitmap) * 2
			if newCap < need {
				newCap = need
			}
			grow := make([]byte, need, newCap)
			copy(grow, c.nullBitmap)
			c.nullBitmap = grow
		} else {
			oldLen := len(c.nullBitmap)
			c.nullBitmap = c.nullBitmap[:need]
			clear(c.nullBitmap[oldLen:])
		}
	}
	c.nullBitmap[byteIdx] |= 1 << uint(rowIdx&7)
	switch c.kind {
	case colKindInt64:
		c.i64 = append(c.i64, 0)
	case colKindUint64:
		c.u64 = append(c.u64, 0)
	case colKindFloat64:
		c.f64 = append(c.f64, 0)
	case colKindBool:
		c.b = append(c.b, 0)
	case colKindUTF8, colKindBytes:
		c.offsets = append(c.offsets, uint32(len(c.data)))
	}
}

func (c *colBuilder) ensureKind(want byte, rowIdx int) error {
	if c.kind == colKindMixed {
		c.kind = want
		switch want {
		case colKindInt64:
			c.i64 = make([]int64, rowIdx)
		case colKindUint64:
			c.u64 = make([]uint64, rowIdx)
		case colKindFloat64:
			c.f64 = make([]float64, rowIdx)
		case colKindBool:
			c.b = make([]byte, rowIdx)
		case colKindUTF8, colKindBytes:
			c.offsets = make([]uint32, rowIdx+1)
		}
		return nil
	}
	if c.kind != want {
		return fmt.Errorf("treedb: mixed runtime types in column %q", c.name)
	}
	return nil
}

func (c *colBuilder) appendSignedOrUnsigned(x int64, rowIdx int) error {
	if (c.kind == colKindUint64 || (c.kind == colKindMixed && isUnsignedSQLType(c.colType))) && x >= 0 {
		if err := c.ensureKind(colKindUint64, rowIdx); err != nil {
			return err
		}
		c.u64 = append(c.u64, uint64(x))
		return nil
	}
	if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
		return err
	}
	c.i64 = append(c.i64, x)
	return nil
}

func (c *colBuilder) appendValue(v any, rowIdx int) error {
	if v == nil {
		c.markNull(rowIdx)
		return nil
	}
	switch x := v.(type) {
	case int64:
		return c.appendSignedOrUnsigned(x, rowIdx)
	case int:
		return c.appendSignedOrUnsigned(int64(x), rowIdx)
	case int32:
		return c.appendSignedOrUnsigned(int64(x), rowIdx)
	case int16:
		return c.appendSignedOrUnsigned(int64(x), rowIdx)
	case int8:
		return c.appendSignedOrUnsigned(int64(x), rowIdx)
	case uint32:
		if c.kind == colKindUint64 || (c.kind == colKindMixed && isUnsignedSQLType(c.colType)) {
			if err := c.ensureKind(colKindUint64, rowIdx); err != nil {
				return err
			}
			c.u64 = append(c.u64, uint64(x))
			return nil
		}
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case uint16:
		if c.kind == colKindUint64 || (c.kind == colKindMixed && isUnsignedSQLType(c.colType)) {
			if err := c.ensureKind(colKindUint64, rowIdx); err != nil {
				return err
			}
			c.u64 = append(c.u64, uint64(x))
			return nil
		}
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case uint8:
		if c.kind == colKindUint64 || (c.kind == colKindMixed && isUnsignedSQLType(c.colType)) {
			if err := c.ensureKind(colKindUint64, rowIdx); err != nil {
				return err
			}
			c.u64 = append(c.u64, uint64(x))
			return nil
		}
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case uint64:
		if c.kind == colKindInt64 {
			if x > math.MaxInt64 {
				return fmt.Errorf("treedb: uint64 overflow in column %q", c.name)
			}
			c.i64 = append(c.i64, int64(x))
			return nil
		}
		if err := c.ensureKind(colKindUint64, rowIdx); err != nil {
			return err
		}
		c.u64 = append(c.u64, x)
	case float64:
		if err := c.ensureKind(colKindFloat64, rowIdx); err != nil {
			return err
		}
		c.f64 = append(c.f64, x)
	case float32:
		if err := c.ensureKind(colKindFloat64, rowIdx); err != nil {
			return err
		}
		c.f64 = append(c.f64, float64(x))
	case bool:
		if err := c.ensureKind(colKindBool, rowIdx); err != nil {
			return err
		}
		if x {
			c.b = append(c.b, 1)
		} else {
			c.b = append(c.b, 0)
		}
	case string:
		if c.kind == colKindUint64 || (c.kind == colKindMixed && isUnsignedSQLType(c.colType)) {
			if u, err := strconv.ParseUint(x, 10, 64); err == nil {
				if err := c.ensureKind(colKindUint64, rowIdx); err != nil {
					return err
				}
				c.u64 = append(c.u64, u)
				return nil
			}
		}
		if err := c.ensureKind(colKindUTF8, rowIdx); err != nil {
			return err
		}
		if len(c.data)+len(x) > math.MaxInt32 {
			return fmt.Errorf("treedb: utf8 payload exceeds 2 GiB in column %q", c.name)
		}
		c.data = append(c.data, x...)
		c.offsets = append(c.offsets, uint32(len(c.data)))
	case []byte:
		if err := c.ensureKind(colKindBytes, rowIdx); err != nil {
			return err
		}
		if len(c.data)+len(x) > math.MaxInt32 {
			return fmt.Errorf("treedb: bytes payload exceeds 2 GiB in column %q", c.name)
		}
		c.data = append(c.data, x...)
		c.offsets = append(c.offsets, uint32(len(c.data)))
	default:
		return fmt.Errorf("treedb: unsupported runtime type %T in column %q", v, c.name)
	}
	return nil
}

func encodeColumnBatch(cols []*colBuilder, numRows int) ([]byte, error) {
	if numRows < 0 || numRows > math.MaxUint32 {
		return nil, fmt.Errorf("treedb: row count %d out of range", numRows)
	}
	bitmapLen := (numRows + 7) / 8
	totalSize := 16 // magic[4] + version(u32) + num_cols(u32) + num_rows(u32)
	for _, c := range cols {
		if c.kind == colKindMixed {
			c.kind = defaultColKind(c.colType)
		}
		totalSize += 4 + len(c.name) + 4 + len(c.colType) + 1 + 1
		if c.hasNulls {
			totalSize += bitmapLen
		}
		switch c.kind {
		case colKindInt64, colKindUint64, colKindFloat64:
			totalSize += numRows * 8
		case colKindBool:
			totalSize += numRows
		case colKindUTF8, colKindBytes:
			totalSize += (numRows+1)*4 + len(c.data)
		}
	}
	if totalSize > math.MaxInt32 {
		return nil, fmt.Errorf("treedb: binary column batch size %d exceeds 2 GiB", totalSize)
	}

	out := make([]byte, totalSize)
	pos := 0
	copy(out[pos:pos+4], colMagic)
	pos += 4
	binary.LittleEndian.PutUint32(out[pos:pos+4], colFormatVersion)
	pos += 4
	binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(len(cols)))
	pos += 4
	binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(numRows))
	pos += 4

	for _, c := range cols {
		binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(len(c.name)))
		pos += 4
		copy(out[pos:pos+len(c.name)], c.name)
		pos += len(c.name)

		binary.LittleEndian.PutUint32(out[pos:pos+4], uint32(len(c.colType)))
		pos += 4
		copy(out[pos:pos+len(c.colType)], c.colType)
		pos += len(c.colType)

		out[pos] = c.kind
		pos++
		if c.hasNulls {
			out[pos] = 1
			pos++
			copy(out[pos:pos+len(c.nullBitmap)], c.nullBitmap)
			pos += bitmapLen
		} else {
			out[pos] = 0
			pos++
		}

		switch c.kind {
		case colKindInt64:
			for _, v := range c.i64 {
				binary.LittleEndian.PutUint64(out[pos:pos+8], uint64(v))
				pos += 8
			}
			// Handle all-NULL / empty-slice case where c.i64 wasn't grown.
			if len(c.i64) < numRows {
				pos += (numRows - len(c.i64)) * 8
			}
		case colKindUint64:
			for _, v := range c.u64 {
				binary.LittleEndian.PutUint64(out[pos:pos+8], v)
				pos += 8
			}
			if len(c.u64) < numRows {
				pos += (numRows - len(c.u64)) * 8
			}
		case colKindFloat64:
			for _, v := range c.f64 {
				binary.LittleEndian.PutUint64(out[pos:pos+8], math.Float64bits(v))
				pos += 8
			}
			if len(c.f64) < numRows {
				pos += (numRows - len(c.f64)) * 8
			}
		case colKindBool:
			copy(out[pos:pos+len(c.b)], c.b)
			pos += numRows
		case colKindUTF8, colKindBytes:
			for _, off := range c.offsets {
				binary.LittleEndian.PutUint32(out[pos:pos+4], off)
				pos += 4
			}
			if len(c.offsets) < numRows+1 {
				pos += (numRows + 1 - len(c.offsets)) * 4
			}
			copy(out[pos:pos+len(c.data)], c.data)
			pos += len(c.data)
		}
	}
	return out, nil
}

func querySQLColumnsBytes(sqlDB *sql.DB, query string, params []any) ([]byte, int32, error) {
	rows, err := sqlDB.QueryContext(context.Background(), query, params...)
	if err != nil {
		return nil, statusErrSQL, err
	}
	defer func() { _ = rows.Close() }()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		return nil, statusErrSQL, err
	}
	cols := make([]*colBuilder, len(colTypes))
	for i, ct := range colTypes {
		cols[i] = &colBuilder{
			name:    ct.Name(),
			colType: ct.DatabaseTypeName(),
		}
	}

	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}

	numRows := 0
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, statusErrSQL, err
		}
		for i, v := range vals {
			if err := cols[i].appendValue(v, numRows); err != nil {
				return nil, statusErrUnsupported, err
			}
		}
		numRows++
	}
	if err := rows.Err(); err != nil {
		return nil, statusErrSQL, err
	}
	buf, err := encodeColumnBatch(cols, numRows)
	if err != nil {
		return nil, statusErrUnsupported, err
	}
	return buf, statusOK, nil
}

//export treedb_sql_query_columns
func treedb_sql_query_columns(rawDB C.uint64_t, sqlText *C.char, paramsJSON *C.char, outBuf **C.uint8_t, outLen *C.size_t, outErr **C.char) C.int32_t {
	if outBuf != nil {
		*outBuf = nil
	}
	if outLen != nil {
		*outLen = 0
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if sqlText == nil {
			return statusErrInvalidArg, errors.New("treedb: sql is required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if err.Error() == "treedb: closed handle" || strings.Contains(strings.ToLower(err.Error()), "closed") {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		query := C.GoString(sqlText)
		if isStandaloneTxControl(query) {
			return statusErrUnsupported, errors.New("treedb: standalone transaction control statements (BEGIN/COMMIT/ROLLBACK/START TRANSACTION) are unsupported on pooled C ABI calls in v1")
		}
		var paramsRaw string
		if paramsJSON != nil {
			paramsRaw = C.GoString(paramsJSON)
		}
		params, err := decodeSQLParams(paramsRaw)
		if err != nil {
			return statusErrInvalidArg, err
		}
		return h.withSQLDB(func(sqlDB *sql.DB) (int32, error) {
			if h.readOnly && !isReadOnlySQL(query) {
				return statusErrUnsupported, errReadOnly
			}
			buf, code, err := querySQLColumnsBytes(sqlDB, query, params)
			if err != nil {
				return code, err
			}
			writeOutBytes(buf, outBuf, outLen)
			return statusOK, nil
		})
	}))
}

// ============================================================================
// Arrow C Data Interface (ArrowArrayStream) backed by sql.QueryColumnBatches
// ============================================================================

type arrowLeakCounters struct {
	streamAllocs   int64
	streamReleases int64
	schemaAllocs   int64
	schemaReleases int64
	arrayAllocs    int64
	arrayReleases  int64
	bufferAllocs   int64
	bufferReleases int64
}

var (
	arrowStreamAllocs   atomic.Int64
	arrowStreamReleases atomic.Int64
	arrowSchemaAllocs   atomic.Int64
	arrowSchemaReleases atomic.Int64
	arrowArrayAllocs    atomic.Int64
	arrowArrayReleases  atomic.Int64
	arrowBufferAllocs   atomic.Int64
	arrowBufferReleases atomic.Int64
)

func getArrowLeakCounters() arrowLeakCounters {
	return arrowLeakCounters{
		streamAllocs:   arrowStreamAllocs.Load(),
		streamReleases: arrowStreamReleases.Load(),
		schemaAllocs:   arrowSchemaAllocs.Load(),
		schemaReleases: arrowSchemaReleases.Load(),
		arrayAllocs:    arrowArrayAllocs.Load(),
		arrayReleases:  arrowArrayReleases.Load(),
		bufferAllocs:   arrowBufferAllocs.Load(),
		bufferReleases: arrowBufferReleases.Load(),
	}
}

func resetArrowLeakCounters() {
	arrowStreamAllocs.Store(0)
	arrowStreamReleases.Store(0)
	arrowSchemaAllocs.Store(0)
	arrowSchemaReleases.Store(0)
	arrowArrayAllocs.Store(0)
	arrowArrayReleases.Store(0)
	arrowBufferAllocs.Store(0)
	arrowBufferReleases.Store(0)
}

func arrowAllocBytes(n int) unsafe.Pointer {
	if n <= 0 {
		return nil
	}
	p := C.malloc(C.size_t(n))
	if p == nil {
		panic("treedb: out of memory allocating Arrow C buffer")
	}
	arrowBufferAllocs.Add(1)
	return p
}

func arrowAllocCopy(src unsafe.Pointer, n int) unsafe.Pointer {
	if n <= 0 || src == nil {
		return nil
	}
	p := arrowAllocBytes(n)
	C.memcpy(p, src, C.size_t(n))
	return p
}

func arrowAllocCString(s string) *C.char {
	p := C.CString(s)
	if p == nil {
		panic("treedb: out of memory allocating Arrow C string")
	}
	arrowBufferAllocs.Add(1)
	return p
}

func arrowFreePtr(p unsafe.Pointer) {
	if p != nil {
		C.free(p)
		arrowBufferReleases.Add(1)
	}
}

func arrowFormatForKind(kind tdsql.ColumnBatchKind) (string, error) {
	switch kind {
	case tdsql.ColumnBatchInt64:
		return "l", nil
	case tdsql.ColumnBatchUint64:
		return "L", nil
	case tdsql.ColumnBatchFloat64:
		return "g", nil
	case tdsql.ColumnBatchBool:
		return "b", nil
	case tdsql.ColumnBatchUTF8:
		return "u", nil
	case tdsql.ColumnBatchBytes:
		return "z", nil
	default:
		return "", fmt.Errorf("treedb: unsupported Arrow column batch kind %d", kind)
	}
}

func arrowFormatForSQLType(sqlType string) string {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	switch {
	case isUnsignedSQLType(t):
		return "L"
	case strings.Contains(t, "INT"):
		return "l"
	case strings.Contains(t, "DOUBLE") || strings.Contains(t, "FLOAT") || strings.Contains(t, "REAL") ||
		strings.Contains(t, "DECIMAL") || strings.Contains(t, "NUMERIC"):
		return "g"
	case strings.Contains(t, "BOOL"):
		return "b"
	case strings.Contains(t, "BYTE") || strings.Contains(t, "BLOB") || strings.Contains(t, "BIN"):
		return "z"
	default:
		return "u"
	}
}

type arrowColSchema struct {
	name   string
	format string
}

type arrowOwnedColumn struct {
	rows      int64
	nullCount int64
	buffers   []unsafe.Pointer
}

type arrowOwnedBatch struct {
	rows int64
	cols []arrowOwnedColumn
}

func (b *arrowOwnedBatch) freeBuffers() {
	if b == nil {
		return
	}
	for i := range b.cols {
		for _, p := range b.cols[i].buffers {
			arrowFreePtr(p)
		}
		b.cols[i].buffers = nil
	}
	b.cols = nil
}

func countArrowNulls(validity []byte, rows int) int64 {
	if len(validity) == 0 || rows <= 0 {
		return 0
	}
	fullBytes := rows >> 3
	if fullBytes > len(validity) {
		fullBytes = len(validity)
	}
	valid := 0
	for i := 0; i < fullBytes; i++ {
		valid += bits.OnesCount8(validity[i])
	}
	if rem := rows & 7; rem != 0 && fullBytes < len(validity) {
		mask := byte((1 << uint(rem)) - 1)
		valid += bits.OnesCount8(validity[fullBytes] & mask)
	}
	nulls := rows - valid
	if nulls < 0 {
		return 0
	}
	return int64(nulls)
}

func copyColumnBatchToOwned(batch *tdsql.ColumnBatch) (*arrowOwnedBatch, []arrowColSchema, error) {
	rows := batch.Rows
	owned := &arrowOwnedBatch{
		rows: int64(rows),
		cols: make([]arrowOwnedColumn, len(batch.Columns)),
	}
	schemas := make([]arrowColSchema, len(batch.Columns))

	for i := range batch.Columns {
		vec := &batch.Columns[i]
		format, err := arrowFormatForKind(vec.Kind)
		if err != nil {
			owned.freeBuffers()
			return nil, nil, err
		}
		schemas[i] = arrowColSchema{
			name:   vec.Name,
			format: format,
		}

		var validityPtr unsafe.Pointer
		var nullCount int64
		if vec.HasNulls && len(vec.Validity) > 0 {
			validityPtr = arrowAllocCopy(unsafe.Pointer(&vec.Validity[0]), len(vec.Validity))
			nullCount = countArrowNulls(vec.Validity, rows)
		}

		col := arrowOwnedColumn{
			rows:      int64(rows),
			nullCount: nullCount,
		}

		switch vec.Kind {
		case tdsql.ColumnBatchInt64:
			var valPtr unsafe.Pointer
			if len(vec.Int64s) > 0 {
				valPtr = arrowAllocCopy(unsafe.Pointer(&vec.Int64s[0]), len(vec.Int64s)*8)
			}
			col.buffers = []unsafe.Pointer{validityPtr, valPtr}
		case tdsql.ColumnBatchUint64:
			var valPtr unsafe.Pointer
			if len(vec.Uint64s) > 0 {
				valPtr = arrowAllocCopy(unsafe.Pointer(&vec.Uint64s[0]), len(vec.Uint64s)*8)
			}
			col.buffers = []unsafe.Pointer{validityPtr, valPtr}
		case tdsql.ColumnBatchFloat64:
			var valPtr unsafe.Pointer
			if len(vec.Float64s) > 0 {
				valPtr = arrowAllocCopy(unsafe.Pointer(&vec.Float64s[0]), len(vec.Float64s)*8)
			}
			col.buffers = []unsafe.Pointer{validityPtr, valPtr}
		case tdsql.ColumnBatchBool:
			var valPtr unsafe.Pointer
			if len(vec.Bools) > 0 {
				valPtr = arrowAllocCopy(unsafe.Pointer(&vec.Bools[0]), len(vec.Bools))
			}
			col.buffers = []unsafe.Pointer{validityPtr, valPtr}
		case tdsql.ColumnBatchUTF8, tdsql.ColumnBatchBytes:
			var offPtr unsafe.Pointer
			if len(vec.Offsets) > 0 {
				offPtr = arrowAllocCopy(unsafe.Pointer(&vec.Offsets[0]), len(vec.Offsets)*4)
			}
			var dataPtr unsafe.Pointer
			if len(vec.Data) > 0 {
				dataPtr = arrowAllocCopy(unsafe.Pointer(&vec.Data[0]), len(vec.Data))
			}
			col.buffers = []unsafe.Pointer{validityPtr, offPtr, dataPtr}
		default:
			arrowFreePtr(validityPtr)
			owned.freeBuffers()
			return nil, nil, fmt.Errorf("treedb: unsupported Arrow column batch kind %d", vec.Kind)
		}
		owned.cols[i] = col
	}
	return owned, schemas, nil
}

type arrowSchemaPrivate struct {
	format      *C.char
	name        *C.char
	childrenPtr unsafe.Pointer // []*C.struct_ArrowSchema
	childrenArr unsafe.Pointer // []C.struct_ArrowSchema (only on root)
	nChildren   int
}

type arrowArrayPrivate struct {
	buffersPtr  unsafe.Pointer // []unsafe.Pointer
	rawBuffers  []unsafe.Pointer
	childrenPtr unsafe.Pointer // []*C.struct_ArrowArray
	childrenArr unsafe.Pointer // []C.struct_ArrowArray (only on root)
	nChildren   int
}

func fillArrowSchema(out *C.struct_ArrowSchema, cols []arrowColSchema) {
	n := len(cols)
	rootPriv := &arrowSchemaPrivate{
		format:    arrowAllocCString("+s"),
		nChildren: n,
	}

	out.format = rootPriv.format
	out.name = nil
	out.metadata = nil
	out.flags = 0
	out.n_children = C.int64_t(n)
	out.dictionary = nil

	if n > 0 {
		ptrSize := int(unsafe.Sizeof((*C.struct_ArrowSchema)(nil)))
		structSize := int(unsafe.Sizeof(C.struct_ArrowSchema{}))
		rootPriv.childrenPtr = arrowAllocBytes(n * ptrSize)
		rootPriv.childrenArr = arrowAllocBytes(n * structSize)
		ptrs := unsafe.Slice((**C.struct_ArrowSchema)(rootPriv.childrenPtr), n)
		structs := unsafe.Slice((*C.struct_ArrowSchema)(rootPriv.childrenArr), n)

		for i, c := range cols {
			cs := &structs[i]
			cPriv := &arrowSchemaPrivate{
				format: arrowAllocCString(c.format),
				name:   arrowAllocCString(c.name),
			}
			cs.format = cPriv.format
			cs.name = cPriv.name
			cs.metadata = nil
			cs.flags = C.ARROW_FLAG_NULLABLE
			cs.n_children = 0
			cs.children = nil
			cs.dictionary = nil
			C.treedb_set_arrow_schema_release(cs, C.uintptr_t(cgo.NewHandle(cPriv)))
			arrowSchemaAllocs.Add(1)
			ptrs[i] = cs
		}
		out.children = (**C.struct_ArrowSchema)(rootPriv.childrenPtr)
	} else {
		out.children = nil
	}

	C.treedb_set_arrow_schema_release(out, C.uintptr_t(cgo.NewHandle(rootPriv)))
	arrowSchemaAllocs.Add(1)
}

func fillArrowArray(out *C.struct_ArrowArray, batch *arrowOwnedBatch) {
	n := len(batch.cols)
	ptrSize := int(unsafe.Sizeof(unsafe.Pointer(nil)))

	rootBufsPtr := arrowAllocBytes(ptrSize)
	*(*unsafe.Pointer)(rootBufsPtr) = nil

	rootPriv := &arrowArrayPrivate{
		buffersPtr: rootBufsPtr,
		nChildren:  n,
	}

	out.length = C.int64_t(batch.rows)
	out.null_count = 0
	out.offset = 0
	out.n_buffers = 1
	out.n_children = C.int64_t(n)
	out.buffers = (*unsafe.Pointer)(rootBufsPtr)
	out.dictionary = nil

	if n > 0 {
		arrPtrSize := int(unsafe.Sizeof((*C.struct_ArrowArray)(nil)))
		arrStructSize := int(unsafe.Sizeof(C.struct_ArrowArray{}))
		rootPriv.childrenPtr = arrowAllocBytes(n * arrPtrSize)
		rootPriv.childrenArr = arrowAllocBytes(n * arrStructSize)
		ptrs := unsafe.Slice((**C.struct_ArrowArray)(rootPriv.childrenPtr), n)
		structs := unsafe.Slice((*C.struct_ArrowArray)(rootPriv.childrenArr), n)

		for i := range batch.cols {
			src := &batch.cols[i]
			ca := &structs[i]
			nb := len(src.buffers)
			bufsPtr := arrowAllocBytes(nb * ptrSize)
			bufsSlice := unsafe.Slice((*unsafe.Pointer)(bufsPtr), nb)
			copy(bufsSlice, src.buffers)

			cPriv := &arrowArrayPrivate{
				buffersPtr: bufsPtr,
				rawBuffers: src.buffers,
			}
			src.buffers = nil

			ca.length = C.int64_t(src.rows)
			ca.null_count = C.int64_t(src.nullCount)
			ca.offset = 0
			ca.n_buffers = C.int64_t(nb)
			ca.n_children = 0
			ca.buffers = (*unsafe.Pointer)(bufsPtr)
			ca.children = nil
			ca.dictionary = nil
			C.treedb_set_arrow_array_release(ca, C.uintptr_t(cgo.NewHandle(cPriv)))
			arrowArrayAllocs.Add(1)
			ptrs[i] = ca
		}
		out.children = (**C.struct_ArrowArray)(rootPriv.childrenPtr)
	} else {
		out.children = nil
	}

	batch.cols = nil
	C.treedb_set_arrow_array_release(out, C.uintptr_t(cgo.NewHandle(rootPriv)))
	arrowArrayAllocs.Add(1)
}

//export treedbArrowSchemaRelease
func treedbArrowSchemaRelease(schema *C.struct_ArrowSchema) {
	if schema == nil || schema.release == nil {
		return
	}
	schema.release = nil
	if schema.private_data != nil {
		h := cgo.Handle(schema.private_data)
		schema.private_data = nil
		if priv, ok := h.Value().(*arrowSchemaPrivate); ok && priv != nil {
			if priv.nChildren > 0 && priv.childrenPtr != nil {
				ptrs := unsafe.Slice((**C.struct_ArrowSchema)(priv.childrenPtr), priv.nChildren)
				for _, child := range ptrs {
					if child != nil && child.release != nil {
						treedbArrowSchemaRelease(child)
					}
				}
			}
			arrowFreePtr(priv.childrenArr)
			arrowFreePtr(priv.childrenPtr)
			arrowFreePtr(unsafe.Pointer(priv.format))
			arrowFreePtr(unsafe.Pointer(priv.name))
		}
		h.Delete()
	}
	schema.format = nil
	schema.name = nil
	schema.children = nil
	schema.n_children = 0
	arrowSchemaReleases.Add(1)
}

//export treedbArrowArrayRelease
func treedbArrowArrayRelease(array *C.struct_ArrowArray) {
	if array == nil || array.release == nil {
		return
	}
	array.release = nil
	if array.private_data != nil {
		h := cgo.Handle(array.private_data)
		array.private_data = nil
		if priv, ok := h.Value().(*arrowArrayPrivate); ok && priv != nil {
			if priv.nChildren > 0 && priv.childrenPtr != nil {
				ptrs := unsafe.Slice((**C.struct_ArrowArray)(priv.childrenPtr), priv.nChildren)
				for _, child := range ptrs {
					if child != nil && child.release != nil {
						treedbArrowArrayRelease(child)
					}
				}
			}
			for _, bp := range priv.rawBuffers {
				arrowFreePtr(bp)
			}
			priv.rawBuffers = nil
			arrowFreePtr(priv.buffersPtr)
			arrowFreePtr(priv.childrenArr)
			arrowFreePtr(priv.childrenPtr)
		}
		h.Delete()
	}
	array.buffers = nil
	array.children = nil
	array.n_children = 0
	arrowArrayReleases.Add(1)
}

type arrowStreamState struct {
	mu sync.Mutex

	parent *dbHandle
	ctx    context.Context
	cancel context.CancelFunc

	batchCh chan *arrowOwnedBatch
	doneCh  chan struct{}

	schemaCols []arrowColSchema
	firstBatch *arrowOwnedBatch
	streamErr  error
	closedErr  error
	lastErr    *C.char
	released   bool
}

func (s *arrowStreamState) setLastErrorLocked(err error) {
	if s.lastErr != nil {
		arrowFreePtr(unsafe.Pointer(s.lastErr))
		s.lastErr = nil
	}
	if err != nil {
		s.lastErr = arrowAllocCString(err.Error())
	}
}

func (s *arrowStreamState) clearLastErrorLocked() {
	if s.lastErr != nil {
		arrowFreePtr(unsafe.Pointer(s.lastErr))
		s.lastErr = nil
	}
}

func (s *arrowStreamState) cancelForDBClose() {
	s.mu.Lock()
	if s.closedErr == nil {
		s.closedErr = treedb.ErrClosed
	}
	cancel := s.cancel
	doneCh := s.doneCh
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if doneCh != nil {
		<-doneCh
	}
	if s.parent != nil {
		s.parent.unregisterArrowStream(s)
	}
}

func (s *arrowStreamState) release() {
	s.mu.Lock()
	if s.released {
		s.mu.Unlock()
		return
	}
	s.released = true
	cancel := s.cancel
	fb := s.firstBatch
	s.firstBatch = nil
	s.clearLastErrorLocked()
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if fb != nil {
		fb.freeBuffers()
	}
	if s.doneCh != nil {
		<-s.doneCh
	}
	if s.parent != nil {
		s.parent.unregisterArrowStream(s)
	}
	if s.batchCh != nil {
		for {
			select {
			case b, ok := <-s.batchCh:
				if !ok {
					return
				}
				if b != nil {
					b.freeBuffers()
				}
			default:
				return
			}
		}
	}
}

//export treedbArrowStreamGetSchema
func treedbArrowStreamGetSchema(stream *C.struct_ArrowArrayStream, out *C.struct_ArrowSchema) C.int {
	if stream == nil || stream.private_data == nil || out == nil {
		return C.EINVAL
	}
	*out = C.struct_ArrowSchema{}
	h := cgo.Handle(stream.private_data)
	st, ok := h.Value().(*arrowStreamState)
	if !ok || st == nil {
		return C.EINVAL
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.released {
		st.setLastErrorLocked(errors.New("treedb: arrow stream is released"))
		return C.EINVAL
	}
	st.clearLastErrorLocked()
	fillArrowSchema(out, st.schemaCols)
	return 0
}

//export treedbArrowStreamGetNext
func treedbArrowStreamGetNext(stream *C.struct_ArrowArrayStream, out *C.struct_ArrowArray) C.int {
	if stream == nil || stream.private_data == nil || out == nil {
		return C.EINVAL
	}
	*out = C.struct_ArrowArray{}
	h := cgo.Handle(stream.private_data)
	st, ok := h.Value().(*arrowStreamState)
	if !ok || st == nil {
		return C.EINVAL
	}

	st.mu.Lock()
	if st.released {
		st.setLastErrorLocked(errors.New("treedb: arrow stream is released"))
		st.mu.Unlock()
		return C.EINVAL
	}
	st.clearLastErrorLocked()
	if st.firstBatch != nil {
		b := st.firstBatch
		st.firstBatch = nil
		st.mu.Unlock()
		fillArrowArray(out, b)
		return 0
	}
	batchCh := st.batchCh
	st.mu.Unlock()

	if batchCh == nil {
		return 0
	}

	b, more := <-batchCh
	if more && b != nil {
		fillArrowArray(out, b)
		return 0
	}

	// Channel closed: check terminal error.
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.streamErr != nil {
		st.setLastErrorLocked(st.streamErr)
		return C.EIO
	}
	return 0
}

//export treedbArrowStreamGetLastError
func treedbArrowStreamGetLastError(stream *C.struct_ArrowArrayStream) *C.char {
	if stream == nil || stream.private_data == nil {
		return nil
	}
	h := cgo.Handle(stream.private_data)
	st, ok := h.Value().(*arrowStreamState)
	if !ok || st == nil {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.lastErr
}

//export treedbArrowStreamRelease
func treedbArrowStreamRelease(stream *C.struct_ArrowArrayStream) {
	if stream == nil || stream.release == nil {
		return
	}
	stream.release = nil
	if stream.private_data != nil {
		h := cgo.Handle(stream.private_data)
		stream.private_data = nil
		if st, ok := h.Value().(*arrowStreamState); ok && st != nil {
			st.release()
		}
		h.Delete()
	}
	arrowStreamReleases.Add(1)
}

type arrowFirstEvent struct {
	batch   *arrowOwnedBatch
	schemas []arrowColSchema
	err     error
	done    bool
}

func startArrowStreamProducer(parent *dbHandle, sqlDB *sql.DB, query string, params []any) (*arrowStreamState, <-chan arrowFirstEvent, int32, error) {
	// QueryColumnBatches only supports unparenthesized SELECT statements.
	// Driver-handled session queries (e.g., SHOW max_memory_bytes) and other
	// non-SELECT forms return statusErrUnsupported immediately so callers can
	// transparently fall back to query_columns.
	if first, _ := nextSQLKeyword(query); first != "SELECT" {
		return nil, nil, statusErrUnsupported, tdsql.ErrColumnStreamUnsupported
	}

	ctx, cancel := context.WithCancel(context.Background())
	batchCh := make(chan *arrowOwnedBatch, 16)
	doneCh := make(chan struct{})
	firstCh := make(chan arrowFirstEvent, 1)

	st := &arrowStreamState{
		parent:  parent,
		ctx:     ctx,
		cancel:  cancel,
		batchCh: batchCh,
		doneCh:  doneCh,
	}
	if parent != nil && !parent.registerArrowStream(st) {
		cancel()
		return nil, nil, statusErrClosed, treedb.ErrClosed
	}

	go func() {
		defer func() {
			close(doneCh)
			if parent != nil {
				parent.unregisterArrowStream(st)
			}
		}()
		defer close(batchCh)

		var (
			firstMu   sync.Mutex
			sentFirst bool
		)
		err := tdsql.QueryColumnBatchesWithOptions(ctx, sqlDB, query, params, tdsql.ColumnStreamOptions{
			ConcurrentEmit: true,
		}, func(batch *tdsql.ColumnBatch) error {
			if batch == nil {
				return nil
			}
			owned, schemas, copyErr := copyColumnBatchToOwned(batch)
			if copyErr != nil {
				return copyErr
			}
			firstMu.Lock()
			isFirst := !sentFirst
			if isFirst {
				sentFirst = true
			}
			firstMu.Unlock()
			if isFirst {
				firstCh <- arrowFirstEvent{batch: owned, schemas: schemas}
				return nil
			}
			select {
			case batchCh <- owned:
				return nil
			case <-ctx.Done():
				owned.freeBuffers()
				return ctx.Err()
			}
		})

		if !sentFirst {
			if err != nil {
				firstCh <- arrowFirstEvent{err: err, done: true}
				return
			}
			// Empty result set (0 rows, 0 emits): fetch column schema via database/sql
			// inside the cancellable producer goroutine so DB close can interrupt it.
			rows, qErr := sqlDB.QueryContext(ctx, query, params...)
			if qErr != nil {
				firstCh <- arrowFirstEvent{err: qErr, done: true}
				return
			}
			colTypes, ctErr := rows.ColumnTypes()
			_ = rows.Close()
			if ctErr != nil {
				firstCh <- arrowFirstEvent{err: ctErr, done: true}
				return
			}
			cols := make([]arrowColSchema, len(colTypes))
			for i, ct := range colTypes {
				cols[i] = arrowColSchema{
					name:   ct.Name(),
					format: arrowFormatForSQLType(ct.DatabaseTypeName()),
				}
			}
			firstCh <- arrowFirstEvent{schemas: cols, done: true}
			return
		}
		if err != nil {
			st.mu.Lock()
			if errors.Is(err, context.Canceled) {
				if st.closedErr != nil && st.streamErr == nil {
					st.streamErr = st.closedErr
				}
			} else if st.streamErr == nil {
				st.streamErr = err
			}
			st.mu.Unlock()
		}
	}()

	return st, firstCh, statusOK, nil
}

func finishOpenArrowStream(st *arrowStreamState, firstCh <-chan arrowFirstEvent) (*arrowStreamState, int32, error) {
	ev := <-firstCh
	if ev.done {
		st.cancel()
		<-st.doneCh
		if ev.err != nil {
			if errors.Is(ev.err, tdsql.ErrColumnStreamUnsupported) {
				return nil, statusErrUnsupported, ev.err
			}
			if errors.Is(ev.err, context.Canceled) {
				st.mu.Lock()
				cerr := st.closedErr
				st.mu.Unlock()
				if cerr != nil {
					return nil, statusErrClosed, cerr
				}
			}
			return nil, statusErrSQL, ev.err
		}
		st.mu.Lock()
		st.schemaCols = ev.schemas
		st.batchCh = nil
		st.mu.Unlock()
		return st, statusOK, nil
	}

	st.mu.Lock()
	st.schemaCols = ev.schemas
	st.firstBatch = ev.batch
	st.mu.Unlock()
	return st, statusOK, nil
}

//export treedb_sql_query_arrow_stream
func treedb_sql_query_arrow_stream(rawDB C.uint64_t, sqlText *C.char, paramsJSON *C.char, outStream *C.struct_ArrowArrayStream, outErr **C.char) C.int32_t {
	if outStream != nil {
		*outStream = C.struct_ArrowArrayStream{}
	}
	return C.int32_t(runExport(outErr, func() (int32, error) {
		if sqlText == nil || outStream == nil {
			return statusErrInvalidArg, errors.New("treedb: sql and out_stream are required")
		}
		h, err := lookupHandle[*dbHandle](rawDB)
		if err != nil {
			if err.Error() == "treedb: closed handle" || strings.Contains(strings.ToLower(err.Error()), "closed") {
				return statusErrClosed, err
			}
			return statusErrInvalidArg, err
		}
		query := C.GoString(sqlText)
		if isStandaloneTxControl(query) {
			return statusErrUnsupported, errors.New("treedb: standalone transaction control statements (BEGIN/COMMIT/ROLLBACK/START TRANSACTION) are unsupported on pooled C ABI calls in v1")
		}
		var paramsRaw string
		if paramsJSON != nil {
			paramsRaw = C.GoString(paramsJSON)
		}
		params, err := decodeSQLParams(paramsRaw)
		if err != nil {
			return statusErrInvalidArg, err
		}
		var (
			st      *arrowStreamState
			firstCh <-chan arrowFirstEvent
		)
		code, err := h.withArrowSQLDB(func(sqlDB *sql.DB) (int32, error) {
			if h.readOnly && !isReadOnlySQL(query) {
				return statusErrUnsupported, errReadOnly
			}
			var sErr error
			var sCode int32
			st, firstCh, sCode, sErr = startArrowStreamProducer(h, sqlDB, query, params)
			return sCode, sErr
		})
		if err != nil {
			return code, err
		}
		// Wait for the first batch outside h.mu.RLock so dbHandle.close() can
		// immediately cancel and join the registered producer without blocking.
		st, code, err = finishOpenArrowStream(st, firstCh)
		if err != nil {
			return code, err
		}
		C.treedb_init_arrow_stream(outStream, C.uintptr_t(cgo.NewHandle(st)))
		arrowStreamAllocs.Add(1)
		return statusOK, nil
	}))
}

// Test helpers (Go _test.go files cannot import "C" directly).
func cStringForTest(s string) *C.char {
	return C.CString(s)
}

func freeCStringForTest(p *C.char) {
	if p != nil {
		C.free(unsafe.Pointer(p))
	}
}

func newArrowStreamStructForTest() *C.struct_ArrowArrayStream {
	return &C.struct_ArrowArrayStream{}
}

func arrowStreamGetSchemaForTest(s *C.struct_ArrowArrayStream) (*C.struct_ArrowSchema, int) {
	out := &C.struct_ArrowSchema{}
	rc := treedbArrowStreamGetSchema(s, out)
	return out, int(rc)
}

func arrowStreamGetNextForTest(s *C.struct_ArrowArrayStream) (*C.struct_ArrowArray, int, bool) {
	out := &C.struct_ArrowArray{}
	rc := treedbArrowStreamGetNext(s, out)
	return out, int(rc), out.release != nil
}

func arrowStreamGetLastErrorForTest(s *C.struct_ArrowArrayStream) string {
	p := treedbArrowStreamGetLastError(s)
	if p == nil {
		return ""
	}
	return C.GoString(p)
}

func arrowStreamReleaseForTest(s *C.struct_ArrowArrayStream) {
	treedbArrowStreamRelease(s)
}

func arrowSchemaReleaseForTest(s *C.struct_ArrowSchema) {
	treedbArrowSchemaRelease(s)
}

func arrowArrayReleaseForTest(a *C.struct_ArrowArray) {
	treedbArrowArrayRelease(a)
}

func arrowSchemaChildInfoForTest(s *C.struct_ArrowSchema, idx int) (name, format string) {
	ptrs := unsafe.Slice((**C.struct_ArrowSchema)(s.children), int(s.n_children))
	c := ptrs[idx]
	if c.name != nil {
		name = C.GoString(c.name)
	}
	if c.format != nil {
		format = C.GoString(c.format)
	}
	return name, format
}

func arrowArrayChildInfoForTest(a *C.struct_ArrowArray, idx int) (length, nullCount, nBuffers int64, bufs []unsafe.Pointer) {
	ptrs := unsafe.Slice((**C.struct_ArrowArray)(a.children), int(a.n_children))
	c := ptrs[idx]
	nb := int(c.n_buffers)
	raw := unsafe.Slice((*unsafe.Pointer)(c.buffers), nb)
	out := make([]unsafe.Pointer, nb)
	copy(out, raw)
	return int64(c.length), int64(c.null_count), int64(nb), out
}

func readArrowStreamTestCall(rawDB uint64, sqlStr string, outStream *C.struct_ArrowArrayStream) int32 {
	cs := C.CString(sqlStr)
	defer C.free(unsafe.Pointer(cs))
	return int32(treedb_sql_query_arrow_stream(C.uint64_t(rawDB), cs, nil, outStream, nil))
}
