package main

/*
#include <stdint.h>
#include <stdlib.h>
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
	"strconv"
	"strings"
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
		if ch == '\'' || ch == '"' {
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
)

type colBuilder struct {
	name       string
	colType    string
	kind       byte
	hasNulls   bool
	nullBitmap []byte
	i64        []int64
	f64        []float64
	b          []byte
	offsets    []uint32
	data       []byte
}

func defaultColKind(colType string) byte {
	t := strings.ToUpper(colType)
	switch {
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

func (c *colBuilder) appendValue(v any, rowIdx int) error {
	if v == nil {
		c.markNull(rowIdx)
		return nil
	}
	switch x := v.(type) {
	case int64:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, x)
	case int:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case int32:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case int16:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case int8:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case uint32:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case uint16:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case uint8:
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
	case uint64:
		if x > math.MaxInt64 {
			return fmt.Errorf("treedb: uint64 overflow in column %q", c.name)
		}
		if err := c.ensureKind(colKindInt64, rowIdx); err != nil {
			return err
		}
		c.i64 = append(c.i64, int64(x))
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
		case colKindInt64, colKindFloat64:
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
			buf, code, err := querySQLColumnsBytes(sqlDB, query, params)
			if err != nil {
				return code, err
			}
			writeOutBytes(buf, outBuf, outLen)
			return statusOK, nil
		})
	}))
}
