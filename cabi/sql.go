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
