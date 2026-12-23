package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestCABI_SQLParamQueryAndCopyFromRoot(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	trustedDir := filepath.Join(base, "trusted")
	untrustedDir := filepath.Join(base, "untrusted")
	if err := os.MkdirAll(trustedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(untrustedDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Empty copy_from_roots with allow_copy_from_file=true must fail closed.
	badOpts, _ := json.Marshal(map[string]any{
		"dir":                  dbDir,
		"profile":              "command_wal_durable",
		"sizing":               "embedded",
		"allow_copy_from_file": true,
		"copy_from_roots":      []string{},
	})
	if _, code, err := openDBFromJSON(string(badOpts)); err == nil || code != statusErrInvalidArg {
		t.Fatalf("empty roots: code=%d err=%v, want ERR_INVALID_ARG", code, err)
	}

	// Valid param decoding + invalid param tag rejection.
	params, err := decodeSQLParams(`[{"t":"int64","v":7},{"t":"string","v":"eng"},{"t":"bool","v":true}]`)
	if err != nil || len(params) != 3 || params[0].(int64) != 7 || params[1].(string) != "eng" || params[2].(bool) != true {
		t.Fatalf("decodeSQLParams: %#v err=%v", params, err)
	}
	if _, err := decodeSQLParams(`[{"t":"bogus","v":1}]`); err == nil {
		t.Fatal("expected error on unknown param tag")
	}
	if _, err := decodeSQLParams(`null`); err == nil {
		t.Fatal("expected error on top-level JSON null params")
	}

	// Finite integral floats must preserve a decimal point so Rust/Python preserve float type.
	fb, err := json.Marshal(encodeSQLCell(float64(1.0)))
	if err != nil || string(fb) != "1.0" {
		t.Fatalf("encodeSQLCell(1.0) marshaled to %q err=%v, want 1.0", string(fb), err)
	}
	if fb32, err := json.Marshal(encodeSQLCell(float32(2.0))); err != nil || string(fb32) != "2.0" {
		t.Fatalf("encodeSQLCell(float32(2.0)) marshaled to %q err=%v, want 2.0", string(fb32), err)
	}

	// Standalone transaction control detection (pooled SQL calls must reject).
	for _, stmt := range []string{
		"BEGIN", "  begin; ", "\fBEGIN", "\vBEGIN", "BEGIN/*c*/", "BEGIN--c",
		"-- note\nSTART TRANSACTION", "START/*c*/TRANSACTION", "/* c */ COMMIT", "ROLLBACK", "END;",
		"INSERT INTO t VALUES (1); BEGIN; INSERT INTO t VALUES (2)",
		"SELECT 'a;b'; ROLLBACK",
	} {
		if !isStandaloneTxControl(stmt) {
			t.Fatalf("isStandaloneTxControl(%q) = false, want true", stmt)
		}
	}
	for _, stmt := range []string{"SELECT 1", "INSERT INTO t VALUES (1)", "SELECT 'BEGIN'", "SELECT 'a; BEGIN'"} {
		if isStandaloneTxControl(stmt) {
			t.Fatalf("isStandaloneTxControl(%q) = true, want false", stmt)
		}
	}

	// Open with trusted COPY FROM root.
	goodOpts, _ := json.Marshal(map[string]any{
		"dir":                  dbDir,
		"profile":              "command_wal_durable",
		"sizing":               "embedded",
		"allow_copy_from_file": true,
		"copy_from_roots":      []string{trustedDir},
	})
	h, code, err := openDBFromJSON(string(goodOpts))
	if err != nil || code != statusOK {
		t.Fatalf("open: code=%d err=%v", code, err)
	}
	sqlDB, scode, err := h.ensureSQLDB()
	if err != nil || scode != statusOK {
		t.Fatalf("ensureSQLDB: code=%d err=%v", scode, err)
	}

	ctx := context.Background()
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE events (
			_id TEXT PRIMARY KEY,
			ts BIGINT NOT NULL,
			service TEXT NOT NULL
		) ENGINE = row;
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO events (_id, ts, service) VALUES ($1, $2, $3)`, "e1", int64(10), "api"); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var cnt int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE service = $1`, "api").Scan(&cnt); err != nil || cnt != 1 {
		t.Fatalf("SELECT COUNT: cnt=%d err=%v", cnt, err)
	}

	// COPY FROM inside trusted root must succeed.
	insideFile := filepath.Join(trustedDir, "good.jsonl")
	if err := os.WriteFile(insideFile, []byte("{\"_id\":\"good\",\"ts\":20,\"service\":\"web\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `COPY events FROM '`+insideFile+`' WITH (FORMAT jsonl)`); err != nil {
		t.Fatalf("COPY FROM inside trusted root failed: %v", err)
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("after in-root COPY: cnt=%d err=%v, want 2", cnt, err)
	}

	// COPY FROM outside trusted root must fail without inserting a row.
	outsideFile := filepath.Join(untrustedDir, "bad.jsonl")
	if err := os.WriteFile(outsideFile, []byte("{\"_id\":\"bad\",\"ts\":1,\"service\":\"x\"}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlDB.ExecContext(ctx, `COPY events FROM '`+outsideFile+`' WITH (FORMAT jsonl)`); err == nil {
		t.Fatal("expected COPY FROM outside trusted root to fail")
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("after out-of-root COPY: cnt=%d err=%v, want 2", cnt, err)
	}

	if err := h.close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen and verify persistence.
	h2, _, err := openDBFromJSON(string(goodOpts))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = h2.close() }()
	sqlDB2, _, err := h2.ensureSQLDB()
	if err != nil {
		t.Fatalf("ensureSQLDB reopen: %v", err)
	}
	cnt = 0
	if err := sqlDB2.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("reopen SELECT COUNT: cnt=%d err=%v, want 2", cnt, err)
	}
}

func TestCABI_SQLQueryColumns(t *testing.T) {
	// 1. Mixed runtime types must return an error so caller falls back to JSON.
	mixed := &colBuilder{name: "m", colType: "ANY"}
	if err := mixed.appendValue(int64(1), 0); err != nil {
		t.Fatalf("first append failed: %v", err)
	}
	if err := mixed.appendValue("two", 1); err == nil {
		t.Fatal("expected mixed-type error on int64 + string")
	}

	// 2. Leading NULLs, all typed kinds, NaN/Inf, bytes, utf8, bool.
	cols := []*colBuilder{
		{name: "i", colType: "BIGINT"},
		{name: "f", colType: "DOUBLE"},
		{name: "b", colType: "BOOLEAN"},
		{name: "s", colType: "TEXT"},
		{name: "raw", colType: "BYTEA"},
		{name: "all_null", colType: "BIGINT"},
	}
	rows := [][]any{
		{nil, math.NaN(), true, nil, []byte{0x01, 0x02}, nil},
		{int64(42), math.Inf(1), false, "hi", nil, nil},
		{int64(-7), math.Inf(-1), nil, "world", []byte{}, nil},
	}
	for rIdx, r := range rows {
		for cIdx, v := range r {
			if err := cols[cIdx].appendValue(v, rIdx); err != nil {
				t.Fatalf("row %d col %d append: %v", rIdx, cIdx, err)
			}
		}
	}
	encoded, err := encodeColumnBatch(cols, len(rows))
	if err != nil {
		t.Fatalf("encodeColumnBatch: %v", err)
	}
	if string(encoded[0:4]) != "TDBC" {
		t.Fatalf("magic = %q, want TDBC", string(encoded[0:4]))
	}
	if got := binary.LittleEndian.Uint32(encoded[4:8]); got != 1 {
		t.Fatalf("version = %d, want 1", got)
	}
	if got := binary.LittleEndian.Uint32(encoded[8:12]); got != 6 {
		t.Fatalf("num_cols = %d, want 6", got)
	}
	if got := binary.LittleEndian.Uint32(encoded[12:16]); got != 3 {
		t.Fatalf("num_rows = %d, want 3", got)
	}

	// Verify round-trip decoding of every column.
	pos := 16
	readU32 := func() uint32 {
		v := binary.LittleEndian.Uint32(encoded[pos : pos+4])
		pos += 4
		return v
	}
	readStr := func() string {
		n := int(readU32())
		s := string(encoded[pos : pos+n])
		pos += n
		return s
	}

	// col 0: i (int64, row 0 null)
	if name, typ := readStr(), readStr(); name != "i" || typ != "BIGINT" {
		t.Fatalf("col0 header = %q %q", name, typ)
	}
	if encoded[pos] != colKindInt64 || encoded[pos+1] != 1 {
		t.Fatalf("col0 kind/nulls = %d/%d", encoded[pos], encoded[pos+1])
	}
	pos += 2
	if bm := encoded[pos]; bm != 0b001 {
		t.Fatalf("col0 bitmap = %03b, want 001", bm)
	}
	pos++
	if v := int64(binary.LittleEndian.Uint64(encoded[pos+8 : pos+16])); v != 42 {
		t.Fatalf("col0[1] = %d, want 42", v)
	}
	if v := int64(binary.LittleEndian.Uint64(encoded[pos+16 : pos+24])); v != -7 {
		t.Fatalf("col0[2] = %d, want -7", v)
	}
	pos += 24

	// col 1: f (float64, no nulls, NaN/+Inf/-Inf)
	if name, typ := readStr(), readStr(); name != "f" || typ != "DOUBLE" {
		t.Fatalf("col1 header = %q %q", name, typ)
	}
	if encoded[pos] != colKindFloat64 || encoded[pos+1] != 0 {
		t.Fatalf("col1 kind/nulls = %d/%d", encoded[pos], encoded[pos+1])
	}
	pos += 2
	f0 := math.Float64frombits(binary.LittleEndian.Uint64(encoded[pos : pos+8]))
	f1 := math.Float64frombits(binary.LittleEndian.Uint64(encoded[pos+8 : pos+16]))
	f2 := math.Float64frombits(binary.LittleEndian.Uint64(encoded[pos+16 : pos+24]))
	if !math.IsNaN(f0) || !math.IsInf(f1, 1) || !math.IsInf(f2, -1) {
		t.Fatalf("col1 floats = %v %v %v", f0, f1, f2)
	}
	pos += 24

	// col 2: b (bool, row 2 null)
	if name, typ := readStr(), readStr(); name != "b" || typ != "BOOLEAN" {
		t.Fatalf("col2 header = %q %q", name, typ)
	}
	if encoded[pos] != colKindBool || encoded[pos+1] != 1 {
		t.Fatalf("col2 kind/nulls = %d/%d", encoded[pos], encoded[pos+1])
	}
	pos += 2
	if encoded[pos] != 0b100 {
		t.Fatalf("col2 bitmap = %03b, want 100", encoded[pos])
	}
	pos++
	if encoded[pos] != 1 || encoded[pos+1] != 0 || encoded[pos+2] != 0 {
		t.Fatalf("col2 bools = %v", encoded[pos:pos+3])
	}
	pos += 3

	// col 3: s (utf8, row 0 null, "hi", "world")
	if name, typ := readStr(), readStr(); name != "s" || typ != "TEXT" {
		t.Fatalf("col3 header = %q %q", name, typ)
	}
	if encoded[pos] != colKindUTF8 || encoded[pos+1] != 1 {
		t.Fatalf("col3 kind/nulls = %d/%d", encoded[pos], encoded[pos+1])
	}
	pos += 2
	if encoded[pos] != 0b001 {
		t.Fatalf("col3 bitmap = %03b, want 001", encoded[pos])
	}
	pos++
	offs := []uint32{readU32(), readU32(), readU32(), readU32()}
	if offs[0] != 0 || offs[1] != 0 || offs[2] != 2 || offs[3] != 7 {
		t.Fatalf("col3 offsets = %v, want [0 0 2 7]", offs)
	}
	if got := string(encoded[pos : pos+7]); got != "hiworld" {
		t.Fatalf("col3 payload = %q, want hiworld", got)
	}
	pos += 7

	// col 4: raw (bytes, row 1 null, {1,2}, {})
	if name, typ := readStr(), readStr(); name != "raw" || typ != "BYTEA" {
		t.Fatalf("col4 header = %q %q", name, typ)
	}
	if encoded[pos] != colKindBytes || encoded[pos+1] != 1 {
		t.Fatalf("col4 kind/nulls = %d/%d", encoded[pos], encoded[pos+1])
	}
	pos += 2
	if encoded[pos] != 0b010 {
		t.Fatalf("col4 bitmap = %03b, want 010", encoded[pos])
	}
	pos++
	roffs := []uint32{readU32(), readU32(), readU32(), readU32()}
	if roffs[0] != 0 || roffs[1] != 2 || roffs[2] != 2 || roffs[3] != 2 {
		t.Fatalf("col4 offsets = %v, want [0 2 2 2]", roffs)
	}
	if encoded[pos] != 0x01 || encoded[pos+1] != 0x02 {
		t.Fatalf("col4 payload = %v, want [1 2]", encoded[pos:pos+2])
	}
	pos += 2

	// col 5: all_null (int64, all 3 rows null)
	if name, typ := readStr(), readStr(); name != "all_null" || typ != "BIGINT" {
		t.Fatalf("col5 header = %q %q", name, typ)
	}
	if encoded[pos] != colKindInt64 || encoded[pos+1] != 1 {
		t.Fatalf("col5 kind/nulls = %d/%d", encoded[pos], encoded[pos+1])
	}
	pos += 2
	if encoded[pos] != 0b111 {
		t.Fatalf("col5 bitmap = %03b, want 111", encoded[pos])
	}
	pos += 1 + 24
	if pos != len(encoded) {
		t.Fatalf("trailing bytes: pos=%d len=%d", pos, len(encoded))
	}

	// 3. Empty result set (0 rows) over live SQL DB.
	dbDir := filepath.Join(t.TempDir(), "db")
	opts, _ := json.Marshal(map[string]any{
		"dir":     dbDir,
		"profile": "command_wal_durable",
		"sizing":  "embedded",
	})
	h, code, err := openDBFromJSON(string(opts))
	if err != nil || code != statusOK {
		t.Fatalf("open: code=%d err=%v", code, err)
	}
	defer func() { _ = h.close() }()
	sqlDB, _, err := h.ensureSQLDB()
	if err != nil {
		t.Fatalf("ensureSQLDB: %v", err)
	}
	ctx := context.Background()
	if _, err := sqlDB.ExecContext(ctx, `
		CREATE TABLE items (
			_id TEXT PRIMARY KEY,
			n BIGINT,
			score DOUBLE,
			active BOOLEAN,
			label TEXT
		) ENGINE = row;
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	emptyBuf, ecode, err := querySQLColumnsBytes(sqlDB, `SELECT n, score, active, label FROM items`, nil)
	if err != nil || ecode != statusOK {
		t.Fatalf("empty querySQLColumnsBytes: code=%d err=%v", ecode, err)
	}
	if got := binary.LittleEndian.Uint32(emptyBuf[12:16]); got != 0 {
		t.Fatalf("empty num_rows = %d, want 0", got)
	}

	if _, err := sqlDB.ExecContext(ctx, `
		INSERT INTO items (_id, n, score, active, label) VALUES
			('a', 10, 1.5, true, 'alpha'),
			('b', NULL, 2.5, false, NULL);
	`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	nonEmptyBuf, ncode, err := querySQLColumnsBytes(sqlDB, `SELECT n, score, active, label FROM items ORDER BY _id`, nil)
	if err != nil || ncode != statusOK {
		t.Fatalf("non-empty querySQLColumnsBytes: code=%d err=%v", ncode, err)
	}
	if got := binary.LittleEndian.Uint32(nonEmptyBuf[8:12]); got != 4 {
		t.Fatalf("non-empty num_cols = %d, want 4", got)
	}
	if got := binary.LittleEndian.Uint32(nonEmptyBuf[12:16]); got != 2 {
		t.Fatalf("non-empty num_rows = %d, want 2", got)
	}
}
