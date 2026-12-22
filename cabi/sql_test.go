package main

import (
	"context"
	"encoding/json"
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
