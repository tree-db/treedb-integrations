package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

func TestCABI_DBLifecycleAndKV(t *testing.T) {
	dir := t.TempDir()

	// Reject deprecated/invalid profiles.
	for _, bad := range []string{"durable", "fast", "relaxed", "unknown"} {
		opts, _ := json.Marshal(map[string]any{"dir": dir, "profile": bad})
		if _, code, err := openDBFromJSON(string(opts)); err == nil || code != statusErrInvalidArg {
			t.Fatalf("profile %q: got code=%d err=%v, want ERR_INVALID_ARG", bad, code, err)
		}
	}

	// Reject allow_copy_from_file=true with empty copy_from_roots.
	badCopy, _ := json.Marshal(map[string]any{"dir": dir, "allow_copy_from_file": true, "copy_from_roots": []string{}})
	if _, code, err := openDBFromJSON(string(badCopy)); err == nil || code != statusErrInvalidArg {
		t.Fatalf("empty copy_from_roots: got code=%d err=%v, want ERR_INVALID_ARG", code, err)
	}

	opts, _ := json.Marshal(map[string]any{
		"dir":     dir,
		"profile": "command_wal_durable",
		"sizing":  "embedded",
	})
	h, code, err := openDBFromJSON(string(opts))
	if err != nil || code != statusOK {
		t.Fatalf("open: code=%d err=%v", code, err)
	}

	// Second writer on same dir must fail with ERR_LOCKED.
	if _, lcode, lerr := openDBFromJSON(string(opts)); lerr == nil || lcode != statusErrLocked {
		t.Fatalf("second writer: got code=%d err=%v, want ERR_LOCKED", lcode, lerr)
	}

	// Missing vs empty value.
	if got, err := h.db.Get([]byte("missing")); err != nil || got != nil {
		t.Fatalf("missing get: got=%v err=%v", got, err)
	}
	if err := h.db.Set([]byte("empty"), []byte{}); err != nil {
		t.Fatalf("set empty: %v", err)
	}
	if got, err := h.db.Get([]byte("empty")); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty get: got=%#v err=%v", got, err)
	}

	// Basic set/get/batch/snapshot/checkpoint/compact/close/reopen.
	if err := h.db.Set([]byte("a"), []byte("1")); err != nil {
		t.Fatalf("set a: %v", err)
	}
	snap := h.db.AcquireSnapshot()
	if err := h.db.Set([]byte("a"), []byte("2")); err != nil {
		t.Fatalf("overwrite a: %v", err)
	}
	if got, err := snap.Get([]byte("a")); err != nil || !bytes.Equal(got, []byte("1")) {
		t.Fatalf("snapshot isolation failed: got=%q err=%v", got, err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap close: %v", err)
	}
	if err := h.db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := h.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	// Idempotent close.
	if err := h.close(); err != nil {
		t.Fatalf("second close: %v", err)
	}

	// Reopen and verify persistence.
	h2, code, err := openDBFromJSON(string(opts))
	if err != nil || code != statusOK {
		t.Fatalf("reopen: code=%d err=%v", code, err)
	}
	defer func() { _ = h2.close() }()
	if got, err := h2.db.Get([]byte("a")); err != nil || !bytes.Equal(got, []byte("2")) {
		t.Fatalf("reopen get a: got=%q err=%v", got, err)
	}
}

func TestCABI_ReadOnlyOpen(t *testing.T) {
	dir := t.TempDir()
	wOpts, _ := json.Marshal(map[string]any{"dir": dir, "profile": "command_wal_durable", "sizing": "embedded"})
	h, _, err := openDBFromJSON(string(wOpts))
	if err != nil {
		t.Fatalf("open rw: %v", err)
	}
	if err := h.db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("set: %v", err)
	}
	if err := h.close(); err != nil {
		t.Fatalf("close rw: %v", err)
	}

	rOpts, _ := json.Marshal(map[string]any{"dir": dir, "profile": "command_wal_durable", "sizing": "embedded", "read_only": true})
	rh, code, err := openDBFromJSON(string(rOpts))
	if err != nil || code != statusOK {
		t.Fatalf("open ro: code=%d err=%v", code, err)
	}
	defer func() { _ = rh.close() }()
	if got, err := rh.db.Get([]byte("k")); err != nil || !bytes.Equal(got, []byte("v")) {
		t.Fatalf("ro get: got=%q err=%v", got, err)
	}
}

func BenchmarkCABI_GetSet(b *testing.B) {
	dir := b.TempDir()
	opts, _ := json.Marshal(map[string]any{"dir": dir, "profile": "no_wal_fast", "sizing": "embedded"})
	h, _, err := openDBFromJSON(string(opts))
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = h.close() }()
	val := []byte("benchmark-value-payload")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := []byte(fmt.Sprintf("k-%d", i%1024))
		if err := h.db.Set(k, val); err != nil {
			b.Fatal(err)
		}
		if _, err := h.db.Get(k); err != nil {
			b.Fatal(err)
		}
	}
}
