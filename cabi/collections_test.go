package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/collections"
)

func TestCABI_CollectionsAndJSONLIngest(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")
	opts, _ := json.Marshal(map[string]any{
		"dir":     dataDir,
		"profile": "command_wal_durable",
		"sizing":  "embedded",
	})
	h, code, err := openDBFromJSON(string(opts))
	if err != nil || code != statusOK {
		t.Fatalf("open: code=%d err=%v", code, err)
	}

	mgr, mcode, err := h.ensureCollectionManager()
	if err != nil || mcode != statusOK {
		t.Fatalf("ensureCollectionManager: code=%d err=%v", mcode, err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "events"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert, get, delete.
	id, err := col.Insert([]byte("doc-1"), []byte(`{"_id":"doc-1","msg":"hello"}`))
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if string(id) != "doc-1" {
		t.Fatalf("Insert returned %q, want doc-1", id)
	}
	doc, found, err := col.GetInto([]byte("doc-1"), nil)
	if err != nil || !found || len(doc) == 0 {
		t.Fatalf("GetInto: found=%v len=%d err=%v", found, len(doc), err)
	}
	if err := col.Delete([]byte("doc-1")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, found, err := col.GetInto([]byte("doc-1"), nil); err != nil || found {
		t.Fatalf("after Delete: found=%v err=%v", found, err)
	}

	// Format helper checks ("auto" maps to empty string).
	f, err := parseIngestFormat("auto")
	if err != nil || f != collections.IngestFilesFormatAuto {
		t.Fatalf("parseIngestFormat(auto): got %q err=%v", f, err)
	}
	if _, err := parseIngestFormat("bogus"); err == nil {
		t.Fatal("expected error for bogus ingest format")
	}

	// Ingest JSONL with auto format detection.
	jsonlPath := filepath.Join(dir, "events.jsonl")
	if err := os.WriteFile(jsonlPath, []byte(
		"{\"_id\":\"r1\",\"ts\":1,\"service\":\"api\"}\n"+
			"{\"_id\":\"r2\",\"ts\":2,\"service\":\"api\"}\n"+
			"{\"_id\":\"r3\",\"ts\":3,\"service\":\"web\"}\n",
	), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err := col.IngestFiles(context.Background(), []string{jsonlPath}, collections.IngestFilesOptions{
		Format: f,
	})
	if err != nil || res.RowsInserted != 3 {
		t.Fatalf("IngestFiles jsonl: res=%+v err=%v", res, err)
	}
	if err := h.close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen and verify persistence.
	h2, _, err := openDBFromJSON(string(opts))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = h2.close() }()
	mgr2, _, err := h2.ensureCollectionManager()
	if err != nil {
		t.Fatalf("ensureCollectionManager reopen: %v", err)
	}
	col2, err := mgr2.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection reopen: %v", err)
	}
	if _, found, err := col2.GetInto([]byte("r2"), nil); err != nil || !found {
		t.Fatalf("reopen get r2: found=%v err=%v", found, err)
	}
}

func TestCABI_ReadOnlyRejectsCollections(t *testing.T) {
	dir := t.TempDir()
	wOpts, _ := json.Marshal(map[string]any{"dir": dir, "profile": "command_wal_durable", "sizing": "embedded"})
	h, _, err := openDBFromJSON(string(wOpts))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.close(); err != nil {
		t.Fatal(err)
	}
	rOpts, _ := json.Marshal(map[string]any{"dir": dir, "profile": "command_wal_durable", "sizing": "embedded", "read_only": true})
	rh, _, err := openDBFromJSON(string(rOpts))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rh.close() }()
	if _, code, err := rh.ensureCollectionManager(); err == nil || code != statusErrUnsupported {
		t.Fatalf("read_only collections: got code=%d err=%v, want ERR_UNSUPPORTED", code, err)
	}
}
