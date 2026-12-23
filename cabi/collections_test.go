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

func TestCABI_ColumnStoreCompactOptionsValidation(t *testing.T) {
	// Empty / whitespace treated as {}.
	opts, runGC, err := parseColumnStoreCompactOptions("")
	if err != nil {
		t.Fatalf("empty opts: %v", err)
	}
	if !runGC {
		t.Fatal("expected run_asset_gc default true")
	}
	if opts.TypedColumnCompression != collections.ColumnStoreTypedColumnCompressionDefault {
		t.Fatalf("unexpected default compression: %q", opts.TypedColumnCompression)
	}

	// Explicit run_asset_gc=false + valid compression/profile.
	opts, runGC, err = parseColumnStoreCompactOptions(`{"merge_insert_only_parts":true,"global_sort_merge":true,"typed_column_compression":"minlz","auto_codec_profile":"density","force":true,"run_asset_gc":false}`)
	if err != nil {
		t.Fatalf("valid opts: %v", err)
	}
	if runGC || !opts.MergeInsertOnlyParts || !opts.GlobalSortMerge || !opts.Force {
		t.Fatalf("unexpected parsed opts: runGC=%v opts=%+v", runGC, opts)
	}
	if string(opts.TypedColumnCompression) != "minlz" || opts.AutoCodecProfile != "density" {
		t.Fatalf("unexpected codec/profile: %q / %q", opts.TypedColumnCompression, opts.AutoCodecProfile)
	}

	// Malformed JSON and invalid enum strings fail closed.
	for _, bad := range []string{
		`{not-json`,
		`{"typed_column_compression":"brotli"}`,
		`{"auto_codec_profile":"turbo"}`,
	} {
		if _, _, err := parseColumnStoreCompactOptions(bad); err == nil {
			t.Fatalf("expected error for invalid opts %s", bad)
		}
	}
}

func TestCABI_ColumnStoreCompactAndGC(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")
	openOpts, _ := json.Marshal(map[string]any{
		"dir":     dataDir,
		"profile": "command_wal_durable",
		"sizing":  "columnar",
	})
	h, code, err := openDBFromJSON(string(openOpts))
	if err != nil || code != statusOK {
		t.Fatalf("open: code=%d err=%v", code, err)
	}
	defer func() { _ = h.close() }()

	sqlDB, scode, err := h.ensureSQLDB()
	if err != nil || scode != statusOK {
		t.Fatalf("ensureSQLDB: code=%d err=%v", scode, err)
	}

	ctx := context.Background()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE events (k BIGINT, ts BIGINT, v TEXT) ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (k, ts)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// Insert multiple small batches so the column store produces multiple parts.
	for b := 0; b < 4; b++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO events (k, ts, v) VALUES (?, ?, ?), (?, ?, ?), (?, ?, ?)`,
			int64(b*10+1), int64(100+b), "alpha",
			int64(b*10+2), int64(200+b), "beta",
			int64(b*10+3), int64(300+b), "gamma",
		); err != nil {
			t.Fatalf("INSERT batch %d: %v", b, err)
		}
	}

	mgr, mcode, err := h.ensureCollectionManager()
	if err != nil || mcode != statusOK {
		t.Fatalf("ensureCollectionManager: code=%d err=%v", mcode, err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	compactOpts, runGC, err := parseColumnStoreCompactOptions(`{"merge_insert_only_parts":true,"global_sort_merge":true,"typed_column_compression":"auto","auto_codec_profile":"balanced","force":true}`)
	if err != nil {
		t.Fatalf("parseColumnStoreCompactOptions: %v", err)
	}
	stats, err := compactColumnStore(ctx, col, compactOpts, runGC)
	if err != nil {
		t.Fatalf("compactColumnStore: %v", err)
	}
	if !stats.Compacted {
		t.Fatalf("expected compacted=true, got stats=%+v", stats)
	}
	if !(stats.PartsAfter <= stats.PartsBefore || (stats.PartsBefore == 0 && stats.PartsAfter == 0)) {
		t.Fatalf("expected parts_after <= parts_before, got before=%d after=%d stats=%+v", stats.PartsBefore, stats.PartsAfter, stats)
	}
	if !stats.AssetGCRan {
		t.Fatalf("expected asset_gc_ran=true, got stats=%+v", stats)
	}
	if stats.AssetGCError != "" {
		t.Fatalf("unexpected asset_gc_error: %q", stats.AssetGCError)
	}

	var cnt int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT: %v", err)
	}
	if cnt != 12 {
		t.Fatalf("got count=%d, want 12", cnt)
	}
}

func TestCABI_ColumnarReadOnlyGuards(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "db")

	// Create and populate columnar table in writable mode first.
	wOpts, _ := json.Marshal(map[string]any{
		"dir":     dataDir,
		"profile": "command_wal_durable",
		"sizing":  "columnar",
	})
	wh, wcode, err := openDBFromJSON(string(wOpts))
	if err != nil || wcode != statusOK {
		t.Fatalf("writable open: code=%d err=%v", wcode, err)
	}
	sqlDB, scode, err := wh.ensureSQLDB()
	if err != nil || scode != statusOK {
		t.Fatalf("ensureSQLDB: code=%d err=%v", scode, err)
	}
	ctx := context.Background()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE events (k BIGINT, ts BIGINT, v TEXT) ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (k, ts)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO events (k, ts, v) VALUES (1, 100, 'alpha'), (2, 200, 'beta')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if err := wh.close(); err != nil {
		t.Fatalf("writable close: %v", err)
	}

	// Reopen columnar DB with read_only=true.
	rOpts, _ := json.Marshal(map[string]any{
		"dir":       dataDir,
		"profile":   "command_wal_durable",
		"sizing":    "columnar",
		"read_only": true,
	})
	rh, rcode, err := openDBFromJSON(string(rOpts))
	if err != nil || rcode != statusOK {
		t.Fatalf("read_only columnar open: code=%d err=%v", rcode, err)
	}
	defer func() { _ = rh.close() }()

	if !rh.isReadOnly() {
		t.Fatal("expected readOnly=true on columnar handle")
	}

	// SELECT must succeed.
	rSQL, rscode, err := rh.ensureSQLDB()
	if err != nil || rscode != statusOK {
		t.Fatalf("read_only ensureSQLDB: code=%d err=%v", rscode, err)
	}
	var cnt int64
	if err := rSQL.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("read_only SELECT COUNT: cnt=%d err=%v, want 2", cnt, err)
	}

	// Query helper must reject mutating SQL in read-only mode.
	if isReadOnlySQL(`INSERT INTO events VALUES (3, 300, 'gamma')`) {
		t.Fatal("isReadOnlySQL(INSERT) = true, want false")
	}
	if isReadOnlySQL(`CREATE TABLE x (a BIGINT)`) {
		t.Fatal("isReadOnlySQL(CREATE) = true, want false")
	}
	if isReadOnlySQL(`DROP TABLE events`) {
		t.Fatal("isReadOnlySQL(DROP) = true, want false")
	}
	if !isReadOnlySQL(`SELECT k, v FROM events`) {
		t.Fatal("isReadOnlySQL(SELECT) = false, want true")
	}
	if !isReadOnlySQL(`/* c */ SELECT COUNT(*) FROM events`) {
		t.Fatal("isReadOnlySQL(commented SELECT) = false, want true")
	}

	// Exported C ABI write/DDL/compact/ingest/checkpoint/compact_storage calls
	// must all reject with statusErrUnsupported.
	rawDB := newHandle(rh)
	defer deleteHandle(rawDB)

	if code := int32(treedb_db_checkpoint(rawDB, nil)); code != statusErrUnsupported {
		t.Fatalf("checkpoint on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	if code := int32(treedb_db_compact_storage(rawDB, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("compact_storage on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	badMeta := cStringForTest(`{"name":"ro_should_fail"}`)
	defer freeCStringForTest(badMeta)
	if code := int32(treedb_collection_create(rawDB, badMeta, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("collection_create on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	badName := cStringForTest("events")
	defer freeCStringForTest(badName)
	if code := int32(treedb_collection_drop(rawDB, badName, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("collection_drop on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	execSQL := cStringForTest(`INSERT INTO events (k, ts, v) VALUES (3, 300, 'no')`)
	defer freeCStringForTest(execSQL)
	if code := int32(treedb_sql_exec_json(rawDB, execSQL, nil, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("sql_exec_json on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	if code := int32(treedb_sql_query_json(rawDB, execSQL, nil, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("sql_query_json(INSERT) on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	if code := int32(treedb_sql_query_columns(rawDB, execSQL, nil, nil, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("sql_query_columns(INSERT) on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	dummyStream := newArrowStreamStructForTest()
	if code := int32(treedb_sql_query_arrow_stream(rawDB, execSQL, nil, dummyStream, nil)); code != statusErrUnsupported {
		t.Fatalf("sql_query_arrow_stream(INSERT) on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}

	// Open collection handle on ro columnar and test insert/delete/compact/ingest guards.
	mgr, _, err := rh.ensureCollectionManager()
	if err != nil {
		t.Fatalf("ensureCollectionManager: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	rawCol := newHandle(&collectionHandle{parent: rh, col: col})
	defer deleteHandle(rawCol)

	if code := int32(treedb_collection_insert(rawCol, nil, 0, nil, 0, nil, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("collection_insert on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	if code := int32(treedb_collection_delete(rawCol, nil, 0, nil)); code != statusErrUnsupported {
		t.Fatalf("collection_delete on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	if code := int32(treedb_collection_column_store_compact(rawCol, nil, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("collection_compact on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
	ingestOpts := cStringForTest(`{"patterns":["/nonexistent/*.jsonl"],"format":"jsonl"}`)
	defer freeCStringForTest(ingestOpts)
	if code := int32(treedb_collection_ingest_files_json(rawCol, ingestOpts, nil, nil)); code != statusErrUnsupported {
		t.Fatalf("collection_ingest on ro columnar: code=%d, want %d", code, statusErrUnsupported)
	}
}
