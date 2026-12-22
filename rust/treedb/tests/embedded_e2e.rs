use std::fs;
use treedb_embedded::{Database, IngestOptions, OpenOptions, Profile, Sizing, SqlParam, SqlValue, StatusCode};

#[test]
fn embedded_e2e_kv_collections_sql_and_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let db_dir = tmp.path().join("db");
    let trusted = tmp.path().join("trusted");
    let untrusted = tmp.path().join("untrusted");
    fs::create_dir_all(&trusted).unwrap();
    fs::create_dir_all(&untrusted).unwrap();

    // Empty copy_from_roots must fail closed.
    let bad = Database::open_with_options(
        OpenOptions::new(&db_dir)
            .profile(Profile::CommandWalDurable)
            .sizing(Sizing::Embedded)
            .allow_copy_from_file(true),
    );
    assert_eq!(bad.err().unwrap().code, StatusCode::InvalidArg);

    let opts = OpenOptions::new(&db_dir)
        .profile(Profile::CommandWalDurable)
        .sizing(Sizing::Embedded)
        .allow_copy_from_file(true)
        .copy_from_roots(vec![trusted.clone()]);
    let db = Database::open_with_options(opts.clone()).unwrap();

    // Second writer must fail with Locked.
    assert_eq!(Database::open_with_options(opts.clone()).err().unwrap().code, StatusCode::Locked);

    // KV: missing vs empty value.
    assert_eq!(db.get(b"missing").unwrap(), None);
    db.set(b"empty", b"").unwrap();
    assert_eq!(db.get(b"empty").unwrap(), Some(Vec::new()));
    db.set(b"a", b"1").unwrap();
    assert!(db.has(b"a").unwrap());

    // Batch write.
    let mut batch = db.batch().unwrap();
    batch.set(b"b", b"2").unwrap();
    batch.set(b"c", b"3").unwrap();
    batch.write().unwrap();

    // Snapshot isolation.
    let snap = db.snapshot().unwrap();
    db.set(b"a", b"99").unwrap();
    assert_eq!(snap.get(b"a").unwrap(), Some(b"1".to_vec()));
    snap.close().unwrap();

    // Forward iterator.
    let keys: Vec<Vec<u8>> = db
        .iter(Some(b"a"), Some(b"d"))
        .unwrap()
        .map(|r| r.unwrap().0)
        .collect();
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);

    // Collection + JSONL ingest (format="auto").
    db.create_collection(r#"{"name":"docs"}"#).unwrap();
    let col = db.collection("docs").unwrap();
    let inserted_id = col.insert(b"d1", br#"{"_id":"d1","msg":"hi"}"#).unwrap();
    assert_eq!(inserted_id, b"d1");
    assert!(col.get(b"d1").unwrap().is_some());

    let jsonl = trusted.join("items.jsonl");
    fs::write(
        &jsonl,
        "{\"_id\":\"i1\",\"n\":1}\n{\"_id\":\"i2\",\"n\":2}\n",
    )
    .unwrap();
    let ingest = col
        .ingest_files(&IngestOptions {
            patterns: vec![jsonl.to_string_lossy().into_owned()],
            format: Some("auto".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(ingest.rows_inserted, 2);
    drop(col);

    // SQL DDL, parameterized DML, query, and root-denial.
    db.execute(
        "CREATE TABLE events (_id TEXT PRIMARY KEY, ts BIGINT NOT NULL, svc TEXT NOT NULL) ENGINE = row;",
        &[],
    )
    .unwrap();
    db.execute(
        "INSERT INTO events (_id, ts, svc) VALUES ($1, $2, $3)",
        &[
            SqlParam::String("e1".into()),
            SqlParam::Int64(42),
            SqlParam::String("api".into()),
        ],
    )
    .unwrap();
    let q = db
        .query(
            "SELECT _id, ts FROM events WHERE svc = $1",
            &[SqlParam::String("api".into())],
        )
        .unwrap();
    assert_eq!(q.columns.len(), 2);
    assert_eq!(q.rows, vec![vec![SqlValue::String("e1".into()), SqlValue::Int64(42)]]);

    let outside = untrusted.join("evil.jsonl");
    fs::write(&outside, "{\"_id\":\"bad\",\"ts\":1,\"svc\":\"x\"}\n").unwrap();
    let denied = db.execute(
        &format!("COPY events FROM '{}' WITH (FORMAT jsonl)", outside.display()),
        &[],
    );
    assert!(denied.is_err());

    db.checkpoint().unwrap();
    db.close().unwrap();

    // Reopen and verify persistence.
    let db2 = Database::open_with_options(opts).unwrap();
    assert_eq!(db2.get(b"a").unwrap(), Some(b"99".to_vec()));
    let q2 = db2.query("SELECT COUNT(*) FROM events", &[]).unwrap();
    assert_eq!(q2.rows, vec![vec![SqlValue::Int64(1)]]);
    db2.close().unwrap();
}
