use treedb_embedded::{engine_version, Database, SqlParam};

fn main() -> treedb_embedded::Result<()> {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = Database::open(dir.path().join("demo"))?;
    println!("TreeDB engine: {}", engine_version());

    db.set(b"hello", b"treedb")?;
    println!("KV get(hello) = {:?}", db.get(b"hello")?);

    db.execute(
        "CREATE TABLE notes (_id TEXT PRIMARY KEY, body TEXT NOT NULL) ENGINE = row;",
        &[],
    )?;
    db.execute(
        "INSERT INTO notes (_id, body) VALUES ($1, $2)",
        &[SqlParam::String("n1".into()), SqlParam::String("Embedded Rust works".into())],
    )?;
    let res = db.query("SELECT _id, body FROM notes", &[])?;
    println!("SQL rows = {:?}", res.rows);

    db.close()?;
    Ok(())
}
