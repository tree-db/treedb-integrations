import pytest
import treedb


def test_sql_param_and_copy_root_denial(tmp_path):
    db_dir = tmp_path / "sql"
    trusted = tmp_path / "trusted"
    untrusted = tmp_path / "untrusted"
    trusted.mkdir()
    untrusted.mkdir()

    with pytest.raises(treedb.InvalidArgumentError):
        treedb.open(str(db_dir), allow_copy_from_file=True, copy_from_roots=[])

    with treedb.open(str(db_dir), allow_copy_from_file=True, copy_from_roots=[str(trusted)]) as db:
        db.execute("CREATE TABLE events (_id TEXT PRIMARY KEY, ts BIGINT NOT NULL, svc TEXT NOT NULL) ENGINE = row;")
        db.execute("INSERT INTO events (_id, ts, svc) VALUES ($1, $2, $3)", ["e1", 42, "api"])
        res = db.execute("SELECT _id, ts FROM events WHERE svc = $1", ["api"])
        assert res.fetchone() == ("e1", 42)
        assert res.fetchone() is None
        assert res.fetchall() == []

        res2 = db.execute("SELECT _id, ts FROM events WHERE svc = $1", ["api"])
        assert res2.fetchall() == [("e1", 42)]
        assert res2.fetchone() is None

        # Tuple params + leading SQL comment.
        res3 = db.execute("/* report */ SELECT _id FROM events WHERE svc = $1", ("api",))
        assert res3.fetchall() == [("e1",)]

        # Reject dict params, out-of-range ints, and non-finite floats/vectors.
        with pytest.raises(treedb.InvalidArgumentError):
            db.execute("SELECT $1", {"id": "e1"})
        with pytest.raises(treedb.InvalidArgumentError):
            db.execute("SELECT $1", [2**63 + 1])
        with pytest.raises(treedb.InvalidArgumentError):
            db.execute("SELECT $1", [float("nan")])
        with pytest.raises(treedb.InvalidArgumentError):
            db.execute("SELECT $1", [[1.0, float("inf")]])

        outside = untrusted / "bad.jsonl"
        outside.write_text('{"_id":"bad","ts":1,"svc":"x"}\n')
        with pytest.raises(treedb.SQLError):
            db.execute(f"COPY events FROM '{outside}' WITH (FORMAT jsonl)")
        db.checkpoint()

    with treedb.open(str(db_dir)) as db2:
        assert db2.execute("SELECT COUNT(*) FROM events").fetchall() == [(1,)]
        batch = db2.execute_columns("SELECT _id, ts FROM events ORDER BY _id")
        assert batch["num_rows"] == 1
        assert len(batch["columns"]) == 2
        c0, c1 = batch["columns"]
        assert c0["name"] == "_id" and c0["kind"] == "utf8" and c0["null_bitmap"] is None
        assert c0["data"] == b"e1"
        assert c1["name"] == "ts" and c1["kind"] == "int64" and c1["null_bitmap"] is None
        assert int.from_bytes(c1["data"], "little", signed=True) == 42


def test_execute_arrow_and_columnar_read_only(tmp_path):
    db_dir = tmp_path / "arrow_col"
    high_u64 = (1 << 63) + 42
    with treedb.open(str(db_dir), sizing="columnar") as db:
        db.execute(
            "CREATE TABLE events ("
            "  i BIGINT, f DOUBLE, b BOOLEAN, s TEXT"
            ") ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (i)"
        )
        db.execute(
            "INSERT INTO events (i, f, b, s) VALUES "
            "(1, 1.5, true, 'alpha'), "
            "(2, NULL, false, 'beta'), "
            "(3, 3.25, NULL, NULL)"
        )
        db.collection("events").compact_column_store()

        # Standard ENGINE = column table with UBIGINT > i64::MAX for direct + fallback parity.
        db.execute(
            "CREATE TABLE u64_events ("
            "  i BIGINT PRIMARY KEY, u UBIGINT NOT NULL"
            ") ENGINE = column ORDER BY (i)"
        )
        db.execute(
            f"INSERT INTO u64_events (i, u) VALUES (1, 1), (2, {high_u64}), (3, 0)"
        )
        db.collection("u64_events").compact_column_store()
        db.checkpoint()

    # Reopen columnar DB read-only: SELECT & parenthesized SELECT work, writes raise UnsupportedError.
    with treedb.open(str(db_dir), sizing="columnar", read_only=True) as ro:
        assert ro.execute("SELECT COUNT(*) FROM events").fetchall() == [(3,)]
        assert ro.execute("(SELECT 1)").fetchall() == [(1,)]
        with pytest.raises(treedb.UnsupportedError):
            ro.execute("INSERT INTO events (i, f, b, s) VALUES (4, 4.0, true, 'x')")
        with pytest.raises(treedb.UnsupportedError):
            ro.checkpoint()

        stream = ro.execute_arrow("SELECT i, f, b, s FROM events")
        pa = pytest.importorskip("pyarrow")
        tbl = pa.table(stream)
        assert tbl.num_rows == 3
        assert tbl.column_names == ["i", "f", "b", "s"]
        assert tbl.to_pydict() == {
            "i": [1, 2, 3],
            "f": [1.5, None, 3.25],
            "b": [True, False, None],
            "s": ["alpha", "beta", None],
        }

        # Consumed stream rejects a second export cleanly.
        with pytest.raises(treedb.ClosedError):
            stream.__arrow_c_stream__()

        # Manual double-release is idempotent.
        s2 = ro.execute_arrow("SELECT i FROM events")
        s2.release()
        s2.release()

        # Filtered query (ErrColumnStreamUnsupported) falls back transparently.
        tbl_filtered = pa.table(ro.execute_arrow("SELECT i, s FROM events WHERE i >= 2 ORDER BY i"))
        assert tbl_filtered.to_pydict() == {"i": [2, 3], "s": ["beta", None]}

        # Unsigned UBIGINT > i64::MAX preserves pa.uint64() on both direct stream and fallback.
        tbl_u64_direct = pa.table(ro.execute_arrow("SELECT i, u FROM u64_events"))
        assert tbl_u64_direct.schema.field("u").type == pa.uint64()
        assert tbl_u64_direct.to_pydict() == {"i": [1, 2, 3], "u": [1, high_u64, 0]}

        tbl_u64_fallback = pa.table(ro.execute_arrow("SELECT i, u FROM u64_events WHERE i >= 2 ORDER BY i"))
        assert tbl_u64_fallback.schema.field("u").type == pa.uint64()
        assert tbl_u64_fallback.to_pydict() == {"i": [2, 3], "u": [high_u64, 0]}
