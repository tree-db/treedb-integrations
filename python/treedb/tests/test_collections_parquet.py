import json
import pytest
import treedb


def test_collections_and_jsonl_ingest(tmp_path):
    db_dir = tmp_path / "col"
    data = tmp_path / "items.jsonl"
    data.write_text('{"_id":"i1","n":1}\n{"_id":"i2","n":2}\n')

    with treedb.open(str(db_dir)) as db:
        with db.create_collection(json.dumps({"name": "docs"})) as col:
            assert col.insert(b"d1", b'{"_id":"d1","msg":"hi"}') == b"d1"
            assert col.get(b"d1") is not None
            col.delete(b"d1")
            assert col.get(b"d1") is None

            res = col.ingest_files([str(data)], format="auto")
            assert res["rows_inserted"] == 2
        db.checkpoint()

    with treedb.open(str(db_dir)) as db2:
        with db2.collection("docs") as col2:
            assert col2.get(b"i2") is not None


def test_sql_column_store_parquet_compact_and_reopen(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    parquet_path = tmp_path / "hits.parquet"
    table = pa.table(
        {
            "k": pa.array([2, 1, 2, 1, 3, 2], type=pa.int64()),
            "ts": pa.array([20, 10, 21, 11, 30, 22], type=pa.int64()),
            "v": pa.array(["b", "a", "b2", "a2", "c", "b3"], type=pa.string()),
        }
    )
    pq.write_table(table, str(parquet_path))

    db_dir = tmp_path / "hits_db"
    with treedb.open(
        str(db_dir),
        sizing="columnar",
        allow_copy_from_file=True,
        copy_from_roots=[str(tmp_path)],
    ) as db:
        db.execute(
            "CREATE TABLE hits (k BIGINT, ts BIGINT, v TEXT) "
            "ENGINE = column WITH (omit_primary_key_index = true) ORDER BY (k, ts)"
        )
        db.execute(f"COPY hits FROM '{parquet_path}' WITH (FORMAT parquet)")

        with db.collection("hits") as col:
            stats = col.compact_column_store(
                merge_insert_only_parts=True,
                global_sort_merge=True,
                typed_column_compression="auto",
                auto_codec_profile="balanced",
                force=True,
                run_asset_gc=True,
            )
            assert stats["compacted"] is True
            assert (
                stats["parts_after"] <= stats["parts_before"]
                or (stats["parts_before"] == 0 and stats["parts_after"] == 0)
            )
            assert stats["asset_gc_ran"] is True
            assert stats["asset_gc_error"] == ""

            with pytest.raises(treedb.InvalidArgumentError):
                col.compact_column_store(typed_column_compression="bogus")
            with pytest.raises(treedb.InvalidArgumentError):
                col.compact_column_store(auto_codec_profile="bogus")
        db.checkpoint()

    with treedb.open(
        str(db_dir),
        sizing="columnar",
        allow_copy_from_file=True,
        copy_from_roots=[str(tmp_path)],
    ) as db2:
        cnt = db2.execute("SELECT COUNT(*) FROM hits").fetchone()
        assert cnt == (6,)
        rows = db2.execute("SELECT k, ts, v FROM hits ORDER BY k, ts").fetchall()
        assert rows == [
            (1, 10, "a"),
            (1, 11, "a2"),
            (2, 20, "b"),
            (2, 21, "b2"),
            (2, 22, "b3"),
            (3, 30, "c"),
        ]
