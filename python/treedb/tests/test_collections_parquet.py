import json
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
