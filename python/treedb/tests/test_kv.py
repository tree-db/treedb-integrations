import json
import pytest
import treedb


def test_kv_crud_batch_scan_snapshot(tmp_path):
    db_dir = tmp_path / "kv"
    with treedb.open(str(db_dir)) as db:
        assert db.get(b"missing") is None
        db.set(b"empty", b"")
        assert db.get(b"empty") == b""
        db.set(b"k1", b"v1")
        assert db.has(b"k1") is True

        with db.batch() as b:
            b.set(b"a", b"1")
            b.set(b"b", b"2")
            b.set(b"c", b"3")
        assert [k for k, _ in db.scan(start=b"a", end=b"d")] == [b"a", b"b", b"c"]

        with db.snapshot() as snap:
            db.set(b"a", b"99")
            assert snap.get(b"a") == b"1"
            assert db.get(b"a") == b"99"

        db.checkpoint()

    with treedb.open(str(db_dir)) as db2:
        assert db2.get(b"k1") == b"v1"
        assert db2.get(b"b") == b"2"
