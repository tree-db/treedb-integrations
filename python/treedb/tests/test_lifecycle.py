import threading
import pytest
import treedb


def test_lifecycle_locked_closed_and_gil_threads(tmp_path):
    db_dir = tmp_path / "life"
    db = treedb.open(str(db_dir))
    assert treedb.engine_version()

    with pytest.raises(treedb.LockedError):
        treedb.open(str(db_dir))

    db.set(b"shared", b"ok")
    errors = []

    def reader():
        try:
            for _ in range(50):
                assert db.get(b"shared") == b"ok"
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors

    db.close()
    with pytest.raises(treedb.ClosedError):
        db.get(b"shared")
    # Idempotent close.
    db.close()
