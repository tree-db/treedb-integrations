"""DuckDB-style embedded TreeDB bindings for Python (pre-alpha).

TreeDB stores a local **directory** (``index.db``, WAL, value log) with an
exclusive writer lock — not a single file. Once the Go runtime initializes in
process, ``os.fork()`` is unsupported; use ``multiprocessing.get_context("spawn")``.

For networked client access to a running TreeDB document server, use
``treedb-client`` (``python/treedb_client/``) instead.
"""

from ._treedb import (
    ClosedError,
    Collection,
    ConflictError,
    Database,
    InvalidArgumentError,
    LockedError,
    QueryResult,
    SQLError,
    Snapshot,
    TreeDBError,
    TreeDBIOError,
    UnsupportedError,
    WriteBatch,
    engine_version,
    open,
)

__all__ = [
    "ClosedError",
    "Collection",
    "ConflictError",
    "Database",
    "InvalidArgumentError",
    "LockedError",
    "QueryResult",
    "SQLError",
    "Snapshot",
    "TreeDBError",
    "TreeDBIOError",
    "UnsupportedError",
    "WriteBatch",
    "engine_version",
    "open",
]
