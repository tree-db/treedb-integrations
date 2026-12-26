from __future__ import annotations

import asyncio
import inspect
import json
import shutil
import time
import unittest
from typing import Any, Callable, Coroutine, Optional
from unittest import mock

import _support
from test_client import FixtureServer, SAMPLE_INDEX
from treedb_client import (
    AsyncTreeDBClient,
    BenchmarkVectorIndexOptions,
    Document,
    IndexInfo,
    TreeDBClient,
    TreeDBConfigError,
    TreeDBProtocolError,
    TreeDBTimeoutError,
    TreeDBTransportError,
    UnsupportedError,
)
from treedb_client._async_native import _AsyncNativeConnection
from treedb_client._native import (
    _HEADER,
    _bytes,
    _decode_collection_ref,
    _decode_header,
    _decode_vector,
    _encode_header,
    _read_uint,
    _section,
    _sections,
    _uint,
    _vector,
)


def _encode_string_map(mapping: dict[str, str]) -> bytes:
    parts = [_uint(len(mapping))]
    for key in sorted(mapping):
        parts.append(_bytes(key.encode("utf-8")))
        parts.append(_bytes(mapping[key].encode("utf-8")))
    return b"".join(parts)


DEFAULT_CAPABILITIES = {
    "protocol": "treedb-native-wire",
    "protocol_major": "1",
    "protocol_minor": "1",
    "max_frame_size": str(16 << 20),
    "get_many_versions": "1,2",
    "typed_document_upsert_versions": "1",
    "typed_source_replace_versions": "1",
    "typed_metadata_update_versions": "1",
    "dense_vector_search_versions": "2,3,4",
}


class _AsyncTDB1LoopbackServer:
    """In-process asyncio TCP server speaking TDB1 v1.1 for deterministic tests."""

    def __init__(
        self,
        handler: Callable[[int, int, int, bytes, asyncio.StreamWriter], Coroutine[Any, Any, Optional[bool]]],
    ) -> None:
        self._handler = handler
        self._server: Optional[asyncio.AbstractServer] = None
        self.address: str = ""
        self.connections: int = 0
        self._client_tasks: set[asyncio.Task[Any]] = set()

    async def __aenter__(self) -> _AsyncTDB1LoopbackServer:
        self._server = await asyncio.start_server(self._on_client, "127.0.0.1", 0)
        sock = self._server.sockets[0]
        host, port = sock.getsockname()[:2]
        self.address = f"{host}:{port}"
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        for task in list(self._client_tasks):
            task.cancel()
        if self._client_tasks:
            await asyncio.gather(*self._client_tasks, return_exceptions=True)
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _on_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._client_tasks.add(task)
        conn_num = self.connections + 1
        self.connections = conn_num
        try:
            while True:
                try:
                    raw_hdr = await reader.readexactly(_HEADER.size)
                except asyncio.IncompleteReadError:
                    break
                _, _, frame_type, _, _, request_id, body_len = _decode_header(raw_hdr)
                body = await reader.readexactly(body_len) if body_len else b""
                keep_open = await self._handler(conn_num, frame_type, request_id, body, writer)
                if keep_open is False:
                    break
        except (asyncio.CancelledError, ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
            if task is not None:
                self._client_tasks.discard(task)


async def _write_chunked(writer: asyncio.StreamWriter, data: bytes, chunk_size: int = 3, delay: float = 0.001) -> None:
    for start in range(0, len(data), chunk_size):
        writer.write(data[start : start + chunk_size])
        await writer.drain()
        await asyncio.sleep(delay)


class AsyncTreeDBClientTests(unittest.IsolatedAsyncioTestCase):
    def test_public_method_parity_with_sync_client(self) -> None:
        sync_methods = {
            name
            for name, member in inspect.getmembers(TreeDBClient, predicate=inspect.isfunction)
            if not name.startswith("_") and name != "close"
        }
        async_methods = {
            name
            for name, member in inspect.getmembers(AsyncTreeDBClient, predicate=inspect.isfunction)
            if not name.startswith("_") and name != "aclose"
        }
        self.assertEqual(async_methods, sync_methods)
        for name in sorted(sync_methods):
            with self.subTest(method=name):
                self.assertTrue(inspect.iscoroutinefunction(getattr(AsyncTreeDBClient, name)))
                sync_sig = inspect.signature(getattr(TreeDBClient, name))
                async_sig = inspect.signature(getattr(AsyncTreeDBClient, name))
                self.assertEqual(list(async_sig.parameters), list(sync_sig.parameters))

    def test_async_native_address_and_timeout_validation(self) -> None:
        for bad_addr in ("localhost:7121", "example.com:7121", "[fe80::1%eth0]:7121", "127.0.0.1:0", "127.0.0.1:70000"):
            with self.subTest(address=bad_addr), self.assertRaises(TreeDBConfigError):
                _AsyncNativeConnection(bad_addr, 5.0)
        for bad_timeout in (None, 0, -1.0):
            with self.subTest(timeout=bad_timeout), self.assertRaises(TreeDBConfigError):
                _AsyncNativeConnection("127.0.0.1:7121", bad_timeout)
        conn_v6 = _AsyncNativeConnection("[::1]:7121", 2.0)
        self.assertEqual((conn_v6.host, conn_v6.port), ("::1", 7121))

    async def test_async_context_manager_and_closed_guard(self) -> None:
        routes = {("GET", "/v1/health"): (200, {"status": "ok"}, 0)}
        with FixtureServer(routes) as server:
            async with AsyncTreeDBClient(server.base_url, timeout=5.0) as client:
                self.assertEqual(await client.health(), {"status": "ok"})
            with self.assertRaises(TreeDBTransportError):
                await client.health()

    async def test_concurrent_gather_http_json_and_f32le_nonblocking(self) -> None:
        doc_payload = {"id": "doc-1", "content": "hello", "meta": {"lang": "py"}}
        routes = {
            ("GET", "/v1/health"): (200, {"status": "ok"}, 0.04),
            ("GET", "/v1/indexes/docs"): (200, {"index": SAMPLE_INDEX}, 0.04),
            ("POST", "/v1/indexes/docs/documents/count"): (200, {"index": SAMPLE_INDEX, "count": 42}, 0.04),
            ("POST", "/v1/indexes/docs/documents/filter"): (
                200,
                {"index": SAMPLE_INDEX, "documents": [doc_payload], "matched_count": 1},
                0.04,
            ),
            ("POST", "/v1/indexes/docs/search/vector-index"): (
                200,
                {
                    "index": SAMPLE_INDEX,
                    "results": [{"id": "doc-1", "score": 0.99}],
                    "metric": "cosine",
                    "vector_index_name": "embedding",
                    "query_mode": "exact",
                    "no_documents": True,
                },
                0.04,
            ),
            (
                "POST",
                "/v1/indexes/docs/search/vector-index:binary?top_k=1&query_mode=exact&response_format=ids",
            ): (
                200,
                {"response_format": "ids", "ids": ["doc-1"]},
                0.04,
            ),
        }
        with FixtureServer(routes, drop_once_routes={("POST", "/v1/indexes/docs/search/vector-index")}) as server:
            async with AsyncTreeDBClient(server.base_url, timeout=5.0) as client:
                loop_ticks = 0

                async def ticker() -> None:
                    nonlocal loop_ticks
                    for _ in range(4):
                        await asyncio.sleep(0.01)
                        loop_ticks += 1

                start = time.monotonic()
                results = await asyncio.gather(
                    ticker(),
                    client.health(),
                    client.open_index("docs"),
                    client.count_documents("docs"),
                    client.filter_documents("docs", limit=1),
                    client.search_vector_index("docs", [0.1, 0.2], 1),
                    client.search_vector_index(
                        "docs",
                        [0.1, 0.2],
                        1,
                        query_embedding_encoding="f32_le",
                        response_format="ids",
                    ),
                    client.search_vector_index(
                        "docs",
                        [0.3, 0.4],
                        1,
                        query_embedding_encoding="f32_le",
                        response_format="ids",
                    ),
                )
                elapsed = time.monotonic() - start
                self.assertEqual(loop_ticks, 4)
                # 7 HTTP calls each sleeping 0.04s would take >=0.28s if serialized.
                self.assertLess(elapsed, 0.25)
                self.assertEqual(results[1], {"status": "ok"})
                self.assertEqual(results[2].name, "docs")
                self.assertEqual(results[3].count, 42)
                self.assertEqual(results[4].documents[0].id, "doc-1")
                self.assertEqual(results[5].results[0].id, "doc-1")
                self.assertEqual(results[6].ids, ["doc-1"])
                self.assertEqual(results[7].ids, ["doc-1"])

    async def test_native_concurrent_gather_split_packet_and_zero_worker_threads(self) -> None:
        observed_request_ids: list[int] = []

        async def handle(
            _conn_num: int,
            frame_type: int,
            request_id: int,
            body: bytes,
            writer: asyncio.StreamWriter,
        ) -> bool:
            observed_request_ids.append(request_id)
            if frame_type == 1:  # HELLO
                resp_body = _section(3, _encode_string_map(DEFAULT_CAPABILITIES))
                frame = _encode_header(2, len(resp_body), request_id=request_id) + resp_body
                await _write_chunked(writer, frame, chunk_size=7, delay=0.001)
                return True
            if frame_type == 8:  # PING
                frame = _encode_header(9, 0, request_id=request_id)
                await _write_chunked(writer, frame, chunk_size=5, delay=0.001)
                return True
            if frame_type == 3:  # REQUEST
                secs = _sections(body, {1, 4, 100, 102, 103, 131, 133, 140, 142})
                cmd_id, off = _read_uint(secs[1], 0)
                cmd_ver, _ = _read_uint(secs[1], off)
                if cmd_id == 50:  # GetMany v1 or v2
                    kind, collection = _decode_collection_ref(secs[100])
                    assert kind == "name"
                    req_ids = [item.decode("utf-8") for item in _decode_vector(secs[102])]
                    bitmap = bytearray((len(req_ids) + 7) // 8)
                    docs_raw: list[bytes] = []
                    for i, doc_id in enumerate(req_ids):
                        if doc_id == "missing":
                            docs_raw.append(b"")
                        else:
                            bitmap[i // 8] |= 1 << (i % 8)
                            docs_raw.append(
                                json.dumps(
                                    {"id": doc_id, "content": f"{collection}:v{cmd_ver}:{doc_id}"}
                                ).encode("utf-8")
                            )
                    resp_body = _section(116, bytes(bitmap)) + _section(103, _vector(docs_raw))
                    frame = _encode_header(4, len(resp_body), request_id=request_id) + resp_body
                    # Deliberately fragment header and body into tiny TCP packets.
                    await _write_chunked(writer, frame, chunk_size=3, delay=0.0005)
                    return True
                if cmd_id == 65:  # TypedDocumentUpsert v1
                    req_ids = _decode_vector(secs[102])
                    resp_body = _section(132, _uint(1) + _uint(len(req_ids)) + _uint(len(req_ids)) + _uint(0))
                    writer.write(_encode_header(4, len(resp_body), request_id=request_id) + resp_body)
                    await writer.drain()
                    return True
                if cmd_id == 67:  # TypedSourceReplace v1
                    del_ids = _decode_vector(secs[140])
                    live_ids = _decode_vector(secs[102])
                    resp_body = _section(141, _uint(1) + _uint(len(del_ids)) + _uint(len(live_ids)))
                    writer.write(_encode_header(4, len(resp_body), request_id=request_id) + resp_body)
                    await writer.drain()
                    return True
                if cmd_id == 68:  # TypedMetadataUpdate v1
                    payload = json.loads(secs[142].decode("utf-8"))
                    n = len(payload["ids"])
                    resp_body = _section(143, _uint(1) + _uint(n) + _uint(n))
                    writer.write(_encode_header(4, len(resp_body), request_id=request_id) + resp_body)
                    await writer.drain()
                    return True
            raise AssertionError(f"unexpected frame_type={frame_type}")

        typed_info = IndexInfo.from_dict(dict(SAMPLE_INDEX, typed_input=True))
        async with _AsyncTDB1LoopbackServer(handle) as server:
            async with AsyncTreeDBClient("http://127.0.0.1:1", timeout=5.0, native_address=server.address) as client:
                with mock.patch("asyncio.to_thread", side_effect=AssertionError("native path must not use threads")):
                    assert client._native is not None
                    await client._native.ping()
                    # Run 10 concurrent get_many calls + typed mutations over one TDB1 socket.
                    get_tasks = [
                        client.get_many("docs", [f"doc-{i}", "missing"])
                        for i in range(10)
                    ]
                    gathered = await asyncio.gather(*get_tasks)
                    for i, docs in enumerate(gathered):
                        self.assertEqual(len(docs), 2)
                        assert docs[0] is not None
                        self.assertEqual(docs[0].id, f"doc-{i}")
                        self.assertEqual(docs[0].content, f"docs:v1:doc-{i}")
                        self.assertIsNone(docs[1])

                    # Verify typed v2 get_many + 65/67/68 also run thread-free.
                    typed_docs = await client.get_many("docs", ["typed-1"], index_info=typed_info)
                    assert typed_docs[0] is not None
                    self.assertEqual(typed_docs[0].content, "docs:v2:typed-1")

                    up = await client.upsert_documents(
                        "docs",
                        [Document(id="u1", content="hello", embedding=[1.0, 0.0])],
                        index_info=typed_info,
                    )
                    self.assertEqual((up.upserted, up.inserted, up.updated), (1, 1, 0))

                    rep = await client.replace_source_by_id(
                        "docs",
                        ["old-1"],
                        [Document(id="u2", content="world", embedding=[0.0, 1.0])],
                        expected_generation=1,
                        index_info=typed_info,
                    )
                    self.assertEqual((rep.deleted_count, rep.inserted_count), (1, 1))

                    upd = await client.update_metadata_by_id(
                        "docs",
                        ["u2"],
                        {"meta.tag": "v2"},
                        [],
                        expected_generation=1,
                        index_info=typed_info,
                    )
                    self.assertEqual((upd.matched_count, upd.modified_count), (1, 1))

                self.assertEqual(server.connections, 1)
                self.assertEqual(observed_request_ids, list(range(1, len(observed_request_ids) + 1)))

            # Closed native client rejects further requests.
            with self.assertRaises(TreeDBTransportError):
                await client.get_many("docs", ["after-close"])

    async def test_native_deadline_timeout_resets_socket_and_reconnects_cleanly(self) -> None:
        async def handle(
            conn_num: int,
            frame_type: int,
            request_id: int,
            body: bytes,
            writer: asyncio.StreamWriter,
        ) -> bool:
            if frame_type == 1:  # HELLO
                resp_body = _section(3, _encode_string_map(DEFAULT_CAPABILITIES))
                writer.write(_encode_header(2, len(resp_body), request_id=request_id) + resp_body)
                await writer.drain()
                return True
            if frame_type == 3:
                if conn_num == 1:
                    # Send a partial 12-byte header and stall past client deadline so a naive
                    # transport that kept the socket open would desynchronize on the next call.
                    writer.write(b"TDB1\x28\x00\x01\x00\x01\x00\x04\x00")
                    await writer.drain()
                    await asyncio.sleep(5.0)
                    return False
                if conn_num == 2:
                    # Premature EOF mid-frame -> TreeDBTransportError + clean reset.
                    writer.write(b"TDB1\x28\x00")
                    await writer.drain()
                    return False
                if conn_num == 3:
                    # Corrupt magic -> TreeDBProtocolError + clean reset.
                    writer.write(b"BAD!" + b"\x00" * 36)
                    await writer.drain()
                    return False
                # Connection #4 succeeds cleanly with a fresh HELLO + valid GetMany response.
                secs = _sections(body, {1, 100, 102})
                req_ids = [item.decode("utf-8") for item in _decode_vector(secs[102])]
                docs_raw = [json.dumps({"id": doc_id, "content": "recovered"}).encode("utf-8") for doc_id in req_ids]
                resp_body = _section(116, b"\x01") + _section(103, _vector(docs_raw))
                writer.write(_encode_header(4, len(resp_body), request_id=request_id) + resp_body)
                await writer.drain()
                return True
            return False

        async with _AsyncTDB1LoopbackServer(handle) as server:
            async with AsyncTreeDBClient("http://127.0.0.1:1", timeout=0.15, native_address=server.address) as client:
                assert client._native is not None
                with self.assertRaises(TreeDBTimeoutError):
                    await client.get_many("docs", ["stall-me"])
                self.assertIsNone(client._native.writer)
                self.assertFalse(client._native.closed)

                with self.assertRaises(TreeDBTransportError):
                    await client.get_many("docs", ["eof-me"])
                self.assertIsNone(client._native.writer)

                with self.assertRaises(TreeDBProtocolError):
                    await client.get_many("docs", ["corrupt-me"])
                self.assertIsNone(client._native.writer)

                recovered = await client.get_many("docs", ["ok-1"])
                self.assertEqual(len(recovered), 1)
                assert recovered[0] is not None
                self.assertEqual(recovered[0].id, "ok-1")
                self.assertEqual(recovered[0].content, "recovered")
                self.assertEqual(server.connections, 4)

    async def test_native_cancellation_resets_socket_and_v4_query_by_embedding(self) -> None:
        from test_native_v4 import _index_info, _response_body

        stalled_started = asyncio.Event()

        async def handle(
            conn_num: int,
            frame_type: int,
            request_id: int,
            body: bytes,
            writer: asyncio.StreamWriter,
        ) -> bool:
            if frame_type == 1:
                resp_body = _section(3, _encode_string_map(DEFAULT_CAPABILITIES))
                writer.write(_encode_header(2, len(resp_body), request_id=request_id) + resp_body)
                await writer.drain()
                return True
            if frame_type == 3:
                if conn_num == 1:
                    # Send partial header and hang until client cancels the task.
                    writer.write(b"TDB1\x28\x00\x01\x00")
                    await writer.drain()
                    stalled_started.set()
                    await asyncio.sleep(10.0)
                    return False
                secs = _sections(body, {1, 4, 129, 137}, {137})
                cmd_id, off = _read_uint(secs[1], 0)
                cmd_ver, _ = _read_uint(secs[1], off)
                assert (cmd_id, cmd_ver) == (64, 4)
                resp_body = _response_body()
                writer.write(_encode_header(4, len(resp_body), request_id=request_id) + resp_body)
                await writer.drain()
                return True
            return False

        async with _AsyncTDB1LoopbackServer(handle) as server:
            async with AsyncTreeDBClient("http://127.0.0.1:1", timeout=5.0, native_address=server.address) as client:
                assert client._native is not None
                info = _index_info()
                task = asyncio.create_task(client.query_by_embedding("a", [1.0, 0.0], 1, index_info=info))
                await asyncio.wait_for(stalled_started.wait(), timeout=2.0)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                # Cancellation dropped the poisoned socket synchronously without closing the client.
                self.assertIsNone(client._native.writer)
                self.assertFalse(client._native.closed)

                # Next native v4 query reconnects cleanly and runs directly on the event loop.
                with mock.patch("asyncio.to_thread", side_effect=AssertionError("native v4 must not use threads")):
                    res = await client.query_by_embedding("a", [1.0, 0.0], 1, index_info=info)
                self.assertEqual(res.native_command_version, 4)
                self.assertEqual([doc.id for doc in res.documents], ["a"])
                self.assertIsNotNone(res.route_identity)
                self.assertEqual(server.connections, 2)

    async def test_aclose_during_inflight_open_connection_closes_transport_and_rejects_rpc(self) -> None:
        frames_received: list[int] = []

        async def handle(
            _conn_num: int,
            frame_type: int,
            request_id: int,
            _body: bytes,
            writer: asyncio.StreamWriter,
        ) -> bool:
            frames_received.append(frame_type)
            if frame_type == 1:
                resp_body = _section(3, _encode_string_map(DEFAULT_CAPABILITIES))
                writer.write(_encode_header(2, len(resp_body), request_id=request_id) + resp_body)
                await writer.drain()
                return True
            return False

        async with _AsyncTDB1LoopbackServer(handle) as server:
            # Case 1: Delayed open_connection finishes AFTER await client.aclose() completes
            # (shielded against task cancellation to exercise the post-dial closed check).
            dial_started = asyncio.Event()
            release_dial = asyncio.Event()
            opened_writers: list[asyncio.StreamWriter] = []
            real_open_connection = asyncio.open_connection

            async def delayed_open_connection(host: str, port: int, **kwargs: Any) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
                dial_started.set()
                try:
                    await release_dial.wait()
                except asyncio.CancelledError:
                    # Simulate a dial that completes right as aclose() races with open_connection.
                    reader, writer = await real_open_connection(host, port, **kwargs)
                    opened_writers.append(writer)
                    return reader, writer
                reader, writer = await real_open_connection(host, port, **kwargs)
                opened_writers.append(writer)
                return reader, writer

            client = AsyncTreeDBClient("http://127.0.0.1:1", timeout=5.0, native_address=server.address)
            assert client._native is not None
            with mock.patch("asyncio.open_connection", side_effect=delayed_open_connection):
                rpc_task = asyncio.create_task(client.get_many("docs", ["doc-1"]))
                await asyncio.wait_for(dial_started.wait(), timeout=2.0)
                await client.aclose()
                release_dial.set()
                with self.assertRaises(TreeDBTransportError):
                    await rpc_task

            self.assertTrue(client._native.closed)
            self.assertIsNone(client._native.writer)
            self.assertEqual(len(opened_writers), 1)
            self.assertTrue(opened_writers[0].is_closing())
            self.assertEqual(frames_received, [])

            # Case 2: Standard cancellable delayed open_connection is aborted immediately on aclose().
            dial2_started = asyncio.Event()

            async def hanging_open_connection(host: str, port: int, **kwargs: Any) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
                dial2_started.set()
                await asyncio.sleep(30.0)
                return await real_open_connection(host, port, **kwargs)

            client2 = AsyncTreeDBClient("http://127.0.0.1:1", timeout=5.0, native_address=server.address)
            assert client2._native is not None
            with mock.patch("asyncio.open_connection", side_effect=hanging_open_connection):
                rpc_task2 = asyncio.create_task(client2.get_many("docs", ["doc-2"]))
                await asyncio.wait_for(dial2_started.wait(), timeout=2.0)
                await client2.aclose()
                with self.assertRaises(TreeDBTransportError):
                    await asyncio.wait_for(rpc_task2, timeout=2.0)
            self.assertTrue(client2._native.closed)
            self.assertIsNone(client2._native.writer)
            self.assertEqual(frames_received, [])

            # Case 3: aclose() during in-flight HELLO prevents issuing any post-close REQUEST.
            hello_seen = asyncio.Event()
            release_hello = asyncio.Event()

            async def delayed_hello_handle(
                _conn_num: int,
                frame_type: int,
                request_id: int,
                _body: bytes,
                writer: asyncio.StreamWriter,
            ) -> bool:
                frames_received.append(frame_type)
                if frame_type == 1:
                    hello_seen.set()
                    await release_hello.wait()
                    resp_body = _section(3, _encode_string_map(DEFAULT_CAPABILITIES))
                    writer.write(_encode_header(2, len(resp_body), request_id=request_id) + resp_body)
                    await writer.drain()
                    return True
                return False

            async with _AsyncTDB1LoopbackServer(delayed_hello_handle) as hello_server:
                client3 = AsyncTreeDBClient("http://127.0.0.1:1", timeout=5.0, native_address=hello_server.address)
                assert client3._native is not None
                rpc_task3 = asyncio.create_task(client3.get_many("docs", ["doc-3"]))
                await asyncio.wait_for(hello_seen.wait(), timeout=2.0)
                await client3.aclose()
                release_hello.set()
                with self.assertRaises(TreeDBTransportError):
                    await asyncio.wait_for(rpc_task3, timeout=2.0)
                self.assertTrue(client3._native.closed)
                self.assertIsNone(client3._native.writer)
                # Only HELLO (1) was sent before aclose(); no REQUEST (3) was ever sent.
                self.assertEqual(frames_received, [1])

    async def test_get_many_without_native_address_fails_closed(self) -> None:
        async with AsyncTreeDBClient("http://127.0.0.1:1", timeout=2.0) as client:
            with self.assertRaises(UnsupportedError):
                await client.get_many("docs", ["a"])


class LiveTDB1TestServerTests(unittest.IsolatedAsyncioTestCase):
    async def test_live_tdb1_testserver_http_and_native_round_trip(self) -> None:
        go_bin = shutil.which("go")
        tdb1_dir = _support.REPO_ROOT / "conformance" / "tdb1"
        server_main = tdb1_dir / "cmd" / "tdb1-testserver" / "main.go"
        if not go_bin or not server_main.is_file():
            self.skipTest("go toolchain or conformance/tdb1/cmd/tdb1-testserver not available")

        proc = await asyncio.create_subprocess_exec(
            go_bin,
            "run",
            "./cmd/tdb1-testserver",
            cwd=str(tdb1_dir),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            assert proc.stdout is not None
            raw_line = await asyncio.wait_for(proc.stdout.readline(), timeout=120.0)
            if not raw_line:
                stderr_text = ""
                if proc.stderr is not None:
                    stderr_text = (await proc.stderr.read()).decode("utf-8", errors="replace")
                self.fail(f"tdb1-testserver exited before readiness line: {stderr_text}")
            ready = json.loads(raw_line.decode("utf-8"))
            http_url = ready["http_url"]
            native_address = ready["native_address"]

            async with AsyncTreeDBClient(http_url, timeout=15.0) as http_client:
                async with AsyncTreeDBClient(http_url, timeout=15.0, native_address=native_address) as native_client:
                    # 1. Verify HELLO + PING/PONG directly against live Go nativewire.Server
                    #    with zero worker threads.
                    assert native_client._native is not None
                    with mock.patch("asyncio.to_thread", side_effect=AssertionError("native ping must not use threads")):
                        await native_client._native.ping()
                    self.assertEqual(native_client._native.capabilities.get("protocol"), "treedb-native-wire")

                    # 2. HTTP index lifecycle + ordinary document CRUD + search.
                    health = await http_client.health()
                    self.assertTrue(health)
                    info = await http_client.ensure_index("async_ordinary", dimension=3, metric="cosine")
                    self.assertEqual(info.name, "async_ordinary")
                    up = await http_client.upsert_documents(
                        "async_ordinary",
                        [
                            Document(id="d1", content="alpha treedb async", embedding=[1.0, 0.0, 0.0], meta={"tag": "a"}),
                            Document(id="d2", content="beta vector search", embedding=[0.0, 1.0, 0.0], meta={"tag": "b"}),
                        ],
                    )
                    self.assertEqual(up.upserted, 2)

                    # 3. Typed index + native TDB1 65/v1 upsert, 50/v2 get_many, 68/v1 metadata update,
                    #    and 67/v1 source replace running concurrently alongside HTTP calls!
                    typed_info = await http_client.ensure_index(
                        "async_typed",
                        dimension=3,
                        metric="cosine",
                        typed_input=True,
                        vector_index_options=BenchmarkVectorIndexOptions(strategy="column_graph"),
                        scalar_fields=[{"field": "meta.tag", "value_type": "string"}],
                    )
                    self.assertTrue(typed_info.extra.get("typed_input"))

                    with mock.patch("asyncio.to_thread", side_effect=AssertionError("native upsert must not use threads")):
                        typed_up = await native_client.upsert_documents(
                            "async_typed",
                            [
                                Document(id="t1", content="first typed", embedding=[1.0, 0.0, 0.0], meta={"tag": "v1"}),
                                Document(id="t2", content="second typed", embedding=[0.0, 1.0, 0.0], meta={"tag": "v1"}),
                            ],
                            index_info=typed_info,
                        )
                    self.assertEqual((typed_up.upserted, typed_up.inserted, typed_up.updated), (2, 2, 0))

                    # Concurrent asyncio.gather mixing HTTP + native TDB1!
                    (
                        cnt_ord,
                        dense_ord,
                        kw_ord,
                        native_batch_1,
                        native_batch_2,
                        native_upd,
                    ) = await asyncio.gather(
                        http_client.count_documents("async_ordinary"),
                        http_client.query_by_embedding("async_ordinary", [1.0, 0.0, 0.0], top_k=2, route="exact"),
                        http_client.search_keyword("async_ordinary", "treedb", top_k=2),
                        native_client.get_many("async_typed", ["t1", "missing", "t2"], index_info=typed_info),
                        native_client.get_many("async_typed", ["t2", "t1"], index_info=typed_info),
                        native_client.update_metadata_by_id(
                            "async_typed",
                            ["t1"],
                            {"meta.tag": "v2", "meta.extra": "updated"},
                            [],
                            expected_generation=typed_info.generation,
                            index_info=typed_info,
                        ),
                    )
                    self.assertEqual(cnt_ord.count, 2)
                    self.assertEqual(dense_ord.documents[0].id, "d1")
                    self.assertEqual(kw_ord.documents[0].id, "d1")
                    self.assertIsNotNone(native_batch_1[0])
                    self.assertIsNone(native_batch_1[1])
                    self.assertIsNotNone(native_batch_1[2])
                    assert native_batch_1[0] is not None and native_batch_1[2] is not None
                    self.assertEqual((native_batch_1[0].id, native_batch_1[2].id), ("t1", "t2"))
                    assert native_batch_2[0] is not None and native_batch_2[1] is not None
                    self.assertEqual((native_batch_2[0].id, native_batch_2[1].id), ("t2", "t1"))
                    self.assertEqual((native_upd.matched_count, native_upd.modified_count), (1, 1))

                    # Read back updated metadata via native GetMany v2 and exercise 67/v1 source replace.
                    after_upd = await native_client.get_many("async_typed", ["t1"], index_info=typed_info)
                    assert after_upd[0] is not None
                    self.assertEqual(after_upd[0].meta.get("tag"), "v2")
                    self.assertEqual(after_upd[0].meta.get("extra"), "updated")

                    replaced = await native_client.replace_source_by_id(
                        "async_typed",
                        ["t2"],
                        [Document(id="t3", content="third typed", embedding=[0.0, 0.0, 1.0], meta={"tag": "v3"})],
                        expected_generation=typed_info.generation,
                        index_info=typed_info,
                    )
                    self.assertEqual((replaced.deleted_count, replaced.inserted_count), (1, 1))
                    after_rep = await native_client.get_many("async_typed", ["t2", "t3"], index_info=typed_info)
                    self.assertIsNone(after_rep[0])
                    assert after_rep[1] is not None
                    self.assertEqual(after_rep[1].id, "t3")
                    self.assertEqual(after_rep[1].meta.get("tag"), "v3")
        finally:
            if proc.stdin is not None and not proc.stdin.is_closing():
                proc.stdin.close()
            try:
                await asyncio.wait_for(proc.wait(), timeout=10.0)
            except (asyncio.TimeoutError, TimeoutError):
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=5.0)
                except (asyncio.TimeoutError, TimeoutError):
                    proc.kill()
                    await proc.wait()


if __name__ == "__main__":
    unittest.main()
