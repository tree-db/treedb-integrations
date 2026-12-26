"""Private stdlib asyncio native-wire (TDB1 v1.1) transport for AsyncTreeDBClient."""

from __future__ import annotations

import asyncio
import socket
import time
from typing import Any, Dict, Optional

from ._native import (
    _HEADER,
    _MAX_FRAME,
    _decode_header,
    _encode_header,
    _parse_hello_ok,
    _parse_native_address,
    _prepare_command_frame,
    _raise_error_frame_payload,
)
from .errors import (
    TreeDBConfigError,
    TreeDBProtocolError,
    TreeDBTimeoutError,
    TreeDBTransportError,
)


async def _close_writer_best_effort(writer: asyncio.StreamWriter) -> None:
    try:
        writer.close()
    except Exception:
        pass
    try:
        await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
    except Exception:
        pass


class _AsyncNativeConnection:
    """Bounded asyncio TCP transport for the TDB1 v1.1 binary wire protocol.

    Runs directly on the active asyncio event loop via StreamReader/StreamWriter
    with zero worker threads, serializes frame round-trips across concurrent
    coroutines via an asyncio.Lock, enforces monotonic per-call deadlines with
    asyncio.wait_for (Python >=3.9), coordinates shutdown with in-flight
    connection attempts, and closes/resets the underlying socket on timeout,
    EOF, cancellation, or protocol error so partial frames can never
    desynchronize subsequent calls.
    """

    def __init__(self, address: str, timeout: Optional[float]) -> None:
        self.family, self.host, self.port, self.address = _parse_native_address(address, timeout)
        self.timeout: float = float(timeout)  # validated positive by _parse_native_address
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.closed: bool = False
        self.request_id: int = 0
        self.limit: int = _MAX_FRAME
        self.capabilities: Dict[str, str] = {}
        self._lock: Optional[asyncio.Lock] = None
        self._lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._connecting_task: Optional[asyncio.Task[Any]] = None
        self._connect_cancelled_by_close: bool = False

    def _get_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._lock is None or self._lock_loop is not loop:
            self._lock = asyncio.Lock()
            self._lock_loop = loop
        return self._lock

    async def _acquire_lock(self, deadline: float) -> asyncio.Lock:
        lock = self._get_lock()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TreeDBTimeoutError("native connection is busy")
        acquired = False

        async def _take() -> None:
            nonlocal acquired
            await lock.acquire()
            acquired = True

        try:
            await asyncio.wait_for(_take(), timeout=remaining)
        except (asyncio.TimeoutError, TimeoutError) as exc:
            if acquired:
                lock.release()
            raise TreeDBTimeoutError("native connection is busy") from exc
        except BaseException:
            if acquired:
                lock.release()
            raise
        return lock

    def _drop_transport_sync(self, *, cancel_connecting: bool = False) -> Optional[asyncio.StreamWriter]:
        if cancel_connecting and self._connecting_task is not None and not self._connecting_task.done():
            self._connect_cancelled_by_close = True
            self._connecting_task.cancel()
        writer = self.writer
        self.writer = None
        self.reader = None
        self.capabilities = {}
        self.limit = _MAX_FRAME
        self.request_id = 0
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        return writer

    async def _reset_transport(self, *, cancel_connecting: bool = False) -> None:
        writer = self._drop_transport_sync(cancel_connecting=cancel_connecting)
        if writer is not None:
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
            except Exception:
                pass

    def close(self) -> None:
        """Synchronously mark the connection closed and drop any socket or in-flight dial."""
        self.closed = True
        self._drop_transport_sync(cancel_connecting=True)

    async def aclose(self) -> None:
        """Close the native TCP connection and coordinate teardown with in-flight connects."""
        self.closed = True
        await self._reset_transport(cancel_connecting=True)

    async def _read_exact(
        self,
        reader: asyncio.StreamReader,
        count: int,
        deadline: float,
    ) -> bytes:
        if count == 0:
            return b""
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("native response deadline expired")
        try:
            return await asyncio.wait_for(reader.readexactly(count), timeout=remaining)
        except asyncio.IncompleteReadError as exc:
            raise OSError("native connection closed") from exc

    async def _round_trip(
        self,
        frame_type: int,
        body: bytes,
        response_type: int,
        deadline: float,
        *,
        dense_proof: bool = False,
        dense_version: int = 0,
        dense_score_plane: bool = False,
    ) -> bytes:
        reader = self.reader
        writer = self.writer
        if self.closed or reader is None or writer is None:
            raise TreeDBTransportError("native connection is closed")
        if len(body) + _HEADER.size > self.limit:
            raise TreeDBConfigError("native request exceeds frame limit")
        self.request_id += 1
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("native request deadline expired")
        writer.write(_encode_header(frame_type, len(body), request_id=self.request_id) + body)
        await asyncio.wait_for(writer.drain(), timeout=remaining)
        raw_header = await self._read_exact(reader, _HEADER.size, deadline)
        try:
            _, _, kind, flags, stream, request, count = _decode_header(raw_header, max_frame_size=self.limit)
        except TreeDBProtocolError as exc:
            raise TreeDBProtocolError("invalid native response header", native_error_code=exc.native_error_code) from exc
        if (flags, stream, request) != (0, 0, self.request_id):
            raise TreeDBProtocolError("invalid native response header")
        payload = await self._read_exact(reader, count, deadline)
        if kind == 6:
            _raise_error_frame_payload(
                payload,
                dense_proof=dense_proof,
                dense_version=dense_version,
                dense_score_plane=dense_score_plane,
            )
        if kind != response_type:
            raise TreeDBProtocolError("unexpected native response frame")
        return payload

    async def _ensure_connected(self, deadline: float) -> None:
        if self.closed:
            raise TreeDBTransportError("native connection is closed")
        if self.writer is not None:
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("native connection deadline expired")
        # Numeric literal + explicit address family: no DNS or multi-address
        # retry can escape the single monotonic request deadline.
        connect_task = asyncio.create_task(
            asyncio.open_connection(self.host, self.port, family=self.family)
        )
        self._connecting_task = connect_task
        self._connect_cancelled_by_close = False
        try:
            reader, writer = await asyncio.wait_for(connect_task, timeout=remaining)
        except asyncio.CancelledError:
            if connect_task.done() and not connect_task.cancelled() and connect_task.exception() is None:
                _, late_writer = connect_task.result()
                try:
                    late_writer.close()
                except Exception:
                    pass
            if self.closed and self._connect_cancelled_by_close:
                raise TreeDBTransportError("native connection is closed") from None
            raise
        finally:
            if self._connecting_task is connect_task:
                self._connecting_task = None
            self._connect_cancelled_by_close = False

        if self.closed:
            await _close_writer_best_effort(writer)
            raise TreeDBTransportError("native connection is closed")

        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
        self.reader = reader
        self.writer = writer
        hello_payload = await self._round_trip(1, b"", 2, deadline)
        if self.closed:
            await self._reset_transport()
            raise TreeDBTransportError("native connection is closed")
        self.capabilities, self.limit = _parse_hello_ok(hello_payload, self.limit)

    async def ping(self) -> None:
        """Perform a TDB1 PING/PONG liveness round-trip."""
        deadline = time.monotonic() + self.timeout
        lock = await self._acquire_lock(deadline)
        try:
            if self.closed:
                raise TreeDBTransportError("native connection is closed")
            try:
                await self._ensure_connected(deadline)
                if self.closed:
                    await self._reset_transport()
                    raise TreeDBTransportError("native connection is closed")
                payload = await self._round_trip(8, b"", 9, deadline)
                if payload:
                    raise TreeDBProtocolError("unexpected native ping payload")
            except asyncio.CancelledError:
                self._drop_transport_sync()
                raise
            except (asyncio.TimeoutError, TimeoutError) as exc:
                await self._reset_transport()
                raise TreeDBTimeoutError(str(exc) or "native request deadline expired") from exc
            except OSError as exc:
                await self._reset_transport()
                raise TreeDBTransportError(str(exc)) from exc
            except (ValueError, UnicodeError) as exc:
                await self._reset_transport()
                raise TreeDBProtocolError(str(exc)) from exc
            except TreeDBProtocolError:
                await self._reset_transport()
                raise
        finally:
            lock.release()

    async def command(self, command_id: int, version: int, sections: bytes, capability: str) -> bytes:
        """Send one bounded TDB1 command request and return the response body."""
        deadline = time.monotonic() + self.timeout
        lock = await self._acquire_lock(deadline)
        try:
            if self.closed:
                raise TreeDBTransportError("native connection is closed")
            try:
                await self._ensure_connected(deadline)
                if self.closed:
                    await self._reset_transport()
                    raise TreeDBTransportError("native connection is closed")
                body, dense, dense_version, dense_score_plane = _prepare_command_frame(
                    command_id, version, sections, self.capabilities, capability
                )
                return await self._round_trip(
                    3,
                    body,
                    4,
                    deadline,
                    dense_proof=dense,
                    dense_version=dense_version,
                    dense_score_plane=dense_score_plane,
                )
            except asyncio.CancelledError:
                self._drop_transport_sync()
                raise
            except (asyncio.TimeoutError, TimeoutError) as exc:
                await self._reset_transport()
                raise TreeDBTimeoutError(str(exc) or "native request deadline expired") from exc
            except OSError as exc:
                await self._reset_transport()
                raise TreeDBTransportError(str(exc)) from exc
            except (ValueError, UnicodeError) as exc:
                await self._reset_transport()
                raise TreeDBProtocolError(str(exc)) from exc
            except TreeDBProtocolError:
                await self._reset_transport()
                raise
        finally:
            lock.release()
