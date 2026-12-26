"""Asyncio HTTP and native TDB1 client for the TreeDB document service."""

from __future__ import annotations

import asyncio
from collections import deque
import copy
import http.client
import json
import math
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from typing import Any, Optional, Union

from ._async_native import _AsyncNativeConnection
from .client import (
    BINARY_VECTOR_SEARCH_F32LE_CONTENT_TYPE,
    DocumentLike,
    ScalarFieldDeclarationsLike,
    VectorIndexOptionsLike,
    _add_expected_generation,
    _add_filter,
    _add_optional_non_empty_string,
    _add_query_embedding,
    _add_scalar_fields,
    _add_vector_index_options,
    _binary_vector_index_query_params,
    _body_to_text,
    _decode_json_body,
    _decode_native_dense_document_json,
    _dense_document_embeddings_match,
    _dense_embedding_scores_match_query,
    _document_for_write,
    _encode_f32_le_bytes,
    _error_dense_proofs,
    _index_from_envelope,
    _is_broken_connection,
    _is_legacy_scalar_u8_v1_index,
    _is_timeout,
    _list_of_strings,
    _normalize_base_url,
    _normalize_timeout,
    _parse_benchmark_vector_search_response,
    _parse_response,
    _reject_unauthenticated_dense_exact_failure,
    _validate_binary_int_query_param,
    _validate_dense_failure_proofs,
    _validate_expected_generation,
    _validate_http_dense_normalized_response,
    _validate_http_dense_quantized_response,
    _validate_metadata_update_paths,
)
from .errors import (
    CommitAmbiguousError,
    InvalidRequestError,
    RecoveryRequiredError,
    TreeDBConfigError,
    TreeDBProtocolError,
    TreeDBTimeoutError,
    TreeDBTransportError,
    UnsupportedError,
    service_error_from_code,
)
from .filters import FilterLike, InvalidFilterError, _document_matches_filter, normalize_filter
from .models import (
    BenchmarkVectorSearchIDsResponse,
    BenchmarkVectorSearchResponse,
    CountDocumentsResponse,
    DeleteDocumentsResponse,
    DenseVectorSearchResponse,
    Document,
    FilterDocumentsResponse,
    HybridFusionOptions,
    HybridSearchRequest,
    HybridSearchResponse,
    IndexInfo,
    KeywordSearchRequest,
    KeywordSearchResponse,
    OptimizeIndexResponse,
    ReplaceSourceByIDResponse,
    ResetIndexResponse,
    UpdateMetadataByIDResponse,
    UpsertDocumentsResponse,
)


class AsyncTreeDBClient:
    """Stdlib asyncio client for the pre-alpha TreeDB document service.

    Uses only Python's standard library (Python >=3.9, zero external packages).
    Native TDB1 TCP operations run directly on the asyncio event loop over
    `_AsyncNativeConnection` with zero worker threads. Async HTTP JSON and
    `f32le` requests execute without blocking the event loop and support safe
    concurrent `asyncio.gather(...)` calls without sharing an unlocked
    `http.client.HTTPConnection` across threads or coroutines.
    """

    def __init__(
        self,
        base_url: str,
        timeout: Optional[float] = 30.0,
        *,
        native_address: Optional[str] = None,
    ) -> None:
        self.base_url = _normalize_base_url(base_url)
        self.timeout = _normalize_timeout(timeout)
        self._native: Optional[_AsyncNativeConnection] = None
        if native_address is not None:
            self._native = _AsyncNativeConnection(native_address, self.timeout)
        parsed = urllib.parse.urlparse(self.base_url)
        self._request_prefix = parsed.path + (";" + parsed.params if parsed.params else "")
        self._connection_type = (
            http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
        )
        self._hostname = parsed.hostname
        self._port = parsed.port if parsed.port is not None else (443 if parsed.scheme == "https" else 80)
        proxies = urllib.request.getproxies()
        self._benchmark_uses_proxy = bool(proxies.get(parsed.scheme)) and not urllib.request.proxy_bypass(parsed.netloc)
        self._pool_lock = threading.Lock()
        self._connection_pool: deque[http.client.HTTPConnection] = deque()
        self._max_pool_size = 16
        self._closed = False

    async def __aenter__(self) -> AsyncTreeDBClient:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.aclose()

    def _drain_http_pool(self) -> None:
        with self._pool_lock:
            self._closed = True
            connections = list(self._connection_pool)
            self._connection_pool.clear()
        for conn in connections:
            try:
                conn.close()
            except Exception:
                pass

    async def aclose(self) -> None:
        """Close pooled HTTP connections and the native TDB1 TCP transport."""
        self._drain_http_pool()
        if self._native is not None:
            await self._native.aclose()

    def __del__(self) -> None:
        native = getattr(self, "_native", None)
        if native is not None:
            native.close()
        if hasattr(self, "_pool_lock"):
            self._drain_http_pool()

    async def get_many(
        self,
        index: str,
        ids: Sequence[str],
        *,
        index_info: Optional[IndexInfo] = None,
    ) -> list[Optional[Document]]:
        """Fetch owned full documents in request order using native TDB1 GetMany."""
        if self._native is None:
            raise UnsupportedError("unsupported", "get_many requires native_address")
        from ._native import _decode_vector, _section, _sections, _uint, _vector

        if not isinstance(index, str) or not index:
            raise TreeDBConfigError("native collection name is required")
        if isinstance(ids, (str, bytes)) or len(ids) > 1_000_000:
            raise TreeDBConfigError("native ids must be a bounded sequence")
        encoded = []
        encoded_bytes = len(index.encode("utf-8")) + 128
        for item in ids:
            if not isinstance(item, str) or not item:
                raise TreeDBConfigError("native IDs must be nonempty strings")
            encoded_id = item.encode("utf-8")
            encoded_bytes += len(encoded_id) + 10
            if encoded_bytes > self._native.limit:
                raise TreeDBConfigError("native GetMany request exceeds frame limit")
            encoded.append(encoded_id)
        version = 1
        request = _section(100, b"\x01" + index.encode("utf-8")) + _section(102, _vector(encoded))
        if index_info is not None:
            if (
                index_info.name != index
                or index_info.extra.get("typed_input") is not True
                or index_info.vector_strategy != "column_graph"
                or index_info.generation <= 0
            ):
                raise TreeDBConfigError("typed GetMany requires matching typed IndexInfo")
            version = 2
            request += _section(133, _uint(index_info.generation)) + _section(
                4, _uint(time.time_ns() + int(self._native.timeout * 1e9))
            )
        response = await self._native.command(50, version, request, "get_many_versions")
        sections = _sections(response, {103, 116, 11})
        if 103 not in sections or 116 not in sections or len(sections[116]) != (len(ids) + 7) // 8:
            raise TreeDBProtocolError("native GetMany response sections mismatch")
        payloads = _decode_vector(sections[103], len(ids))
        documents: list[Optional[Document]] = []
        for i, payload in enumerate(payloads):
            if not sections[116][i // 8] & (1 << (i % 8)):
                if payload:
                    raise TreeDBProtocolError("missing native document has payload")
                documents.append(None)
                continue
            try:
                document = Document.from_dict(json.loads(payload))
            except (ValueError, KeyError, TypeError) as exc:
                raise TreeDBProtocolError("invalid native document payload") from exc
            if document.id != ids[i]:
                raise TreeDBProtocolError("native document ID mismatch")
            documents.append(document)
        return documents

    async def health(self) -> Mapping[str, Any]:
        """Return the service health payload from `GET /v1/health`."""
        payload = await self._request("GET", "/v1/health")
        if not isinstance(payload, Mapping):
            raise TreeDBProtocolError("health response must be a JSON object")
        return payload

    async def create_index(
        self,
        name: str,
        dimension: int,
        metric: Optional[str] = "cosine",
        *,
        scalar_fields: Optional[ScalarFieldDeclarationsLike] = None,
        vector_index_options: Optional[VectorIndexOptionsLike] = None,
        typed_input: bool = False,
        column_graph_serving: Optional[Mapping[str, Any]] = None,
    ) -> IndexInfo:
        """Create or idempotently open a compatible document index."""
        request: dict[str, Any] = {"name": name, "dimension": dimension}
        if typed_input:
            request["typed_input"] = True
        if column_graph_serving is not None:
            request["column_graph_serving"] = dict(column_graph_serving)
        _add_optional_non_empty_string(request, "metric", metric, "metric")
        _add_scalar_fields(request, scalar_fields)
        _add_vector_index_options(request, vector_index_options)
        payload = await self._request("POST", "/v1/indexes", request)
        return _index_from_envelope(payload)

    async def ensure_index(
        self,
        name: str,
        dimension: int,
        metric: Optional[str] = "cosine",
        *,
        scalar_fields: Optional[ScalarFieldDeclarationsLike] = None,
        vector_index_options: Optional[VectorIndexOptionsLike] = None,
        typed_input: bool = False,
        column_graph_serving: Optional[Mapping[str, Any]] = None,
    ) -> IndexInfo:
        """Ensure a compatible index exists."""
        return await self.create_index(
            name,
            dimension,
            metric,
            scalar_fields=scalar_fields,
            vector_index_options=vector_index_options,
            typed_input=typed_input,
            column_graph_serving=column_graph_serving,
        )

    async def reset_index(
        self,
        index: str,
        *,
        dimension: int,
        metric: Optional[str] = None,
        drop_old: bool = False,
        vector_index_options: Optional[VectorIndexOptionsLike] = None,
    ) -> ResetIndexResponse:
        """Create or reset a benchmark index through the service lifecycle route."""
        if self._native is not None:
            raise UnsupportedError("unsupported", "reset requires an explicit HTTP control client")
        request: dict[str, Any] = {"dimension": dimension, "drop_old": bool(drop_old)}
        _add_optional_non_empty_string(request, "metric", metric, "metric")
        _add_vector_index_options(request, vector_index_options)
        payload = await self._request("POST", self._index_path(index, "reset"), request)
        return _parse_response("reset index response", ResetIndexResponse.from_dict, payload)

    async def optimize_index(
        self,
        index: str,
        *,
        vector_index_name: Optional[str] = None,
        expected_generation: Optional[int] = None,
        column_graph_serving: Optional[Mapping[str, Any]] = None,
        column_graph_action: Optional[str] = None,
    ) -> OptimizeIndexResponse:
        """Rebuild service vector assets after a benchmark load phase."""
        request: dict[str, Any] = {}
        if column_graph_serving is not None:
            request["column_graph_serving"] = dict(column_graph_serving)
        if column_graph_action is not None:
            request["column_graph_action"] = column_graph_action
        _add_expected_generation(request, expected_generation)
        if vector_index_name:
            request["vector_index_name"] = vector_index_name
        payload = await self._request("POST", self._index_path(index, "optimize"), request)
        return _parse_response("optimize index response", OptimizeIndexResponse.from_dict, payload)

    async def open_index(self, name: str) -> IndexInfo:
        """Open/read metadata for an existing index."""
        payload = await self._request("GET", self._index_path(name))
        return _index_from_envelope(payload)

    async def upsert_documents(
        self,
        index: str,
        documents: Sequence[DocumentLike],
        *,
        expected_generation: Optional[int] = None,
        defer_vector_index_rebuild: bool = False,
        index_info: Optional[IndexInfo] = None,
    ) -> UpsertDocumentsResponse:
        """Write or replace documents in an index."""
        if self._native is not None:
            from ._native import _section, _typed_upsert_request, _typed_upsert_response, _uint

            if (
                index_info is None
                or index_info.name != index
                or index_info.extra.get("typed_input") is not True
                or index_info.vector_strategy != "column_graph"
                or index_info.generation <= 0
                or (expected_generation is not None and expected_generation != index_info.generation)
            ):
                raise TreeDBConfigError("native typed upsert requires matching typed IndexInfo and generation")
            sections, ids = _typed_upsert_request(index, documents, index_info)
            sections += _section(4, _uint(time.time_ns() + int(self._native.timeout * 1e9)))
            body = await self._native.command(65, 1, sections, "typed_document_upsert_versions")
            inserted, updated = _typed_upsert_response(body, index_info.generation, len(ids))
            return UpsertDocumentsResponse(
                index=index_info, upserted=len(ids), inserted=inserted, updated=updated, ids=ids
            )

        request: dict[str, Any] = {"documents": [_document_for_write(doc) for doc in documents]}
        _add_expected_generation(request, expected_generation)
        if defer_vector_index_rebuild:
            request["defer_vector_index_rebuild"] = True
        payload = await self._request("POST", self._index_path(index, "documents", "upsert"), request)
        return _parse_response("upsert response", UpsertDocumentsResponse.from_dict, payload)

    async def replace_source_by_id(
        self,
        index: str,
        delete_ids: Sequence[str],
        documents: Sequence[DocumentLike],
        *,
        expected_generation: int,
        index_info: Optional[IndexInfo] = None,
    ) -> ReplaceSourceByIDResponse:
        """Atomically replace one explicit, caller-bounded source ID set."""
        if expected_generation is None:
            raise InvalidRequestError("invalid_request", "expected_generation must be a positive integer")
        _validate_expected_generation(expected_generation)
        names = _list_of_strings(delete_ids, "delete_ids")
        if any(not name or name != name.strip() for name in names):
            raise InvalidRequestError("invalid_request", "delete_ids must contain non-empty unpadded strings")
        if len(set(names)) != len(names):
            raise InvalidRequestError("invalid_request", "delete_ids contains duplicate IDs")
        try:
            for name in names:
                name.encode("utf-8", errors="strict")
        except UnicodeError as exc:
            raise InvalidRequestError("invalid_request", "delete_ids must be valid UTF-8") from exc
        live = list(documents)
        if self._native is not None:
            from ._native import (
                _section,
                _typed_source_replace_request,
                _typed_source_replace_response,
                _uint,
            )

            if (
                index_info is None
                or index_info.name != index
                or index_info.extra.get("typed_input") is not True
                or index_info.vector_strategy != "column_graph"
                or index_info.generation != expected_generation
            ):
                raise TreeDBConfigError(
                    "native typed source replacement requires matching typed IndexInfo and generation"
                )
            sections, sent_delete_ids, live_ids = _typed_source_replace_request(index, names, live, index_info)
            sections += _section(4, _uint(time.time_ns() + int(self._native.timeout * 1e9)))
            try:
                body = await self._native.command(67, 1, sections, "typed_source_replace_versions")
            except TreeDBProtocolError as exc:
                if exc.native_error_code == 23:
                    raise CommitAmbiguousError("commit_ambiguous", str(exc)) from exc
                if exc.native_error_code == 18:
                    raise RecoveryRequiredError("recovery_required", str(exc)) from exc
                raise
            deleted, inserted = _typed_source_replace_response(
                body, index_info.generation, len(sent_delete_ids), len(live_ids)
            )
            return ReplaceSourceByIDResponse(index=index_info, deleted_count=deleted, inserted_count=inserted)

        request: dict[str, Any] = {
            "expected_generation": expected_generation,
            "delete_ids": names,
            "documents": [_document_for_write(doc) for doc in live],
        }
        payload = await self._request("POST", self._index_path(index, "documents", "replace_source_by_id"), request)
        response = _parse_response("source replacement response", ReplaceSourceByIDResponse.from_dict, payload)
        if response.index.name != index or response.index.generation != expected_generation:
            raise TreeDBProtocolError("source replacement response index/generation mismatch")
        if response.deleted_count > len(names) or response.inserted_count != len(live):
            raise TreeDBProtocolError("source replacement response count mismatch")
        return response

    async def update_metadata_by_id(
        self,
        index: str,
        ids: Sequence[str],
        set: Mapping[str, Any],
        unset: Sequence[str],
        *,
        expected_generation: int,
        index_info: Optional[IndexInfo] = None,
    ) -> UpdateMetadataByIDResponse:
        """Atomically update metadata on existing explicit document IDs."""
        if expected_generation is None:
            raise InvalidRequestError("invalid_request", "expected_generation must be a positive integer")
        _validate_expected_generation(expected_generation)
        names = _list_of_strings(ids, "ids")
        if not names:
            raise InvalidRequestError("invalid_request", "ids must not be empty")
        if any(not name or name != name.strip() for name in names):
            raise InvalidRequestError("invalid_request", "ids must contain non-empty unpadded strings")
        if len(dict.fromkeys(names)) != len(names):
            raise InvalidRequestError("invalid_request", "ids contains duplicate IDs")
        try:
            for name in names:
                name.encode("utf-8", errors="strict")
        except UnicodeError as exc:
            raise InvalidRequestError("invalid_request", "ids must be valid UTF-8") from exc
        if not isinstance(set, Mapping):
            raise InvalidRequestError("invalid_request", "set must be a mapping")
        set_values = copy.deepcopy(dict(set))
        unset_paths = _list_of_strings(unset, "unset")
        _validate_metadata_update_paths(set_values, unset_paths)
        try:
            json.dumps(set_values, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode(
                "utf-8", errors="strict"
            )
        except (TypeError, ValueError) as exc:
            raise InvalidRequestError("invalid_request", "set values must be JSON-compatible UTF-8") from exc

        if self._native is not None:
            from ._native import (
                _section,
                _typed_metadata_update_request,
                _typed_metadata_update_response,
                _uint,
            )

            if (
                index_info is None
                or index_info.name != index
                or index_info.extra.get("typed_input") is not True
                or index_info.vector_strategy != "column_graph"
                or index_info.generation != expected_generation
            ):
                raise TreeDBConfigError(
                    "native typed metadata update requires matching typed IndexInfo and generation"
                )
            sections = _typed_metadata_update_request(index, names, set_values, unset_paths, expected_generation)
            sections += _section(4, _uint(time.time_ns() + int(self._native.timeout * 1e9)))
            try:
                body = await self._native.command(68, 1, sections, "typed_metadata_update_versions")
            except TreeDBProtocolError as exc:
                if exc.native_error_code == 23:
                    raise CommitAmbiguousError("commit_ambiguous", str(exc)) from exc
                if exc.native_error_code == 18:
                    raise RecoveryRequiredError("recovery_required", str(exc)) from exc
                raise
            matched, modified = _typed_metadata_update_response(body, expected_generation, len(names))
            return UpdateMetadataByIDResponse(index=index_info, matched_count=matched, modified_count=modified)

        request = {
            "expected_generation": expected_generation,
            "ids": names,
            "set": set_values,
            "unset": unset_paths,
        }
        payload = await self._request("POST", self._index_path(index, "documents", "update_metadata_by_id"), request)
        response = _parse_response("metadata update response", UpdateMetadataByIDResponse.from_dict, payload)
        if response.index.name != index or response.index.generation != expected_generation:
            raise TreeDBProtocolError("metadata update response index/generation mismatch")
        if response.matched_count > len(names):
            raise TreeDBProtocolError("metadata update response count mismatch")
        return response

    async def delete_documents(
        self,
        index: str,
        ids: Sequence[str],
        *,
        expected_generation: Optional[int] = None,
    ) -> DeleteDocumentsResponse:
        """Delete explicit document IDs."""
        if self._native is not None:
            raise UnsupportedError("unsupported", "native delete is not implemented")
        request: dict[str, Any] = {"ids": _list_of_strings(ids, "ids")}
        _add_expected_generation(request, expected_generation)
        payload = await self._request("POST", self._index_path(index, "documents", "delete"), request)
        return _parse_response("delete response", DeleteDocumentsResponse.from_dict, payload)

    async def delete_by_filter(
        self,
        index: str,
        filter: FilterLike,
        *,
        expected_generation: Optional[int] = None,
    ) -> DeleteDocumentsResponse:
        """Delete documents matching a server-side metadata filter."""
        if self._native is not None:
            raise UnsupportedError("unsupported", "native filter delete is not implemented")
        normalized = normalize_filter(filter)
        if normalized is None:
            raise InvalidFilterError("delete_by_filter requires a filter")
        request: dict[str, Any] = {"filter": normalized}
        _add_expected_generation(request, expected_generation)
        payload = await self._request("POST", self._index_path(index, "documents", "delete"), request)
        return _parse_response("delete response", DeleteDocumentsResponse.from_dict, payload)

    async def count_documents(
        self,
        index: str,
        filter: Optional[FilterLike] = None,
        *,
        expected_generation: Optional[int] = None,
    ) -> CountDocumentsResponse:
        """Count documents matching a server-side filter, or all documents."""
        request: dict[str, Any] = {}
        _add_filter(request, filter)
        _add_expected_generation(request, expected_generation)
        payload = await self._request("POST", self._index_path(index, "documents", "count"), request)
        return _parse_response("count response", CountDocumentsResponse.from_dict, payload)

    async def filter_documents(
        self,
        index: str,
        filter: Optional[FilterLike] = None,
        *,
        limit: int = 0,
        offset: int = 0,
        return_embedding: bool = False,
        after_id: Optional[str] = None,
        cursor_page: bool = False,
        expected_generation: Optional[int] = None,
    ) -> FilterDocumentsResponse:
        """List documents matching a server-side filter in document-ID order."""
        if after_id is not None and not cursor_page:
            raise InvalidRequestError("invalid_request", "after_id requires cursor_page=True")
        request: dict[str, Any] = {"limit": limit, "offset": offset, "return_embedding": return_embedding}
        if after_id is not None:
            request["after_id"] = str(after_id)
        if cursor_page:
            request["cursor_page"] = True
        _add_filter(request, filter)
        _add_expected_generation(request, expected_generation)
        payload = await self._request("POST", self._index_path(index, "documents", "filter"), request)
        return _parse_response("filter response", FilterDocumentsResponse.from_dict, payload)

    async def query_by_embedding(
        self,
        index: str,
        query_embedding: Sequence[float],
        top_k: int,
        filter: Optional[FilterLike] = None,
        *,
        route: Optional[str] = None,
        ef_search: Optional[int] = None,
        query_mode: Optional[str] = None,
        quantized_index_name: Optional[str] = None,
        quantized_rerank_candidates: Optional[int] = None,
        return_embedding: bool = False,
        diagnostics: bool = False,
        expected_generation: Optional[int] = None,
        index_info: Optional[IndexInfo] = None,
    ) -> DenseVectorSearchResponse:
        """Score a query embedding through the TreeDB dense search route."""
        if route is not None and route not in ("ann", "exact"):
            raise InvalidRequestError(
                "invalid_request", f"unsupported dense search route {route!r}; use 'ann' or 'exact'"
            )
        if type(diagnostics) is not bool:
            raise InvalidRequestError("invalid_request", "diagnostics must be a boolean")
        top_k_value = _validate_binary_int_query_param(top_k, "top_k", minimum=1)
        mode = "exact" if query_mode is None else query_mode
        if not isinstance(mode, str) or mode.strip() == "":
            raise InvalidRequestError("invalid_request", "query_mode must be a non-empty string when provided")
        mode = mode.strip().lower()
        if mode not in ("exact", "quantized_rerank"):
            raise UnsupportedError("unsupported", f"unsupported dense query_mode {mode!r}")
        if quantized_index_name is not None and (not isinstance(quantized_index_name, str) or not quantized_index_name):
            raise InvalidRequestError(
                "invalid_request", "quantized_index_name must be a non-empty string when provided"
            )
        rerank_value = (
            0
            if quantized_rerank_candidates is None
            else _validate_binary_int_query_param(
                quantized_rerank_candidates, "quantized_rerank_candidates", minimum=0
            )
        )
        if mode == "exact" and (quantized_index_name is not None or quantized_rerank_candidates is not None):
            raise InvalidRequestError("invalid_request", "exact dense search does not accept quantized options")
        if mode == "quantized_rerank":
            if not quantized_index_name:
                raise InvalidRequestError("invalid_request", "quantized_rerank requires quantized_index_name")
            if rerank_value and rerank_value < top_k_value:
                raise InvalidRequestError(
                    "invalid_request", "quantized_rerank_candidates must be zero or at least top_k"
                )
            if index_info is not None:
                if index_info.name != index or not index_info.capabilities.typed_dense_quantized_rerank:
                    raise TreeDBConfigError("typed dense quantized rerank capability is unavailable")
                selected = next(
                    (item for item in index_info.quantized_indexes if item.name == quantized_index_name), None
                )
                if not _is_legacy_scalar_u8_v1_index(selected):
                    raise TreeDBConfigError(
                        "typed dense quantized rerank requires the selected legacy scalar_u8/v1 index"
                    )
                if type(index_info.vector_ef_search) is not int or not 0 < index_info.vector_ef_search < 1 << 63:
                    raise TreeDBConfigError("typed dense quantized rerank requires a positive IndexInfo vector_ef_search")
        ef_search_value = None
        if ef_search is not None:
            ef_search_value = _validate_binary_int_query_param(ef_search, "ef_search", minimum=0)
        canonical = (
            index_info is not None
            and getattr(index_info, "vector_representation", "") == "cosine_normalized_f32_v1"
        )
        if diagnostics and not canonical:
            raise TreeDBConfigError("dense diagnostics require cosine_normalized_f32_v1 IndexInfo")
        if canonical:
            assert index_info is not None
            if (
                index_info.name != index
                or index_info.extra.get("typed_input") is not True
                or index_info.vector_strategy != "column_graph"
                or index_info.metric != "cosine"
                or index_info.generation <= 0
                or len(query_embedding) != index_info.dimension
            ):
                raise TreeDBConfigError("normalized dense search requires matching selected typed IndexInfo")
            if self._native is None:
                try:
                    if not all(math.isfinite(float(value)) for value in query_embedding):
                        raise ValueError()
                except (TypeError, ValueError, OverflowError) as exc:
                    raise TreeDBConfigError("normalized dense query must be finite") from exc
            if ef_search_value in (None, 0):
                ef_search_value = index_info.vector_ef_search
            if type(ef_search_value) is not int or not 0 < ef_search_value < 1 << 63:
                raise TreeDBConfigError("normalized dense search requires a positive IndexInfo vector_ef_search")
            if mode == "quantized_rerank" and rerank_value == 0:
                rerank_value = ef_search_value
            if mode == "quantized_rerank" and rerank_value < top_k_value:
                raise TreeDBConfigError("normalized dense rerank width must be at least top_k")
            if top_k_value > 1 << 20 or ef_search_value > 1 << 20 or rerank_value > 1 << 20:
                raise TreeDBConfigError("normalized dense K, E, and R must not exceed 1048576")
        normalized_filter = normalize_filter(filter)
        filter_requested = normalized_filter is not None
        if self._native is not None:
            from ._native import _dense_request, _dense_response, _section, _uint

            if (
                index_info is None
                or index_info.name != index
                or index_info.extra.get("typed_input") is not True
                or index_info.vector_strategy != "column_graph"
                or index_info.metric != "cosine"
                or index_info.generation <= 0
                or len(query_embedding) != index_info.dimension
            ):
                raise TreeDBConfigError("native dense search requires matching selected typed IndexInfo")
            if mode == "quantized_rerank":
                if not index_info.capabilities.typed_dense_quantized_rerank:
                    raise TreeDBConfigError("native dense quantized rerank capability is unavailable")
                selected = next(
                    (item for item in index_info.quantized_indexes if item.name == quantized_index_name), None
                )
                if not _is_legacy_scalar_u8_v1_index(selected):
                    raise TreeDBConfigError(
                        "native dense quantized rerank requires the selected legacy scalar_u8/v1 index"
                    )
                if ef_search_value in (None, 0):
                    ef_search_value = index_info.vector_ef_search
                if type(ef_search_value) is not int or not 0 < ef_search_value < 1 << 63:
                    raise TreeDBConfigError(
                        "native dense quantized rerank requires a positive IndexInfo vector_ef_search"
                    )
            if route not in (None, "ann") or (
                expected_generation is not None and expected_generation != index_info.generation
            ):
                raise TreeDBConfigError("native dense route or generation conflicts with IndexInfo")
            version = 4 if canonical else (3 if mode == "quantized_rerank" else 2)
            payload = _dense_request(
                index,
                query_embedding,
                top_k_value,
                ef_search_value or 0,
                index_info.generation,
                return_embedding,
                normalized_filter,
            )
            deadline = _uint(time.time_ns() + int(self._native.timeout * 1_000_000_000))
            sections = _section(129, payload) + _section(4, deadline)
            if version == 3:
                from ._native import _dense_quantized_options

                sections += _section(135, _dense_quantized_options(mode, quantized_index_name, rerank_value))
            elif version == 4:
                from ._native import _dense_normalized_options

                sections += _section(137, _dense_normalized_options(mode, quantized_index_name, rerank_value))
                if diagnostics:
                    sections += _section(139, _uint(1))
            try:
                raw = await self._native.command(64, version, sections, "dense_vector_search_versions")
                decoded = _dense_response(
                    raw,
                    top_k_value,
                    version=version,
                    query_mode=mode,
                    quantized_index_name=quantized_index_name,
                    quantized_rerank_candidates=rerank_value,
                    ef_search=ef_search_value or 0,
                    query_dimension=len(query_embedding),
                    expected_generation=index_info.generation,
                    filter_requested=filter_requested,
                    return_embedding=return_embedding,
                    diagnostics=diagnostics,
                )
            except Exception as exc:
                if version == 4 and diagnostics and mode == "exact":
                    _reject_unauthenticated_dense_exact_failure(exc)
                if mode == "quantized_rerank" and (version == 3 or diagnostics):
                    _validate_dense_failure_proofs(
                        exc,
                        query_mode=mode,
                        quantized_index_name=quantized_index_name,
                        top_k=top_k_value,
                        ef_search=ef_search_value or 0,
                        rerank_candidates=rerank_value,
                        query_dimension=len(query_embedding),
                        expected_generation=index_info.generation,
                        filter_requested=filter_requested,
                    )
                raise
            if version == 4:
                ids, payloads, scores, candidates, work, score_plane, route_identity = decoded
            elif version == 3:
                ids, payloads, scores, candidates, work, score_plane = decoded
                route_identity = None
            else:
                ids, payloads, scores, candidates, work = decoded
                score_plane = None
                route_identity = None
            documents = []
            for item_id, document_raw, score in zip(ids, payloads, scores):
                try:
                    document = Document.from_dict(
                        _decode_native_dense_document_json(document_raw, reject_duplicates=version >= 3)
                    )
                    if document.id.encode("utf-8") != item_id:
                        raise ValueError("document ID mismatch")
                    if document.score is not None:
                        raise ValueError("document score must use the native result envelope")
                    document.score = score
                except (ValueError, KeyError, TypeError, OverflowError) as exc:
                    raise TreeDBProtocolError(
                        "invalid native dense document", dense_work=work, score_plane=score_plane
                    ) from exc
                documents.append(document)
            if not _dense_document_embeddings_match(documents, return_embedding, len(query_embedding)):
                raise TreeDBProtocolError(
                    "native dense documents do not match return_embedding",
                    dense_work=work,
                    score_plane=score_plane,
                )
            if version == 3 and return_embedding and not _dense_embedding_scores_match_query(
                documents, query_embedding
            ):
                raise TreeDBProtocolError(
                    "native dense scores do not match returned embeddings",
                    dense_work=work,
                    score_plane=score_plane,
                )
            if version >= 3 and not all(
                _document_matches_filter(document, normalized_filter) for document in documents
            ):
                raise TreeDBProtocolError(
                    "native dense document does not satisfy the request filter",
                    dense_work=work,
                    score_plane=score_plane,
                )
            return DenseVectorSearchResponse(
                index=index_info,
                documents=documents,
                metric=index_info.metric,
                exact=False,
                candidates=candidates,
                route="ann",
                native_command_version=version,
                dense_work=work,
                score_plane=score_plane,
                route_identity=route_identity,
            )

        request: dict[str, Any] = {
            "query_embedding": [float(value) for value in query_embedding],
            "top_k": top_k_value,
            "return_embedding": return_embedding,
        }
        if route is not None:
            request["route"] = route
        if ef_search_value is not None:
            request["ef_search"] = ef_search_value
        if query_mode is not None or canonical:
            request["query_mode"] = mode
        if mode == "quantized_rerank":
            request["quantized_index_name"] = quantized_index_name
            if rerank_value:
                request["quantized_rerank_candidates"] = rerank_value
        if canonical:
            assert index_info is not None
            if expected_generation is not None and expected_generation != index_info.generation:
                raise TreeDBConfigError("dense generation conflicts with IndexInfo")
            request["vector_representation"] = index_info.vector_representation
            request["expected_generation"] = index_info.generation
            if diagnostics:
                request["diagnostics"] = True
        if normalized_filter is not None:
            request["filter"] = normalized_filter
        if not canonical:
            _add_expected_generation(request, expected_generation)
        try:
            payload = await self._request(
                "POST",
                self._index_path(index, "search", "vector"),
                request,
                dense_proof=True,
                dense_score_plane=mode == "quantized_rerank" and (not canonical or diagnostics),
            )
            response = _parse_response("vector search response", DenseVectorSearchResponse.from_dict, payload)
            if response.index.vector_representation == "cosine_normalized_f32_v1" and not canonical:
                raise TreeDBProtocolError(
                    "normalized dense HTTP search requires matching caller-held IndexInfo",
                    dense_work=response.dense_work,
                    score_plane=response.score_plane,
                )
            if canonical:
                assert index_info is not None
                _validate_http_dense_normalized_response(
                    response,
                    index=index,
                    top_k=top_k_value,
                    ef_search=ef_search_value or 0,
                    query_dimension=len(request["query_embedding"]),
                    query_mode=mode,
                    quantized_index_name=quantized_index_name,
                    quantized_rerank_candidates=rerank_value,
                    expected_generation=index_info.generation,
                    filter_requested=filter_requested,
                    normalized_filter=normalized_filter,
                    return_embedding=return_embedding,
                    diagnostics=diagnostics,
                )
                if diagnostics and mode == "quantized_rerank":
                    assert quantized_index_name is not None
                    _validate_http_dense_quantized_response(
                        response,
                        index=index,
                        top_k=top_k_value,
                        ef_search=ef_search_value or 0,
                        query_embedding=request["query_embedding"],
                        query_dimension=len(request["query_embedding"]),
                        quantized_index_name=quantized_index_name,
                        quantized_rerank_candidates=rerank_value,
                        expected_generation=index_info.generation,
                        filter_requested=filter_requested,
                        return_embedding=return_embedding,
                        rescore_embeddings=False,
                    )
            elif mode == "quantized_rerank":
                assert quantized_index_name is not None
                _validate_http_dense_quantized_response(
                    response,
                    index=index,
                    top_k=top_k_value,
                    ef_search=ef_search_value or 0,
                    query_embedding=request["query_embedding"],
                    query_dimension=len(request["query_embedding"]),
                    quantized_index_name=quantized_index_name,
                    quantized_rerank_candidates=rerank_value,
                    expected_generation=expected_generation,
                    filter_requested=filter_requested,
                    return_embedding=return_embedding,
                )
                if not all(_document_matches_filter(document, normalized_filter) for document in response.documents):
                    raise TreeDBProtocolError(
                        "dense HTTP document does not satisfy the request filter",
                        dense_work=response.dense_work,
                        score_plane=response.score_plane,
                    )
            elif response.score_plane is not None:
                raise TreeDBProtocolError(
                    "dense HTTP exact response unexpectedly includes a score-plane proof",
                    dense_work=response.dense_work,
                    score_plane=response.score_plane,
                )
            elif not _dense_document_embeddings_match(
                response.documents, return_embedding, len(request["query_embedding"])
            ):
                raise TreeDBProtocolError(
                    "dense HTTP documents do not match return_embedding",
                    dense_work=response.dense_work,
                )
        except Exception as exc:
            if canonical and diagnostics and mode == "exact":
                _reject_unauthenticated_dense_exact_failure(exc)
            if mode == "quantized_rerank":
                _validate_dense_failure_proofs(
                    exc,
                    query_mode=mode,
                    quantized_index_name=quantized_index_name,
                    top_k=top_k_value,
                    ef_search=ef_search_value or 0,
                    rerank_candidates=rerank_value,
                    query_dimension=len(request["query_embedding"]),
                    expected_generation=request.get("expected_generation"),
                    filter_requested=filter_requested,
                    default_ef_search=(
                        index_info.vector_ef_search
                        if index_info is not None and request.get("expected_generation") == index_info.generation
                        else None
                    ),
                )
            raise
        return response

    async def search_vector_index(
        self,
        index: str,
        query_embedding: Sequence[float],
        top_k: int,
        *,
        vector_index_name: Optional[str] = None,
        ef_search: Optional[int] = None,
        query_mode: Optional[str] = None,
        quantized_index_name: Optional[str] = None,
        quantized_rerank_candidates: Optional[int] = None,
        stats_mode: Optional[str] = None,
        expected_generation: Optional[int] = None,
        query_embedding_encoding: str = "json",
        response_format: Optional[str] = None,
    ) -> Union[BenchmarkVectorSearchResponse, BenchmarkVectorSearchIDsResponse]:
        """Run fail-closed no-document vector-index benchmark search."""
        if query_embedding_encoding == "f32_le":
            query = _encode_f32_le_bytes(query_embedding)
            params = _binary_vector_index_query_params(
                top_k=top_k,
                vector_index_name=vector_index_name,
                ef_search=ef_search,
                query_mode=query_mode,
                quantized_index_name=quantized_index_name,
                quantized_rerank_candidates=quantized_rerank_candidates,
                stats_mode=stats_mode,
                expected_generation=expected_generation,
                response_format=response_format,
            )
            payload = await self._request_bytes(
                "POST",
                self._index_path(index, "search") + "/vector-index:binary",
                query,
                BINARY_VECTOR_SEARCH_F32LE_CONTENT_TYPE,
                query_params=params,
                retry_broken_connection=True,
            )
            return _parse_benchmark_vector_search_response(payload, response_format)

        request: dict[str, Any] = {"top_k": top_k}
        _add_query_embedding(request, query_embedding, query_embedding_encoding)
        _add_expected_generation(request, expected_generation)
        if vector_index_name:
            request["vector_index_name"] = vector_index_name
        if ef_search is not None:
            request["ef_search"] = int(ef_search)
        _add_optional_non_empty_string(request, "query_mode", query_mode, "query_mode")
        _add_optional_non_empty_string(request, "quantized_index_name", quantized_index_name, "quantized_index_name")
        if quantized_rerank_candidates is not None:
            request["quantized_rerank_candidates"] = int(quantized_rerank_candidates)
        _add_optional_non_empty_string(request, "stats_mode", stats_mode, "stats_mode")
        _add_optional_non_empty_string(request, "response_format", response_format, "response_format")
        payload = await self._request(
            "POST", self._index_path(index, "search", "vector-index"), request, retry_broken_connection=True
        )
        return _parse_benchmark_vector_search_response(payload, response_format)

    async def search_keyword(
        self,
        index: str,
        query: str,
        top_k: int,
        *,
        text_query_mode: Optional[str] = None,
        operator: Optional[str] = None,
        candidate_limit: Optional[int] = None,
        max_postings_scanned: Optional[int] = None,
        filter: Optional[FilterLike] = None,
        return_embedding: bool = False,
        expected_generation: Optional[int] = None,
    ) -> KeywordSearchResponse:
        """Run ranked keyword search through the TreeDB service."""
        _validate_expected_generation(expected_generation)
        request = KeywordSearchRequest(
            expected_generation=expected_generation,
            query=query,
            top_k=top_k,
            text_query_mode=text_query_mode,
            operator=operator,
            candidate_limit=candidate_limit,
            max_postings_scanned=max_postings_scanned,
            filter=filter,
            return_embedding=return_embedding,
        ).to_dict()
        payload = await self._request("POST", self._index_path(index, "search", "keyword"), request)
        return _parse_response("keyword search response", KeywordSearchResponse.from_dict, payload)

    async def search_hybrid(
        self,
        index: str,
        *,
        query: Optional[str] = None,
        query_embedding: Optional[Sequence[float]] = None,
        top_k: int,
        text_query_mode: Optional[str] = None,
        text_operator: Optional[str] = None,
        candidate_limit: Optional[int] = None,
        text_candidate_limit: Optional[int] = None,
        max_postings_scanned: Optional[int] = None,
        vector_candidate_limit: Optional[int] = None,
        vector_query_mode: Optional[str] = None,
        quantized_index_name: Optional[str] = None,
        quantized_rerank_candidates: Optional[int] = None,
        ef_search: Optional[int] = None,
        max_chunks_per_parent: Optional[int] = None,
        fusion: Optional[Union[HybridFusionOptions, Mapping[str, Any]]] = None,
        filter: Optional[FilterLike] = None,
        return_embedding: bool = False,
        expected_generation: Optional[int] = None,
    ) -> HybridSearchResponse:
        """Run TreeDB collection-native hybrid text/vector search."""
        if not query and query_embedding is None:
            raise InvalidRequestError("invalid_request", "search_hybrid requires query or query_embedding")
        if not query and (
            text_query_mode is not None or text_operator is not None or max_postings_scanned is not None
        ):
            raise InvalidRequestError("invalid_request", "search_hybrid lexical options require query")
        _validate_expected_generation(expected_generation)
        request = HybridSearchRequest(
            expected_generation=expected_generation,
            query=query,
            query_embedding=query_embedding,
            top_k=top_k,
            text_query_mode=text_query_mode,
            text_operator=text_operator,
            candidate_limit=candidate_limit,
            text_candidate_limit=text_candidate_limit,
            max_postings_scanned=max_postings_scanned,
            vector_candidate_limit=vector_candidate_limit,
            vector_query_mode=vector_query_mode,
            quantized_index_name=quantized_index_name,
            quantized_rerank_candidates=quantized_rerank_candidates,
            ef_search=ef_search,
            max_chunks_per_parent=max_chunks_per_parent,
            fusion=fusion,
            filter=filter,
            return_embedding=return_embedding,
        ).to_dict()
        payload = await self._request("POST", self._index_path(index, "search", "hybrid"), request)
        return _parse_response("hybrid search response", HybridSearchResponse.from_dict, payload)

    def _index_path(self, index: str, *parts: str) -> str:
        encoded = urllib.parse.quote(index, safe="")
        suffix = "/".join(urllib.parse.quote(part, safe="") for part in parts)
        if suffix:
            return f"/v1/indexes/{encoded}/{suffix}"
        return f"/v1/indexes/{encoded}"

    async def _request(
        self,
        method: str,
        path: str,
        body: Optional[Mapping[str, Any]] = None,
        *,
        retry_broken_connection: bool = False,
        dense_proof: bool = False,
        dense_score_plane: bool = False,
    ) -> Any:
        data: Optional[bytes] = None
        headers = {"Accept": "application/json"}
        if body is not None:
            try:
                data = json.dumps(body, allow_nan=False, separators=(",", ":")).encode("utf-8")
            except (TypeError, ValueError) as exc:
                raise InvalidRequestError("invalid_request", f"request payload is not JSON-serializable: {exc}") from exc
            headers["Content-Type"] = "application/json"
        return await self._send_request(
            method,
            path,
            data,
            headers,
            retry_broken_connection=retry_broken_connection,
            dense_proof=dense_proof,
            dense_score_plane=dense_score_plane,
        )

    async def _request_bytes(
        self,
        method: str,
        path: str,
        body: bytes,
        content_type: str,
        *,
        query_params: Optional[Sequence[tuple[str, str]]] = None,
        retry_broken_connection: bool = False,
    ) -> Any:
        if query_params:
            path = path + "?" + urllib.parse.urlencode(query_params)
        headers = {"Accept": "application/json", "Content-Type": content_type}
        return await self._send_request(method, path, body, headers, retry_broken_connection=retry_broken_connection)

    def _acquire_http_connection(self) -> http.client.HTTPConnection:
        with self._pool_lock:
            if self._closed:
                raise TreeDBTransportError("TreeDB client is closed")
            if self._connection_pool:
                return self._connection_pool.pop()
        assert self._hostname is not None
        return self._connection_type(self._hostname, self._port, timeout=self.timeout)

    def _release_http_connection(self, conn: http.client.HTTPConnection, *, reusable: bool) -> None:
        if not reusable:
            try:
                conn.close()
            except Exception:
                pass
            return
        with self._pool_lock:
            if self._closed or len(self._connection_pool) >= self._max_pool_size:
                close_now = True
            else:
                self._connection_pool.append(conn)
                close_now = False
        if close_now:
            try:
                conn.close()
            except Exception:
                pass

    async def _send_request(
        self,
        method: str,
        path: str,
        data: Optional[bytes],
        headers: Mapping[str, str],
        *,
        retry_broken_connection: bool = False,
        dense_proof: bool = False,
        dense_score_plane: bool = False,
    ) -> Any:
        if self._closed:
            raise TreeDBTransportError("TreeDB client is closed")
        return await asyncio.to_thread(
            self._send_request_sync,
            method,
            path,
            data,
            dict(headers),
            retry_broken_connection,
            dense_proof,
            dense_score_plane,
        )

    def _send_request_sync(
        self,
        method: str,
        path: str,
        data: Optional[bytes],
        headers: dict[str, str],
        retry_broken_connection: bool,
        dense_proof: bool,
        dense_score_plane: bool,
    ) -> Any:
        if self._closed:
            raise TreeDBTransportError("TreeDB client is closed")
        url = self.base_url + path
        if not retry_broken_connection or self._benchmark_uses_proxy:
            opener = urllib.request.build_opener()
            for attempt in range(2 if retry_broken_connection else 1):
                request = urllib.request.Request(url, data=data, headers=dict(headers), method=method)
                try:
                    with opener.open(request, timeout=self.timeout) as response:
                        response_body = response.read()
                        return self._decode_success(
                            response.getcode(),
                            response_body,
                            dense_proof=dense_proof,
                            dense_score_plane=dense_score_plane,
                        )
                except urllib.error.HTTPError as exc:
                    try:
                        try:
                            response_body = exc.read()
                        except (socket.timeout, TimeoutError) as read_exc:
                            raise TreeDBTimeoutError(
                                f"TreeDB request to {url} timed out after {self.timeout} seconds"
                            ) from read_exc
                        except (
                            http.client.RemoteDisconnected,
                            http.client.IncompleteRead,
                            ConnectionResetError,
                            ConnectionAbortedError,
                            BrokenPipeError,
                            OSError,
                        ) as read_exc:
                            if retry_broken_connection and attempt == 0:
                                continue
                            raise TreeDBTransportError(f"TreeDB request to {url} failed: {read_exc}") from read_exc
                    finally:
                        exc.close()
                    raise self._decode_error(
                        exc.code,
                        response_body,
                        dense_proof=dense_proof,
                        dense_score_plane=dense_score_plane,
                    ) from None
                except urllib.error.URLError as exc:
                    if retry_broken_connection and attempt == 0 and _is_broken_connection(exc.reason):
                        continue
                    if _is_timeout(exc.reason):
                        raise TreeDBTimeoutError(
                            f"TreeDB request to {url} timed out after {self.timeout} seconds"
                        ) from exc
                    raise TreeDBTransportError(f"TreeDB request to {url} failed: {exc.reason}") from exc
                except (socket.timeout, TimeoutError) as exc:
                    raise TreeDBTimeoutError(
                        f"TreeDB request to {url} timed out after {self.timeout} seconds"
                    ) from exc
                except (
                    http.client.RemoteDisconnected,
                    http.client.IncompleteRead,
                    ssl.SSLEOFError,
                    ssl.SSLZeroReturnError,
                    ConnectionResetError,
                    ConnectionAbortedError,
                    BrokenPipeError,
                ) as exc:
                    if retry_broken_connection and attempt == 0:
                        continue
                    raise TreeDBTransportError(f"TreeDB request to {url} failed: {exc}") from exc

        for attempt in range(2 if retry_broken_connection else 1):
            conn = self._acquire_http_connection()
            reusable = False
            try:
                conn.request(method, self._request_prefix + path, body=data, headers=dict(headers))
                response = conn.getresponse()
                try:
                    response_body = response.read()
                    reusable = not response.will_close
                    if 200 <= response.status < 300:
                        return self._decode_success(
                            response.status,
                            response_body,
                            dense_proof=dense_proof,
                            dense_score_plane=dense_score_plane,
                        )
                    raise self._decode_error(
                        response.status,
                        response_body,
                        dense_proof=dense_proof,
                        dense_score_plane=dense_score_plane,
                    )
                finally:
                    response.close()
            except (
                http.client.RemoteDisconnected,
                http.client.CannotSendRequest,
                http.client.ResponseNotReady,
                http.client.BadStatusLine,
                http.client.IncompleteRead,
                ssl.SSLEOFError,
                ssl.SSLZeroReturnError,
                ConnectionResetError,
                ConnectionAbortedError,
                BrokenPipeError,
            ) as exc:
                reusable = False
                if retry_broken_connection and attempt == 0:
                    continue
                raise TreeDBTransportError(f"TreeDB request to {url} failed: {exc}") from exc
            except (socket.timeout, TimeoutError) as exc:
                reusable = False
                raise TreeDBTimeoutError(
                    f"TreeDB request to {url} timed out after {self.timeout} seconds"
                ) from exc
            except OSError as exc:
                reusable = False
                raise TreeDBTransportError(f"TreeDB request to {url} failed: {exc}") from exc
            finally:
                self._release_http_connection(conn, reusable=reusable)

    def _decode_success(
        self,
        status_code: int,
        body: bytes,
        *,
        dense_proof: bool = False,
        dense_score_plane: bool = False,
    ) -> Any:
        decoded = _decode_json_body(
            body,
            status_code=status_code,
            dense_proof=dense_proof,
            dense_score_plane=dense_score_plane,
        )
        if isinstance(decoded, Mapping) and "error" in decoded:
            error = decoded.get("error")
            if isinstance(error, Mapping):
                code = str(error.get("code", "internal"))
                message = str(error.get("message", ""))
                work, score_plane = (
                    _error_dense_proofs(error, score_plane_allowed=dense_score_plane)
                    if dense_proof
                    else (None, None)
                )
                raise service_error_from_code(
                    code,
                    message,
                    status_code=status_code,
                    response_body=_body_to_text(body),
                    dense_work=work,
                    score_plane=score_plane,
                )
            raise TreeDBProtocolError(
                "error envelope must contain an object", status_code=status_code, response_body=_body_to_text(body)
            )
        return decoded

    def _decode_error(
        self,
        status_code: int,
        body: bytes,
        *,
        dense_proof: bool = False,
        dense_score_plane: bool = False,
    ) -> Exception:
        decoded = _decode_json_body(
            body,
            status_code=status_code,
            dense_proof=dense_proof,
            dense_score_plane=dense_score_plane,
        )
        if not isinstance(decoded, Mapping):
            return TreeDBProtocolError(
                f"TreeDB service returned HTTP {status_code} with a non-object JSON body",
                status_code=status_code,
                response_body=_body_to_text(body),
            )
        error = decoded.get("error")
        if not isinstance(error, Mapping):
            return TreeDBProtocolError(
                f"TreeDB service returned HTTP {status_code} without an error envelope",
                status_code=status_code,
                response_body=_body_to_text(body),
            )
        code = str(error.get("code", "internal"))
        message = str(error.get("message", ""))
        work, score_plane = (
            _error_dense_proofs(error, score_plane_allowed=dense_score_plane)
            if dense_proof
            else (None, None)
        )
        return service_error_from_code(
            code,
            message,
            status_code=status_code,
            response_body=_body_to_text(body),
            dense_work=work,
            score_plane=score_plane,
        )
