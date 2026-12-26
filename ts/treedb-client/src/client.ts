/**
 * TreeDB Document Service HTTP & Native TDB1 v1.1 Client (`@treedb/client`).
 */

import {
  InvalidRequestError,
  TreeDBConfigError,
  TreeDBProtocolError,
  TreeDBTimeoutError,
  TreeDBTransportError,
  UnsupportedError,
  serviceErrorFromCode,
} from "./errors.js";
import { type FilterInput, InvalidFilterError, normalizeFilter } from "./filters.js";
import {
  type BenchmarkVectorIndexOptions,
  type BenchmarkVectorSearchIdsResponse,
  type BenchmarkVectorSearchResponse,
  type CountDocumentsResponse,
  type DeleteDocumentsResponse,
  type DenseVectorSearchResponse,
  type Document,
  type FilterDocumentsResponse,
  type HealthResponse,
  type HybridFusionOptions,
  type HybridSearchResponse,
  type IndexInfo,
  type KeywordSearchResponse,
  type OptimizeIndexResponse,
  type ReplaceSourceByIdResponse,
  type ResetIndexResponse,
  type ScalarFieldDeclaration,
  type UpdateMetadataByIdResponse,
  type UpsertDocumentsResponse,
  isPlainObject,
  parseIndexInfo,
  serializeDocumentForWrite,
} from "./models.js";
import { NativeConnection } from "./native.js";

export const BINARY_VECTOR_SEARCH_F32LE_CONTENT_TYPE =
  "application/vnd.treedb.vector-search.f32le";

const DEFAULT_TIMEOUT_MS = 30_000;

export interface TreeDBClientOptions {
  baseUrl: string;
  timeoutMs?: number;
  nativeAddress?: string;
  maxFrameSize?: number;
}

export interface CreateIndexOptions {
  metric?: string;
  scalarFields?: readonly ScalarFieldDeclaration[];
  vectorIndexOptions?: BenchmarkVectorIndexOptions;
  typedInput?: boolean;
  columnGraphServing?: Record<string, unknown>;
}

export interface ResetIndexOptions {
  dimension: number;
  metric?: string;
  dropOld?: boolean;
  vectorIndexOptions?: BenchmarkVectorIndexOptions;
}

export interface OptimizeIndexOptions {
  vectorIndexName?: string;
  expectedGeneration?: number;
  columnGraphServing?: Record<string, unknown>;
  columnGraphAction?: string;
}

export interface UpsertDocumentsOptions {
  expectedGeneration?: number;
  deferVectorIndexRebuild?: boolean;
  indexInfo?: IndexInfo;
}

export interface ReplaceSourceByIdOptions {
  expectedGeneration: number;
  indexInfo?: IndexInfo;
}

export interface UpdateMetadataByIdOptions {
  expectedGeneration: number;
  indexInfo?: IndexInfo;
}

export interface DeleteDocumentsOptions {
  ids?: readonly string[];
  filter?: FilterInput;
  expectedGeneration?: number;
}

export interface CountDocumentsOptions {
  filter?: FilterInput | null;
  expectedGeneration?: number;
}

export interface FilterDocumentsOptions {
  filter?: FilterInput | null;
  limit?: number;
  offset?: number;
  returnEmbedding?: boolean;
  afterId?: string;
  cursorPage?: boolean;
  expectedGeneration?: number;
}

export interface QueryByEmbeddingOptions {
  filter?: FilterInput | null;
  route?: "ann" | "exact";
  efSearch?: number;
  queryMode?: "exact" | "quantized_rerank";
  quantizedIndexName?: string;
  quantizedRerankCandidates?: number;
  returnEmbedding?: boolean;
  diagnostics?: boolean;
  expectedGeneration?: number;
  indexInfo?: IndexInfo;
}

export interface KeywordSearchOptions {
  textQueryMode?: "boolean" | "literal";
  operator?: "and" | "or";
  candidateLimit?: number;
  maxPostingsScanned?: number;
  filter?: FilterInput | null;
  returnEmbedding?: boolean;
  expectedGeneration?: number;
}

export interface HybridSearchOptions {
  query?: string;
  queryEmbedding?: readonly number[];
  topK: number;
  textQueryMode?: "boolean" | "literal";
  textOperator?: "and" | "or";
  candidateLimit?: number;
  textCandidateLimit?: number;
  maxPostingsScanned?: number;
  vectorCandidateLimit?: number;
  vectorQueryMode?: "exact" | "quantized_rerank";
  quantizedIndexName?: string;
  quantizedRerankCandidates?: number;
  efSearch?: number;
  maxChunksPerParent?: number;
  fusion?: HybridFusionOptions;
  filter?: FilterInput | null;
  returnEmbedding?: boolean;
  expectedGeneration?: number;
}

export interface SearchVectorIndexOptions {
  vectorIndexName?: string;
  efSearch?: number;
  queryMode?: "exact" | "quantized_rerank";
  quantizedIndexName?: string;
  quantizedRerankCandidates?: number;
  statsMode?: string;
  expectedGeneration?: number;
  queryEmbeddingEncoding?: "json" | "f32_le_b64" | "f32_le";
  responseFormat?: "ids";
}

export interface GetManyOptions {
  indexInfo?: IndexInfo;
}

/**
 * Zero-runtime-dependency TypeScript/Node.js client for the TreeDB document
 * service over HTTP (JSON + `f32le` binary vector search) and optional native
 * `TDB1` v1.1 TCP (`node:net`).
 */
export class TreeDBClient {
  readonly baseUrl: string;
  readonly timeoutMs: number;
  readonly nativeAddress?: string;
  private readonly nativeConn: NativeConnection | null;

  constructor(options: TreeDBClientOptions | string, extra?: Omit<TreeDBClientOptions, "baseUrl">) {
    const resolved: TreeDBClientOptions =
      typeof options === "string" ? { baseUrl: options, ...extra } : options;
    this.baseUrl = normalizeBaseUrl(resolved.baseUrl);
    const timeoutMs = resolved.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    if (typeof timeoutMs !== "number" || !Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new TreeDBConfigError("timeoutMs must be a positive finite number");
    }
    this.timeoutMs = timeoutMs;
    this.nativeAddress = resolved.nativeAddress;
    this.nativeConn =
      resolved.nativeAddress !== undefined
        ? new NativeConnection(resolved.nativeAddress, {
            timeoutMs: this.timeoutMs,
            maxFrameSize: resolved.maxFrameSize,
          })
        : null;
  }

  /** Underlying native TDB1 TCP connection, if `nativeAddress` was configured. */
  get native(): NativeConnection | null {
    return this.nativeConn;
  }

  /** Close any active native TCP connection. */
  close(): void {
    this.nativeConn?.close();
  }

  /** `GET /v1/health` */
  async health(): Promise<HealthResponse> {
    const payload = await this.requestJson("GET", "/v1/health");
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("health response must be a JSON object");
    }
    return payload as HealthResponse;
  }

  /** Send a native TDB1 `PING` frame (requires `nativeAddress`). */
  async ping(): Promise<void> {
    if (this.nativeConn === null) {
      throw new UnsupportedError("unsupported", "ping requires nativeAddress");
    }
    await this.nativeConn.ping();
  }

  /** `POST /v1/indexes` — create or idempotently open a compatible document index. */
  async createIndex(
    name: string,
    dimension: number,
    options?: CreateIndexOptions,
  ): Promise<IndexInfo> {
    if (typeof name !== "string" || name.trim() === "") {
      throw new InvalidRequestError("invalid_request", "index name must be a non-empty string");
    }
    if (!Number.isInteger(dimension) || dimension <= 0) {
      throw new InvalidRequestError("invalid_request", "dimension must be a positive integer");
    }
    const body: Record<string, unknown> = { name, dimension };
    const metric = options?.metric ?? "cosine";
    if (metric !== undefined) {
      if (typeof metric !== "string" || metric.trim() === "") {
        throw new InvalidRequestError("invalid_request", "metric must be a non-empty string");
      }
      body.metric = metric;
    }
    if (options?.typedInput) {
      body.typed_input = true;
    }
    if (options?.columnGraphServing !== undefined) {
      body.column_graph_serving = { ...options.columnGraphServing };
    }
    if (options?.scalarFields !== undefined) {
      body.scalar_fields = options.scalarFields.map((sf) => ({
        field: sf.field,
        value_type: sf.value_type ?? "string",
      }));
    }
    if (options?.vectorIndexOptions !== undefined) {
      body.vector_index_options = { ...options.vectorIndexOptions };
    }
    const payload = await this.requestJson("POST", "/v1/indexes", body);
    return extractIndexEnvelope(payload);
  }

  /** Idempotent alias for `createIndex` (`POST /v1/indexes`). */
  async ensureIndex(
    name: string,
    dimension: number,
    options?: CreateIndexOptions,
  ): Promise<IndexInfo> {
    return await this.createIndex(name, dimension, options);
  }

  /** `GET /v1/indexes/{index}` */
  async getIndexInfo(name: string): Promise<IndexInfo> {
    const payload = await this.requestJson("GET", indexPath(name));
    return extractIndexEnvelope(payload);
  }

  /** `POST /v1/indexes/{index}/reset` */
  async resetIndex(index: string, options: ResetIndexOptions): Promise<ResetIndexResponse> {
    if (!Number.isInteger(options.dimension) || options.dimension <= 0) {
      throw new InvalidRequestError("invalid_request", "dimension must be a positive integer");
    }
    const body: Record<string, unknown> = {
      dimension: options.dimension,
      drop_old: Boolean(options.dropOld ?? false),
    };
    if (options.metric !== undefined) {
      if (typeof options.metric !== "string" || options.metric.trim() === "") {
        throw new InvalidRequestError("invalid_request", "metric must be a non-empty string");
      }
      body.metric = options.metric;
    }
    if (options.vectorIndexOptions !== undefined) {
      body.vector_index_options = { ...options.vectorIndexOptions };
    }
    const payload = await this.requestJson("POST", indexPath(index, "reset"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("reset index response must be a JSON object");
    }
    return payload as unknown as ResetIndexResponse;
  }

  /** `POST /v1/indexes/{index}/optimize` */
  async optimizeIndex(index: string, options?: OptimizeIndexOptions): Promise<OptimizeIndexResponse> {
    const body: Record<string, unknown> = {};
    if (options?.expectedGeneration !== undefined) {
      validateExpectedGeneration(options.expectedGeneration);
      body.expected_generation = options.expectedGeneration;
    }
    if (options?.vectorIndexName) {
      body.vector_index_name = options.vectorIndexName;
    }
    if (options?.columnGraphServing !== undefined) {
      body.column_graph_serving = { ...options.columnGraphServing };
    }
    if (options?.columnGraphAction !== undefined) {
      body.column_graph_action = options.columnGraphAction;
    }
    const payload = await this.requestJson("POST", indexPath(index, "optimize"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("optimize index response must be a JSON object");
    }
    return payload as unknown as OptimizeIndexResponse;
  }

  /**
   * `POST /v1/indexes/{index}/documents/upsert`, or native TDB1 `CommandTypedDocumentUpsert`
   * (command 65) when `nativeAddress` and matching typed `indexInfo` are supplied.
   */
  async upsertDocuments(
    index: string,
    documents: readonly Document[],
    options?: UpsertDocumentsOptions,
  ): Promise<UpsertDocumentsResponse> {
    if (
      this.nativeConn !== null &&
      options?.indexInfo !== undefined &&
      !options.deferVectorIndexRebuild
    ) {
      if (
        options.expectedGeneration !== undefined &&
        options.expectedGeneration !== options.indexInfo.generation
      ) {
        throw new TreeDBConfigError(
          "expectedGeneration conflicts with indexInfo.generation for native typed upsert",
        );
      }
      return await this.nativeConn.typedUpsert(index, documents, options.indexInfo);
    }

    if (
      options?.indexInfo !== undefined &&
      options.expectedGeneration !== undefined &&
      options.expectedGeneration !== options.indexInfo.generation
    ) {
      throw new TreeDBConfigError("expectedGeneration conflicts with indexInfo.generation");
    }

    const body: Record<string, unknown> = {
      documents: documents.map((doc) => serializeDocumentForWrite(doc)),
    };
    const effectiveGen = options?.expectedGeneration ?? options?.indexInfo?.generation;
    if (effectiveGen !== undefined) {
      validateExpectedGeneration(effectiveGen);
      body.expected_generation = effectiveGen;
    }
    if (options?.deferVectorIndexRebuild) {
      body.defer_vector_index_rebuild = true;
    }
    const payload = await this.requestJson("POST", indexPath(index, "documents", "upsert"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("upsert response must be a JSON object");
    }
    return payload as unknown as UpsertDocumentsResponse;
  }

  /**
   * `POST /v1/indexes/{index}/documents/replace_source_by_id`, or native TDB1
   * `CommandTypedSourceReplace` (command 67) when `nativeAddress` + typed `indexInfo` are supplied.
   */
  async replaceSourceById(
    index: string,
    deleteIds: readonly string[],
    documents: readonly Document[],
    options: ReplaceSourceByIdOptions,
  ): Promise<ReplaceSourceByIdResponse> {
    validateExpectedGeneration(options.expectedGeneration);
    if (this.nativeConn !== null && options.indexInfo !== undefined) {
      return await this.nativeConn.typedReplaceSource(
        index,
        deleteIds,
        documents,
        options.indexInfo,
        options.expectedGeneration,
      );
    }
    const body = {
      expected_generation: options.expectedGeneration,
      delete_ids: [...deleteIds],
      documents: documents.map((doc) => serializeDocumentForWrite(doc)),
    };
    const payload = await this.requestJson(
      "POST",
      indexPath(index, "documents", "replace_source_by_id"),
      body,
    );
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("replace_source_by_id response must be a JSON object");
    }
    return payload as unknown as ReplaceSourceByIdResponse;
  }

  /**
   * `POST /v1/indexes/{index}/documents/update_metadata_by_id`, or native TDB1
   * `CommandTypedMetadataUpdate` (command 68) when `nativeAddress` + typed `indexInfo` are supplied.
   */
  async updateMetadataById(
    index: string,
    ids: readonly string[],
    setValues: Record<string, unknown>,
    unsetPaths: readonly string[],
    options: UpdateMetadataByIdOptions,
  ): Promise<UpdateMetadataByIdResponse> {
    validateExpectedGeneration(options.expectedGeneration);
    validateMetadataUpdatePaths(setValues, unsetPaths);
    if (this.nativeConn !== null && options.indexInfo !== undefined) {
      return await this.nativeConn.typedUpdateMetadata(
        index,
        ids,
        setValues,
        unsetPaths,
        options.indexInfo,
        options.expectedGeneration,
      );
    }
    const body = {
      expected_generation: options.expectedGeneration,
      ids: [...ids],
      set: setValues,
      unset: [...unsetPaths],
    };
    const payload = await this.requestJson(
      "POST",
      indexPath(index, "documents", "update_metadata_by_id"),
      body,
    );
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("update_metadata_by_id response must be a JSON object");
    }
    return payload as unknown as UpdateMetadataByIdResponse;
  }

  /**
   * `POST /v1/indexes/{index}/documents/delete` — delete by explicit IDs or by server-side filter.
   */
  async deleteDocuments(
    index: string,
    idsOrOptions: readonly string[] | DeleteDocumentsOptions,
  ): Promise<DeleteDocumentsResponse> {
    const opts: DeleteDocumentsOptions = Array.isArray(idsOrOptions)
      ? { ids: idsOrOptions }
      : (idsOrOptions as DeleteDocumentsOptions);
    const body: Record<string, unknown> = {};
    if (opts.ids !== undefined) {
      body.ids = [...opts.ids];
    }
    if (opts.filter !== undefined) {
      const normalized = normalizeFilter(opts.filter);
      if (normalized === null) {
        throw new InvalidFilterError("delete filter cannot be null");
      }
      body.filter = normalized;
    }
    if (body.ids === undefined && body.filter === undefined) {
      throw new InvalidRequestError("invalid_request", "deleteDocuments requires ids or filter");
    }
    if (opts.expectedGeneration !== undefined) {
      validateExpectedGeneration(opts.expectedGeneration);
      body.expected_generation = opts.expectedGeneration;
    }
    const payload = await this.requestJson("POST", indexPath(index, "documents", "delete"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("delete response must be a JSON object");
    }
    return payload as unknown as DeleteDocumentsResponse;
  }

  /** `POST /v1/indexes/{index}/documents/count` */
  async countDocuments(index: string, options?: CountDocumentsOptions): Promise<CountDocumentsResponse> {
    const body: Record<string, unknown> = {};
    const normalized = normalizeFilter(options?.filter);
    if (normalized !== null) {
      body.filter = normalized;
    }
    if (options?.expectedGeneration !== undefined) {
      validateExpectedGeneration(options.expectedGeneration);
      body.expected_generation = options.expectedGeneration;
    }
    const payload = await this.requestJson("POST", indexPath(index, "documents", "count"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("count response must be a JSON object");
    }
    return payload as unknown as CountDocumentsResponse;
  }

  /** `POST /v1/indexes/{index}/documents/filter` */
  async filterDocuments(
    index: string,
    options?: FilterDocumentsOptions,
  ): Promise<FilterDocumentsResponse> {
    if (options?.afterId !== undefined && !options.cursorPage) {
      throw new InvalidRequestError("invalid_request", "afterId requires cursorPage=true");
    }
    const body: Record<string, unknown> = {
      limit: options?.limit ?? 0,
      offset: options?.offset ?? 0,
      return_embedding: options?.returnEmbedding ?? false,
    };
    if (options?.afterId !== undefined) {
      body.after_id = options.afterId;
    }
    if (options?.cursorPage) {
      body.cursor_page = true;
    }
    const normalized = normalizeFilter(options?.filter);
    if (normalized !== null) {
      body.filter = normalized;
    }
    if (options?.expectedGeneration !== undefined) {
      validateExpectedGeneration(options.expectedGeneration);
      body.expected_generation = options.expectedGeneration;
    }
    const payload = await this.requestJson("POST", indexPath(index, "documents", "filter"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("filter response must be a JSON object");
    }
    return payload as unknown as FilterDocumentsResponse;
  }

  /**
   * `POST /v1/indexes/{index}/search/vector`, or native TDB1 `CommandDenseVectorSearch`
   * (command 64) when `nativeAddress` and matching typed `indexInfo` are supplied.
   */
  async queryByEmbedding(
    index: string,
    queryEmbedding: readonly number[],
    topK: number,
    options?: QueryByEmbeddingOptions,
  ): Promise<DenseVectorSearchResponse> {
    if (!Number.isInteger(topK) || topK <= 0) {
      throw new InvalidRequestError("invalid_request", "topK must be a positive integer");
    }
    if (options?.route !== undefined && options.route !== "ann" && options.route !== "exact") {
      throw new InvalidRequestError(
        "invalid_request",
        `unsupported dense search route ${JSON.stringify(options.route)}; use 'ann' or 'exact'`,
      );
    }
    const normalizedFilter = normalizeFilter(options?.filter);

    if (this.nativeConn !== null && options?.indexInfo !== undefined) {
      if (options.route === "exact") {
        throw new TreeDBConfigError("native dense search does not support route='exact'");
      }
      if (
        options.expectedGeneration !== undefined &&
        options.expectedGeneration !== options.indexInfo.generation
      ) {
        throw new TreeDBConfigError("expectedGeneration conflicts with indexInfo.generation");
      }
      return await this.nativeConn.denseVectorSearch(
        index,
        queryEmbedding,
        topK,
        options.indexInfo,
        {
          efSearch: options.efSearch,
          queryMode: options.queryMode,
          quantizedIndexName: options.quantizedIndexName,
          quantizedRerankCandidates: options.quantizedRerankCandidates,
          returnEmbedding: options.returnEmbedding,
          diagnostics: options.diagnostics,
          filter: normalizedFilter,
        },
      );
    }

    const indexInfo = options?.indexInfo;
    const canonical =
      indexInfo !== undefined && indexInfo.vector_representation === "cosine_normalized_f32_v1";
    if (canonical) {
      if (
        indexInfo.name !== index ||
        indexInfo.typed_input !== true ||
        indexInfo.vector_strategy !== "column_graph" ||
        indexInfo.metric !== "cosine" ||
        !Number.isInteger(indexInfo.generation) ||
        indexInfo.generation <= 0 ||
        queryEmbedding.length !== indexInfo.dimension
      ) {
        throw new TreeDBConfigError(
          "normalized dense search requires matching selected typed IndexInfo",
        );
      }
      if (
        options?.expectedGeneration !== undefined &&
        options.expectedGeneration !== indexInfo.generation
      ) {
        throw new TreeDBConfigError("expectedGeneration conflicts with indexInfo.generation");
      }
    }

    const body: Record<string, unknown> = {
      query_embedding: encodeFiniteFloatArray(queryEmbedding, "queryEmbedding"),
      top_k: topK,
      return_embedding: options?.returnEmbedding ?? false,
    };
    if (options?.route !== undefined) {
      body.route = options.route;
    }
    const efSearch =
      options?.efSearch !== undefined && options.efSearch > 0
        ? options.efSearch
        : canonical
          ? indexInfo.vector_ef_search
          : options?.efSearch;
    if (efSearch !== undefined) {
      body.ef_search = efSearch;
    }
    if (options?.queryMode !== undefined || canonical) {
      body.query_mode = options?.queryMode ?? "exact";
    }
    if (options?.quantizedIndexName !== undefined) {
      body.quantized_index_name = options.quantizedIndexName;
    }
    if (options?.quantizedRerankCandidates !== undefined) {
      body.quantized_rerank_candidates = options.quantizedRerankCandidates;
    }
    if (canonical) {
      body.vector_representation = indexInfo.vector_representation;
      body.expected_generation = indexInfo.generation;
    }
    if (options?.diagnostics) {
      body.diagnostics = true;
    }
    if (normalizedFilter !== null) {
      body.filter = normalizedFilter;
    }
    if (!canonical && options?.expectedGeneration !== undefined) {
      validateExpectedGeneration(options.expectedGeneration);
      body.expected_generation = options.expectedGeneration;
    }
    const payload = await this.requestJson("POST", indexPath(index, "search", "vector"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("vector search response must be a JSON object");
    }
    return payload as unknown as DenseVectorSearchResponse;
  }

  /** `POST /v1/indexes/{index}/search/keyword` */
  async keywordSearch(
    index: string,
    query: string,
    topK: number,
    options?: KeywordSearchOptions,
  ): Promise<KeywordSearchResponse> {
    if (typeof query !== "string") {
      throw new InvalidRequestError("invalid_request", "query must be a string");
    }
    if (!Number.isInteger(topK) || topK <= 0) {
      throw new InvalidRequestError("invalid_request", "topK must be a positive integer");
    }
    const body: Record<string, unknown> = {
      query,
      top_k: topK,
      return_embedding: options?.returnEmbedding ?? false,
    };
    if (options?.textQueryMode !== undefined) {
      body.text_query_mode = options.textQueryMode;
    }
    if (options?.operator !== undefined) {
      body.operator = options.operator;
    }
    if (options?.candidateLimit !== undefined) {
      body.candidate_limit = options.candidateLimit;
    }
    if (options?.maxPostingsScanned !== undefined) {
      body.max_postings_scanned = options.maxPostingsScanned;
    }
    const normalized = normalizeFilter(options?.filter);
    if (normalized !== null) {
      body.filter = normalized;
    }
    if (options?.expectedGeneration !== undefined) {
      validateExpectedGeneration(options.expectedGeneration);
      body.expected_generation = options.expectedGeneration;
    }
    const payload = await this.requestJson("POST", indexPath(index, "search", "keyword"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("keyword search response must be a JSON object");
    }
    return payload as unknown as KeywordSearchResponse;
  }

  /** `POST /v1/indexes/{index}/search/hybrid` */
  async hybridSearch(index: string, options: HybridSearchOptions): Promise<HybridSearchResponse> {
    if (!options.query && options.queryEmbedding === undefined) {
      throw new InvalidRequestError(
        "invalid_request",
        "hybridSearch requires query or queryEmbedding",
      );
    }
    if (!Number.isInteger(options.topK) || options.topK <= 0) {
      throw new InvalidRequestError("invalid_request", "topK must be a positive integer");
    }
    const body: Record<string, unknown> = {
      top_k: options.topK,
      return_embedding: options.returnEmbedding ?? false,
    };
    if (options.query !== undefined) {
      body.query = options.query;
    }
    if (options.queryEmbedding !== undefined) {
      body.query_embedding = encodeFiniteFloatArray(options.queryEmbedding, "queryEmbedding");
    }
    if (options.textQueryMode !== undefined) {
      body.text_query_mode = options.textQueryMode;
    }
    if (options.textOperator !== undefined) {
      body.text_operator = options.textOperator;
    }
    if (options.candidateLimit !== undefined) {
      body.candidate_limit = options.candidateLimit;
    }
    if (options.textCandidateLimit !== undefined) {
      body.text_candidate_limit = options.textCandidateLimit;
    }
    if (options.maxPostingsScanned !== undefined) {
      body.max_postings_scanned = options.maxPostingsScanned;
    }
    if (options.vectorCandidateLimit !== undefined) {
      body.vector_candidate_limit = options.vectorCandidateLimit;
    }
    if (options.vectorQueryMode !== undefined) {
      body.vector_query_mode = options.vectorQueryMode;
    }
    if (options.quantizedIndexName !== undefined) {
      body.quantized_index_name = options.quantizedIndexName;
    }
    if (options.quantizedRerankCandidates !== undefined) {
      body.quantized_rerank_candidates = options.quantizedRerankCandidates;
    }
    if (options.efSearch !== undefined) {
      body.ef_search = options.efSearch;
    }
    if (options.maxChunksPerParent !== undefined) {
      body.max_chunks_per_parent = options.maxChunksPerParent;
    }
    if (options.fusion !== undefined) {
      body.fusion = { ...options.fusion };
    }
    const normalized = normalizeFilter(options.filter);
    if (normalized !== null) {
      body.filter = normalized;
    }
    if (options.expectedGeneration !== undefined) {
      validateExpectedGeneration(options.expectedGeneration);
      body.expected_generation = options.expectedGeneration;
    }
    const payload = await this.requestJson("POST", indexPath(index, "search", "hybrid"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("hybrid search response must be a JSON object");
    }
    return payload as unknown as HybridSearchResponse;
  }

  /**
   * `POST /v1/indexes/{index}/search/vector-index` (JSON / `f32_le_b64`) or
   * `POST /v1/indexes/{index}/search/vector-index:binary` (`application/vnd.treedb.vector-search.f32le`).
   */
  async searchVectorIndex(
    index: string,
    queryEmbedding: readonly number[],
    topK: number,
    options?: SearchVectorIndexOptions,
  ): Promise<BenchmarkVectorSearchResponse | BenchmarkVectorSearchIdsResponse> {
    if (!Number.isInteger(topK) || topK <= 0) {
      throw new InvalidRequestError("invalid_request", "topK must be a positive integer");
    }
    const encoding = options?.queryEmbeddingEncoding ?? "json";

    if (encoding === "f32_le") {
      const f32Bytes = encodeFloat32LE(queryEmbedding);
      const params = new URLSearchParams();
      params.set("top_k", String(topK));
      params.set("query_mode", options?.queryMode ?? "exact");
      if (options?.efSearch !== undefined) {
        params.set("ef_search", String(options.efSearch));
      }
      if (options?.vectorIndexName) {
        params.set("vector_index_name", options.vectorIndexName);
      }
      if (options?.quantizedIndexName) {
        params.set("quantized_index_name", options.quantizedIndexName);
      }
      if (options?.quantizedRerankCandidates !== undefined) {
        params.set("quantized_rerank_candidates", String(options.quantizedRerankCandidates));
      }
      if (options?.statsMode) {
        params.set("stats_mode", options.statsMode);
      }
      if (options?.expectedGeneration !== undefined) {
        validateExpectedGeneration(options.expectedGeneration);
        params.set("expected_generation", String(options.expectedGeneration));
      }
      if (options?.responseFormat) {
        params.set("response_format", options.responseFormat);
      }
      const path = `${indexPath(index, "search")}/vector-index:binary?${params.toString()}`;
      const payload = await this.requestBytes(
        "POST",
        path,
        f32Bytes,
        BINARY_VECTOR_SEARCH_F32LE_CONTENT_TYPE,
      );
      if (!isPlainObject(payload)) {
        throw new TreeDBProtocolError("vector-index search response must be a JSON object");
      }
      return payload as unknown as BenchmarkVectorSearchResponse | BenchmarkVectorSearchIdsResponse;
    }

    const body: Record<string, unknown> = { top_k: topK };
    if (encoding === "json") {
      body.query_embedding = encodeFiniteFloatArray(queryEmbedding, "queryEmbedding");
    } else if (encoding === "f32_le_b64") {
      body.query_embedding_f32_le_b64 = Buffer.from(encodeFloat32LE(queryEmbedding)).toString("base64");
    } else {
      throw new InvalidRequestError(
        "invalid_request",
        "queryEmbeddingEncoding must be 'json', 'f32_le_b64', or 'f32_le'",
      );
    }
    if (options?.expectedGeneration !== undefined) {
      validateExpectedGeneration(options.expectedGeneration);
      body.expected_generation = options.expectedGeneration;
    }
    if (options?.vectorIndexName) {
      body.vector_index_name = options.vectorIndexName;
    }
    if (options?.efSearch !== undefined) {
      body.ef_search = options.efSearch;
    }
    if (options?.queryMode) {
      body.query_mode = options.queryMode;
    }
    if (options?.quantizedIndexName) {
      body.quantized_index_name = options.quantizedIndexName;
    }
    if (options?.quantizedRerankCandidates !== undefined) {
      body.quantized_rerank_candidates = options.quantizedRerankCandidates;
    }
    if (options?.statsMode) {
      body.stats_mode = options.statsMode;
    }
    if (options?.responseFormat) {
      body.response_format = options.responseFormat;
    }
    const payload = await this.requestJson("POST", indexPath(index, "search", "vector-index"), body);
    if (!isPlainObject(payload)) {
      throw new TreeDBProtocolError("vector-index search response must be a JSON object");
    }
    return payload as unknown as BenchmarkVectorSearchResponse | BenchmarkVectorSearchIdsResponse;
  }

  /** Native TDB1 `CommandGetMany` (requires `nativeAddress`). */
  async getMany(
    index: string,
    ids: readonly string[],
    options?: GetManyOptions,
  ): Promise<Array<Document | null>> {
    if (this.nativeConn === null) {
      throw new UnsupportedError("unsupported", "getMany requires nativeAddress");
    }
    return await this.nativeConn.getMany(index, ids, options);
  }

  // --- HTTP Transport Helpers ---

  private async requestJson(
    method: string,
    path: string,
    body?: Record<string, unknown>,
  ): Promise<unknown> {
    let payloadBytes: Uint8Array | undefined;
    const headers: Record<string, string> = { Accept: "application/json" };
    if (body !== undefined) {
      payloadBytes = new TextEncoder().encode(JSON.stringify(body));
      headers["Content-Type"] = "application/json";
    }
    return await this.sendHttp(method, path, payloadBytes, headers);
  }

  private async requestBytes(
    method: string,
    path: string,
    body: Uint8Array,
    contentType: string,
  ): Promise<unknown> {
    return await this.sendHttp(method, path, body, {
      Accept: "application/json",
      "Content-Type": contentType,
    });
  }

  private async sendHttp(
    method: string,
    path: string,
    body: Uint8Array | undefined,
    headers: Record<string, string>,
  ): Promise<unknown> {
    const url = `${this.baseUrl}${path}`;
    let response: Response;
    try {
      response = await fetch(url, {
        method,
        headers,
        body: body !== undefined ? Buffer.from(body.buffer, body.byteOffset, body.byteLength) : undefined,
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (err) {
      if (isTimeoutError(err)) {
        throw new TreeDBTimeoutError(
          `TreeDB HTTP request to ${url} timed out after ${this.timeoutMs} ms`,
          { cause: err },
        );
      }
      const message = err instanceof Error ? err.message : String(err);
      throw new TreeDBTransportError(`TreeDB HTTP request to ${url} failed: ${message}`, {
        cause: err,
      });
    }

    let text: string;
    try {
      text = await response.text();
    } catch (err) {
      if (isTimeoutError(err)) {
        throw new TreeDBTimeoutError(
          `TreeDB HTTP response read from ${url} timed out after ${this.timeoutMs} ms`,
          { cause: err },
        );
      }
      const message = err instanceof Error ? err.message : String(err);
      throw new TreeDBTransportError(`TreeDB HTTP response read from ${url} failed: ${message}`, {
        cause: err,
      });
    }

    let decoded: unknown;
    try {
      decoded = parseJsonPreservingUint64(text);
    } catch (cause) {
      throw new TreeDBProtocolError(
        `TreeDB service returned non-JSON HTTP ${response.status} response`,
        { statusCode: response.status, responseBody: text, cause },
      );
    }

    if (!response.ok) {
      if (isPlainObject(decoded) && isPlainObject(decoded.error)) {
        const code = String(decoded.error.code ?? "internal");
        const message = String(decoded.error.message ?? "");
        throw serviceErrorFromCode(code, message, {
          statusCode: response.status,
          responseBody: text,
        });
      }
      throw new TreeDBProtocolError(
        `TreeDB service returned HTTP ${response.status} without an error envelope`,
        { statusCode: response.status, responseBody: text },
      );
    }

    if (isPlainObject(decoded) && "error" in decoded) {
      if (isPlainObject(decoded.error)) {
        const code = String(decoded.error.code ?? "internal");
        const message = String(decoded.error.message ?? "");
        throw serviceErrorFromCode(code, message, {
          statusCode: response.status,
          responseBody: text,
        });
      }
      throw new TreeDBProtocolError("error envelope must contain an object", {
        statusCode: response.status,
        responseBody: text,
      });
    }

    return decoded;
  }
}

// --- Validation & Encoding Helpers ---

const UINT64_SENTINEL_BASE = "__tdb_u64_";
const UINT64_INT_TAG = `${UINT64_SENTINEL_BASE}int:`;
const UINT64_STR_TAG = `${UINT64_SENTINEL_BASE}str:`;

const UINT64_IDENTITY_KEYS = new Set<string>([
  "schema_hash",
  "schema_generation",
  "base_coverage_lsn",
  "current_coverage_lsn",
  "checksum",
  "quantized_config_hash",
  "base_manifest_generation",
  "base_manifest_checksum",
  "current_manifest_generation",
  "current_manifest_checksum",
  "generation",
]);

/**
 * Parse a JSON response body while preserving 64-bit unsigned integer identity
 * fields inside `dense_work`, `score_plane`, and `route_identity` as lossless
 * `bigint` values on both Node 20 and Node 22+.
 *
 * Uses a bijective token escape (`__tdb_u64_int:` for unquoted JSON integers,
 * `__tdb_u64_str:` for any user string value starting with `__tdb_u64_`) so
 * arbitrary user strings — including strings colliding with the sentinel prefix
 * or using `\u005f` escapes — are preserved 100% verbatim.
 */
export function parseJsonPreservingUint64(text: string): unknown {
  if (
    !text.includes('"dense_work"') &&
    !text.includes('"score_plane"') &&
    !text.includes('"route_identity"')
  ) {
    return JSON.parse(text);
  }
  const tagged = quoteUint64IdentityValues(text);
  const parsed: unknown = JSON.parse(tagged);
  return resolveUint64SentinelsAtRoot(parsed);
}

function quoteUint64IdentityValues(text: string): string {
  const len = text.length;
  let out = "";
  let lastCopy = 0;
  let i = 0;

  while (i < len) {
    const ch = text.charCodeAt(i);
    if (ch !== 0x22) {
      // Not '"'
      i++;
      continue;
    }
    const strStart = i;
    i++;
    while (i < len) {
      const c = text.charCodeAt(i);
      if (c === 0x5c) {
        // Backslash escape
        i += 2;
        continue;
      }
      if (c === 0x22) {
        i++;
        break;
      }
      i++;
    }
    const strEnd = i;
    const rawToken = text.slice(strStart, strEnd);

    // Skip whitespace to determine whether this string token is an object key (followed by ':')
    // or a JSON string value.
    let j = strEnd;
    while (j < len && isJsonWhitespace(text.charCodeAt(j))) {
      j++;
    }
    if (j >= len || text.charCodeAt(j) !== 0x3a) {
      // JSON string value: escape bijectively if its decoded value starts with UINT64_SENTINEL_BASE.
      if (rawToken.includes("tdb") || rawToken.includes("\\u") || rawToken.includes("\\U")) {
        try {
          const decoded: unknown = JSON.parse(rawToken);
          if (typeof decoded === "string" && decoded.startsWith(UINT64_SENTINEL_BASE)) {
            out += text.slice(lastCopy, strStart) + JSON.stringify(UINT64_STR_TAG + decoded);
            lastCopy = strEnd;
          }
        } catch {
          // Malformed JSON string literal will be reported cleanly by JSON.parse.
        }
      }
      continue;
    }

    let key: string;
    if (rawToken.includes("\\")) {
      try {
        const parsedKey: unknown = JSON.parse(rawToken);
        if (typeof parsedKey !== "string") {
          continue;
        }
        key = parsedKey;
      } catch {
        continue;
      }
    } else {
      key = text.slice(strStart + 1, strEnd - 1);
    }

    if (!UINT64_IDENTITY_KEYS.has(key)) {
      continue;
    }
    j++; // skip ':'
    while (j < len && isJsonWhitespace(text.charCodeAt(j))) {
      j++;
    }
    if (j >= len) {
      continue;
    }
    const firstDigit = text.charCodeAt(j);
    if (firstDigit < 0x30 || firstDigit > 0x39) {
      continue;
    }
    const numStart = j;
    while (j < len && text.charCodeAt(j) >= 0x30 && text.charCodeAt(j) <= 0x39) {
      j++;
    }
    const numEnd = j;
    // Only quote valid bare unsigned JSON integers (not decimals, exponents, or leading-zero syntax errors).
    if (
      (numEnd - numStart > 1 && firstDigit === 0x30) ||
      (numEnd < len &&
        (text.charCodeAt(numEnd) === 0x2e ||
          text.charCodeAt(numEnd) === 0x65 ||
          text.charCodeAt(numEnd) === 0x45))
    ) {
      continue;
    }
    const digits = text.slice(numStart, numEnd);
    out += text.slice(lastCopy, numStart) + JSON.stringify(UINT64_INT_TAG + digits);
    lastCopy = numEnd;
    i = numEnd;
  }

  if (lastCopy === 0) {
    return text;
  }
  return out + text.slice(lastCopy);
}

function isJsonWhitespace(code: number): boolean {
  return code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d;
}

function resolveUint64SentinelsAtRoot(root: unknown): unknown {
  if (!isPlainObject(root)) {
    return resolveUint64Sentinels(root, false);
  }
  for (const key of Object.keys(root)) {
    if (key === "dense_work" || key === "score_plane" || key === "route_identity") {
      root[key] = resolveUint64Sentinels(root[key], true);
    } else if (key === "error" && isPlainObject(root[key])) {
      const errObj = root[key] as Record<string, unknown>;
      for (const errKey of Object.keys(errObj)) {
        const isErrorProof = errKey === "dense_work" || errKey === "score_plane";
        errObj[errKey] = resolveUint64Sentinels(errObj[errKey], isErrorProof);
      }
    } else {
      root[key] = resolveUint64Sentinels(root[key], false);
    }
  }
  return root;
}

function resolveUint64Sentinels(value: unknown, insideProofSubtree: boolean): unknown {
  if (typeof value === "string") {
    if (value.startsWith(UINT64_STR_TAG)) {
      return value.slice(UINT64_STR_TAG.length);
    }
    if (value.startsWith(UINT64_INT_TAG)) {
      const digits = value.slice(UINT64_INT_TAG.length);
      return insideProofSubtree ? BigInt(digits) : Number(digits);
    }
    return value;
  }
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      value[i] = resolveUint64Sentinels(value[i], insideProofSubtree);
    }
    return value;
  }
  if (isPlainObject(value)) {
    for (const key of Object.keys(value)) {
      value[key] = resolveUint64Sentinels(value[key], insideProofSubtree);
    }
    return value;
  }
  return value;
}

function normalizeBaseUrl(raw: string): string {
  if (typeof raw !== "string" || raw.trim() === "") {
    throw new TreeDBConfigError("baseUrl must be a non-empty HTTP(S) URL");
  }
  const trimmed = raw.trim().replace(/\/+$/, "");
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch (cause) {
    throw new TreeDBConfigError("baseUrl must be a valid HTTP(S) URL", { cause });
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new TreeDBConfigError("baseUrl must use http or https scheme");
  }
  if (parsed.search || parsed.hash) {
    throw new TreeDBConfigError("baseUrl must not include query parameters or fragments");
  }
  return trimmed;
}

function indexPath(index: string, ...parts: string[]): string {
  const encoded = encodeURIComponent(index);
  if (parts.length === 0) {
    return `/v1/indexes/${encoded}`;
  }
  const suffix = parts.map((p) => encodeURIComponent(p)).join("/");
  return `/v1/indexes/${encoded}/${suffix}`;
}

function validateExpectedGeneration(gen: number): void {
  if (!Number.isInteger(gen) || gen <= 0 || !Number.isSafeInteger(gen)) {
    throw new InvalidRequestError("invalid_request", "expectedGeneration must be a positive integer");
  }
}

function validateMetadataUpdatePaths(
  setValues: Record<string, unknown>,
  unsetPaths: readonly string[],
): void {
  if (!isPlainObject(setValues)) {
    throw new InvalidRequestError("invalid_request", "set must be an object");
  }
  const paths = [...Object.keys(setValues), ...unsetPaths];
  for (const p of paths) {
    if (typeof p !== "string" || !p.startsWith("meta.") || p.endsWith(".") || p.includes("..")) {
      throw new InvalidRequestError(
        "invalid_request",
        "metadata update paths must be dotted meta.* strings",
      );
    }
  }
  paths.sort();
  for (let i = 0; i < paths.length; i++) {
    if (i > 0 && paths[i - 1] === paths[i]) {
      throw new InvalidRequestError("invalid_request", "metadata update paths must not overlap");
    }
    const prefix = `${paths[i]}.`;
    for (let j = i + 1; j < paths.length; j++) {
      if (paths[j].startsWith(prefix)) {
        throw new InvalidRequestError("invalid_request", "metadata update paths must not overlap");
      }
    }
  }
}

function encodeFiniteFloatArray(values: readonly number[], label: string): number[] {
  if (!Array.isArray(values)) {
    throw new InvalidRequestError("invalid_request", `${label} must be an array of numbers`);
  }
  const out = new Array<number>(values.length);
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    if (typeof v !== "number" || !Number.isFinite(v)) {
      throw new InvalidRequestError("invalid_request", `${label}[${i}] must be a finite number`);
    }
    out[i] = v;
  }
  return out;
}

function encodeFloat32LE(values: readonly number[]): Uint8Array {
  const floats = encodeFiniteFloatArray(values, "queryEmbedding");
  const out = new Uint8Array(floats.length * 4);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  for (let i = 0; i < floats.length; i++) {
    view.setFloat32(i * 4, floats[i], true);
  }
  return out;
}

function extractIndexEnvelope(payload: unknown): IndexInfo {
  if (!isPlainObject(payload) || !isPlainObject(payload.index)) {
    throw new TreeDBProtocolError("index response is missing index object");
  }
  return parseIndexInfo(payload.index);
}

function isTimeoutError(err: unknown): boolean {
  if (err instanceof Error) {
    if (err.name === "TimeoutError" || err.name === "AbortError") {
      return true;
    }
    const cause = (err as { cause?: unknown }).cause;
    if (cause instanceof Error && (cause.name === "TimeoutError" || cause.name === "AbortError")) {
      return true;
    }
  }
  return false;
}
