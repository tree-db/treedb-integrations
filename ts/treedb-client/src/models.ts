/**
 * TypeScript models and parsers for the TreeDB document service HTTP & TDB1 contract.
 */

import { InvalidRequestError, TreeDBProtocolError } from "./errors.js";

export interface Document {
  id: string;
  content?: string;
  embedding?: number[] | null;
  meta?: Record<string, unknown>;
  score?: number | null;
  embedding_f32_le_b64?: string | null;
}

export interface ScalarFieldDeclaration {
  field: string;
  value_type?: "string" | "bool" | "int64" | "double";
}

export interface ScalarFieldInfo {
  field: string;
  index_name: string;
  value_type: string;
}

export interface ScalarU8AlphaPolicy {
  name?: string;
  quantile_ppm?: number;
}

export interface ScalarU8CalibrationConfig {
  mode?: string;
  grouping?: string;
  alpha_policy?: ScalarU8AlphaPolicy;
}

export interface QuantizedIndexInfo {
  name: string;
  codec?: string;
  version?: number;
  scalar_u8_calibration?: ScalarU8CalibrationConfig;
}

export interface BenchmarkVectorIndexOptions {
  strategy?: "" | "column_graph";
  representation?: string;
  m?: number;
  ef_construction?: number;
  ef_search?: number;
  quantized_indexes?: QuantizedIndexInfo[];
}

export interface IndexCapabilities {
  dense_vector_search: boolean;
  exact_dense_scoring: boolean;
  metadata_filters: boolean;
  keyword_search: boolean;
  hybrid_search: boolean;
  keyword_metadata_filters?: boolean;
  hybrid_metadata_filters?: boolean;
  benchmark_lifecycle?: boolean;
  vector_index_maintenance?: boolean;
  no_document_vector_search?: boolean;
  column_graph_vector_search?: boolean;
  exact_column_graph_search?: boolean;
  quantized_vector_search?: boolean;
  quantized_rerank?: boolean;
  scalar_u8_quantized_rerank?: boolean;
  typed_dense_quantized_rerank?: boolean;
  rabitq_1bit_experimental?: boolean;
  [key: string]: unknown;
}

export interface IndexInfo {
  name: string;
  dimension: number;
  metric: string;
  generation: number;
  contract_version: string;
  embedding_field: string;
  document_type: string;
  capabilities: IndexCapabilities;
  vector_index_name?: string;
  vector_strategy?: string;
  vector_representation?: string;
  vector_m?: number;
  vector_ef_construction?: number;
  vector_ef_search?: number;
  quantized_indexes?: QuantizedIndexInfo[];
  scalar_fields?: ScalarFieldInfo[];
  text_field?: string;
  text_index_name?: string;
  typed_input?: boolean;
  [key: string]: unknown;
}

export interface HealthResponse {
  ok: boolean;
  contract_version?: string;
  [key: string]: unknown;
}

export interface UpsertDocumentsResponse {
  index: IndexInfo;
  upserted: number;
  inserted: number;
  updated: number;
  ids: string[];
  compact_embeddings?: number;
}

export interface ReplaceSourceByIdResponse {
  index: IndexInfo;
  deleted_count: number;
  inserted_count: number;
}

export interface UpdateMetadataByIdResponse {
  index: IndexInfo;
  matched_count: number;
  modified_count: number;
}

export interface DeleteDocumentsResponse {
  index: IndexInfo;
  deleted: number;
  ids: string[];
}

export interface CountDocumentsResponse {
  index: IndexInfo;
  count: number;
}

export interface FilterDocumentsResponse {
  index: IndexInfo;
  documents: Document[];
  matched_count: number;
  truncated?: boolean;
  next_after_id?: string;
  exhausted?: boolean;
}

export interface ResetIndexResponse {
  index: IndexInfo;
  created: boolean;
  reset: boolean;
  drop_old: boolean;
  dropped_documents: number;
}

export interface OptimizeIndexResponse {
  index: IndexInfo;
  vector_index_name: string;
  status: Record<string, unknown>;
  timing?: Record<string, unknown>;
}

export interface DenseSearchManifest {
  generation: bigint;
  format: string;
  version: number;
  checksum: bigint;
}

export interface DenseSearchWork {
  version: number;
  completed: boolean;
  graph: {
    available: boolean;
    completed: boolean;
    route: string;
    base_ann_scored: number;
    base_candidates: number;
    base_edges: number;
    delta_scored: number;
    exact_base_scored: number;
    base_shadowed: number;
    base_result_ids: number;
    filter: {
      attempted: boolean;
      completed: boolean;
      eligible_rows: number;
      source_ids: number;
      source_bytes: number;
      inspected_entries: number;
      mapping_work_charged: number;
      retained_bytes: number;
      scratch_id_bytes: number;
      scratch_rows: number;
      ordinal_growth_peak_bytes: number;
    };
    snapshot: {
      available: boolean;
      schema_hash: bigint;
      schema_generation: bigint;
      base_coverage_lsn: bigint;
      current_coverage_lsn: bigint;
      base_manifest: DenseSearchManifest;
      current_manifest: DenseSearchManifest;
    };
  };
  output: {
    attempted: boolean;
    completed: boolean;
    requested: number;
    fetched: number;
    missing: number;
    output_bytes: number;
    retained_payload_fetches: number;
    json_reconstruction_rows: number;
    typed_column_rows: number;
  };
}

export interface DenseScorePlaneProof {
  version: number;
  available: boolean;
  completed: boolean;
  requested_mode: string;
  effective_mode: string;
  route: string;
  reason: string;
  quantized_index_name: string;
  quantized_codec: string;
  quantized_version: number;
  quantized_config_hash: bigint;
  requested_top_k: number;
  requested_ef_search: number;
  requested_rerank_candidates: number;
  normalized_candidate_width: number;
  raw_candidate_width: number;
  rerank_candidate_cap: number;
  raw_retained_candidates: number;
  live_shortlist_candidates: number;
  actual_rerank_candidates: number;
  quantized_score_calls: number;
  quantized_code_bytes_read: number;
  exact_base_rerank_score_calls: number;
  exact_suffix_score_calls: number;
  exact_small_filter_score_calls: number;
  exact_base_vector_bytes_read: number;
  exact_suffix_vector_bytes_read: number;
  packed_score_batch_calls?: number;
  packed_score_candidates?: number;
  packed_vector_bytes_read?: number;
  forbidden_stable_score_calls?: number;
  snapshot: {
    available: boolean;
    schema_hash: bigint;
    schema_generation: bigint;
    base_manifest: DenseSearchManifest;
    current_manifest: DenseSearchManifest;
    base_coverage_lsn: bigint;
    current_coverage_lsn: bigint;
  };
}

export interface DenseSearchRouteIdentity {
  version: number;
  representation: string;
  query_mode: string;
  execution_route: string;
  quantized_codec: string;
  quantized_index_name: string;
  quantized_version: number;
  return_embedding: boolean;
  diagnostics: boolean;
  filter: boolean;
  schema_hash: bigint;
  schema_generation: bigint;
  base_manifest_generation: bigint;
  base_manifest_checksum: bigint;
  current_manifest_generation: bigint;
  current_manifest_checksum: bigint;
  current_coverage_lsn: bigint;
  top_k: number;
  ef_search: number;
  rerank_candidates: number;
  result_count: number;
  quantized_score_calls: number;
  quantized_code_bytes_read: number;
  fp32_score_calls: number;
  fp32_vector_bytes_read: number;
  packed_score_calls: number;
  packed_score_candidates: number;
  packed_vector_bytes_read: number;
  embedding_vector_reads: number;
  embedding_vector_bytes: number;
  embedding_output_bytes: number;
}

export interface DenseVectorSearchResponse {
  index: IndexInfo;
  documents: Document[];
  metric: string;
  exact: boolean;
  candidates: number;
  route?: string;
  native_command_version?: number;
  dense_work?: DenseSearchWork | null;
  score_plane?: DenseScorePlaneProof | null;
  route_identity?: DenseSearchRouteIdentity | null;
  [key: string]: unknown;
}

export interface KeywordSearchResponse {
  index: IndexInfo;
  documents: Document[];
  text_index: string;
  stats: Record<string, unknown>;
  [key: string]: unknown;
}

export interface HybridFusionOptions {
  method?: string;
  rrf_k?: number;
  tie_policy?: string;
  source_order?: string[];
  [key: string]: unknown;
}

export interface HybridSearchResponse {
  index: IndexInfo;
  documents: Document[];
  plan?: Record<string, unknown>;
  snapshot?: Record<string, unknown>;
  stats?: Record<string, unknown>;
  [key: string]: unknown;
}

export interface BenchmarkVectorSearchResult {
  id: string;
  ordinal: number;
  score: number;
}

export interface BenchmarkVectorSearchResponse {
  index: IndexInfo;
  results: BenchmarkVectorSearchResult[];
  metric: string;
  vector_index_name: string;
  query_mode: string;
  quantized_index_name?: string;
  quantized_rerank_candidates?: number;
  no_documents?: boolean;
  stats?: Record<string, unknown>;
  diagnostics?: Record<string, unknown>;
  [key: string]: unknown;
}

export interface BenchmarkVectorSearchIdsResponse {
  response_format: "ids";
  ids: string[];
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function parseDocument(raw: unknown, label = "document"): Document {
  if (!isPlainObject(raw)) {
    throw new TreeDBProtocolError(`${label} must be a JSON object`);
  }
  if (typeof raw.id !== "string" || raw.id.length === 0) {
    throw new TreeDBProtocolError(`${label}.id must be a non-empty string`);
  }
  const doc: Document = { id: raw.id };
  if (raw.content !== undefined) {
    if (typeof raw.content !== "string") {
      throw new TreeDBProtocolError(`${label}.content must be a string`);
    }
    doc.content = raw.content;
  } else {
    doc.content = "";
  }
  if (raw.embedding !== undefined && raw.embedding !== null) {
    if (!Array.isArray(raw.embedding) || !raw.embedding.every((v) => typeof v === "number" && Number.isFinite(v))) {
      throw new TreeDBProtocolError(`${label}.embedding must be an array of finite numbers`);
    }
    doc.embedding = raw.embedding;
  }
  if (raw.meta !== undefined && raw.meta !== null) {
    if (!isPlainObject(raw.meta)) {
      throw new TreeDBProtocolError(`${label}.meta must be an object`);
    }
    doc.meta = raw.meta;
  } else {
    doc.meta = {};
  }
  if (raw.score !== undefined && raw.score !== null) {
    if (typeof raw.score !== "number" || !Number.isFinite(raw.score)) {
      throw new TreeDBProtocolError(`${label}.score must be a finite number`);
    }
    doc.score = raw.score;
  }
  if (raw.embedding_f32_le_b64 !== undefined && raw.embedding_f32_le_b64 !== null) {
    if (typeof raw.embedding_f32_le_b64 !== "string") {
      throw new TreeDBProtocolError(`${label}.embedding_f32_le_b64 must be a string`);
    }
    doc.embedding_f32_le_b64 = raw.embedding_f32_le_b64;
  }
  return doc;
}

export function serializeDocumentForWrite(doc: Document): Record<string, unknown> {
  if (!isPlainObject(doc) || typeof doc.id !== "string" || doc.id.length === 0) {
    throw new TreeDBProtocolError("document.id must be a non-empty string");
  }
  const out: Record<string, unknown> = { id: doc.id };
  if (doc.content !== undefined && doc.content !== "") {
    out.content = doc.content;
  }
  if (doc.embedding !== undefined && doc.embedding !== null) {
    if (!Array.isArray(doc.embedding)) {
      throw new InvalidRequestError("invalid_request", "document.embedding must be an array of finite numbers");
    }
    const embedding = new Array<number>(doc.embedding.length);
    for (let i = 0; i < doc.embedding.length; i++) {
      const v = doc.embedding[i];
      if (typeof v !== "number" || !Number.isFinite(v)) {
        throw new InvalidRequestError(
          "invalid_request",
          `document.embedding[${i}] must be a finite number`,
        );
      }
      embedding[i] = v;
    }
    out.embedding = embedding;
  }
  if (doc.embedding_f32_le_b64 !== undefined && doc.embedding_f32_le_b64 !== null) {
    out.embedding_f32_le_b64 = doc.embedding_f32_le_b64;
  }
  if (doc.meta !== undefined && Object.keys(doc.meta).length > 0) {
    out.meta = doc.meta;
  }
  return out;
}

export function parseIndexInfo(raw: unknown, label = "index"): IndexInfo {
  if (!isPlainObject(raw)) {
    throw new TreeDBProtocolError(`${label} must be a JSON object`);
  }
  if (typeof raw.name !== "string" || raw.name.length === 0) {
    throw new TreeDBProtocolError(`${label}.name must be a non-empty string`);
  }
  if (typeof raw.dimension !== "number" || !Number.isInteger(raw.dimension)) {
    throw new TreeDBProtocolError(`${label}.dimension must be an integer`);
  }
  if (typeof raw.metric !== "string") {
    throw new TreeDBProtocolError(`${label}.metric must be a string`);
  }
  if (typeof raw.generation !== "number" || !Number.isInteger(raw.generation)) {
    throw new TreeDBProtocolError(`${label}.generation must be an integer`);
  }
  return raw as unknown as IndexInfo;
}
