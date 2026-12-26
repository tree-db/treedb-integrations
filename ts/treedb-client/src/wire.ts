/**
 * Exact TDB1 v1.1 binary wire protocol codec.
 *
 * Implements the frozen framing, minimal unsigned LEB128 varint, ZigZag signed
 * varint, section envelope, byte-vector, string-map, and collection-ref codecs
 * specified in `docs/TDB1_WIRE_PROTOCOL.md` and verified against
 * `conformance/tdb1/vectors.json`.
 */

import { TreeDBConfigError, TreeDBProtocolError } from "./errors.js";

export const TDB1_MAGIC = "TDB1";
export const TDB1_MAGIC_BYTES = new Uint8Array([0x54, 0x44, 0x42, 0x31]);
export const TDB1_HEADER_LEN = 40;
export const TDB1_VERSION_MAJOR = 1;
export const TDB1_VERSION_MINOR = 1;

export const DEFAULT_MAX_FRAME_SIZE = 16 * 1024 * 1024; // 16 MiB SDK client cap
export const PROTOCOL_MAX_FRAME_SIZE = 64 * 1024 * 1024; // 64 MiB Go server default
export const DEFAULT_MAX_SECTIONS = 64;
export const DEFAULT_MAX_SECTION_LEN = 16 * 1024 * 1024;
export const MAX_BYTE_VECTOR_ITEMS = 1 << 20;
export const MAX_BYTE_VECTOR_BYTES = 64 * 1024 * 1024;
export const MAX_DETERMINISTIC_NAME = 128;
export const DEFAULT_MAX_STRING_MAP_ENTRIES = 64;

export const MAX_UINT64 = 0xffffffffffffffffn;
export const MIN_INT64 = -(1n << 63n);
export const MAX_INT64 = (1n << 63n) - 1n;

export const FRAME_REQUIRED_FLAGS_MASK = 0x0000ffff;
export const FRAME_FLAG_COMPRESSED = 0x00000001;
export const SECTION_FLAG_CRITICAL = 1n;

export const FrameType = {
  HELLO: 1,
  HELLO_OK: 2,
  REQUEST: 3,
  RESPONSE: 4,
  DATA: 5,
  ERROR: 6,
  CANCEL: 7,
  PING: 8,
  PONG: 9,
  GOAWAY: 10,
} as const;

export type FrameTypeValue = (typeof FrameType)[keyof typeof FrameType];

export const WireErrorCode = {
  MalformedFrame: 1,
  UnsupportedVersion: 2,
  UnsupportedFeature: 3,
  AuthRequired: 4,
  PermissionDenied: 5,
  InvalidCommand: 6,
  CollectionNotFound: 7,
  IndexNotFound: 8,
  DuplicateDocumentID: 9,
  DocumentExists: 10,
  UniqueIndexConflict: 11,
  CatalogVersionMismatch: 12,
  ReadOnly: 13,
  Timeout: 14,
  Canceled: 15,
  ResourceExhausted: 16,
  Internal: 17,
  DurabilityUnavailable: 18,
  ConsistencyUnavailable: 19,
  CursorNotFound: 20,
  CatalogChanged: 21,
  IdempotencyConflict: 22,
  CommitAmbiguous: 23,
} as const;

export const SectionID = {
  CommandHeader: 1,
  Error: 2,
  CapabilitySet: 3,
  Deadline: 4,
  TraceContext: 5,
  AckPolicy: 6,
  ConsistencyPolicy: 7,
  IdempotencyKey: 8,
  Checksum: 9,
  Compression: 10,
  ResponseMeta: 11,
  CursorMeta: 12,
  CollectionRef: 100,
  DocumentFormat: 101,
  DocumentIDs: 102,
  Documents: 103,
  PresenceBitmap: 116,
  DenseSearchRequest: 129,
  DenseSearchResponse: 130,
  TypedUpsertRequest: 131,
  TypedUpsertResponse: 132,
  ExpectedGeneration: 133,
  DenseSearchWork: 134,
  DenseSearchQuantizedOptions: 135,
  DenseSearchScorePlaneProof: 136,
  DenseSearchNormalizedOptions: 137,
  DenseSearchRouteIdentity: 138,
  DenseSearchDiagnostics: 139,
  SourceDeleteIDs: 140,
  SourceReplaceResponse: 141,
  TypedMetadataUpdateRequest: 142,
  TypedMetadataUpdateResponse: 143,
} as const;

export const CommandID = {
  GetMany: 50,
  DenseVectorSearch: 64,
  TypedDocumentUpsert: 65,
  TypedSourceReplace: 67,
  TypedMetadataUpdate: 68,
} as const;

export const CRITICAL_SECTION_IDS = new Set<number>([
  SectionID.DenseSearchWork,
  SectionID.DenseSearchQuantizedOptions,
  SectionID.DenseSearchScorePlaneProof,
  SectionID.DenseSearchNormalizedOptions,
  SectionID.DenseSearchRouteIdentity,
  SectionID.DenseSearchDiagnostics,
]);

const utf8Encoder = new TextEncoder();
const utf8DecoderStrict = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
const utf8DecoderLenient = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

export interface FrameHeader {
  versionMajor: number;
  versionMinor: number;
  frameType: number;
  flags: number;
  streamId: bigint;
  requestId: bigint;
  bodyLen: bigint;
}

export interface DecodeHeaderOptions {
  maxFrameSize?: number | bigint;
}

export interface DecodeUvarintResult {
  value: bigint;
  offset: number;
}

export interface DecodedSection {
  id: bigint;
  flags: bigint;
  payload: Uint8Array;
  unknown: boolean;
}

export interface DecodeSectionsOptions {
  maxSections?: number;
  maxSectionLen?: number | bigint;
  knownSectionIds?: Iterable<number | bigint>;
  requiredCritical?: Iterable<number | bigint>;
  allowDuplicates?: boolean;
}

export interface DecodeByteVectorOptions {
  maxItems?: number;
  maxBytes?: number;
  expectedCount?: number;
}

export type CollectionRef =
  | { kind: "name"; name: string }
  | { kind: "handle"; handle: bigint | number };

export type DecodedCollectionRef =
  | { kind: "name"; name: string }
  | { kind: "handle"; handle: bigint };

export interface DecodedErrorSection {
  code: number;
  retryable: boolean;
  message: string;
}

/** Convert a number or bigint to a validated uint64 bigint. */
export function toUint64(value: bigint | number, label = "uint64"): bigint {
  if (typeof value === "bigint") {
    if (value < 0n || value > MAX_UINT64) {
      throw new TreeDBConfigError(`${label} is outside uint64 range`);
    }
    return value;
  }
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0 || !Number.isSafeInteger(value)) {
    throw new TreeDBConfigError(`${label} must be a non-negative safe integer or uint64 bigint`);
  }
  return BigInt(value);
}

/** Return the encoded length in bytes of a minimal unsigned LEB128 uint64. */
export function uvarintByteLength(value: bigint | number): number {
  let v = toUint64(value, "uvarint");
  let len = 1;
  while (v >= 0x80n) {
    v >>= 7n;
    len++;
  }
  return len;
}

/** Write a minimal unsigned LEB128 uint64 directly into `dst` at `offset`, returning new offset. */
export function writeUvarint(dst: Uint8Array, offset: number, value: bigint | number): number {
  let v = toUint64(value, "uvarint");
  let pos = offset;
  while (v >= 0x80n) {
    dst[pos++] = Number(v & 0x7fn) | 0x80;
    v >>= 7n;
  }
  dst[pos++] = Number(v);
  return pos;
}

/** Encode a uint64 value using canonical (minimal) unsigned LEB128. */
export function encodeUvarint(value: bigint | number): Uint8Array {
  const v = toUint64(value, "uvarint");
  const out = new Uint8Array(uvarintByteLength(v));
  writeUvarint(out, 0, v);
  return out;
}

/**
 * Decode a canonical (minimal) unsigned 64-bit LEB128 integer at `offset`.
 *
 * Rejects empty/truncated inputs, non-minimal trailing 0x00 bytes, and >64-bit
 * overflows with `TreeDBProtocolError` (`nativeErrorCode = WireErrorCode.MalformedFrame`).
 */
export function decodeUvarint(buf: Uint8Array, offset = 0): DecodeUvarintResult {
  if (offset < 0 || offset >= buf.byteLength) {
    throw new TreeDBProtocolError("truncated uvarint", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  let value = 0n;
  let pos = offset;
  for (let shift = 0n; shift <= 63n; shift += 7n) {
    if (pos >= buf.byteLength) {
      throw new TreeDBProtocolError("truncated uvarint", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    const byte = buf[pos++];
    if (shift === 63n && byte > 0x01) {
      throw new TreeDBProtocolError("uvarint overflow (> 64 bits)", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    value |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      if (pos - offset > 1 && byte === 0) {
        throw new TreeDBProtocolError("non-minimal uvarint encoding", {
          nativeErrorCode: WireErrorCode.MalformedFrame,
        });
      }
      return { value, offset: pos };
    }
  }
  throw new TreeDBProtocolError("uvarint overflow (> 10 bytes)", {
    nativeErrorCode: WireErrorCode.MalformedFrame,
  });
}

/** Encode a signed 64-bit integer using ZigZag over minimal unsigned LEB128. */
export function encodeZigZag(value: bigint | number): Uint8Array {
  let v: bigint;
  if (typeof value === "bigint") {
    v = value;
  } else if (typeof value === "number" && Number.isInteger(value) && Number.isSafeInteger(value)) {
    v = BigInt(value);
  } else {
    throw new TreeDBConfigError("signed varint must be an int64 bigint or safe integer");
  }
  if (v < MIN_INT64 || v > MAX_INT64) {
    throw new TreeDBConfigError("signed varint is outside int64 range");
  }
  const unsigned = ((v << 1n) ^ (v >> 63n)) & MAX_UINT64;
  return encodeUvarint(unsigned);
}

/** Decode a ZigZag-encoded signed 64-bit integer at `offset`. */
export function decodeZigZag(buf: Uint8Array, offset = 0): { value: bigint; offset: number } {
  const { value: u, offset: next } = decodeUvarint(buf, offset);
  const signed = (u >> 1n) ^ -(u & 1n);
  return { value: signed, offset: next };
}

/** Concatenate byte slices into a single pre-sized Uint8Array. */
export function concatBytes(parts: readonly Uint8Array[]): Uint8Array {
  if (parts.length === 0) {
    return new Uint8Array(0);
  }
  if (parts.length === 1) {
    return parts[0];
  }
  let total = 0;
  for (let i = 0; i < parts.length; i++) {
    total += parts[i].byteLength;
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (let i = 0; i < parts.length; i++) {
    out.set(parts[i], offset);
    offset += parts[i].byteLength;
  }
  return out;
}

/** Encode a UTF-8 string into bytes. */
export function encodeUtf8(value: string): Uint8Array {
  return utf8Encoder.encode(value);
}

/** Decode strict UTF-8 bytes into a string, throwing TreeDBProtocolError on invalid UTF-8. */
export function decodeUtf8Strict(bytes: Uint8Array): string {
  try {
    return utf8DecoderStrict.decode(bytes);
  } catch (cause) {
    throw new TreeDBProtocolError("invalid UTF-8 bytes", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
      cause,
    });
  }
}

/** Decode UTF-8 bytes leniently (replacement character on malformed sequences). */
export function decodeUtf8Lenient(bytes: Uint8Array): string {
  return utf8DecoderLenient.decode(bytes);
}

/** Encode a length-prefixed byte string (`[len: uvarint][raw_bytes]`). */
export function encodeBytes(bytes: Uint8Array): Uint8Array {
  const lenSize = uvarintByteLength(bytes.byteLength);
  const out = new Uint8Array(lenSize + bytes.byteLength);
  const pos = writeUvarint(out, 0, bytes.byteLength);
  out.set(bytes, pos);
  return out;
}

/** Encode a length-prefixed UTF-8 string (`[len: uvarint][utf8_bytes]`). */
export function encodeString(value: string): Uint8Array {
  return encodeBytes(encodeUtf8(value));
}

/** Decode a length-prefixed byte slice as a zero-copy subarray view. */
export function decodeBytes(buf: Uint8Array, offset = 0): { value: Uint8Array; offset: number } {
  const { value: lenBig, offset: start } = decodeUvarint(buf, offset);
  const remaining = BigInt(buf.byteLength - start);
  if (lenBig > remaining) {
    throw new TreeDBProtocolError("truncated length-prefixed bytes", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  const len = Number(lenBig);
  return { value: buf.subarray(start, start + len), offset: start + len };
}

/** Decode a length-prefixed strict UTF-8 string. */
export function decodeString(buf: Uint8Array, offset = 0): { value: string; offset: number } {
  const { value: raw, offset: next } = decodeBytes(buf, offset);
  return { value: decodeUtf8Strict(raw), offset: next };
}

/**
 * Encode a fixed 40-byte TDB1 little-endian frame header.
 *
 * Uses `DataView.prototype.setBigUint64` so 64-bit `streamId`, `requestId`, and
 * `bodyLen` values above `Number.MAX_SAFE_INTEGER` never lose precision.
 */
export function encodeHeader(header: FrameHeader): Uint8Array {
  if (!Number.isInteger(header.versionMajor) || header.versionMajor < 0 || header.versionMajor > 0xffff) {
    throw new TreeDBConfigError("versionMajor must be uint16");
  }
  if (!Number.isInteger(header.versionMinor) || header.versionMinor < 0 || header.versionMinor > 0xffff) {
    throw new TreeDBConfigError("versionMinor must be uint16");
  }
  if (!Number.isInteger(header.frameType) || header.frameType < 0 || header.frameType > 0xffff) {
    throw new TreeDBConfigError("frameType must be uint16");
  }
  if (!Number.isInteger(header.flags) || header.flags < 0 || header.flags > 0xffffffff) {
    throw new TreeDBConfigError("flags must be uint32");
  }
  const streamId = toUint64(header.streamId, "streamId");
  const requestId = toUint64(header.requestId, "requestId");
  const bodyLen = toUint64(header.bodyLen, "bodyLen");

  const out = new Uint8Array(TDB1_HEADER_LEN);
  out.set(TDB1_MAGIC_BYTES, 0);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  view.setUint16(4, TDB1_HEADER_LEN, true);
  view.setUint16(6, header.versionMajor, true);
  view.setUint16(8, header.versionMinor, true);
  view.setUint16(10, header.frameType, true);
  view.setUint32(12, header.flags >>> 0, true);
  view.setBigUint64(16, streamId, true);
  view.setBigUint64(24, requestId, true);
  view.setBigUint64(32, bodyLen, true);
  return out;
}

/**
 * Decode and strictly validate a fixed 40-byte TDB1 v1.1 frame header.
 *
 * Enforces exact validation ordering and error codes from
 * `docs/TDB1_WIRE_PROTOCOL.md` §1.
 */
export function decodeHeader(buf: Uint8Array, options?: DecodeHeaderOptions): FrameHeader {
  const maxFrameSize =
    options?.maxFrameSize !== undefined
      ? toUint64(options.maxFrameSize, "maxFrameSize")
      : BigInt(DEFAULT_MAX_FRAME_SIZE);

  if (buf.byteLength < TDB1_HEADER_LEN) {
    throw new TreeDBProtocolError(`short TDB1 header: got ${buf.byteLength} bytes, want ${TDB1_HEADER_LEN}`, {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  if (
    buf[0] !== TDB1_MAGIC_BYTES[0] ||
    buf[1] !== TDB1_MAGIC_BYTES[1] ||
    buf[2] !== TDB1_MAGIC_BYTES[2] ||
    buf[3] !== TDB1_MAGIC_BYTES[3]
  ) {
    throw new TreeDBProtocolError("invalid TDB1 magic", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }

  const view = new DataView(buf.buffer, buf.byteOffset, TDB1_HEADER_LEN);
  const headerLen = view.getUint16(4, true);
  if (headerLen < TDB1_HEADER_LEN) {
    throw new TreeDBProtocolError(`invalid TDB1 header_len ${headerLen} (< 40)`, {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  if (headerLen > TDB1_HEADER_LEN) {
    throw new TreeDBProtocolError(`TDB1 header_len ${headerLen} exceeds max header length 40`, {
      nativeErrorCode: WireErrorCode.ResourceExhausted,
    });
  }

  const versionMajor = view.getUint16(6, true);
  const versionMinor = view.getUint16(8, true);
  const frameType = view.getUint16(10, true);
  const flags = view.getUint32(12, true);
  const streamId = view.getBigUint64(16, true);
  const requestId = view.getBigUint64(24, true);
  const bodyLen = view.getBigUint64(32, true);

  if (frameType < FrameType.HELLO || frameType > FrameType.GOAWAY) {
    throw new TreeDBProtocolError(`unknown TDB1 frame_type ${frameType}`, {
      nativeErrorCode: WireErrorCode.InvalidCommand,
    });
  }
  if (((flags & FRAME_REQUIRED_FLAGS_MASK) & ~FRAME_FLAG_COMPRESSED) !== 0) {
    throw new TreeDBProtocolError(`unknown required TDB1 frame flags 0x${flags.toString(16)}`, {
      nativeErrorCode: WireErrorCode.UnsupportedFeature,
    });
  }

  const frameLen = BigInt(headerLen) + bodyLen;
  if (frameLen > MAX_UINT64) {
    throw new TreeDBProtocolError("TDB1 frame length uint64 overflow", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  if (frameLen > maxFrameSize) {
    throw new TreeDBProtocolError(`TDB1 frame length ${frameLen} exceeds max_frame_size ${maxFrameSize}`, {
      nativeErrorCode: WireErrorCode.ResourceExhausted,
    });
  }
  if (versionMajor !== TDB1_VERSION_MAJOR || versionMinor !== TDB1_VERSION_MINOR) {
    throw new TreeDBProtocolError(`unsupported TDB1 version ${versionMajor}.${versionMinor}`, {
      nativeErrorCode: WireErrorCode.UnsupportedVersion,
    });
  }

  return {
    versionMajor,
    versionMinor,
    frameType,
    flags,
    streamId,
    requestId,
    bodyLen,
  };
}

/**
 * Encode a `byte_vector`: `[count: uvarint][len_0..len_{n-1}: uvarint][item_0..item_{n-1}]`.
 */
export function encodeByteVector(items: readonly Uint8Array[]): Uint8Array {
  let total = uvarintByteLength(items.length);
  for (let i = 0; i < items.length; i++) {
    const len = items[i].byteLength;
    total += uvarintByteLength(len) + len;
  }
  const out = new Uint8Array(total);
  let pos = writeUvarint(out, 0, items.length);
  for (let i = 0; i < items.length; i++) {
    pos = writeUvarint(out, pos, items[i].byteLength);
  }
  for (let i = 0; i < items.length; i++) {
    out.set(items[i], pos);
    pos += items[i].byteLength;
  }
  return out;
}

/**
 * Decode a `byte_vector` returning zero-copy `subarray` views into `buf`.
 */
export function decodeByteVector(buf: Uint8Array, options?: DecodeByteVectorOptions): Uint8Array[] {
  const maxItems = options?.maxItems ?? MAX_BYTE_VECTOR_ITEMS;
  const maxBytes = options?.maxBytes ?? MAX_BYTE_VECTOR_BYTES;

  const { value: countBig, offset: startAfterCount } = decodeUvarint(buf, 0);
  if (countBig > BigInt(maxItems)) {
    throw new TreeDBProtocolError(`byte_vector count ${countBig} exceeds limit ${maxItems}`, {
      nativeErrorCode: WireErrorCode.ResourceExhausted,
    });
  }
  if (options?.expectedCount !== undefined && countBig !== BigInt(options.expectedCount)) {
    throw new TreeDBProtocolError(
      `byte_vector count mismatch: got ${countBig}, want ${options.expectedCount}`,
      { nativeErrorCode: WireErrorCode.MalformedFrame },
    );
  }
  let offset = startAfterCount;
  if (countBig > BigInt(buf.byteLength - offset)) {
    throw new TreeDBProtocolError("byte_vector count exceeds remaining bytes", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }

  const count = Number(countBig);
  const lengths = new Array<number>(count);
  let total = 0n;
  const maxBytesBig = BigInt(maxBytes);
  for (let i = 0; i < count; i++) {
    const { value: itemLen, offset: next } = decodeUvarint(buf, offset);
    offset = next;
    if (itemLen > maxBytesBig) {
      throw new TreeDBProtocolError("byte_vector item length exceeds limit", {
        nativeErrorCode: WireErrorCode.ResourceExhausted,
      });
    }
    const nextTotal = total + itemLen;
    if (nextTotal > MAX_UINT64) {
      throw new TreeDBProtocolError("byte_vector total length uint64 overflow", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    if (nextTotal > maxBytesBig) {
      throw new TreeDBProtocolError("byte_vector total bytes exceed limit", {
        nativeErrorCode: WireErrorCode.ResourceExhausted,
      });
    }
    total = nextTotal;
    lengths[i] = Number(itemLen);
  }

  const remaining = BigInt(buf.byteLength - offset);
  if (total !== remaining) {
    throw new TreeDBProtocolError(
      `byte_vector payload length mismatch: expected ${total} bytes, remaining ${remaining}`,
      { nativeErrorCode: WireErrorCode.MalformedFrame },
    );
  }

  const out = new Array<Uint8Array>(count);
  for (let i = 0; i < count; i++) {
    const len = lengths[i];
    out[i] = buf.subarray(offset, offset + len);
    offset += len;
  }
  return out;
}

/**
 * Encode a single section envelope:
 * `[section_id: uvarint][section_flags: uvarint][payload_len: uvarint][payload]`.
 */
export function encodeSection(
  id: number | bigint,
  payload: Uint8Array,
  flags: number | bigint = 0n,
): Uint8Array {
  const idVal = toUint64(id, "sectionId");
  const flagVal = toUint64(flags, "sectionFlags");
  if ((flagVal & ~SECTION_FLAG_CRITICAL) !== 0n) {
    throw new TreeDBConfigError(`unsupported section flags ${flagVal}`);
  }
  const lenVal = BigInt(payload.byteLength);
  const headerSize = uvarintByteLength(idVal) + uvarintByteLength(flagVal) + uvarintByteLength(lenVal);
  const out = new Uint8Array(headerSize + payload.byteLength);
  let pos = writeUvarint(out, 0, idVal);
  pos = writeUvarint(out, pos, flagVal);
  pos = writeUvarint(out, pos, lenVal);
  out.set(payload, pos);
  return out;
}

/**
 * Decode concatenated section envelopes from a frame body using zero-copy
 * `subarray` payload views.
 */
export function decodeSections(body: Uint8Array, options?: DecodeSectionsOptions): DecodedSection[] {
  const maxSections = options?.maxSections ?? DEFAULT_MAX_SECTIONS;
  const maxSectionLen =
    options?.maxSectionLen !== undefined
      ? toUint64(options.maxSectionLen, "maxSectionLen")
      : BigInt(DEFAULT_MAX_SECTION_LEN);
  const allowDuplicates = options?.allowDuplicates ?? false;

  let knownSet: Set<bigint> | null = null;
  if (options?.knownSectionIds !== undefined) {
    knownSet = new Set<bigint>();
    for (const id of options.knownSectionIds) {
      knownSet.add(toUint64(id, "knownSectionId"));
    }
  }
  let requiredCriticalSet: Set<bigint> | null = null;
  if (options?.requiredCritical !== undefined) {
    requiredCriticalSet = new Set<bigint>();
    for (const id of options.requiredCritical) {
      requiredCriticalSet.add(toUint64(id, "requiredCritical"));
    }
  }

  const sections: DecodedSection[] = [];
  const seen = new Set<bigint>();
  let offset = 0;
  while (offset < body.byteLength) {
    if (sections.length >= maxSections) {
      throw new TreeDBProtocolError(`section count exceeds max_sections (${maxSections})`, {
        nativeErrorCode: WireErrorCode.ResourceExhausted,
      });
    }
    const idDec = decodeUvarint(body, offset);
    offset = idDec.offset;
    const flagsDec = decodeUvarint(body, offset);
    offset = flagsDec.offset;
    if ((flagsDec.value & ~SECTION_FLAG_CRITICAL) !== 0n) {
      throw new TreeDBProtocolError(`unknown section flags 0x${flagsDec.value.toString(16)}`, {
        nativeErrorCode: WireErrorCode.UnsupportedFeature,
      });
    }
    const sizeDec = decodeUvarint(body, offset);
    offset = sizeDec.offset;
    if (sizeDec.value > maxSectionLen) {
      throw new TreeDBProtocolError(
        `section payload length ${sizeDec.value} exceeds max_section_len ${maxSectionLen}`,
        { nativeErrorCode: WireErrorCode.ResourceExhausted },
      );
    }
    if (sizeDec.value > BigInt(body.byteLength - offset)) {
      throw new TreeDBProtocolError("section payload length exceeds remaining body", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    const size = Number(sizeDec.value);
    const payload = body.subarray(offset, offset + size);
    offset += size;

    const isKnown = knownSet === null ? true : knownSet.has(idDec.value);
    if (!isKnown) {
      if ((flagsDec.value & SECTION_FLAG_CRITICAL) !== 0n) {
        throw new TreeDBProtocolError(`unknown critical section ${idDec.value}`, {
          nativeErrorCode: WireErrorCode.UnsupportedFeature,
        });
      }
      // Unknown non-critical sections are skipped before singleton duplicate-ID tracking
      // while still counting toward maxSections.
      sections.push({
        id: idDec.value,
        flags: flagsDec.value,
        payload,
        unknown: true,
      });
      continue;
    }

    if (!allowDuplicates && seen.has(idDec.value)) {
      throw new TreeDBProtocolError(`duplicate singleton section ${idDec.value}`, {
        nativeErrorCode: WireErrorCode.InvalidCommand,
      });
    }
    seen.add(idDec.value);

    if (requiredCriticalSet !== null && requiredCriticalSet.has(idDec.value) && flagsDec.value !== SECTION_FLAG_CRITICAL) {
      throw new TreeDBProtocolError(`required critical section ${idDec.value} missing critical flag`, {
        nativeErrorCode: WireErrorCode.UnsupportedFeature,
      });
    }
    sections.push({
      id: idDec.value,
      flags: flagsDec.value,
      payload,
      unknown: false,
    });
  }
  return sections;
}

/**
 * Decode sections into a Map keyed by numeric section ID, skipping unknown
 * non-critical sections and enforcing singleton & critical rules.
 */
export function decodeSectionMap(
  body: Uint8Array,
  knownSectionIds: Iterable<number>,
  options?: Omit<DecodeSectionsOptions, "knownSectionIds">,
): Map<number, Uint8Array> {
  const decoded = decodeSections(body, {
    ...options,
    knownSectionIds,
  });
  const out = new Map<number, Uint8Array>();
  for (const sec of decoded) {
    if (!sec.unknown) {
      out.set(Number(sec.id), sec.payload);
    }
  }
  return out;
}

/**
 * Encode `SectionCollectionRef (100)` payload:
 * - `kind: "name"` -> `0x01 || utf8_bytes` (NO inner length prefix!)
 * - `kind: "handle"` -> `0x02 || uvarint(handle)`
 */
export function encodeCollectionRef(ref: CollectionRef): Uint8Array {
  if (ref.kind === "name") {
    if (typeof ref.name !== "string" || ref.name.length === 0) {
      throw new TreeDBConfigError("collection name must be a non-empty string");
    }
    const nameBytes = encodeUtf8(ref.name);
    const out = new Uint8Array(1 + nameBytes.byteLength);
    out[0] = 0x01;
    out.set(nameBytes, 1);
    return out;
  }
  const handle = toUint64(ref.handle, "collectionHandle");
  const len = uvarintByteLength(handle);
  const out = new Uint8Array(1 + len);
  out[0] = 0x02;
  writeUvarint(out, 1, handle);
  return out;
}

/** Decode a `SectionCollectionRef (100)` payload. */
export function decodeCollectionRef(payload: Uint8Array): DecodedCollectionRef {
  if (payload.byteLength === 0) {
    throw new TreeDBProtocolError("empty SectionCollectionRef payload", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  const tag = payload[0];
  if (tag === 0x01) {
    if (payload.byteLength === 1) {
      throw new TreeDBProtocolError("empty collection name in SectionCollectionRef", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    return { kind: "name", name: decodeUtf8Strict(payload.subarray(1)) };
  }
  if (tag === 0x02) {
    const { value, offset } = decodeUvarint(payload, 1);
    if (offset !== payload.byteLength) {
      throw new TreeDBProtocolError("trailing bytes in SectionCollectionRef handle", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    return { kind: "handle", handle: value };
  }
  throw new TreeDBProtocolError(`unknown SectionCollectionRef tag 0x${tag.toString(16)}`, {
    nativeErrorCode: WireErrorCode.MalformedFrame,
  });
}

function compareUtf8Bytes(a: Uint8Array, b: Uint8Array): number {
  const minLen = Math.min(a.byteLength, b.byteLength);
  for (let i = 0; i < minLen; i++) {
    const diff = a[i] - b[i];
    if (diff !== 0) {
      return diff;
    }
  }
  return a.byteLength - b.byteLength;
}

/** Encode a deterministic UTF-8 byte-sorted `string_map`. */
export function encodeStringMap(entries: Readonly<Record<string, string>>): Uint8Array {
  const encodedEntries = Object.keys(entries).map((key) => ({
    keyBytes: encodeUtf8(key),
    value: entries[key],
  }));
  encodedEntries.sort((a, b) => compareUtf8Bytes(a.keyBytes, b.keyBytes));
  const parts: Uint8Array[] = [encodeUvarint(encodedEntries.length)];
  for (const entry of encodedEntries) {
    parts.push(encodeBytes(entry.keyBytes), encodeString(entry.value));
  }
  return concatBytes(parts);
}

/** Decode a `string_map`, rejecting duplicate keys, trailing bytes, or excess entries. */
export function decodeStringMap(
  buf: Uint8Array,
  maxEntries = DEFAULT_MAX_STRING_MAP_ENTRIES,
): Record<string, string> {
  const { value: countBig, offset: start } = decodeUvarint(buf, 0);
  if (countBig > BigInt(maxEntries)) {
    throw new TreeDBProtocolError(`string_map count ${countBig} exceeds limit ${maxEntries}`, {
      nativeErrorCode: WireErrorCode.ResourceExhausted,
    });
  }
  const count = Number(countBig);
  let offset = start;
  const result: Record<string, string> = {};
  for (let i = 0; i < count; i++) {
    const keyDec = decodeString(buf, offset);
    offset = keyDec.offset;
    const valDec = decodeString(buf, offset);
    offset = valDec.offset;
    if (Object.hasOwn(result, keyDec.value)) {
      throw new TreeDBProtocolError(`duplicate string_map key ${JSON.stringify(keyDec.value)}`, {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    Object.defineProperty(result, keyDec.value, {
      value: valDec.value,
      writable: true,
      enumerable: true,
      configurable: true,
    });
  }
  if (offset !== buf.byteLength) {
    throw new TreeDBProtocolError("trailing bytes in string_map", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  return result;
}

/** Encode `SectionCommandHeader (1)` payload: `[command_id][version][command_flags]`. */
export function encodeCommandHeader(
  commandId: number | bigint,
  version: number | bigint,
  commandFlags: number | bigint = 0n,
): Uint8Array {
  const c = toUint64(commandId, "commandId");
  const v = toUint64(version, "commandVersion");
  const f = toUint64(commandFlags, "commandFlags");
  const out = new Uint8Array(uvarintByteLength(c) + uvarintByteLength(v) + uvarintByteLength(f));
  let pos = writeUvarint(out, 0, c);
  pos = writeUvarint(out, pos, v);
  writeUvarint(out, pos, f);
  return out;
}

/** Decode `SectionError (2)` payload: `[code: uvarint][retryable: uint8][message: string]`. */
export function decodeErrorSection(payload: Uint8Array): DecodedErrorSection {
  const codeDec = decodeUvarint(payload, 0);
  const flagOffset = codeDec.offset;
  if (flagOffset >= payload.byteLength || payload[flagOffset] > 1) {
    throw new TreeDBProtocolError("invalid SectionError retryable byte", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  const retryable = payload[flagOffset] === 1;
  const msgLenDec = decodeUvarint(payload, flagOffset + 1);
  const msgStart = msgLenDec.offset;
  if (msgLenDec.value !== BigInt(payload.byteLength - msgStart)) {
    throw new TreeDBProtocolError("SectionError message length mismatch", {
      nativeErrorCode: WireErrorCode.MalformedFrame,
    });
  }
  const message = decodeUtf8Lenient(payload.subarray(msgStart));
  return {
    code: Number(codeDec.value),
    retryable,
    message,
  };
}

/** Encode a complete TDB1 frame (40-byte header + body). */
export function encodeFrame(
  frameType: number,
  body: Uint8Array,
  options?: { streamId?: bigint; requestId?: bigint; flags?: number },
): Uint8Array {
  const header = encodeHeader({
    versionMajor: TDB1_VERSION_MAJOR,
    versionMinor: TDB1_VERSION_MINOR,
    frameType,
    flags: options?.flags ?? 0,
    streamId: options?.streamId ?? 0n,
    requestId: options?.requestId ?? 0n,
    bodyLen: BigInt(body.byteLength),
  });
  if (body.byteLength === 0) {
    return header;
  }
  const out = new Uint8Array(TDB1_HEADER_LEN + body.byteLength);
  out.set(header, 0);
  out.set(body, TDB1_HEADER_LEN);
  return out;
}
