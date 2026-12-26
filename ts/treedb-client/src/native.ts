/**
 * Native TDB1 v1.1 TCP transport (`node:net`) for `@treedb/client`.
 */

import net from "node:net";
import { performance } from "node:perf_hooks";

import {
  CommitAmbiguousError,
  RecoveryRequiredError,
  TreeDBConfigError,
  TreeDBProtocolError,
  TreeDBTimeoutError,
  TreeDBTransportError,
} from "./errors.js";
import { type NormalizedFilter } from "./filters.js";
import {
  type DenseScorePlaneProof,
  type DenseSearchManifest,
  type DenseSearchRouteIdentity,
  type DenseSearchWork,
  type DenseVectorSearchResponse,
  type Document,
  type IndexInfo,
  type ReplaceSourceByIdResponse,
  type UpdateMetadataByIdResponse,
  type UpsertDocumentsResponse,
  isPlainObject,
  parseDocument,
} from "./models.js";
import {
  CommandID,
  DEFAULT_MAX_FRAME_SIZE,
  FRAME_REQUIRED_FLAGS_MASK,
  FrameType,
  MAX_DETERMINISTIC_NAME,
  SECTION_FLAG_CRITICAL,
  SectionID,
  TDB1_HEADER_LEN,
  WireErrorCode,
  concatBytes,
  decodeByteVector,
  decodeErrorSection,
  decodeHeader,
  decodeSectionMap,
  decodeSections,
  decodeString,
  decodeStringMap,
  decodeUtf8Strict,
  decodeUvarint,
  encodeByteVector,
  encodeBytes,
  encodeCollectionRef,
  encodeCommandHeader,
  encodeFrame,
  encodeSection,
  encodeString,
  encodeUtf8,
  encodeUvarint,
  encodeZigZag,
} from "./wire.js";

export interface NumericAddress {
  host: string;
  port: number;
  family: 4 | 6;
}

export interface NativeConnectionOptions {
  timeoutMs?: number;
  maxFrameSize?: number;
}

export interface NativeGetManyOptions {
  indexInfo?: IndexInfo;
}

export interface NativeDenseSearchOptions {
  efSearch?: number;
  queryMode?: "exact" | "quantized_rerank";
  quantizedIndexName?: string;
  quantizedRerankCandidates?: number;
  returnEmbedding?: boolean;
  diagnostics?: boolean;
  filter?: NormalizedFilter | null;
}

const DEFAULT_TIMEOUT_MS = 30_000;
const MAX_IDS_PER_GET_MANY = 1_000_000;

/**
 * Parse and validate a numeric `IPv4:port` or `[IPv6]:port` address without
 * zone IDs, matching Python `_NativeConnection` so DNS lookups never escape
 * request deadlines.
 */
export function parseNumericAddress(address: string): NumericAddress {
  if (typeof address !== "string" || address.length === 0) {
    throw new TreeDBConfigError(
      "nativeAddress requires numeric IPv4:port or [IPv6]:port without a zone",
    );
  }
  let host: string;
  let portStr: string;
  let family: 4 | 6;

  if (address.startsWith("[")) {
    const closeIdx = address.indexOf("]:");
    if (closeIdx <= 1) {
      throw new TreeDBConfigError(
        "nativeAddress requires numeric IPv4:port or [IPv6]:port without a zone",
      );
    }
    host = address.slice(1, closeIdx);
    portStr = address.slice(closeIdx + 2);
    if (host.includes("%") || !net.isIPv6(host)) {
      throw new TreeDBConfigError(
        "nativeAddress requires numeric IPv4:port or [IPv6]:port without a zone",
      );
    }
    family = 6;
  } else {
    const parts = address.split(":");
    if (parts.length !== 2) {
      throw new TreeDBConfigError(
        "nativeAddress requires numeric IPv4:port or [IPv6]:port without a zone",
      );
    }
    host = parts[0];
    portStr = parts[1];
    if (host.includes("%") || !net.isIPv4(host)) {
      throw new TreeDBConfigError(
        "nativeAddress requires numeric IPv4:port or [IPv6]:port without a zone",
      );
    }
    family = 4;
  }

  if (!/^[1-9][0-9]*$/.test(portStr)) {
    throw new TreeDBConfigError(
      "nativeAddress requires numeric IPv4:port or [IPv6]:port without a zone",
    );
  }
  const port = Number(portStr);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new TreeDBConfigError(
      "nativeAddress requires numeric IPv4:port or [IPv6]:port without a zone",
    );
  }
  return { host, port, family };
}

/**
 * Buffered chunk reader over a `net.Socket` supporting arbitrary TCP packet
 * fragmentation with deadline enforcement and zero O(n^2) concatenation.
 */
class SocketFrameReader {
  private chunks: Buffer[] = [];
  private headOffset = 0;
  private bufferedBytes = 0;
  private ended = false;
  private fatalError: Error | null = null;
  private pending: {
    needed: number;
    resolve: (buf: Uint8Array) => void;
    reject: (err: Error) => void;
  } | null = null;

  constructor(private readonly socket: net.Socket) {
    socket.on("data", (chunk: Buffer) => {
      if (chunk.byteLength === 0) {
        return;
      }
      this.chunks.push(chunk);
      this.bufferedBytes += chunk.byteLength;
      this.tryFulfill();
    });
    socket.on("end", () => {
      this.ended = true;
      this.rejectPending(new TreeDBTransportError("native connection closed by peer"));
    });
    socket.on("close", () => {
      this.ended = true;
      this.rejectPending(
        this.fatalError ?? new TreeDBTransportError("native connection closed"),
      );
    });
    socket.on("error", (err: Error) => {
      this.fatalError = new TreeDBTransportError(`native socket error: ${err.message}`, {
        cause: err,
      });
      this.rejectPending(this.fatalError);
    });
  }

  abort(err: Error): void {
    this.ended = true;
    this.fatalError = err;
    this.rejectPending(err);
  }

  private rejectPending(err: Error): void {
    if (this.pending !== null) {
      const p = this.pending;
      this.pending = null;
      p.reject(err);
    }
  }

  private consume(count: number): Uint8Array {
    if (count === 0) {
      return new Uint8Array(0);
    }
    const first = this.chunks[0];
    const firstAvail = first.byteLength - this.headOffset;
    if (firstAvail >= count) {
      const view = first.subarray(this.headOffset, this.headOffset + count);
      this.headOffset += count;
      this.bufferedBytes -= count;
      if (this.headOffset === first.byteLength) {
        this.chunks.shift();
        this.headOffset = 0;
      }
      return view;
    }

    const out = Buffer.allocUnsafe(count);
    let written = 0;
    while (written < count) {
      const head = this.chunks[0];
      const avail = head.byteLength - this.headOffset;
      const toCopy = Math.min(avail, count - written);
      head.copy(out, written, this.headOffset, this.headOffset + toCopy);
      written += toCopy;
      this.headOffset += toCopy;
      this.bufferedBytes -= toCopy;
      if (this.headOffset === head.byteLength) {
        this.chunks.shift();
        this.headOffset = 0;
      }
    }
    return out;
  }

  private tryFulfill(): void {
    if (this.pending !== null && this.bufferedBytes >= this.pending.needed) {
      const p = this.pending;
      this.pending = null;
      p.resolve(this.consume(p.needed));
    }
  }

  readExact(count: number, deadlineMs: number): Promise<Uint8Array> {
    if (count === 0) {
      return Promise.resolve(new Uint8Array(0));
    }
    if (this.bufferedBytes >= count) {
      return Promise.resolve(this.consume(count));
    }
    if (this.fatalError !== null) {
      return Promise.reject(this.fatalError);
    }
    if (this.ended) {
      return Promise.reject(new TreeDBTransportError("native connection closed"));
    }
    const remaining = deadlineMs - performance.now();
    if (remaining <= 0) {
      return Promise.reject(new TreeDBTimeoutError("native response deadline expired"));
    }

    return new Promise<Uint8Array>((resolve, reject) => {
      const timer = setTimeout(() => {
        if (this.pending !== null) {
          this.pending = null;
          reject(new TreeDBTimeoutError("native response deadline expired"));
        }
      }, Math.max(1, Math.ceil(remaining)));

      this.pending = {
        needed: count,
        resolve: (buf) => {
          clearTimeout(timer);
          resolve(buf);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      };
      this.tryFulfill();
    });
  }
}

/**
 * Serialized TDB1 v1.1 TCP client connection over `node:net`.
 *
 * - Performs a `HELLO`/`HELLO_OK` capability handshake lazily on first use.
 * - Serializes requests through a FIFO async mutex with monotonic deadline
 *   enforcement.
 * - Immediately destroys and resets the underlying socket on timeout, EOF, or
 *   framing/protocol errors so partial frames can never desync subsequent calls.
 */
export class NativeConnection {
  readonly address: NumericAddress;
  readonly timeoutMs: number;
  private readonly configuredMaxFrameSize: number;

  private socket: net.Socket | null = null;
  private pendingDialSocket: net.Socket | null = null;
  private reader: SocketFrameReader | null = null;
  private handshakeComplete = false;
  private closed = false;
  private requestId = 0n;
  private negotiatedLimit: number;
  private serverCapabilities: Record<string, string> = {};
  private queue: Promise<void> = Promise.resolve();

  constructor(address: string, options?: NativeConnectionOptions) {
    this.address = parseNumericAddress(address);
    const timeoutMs = options?.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    if (typeof timeoutMs !== "number" || !Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new TreeDBConfigError("native transport requires a positive timeoutMs");
    }
    const maxFrameSize = options?.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
    if (!Number.isInteger(maxFrameSize) || maxFrameSize < TDB1_HEADER_LEN) {
      throw new TreeDBConfigError("maxFrameSize must be an integer >= 40");
    }
    this.timeoutMs = timeoutMs;
    this.configuredMaxFrameSize = maxFrameSize;
    this.negotiatedLimit = maxFrameSize;
  }

  /** Effective negotiated maximum TDB1 frame size in bytes. */
  get limit(): number {
    return this.negotiatedLimit;
  }

  /** Server capabilities negotiated during HELLO_OK. */
  get capabilities(): Readonly<Record<string, string>> {
    return this.serverCapabilities;
  }

  /** Permanently close this connection and destroy any active or pending TCP socket. */
  close(): void {
    this.closed = true;
    this.resetSocket(new TreeDBTransportError("native connection is closed"));
  }

  private resetSocket(abortErr?: Error): void {
    const reader = this.reader;
    const sock = this.socket;
    const pendingSock = this.pendingDialSocket;
    this.socket = null;
    this.pendingDialSocket = null;
    this.reader = null;
    this.handshakeComplete = false;
    this.serverCapabilities = {};
    this.negotiatedLimit = this.configuredMaxFrameSize;
    if (reader !== null) {
      reader.abort(abortErr ?? new TreeDBTransportError("native connection closed"));
    }
    if (pendingSock !== null) {
      pendingSock.destroy();
    }
    if (sock !== null) {
      sock.removeAllListeners();
      sock.destroy();
    }
  }

  private async withSerializedLock<T>(
    deadlineMs: number,
    fn: () => Promise<T>,
  ): Promise<T> {
    const prev = this.queue;
    let release!: () => void;
    this.queue = new Promise<void>((resolve) => {
      release = resolve;
    });

    const waitRemaining = deadlineMs - performance.now();
    if (waitRemaining <= 0) {
      // Wait for prior turn to finish before releasing our slot so serialization is preserved.
      void prev.finally(() => release());
      throw new TreeDBTimeoutError("native connection is busy (deadline expired)");
    }

    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        prev,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(new TreeDBTimeoutError("native connection is busy (deadline expired)"));
          }, Math.max(1, Math.ceil(waitRemaining)));
        }),
      ]);
    } catch (err) {
      clearTimeout(timer);
      void prev.finally(() => release());
      throw err;
    }
    clearTimeout(timer);

    try {
      return await fn();
    } finally {
      release();
    }
  }

  private async dialSocket(deadlineMs: number): Promise<net.Socket> {
    if (this.closed) {
      throw new TreeDBTransportError("native connection is closed");
    }
    const remaining = deadlineMs - performance.now();
    if (remaining <= 0) {
      throw new TreeDBTimeoutError("native connection deadline expired");
    }

    return await new Promise<net.Socket>((resolve, reject) => {
      const sock = net.createConnection({
        host: this.address.host,
        port: this.address.port,
        family: this.address.family,
      });
      sock.setNoDelay(true);
      this.pendingDialSocket = sock;

      let settled = false;
      const clearPending = () => {
        if (this.pendingDialSocket === sock) {
          this.pendingDialSocket = null;
        }
      };
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          clearPending();
          sock.destroy();
          reject(new TreeDBTimeoutError("native connection deadline expired"));
        }
      }, Math.max(1, Math.ceil(remaining)));

      const onConnect = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        clearPending();
        sock.off("error", onError);
        sock.off("close", onClose);
        if (this.closed) {
          sock.destroy();
          reject(new TreeDBTransportError("native connection is closed"));
          return;
        }
        resolve(sock);
      };
      const onError = (err: Error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        clearPending();
        sock.off("connect", onConnect);
        sock.off("close", onClose);
        sock.destroy();
        reject(
          this.closed
            ? new TreeDBTransportError("native connection is closed", { cause: err })
            : new TreeDBTransportError(`native connect failed: ${err.message}`, { cause: err }),
        );
      };
      const onClose = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        clearPending();
        sock.off("connect", onConnect);
        sock.off("error", onError);
        reject(
          this.closed
            ? new TreeDBTransportError("native connection is closed")
            : new TreeDBTransportError("native socket closed during connect"),
        );
      };

      sock.once("connect", onConnect);
      sock.once("error", onError);
      sock.once("close", onClose);
    });
  }

  private async writeAll(sock: net.Socket, data: Uint8Array, deadlineMs: number): Promise<void> {
    const remaining = deadlineMs - performance.now();
    if (remaining <= 0) {
      throw new TreeDBTimeoutError("native request deadline expired");
    }
    await new Promise<void>((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          reject(new TreeDBTimeoutError("native write deadline expired"));
        }
      }, Math.max(1, Math.ceil(remaining)));

      sock.write(data, (err?: Error | null) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (err) {
          reject(new TreeDBTransportError(`native write failed: ${err.message}`, { cause: err }));
        } else {
          resolve();
        }
      });
    });
  }

  private async ensureConnectedLocked(deadlineMs: number): Promise<void> {
    if (this.closed) {
      throw new TreeDBTransportError("native connection is closed");
    }
    if (
      this.socket !== null &&
      !this.socket.destroyed &&
      this.reader !== null &&
      this.handshakeComplete
    ) {
      return;
    }

    this.resetSocket();
    const sock = await this.dialSocket(deadlineMs);
    if (this.closed) {
      sock.destroy();
      throw new TreeDBTransportError("native connection is closed");
    }
    this.socket = sock;
    this.reader = new SocketFrameReader(sock);

    const helloBody = await this.roundTripLocked(
      FrameType.HELLO,
      new Uint8Array(0),
      FrameType.HELLO_OK,
      deadlineMs,
    );
    if (this.closed) {
      this.resetSocket(new TreeDBTransportError("native connection is closed"));
      throw new TreeDBTransportError("native connection is closed");
    }
    const sections = decodeSectionMap(helloBody, [SectionID.CapabilitySet, SectionID.Compression]);
    const capBytes = sections.get(SectionID.CapabilitySet);
    if (capBytes === undefined) {
      throw new TreeDBProtocolError("native HELLO_OK missing SectionCapabilitySet (3)", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    const caps = decodeStringMap(capBytes);
    if (caps.protocol !== "treedb-native-wire") {
      throw new TreeDBProtocolError(
        `unexpected native protocol capability ${JSON.stringify(caps.protocol)}`,
        { nativeErrorCode: WireErrorCode.UnsupportedVersion },
      );
    }
    const rawLimit = caps.max_frame_size;
    if (rawLimit === undefined || !/^[1-9][0-9]*$/.test(rawLimit)) {
      throw new TreeDBProtocolError("native HELLO_OK missing valid max_frame_size capability", {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    const serverLimit = Number(rawLimit);
    if (!Number.isSafeInteger(serverLimit) || serverLimit < TDB1_HEADER_LEN) {
      throw new TreeDBProtocolError(`invalid server max_frame_size ${rawLimit}`, {
        nativeErrorCode: WireErrorCode.MalformedFrame,
      });
    }
    this.serverCapabilities = caps;
    this.negotiatedLimit = Math.min(this.configuredMaxFrameSize, serverLimit);
    this.handshakeComplete = true;
  }

  private async roundTripLocked(
    frameType: number,
    body: Uint8Array,
    expectedResponseType: number,
    deadlineMs: number,
  ): Promise<Uint8Array> {
    if (this.socket === null || this.reader === null) {
      throw new TreeDBTransportError("native connection is not connected");
    }
    if (body.byteLength + TDB1_HEADER_LEN > this.negotiatedLimit) {
      throw new TreeDBConfigError(
        `native request size ${body.byteLength + TDB1_HEADER_LEN} exceeds frame limit ${this.negotiatedLimit}`,
      );
    }

    this.requestId += 1n;
    const reqId = this.requestId;
    const wire = encodeFrame(frameType, body, { streamId: 0n, requestId: reqId, flags: 0 });
    await this.writeAll(this.socket, wire, deadlineMs);

    const hdrBytes = await this.reader.readExact(TDB1_HEADER_LEN, deadlineMs);
    const hdr = decodeHeader(hdrBytes, { maxFrameSize: this.negotiatedLimit });
    if (
      (hdr.flags & FRAME_REQUIRED_FLAGS_MASK) !== 0 ||
      hdr.streamId !== 0n ||
      hdr.requestId !== reqId
    ) {
      throw new TreeDBProtocolError(
        `native response header mismatch (got request_id=${hdr.requestId}, want ${reqId})`,
        { nativeErrorCode: WireErrorCode.MalformedFrame },
      );
    }

    const payload = await this.reader.readExact(Number(hdr.bodyLen), deadlineMs);
    if (hdr.frameType === FrameType.ERROR) {
      const errSections = decodeSections(payload, {
        knownSectionIds: [
          SectionID.Error,
          SectionID.DenseSearchWork,
          SectionID.DenseSearchScorePlaneProof,
        ],
      });
      const errSec = errSections.find((s) => s.id === BigInt(SectionID.Error));
      if (!errSec) {
        throw new TreeDBProtocolError("native ERROR frame missing SectionError (2)", {
          nativeErrorCode: WireErrorCode.MalformedFrame,
        });
      }
      const decodedErr = decodeErrorSection(errSec.payload);
      if (
        decodedErr.code === WireErrorCode.MalformedFrame ||
        decodedErr.code === WireErrorCode.UnsupportedVersion
      ) {
        this.resetSocket();
      }
      throw new TreeDBProtocolError(`native error ${decodedErr.code}: ${decodedErr.message}`, {
        nativeErrorCode: decodedErr.code,
        retryable: decodedErr.retryable,
      });
    }

    if (hdr.frameType !== expectedResponseType) {
      throw new TreeDBProtocolError(
        `unexpected native response frame_type=${hdr.frameType}, want ${expectedResponseType}`,
        { nativeErrorCode: WireErrorCode.MalformedFrame },
      );
    }
    return payload;
  }

  private async runConnected<T>(fn: (deadlineMs: number) => Promise<T>): Promise<T> {
    const deadlineMs = performance.now() + this.timeoutMs;
    return await this.withSerializedLock(deadlineMs, async () => {
      try {
        await this.ensureConnectedLocked(deadlineMs);
        if (this.closed) {
          this.resetSocket(new TreeDBTransportError("native connection is closed"));
          throw new TreeDBTransportError("native connection is closed");
        }
        return await fn(deadlineMs);
      } catch (err) {
        // Destroy broken socket on timeout, transport, handshake failure, or framing/protocol errors
        // (preserving only post-HELLO well-framed server application ERRORs that keep the stream synced).
        if (
          !this.handshakeComplete ||
          err instanceof TreeDBTimeoutError ||
          err instanceof TreeDBTransportError
        ) {
          this.resetSocket();
        } else if (err instanceof TreeDBProtocolError) {
          const isFramedServerAppError =
            err.retryable !== undefined &&
            err.nativeErrorCode !== undefined &&
            err.nativeErrorCode !== WireErrorCode.MalformedFrame &&
            err.nativeErrorCode !== WireErrorCode.UnsupportedVersion;
          if (!isFramedServerAppError) {
            this.resetSocket();
          }
        } else if (!(err instanceof TreeDBConfigError)) {
          this.resetSocket();
        }
        throw err;
      }
    });
  }

  /** Establish the TCP connection and perform the HELLO/HELLO_OK handshake. */
  async connect(): Promise<Readonly<Record<string, string>>> {
    return await this.runConnected(async () => ({ ...this.serverCapabilities }));
  }

  /** Send a TDB1 PING frame and verify the server's PONG reply. */
  async ping(): Promise<void> {
    await this.runConnected(async (deadlineMs) => {
      const resp = await this.roundTripLocked(
        FrameType.PING,
        new Uint8Array(0),
        FrameType.PONG,
        deadlineMs,
      );
      if (resp.byteLength !== 0) {
        throw new TreeDBProtocolError("native PONG frame must have empty body", {
          nativeErrorCode: WireErrorCode.MalformedFrame,
        });
      }
    });
  }

  /** Send a TDB1 REQUEST command frame and return the raw RESPONSE body bytes. */
  async command(
    commandId: number,
    version: number,
    sectionsBody: Uint8Array,
    requiredCapability?: string,
  ): Promise<Uint8Array> {
    return await this.runConnected(async (deadlineMs) => {
      if (requiredCapability !== undefined) {
        const advertised = (this.serverCapabilities[requiredCapability] ?? "").split(",");
        if (!advertised.includes(String(version))) {
          throw new TreeDBProtocolError(
            `native capability ${requiredCapability}/${version} unavailable`,
            { nativeErrorCode: WireErrorCode.UnsupportedFeature },
          );
        }
      }
      const cmdSection = encodeSection(
        SectionID.CommandHeader,
        encodeCommandHeader(commandId, version, 0),
        0,
      );
      const body = concatBytes([cmdSection, sectionsBody]);
      return await this.roundTripLocked(FrameType.REQUEST, body, FrameType.RESPONSE, deadlineMs);
    });
  }

  private deadlineUnixNanos(): bigint {
    return BigInt(Date.now()) * 1_000_000n + BigInt(Math.ceil(this.timeoutMs)) * 1_000_000n;
  }

  /**
   * Fetch documents by ID in request order via `CommandGetMany` (command 50).
   *
   * Missing IDs return `null`. Supplying matching typed `indexInfo` selects
   * generation-checked `CommandGetMany` v2; omitting it uses generic v1.
   */
  async getMany(
    index: string,
    ids: readonly string[],
    options?: NativeGetManyOptions,
  ): Promise<Array<Document | null>> {
    if (typeof index !== "string" || index.length === 0) {
      throw new TreeDBConfigError("native collection name is required");
    }
    if (!Array.isArray(ids) || ids.length > MAX_IDS_PER_GET_MANY) {
      throw new TreeDBConfigError("native ids must be a bounded array of strings");
    }

    const encodedIds: Uint8Array[] = [];
    let approxBytes = encodeUtf8(index).byteLength + 128;
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      if (typeof id !== "string" || id.length === 0) {
        throw new TreeDBConfigError("native IDs must be non-empty strings");
      }
      const raw = encodeUtf8(id);
      approxBytes += raw.byteLength + 10;
      if (approxBytes > this.negotiatedLimit) {
        throw new TreeDBConfigError("native GetMany request exceeds frame limit");
      }
      encodedIds.push(raw);
    }

    const parts: Uint8Array[] = [
      encodeSection(SectionID.CollectionRef, encodeCollectionRef({ kind: "name", name: index })),
      encodeSection(SectionID.DocumentIDs, encodeByteVector(encodedIds)),
    ];

    let version = 1;
    const indexInfo = options?.indexInfo;
    if (indexInfo !== undefined) {
      if (
        indexInfo.name !== index ||
        indexInfo.typed_input !== true ||
        indexInfo.vector_strategy !== "column_graph" ||
        !Number.isInteger(indexInfo.generation) ||
        indexInfo.generation <= 0
      ) {
        throw new TreeDBConfigError("typed GetMany requires matching typed IndexInfo");
      }
      version = 2;
      parts.push(
        encodeSection(SectionID.ExpectedGeneration, encodeUvarint(indexInfo.generation)),
        encodeSection(SectionID.Deadline, encodeUvarint(this.deadlineUnixNanos())),
      );
    }

    const respBody = await this.command(
      CommandID.GetMany,
      version,
      concatBytes(parts),
      "get_many_versions",
    );
    const sections = decodeSectionMap(respBody, [
      SectionID.Documents,
      SectionID.PresenceBitmap,
      SectionID.ResponseMeta,
    ]);
    const docsPayload = sections.get(SectionID.Documents);
    const bitmap = sections.get(SectionID.PresenceBitmap);
    const expectedBitmapLen = Math.ceil(ids.length / 8);
    if (
      docsPayload === undefined ||
      bitmap === undefined ||
      bitmap.byteLength !== expectedBitmapLen
    ) {
      throw new TreeDBProtocolError("native GetMany response sections mismatch");
    }

    const rawDocs = decodeByteVector(docsPayload, { expectedCount: ids.length });
    const results: Array<Document | null> = new Array(ids.length);
    for (let i = 0; i < ids.length; i++) {
      const present = (bitmap[i >> 3] & (1 << (i & 7))) !== 0;
      if (!present) {
        if (rawDocs[i].byteLength !== 0) {
          throw new TreeDBProtocolError("missing native document unexpectedly contains payload");
        }
        results[i] = null;
        continue;
      }
      let parsedJson: unknown;
      try {
        parsedJson = JSON.parse(decodeUtf8Strict(rawDocs[i]));
      } catch (cause) {
        throw new TreeDBProtocolError("invalid JSON in native GetMany document payload", { cause });
      }
      const doc = parseDocument(parsedJson, `getMany[${i}]`);
      if (doc.id !== ids[i]) {
        throw new TreeDBProtocolError(
          `native GetMany document ID mismatch: got ${JSON.stringify(doc.id)}, want ${JSON.stringify(ids[i])}`,
        );
      }
      results[i] = doc;
    }
    return results;
  }

  /**
   * Native `CommandTypedDocumentUpsert` (command 65, v1) for typed `column_graph` indexes.
   */
  async typedUpsert(
    index: string,
    documents: readonly Document[],
    indexInfo: IndexInfo,
  ): Promise<UpsertDocumentsResponse> {
    assertTypedIndexInfo(index, indexInfo, "native typed upsert");
    const { sections, ids } = encodeTypedDocumentsRequest(index, documents, indexInfo, false, this.negotiatedLimit);
    const body = concatBytes([
      sections,
      encodeSection(SectionID.Deadline, encodeUvarint(this.deadlineUnixNanos())),
    ]);
    const respBody = await this.command(
      CommandID.TypedDocumentUpsert,
      1,
      body,
      "typed_document_upsert_versions",
    );
    const respSections = decodeSectionMap(respBody, [SectionID.TypedUpsertResponse]);
    const raw = respSections.get(SectionID.TypedUpsertResponse);
    if (raw === undefined) {
      throw new TreeDBProtocolError("typed upsert response section missing");
    }
    const vals = readExactUvarints(raw, 4, "typed upsert response");
    const [gen, upserted, inserted, updated] = vals;
    if (
      gen !== BigInt(indexInfo.generation) ||
      upserted !== BigInt(ids.length) ||
      inserted + updated !== upserted
    ) {
      throw new TreeDBProtocolError("typed upsert response generation/count mismatch");
    }
    return {
      index: indexInfo,
      upserted: Number(upserted),
      inserted: Number(inserted),
      updated: Number(updated),
      ids,
    };
  }

  /**
   * Native `CommandTypedSourceReplace` (command 67, v1).
   */
  async typedReplaceSource(
    index: string,
    deleteIds: readonly string[],
    documents: readonly Document[],
    indexInfo: IndexInfo,
    expectedGeneration: number,
  ): Promise<ReplaceSourceByIdResponse> {
    assertTypedIndexInfo(index, indexInfo, "native typed source replace");
    if (indexInfo.generation !== expectedGeneration) {
      throw new TreeDBConfigError("expectedGeneration does not match indexInfo.generation");
    }
    validateUniqueIds(deleteIds, "deleteIds", true);
    const encodedDeleteIds = deleteIds.map((id) => encodeUtf8(id));
    const { sections, ids: liveIds } = encodeTypedDocumentsRequest(
      index,
      documents,
      indexInfo,
      true,
      this.negotiatedLimit,
    );
    const body = concatBytes([
      sections,
      encodeSection(SectionID.SourceDeleteIDs, encodeByteVector(encodedDeleteIds)),
      encodeSection(SectionID.Deadline, encodeUvarint(this.deadlineUnixNanos())),
    ]);
    if (body.byteLength + 128 > this.negotiatedLimit) {
      throw new TreeDBConfigError("typed source replacement exceeds frame bounds");
    }
    let respBody: Uint8Array;
    try {
      respBody = await this.command(
        CommandID.TypedSourceReplace,
        1,
        body,
        "typed_source_replace_versions",
      );
    } catch (err) {
      mapMutationProtocolError(err);
      throw err;
    }
    const respSections = decodeSectionMap(respBody, [SectionID.SourceReplaceResponse]);
    const raw = respSections.get(SectionID.SourceReplaceResponse);
    if (raw === undefined) {
      throw new TreeDBProtocolError("typed source replace response section missing");
    }
    const [gen, deleted, inserted] = readExactUvarints(raw, 3, "typed source replace response");
    if (
      gen !== BigInt(expectedGeneration) ||
      deleted > BigInt(deleteIds.length) ||
      inserted !== BigInt(liveIds.length)
    ) {
      throw new TreeDBProtocolError("typed source replace response generation/count mismatch");
    }
    return {
      index: indexInfo,
      deleted_count: Number(deleted),
      inserted_count: Number(inserted),
    };
  }

  /**
   * Native `CommandTypedMetadataUpdate` (command 68, v1).
   */
  async typedUpdateMetadata(
    index: string,
    ids: readonly string[],
    setValues: Record<string, unknown>,
    unsetPaths: readonly string[],
    indexInfo: IndexInfo,
    expectedGeneration: number,
  ): Promise<UpdateMetadataByIdResponse> {
    assertTypedIndexInfo(index, indexInfo, "native typed metadata update");
    if (indexInfo.generation !== expectedGeneration) {
      throw new TreeDBConfigError("expectedGeneration does not match indexInfo.generation");
    }
    validateUniqueIds(ids, "ids", false);
    const payloadJson = JSON.stringify({
      expected_generation: expectedGeneration,
      ids: [...ids],
      index,
      set: setValues,
      unset: [...unsetPaths],
    });
    const payloadBytes = encodeUtf8(payloadJson);
    if (payloadBytes.byteLength + 128 > this.negotiatedLimit) {
      throw new TreeDBConfigError("typed metadata update exceeds frame bounds");
    }
    const body = concatBytes([
      encodeSection(SectionID.TypedMetadataUpdateRequest, payloadBytes),
      encodeSection(SectionID.Deadline, encodeUvarint(this.deadlineUnixNanos())),
    ]);
    let respBody: Uint8Array;
    try {
      respBody = await this.command(
        CommandID.TypedMetadataUpdate,
        1,
        body,
        "typed_metadata_update_versions",
      );
    } catch (err) {
      mapMutationProtocolError(err);
      throw err;
    }
    const respSections = decodeSectionMap(respBody, [SectionID.TypedMetadataUpdateResponse]);
    const raw = respSections.get(SectionID.TypedMetadataUpdateResponse);
    if (raw === undefined) {
      throw new TreeDBProtocolError("typed metadata update response section missing");
    }
    const [gen, matched, modified] = readExactUvarints(raw, 3, "typed metadata update response");
    if (gen !== BigInt(expectedGeneration) || matched > BigInt(ids.length) || modified > matched) {
      throw new TreeDBProtocolError("typed metadata update response generation/count mismatch");
    }
    return {
      index: indexInfo,
      matched_count: Number(matched),
      modified_count: Number(modified),
    };
  }

  /**
   * Native `CommandDenseVectorSearch` (command 64, v2/v3/v4) for typed `column_graph` indexes.
   */
  async denseVectorSearch(
    index: string,
    queryEmbedding: readonly number[],
    topK: number,
    indexInfo: IndexInfo,
    options?: NativeDenseSearchOptions,
  ): Promise<DenseVectorSearchResponse> {
    assertTypedIndexInfo(index, indexInfo, "native dense search");
    if (indexInfo.metric !== "cosine") {
      throw new TreeDBConfigError("native dense search requires cosine metric typed IndexInfo");
    }
    if (!Number.isInteger(topK) || topK <= 0) {
      throw new TreeDBConfigError("topK must be a positive integer");
    }
    if (!Array.isArray(queryEmbedding) || queryEmbedding.length !== indexInfo.dimension) {
      throw new TreeDBConfigError(
        `queryEmbedding dimension ${queryEmbedding?.length ?? 0} does not match index dimension ${indexInfo.dimension}`,
      );
    }

    const mode = options?.queryMode ?? "exact";
    if (
      mode === "exact" &&
      (options?.quantizedIndexName !== undefined ||
        options?.quantizedRerankCandidates !== undefined)
    ) {
      throw new TreeDBConfigError("exact dense search does not accept quantized options");
    }
    const canonical = indexInfo.vector_representation === "cosine_normalized_f32_v1";
    const diagnostics = options?.diagnostics ?? false;
    const returnEmbedding = options?.returnEmbedding ?? false;
    const efSearch =
      options?.efSearch !== undefined && options.efSearch > 0
        ? options.efSearch
        : canonical || mode === "quantized_rerank"
          ? (indexInfo.vector_ef_search ?? 0)
          : (options?.efSearch ?? 0);
    const rerankCandidates =
      mode === "exact"
        ? 0
        : (options?.quantizedRerankCandidates ?? (canonical ? efSearch : 0));

    if ((canonical || mode === "quantized_rerank") && efSearch <= 0) {
      throw new TreeDBConfigError("efSearch must be positive for normalized or quantized native dense search");
    }

    const version = canonical ? 4 : mode === "quantized_rerank" ? 3 : 2;
    const reqPayload = encodeDenseSearchRequest(
      index,
      queryEmbedding,
      topK,
      efSearch,
      indexInfo.generation,
      returnEmbedding,
      options?.filter ?? null,
    );

    const parts: Uint8Array[] = [
      encodeSection(SectionID.DenseSearchRequest, reqPayload),
      encodeSection(SectionID.Deadline, encodeUvarint(this.deadlineUnixNanos())),
    ];
    if (version === 3) {
      if (!options?.quantizedIndexName) {
        throw new TreeDBConfigError("quantized_rerank requires quantizedIndexName");
      }
      parts.push(
        encodeSection(
          SectionID.DenseSearchQuantizedOptions,
          encodeDenseQuantizedOptions(options.quantizedIndexName, rerankCandidates),
          SECTION_FLAG_CRITICAL,
        ),
      );
    } else if (version === 4) {
      parts.push(
        encodeSection(
          SectionID.DenseSearchNormalizedOptions,
          encodeDenseNormalizedOptions(mode, options?.quantizedIndexName, rerankCandidates),
          SECTION_FLAG_CRITICAL,
        ),
      );
      if (diagnostics) {
        parts.push(
          encodeSection(SectionID.DenseSearchDiagnostics, encodeUvarint(1), SECTION_FLAG_CRITICAL),
        );
      }
    }

    const respBody = await this.command(
      CommandID.DenseVectorSearch,
      version,
      concatBytes(parts),
      "dense_vector_search_versions",
    );

    return decodeDenseSearchResponse(respBody, {
      topK,
      version,
      mode,
      diagnostics,
      indexInfo,
      efSearch,
      quantizedIndexName: options?.quantizedIndexName,
      rerankCandidates,
      filterRequested: Boolean(options?.filter),
      returnEmbedding,
    });
  }
}

// --- Internal Command Payload Encoders & Decoders ---

function assertTypedIndexInfo(index: string, info: IndexInfo, label: string): void {
  if (
    !info ||
    info.name !== index ||
    info.typed_input !== true ||
    info.vector_strategy !== "column_graph" ||
    !Number.isInteger(info.generation) ||
    info.generation <= 0
  ) {
    throw new TreeDBConfigError(`${label} requires matching typed column_graph IndexInfo`);
  }
}

function validateUniqueIds(ids: readonly string[], label: string, allowEmpty: boolean): void {
  if (!Array.isArray(ids)) {
    throw new TreeDBConfigError(`${label} must be an array of strings`);
  }
  if (!allowEmpty && ids.length === 0) {
    throw new TreeDBConfigError(`${label} must not be empty`);
  }
  const seen = new Set<string>();
  for (const id of ids) {
    if (typeof id !== "string" || id.length === 0 || id !== id.trim()) {
      throw new TreeDBConfigError(`${label} must contain non-empty unpadded strings`);
    }
    if (seen.has(id)) {
      throw new TreeDBConfigError(`${label} contains duplicate ID ${JSON.stringify(id)}`);
    }
    seen.add(id);
  }
}

function mapMutationProtocolError(err: unknown): void {
  if (err instanceof TreeDBProtocolError) {
    if (err.nativeErrorCode === WireErrorCode.CommitAmbiguous) {
      throw new CommitAmbiguousError("commit_ambiguous", err.message, { cause: err });
    }
    if (err.nativeErrorCode === WireErrorCode.DurabilityUnavailable) {
      throw new RecoveryRequiredError("recovery_required", err.message, { cause: err });
    }
  }
}

function readExactUvarints(buf: Uint8Array, count: number, label: string): bigint[] {
  const out: bigint[] = new Array(count);
  let offset = 0;
  for (let i = 0; i < count; i++) {
    const dec = decodeUvarint(buf, offset);
    out[i] = dec.value;
    offset = dec.offset;
  }
  if (offset !== buf.byteLength) {
    throw new TreeDBProtocolError(`trailing bytes in ${label}`);
  }
  return out;
}

function deepCloneMeta(meta: Record<string, unknown>): Record<string, unknown> {
  return JSON.parse(JSON.stringify(meta)) as Record<string, unknown>;
}

function encodeTypedDocumentsRequest(
  index: string,
  documents: readonly Document[],
  info: IndexInfo,
  allowEmpty: boolean,
  maxFrameSize: number,
): { sections: Uint8Array; ids: string[] } {
  const rows = documents.length;
  const dims = info.dimension;
  if (rows < 0 || dims <= 0 || dims > 65536 || rows * dims * 4 > maxFrameSize) {
    throw new TreeDBConfigError("typed batch dimensions exceed frame bounds");
  }
  const scalarFields = info.scalar_fields ?? [];
  const fieldNames = scalarFields.map((f) => f.field);
  if (
    new Set(fieldNames).size !== fieldNames.length ||
    scalarFields.some((f) => f.value_type !== "string" || !f.field.startsWith("meta."))
  ) {
    throw new TreeDBConfigError("typed scalar schema requires unique declared metadata string fields");
  }

  if (rows === 0) {
    if (!allowEmpty) {
      throw new TreeDBConfigError("typed upsert requires at least one document");
    }
    const emptyPayload = concatBytes([
      encodeString(index),
      encodeUvarint(info.generation),
      encodeUvarint(0),
      encodeUvarint(0),
      encodeUvarint(0),
    ]);
    return {
      sections: concatBytes([
        encodeSection(SectionID.TypedUpsertRequest, emptyPayload),
        encodeSection(SectionID.DocumentIDs, encodeByteVector([])),
        encodeSection(SectionID.Documents, encodeByteVector([])),
      ]),
      ids: [],
    };
  }

  const ids: string[] = [];
  const seenIds = new Set<string>();
  const residuals: Uint8Array[] = [];
  const columns: Array<{ name: string; values: string[] }> = [
    { name: "content", values: [] },
    ...fieldNames.map((name) => ({ name, values: [] })),
  ];

  const packed = new Uint8Array(rows * dims * 4);
  const packView = new DataView(packed.buffer, packed.byteOffset, packed.byteLength);

  for (let i = 0; i < rows; i++) {
    const doc = documents[i];
    if (!isPlainObject(doc) || typeof doc.id !== "string" || doc.id.length === 0) {
      throw new TreeDBConfigError(`documents[${i}].id must be a non-empty string`);
    }
    if (seenIds.has(doc.id)) {
      throw new TreeDBConfigError(`duplicate typed document ID ${JSON.stringify(doc.id)}`);
    }
    seenIds.add(doc.id);

    const content = doc.content ?? "";
    if (typeof content !== "string") {
      throw new TreeDBConfigError(`documents[${i}].content must be a string`);
    }
    if (doc.embedding_f32_le_b64 !== undefined && doc.embedding_f32_le_b64 !== null) {
      throw new TreeDBConfigError("native typed upsert does not accept embedding_f32_le_b64");
    }
    if (!Array.isArray(doc.embedding) || doc.embedding.length !== dims) {
      throw new TreeDBConfigError(`documents[${i}].embedding must have length ${dims}`);
    }
    const baseOffset = i * dims * 4;
    for (let d = 0; d < dims; d++) {
      const v = doc.embedding[d];
      if (typeof v !== "number" || !Number.isFinite(v)) {
        throw new TreeDBConfigError(`documents[${i}].embedding[${d}] must be a finite number`);
      }
      packView.setFloat32(baseOffset + d * 4, v, true);
    }

    const meta = doc.meta ?? {};
    if (!isPlainObject(meta)) {
      throw new TreeDBConfigError(`documents[${i}].meta must be an object`);
    }
    const residual = deepCloneMeta(meta);
    columns[0].values.push(content);
    for (let f = 0; f < fieldNames.length; f++) {
      const pathParts = fieldNames[f].slice(5).split(".");
      let parent: Record<string, unknown> = residual;
      for (let p = 0; p < pathParts.length - 1; p++) {
        const next = parent[pathParts[p]];
        if (!isPlainObject(next)) {
          throw new TreeDBConfigError(
            `documents[${i}] missing declared string scalar ${fieldNames[f]}`,
          );
        }
        parent = next;
      }
      const leafKey = pathParts[pathParts.length - 1];
      const leafVal = parent[leafKey];
      if (typeof leafVal !== "string") {
        throw new TreeDBConfigError(
          `documents[${i}] declared scalar ${fieldNames[f]} must be a string`,
        );
      }
      columns[f + 1].values.push(leafVal);
      delete parent[leafKey];
    }

    ids.push(doc.id);
    residuals.push(encodeUtf8(JSON.stringify({ id: doc.id, meta: residual })));
  }

  const encodedIds = ids.map((id) => encodeUtf8(id));
  const payloadParts: Uint8Array[] = [
    encodeString(index),
    encodeUvarint(info.generation),
    encodeUvarint(rows),
    encodeUvarint(dims),
    packed,
    encodeUvarint(columns.length),
  ];
  for (const col of columns) {
    payloadParts.push(encodeString(col.name));
    for (const val of col.values) {
      payloadParts.push(encodeString(val));
    }
  }

  const sections = concatBytes([
    encodeSection(SectionID.TypedUpsertRequest, concatBytes(payloadParts)),
    encodeSection(SectionID.DocumentIDs, encodeByteVector(encodedIds)),
    encodeSection(SectionID.Documents, encodeByteVector(residuals)),
  ]);
  if (sections.byteLength + 128 > maxFrameSize) {
    throw new TreeDBConfigError("typed batch exceeds frame bounds");
  }
  return { sections, ids };
}

function encodeDenseSearchRequest(
  index: string,
  queryEmbedding: readonly number[],
  topK: number,
  efSearch: number,
  expectedGeneration: number,
  returnEmbedding: boolean,
  filter: NormalizedFilter | null,
): Uint8Array {
  const indexBytes = encodeUtf8(index);
  if (indexBytes.byteLength > MAX_DETERMINISTIC_NAME) {
    throw new TreeDBConfigError("index name exceeds 128 UTF-8 bytes");
  }
  const dims = queryEmbedding.length;
  if (dims === 0 || dims > 65536) {
    throw new TreeDBConfigError("queryEmbedding must have 1..65536 dimensions");
  }
  const packed = new Uint8Array(dims * 4);
  const view = new DataView(packed.buffer, packed.byteOffset, packed.byteLength);
  for (let i = 0; i < dims; i++) {
    const v = queryEmbedding[i];
    if (typeof v !== "number" || !Number.isFinite(v)) {
      throw new TreeDBConfigError(`queryEmbedding[${i}] must be a finite number`);
    }
    view.setFloat32(i * 4, v, true);
  }

  const leaves: Array<{ field: string; operator: string; value: unknown }> = [];
  const visit = (node: NormalizedFilter, depth: number) => {
    if (depth > 16) {
      throw new TreeDBConfigError("native filter depth exceeds 16");
    }
    if (node.operator === "AND") {
      for (const child of node.conditions) {
        visit(child, depth + 1);
      }
      return;
    }
    if (
      node.operator !== "==" &&
      node.operator !== ">" &&
      node.operator !== ">=" &&
      node.operator !== "<" &&
      node.operator !== "<="
    ) {
      throw new TreeDBConfigError(`unsupported native dense filter operator ${node.operator}`);
    }
    if (leaves.length >= 64) {
      throw new TreeDBConfigError("native dense filter exceeds 64 leaves");
    }
    leaves.push(node);
  };
  if (filter !== null) {
    visit(filter, 0);
  }

  const opCodeMap: Record<string, number> = {
    "==": 1,
    ">": 2,
    ">=": 3,
    "<": 4,
    "<=": 5,
  };

  const parts: Uint8Array[] = [
    encodeBytes(indexBytes),
    encodeUvarint(topK),
    encodeUvarint(efSearch),
    encodeUvarint(expectedGeneration),
    new Uint8Array([returnEmbedding ? 1 : 0]),
    encodeUvarint(dims),
    packed,
    encodeUvarint(leaves.length),
  ];

  for (const leaf of leaves) {
    const fieldBytes = encodeUtf8(leaf.field);
    if (fieldBytes.byteLength > MAX_DETERMINISTIC_NAME) {
      throw new TreeDBConfigError("native filter field exceeds 128 UTF-8 bytes");
    }
    parts.push(encodeBytes(fieldBytes), new Uint8Array([opCodeMap[leaf.operator]]));
    const val = leaf.value;
    if (typeof val === "string") {
      parts.push(new Uint8Array([1]), encodeString(val));
    } else if (typeof val === "boolean") {
      if (leaf.operator !== "==") {
        throw new TreeDBConfigError("native boolean filter only supports '=='");
      }
      parts.push(new Uint8Array([2, val ? 1 : 0]));
    } else if (typeof val === "bigint") {
      parts.push(new Uint8Array([3]), encodeZigZag(val));
    } else if (typeof val === "number" && Number.isFinite(val)) {
      if (Number.isInteger(val) && Number.isSafeInteger(val)) {
        parts.push(new Uint8Array([3]), encodeZigZag(val));
      } else {
        const f64 = new Uint8Array(9);
        f64[0] = 4;
        new DataView(f64.buffer).setFloat64(1, val, true);
        parts.push(f64);
      }
    } else {
      throw new TreeDBConfigError("unsupported native filter scalar value");
    }
  }
  return concatBytes(parts);
}

function encodeDenseQuantizedOptions(quantizedIndexName: string, rerankCandidates: number): Uint8Array {
  return concatBytes([
    encodeUvarint(1),
    encodeUvarint(1),
    encodeString(quantizedIndexName),
    encodeUvarint(rerankCandidates),
  ]);
}

function encodeDenseNormalizedOptions(
  mode: "exact" | "quantized_rerank",
  quantizedIndexName: string | undefined,
  rerankCandidates: number,
): Uint8Array {
  const modeCode = mode === "quantized_rerank" ? 2 : 1;
  const name = mode === "quantized_rerank" ? (quantizedIndexName ?? "") : "";
  if (mode === "quantized_rerank" && !name) {
    throw new TreeDBConfigError("normalized quantized_rerank requires quantizedIndexName");
  }
  return concatBytes([
    encodeUvarint(1),
    encodeUvarint(1),
    encodeUvarint(modeCode),
    encodeString(name),
    encodeUvarint(mode === "quantized_rerank" ? rerankCandidates : 0),
  ]);
}

export function decodeDenseWork(raw: Uint8Array): DenseSearchWork {
  const v = readExactUvarints(raw, 38, "SectionDenseSearchWork");
  const flags = Number(v[1]);
  const routeCode = Number(v[2]);
  if (flags > 255 || routeCode > 3 || v[24] > 1n || v[28] > 1n) {
    throw new TreeDBProtocolError("invalid SectionDenseSearchWork fields");
  }
  const bit = (n: number) => (flags & (1 << n)) !== 0;
  const routes = ["", "typed_empty", "typed_exact", "typed_hnsw"];
  const manifest = (start: number): DenseSearchManifest => ({
    generation: v[start],
    format: v[start + 1] === 1n ? "tcs1" : "",
    version: Number(v[start + 2]),
    checksum: v[start + 3],
  });

  return {
    version: Number(v[0]),
    completed: bit(0),
    graph: {
      available: bit(1),
      completed: bit(2),
      route: routes[routeCode],
      base_ann_scored: Number(v[3]),
      base_candidates: Number(v[4]),
      base_edges: Number(v[5]),
      delta_scored: Number(v[6]),
      exact_base_scored: Number(v[7]),
      base_shadowed: Number(v[8]),
      base_result_ids: Number(v[9]),
      filter: {
        attempted: bit(3),
        completed: bit(4),
        eligible_rows: Number(v[10]),
        source_ids: Number(v[11]),
        source_bytes: Number(v[12]),
        inspected_entries: Number(v[13]),
        mapping_work_charged: Number(v[14]),
        retained_bytes: Number(v[15]),
        scratch_id_bytes: Number(v[16]),
        scratch_rows: Number(v[17]),
        ordinal_growth_peak_bytes: Number(v[18]),
      },
      snapshot: {
        available: bit(5),
        schema_hash: v[19],
        schema_generation: v[20],
        base_coverage_lsn: v[21],
        current_coverage_lsn: v[22],
        base_manifest: manifest(23),
        current_manifest: manifest(27),
      },
    },
    output: {
      attempted: bit(6),
      completed: bit(7),
      requested: Number(v[31]),
      fetched: Number(v[32]),
      missing: Number(v[33]),
      output_bytes: Number(v[34]),
      retained_payload_fetches: Number(v[35]),
      json_reconstruction_rows: Number(v[36]),
      typed_column_rows: Number(v[37]),
    },
  };
}

export function decodeDenseScorePlane(raw: Uint8Array, wireVersion: 1 | 2): DenseScorePlaneProof {
  const uvarintCount = wireVersion === 2 ? 31 : 27;
  const v: bigint[] = new Array(uvarintCount);
  let offset = 0;
  for (let i = 0; i < uvarintCount; i++) {
    const dec = decodeUvarint(raw, offset);
    v[i] = dec.value;
    offset = dec.offset;
  }
  const flags = Number(v[1]);
  const reqMode = Number(v[2]);
  const effMode = Number(v[3]);
  const routeCode = Number(v[4]);
  if (
    Number(v[0]) !== wireVersion ||
    flags > 7 ||
    reqMode < 1 ||
    reqMode > 3 ||
    effMode < 1 ||
    effMode > 3 ||
    routeCode > 4 ||
    v[5] > 65535n
  ) {
    throw new TreeDBProtocolError("invalid SectionDenseSearchScorePlaneProof header");
  }
  const reasonDec = decodeString(raw, offset);
  offset = reasonDec.offset;
  const nameDec = decodeString(raw, offset);
  offset = nameDec.offset;
  const codecDec = decodeString(raw, offset);
  offset = codecDec.offset;

  const manifests: DenseSearchManifest[] = [];
  for (let m = 0; m < 2; m++) {
    const gen = decodeUvarint(raw, offset);
    offset = gen.offset;
    const fmt = decodeUvarint(raw, offset);
    offset = fmt.offset;
    const ver = decodeUvarint(raw, offset);
    offset = ver.offset;
    const csum = decodeUvarint(raw, offset);
    offset = csum.offset;
    if (fmt.value > 1n || ver.value > 65535n) {
      throw new TreeDBProtocolError("invalid score-plane manifest");
    }
    manifests.push({
      generation: gen.value,
      format: fmt.value === 1n ? "tcs1" : "",
      version: Number(ver.value),
      checksum: csum.value,
    });
  }
  if (offset !== raw.byteLength) {
    throw new TreeDBProtocolError("trailing bytes in SectionDenseSearchScorePlaneProof");
  }

  const modes = ["", "exact", "quantized_rerank", "quantized_only"];
  const routes = ["", "typed_empty", "typed_exact", "quantized_rerank", "typed_hnsw"];
  const proof: DenseScorePlaneProof = {
    version: 1,
    available: (flags & 1) !== 0,
    completed: (flags & 2) !== 0,
    requested_mode: modes[reqMode],
    effective_mode: modes[effMode],
    route: routes[routeCode],
    reason: reasonDec.value,
    quantized_index_name: nameDec.value,
    quantized_codec: codecDec.value,
    quantized_version: Number(v[5]),
    quantized_config_hash: v[6],
    requested_top_k: Number(v[7]),
    requested_ef_search: Number(v[8]),
    requested_rerank_candidates: Number(v[9]),
    normalized_candidate_width: Number(v[10]),
    raw_candidate_width: Number(v[11]),
    rerank_candidate_cap: Number(v[12]),
    raw_retained_candidates: Number(v[13]),
    live_shortlist_candidates: Number(v[14]),
    actual_rerank_candidates: Number(v[15]),
    quantized_score_calls: Number(v[16]),
    quantized_code_bytes_read: Number(v[17]),
    exact_base_rerank_score_calls: Number(v[18]),
    exact_suffix_score_calls: Number(v[19]),
    exact_small_filter_score_calls: Number(v[20]),
    exact_base_vector_bytes_read: Number(v[21]),
    exact_suffix_vector_bytes_read: Number(v[22]),
    snapshot: {
      available: (flags & 4) !== 0,
      schema_hash: v[23],
      schema_generation: v[24],
      base_manifest: manifests[0],
      current_manifest: manifests[1],
      base_coverage_lsn: v[25],
      current_coverage_lsn: v[26],
    },
  };
  if (wireVersion === 2) {
    proof.packed_score_batch_calls = Number(v[27]);
    proof.packed_score_candidates = Number(v[28]);
    proof.packed_vector_bytes_read = Number(v[29]);
    proof.forbidden_stable_score_calls = Number(v[30]);
  }
  return proof;
}

export function decodeDenseRouteIdentity(raw: Uint8Array): DenseSearchRouteIdentity {
  const v: bigint[] = new Array(28);
  let offset = 0;
  for (let i = 0; i < 28; i++) {
    const dec = decodeUvarint(raw, offset);
    v[i] = dec.value;
    offset = dec.offset;
  }
  const nameDec = decodeString(raw, offset);
  if (nameDec.offset !== raw.byteLength) {
    throw new TreeDBProtocolError("trailing bytes in SectionDenseSearchRouteIdentity");
  }
  const modes = ["", "exact", "quantized_rerank"];
  const routes = ["", "typed_empty", "typed_exact", "typed_hnsw"];
  const codecs = ["", "scalar_u8", "sq4"];
  const queryMode = Number(v[2]);
  const execRoute = Number(v[3]);
  const codecCode = Number(v[4]);
  const flags = Number(v[6]);
  if (
    v[0] !== 1n ||
    v[1] !== 1n ||
    queryMode < 1 ||
    queryMode > 2 ||
    execRoute < 1 ||
    execRoute > 3 ||
    codecCode > 2 ||
    flags > 7
  ) {
    throw new TreeDBProtocolError("invalid SectionDenseSearchRouteIdentity fields");
  }
  return {
    version: Number(v[0]),
    representation: "cosine_normalized_f32_v1",
    query_mode: modes[queryMode],
    execution_route: routes[execRoute],
    quantized_codec: codecs[codecCode],
    quantized_version: Number(v[5]),
    return_embedding: (flags & 1) !== 0,
    diagnostics: (flags & 2) !== 0,
    filter: (flags & 4) !== 0,
    schema_hash: v[7],
    schema_generation: v[8],
    base_manifest_generation: v[9],
    base_manifest_checksum: v[10],
    current_manifest_generation: v[11],
    current_manifest_checksum: v[12],
    current_coverage_lsn: v[13],
    top_k: Number(v[14]),
    ef_search: Number(v[15]),
    rerank_candidates: Number(v[16]),
    result_count: Number(v[17]),
    quantized_score_calls: Number(v[18]),
    quantized_code_bytes_read: Number(v[19]),
    fp32_score_calls: Number(v[20]),
    fp32_vector_bytes_read: Number(v[21]),
    packed_score_calls: Number(v[22]),
    packed_score_candidates: Number(v[23]),
    packed_vector_bytes_read: Number(v[24]),
    embedding_vector_reads: Number(v[25]),
    embedding_vector_bytes: Number(v[26]),
    embedding_output_bytes: Number(v[27]),
    quantized_index_name: nameDec.value,
  };
}

interface DecodeDenseResponseContext {
  topK: number;
  version: number;
  mode: "exact" | "quantized_rerank";
  diagnostics: boolean;
  indexInfo: IndexInfo;
  efSearch: number;
  quantizedIndexName?: string;
  rerankCandidates: number;
  filterRequested: boolean;
  returnEmbedding: boolean;
}

function decodeDenseSearchResponse(
  respBody: Uint8Array,
  ctx: DecodeDenseResponseContext,
): DenseVectorSearchResponse {
  const {
    topK,
    version,
    mode,
    diagnostics,
    indexInfo,
    efSearch,
    quantizedIndexName,
    rerankCandidates,
    filterRequested,
    returnEmbedding,
  } = ctx;

  const known = new Set<number>([
    SectionID.DocumentIDs,
    SectionID.Documents,
    SectionID.DenseSearchResponse,
  ]);
  const requiredCritical = new Set<number>();

  if (version === 2) {
    known.add(SectionID.DenseSearchWork);
    requiredCritical.add(SectionID.DenseSearchWork);
  } else if (version === 3) {
    known.add(SectionID.DenseSearchWork);
    known.add(SectionID.DenseSearchScorePlaneProof);
    requiredCritical.add(SectionID.DenseSearchWork);
    requiredCritical.add(SectionID.DenseSearchScorePlaneProof);
  } else if (version === 4) {
    known.add(SectionID.DenseSearchRouteIdentity);
    requiredCritical.add(SectionID.DenseSearchRouteIdentity);
    if (diagnostics) {
      known.add(SectionID.DenseSearchWork);
      requiredCritical.add(SectionID.DenseSearchWork);
      if (mode === "quantized_rerank") {
        known.add(SectionID.DenseSearchScorePlaneProof);
        requiredCritical.add(SectionID.DenseSearchScorePlaneProof);
      }
    }
  }

  const sections = decodeSectionMap(respBody, known, { requiredCritical });
  const idsPayload = sections.get(SectionID.DocumentIDs);
  const docsPayload = sections.get(SectionID.Documents);
  const meta = sections.get(SectionID.DenseSearchResponse);
  if (idsPayload === undefined || docsPayload === undefined || meta === undefined) {
    throw new TreeDBProtocolError("native dense search response missing required sections");
  }

  let work: DenseSearchWork | null = null;
  let scorePlane: DenseScorePlaneProof | null = null;
  let routeIdentity: DenseSearchRouteIdentity | null = null;

  const workRaw = sections.get(SectionID.DenseSearchWork);
  if (workRaw !== undefined) {
    work = decodeDenseWork(workRaw);
  }
  const spRaw = sections.get(SectionID.DenseSearchScorePlaneProof);
  if (spRaw !== undefined) {
    scorePlane = decodeDenseScorePlane(spRaw, version === 4 ? 2 : 1);
  }
  const riRaw = sections.get(SectionID.DenseSearchRouteIdentity);
  if (riRaw !== undefined) {
    routeIdentity = decodeDenseRouteIdentity(riRaw);
  }

  if (version === 2 && work === null) {
    throw new TreeDBProtocolError("native dense v2 missing SectionDenseSearchWork (134)");
  }
  if (version === 3 && (work === null || scorePlane === null)) {
    throw new TreeDBProtocolError("native dense v3 missing proof sections");
  }
  if (version === 4) {
    if (routeIdentity === null) {
      throw new TreeDBProtocolError("native dense v4 missing SectionDenseSearchRouteIdentity (138)");
    }
    if (diagnostics && work === null) {
      throw new TreeDBProtocolError("native dense v4 diagnostics missing SectionDenseSearchWork (134)");
    }
    if (diagnostics && mode === "quantized_rerank" && scorePlane === null) {
      throw new TreeDBProtocolError(
        "native dense v4 quantized diagnostics missing SectionDenseSearchScorePlaneProof (136)",
      );
    }
  }

  let candidates: number;
  let count: number;
  let scoresOffset: number;

  if (version === 4) {
    const schemaDec = decodeUvarint(meta, 0);
    const countDec = decodeUvarint(meta, schemaDec.offset);
    if (schemaDec.value !== 1n || countDec.value > BigInt(topK)) {
      throw new TreeDBProtocolError("invalid normalized dense search response header");
    }
    count = Number(countDec.value);
    candidates = count;
    scoresOffset = countDec.offset;
  } else {
    const expectedTag = version === 3 ? 3 : 2;
    if (meta.byteLength === 0 || meta[0] !== expectedTag) {
      throw new TreeDBProtocolError("native dense search response route tag mismatch");
    }
    const candDec = decodeUvarint(meta, 1);
    const exactFbDec = decodeUvarint(meta, candDec.offset);
    const scanFbDec = decodeUvarint(meta, exactFbDec.offset);
    const countDec = decodeUvarint(meta, scanFbDec.offset);
    if (
      exactFbDec.value !== 0n ||
      scanFbDec.value !== 0n ||
      countDec.value > BigInt(topK) ||
      candDec.value < countDec.value ||
      (version === 3 && candDec.value !== countDec.value)
    ) {
      throw new TreeDBProtocolError("native dense search response bounds or fallback mismatch");
    }
    candidates = Number(candDec.value);
    count = Number(countDec.value);
    scoresOffset = countDec.offset;
  }

  if (meta.byteLength - scoresOffset !== count * 8) {
    throw new TreeDBProtocolError("native dense search response score buffer length mismatch");
  }
  const scoreView = new DataView(meta.buffer, meta.byteOffset + scoresOffset, count * 8);
  const scores: number[] = new Array(count);
  for (let i = 0; i < count; i++) {
    const s = scoreView.getFloat64(i * 8, true);
    if (!Number.isFinite(s)) {
      throw new TreeDBProtocolError("native dense search response contains non-finite score");
    }
    scores[i] = s;
  }

  const rawIds = decodeByteVector(idsPayload, { expectedCount: count });
  const rawDocs = decodeByteVector(docsPayload, { expectedCount: count });
  let totalDocBytes = 0;
  const documents: Document[] = new Array(count);
  for (let i = 0; i < count; i++) {
    totalDocBytes += rawDocs[i].byteLength;
    let parsedJson: unknown;
    try {
      parsedJson = JSON.parse(decodeUtf8Strict(rawDocs[i]));
    } catch (cause) {
      throw new TreeDBProtocolError("invalid JSON in native dense search document", { cause });
    }
    const doc = parseDocument(parsedJson, `denseSearch[${i}]`);
    const expectedId = decodeUtf8Strict(rawIds[i]);
    if (doc.id !== expectedId) {
      throw new TreeDBProtocolError("native dense search document ID mismatch");
    }
    if (doc.embedding_f32_le_b64 !== undefined && doc.embedding_f32_le_b64 !== null) {
      throw new TreeDBProtocolError("native dense search document unexpectedly carries compact embedding");
    }
    if (returnEmbedding) {
      if (!Array.isArray(doc.embedding) || doc.embedding.length !== indexInfo.dimension) {
        throw new TreeDBProtocolError(
          `native dense search document missing ${indexInfo.dimension}-dim embedding when returnEmbedding=true`,
        );
      }
    } else if (doc.embedding !== undefined && doc.embedding !== null) {
      throw new TreeDBProtocolError(
        "native dense search document unexpectedly includes embedding when returnEmbedding=false",
      );
    }
    doc.score = scores[i];
    documents[i] = doc;
  }

  if ((version === 2 || version === 3) && work !== null) {
    if (
      !work.completed ||
      !work.graph.completed ||
      !work.output.completed ||
      work.output.requested !== count ||
      work.output.fetched !== count ||
      work.output.missing !== 0 ||
      work.output.output_bytes !== totalDocBytes
    ) {
      throw new TreeDBProtocolError("native dense work proof does not match documents");
    }
    if (version === 3 && scorePlane !== null) {
      if (
        !scorePlane.available ||
        !scorePlane.completed ||
        !scorePlane.snapshot.available ||
        scorePlane.requested_mode !== "quantized_rerank" ||
        scorePlane.effective_mode !== "quantized_rerank" ||
        scorePlane.quantized_index_name !== (quantizedIndexName ?? "") ||
        scorePlane.requested_top_k !== topK ||
        scorePlane.requested_ef_search !== efSearch ||
        scorePlane.requested_rerank_candidates !== rerankCandidates ||
        scorePlane.snapshot.schema_generation > BigInt(indexInfo.generation)
      ) {
        throw new TreeDBProtocolError(
          "native dense v3 score-plane proof does not match the request",
        );
      }
    }
  }

  if (version === 4 && routeIdentity !== null) {
    validateNormalizedRouteReceipt(routeIdentity, {
      mode,
      quantizedIndexName,
      topK,
      efSearch,
      rerankCandidates,
      resultCount: count,
      expectedGeneration: BigInt(indexInfo.generation),
      returnEmbedding,
      diagnostics,
      filterRequested,
    });
    if (diagnostics && work !== null) {
      if (
        !work.completed ||
        !work.graph.completed ||
        !work.graph.snapshot.available ||
        !work.output.completed ||
        work.graph.route !== routeIdentity.execution_route ||
        work.graph.filter.attempted !== routeIdentity.filter ||
        work.graph.snapshot.schema_hash !== routeIdentity.schema_hash ||
        work.graph.snapshot.schema_generation !== routeIdentity.schema_generation ||
        work.graph.snapshot.base_manifest.generation !== routeIdentity.base_manifest_generation ||
        work.graph.snapshot.base_manifest.checksum !== routeIdentity.base_manifest_checksum ||
        work.graph.snapshot.current_manifest.generation !== routeIdentity.current_manifest_generation ||
        work.graph.snapshot.current_manifest.checksum !== routeIdentity.current_manifest_checksum ||
        work.graph.snapshot.current_coverage_lsn !== routeIdentity.current_coverage_lsn ||
        work.output.requested !== count ||
        work.output.fetched !== count ||
        work.output.missing !== 0 ||
        work.output.output_bytes !== totalDocBytes
      ) {
        throw new TreeDBProtocolError(
          "native dense v4 work diagnostics do not match route receipt or documents",
        );
      }
      if (mode === "quantized_rerank" && scorePlane !== null) {
        if (
          !scorePlane.available ||
          !scorePlane.completed ||
          !scorePlane.snapshot.available ||
          scorePlane.requested_mode !== "quantized_rerank" ||
          scorePlane.effective_mode !== "quantized_rerank" ||
          scorePlane.quantized_index_name !== (quantizedIndexName ?? "") ||
          scorePlane.requested_top_k !== topK ||
          scorePlane.requested_ef_search !== efSearch ||
          scorePlane.requested_rerank_candidates !== rerankCandidates ||
          scorePlane.snapshot.schema_hash !== routeIdentity.schema_hash ||
          scorePlane.snapshot.schema_generation !== routeIdentity.schema_generation ||
          scorePlane.snapshot.current_coverage_lsn !== routeIdentity.current_coverage_lsn
        ) {
          throw new TreeDBProtocolError(
            "native dense v4 score-plane proof does not match route receipt or request",
          );
        }
      }
    }
  }

  return {
    index: indexInfo,
    documents,
    metric: indexInfo.metric,
    exact: false,
    candidates,
    route: "ann",
    native_command_version: version,
    dense_work: work,
    score_plane: scorePlane,
    route_identity: routeIdentity,
  };
}

function validateNormalizedRouteReceipt(
  identity: DenseSearchRouteIdentity,
  expected: {
    mode: "exact" | "quantized_rerank";
    quantizedIndexName?: string;
    topK: number;
    efSearch: number;
    rerankCandidates: number;
    resultCount: number;
    expectedGeneration: bigint;
    returnEmbedding: boolean;
    diagnostics: boolean;
    filterRequested: boolean;
  },
): void {
  if (
    identity.version !== 1 ||
    identity.representation !== "cosine_normalized_f32_v1" ||
    identity.query_mode !== expected.mode ||
    identity.return_embedding !== expected.returnEmbedding ||
    identity.diagnostics !== expected.diagnostics ||
    identity.filter !== expected.filterRequested ||
    identity.top_k !== expected.topK ||
    identity.ef_search !== expected.efSearch ||
    identity.rerank_candidates !== expected.rerankCandidates ||
    identity.result_count !== expected.resultCount ||
    identity.schema_generation === 0n ||
    identity.schema_generation > expected.expectedGeneration ||
    (identity.execution_route === "typed_empty" && expected.resultCount !== 0) ||
    (expected.mode === "quantized_rerank" &&
      identity.quantized_index_name !== (expected.quantizedIndexName ?? ""))
  ) {
    throw new TreeDBProtocolError("normalized dense route identity does not match the request");
  }
}
