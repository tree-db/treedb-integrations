import assert from "node:assert/strict";
import http from "node:http";
import net from "node:net";
import { describe, it } from "node:test";

import {
  BINARY_VECTOR_SEARCH_F32LE_CONTENT_TYPE,
  CommitAmbiguousError,
  ConflictError,
  FRAME_FLAG_COMPRESSED,
  FrameType,
  IndexNotFoundError,
  InvalidFilterError,
  InvalidRequestError,
  NativeConnection,
  RecoveryRequiredError,
  SECTION_FLAG_CRITICAL,
  SectionID,
  TreeDBClient,
  TreeDBConfigError,
  TreeDBProtocolError,
  TreeDBServiceError,
  TreeDBTimeoutError,
  TreeDBTransportError,
  concatBytes,
  decodeByteVector,
  decodeDenseRouteIdentity,
  decodeDenseScorePlane,
  decodeDenseWork,
  decodeHeader,
  decodeSections,
  decodeStringMap,
  encodeByteVector,
  encodeFrame,
  encodeSection,
  encodeString,
  encodeStringMap,
  encodeUtf8,
  encodeUvarint,
  normalizeFilter,
  parseNumericAddress,
  serviceErrorFromCode,
} from "../src/index.js";

function sampleIndexInfo(name = "idx", extra: Record<string, unknown> = {}) {
  return {
    name,
    dimension: 4,
    metric: "cosine",
    generation: 1,
    contract_version: "v1alpha2",
    embedding_field: "embedding",
    vector_index_name: "embedding",
    vector_strategy: "column_graph",
    document_type: "haystack",
    capabilities: {
      dense_vector_search: true,
      exact_dense_scoring: true,
      metadata_filters: true,
      keyword_search: true,
      hybrid_search: true,
    },
    ...extra,
  };
}

async function startMockHttpServer(
  handler: (
    req: http.IncomingMessage,
    body: Buffer,
    res: http.ServerResponse,
  ) => void | Promise<void>,
): Promise<{ url: string; close: () => Promise<void> }> {
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      void handler(req, Buffer.concat(chunks), res);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const addr = server.address() as net.AddressInfo;
  return {
    url: `http://127.0.0.1:${addr.port}`,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}

describe("filter normalization", () => {
  it("normalizes aliases and nested boolean trees", () => {
    const normalized = normalizeFilter({
      operator: "and",
      conditions: [
        { field: "meta.tag", operator: "$eq", value: "alpha" },
        { field: "meta.score", operator: "gte", value: 10 },
        {
          operator: "not",
          conditions: [{ field: "meta.group", operator: "not_in", value: ["x", "y"] }],
        },
      ],
    });
    assert.deepEqual(normalized, {
      operator: "AND",
      conditions: [
        { field: "meta.tag", operator: "==", value: "alpha" },
        { field: "meta.score", operator: ">=", value: 10 },
        {
          operator: "NOT",
          conditions: [{ field: "meta.group", operator: "not in", value: ["x", "y"] }],
        },
      ],
    });
  });

  it("rejects unsupported operators, embedding filters, and malformed nodes", () => {
    assert.throws(
      () => normalizeFilter({ field: "embedding", operator: "==", value: [1, 2] }),
      InvalidFilterError,
    );
    assert.throws(
      () => normalizeFilter({ operator: "AND", conditions: [] }),
      InvalidFilterError,
    );
    assert.throws(
      () =>
        normalizeFilter({
          operator: "NOT",
          conditions: [
            { field: "meta.a", operator: "==", value: 1 },
            { field: "meta.b", operator: "==", value: 2 },
          ],
        }),
      InvalidFilterError,
    );
    assert.throws(
      () => normalizeFilter({ field: "meta.a", operator: "in", value: "not-an-array" }),
      InvalidFilterError,
    );
    assert.throws(
      () => normalizeFilter({ field: "meta.a", operator: "regex", value: ".*" }),
      InvalidFilterError,
    );
    assert.throws(
      () => normalizeFilter({ field: "meta.a", operator: "constructor", value: "x" }),
      InvalidFilterError,
    );
    assert.throws(
      () => normalizeFilter({ field: "meta.a", operator: "__proto__", value: "x" }),
      InvalidFilterError,
    );
    assert.throws(
      () => normalizeFilter({ field: "meta.n", operator: "==", value: Number.NaN }),
      InvalidFilterError,
    );
    assert.throws(
      () => normalizeFilter({ field: "meta.n", operator: ">", value: Number.POSITIVE_INFINITY }),
      InvalidFilterError,
    );
    assert.throws(
      () =>
        normalizeFilter({
          field: "meta.n",
          operator: "in",
          value: [1, Number.NEGATIVE_INFINITY],
        }),
      InvalidFilterError,
    );
  });
});

describe("TreeDBClient HTTP routes and error mapping", () => {
  it("does not expose a non-existent deleteIndex route", () => {
    const client = new TreeDBClient({ baseUrl: "http://127.0.0.1:9" });
    assert.equal("deleteIndex" in client, false);
    client.close();
  });

  it("routes JSON CRUD/search and f32le binary vector-index search accurately", async () => {
    const observed: Array<{
      method: string;
      url: string;
      contentType?: string;
      body: Buffer;
    }> = [];

    const mock = await startMockHttpServer((req, body, res) => {
      observed.push({
        method: req.method ?? "",
        url: req.url ?? "",
        contentType: req.headers["content-type"],
        body,
      });

      res.setHeader("Content-Type", "application/json");
      if (req.url === "/v1/health") {
        res.end(JSON.stringify({ ok: true, contract_version: "v1alpha2" }));
        return;
      }
      if (req.url === "/v1/indexes" && req.method === "POST") {
        res.end(JSON.stringify({ index: sampleIndexInfo("my/idx") }));
        return;
      }
      if (req.url === "/v1/indexes/my%2Fidx" && req.method === "GET") {
        res.end(JSON.stringify({ index: sampleIndexInfo("my/idx") }));
        return;
      }
      if (req.url?.startsWith("/v1/indexes/my%2Fidx/search/vector-index:binary?")) {
        res.end(
          JSON.stringify({
            index: sampleIndexInfo("my/idx"),
            results: [{ id: "doc-1", ordinal: 0, score: 0.99 }],
            metric: "cosine",
            vector_index_name: "embedding",
            query_mode: "exact",
            no_documents: true,
          }),
        );
        return;
      }
      if (req.url === "/v1/indexes/my%2Fidx/documents/filter") {
        res.end(
          JSON.stringify({
            index: sampleIndexInfo("my/idx"),
            documents: [{ id: "doc-1", content: "hello", meta: { tag: "a" } }],
            matched_count: 1,
          }),
        );
        return;
      }
      res.statusCode = 404;
      res.end(JSON.stringify({ error: { code: "index_not_found", message: "missing" } }));
    });

    try {
      const client = new TreeDBClient({ baseUrl: mock.url });
      const health = await client.health();
      assert.equal(health.ok, true);

      const created = await client.createIndex("my/idx", 4, { metric: "cosine" });
      assert.equal(created.name, "my/idx");

      const info = await client.getIndexInfo("my/idx");
      assert.equal(info.dimension, 4);

      const filtered = await client.filterDocuments("my/idx", {
        filter: { field: "meta.tag", operator: "eq", value: "a" },
        limit: 5,
      });
      assert.equal(filtered.matched_count, 1);

      const binRes = await client.searchVectorIndex("my/idx", [1, -2.5, 0.25, 4], 3, {
        queryEmbeddingEncoding: "f32_le",
        efSearch: 32,
        expectedGeneration: 1,
      });
      assert.ok("results" in binRes);
      assert.equal(binRes.results[0].id, "doc-1");

      const binReq = observed[observed.length - 1];
      assert.equal(binReq.contentType, BINARY_VECTOR_SEARCH_F32LE_CONTENT_TYPE);
      assert.ok(binReq.url.includes("top_k=3"));
      assert.ok(binReq.url.includes("ef_search=32"));
      assert.ok(binReq.url.includes("expected_generation=1"));
      assert.equal(binReq.body.byteLength, 16);
      const view = new DataView(binReq.body.buffer, binReq.body.byteOffset, binReq.body.byteLength);
      assert.equal(view.getFloat32(0, true), 1);
      assert.equal(view.getFloat32(4, true), -2.5);
      assert.equal(view.getFloat32(8, true), 0.25);
      assert.equal(view.getFloat32(12, true), 4);

      client.close();
    } finally {
      await mock.close();
    }
  });

  it("maps HTTP service errors, malformed JSON, and timeouts to typed errors", async () => {
    const mock = await startMockHttpServer((req, _body, res) => {
      if (req.url === "/v1/indexes/missing") {
        res.statusCode = 404;
        res.end(JSON.stringify({ error: { code: "index_not_found", message: "no such index" } }));
        return;
      }
      if (req.url === "/v1/indexes/conflict") {
        res.statusCode = 409;
        res.end(JSON.stringify({ error: { code: "conflict", message: "schema mismatch" } }));
        return;
      }
      if (req.url === "/v1/indexes/ambiguous") {
        res.statusCode = 500;
        res.end(JSON.stringify({ error: { code: "commit_ambiguous", message: "ambiguous" } }));
        return;
      }
      if (req.url === "/v1/indexes/recovery") {
        res.statusCode = 503;
        res.end(JSON.stringify({ error: { code: "recovery_required", message: "recover" } }));
        return;
      }
      if (req.url === "/v1/indexes/badjson") {
        res.statusCode = 200;
        res.end("not-json");
        return;
      }
      if (req.url === "/v1/indexes/slow") {
        setTimeout(() => {
          res.end(JSON.stringify({ index: sampleIndexInfo("slow") }));
        }, 400);
        return;
      }
    });

    try {
      const client = new TreeDBClient({ baseUrl: mock.url, timeoutMs: 120 });
      await assert.rejects(() => client.getIndexInfo("missing"), IndexNotFoundError);
      await assert.rejects(() => client.getIndexInfo("conflict"), ConflictError);
      await assert.rejects(() => client.getIndexInfo("ambiguous"), CommitAmbiguousError);
      await assert.rejects(() => client.getIndexInfo("recovery"), RecoveryRequiredError);
      await assert.rejects(() => client.getIndexInfo("badjson"), TreeDBProtocolError);
      await assert.rejects(() => client.getIndexInfo("slow"), TreeDBTimeoutError);
      client.close();
    } finally {
      await mock.close();
    }
  });
});

describe("NativeConnection TCP framing, split-packet reassembly, and timeout recovery", () => {
  it("validates numeric IPv4 and [IPv6]:port addresses strictly", () => {
    assert.deepEqual(parseNumericAddress("127.0.0.1:7337"), {
      host: "127.0.0.1",
      port: 7337,
      family: 4,
    });
    assert.deepEqual(parseNumericAddress("[::1]:7337"), {
      host: "::1",
      port: 7337,
      family: 6,
    });
    assert.throws(() => parseNumericAddress("localhost:7337"), TreeDBConfigError);
    assert.throws(() => parseNumericAddress("[fe80::1%eth0]:7337"), TreeDBConfigError);
    assert.throws(() => parseNumericAddress("127.0.0.1:0"), TreeDBConfigError);
    assert.throws(() => parseNumericAddress("127.0.0.1:70000"), TreeDBConfigError);
  });

  it("reassembles split TCP chunks for HELLO_OK and GetMany responses", async () => {
    const server = net.createServer((socket) => {
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          const body = buf.subarray(40, frameLen);
          buf = buf.subarray(frameLen);

          let reply: Uint8Array;
          if (hdr.frameType === FrameType.HELLO) {
            const caps = encodeStringMap({
              protocol: "treedb-native-wire",
              max_frame_size: String(16 * 1024 * 1024),
              get_many_versions: "1,2",
            });
            reply = encodeFrame(
              FrameType.HELLO_OK,
              encodeSection(SectionID.CapabilitySet, caps),
              { requestId: hdr.requestId },
            );
          } else if (hdr.frameType === FrameType.REQUEST) {
            const secs = decodeSections(body);
            const idsSec = secs.find((s) => s.id === BigInt(SectionID.DocumentIDs));
            assert.ok(idsSec);
            const ids = decodeByteVector(idsSec.payload).map((b) => Buffer.from(b).toString("utf8"));
            assert.deepEqual(ids, ["doc-1", "doc-2"]);
            const respBody = concatBytes([
              encodeSection(SectionID.PresenceBitmap, new Uint8Array([0x01])),
              encodeSection(
                SectionID.Documents,
                encodeByteVector([
                  encodeUtf8(JSON.stringify({ id: "doc-1", content: "fragmented" })),
                  new Uint8Array(0),
                ]),
              ),
            ]);
            reply = encodeFrame(FrameType.RESPONSE, respBody, { requestId: hdr.requestId });
          } else {
            reply = encodeFrame(FrameType.PONG, new Uint8Array(0), { requestId: hdr.requestId });
          }

          // Deliberately drip the response in 3-byte chunks to verify streaming reassembly.
          let offset = 0;
          const drip = () => {
            if (socket.destroyed || offset >= reply.byteLength) return;
            const end = Math.min(reply.byteLength, offset + 3);
            socket.write(reply.subarray(offset, end));
            offset = end;
            if (offset < reply.byteLength) {
              setTimeout(drip, 1);
            }
          };
          drip();
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as net.AddressInfo;

    const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 5000 });
    try {
      const docs = await conn.getMany("docs", ["doc-1", "doc-2"]);
      assert.equal(docs.length, 2);
      assert.equal(docs[0]?.id, "doc-1");
      assert.equal(docs[0]?.content, "fragmented");
      assert.equal(docs[1], null);
    } finally {
      conn.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("destroys socket on timeout and cleanly reconnects on the next request", async () => {
    let connectionCount = 0;
    const server = net.createServer((socket) => {
      connectionCount += 1;
      const connId = connectionCount;
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          buf = buf.subarray(frameLen);

          if (hdr.frameType === FrameType.HELLO) {
            const caps = encodeStringMap({
              protocol: "treedb-native-wire",
              max_frame_size: String(16 * 1024 * 1024),
            });
            socket.write(
              encodeFrame(FrameType.HELLO_OK, encodeSection(SectionID.CapabilitySet, caps), {
                requestId: hdr.requestId,
              }),
            );
          } else if (hdr.frameType === FrameType.PING) {
            if (connId === 1) {
              // Write half a header and stall forever to trigger timeout + socket destroy.
              socket.write(Buffer.from("TDB1\x28\x00", "binary"));
            } else {
              socket.write(
                encodeFrame(FrameType.PONG, new Uint8Array(0), { requestId: hdr.requestId }),
              );
            }
          }
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as net.AddressInfo;

    const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 150 });
    try {
      await assert.rejects(() => conn.ping(), TreeDBTimeoutError);

      // Next request must dial a brand new TCP socket and succeed without partial-frame desync.
      await conn.ping();
      assert.equal(connectionCount, 2);
    } finally {
      conn.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("aborts in-flight TCP dial and pending reads immediately when close() is called", async () => {
    let serverReceivedBytesAfterClose = 0;
    let helloAttempts = 0;
    const sockets: net.Socket[] = [];
    const server = net.createServer((socket) => {
      sockets.push(socket);
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          buf = buf.subarray(frameLen);
          if (hdr.frameType === FrameType.HELLO) {
            helloAttempts += 1;
            // Deliberately stall HELLO_OK so close() hits an active read as well.
          } else {
            serverReceivedBytesAfterClose += frameLen;
          }
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as net.AddressInfo;

    try {
      // Case 1: close() called while TCP dial is in flight (before connect completes).
      const conn1 = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 5000 });
      const dialPromise = conn1.connect();
      await Promise.resolve();
      await Promise.resolve();
      conn1.close();
      await assert.rejects(() => dialPromise, TreeDBTransportError);

      // Case 2: close() called while waiting on a stalled HELLO_OK read rejects immediately
      // with TreeDBTransportError instead of hanging until timeoutMs (5000ms).
      const conn2 = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 5000 });
      const startMs = Date.now();
      const pingPromise = conn2.ping();
      setTimeout(() => conn2.close(), 30);
      await assert.rejects(() => pingPromise, TreeDBTransportError);
      assert.ok(Date.now() - startMs < 2000, "close() should abort pending read immediately");
      assert.equal(serverReceivedBytesAfterClose, 0);
      assert.ok(helloAttempts <= 2);
    } finally {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("discards socket when HELLO receives an ERROR frame so subsequent calls re-handshake", async () => {
    let connCount = 0;
    let helloCount = 0;
    const server = net.createServer((socket) => {
      connCount += 1;
      const cid = connCount;
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          buf = buf.subarray(frameLen);

          if (hdr.frameType === FrameType.HELLO) {
            helloCount += 1;
            if (cid === 1) {
              // Return a well-framed application ERROR (code 6, retryable=0) on HELLO.
              const errPayload = concatBytes([
                encodeUvarint(6),
                new Uint8Array([0]),
                encodeString("hello rejected"),
              ]);
              socket.write(
                encodeFrame(FrameType.ERROR, encodeSection(SectionID.Error, errPayload), {
                  requestId: hdr.requestId,
                }),
              );
            } else {
              const caps = encodeStringMap({
                protocol: "treedb-native-wire",
                max_frame_size: String(16 * 1024 * 1024),
              });
              socket.write(
                encodeFrame(FrameType.HELLO_OK, encodeSection(SectionID.CapabilitySet, caps), {
                  requestId: hdr.requestId,
                }),
              );
            }
          } else if (hdr.frameType === FrameType.PING) {
            socket.write(
              encodeFrame(FrameType.PONG, new Uint8Array(0), { requestId: hdr.requestId }),
            );
          }
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as net.AddressInfo;

    const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 2000 });
    try {
      await assert.rejects(() => conn.ping(), TreeDBProtocolError);
      // Next call MUST dial a new socket and send a fresh HELLO before PING.
      await conn.ping();
      assert.equal(connCount, 2);
      assert.equal(helloCount, 2);
    } finally {
      conn.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("preserves leading U+FEFF in native GetMany document IDs", async () => {
    const bomId = "\ufeffdoc-bom";
    const server = net.createServer((socket) => {
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          buf = buf.subarray(frameLen);

          if (hdr.frameType === FrameType.HELLO) {
            const caps = encodeStringMap({
              protocol: "treedb-native-wire",
              max_frame_size: String(16 * 1024 * 1024),
              get_many_versions: "1",
            });
            socket.write(
              encodeFrame(FrameType.HELLO_OK, encodeSection(SectionID.CapabilitySet, caps), {
                requestId: hdr.requestId,
              }),
            );
          } else if (hdr.frameType === FrameType.REQUEST) {
            const respBody = concatBytes([
              encodeSection(SectionID.PresenceBitmap, new Uint8Array([0x01])),
              encodeSection(
                SectionID.Documents,
                encodeByteVector([encodeUtf8(JSON.stringify({ id: bomId, content: "bom" }))]),
              ),
            ]);
            socket.write(encodeFrame(FrameType.RESPONSE, respBody, { requestId: hdr.requestId }));
          }
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as net.AddressInfo;

    const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 2000 });
    try {
      const docs = await conn.getMany("docs", [bomId]);
      assert.equal(docs.length, 1);
      assert.equal(docs[0]?.id, bomId);
    } finally {
      conn.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("preserves uint64 identity fields (9007199254740993n and MAX_UINT64) losslessly on native and HTTP paths", async () => {
    const idOddAboveSafe = 9007199254740993n; // 2^53 + 1 (Number() would round to 9007199254740992)
    const idMaxUint64 = 0xffffffffffffffffn; // 18446744073709551615n

    // 1. Direct wire decode of SectionDenseSearchWork (134)
    const workVals: bigint[] = new Array(38).fill(0n);
    workVals[0] = 1n; // version
    workVals[1] = 0xffn; // all flags set
    workVals[2] = 3n; // typed_hnsw
    workVals[19] = idOddAboveSafe; // schema_hash
    workVals[20] = 1n; // schema_generation
    workVals[21] = idOddAboveSafe; // base_coverage_lsn
    workVals[22] = idMaxUint64; // current_coverage_lsn
    workVals[23] = idOddAboveSafe; // base_manifest.generation
    workVals[24] = 1n; // format = tcs1
    workVals[25] = 1n; // version
    workVals[26] = idMaxUint64; // base_manifest.checksum
    workVals[27] = idMaxUint64; // current_manifest.generation
    workVals[28] = 1n; // format = tcs1
    workVals[29] = 1n; // version
    workVals[30] = idOddAboveSafe; // current_manifest.checksum
    const workRaw = concatBytes(workVals.map((v) => encodeUvarint(v)));
    const decodedWork = decodeDenseWork(workRaw);
    assert.equal(decodedWork.graph.snapshot.schema_hash, idOddAboveSafe);
    assert.equal(decodedWork.graph.snapshot.base_coverage_lsn, idOddAboveSafe);
    assert.equal(decodedWork.graph.snapshot.current_coverage_lsn, idMaxUint64);
    assert.equal(decodedWork.graph.snapshot.base_manifest.generation, idOddAboveSafe);
    assert.equal(decodedWork.graph.snapshot.base_manifest.checksum, idMaxUint64);
    assert.equal(decodedWork.graph.snapshot.current_manifest.generation, idMaxUint64);
    assert.equal(decodedWork.graph.snapshot.current_manifest.checksum, idOddAboveSafe);

    // 2. Direct wire decode of SectionDenseSearchScorePlaneProof (136, wire v1)
    const spVals: bigint[] = new Array(27).fill(0n);
    spVals[0] = 1n; // wire_version=1
    spVals[1] = 7n; // available|completed|snapshot_available
    spVals[2] = 2n; // requested_mode=quantized_rerank
    spVals[3] = 2n; // effective_mode=quantized_rerank
    spVals[4] = 3n; // route=quantized_rerank
    spVals[5] = 1n; // quantized_version
    spVals[6] = idMaxUint64; // quantized_config_hash
    spVals[23] = idOddAboveSafe; // schema_hash
    spVals[24] = 1n; // schema_generation
    spVals[25] = idOddAboveSafe; // base_coverage_lsn
    spVals[26] = idMaxUint64; // current_coverage_lsn
    const spRaw = concatBytes([
      ...spVals.map((v) => encodeUvarint(v)),
      encodeString(""),
      encodeString("q_idx"),
      encodeString("scalar_u8"),
      encodeUvarint(idOddAboveSafe),
      encodeUvarint(1n),
      encodeUvarint(1n),
      encodeUvarint(idMaxUint64),
      encodeUvarint(idMaxUint64),
      encodeUvarint(1n),
      encodeUvarint(1n),
      encodeUvarint(idOddAboveSafe),
    ]);
    const decodedSp = decodeDenseScorePlane(spRaw, 1);
    assert.equal(decodedSp.quantized_config_hash, idMaxUint64);
    assert.equal(decodedSp.snapshot.schema_hash, idOddAboveSafe);
    assert.equal(decodedSp.snapshot.current_coverage_lsn, idMaxUint64);
    assert.equal(decodedSp.snapshot.base_manifest.checksum, idMaxUint64);
    assert.equal(decodedSp.snapshot.current_manifest.checksum, idOddAboveSafe);

    // 3. Direct wire decode + mock TCP v4 round-trip of SectionDenseSearchRouteIdentity (138)
    const riVals: bigint[] = new Array(28).fill(0n);
    riVals[0] = 1n; // version
    riVals[1] = 1n; // representation = cosine_normalized_f32_v1
    riVals[2] = 1n; // query_mode = exact
    riVals[3] = 3n; // execution_route = typed_hnsw
    riVals[6] = 0n; // flags (return_embedding=false, diagnostics=false, filter=false)
    riVals[7] = idOddAboveSafe; // schema_hash
    riVals[8] = 1n; // schema_generation
    riVals[9] = idOddAboveSafe; // base_manifest_generation
    riVals[10] = idMaxUint64; // base_manifest_checksum
    riVals[11] = idMaxUint64; // current_manifest_generation
    riVals[12] = idOddAboveSafe; // current_manifest_checksum
    riVals[13] = idMaxUint64; // current_coverage_lsn
    riVals[14] = 1n; // top_k
    riVals[15] = 16n; // ef_search
    riVals[16] = 0n; // rerank_candidates
    riVals[17] = 1n; // result_count
    const riRaw = concatBytes([...riVals.map((v) => encodeUvarint(v)), encodeString("")]);
    const decodedRi = decodeDenseRouteIdentity(riRaw);
    assert.equal(decodedRi.schema_hash, idOddAboveSafe);
    assert.equal(decodedRi.base_manifest_generation, idOddAboveSafe);
    assert.equal(decodedRi.base_manifest_checksum, idMaxUint64);
    assert.equal(decodedRi.current_manifest_generation, idMaxUint64);
    assert.equal(decodedRi.current_manifest_checksum, idOddAboveSafe);
    assert.equal(decodedRi.current_coverage_lsn, idMaxUint64);

    // 4. Mock TCP native denseVectorSearch v4 + returnEmbedding projection check
    const docJsonBytes = encodeUtf8(JSON.stringify({ id: "doc-1", content: "ok" }));
    const scoreBuf = new Uint8Array(8);
    new DataView(scoreBuf.buffer).setFloat64(0, 0.99, true);
    const tcpServer = net.createServer((socket) => {
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          buf = buf.subarray(frameLen);
          if (hdr.frameType === FrameType.HELLO) {
            const caps = encodeStringMap({
              protocol: "treedb-native-wire",
              max_frame_size: String(16 * 1024 * 1024),
              dense_vector_search_versions: "2,3,4",
            });
            socket.write(
              encodeFrame(FrameType.HELLO_OK, encodeSection(SectionID.CapabilitySet, caps), {
                requestId: hdr.requestId,
              }),
            );
          } else if (hdr.frameType === FrameType.REQUEST) {
            const respBody = concatBytes([
              encodeSection(SectionID.DocumentIDs, encodeByteVector([encodeUtf8("doc-1")])),
              encodeSection(SectionID.Documents, encodeByteVector([docJsonBytes])),
              encodeSection(
                SectionID.DenseSearchResponse,
                concatBytes([encodeUvarint(1n), encodeUvarint(1n), scoreBuf]),
              ),
              encodeSection(SectionID.DenseSearchRouteIdentity, riRaw, SECTION_FLAG_CRITICAL),
            ]);
            socket.write(encodeFrame(FrameType.RESPONSE, respBody, { requestId: hdr.requestId }));
          }
        }
      });
    });
    await new Promise<void>((resolve) => tcpServer.listen(0, "127.0.0.1", resolve));
    const tcpAddr = tcpServer.address() as net.AddressInfo;

    const normalizedIndexInfo = sampleIndexInfo("norm_idx", {
      typed_input: true,
      vector_representation: "cosine_normalized_f32_v1",
      vector_ef_search: 16,
    });

    const conn = new NativeConnection(`127.0.0.1:${tcpAddr.port}`, { timeoutMs: 2000 });
    try {
      const res = await conn.denseVectorSearch("norm_idx", [1, 0, 0, 0], 1, normalizedIndexInfo, {
        efSearch: 16,
      });
      assert.equal(res.route_identity?.schema_hash, idOddAboveSafe);
      assert.equal(res.route_identity?.current_coverage_lsn, idMaxUint64);
      assert.equal(res.route_identity?.base_manifest_checksum, idMaxUint64);
      assert.equal(res.route_identity?.current_manifest_checksum, idOddAboveSafe);

      // Requesting returnEmbedding=true against a server returning no embedding must fail closed.
      await assert.rejects(
        () =>
          conn.denseVectorSearch("norm_idx", [1, 0, 0, 0], 1, normalizedIndexInfo, {
            efSearch: 16,
            returnEmbedding: true,
          }),
        TreeDBProtocolError,
      );

      // Exact mode rejects quantized options up front so request options and receipt stay consistent.
      await assert.rejects(
        () =>
          conn.denseVectorSearch("norm_idx", [1, 0, 0, 0], 1, normalizedIndexInfo, {
            efSearch: 16,
            queryMode: "exact",
            quantizedRerankCandidates: 16,
          }),
        TreeDBConfigError,
      );
    } finally {
      conn.close();
      await new Promise<void>((resolve) => tcpServer.close(() => resolve()));
    }

    // 5. HTTP JSON path preserves uint64 identity fields losslessly as bigint and sends normalized fields
    let capturedHttpVectorBody: Record<string, unknown> | null = null;
    let capturedHttpUpsertBody: Record<string, unknown> | null = null;
    const httpMock = await startMockHttpServer((req, body, res) => {
      res.setHeader("Content-Type", "application/json");
      if (req.url === "/v1/indexes/norm_idx/search/vector") {
        capturedHttpVectorBody = JSON.parse(body.toString("utf8")) as Record<string, unknown>;
        res.end(
          `{"index":${JSON.stringify(normalizedIndexInfo)},"documents":[{"id":"doc-1","content":"literal \\"schema_hash\\":9007199254740993 stays string","score":0.99}],"metric":"cosine","exact":false,"candidates":1,"route":"ann","route_identity":{"version":1,"representation":"cosine_normalized_f32_v1","query_mode":"exact","execution_route":"typed_hnsw","quantized_codec":"","quantized_index_name":"","quantized_version":0,"return_embedding":false,"diagnostics":false,"filter":false,"schema_hash":9007199254740993,"schema_generation":1,"base_manifest_generation":9007199254740993,"base_manifest_checksum":18446744073709551615,"current_manifest_generation":18446744073709551615,"current_manifest_checksum":9007199254740993,"current_coverage_lsn":18446744073709551615,"top_k":1,"ef_search":16,"rerank_candidates":0,"result_count":1,"quantized_score_calls":0,"quantized_code_bytes_read":0,"fp32_score_calls":1,"fp32_vector_bytes_read":16,"packed_score_calls":0,"packed_score_candidates":0,"packed_vector_bytes_read":0,"embedding_vector_reads":0,"embedding_vector_bytes":0,"embedding_output_bytes":0}}`,
        );
        return;
      }
      if (req.url === "/v1/indexes/norm_idx/documents/upsert") {
        capturedHttpUpsertBody = JSON.parse(body.toString("utf8")) as Record<string, unknown>;
        res.end(
          JSON.stringify({
            index: normalizedIndexInfo,
            upserted: 1,
            inserted: 1,
            updated: 0,
            ids: ["doc-1"],
          }),
        );
        return;
      }
      res.statusCode = 404;
      res.end(JSON.stringify({ error: { code: "index_not_found", message: "missing" } }));
    });

    try {
      const httpClient = new TreeDBClient({ baseUrl: httpMock.url, timeoutMs: 2000 });
      const httpRes = await httpClient.queryByEmbedding("norm_idx", [1, 0, 0, 0], 1, {
        indexInfo: normalizedIndexInfo,
      });
      assert.equal(capturedHttpVectorBody?.["vector_representation"], "cosine_normalized_f32_v1");
      assert.equal(capturedHttpVectorBody?.["expected_generation"], 1);
      assert.equal(capturedHttpVectorBody?.["ef_search"], 16);
      assert.equal(httpRes.index.generation, 1);
      assert.equal(
        httpRes.documents[0].content,
        'literal "schema_hash":9007199254740993 stays string',
      );
      assert.equal(httpRes.route_identity?.schema_hash, idOddAboveSafe);
      assert.equal(httpRes.route_identity?.base_manifest_generation, idOddAboveSafe);
      assert.equal(httpRes.route_identity?.base_manifest_checksum, idMaxUint64);
      assert.equal(httpRes.route_identity?.current_manifest_generation, idMaxUint64);
      assert.equal(httpRes.route_identity?.current_manifest_checksum, idOddAboveSafe);
      assert.equal(httpRes.route_identity?.current_coverage_lsn, idMaxUint64);
      httpClient.close();

      // deferVectorIndexRebuild=true must route via HTTP instead of dropping the flag over native TCP
      const hybridClient = new TreeDBClient({
        baseUrl: httpMock.url,
        nativeAddress: "127.0.0.1:9", // unreachable TCP port proves HTTP was used
        timeoutMs: 2000,
      });
      const upsertRes = await hybridClient.upsertDocuments(
        "norm_idx",
        [{ id: "doc-1", content: "hi", embedding: [1, 0, 0, 0] }],
        { indexInfo: normalizedIndexInfo, deferVectorIndexRebuild: true },
      );
      assert.equal(upsertRes.upserted, 1);
      assert.equal(capturedHttpUpsertBody?.["defer_vector_index_rebuild"], true);
      assert.equal(capturedHttpUpsertBody?.["expected_generation"], 1);
      hybridClient.close();
    } finally {
      await httpMock.close();
    }
  });

  it("preserves user document strings colliding with uint64 sentinels (including \\u005f escapes) verbatim", async () => {
    const idOddAboveSafe = 9007199254740993n;
    const idMaxUint64 = 0xffffffffffffffffn;
    const normalizedIndexInfo = sampleIndexInfo("sentinel_idx", {
      typed_input: true,
      vector_representation: "cosine_normalized_f32_v1",
      vector_ef_search: 16,
    });

    const httpMock = await startMockHttpServer((req, _body, res) => {
      res.setHeader("Content-Type", "application/json");
      if (req.url === "/v1/indexes/sentinel_idx/search/vector") {
        // Contains raw JSON strings that collide with sentinel prefixes (including \u005f escapes)
        // in document IDs, content, metadata, and proof string fields alongside >2^53 uint64 numbers.
        res.end(
          `{"index":${JSON.stringify(normalizedIndexInfo)},"documents":[` +
            `{"id":"__tdb_u64__:123","content":"__tdb_u64__:hello","meta":{"raw_int":"__tdb_u64_int:123","escaped":"\\u005f_tdb_u64_int:123","nested_str":"__tdb_u64_str:keep","arr":["__tdb_u64_int:999","\\u005f_tdb_u64_str:raw"]},"score":0.99}` +
            `],"metric":"cosine","exact":false,"candidates":1,"route":"ann",` +
            `"dense_work":{"version":1,"completed":true,"graph":{"available":true,"completed":true,"route":"typed_hnsw","base_ann_scored":1,"base_candidates":1,"base_edges":0,"delta_scored":0,"exact_base_scored":0,"base_shadowed":0,"base_result_ids":1,"filter":{"attempted":false,"completed":false,"eligible_rows":0,"source_ids":0,"source_bytes":0,"inspected_entries":0,"mapping_work_charged":0,"retained_bytes":0,"scratch_id_bytes":0,"scratch_rows":0,"ordinal_growth_peak_bytes":0},"snapshot":{"available":true,"schema_hash":9007199254740993,"schema_generation":1,"base_coverage_lsn":9007199254740993,"current_coverage_lsn":18446744073709551615,"base_manifest":{"generation":9007199254740993,"format":"tcs1","version":1,"checksum":18446744073709551615},"current_manifest":{"generation":18446744073709551615,"format":"tcs1","version":1,"checksum":9007199254740993}}},"output":{"attempted":true,"completed":true,"requested":1,"fetched":1,"missing":0,"output_bytes":100,"retained_payload_fetches":0,"json_reconstruction_rows":0,"typed_column_rows":1}},` +
            `"score_plane":{"version":1,"available":true,"completed":true,"requested_mode":"quantized_rerank","effective_mode":"quantized_rerank","route":"quantized_rerank","reason":"__tdb_u64_int:not_a_number","quantized_index_name":"\\u005f_tdb_u64_:q","quantized_codec":"scalar_u8","quantized_version":1,"quantized_config_hash":18446744073709551615,"requested_top_k":1,"requested_ef_search":16,"requested_rerank_candidates":16,"normalized_candidate_width":16,"raw_candidate_width":16,"rerank_candidate_cap":16,"raw_retained_candidates":1,"live_shortlist_candidates":1,"actual_rerank_candidates":1,"quantized_score_calls":1,"quantized_code_bytes_read":4,"exact_base_rerank_score_calls":1,"exact_suffix_score_calls":0,"exact_small_filter_score_calls":0,"exact_base_vector_bytes_read":16,"exact_suffix_vector_bytes_read":0,"snapshot":{"available":true,"schema_hash":9007199254740993,"schema_generation":1,"base_manifest":{"generation":9007199254740993,"format":"tcs1","version":1,"checksum":18446744073709551615},"current_manifest":{"generation":18446744073709551615,"format":"tcs1","version":1,"checksum":9007199254740993},"base_coverage_lsn":9007199254740993,"current_coverage_lsn":18446744073709551615}},` +
            `"route_identity":{"version":1,"representation":"cosine_normalized_f32_v1","query_mode":"exact","execution_route":"typed_hnsw","quantized_codec":"","quantized_index_name":"__tdb_u64_int:123","quantized_version":0,"return_embedding":false,"diagnostics":true,"filter":false,"schema_hash":9007199254740993,"schema_generation":1,"base_manifest_generation":9007199254740993,"base_manifest_checksum":18446744073709551615,"current_manifest_generation":18446744073709551615,"current_manifest_checksum":9007199254740993,"current_coverage_lsn":18446744073709551615,"top_k":1,"ef_search":16,"rerank_candidates":0,"result_count":1,"quantized_score_calls":0,"quantized_code_bytes_read":0,"fp32_score_calls":1,"fp32_vector_bytes_read":16,"packed_score_calls":0,"packed_score_candidates":0,"packed_vector_bytes_read":0,"embedding_vector_reads":0,"embedding_vector_bytes":0,"embedding_output_bytes":0}}`,
        );
        return;
      }
      res.statusCode = 404;
      res.end(JSON.stringify({ error: { code: "index_not_found", message: "missing" } }));
    });

    const client = new TreeDBClient({ baseUrl: httpMock.url, timeoutMs: 2000 });
    try {
      const res = await client.queryByEmbedding("sentinel_idx", [1, 0, 0, 0], 1, {
        indexInfo: normalizedIndexInfo,
        diagnostics: true,
      });

      // Every colliding user string (including \u005f escapes) must remain intact verbatim.
      assert.equal(res.documents[0].id, "__tdb_u64__:123");
      assert.equal(res.documents[0].content, "__tdb_u64__:hello");
      assert.equal(res.documents[0].meta?.raw_int, "__tdb_u64_int:123");
      assert.equal(res.documents[0].meta?.escaped, "__tdb_u64_int:123");
      assert.equal(res.documents[0].meta?.nested_str, "__tdb_u64_str:keep");
      assert.deepEqual(res.documents[0].meta?.arr, ["__tdb_u64_int:999", "__tdb_u64_str:raw"]);
      assert.equal(res.score_plane?.reason, "__tdb_u64_int:not_a_number");
      assert.equal(res.score_plane?.quantized_index_name, "__tdb_u64_:q");
      assert.equal(res.route_identity?.quantized_index_name, "__tdb_u64_int:123");

      // Meanwhile, all uint64 identity fields across dense_work, score_plane, and route_identity decode losslessly.
      assert.equal(res.index.generation, 1);
      assert.equal(res.dense_work?.graph.snapshot.schema_hash, idOddAboveSafe);
      assert.equal(res.dense_work?.graph.snapshot.current_coverage_lsn, idMaxUint64);
      assert.equal(res.dense_work?.graph.snapshot.base_manifest.checksum, idMaxUint64);
      assert.equal(res.score_plane?.quantized_config_hash, idMaxUint64);
      assert.equal(res.score_plane?.snapshot.schema_hash, idOddAboveSafe);
      assert.equal(res.route_identity?.schema_hash, idOddAboveSafe);
      assert.equal(res.route_identity?.current_manifest_generation, idMaxUint64);
      assert.equal(res.route_identity?.current_manifest_checksum, idOddAboveSafe);
    } finally {
      client.close();
      await httpMock.close();
    }
  });

  it("keeps user document metadata named route_identity/dense_work as JSON-safe numbers", async () => {
    const normalizedIndexInfo = sampleIndexInfo("meta_idx", {
      typed_input: true,
      vector_representation: "cosine_normalized_f32_v1",
      vector_ef_search: 16,
    });
    const httpMock = await startMockHttpServer((req, _body, res) => {
      res.setHeader("Content-Type", "application/json");
      if (req.url === "/v1/indexes/meta_idx/search/vector") {
        res.end(
          `{"index":${JSON.stringify(normalizedIndexInfo)},"documents":[` +
            `{"id":"a","content":"user doc","meta":{"route_identity":{"generation":42,"schema_hash":7},"dense_work":{"checksum":9}},"score":0.9}` +
            `],"metric":"cosine","exact":false,"candidates":1,"route":"ann",` +
            `"route_identity":{"version":1,"representation":"cosine_normalized_f32_v1","query_mode":"exact","execution_route":"typed_hnsw","quantized_codec":"","quantized_index_name":"","quantized_version":0,"return_embedding":false,"diagnostics":false,"filter":false,"schema_hash":9007199254740993,"schema_generation":1,"base_manifest_generation":1,"base_manifest_checksum":1,"current_manifest_generation":1,"current_manifest_checksum":1,"current_coverage_lsn":1,"top_k":1,"ef_search":16,"rerank_candidates":0,"result_count":1,"quantized_score_calls":0,"quantized_code_bytes_read":0,"fp32_score_calls":1,"fp32_vector_bytes_read":16,"packed_score_calls":0,"packed_score_candidates":0,"packed_vector_bytes_read":0,"embedding_vector_reads":0,"embedding_vector_bytes":0,"embedding_output_bytes":0}}`,
        );
        return;
      }
      res.statusCode = 404;
      res.end(JSON.stringify({ error: { code: "index_not_found", message: "missing" } }));
    });

    const client = new TreeDBClient({ baseUrl: httpMock.url, timeoutMs: 2000 });
    try {
      const res = await client.queryByEmbedding("meta_idx", [1, 0, 0, 0], 1, {
        indexInfo: normalizedIndexInfo,
      });
      const userRouteIdentity = res.documents[0].meta?.route_identity as Record<string, unknown>;
      const userDenseWork = res.documents[0].meta?.dense_work as Record<string, unknown>;
      assert.strictEqual(userRouteIdentity.generation, 42);
      assert.strictEqual(userRouteIdentity.schema_hash, 7);
      assert.strictEqual(userDenseWork.checksum, 9);
      assert.doesNotThrow(() => JSON.stringify(res.documents));
      assert.strictEqual(res.route_identity?.schema_hash, 9007199254740993n);
    } finally {
      client.close();
      await httpMock.close();
    }
  });

  it("ignores optional upper-16-bit response frame flags and rejects unnegotiated required flags", async () => {
    let pingCount = 0;
    const server = net.createServer((socket) => {
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          buf = buf.subarray(frameLen);

          if (hdr.frameType === FrameType.HELLO) {
            const caps = encodeStringMap({
              protocol: "treedb-native-wire",
              max_frame_size: String(16 * 1024 * 1024),
            });
            // Optional upper-16-bit flag (0x00010000) must be accepted.
            socket.write(
              encodeFrame(FrameType.HELLO_OK, encodeSection(SectionID.CapabilitySet, caps), {
                requestId: hdr.requestId,
                flags: 0x00010000,
              }),
            );
          } else if (hdr.frameType === FrameType.PING) {
            pingCount += 1;
            const flags = pingCount === 1 ? 0x00020000 : FRAME_FLAG_COMPRESSED;
            socket.write(
              encodeFrame(FrameType.PONG, new Uint8Array(0), {
                requestId: hdr.requestId,
                flags,
              }),
            );
          }
        }
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as net.AddressInfo;

    const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 2000 });
    try {
      await conn.ping();
      await assert.rejects(() => conn.ping(), TreeDBProtocolError);
    } finally {
      conn.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("handles inherited error codes, UTF-8 byte-sorted string maps, and __proto__ map keys safely", () => {
    const protoErr = serviceErrorFromCode("__proto__", "bad");
    const ctorErr = serviceErrorFromCode("constructor", "bad");
    assert.ok(protoErr instanceof TreeDBServiceError);
    assert.ok(ctorErr instanceof TreeDBServiceError);
    assert.equal(protoErr.code, "__proto__");
    assert.equal(ctorErr.code, "constructor");

    // UTF-8 byte order: U+E000 (ee 80 80) < U+10000 (f0 90 80 80), opposite of UTF-16 code unit order (0xD800 < 0xE000).
    const encodedMap = encodeStringMap({ "\u{10000}": "high", "\uE000": "bmp" });
    const expectedMap = concatBytes([
      encodeUvarint(2),
      encodeString("\uE000"),
      encodeString("bmp"),
      encodeString("\u{10000}"),
      encodeString("high"),
    ]);
    assert.deepEqual(encodedMap, expectedMap);
    assert.deepEqual(decodeStringMap(encodedMap), { "\uE000": "bmp", "\u{10000}": "high" });

    // __proto__ must be preserved as an own data property and duplicates rejected.
    const protoMapBytes = concatBytes([
      encodeUvarint(1),
      encodeString("__proto__"),
      encodeString("value"),
    ]);
    const decodedProto = decodeStringMap(protoMapBytes);
    assert.equal(Object.hasOwn(decodedProto, "__proto__"), true);
    assert.equal(decodedProto["__proto__"], "value");
    assert.equal(Object.getPrototypeOf(decodedProto), Object.prototype);

    const dupProtoBytes = concatBytes([
      encodeUvarint(2),
      encodeString("__proto__"),
      encodeString("first"),
      encodeString("__proto__"),
      encodeString("second"),
    ]);
    assert.throws(() => decodeStringMap(dupProtoBytes), TreeDBProtocolError);
  });

  it("rejects non-finite embeddings (NaN, Infinity, -Infinity) before HTTP write serialization", async () => {
    let requestCount = 0;
    const httpMock = await startMockHttpServer((_req, _body, res) => {
      requestCount += 1;
      res.statusCode = 200;
      res.end(JSON.stringify({ ok: true }));
    });
    const client = new TreeDBClient({ baseUrl: httpMock.url, timeoutMs: 2000 });
    try {
      for (const badVal of [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
        await assert.rejects(
          () =>
            client.upsertDocuments("idx", [
              { id: "doc-1", content: "bad", embedding: [badVal, 1, 0, 0] },
            ]),
          InvalidRequestError,
        );
        await assert.rejects(
          () =>
            client.replaceSourceById(
              "idx",
              ["old-1"],
              [{ id: "doc-1", content: "bad", embedding: [1, badVal, 0, 0] }],
              { expectedGeneration: 1 },
            ),
          InvalidRequestError,
        );
      }
      assert.equal(requestCount, 0, "non-finite embeddings must fail before sending HTTP requests");
    } finally {
      client.close();
      await httpMock.close();
    }
  });

  it("rejects incomplete or mismatched work proofs on native dense v2 and v3 responses", async () => {
    const docJsonBytes = encodeUtf8(JSON.stringify({ id: "doc-1", content: "ok" }));
    const scoreBuf = new Uint8Array(8);
    new DataView(scoreBuf.buffer).setFloat64(0, 0.99, true);

    const buildWork = (opts: {
      completed: boolean;
      outputCompleted: boolean;
      fetched: bigint;
      outputBytes: bigint;
    }) => {
      const vals: bigint[] = new Array(38).fill(0n);
      vals[0] = 1n; // version
      let flags = 0;
      if (opts.completed) flags |= 1 << 0;
      flags |= (1 << 1) | (1 << 2) | (1 << 5) | (1 << 6); // graph available/completed, snapshot available, output attempted
      if (opts.outputCompleted) flags |= 1 << 7;
      vals[1] = BigInt(flags);
      vals[2] = 3n; // typed_hnsw
      vals[31] = 1n; // requested
      vals[32] = opts.fetched;
      vals[33] = 0n; // missing
      vals[34] = opts.outputBytes;
      return concatBytes(vals.map((v) => encodeUvarint(v)));
    };

    const buildScorePlaneV1 = () => {
      const spVals: bigint[] = new Array(27).fill(0n);
      spVals[0] = 1n; // wire_version=1
      spVals[1] = 7n; // available|completed|snapshot_available
      spVals[2] = 2n; // requested_mode=quantized_rerank
      spVals[3] = 2n; // effective_mode=quantized_rerank
      spVals[4] = 3n; // route=quantized_rerank
      spVals[5] = 1n; // quantized_version
      spVals[7] = 1n; // requested_top_k
      spVals[8] = 16n; // requested_ef_search
      spVals[9] = 16n; // requested_rerank_candidates
      spVals[24] = 1n; // schema_generation
      return concatBytes([
        ...spVals.map((v) => encodeUvarint(v)),
        encodeString(""),
        encodeString("q_idx"),
        encodeString("scalar_u8"),
        encodeUvarint(1n),
        encodeUvarint(1n),
        encodeUvarint(1n),
        encodeUvarint(1n),
        encodeUvarint(1n),
        encodeUvarint(1n),
        encodeUvarint(1n),
        encodeUvarint(1n),
      ]);
    };

    const cases: Array<{ version: 2 | 3; work: Uint8Array; label: string }> = [
      {
        version: 2,
        work: buildWork({
          completed: false,
          outputCompleted: true,
          fetched: 1n,
          outputBytes: BigInt(docJsonBytes.byteLength),
        }),
        label: "v2 work.completed=false",
      },
      {
        version: 2,
        work: buildWork({
          completed: true,
          outputCompleted: true,
          fetched: 0n,
          outputBytes: BigInt(docJsonBytes.byteLength),
        }),
        label: "v2 fetched mismatch",
      },
      {
        version: 2,
        work: buildWork({
          completed: true,
          outputCompleted: true,
          fetched: 1n,
          outputBytes: BigInt(docJsonBytes.byteLength + 1),
        }),
        label: "v2 output_bytes mismatch",
      },
      {
        version: 3,
        work: buildWork({
          completed: false,
          outputCompleted: true,
          fetched: 1n,
          outputBytes: BigInt(docJsonBytes.byteLength),
        }),
        label: "v3 work.completed=false",
      },
      {
        version: 3,
        work: buildWork({
          completed: true,
          outputCompleted: false,
          fetched: 1n,
          outputBytes: BigInt(docJsonBytes.byteLength),
        }),
        label: "v3 output.completed=false",
      },
    ];

    let reqIdx = 0;
    const tcpServer = net.createServer((socket) => {
      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.byteLength >= 40) {
          const hdr = decodeHeader(buf.subarray(0, 40));
          const frameLen = 40 + Number(hdr.bodyLen);
          if (buf.byteLength < frameLen) break;
          buf = buf.subarray(frameLen);

          if (hdr.frameType === FrameType.HELLO) {
            const caps = encodeStringMap({
              protocol: "treedb-native-wire",
              max_frame_size: String(16 * 1024 * 1024),
              dense_vector_search_versions: "2,3,4",
            });
            socket.write(
              encodeFrame(FrameType.HELLO_OK, encodeSection(SectionID.CapabilitySet, caps), {
                requestId: hdr.requestId,
              }),
            );
          } else if (hdr.frameType === FrameType.REQUEST) {
            const current = cases[reqIdx++];
            const meta = concatBytes([
              new Uint8Array([current.version]),
              encodeUvarint(1n), // candidates
              encodeUvarint(0n), // exact_fb
              encodeUvarint(0n), // scan_fb
              encodeUvarint(1n), // count
              scoreBuf,
            ]);
            const secs: Uint8Array[] = [
              encodeSection(SectionID.DocumentIDs, encodeByteVector([encodeUtf8("doc-1")])),
              encodeSection(SectionID.Documents, encodeByteVector([docJsonBytes])),
              encodeSection(SectionID.DenseSearchResponse, meta),
              encodeSection(SectionID.DenseSearchWork, current.work, SECTION_FLAG_CRITICAL),
            ];
            if (current.version === 3) {
              secs.push(
                encodeSection(
                  SectionID.DenseSearchScorePlaneProof,
                  buildScorePlaneV1(),
                  SECTION_FLAG_CRITICAL,
                ),
              );
            }
            socket.write(
              encodeFrame(FrameType.RESPONSE, concatBytes(secs), { requestId: hdr.requestId }),
            );
          }
        }
      });
    });

    await new Promise<void>((resolve) => tcpServer.listen(0, "127.0.0.1", resolve));
    const addr = tcpServer.address() as net.AddressInfo;
    const typedIndexInfo = sampleIndexInfo("typed_idx", {
      typed_input: true,
      vector_ef_search: 16,
    });

    const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 2000 });
    try {
      for (const c of cases) {
        await assert.rejects(
          () =>
            conn.denseVectorSearch(
              "typed_idx",
              [1, 0, 0, 0],
              1,
              typedIndexInfo,
              c.version === 3
                ? {
                    efSearch: 16,
                    queryMode: "quantized_rerank",
                    quantizedIndexName: "q_idx",
                    quantizedRerankCandidates: 16,
                  }
                : { efSearch: 16 },
            ),
          TreeDBProtocolError,
          `expected ${c.label} to be rejected`,
        );
      }
    } finally {
      conn.close();
      await new Promise<void>((resolve) => tcpServer.close(() => resolve()));
    }
  });
});
