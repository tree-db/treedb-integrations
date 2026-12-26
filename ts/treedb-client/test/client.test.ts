import assert from "node:assert/strict";
import http from "node:http";
import net from "node:net";
import { describe, it } from "node:test";

import {
  BINARY_VECTOR_SEARCH_F32LE_CONTENT_TYPE,
  CommitAmbiguousError,
  ConflictError,
  FrameType,
  IndexNotFoundError,
  InvalidFilterError,
  NativeConnection,
  RecoveryRequiredError,
  SectionID,
  TreeDBClient,
  TreeDBConfigError,
  TreeDBProtocolError,
  TreeDBTimeoutError,
  concatBytes,
  decodeByteVector,
  decodeHeader,
  decodeSections,
  encodeByteVector,
  encodeFrame,
  encodeSection,
  encodeStringMap,
  encodeUtf8,
  normalizeFilter,
  parseNumericAddress,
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

    try {
      const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 5000 });
      const docs = await conn.getMany("docs", ["doc-1", "doc-2"]);
      assert.equal(docs.length, 2);
      assert.equal(docs[0]?.id, "doc-1");
      assert.equal(docs[0]?.content, "fragmented");
      assert.equal(docs[1], null);
      conn.close();
    } finally {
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

    try {
      const conn = new NativeConnection(`127.0.0.1:${addr.port}`, { timeoutMs: 150 });
      await assert.rejects(() => conn.ping(), TreeDBTimeoutError);

      // Next request must dial a brand new TCP socket and succeed without partial-frame desync.
      await conn.ping();
      assert.equal(connectionCount, 2);
      conn.close();
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
