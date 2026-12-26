# `@treedb/client`

Zero-runtime-dependency TypeScript / Node.js (`>=20`) SDK for the [TreeDB](https://github.com/tree-db/treedb) document service over **HTTP** (JSON + `application/vnd.treedb.vector-search.f32le`) and **native `TDB1` v1.1 TCP** (`node:net`).

## Features

- **Zero runtime dependencies** (`"dependencies": {}`), pure ESM TypeScript (`"strict": true`).
- **Exact `TDB1` v1.1 binary wire codec** (`src/wire.ts`):
  - Fixed 40-byte little-endian frame header codec using `BigInt` (`DataView.getBigUint64` / `setBigUint64`) so 64-bit `streamId`, `requestId`, and `bodyLen` never lose precision above `2^53 - 1`.
  - Canonical (minimal) unsigned 64-bit LEB128 `uvarint` and ZigZag signed `int64` codecs.
  - Zero-copy `subarray` section envelope and `byte_vector` decoders verified against `conformance/tdb1/vectors.json`.
- **Native `TDB1` TCP transport** (`NativeConnection` in `src/native.ts`):
  - Numeric `IPv4:port` / `[IPv6]:port` validation, `HELLO`/`HELLO_OK` capability handshake, `ping()`, serialized FIFO framing queue with monotonic deadlines, and automatic socket destroy/reset on timeout, EOF, or framing errors so partial frames never poison subsequent callers.
  - Native `getMany` (v1 & typed generation-checked v2), `typedUpsert` (cmd 65), `typedReplaceSource` (cmd 67), `typedUpdateMetadata` (cmd 68), and `denseVectorSearch` (cmd 64).
- **Document Service HTTP client** (`TreeDBClient` in `src/client.ts`):
  - `health`, `createIndex`, `ensureIndex`, `getIndexInfo`, `resetIndex`, `optimizeIndex`, `upsertDocuments`, `replaceSourceById`, `updateMetadataById`, `deleteDocuments`, `countDocuments`, `filterDocuments`, `queryByEmbedding`, `keywordSearch`, `hybridSearch`, and `searchVectorIndex` (JSON, `f32_le_b64`, and `:binary` `application/vnd.treedb.vector-search.f32le`).

## Quick Start

```ts
import { TreeDBClient } from "@treedb/client";

const client = new TreeDBClient({
  baseUrl: "http://127.0.0.1:8080",
  nativeAddress: "127.0.0.1:9000", // optional TDB1 v1.1 TCP endpoint
  timeoutMs: 15_000,
});

try {
  await client.health();
  await client.ping(); // native TDB1 PING/PONG

  const indexInfo = await client.createIndex("docs", 4, {
    metric: "cosine",
    typedInput: true,
    scalarFields: [{ field: "meta.tag", value_type: "string" }],
    vectorIndexOptions: { strategy: "column_graph" },
  });

  await client.upsertDocuments(
    "docs",
    [{ id: "doc-1", content: "hello TreeDB", embedding: [1, 0, 0, 0], meta: { tag: "intro" } }],
    { indexInfo }, // delegates to native TDB1 CommandTypedDocumentUpsert
  );

  const [doc] = await client.getMany("docs", ["doc-1"], { indexInfo });
  console.log(doc);
} finally {
  client.close();
}
```

## Development & Verification

```bash
cd ts/treedb-client
npm ci
npm run typecheck
npm run build
npm test
```

`npm test` runs:
1. `test/conformance.test.ts` — verifies 100% of `../../conformance/tdb1/vectors.json`.
2. `test/client.test.ts` — HTTP routes, `f32le` binary search, filter validation, error mapping, mock `TDB1` split-packet reassembly, and timeout socket teardown/reconnect.
3. `test/live_integration.test.ts` — builds and spawns Go `../../conformance/tdb1/cmd/tdb1-testserver` and executes end-to-end HTTP + native `TDB1` TCP tests.
