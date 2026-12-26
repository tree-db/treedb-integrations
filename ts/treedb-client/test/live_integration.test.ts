import assert from "node:assert/strict";
import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import { IndexNotFoundError, TreeDBClient, UnsupportedError } from "../src/index.js";

const TEST_COLUMN_GRAPH_SERVING = {
  Publication: {
    Rows: 512,
    Tombstones: 512,
    ValueSlots: 4096,
    OwnedBytes: 16 * 1024 * 1024,
    EncodedOutputBytes: 16 * 1024 * 1024,
  },
  Owners: {
    Owners: 8,
    States: 8,
    StateBytes: 128 * 1024 * 1024,
    AssetBytes: 128 * 1024 * 1024,
    Cold: {
      ManifestRecords: 4096,
      ManifestBytes: 8 * 1024 * 1024,
      AssetBytes: 64 * 1024 * 1024,
      DecodedTermBytes: 64 * 1024 * 1024,
    },
    Physical: {
      segments: 4096,
      descriptors: 4096,
      mapped_bytes: 1024 * 1024 * 1024,
      fallback_bytes: 1024 * 1024 * 1024,
      inventory_bytes: 64 * 1024 * 1024,
    },
  },
  CandidateOutput: {
    Bytes: 1024 * 1024 * 1024,
    AppenderAttempts: 4096,
  },
  Maintenance: {
    NativeEntries: 4096,
    ColumnSegments: 4096,
    ManifestRecords: 4096,
    LifecycleEntries: 4096,
    NativeBytes: 128 * 1024 * 1024,
    ColumnBytes: 64 * 1024 * 1024,
    ManifestBytes: 8 * 1024 * 1024,
    RetainedBytes: 256 * 1024 * 1024,
    PagerPages: 32768,
  },
  Filter: {
    SourceIDs: 4096,
    SourceBytes: 4 * 1024 * 1024,
    RetainedBytes: 4 * 1024 * 1024,
    MappingWork: 100000,
    InspectedEntries: 4096,
  },
  FoldRows: 4096,
  SearchCandidates: 4096,
};

interface ReadyPayload {
  http_url: string;
  native_address: string;
}

function resolveConformanceDir(): string {
  const fromCwd = path.resolve(process.cwd(), "../../conformance/tdb1");
  if (existsSync(path.join(fromCwd, "go.mod"))) {
    return fromCwd;
  }
  const here = path.dirname(fileURLToPath(import.meta.url));
  const candidates = [
    path.resolve(here, "../../../conformance/tdb1"),
    path.resolve(here, "../../../../conformance/tdb1"),
  ];
  for (const candidate of candidates) {
    if (existsSync(path.join(candidate, "go.mod"))) {
      return candidate;
    }
  }
  throw new Error(`unable to locate conformance/tdb1 directory (cwd=${process.cwd()})`);
}

describe("live integration against Go conformance/tdb1/cmd/tdb1-testserver", () => {
  let tmpDir: string | null = null;
  let serverProc: ChildProcess | null = null;
  let ready: ReadyPayload;
  let stderrChunks: string[] = [];

  before(async () => {
    let binPath = process.env.TDB1_TESTSERVER_BIN;
    if (!binPath) {
      const confDir = resolveConformanceDir();
      tmpDir = mkdtempSync(path.join(os.tmpdir(), "ts-tdb1-testserver-"));
      binPath = path.join(tmpDir, process.platform === "win32" ? "tdb1-testserver.exe" : "tdb1-testserver");
      execFileSync("go", ["build", "-trimpath", "-o", binPath, "./cmd/tdb1-testserver"], {
        cwd: confDir,
        stdio: "pipe",
      });
    }

    serverProc = spawn(binPath, [], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    stderrChunks = [];
    serverProc.stderr?.on("data", (chunk: Buffer) => {
      stderrChunks.push(chunk.toString("utf8"));
    });

    ready = await new Promise<ReadyPayload>((resolve, reject) => {
      const proc = serverProc!;
      const timer = setTimeout(() => {
        reject(new Error(`timed out waiting for tdb1-testserver readiness (stderr=${stderrChunks.join("")})`));
      }, 15_000);

      const rl = readline.createInterface({ input: proc.stdout! });
      rl.once("line", (line) => {
        clearTimeout(timer);
        rl.close();
        try {
          const parsed = JSON.parse(line) as ReadyPayload;
          if (!parsed.http_url || !parsed.native_address) {
            reject(new Error(`incomplete readiness JSON: ${line}`));
            return;
          }
          resolve(parsed);
        } catch (err) {
          reject(new Error(`invalid readiness JSON ${JSON.stringify(line)}: ${String(err)}`));
        }
      });

      proc.once("exit", (code, signal) => {
        clearTimeout(timer);
        rl.close();
        reject(
          new Error(
            `tdb1-testserver exited before readiness (code=${code}, signal=${signal}, stderr=${stderrChunks.join("")})`,
          ),
        );
      });
    });
  });

  after(async () => {
    if (serverProc !== null) {
      const proc = serverProc;
      serverProc = null;
      const exitPromise = new Promise<number | null>((resolve) => {
        proc.once("exit", (code) => resolve(code));
      });
      proc.stdin?.end();
      const code = await Promise.race([
        exitPromise,
        new Promise<number | null>((resolve) => {
          setTimeout(() => {
            proc.kill("SIGKILL");
            resolve(-1);
          }, 5_000);
        }),
      ]);
      assert.equal(code, 0, `tdb1-testserver should exit 0 on stdin EOF (stderr=${stderrChunks.join("")})`);
    }
    if (tmpDir !== null) {
      rmSync(tmpDir, { recursive: true, force: true });
      tmpDir = null;
    }
  });

  it("executes HTTP index lifecycle, document CRUD, filter, keyword, hybrid, and f32le binary search", async () => {
    const client = new TreeDBClient({
      baseUrl: ready.http_url,
      timeoutMs: 15_000,
    });
    try {
      const health = await client.health();
      assert.equal(health.ok, true);

      const idx = await client.createIndex("ts_http_idx", 4, {
        metric: "cosine",
        scalarFields: [{ field: "meta.tag", value_type: "string" }],
        vectorIndexOptions: { strategy: "column_graph" },
      });
      assert.equal(idx.name, "ts_http_idx");
      assert.equal(idx.dimension, 4);
      assert.equal(idx.generation, 1);

      const ensured = await client.ensureIndex("ts_http_idx", 4, {
        metric: "cosine",
        scalarFields: [{ field: "meta.tag", value_type: "string" }],
        vectorIndexOptions: { strategy: "column_graph" },
      });
      assert.equal(ensured.generation, idx.generation);

      const fetchedInfo = await client.getIndexInfo("ts_http_idx");
      assert.equal(fetchedInfo.name, "ts_http_idx");

      await assert.rejects(() => client.getIndexInfo("does_not_exist"), IndexNotFoundError);

      const upserted = await client.upsertDocuments("ts_http_idx", [
        {
          id: "doc-1",
          content: "TreeDB embedded storage engine",
          embedding: [1, 0, 0, 0],
          meta: { tag: "storage", rank: 1 },
        },
        {
          id: "doc-2",
          content: "TypeScript native binary wire client",
          embedding: [0, 1, 0, 0],
          meta: { tag: "sdk", rank: 2 },
        },
      ]);
      assert.equal(upserted.upserted, 2);

      const totalCount = await client.countDocuments("ts_http_idx");
      assert.equal(totalCount.count, 2);

      const filteredCount = await client.countDocuments("ts_http_idx", {
        filter: { field: "meta.tag", operator: "==", value: "sdk" },
      });
      assert.equal(filteredCount.count, 1);

      const filtered = await client.filterDocuments("ts_http_idx", {
        filter: { field: "meta.tag", operator: "==", value: "storage" },
      });
      assert.equal(filtered.matched_count, 1);
      assert.equal(filtered.documents[0].id, "doc-1");

      const denseRes = await client.queryByEmbedding("ts_http_idx", [1, 0, 0, 0], 2, {
        route: "exact",
      });
      assert.equal(denseRes.documents.length, 2);
      assert.equal(denseRes.documents[0].id, "doc-1");

      const kwRes = await client.keywordSearch("ts_http_idx", "wire client", 2);
      assert.ok(kwRes.documents.length >= 1);
      assert.equal(kwRes.documents[0].id, "doc-2");

      const hybridRes = await client.hybridSearch("ts_http_idx", {
        query: "storage engine",
        queryEmbedding: [1, 0, 0, 0],
        topK: 2,
      });
      assert.ok(hybridRes.documents.length >= 1);
      assert.equal(hybridRes.documents[0].id, "doc-1");

      const optimized = await client.optimizeIndex("ts_http_idx");
      assert.equal(optimized.index.name, "ts_http_idx");

      const binRes = await client.searchVectorIndex("ts_http_idx", [0, 1, 0, 0], 1, {
        queryEmbeddingEncoding: "f32_le",
      });
      assert.ok("results" in binRes);
      assert.equal(binRes.results.length, 1);
      assert.equal(binRes.results[0].id, "doc-2");

      // Ordinary (non-typed) index fails closed on updateMetadataById with UnsupportedError.
      await assert.rejects(
        () =>
          client.updateMetadataById(
            "ts_http_idx",
            ["doc-1"],
            { "meta.tag": "updated" },
            [],
            { expectedGeneration: idx.generation },
          ),
        UnsupportedError,
      );

      const deleted = await client.deleteDocuments("ts_http_idx", ["doc-2"]);
      assert.equal(deleted.deleted, 1);

      const afterDelete = await client.countDocuments("ts_http_idx");
      assert.equal(afterDelete.count, 1);
    } finally {
      client.close();
    }
  });

  it("executes native TDB1 TCP ping, typed upsert, getMany v1/v2, metadata update, source replace, and dense vector search", async () => {
    const client = new TreeDBClient({
      baseUrl: ready.http_url,
      nativeAddress: ready.native_address,
      timeoutMs: 15_000,
    });
    try {
      await client.ping();

      const indexInfo = await client.createIndex("ts_native_idx", 4, {
        metric: "cosine",
        typedInput: true,
        scalarFields: [{ field: "meta.tag", value_type: "string" }],
        vectorIndexOptions: { strategy: "column_graph" },
      });
      assert.equal(indexInfo.typed_input, true);
      assert.equal(indexInfo.vector_strategy, "column_graph");

      // Native TDB1 CommandTypedDocumentUpsert (command 65, v1)
      const upserted = await client.upsertDocuments(
        "ts_native_idx",
        [
          {
            id: "n-1",
            content: "alpha native doc",
            embedding: [1, 0, 0, 0],
            meta: { tag: "a", extra: "keep" },
          },
          {
            id: "n-2",
            content: "beta native doc",
            embedding: [0, 1, 0, 0],
            meta: { tag: "b", extra: "keep2" },
          },
        ],
        { indexInfo },
      );
      assert.equal(upserted.upserted, 2);
      assert.equal(upserted.inserted, 2);
      assert.equal(upserted.updated, 0);

      // Native TDB1 CommandGetMany v2 (generation-checked)
      const fetchedV2 = await client.getMany("ts_native_idx", ["n-1", "missing-id", "n-2"], {
        indexInfo,
      });
      assert.equal(fetchedV2.length, 3);
      assert.equal(fetchedV2[0]?.id, "n-1");
      assert.equal(fetchedV2[0]?.content, "alpha native doc");
      assert.equal(fetchedV2[0]?.meta?.tag, "a");
      assert.equal(fetchedV2[1], null);
      assert.equal(fetchedV2[2]?.id, "n-2");
      assert.equal(fetchedV2[2]?.meta?.tag, "b");

      // Native TDB1 CommandGetMany v1 (generic collection fetch)
      const fetchedV1 = await client.getMany("ts_native_idx", ["n-2", "missing-id"]);
      assert.equal(fetchedV1.length, 2);
      assert.equal(fetchedV1[0]?.id, "n-2");
      assert.equal(fetchedV1[1], null);

      // Native TDB1 CommandTypedMetadataUpdate (command 68, v1)
      const metaRes = await client.updateMetadataById(
        "ts_native_idx",
        ["n-1"],
        { "meta.tag": "a-updated" },
        ["meta.extra"],
        { expectedGeneration: indexInfo.generation, indexInfo },
      );
      assert.equal(metaRes.matched_count, 1);
      assert.equal(metaRes.modified_count, 1);

      const afterMeta = await client.getMany("ts_native_idx", ["n-1"], { indexInfo });
      assert.equal(afterMeta[0]?.meta?.tag, "a-updated");
      assert.equal(afterMeta[0]?.meta?.extra, undefined);

      // Native TDB1 CommandTypedSourceReplace (command 67, v1)
      const replaceRes = await client.replaceSourceById(
        "ts_native_idx",
        ["n-2"],
        [
          {
            id: "n-3",
            content: "gamma replacement doc",
            embedding: [0, 0, 1, 0],
            meta: { tag: "c" },
          },
        ],
        { expectedGeneration: indexInfo.generation, indexInfo },
      );
      assert.equal(replaceRes.deleted_count, 1);
      assert.equal(replaceRes.inserted_count, 1);

      // Optimize column_graph index then execute native TDB1 CommandDenseVectorSearch (command 64, v2)
      await client.optimizeIndex("ts_native_idx", {
        expectedGeneration: indexInfo.generation,
        columnGraphServing: TEST_COLUMN_GRAPH_SERVING,
      });
      const searchRes = await client.queryByEmbedding("ts_native_idx", [0, 0, 1, 0], 2, {
        indexInfo,
        filter: { field: "meta.tag", operator: "==", value: "c" },
      });
      assert.equal(searchRes.native_command_version, 2);
      assert.equal(searchRes.documents.length, 1);
      assert.equal(searchRes.documents[0].id, "n-3");
      assert.ok(typeof searchRes.documents[0].score === "number" && searchRes.documents[0].score > 0.9);
      assert.equal(searchRes.dense_work?.completed, true);
    } finally {
      client.close();
    }
  });
});
