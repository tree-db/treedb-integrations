import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";

import {
  CommandID,
  FrameType,
  SectionID,
  TreeDBProtocolError,
  concatBytes,
  decodeByteVector,
  decodeCollectionRef,
  decodeErrorSection,
  decodeHeader,
  decodeSections,
  decodeUvarint,
  encodeByteVector,
  encodeCollectionRef,
  encodeCommandHeader,
  encodeFrame,
  encodeHeader,
  encodeSection,
  encodeUtf8,
  encodeUvarint,
} from "../src/index.js";

interface VectorFile {
  schema_version: number;
  protocol: {
    magic: string;
    version_major: number;
    version_minor: number;
    header_len: number;
  };
  uvarint_valid: Array<{ name: string; value: string; hex: string }>;
  uvarint_invalid: Array<{
    name: string;
    hex: string;
    error_kind: string;
    expected_wire_error_code: number;
  }>;
  headers_valid: Array<{
    name: string;
    max_frame_size: number;
    header: {
      version_major: number;
      version_minor: number;
      frame_type: number;
      flags: number;
      stream_id: string;
      request_id: string;
      body_len: string;
    };
    hex: string;
  }>;
  headers_invalid: Array<{
    name: string;
    max_frame_size: number;
    hex: string;
    error_kind: string;
    expected_wire_error_code: number;
  }>;
  byte_vectors_valid: Array<{ name: string; items_hex: string[]; hex: string }>;
  byte_vectors_invalid: Array<{
    name: string;
    max_items?: number;
    max_bytes?: number;
    hex: string;
    error_kind: string;
    expected_wire_error_code: number;
  }>;
  sections_valid: Array<{
    name: string;
    max_sections: number;
    max_section_len: number;
    known_section_ids: number[];
    hex: string;
    sections: Array<{
      id: number;
      flags: number;
      payload_hex: string;
      unknown: boolean;
    }>;
  }>;
  sections_invalid: Array<{
    name: string;
    max_sections: number;
    max_section_len: number;
    known_section_ids: number[];
    hex: string;
    error_kind: string;
    expected_wire_error_code: number;
  }>;
  collection_refs: Array<{
    name: string;
    kind: "name" | "handle";
    collection_name?: string;
    handle?: string;
    payload_hex: string;
  }>;
  wire_frames: {
    hello_request: { frame_type: number; stream_id: string; request_id: string; hex: string };
    ping_request: { frame_type: number; stream_id: string; request_id: string; hex: string };
    pong_response: { frame_type: number; stream_id: string; request_id: string; hex: string };
    get_many_v1_request: {
      frame_type: number;
      stream_id: string;
      request_id: string;
      command_id: number;
      command_version: number;
      collection: string;
      ids: string[];
      hex: string;
    };
    get_many_v2_request: {
      frame_type: number;
      stream_id: string;
      request_id: string;
      command_id: number;
      command_version: number;
      collection: string;
      expected_generation: string;
      deadline_unix_nanos: string;
      ids: string[];
      hex: string;
    };
    error_frame_hello_required: {
      frame_type: number;
      stream_id: string;
      request_id: string;
      error_code: number;
      retryable: boolean;
      message: string;
      hex: string;
    };
  };
}

function resolveVectorsPath(): string {
  const fromCwd = path.resolve(process.cwd(), "../../conformance/tdb1/vectors.json");
  if (existsSync(fromCwd)) {
    return fromCwd;
  }
  const here = path.dirname(fileURLToPath(import.meta.url));
  const candidates = [
    path.resolve(here, "../../../conformance/tdb1/vectors.json"),
    path.resolve(here, "../../../../conformance/tdb1/vectors.json"),
  ];
  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return candidate;
    }
  }
  throw new Error(`unable to locate conformance/tdb1/vectors.json (cwd=${process.cwd()})`);
}

function fromHex(hex: string): Uint8Array {
  return new Uint8Array(Buffer.from(hex, "hex"));
}

function toHex(bytes: Uint8Array): string {
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString("hex");
}

const vectors: VectorFile = JSON.parse(readFileSync(resolveVectorsPath(), "utf8")) as VectorFile;

describe("TDB1 v1.1 golden conformance vectors", () => {
  it("loads schema_version 1", () => {
    assert.equal(vectors.schema_version, 1);
    assert.equal(vectors.protocol.magic, "TDB1");
    assert.equal(vectors.protocol.version_major, 1);
    assert.equal(vectors.protocol.version_minor, 1);
    assert.equal(vectors.protocol.header_len, 40);
  });

  describe("uvarint_valid", () => {
    for (const vec of vectors.uvarint_valid) {
      it(vec.name, () => {
        const expectedVal = BigInt(vec.value);
        const encoded = encodeUvarint(expectedVal);
        assert.equal(toHex(encoded), vec.hex);

        const decoded = decodeUvarint(fromHex(vec.hex), 0);
        assert.equal(decoded.value, expectedVal);
        assert.equal(decoded.offset, encoded.byteLength);
      });
    }
  });

  describe("uvarint_invalid", () => {
    for (const vec of vectors.uvarint_invalid) {
      it(vec.name, () => {
        assert.throws(
          () => decodeUvarint(fromHex(vec.hex), 0),
          (err: unknown) => {
            assert.ok(err instanceof TreeDBProtocolError);
            assert.equal(err.nativeErrorCode, vec.expected_wire_error_code);
            return true;
          },
        );
      });
    }
  });

  describe("headers_valid", () => {
    for (const vec of vectors.headers_valid) {
      it(vec.name, () => {
        const expected = {
          versionMajor: vec.header.version_major,
          versionMinor: vec.header.version_minor,
          frameType: vec.header.frame_type,
          flags: vec.header.flags,
          streamId: BigInt(vec.header.stream_id),
          requestId: BigInt(vec.header.request_id),
          bodyLen: BigInt(vec.header.body_len),
        };
        const encoded = encodeHeader(expected);
        assert.equal(encoded.byteLength, 40);
        assert.equal(toHex(encoded), vec.hex);

        const decoded = decodeHeader(fromHex(vec.hex), { maxFrameSize: vec.max_frame_size });
        assert.deepEqual(decoded, expected);
      });
    }
  });

  describe("headers_invalid", () => {
    for (const vec of vectors.headers_invalid) {
      it(vec.name, () => {
        assert.throws(
          () => decodeHeader(fromHex(vec.hex), { maxFrameSize: vec.max_frame_size }),
          (err: unknown) => {
            assert.ok(err instanceof TreeDBProtocolError);
            assert.equal(err.nativeErrorCode, vec.expected_wire_error_code);
            return true;
          },
        );
      });
    }
  });

  describe("byte_vectors_valid", () => {
    for (const vec of vectors.byte_vectors_valid) {
      it(vec.name, () => {
        const items = vec.items_hex.map(fromHex);
        const encoded = encodeByteVector(items);
        assert.equal(toHex(encoded), vec.hex);

        const decoded = decodeByteVector(fromHex(vec.hex));
        assert.equal(decoded.length, items.length);
        for (let i = 0; i < items.length; i++) {
          assert.equal(toHex(decoded[i]), vec.items_hex[i]);
        }
      });
    }
  });

  describe("byte_vectors_invalid", () => {
    for (const vec of vectors.byte_vectors_invalid) {
      it(vec.name, () => {
        assert.throws(
          () =>
            decodeByteVector(fromHex(vec.hex), {
              maxItems: vec.max_items,
              maxBytes: vec.max_bytes,
            }),
          (err: unknown) => {
            assert.ok(err instanceof TreeDBProtocolError);
            assert.equal(err.nativeErrorCode, vec.expected_wire_error_code);
            return true;
          },
        );
      });
    }
  });

  describe("sections_valid", () => {
    for (const vec of vectors.sections_valid) {
      it(vec.name, () => {
        const decoded = decodeSections(fromHex(vec.hex), {
          maxSections: vec.max_sections,
          maxSectionLen: vec.max_section_len,
          knownSectionIds: vec.known_section_ids,
        });
        assert.equal(decoded.length, vec.sections.length);

        const reencodedParts: Uint8Array[] = [];
        for (let i = 0; i < vec.sections.length; i++) {
          const want = vec.sections[i];
          assert.equal(decoded[i].id, BigInt(want.id));
          assert.equal(decoded[i].flags, BigInt(want.flags));
          assert.equal(toHex(decoded[i].payload), want.payload_hex);
          assert.equal(decoded[i].unknown, want.unknown);
          reencodedParts.push(encodeSection(want.id, fromHex(want.payload_hex), want.flags));
        }
        assert.equal(toHex(concatBytes(reencodedParts)), vec.hex);
      });
    }
  });

  describe("sections_invalid", () => {
    for (const vec of vectors.sections_invalid) {
      it(vec.name, () => {
        assert.throws(
          () =>
            decodeSections(fromHex(vec.hex), {
              maxSections: vec.max_sections,
              maxSectionLen: vec.max_section_len,
              knownSectionIds: vec.known_section_ids,
            }),
          (err: unknown) => {
            assert.ok(err instanceof TreeDBProtocolError);
            assert.equal(err.nativeErrorCode, vec.expected_wire_error_code);
            return true;
          },
        );
      });
    }
  });

  describe("collection_refs", () => {
    for (const vec of vectors.collection_refs) {
      it(vec.name, () => {
        if (vec.kind === "name") {
          const encoded = encodeCollectionRef({ kind: "name", name: vec.collection_name! });
          assert.equal(toHex(encoded), vec.payload_hex);
          const decoded = decodeCollectionRef(fromHex(vec.payload_hex));
          assert.deepEqual(decoded, { kind: "name", name: vec.collection_name! });
        } else {
          const handle = BigInt(vec.handle!);
          const encoded = encodeCollectionRef({ kind: "handle", handle });
          assert.equal(toHex(encoded), vec.payload_hex);
          const decoded = decodeCollectionRef(fromHex(vec.payload_hex));
          assert.deepEqual(decoded, { kind: "handle", handle });
        }
      });
    }
  });

  describe("wire_frames", () => {
    it("hello_request matches golden Go wire bytes", () => {
      const vec = vectors.wire_frames.hello_request;
      const frame = encodeFrame(vec.frame_type, new Uint8Array(0), {
        streamId: BigInt(vec.stream_id),
        requestId: BigInt(vec.request_id),
      });
      assert.equal(toHex(frame), vec.hex);
      const hdr = decodeHeader(frame);
      assert.equal(hdr.frameType, FrameType.HELLO);
      assert.equal(hdr.requestId, BigInt(vec.request_id));
      assert.equal(hdr.bodyLen, 0n);
    });

    it("ping_request and pong_response match golden Go wire bytes", () => {
      const ping = vectors.wire_frames.ping_request;
      const pong = vectors.wire_frames.pong_response;
      assert.equal(
        toHex(
          encodeFrame(FrameType.PING, new Uint8Array(0), {
            streamId: BigInt(ping.stream_id),
            requestId: BigInt(ping.request_id),
          }),
        ),
        ping.hex,
      );
      assert.equal(
        toHex(
          encodeFrame(FrameType.PONG, new Uint8Array(0), {
            streamId: BigInt(pong.stream_id),
            requestId: BigInt(pong.request_id),
          }),
        ),
        pong.hex,
      );
    });

    it("get_many_v1_request matches golden Go wire bytes", () => {
      const vec = vectors.wire_frames.get_many_v1_request;
      const body = concatBytes([
        encodeSection(
          SectionID.CommandHeader,
          encodeCommandHeader(vec.command_id, vec.command_version, 0),
        ),
        encodeSection(
          SectionID.CollectionRef,
          encodeCollectionRef({ kind: "name", name: vec.collection }),
        ),
        encodeSection(SectionID.DocumentIDs, encodeByteVector(vec.ids.map(encodeUtf8))),
      ]);
      const frame = encodeFrame(vec.frame_type, body, {
        streamId: BigInt(vec.stream_id),
        requestId: BigInt(vec.request_id),
      });
      assert.equal(toHex(frame), vec.hex);

      const hdr = decodeHeader(frame);
      assert.equal(hdr.frameType, FrameType.REQUEST);
      assert.equal(hdr.bodyLen, BigInt(body.byteLength));
      const secs = decodeSections(frame.subarray(40), {
        knownSectionIds: [SectionID.CommandHeader, SectionID.CollectionRef, SectionID.DocumentIDs],
      });
      assert.equal(secs.length, 3);
      assert.deepEqual(decodeCollectionRef(secs[1].payload), {
        kind: "name",
        name: vec.collection,
      });
      const decodedIds = decodeByteVector(secs[2].payload).map((b) => Buffer.from(b).toString("utf8"));
      assert.deepEqual(decodedIds, vec.ids);
    });

    it("get_many_v2_request matches golden Go wire bytes", () => {
      const vec = vectors.wire_frames.get_many_v2_request;
      const body = concatBytes([
        encodeSection(
          SectionID.CommandHeader,
          encodeCommandHeader(CommandID.GetMany, vec.command_version, 0),
        ),
        encodeSection(
          SectionID.CollectionRef,
          encodeCollectionRef({ kind: "name", name: vec.collection }),
        ),
        encodeSection(SectionID.DocumentIDs, encodeByteVector(vec.ids.map(encodeUtf8))),
        encodeSection(
          SectionID.ExpectedGeneration,
          encodeUvarint(BigInt(vec.expected_generation)),
        ),
        encodeSection(SectionID.Deadline, encodeUvarint(BigInt(vec.deadline_unix_nanos))),
      ]);
      const frame = encodeFrame(vec.frame_type, body, {
        streamId: BigInt(vec.stream_id),
        requestId: BigInt(vec.request_id),
      });
      assert.equal(toHex(frame), vec.hex);
    });

    it("error_frame_hello_required decodes exact wire error code and message", () => {
      const vec = vectors.wire_frames.error_frame_hello_required;
      const raw = fromHex(vec.hex);
      const hdr = decodeHeader(raw);
      assert.equal(hdr.frameType, FrameType.ERROR);
      assert.equal(hdr.streamId, BigInt(vec.stream_id));
      assert.equal(hdr.requestId, BigInt(vec.request_id));
      const secs = decodeSections(raw.subarray(40), { knownSectionIds: [SectionID.Error] });
      assert.equal(secs.length, 1);
      const errSec = decodeErrorSection(secs[0].payload);
      assert.equal(errSec.code, vec.error_code);
      assert.equal(errSec.retryable, vec.retryable);
      assert.equal(errSec.message, vec.message);
    });
  });
});
