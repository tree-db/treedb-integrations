from __future__ import annotations

import json
import unittest

import _support
from treedb_client._native import (
    _HEADER,
    _MAX_FRAME,
    _MAX_SECTIONS,
    _decode_collection_ref,
    _decode_error_section,
    _decode_header,
    _decode_vector,
    _encode_collection_ref,
    _encode_header,
    _raise_error_frame_payload,
    _read_uint,
    _section,
    _section_items,
    _sections,
    _uint,
    _vector,
)
from treedb_client.errors import TreeDBProtocolError

VECTORS_PATH = _support.REPO_ROOT / "conformance" / "tdb1" / "vectors.json"


class TDB1ConformanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.vectors = json.loads(VECTORS_PATH.read_text(encoding="utf-8"))

    def test_protocol_metadata_and_client_defaults(self) -> None:
        proto = self.vectors["protocol"]
        self.assertEqual(self.vectors["schema_version"], 1)
        self.assertEqual(proto["magic"], "TDB1")
        self.assertEqual(proto["version_major"], 1)
        self.assertEqual(proto["version_minor"], 1)
        self.assertEqual(proto["header_len"], 40)
        self.assertEqual(_HEADER.size, 40)
        self.assertEqual(_MAX_FRAME, 16 << 20)
        self.assertEqual(_MAX_SECTIONS, 64)

    def test_uvarint_valid_vectors(self) -> None:
        for vec in self.vectors["uvarint_valid"]:
            with self.subTest(name=vec["name"]):
                want_value = int(vec["value"])
                want_bytes = bytes.fromhex(vec["hex"])
                self.assertEqual(_uint(want_value), want_bytes)
                got_value, consumed = _read_uint(want_bytes, 0)
                self.assertEqual(got_value, want_value)
                self.assertEqual(consumed, len(want_bytes))

    def test_uvarint_invalid_vectors(self) -> None:
        for vec in self.vectors["uvarint_invalid"]:
            with self.subTest(name=vec["name"]):
                raw = bytes.fromhex(vec["hex"])
                with self.assertRaises(TreeDBProtocolError) as caught:
                    _read_uint(raw, 0)
                self.assertEqual(caught.exception.native_error_code, vec["expected_wire_error_code"])

    def test_headers_valid_vectors(self) -> None:
        for vec in self.vectors["headers_valid"]:
            with self.subTest(name=vec["name"]):
                hdr = vec["header"]
                want_bytes = bytes.fromhex(vec["hex"])
                self.assertEqual(len(want_bytes), 40)
                encoded = _encode_header(
                    hdr["frame_type"],
                    int(hdr["body_len"]),
                    request_id=int(hdr["request_id"]),
                    stream_id=int(hdr["stream_id"]),
                    flags=hdr["flags"],
                    version_major=hdr["version_major"],
                    version_minor=hdr["version_minor"],
                )
                self.assertEqual(encoded, want_bytes)
                decoded = _decode_header(want_bytes, max_frame_size=vec["max_frame_size"])
                self.assertEqual(
                    decoded,
                    (
                        hdr["version_major"],
                        hdr["version_minor"],
                        hdr["frame_type"],
                        hdr["flags"],
                        int(hdr["stream_id"]),
                        int(hdr["request_id"]),
                        int(hdr["body_len"]),
                    ),
                )
                if vec["max_frame_size"] == _MAX_FRAME:
                    self.assertEqual(_decode_header(want_bytes), decoded)

    def test_headers_invalid_vectors(self) -> None:
        for vec in self.vectors["headers_invalid"]:
            with self.subTest(name=vec["name"]):
                raw = bytes.fromhex(vec["hex"])
                with self.assertRaises(TreeDBProtocolError) as caught:
                    _decode_header(raw, max_frame_size=vec["max_frame_size"])
                self.assertEqual(caught.exception.native_error_code, vec["expected_wire_error_code"])
                if vec["max_frame_size"] == _MAX_FRAME:
                    with self.assertRaises(TreeDBProtocolError) as default_caught:
                        _decode_header(raw)
                    self.assertEqual(default_caught.exception.native_error_code, vec["expected_wire_error_code"])

    def test_byte_vectors_valid(self) -> None:
        for vec in self.vectors["byte_vectors_valid"]:
            with self.subTest(name=vec["name"]):
                items = [bytes.fromhex(item_hex) for item_hex in vec["items_hex"]]
                want_bytes = bytes.fromhex(vec["hex"])
                self.assertEqual(_vector(items), want_bytes)
                self.assertEqual(_decode_vector(want_bytes), items)
                self.assertEqual(_decode_vector(want_bytes, len(items)), items)

    def test_byte_vectors_invalid(self) -> None:
        for vec in self.vectors["byte_vectors_invalid"]:
            with self.subTest(name=vec["name"]):
                raw = bytes.fromhex(vec["hex"])
                kwargs = {}
                if "max_items" in vec:
                    kwargs["max_items"] = vec["max_items"]
                if "max_bytes" in vec:
                    kwargs["max_bytes"] = vec["max_bytes"]
                with self.assertRaises(TreeDBProtocolError) as caught:
                    _decode_vector(raw, **kwargs)
                self.assertEqual(caught.exception.native_error_code, vec["expected_wire_error_code"])

    def test_sections_valid(self) -> None:
        for vec in self.vectors["sections_valid"]:
            with self.subTest(name=vec["name"]):
                raw = bytes.fromhex(vec["hex"])
                known = set(vec["known_section_ids"])
                items = _section_items(
                    raw,
                    max_sections=vec["max_sections"],
                    max_section_len=vec["max_section_len"],
                )
                self.assertEqual(len(items), len(vec["sections"]))
                reencoded = bytearray()
                for (got_id, got_flags, got_payload), want_sec in zip(items, vec["sections"]):
                    want_payload = bytes.fromhex(want_sec["payload_hex"])
                    self.assertEqual(got_id, want_sec["id"])
                    self.assertEqual(got_flags, want_sec["flags"])
                    self.assertEqual(got_payload, want_payload)
                    reencoded.extend(_section(got_id, got_payload, critical=bool(got_flags & 1)))
                self.assertEqual(bytes(reencoded), raw)

                section_map = _sections(
                    raw,
                    known,
                    max_sections=vec["max_sections"],
                    max_section_len=vec["max_section_len"],
                )
                for want_sec in vec["sections"]:
                    if want_sec["unknown"]:
                        self.assertNotIn(want_sec["id"], section_map)
                    else:
                        self.assertEqual(section_map[want_sec["id"]], bytes.fromhex(want_sec["payload_hex"]))

    def test_sections_invalid(self) -> None:
        for vec in self.vectors["sections_invalid"]:
            with self.subTest(name=vec["name"]):
                raw = bytes.fromhex(vec["hex"])
                known = set(vec["known_section_ids"])
                with self.assertRaises(TreeDBProtocolError) as caught:
                    _sections(
                        raw,
                        known,
                        max_sections=vec["max_sections"],
                        max_section_len=vec["max_section_len"],
                    )
                self.assertEqual(caught.exception.native_error_code, vec["expected_wire_error_code"])

    def test_collection_refs(self) -> None:
        for vec in self.vectors["collection_refs"]:
            with self.subTest(name=vec["name"]):
                want_payload = bytes.fromhex(vec["payload_hex"])
                if vec["kind"] == "name":
                    encoded = _encode_collection_ref(name=vec["collection_name"])
                    self.assertEqual(encoded, want_payload)
                    self.assertEqual(_decode_collection_ref(want_payload), ("name", vec["collection_name"]))
                elif vec["kind"] == "handle":
                    handle = int(vec["handle"])
                    encoded = _encode_collection_ref(handle=handle)
                    self.assertEqual(encoded, want_payload)
                    self.assertEqual(_decode_collection_ref(want_payload), ("handle", handle))
                else:
                    self.fail(f"unexpected collection_ref kind {vec['kind']!r}")

    def test_wire_frames(self) -> None:
        frames = self.vectors["wire_frames"]

        for key in ("hello_request", "ping_request", "pong_response"):
            with self.subTest(frame=key):
                spec = frames[key]
                want = bytes.fromhex(spec["hex"])
                encoded = _encode_header(
                    spec["frame_type"],
                    0,
                    stream_id=int(spec["stream_id"]),
                    request_id=int(spec["request_id"]),
                )
                self.assertEqual(encoded, want)
                decoded = _decode_header(want)
                self.assertEqual(decoded[2], spec["frame_type"])
                self.assertEqual(decoded[4], int(spec["stream_id"]))
                self.assertEqual(decoded[5], int(spec["request_id"]))
                self.assertEqual(decoded[6], 0)

        with self.subTest(frame="get_many_v1_request"):
            spec = frames["get_many_v1_request"]
            want = bytes.fromhex(spec["hex"])
            body = (
                _section(1, _uint(spec["command_id"]) + _uint(spec["command_version"]) + b"\x00")
                + _section(100, _encode_collection_ref(name=spec["collection"]))
                + _section(102, _vector([item.encode("utf-8") for item in spec["ids"]]))
            )
            encoded = _encode_header(
                spec["frame_type"],
                len(body),
                stream_id=int(spec["stream_id"]),
                request_id=int(spec["request_id"]),
            ) + body
            self.assertEqual(encoded, want)
            hdr = _decode_header(want[:40])
            self.assertEqual(hdr[6], len(body))
            secs = _sections(want[40:], {1, 100, 102})
            self.assertEqual(_decode_collection_ref(secs[100]), ("name", spec["collection"]))
            self.assertEqual([b.decode("utf-8") for b in _decode_vector(secs[102])], spec["ids"])

        with self.subTest(frame="get_many_v2_request"):
            spec = frames["get_many_v2_request"]
            want = bytes.fromhex(spec["hex"])
            body = (
                _section(1, _uint(spec["command_id"]) + _uint(spec["command_version"]) + b"\x00")
                + _section(100, _encode_collection_ref(name=spec["collection"]))
                + _section(102, _vector([item.encode("utf-8") for item in spec["ids"]]))
                + _section(133, _uint(int(spec["expected_generation"])))
                + _section(4, _uint(int(spec["deadline_unix_nanos"])))
            )
            encoded = _encode_header(
                spec["frame_type"],
                len(body),
                stream_id=int(spec["stream_id"]),
                request_id=int(spec["request_id"]),
            ) + body
            self.assertEqual(encoded, want)
            hdr = _decode_header(want[:40])
            self.assertEqual(hdr[6], len(body))
            secs = _sections(want[40:], {1, 4, 100, 102, 133})
            self.assertEqual(_decode_collection_ref(secs[100]), ("name", spec["collection"]))
            self.assertEqual([b.decode("utf-8") for b in _decode_vector(secs[102])], spec["ids"])
            gen, offset = _read_uint(secs[133], 0)
            self.assertEqual((gen, offset), (int(spec["expected_generation"]), len(secs[133])))
            deadline, offset = _read_uint(secs[4], 0)
            self.assertEqual((deadline, offset), (int(spec["deadline_unix_nanos"]), len(secs[4])))

        with self.subTest(frame="error_frame_hello_required"):
            spec = frames["error_frame_hello_required"]
            raw = bytes.fromhex(spec["hex"])
            hdr = _decode_header(raw[:40])
            self.assertEqual(hdr[2], spec["frame_type"])
            self.assertEqual(hdr[5], int(spec["request_id"]))
            self.assertEqual(hdr[6], len(raw) - 40)
            secs = _sections(raw[40:], {2})
            code, retryable, message = _decode_error_section(secs[2])
            self.assertEqual(code, spec["error_code"])
            self.assertEqual(retryable, spec["retryable"])
            self.assertEqual(message, spec["message"])
            with self.assertRaises(TreeDBProtocolError) as caught:
                _raise_error_frame_payload(raw[40:])
            self.assertEqual(caught.exception.native_error_code, spec["error_code"])
            self.assertIn(spec["message"], str(caught.exception))


if __name__ == "__main__":
    unittest.main()
