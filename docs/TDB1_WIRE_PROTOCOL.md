# TDB1 v1.1 Binary Wire Protocol Specification

This document is the frozen wire specification for the TreeDB native binary framing and section-envelope protocol (`TDB1` v1.1). It is pinned to the Go reference implementation in [`tree-db/treedb`](https://github.com/tree-db/treedb) (`internal/nativewire/` and `protocol/nativewire/`) and verified against Go `treedb.dev/protocol/nativewire` by [`conformance/tdb1/`](../conformance/tdb1/).

> **Status:** Pre-alpha (`TDB1` v1.1). Cross-language SDKs (`treedb-client` Python, `@treedb/client` TypeScript, `postgres-fdw`) and conformance tests MUST implement the exact byte layouts, varint rules, and bounds checks defined here.

---

## 1. Transport & Fixed 40-Byte Frame Header

`TDB1` runs over a bidirectional byte stream (typically TCP, `net.Pipe()`, or Unix domain socket). Every message on the wire is a single frame consisting of a **fixed 40-byte little-endian header** immediately followed by `body_len` payload bytes.

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    magic = "TDB1" (4 bytes)                   |  [0..3]
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       header_len = 40         |      version_major = 1        |  [4..7]
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|       version_minor = 1       |          frame_type           |  [8..11]
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         flags (uint32)                        |  [12..15]
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                      stream_id (uint64)                       +  [16..23]
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                     request_id (uint64)                       +  [24..31]
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
+                      body_len (uint64)                        +  [32..39]
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    body (body_len bytes) ...                  |  [40..40+body_len-1]
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### Header Field Definitions

All multi-byte integer fields in the header are **unsigned little-endian**:

| Offset | Size | Field | Type | Value / Rules |
| --- | --- | --- | --- | --- |
| `0..3` | 4 B | `magic` | `[4]byte` | Literal ASCII `"TDB1"` (`0x54 0x44 0x42 0x31`) |
| `4..5` | 2 B | `header_len` | `uint16` | Must equal `40` (`0x28 0x00`) in v1.1 |
| `6..7` | 2 B | `version_major` | `uint16` | Must equal `1` (`0x01 0x00`) |
| `8..9` | 2 B | `version_minor` | `uint16` | Must equal `1` (`0x01 0x00`) |
| `10..11` | 2 B | `frame_type` | `uint16` | Frame type enum `1..10` (see table below) |
| `12..15` | 4 B | `flags` | `uint32` | Bitfield (lower 16 bits required, upper 16 bits optional) |
| `16..23` | 8 B | `stream_id` | `uint64` | Logical stream identifier (`0` for non-streaming calls) |
| `24..31` | 8 B | `request_id` | `uint64` | Client-assigned correlation ID echoed by the server |
| `32..39` | 8 B | `body_len` | `uint64` | Exact byte length of the frame body following byte 39 |

> **64-Bit Integer Precision Note (JavaScript / TypeScript):** `stream_id`, `request_id`, `body_len`, and all `uvarint` wire integers are full 64-bit unsigned integers (`0 .. 2^64 - 1`). Runtimes whose default numeric type is IEEE-754 `float64` (such as JavaScript `number`, which loses integer precision above `2^53 - 1 = 9007199254740991`) **MUST** use `BigInt` (e.g., `DataView.prototype.getBigUint64` / `setBigUint64`) for 64-bit header and varint fields.

### Frame Types (`uint16`)

| Code | Name | Direction | Purpose |
| --- | --- | --- | --- |
| `1` | `HELLO` | Client → Server | Session handshake and optional compression negotiation |
| `2` | `HELLO_OK` | Server → Client | Handshake acknowledgment and server capability map |
| `3` | `REQUEST` | Client → Server | Command request containing `SectionCommandHeader` + command sections |
| `4` | `RESPONSE` | Server → Client | Successful command response sections |
| `5` | `DATA` | Bidirectional | Streaming data frame (reserved for streaming commands) |
| `6` | `ERROR` | Server → Client | Command or protocol error carrying `SectionError (2)` |
| `7` | `CANCEL` | Client → Server | Best-effort in-flight request cancellation |
| `8` | `PING` | Client → Server | Liveness probe |
| `9` | `PONG` | Server → Client | Liveness response echoing `stream_id` and `request_id` |
| `10` | `GOAWAY` | Bidirectional | Graceful connection shutdown |

Values `0` or `> 10` are invalid and MUST be rejected with `ErrInvalidCommand (6)`.

### Frame Flags (`uint32`)

- **Required-flags mask:** `0x0000ffff` (bits `0..15`). Any bit set in `flags & 0x0000ffff` that is not known to the decoder MUST be rejected with `ErrUnsupportedFeature (3)`.
- **Known required flags:**
  - `FrameFlagCompressed = 1 << 0` (`0x00000001`): Indicates the frame body uses the compressed frame envelope below.
- **Optional flags mask:** `0xffff0000` (bits `16..31`). Unrecognized optional bits are ignored by v1.1 decoders. Networked SDK clients send `flags = 0` unless compression is explicitly negotiated and active.

#### Compressed Frame Body Envelope (`FrameFlagCompressed = 1`)

When `FrameFlagCompressed` is set (only permitted on `REQUEST`/`RESPONSE` frames after compression codec negotiation in `HELLO`/`HELLO_OK`; never permitted on `HELLO`):

```text
[codec: uint8][uncompressed_len: uvarint][compressed_bytes...]
```

- `codec`: `1 = zstd`, `2 = snappy`, `3 = zlib` (`0 = none` is invalid in a compressed envelope).
  - Codec `2` (`snappy`) uses an **unframed raw Snappy block** (`s2.EncodeSnappy` / `s2.DecodedLen`, not the Snappy framed stream format), and its internal Snappy decoded length MUST equal the outer `TDB1` `uncompressed_len`.
- Decoders MUST validate `uncompressed_len <= max_frame_size - 40` **before** allocating or decompressing, and verify that the decompressed output length equals `uncompressed_len` with no trailing bytes.

### Header Validation Order, Stages & Connection Disposition

Decoders MUST validate fixed headers structurally **before** reading `body_len` bytes from the stream (pre-read stage, steps 1–8):

1. Fewer than 40 bytes available → `ErrMalformedFrame (1)`
2. `magic != "TDB1"` → `ErrMalformedFrame (1)`
3. `header_len < 40` → `ErrMalformedFrame (1)`
4. `header_len > max_header_len` (`40`) → `ErrResourceExhausted (16)` (or `ErrUnsupportedFeature (3)` for unnegotiated extended headers if `max_header_len > 40`)
5. `frame_type < 1 || frame_type > 10` → `ErrInvalidCommand (6)`
6. `(flags & 0x0000ffff) &^ 0x00000001 != 0` → `ErrUnsupportedFeature (3)`
7. `uint64(header_len) + body_len` overflows `uint64` (`total < body_len`) → `ErrMalformedFrame (1)`
8. `uint64(header_len) + body_len > max_frame_size` → `ErrResourceExhausted (16)`

After reading the full `body_len` bytes from the stream, the Go server's `handleFrame` validates protocol version:

9. `version_major != 1 || version_minor != 1` → `ErrUnsupportedVersion (2)`

#### Connection Disposition by Validation Stage (Go `nativewire.Server`)

| Validation Stage | Failure Condition | Wire Response | Connection Action |
| --- | --- | --- | --- |
| Pre-read header decode (steps 1–8) or body I/O truncation | Bad magic, invalid `header_len`, unknown `frame_type`, unknown required flag, `uint64` overflow, `> max_frame_size`, or short/incomplete body | None (framing boundaries untrusted) | Close connection immediately |
| Post-read version check (step 9) | `version_major != 1 \|\| version_minor != 1` | `ERROR` (`ErrUnsupportedVersion = 2`) | Close connection (`errGoaway`) |
| `REQUEST` section envelope decode | `ErrMalformedFrame (1)` in `DecodeSections` (truncated/non-minimal varint, section length exceeds body) | `ERROR` (`ErrMalformedFrame = 1`) | Close connection (`errGoaway`) |
| Frame compression & command-payload/schema validation | Compressed `HELLO`, unnegotiated compression, corrupt compressed body, `max_sections` / `max_section_len`, unknown critical section, duplicate singleton section, invalid command payload | `ERROR` (matching wire code) | Keep connection open |

---

## 2. Protocol Default Limits vs. Networked SDK Client Caps

The Go server defaults (`internal/nativewire/limits.go`) and stricter networked SDK client caps (`treedb-client` Python and `@treedb/client` TypeScript) are both defined below:

| Limit | Go Server Default (`internal/nativewire/limits.go`) | Networked SDK Client Default Cap | Notes |
| --- | --- | --- | --- |
| `max_frame_size` | `64 MiB` (`67,108,864` B) | `16 MiB` (`16,777,216` B) | Includes 40-byte header. Clients negotiate `min(client_cap, server_max_frame_size)` from `HELLO_OK`. |
| `max_header_len` | `40` B | `40` B | Fixed v1.1 header length. |
| `max_section_len` | `16 MiB` (`16,777,216` B) | Bounded by `max_frame_size` (`16 MiB`) | Single section payload limit. |
| `max_sections` | `1024` | `64` | Maximum sections per frame body. |
| `max_byte_vector_items` | `1,048,576` (`1 << 20`) | `1,048,576` (`1 << 20`) | Maximum items in a `byte_vector`. |
| `max_byte_vector_bytes` | `64 MiB` (`67,108,864` B) | Bounded by `max_frame_size` | Maximum total payload bytes in a `byte_vector`. |
| `max_deterministic_name` | `128` B | `128` B | Maximum UTF-8 byte length for index / filter field names. |
| `max_string_map_entries` | `4096` (`protocol/nativewire/codec.go`) | `64` (capabilities map in `HELLO_OK`) | Server allows up to 4096 map entries; SDKs cap capability maps at 64. |

---

## 3. Primitive Encodings

### 3.1 Minimal Unsigned LEB128 (`uvarint`)

Unsigned 64-bit integers in section envelopes and command payloads use **canonical (minimal) unsigned LEB128**:

- 7 data bits per byte (LSB first); bit 7 (`0x80`) is `1` on all bytes except the final byte.
- Maximum length is **10 bytes** for `uint64`.
- If a 10th byte is present (`shift == 63`), its value MUST be `<= 0x01` (otherwise `uint64` overflow → `ErrMalformedFrame`).
- **Canonical / minimal rule:** If the encoding has more than 1 byte (`len > 1`), the final byte MUST NOT be `0x00` (e.g., `0x80 0x00` for `0` is non-minimal and MUST be rejected with `ErrMalformedFrame`).
- **Truncation rule:** Reaching the end of the buffer while bit 7 is `1` (or on an empty buffer) MUST be rejected with `ErrMalformedFrame`.

### 3.2 Signed ZigZag Varint (`varint`)

Signed 64-bit integers (used for `int64` scalar filter values and metadata fields) use ZigZag mapping over minimal `uvarint`:

- Encode: `u = (uint64(v) << 1) ^ uint64(v >> 63)` (arithmetic right shift), then encode `u` as minimal `uvarint`.
- Decode: decode minimal `uvarint` `u`, then `v = int64(u >> 1) ^ -int64(u & 1)`.

### 3.3 Length-Prefixed Byte Strings (`bytes` / `string`)

```text
[len: uvarint][raw_bytes: len bytes]
```

Decoders MUST check `len <= remaining_bytes` before slicing. When a field is specified as a UTF-8 `string`, strict UTF-8 validation is required where noted.

### 3.4 Booleans (`bool`)

Encoded as a single byte: `0x00` = `false`, `0x01` = `true`. Generic boolean fields MUST reject any value `> 1` with `ErrMalformedFrame (1)`. As a command-level exception, dense-filter boolean leaves (`SectionDenseSearchRequest (129)`, `value_tag = 2`) reject a boolean byte `> 1` or any operator other than `==` with `ErrInvalidCommand (6)`.

### 3.5 Byte Vectors (`byte_vector`)

A `byte_vector` encodes an ordered array of `count` byte slices with a contiguous length table followed by concatenated item payloads (enabling zero-copy slicing):

```text
[count: uvarint]
[len_0: uvarint][len_1: uvarint]...[len_{count-1}: uvarint]
[item_0: len_0 bytes][item_1: len_1 bytes]...[item_{count-1}: len_{count-1} bytes]
```

Decoder invariants:
1. `count <= max_byte_vector_items` (`ErrResourceExhausted` otherwise).
2. `count <= remaining_bytes` after reading `count` (each length occupies at least 1 byte; `ErrMalformedFrame` otherwise).
3. For each `len_i`: reject `len_i > max_byte_vector_bytes`, `uint64` addition overflow (`ErrMalformedFrame`), or running sum `> max_byte_vector_bytes` (`ErrResourceExhausted`).
4. After reading all `count` lengths, `sum(len_i)` MUST **exactly equal** the remaining bytes in the buffer (both truncation and trailing bytes are rejected with `ErrMalformedFrame`).

### 3.6 String Maps (`string_map`)

Used for `SectionCapabilitySet (3)` and `SectionResponseMeta (11)`:

```text
[count: uvarint]
(count times: [key: string][value: string])
```

- Encoders sort keys in lexicographical UTF-8 byte order for deterministic wire output.
- Decoders MUST reject trailing bytes after reading `count` pairs (`ErrMalformedFrame`).
- Networked SDK decoders also reject duplicate keys (`TreeDBProtocolError`).

---

## 4. Section Envelope & Duplicate-Section Semantics

Frame bodies consist of zero or more concatenated section envelopes with no delimiter or trailing padding:

```text
Section := [section_id: uvarint][section_flags: uvarint][payload_len: uvarint][payload: payload_len bytes]
```

### Section Flags (`uvarint`)

| Bit | Mask | Constant | Meaning |
| --- | --- | --- | --- |
| `0` | `0x01` | `SectionFlagCritical` | If set on an unrecognized `section_id`, the receiver MUST reject the frame with `ErrUnsupportedFeature (3)`. If clear (`0`), unrecognized sections are skipped for forward compatibility. |
| `1..63` | `~0x01` | Reserved | MUST be `0`. Any non-zero reserved bit MUST be rejected with `ErrUnsupportedFeature (3)`. |

### Section Bounds Checks

1. Reject if section count exceeds `max_sections` (`ErrResourceExhausted (16)`).
2. Reject if `section_flags & ~1 != 0` (`ErrUnsupportedFeature (3)`).
3. Reject if `payload_len > max_section_len` (`ErrResourceExhausted (16)`).
4. Reject if `payload_len > remaining_body_bytes` (`ErrMalformedFrame (1)`).

### Duplicate-Section Rules

- Go's low-level tokenizer (`internal/nativewire.DecodeSections`) tokenizes raw section envelopes into a slice `[]Section` (enforcing `max_sections` across all envelopes) and delegates duplicate checking to the **command schema** (`internal/nativewire/schema.go`) and **response decoder** (`protocol/nativewire/codec.go:singletonSection`) layer.
- Duplicate-ID rejection applies to **recognized singleton schema sections** (a command schema permits repeated recognized `section_id`s only when `SectionRule.Repeatable == true`, and no registered v1.1 command sets `Repeatable: true`).
- **Unknown sections:** Unknown critical sections (`flags == 1`) are rejected with `ErrUnsupportedFeature (3)`. Unknown non-critical sections (`flags == 0`) are skipped **before** schema duplicate tracking (while still counting toward `max_sections`), so repeated unknown non-critical section IDs (e.g., two `id=999, flags=0` sections) are valid and ignored on Go servers. Recognized singleton sections MUST NOT be duplicated (`ErrInvalidCommand (6)` on Go servers; protocol error in SDK clients).

### Core Section ID Registry

| Section ID | Constant | Typical Flags | Usage |
| --- | --- | --- | --- |
| `1` | `SectionCommandHeader` | `0` | Required singleton command selector in `REQUEST` |
| `2` | `SectionError` | `0` | Required error descriptor in `ERROR` |
| `3` | `SectionCapabilitySet` | `0` | `string_map` capabilities in `HELLO` / `HELLO_OK` |
| `4` | `SectionDeadline` | `0` | `uvarint` Unix deadline timestamp in nanoseconds |
| `5` | `SectionTraceContext` | `0` | Optional trace propagation |
| `6` | `SectionAckPolicy` | `0` | `uvarint` durability ack policy (`1..4`) |
| `7` | `SectionConsistencyPolicy` | `0` | `uvarint` read consistency policy (`1..4`) |
| `8` | `SectionIdempotencyKey` | `0` | Replicated command idempotency key |
| `9` | `SectionChecksum` | `0` | Optional payload checksum |
| `10` | `SectionCompression` | `0` | 1-byte compression codec negotiation in `HELLO` / `HELLO_OK` |
| `11` | `SectionResponseMeta` | `0` | `string_map` response metadata (`GOAWAY`, `Stats`, read metadata) |
| `12` | `SectionCursorMeta` | `0` | Cursor pagination metadata |
| `100` | `SectionCollectionRef` | `0` | Collection/index reference (`0x01 \|\| name` or `0x02 \|\| uvarint(handle)`) |
| `101` | `SectionDocumentFormat` | `0` | `uvarint` (`0=default, 1=JSON, 2=BSON, 3=TemplateV1`) |
| `102` | `SectionDocumentIDs` | `0` | `byte_vector` of document IDs |
| `103` | `SectionDocuments` | `0` | `byte_vector` of encoded documents |
| `116` | `SectionPresenceBitmap` | `0` | Packed presence bitset for `CommandGetMany` responses |
| `129` | `SectionDenseSearchRequest` | `0` | Dense vector search query + filter payload |
| `130` | `SectionDenseSearchResponse` | `0` | Dense vector search route proof, counters, and `float64` scores |
| `131` | `SectionTypedUpsertRequest` | `0` | Typed columnar upsert batch carrier |
| `132` | `SectionTypedUpsertResponse` | `0` | Typed upsert generation + row counts |
| `133` | `SectionExpectedGeneration` | `0` | `uvarint` positive expected index generation (`CommandGetMany` v2) |
| `134` | `SectionDenseSearchWork` | `1` (critical) | 38-`uvarint` dense execution work proof (v2/v3, diagnostic v4) |
| `135` | `SectionDenseSearchQuantizedOptions` | `1` (critical) | Quantized rerank options for `CommandDenseVectorSearch` v3 |
| `136` | `SectionDenseSearchScorePlaneProof` | `1` (critical) | Quantized score-plane proof (v3 wire v1; diagnostic v4 wire v2) |
| `137` | `SectionDenseSearchNormalizedOptions` | `1` (critical) | Normalized representation options for `CommandDenseVectorSearch` v4 |
| `138` | `SectionDenseSearchRouteIdentity` | `1` (critical) | Normalized dense route receipt for `CommandDenseVectorSearch` v4 |
| `139` | `SectionDenseSearchDiagnostics` | `1` (critical) | Opt-in diagnostics flag (`uvarint(1)`) for `CommandDenseVectorSearch` v4 |
| `140` | `SectionSourceDeleteIDs` | `0` | `byte_vector` of IDs to delete in `CommandTypedSourceReplace` |
| `141` | `SectionSourceReplaceResponse` | `0` | Generation, deleted count, and inserted count |
| `142` | `SectionTypedMetadataUpdateRequest` | `0` | Strict UTF-8 JSON carrier for `CommandTypedMetadataUpdate` |
| `143` | `SectionTypedMetadataUpdateResponse` | `0` | Generation, matched count, and modified count |

---

## 5. Connection Lifecycle & Control Frames

### 5.1 `HELLO (1)` / `HELLO_OK (2)`

Clients MUST complete a `HELLO` handshake before sending any `REQUEST (3)` frame. Sending `REQUEST` before `HELLO` returns `ERROR` with `ErrInvalidCommand (6)` (`"hello required before request"`).

- **Client `HELLO`:** `frame_type = 1`, `flags = 0` (`FrameFlagCompressed` is forbidden on `HELLO`), `body` is either empty (`body_len = 0`) or contains optional `SectionCapabilitySet (3)`, `SectionTraceContext (5)`, and/or `SectionCompression (10)` (1-byte codec: `0=none, 1=zstd, 2=snappy, 3=zlib`).
- **Server `HELLO_OK`:** `frame_type = 2`, echoes `stream_id` and `request_id`, carries `SectionCapabilitySet (3)` (`string_map`) and (when compression was negotiated) `SectionCompression (10)`.

Standard `HELLO_OK` capability keys emitted by `treedb.dev/protocol/nativewire`:

| Capability Key | Example Value | Meaning |
| --- | --- | --- |
| `protocol` | `"treedb-native-wire"` | Protocol identifier (SDKs MUST verify exact match) |
| `protocol_major` | `"1"` | Negotiated major version |
| `protocol_minor` | `"1"` | Negotiated minor version |
| `connection_id` | `"1"` | Server-assigned monotonic connection ID |
| `default_ack_policy` | `"1"` | Server default `AckPolicy` (`1=visible, 2=flushed, 3=synced, 4=raft_committed`) |
| `max_frame_size` | `"67108864"` | Server maximum frame size in bytes (including 40-byte header) |
| `compressions` | `"zstd,snappy,zlib"` | Supported body compression codecs |
| `get_many_versions` | `"1,2"` | Comma-separated supported `CommandGetMany` versions |
| `typed_document_upsert_versions` | `"1"` | Advertised when `DocumentService` is configured |
| `typed_source_replace_versions` | `"1"` | Advertised when `DocumentService` is configured |
| `typed_metadata_update_versions` | `"1"` | Advertised when `DocumentService` is configured |
| `dense_vector_search_versions` | `"2,3,4,5"` | Advertised when `DocumentService` is configured |

### 5.2 `PING (8)` / `PONG (9)`

- **Client `PING`:** `frame_type = 8`, `flags = 0`, `body_len = 0` (accepted before or after `HELLO`).
- **Server `PONG`:** `frame_type = 9`, `flags = 0`, `body_len = 0`, echoing `stream_id` and `request_id`.

### 5.3 `GOAWAY (10)`

- **Client `GOAWAY`:** `frame_type = 10`, `body_len = 0`.
- **Server `GOAWAY`:** `frame_type = 10`, echoes `stream_id` and `request_id`, carries `SectionResponseMeta (11)` containing `string_map{"last_accepted_request_id": "<u64>"}`, then closes the connection.

### 5.4 `ERROR (6)`

- `frame_type = 6`, echoes `stream_id` and `request_id`.
- Contains `SectionError (2)` (`flags = 0`):

```text
SectionErrorPayload := [code: uvarint][retryable: uint8 (0 or 1)][message: string]
```

No trailing bytes are allowed after `message`. On typed dense search errors (v2/v3 or diagnostic v4), the `ERROR` frame may also carry critical `SectionDenseSearchWork (134)` and (v3 / quantized diagnostic v4) critical `SectionDenseSearchScorePlaneProof (136)`.

#### Wire Error Code Registry (`internal/nativewire/types.go`)

| Code | Constant | Retryable Hint (default) | Meaning |
| --- | --- | --- | --- |
| `1` | `ErrMalformedFrame` | `false` | Truncated, non-minimal varint, bad magic/length, or trailing bytes |
| `2` | `ErrUnsupportedVersion` | `false` | Unsupported protocol or command version |
| `3` | `ErrUnsupportedFeature` | `false` | Unknown required flag, unknown critical section, or unconfigured service |
| `4` | `ErrAuthRequired` | `false` | Authentication required |
| `5` | `ErrPermissionDenied` | `false` | Permission denied |
| `6` | `ErrInvalidCommand` | `false` | Unknown frame/command, missing/duplicate section, or invalid arguments |
| `7` | `ErrCollectionNotFound` | `false` | Collection or handle does not exist |
| `8` | `ErrIndexNotFound` | `false` | Index does not exist |
| `9` | `ErrDuplicateDocumentID` | `false` | Duplicate document ID within batch |
| `10` | `ErrDocumentExists` | `false` | Insert collision on existing document |
| `11` | `ErrUniqueIndexConflict` | `false` | Unique secondary index constraint violated |
| `12` | `ErrCatalogVersionMismatch` | `false` | Catalog version guard failed |
| `13` | `ErrReadOnly` | `false` | Read-only node or non-leader redirect |
| `14` | `ErrTimeout` | `true` | Request deadline exceeded |
| `15` | `ErrCanceled` | `true` | Request or connection canceled |
| `16` | `ErrResourceExhausted` | `true` | Frame/section/in-flight/capacity limit exceeded |
| `17` | `ErrInternal` | `false` | Internal server error |
| `18` | `ErrDurabilityUnavailable` | `true` (unless recovery required) | Durability/admission unavailable or recovery required |
| `19` | `ErrConsistencyUnavailable` | `true` | Consistency contract or index unavailable |
| `20` | `ErrCursorNotFound` | `false` | Cursor ID unknown or expired |
| `21` | `ErrCatalogChanged` | conditional | Index generation/schema changed or concurrent modification |
| `22` | `ErrIdempotencyConflict` | `false` | Conflicting payload for reused idempotency key |
| `23` | `ErrCommitAmbiguous` | `false` | Mutation publication outcome is ambiguous (never blindly replay) |

---

## 6. Core Command Payloads

Every `REQUEST (3)` frame MUST contain exactly one `SectionCommandHeader (1)` (`flags = 0`):

```text
SectionCommandHeader := [command_id: uvarint][version: uvarint][command_flags: uvarint]
```

No trailing bytes are allowed. Standard command flags (`internal/nativewire/command.go`): `1 << 0` (`CommandFlagOmitResultIDs`), `1 << 1` (`CommandFlagOmitResponseMeta`), `1 << 2` (`CommandFlagIncludeDocuments`). Unrecognized or disallowed flags for a given command are rejected with `ErrUnsupportedFeature (3)`.

### 6.1 `SectionCollectionRef (100)`

Identifies a target collection (or document-service index in `CommandGetMany` v2) by name or open handle (`protocol/nativewire/metadata.go:38-49`):

- **By name (tag `0x01`):**
  ```text
  [0x01][utf8_collection_name_bytes...]
  ```
  > **CRITICAL WIRE DETAIL:** There is **NO** inner `uvarint` length prefix after the `0x01` tag byte. The UTF-8 collection name spans the entire remainder of the `SectionCollectionRef` payload (`len(name) == payload_len - 1`).
- **By handle (tag `0x02`):**
  ```text
  [0x02][handle: uvarint]
  ```
  No trailing bytes are permitted after `uvarint(handle)`.

### 6.2 `SectionDeadline (4)`

```text
[deadline_unix_nanos: uvarint]
```

Must be a positive Unix timestamp in nanoseconds (exact `uvarint`, no trailing bytes). Required on `CommandGetMany` v2, `CommandTypedDocumentUpsert`, `CommandTypedSourceReplace`, `CommandTypedMetadataUpdate`, and `CommandDenseVectorSearch`.

### 6.3 `CommandGetMany` (`command_id = 50`)

#### Version 1 — Generic Collection Fetch (`get_many_versions` includes `"1"`)

- **Request sections:**
  - `SectionCommandHeader (1)`: `[uvarint(50), uvarint(1), uvarint(0)]`
  - `SectionCollectionRef (100)`: name (`0x01 || name`) or handle (`0x02 || uvarint(handle)`)
  - `SectionDocumentIDs (102)`: `byte_vector` of requested document IDs
  - *(Optional)* `SectionConsistencyPolicy (7)`: `uvarint(1..4)`
- **Response sections:**
  - `SectionPresenceBitmap (116)`: `ceil(len(ids) / 8)` bytes. Bit `i` is `payload[i/8] & (1 << (i%8))` (`1` = document present, `0` = missing).
  - `SectionDocuments (103)`: `byte_vector` with `count == len(ids)`. Missing documents have zero-length (`""`) entries.
  - *(Optional)* `SectionResponseMeta (11)`: `string_map` carrying `actual_consistency` / `actual_consistency_policy` (when server read metadata is attached).

#### Version 2 — Typed Generation-Checked Fetch (`get_many_versions` includes `"2"`)

- **Request sections:**
  - `SectionCommandHeader (1)`: `[uvarint(50), uvarint(2), uvarint(0)]`
  - `SectionCollectionRef (100)`: index name (`0x01 || utf8_index_name`)
  - `SectionDocumentIDs (102)`: `byte_vector` of requested document IDs
  - `SectionExpectedGeneration (133)`: `uvarint(expected_generation)` (must be `> 0`)
  - `SectionDeadline (4)`: `uvarint(deadline_unix_nanos)` (must be `> 0`)
- **Response sections:**
  - `SectionPresenceBitmap (116)` + `SectionDocuments (103)` (identical layout to v1; missing entries are zero-length byte slices).

### 6.4 `CommandTypedDocumentUpsert` (`command_id = 65`, `version = 1`)

Requires capability `typed_document_upsert_versions` containing `"1"`.

- **Request sections:**
  - `SectionCommandHeader (1)`: `[uvarint(65), uvarint(1), uvarint(0)]`
  - `SectionDeadline (4)`: `uvarint(deadline_unix_nanos)`
  - `SectionTypedUpsertRequest (131)`:
    ```text
    [index: string]
    [expected_generation: uvarint]          // > 0
    [rows: uvarint]                         // > 0 for upsert; 0 allowed for source replace
    [dims: uvarint]                         // 1..65536 (0 when rows == 0)
    [packed_embeddings: 4*rows*dims bytes]  // row-major IEEE-754 float32 little-endian, finite
    [string_col_count: uvarint]             // >= 1 (includes "content" + declared meta.* scalars); 0 when rows == 0
    (string_col_count times:
        [col_name: string]
        (rows times: [col_value: string])
    )
    ```
  - `SectionDocumentIDs (102)`: `byte_vector` of `rows` unique non-empty UTF-8 document IDs
  - `SectionDocuments (103)`: `byte_vector` of `rows` UTF-8 JSON residual objects (`{"id": "...", "meta": {...}}`)
- **Response section:**
  - `SectionTypedUpsertResponse (132)`:
    ```text
    [generation: uvarint][upserted: uvarint][inserted: uvarint][updated: uvarint]
    ```
    Invariant: `upserted == rows` and `inserted + updated == upserted`.

### 6.5 `CommandTypedSourceReplace` (`command_id = 67`, `version = 1`)

Atomically deletes a set of document IDs and upserts replacement typed documents. Requires capability `typed_source_replace_versions` containing `"1"`.

- **Request sections:**
  - `SectionCommandHeader (1)`: `[uvarint(67), uvarint(1), uvarint(0)]`
  - `SectionDeadline (4)`: `uvarint(deadline_unix_nanos)`
  - `SectionTypedUpsertRequest (131)`: Same format as `CommandTypedDocumentUpsert`, except `rows == 0` is permitted (encoded as `[index: string][gen: uvarint][0][0][0]`)
  - `SectionDocumentIDs (102)`: `byte_vector` of `rows` live IDs (empty vector `0x00` when `rows == 0`)
  - `SectionDocuments (103)`: `byte_vector` of `rows` residual JSON payloads (empty vector `0x00` when `rows == 0`)
  - `SectionSourceDeleteIDs (140)`: `byte_vector` of unique UTF-8 document IDs to delete
- **Response section:**
  - `SectionSourceReplaceResponse (141)`:
    ```text
    [generation: uvarint][deleted_count: uvarint][inserted_count: uvarint]
    ```

### 6.6 `CommandTypedMetadataUpdate` (`command_id = 68`, `version = 1`)

Requires capability `typed_metadata_update_versions` containing `"1"`.

- **Request sections:**
  - `SectionCommandHeader (1)`: `[uvarint(68), uvarint(1), uvarint(0)]`
  - `SectionDeadline (4)`: `uvarint(deadline_unix_nanos)`
  - `SectionTypedMetadataUpdateRequest (142)`: Strict lossless UTF-8 JSON object with no unknown fields and all 5 required keys:
    ```json
    {"expected_generation":1,"ids":["doc-1"],"index":"my_idx","set":{"meta.tag":"v2"},"unset":["meta.old"]}
    ```
- **Response section:**
  - `SectionTypedMetadataUpdateResponse (143)`:
    ```text
    [generation: uvarint][matched_count: uvarint][modified_count: uvarint]
    ```

### 6.7 `CommandDenseVectorSearch` (`command_id = 64`, versions `2, 3, 4, 5`)

Dense search versions select disjoint service routes (`dense_vector_search_versions` capability advertises `"2,3,4,5"`).

#### Common Request Section: `SectionDenseSearchRequest (129)`

```text
[index: string]                         // <= 128 B
[top_k: uvarint]                        // > 0
[ef_search: uvarint]                    // >= 0 (must be > 0 on v3 & v4)
[expected_generation: uvarint]          // > 0 on v4
[return_embedding: bool]                // 0x00 or 0x01
[query_dim: uvarint]                    // > 0
[query_f32_le: 4*query_dim bytes]       // finite IEEE-754 float32 little-endian
[filter_leaf_count: uvarint]            // 0..64 (flattened AND conjunction, max depth 16)
(filter_leaf_count times:
    [field: string]                     // <= 128 B
    [op: uint8]                         // 1="==", 2=">", 3=">=", 4="<", 5="<="
    [value_tag: uint8]                  // 1=string, 2=bool (op==1 only; byte>1 or op!=1 => ErrInvalidCommand(6)), 3=zigzag int64, 4=float64_le (finite)
    [value: encoded per value_tag]
)
```

#### Version Matrix (`v2`, `v3`, `v4`, `v5`)

| Version | Route Family | Extra Request Sections (Critical `flags=1`) | Response Sections | `SectionDenseSearchResponse (130)` Layout |
| --- | --- | --- | --- | --- |
| **`2`** | Typed ColumnGraph (exact / HNSW) | *(none)* | `102`, `103`, `130`, critical `134` | `[0x02][candidates][exact_fb][scan_fb][count][count × f64_le]` |
| **`3`** | Typed Quantized Rerank | critical `135` (`SectionDenseSearchQuantizedOptions`) | `102`, `103`, `130`, critical `134`, critical `136` (wire v1) | `[0x03][candidates][exact_fb][scan_fb][count][count × f64_le]` |
| **`4`** | Normalized (`cosine_normalized_f32_v1`) | critical `137` (`SectionDenseSearchNormalizedOptions`), optional critical `139` (`SectionDenseSearchDiagnostics`) | `102`, `103`, `130`, critical `138`; if `139` sent: critical `134` + (if `mode=2`) critical `136` (wire v2) | `[uvarint(1)][count][count × f64_le]` |
| **`5`** | Ordinary ColumnGraph | *(none)* | Exactly 3 non-critical: `102`, `103`, `130` | `[tag: 0x04\|0x05\|0x06][candidates][exact_fb][scan_fb][prepared][search_pack][delta_scored][docs_scanned][count][count × f64_le]` |

*(In `SectionDenseSearchResponse (130)`, all counters and `count` are `uvarint`s; `v5` tags: `0x04` = ordinary ANN, `0x05` = ordinary exact, `0x06` = ordinary compatibility ANN fallback.)*

#### Critical Proof & Option Sections (`134..139`, MUST carry `section_flags = 1`)

- **`SectionDenseSearchWork (134)`:** Exactly **38 `uvarint`s**:
  1. `version` (`1`), `flags` (`bit0=completed, bit1=graph.available, bit2=graph.completed, bit3=filter.attempted, bit4=filter.completed, bit5=snapshot.available, bit6=output.attempted, bit7=output.completed`), `route` (`0="", 1="typed_empty", 2="typed_exact", 3="typed_hnsw"`),
  2. Graph counters (7): `base_ann_scored`, `base_candidates`, `base_edges`, `delta_scored`, `exact_base_scored`, `base_shadowed`, `base_result_ids`,
  3. Filter counters (9): `eligible_rows`, `source_ids`, `source_bytes`, `inspected_entries`, `mapping_work_charged`, `retained_bytes`, `scratch_id_bytes`, `scratch_rows`, `ordinal_growth_peak_bytes`,
  4. Snapshot + manifests (12): `schema_hash`, `schema_generation`, `base_coverage_lsn`, `current_coverage_lsn`, `base_manifest.{generation, format(0=""|1="tcs1"), version, checksum}`, `current_manifest.{generation, format, version, checksum}`,
  5. Output counters (7): `requested`, `fetched`, `missing`, `output_bytes`, `retained_payload_fetches`, `json_reconstruction_rows`, `typed_column_rows`.
- **`SectionDenseSearchQuantizedOptions (135)`:** `[version=uvarint(1)][mode=uvarint(1) (quantized_rerank)][quantized_index_name: string][rerank_candidates: uvarint]`.
- **`SectionDenseSearchScorePlaneProof (136)`:**
  - Wire v1 (used in `v3`): `27 uvarint`s (`wire_version=1`, `flags(bit0=available, bit1=completed, bit2=snapshot_available)`, `requested_mode(1..3)`, `effective_mode(1..3)`, `route(0..4)`, `quantized_version`, `quantized_config_hash`, `requested_top_k`, `requested_ef_search`, `requested_rerank_candidates`, `normalized_candidate_width`, `raw_candidate_width`, `rerank_candidate_cap`, `raw_retained_candidates`, `live_shortlist_candidates`, `actual_rerank_candidates`, `quantized_score_calls`, `quantized_code_bytes_read`, `exact_base_rerank_score_calls`, `exact_suffix_score_calls`, `exact_small_filter_score_calls`, `exact_base_vector_bytes_read`, `exact_suffix_vector_bytes_read`, `schema_hash`, `schema_generation`, `base_coverage_lsn`, `current_coverage_lsn`), followed by `3 strings` (`reason`, `quantized_index_name`, `quantized_codec`), followed by `2 manifests` (each `4 uvarint`s: `generation, format, version, checksum`).
  - Wire v2 (used in diagnostic `v4`): same layout with `wire_version=2` and 4 additional `uvarint`s immediately after `current_coverage_lsn` (`packed_score_batch_calls`, `packed_score_candidates`, `packed_vector_bytes_read`, `forbidden_stable_score_calls`), totaling `31 uvarint`s before the 3 strings and 2 manifests.
- **`SectionDenseSearchNormalizedOptions (137)`:** `[version=uvarint(1)][representation=uvarint(1) ("cosine_normalized_f32_v1")][mode: uvarint(1=exact|2=quantized_rerank)][quantized_index_name: string][rerank_candidates: uvarint]`.
- **`SectionDenseSearchRouteIdentity (138)`:** `28 uvarint`s (`version=1`, `representation=1`, `query_mode(1|2)`, `execution_route(1..3)`, `quantized_codec(0=""|1="scalar_u8"|2="sq4")`, `quantized_version`, `flags(bit0=return_embedding, bit1=diagnostics, bit2=filter)`, `schema_hash`, `schema_generation`, `base_manifest_generation`, `base_manifest_checksum`, `current_manifest_generation`, `current_manifest_checksum`, `current_coverage_lsn`, `top_k`, `ef_search`, `rerank_candidates`, `result_count`, `quantized_score_calls`, `quantized_code_bytes_read`, `fp32_score_calls`, `fp32_vector_bytes_read`, `packed_score_calls`, `packed_score_candidates`, `packed_vector_bytes_read`, `embedding_vector_reads`, `embedding_vector_bytes`, `embedding_output_bytes`) followed by `[quantized_index_name: string]`.
- **`SectionDenseSearchDiagnostics (139)`:** `[version=uvarint(1)]`.

---

## 7. Cross-Language Conformance Suite & Live Test Server

### 7.1 Golden Vectors (`conformance/tdb1/vectors.json`)

`conformance/tdb1/vectors.json` contains machine-readable golden vectors verified in CI against Go `treedb.dev/protocol/nativewire` (`conformance/tdb1/verify_test.go`):

- **Encoding conventions:** All binary blobs are lowercase hex (`hex` / `*_hex`). All unsigned 64-bit integers (`uint64`) are encoded as base-10 decimal strings (`"0"`, `"9007199254740999"`, `"18446744073709551615"`) so JSON parsers in JavaScript/TypeScript never corrupt values above `2^53 - 1`.
- **Top-level groups:**
  - `uvarint_valid`, `uvarint_invalid`
  - `headers_valid`, `headers_invalid` (parameterized with explicit `max_frame_size`)
  - `byte_vectors_valid`, `byte_vectors_invalid`
  - `sections_valid`, `sections_invalid` (parameterized with explicit `max_sections`, `max_section_len`, `known_section_ids`)
  - `collection_refs` (tag `0x01` name without inner length prefix, tag `0x02` handle)
  - `wire_frames` (wire-captured `HELLO`, `PING`, `PONG`, `GetMany` v1/v2, and `ERROR` frames verified directly against `nativewire.NewServer` + `nativewire.NewClient`)

### 7.2 Live HTTP + TDB1 Test Server (`conformance/tdb1/cmd/tdb1-testserver`)

Non-Go SDK test suites (TypeScript, Python, etc.) should compile `tdb1-testserver` once into a temporary binary and spawn that binary directly for live end-to-end tests against a real TreeDB document service and `TDB1` TCP listener (avoiding `go run` wrapper process and stdin/signal forwarding issues):

```bash
cd conformance/tdb1
go build -trimpath -o /tmp/tdb1-testserver ./cmd/tdb1-testserver
/tmp/tdb1-testserver
```

Keep the child process's `stdin` pipe open for the duration of the test suite and close `stdin` during teardown to trigger clean shutdown (or pass `-exit-on-stdin-eof=false` and terminate with `SIGINT`/`SIGTERM`).

On startup, `tdb1-testserver` opens a temporary TreeDB backend (or `-dir <path>`), binds an HTTP `documentservice.Handler` on `127.0.0.1:0` and a TCP `nativewire.Server` on `127.0.0.1:0`, prints a single flushed JSON readiness line to `stdout`:

```json
{"http_url":"http://127.0.0.1:54321","native_address":"127.0.0.1:54322"}
```

and shuts down cleanly (draining active HTTP handlers, closing listeners and DB, and removing any ephemeral temp directory) on `SIGINT`, `SIGTERM`, or `stdin` EOF (configurable via `-exit-on-stdin-eof=true|false`).
