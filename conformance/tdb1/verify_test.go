package tdb1conformance_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/documentservice"
	"treedb.dev/protocol/nativewire"
)

const (
	tdb1Magic               = "TDB1"
	tdb1HeaderLen           = 40
	tdb1VersionMajor        = 1
	tdb1VersionMinor        = 1
	frameTypeHello          = 1
	frameTypeHelloOK        = 2
	frameTypeRequest        = 3
	frameTypeResponse       = 4
	frameTypeError          = 6
	frameTypePing           = 8
	frameTypePong           = 9
	frameTypeGoaway         = 10
	frameRequiredFlagsMask  = uint32(0x0000ffff)
	frameKnownRequiredFlags = uint32(1 << 0) // FrameFlagCompressed

	sectionCommandHeader      = 1
	sectionError              = 2
	sectionCapabilitySet      = 3
	sectionDeadline           = 4
	sectionCollectionRef      = 100
	sectionDocumentIDs        = 102
	sectionDocuments          = 103
	sectionPresenceBitmap     = 116
	sectionExpectedGeneration = 133

	errMalformedFrame     = 1
	errUnsupportedVersion = 2
	errUnsupportedFeature = 3
	errInvalidCommand     = 6
	errResourceExhausted  = 16

	defaultMaxByteVectorItems = 1 << 20
	defaultMaxByteVectorBytes = uint64(64 << 20)
)

type vectorFile struct {
	SchemaVersion      int                      `json:"schema_version"`
	Description        string                   `json:"description"`
	Protocol           protocolMeta             `json:"protocol"`
	UvarintValid       []uvarintValidVec        `json:"uvarint_valid"`
	UvarintInvalid     []uvarintInvalidVec      `json:"uvarint_invalid"`
	HeadersValid       []headerValidVec         `json:"headers_valid"`
	HeadersInvalid     []headerInvalidVec       `json:"headers_invalid"`
	ByteVectorsValid   []byteVectorValidVec     `json:"byte_vectors_valid"`
	ByteVectorsInvalid []byteVectorInvalidVec   `json:"byte_vectors_invalid"`
	SectionsValid      []sectionsValidVec       `json:"sections_valid"`
	SectionsInvalid    []sectionsInvalidVec     `json:"sections_invalid"`
	CollectionRefs     []collectionRefVec       `json:"collection_refs"`
	WireFrames         map[string]wireFrameSpec `json:"wire_frames"`
}

type protocolMeta struct {
	Magic          string `json:"magic"`
	VersionMajor   uint16 `json:"version_major"`
	VersionMinor   uint16 `json:"version_minor"`
	HeaderLen      uint16 `json:"header_len"`
	Uint64Encoding string `json:"uint64_encoding"`
	BinaryEncoding string `json:"binary_encoding"`
}

type uvarintValidVec struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	Hex   string `json:"hex"`
}

type uvarintInvalidVec struct {
	Name                  string `json:"name"`
	Hex                   string `json:"hex"`
	ErrorKind             string `json:"error_kind"`
	ExpectedWireErrorCode uint64 `json:"expected_wire_error_code"`
}

type headerFields struct {
	VersionMajor uint16 `json:"version_major"`
	VersionMinor uint16 `json:"version_minor"`
	FrameType    uint16 `json:"frame_type"`
	Flags        uint32 `json:"flags"`
	StreamID     string `json:"stream_id"`
	RequestID    string `json:"request_id"`
	BodyLen      string `json:"body_len"`
}

type headerValidVec struct {
	Name         string       `json:"name"`
	MaxFrameSize uint64       `json:"max_frame_size"`
	Header       headerFields `json:"header"`
	Hex          string       `json:"hex"`
}

type headerInvalidVec struct {
	Name                  string `json:"name"`
	MaxFrameSize          uint64 `json:"max_frame_size"`
	Hex                   string `json:"hex"`
	ErrorKind             string `json:"error_kind"`
	ExpectedWireErrorCode uint64 `json:"expected_wire_error_code"`
}

type byteVectorValidVec struct {
	Name     string   `json:"name"`
	ItemsHex []string `json:"items_hex"`
	Hex      string   `json:"hex"`
}

type byteVectorInvalidVec struct {
	Name                  string `json:"name"`
	MaxItems              int    `json:"max_items,omitempty"`
	MaxBytes              uint64 `json:"max_bytes,omitempty"`
	Hex                   string `json:"hex"`
	ErrorKind             string `json:"error_kind"`
	ExpectedWireErrorCode uint64 `json:"expected_wire_error_code"`
}

type sectionSpec struct {
	ID         uint64 `json:"id"`
	Flags      uint64 `json:"flags"`
	PayloadHex string `json:"payload_hex"`
	Unknown    bool   `json:"unknown"`
}

type sectionsValidVec struct {
	Name            string        `json:"name"`
	MaxSections     int           `json:"max_sections"`
	MaxSectionLen   uint64        `json:"max_section_len"`
	KnownSectionIDs []uint64      `json:"known_section_ids"`
	Hex             string        `json:"hex"`
	Sections        []sectionSpec `json:"sections"`
}

type sectionsInvalidVec struct {
	Name                  string   `json:"name"`
	MaxSections           int      `json:"max_sections"`
	MaxSectionLen         uint64   `json:"max_section_len"`
	KnownSectionIDs       []uint64 `json:"known_section_ids"`
	Hex                   string   `json:"hex"`
	ErrorKind             string   `json:"error_kind"`
	ExpectedWireErrorCode uint64   `json:"expected_wire_error_code"`
}

type collectionRefVec struct {
	Name           string `json:"name"`
	Kind           string `json:"kind"`
	CollectionName string `json:"collection_name"`
	Handle         string `json:"handle"`
	PayloadHex     string `json:"payload_hex"`
}

type wireFrameSpec struct {
	Description        string   `json:"description"`
	FrameType          uint16   `json:"frame_type"`
	StreamID           string   `json:"stream_id"`
	RequestID          string   `json:"request_id"`
	CommandID          uint64   `json:"command_id"`
	CommandVersion     uint64   `json:"command_version"`
	Collection         string   `json:"collection"`
	ExpectedGeneration string   `json:"expected_generation"`
	DeadlineUnixNanos  string   `json:"deadline_unix_nanos"`
	IDs                []string `json:"ids"`
	ErrorCode          uint64   `json:"error_code"`
	Retryable          bool     `json:"retryable"`
	Message            string   `json:"message"`
	Hex                string   `json:"hex"`
}

func loadVectors(t *testing.T) vectorFile {
	t.Helper()
	raw, err := os.ReadFile("vectors.json")
	if err != nil {
		t.Fatalf("read vectors.json: %v", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var vf vectorFile
	if err := dec.Decode(&vf); err != nil {
		t.Fatalf("decode vectors.json: %v", err)
	}
	if vf.SchemaVersion != 1 {
		t.Fatalf("unexpected schema_version %d", vf.SchemaVersion)
	}
	return vf
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("decode hex %q: %v", s, err)
	}
	return b
}

func mustUint64(t *testing.T, s string) uint64 {
	t.Helper()
	v, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		t.Fatalf("parse uint64 %q: %v", s, err)
	}
	return v
}

// --- Reference TDB1 v1.1 wire codec (zero internal/nativewire imports) ---

type wireErr struct {
	code uint64
	msg  string
}

func (e wireErr) Error() string { return fmt.Sprintf("code %d: %s", e.code, e.msg) }

func uvarintLen(v uint64) int {
	if v == 0 {
		return 1
	}
	return (bits.Len64(v) + 6) / 7
}

func decodeUvarintStrict(src []byte) (uint64, int, error) {
	v, n := binary.Uvarint(src)
	switch {
	case n > 0:
		if n != uvarintLen(v) {
			return 0, 0, wireErr{errMalformedFrame, "non-minimal uvarint"}
		}
		return v, n, nil
	case n == 0:
		return 0, 0, wireErr{errMalformedFrame, "truncated uvarint"}
	default:
		return 0, 0, wireErr{errMalformedFrame, "uvarint overflow"}
	}
}

type decodedHeader struct {
	VersionMajor uint16
	VersionMinor uint16
	FrameType    uint16
	Flags        uint32
	StreamID     uint64
	RequestID    uint64
	BodyLen      uint64
}

func encodeHeader(h decodedHeader) []byte {
	var buf [tdb1HeaderLen]byte
	copy(buf[0:4], tdb1Magic)
	binary.LittleEndian.PutUint16(buf[4:6], tdb1HeaderLen)
	binary.LittleEndian.PutUint16(buf[6:8], h.VersionMajor)
	binary.LittleEndian.PutUint16(buf[8:10], h.VersionMinor)
	binary.LittleEndian.PutUint16(buf[10:12], h.FrameType)
	binary.LittleEndian.PutUint32(buf[12:16], h.Flags)
	binary.LittleEndian.PutUint64(buf[16:24], h.StreamID)
	binary.LittleEndian.PutUint64(buf[24:32], h.RequestID)
	binary.LittleEndian.PutUint64(buf[32:40], h.BodyLen)
	return buf[:]
}

func decodeHeaderStrict(src []byte, maxFrameSize uint64) (decodedHeader, error) {
	if len(src) < tdb1HeaderLen {
		return decodedHeader{}, wireErr{errMalformedFrame, "short header"}
	}
	if string(src[0:4]) != tdb1Magic {
		return decodedHeader{}, wireErr{errMalformedFrame, "bad magic"}
	}
	headerLen := binary.LittleEndian.Uint16(src[4:6])
	if headerLen < tdb1HeaderLen {
		return decodedHeader{}, wireErr{errMalformedFrame, "header_len < 40"}
	}
	if headerLen > tdb1HeaderLen {
		return decodedHeader{}, wireErr{errResourceExhausted, "header_len > 40"}
	}
	h := decodedHeader{
		VersionMajor: binary.LittleEndian.Uint16(src[6:8]),
		VersionMinor: binary.LittleEndian.Uint16(src[8:10]),
		FrameType:    binary.LittleEndian.Uint16(src[10:12]),
		Flags:        binary.LittleEndian.Uint32(src[12:16]),
		StreamID:     binary.LittleEndian.Uint64(src[16:24]),
		RequestID:    binary.LittleEndian.Uint64(src[24:32]),
		BodyLen:      binary.LittleEndian.Uint64(src[32:40]),
	}
	if h.FrameType < frameTypeHello || h.FrameType > frameTypeGoaway {
		return decodedHeader{}, wireErr{errInvalidCommand, "unknown frame type"}
	}
	if (h.Flags&frameRequiredFlagsMask)&^frameKnownRequiredFlags != 0 {
		return decodedHeader{}, wireErr{errUnsupportedFeature, "unknown required frame flag"}
	}
	frameLen := uint64(headerLen) + h.BodyLen
	if frameLen < h.BodyLen {
		return decodedHeader{}, wireErr{errMalformedFrame, "frame length overflow"}
	}
	if frameLen > maxFrameSize {
		return decodedHeader{}, wireErr{errResourceExhausted, "frame length exceeds max_frame_size"}
	}
	if h.VersionMajor != tdb1VersionMajor || h.VersionMinor != tdb1VersionMinor {
		return decodedHeader{}, wireErr{errUnsupportedVersion, "unsupported version"}
	}
	return h, nil
}

func encodeByteVector(items [][]byte) []byte {
	out := binary.AppendUvarint(nil, uint64(len(items)))
	for _, item := range items {
		out = binary.AppendUvarint(out, uint64(len(item)))
	}
	for _, item := range items {
		out = append(out, item...)
	}
	return out
}

func decodeByteVectorStrict(src []byte, maxItems int, maxBytes uint64) ([][]byte, error) {
	if maxItems <= 0 {
		maxItems = defaultMaxByteVectorItems
	}
	if maxBytes == 0 {
		maxBytes = defaultMaxByteVectorBytes
	}
	count, off, err := decodeUvarintStrict(src)
	if err != nil {
		return nil, err
	}
	if count > uint64(maxItems) {
		return nil, wireErr{errResourceExhausted, "byte-vector item count exceeds limit"}
	}
	if count > uint64(len(src)-off) {
		return nil, wireErr{errMalformedFrame, "byte-vector count exceeds remaining bytes"}
	}
	lengths := make([]uint64, count)
	var total uint64
	for i := uint64(0); i < count; i++ {
		l, n, err := decodeUvarintStrict(src[off:])
		if err != nil {
			return nil, err
		}
		off += n
		if l > maxBytes {
			return nil, wireErr{errResourceExhausted, "byte-vector item length exceeds limit"}
		}
		if total+l < total {
			return nil, wireErr{errMalformedFrame, "byte-vector length overflow"}
		}
		total += l
		if total > maxBytes {
			return nil, wireErr{errResourceExhausted, "byte-vector total bytes exceeds limit"}
		}
		lengths[i] = l
	}
	if total != uint64(len(src)-off) {
		return nil, wireErr{errMalformedFrame, "byte-vector payload length mismatch"}
	}
	out := make([][]byte, count)
	for i, l := range lengths {
		out[i] = src[off : off+int(l)]
		off += int(l)
	}
	return out, nil
}

type decodedSection struct {
	ID      uint64
	Flags   uint64
	Payload []byte
}

func appendSection(dst []byte, id, flags uint64, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, id)
	dst = binary.AppendUvarint(dst, flags)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

func decodeSectionsStrict(body []byte, maxSections int, maxSectionLen uint64, known map[uint64]bool) ([]decodedSection, error) {
	var out []decodedSection
	seen := make(map[uint64]bool)
	for off := 0; off < len(body); {
		if len(out) >= maxSections {
			return nil, wireErr{errResourceExhausted, "max_sections exceeded"}
		}
		id, n, err := decodeUvarintStrict(body[off:])
		if err != nil {
			return nil, err
		}
		off += n
		flags, n, err := decodeUvarintStrict(body[off:])
		if err != nil {
			return nil, err
		}
		off += n
		if flags&^1 != 0 {
			return nil, wireErr{errUnsupportedFeature, "unknown section flags"}
		}
		size, n, err := decodeUvarintStrict(body[off:])
		if err != nil {
			return nil, err
		}
		off += n
		if size > maxSectionLen {
			return nil, wireErr{errResourceExhausted, "section length exceeds limit"}
		}
		if size > uint64(len(body)-off) {
			return nil, wireErr{errMalformedFrame, "section length exceeds remaining body"}
		}
		payload := body[off : off+int(size)]
		off += int(size)
		if known != nil && !known[id] {
			if flags&1 != 0 {
				return nil, wireErr{errUnsupportedFeature, "unknown critical section"}
			}
			// Unknown non-critical sections are skipped before schema duplicate tracking
			// (while still counting toward maxSections).
			out = append(out, decodedSection{ID: id, Flags: flags, Payload: payload})
			continue
		}
		if seen[id] {
			return nil, wireErr{errInvalidCommand, "duplicate singleton section"}
		}
		seen[id] = true
		out = append(out, decodedSection{ID: id, Flags: flags, Payload: payload})
	}
	return out, nil
}

func decodeErrorSection(payload []byte) (code uint64, retryable bool, message string, err error) {
	code, off, err := decodeUvarintStrict(payload)
	if err != nil {
		return 0, false, "", err
	}
	if off >= len(payload) || payload[off] > 1 {
		return 0, false, "", wireErr{errMalformedFrame, "invalid retryable flag"}
	}
	retryable = payload[off] == 1
	off++
	msgLen, n, err := decodeUvarintStrict(payload[off:])
	if err != nil {
		return 0, false, "", err
	}
	off += n
	if msgLen != uint64(len(payload)-off) {
		return 0, false, "", wireErr{errMalformedFrame, "error message length mismatch"}
	}
	return code, retryable, string(payload[off:]), nil
}

func readRawFrame(r io.Reader, maxFrameSize uint64) (decodedHeader, []byte, []byte, error) {
	var hdrBuf [tdb1HeaderLen]byte
	if _, err := io.ReadFull(r, hdrBuf[:]); err != nil {
		return decodedHeader{}, nil, nil, err
	}
	hdr, err := decodeHeaderStrict(hdrBuf[:], maxFrameSize)
	if err != nil {
		return decodedHeader{}, nil, hdrBuf[:], err
	}
	body := make([]byte, hdr.BodyLen)
	if hdr.BodyLen > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return decodedHeader{}, nil, nil, err
		}
	}
	full := make([]byte, 0, tdb1HeaderLen+len(body))
	full = append(full, hdrBuf[:]...)
	full = append(full, body...)
	return hdr, body, full, nil
}

// --- Test harness helpers using only public treedb.dev APIs ---

type testEnv struct {
	manager *collections.CollectionManager
	docSvc  *documentservice.Service
	server  *nativewire.Server
}

func newTestEnv(t *testing.T, maxFrameSize uint64) *testEnv {
	t.Helper()
	dir := t.TempDir()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	backend, closeBackend, _, maintenance, err := treedb.OpenBackendWithCachedLeafLogStatsAndDeferredVectorBuildMaintenance(opts)
	if err != nil {
		t.Fatalf("open treedb backend: %v", err)
	}
	manager := collections.NewCollectionManager(backend)
	docSvc := documentservice.NewWithDeferredVectorBuildMaintenance(manager, maintenance)
	server := nativewire.NewServer(nativewire.ServerOptions{
		Collections:     manager,
		Backend:         backend,
		DocumentService: docSvc,
		MaxFrameSize:    maxFrameSize,
	})
	t.Cleanup(func() {
		_ = server.Close()
		_ = docSvc.Close()
		_ = manager.Close()
		_ = closeBackend()
	})
	return &testEnv{manager: manager, docSvc: docSvc, server: server}
}

func startPipeConn(t *testing.T, srv *nativewire.Server) (net.Conn, <-chan error) {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	_ = clientConn.SetDeadline(time.Now().Add(5 * time.Second))
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- srv.ServeConn(context.Background(), serverConn)
	}()
	t.Cleanup(func() {
		_ = clientConn.Close()
		select {
		case <-finished:
		case <-time.After(3 * time.Second):
		}
	})
	return clientConn, done
}

func sendHelloRaw(t *testing.T, conn net.Conn) {
	t.Helper()
	hello := encodeHeader(decodedHeader{
		VersionMajor: tdb1VersionMajor,
		VersionMinor: tdb1VersionMinor,
		FrameType:    frameTypeHello,
		RequestID:    1,
	})
	if _, err := conn.Write(hello); err != nil {
		t.Fatalf("write HELLO: %v", err)
	}
	hdr, _, _, err := readRawFrame(conn, 64<<20)
	if err != nil {
		t.Fatalf("read HELLO_OK: %v", err)
	}
	if hdr.FrameType != frameTypeHelloOK {
		t.Fatalf("expected HELLO_OK (2), got frame_type=%d", hdr.FrameType)
	}
}

type recordingConn struct {
	net.Conn
	mu     sync.Mutex
	writes [][]byte
	reads  [][]byte
}

func (c *recordingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		cp := append([]byte(nil), p[:n]...)
		c.mu.Lock()
		c.writes = append(c.writes, cp)
		c.mu.Unlock()
	}
	return n, err
}

func (c *recordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		cp := append([]byte(nil), p[:n]...)
		c.mu.Lock()
		c.reads = append(c.reads, cp)
		c.mu.Unlock()
	}
	return n, err
}

func (c *recordingConn) takeWritten() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []byte
	for _, b := range c.writes {
		out = append(out, b...)
	}
	c.writes = nil
	return out
}

func (c *recordingConn) takeRead() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []byte
	for _, b := range c.reads {
		out = append(out, b...)
	}
	c.reads = nil
	return out
}

// --- Conformance Verification Tests ---

func TestUvarintVectors(t *testing.T) {
	vf := loadVectors(t)
	for _, vec := range vf.UvarintValid {
		t.Run("valid/"+vec.Name, func(t *testing.T) {
			wantVal := mustUint64(t, vec.Value)
			wantBytes := mustHex(t, vec.Hex)
			gotBytes := binary.AppendUvarint(nil, wantVal)
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("encode(%d) = %x, want %x", wantVal, gotBytes, wantBytes)
			}
			gotVal, n, err := decodeUvarintStrict(wantBytes)
			if err != nil {
				t.Fatalf("decode(%x) unexpected error: %v", wantBytes, err)
			}
			if gotVal != wantVal || n != len(wantBytes) {
				t.Fatalf("decode(%x) = (%d, %d), want (%d, %d)", wantBytes, gotVal, n, wantVal, len(wantBytes))
			}
		})
	}

	env := newTestEnv(t, 16<<20)
	for _, vec := range vf.UvarintInvalid {
		t.Run("invalid/"+vec.Name, func(t *testing.T) {
			raw := mustHex(t, vec.Hex)
			_, _, err := decodeUvarintStrict(raw)
			if err == nil {
				t.Fatalf("expected decodeUvarintStrict(%x) to fail", raw)
			}
			var we wireErr
			if !errors.As(err, &we) || we.code != vec.ExpectedWireErrorCode {
				t.Fatalf("got error %v, want wire code %d", err, vec.ExpectedWireErrorCode)
			}

			// Verify directly against live nativewire.Server by placing the malformed
			// uvarint as the opening section ID of a REQUEST frame body.
			if len(raw) == 0 {
				return
			}
			conn, _ := startPipeConn(t, env.server)
			sendHelloRaw(t, conn)
			req := append(encodeHeader(decodedHeader{
				VersionMajor: tdb1VersionMajor,
				VersionMinor: tdb1VersionMinor,
				FrameType:    frameTypeRequest,
				RequestID:    2,
				BodyLen:      uint64(len(raw)),
			}), raw...)
			if _, err := conn.Write(req); err != nil {
				t.Fatalf("write invalid uvarint REQUEST: %v", err)
			}
			hdr, body, _, err := readRawFrame(conn, 16<<20)
			if err != nil {
				t.Fatalf("read ERROR frame: %v", err)
			}
			if hdr.FrameType != frameTypeError {
				t.Fatalf("expected FrameError (6), got %d", hdr.FrameType)
			}
			secs, err := decodeSectionsStrict(body, 64, 16<<20, nil)
			if err != nil || len(secs) != 1 || secs[0].ID != sectionError {
				t.Fatalf("unexpected error sections: %+v err=%v", secs, err)
			}
			code, _, msg, err := decodeErrorSection(secs[0].Payload)
			if err != nil {
				t.Fatalf("decodeErrorSection: %v", err)
			}
			if code != vec.ExpectedWireErrorCode {
				t.Fatalf("server returned error code %d (%q), want %d", code, msg, vec.ExpectedWireErrorCode)
			}
		})
	}
}

func TestHeaderVectors(t *testing.T) {
	vf := loadVectors(t)
	for _, vec := range vf.HeadersValid {
		t.Run("valid/"+vec.Name, func(t *testing.T) {
			want := decodedHeader{
				VersionMajor: vec.Header.VersionMajor,
				VersionMinor: vec.Header.VersionMinor,
				FrameType:    vec.Header.FrameType,
				Flags:        vec.Header.Flags,
				StreamID:     mustUint64(t, vec.Header.StreamID),
				RequestID:    mustUint64(t, vec.Header.RequestID),
				BodyLen:      mustUint64(t, vec.Header.BodyLen),
			}
			wantBytes := mustHex(t, vec.Hex)
			if len(wantBytes) != tdb1HeaderLen {
				t.Fatalf("header hex length = %d, want 40", len(wantBytes))
			}
			gotBytes := encodeHeader(want)
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("encodeHeader = %x, want %x", gotBytes, wantBytes)
			}
			got, err := decodeHeaderStrict(wantBytes, vec.MaxFrameSize)
			if err != nil {
				t.Fatalf("decodeHeaderStrict: %v", err)
			}
			if got != want {
				t.Fatalf("decoded = %+v, want %+v", got, want)
			}
		})
	}

	// Verify live server echoes full 64-bit stream_id and request_id (> 2^53) verbatim.
	t.Run("live_echo_large_u64_request_id", func(t *testing.T) {
		env := newTestEnv(t, 16<<20)
		conn, _ := startPipeConn(t, env.server)
		var largeVec headerValidVec
		for _, v := range vf.HeadersValid {
			if v.Name == "large_u64_stream_and_request_id_above_2p53" {
				largeVec = v
				break
			}
		}
		if largeVec.Hex == "" {
			t.Fatal("missing large_u64_stream_and_request_id_above_2p53 vector")
		}
		if _, err := conn.Write(mustHex(t, largeVec.Hex)); err != nil {
			t.Fatalf("write large PING: %v", err)
		}
		hdr, body, _, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read PONG: %v", err)
		}
		if hdr.FrameType != frameTypePong || len(body) != 0 {
			t.Fatalf("expected empty PONG, got type=%d len=%d", hdr.FrameType, len(body))
		}
		if hdr.StreamID != mustUint64(t, largeVec.Header.StreamID) || hdr.RequestID != mustUint64(t, largeVec.Header.RequestID) {
			t.Fatalf("echoed stream=%d req=%d, want stream=%s req=%s",
				hdr.StreamID, hdr.RequestID, largeVec.Header.StreamID, largeVec.Header.RequestID)
		}
	})

	for _, vec := range vf.HeadersInvalid {
		t.Run("invalid/"+vec.Name, func(t *testing.T) {
			raw := mustHex(t, vec.Hex)
			_, err := decodeHeaderStrict(raw, vec.MaxFrameSize)
			if err == nil {
				t.Fatalf("expected decodeHeaderStrict(%x) to fail", raw)
			}
			var we wireErr
			if !errors.As(err, &we) || we.code != vec.ExpectedWireErrorCode {
				t.Fatalf("got error %v, want wire code %d", err, vec.ExpectedWireErrorCode)
			}

			// Verify directly against live nativewire.Server with matching MaxFrameSize.
			env := newTestEnv(t, vec.MaxFrameSize)
			conn, done := startPipeConn(t, env.server)
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			if _, err := conn.Write(raw); err != nil {
				t.Fatalf("write invalid header: %v", err)
			}
			if vec.ErrorKind == "unsupported_version" {
				// Version mismatch triggers a FrameError(2) before server closes connection.
				hdr, body, _, err := readRawFrame(conn, vec.MaxFrameSize)
				if err != nil {
					t.Fatalf("expected FrameError for version mismatch, got err=%v", err)
				}
				if hdr.FrameType != frameTypeError {
					t.Fatalf("expected FrameError (6), got %d", hdr.FrameType)
				}
				secs, err := decodeSectionsStrict(body, 64, vec.MaxFrameSize, nil)
				if err != nil || len(secs) != 1 || secs[0].ID != sectionError {
					t.Fatalf("unexpected sections: %+v err=%v", secs, err)
				}
				code, _, _, err := decodeErrorSection(secs[0].Payload)
				if err != nil || code != errUnsupportedVersion {
					t.Fatalf("got error code %d (err=%v), want %d", code, err, errUnsupportedVersion)
				}
			} else {
				// Framing header errors cause ServeConn to return a non-nil error and close conn.
				if len(raw) < tdb1HeaderLen {
					// Short header requires EOF so server's io.ReadFull returns ErrUnexpectedEOF.
					_ = conn.Close()
				}
				select {
				case srvErr := <-done:
					if srvErr == nil {
						t.Fatalf("expected server to reject invalid header %s with non-nil error", vec.Name)
					}
				case <-time.After(3 * time.Second):
					t.Fatalf("timed out waiting for server to reject invalid header %s", vec.Name)
				}
			}
		})
	}
}

func TestByteVectorVectors(t *testing.T) {
	vf := loadVectors(t)
	for _, vec := range vf.ByteVectorsValid {
		t.Run("valid/"+vec.Name, func(t *testing.T) {
			items := make([][]byte, len(vec.ItemsHex))
			for i, h := range vec.ItemsHex {
				items[i] = mustHex(t, h)
			}
			want := mustHex(t, vec.Hex)
			got := encodeByteVector(items)
			if !bytes.Equal(got, want) {
				t.Fatalf("encodeByteVector = %x, want %x", got, want)
			}
			decoded, err := decodeByteVectorStrict(want, 0, 0)
			if err != nil {
				t.Fatalf("decodeByteVectorStrict: %v", err)
			}
			if len(decoded) != len(items) {
				t.Fatalf("decoded len = %d, want %d", len(decoded), len(items))
			}
			for i := range items {
				if !bytes.Equal(decoded[i], items[i]) {
					t.Fatalf("item[%d] = %x, want %x", i, decoded[i], items[i])
				}
			}
		})
	}

	env := newTestEnv(t, 16<<20)
	if _, err := env.manager.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for _, vec := range vf.ByteVectorsInvalid {
		t.Run("invalid/"+vec.Name, func(t *testing.T) {
			raw := mustHex(t, vec.Hex)
			_, err := decodeByteVectorStrict(raw, vec.MaxItems, vec.MaxBytes)
			if err == nil {
				t.Fatalf("expected decodeByteVectorStrict(%x) to fail", raw)
			}
			var we wireErr
			if !errors.As(err, &we) || we.code != vec.ExpectedWireErrorCode {
				t.Fatalf("got error %v, want wire code %d", err, vec.ExpectedWireErrorCode)
			}

			// Vectors with custom small limit overrides cannot be asserted against the
			// server's fixed 1<<20 / 64 MiB defaults; default limit enforcement is
			// verified directly in default_max_items_1m_plus_1_rejected below.
			if vec.MaxItems != 0 || vec.MaxBytes != 0 {
				return
			}

			// Verify live server rejects malformed byte vector in SectionDocumentIDs (102).
			conn, _ := startPipeConn(t, env.server)
			sendHelloRaw(t, conn)
			var body []byte
			cmdPayload := binary.AppendUvarint(nil, 50)
			cmdPayload = binary.AppendUvarint(cmdPayload, 1)
			cmdPayload = binary.AppendUvarint(cmdPayload, 0)
			body = appendSection(body, sectionCommandHeader, 0, cmdPayload)
			body = appendSection(body, sectionCollectionRef, 0, append([]byte{1}, "docs"...))
			body = appendSection(body, sectionDocumentIDs, 0, raw)
			req := append(encodeHeader(decodedHeader{
				VersionMajor: tdb1VersionMajor,
				VersionMinor: tdb1VersionMinor,
				FrameType:    frameTypeRequest,
				RequestID:    2,
				BodyLen:      uint64(len(body)),
			}), body...)
			if _, err := conn.Write(req); err != nil {
				t.Fatalf("write invalid byte vector REQUEST: %v", err)
			}
			hdr, respBody, _, err := readRawFrame(conn, 16<<20)
			if err != nil {
				t.Fatalf("read ERROR frame: %v", err)
			}
			if hdr.FrameType != frameTypeError {
				t.Fatalf("expected FrameError (6), got %d", hdr.FrameType)
			}
			secs, err := decodeSectionsStrict(respBody, 64, 16<<20, nil)
			if err != nil || len(secs) != 1 || secs[0].ID != sectionError {
				t.Fatalf("unexpected error sections: %+v err=%v", secs, err)
			}
			code, _, msg, err := decodeErrorSection(secs[0].Payload)
			if err != nil {
				t.Fatalf("decodeErrorSection: %v", err)
			}
			if code != vec.ExpectedWireErrorCode {
				t.Fatalf("server returned error code %d (%q), want %d", code, msg, vec.ExpectedWireErrorCode)
			}
		})
	}

	// Verify default max_byte_vector_items (1<<20) enforcement against both the
	// reference decoder and live nativewire.Server using a compact zero-length table.
	t.Run("default_max_items_1m_plus_1_rejected", func(t *testing.T) {
		overCount := uint64(defaultMaxByteVectorItems + 1)
		raw := make([]byte, 0, 4+int(overCount))
		raw = binary.AppendUvarint(raw, overCount)
		raw = append(raw, make([]byte, int(overCount))...)

		_, err := decodeByteVectorStrict(raw, 0, 0)
		var we wireErr
		if !errors.As(err, &we) || we.code != errResourceExhausted {
			t.Fatalf("decodeByteVectorStrict got %v, want ErrResourceExhausted (%d)", err, errResourceExhausted)
		}

		conn, _ := startPipeConn(t, env.server)
		sendHelloRaw(t, conn)
		var body []byte
		cmdPayload := append(append(binary.AppendUvarint(nil, 50), 1), 0)
		body = appendSection(body, sectionCommandHeader, 0, cmdPayload)
		body = appendSection(body, sectionCollectionRef, 0, append([]byte{1}, "docs"...))
		body = appendSection(body, sectionDocumentIDs, 0, raw)
		req := append(encodeHeader(decodedHeader{
			VersionMajor: tdb1VersionMajor,
			VersionMinor: tdb1VersionMinor,
			FrameType:    frameTypeRequest,
			RequestID:    2,
			BodyLen:      uint64(len(body)),
		}), body...)
		if _, err := conn.Write(req); err != nil {
			t.Fatalf("write over-cap byte vector REQUEST: %v", err)
		}
		hdr, respBody, _, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read ERROR frame: %v", err)
		}
		if hdr.FrameType != frameTypeError {
			t.Fatalf("expected FrameError (6), got %d", hdr.FrameType)
		}
		secs, err := decodeSectionsStrict(respBody, 64, 16<<20, nil)
		if err != nil || len(secs) != 1 || secs[0].ID != sectionError {
			t.Fatalf("unexpected error sections: %+v err=%v", secs, err)
		}
		code, _, msg, err := decodeErrorSection(secs[0].Payload)
		if err != nil || code != errResourceExhausted {
			t.Fatalf("server returned error code %d (%q) err=%v, want %d", code, msg, err, errResourceExhausted)
		}
	})
}

func TestSectionEnvelopeVectors(t *testing.T) {
	vf := loadVectors(t)
	for _, vec := range vf.SectionsValid {
		t.Run("valid/"+vec.Name, func(t *testing.T) {
			known := make(map[uint64]bool, len(vec.KnownSectionIDs))
			for _, id := range vec.KnownSectionIDs {
				known[id] = true
			}
			raw := mustHex(t, vec.Hex)
			got, err := decodeSectionsStrict(raw, vec.MaxSections, vec.MaxSectionLen, known)
			if err != nil {
				t.Fatalf("decodeSectionsStrict: %v", err)
			}
			if len(got) != len(vec.Sections) {
				t.Fatalf("got %d sections, want %d", len(got), len(vec.Sections))
			}
			var reencoded []byte
			for i, wantSec := range vec.Sections {
				wantPayload := mustHex(t, wantSec.PayloadHex)
				if got[i].ID != wantSec.ID || got[i].Flags != wantSec.Flags || !bytes.Equal(got[i].Payload, wantPayload) {
					t.Fatalf("section[%d] = %+v, want %+v", i, got[i], wantSec)
				}
				reencoded = appendSection(reencoded, wantSec.ID, wantSec.Flags, wantPayload)
			}
			if !bytes.Equal(reencoded, raw) {
				t.Fatalf("reencoded = %x, want %x", reencoded, raw)
			}
		})
	}

	env := newTestEnv(t, 16<<20)
	if _, err := env.manager.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	// Verify live server skips repeated unknown non-critical sections (two id=999, flags=0) on CommandGetMany.
	t.Run("live_repeated_unknown_non_critical_sections_skipped", func(t *testing.T) {
		conn, _ := startPipeConn(t, env.server)
		sendHelloRaw(t, conn)
		var body []byte
		cmdPayload := append(append(binary.AppendUvarint(nil, 50), 1), 0)
		body = appendSection(body, sectionCommandHeader, 0, cmdPayload)
		body = appendSection(body, sectionCollectionRef, 0, append([]byte{1}, "docs"...))
		body = appendSection(body, sectionDocumentIDs, 0, encodeByteVector(nil))
		body = appendSection(body, 999, 0, []byte{0xde, 0xad, 0xbe, 0xef})
		body = appendSection(body, 999, 0, []byte{0xca, 0xfe})
		req := append(encodeHeader(decodedHeader{
			VersionMajor: tdb1VersionMajor,
			VersionMinor: tdb1VersionMinor,
			FrameType:    frameTypeRequest,
			RequestID:    2,
			BodyLen:      uint64(len(body)),
		}), body...)
		if _, err := conn.Write(req); err != nil {
			t.Fatalf("write request: %v", err)
		}
		hdr, _, _, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		if hdr.FrameType != frameTypeResponse {
			t.Fatalf("expected FrameResponse (4), got %d", hdr.FrameType)
		}
	})

	// Verify live server skips unknown non-critical section (id=999, flags=0) on CommandGetMany.
	t.Run("live_unknown_non_critical_section_skipped", func(t *testing.T) {
		conn, _ := startPipeConn(t, env.server)
		sendHelloRaw(t, conn)
		var body []byte
		cmdPayload := append(append(binary.AppendUvarint(nil, 50), 1), 0)
		body = appendSection(body, sectionCommandHeader, 0, cmdPayload)
		body = appendSection(body, sectionCollectionRef, 0, append([]byte{1}, "docs"...))
		body = appendSection(body, sectionDocumentIDs, 0, encodeByteVector(nil))
		body = appendSection(body, 999, 0, []byte{0xde, 0xad, 0xbe, 0xef})
		req := append(encodeHeader(decodedHeader{
			VersionMajor: tdb1VersionMajor,
			VersionMinor: tdb1VersionMinor,
			FrameType:    frameTypeRequest,
			RequestID:    2,
			BodyLen:      uint64(len(body)),
		}), body...)
		if _, err := conn.Write(req); err != nil {
			t.Fatalf("write request: %v", err)
		}
		hdr, _, _, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		if hdr.FrameType != frameTypeResponse {
			t.Fatalf("expected FrameResponse (4), got %d", hdr.FrameType)
		}
	})

	for _, vec := range vf.SectionsInvalid {
		t.Run("invalid/"+vec.Name, func(t *testing.T) {
			known := make(map[uint64]bool, len(vec.KnownSectionIDs))
			for _, id := range vec.KnownSectionIDs {
				known[id] = true
			}
			raw := mustHex(t, vec.Hex)
			_, err := decodeSectionsStrict(raw, vec.MaxSections, vec.MaxSectionLen, known)
			if err == nil {
				t.Fatalf("expected decodeSectionsStrict(%x) to fail", raw)
			}
			var we wireErr
			if !errors.As(err, &we) || we.code != vec.ExpectedWireErrorCode {
				t.Fatalf("got error %v, want wire code %d", err, vec.ExpectedWireErrorCode)
			}

			// Verify against live nativewire.Server (wrapping with CommandGetMany header so
			// duplicate_singleton_section_id and unknown_critical_section hit real schema validation).
			if vec.Name == "max_sections_exceeded" {
				// Server's default MaxSections is 1024; test 1025 sections live below.
				return
			}
			conn, _ := startPipeConn(t, env.server)
			sendHelloRaw(t, conn)
			var body []byte
			cmdPayload := append(append(binary.AppendUvarint(nil, 50), 1), 0)
			body = appendSection(body, sectionCommandHeader, 0, cmdPayload)
			if vec.Name == "duplicate_singleton_section_id" || vec.Name == "unknown_critical_section" {
				body = appendSection(body, sectionDocumentIDs, 0, encodeByteVector(nil))
			}
			body = append(body, raw...)
			req := append(encodeHeader(decodedHeader{
				VersionMajor: tdb1VersionMajor,
				VersionMinor: tdb1VersionMinor,
				FrameType:    frameTypeRequest,
				RequestID:    2,
				BodyLen:      uint64(len(body)),
			}), body...)
			if _, err := conn.Write(req); err != nil {
				t.Fatalf("write invalid section REQUEST: %v", err)
			}
			hdr, respBody, _, err := readRawFrame(conn, 16<<20)
			if err != nil {
				t.Fatalf("read ERROR frame: %v", err)
			}
			if hdr.FrameType != frameTypeError {
				t.Fatalf("expected FrameError (6), got %d", hdr.FrameType)
			}
			secs, err := decodeSectionsStrict(respBody, 64, 16<<20, nil)
			if err != nil || len(secs) != 1 || secs[0].ID != sectionError {
				t.Fatalf("unexpected error sections: %+v err=%v", secs, err)
			}
			code, _, msg, err := decodeErrorSection(secs[0].Payload)
			if err != nil {
				t.Fatalf("decodeErrorSection: %v", err)
			}
			if code != vec.ExpectedWireErrorCode {
				t.Fatalf("server returned error code %d (%q), want %d", code, msg, vec.ExpectedWireErrorCode)
			}
		})
	}

	// Verify live server enforces its default MaxSections (1024) limit.
	t.Run("live_server_max_sections_1025_rejected", func(t *testing.T) {
		conn, _ := startPipeConn(t, env.server)
		sendHelloRaw(t, conn)
		var body []byte
		for i := uint64(0); i < 1025; i++ {
			body = appendSection(body, 1000+i, 0, nil)
		}
		req := append(encodeHeader(decodedHeader{
			VersionMajor: tdb1VersionMajor,
			VersionMinor: tdb1VersionMinor,
			FrameType:    frameTypeRequest,
			RequestID:    2,
			BodyLen:      uint64(len(body)),
		}), body...)
		if _, err := conn.Write(req); err != nil {
			t.Fatalf("write 1025-section REQUEST: %v", err)
		}
		hdr, respBody, _, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read ERROR frame: %v", err)
		}
		if hdr.FrameType != frameTypeError {
			t.Fatalf("expected FrameError (6), got %d", hdr.FrameType)
		}
		secs, err := decodeSectionsStrict(respBody, 64, 16<<20, nil)
		if err != nil || len(secs) != 1 || secs[0].ID != sectionError {
			t.Fatalf("unexpected error sections: %+v err=%v", secs, err)
		}
		code, _, msg, err := decodeErrorSection(secs[0].Payload)
		if err != nil || code != errResourceExhausted {
			t.Fatalf("got error code %d (%q) err=%v, want %d", code, msg, err, errResourceExhausted)
		}
	})
}

func TestCollectionRefVectors(t *testing.T) {
	vf := loadVectors(t)
	for _, vec := range vf.CollectionRefs {
		t.Run(vec.Name, func(t *testing.T) {
			want := mustHex(t, vec.PayloadHex)
			var got []byte
			switch vec.Kind {
			case "name":
				// Tag 0x01 followed directly by raw UTF-8 bytes (NO inner length prefix).
				got = append([]byte{0x01}, vec.CollectionName...)
			case "handle":
				got = append([]byte{0x02}, binary.AppendUvarint(nil, mustUint64(t, vec.Handle))...)
			default:
				t.Fatalf("unknown collection_ref kind %q", vec.Kind)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("encoded = %x, want %x", got, want)
			}
		})
	}
}

func TestWireCapturedFrames(t *testing.T) {
	vf := loadVectors(t)
	env := newTestEnv(t, 16<<20)

	if _, err := env.manager.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := env.manager.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	doc1Payload := []byte(`{"id":"doc-1","ok":true}`)
	if _, err := col.Insert([]byte("doc-1"), doc1Payload); err != nil {
		t.Fatalf("Insert doc-1: %v", err)
	}

	// 1. Capture exact wire bytes emitted by nativewire.NewClient for Hello, Ping, and GetMany v1.
	t.Run("client_capture_hello_ping_get_many_v1", func(t *testing.T) {
		rawConn, _ := startPipeConn(t, env.server)
		rec := &recordingConn{Conn: rawConn}
		client := nativewire.NewClient(rec)
		defer func() { _ = client.Close() }()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// HELLO
		if err := client.Hello(ctx); err != nil {
			t.Fatalf("client.Hello: %v", err)
		}
		gotHello := rec.takeWritten()
		wantHello := mustHex(t, vf.WireFrames["hello_request"].Hex)
		if !bytes.Equal(gotHello, wantHello) {
			t.Fatalf("HELLO wire mismatch:\n got: %x\nwant: %x", gotHello, wantHello)
		}
		_ = rec.takeRead()

		// PING / PONG
		if err := client.Ping(ctx); err != nil {
			t.Fatalf("client.Ping: %v", err)
		}
		gotPing := rec.takeWritten()
		gotPong := rec.takeRead()
		wantPing := mustHex(t, vf.WireFrames["ping_request"].Hex)
		wantPong := mustHex(t, vf.WireFrames["pong_response"].Hex)
		if !bytes.Equal(gotPing, wantPing) {
			t.Fatalf("PING wire mismatch:\n got: %x\nwant: %x", gotPing, wantPing)
		}
		if !bytes.Equal(gotPong, wantPong) {
			t.Fatalf("PONG wire mismatch:\n got: %x\nwant: %x", gotPong, wantPong)
		}

		// GetMany v1 ("docs", ["doc-1", "doc-2"])
		docs, present, err := client.GetMany(ctx, "docs", [][]byte{[]byte("doc-1"), []byte("doc-2")})
		if err != nil {
			t.Fatalf("client.GetMany: %v", err)
		}
		if len(present) != 2 || !present[0] || present[1] {
			t.Fatalf("unexpected present bitmap: %v", present)
		}
		if !bytes.Equal(docs[0], doc1Payload) || len(docs[1]) != 0 {
			t.Fatalf("unexpected docs: %q, %q", docs[0], docs[1])
		}
		gotGetMany := rec.takeWritten()
		wantGetMany := mustHex(t, vf.WireFrames["get_many_v1_request"].Hex)
		if !bytes.Equal(gotGetMany, wantGetMany) {
			t.Fatalf("GetMany v1 wire mismatch:\n got: %x\nwant: %x", gotGetMany, wantGetMany)
		}
	})

	// 2. Replay raw golden GetMany v1 request directly into nativewire.Server and verify response sections.
	t.Run("raw_replay_get_many_v1", func(t *testing.T) {
		conn, _ := startPipeConn(t, env.server)
		sendHelloRaw(t, conn)
		rawReq := mustHex(t, vf.WireFrames["get_many_v1_request"].Hex)
		if _, err := conn.Write(rawReq); err != nil {
			t.Fatalf("write raw GetMany v1: %v", err)
		}
		hdr, body, _, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		if hdr.FrameType != frameTypeResponse || hdr.RequestID != 3 {
			t.Fatalf("unexpected response header: %+v", hdr)
		}
		secs, err := decodeSectionsStrict(body, 64, 16<<20, nil)
		if err != nil {
			t.Fatalf("decode response sections: %v", err)
		}
		secMap := make(map[uint64][]byte, len(secs))
		for _, s := range secs {
			secMap[s.ID] = s.Payload
		}
		if !bytes.Equal(secMap[sectionPresenceBitmap], []byte{0x01}) {
			t.Fatalf("presence bitmap = %x, want 01", secMap[sectionPresenceBitmap])
		}
		gotDocs, err := decodeByteVectorStrict(secMap[sectionDocuments], 0, 0)
		if err != nil {
			t.Fatalf("decode SectionDocuments: %v", err)
		}
		if len(gotDocs) != 2 || !bytes.Equal(gotDocs[0], doc1Payload) || len(gotDocs[1]) != 0 {
			t.Fatalf("unexpected response docs: %+v", gotDocs)
		}
	})

	// 3. Verify exact wire-captured ERROR frame when REQUEST is sent before HELLO.
	t.Run("raw_error_frame_hello_required", func(t *testing.T) {
		conn, _ := startPipeConn(t, env.server)
		rawReq := encodeHeader(decodedHeader{
			VersionMajor: tdb1VersionMajor,
			VersionMinor: tdb1VersionMinor,
			FrameType:    frameTypeRequest,
			RequestID:    1,
			BodyLen:      0,
		})
		if _, err := conn.Write(rawReq); err != nil {
			t.Fatalf("write pre-hello REQUEST: %v", err)
		}
		_, _, fullResp, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read ERROR frame: %v", err)
		}
		wantErr := mustHex(t, vf.WireFrames["error_frame_hello_required"].Hex)
		if !bytes.Equal(fullResp, wantErr) {
			t.Fatalf("ERROR wire mismatch:\n got: %x\nwant: %x", fullResp, wantErr)
		}
	})

	// 4. Replay raw golden GetMany v2 (typed generation-checked fetch) against documentservice index "idx".
	t.Run("raw_replay_get_many_v2", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		info, err := env.docSvc.CreateIndex(ctx, documentservice.CreateIndexRequest{
			Name:       "idx",
			Dimension:  4,
			Metric:     documentservice.MetricCosine,
			TypedInput: true,
			VectorIndexOptions: &documentservice.BenchmarkVectorIndexOptions{
				Strategy: collections.VectorIndexStrategyColumnGraph,
			},
		})
		if err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		if info.Generation != 1 {
			t.Fatalf("expected initial generation 1, got %d", info.Generation)
		}
		if _, err := env.docSvc.UpsertDocuments(ctx, "idx", documentservice.UpsertDocumentsRequest{
			Documents: []documentservice.Document{
				{ID: "doc-1", Content: "hello tdb1", Embedding: []float32{1, 0, 0, 0}},
			},
		}); err != nil {
			t.Fatalf("UpsertDocuments: %v", err)
		}

		conn, _ := startPipeConn(t, env.server)
		sendHelloRaw(t, conn)
		rawReq := mustHex(t, vf.WireFrames["get_many_v2_request"].Hex)
		if _, err := conn.Write(rawReq); err != nil {
			t.Fatalf("write raw GetMany v2: %v", err)
		}
		hdr, body, _, err := readRawFrame(conn, 16<<20)
		if err != nil {
			t.Fatalf("read GetMany v2 response: %v", err)
		}
		if hdr.FrameType != frameTypeResponse || hdr.RequestID != 4 {
			t.Fatalf("unexpected GetMany v2 response header: %+v (body=%x)", hdr, body)
		}
		secs, err := decodeSectionsStrict(body, 64, 16<<20, nil)
		if err != nil {
			t.Fatalf("decode GetMany v2 response sections: %v", err)
		}
		secMap := make(map[uint64][]byte, len(secs))
		for _, s := range secs {
			secMap[s.ID] = s.Payload
		}
		if !bytes.Equal(secMap[sectionPresenceBitmap], []byte{0x01}) {
			t.Fatalf("presence bitmap = %x, want 01", secMap[sectionPresenceBitmap])
		}
		gotDocs, err := decodeByteVectorStrict(secMap[sectionDocuments], 0, 0)
		if err != nil {
			t.Fatalf("decode GetMany v2 SectionDocuments: %v", err)
		}
		if len(gotDocs) != 1 || !bytes.Contains(gotDocs[0], []byte(`"doc-1"`)) {
			t.Fatalf("unexpected GetMany v2 docs: %q", gotDocs)
		}
	})
}

func TestTDB1TestServerEndToEnd(t *testing.T) {
	binPath := filepath.Join(t.TempDir(), "tdb1-testserver")
	buildCmd := exec.Command("go", "build", "-trimpath", "-o", binPath, "./cmd/tdb1-testserver")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build tdb1-testserver: %v\n%s", err, out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, binPath)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start tdb1-testserver: %v", err)
	}

	var (
		waitOnce sync.Once
		waitErr  error
	)
	reap := func(forceKill bool) error {
		waitOnce.Do(func() {
			_ = stdin.Close()
			if forceKill {
				cancel()
			}
			waitErr = cmd.Wait()
		})
		return waitErr
	}
	t.Cleanup(func() {
		_ = reap(true)
	})

	lineCh := make(chan string, 1)
	readErrCh := make(chan error, 1)
	go func() {
		line, readErr := bufio.NewReader(stdout).ReadString('\n')
		if readErr != nil {
			readErrCh <- readErr
			return
		}
		lineCh <- line
	}()

	var readyLine string
	select {
	case readyLine = <-lineCh:
	case readErr := <-readErrCh:
		_ = reap(true)
		t.Fatalf("read readiness line: %v (stderr=%s)", readErr, stderr.String())
	case <-time.After(10 * time.Second):
		_ = reap(true)
		t.Fatalf("timed out waiting for tdb1-testserver readiness line (stderr=%s)", stderr.String())
	}

	var ready struct {
		HTTPURL       string `json:"http_url"`
		NativeAddress string `json:"native_address"`
	}
	if err := json.Unmarshal([]byte(readyLine), &ready); err != nil {
		t.Fatalf("unmarshal readiness line %q: %v", readyLine, err)
	}
	if ready.HTTPURL == "" || ready.NativeAddress == "" {
		t.Fatalf("incomplete readiness payload: %+v", ready)
	}

	// 1. Verify HTTP document service health endpoint.
	httpResp, err := http.Get(ready.HTTPURL + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	defer func() { _ = httpResp.Body.Close() }()
	if httpResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/health status = %d, want 200", httpResp.StatusCode)
	}
	var health map[string]any
	if err := json.NewDecoder(httpResp.Body).Decode(&health); err != nil {
		t.Fatalf("decode health JSON: %v", err)
	}
	if okVal, _ := health["ok"].(bool); !okVal {
		t.Fatalf("expected health.ok=true, got %+v", health)
	}

	// 1b. Verify HTTP typed index creation works against tdb1-testserver.
	createBody := bytes.NewBufferString(`{"name":"smoke_typed","dimension":4,"metric":"cosine","typed_input":true,"vector_index_options":{"strategy":"column_graph"}}`)
	createResp, err := http.Post(ready.HTTPURL+"/v1/indexes", "application/json", createBody)
	if err != nil {
		t.Fatalf("POST /v1/indexes: %v", err)
	}
	defer func() { _ = createResp.Body.Close() }()
	if createResp.StatusCode != http.StatusOK {
		rawBody, _ := io.ReadAll(createResp.Body)
		t.Fatalf("POST /v1/indexes status = %d, want 200 (body=%s)", createResp.StatusCode, rawBody)
	}

	// 2. Verify TCP TDB1 native-wire endpoint via public nativewire.DialContext.
	client, err := nativewire.DialContext(ctx, "tcp", ready.NativeAddress)
	if err != nil {
		t.Fatalf("nativewire.DialContext(%s): %v", ready.NativeAddress, err)
	}
	if err := client.Ping(ctx); err != nil {
		_ = client.Close()
		t.Fatalf("client.Ping: %v", err)
	}
	if _, err := client.Stats(ctx); err != nil {
		_ = client.Close()
		t.Fatalf("client.Stats: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("client.Close: %v", err)
	}

	// 3. Close stdin and verify clean shutdown (exit code 0).
	if err := reap(false); err != nil {
		t.Fatalf("tdb1-testserver exited with error after stdin EOF: %v (stderr=%s)", err, stderr.String())
	}
}

func TestTDB1TestServerImmediateStdinEOFShutdown(t *testing.T) {
	binPath := filepath.Join(t.TempDir(), "tdb1-testserver")
	buildCmd := exec.Command("go", "build", "-trimpath", "-o", binPath, "./cmd/tdb1-testserver")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build tdb1-testserver: %v\n%s", err, out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, binPath)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	cmd.Stdout = io.Discard

	if err := cmd.Start(); err != nil {
		t.Fatalf("start tdb1-testserver: %v", err)
	}
	// Close stdin immediately after launch to exercise early shutdown /
	// nativewire.ErrServerClosed handling cleanly.
	if err := stdin.Close(); err != nil {
		t.Fatalf("close stdin: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("tdb1-testserver exited non-zero on immediate stdin EOF: %v (stderr=%s)", err, stderr.String())
	}
}
