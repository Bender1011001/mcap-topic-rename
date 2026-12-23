package main

import (
	"bytes"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/foxglove/mcap/go/mcap"
)

func fixture(t *testing.T, crcs bool, profile string) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := mcap.NewWriter(&buf, &mcap.WriterOptions{IncludeCRC: crcs, Chunked: true, ChunkSize: 128,
		Compression: mcap.CompressionNone, OverrideLibrary: true})
	if err != nil {
		t.Fatal(err)
	}
	check := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	check(w.WriteHeader(&mcap.Header{Profile: profile, Library: "control-fixture"}))
	s := &mcap.Schema{ID: 9, Name: "opaque", Encoding: "test", Data: []byte("camera/main")}
	check(w.WriteSchema(s))
	a := &mcap.Channel{ID: 0, SchemaID: 9, Topic: "camera/main", MessageEncoding: "raw",
		Metadata: map[string]string{"old topic in metadata": "camera/main"}}
	b := &mcap.Channel{ID: 7, SchemaID: 9, Topic: "camera/next", MessageEncoding: "raw"}
	check(w.WriteChannel(a))
	check(w.WriteChannel(b))
	base := uint64(1700000000123456789)
	for j, id := range []uint16{0, 7, 0, 7} {
		if j == 2 {
			check(w.WriteSchema(s))
			check(w.WriteChannel(a))
		}
		check(w.WriteMessage(&mcap.Message{ChannelID: id, Sequence: uint32(90 + j), LogTime: base + uint64(j),
			PublishTime: base - 175 + uint64(j), Data: bytes.Repeat([]byte("camera/main camera/next\x00"), 8)}))
	}
	check(w.Close())
	return buf.Bytes()
}

func assertNativeMessages(t *testing.T, original, output []byte, r request) {
	t.Helper()
	for _, indexed := range []bool{false, true} {
		a, err := mcap.NewReader(bytes.NewReader(original))
		if err != nil {
			t.Fatal(err)
		}
		b, err := mcap.NewReader(bytes.NewReader(output))
		if err != nil {
			t.Fatal(err)
		}
		x, err := a.Messages(mcap.UsingIndex(indexed))
		if err != nil {
			t.Fatal(err)
		}
		y, err := b.Messages(mcap.UsingIndex(indexed))
		if err != nil {
			t.Fatal(err)
		}
		for {
			s, c, m, ea := x.NextInto(nil)
			q, d, n, eb := y.NextInto(nil)
			if errors.Is(ea, io.EOF) && errors.Is(eb, io.EOF) {
				break
			}
			if ea != nil || eb != nil {
				t.Fatalf("iterator %v, %v", ea, eb)
			}
			expect := c.Topic
			if c.ID == r.id {
				expect = r.new
			}
			if d.Topic != expect || c.ID != d.ID || d.Metadata["old topic in metadata"] != c.Metadata["old topic in metadata"] ||
				q.ID != s.ID || !bytes.Equal(q.Data, s.Data) || n.ChannelID != m.ChannelID || n.Sequence != m.Sequence ||
				n.LogTime != m.LogTime || n.PublishTime != m.PublishTime || !bytes.Equal(n.Data, m.Data) {
				t.Fatal("native message mismatch")
			}
		}
		a.Close()
		b.Close()
	}
}

func TestReadmeExample(t *testing.T) {
	in := filepath.Join("examples", "two-topics.mcap")
	original, err := os.ReadFile(in)
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "renamed.mcap")
	stats, err := run([]string{in, out, "0", "camera/main", "camera/front"})
	if err != nil {
		t.Fatal(err)
	}
	if stats.Messages != 4 || stats.Chunks != 4 || stats.ChangedChunks != 2 || stats.CopiedChunks != 2 {
		t.Fatalf("unexpected example receipt: %+v", stats)
	}
	edited, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	assertNativeMessages(t, original, edited, request{0, "camera/main", "camera/front"})
}

func TestRepeatedDeclarationAndUTF8(t *testing.T) {
	for _, cs := range []struct {
		name, new string
		crc       bool
	}{{"longer", "camera/Ã¦Â¸Â¬Ã¦Â¸Â©/recorded", true}, {"shorter", "Ã‚Âµ", true}, {"equal-byte-length", "camera/test", false}, {"disabled-crcs", "Ã‚Âµ", false}} {
		t.Run(cs.name, func(t *testing.T) {
			raw := fixture(t, cs.crc, "")
			dir := t.TempDir()
			in := filepath.Join(dir, "source.mcap")
			out := filepath.Join(dir, "output.mcap")
			if err := os.WriteFile(in, raw, 0600); err != nil {
				t.Fatal(err)
			}
			r := request{0, "camera/main", cs.new}
			stats, err := run([]string{in, out, "0", r.old, r.new})
			if err != nil {
				t.Fatal(err)
			}
			if stats.Declarations != 2 || stats.SummaryDeclarations != 1 || stats.ChangedChunks != 2 || stats.CopiedChunks != 2 ||
				stats.DataCRC != cs.crc || stats.SummaryCRC != cs.crc {
				t.Fatalf("unexpected counts %+v", stats)
			}
			source, err := os.ReadFile(in)
			if err != nil || !bytes.Equal(raw, source) {
				t.Fatal("input changed")
			}
			changed, err := os.ReadFile(out)
			if err != nil {
				t.Fatal(err)
			}
			assertNativeMessages(t, raw, changed, r)
		})
	}
}

func position(t *testing.T, raw []byte, tag mcap.OpCode, occurrence int, summary bool) int {
	t.Helper()
	f := len(raw) - 37
	start := int(le.Uint64(raw[f+9:]))
	lo, hi := 8, start-13
	if summary {
		lo, hi = start, f
	}
	for p := lo; p < hi; {
		if mcap.OpCode(raw[p]) == tag {
			if occurrence == 0 {
				return p
			}
			occurrence--
		}
		p += 9 + int(le.Uint64(raw[p+1:]))
	}
	t.Fatal("test record missing")
	return -1
}

func mainCRCs(raw []byte) {
	f := len(raw) - 37
	start := int(le.Uint64(raw[f+9:]))
	le.PutUint32(raw[start-4:], crc32.ChecksumIEEE(raw[:start-13]))
	le.PutUint32(raw[f+25:], crc32.ChecksumIEEE(raw[start:f+25]))
}

func TestRejectInvalid(t *testing.T) {
	cases := []struct {
		name, want string
		alter      func(*testing.T, []byte)
	}{
		{"bad-summary-crc", "summary CRC mismatch", func(_ *testing.T, d []byte) { d[len(d)-12] ^= 1 }},
		{"bad-data-crc", "data CRC mismatch", func(_ *testing.T, d []byte) {
			summaryStart := le.Uint64(d[len(d)-37+9:])
			d[summaryStart-4] ^= 1
		}},
		{"bad-chunk-crc-with-valid-data-crc", "chunk CRC mismatch", func(t *testing.T, d []byte) { p := position(t, d, mcap.OpChunk, 0, false); d[p+9+24] ^= 1; mainCRCs(d) }},
		{"bad-message-offset-with-valid-crcs", "message index does not resolve", func(t *testing.T, d []byte) {
			p := position(t, d, mcap.OpMessageIndex, 0, false)
			d[p+9+14] ^= 1
			mainCRCs(d)
		}},
		{"bad-chunk-offset-with-valid-crcs", "chunk index does not match data", func(t *testing.T, d []byte) {
			p := position(t, d, mcap.OpChunkIndex, 0, true)
			d[p+9+16] ^= 1
			mainCRCs(d)
		}},
		{"conflicting-channel-with-valid-crcs", "inconsistent declaration", func(t *testing.T, d []byte) {
			p := position(t, d, mcap.OpChannel, 1, true)
			d[p+9+8] ^= 1
			mainCRCs(d)
		}},
		{"ambiguous-summary-id", "has topic", func(t *testing.T, d []byte) {
			p := position(t, d, mcap.OpChannel, 1, true)
			le.PutUint16(d[p+9:], 0)
			mainCRCs(d)
		}},
		{"bad-summary-group-with-valid-crcs", "invalid summary offset range", func(t *testing.T, d []byte) {
			p := position(t, d, mcap.OpSummaryOffset, 0, true)
			d[p+10] ^= 1
			mainCRCs(d)
		}},
		{"unknown-data-record", "unsupported data record", func(t *testing.T, d []byte) { p := position(t, d, mcap.OpChunk, 0, false); d[p] = 128; mainCRCs(d) }},
	}
	r := request{0, "camera/main", "camera/longer-name"}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src := fixture(t, true, "")
			c.alter(t, src)
			dir := t.TempDir()
			in := filepath.Join(dir, "input.mcap")
			out := filepath.Join(dir, "output.mcap")
			if err := os.WriteFile(in, src, 0600); err != nil {
				t.Fatal(err)
			}
			_, err := run([]string{in, out, "0", r.old, r.new})
			if err == nil || !bytes.Contains([]byte(err.Error()), []byte(c.want)) {
				t.Fatalf("expected %q, received %v", c.want, err)
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Fatal("partial output published")
			}
			left, err := os.ReadDir(dir)
			if err != nil || len(left) != 1 {
				t.Fatal("temporary file remained")
			}
			still, err := os.ReadFile(in)
			if err != nil || !bytes.Equal(src, still) {
				t.Fatal("input changed")
			}
		})
	}
}

func TestSelectorsAndNoClobber(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "input.mcap")
	out := filepath.Join(dir, "output.mcap")
	original := fixture(t, true, "")
	if err := os.WriteFile(in, original, 0600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ name, id, old, new string }{{"occupied-topic", "0", "camera/main", "camera/next"}, {"stale-precondition", "0", "camera/next", "new"},
		{"missing-id", "5", "missing", "new"}, {"same-topic", "0", "camera/main", "camera/main"}} {
		t.Run(c.name, func(t *testing.T) {
			_, err := run([]string{in, out, c.id, c.old, c.new})
			if err == nil {
				t.Fatal("request accepted")
			}
		})
	}
	for _, p := range []string{in, out} {
		if p == out {
			if err := os.WriteFile(out, original, 0600); err != nil {
				t.Fatal(err)
			}
		}
		_, err := run([]string{in, p, "0", "camera/main", "new"})
		if err == nil {
			t.Fatal("existing output accepted")
		}
		got, err := os.ReadFile(p)
		if err != nil || !bytes.Equal(got, original) {
			t.Fatal("existing output changed")
		}
	}
}

func TestNamedProfilesDeclined(t *testing.T) {
	for _, profile := range []string{"ros1", "ros2", "custom"} {
		t.Run(profile, func(t *testing.T) {
			dir := t.TempDir()
			in, out := filepath.Join(dir, "input.mcap"), filepath.Join(dir, "output.mcap")
			if err := os.WriteFile(in, fixture(t, true, profile), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := run([]string{in, out, "0", "camera/main", "camera/renamed"})
			if err == nil || !strings.Contains(err.Error(), "unsupported header profile") {
				t.Fatalf("expected a profile refusal, received %v", err)
			}
			if _, err := os.Stat(out); !os.IsNotExist(err) {
				t.Fatal("published a file with an unsupported profile")
			}
		})
	}
}
