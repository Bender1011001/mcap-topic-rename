package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math"
	"unicode/utf8"

	"github.com/foxglove/mcap/go/mcap"
	"github.com/klauspost/compress/zstd"
)

const maxChunk = 64 << 20

var le = binary.LittleEndian

// All inputs are bounded slices. Offsets passed to a visitor are relative to the given slice.
func walk(raw []byte, visit func(int, mcap.OpCode, []byte) error) error {
	for at := 0; at < len(raw); {
		if len(raw)-at < 9 {
			return fmt.Errorf("truncated record header at %d", at)
		}
		body := at + 9
		size := le.Uint64(raw[at+1 : body])
		if size > uint64(len(raw)-body) {
			return fmt.Errorf("record at %d crosses section boundary", at)
		}
		end := body + int(size)
		if err := visit(at, mcap.OpCode(raw[at]), raw[body:end]); err != nil {
			return fmt.Errorf("at %d: %w", at, err)
		}
		at = end
	}
	return nil
}

func emit(dst []byte, op mcap.OpCode, body []byte) []byte {
	dst = append(dst, byte(op))
	dst = le.AppendUint64(dst, uint64(len(body)))
	return append(dst, body...)
}

type metrics struct {
	Messages            uint64   `json:"messages"`
	Chunks              int      `json:"chunks"`
	CopiedChunks        int      `json:"byte_identical_chunk_records"`
	CopiedBytes         uint64   `json:"copied_compressed_payload_bytes"`
	ChangedChunks       int      `json:"changed_chunks"`
	Declarations        int      `json:"renamed_data_declarations"`
	SummaryDeclarations int      `json:"renamed_summary_declarations"`
	ChunkCRCs           int      `json:"verified_nonzero_chunk_crcs"`
	DataCRC             bool     `json:"verified_nonzero_data_crc"`
	SummaryCRC          bool     `json:"verified_nonzero_summary_crc"`
	MessageIndexEntries uint64   `json:"verified_message_index_entries"`
	NewRelativeOffsets  uint64   `json:"changed_message_index_offsets"`
	MovedChunks         int      `json:"relocated_chunk_start_offsets"`
	FirstIndexChange    *witness `json:"first_shifted_message,omitempty"`
	FirstChunkMove      *witness `json:"first_moved_chunk,omitempty"`
}

type witness struct {
	Old     uint64 `json:"old"`
	New     uint64 `json:"new"`
	Channel uint16 `json:"channel,omitempty"`
}
type chunkMeta struct {
	oldStart, newStart, oldLength, newLength, oldRaw, newRaw, oldStored, newStored uint64
	startTime, endTime, indexBytes                                                 uint64
	codec                                                                          string
	indexes                                                                        map[uint16]uint64
	summarized                                                                     bool
}
type messageRef struct {
	channel         uint16
	time, newOffset uint64
}
type chunkIndexCheck struct {
	meta    *chunkMeta
	pending map[uint64]messageRef
}

type edit struct {
	req                             request
	out                             sink
	stats                           metrics
	dec                             *zstd.Decoder
	enc                             *zstd.Encoder
	scratch                         []byte
	positions                       map[uint64]uint64
	schemas, channels               map[uint16][]byte
	summarySchemas, summaryChannels map[uint16]bool
	chunks                          map[uint64]*chunkMeta
	current                         *chunkIndexCheck
	counts                          map[uint16]uint64
	minTime, maxTime                uint64
}

// The destination is a private temporary file until the last structural check passes.
type sink struct {
	writer   io.Writer
	pos      uint64
	crc      uint32
	checksum bool
	err      error
}

func (s *sink) bytes(data []byte) {
	if s.err != nil {
		return
	}
	var n int
	n, s.err = s.writer.Write(data)
	if s.err == nil && n != len(data) {
		s.err = io.ErrShortWrite
	}
	s.pos += uint64(n)
	if s.checksum {
		s.crc = crc32.Update(s.crc, crc32.IEEETable, data[:n])
	}
}

func (s *sink) record(op mcap.OpCode, body []byte) {
	var hdr [9]byte
	hdr[0] = byte(op)
	le.PutUint64(hdr[1:], uint64(len(body)))
	s.bytes(hdr[:])
	s.bytes(body)
}

// Declarations are left byte-for-byte intact except for the requested topic's length and bytes.
// Conflicting IDs and fields not understood by this bounded editor are rejected.
func (e *edit) declaration(op mcap.OpCode, body []byte, summary bool) ([]byte, error) {
	var id uint16
	var c *mcap.Channel
	var err error
	data, repeats := e.schemas, e.summarySchemas
	if op == mcap.OpSchema {
		s, err := mcap.ParseSchema(body)
		if err != nil {
			return nil, err
		}
		if s.ID == 0 || len(body) != 14+len(s.Name)+len(s.Encoding)+len(s.Data) || !utf8.ValidString(s.Name) || !utf8.ValidString(s.Encoding) {
			return nil, errors.New("invalid or extended schema")
		}
		id = s.ID
	} else {
		c, err = mcap.ParseChannel(body)
		if err != nil {
			return nil, err
		}
		n := 16 + len(c.Topic) + len(c.MessageEncoding)
		if !utf8.ValidString(c.Topic) || !utf8.ValidString(c.MessageEncoding) {
			return nil, errors.New("invalid channel strings")
		}
		for k, v := range c.Metadata {
			if !utf8.ValidString(k) || !utf8.ValidString(v) {
				return nil, errors.New("invalid channel metadata")
			}
			n += 8 + len(k) + len(v)
		}
		if len(body) != n {
			return nil, errors.New("duplicate channel metadata or extended channel")
		}
		if c.SchemaID != 0 && e.schemas[c.SchemaID] == nil {
			return nil, errors.New("channel refers to an undeclared schema")
		}
		if err = e.req.check(c); err != nil {
			return nil, err
		}
		id, data, repeats = c.ID, e.channels, e.summaryChannels
	}
	if previous, ok := data[id]; ok {
		if !bytes.Equal(previous, body) {
			return nil, fmt.Errorf("inconsistent declaration for %s id %d", op, id)
		}
	} else if summary {
		return nil, errors.New("summary declaration absent in data")
	} else {
		data[id] = bytes.Clone(body)
	}
	if summary {
		if repeats[id] {
			return nil, errors.New("duplicate summary declaration")
		}
		repeats[id] = true
	}
	if c == nil || id != e.req.id {
		return body, nil
	}
	if summary {
		e.stats.SummaryDeclarations++
	} else {
		e.stats.Declarations++
	}
	b := make([]byte, 0, len(body)-len(c.Topic)+len(e.req.new))
	b = append(b, body[:4]...)
	b = le.AppendUint32(b, uint32(len(e.req.new)))
	b = append(b, e.req.new...)
	return append(b, body[8+len(c.Topic):]...), nil
}

func (e *edit) finishIndexes() error {
	if e.current != nil && len(e.current.pending) != 0 {
		return errors.New("missing message index entries")
	}
	e.current = nil
	return nil
}

func (e *edit) data(at int, op mcap.OpCode, body []byte) error {
	if (at == 8) != (op == mcap.OpHeader) {
		return errors.New("missing or repeated header")
	}
	e.positions[uint64(at)] = e.out.pos
	if op != mcap.OpMessageIndex {
		if err := e.finishIndexes(); err != nil {
			return err
		}
	}
	var err error
	switch op {
	case mcap.OpHeader:
		h, err := mcap.ParseHeader(body)
		if err != nil {
			return err
		}
		if len(body) != 8+len(h.Profile)+len(h.Library) || !utf8.ValidString(h.Profile) || !utf8.ValidString(h.Library) {
			return errors.New("invalid or extended header")
		}
		if h.Profile != "" {
			return fmt.Errorf("unsupported header profile %q; expected an empty profile", h.Profile)
		}
	case mcap.OpSchema, mcap.OpChannel:
		body, err = e.declaration(op, body, false)
	case mcap.OpChunk:
		body, err = e.chunk(at, body)
	case mcap.OpMessageIndex:
		body, err = e.messageIndex(at, body)
	default:
		return fmt.Errorf("unsupported data record %s", op)
	}
	if err != nil {
		return err
	}
	e.out.record(op, body)
	return e.out.err
}

func (e *edit) chunk(at int, body []byte) ([]byte, error) {
	c, err := mcap.ParseChunk(body)
	if err != nil {
		return nil, err
	}
	if c.UncompressedSize > maxChunk || len(body) != 40+len(c.Compression)+len(c.Records) {
		return nil, errors.New("oversized or extended chunk")
	}
	raw := c.Records
	switch c.Compression {
	case "zstd":
		e.scratch, err = e.dec.DecodeAll(c.Records, e.scratch[:0])
		if err != nil {
			return nil, err
		}
		raw = e.scratch
	case "":
	default:
		return nil, fmt.Errorf("unsupported compression %q", c.Compression)
	}
	if uint64(len(raw)) != c.UncompressedSize {
		return nil, errors.New("decompressed size mismatch")
	}
	if c.UncompressedCRC != 0 {
		if crc32.ChecksumIEEE(raw) != c.UncompressedCRC {
			return nil, errors.New("chunk CRC mismatch")
		}
		e.stats.ChunkCRCs++
	}
	m := &chunkMeta{oldStart: uint64(at), newStart: e.out.pos, oldLength: uint64(9 + len(body)), oldRaw: uint64(len(raw)),
		oldStored: uint64(len(c.Records)), startTime: c.MessageStartTime, endTime: c.MessageEndTime, codec: c.Compression, indexes: map[uint16]uint64{}}
	m.newLength, m.newRaw, m.newStored = m.oldLength, m.oldRaw, m.oldStored
	e.chunks[m.oldStart] = m
	e.current = &chunkIndexCheck{meta: m, pending: map[uint64]messageRef{}}
	e.stats.Chunks++
	if m.oldStart != m.newStart {
		e.stats.MovedChunks++
		if e.stats.FirstChunkMove == nil {
			e.stats.FirstChunkMove = &witness{Old: m.oldStart, New: m.newStart}
		}
	}
	// Copy original spans only when a declaration changes. All message bodies stay opaque.
	var revised []byte
	last := 0
	delta := 0
	low, high := uint64(math.MaxUint64), uint64(0)
	err = walk(raw, func(p int, op mcap.OpCode, b []byte) error {
		switch op {
		case mcap.OpSchema, mcap.OpChannel:
			replacement, err := e.declaration(op, b, false)
			if err != nil {
				return err
			}
			if op == mcap.OpChannel && le.Uint16(b) == e.req.id {
				if revised == nil {
					revised = make([]byte, 0, len(raw)+len(replacement)-len(b))
				}
				revised = append(revised, raw[last:p]...)
				revised = emit(revised, op, replacement)
				last = p + 9 + len(b)
				delta += len(replacement) - len(b)
			}
		case mcap.OpMessage:
			var msg mcap.Message
			if err := msg.PopulateFrom(b, false); err != nil {
				return err
			}
			if e.channels[msg.ChannelID] == nil {
				return errors.New("message refers to undeclared channel")
			}
			e.current.pending[uint64(p)] = messageRef{msg.ChannelID, msg.LogTime, uint64(p + delta)}
			e.counts[msg.ChannelID]++
			e.stats.Messages++
			low = min(low, msg.LogTime)
			high = max(high, msg.LogTime)
		default:
			return fmt.Errorf("unsupported inner record %s", op)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(e.current.pending) > 0 {
		if c.MessageStartTime != low || c.MessageEndTime != high {
			return nil, errors.New("chunk time bounds mismatch")
		}
		e.minTime = min(e.minTime, low)
		e.maxTime = max(e.maxTime, high)
	} else if c.MessageStartTime != 0 || c.MessageEndTime != 0 {
		return nil, errors.New("unsupported empty chunk time bounds")
	}
	if revised == nil {
		e.stats.CopiedChunks++
		e.stats.CopiedBytes += m.oldStored
		return body, nil
	}
	e.stats.ChangedChunks++
	revised = append(revised, raw[last:]...)
	stored := revised
	if c.Compression == "zstd" {
		stored = e.enc.EncodeAll(revised, nil)
	}
	headerSize := 40 + len(c.Compression)
	b := make([]byte, headerSize, headerSize+len(stored))
	copy(b, body[:headerSize])
	le.PutUint64(b[16:], uint64(len(revised)))
	if c.UncompressedCRC != 0 {
		crc := crc32.ChecksumIEEE(revised)
		if crc == 0 {
			return nil, errors.New("new chunk CRC would encode the disabled sentinel")
		}
		le.PutUint32(b[24:], crc)
	}
	le.PutUint64(b[headerSize-8:], uint64(len(stored)))
	b = append(b, stored...)
	m.newLength, m.newRaw, m.newStored = uint64(9+len(b)), uint64(len(revised)), uint64(len(stored))
	return b, nil
}

func (e *edit) messageIndex(at int, b []byte) ([]byte, error) {
	if e.current == nil || len(b) < 6 || int(le.Uint32(b[2:])) != len(b)-6 || (len(b)-6)%16 != 0 || len(b) == 6 {
		return nil, errors.New("invalid or misplaced message index")
	}
	id := le.Uint16(b)
	m := e.current.meta
	if _, ok := m.indexes[id]; ok {
		return nil, errors.New("duplicate message index for channel")
	}
	m.indexes[id] = uint64(at)
	m.indexBytes += uint64(9 + len(b))
	out := b
	copied := false
	for p := 6; p < len(b); p += 16 {
		t, off := le.Uint64(b[p:]), le.Uint64(b[p+8:])
		ref, ok := e.current.pending[off]
		if !ok || ref.channel != id || ref.time != t {
			return nil, errors.New("message index does not resolve to its channel and time")
		}
		delete(e.current.pending, off)
		e.stats.MessageIndexEntries++
		if off != ref.newOffset {
			if !copied {
				out = bytes.Clone(b)
				copied = true
			}
			le.PutUint64(out[p+8:], ref.newOffset)
			e.stats.NewRelativeOffsets++
			if e.stats.FirstIndexChange == nil {
				e.stats.FirstIndexChange = &witness{Old: off, New: ref.newOffset, Channel: id}
			}
		}
	}
	return out, nil
}

func (e *edit) chunkIndex(b []byte) ([]byte, error) {
	ci, err := mcap.ParseChunkIndex(b)
	if err != nil {
		return nil, err
	}
	mapBytes := int(le.Uint32(b[32:]))
	if mapBytes != 10*len(ci.MessageIndexOffsets) || len(b) != 64+mapBytes+len(ci.Compression) {
		return nil, errors.New("duplicate or extended chunk-index offsets")
	}
	m, ok := e.chunks[ci.ChunkStartOffset]
	if !ok || m.summarized || ci.ChunkLength != m.oldLength || ci.CompressedSize != m.oldStored || ci.UncompressedSize != m.oldRaw ||
		ci.MessageStartTime != m.startTime || ci.MessageEndTime != m.endTime || string(ci.Compression) != m.codec ||
		ci.MessageIndexLength != m.indexBytes || !maps.Equal(ci.MessageIndexOffsets, m.indexes) {
		return nil, errors.New("chunk index does not match data")
	}
	m.summarized = true
	out := bytes.Clone(b)
	le.PutUint64(out[16:], m.newStart)
	le.PutUint64(out[24:], m.newLength)
	for p := 36; p < 36+mapBytes; p += 10 {
		le.PutUint64(out[p+2:], e.positions[le.Uint64(b[p+2:])])
	}
	le.PutUint64(out[len(out)-16:], m.newStored)
	le.PutUint64(out[len(out)-8:], m.newRaw)
	return out, nil
}

func (e *edit) statistics(b []byte) error {
	s, err := mcap.ParseStatistics(b)
	if err != nil {
		return err
	}
	if len(b) != 46+10*len(s.ChannelMessageCounts) || s.MessageCount != e.stats.Messages ||
		int(s.SchemaCount) != len(e.schemas) || int(s.ChannelCount) != len(e.channels) || int(s.ChunkCount) != len(e.chunks) ||
		s.AttachmentCount != 0 || s.MetadataCount != 0 || s.MessageStartTime != e.minTime || s.MessageEndTime != e.maxTime ||
		!maps.Equal(s.ChannelMessageCounts, e.counts) {
		return errors.New("statistics mismatch or unsupported fields")
	}
	return nil
}

type group struct{ start, end uint64 }

func (e *edit) summary(src []byte, footer *mcap.Footer, footerAt int) error {
	groups := map[mcap.OpCode]group{}
	seen := map[mcap.OpCode]bool{}
	newSummary := e.out.pos
	e.out.checksum = footer.SummaryCRC != 0
	e.out.crc = 0
	err := walk(src[footer.SummaryStart:footer.SummaryOffsetStart], func(p int, op mcap.OpCode, b []byte) error {
		at := footer.SummaryStart + uint64(p)
		e.positions[at] = e.out.pos
		g, ok := groups[op]
		if ok && g.end != at {
			return errors.New("noncontiguous summary group")
		}
		if !ok {
			g.start = at
		}
		g.end = at + uint64(9+len(b))
		groups[op] = g
		var err error
		switch op {
		case mcap.OpSchema, mcap.OpChannel:
			b, err = e.declaration(op, b, true)
		case mcap.OpChunkIndex:
			b, err = e.chunkIndex(b)
		case mcap.OpStatistics:
			if ok {
				return errors.New("duplicate statistics")
			}
			err = e.statistics(b)
		default:
			return fmt.Errorf("unsupported summary record %s", op)
		}
		if err != nil {
			return err
		}
		e.out.record(op, b)
		return e.out.err
	})
	if err != nil {
		return err
	}
	if len(e.schemas) != len(e.summarySchemas) || len(e.channels) != len(e.summaryChannels) || e.stats.SummaryDeclarations != 1 {
		return errors.New("incomplete summary declarations")
	}
	for _, m := range e.chunks {
		if !m.summarized {
			return errors.New("missing chunk index")
		}
	}
	newOffsets := e.out.pos
	e.positions[footer.SummaryOffsetStart] = newOffsets
	err = walk(src[footer.SummaryOffsetStart:footerAt], func(_ int, op mcap.OpCode, b []byte) error {
		if op != mcap.OpSummaryOffset || len(b) != 17 {
			return errors.New("invalid summary offset")
		}
		k := mcap.OpCode(b[0])
		start, length := le.Uint64(b[1:]), le.Uint64(b[9:])
		end := start + length
		first, ok := e.positions[start]
		last, ok2 := e.positions[end]
		if seen[k] || end < start || start < footer.SummaryStart || end > footer.SummaryOffsetStart || !ok || !ok2 {
			return errors.New("invalid summary offset range")
		}
		if g, exists := groups[k]; exists {
			if start != g.start || end != g.end {
				return errors.New("summary offset does not cover its complete group")
			}
		} else if length != 0 || (k != mcap.OpAttachmentIndex && k != mcap.OpMetadataIndex && k != mcap.OpSchema && k != mcap.OpStatistics) {
			return errors.New("unsupported empty summary group")
		}
		seen[k] = true
		out := []byte{byte(k)}
		out = le.AppendUint64(out, first)
		out = le.AppendUint64(out, last-first)
		e.out.record(op, out)
		return e.out.err
	})
	if err != nil {
		return err
	}
	for k := range groups {
		if !seen[k] {
			return errors.New("missing summary offset for present group")
		}
	}
	f := le.AppendUint64([]byte{byte(mcap.OpFooter)}, 20)
	f = le.AppendUint64(f, newSummary)
	f = le.AppendUint64(f, newOffsets)
	e.out.bytes(f)
	crc := e.out.crc
	if e.out.checksum && crc == 0 {
		return errors.New("new summary CRC would encode the disabled sentinel")
	}
	e.out.checksum = false
	e.out.bytes(le.AppendUint32(nil, crc))
	e.out.bytes(mcap.Magic)
	return e.out.err
}
