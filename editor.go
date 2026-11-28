package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"unicode/utf8"

	mmap "github.com/edsrzf/mmap-go"
	"github.com/foxglove/mcap/go/mcap"
	"github.com/klauspost/compress/zstd"
)

const usage = "usage: mcap-topic-rename INPUT NEW_OUTPUT CHANNEL_ID OLD_TOPIC NEW_TOPIC"

type request struct {
	id       uint16
	old, new string
}

func (r request) check(c *mcap.Channel) error {
	if c.ID == r.id && c.Topic != r.old {
		return fmt.Errorf("channel %d has topic %q, expected %q", r.id, c.Topic, r.old)
	}
	if c.ID != r.id && (c.Topic == r.old || c.Topic == r.new) {
		return fmt.Errorf("ambiguous or occupied topic %q", c.Topic)
	}
	return nil
}

func streamFile(src *os.File, dst io.Writer, req request) (metrics, error) {
	e := edit{req: req, positions: map[uint64]uint64{}, schemas: map[uint16][]byte{}, channels: map[uint16][]byte{},
		summarySchemas: map[uint16]bool{}, summaryChannels: map[uint16]bool{}, chunks: map[uint64]*chunkMeta{},
		counts: map[uint16]uint64{}, minTime: math.MaxUint64}
	info, err := src.Stat()
	if err != nil {
		return e.stats, err
	}
	if strconv.IntSize != 64 || info.Size() < 67 || info.Size() > 8<<30 {
		return e.stats, errors.New("requires a 64-bit host and an input at most 8 GiB")
	}
	// The summary decoder uses absolute source offsets. Map the address range, touching
	// only the magic, DataEnd, summary and footer pages. All data records are read sequentially.
	view, err := mmap.Map(src, mmap.RDONLY, 0)
	if err != nil {
		return e.stats, err
	}
	defer view.Unmap()
	fileEnd := len(view)
	fAt := fileEnd - 37
	if !bytes.Equal(view[:8], mcap.Magic) || !bytes.Equal(view[fileEnd-8:], mcap.Magic) || view[fAt] != byte(mcap.OpFooter) || le.Uint64(view[fAt+1:]) != 20 {
		return e.stats, errors.New("invalid MCAP bounds")
	}
	f, err := mcap.ParseFooter(view[fAt+9:])
	if err != nil {
		return e.stats, err
	}
	if f.SummaryStart < 30 || f.SummaryStart >= f.SummaryOffsetStart || f.SummaryOffsetStart >= uint64(fAt) || uint64(fAt)-f.SummaryStart > 64<<20 {
		return e.stats, errors.New("requires a grouped summary at most 64 MiB")
	}
	if f.SummaryCRC != 0 {
		if crc32.ChecksumIEEE(view[f.SummaryStart:fileEnd-12]) != f.SummaryCRC {
			return e.stats, errors.New("summary CRC mismatch")
		}
		e.stats.SummaryCRC = true
	}
	dataEnd := int64(f.SummaryStart) - 13
	if view[dataEnd] != byte(mcap.OpDataEnd) || le.Uint64(view[dataEnd+1:]) != 4 {
		return e.stats, errors.New("missing data end")
	}
	expected := le.Uint32(view[dataEnd+9:])
	e.dec, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxChunk))
	if err != nil {
		return e.stats, err
	}
	defer e.dec.Close()
	e.enc, err = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return e.stats, err
	}
	defer e.enc.Close()
	e.out = sink{writer: dst, checksum: expected != 0}
	e.out.bytes(mcap.Magic)
	var in io.Reader = io.NewSectionReader(src, 8, dataEnd-8)
	crc := crc32.NewIEEE()
	if expected != 0 {
		crc.Write(mcap.Magic)
		in = io.TeeReader(in, crc)
		e.stats.DataCRC = true
	}
	reader := bufio.NewReaderSize(in, 1<<20)
	var hdr [9]byte
	var buf []byte
	for at := int64(8); at < dataEnd; {
		if len(e.positions) >= 1_000_000 {
			return e.stats, errors.New("data-record count limit exceeded")
		}
		if _, err = io.ReadFull(reader, hdr[:]); err != nil {
			return e.stats, err
		}
		size := le.Uint64(hdr[1:])
		if dataEnd-at < 9 || size > uint64(dataEnd-at-9) || size > 70<<20 {
			return e.stats, errors.New("record crosses boundary or exceeds 70 MiB")
		}
		if uint64(cap(buf)) < size {
			buf = make([]byte, size)
		}
		buf = buf[:size]
		if _, err = io.ReadFull(reader, buf); err != nil {
			return e.stats, err
		}
		if err = e.data(int(at), mcap.OpCode(hdr[0]), buf); err != nil {
			return e.stats, fmt.Errorf("data offset %d: %w", at, err)
		}
		at += 9 + int64(size)
	}
	if expected != 0 && crc.Sum32() != expected {
		return e.stats, errors.New("data CRC mismatch")
	}
	if err = e.finishIndexes(); err != nil {
		return e.stats, err
	}
	if e.stats.Declarations == 0 || e.counts[req.id] == 0 {
		return e.stats, errors.New("missing target declaration or messages")
	}
	outputCRC := e.out.crc
	if expected != 0 && outputCRC == 0 {
		return e.stats, errors.New("output data CRC would encode disabled sentinel")
	}
	e.out.checksum = false
	e.out.record(mcap.OpDataEnd, le.AppendUint32(nil, outputCRC))
	if err = e.summary(view, f, fAt); err != nil {
		return e.stats, err
	}
	return e.stats, e.out.err
}

func run(args []string) (metrics, error) {
	var empty metrics
	if len(args) != 5 {
		return empty, errors.New(usage)
	}
	id, err := strconv.ParseUint(args[2], 10, 16)
	if err != nil {
		return empty, err
	}
	old, newTopic := args[3], args[4]
	if !utf8.ValidString(old) || !utf8.ValidString(newTopic) || old == "" || newTopic == "" || old == newTopic || len(newTopic) > 65535 {
		return empty, errors.New("topics must be distinct, nonempty UTF-8 strings; new topic limit is 65535 bytes")
	}
	in, err := os.Open(args[0])
	if err != nil {
		return empty, err
	}
	defer in.Close()
	if _, err = os.Lstat(args[1]); !os.IsNotExist(err) {
		return empty, errors.New("output must be a new file")
	}
	temp, err := os.CreateTemp(filepath.Dir(args[1]), ".mcap-topic-*")
	if err != nil {
		return empty, err
	}
	defer func() { temp.Close(); os.Remove(temp.Name()) }()
	buffer := bufio.NewWriterSize(temp, 1<<20)
	result, err := streamFile(in, buffer, request{uint16(id), old, newTopic})
	if err != nil {
		return empty, err
	}
	if err = buffer.Flush(); err != nil {
		return empty, err
	}
	if err = temp.Close(); err != nil {
		return empty, err
	}
	if err = os.Link(temp.Name(), args[1]); err != nil {
		return empty, err
	}
	return result, nil
}

func main() {
	if len(os.Args) == 2 && (os.Args[1] == "--help" || os.Args[1] == "-h") {
		fmt.Println(usage)
		return
	}
	result, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if json.NewEncoder(os.Stdout).Encode(result) != nil {
		os.Exit(1)
	}
}
