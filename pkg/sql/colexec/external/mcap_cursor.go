// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package external

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/pierrec/lz4/v4"
)

const (
	mcapHeader = 1 + iota
	mcapFooter
	mcapSchema
	mcapChannelRecord
	mcapMessageRecord
	mcapChunk
	mcapMessageIndex
	mcapChunkIndex
	mcapAttachment
	mcapAttachmentIndex
	mcapStatistics
	mcapMetadata
	mcapMetadataIndex
	mcapSummaryOffset
	mcapDataEnd
)

const (
	mcapReadBlock     = 64 << 10
	mcapRecordLimit   = 16 << 20
	mcapChunkLimit    = 64 << 20
	mcapMessageHeader = 22
)

var mcapMagic = [...]byte{0x89, 'M', 'C', 'A', 'P', '0', '\r', '\n'}

// mcapInput limits individual provider/decoder reads and preserves an error
// returned together with data (io.ReadFull can otherwise swallow that error).
// There is no buffering or additional ownership here.
type mcapInput struct {
	ctx     context.Context
	src     io.Reader
	pending error
	pos     uint64
}

func (in *mcapInput) Read(p []byte) (int, error) {
	if err := in.ctx.Err(); err != nil {
		return 0, err
	}
	if in.pending != nil {
		return 0, in.pending
	}
	if len(p) > mcapReadBlock {
		p = p[:mcapReadBlock]
	}
	n, err := in.src.Read(p)
	in.pos += uint64(n)
	if err != nil {
		in.pending = err
	}
	if n == 0 && err == nil && len(p) != 0 {
		return 0, io.ErrNoProgress
	}
	return n, err
}

// mcapRecordFields consumes length-prefixed declaration fields without
// retaining strings or maps in the file-local ID tables.
type mcapRecordFields struct {
	ctx       context.Context
	remaining []byte
	valid     bool
}

func (f *mcapRecordFields) take(n int) []byte {
	if n < 0 || n > len(f.remaining) {
		f.valid = false
		return nil
	}
	b := f.remaining[:n]
	f.remaining = f.remaining[n:]
	return b
}

func (f *mcapRecordFields) prefixed() []byte {
	b := f.take(4)
	if !f.valid {
		return nil
	}
	n := binary.LittleEndian.Uint32(b)
	if uint64(n) > uint64(len(f.remaining)) {
		f.valid = false
		return nil
	}
	return f.take(int(n))
}

func (f *mcapRecordFields) stringBytes() []byte {
	b := f.prefixed()
	if !utf8.Valid(b) {
		f.valid = false
	}
	return b
}

func (f *mcapRecordFields) metadata() {
	data := f.prefixed()
	m := mcapRecordFields{ctx: f.ctx, remaining: data, valid: f.valid}
	for m.valid && len(m.remaining) != 0 {
		if m.ctx.Err() != nil {
			m.valid = false
			break
		}
		m.stringBytes()
		m.stringBytes()
	}
	f.valid = m.valid
}

type mcapChannel struct {
	fingerprint [32]byte
	route       int
	json        bool
}

type mcapMessage struct {
	route                int
	json                 bool
	sequence             uint32
	logTime, publishTime uint64
	data                 []byte
}

// mcapCursor owns file-local framing and declarations. The reader owns the
// provider closer and the per-attempt topic presence. A message's data aliases
// cursor scratch until the next call to next.
type mcapCursor struct {
	input              mcapInput
	chunk              bytes.Reader
	scratch            []byte
	skipBlock          []byte
	schemas            map[uint16][32]byte
	channels           map[uint16]mcapChannel
	routes             map[string]int
	presence           []bool
	file               int
	record             uint64
	crc                uint32
	summaryStart       uint64
	summaryOffsetStart uint64
	inSummary          bool
	finished           bool
}

func (c *mcapCursor) invalid(phase string) error {
	if err := c.input.ctx.Err(); err != nil {
		return err
	}
	return moerr.NewInvalidInputf(c.input.ctx, "MCAP file %d record %d: %s", c.file, c.record, phase)
}

func (c *mcapCursor) read(src io.Reader, b []byte, phase string) error {
	for len(b) != 0 {
		if err := c.input.ctx.Err(); err != nil {
			return err
		}
		n := min(len(b), mcapReadBlock)
		if _, err := io.ReadFull(src, b[:n]); err != nil {
			return c.ioError(phase, err)
		}
		// ReadFull may return nil for an exact-length read that also
		// reported a fatal source error. Surface it before yielding rows.
		if err := c.input.pending; err != nil && err != io.EOF {
			return c.ioError(phase, err)
		}
		b = b[n:]
	}
	return nil
}

func (c *mcapCursor) ioError(phase string, err error) error {
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return c.invalid(phase)
}

func (c *mcapCursor) start() error {
	var magic [8]byte
	if err := c.read(&c.input, magic[:], "leading magic"); err != nil {
		return err
	}
	if magic != mcapMagic {
		return c.invalid("leading magic")
	}
	c.crc = crc32.ChecksumIEEE(magic[:])
	var frame [9]byte
	if err := c.read(&c.input, frame[:], "header frame"); err != nil {
		return err
	}
	c.record++
	n := binary.LittleEndian.Uint64(frame[1:])
	if frame[0] != mcapHeader || n > mcapRecordLimit {
		return c.invalid("header frame")
	}
	c.crc = crc32.Update(c.crc, crc32.IEEETable, frame[:])
	b, err := c.buffer(c.checkedFile(), n, "header")
	if err != nil {
		return err
	}
	f := mcapRecordFields{ctx: c.input.ctx, remaining: b, valid: true}
	f.stringBytes()
	f.stringBytes()
	if !f.valid {
		return c.invalid("header fields")
	}
	return nil
}

// mcapCRCReader accounts for exactly the bytes consumed in the data/summary
// section. The frame header is accounted separately because DataEnd does not
// participate in the data CRC, and the Footer excludes its own final CRC.
type mcapCRCReader struct{ c *mcapCursor }

func (r mcapCRCReader) Read(b []byte) (int, error) {
	n, err := r.c.input.Read(b)
	r.c.crc = crc32.Update(r.c.crc, crc32.IEEETable, b[:n])
	return n, err
}
func (c *mcapCursor) checkedFile() io.Reader { return mcapCRCReader{c: c} }

func (c *mcapCursor) buffer(src io.Reader, n uint64, phase string) ([]byte, error) {
	if n > mcapRecordLimit {
		return nil, c.invalid(phase + " limit")
	}
	if cap(c.scratch) < int(n) {
		c.scratch = make([]byte, int(n))
	}
	c.scratch = c.scratch[:int(n)]
	if err := c.read(src, c.scratch, phase); err != nil {
		return nil, err
	}
	return c.scratch, nil
}

func (c *mcapCursor) skip(src io.Reader, n uint64) error {
	if n == 0 {
		return nil
	}
	if c.skipBlock == nil {
		c.skipBlock = make([]byte, mcapReadBlock)
	}
	for n != 0 {
		if err := c.input.ctx.Err(); err != nil {
			return err
		}
		k := min(n, uint64(len(c.skipBlock)))
		if err := c.read(src, c.skipBlock[:int(k)], "record body"); err != nil {
			return err
		}
		n -= k
	}
	return nil
}

func (c *mcapCursor) declaration(op byte, src io.Reader, n uint64) error {
	b, err := c.buffer(src, n, "declaration")
	if err != nil {
		return err
	}
	f := mcapRecordFields{ctx: c.input.ctx, remaining: b, valid: true}
	idBytes := f.take(2)
	if !f.valid {
		return c.invalid("declaration ID")
	}
	id := binary.LittleEndian.Uint16(idBytes)
	fingerprint := sha256.Sum256(b)
	if op == mcapSchema {
		f.stringBytes()
		f.stringBytes()
		f.prefixed()
		if !f.valid {
			return c.invalid("schema fields")
		}
		if id == 0 {
			return nil
		}
		if old, ok := c.schemas[id]; ok && old != fingerprint {
			return c.invalid("conflicting schema")
		}
		c.schemas[id] = fingerprint
		return nil
	}
	schema := f.take(2)
	topic := f.stringBytes()
	encoding := f.stringBytes()
	f.metadata()
	if !f.valid {
		return c.invalid("channel fields")
	}
	if sid := binary.LittleEndian.Uint16(schema); sid != 0 {
		if _, ok := c.schemas[sid]; !ok {
			return c.invalid("undeclared channel schema")
		}
	}
	route, selected := c.routes[string(topic)]
	if !selected {
		route = -1
	}
	if old, ok := c.channels[id]; ok && old.fingerprint != fingerprint {
		return c.invalid("conflicting channel")
	}
	c.channels[id] = mcapChannel{fingerprint: fingerprint, route: route, json: bytes.Equal(encoding, []byte("json"))}
	if selected && !c.inSummary {
		c.presence[route] = true
	}
	return nil
}

func (c *mcapCursor) message(src io.Reader, n uint64) (*mcapMessage, error) {
	if n < mcapMessageHeader || n-mcapMessageHeader > mcapRecordLimit {
		return nil, c.invalid("message size")
	}
	var h [mcapMessageHeader]byte
	if err := c.read(src, h[:], "message header"); err != nil {
		return nil, err
	}
	channel, ok := c.channels[binary.LittleEndian.Uint16(h[:2])]
	if !ok {
		return nil, c.invalid("undeclared message channel")
	}
	n -= mcapMessageHeader
	if channel.route < 0 {
		return nil, c.skip(src, n)
	}
	b, err := c.buffer(src, n, "message payload")
	if err != nil {
		return nil, err
	}
	return &mcapMessage{route: channel.route, json: channel.json, sequence: binary.LittleEndian.Uint32(h[2:6]), logTime: binary.LittleEndian.Uint64(h[6:14]), publishTime: binary.LittleEndian.Uint64(h[14:22]), data: b}, nil
}

func (c *mcapCursor) expandChunk(src io.Reader, n uint64) error {
	// Chunk fixed fields and the length of the compression name.
	if n < 40 || n > mcapChunkLimit+40+4 {
		return c.invalid("chunk size")
	}
	var h [32]byte
	if err := c.read(src, h[:], "chunk header"); err != nil {
		return err
	}
	decodedSize := binary.LittleEndian.Uint64(h[16:24])
	crc := binary.LittleEndian.Uint32(h[24:28])
	compressionSize := binary.LittleEndian.Uint32(h[28:32])
	if decodedSize > mcapChunkLimit || compressionSize > 4 || n < 40+uint64(compressionSize) {
		return c.invalid("chunk limits")
	}
	var name [4]byte
	if err := c.read(src, name[:compressionSize], "chunk compression"); err != nil {
		return err
	}
	var size [8]byte
	if err := c.read(src, size[:], "chunk encoded length"); err != nil {
		return err
	}
	encodedSize := binary.LittleEndian.Uint64(size[:])
	if encodedSize > mcapChunkLimit || encodedSize != n-40-uint64(compressionSize) {
		return c.invalid("chunk encoded length")
	}
	limited := &io.LimitedReader{R: src, N: int64(encodedSize)}
	var decoder io.Reader = limited
	switch string(name[:compressionSize]) {
	case "":
		if encodedSize != decodedSize {
			return c.invalid("uncompressed chunk size")
		}
	case "zstd":
		z, err := zstd.NewReader(limited, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(mcapChunkLimit), zstd.WithDecoderMaxWindow(mcapChunkLimit))
		if err != nil {
			return c.invalid("zstd setup")
		}
		defer z.Close()
		decoder = z
	case "lz4":
		lz := lz4.NewReader(limited) // default concurrency is one
		defer lz.Reset(nil)
		decoder = lz
	default:
		return c.invalid("unsupported chunk compression")
	}
	decoded := make([]byte, int(decodedSize))
	input := mcapInput{ctx: c.input.ctx, src: decoder}
	if err := c.read(&input, decoded, "chunk decoded length"); err != nil {
		return err
	}
	var extra [1]byte
	if k, err := input.Read(extra[:]); k != 0 || err != io.EOF || limited.N != 0 {
		return c.ioError("chunk decoded extent", err)
	}
	if crc != 0 && crc32.ChecksumIEEE(decoded) != crc {
		return c.invalid("chunk CRC")
	}
	c.chunk.Reset(decoded)
	return nil
}

func (c *mcapCursor) dataEnd(n uint64) error {
	var crc [4]byte
	if n != 4 {
		return c.invalid("DataEnd length")
	}
	if err := c.read(&c.input, crc[:], "DataEnd"); err != nil {
		return err
	}
	if want := binary.LittleEndian.Uint32(crc[:]); want != 0 && want != c.crc {
		return c.invalid("data CRC")
	}
	c.inSummary = true
	c.crc = 0
	c.summaryStart = c.input.pos
	return nil
}

func (c *mcapCursor) footer(n uint64, offset uint64) error {
	if n != 20 {
		return c.invalid("Footer length")
	}
	var body [20]byte
	if err := c.read(&c.input, body[:], "Footer"); err != nil {
		return err
	}
	start := binary.LittleEndian.Uint64(body[:8])
	offsets := binary.LittleEndian.Uint64(body[8:16])
	want := binary.LittleEndian.Uint32(body[16:])
	c.crc = crc32.Update(c.crc, crc32.IEEETable, body[:16])
	// A writer may have zero summary-offset records, yet set the offset to
	// the end of its summary. The offset must refer to a record boundary.
	if offset == c.summaryStart || c.summaryOffsetStart == c.summaryStart {
		if start != 0 {
			return c.invalid("summary start")
		}
	} else if start != c.summaryStart {
		return c.invalid("summary start")
	}
	if c.summaryOffsetStart != 0 {
		if offsets != c.summaryOffsetStart {
			return c.invalid("summary offsets start")
		}
	} else if offsets != 0 && offsets != offset {
		return c.invalid("summary offsets start")
	}
	if want != 0 && want != c.crc {
		return c.invalid("summary CRC")
	}
	var magic [8]byte
	if err := c.read(&c.input, magic[:], "final magic"); err != nil {
		return err
	}
	if magic != mcapMagic {
		return c.invalid("final magic")
	}
	var extra [1]byte
	if k, err := c.input.Read(extra[:]); k != 0 || err != io.EOF {
		return c.ioError("terminal extent", err)
	}
	c.finished = true
	return nil
}

func (c *mcapCursor) next() (*mcapMessage, error) {
	for !c.finished {
		if err := c.input.ctx.Err(); err != nil {
			return nil, err
		}
		var frame [9]byte
		inChunk := c.chunk.Len() != 0
		var src io.Reader = &c.input
		if inChunk {
			src = &c.chunk
		} else {
			c.chunk.Reset(nil)
		}
		offset := c.input.pos
		c.record++
		if err := c.read(src, frame[:], "record frame"); err != nil {
			return nil, err
		}
		op, n := frame[0], binary.LittleEndian.Uint64(frame[1:])
		if op == 0 || (inChunk && n > uint64(c.chunk.Len())) {
			return nil, c.invalid("record extent")
		}
		if !inChunk {
			if op == mcapDataEnd && !c.inSummary {
				if err := c.dataEnd(n); err != nil {
					return nil, err
				}
				continue
			}
			c.crc = crc32.Update(c.crc, crc32.IEEETable, frame[:])
			if op == mcapFooter && c.inSummary {
				return nil, c.footer(n, offset)
			}
			src = c.checkedFile()
		}
		if c.inSummary {
			switch op {
			case mcapHeader, mcapFooter, mcapMessageRecord, mcapChunk, mcapMessageIndex, mcapAttachment, mcapMetadata, mcapDataEnd:
				return nil, c.invalid("record outside data section")
			case mcapSummaryOffset:
				if c.summaryOffsetStart == 0 {
					c.summaryOffsetStart = offset
				}
			default:
				if c.summaryOffsetStart != 0 {
					return nil, c.invalid("record after summary offsets")
				}
			}
		} else {
			switch op {
			case mcapHeader, mcapFooter, mcapChunkIndex, mcapAttachmentIndex, mcapStatistics, mcapMetadataIndex, mcapSummaryOffset, mcapDataEnd:
				return nil, c.invalid("record outside summary section")
			}
			if inChunk && op >= mcapHeader && op <= mcapDataEnd && op != mcapSchema && op != mcapChannelRecord && op != mcapMessageRecord {
				return nil, c.invalid("record inside chunk")
			}
		}
		switch op {
		case mcapSchema, mcapChannelRecord:
			if err := c.declaration(op, src, n); err != nil {
				return nil, err
			}
		case mcapMessageRecord:
			m, err := c.message(src, n)
			if err != nil || m != nil {
				return m, err
			}
		case mcapChunk:
			if err := c.expandChunk(src, n); err != nil {
				return nil, err
			}
		default:
			if err := c.skip(src, n); err != nil {
				return nil, err
			}
		}
	}
	return nil, nil
}
