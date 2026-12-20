// Copyright 2021 - 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"bytes"
	"compress/flate"
	"compress/zlib"
	"encoding/binary"
	"hash/adler32"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	releasedflate "github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/flate"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const mysqlCompressedLengthMask = uint32(0x3fffffff)

// The vector copies each result before the next callback resets the buffer.
// Do not retain a large backing array for the rest of the batch.
const maxRetainedCompressBuffer = 1 << 20

type mysqlCompressBuffer struct {
	// Do not embed Buffer: io.CopyBuffer must not bypass Write via ReadFrom.
	buf bytes.Buffer
	max int
}

func (b *mysqlCompressBuffer) reset(limit int) {
	b.max = limit
	b.buf.Reset()
}

func (b *mysqlCompressBuffer) releaseLarge() {
	if b.buf.Cap() > maxRetainedCompressBuffer {
		b.buf = bytes.Buffer{}
	}
}

func (b *mysqlCompressBuffer) Write(p []byte) (int, error) {
	if len(p) > b.max-b.buf.Len() {
		return 0, io.ErrShortWrite
	}
	return b.buf.Write(p)
}

type mysqlCompressor struct {
	out    mysqlCompressBuffer
	writer *releasedflate.Writer
}

func (c *mysqlCompressor) compress(data []byte, maxResultSize int) ([]byte, error) {
	if len(data) == 0 {
		return []byte{}, nil
	}
	// Never emit a frame whose declared size our reader rejects.
	if len(data) > types.MaxBlobLen || maxResultSize < 6 {
		return nil, io.ErrShortBuffer
	}

	c.out.reset(maxResultSize)
	defer c.out.releaseLarge()
	// Keep generated keys stable across Go upgrades. Use the pinned 4.2
	// DEFLATE stream with the RFC 1950 default header and Adler-32 trailer.
	var header [6]byte
	binary.LittleEndian.PutUint32(header[:4], uint32(len(data)))
	header[4], header[5] = 0x78, 0x9c
	if _, err := c.out.Write(header[:]); err != nil {
		return nil, err
	}
	if c.writer == nil {
		c.writer = releasedflate.NewWriter(&c.out)
	} else {
		c.writer.Reset(&c.out)
	}
	if err := writeDeflateStream(c.writer, data); err != nil {
		return nil, err
	}

	var trailer [5]byte
	binary.BigEndian.PutUint32(trailer[:4], adler32.Checksum(data))
	n := 4
	if trailer[3] == ' ' {
		trailer[4] = '.'
		n++
	}
	if _, err := c.out.Write(trailer[:n]); err != nil {
		return nil, err
	}
	return c.out.buf.Bytes(), nil
}

func writeDeflateStream(writer *releasedflate.Writer, data []byte) error {
	written, err := writer.Write(data)
	closeErr := writer.Close()
	if err != nil {
		return err
	}
	if written != len(data) {
		return io.ErrShortWrite
	}
	return closeErr
}

func compressedOriginalLength(data []byte, maxResultSize int) (uint32, error) {
	if len(data) == 0 {
		return 0, nil
	}
	if len(data) <= 4 {
		return 0, zlib.ErrHeader
	}

	if maxResultSize < 0 {
		return 0, moerr.NewInternalErrorNoCtxf("invalid result limit %d", maxResultSize)
	}
	originalLen := binary.LittleEndian.Uint32(data[:4]) & mysqlCompressedLengthMask
	if uint64(originalLen) > uint64(maxResultSize) {
		return 0, moerr.NewInternalErrorNoCtxf("uncompressed length %d exceeds result limit %d", originalLen, maxResultSize)
	}
	return originalLen, nil
}

type mysqlDecompressor struct {
	src        bytes.Reader
	out        mysqlCompressBuffer
	zlibReader io.ReadCloser
	rawReader  io.ReadCloser
	scratch    []byte
}

func (d *mysqlDecompressor) readCompressed(reader io.ReadCloser, limit int) ([]byte, error) {
	d.out.reset(limit)
	defer d.out.releaseLarge()
	if d.scratch == nil {
		d.scratch = make([]byte, 32<<10)
	}
	_, readErr := io.CopyBuffer(&d.out, reader, d.scratch)
	closeErr := reader.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return d.out.buf.Bytes(), nil
}

func (d *mysqlDecompressor) readZlib(payload []byte, limit int) ([]byte, error) {
	if d.zlibReader == nil {
		// NewReader returns nil on an invalid header. Seed once with an
		// empty stream so even an all-legacy batch only allocates one reader.
		d.src.Reset([]byte{0x78, 0x9c, 3, 0, 0, 0, 0, 1})
		var err error
		d.zlibReader, err = zlib.NewReader(&d.src)
		if err != nil {
			return nil, err
		}
	}
	d.src.Reset(payload)
	if err := d.zlibReader.(zlib.Resetter).Reset(&d.src, nil); err != nil {
		return nil, err
	}
	// MySQL treats the advertised length as capacity, not an exact size.
	return d.readCompressed(d.zlibReader, limit)
}

func (d *mysqlDecompressor) readLegacy(payload []byte, size int) ([]byte, error) {
	// Rewind even if the zlib attempt emitted data before failing its checksum.
	d.src.Reset(payload)
	if d.rawReader == nil {
		d.rawReader = flate.NewReader(&d.src)
	} else if err := d.rawReader.(flate.Resetter).Reset(&d.src, nil); err != nil {
		return nil, err
	}
	decoded, err := d.readCompressed(d.rawReader, size)
	if err != nil {
		return nil, err
	}
	if len(decoded) != size {
		return nil, io.ErrUnexpectedEOF
	}
	return decoded, nil
}

// Compress implements MySQL's 4-byte little-endian length prefix followed by
// a zlib stream. MySQL appends a dot when the compressed data ends in a space
// so storing the value in a CHAR column cannot trim part of the stream.
func Compress(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	var c mysqlCompressor
	return opUnaryBytesToBytesWithNullOnError(parameters, result, length, func(data []byte) ([]byte, error) {
		return c.compress(data, types.MaxBlobLen)
	}, selectList)
}

// Uncompress decodes MySQL zlib frames and falls back to the released raw format.
func Uncompress(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	var d mysqlDecompressor
	return opUnaryBytesToBytesWithNullOnError(parameters, result, length, func(data []byte) ([]byte, error) {
		if len(data) == 0 {
			return []byte{}, nil
		}
		size, err := compressedOriginalLength(data, types.MaxBlobLen)
		if err != nil {
			return nil, err
		}
		decoded, err := d.readZlib(data[4:], int(size))
		if err != nil {
			return d.readLegacy(data[4:], int(size))
		}
		return decoded, nil
	}, selectList)
}
