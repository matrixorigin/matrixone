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
	"encoding/binary"
	"io"
	"math"

	flatev2 "github.com/klauspost/compress/flate"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	releasedflate "github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/flate"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type sqlDeflateWriter interface {
	io.WriteCloser
	Reset(io.Writer)
}

// Persisted COMPRESS 387/0..3 must reproduce the released 4.2 bytes.
func compressLegacy(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	return compressVector(parameters, result, length, selectList, math.MaxUint32, func(dst io.Writer) (sqlDeflateWriter, error) {
		return releasedflate.NewWriter(dst), nil
	})
}

// CompressV2 writes raw DEFLATE using the published V2 encoder and level.
func CompressV2(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	return compressVector(parameters, result, length, selectList, types.MaxBlobLen, func(dst io.Writer) (sqlDeflateWriter, error) {
		return flatev2.NewWriter(dst, 6)
	})
}

func compressVector(parameters []*vector.Vector, result vector.FunctionResultWrapper, length int, selectList *FunctionSelectList, maxInput int64, newWriter func(io.Writer) (sqlDeflateWriter, error)) error {
	var buf bytes.Buffer
	var writer sqlDeflateWriter
	return opUnaryBytesToBytesWithNullOnError(parameters, result, length, func(data []byte) ([]byte, error) {
		if int64(len(data)) > maxInput {
			return nil, io.ErrShortBuffer
		}

		buf.Reset()
		var header [4]byte
		binary.LittleEndian.PutUint32(header[:], uint32(len(data)))
		buf.Write(header[:])
		if writer == nil {
			var err error
			writer, err = newWriter(&buf)
			if err != nil {
				return nil, err
			}
		} else {
			writer.Reset(&buf)
		}

		if _, err := writer.Write(data); err != nil {
			return nil, err
		}
		if err := writer.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}, selectList)
}

// Persisted UNCOMPRESS 388/0..3 can receive either frame format after upgrade.
// Keep the released NULL result for an empty input.
func uncompressLegacy(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	return uncompressVector(parameters, result, length, selectList, true)
}

// uncompressV2 reads the length-prefixed raw DEFLATE written by COMPRESS_V2.
func uncompressV2(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	var decoder compressionFrameDecoder
	defer decoder.close()
	return opUnaryBytesToBytesWithNullOnError(parameters, result, length, func(data []byte) ([]byte, error) {
		return decoder.decodeRaw(data, types.MaxBlobLen)
	}, selectList)
}

// The decoder owns its readers and scratch space for one vector call.
type compressionFrameDecoder struct {
	src        bytes.Reader
	dst        []byte
	probe      [1]byte
	rawReader  io.ReadCloser
	zlibReader io.ReadCloser
}

func (d *compressionFrameDecoder) close() {
	if d.rawReader != nil {
		_ = d.rawReader.Close()
	}
	if d.zlibReader != nil {
		_ = d.zlibReader.Close()
	}
}

func (d *compressionFrameDecoder) decodeRaw(data []byte, maxResultSize int) ([]byte, error) {
	if len(data) < 5 {
		return nil, io.ErrUnexpectedEOF
	}
	declared := binary.LittleEndian.Uint32(data)
	if maxResultSize < 0 || declared > types.MaxBlobLen || uint64(declared) > uint64(maxResultSize) {
		return nil, io.ErrShortBuffer
	}

	d.src.Reset(data[4:])
	if d.rawReader == nil {
		d.rawReader = flate.NewReader(&d.src)
	} else if err := d.rawReader.(flate.Resetter).Reset(&d.src, nil); err != nil {
		return nil, err
	}
	decoded, err := d.readFrame(d.rawReader, int(declared))
	// A raw frame ends with DEFLATE EOF. A zlib checksum, even after a
	// valid DEFLATE stream, fails this check as trailing data.
	if err == nil && d.src.Len() != 0 {
		return nil, io.ErrUnexpectedEOF
	}
	return decoded, err
}

func (d *compressionFrameDecoder) readFrame(reader io.Reader, size int) ([]byte, error) {
	// Grow only as the stream produces bytes. The header is untrusted.
	var n, read int
	var err error
	for n < size && err == nil {
		if n == len(d.dst) {
			buf := make([]byte, max(bytes.MinRead, 2*n))
			copy(buf, d.dst)
			d.dst = buf
		}
		read, err = reader.Read(d.dst[n:min(len(d.dst), size)])
		n += read
	}
	// A full buffer does not prove EOF. Probe without growing it, including
	// for empty frames, and reject any additional output.
	if err == nil {
		read, err = reader.Read(d.probe[:])
		n += read
	}
	if err != io.EOF || n != size {
		return nil, io.ErrUnexpectedEOF
	}
	return d.dst[:n], nil
}
