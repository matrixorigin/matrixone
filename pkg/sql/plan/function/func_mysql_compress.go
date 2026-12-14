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
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const mysqlCompressedLengthMask = uint32(0x3fffffff)

func writeZlibCompressed(dst io.Writer, data []byte) error {
	writer := zlib.NewWriter(dst)
	written, err := writer.Write(data)
	if err != nil {
		_ = writer.Close()
		return err
	}
	if written != len(data) {
		_ = writer.Close()
		return io.ErrShortWrite
	}
	return writer.Close()
}

type mysqlCompressBuffer struct {
	data []byte
	max  int
}

func (b *mysqlCompressBuffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	remaining := b.max - len(b.data)
	if remaining <= 0 {
		return 0, io.ErrShortWrite
	}
	written := len(p)
	writeErr := error(nil)
	if written > remaining {
		written = remaining
		writeErr = io.ErrShortWrite
	}

	needed := len(b.data) + written
	if cap(b.data) < needed {
		newCapacity := max(cap(b.data)*2, needed)
		newCapacity = min(newCapacity, b.max)
		grown := make([]byte, len(b.data), newCapacity)
		copy(grown, b.data)
		b.data = grown
	}
	b.data = append(b.data, p[:written]...)
	return written, writeErr
}

func mysqlCompress(data []byte, maxResultSize int) ([]byte, error) {
	if len(data) == 0 {
		return []byte{}, nil
	}
	if uint64(len(data)) > uint64(mysqlCompressedLengthMask) {
		return nil, moerr.NewInternalErrorNoCtxf("input length %d exceeds MySQL COMPRESS length limit", len(data))
	}
	if maxResultSize <= 4 {
		return nil, io.ErrShortBuffer
	}

	buf := mysqlCompressBuffer{max: maxResultSize}
	var header [4]byte
	binary.LittleEndian.PutUint32(header[:], uint32(len(data)))
	_, _ = buf.Write(header[:])

	if err := writeZlibCompressed(&buf, data); err != nil {
		return nil, err
	}

	compressed := buf.data
	if compressed[len(compressed)-1] == ' ' {
		if _, err := buf.Write([]byte{'.'}); err != nil {
			return nil, err
		}
		compressed = buf.data
	}
	return compressed, nil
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

func readCompressed(reader io.ReadCloser, maxResultSize int) ([]byte, error) {
	buf := mysqlCompressBuffer{max: maxResultSize}
	_, readErr := io.Copy(&buf, reader)
	closeErr := reader.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return buf.data, nil
}

func mysqlUncompress(data []byte, maxResultSize int) ([]byte, error) {
	if len(data) == 0 {
		return []byte{}, nil
	}
	originalLen, err := compressedOriginalLength(data, maxResultSize)
	if err != nil {
		return nil, err
	}
	reader, err := zlib.NewReader(bytes.NewReader(data[4:]))
	if err != nil {
		return nil, err
	}
	// zlib's uncompress() treats the stored length as destination capacity and
	// updates it to the actual output length. Match that MySQL behavior: shorter
	// valid output is accepted, but output larger than the advertised length is
	// rejected by the bounded writer.
	return readCompressed(reader, int(originalLen))
}

func legacyMatrixOneUncompress(data []byte, maxResultSize int) ([]byte, error) {
	if len(data) == 0 {
		return []byte{}, nil
	}
	originalLen, err := compressedOriginalLength(data, maxResultSize)
	if err != nil {
		return nil, err
	}
	decompressed, err := readCompressed(flate.NewReader(bytes.NewReader(data[4:])), int(originalLen))
	if err != nil {
		return nil, err
	}
	if len(decompressed) != int(originalLen) {
		return nil, io.ErrUnexpectedEOF
	}
	return decompressed, nil
}

// Compress implements MySQL's 4-byte little-endian length prefix followed by
// a zlib stream. MySQL appends a dot when the compressed data ends in a space
// so storing the value in a CHAR column cannot trim part of the stream.
func Compress(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	return opUnaryBytesToBytesWithNullOnError(parameters, result, length, func(data []byte) ([]byte, error) {
		return mysqlCompress(data, types.MaxBlobLen)
	}, selectList)
}

// Uncompress also accepts the length-prefixed raw DEFLATE streams produced
// by earlier MatrixOne versions. Both decoders bound output before appending.
func Uncompress(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	return opUnaryBytesToBytesWithNullOnError(parameters, result, length, func(data []byte) ([]byte, error) {
		decoded, err := mysqlUncompress(data, types.MaxBlobLen)
		if err != nil {
			return legacyMatrixOneUncompress(data, types.MaxBlobLen)
		}
		return decoded, nil
	}, selectList)
}
