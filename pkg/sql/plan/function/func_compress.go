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

// Compress preserves the exact byte stream written by released 4.2 binaries.
func Compress(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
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

// Uncompress decodes the shared frame. SQL overloads retain their distinct
// result types (VARCHAR for UNCOMPRESS and BLOB for UNCOMPRESS_V2).
func Uncompress(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int, selectList *FunctionSelectList) error {
	var src bytes.Reader
	var dst bytes.Buffer
	var reader io.ReadCloser
	defer func() {
		if reader != nil {
			_ = reader.Close()
		}
	}()

	return opUnaryBytesToBytesWithNullOnError(parameters, result, length, func(data []byte) ([]byte, error) {
		if len(data) < 5 {
			return nil, io.ErrUnexpectedEOF
		}
		size := int64(binary.LittleEndian.Uint32(data))
		if size > types.MaxBlobLen {
			return nil, io.ErrShortBuffer
		}

		src.Reset(data[4:])
		if reader == nil {
			reader = flate.NewReader(&src)
		} else if err := reader.(flate.Resetter).Reset(&src, nil); err != nil {
			return nil, err
		}
		dst.Reset()
		n, err := dst.ReadFrom(io.LimitReader(reader, size+1))
		if err != nil {
			return nil, err
		}
		if n != size || src.Len() != 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return dst.Bytes(), nil
	}, selectList)
}
