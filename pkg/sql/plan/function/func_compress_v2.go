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

	flatev2 "github.com/klauspost/compress/flate"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func compressionV2Builtin(id int, fn executeLogicOfOverload) FuncNew {
	// This is the persisted 4.2-dev overload order, not the order of UNCOMPRESS.
	overloads := make([]overload, 0, 4)
	for i, oid := range [...]types.T{types.T_varchar, types.T_char, types.T_text, types.T_blob} {
		overloads = append(overloads, overload{
			overloadId: i,
			args:       []types.T{oid},
			retType:    func([]types.Type) types.Type { return types.T_blob.ToType() },
			newOp:      func() executeLogicOfOverload { return fn },
		})
	}
	return FuncNew{
		functionId: id,
		class:      plan.Function_STRICT,
		layout:     STANDARD_FUNCTION,
		checkFn:    fixedTypeMatch,
		Overloads:  overloads,
	}
}

// CompressV2 writes raw DEFLATE using the published V2 encoder and level.
func CompressV2(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	var buf bytes.Buffer
	var writer *flatev2.Writer
	return opUnaryBytesToBytesWithNullOnError(parameters, result, proc, length, func(data []byte) ([]byte, error) {
		if int64(len(data)) > types.MaxBlobLen {
			return nil, io.ErrShortBuffer
		}

		buf.Reset()
		var header [4]byte
		binary.LittleEndian.PutUint32(header[:], uint32(len(data)))
		buf.Write(header[:])
		if writer == nil {
			var err error
			writer, err = flatev2.NewWriter(&buf, 6)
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
	})
}

// UncompressV2 reads a complete V1 or V2 stream into a binary SQL value.
func UncompressV2(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	var src bytes.Reader
	var dst bytes.Buffer
	var reader io.ReadCloser
	defer func() {
		if reader != nil {
			_ = reader.Close()
		}
	}()

	return opUnaryBytesToBytesWithNullOnError(parameters, result, proc, length, func(data []byte) ([]byte, error) {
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
	})
}
