// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package batch

import (
	"bytes"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// WriteWAL writes bat, whose columns attrs names, in the format of TAE's WAL:
// names, types, vectors and deletes. Unlike MarshalBinary's, these bytes are
// persisted and must not change. mp is for scratch memory.
func (bat *BatchWithDeletes) WriteWAL(w io.Writer, attrs []string, mp *mpool.MPool) (n int64, err error) {
	if len(attrs) != len(bat.Vecs) {
		return 0, moerr.NewInternalErrorNoCtxf("%d column names for %d columns", len(attrs), len(bat.Vecs))
	}
	var nr int
	var tmpn int64
	buffer := vector.NewVec(types.T_varchar.ToType(), mp)
	defer buffer.Free(mp)
	bufVec := buffer
	if err = vector.AppendBytes(bufVec, types.EncodeFixed(uint16(len(bat.Vecs))), false, mp); err != nil {
		return
	}

	// 2. Types and Names
	for i, vec := range bat.Vecs {
		// Use UnsafeStringToBytes to avoid allocation: string -> []byte conversion
		// This is safe because:
		// 1. attrs[i] is valid until this function returns
		// 2. vector.AppendBytes copies data to vector, doesn't depend on buf's lifetime
		if err = vector.AppendBytes(bufVec, util.UnsafeStringToBytes(attrs[i]), false, mp); err != nil {
			return
		}
		vt := vec.GetType()
		if err = vector.AppendBytes(bufVec, types.EncodeType(vt), false, mp); err != nil {
			return
		}
	}
	if tmpn, err = writeVector(buffer, w); err != nil {
		return
	}
	n += tmpn

	// 3. Vectors
	for _, vec := range bat.Vecs {
		if tmpn, err = writeVector(vec, w); err != nil {
			return
		}
		n += tmpn
	}
	// 4. Deletes
	var buf []byte
	if bat.Deletes != nil {
		if buf, err = bat.Deletes.Show(); err != nil {
			return
		}
	}
	if nr, err = w.Write(types.EncodeFixed(uint32(len(buf)))); err != nil {
		return
	}
	n += int64(nr)
	if len(buf) == 0 {
		return
	}
	if nr, err = w.Write(buf); err != nil {
		return
	}
	n += int64(nr)

	return
}

// ReadWAL reads what WriteWAL wrote, and returns the batch and its column
// names. The vectors are read-only; the deletes are from mp.
func ReadWAL(r io.Reader, mp *mpool.MPool) (bat *BatchWithDeletes, attrs []string, n int64, err error) {
	var tmpn int64
	buffer := vector.NewVec(types.T_varchar.ToType(), nil)
	if tmpn, err = readVector(buffer, r); err != nil {
		return
	}
	if err = validateBatchTypeMetadata(buffer); err != nil {
		return
	}
	n += tmpn
	pos := 0
	buf := buffer.GetValue(pos).([]byte)
	pos++
	cnt := types.DecodeFixed[uint16](buf)
	vecTypes := make([]types.Type, cnt)
	attrs = make([]string, cnt)
	for i := 0; i < int(cnt); i++ {
		buf = buffer.GetValue(pos).([]byte)
		pos++
		attrs[i] = string(buf)
		buf = buffer.GetValue(pos).([]byte)
		vecTypes[i] = types.DecodeType(buf)
		pos++
	}
	read := NewBatchWithDeletes(len(vecTypes))
	defer func() {
		if err != nil {
			read.Close()
		} else {
			bat = read
		}
	}()
	for _, vecType := range vecTypes {
		vec := vector.NewVec(vecType, nil)
		if tmpn, err = readVector(vec, r); err != nil {
			return
		}
		read.Vecs = append(read.Vecs, vec)
		n += tmpn
	}
	// Read Deletes
	buf = make([]byte, 4)
	if _, err = io.ReadFull(r, buf); err != nil {
		return
	}
	n += int64(len(buf))
	size := types.DecodeFixed[uint32](buf)
	if size == 0 {
		return
	}
	buf = make([]byte, size)
	if _, err = io.ReadFull(r, buf); err != nil {
		return
	}
	read.SetDeletes(&nulls.Nulls{})
	read.Deletes.Init(mp)
	if err = read.Deletes.Read(buf); err != nil {
		return
	}
	n += int64(size)

	return
}

// Validate the name/type envelope before the reader allocates vectors. The unchecked copies below consume only these validated slots.
func validateBatchTypeMetadata(buffer *vector.Vector) error {
	if buffer.Length() == 0 {
		return moerr.NewInvalidInputNoCtx("missing batch type metadata")
	}
	countBytes, ok := buffer.GetValue(0).([]byte)
	if !ok || len(countBytes) != 2 {
		return moerr.NewInvalidInputNoCtx("invalid batch type count")
	}
	count := int(types.DecodeFixed[uint16](countBytes))
	if buffer.Length() < 1+2*count {
		return moerr.NewInvalidInputNoCtx("short batch type metadata")
	}
	for i := 0; i < count; i++ {
		if _, ok := buffer.GetValue(1 + 2*i).([]byte); !ok || buffer.IsNull(uint64(1+2*i)) {
			return moerr.NewInvalidInputNoCtx("invalid batch column name")
		}
		data, ok := buffer.GetValue(2 + 2*i).([]byte)
		if !ok || buffer.IsNull(uint64(2+2*i)) {
			return moerr.NewInvalidInputNoCtx("invalid batch type metadata")
		}
		if _, err := types.DecodeTypeChecked(data); err != nil {
			return err
		}
	}
	return nil
}

// writeVector writes vec as an 8-byte size followed by its binary encoding.
func writeVector(vec *vector.Vector, w io.Writer) (n int64, err error) {
	estimatedSize := 0
	if !vec.IsReadOnly() {
		estimatedSize = vec.Size()
	}
	estimatedSize += 8 // size header
	if estimatedSize < 256 {
		estimatedSize = 256
	}

	// Optimization: write directly into a *bytes.Buffer
	if buf, ok := w.(*bytes.Buffer); ok {
		if buf.Cap()-buf.Len() < estimatedSize {
			buf.Grow(estimatedSize)
		}
		sizeOffset := buf.Len()
		var sizePlaceholder int64
		if _, err = buf.Write(types.EncodeInt64(&sizePlaceholder)); err != nil {
			return
		}
		if err = vec.MarshalBinaryWithBuffer(buf); err != nil {
			return
		}
		size := int64(buf.Len() - sizeOffset - 8)
		copy(buf.Bytes()[sizeOffset:sizeOffset+8], types.EncodeInt64(&size))
		n = int64(buf.Len() - sizeOffset)
		return
	}

	var bs bytes.Buffer
	bs.Grow(estimatedSize)
	var size int64
	_, _ = bs.Write(types.EncodeInt64(&size))
	if err = vec.MarshalBinaryWithBuffer(&bs); err != nil {
		return
	}
	size = int64(bs.Len() - 8)
	buf := bs.Bytes()
	copy(buf[:8], types.EncodeInt64(&size))
	if _, err = w.Write(buf); err != nil {
		return
	}
	n = int64(len(buf))
	return
}

// readVector reads what writeVector wrote into vec, an empty read-only vector:
// it references the bytes read.
func readVector(vec *vector.Vector, r io.Reader) (n int64, err error) {
	buf := make([]byte, 8)
	if _, err = io.ReadFull(r, buf); err != nil {
		return
	}
	n += 8
	buf = make([]byte, types.DecodeInt64(buf[:]))
	if _, err = io.ReadFull(r, buf); err != nil {
		return
	}
	n += int64(len(buf))
	err = vec.UnmarshalBinary(buf)
	return
}
