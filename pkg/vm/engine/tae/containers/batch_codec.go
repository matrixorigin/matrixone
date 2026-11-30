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

package containers

import (
	"bytes"
	"io"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
)

// deletesMP is the pool a decoded delete bitmap of bat allocates from: its
// vectors' allocator, or TAE's default allocator if they have none.
func deletesMP(bat *batch.BatchWithDeletes) *mpool.MPool {
	for _, vec := range bat.Vecs {
		if vec != nil {
			if mp := vec.MPool(); mp != nil {
				return mp
			}
		}
	}
	return common.DefaultAllocator
}

// WriteBatch writes bat, whose columns attrs names, in the format of the WAL:
// names, types, vectors and deletes.
func WriteBatch(bat *batch.BatchWithDeletes, attrs []string, w io.Writer) (n int64, err error) {
	var nr int
	var tmpn int64
	buffer := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
	defer ReleaseVector(buffer)
	mp := buffer.MPool()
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

// WriteBatchV2: in version 2, vector.Nulls.Bitmap is v1
func WriteBatchV2(bat *batch.BatchWithDeletes, attrs []string, w io.Writer) (n int64, err error) {
	var nr int
	var tmpn int64
	buffer := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
	defer ReleaseVector(buffer)
	mp := buffer.MPool()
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
	if tmpn, err = writeVectorV1(buffer, w); err != nil {
		return
	}
	n += tmpn

	// 3. Vectors
	for _, vec := range bat.Vecs {
		if tmpn, err = writeVectorV1(vec, w); err != nil {
			return
		}
		n += tmpn
	}
	// 4. Deletes
	var buf []byte
	if bat.Deletes != nil {
		if buf, err = bat.Deletes.ShowV1(); err != nil {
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

// ReadBatch reads what WriteBatch wrote into bat, which must be empty, and
// returns the column names.
func ReadBatch(bat *batch.BatchWithDeletes, r io.Reader) (attrs []string, n int64, err error) {
	var tmpn int64
	buffer := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
	defer ReleaseVector(buffer)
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
	for _, vecType := range vecTypes {
		vec := MakeVector(vecType, common.DefaultAllocator)
		if tmpn, err = readVector(vec, r); err != nil {
			ReleaseVector(vec)
			return
		}
		bat.Vecs = append(bat.Vecs, vec)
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
	bat.SetDeletes(&nulls.Nulls{})
	bat.Deletes.Init(deletesMP(bat))
	if err = bat.Deletes.Read(buf); err != nil {
		return
	}
	n += int64(size)

	return
}

// Validate the shared name/type envelope before any versioned reader allocates
// vectors. The unchecked copies below consume only these validated slots.
func validateBatchTypeMetadata(buffer Vector) error {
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

// ReadBatchV1: in version 1, batch.Deletes is roaring.Bitmap
func ReadBatchV1(bat *batch.BatchWithDeletes, r io.Reader) (attrs []string, n int64, err error) {
	var tmpn int64
	buffer := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
	defer ReleaseVector(buffer)
	if tmpn, err = readVectorV1(buffer, r); err != nil {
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
	for _, vecType := range vecTypes {
		vec := MakeVector(vecType, common.DefaultAllocator)
		if tmpn, err = readVectorV1(vec, r); err != nil {
			ReleaseVector(vec)
			return
		}
		bat.Vecs = append(bat.Vecs, vec)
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
	deletes := roaring.New()
	if tmpn, err = deletes.ReadFrom(r); err != nil {
		return
	}
	n += tmpn
	var nbm *nulls.Nulls
	if nbm, err = common.RoaringToMOBitmap(deletes, deletesMP(bat)); err != nil {
		return
	}
	bat.SetDeletes(nbm)

	return
}

// ReadBatchV2: in version 2, vector.nulls.bitmap is v1
func ReadBatchV2(bat *batch.BatchWithDeletes, r io.Reader) (attrs []string, n int64, err error) {
	var tmpn int64
	buffer := MakeVector(types.T_varchar.ToType(), common.DefaultAllocator)
	defer ReleaseVector(buffer)
	if tmpn, err = readVectorV1(buffer, r); err != nil {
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
	for _, vecType := range vecTypes {
		vec := MakeVector(vecType, common.DefaultAllocator)
		if tmpn, err = readVectorV1(vec, r); err != nil {
			ReleaseVector(vec)
			return
		}
		bat.Vecs = append(bat.Vecs, vec)
		n += tmpn
	}
	// Read Deletes
	buf = make([]byte, 4)
	if _, err = r.Read(buf); err != nil {
		return
	}
	n += int64(len(buf))
	size := types.DecodeFixed[uint32](buf)
	if size == 0 {
		return
	}
	buf = make([]byte, size)
	if _, err = r.Read(buf); err != nil {
		return
	}
	bat.SetDeletes(&nulls.Nulls{})
	bat.Deletes.Init(deletesMP(bat))
	if err = bat.Deletes.GetBitmap().UnmarshalV1(buf); err != nil {
		return
	}
	n += int64(size)

	return
}

// approxSize is the vector's data size, 0 for a read-only vector.
func approxSize(vec Vector) int {
	if vec.IsReadOnly() {
		return 0
	}
	return vec.Size()
}

// writeVector writes vec as an 8-byte size followed by its binary encoding.
func writeVector(vec Vector, w io.Writer) (n int64, err error) {
	return marshalFramed(vec, w, vec.MarshalBinaryWithBuffer)
}

// writeVectorV1 is writeVector in version 1, whose null bitmap is v1.
func writeVectorV1(vec Vector, w io.Writer) (n int64, err error) {
	return marshalFramed(vec, w, vec.MarshalBinaryWithBufferV1)
}

func marshalFramed(vec Vector, w io.Writer, marshal func(*bytes.Buffer) error) (n int64, err error) {
	estimatedSize := approxSize(vec)
	if estimatedSize < 0 {
		estimatedSize = 0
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
		if err = marshal(buf); err != nil {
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
	if err = marshal(&bs); err != nil {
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

// readVector reads what writeVector wrote into vec: vec's memory is
// released, and vec becomes a read-only vector of its type over the bytes
// read.
func readVector(vec Vector, r io.Reader) (n int64, err error) {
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
	resetReadOnly(vec)
	err = vec.UnmarshalBinary(buf)
	return
}

// readVectorV1 reads what writeVectorV1 wrote, like readVector.
func readVectorV1(vec Vector, r io.Reader) (n int64, err error) {
	buf := make([]byte, 8)
	if _, err = r.Read(buf); err != nil {
		return
	}
	n += 8
	buf = make([]byte, types.DecodeInt64(buf[:]))
	if _, err = r.Read(buf); err != nil {
		return
	}
	n += int64(len(buf))
	resetReadOnly(vec)
	err = vec.UnmarshalBinaryV1(buf)
	return
}

// resetReadOnly releases vec's memory and makes it an empty read-only vector
// of the same type, ready to decode into.
func resetReadOnly(vec Vector) {
	t := *vec.GetType()
	vec.Free(vec.MPool())
	*vec = *vector.NewVec(t, nil)
}
