// Copyright 2021 Matrix Origin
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

package vector

import (
	"bytes"
	"io"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// MarshalBinaryWithBufferV1 in version 1, vector.nulls.bitmap is v1
func (v *Vector) MarshalBinaryWithBufferV1(buf *bytes.Buffer) error {
	// Version 1 has no dictionary class.
	if err := flatSource(v); err != nil {
		return err
	}

	// write class
	buf.WriteByte(uint8(v.class))

	// write type
	data := types.EncodeType(&v.typ)
	buf.Write(data)

	// write length
	length := uint32(v.length)
	buf.Write(types.EncodeUint32(&length))

	// write dataLen, data
	dataLen := uint32(v.typ.TypeSize())
	if !v.IsConst() {
		dataLen *= uint32(v.length)
	} else if v.IsConstNull() {
		dataLen = 0
	}
	buf.Write(types.EncodeUint32(&dataLen))
	if dataLen > 0 {
		buf.Write(v.data[:dataLen])
	}

	// write areaLen, area
	areaLen := uint32(len(v.area))
	buf.Write(types.EncodeUint32(&areaLen))
	if areaLen > 0 {
		buf.Write(v.area)
	}

	// write nspLen, nsp
	nspData, err := v.nsp.ShowV1()
	if err != nil {
		return err
	}
	nspLen := uint32(len(nspData))
	buf.Write(types.EncodeUint32(&nspLen))
	if nspLen > 0 {
		buf.Write(nspData)
	}

	buf.Write(types.EncodeBool(&v.sorted))

	return nil
}

// UnmarshalBinaryV1 decodes the legacy encoding into memory allocated from
// v's pool, or references data without copying when v is read-only. v must
// not hold memory.
func (v *Vector) UnmarshalBinaryV1(data []byte) error {
	if len(data) > 0 && data[0] > CONSTANT {
		return moerr.NewInvalidInputNoCtx("invalid legacy vector representation")
	}
	if v.hasBackingStorage() {
		return moerr.NewInternalErrorNoCtx("cannot replace vector storage without Free")
	}
	// decoded aliases data and never escapes this call.
	var decoded Vector
	if err := decoded.unmarshalBinaryV1(data); err != nil {
		return err
	}
	if v.mp == nil {
		// Read-only: reference data without copying.
		*v = decoded
		return nil
	}
	return v.copyDecoded(&decoded)
}

// copyDecoded makes v an owned copy of decoded, a vector that aliases an
// encoding. v must be empty.
func (v *Vector) copyDecoded(decoded *Vector) (err error) {
	w := NewVec(decoded.typ, v.mp)
	defer func() {
		if err != nil {
			w.Free(v.mp)
		}
	}()
	w.class = decoded.class
	w.length = decoded.length
	w.sorted = decoded.sorted
	if len(decoded.data) > 0 {
		if w.data, err = w.alloc(v.mp, len(decoded.data)); err != nil {
			return err
		}
		copy(w.data, decoded.data)
	}
	if len(decoded.area) > 0 {
		if w.area, err = w.alloc(v.mp, len(decoded.area)); err != nil {
			return err
		}
		copy(w.area, decoded.area)
	}
	if err = w.nsp.InitWith(&decoded.nsp, v.mp); err != nil {
		return err
	}
	*v = *w
	return nil
}

func (v *Vector) unmarshalBinaryV1(data []byte) error {
	if len(data) < 1+types.TSize {
		return moerr.NewInternalErrorNoCtx("short legacy vector type")
	}
	typ, err := types.DecodeTypeChecked(data[1 : 1+types.TSize])
	if err != nil {
		return err
	}
	// read class: version 1 has only FLAT and CONSTANT.
	if data[0] > CONSTANT {
		return moerr.NewInvalidInputNoCtx("invalid legacy vector class")
	}
	cursor := vectorBinaryCursor{data: data, offset: 1 + types.TSize}
	length, err := cursor.readUint32()
	if err != nil {
		return err
	}
	if uint64(length) > uint64(math.MaxInt) {
		return moerr.NewInvalidInputNoCtx("vector length exceeds platform limit")
	}
	vectorData, err := cursor.readSized()
	if err != nil {
		return err
	}
	area, err := cursor.readSized()
	if err != nil {
		return err
	}
	nullData, err := cursor.readSized()
	if err != nil {
		return err
	}
	sorted, err := cursor.read(1)
	if err != nil {
		return err
	}

	v.class = int(data[0])
	v.typ = typ
	v.length = int(length)
	if len(vectorData) > 0 {
		v.data = vectorData
	}
	if len(area) > 0 {
		v.area = area
	}
	if len(nullData) > 0 {
		if err := validateVectorNullBitmapV1(nullData); err != nil {
			return err
		}
		// The null bitmap is private even for a read-only vector.
		if err := v.nsp.ReadNoCopyV1(bytes.Clone(nullData)); err != nil {
			return err
		}
	}
	v.sorted = types.DecodeBool(sorted)
	return nil
}

// V1 stores a reserved uint32 followed by the bit and byte lengths as uint64s.
// The bitmap decoder assumes the header and all declared words are present.
func validateVectorNullBitmapV1(data []byte) error {
	const headerSize = 4 + 8 + 8
	if len(data) < headerSize {
		return io.ErrUnexpectedEOF
	}
	bitLen := types.DecodeUint64(data[4:12])
	byteLen := types.DecodeUint64(data[12:headerSize])
	if byteLen > uint64(len(data)-headerSize) {
		return io.ErrUnexpectedEOF
	}
	if byteLen%8 != 0 || bitLen > byteLen*8 {
		return moerr.NewInvalidInputNoCtx("invalid legacy vector null bitmap")
	}
	return nil
}
