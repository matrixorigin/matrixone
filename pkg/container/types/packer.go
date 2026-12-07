// Copyright 2024 Matrix Origin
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

package types

import (
	"bytes"
	"encoding/binary"
	"math"
	"runtime"
	"slices"
	"unicode/utf8"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

type Packer struct {
	buffer            []byte
	bufferDeallocator malloc.Deallocator
	fixed             bool
	overflow          bool
}

const defaultPackerSize = uint64(4096)

var ErrPackerCapacity = moerr.NewInternalErrorNoCtx(
	"packer fixed buffer capacity exceeded",
)

var packerAllocator = malloc.NewShardedAllocator(
	runtime.GOMAXPROCS(0),
	func() malloc.Allocator {
		return malloc.NewClassAllocator(
			malloc.NewFixedSizeSyncPoolAllocator,
		)
	},
)

func NewPacker() *Packer {
	return NewPackerWithSize(defaultPackerSize)
}

// PackerAllocationSize returns the backing size-class allocation made by a
// packer request of size bytes.
func PackerAllocationSize(size uint64) (uint64, bool) {
	return malloc.ClassAllocationSize(size)
}

// DefaultPackerCapacity returns the backing capacity retained by NewPacker.
func DefaultPackerCapacity() uint64 {
	size, ok := PackerAllocationSize(defaultPackerSize)
	if !ok {
		panic("invalid default packer size")
	}
	return size
}

// PackerCapacityUpperBound bounds the backing capacity retained after any
// sequence of Reset and append operations whose logical buffer length never
// exceeds maxLength and whose individual append never exceeds maxAppend.
func PackerCapacityUpperBound(maxLength, maxAppend uint64) (uint64, bool) {
	initial := DefaultPackerCapacity()
	if maxLength <= initial {
		return initial, true
	}
	if maxAppend == 0 || maxLength > math.MaxUint64-maxAppend+1 {
		return 0, false
	}
	capacity, ok := PackerAllocationSize(maxLength + maxAppend - 1)
	if !ok {
		return 0, false
	}
	if capacity < initial {
		return initial, true
	}
	return capacity, true
}

func NewPackerWithSize(size uint64) *Packer {
	bs, dec, err := packerAllocator.Allocate(size, malloc.NoClear)
	if err != nil {
		panic(err)
	}
	return &Packer{
		buffer:            bs[:0],
		bufferDeallocator: dec,
	}
}

// NewPackerWithFixedBuffer uses caller-owned storage and never allocates.
// Err reports an encoding that exceeded the supplied physical capacity.
func NewPackerWithFixedBuffer(buffer []byte) *Packer {
	return &Packer{
		buffer: buffer[:0:cap(buffer)],
		fixed:  true,
	}
}

func NewPackerArray(length int) []*Packer {
	return NewPackerArrayWithSize(length, defaultPackerSize)
}

func NewPackerArrayWithSize(length int, size uint64) []*Packer {
	ret := make([]*Packer, 0, length)
	for i := 0; i < length; i++ {
		ret = append(ret, NewPackerWithSize(size))
	}
	return ret
}

func (p *Packer) Close() {
	if p.bufferDeallocator != nil {
		p.bufferDeallocator.Deallocate()
	}
	*p = Packer{}
}

func (p *Packer) Reset() {
	p.buffer = p.buffer[:0]
	p.overflow = false
}

// Allocated returns the size-class capacity retained by the packer.
func (p *Packer) Allocated() uint64 {
	if p == nil {
		return 0
	}
	return uint64(cap(p.buffer))
}

func (p *Packer) ensureSizeSlow(n int) {
	if p.fixed {
		p.overflow = true
		return
	}
	newBuffer, newDec, err := packerAllocator.Allocate(uint64(cap(p.buffer)+n), malloc.NoClear)
	if err != nil {
		panic(err)
	}
	newBuffer = newBuffer[:len(p.buffer)]
	copy(newBuffer, p.buffer)
	if p.bufferDeallocator != nil {
		p.bufferDeallocator.Deallocate()
	}
	p.buffer = newBuffer
	p.bufferDeallocator = newDec
}

func (p *Packer) putByte(b byte) {
	if len(p.buffer) < cap(p.buffer) {
		p.buffer = append(p.buffer, b)
		return
	}
	p.ensureSizeSlow(1)
	if p.overflow {
		return
	}
	p.buffer = append(p.buffer, b)
}

func (p *Packer) putBytes(bs []byte) {
	if len(bs) <= cap(p.buffer)-len(p.buffer) {
		p.buffer = append(p.buffer, bs...)
		return
	}
	p.ensureSizeSlow(len(bs))
	if p.overflow {
		return
	}
	p.buffer = append(p.buffer, bs...)
}

func (p *Packer) putBytesNil(b []byte, i int) {
	for i >= 0 {
		p.putBytes(b[:i+1])
		p.putByte(0xFF)
		b = b[i+1:]
		i = bytes.IndexByte(b, 0x00)
	}
	p.putBytes(b)
}

func (p *Packer) encodeBytes(code byte, b []byte) {
	p.putByte(code)
	if i := bytes.IndexByte(b, 0x00); i >= 0 {
		p.putBytesNil(b, i)
	} else {
		p.putBytes(b)
	}
	p.putByte(0x00)
}

func (p *Packer) encodeUint(i uint64) {
	if i == 0 {
		p.putByte(intZeroCode)
		return
	}

	n := bisectLeft(i)
	var scratch [8]byte

	p.putByte(byte(intZeroCode + n))
	binary.BigEndian.PutUint64(scratch[:], i)

	p.putBytes(scratch[8-n:])
}

func (p *Packer) encodeInt(i int64) {
	if i >= 0 {
		p.encodeUint(uint64(i))
		return
	}

	n := bisectLeft(uint64(-i))
	var scratch [8]byte

	p.putByte(byte(intZeroCode - n))
	offsetEncoded := int64(sizeLimits[n]) + i
	binary.BigEndian.PutUint64(scratch[:], uint64(offsetEncoded))

	p.putBytes(scratch[8-n:])
}

func (p *Packer) encodeFloat32(f float32) {
	var scratch [4]byte
	binary.BigEndian.PutUint32(scratch[:], math.Float32bits(f))
	adjustFloatBytes(scratch[:], true)

	p.putByte(float32Code)
	p.putBytes(scratch[:])
}

func (p *Packer) encodeFloat64(d float64) {
	var scratch [8]byte
	binary.BigEndian.PutUint64(scratch[:], math.Float64bits(d))
	adjustFloatBytes(scratch[:], true)

	p.putByte(float64Code)
	p.putBytes(scratch[:])
}

func (p *Packer) EncodeInt8(e int8) {
	p.putByte(int8Code)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeInt16(e int16) {
	p.putByte(int16Code)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeInt32(e int32) {
	p.putByte(int32Code)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeInt64(e int64) {
	p.putByte(int64Code)
	p.encodeInt(e)
}

func (p *Packer) EncodeUint8(e uint8) {
	p.putByte(uint8Code)
	p.encodeUint(uint64(e))
}

func (p *Packer) EncodeUint16(e uint16) {
	p.putByte(uint16Code)
	p.encodeUint(uint64(e))
}

func (p *Packer) EncodeUint32(e uint32) {
	p.putByte(uint32Code)
	p.encodeUint(uint64(e))
}

func (p *Packer) EncodeUint64(e uint64) {
	p.putByte(uint64Code)
	p.encodeUint(e)
}

func (p *Packer) EncodeFloat32(e float32) {
	p.encodeFloat32(e)
}

// EncodeBF16, EncodeFloat16, EncodeFloat8 and EncodeFloat4 write the stored bits of the
// value, ordered as a float32 is.
func (p *Packer) EncodeBF16(e BF16) {
	p.encodeLowPrecFloat(bf16Code, uint16(e), 2)
}

func (p *Packer) EncodeFloat16(e Float16) {
	p.encodeLowPrecFloat(float16Code, uint16(e), 2)
}

func (p *Packer) EncodeFloat8(e Float8) {
	p.encodeLowPrecFloat(float8Code, uint16(e)<<8, 1)
}

// EncodeFloat4 writes the 4-bit code in the high nibble, so the sign is the top bit.
func (p *Packer) EncodeFloat4(e Float4) {
	p.encodeLowPrecFloat(float4Code, uint16(e&0x0f)<<12, 1)
}

// encodeLowPrecFloat writes the n high bytes of bits, sign first, as encodeFloat32 does.
func (p *Packer) encodeLowPrecFloat(code byte, bits uint16, n int) {
	var scratch [2]byte
	binary.BigEndian.PutUint16(scratch[:], bits)
	adjustFloatBytes(scratch[:n], true)
	p.putByte(code)
	p.putBytes(scratch[:n])
}

func (p *Packer) EncodeFloat64(e float64) {
	p.encodeFloat64(e)
}

func (p *Packer) EncodeNull() {
	p.putByte(nilCode)
}

func (p *Packer) EncodeBool(e bool) {
	if e {
		p.putByte(trueCode)
	} else {
		p.putByte(falseCode)
	}
}

func (p *Packer) EncodeDate(e Date) {
	p.putByte(dateCode)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeTime(e Time) {
	p.putByte(timeCode)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeDatetime(e Datetime) {
	p.putByte(datetimeCode)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeTimestamp(e Timestamp) {
	p.putByte(timestampCode)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeEnum(e Enum) {
	p.putByte(enumCode)
	p.EncodeUint16(uint16(e))
}

func (p *Packer) EncodeMoYear(e MoYear) {
	p.putByte(yearCode)
	p.encodeInt(int64(e))
}

func (p *Packer) EncodeDecimal64(e Decimal64) {
	p.putByte(decimal64Code)
	b := *(*[8]byte)(unsafe.Pointer(&e))
	b[7] ^= 0x80
	for i := 7; i >= 0; i-- {
		p.putByte(b[i])
	}
}

func (p *Packer) EncodeDecimal128(e Decimal128) {
	p.putByte(decimal128Code)
	b := *(*[16]byte)(unsafe.Pointer(&e))
	b[15] ^= 0x80
	for i := 15; i >= 0; i-- {
		p.putByte(b[i])
	}
}

func (p *Packer) EncodeDecimal256(e Decimal256) {
	p.putByte(decimal256Code)
	b := *(*[32]byte)(unsafe.Pointer(&e))
	b[31] ^= 0x80
	for i := 31; i >= 0; i-- {
		p.putByte(b[i])
	}
}

func (p *Packer) EncodeStringType(e []byte) {
	p.putByte(stringTypeCode)
	p.encodeBytes(bytesCode, e)
}

// EncodeRawRune encodes a RuneX value, given by its raw bytes, as its UTF-8
// text: the same key as the CHAR / VARCHAR the RuneX stands for, which keeps
// RuneX order.
func (p *Packer) EncodeRawRune(raw []byte) {
	var buf [MaxRuneLen * utf8.UTFMax]byte
	p.EncodeStringType(AppendRawRuneUTF8(buf[:0], raw))
}

func (p *Packer) EncodeStringTypeMax() {
	p.putByte(stringTypeCode)
	p.putByte(bytesMaxCode)
}

func (p *Packer) EncodeBit(e uint64) {
	p.putByte(bitCode)
	p.encodeUint(e)
}

func (p *Packer) EncodeUuid(e Uuid) {
	p.putByte(uuidCode)
	p.putBytes(e[:])
}

func (p *Packer) EncodeObjectid(e *Objectid) {
	p.putByte(objectIdCode)
	p.putBytes(e[:SegmentidSize])
	p.encodeUint(uint64(e.Offset()))
}

func (p *Packer) GetBuf() []byte {
	return p.buffer
}

func (p *Packer) Err() error {
	if p == nil {
		return ErrPackerCapacity
	}
	if p.overflow {
		return ErrPackerCapacity
	}
	return nil
}

func (p *Packer) Bytes() []byte {
	return slices.Clone(p.buffer)
}
