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

package aggexec

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"math/bits"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// bmp is the state of BITMAP_CONSTRUCT_AGG and BITMAP_OR_AGG: the sorted,
// distinct values of a bitmap, allocated from mp and charged to allocation
// (nil: not charged).
type bmp struct {
	values     []uint32
	mp         *mpool.MPool
	allocation *AllocationAccount
}

func (b *bmp) MarshalBinary() ([]byte, error) {
	writer := &appendSliceWriter{}
	if err := b.MarshalTo(writer); err != nil {
		return nil, err
	}
	return writer.data, nil
}

func (b *bmp) UnmarshalBinary(data []byte) error {
	return b.UnmarshalFromReader(bytes.NewReader(data))
}

func (b *bmp) UnmarshalFromReader(r io.Reader) error {
	if b == nil || r == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	candidate, err := decodeAccountedBitmap(r, b.mp, b.allocation)
	if err != nil {
		return err
	}
	old := b.values
	b.values = candidate
	if cap(old) > 0 {
		mpool.FreeSlice(b.mp, old)
	}
	return nil
}

func makeBmp(mp *mpool.MPool, allocation *AllocationAccount) (*bmp, error) {
	if mp == nil {
		return nil, mpool.ErrAllocationAccountInvalid
	}
	return &bmp{mp: mp, allocation: allocation}, nil
}

// add adds value, growing the values when they are full.
func (b *bmp) add(value uint32) error {
	index, found := slices.BinarySearch(b.values, value)
	if found {
		return nil
	}
	if err := b.ensureCapacity(len(b.values) + 1); err != nil {
		return err
	}
	b.values = b.values[:len(b.values)+1]
	copy(b.values[index+1:], b.values[index:])
	b.values[index] = value
	return nil
}

func (b *bmp) normalize() {
	if b == nil || len(b.values) < 2 {
		return
	}
	slices.Sort(b.values)
	write := 1
	for _, value := range b.values[1:] {
		if value == b.values[write-1] {
			continue
		}
		b.values[write] = value
		write++
	}
	b.values = b.values[:write]
}

// ensureCapacity grows the values to hold required, at least doubling.
func (b *bmp) ensureCapacity(required int) error {
	if b == nil || required < 0 {
		return mpool.ErrAllocationAccountInvalid
	}
	if required <= cap(b.values) {
		return nil
	}
	capacity := max(1, cap(b.values))
	for capacity < required {
		if capacity > math.MaxInt/2 {
			capacity = required
			break
		}
		capacity *= 2
	}
	next, err := makeAccountedScratch[uint32](
		b.allocation, b.mp, capacity)
	if err != nil {
		return err
	}
	copy(next, b.values)
	if cap(b.values) > 0 {
		mpool.FreeSlice(b.mp, b.values)
	}
	b.values = next[:len(b.values)]
	return nil
}

func (b *bmp) appendSorted(values []uint32) error {
	if len(values) == 0 {
		return nil
	}
	if err := b.ensureCapacity(len(b.values) + len(values)); err != nil {
		return err
	}
	for _, value := range values {
		if len(b.values) != 0 && value <= b.values[len(b.values)-1] {
			return mpool.ErrAllocationAccountInvariant
		}
		b.values = append(b.values, value)
	}
	return nil
}

// bitmapMergeGrowth counts the additions to a sorted, unique target.
func bitmapMergeGrowth(target, source []uint32) int {
	additional := 0
	for _, value := range source {
		if _, found := slices.BinarySearch(target, value); !found {
			additional++
		}
	}
	return additional
}

// mergeSorted adds the sorted, distinct values.
func (b *bmp) mergeSorted(values []uint32) error {
	if len(values) == 0 {
		return nil
	}
	if len(b.values) == 0 {
		return b.appendSorted(values)
	}
	oldLength := len(b.values)
	additional := len(values)
	if additional > cap(b.values)-oldLength {
		// The spare tail may be smaller than the source because merge
		// preflight reserves only additions. Size the backward merge to
		// the exact union here; overlaps consume no slots.
		additional = bitmapMergeGrowth(b.values, values)
		if additional == 0 {
			return nil
		}
		if additional > math.MaxInt-oldLength {
			return mpool.ErrAllocationAllocatorLimit
		}
		if err := b.ensureCapacity(oldLength + additional); err != nil {
			return err
		}
	}
	b.values = b.values[:oldLength+additional]
	write, right := len(b.values)-1, len(values)-1
	for left := oldLength - 1; left >= 0; left-- {
		for right >= 0 && values[right] > b.values[left] {
			b.values[write] = values[right]
			write--
			right--
		}
		if right >= 0 && values[right] == b.values[left] {
			right--
		}
		b.values[write] = b.values[left]
		write--
	}
	for right >= 0 {
		b.values[write] = values[right]
		write--
		right--
	}
	if start := write + 1; start > 0 {
		copy(b.values, b.values[start:])
		b.values = b.values[:len(b.values)-start]
	}
	return nil
}

const (
	bitmapSerialCookieNoRun = uint32(12346)
	bitmapSerialCookie      = uint32(12347)
	bitmapNoOffsetThreshold = 4
	bitmapMaxPosition       = uint64(1<<15 - 1)
)

type bitmapContainerDescriptor struct {
	key         uint16
	cardinality uint32
	run         bool
}

func readBitmapWord(r io.Reader, size int) ([8]byte, error) {
	var word [8]byte
	if _, err := io.ReadFull(r, word[:size]); err != nil {
		return word, err
	}
	return word, nil
}

// scanAccountedBitmapWire validates one portable Roaring bitmap without
// constructing library containers. If output is non-nil, it also decodes the
// sorted values into the caller-provided storage. The wire carries all
// descriptors in its header, so direct indexing keeps both admission and
// publication allocation-free regardless of the number of containers.
func scanAccountedBitmapWire(data []byte, output []uint32) (int, error) {
	if len(data) < 4 {
		return 0, io.ErrUnexpectedEOF
	}
	cookie := binary.LittleEndian.Uint32(data[:4])
	var (
		count       int
		runMapStart = -1
		headerStart int
	)
	switch {
	case cookie == bitmapSerialCookieNoRun:
		if len(data) < 8 {
			return 0, io.ErrUnexpectedEOF
		}
		rawCount := binary.LittleEndian.Uint32(data[4:8])
		if rawCount > 1<<16 {
			return 0, moerr.NewInternalErrorNoCtxf(
				"invalid roaring bitmap container count %d", rawCount)
		}
		count = int(rawCount)
		headerStart = 8
	case cookie&math.MaxUint16 == bitmapSerialCookie:
		count = int(cookie>>16) + 1
		runMapStart = 4
		headerStart = runMapStart + (count+7)/8
	default:
		return 0, moerr.NewInternalErrorNoCtxf("invalid roaring bitmap cookie %d", cookie)
	}
	descriptorBytes := count * 4
	if headerStart > len(data) || descriptorBytes > len(data)-headerStart {
		return 0, io.ErrUnexpectedEOF
	}
	offsetStart := headerStart + descriptorBytes
	hasOffsets := runMapStart < 0 || count >= bitmapNoOffsetThreshold
	containerStart := offsetStart
	if hasOffsets {
		offsetBytes := count * 4
		if offsetBytes > len(data)-containerStart {
			return 0, io.ErrUnexpectedEOF
		}
		containerStart += offsetBytes
	}

	total := uint64(0)
	previousKey := -1
	for i := 0; i < count; i++ {
		descriptor := data[headerStart+i*4 : headerStart+(i+1)*4]
		key := int(binary.LittleEndian.Uint16(descriptor[:2]))
		if key <= previousKey {
			return 0, moerr.NewInternalErrorNoCtx("roaring bitmap container keys are not increasing")
		}
		previousKey = key
		total += uint64(binary.LittleEndian.Uint16(descriptor[2:4])) + 1
		if total > uint64(math.MaxInt) {
			return 0, mpool.ErrAllocationAllocatorLimit
		}
	}
	if output != nil && len(output) < int(total) {
		return 0, mpool.ErrAllocationAccountInvariant
	}

	position := containerStart
	written := 0
	for i := 0; i < count; i++ {
		if hasOffsets {
			offset := binary.LittleEndian.Uint32(
				data[offsetStart+i*4 : offsetStart+(i+1)*4])
			if uint64(position) != uint64(offset) {
				return 0, moerr.NewInternalErrorNoCtx("invalid roaring bitmap container offset")
			}
		}
		descriptor := data[headerStart+i*4 : headerStart+(i+1)*4]
		key := binary.LittleEndian.Uint16(descriptor[:2])
		cardinality := int(binary.LittleEndian.Uint16(descriptor[2:4])) + 1
		prefix := uint32(key) << 16
		isRun := runMapStart >= 0 &&
			data[runMapStart+i/8]&(1<<uint(i%8)) != 0
		switch {
		case isRun:
			if len(data)-position < 2 {
				return 0, io.ErrUnexpectedEOF
			}
			runs := int(binary.LittleEndian.Uint16(data[position : position+2]))
			position += 2
			if runs > (len(data)-position)/4 {
				return 0, io.ErrUnexpectedEOF
			}
			produced := 0
			previousEnd := -1
			for run := 0; run < runs; run++ {
				entry := data[position : position+4]
				position += 4
				start := int(binary.LittleEndian.Uint16(entry[:2]))
				length := int(binary.LittleEndian.Uint16(entry[2:4])) + 1
				if start <= previousEnd || length > 1<<16-start ||
					produced > cardinality-length {
					return 0, moerr.NewInternalErrorNoCtx("invalid roaring run container")
				}
				if output != nil {
					for value := start; value < start+length; value++ {
						output[written] = prefix | uint32(value)
						written++
					}
				}
				produced += length
				previousEnd = start + length - 1
			}
			if produced != cardinality {
				return 0, moerr.NewInternalErrorNoCtx("roaring run cardinality mismatch")
			}
			if output == nil {
				written += produced
			}
		case cardinality <= 4096:
			bytesNeeded := cardinality * 2
			if bytesNeeded > len(data)-position {
				return 0, io.ErrUnexpectedEOF
			}
			previousValue := -1
			for valueIndex := 0; valueIndex < cardinality; valueIndex++ {
				value := int(binary.LittleEndian.Uint16(
					data[position : position+2]))
				position += 2
				if value <= previousValue {
					return 0, moerr.NewInternalErrorNoCtx("roaring array values are not increasing")
				}
				if output != nil {
					output[written] = prefix | uint32(value)
				}
				written++
				previousValue = value
			}
		default:
			const bitmapBytes = 1024 * 8
			if bitmapBytes > len(data)-position {
				return 0, io.ErrUnexpectedEOF
			}
			produced := 0
			for bitmapWord := 0; bitmapWord < 1024; bitmapWord++ {
				valueBits := binary.LittleEndian.Uint64(
					data[position : position+8])
				position += 8
				produced += bits.OnesCount64(valueBits)
				if output != nil {
					for valueBits != 0 {
						bit := bits.TrailingZeros64(valueBits)
						output[written] = prefix | uint32(bitmapWord*64+bit)
						written++
						valueBits &= valueBits - 1
					}
				}
			}
			if produced != cardinality {
				return 0, moerr.NewInternalErrorNoCtx("roaring bitmap cardinality mismatch")
			}
			if output == nil {
				written += produced
			}
		}
	}
	if position != len(data) || written != int(total) {
		return 0, moerr.NewInternalErrorNoCtx("roaring bitmap decoded cardinality mismatch")
	}
	return int(total), nil
}

// decodeAccountedBitmap streams the portable Roaring representation into one
// account-owned sorted value slice. Descriptors are bounded by the format's
// 2^16-container limit and are themselves allocated through the same account.
func decodeAccountedBitmap(
	r io.Reader,
	mp *mpool.MPool,
	allocation *AllocationAccount,
) (_ []uint32, retErr error) {
	if r == nil || mp == nil {
		return nil, mpool.ErrAllocationAccountInvalid
	}
	word, err := readBitmapWord(r, 4)
	if err != nil {
		return nil, err
	}
	cookie := binary.LittleEndian.Uint32(word[:4])
	var (
		count  uint32
		runMap []byte
	)
	switch {
	case cookie == bitmapSerialCookieNoRun:
		word, err = readBitmapWord(r, 4)
		if err != nil {
			return nil, err
		}
		count = binary.LittleEndian.Uint32(word[:4])
	case cookie&math.MaxUint16 == bitmapSerialCookie:
		count = cookie>>16 + 1
		runBytes := (int(count) + 7) / 8
		if runBytes != 0 {
			runMap, err = allocation.allocArgumentArena(mp, runBytes)
			if err != nil {
				return nil, err
			}
			defer mp.Free(runMap)
			if _, err = io.ReadFull(r, runMap); err != nil {
				return nil, err
			}
		}
	default:
		return nil, moerr.NewInternalErrorNoCtxf("invalid roaring bitmap cookie %d", cookie)
	}
	if count > 1<<16 {
		return nil, moerr.NewInternalErrorNoCtxf("invalid roaring bitmap container count %d", count)
	}
	descriptors, err := makeAccountedScratch[bitmapContainerDescriptor](
		allocation, mp, int(count))
	if err != nil {
		return nil, err
	}
	if cap(descriptors) > 0 {
		defer mpool.FreeSlice(mp, descriptors)
	}
	var total uint64
	var previous uint16
	for i := range descriptors {
		word, err = readBitmapWord(r, 4)
		if err != nil {
			return nil, err
		}
		descriptors[i] = bitmapContainerDescriptor{
			key:         binary.LittleEndian.Uint16(word[:2]),
			cardinality: uint32(binary.LittleEndian.Uint16(word[2:4])) + 1,
			run:         runMap != nil && runMap[i/8]&(1<<uint(i%8)) != 0,
		}
		if i > 0 && descriptors[i].key <= previous {
			return nil, moerr.NewInternalErrorNoCtx("roaring bitmap container keys are not increasing")
		}
		previous = descriptors[i].key
		total += uint64(descriptors[i].cardinality)
		if total > math.MaxInt {
			return nil, mpool.ErrAllocationAllocatorLimit
		}
	}
	if runMap == nil || count >= bitmapNoOffsetThreshold {
		for range count {
			if _, err = readBitmapWord(r, 4); err != nil {
				return nil, err
			}
		}
	}
	values, err := makeAccountedScratch[uint32](allocation, mp, int(total))
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success && cap(values) > 0 {
			mpool.FreeSlice(mp, values)
		}
	}()
	position := 0
	for _, descriptor := range descriptors {
		prefix := uint32(descriptor.key) << 16
		switch {
		case descriptor.run:
			word, err = readBitmapWord(r, 2)
			if err != nil {
				return nil, err
			}
			runs := int(binary.LittleEndian.Uint16(word[:2]))
			produced := 0
			previousEnd := -1
			for range runs {
				word, err = readBitmapWord(r, 4)
				if err != nil {
					return nil, err
				}
				start := int(binary.LittleEndian.Uint16(word[:2]))
				length := int(binary.LittleEndian.Uint16(word[2:4])) + 1
				if start <= previousEnd || produced > int(descriptor.cardinality)-length {
					return nil, moerr.NewInternalErrorNoCtx("invalid roaring run container")
				}
				for value := start; value < start+length; value++ {
					values[position] = prefix | uint32(value)
					position++
				}
				produced += length
				previousEnd = start + length - 1
			}
			if produced != int(descriptor.cardinality) {
				return nil, moerr.NewInternalErrorNoCtx("roaring run cardinality mismatch")
			}
		case descriptor.cardinality <= 4096:
			previousValue := -1
			for range descriptor.cardinality {
				word, err = readBitmapWord(r, 2)
				if err != nil {
					return nil, err
				}
				value := int(binary.LittleEndian.Uint16(word[:2]))
				if value <= previousValue {
					return nil, moerr.NewInternalErrorNoCtx("roaring array values are not increasing")
				}
				values[position] = prefix | uint32(value)
				position++
				previousValue = value
			}
		default:
			produced := uint32(0)
			for bitmapWord := 0; bitmapWord < 1024; bitmapWord++ {
				word, err = readBitmapWord(r, 8)
				if err != nil {
					return nil, err
				}
				valueBits := binary.LittleEndian.Uint64(word[:])
				produced += uint32(bits.OnesCount64(valueBits))
				for valueBits != 0 {
					bit := bits.TrailingZeros64(valueBits)
					values[position] = prefix | uint32(bitmapWord*64+bit)
					position++
					valueBits &= valueBits - 1
				}
			}
			if produced != descriptor.cardinality {
				return nil, moerr.NewInternalErrorNoCtx("roaring bitmap cardinality mismatch")
			}
		}
	}
	if position != len(values) {
		return nil, moerr.NewInternalErrorNoCtx("roaring bitmap decoded cardinality mismatch")
	}
	success = true
	return values, nil
}

// appendBitmapWire adds the values of the encoded bitmap data, of total
// values, growing target when it lacks room.
func appendBitmapWire(data []byte, target *bmp, total int) error {
	if total > math.MaxInt-len(target.values) {
		return mpool.ErrAllocationAllocatorLimit
	}
	start := len(target.values)
	if err := target.ensureCapacity(start + total); err != nil {
		return err
	}
	// Decode into the unpublished tail, restoring the old length when the
	// wire is malformed.
	target.values = target.values[:start+total]
	if _, err := scanAccountedBitmapWire(data, target.values[start:]); err != nil {
		target.values = target.values[:start]
		return err
	}
	target.normalize()
	return nil
}

func (b *bmp) MarshaledSize() int {
	containers := 0
	previous := uint32(math.MaxUint32)
	for _, value := range b.values {
		key := value >> 16
		if key != previous {
			containers++
			previous = key
		}
	}
	size := 8 + containers*8
	start := 0
	for start < len(b.values) {
		key := b.values[start] >> 16
		end := start + 1
		for end < len(b.values) && b.values[end]>>16 == key {
			end++
		}
		if end-start > 4096 {
			size += 8192
		} else {
			size += (end - start) * 2
		}
		start = end
	}
	return size
}

func writeBitmapFull(writer io.Writer, value []byte) error {
	n, err := writer.Write(value)
	if err == nil && n != len(value) {
		return io.ErrShortWrite
	}
	return err
}

func (b *bmp) MarshalTo(writer io.Writer) error {
	if b == nil || writer == nil {
		return mpool.ErrAllocationAccountInvalid
	}
	containers := 0
	previous := uint32(math.MaxUint32)
	for _, value := range b.values {
		key := value >> 16
		if key != previous {
			containers++
			previous = key
		}
	}
	var word [8]byte
	binary.LittleEndian.PutUint32(word[:4], 12346)
	binary.LittleEndian.PutUint32(word[4:], uint32(containers))
	if err := writeBitmapFull(writer, word[:]); err != nil {
		return err
	}
	start := 0
	offset := 8 + containers*8
	for start < len(b.values) {
		key := b.values[start] >> 16
		end := start + 1
		for end < len(b.values) && b.values[end]>>16 == key {
			end++
		}
		binary.LittleEndian.PutUint16(word[:2], uint16(key))
		binary.LittleEndian.PutUint16(word[2:4], uint16(end-start-1))
		if err := writeBitmapFull(writer, word[:4]); err != nil {
			return err
		}
		start = end
	}
	start = 0
	for start < len(b.values) {
		key := b.values[start] >> 16
		end := start + 1
		for end < len(b.values) && b.values[end]>>16 == key {
			end++
		}
		binary.LittleEndian.PutUint32(word[:4], uint32(offset))
		if err := writeBitmapFull(writer, word[:4]); err != nil {
			return err
		}
		if end-start > 4096 {
			offset += 8192
		} else {
			offset += (end - start) * 2
		}
		start = end
	}
	start = 0
	for start < len(b.values) {
		key := b.values[start] >> 16
		end := start + 1
		for end < len(b.values) && b.values[end]>>16 == key {
			end++
		}
		if end-start <= 4096 {
			for _, value := range b.values[start:end] {
				binary.LittleEndian.PutUint16(word[:2], uint16(value))
				if err := writeBitmapFull(writer, word[:2]); err != nil {
					return err
				}
			}
		} else {
			position := start
			for bitmapWord := 0; bitmapWord < 1024; bitmapWord++ {
				bits := uint64(0)
				for position < end &&
					int(uint16(b.values[position]))>>6 == bitmapWord {
					bits |= uint64(1) << (uint16(b.values[position]) & 63)
					position++
				}
				binary.LittleEndian.PutUint64(word[:], bits)
				if err := writeBitmapFull(writer, word[:]); err != nil {
					return err
				}
			}
		}
		start = end
	}
	return nil
}

// Size reports the bytes the bitmap retains: the capacity of its values.
func (b *bmp) Size() int64 {
	if b == nil {
		return 0
	}
	return int64(cap(b.values)) * 4
}

func (b *bmp) Free() {
	if b == nil {
		return
	}
	if cap(b.values) > 0 {
		mpool.FreeSlice(b.mp, b.values)
	}
	b.values = nil
}

func init() {
	RegisterAggregate(AggIdOfBitmapConstruct, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		r := &bitmapReserve{}
		return bitmapDef("bitmap_construct_agg", args, bitmapConstructStep, r.construct, r.merge)
	}))
	RegisterAggregate(AggIdOfBitmapOr, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		r := &bitmapReserve{}
		return bitmapDef("bitmap_or_agg", args, bitmapOrStep, r.or, r.merge)
	}))
}

// bitmapDef is an aggregate whose state is a bitmap per group, NULL until a
// row reaches it.
func bitmapDef(
	name string, args []types.Type, step StepFunc,
	reserve func(s *States, offset int, groups []uint64, args []*vector.Vector) error,
	reserveMerge func(dst *States, groups []uint64, src *States, srcOffset int) error,
) (*AggregateDef, error) {
	if len(args) != 1 {
		return nil, moerr.NewInternalErrorNoCtxf("%s takes one argument", name)
	}
	return &AggregateDef{
		Name:   name,
		Args:   args,
		Result: types.T_varbinary.ToType(),
		State: []StateColumn{{
			Kind: StateObject,
			Init: InitNull,
			Object: &ObjectSpec{
				New: func(mp *mpool.MPool, allocation *AllocationAccount) (AggObject, error) {
					return makeBmp(mp, allocation)
				},
				Strict:       true,
				ReserveFill:  reserve,
				ReserveMerge: reserveMerge,
			},
		}},
		Step:    step,
		Combine: bitmapCombine,
		Final:   bitmapFinal,
	}, nil
}

// bitmapAt returns the bitmap of the group of a row, making it when the
// executor has no allocation account.
func bitmapAt(s *States, group uint64) (*bmp, error) {
	chunk, row := s.Pos(group - 1)
	obj, err := s.Object(chunk, row)
	if err != nil {
		return nil, err
	}
	return obj.(*bmp), nil
}

// reservedBitmap returns, in a preflight, the bitmap of group.
func reservedBitmap(s *States, group uint64) (*bmp, error) {
	obj, err := s.ReservedObject(group)
	if err != nil {
		return nil, err
	}
	return obj.(*bmp), nil
}

func bitmapConstructStep(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	vec := args[0]
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || vec.IsNull(uint64(row)) {
			continue
		}
		value := vector.GetFixedAtNoTypeCheck[uint64](vec, row)
		if value > bitmapMaxPosition {
			return moerr.NewInvalidInputNoCtxf(
				"bitmap_construct_agg: bit position %d is out of range [0, %d]",
				value, bitmapMaxPosition)
		}
		b, err := bitmapAt(s, group)
		if err != nil {
			return err
		}
		if err = b.add(uint32(value)); err != nil {
			return err
		}
	}
	return nil
}

// bitmapReserve sums, in a preflight, the values each group's bitmap grows
// by: need[i] for the group batch numbers i.
type bitmapReserve struct {
	batch batchGroups
	need  []int
}

func (r *bitmapReserve) reset() {
	r.batch.reset()
	r.need = r.need[:0]
}

// add adds n to the need of group.
func (r *bitmapReserve) add(group uint64, n int) error {
	i, isNew := r.batch.add(group)
	if isNew {
		r.need = append(r.need, 0)
	}
	if n > math.MaxInt-r.need[i] {
		return mpool.ErrAllocationAllocatorLimit
	}
	r.need[i] += n
	return nil
}

// grow grows each group's bitmap by its need.
func (r *bitmapReserve) grow(s *States) error {
	for i, need := range r.need {
		if need == 0 {
			continue
		}
		b, err := reservedBitmap(s, r.batch.groups[i])
		if err != nil {
			return err
		}
		if need > math.MaxInt-len(b.values) {
			return mpool.ErrAllocationAllocatorLimit
		}
		if err = b.ensureCapacity(len(b.values) + need); err != nil {
			return err
		}
	}
	return nil
}

// construct grows each bitmap by the rows that add a value not in it yet:
// a value repeated in the batch is counted each time.
func (r *bitmapReserve) construct(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	vec := args[0]
	r.reset()
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || vec.IsNull(uint64(row)) {
			continue
		}
		b, err := reservedBitmap(s, group)
		if err != nil {
			return err
		}
		value := uint32(vector.GetFixedAtNoTypeCheck[uint64](vec, row))
		if _, found := slices.BinarySearch(b.values, value); !found {
			if err = r.add(group, 1); err != nil {
				return err
			}
		}
	}
	return r.grow(s)
}

func bitmapOrStep(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	vec := args[0]
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || vec.IsNull(uint64(row)) {
			continue
		}
		data := vec.GetBytesAt(row)
		total, err := scanAccountedBitmapWire(data, nil)
		if err != nil {
			return err
		}
		b, err := bitmapAt(s, group)
		if err != nil {
			return err
		}
		if err = appendBitmapWire(data, b, total); err != nil {
			return err
		}
	}
	return nil
}

// or grows each bitmap by the values of the bitmaps routed to it; overlaps
// make this more than the union needs.
func (r *bitmapReserve) or(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	vec := args[0]
	r.reset()
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || vec.IsNull(uint64(row)) {
			continue
		}
		total, err := scanAccountedBitmapWire(vec.GetBytesAt(row), nil)
		if err != nil {
			return err
		}
		if err = r.add(group, total); err != nil {
			return err
		}
	}
	return r.grow(s)
}

func bitmapCombine(dst *States, groups []uint64, src *States, srcOffset int) error {
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		sx, sy := src.Pos(uint64(srcOffset + i))
		from := src.PeekObject(sx, sy)
		if from == nil {
			continue
		}
		b, err := bitmapAt(dst, group)
		if err != nil {
			return err
		}
		if err = b.mergeSorted(from.(*bmp).values); err != nil {
			return err
		}
	}
	return nil
}

// merge grows each bitmap by the values the source bitmaps add to it.
// Earlier sources only add to a target, so counting each source against the
// target as it is bounds the batch.
func (r *bitmapReserve) merge(dst *States, groups []uint64, src *States, srcOffset int) error {
	r.reset()
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		sx, sy := src.Pos(uint64(srcOffset + i))
		from := src.PeekObject(sx, sy)
		if from == nil {
			continue
		}
		b, err := reservedBitmap(dst, group)
		if err != nil {
			return err
		}
		if err = r.add(group, bitmapMergeGrowth(b.values, from.(*bmp).values)); err != nil {
			return err
		}
	}
	return r.grow(dst)
}

// bitmapFinal encodes each group's bitmap, NULL for a group without one.
// It encodes through the executor's scratch buffer.
func bitmapFinal(s *States, chunk int, out *vector.Vector) error {
	mp := out.MPool()
	for row := range s.Rows(chunk) {
		obj := s.PeekObject(chunk, row)
		if obj == nil {
			if err := vector.AppendNull(out, mp); err != nil {
				return err
			}
			continue
		}
		b := obj.(*bmp)
		scratch, err := s.Scratch(b.MarshaledSize())
		if err != nil {
			return err
		}
		writer := &appendSliceWriter{data: scratch[:0]}
		if err = b.MarshalTo(writer); err != nil {
			return err
		}
		if err = vector.AppendBytes(out, writer.data, false, mp); err != nil {
			return err
		}
	}
	return nil
}
