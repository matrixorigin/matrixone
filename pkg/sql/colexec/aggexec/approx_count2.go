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

package aggexec

import (
	"encoding/binary"
	"io"
	"math"
	"math/bits"

	metro "github.com/dgryski/go-metro"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

const (
	hllPrecision        = uint8(14)
	hllRegisterCnt      = 1 << hllPrecision
	hllHeaderSize       = 8
	hllEncodedSize      = hllHeaderSize + hllRegisterCnt
	hllLegacyVersion    = byte(2)
	hllFloatZeroVersion = byte(3)
	hllVersion          = byte(4)
)

var canonicalEmptyHLL = func() [hllEncodedSize]byte {
	var encoded [hllEncodedSize]byte
	encoded[0] = hllVersion
	encoded[1] = hllPrecision
	binary.BigEndian.PutUint32(encoded[4:hllHeaderSize], hllRegisterCnt)
	return encoded
}()

// hllSketch is the dense p=14 representation historically produced by
// hyperloglog.NewNoSparse. Keeping the register array in MPool makes the
// fixed 16 KiB per-group allocation physically accountable. Version 2 keeps
// the legacy raw-value hash semantics for non-floating scalar and persisted
// HLL_ADD states;
// version 3 canonicalizes only scalar floating-point signed zero, and version
// 4 uses the complete typed SQL equivalence key. Vector and scalar FLOAT/
// DOUBLE HLL_ADD states use version 4 for new states, while an old version-2
// state keeps its original hash domain when it is restored and appended.
// Sketches with different hash versions cannot be merged losslessly.
type hllSketch struct {
	mp          *mpool.MPool
	regs        []byte
	wireVersion byte
	hasValue    bool
}

// newHLLSketch returns an empty sketch of hash version version, its
// registers allocated from mp and charged to allocation.
func newHLLSketch(mp *mpool.MPool, allocation *AllocationAccount, version byte) (*hllSketch, error) {
	if mp == nil {
		return nil, mpool.ErrAllocationAccountInvalid
	}
	regs, err := allocation.allocArgumentArena(mp, hllRegisterCnt)
	if err != nil {
		return nil, err
	}
	return &hllSketch{mp: mp, regs: regs, wireVersion: version}, nil
}

func (s *hllSketch) effectiveWireVersion() byte {
	if s.wireVersion == 0 {
		return hllVersion
	}
	return s.wireVersion
}

func (s *hllSketch) hasRegisters() bool {
	if s.hasValue {
		return true
	}
	for _, value := range s.regs {
		if value != 0 {
			s.hasValue = true
			return true
		}
	}
	return false
}

func hasHLLRegisters(regs []byte) bool {
	for _, value := range regs {
		if value != 0 {
			return true
		}
	}
	return false
}

func (s *hllSketch) useWireVersion(version byte) error {
	if version != hllLegacyVersion && version != hllFloatZeroVersion &&
		version != hllVersion {
		return moerr.NewInvalidInputNoCtx("invalid HLL hash version")
	}
	current := s.effectiveWireVersion()
	if current == version || !s.hasRegisters() {
		s.wireVersion = version
		return nil
	}
	return moerr.NewInvalidInputNoCtxf(
		"incompatible HLL hash versions: destination %d, input %d",
		current, version)
}

func (s *hllSketch) ensureRegisters() error {
	if len(s.regs) == hllRegisterCnt {
		return nil
	}
	return moerr.NewInvalidInputNoCtx("invalid HLL register count")
}

func (s *hllSketch) Insert(value []byte) {
	s.insertHash(metro.Hash64(value, 1337))
}

func (s *hllSketch) insertHash(hash uint64) {
	if s == nil || len(s.regs) != hllRegisterCnt {
		panic(mpool.ErrAllocationAccountInvariant)
	}
	index := hash >> (64 - hllPrecision)
	word := hash<<hllPrecision | 1<<(hllPrecision-1)
	rank := byte(bits.LeadingZeros64(word) + 1)
	if rank > s.regs[index] {
		s.regs[index] = rank
	}
	s.hasValue = true
}

func insertHLLValue(sketch *hllSketch, typ types.Type, value []byte) {
	insertHLLValueWithScratch(sketch, typ, value, nil)
}

func insertHLLValueWithScratch(
	sketch *hllSketch,
	typ types.Type,
	value []byte,
	scratch []byte,
) []byte {
	switch sketch.effectiveWireVersion() {
	case hllLegacyVersion:
		sketch.Insert(value)
		return scratch
	case hllFloatZeroVersion:
		switch typ.Oid {
		case types.T_float32:
			if len(value) == types.T_float32.TypeLen() &&
				types.DecodeFixed[float32](value) == 0 {
				var zero float32
				sketch.Insert(types.EncodeFixed(zero))
				return scratch
			}
		case types.T_float64:
			if len(value) == types.T_float64.TypeLen() &&
				types.DecodeFixed[float64](value) == 0 {
				var zero float64
				sketch.Insert(types.EncodeFixed(zero))
				return scratch
			}
		}
		sketch.Insert(value)
		return scratch
	case hllVersion:
		switch typ.Oid {
		case types.T_char:
			sketch.Insert(keycodec.CanonicalCharValue(value))
			return scratch
		case types.T_float32:
			if len(value) == types.T_float32.TypeLen() {
				encoded := keycodec.NewFloat32Codec(typ.Scale).CanonicalBytes(
					types.DecodeFixed[float32](value))
				sketch.Insert(encoded[:])
				return scratch
			}
		case types.T_float64:
			if len(value) == types.T_float64.TypeLen() {
				encoded := keycodec.CanonicalFloat64Bytes(
					types.DecodeFixed[float64](value))
				sketch.Insert(encoded[:])
				return scratch
			}
		}
		// These types already have the exact bytes used by the v4 equality
		// domain. Passing nil scratch to AppendCanonicalValue would allocate a
		// fresh copy for every row outside the aggregate allocation account.
		if !canonicalValueNeedsScratch(typ) {
			sketch.Insert(value)
			return scratch
		}
		scratch = keycodec.AppendCanonicalValue(scratch[:0], typ, value)
		sketch.Insert(scratch)
		return scratch
	default:
		// The sketch constructors and wire validators reject unknown versions;
		// retain a defensive raw fallback for an in-memory malformed object.
		sketch.Insert(value)
		return scratch
	}
}

func (s *hllSketch) Merge(other *hllSketch) error {
	if s == nil || other == nil || len(s.regs) != hllRegisterCnt ||
		len(other.regs) != hllRegisterCnt {
		return moerr.NewInvalidInputNoCtx("invalid HLL sketch")
	}
	if other.hasRegisters() {
		if err := s.useWireVersion(other.effectiveWireVersion()); err != nil {
			return err
		}
	}
	for i, value := range other.regs {
		if value > s.regs[i] {
			s.regs[i] = value
		}
	}
	if other.hasValue {
		s.hasValue = true
	}
	return nil
}

func (s *hllSketch) Estimate() uint64 {
	if s == nil || len(s.regs) != hllRegisterCnt {
		return 0
	}
	var sum, zeros float64
	for _, value := range s.regs {
		if value == 0 {
			zeros++
		}
		sum += hllInversePowers[value]
	}
	m := float64(hllRegisterCnt)
	alpha := 0.7213 / (1 + 1.079/m)
	estimate := alpha * m * (m - zeros) / (sum + hllBeta14(zeros))
	return uint64(estimate + 0.5)
}

// hllInversePowers[v] is 2^-v, exactly: a register holds at most
// 64-hllPrecision+1.
var hllInversePowers = func() (powers [256]float64) {
	for v := range powers {
		powers[v] = math.Ldexp(1, -v)
	}
	return powers
}()

func hllBeta14(zeros float64) float64 {
	logZeros := math.Log(zeros + 1)
	return -0.371009760230692*zeros +
		0.00978811941207509*logZeros +
		0.185796293324165*math.Pow(logZeros, 2) +
		0.203015527328432*math.Pow(logZeros, 3) -
		0.116710521803686*math.Pow(logZeros, 4) +
		0.0431106699492820*math.Pow(logZeros, 5) -
		0.00599583540511831*math.Pow(logZeros, 6) +
		0.000449704299509437*math.Pow(logZeros, 7)
}

func (s *hllSketch) MarshaledSize() int {
	return hllEncodedSize
}

func (s *hllSketch) MarshalTo(writer io.Writer) error {
	if s == nil || len(s.regs) != hllRegisterCnt || writer == nil {
		return moerr.NewInvalidInputNoCtx("invalid HLL sketch")
	}
	var header [hllHeaderSize]byte
	header[0] = s.effectiveWireVersion()
	header[1] = hllPrecision
	binary.BigEndian.PutUint32(header[4:], hllRegisterCnt)
	written, err := writer.Write(header[:])
	if err != nil {
		return err
	}
	if written != len(header) {
		return io.ErrShortWrite
	}
	written, err = writer.Write(s.regs)
	if err == nil && written != len(s.regs) {
		return io.ErrShortWrite
	}
	return err
}

func (s *hllSketch) MarshalBinary() ([]byte, error) {
	if s == nil || len(s.regs) != hllRegisterCnt {
		return nil, moerr.NewInvalidInputNoCtx("invalid HLL sketch")
	}
	encoded := make([]byte, hllEncodedSize)
	encoded[0] = s.effectiveWireVersion()
	encoded[1] = hllPrecision
	binary.BigEndian.PutUint32(encoded[4:8], hllRegisterCnt)
	copy(encoded[hllHeaderSize:], s.regs)
	return encoded, nil
}

func (s *hllSketch) UnmarshalBinary(data []byte) error {
	return s.unmarshalDense(data)
}

func (s *hllSketch) UnmarshalFromReader(reader io.Reader) error {
	if s == nil || reader == nil {
		return moerr.NewInvalidInputNoCtx("invalid HLL sketch")
	}
	var header [hllHeaderSize]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return err
	}
	if err := validateDenseHLLHeader(header[:]); err != nil {
		return err
	}
	if err := s.ensureRegisters(); err != nil {
		return err
	}
	if _, err := io.ReadFull(reader, s.regs); err != nil {
		return err
	}
	s.wireVersion = header[0]
	s.hasValue = false
	s.hasValue = s.hasRegisters()
	return nil
}

func validateDenseHLLHeader(header []byte) error {
	if len(header) != hllHeaderSize ||
		(header[0] != hllLegacyVersion && header[0] != hllFloatZeroVersion &&
			header[0] != hllVersion) ||
		header[1] != hllPrecision || header[2] != 0 || header[3] != 0 ||
		binary.BigEndian.Uint32(header[4:]) != hllRegisterCnt {
		return moerr.NewInvalidInputNoCtx("invalid dense HLL sketch")
	}
	return nil
}

func (s *hllSketch) unmarshalDense(data []byte) error {
	if len(data) != hllEncodedSize {
		return moerr.NewInvalidInputNoCtx("invalid dense HLL sketch size")
	}
	if err := validateDenseHLLHeader(data[:hllHeaderSize]); err != nil {
		return err
	}
	if err := s.ensureRegisters(); err != nil {
		return err
	}
	copy(s.regs, data[hllHeaderSize:])
	s.wireVersion = data[0]
	s.hasValue = false
	s.hasValue = s.hasRegisters()
	return nil
}

func (s *hllSketch) mergeBytes(data []byte) error {
	if len(data) < hllHeaderSize {
		return moerr.NewInvalidInputNoCtx("invalid HLL sketch size")
	}
	if (data[0] != hllLegacyVersion && data[0] != hllFloatZeroVersion &&
		data[0] != hllVersion) ||
		data[1] != hllPrecision || data[2] != 0 {
		return moerr.NewInvalidInputNoCtx("invalid HLL sketch header")
	}
	if data[3] == 1 {
		view, err := parseSparseHLL(data)
		if err != nil {
			return err
		}
		if view.empty() {
			return nil
		}
		if data[0] != hllLegacyVersion {
			return moerr.NewInvalidInputNoCtx("invalid HLL sparse hash version")
		}
		if err := s.useWireVersion(data[0]); err != nil {
			return err
		}
		s.mergeSparseView(data, view)
		s.hasValue = s.hasRegisters()
		return nil
	}
	if len(data) != hllEncodedSize {
		return moerr.NewInvalidInputNoCtx("invalid dense HLL sketch size")
	}
	if err := validateDenseHLLHeader(data[:hllHeaderSize]); err != nil {
		return moerr.NewInvalidInputNoCtxf("invalid HLL sketch: %v", err)
	}
	if !hasHLLRegisters(data[hllHeaderSize:]) {
		return nil
	}
	if err := s.useWireVersion(data[0]); err != nil {
		return err
	}
	for i, value := range data[hllHeaderSize:] {
		if value > s.regs[i] {
			s.regs[i] = value
		}
	}
	s.hasValue = s.hasRegisters()
	return nil
}

func (s *hllSketch) mergeSparseBytes(data []byte) error {
	view, err := parseSparseHLL(data)
	if err != nil {
		return err
	}
	s.mergeSparseView(data, view)
	return nil
}

type sparseHLLView struct {
	temporaryOffset int
	temporaryCount  int
	listOffset      int
	listSize        int
}

func (view sparseHLLView) empty() bool {
	return view.temporaryCount == 0 && view.listSize == 0
}

func parseSparseHLL(data []byte) (sparseHLLView, error) {
	var view sparseHLLView
	if len(data) < 8 {
		return view, moerr.NewInvalidInputNoCtx("invalid sparse HLL sketch")
	}
	temporaryCount := binary.BigEndian.Uint32(data[4:8])
	if uint64(temporaryCount) > uint64(len(data)-8)/4 {
		return view, moerr.NewInvalidInputNoCtx("invalid sparse HLL temporary set")
	}
	offset := 8
	temporaryOffset := offset
	offset += int(temporaryCount) * 4
	if len(data)-offset < 12 {
		return view, moerr.NewInvalidInputNoCtx("invalid sparse HLL list")
	}
	count := binary.BigEndian.Uint32(data[offset : offset+4])
	last := binary.BigEndian.Uint32(data[offset+4 : offset+8])
	listSize := binary.BigEndian.Uint32(data[offset+8 : offset+12])
	offset += 12
	if uint64(listSize) != uint64(len(data)-offset) {
		return view, moerr.NewInvalidInputNoCtx("invalid sparse HLL list size")
	}
	position := 0
	value := uint32(0)
	decoded := uint32(0)
	for position < int(listSize) {
		delta, next, err := decodeHLLVarUint(data[offset:], position)
		if err != nil || value > math.MaxUint32-delta {
			return view, moerr.NewInvalidInputNoCtx("invalid sparse HLL list value")
		}
		value += delta
		position = next
		decoded++
	}
	if decoded != count || (decoded != 0 && value != last) {
		return view, moerr.NewInvalidInputNoCtx("invalid sparse HLL list metadata")
	}
	return sparseHLLView{
		temporaryOffset: temporaryOffset,
		temporaryCount:  int(temporaryCount),
		listOffset:      offset,
		listSize:        int(listSize),
	}, nil
}

func (s *hllSketch) mergeSparseView(data []byte, view sparseHLLView) {
	// Parsing and metadata validation are deliberately complete before the
	// destination is changed. HLL_MERGE input is user data; a malformed suffix
	// must not publish a valid prefix into aggregate state.
	for pos := view.temporaryOffset; pos < view.temporaryOffset+view.temporaryCount*4; pos += 4 {
		s.mergeSparseHash(binary.BigEndian.Uint32(data[pos : pos+4]))
	}
	position := 0
	value := uint32(0)
	for position < view.listSize {
		delta, next, _ := decodeHLLVarUint(data[view.listOffset:], position)
		value += delta
		position = next
		s.mergeSparseHash(value)
	}
	if !view.empty() {
		s.hasValue = true
	}
}

func decodeHLLVarUint(data []byte, position int) (uint32, int, error) {
	var value uint32
	for shift := uint(0); ; shift += 7 {
		if position >= len(data) || shift >= 35 {
			return 0, position, io.ErrUnexpectedEOF
		}
		part := data[position]
		position++
		if shift == 28 && part > 0x0f {
			return 0, position, moerr.NewInvalidInputNoCtx("sparse HLL varint overflow")
		}
		value |= uint32(part&0x7f) << shift
		if part&0x80 == 0 {
			return value, position, nil
		}
	}
}

func (s *hllSketch) mergeSparseHash(encoded uint32) {
	const sparsePrecision = uint8(25)
	var index uint32
	var rank uint8
	if encoded&1 == 1 {
		index = encoded >> (32 - hllPrecision)
		rank = uint8((encoded>>1)&0x3f) + sparsePrecision - hllPrecision
	} else {
		index = (encoded >> (sparsePrecision - hllPrecision + 1)) &
			(hllRegisterCnt - 1)
		rank = uint8(bits.LeadingZeros64(
			uint64(encoded<<(32-sparsePrecision+hllPrecision-1))) - 31)
	}
	if rank > s.regs[index] {
		s.regs[index] = rank
	}
}

// Size is the bytes of the registers.
func (s *hllSketch) Size() int64 { return int64(cap(s.regs)) }

func (s *hllSketch) Free() {
	if s == nil {
		return
	}
	if len(s.regs) != 0 && s.mp != nil {
		s.mp.Free(s.regs)
	}
	s.regs = nil
	s.mp = nil
	s.hasValue = false
}

func canonicalValueNeedsScratch(typ types.Type) bool {
	switch typ.Oid {
	case types.T_json, types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_float8, types.T_array_float4:
		return true
	default:
		return false
	}
}

func hllInsertUsesRawValue(typ types.Type) bool {
	return !hllAddUsesCanonicalTypedKey(typ)
}

// hllAddUsesCanonicalTypedKey reports whether HLL_ADD_AGG over arg hashes
// the typed SQL equivalence key (hash version 4). HLL_ADD_AGG output is
// persisted and consumed by HLL_MERGE_AGG. Vector, JSON, CHAR, FLOAT and
// DOUBLE states use version 4; other scalar inputs keep the historical
// version 2 state, and a restored version 2 state keeps hashing appended
// values in the old domain.
func hllAddUsesCanonicalTypedKey(arg types.Type) bool {
	switch arg.Oid {
	case types.T_char, types.T_json, types.T_float32, types.T_float64,
		types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_float8, types.T_array_float4:
		return true
	default:
		return false
	}
}

func init() {
	approxCount := ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		return hllDef("approx_count", args, hllVersion, types.T_uint64.ToType(), hllEstimateFinal)
	})
	RegisterAggregate(AggIdOfApproxCount, approxCount)
	RegisterAggregate(AggIdOfApproxCountDistinct, approxCount)
	RegisterAggregate(AggIdOfHllAdd, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		version := hllLegacyVersion
		if len(args) == 1 && hllAddUsesCanonicalTypedKey(args[0]) {
			version = hllVersion
		}
		return hllDef("hll_add_agg", args, version, types.T_varbinary.ToType(), hllEncodeFinal(version))
	}))
	RegisterAggregate(AggIdOfHllMerge, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		// HLL_MERGE_AGG starts with a version 2 state for compatibility, then
		// takes the version of its first non-empty input, so it can merge
		// version 4 states without reinterpreting old registers.
		def, err := hllDef("hll_merge_agg", args, hllLegacyVersion, types.T_varbinary.ToType(), hllEncodeFinal(hllLegacyVersion))
		if err == nil {
			def.Step = hllMergeStep
			def.State[0].Object.ReserveFill = nil
		}
		return def, err
	}))
}

// hllDef is an aggregate whose state is an HLL sketch per group, of hash
// version version, that Step adds the argument's values to.
func hllDef(name string, args []types.Type, version byte, result types.Type, final FinalFunc) (*AggregateDef, error) {
	if len(args) != 1 {
		return nil, moerr.NewInternalErrorNoCtxf("%s takes one argument", name)
	}
	arg := args[0]
	return &AggregateDef{
		Name:   name,
		Args:   args,
		Result: result,
		State: []StateColumn{{
			Kind: StateObject,
			Init: InitZero,
			Object: &ObjectSpec{
				New: func(mp *mpool.MPool, allocation *AllocationAccount) (AggObject, error) {
					return newHLLSketch(mp, allocation, version)
				},
				Strict:      true,
				ReserveFill: hllReserveFill(arg),
			},
		}},
		Step:    hllInsertStep(arg),
		Combine: hllCombine,
		Final:   final,
	}, nil
}

// hllReserveFill grows the scratch buffer to the largest canonical value of
// the rows, for the argument types whose canonical value is not their bytes.
func hllReserveFill(arg types.Type) func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	if !canonicalValueNeedsScratch(arg) {
		return nil
	}
	return func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
		size := 0
		for i, group := range groups {
			row := offset + i
			if group == GroupNotMatched || args[0].IsNull(uint64(row)) {
				continue
			}
			size = max(size, keycodec.CanonicalValueSize(arg, args[0].GetRawBytesAt(row)))
		}
		_, err := s.Scratch(size)
		return err
	}
}

func hllInsertStep(arg types.Type) StepFunc {
	return hllInsertStepWithHash(arg, metro.Hash64)
}

func hllInsertStepWithHash(
	arg types.Type,
	hashBytes func([]byte, uint64) uint64,
) StepFunc {
	scratched := canonicalValueNeedsScratch(arg)
	raw := hllInsertUsesRawValue(arg)
	return func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
		vec := args[0]
		if raw && vec.IsConst() {
			var hash uint64
			hashed := false
			for i, group := range groups {
				row := offset + i
				if group == GroupNotMatched || vec.IsNull(uint64(row)) {
					continue
				}
				chunk, y := s.Pos(group - 1)
				obj, err := s.Object(chunk, y)
				if err != nil {
					return err
				}
				if !hashed {
					hash = hashBytes(vec.GetRawBytesAt(row), 1337)
					hashed = true
				}
				obj.(*hllSketch).insertHash(hash)
			}
			return nil
		}
		for i, group := range groups {
			row := offset + i
			if group == GroupNotMatched || vec.IsNull(uint64(row)) {
				continue
			}
			chunk, y := s.Pos(group - 1)
			obj, err := s.Object(chunk, y)
			if err != nil {
				return err
			}
			sketch := obj.(*hllSketch)
			value := vec.GetRawBytesAt(row)
			var scratch []byte
			if scratched && sketch.effectiveWireVersion() == hllVersion {
				if scratch, err = s.Scratch(keycodec.CanonicalValueSize(arg, value)); err != nil {
					return err
				}
			}
			insertHLLValueWithScratch(sketch, arg, value, scratch)
		}
		return nil
	}
}

// hllMergeStep merges the encoded sketches of the rows (HLL_MERGE_AGG).
func hllMergeStep(s *States, offset int, groups []uint64, args []*vector.Vector) error {
	vec := args[0]
	for i, group := range groups {
		row := offset + i
		if group == GroupNotMatched || vec.IsNull(uint64(row)) {
			continue
		}
		chunk, y := s.Pos(group - 1)
		obj, err := s.Object(chunk, y)
		if err != nil {
			return err
		}
		if err = obj.(*hllSketch).mergeBytes(vec.GetBytesAt(row)); err != nil {
			return err
		}
	}
	return nil
}

func hllCombine(dst *States, groups []uint64, src *States, srcOffset int) error {
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		sx, sy := src.Pos(uint64(srcOffset + i))
		from := src.PeekObject(sx, sy)
		if from == nil {
			continue
		}
		dx, dy := dst.Pos(group - 1)
		to, err := dst.Object(dx, dy)
		if err != nil {
			return err
		}
		if err = to.(*hllSketch).Merge(from.(*hllSketch)); err != nil {
			return err
		}
	}
	return nil
}

// hllEstimateFinal is APPROX_COUNT's result: the sketch's estimate, 0 for a
// group without one.
func hllEstimateFinal(s *States, chunk int, out *vector.Vector) error {
	return appendFinal(out, s.Rows(chunk), func(row int) (uint64, bool, error) {
		if obj := s.PeekObject(chunk, row); obj != nil {
			return obj.(*hllSketch).Estimate(), true, nil
		}
		return 0, true, nil
	})
}

// hllEncodeFinal is HLL_ADD_AGG's and HLL_MERGE_AGG's result: the encoded
// sketch, an empty one of hash version version for a group without one.
func hllEncodeFinal(version byte) FinalFunc {
	return func(s *States, chunk int, out *vector.Vector) error {
		rows := s.Rows(chunk)
		base := out.Length()
		mp := out.MPool()
		if err := out.PreExtendWithArea(rows, rows*hllEncodedSize, mp); err != nil {
			return err
		}
		empty := canonicalEmptyHLL
		empty[0] = version
		for row := range rows {
			if err := vector.AppendBytes(out, empty[:], false, mp); err != nil {
				return err
			}
			if obj := s.PeekObject(chunk, row); obj != nil {
				sketch := obj.(*hllSketch)
				stored := out.GetBytesAt(base + row)
				stored[0] = sketch.effectiveWireVersion()
				copy(stored[hllHeaderSize:], sketch.regs)
			}
		}
		return nil
	}
}
