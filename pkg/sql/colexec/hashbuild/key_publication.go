// Copyright 2026 Matrix Origin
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

package hashbuild

import (
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/membershipcollect"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	planfunction "github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func (hb *HashmapBuilder) marshalMembershipKeys(proc *process.Process) (*keycodec.KeyPayload, error) {
	if err := proc.Ctx.Err(); err != nil {
		return nil, err
	}
	count := 1 + len(hb.uniqueKeys.rest)
	if count == 1 {
		data, release, err := hb.marshalRuntimeFilterVector(hb.uniqueKeys.first.vecs[0], proc.Mp())
		if err != nil {
			return nil, err
		}
		keys, err := keycodec.NewTrustedSingleKeyPayload(proc.Ctx, data, int64(cap(data)), release)
		if err != nil {
			release()
		}
		return keys, err
	}
	bytes := uint64(count) * uint64(reflect.TypeFor[[]byte]().Size()+reflect.TypeFor[func()]().Size())
	lease, err := hb.runtimeKeyMetadata(bytes, HashBuildAllocationSiteRuntimeFilterPayload)
	if err != nil {
		return nil, err
	}
	chunks := make([][]byte, 0, count)
	releases := make([]func(), 0, count)
	cleanup := func() {
		for _, release := range releases {
			release()
		}
		lease.Release()
	}
	owned := true
	defer func() {
		if owned {
			cleanup()
		}
	}()
	scratch, err := hb.runtimeKeyMetadata(uint64(count)*uint64(reflect.TypeFor[vector.MarshalBinaryPlan]().Size()), HashBuildAllocationSiteRuntimeFilterScratch)
	if err != nil {
		return nil, err
	}
	defer scratch.Release()
	plans := make([]vector.MarshalBinaryPlan, count)
	index := 0
	err = hb.uniqueKeys.visit(func(keys []*vector.Vector) error {
		if err := proc.Ctx.Err(); err != nil {
			return err
		}
		if len(keys) == 0 || keys[0] == nil || keys[0].HasNull() {
			return process.ErrExecutionResourceInvalid
		}
		var err error
		plans[index], err = keys[0].PrepareMarshalBinary()
		if err != nil {
			return err
		}
		if int64(plans[index].Size()) > mpool.MaxAllocationSize() {
			return runtimefilter.ErrOptionalKeySize
		}
		index++
		return nil
	})
	if err != nil {
		return nil, err
	}
	// Frames remain independently bounded, but share bounded backing arenas:
	// the complete payload has one lifetime, so per-frame MPool allocations
	// and release closures only add overhead. Wide frames get their own arena.
	const arenaBytes = 1 << 20
	totalBytes := int64(bytes)
	for start := 0; start < count; {
		end, size := start+1, plans[start].Size()
		for end < count && size <= arenaBytes && plans[end].Size() <= arenaBytes-size {
			size += plans[end].Size()
			end++
		}
		buf, err := mpool.NewAccountedBuffer(proc.Mp(), hb.mapAllocationAccount, mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteRuntimeFilterPayload)
		if err != nil {
			return nil, err
		}
		releases = append(releases, buf.Free)
		if err = buf.EnsureCapacity(size); err != nil {
			return nil, runtimefilter.MarkOptionalAllocationError(err)
		}
		totalBytes += int64(buf.Cap())
		for i := start; i < end; i++ {
			if err := proc.Ctx.Err(); err != nil {
				return nil, err
			}
			offset := buf.Len()
			if err := plans[i].MarshalTo(buf); err != nil {
				return nil, err
			}
			chunks = append(chunks, buf.Bytes()[offset:buf.Len():buf.Len()])
		}
		start = end
	}
	keys, err := keycodec.NewTrustedKeyPayload(proc.Ctx, chunks, totalBytes, cleanup)
	if err != nil {
		return nil, err
	}
	owned = false
	return keys, nil
}

func (hb *HashmapBuilder) runtimeKeyMetadata(bytes uint64, site mpool.AllocationSite) (*mpool.CapacityLease, error) {
	reservation, err := hb.mapAllocationAccount.ReserveCapacity(bytes, mpool.AllocationOwnerHashBuild, site)
	if err != nil {
		return nil, err
	}
	defer reservation.Abort()
	return reservation.Commit(bytes)
}

func (hashBuild *HashBuild) materializeSerializedRuntimeFilterRuns(proc *process.Process, spec *plan.RuntimeFilterSpec, componentTypes []types.Type) ([]byte, func(), int, bool, error) {
	hb := &hashBuild.ctr.hashmapBuilder
	count := 1 + len(hb.uniqueKeys.rest)
	reservation, err := hb.mapAllocationAccount.ReserveCapacity(uint64(count)*uint64(reflect.TypeFor[*vector.Vector]().Size()), mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteRuntimeFilterScratch)
	if err != nil {
		return nil, nil, 0, false, err
	}
	defer reservation.Abort()
	lease, err := reservation.Commit(reservation.UpperBound())
	if err != nil {
		return nil, nil, 0, false, err
	}
	defer lease.Release()
	// Each run is created with the unique-key view of proc's pool.
	runMP, err := hb.uniqueKeyAllocation.MP(proc.Mp())
	if err != nil {
		return nil, nil, 0, false, err
	}
	runs := make([]*vector.Vector, 0, count)
	defer func() {
		for _, v := range runs {
			v.Free(runMP)
		}
	}()
	executors, ok, err := hashBuild.serializedRuntimeFilterExecutors(proc, spec)
	if err != nil || !ok {
		return nil, nil, 0, false, err
	}
	defer freeRuntimeFilterExecutors(executors)
	rows := 0
	usable := true
	err = hb.uniqueKeys.visit(func(keys []*vector.Vector) error {
		currentTypes, n, valid := materializedRuntimeFilterComponents(spec, keys)
		if !valid || !slices.Equal(currentTypes, componentTypes) {
			usable = false
			return nil
		}
		v, n, valid, err := hashBuild.materializeSerializedRuntimeFilterChunk(proc, spec, componentTypes, n, keys, executors)
		if err != nil {
			return err
		}
		if !valid {
			usable = false
			return nil
		}
		runs = append(runs, v)
		rows += n
		return nil
	})
	if err != nil || !usable || rows == 0 {
		return nil, nil, rows, usable, err
	}
	data, release, err := runtimefilter.MarshalExactFilterRuns(proc.Ctx, runs, proc.Mp(), hb.mapAllocationAccount, mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteRuntimeFilterPayload)
	return data, release, rows, true, err
}

func (hashBuild *HashBuild) handleDirectRuntimeFilterRuns(proc *process.Process, msg *message.RuntimeFilterMessage, spec *plan.RuntimeFilterSpec, slot int, encoding keycodec.ExactRuntimeFilterEncoding) error {
	hb := &hashBuild.ctr.hashmapBuilder
	pass := func() error {
		msg.Typ = message.RuntimeFilter_PASS
		hashBuild.sendRuntimeFilter(*msg, spec, proc)
		return nil
	}
	if hb.GetGroupCount() > uint64(spec.UpperLimit) || hb.uniqueKeys.count() > int(spec.UpperLimit) {
		return pass()
	}
	count := 1 + len(hb.uniqueKeys.rest)
	reservation, err := hb.mapAllocationAccount.ReserveCapacity(uint64(count)*uint64(reflect.TypeFor[*vector.Vector]().Size()), mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteRuntimeFilterScratch)
	if err != nil {
		if hashBuild.fallbackOptionalRuntimeFilter(err, msg, spec, proc) {
			return nil
		}
		return err
	}
	defer reservation.Abort()
	lease, err := reservation.Commit(reservation.UpperBound())
	if err != nil {
		return err
	}
	defer lease.Release()
	keyMP, err := hb.uniqueKeyMP(proc)
	if err != nil {
		return err
	}
	runs := make([]*vector.Vector, 0, count)
	rows := 0
	sortInEncoding := runtimefilter.ExactFilterDataSorter(*hb.uniqueKeys.first.vecs[slot].GetType()) != nil
	err = hb.uniqueKeys.visit(func(vecs []*vector.Vector) error {
		if err := checkHashBuildCanceled(proc); err != nil {
			return err
		}
		if slot >= len(vecs) || vecs[slot] == nil {
			return process.ErrExecutionResourceInvalid
		}
		v := vecs[slot]
		if encoding == keycodec.ExactRuntimeFilterFloatZeroClosed {
			if err := runtimefilter.CloseFloatSignedZero(v, keyMP); err != nil {
				return err
			}
		}
		v.GetNulls().Reset()
		if !sortInEncoding {
			if err := v.InplaceSort(keyMP); err != nil {
				return err
			}
		}
		runs = append(runs, v)
		rows += v.Length()
		return nil
	})
	if err != nil {
		if hashBuild.fallbackOptionalRuntimeFilter(err, msg, spec, proc) {
			return nil
		}
		return err
	}
	if rows > int(spec.UpperLimit) {
		return pass()
	}
	data, release, err := runtimefilter.MarshalExactFilterRuns(proc.Ctx, runs, proc.Mp(), hb.mapAllocationAccount, mpool.AllocationOwnerHashBuild, HashBuildAllocationSiteRuntimeFilterPayload)
	if err != nil {
		if hashBuild.fallbackOptionalRuntimeFilter(err, msg, spec, proc) {
			return nil
		}
		return err
	}
	msg.Typ = message.RuntimeFilter_IN
	msg.Card = int32(rows)
	msg.Data = data
	msg.SetMemoryRelease(release)
	hashBuild.sendRuntimeFilter(*msg, spec, proc)
	hashBuild.ctr.runtimeFilterIn = true
	return nil
}

// membershipKeyColumn returns the retained build-batch column of the membership key
// when the filter is built from the build batches, else -1: the key is the plain column
// of the only join condition of a non-dedup build, an integer, or another type whose
// membership may be a bloom filter (approximateProbe).
func (hashBuild *HashBuild) membershipKeyColumn() int {
	spec := hashBuild.RuntimeFilterSpec
	if spec == nil || !spec.UseMembershipFilter || hashBuild.IsDedup || len(hashBuild.Conditions) != 1 || hashBuild.Conditions[0] == nil {
		return -1
	}
	col := hashBuild.Conditions[0].GetCol()
	if col == nil || col.ColPos < 0 ||
		!docfilter.SupportsBitset(types.T(hashBuild.Conditions[0].Typ.Id).ToType()) && !hashBuild.approximateProbe() {
		return -1
	}
	return int(col.ColPos)
}

// approximateProbe reports whether the join's consumer re-checks every row, so a bloom
// filter of a key that is neither an integer nor a float may replace the hash map.
func (hashBuild *HashBuild) approximateProbe() bool {
	spec := hashBuild.RuntimeFilterSpec
	return spec != nil && spec.ApproximateProbeKeys > 0 && len(hashBuild.Conditions) == 1 &&
		hashBuild.Conditions[0] != nil && !types.T(hashBuild.Conditions[0].Typ.Id).IsFloat()
}

// membershipRequired reports whether the membership must be built: a required filter, or
// a bloom filter that replaces the hash map of a key-only probe, whose batches the build
// does not keep.
func (hashBuild *HashBuild) membershipRequired() bool {
	return hashBuild.RuntimeFilterSpec.MustApply || hashBuild.MembershipProbe && hashBuild.approximateProbe()
}

// membershipBuild is the membership runtime filter of a key column: the keys
// of every input batch, collected by the hash build or by the collectors of its group;
// then the message type, and for MEMBERSHIP the filter and its key count, or the build
// error.
type membershipBuild struct {
	collecting bool
	keys       *membershipcollect.KeyCollector
	built      bool
	typ        int32
	filter     docfilter.MembershipFilter
	card       uint64
	err        error
}

func (m *membershipBuild) freeKeys() {
	m.keys.Free()
	m.keys = nil
}

func (m *membershipBuild) release() {
	m.freeKeys()
	if m.filter != nil {
		m.filter.Free()
	}
	*m = membershipBuild{}
}

// ConsumesMembershipBatches reports whether the build keeps no input batch: its
// membership replaces the hash map of a key-only probe and must be built, so the
// collectors before it may keep their batches.
func (hashBuild *HashBuild) ConsumesMembershipBatches() bool {
	return hashBuild.MembershipProbe && hashBuild.RuntimeFilterSpec != nil &&
		hashBuild.membershipRequired() && hashBuild.membershipFromKeys() && hashBuild.LocalDomain == nil
}

// CollectsMembershipKeys reports whether the build collects the keys of its membership,
// so collectors installed before it are taken (membershipFromKeys).
func (hashBuild *HashBuild) CollectsMembershipKeys() bool {
	return hashBuild.membershipFromKeys()
}

// membershipFromKeys reports whether the build publishes a membership of its key column
// collected from its batches.
func (hashBuild *HashBuild) membershipFromKeys() bool {
	return hashBuild.membershipKeyColumn() >= 0 && !hashBuild.IsShuffle &&
		(hashBuild.JoinDiagnostic == nil || hashBuild.RuntimeFilterSpec.MustApply)
}

// startMembershipKeys starts collecting the keys of the membership, unless the
// collectors of its group collect them.
func (hashBuild *HashBuild) startMembershipKeys(proc *process.Process) error {
	m := &hashBuild.ctr.membership
	m.release()
	if !hashBuild.membershipFromKeys() {
		return nil
	}
	m.collecting = true
	if hashBuild.MembershipGroup != nil {
		return nil
	}
	bloom := membershipcollect.BloomSize{Keys: uint64(max(hashBuild.RuntimeFilterSpec.ApproximateProbeKeys, 0)), Seed: rand.Uint64()}
	keys, err := membershipcollect.NewKeyCollector(types.T(hashBuild.Conditions[0].Typ.Id), bloom,
		docfilter.AdmissionForService(proc.GetService()))
	if err != nil {
		return hashBuild.stopMembershipKeys(err)
	}
	m.keys = keys
	return nil
}

// collectMembershipKeys adds the key column of an input batch. An optional membership
// whose keys cannot be kept publishes PASS; a required one (membershipRequired) fails
// the build.
func (hashBuild *HashBuild) collectMembershipKeys(bat *batch.Batch) error {
	m := &hashBuild.ctr.membership
	if !m.collecting || m.keys == nil {
		return nil
	}
	src := bat.Vecs[hashBuild.membershipKeyColumn()]
	if src.GetType().Oid != types.T(hashBuild.Conditions[0].Typ.Id) {
		return hashBuild.stopMembershipKeys(moerr.NewInternalErrorNoCtx("membership key column type mismatch"))
	}
	if err := m.keys.Add(src); err != nil {
		return hashBuild.stopMembershipKeys(err)
	}
	return nil
}

func (hashBuild *HashBuild) stopMembershipKeys(err error) error {
	if hashBuild.membershipRequired() {
		return err
	}
	m := &hashBuild.ctr.membership
	m.freeKeys()
	m.collecting = false
	return nil
}

// takeGroupKeys merges the keys the collectors of the group published.
func (hashBuild *HashBuild) takeGroupKeys() error {
	m := &hashBuild.ctr.membership
	parts, err := hashBuild.MembershipGroup.Take()
	if err != nil {
		return err
	}
	if len(parts) == 0 {
		return moerr.NewInternalErrorNoCtx("membership group has no collector")
	}
	m.keys = parts[0]
	if err := m.keys.Merge(parts[1:]); err != nil {
		return err
	}
	if hashBuild.MembershipGroup.Consumes() {
		hashBuild.ctr.hashmapBuilder.InputBatchRowCount += int(m.keys.Rows())
	}
	return nil
}

// buildMembershipFromKeys builds the membership filter of the collected keys,
// for handleRuntimeFilter to publish, and frees them. It returns the error that keeps a
// required membership from taking its collected keys.
func (hashBuild *HashBuild) buildMembershipFromKeys(proc *process.Process) error {
	m := &hashBuild.ctr.membership
	if !hashBuild.membershipFromKeys() {
		return nil
	}
	defer m.freeKeys()
	m.built, m.typ = true, message.RuntimeFilter_PASS
	if m.collecting && hashBuild.MembershipGroup != nil {
		if err := hashBuild.takeGroupKeys(); err != nil {
			m.collecting = false
			if hashBuild.membershipRequired() {
				return err
			}
			return nil
		}
	}
	if !m.collecting {
		return nil
	}
	if hashBuild.ctr.hashmapBuilder.InputBatchRowCount == 0 {
		m.typ = message.RuntimeFilter_DROP
		return nil
	}
	filter, card, err := m.keys.Build(proc.Ctx, docfilter.AdmissionForService(proc.GetService()))
	switch {
	case err != nil:
		m.typ, m.err = message.RuntimeFilter_MEMBERSHIP, err
	case card == 0:
		if filter != nil {
			filter.Free()
		}
		m.typ = message.RuntimeFilter_DROP
	case card > math.MaxInt32:
		filter.Free()
		if hashBuild.membershipRequired() {
			m.err = moerr.NewInvalidInputNoCtx("membership runtime filter has too many keys")
		}
	default:
		m.typ, m.filter, m.card = message.RuntimeFilter_MEMBERSHIP, filter, card
	}
	return nil
}

func (ctr *container) releaseJoinMembership() {
	if ctr.joinMembership != nil {
		ctr.joinMembership.Free()
		ctr.joinMembership = nil
	}
}

// membershipOnly reports whether the build keeps only the keys of a required
// membership: its join probes only for key presence, and a required membership that
// cannot be built fails the statement, so no hash map is built from the batches.
func (hashBuild *HashBuild) membershipOnly() bool {
	return hashBuild.MembershipProbe && hashBuild.RuntimeFilterSpec != nil &&
		hashBuild.membershipRequired() && hashBuild.ctr.membership.collecting
}

// emptyMembershipBuild ends a membership-only build without a membership: a build of
// NULL keys only matches no probe key, so the join map is that of an empty build; a
// required membership that failed returns its error.
func (hashBuild *HashBuild) emptyMembershipBuild() error {
	m := &hashBuild.ctr.membership
	if m.typ != message.RuntimeFilter_DROP {
		if m.err != nil {
			return m.err
		}
		return moerr.NewInternalErrorNoCtx("required membership was not built")
	}
	hashBuild.ctr.hashmapBuilder.InputBatchRowCount = 0
	return nil
}

// membershipReplacesHashMap shares the built membership with the join map, so the hash
// map is not built, when the join probes only for key presence: an exact membership, or
// a bloom filter whose false positives the join's consumer removes (approximateProbe).
func (hashBuild *HashBuild) membershipReplacesHashMap() bool {
	m := &hashBuild.ctr.membership
	if !hashBuild.MembershipProbe || !m.built || m.typ != message.RuntimeFilter_MEMBERSHIP ||
		m.err != nil || m.filter == nil || !m.filter.Exact() && !hashBuild.approximateProbe() {
		return false
	}
	hashBuild.ctr.releaseJoinMembership()
	hashBuild.ctr.joinMembership = docfilter.TryShare(m.filter)
	return hashBuild.ctr.joinMembership != nil
}

// handleMembershipRuntimeFilter publishes one membership filter of the build keys:
// an exact set (cbitmap, sorted64 or paged bitmap) for integer keys, a bloom filter for an
// optional filter on other keys. Empty keys publish DROP; spill, composite keys, missing
// key state and an optional filter memory admission refuses publish PASS.
func (hashBuild *HashBuild) handleMembershipRuntimeFilter(proc *process.Process, msg *message.RuntimeFilterMessage, spec *plan.RuntimeFilterSpec) error {
	hb := &hashBuild.ctr.hashmapBuilder
	built := hashBuild.ctr.membership
	hashBuild.ctr.membership = membershipBuild{}
	send := func(typ int32) error {
		if built.filter != nil {
			built.filter.Free()
		}
		msg.Typ = typ
		hashBuild.sendRuntimeFilter(*msg, spec, proc)
		return nil
	}
	if spec.Expr != nil && spec.Expr.GetF() != nil {
		return send(message.RuntimeFilter_PASS)
	}
	if hb.InputBatchRowCount == 0 {
		return send(message.RuntimeFilter_DROP)
	}
	var (
		filter docfilter.MembershipFilter
		card   uint64
		oid    types.T
		err    error
	)
	if hashBuild.membershipFromKeys() {
		if !built.built {
			return send(message.RuntimeFilter_PASS)
		}
		if built.err == nil && built.typ != message.RuntimeFilter_MEMBERSHIP {
			return send(built.typ)
		}
		filter, card, err = built.filter, built.card, built.err
		built.filter = nil
		oid = types.T(hashBuild.Conditions[0].Typ.Id)
	} else {
		if len(hb.uniqueKeys.first.vecs) == 0 || hb.uniqueKeys.first.vecs[0] == nil {
			return send(message.RuntimeFilter_PASS)
		}
		if hb.uniqueKeys.first.vecs[0].Length() == 0 {
			return send(message.RuntimeFilter_DROP)
		}
		oid = hb.uniqueKeys.first.vecs[0].GetType().Oid
		card = uint64(hb.uniqueKeys.count())
		filter, err = hashBuild.membershipFromUniqueKeys(proc, spec, docfilter.AdmissionForService(proc.GetService()))
	}
	if err != nil {
		var admissionErr *docfilter.MemoryAdmissionError
		if !spec.MustApply && errors.As(err, &admissionErr) {
			return send(message.RuntimeFilter_PASS)
		}
		if hashBuild.fallbackOptionalRuntimeFilter(err, msg, spec, proc) {
			return nil
		}
		return err
	}
	msg.Card = int32(card)
	msg.Filter = filter
	msg.KeyType = oid
	msg.SetMemoryRelease(filter.Free)
	return send(message.RuntimeFilter_MEMBERSHIP)
}

// membershipFromUniqueKeys builds the membership filter of the collected unique keys.
func (hashBuild *HashBuild) membershipFromUniqueKeys(proc *process.Process, spec *plan.RuntimeFilterSpec, admission docfilter.MemoryAdmission) (docfilter.MembershipFilter, error) {
	hb := &hashBuild.ctr.hashmapBuilder
	if src := planfunction.SerialFloatColumn(hashBuild.Conditions[0]); src != nil {
		return hashBuild.serialFloatMembership(proc, types.T(src.Typ.Id), admission)
	}
	typ := *hb.uniqueKeys.first.vecs[0].GetType()
	keys, err := hb.marshalMembershipKeys(proc)
	if err != nil {
		return nil, err
	}
	defer keys.Release()
	switch {
	case docfilter.SupportsBitset(typ):
		return docfilter.NewForCKeys(proc.Ctx, keys, admission)
	case spec.MustApply:
		return nil, moerr.NewNotSupportedNoCtxf("exact membership filter on %s keys", typ.String())
	default:
		zeros, err := floatZeros(typ, proc.Mp())
		if err != nil {
			return nil, err
		}
		defer zeros.Free(proc.Mp())
		return docfilter.NewBloom(func(fn func(*vector.Vector) error) error {
			if err := keys.Visit(proc.Ctx, fn); err != nil {
				return err
			}
			if zeros.Length() > 0 {
				return fn(zeros)
			}
			return nil
		}, keys.Rows()+uint64(zeros.Length()), uint64(max(spec.ApproximateProbeKeys, 0)), admission)
	}
}

// serialFloatMembership builds the exact membership of the SERIAL(FLOAT) or SERIAL(DOUBLE)
// unique keys from their IEEE bits as uint32 or uint64 keys. A probe of the FLOAT or DOUBLE
// column tests the same bits.
func (hashBuild *HashBuild) serialFloatMembership(proc *process.Process, oid types.T, admission docfilter.MemoryAdmission) (docfilter.MembershipFilter, error) {
	hb := &hashBuild.ctr.hashmapBuilder
	bitsType := types.T_uint64.ToType()
	if oid == types.T_float32 {
		bitsType = types.T_uint32.ToType()
	}
	bits := vector.NewVec(bitsType, proc.Mp())
	defer bits.Free(proc.Mp())
	if err := bits.PreExtend(hb.uniqueKeys.count(), proc.Mp()); err != nil {
		return nil, err
	}
	if err := hb.uniqueKeys.visit(func(vecs []*vector.Vector) error {
		v := vecs[0]
		for i := 0; i < v.Length(); i++ {
			if v.IsNull(uint64(i)) {
				continue
			}
			key := v.GetBytesAt(i)
			var err error
			if oid == types.T_float32 {
				b, ok := types.UnpackSingleFloat32Bits(key)
				if !ok {
					return moerr.NewInvalidInputNoCtx("membership key is not a serialized FLOAT")
				}
				err = vector.AppendFixed(bits, b, false, proc.Mp())
			} else {
				b, ok := types.UnpackSingleFloat64Bits(key)
				if !ok {
					return moerr.NewInvalidInputNoCtx("membership key is not a serialized DOUBLE")
				}
				err = vector.AppendFixed(bits, b, false, proc.Mp())
			}
			if err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return docfilter.NewForCVectors(proc.Ctx, []*vector.Vector{bits}, uint64(bits.Length()), admission)
}

// floatZeros returns +0 and -0 of a float key type (float32, float64, bf16, float16, float8,
// float4), and an empty vector for another type. The hash map keeps one of the two, which equal each other but differ in
// bytes, so a bloom filter of float keys holds both.
func floatZeros(typ types.Type, mp *mpool.MPool) (*vector.Vector, error) {
	v := vector.NewVec(typ, mp)
	var err error
	switch typ.Oid {
	case types.T_float32:
		err = vector.AppendFixedList(v, []float32{0, float32(math.Copysign(0, -1))}, nil, mp)
	case types.T_float64:
		err = vector.AppendFixedList(v, []float64{0, math.Copysign(0, -1)}, nil, mp)
	case types.T_bf16:
		err = vector.AppendFixedList(v, []types.BF16{0, 0x8000}, nil, mp)
	case types.T_float16:
		err = vector.AppendFixedList(v, []types.Float16{0, 0x8000}, nil, mp)
	case types.T_float8:
		err = vector.AppendFixedList(v, []types.Float8{0, 0x80}, nil, mp)
	case types.T_float4:
		err = vector.AppendFixedList(v, []types.Float4{0, 0x08}, nil, mp)
	}
	if err != nil {
		v.Free(mp)
		return nil, err
	}
	return v, nil
}
