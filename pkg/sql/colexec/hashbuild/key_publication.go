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
	"reflect"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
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
// when the integer filter is built from the build batches, else -1: the key is the
// plain integer column of the only join condition of a non-dedup build.
func (hashBuild *HashBuild) membershipKeyColumn() int {
	spec := hashBuild.RuntimeFilterSpec
	if spec == nil || !spec.UseMembershipFilter || hashBuild.IsDedup || len(hashBuild.Conditions) != 1 || hashBuild.Conditions[0] == nil {
		return -1
	}
	col := hashBuild.Conditions[0].GetCol()
	if col == nil || col.ColPos < 0 || !docfilter.SupportsBitset(types.T(hashBuild.Conditions[0].Typ.Id).ToType()) {
		return -1
	}
	return int(col.ColPos)
}

// membershipKeyVectors returns column col of every retained build batch.
func (hb *HashmapBuilder) membershipKeyVectors(col int, oid types.T) ([]*vector.Vector, bool) {
	if hb.DelRows != nil || (hb.IntHashMap == nil && hb.StrHashMap == nil) || len(hb.Batches.Buf) == 0 {
		return nil, false
	}
	vecs := make([]*vector.Vector, 0, len(hb.Batches.Buf))
	for _, bat := range hb.Batches.Buf {
		if bat == nil || col >= len(bat.Vecs) || bat.Vecs[col] == nil || bat.Vecs[col].GetType().Oid != oid {
			return nil, false
		}
		vecs = append(vecs, bat.Vecs[col])
	}
	return vecs, true
}

// membershipBuild is the membership runtime filter built from the build batches
// before build releases them: the message type, and for UNIQUEJOINKEYS the filter
// and its key count, or the build error.
type membershipBuild struct {
	built  bool
	typ    int32
	filter docfilter.MembershipFilter
	card   uint64
	err    error
}

func (m *membershipBuild) release() {
	if m.filter != nil {
		m.filter.Free()
	}
	*m = membershipBuild{}
}

// buildMembershipFromBatches builds the integer membership filter of the build key
// column from the retained build batches, for handleRuntimeFilter to publish.
func (hashBuild *HashBuild) buildMembershipFromBatches(proc *process.Process) {
	m := &hashBuild.ctr.membership
	m.release()
	spec := hashBuild.RuntimeFilterSpec
	col := hashBuild.membershipKeyColumn()
	if col < 0 || hashBuild.IsShuffle || (hashBuild.JoinDiagnostic != nil && !spec.MustApply) {
		return
	}
	hb := &hashBuild.ctr.hashmapBuilder
	m.built, m.typ = true, message.RuntimeFilter_PASS
	if hb.InputBatchRowCount == 0 {
		m.typ = message.RuntimeFilter_DROP
		return
	}
	vecs, ok := hb.membershipKeyVectors(col, types.T(hashBuild.Conditions[0].Typ.Id))
	if !ok {
		return
	}
	card := hb.GetGroupCount()
	switch {
	case card == 0:
		m.typ = message.RuntimeFilter_DROP
		return
	case card > math.MaxInt32 && spec.MustApply:
		m.err = moerr.NewInvalidInputNoCtx("membership runtime filter has too many keys")
		return
	case card > math.MaxInt32:
		return
	}
	admission := docfilter.AdmissionForService(proc.GetService())
	filter, err := docfilter.NewForCVectors(proc.Ctx, vecs, card, admission)
	if useMembershipBloom(err, spec) {
		filter, err = docfilter.NewBloom(func(fn func(*vector.Vector) error) error {
			for _, v := range vecs {
				if err := fn(v); err != nil {
					return err
				}
			}
			return nil
		}, card, admission)
	}
	m.typ, m.filter, m.card, m.err = message.RuntimeFilter_UNIQUEJOINKEYS, filter, card, err
}

// handleMembershipRuntimeFilter publishes one membership filter of the build keys:
// an exact set (cbitmap, CRoaring or sorted64 for integer keys, the key array
// otherwise), or a bloom filter only when the filter is optional and memory admission
// refuses the exact set. Empty keys publish DROP; spill, composite keys and missing
// key state publish PASS.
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
	if hashBuild.membershipKeyColumn() >= 0 {
		if !built.built {
			return send(message.RuntimeFilter_PASS)
		}
		if built.err == nil && built.typ != message.RuntimeFilter_UNIQUEJOINKEYS {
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
	return send(message.RuntimeFilter_UNIQUEJOINKEYS)
}

// membershipFromUniqueKeys builds the membership filter of the collected unique keys.
func (hashBuild *HashBuild) membershipFromUniqueKeys(proc *process.Process, spec *plan.RuntimeFilterSpec, admission docfilter.MemoryAdmission) (docfilter.MembershipFilter, error) {
	hb := &hashBuild.ctr.hashmapBuilder
	typ := *hb.uniqueKeys.first.vecs[0].GetType()
	keys, err := hb.marshalMembershipKeys(proc)
	if err != nil {
		return nil, err
	}
	defer keys.Release()
	bloom := func() (docfilter.MembershipFilter, error) {
		return docfilter.NewBloom(func(fn func(*vector.Vector) error) error {
			return keys.Visit(proc.Ctx, fn)
		}, keys.Rows(), admission)
	}
	var filter docfilter.MembershipFilter
	switch {
	case docfilter.SupportsBitset(typ):
		filter, err = docfilter.NewForCKeys(proc.Ctx, keys, admission)
	case docfilter.ExactKeysSupported(typ):
		filter, err = docfilter.NewExactKeys(proc.Ctx, keys, typ, admission)
	case spec.MustApply:
		return nil, moerr.NewNotSupportedNoCtxf("exact membership filter on %s keys", typ.String())
	default:
		return bloom()
	}
	if useMembershipBloom(err, spec) {
		return bloom()
	}
	return filter, err
}

// useMembershipBloom reports whether an optional filter falls back to a bloom filter
// after memory admission refused its exact set.
func useMembershipBloom(err error, spec *plan.RuntimeFilterSpec) bool {
	var admissionErr *docfilter.MemoryAdmissionError
	return err != nil && !spec.MustApply && errors.As(err, &admissionErr)
}
