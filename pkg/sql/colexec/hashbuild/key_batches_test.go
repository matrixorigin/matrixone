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
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec/membershipcollect"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestHashBuildPublishesCompleteChunkedMembership(t *testing.T) {
	typ := types.T_int64.ToType()
	tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
	defer func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}()
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 177, Expr: newExpr(0, typ), UseMembershipFilter: true, MustApply: true}
	require.NoError(t, tc.arg.Prepare(tc.proc))
	builder := &tc.arg.ctr.hashmapBuilder
	func() {
		input := batch.NewWithSize(1)
		input.Vecs[0] = vector.NewVec(typ, tc.proc.Mp())
		defer input.Clean(tc.proc.Mp())
		for row := 0; row < 8193; row++ {
			require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(row), false, tc.proc.Mp()))
		}
		input.SetRowCount(8193)
		require.NoError(t, builder.CopyBuildBatch(input, tc.proc))
		builder.InputBatchRowCount = 8193
		require.NoError(t, collectMembership(tc.arg, tc.proc, input))
	}()
	require.NoError(t, builder.BuildHashmap(true, false, true, tc.proc))
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	receiver := message.NewMessageReceiver([]int32{177}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
	messages, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	msg := messages[0].(message.RuntimeFilterMessage)
	require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, msg.Typ)
	require.EqualValues(t, 8193, msg.Card)
	require.Equal(t, types.T_int64, msg.KeyType)
	require.Empty(t, msg.Data, "membership has one authoritative representation")
	require.Zero(t, builder.uniqueKeys.count())
	require.IsType(t, &docfilter.CbitmapFilter{}, msg.Filter)
	filter := docfilter.TryShare(msg.Filter)
	require.NotNil(t, filter)
	defer filter.Free()
	tc.proc.GetMessageBoard().Reset()
	require.True(t, filter.Test(types.EncodeFixed(int64(8192))))
	require.False(t, filter.Test(types.EncodeFixed(int64(8193))))
}

type countingMembershipAdmission struct {
	refuse   bool
	acquired int64
	released int64
	releases int
}

func (a *countingMembershipAdmission) Acquire(bytes int64) (int64, bool) {
	if a.refuse {
		return 0, false
	}
	a.acquired += bytes
	return a.acquired, true
}

func (a *countingMembershipAdmission) Release(bytes int64) int64 {
	a.released += bytes
	a.releases++
	return a.acquired - a.released
}

// buildMembershipFilter builds a hash map over vec and publishes the membership
// runtime filter of spec; it returns the message.
func buildMembershipFilter(t *testing.T, typ types.Type, vec func(*mpool.MPool) *vector.Vector, spec *plan.RuntimeFilterSpec, admission docfilter.MemoryAdmission, buildErr bool) (buildTestCase, message.RuntimeFilterMessage) {
	t.Helper()
	return buildMembershipFilterOn(t, typ, newExpr(0, typ), vec, spec, admission, buildErr)
}

// buildMembershipFilterOn is buildMembershipFilter with the build condition cond over the
// input column of type typ.
func buildMembershipFilterOn(t *testing.T, typ types.Type, cond *plan.Expr, vec func(*mpool.MPool) *vector.Vector, spec *plan.RuntimeFilterSpec, admission docfilter.MemoryAdmission, buildErr bool) (buildTestCase, message.RuntimeFilterMessage) {
	t.Helper()
	tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{cond})
	rt := moruntime.ServiceRuntime(tc.proc.GetService())
	saved, exists := rt.GetGlobalVariables(moruntime.CNMemoryThrottler)
	if admission != nil {
		rt.SetGlobalVariables(moruntime.CNMemoryThrottler, admission)
	}
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.CNMemoryThrottler, saved)
		} else if admission != nil {
			rt.CompareAndDeleteGlobalVariables(moruntime.CNMemoryThrottler, admission)
		}
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	})
	spec.Expr = newExpr(0, types.T(cond.Typ.Id).ToType())
	spec.UseMembershipFilter = true
	tc.arg.RuntimeFilterSpec = spec
	require.NoError(t, tc.arg.Prepare(tc.proc))
	builder := &tc.arg.ctr.hashmapBuilder
	input := batch.NewWithSize(1)
	input.Vecs[0] = vec(tc.proc.Mp())
	input.SetRowCount(input.Vecs[0].Length())
	require.NoError(t, builder.CopyBuildBatch(input, tc.proc))
	builder.InputBatchRowCount = input.RowCount()
	collectErr := collectMembership(tc.arg, tc.proc, input)
	input.Clean(tc.proc.Mp())
	if collectErr != nil {
		require.True(t, buildErr, "collect: %v", collectErr)
		return tc, message.RuntimeFilterMessage{}
	}
	require.NoError(t, builder.BuildHashmap(false, false, tc.arg.membershipKeyColumn() < 0, tc.proc))
	// A build without NeedBatches releases its batches before publication.
	builder.cleanBatches(tc.proc)
	err := tc.arg.handleRuntimeFilter(tc.proc)
	if buildErr {
		require.Error(t, err)
	} else {
		require.NoError(t, err)
	}
	receiver := message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
	messages, _, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	if buildErr {
		require.Empty(t, messages)
		return tc, message.RuntimeFilterMessage{}
	}
	require.Len(t, messages, 1)
	return tc, messages[0].(message.RuntimeFilterMessage)
}

// collectMembership runs the membership collection of build over input batches.
func collectMembership(arg *HashBuild, proc *process.Process, inputs ...*batch.Batch) error {
	if err := arg.startMembershipKeys(proc); err != nil {
		return err
	}
	for _, bat := range inputs {
		if err := arg.collectMembershipKeys(bat); err != nil {
			return err
		}
	}
	return arg.buildMembershipFromKeys(proc)
}

func int64Keys(values ...int64) func(*mpool.MPool) *vector.Vector {
	return func(mp *mpool.MPool) *vector.Vector {
		return testutil.MakeInt64Vector(values, nil, mp)
	}
}

func varcharKeys(values ...string) func(*mpool.MPool) *vector.Vector {
	return func(mp *mpool.MPool) *vector.Vector {
		return testutil.MakeVarcharVector(values, nil, mp)
	}
}

func TestHashBuildMembershipChoosesExactIntegerSet(t *testing.T) {
	spread := make([]int64, 1000)
	for i := range spread {
		spread[i] = int64(i) * 131
	}
	sparse := make([]int64, 200)
	for i := range sparse {
		sparse[i] = int64(i) << 20
	}
	dense := make([]int64, 100)
	for i := range dense {
		dense[i] = int64(i%50) + 1000
	}
	for _, test := range []struct {
		name string
		keys []int64
		card int32
		want docfilter.MembershipFilter
	}{
		{name: "dense with duplicates", keys: dense, card: 50, want: &docfilter.CbitmapFilter{}},
		{name: "few wide-range keys", keys: []int64{1, 1 << 40, 1 << 50}, card: 3, want: &docfilter.CPagedBitmapFilter{}},
		{name: "clustered keys", keys: spread, card: 1000, want: &docfilter.CPagedBitmapFilter{}},
		{name: "lone keys", keys: sparse, card: 200, want: &docfilter.CPagedBitmapFilter{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			admission := &countingMembershipAdmission{}
			_, msg := buildMembershipFilter(t, types.T_int64.ToType(), int64Keys(test.keys...), &plan.RuntimeFilterSpec{Tag: 180, MustApply: true}, admission, false)
			require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, msg.Typ)
			require.Equal(t, test.card, msg.Card)
			require.IsType(t, test.want, msg.Filter)
			require.True(t, msg.Filter.Exact())
			_, err := docfilter.CExactMembershipOf(msg.Filter)
			require.NoError(t, err)
			for _, key := range test.keys {
				require.True(t, msg.Filter.Test(types.EncodeFixed(key)))
			}
			require.False(t, msg.Filter.Test(types.EncodeFixed(int64(7))))
			require.Positive(t, admission.acquired)
			published := admission.releases

			consumer := docfilter.TryShare(msg.Filter)
			require.NotNil(t, consumer)
			msg.Destroy()
			require.Equal(t, published, admission.releases, "a consumer share keeps the admission")
			consumer.Free()
			require.Equal(t, published+1, admission.releases)
			require.Equal(t, admission.acquired, admission.released)
			require.Nil(t, docfilter.TryShare(msg.Filter))
			msg.Destroy()
			require.Equal(t, published+1, admission.releases)
		})
	}
}

func TestHashBuildMembershipVarcharKeysAreBloom(t *testing.T) {
	admission := &countingMembershipAdmission{}
	_, msg := buildMembershipFilter(t, types.T_varchar.ToType(), varcharKeys("a", "b", "a", "c"), &plan.RuntimeFilterSpec{Tag: 181}, admission, false)
	require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, msg.Typ)
	require.EqualValues(t, 3, msg.Card)
	require.Equal(t, types.T_varchar, msg.KeyType)
	require.False(t, msg.Filter.Exact())
	for _, key := range []string{"a", "b", "c"} {
		require.True(t, msg.Filter.Test([]byte(key)))
	}
	msg.Destroy()
	require.Equal(t, admission.acquired, admission.released)

	_, msg = buildMembershipFilter(t, types.T_varchar.ToType(), varcharKeys("a"), &plan.RuntimeFilterSpec{Tag: 185, MustApply: true}, nil, true)
	require.Nil(t, msg.Filter, "a required membership is integer only")
}

// With ApproximateProbeKeys, the varchar keys are collected from the batches into a
// bloom filter that replaces the hash map of a key-only probe; without it, the bloom
// filter is built from the hash map's unique keys and the hash map stays.
func TestHashBuildMembershipApproximateProbe(t *testing.T) {
	keys := varcharKeys("a", "b", "a", "c")
	for _, tc := range []struct {
		name        string
		approximate int64
		probe       bool
		fromKeys    bool
		card        int32
		replacesMap bool
	}{
		{"key-only probe", 10, true, true, 4, true},
		{"other join", 10, false, true, 4, false},
		{"no mark", 0, true, false, 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admission := &countingMembershipAdmission{}
			spec := &plan.RuntimeFilterSpec{Tag: 193, ApproximateProbeKeys: tc.approximate}
			bt, msg := buildMembershipFilter(t, types.T_varchar.ToType(), keys, spec, admission, false)
			require.Equal(t, tc.fromKeys, bt.arg.membershipFromKeys())
			require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, msg.Typ)
			require.EqualValues(t, tc.card, msg.Card, "a bloom filter from the batches counts duplicates")
			require.False(t, msg.Filter.Exact())
			for _, key := range []string{"a", "b", "c"} {
				require.True(t, msg.Filter.Test([]byte(key)))
			}
			// the same filter, kept for the join, replaces the hash map only under the mark
			bt.arg.MembershipProbe = tc.probe
			m := &bt.arg.ctr.membership
			*m = membershipBuild{built: true, typ: message.RuntimeFilter_MEMBERSHIP, filter: docfilter.TryShare(msg.Filter)}
			require.Equal(t, tc.replacesMap, bt.arg.membershipReplacesHashMap())
			require.Equal(t, tc.replacesMap, bt.arg.ctr.joinMembership != nil)
			bt.arg.ctr.releaseJoinMembership()
			m.release()
			msg.Destroy()
			require.Equal(t, admission.acquired, admission.released)
		})
	}

	// a bloom filter that replaces the hash map must be built: a refused reservation fails
	_, msg := buildMembershipFilterOn(t, types.T_varchar.ToType(), newExpr(0, types.T_varchar.ToType()), keys,
		&plan.RuntimeFilterSpec{Tag: 194, ApproximateProbeKeys: 10}, &refuseFirstAdmission{}, false)
	require.EqualValues(t, message.RuntimeFilter_PASS, msg.Typ, "an optional bloom filter of another join publishes PASS")
}

// A bloom filter built from the hash map's unique keys is sized for BloomProbeRows.
func TestHashBuildMembershipBloomSizedForProbeRows(t *testing.T) {
	keys := make([]string, 11)
	for i := range keys {
		keys[i] = fmt.Sprintf("member-%d", i)
	}
	falsePositives := func(spec *plan.RuntimeFilterSpec) int {
		admission := &countingMembershipAdmission{}
		_, msg := buildMembershipFilter(t, types.T_varchar.ToType(), varcharKeys(keys...), spec, admission, false)
		defer func() {
			msg.Destroy()
			require.Equal(t, admission.acquired, admission.released)
		}()
		require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, msg.Typ)
		n := 0
		for i := 0; i < 200_000; i++ {
			if msg.Filter.Test([]byte(fmt.Sprintf("other-%d", i))) {
				n++
			}
		}
		return n
	}
	require.Greater(t, falsePositives(&plan.RuntimeFilterSpec{Tag: 196}), 20, "control: unsized")
	require.Zero(t, falsePositives(&plan.RuntimeFilterSpec{Tag: 197, BloomProbeRows: 1_000_000}))
}

// The collectors of a group merge their bloom filters of varchar keys.
func TestHashBuildMembershipBloomFromCollectorGroup(t *testing.T) {
	typ := types.T_varchar.ToType()
	tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
	defer func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
	}()
	group := membershipcollect.NewGroup(100, true)
	tc.arg.MembershipGroup = group
	tc.arg.MembershipProbe = true
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 195, Expr: newExpr(0, typ), UseMembershipFilter: true, ApproximateProbeKeys: 100}
	require.NoError(t, tc.arg.Prepare(tc.proc))
	require.True(t, tc.arg.membershipRequired())
	publish := func(keys ...string) {
		c, err := membershipcollect.NewKeyCollector(types.T_varchar, group.Bloom(), nil)
		require.NoError(t, err)
		v := testutil.MakeVarcharVector(keys, nil, tc.proc.Mp())
		defer v.Free(tc.proc.Mp())
		require.NoError(t, c.Add(v))
		group.Publish(c, nil)
	}
	group.Register()
	group.Register()
	publish("x1", "x2")
	publish("x3")
	require.NoError(t, tc.arg.startMembershipKeys(tc.proc))
	require.True(t, tc.arg.ConsumesMembershipBatches())
	require.NoError(t, tc.arg.buildMembershipFromKeys(tc.proc))
	require.Equal(t, 3, tc.arg.ctr.hashmapBuilder.InputBatchRowCount, "the rows the collectors kept")
	m := &tc.arg.ctr.membership
	require.NoError(t, m.err)
	require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, m.typ)
	require.EqualValues(t, 3, m.card)
	for _, k := range []string{"x1", "x2", "x3"} {
		require.True(t, m.filter.Test([]byte(k)))
	}
	require.True(t, tc.arg.membershipReplacesHashMap())
}

func TestHashBuildMembershipIntegerKeysNeverBloom(t *testing.T) {
	typ, keys := types.T_int64.ToType(), int64Keys(1, 2, 3)
	admission := &refuseFirstAdmission{}
	_, msg := buildMembershipFilter(t, typ, keys, &plan.RuntimeFilterSpec{Tag: 182}, admission, false)
	require.EqualValues(t, message.RuntimeFilter_PASS, msg.Typ, "an optional refused set publishes PASS, not bloom")
	require.Nil(t, msg.Filter)
	require.Equal(t, 1, admission.calls)

	_, msg = buildMembershipFilter(t, typ, keys, &plan.RuntimeFilterSpec{Tag: 184, MustApply: true}, &refuseFirstAdmission{}, true)
	require.Nil(t, msg.Filter)
}

// refuseFirstAdmission refuses only its first reservation.
type refuseFirstAdmission struct {
	calls int
}

func (a *refuseFirstAdmission) Acquire(bytes int64) (int64, bool) {
	a.calls++
	return bytes, a.calls > 1
}

func (a *refuseFirstAdmission) Release(int64) int64 { return 0 }

func TestHashBuildMembershipDropAndPass(t *testing.T) {
	nulls := func(mp *mpool.MPool) *vector.Vector {
		return vector.NewConstNull(types.T_int64.ToType(), 4, mp)
	}
	_, msg := buildMembershipFilter(t, types.T_int64.ToType(), nulls, &plan.RuntimeFilterSpec{Tag: 185, MustApply: true}, nil, false)
	require.EqualValues(t, message.RuntimeFilter_DROP, msg.Typ)

	typ := types.T_int64.ToType()
	tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
	defer func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
	}()
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 186, Expr: newExpr(0, typ), UseMembershipFilter: true}
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	tc.arg.ctr.runtimeFilterDone = false
	tc.arg.ctr.hashmapBuilder.InputBatchRowCount = 1
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 187, Expr: newExpr(0, typ), UseMembershipFilter: true}
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc), "no hash map is missing key state")
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 188, Expr: &plan.Expr{Typ: newExpr(0, typ).Typ, Expr: &plan.Expr_F{F: &plan.Function{}}}, UseMembershipFilter: true}
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	for tag, want := range map[int32]int32{186: message.RuntimeFilter_DROP, 187: message.RuntimeFilter_PASS, 188: message.RuntimeFilter_PASS} {
		receiver := message.NewMessageReceiver([]int32{tag}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
		messages, _, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
		require.NoError(t, err)
		require.Len(t, messages, 1)
		require.Equal(t, want, messages[0].(message.RuntimeFilterMessage).Typ, "tag %d", tag)
	}
}

func TestHashBuildAllNullKeysPublishesDrop(t *testing.T) {
	typ := types.T_int64.ToType()
	tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
	defer func() {
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}()
	tc.arg.RuntimeFilterSpec = rawRuntimeFilterSpec(178, 100, typ)
	require.NoError(t, tc.arg.Prepare(tc.proc))
	builder := &tc.arg.ctr.hashmapBuilder
	func() {
		input := batch.NewWithSize(1)
		input.Vecs[0] = vector.NewConstNull(typ, 17, tc.proc.Mp())
		defer input.Clean(tc.proc.Mp())
		input.SetRowCount(17)
		require.NoError(t, builder.CopyBuildBatch(input, tc.proc))
	}()
	builder.InputBatchRowCount = 17
	require.NoError(t, builder.BuildHashmap(false, false, true, tc.proc))
	require.NoError(t, tc.arg.handleRuntimeFilter(tc.proc))
	receiver := message.NewMessageReceiver([]int32{178}, message.AddrBroadCastOnCurrentCN(), tc.proc.GetMessageBoard())
	messages, done, err := receiver.ReceiveMessage(false, tc.proc.Ctx)
	require.NoError(t, err)
	require.False(t, done)
	require.Len(t, messages, 1)
	require.EqualValues(t, message.RuntimeFilter_DROP, messages[0].(message.RuntimeFilterMessage).Typ)
}

func TestHashmapUniqueKeyChunking(t *testing.T) {
	for _, pk := range []bool{false, true} {
		for _, rows := range []int{0, 1, 8191, 8192, 8193, 16385} {
			t.Run(fmt.Sprintf("pk=%v/rows=%d", pk, rows), func(t *testing.T) {
				proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
				defer proc.Free()
				hb := newTestHashmapBuilder(t)
				defer hb.Free(proc)
				typ := types.T_int32.ToType()
				require.NoError(t, hb.Prepare([]*plan.Expr{newExpr(0, typ), newExpr(1, typ), newExpr(2, typ)}, -1, -1, nil, proc))
				hb.uniqueKeySlots = []bool{true, false, true}
				distinct := rows
				if !pk && rows > 1 {
					distinct = (rows + 1) / 2
				}
				func() {
					input := batch.NewWithSize(3)
					defer input.Clean(proc.Mp())
					for col := range input.Vecs {
						input.Vecs[col] = vector.NewVec(typ, proc.Mp())
					}
					for row := 0; row < rows; row++ {
						key := int32(row % distinct)
						require.NoError(t, vector.AppendFixed(input.Vecs[0], key, false, proc.Mp()))
						require.NoError(t, vector.AppendFixed(input.Vecs[1], int32(0), false, proc.Mp()))
						require.NoError(t, vector.AppendFixed(input.Vecs[2], -key, false, proc.Mp()))
					}
					input.SetRowCount(rows)
					require.NoError(t, hb.CopyBuildBatch(input, proc))
				}()
				hb.InputBatchRowCount = rows
				require.NoError(t, hb.BuildHashmap(pk, false, true, proc))
				require.EqualValues(t, distinct, hb.GetGroupCount())
				require.Equal(t, distinct, hb.uniqueKeys.count())
				next := int32(0)
				require.NoError(t, hb.uniqueKeys.visit(func(vecs []*vector.Vector) error {
					require.Nil(t, vecs[1])
					require.LessOrEqual(t, vecs[0].Length(), 8192)
					for row, key := range vector.MustFixedColNoTypeCheck[int32](vecs[0]) {
						require.Equal(t, next, key)
						require.Equal(t, -next, vector.MustFixedColNoTypeCheck[int32](vecs[2])[row])
						next++
					}
					return nil
				}))
				require.EqualValues(t, distinct, next)
			})
		}
	}
}

type keyAppendCapacity struct {
	calls, failAt int
	used          uint64
	onFailure     func()
}

func (c *keyAppendCapacity) AcquireAllocationCapacity(bytes uint64) error {
	c.calls++
	if c.failAt > 0 && c.calls == c.failAt {
		if c.onFailure != nil {
			c.onFailure()
		}
		return mpool.ErrAllocationAccountCapacity
	}
	c.used += bytes
	return nil
}
func (c *keyAppendCapacity) ReleaseAllocationCapacity(bytes uint64) { c.used -= bytes }

func TestUniqueKeyAppendRollbackAcrossChunks(t *testing.T) {
	run := func(t *testing.T, failAt int) int {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		defer proc.Free()
		control := &keyAppendCapacity{}
		registry, err := mpool.NewAllocationAccountRegistry(1, 4096)
		require.NoError(t, err)
		account, err := registry.OpenWithController(1<<30, control)
		require.NoError(t, err)
		hb := &HashmapBuilder{}
		require.NoError(t, hb.SetAllocationAccount(account))
		defer func() { hb.Free(proc); require.Zero(t, account.Snapshot().Used); require.Zero(t, control.used) }()
		left, right := vector.NewVec(types.T_int64.ToType(), proc.Mp()), vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		defer left.Free(proc.Mp())
		defer right.Free(proc.Mp())
		for row := 0; row < 8196; row++ {
			require.NoError(t, vector.AppendFixed(left, int64(row), false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(right, []byte("a variable-width runtime key value"), row == 8191, proc.Mp()))
		}
		hb.curVecs = []*vector.Vector{left, right}
		require.NoError(t, hb.appendUniqueKeys(proc, hb.curVecs, 0, 8191, nil))
		control.calls, control.failAt = 0, failAt
		err = hb.appendUniqueKeys(proc, hb.curVecs, 8191, 5, nil)
		if failAt == 0 {
			require.NoError(t, err)
			require.Equal(t, 8196, hb.uniqueKeys.count())
		} else {
			require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
			require.Equal(t, 8191, hb.uniqueKeys.count())
			require.Empty(t, hb.uniqueKeys.rest)
			for _, v := range hb.uniqueKeys.first.vecs {
				require.Equal(t, 8191, v.Length())
				require.False(t, v.HasNull())
			}
		}
		hb.curVecs = nil
		return control.calls
	}
	calls := run(t, 0)
	for failAt := 1; failAt <= calls; failAt++ {
		t.Run(fmt.Sprint(failAt), func(t *testing.T) { run(t, failAt) })
	}
}

func TestUniqueKeyRollbackInvariantDiscardsCollection(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	control := &keyAppendCapacity{}
	registry, err := mpool.NewAllocationAccountRegistry(1, 4096)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<30, control)
	require.NoError(t, err)
	hb := &HashmapBuilder{}
	require.NoError(t, hb.SetAllocationAccount(account))
	t.Cleanup(func() {
		hb.curVecs = nil
		hb.Free(proc)
		require.Zero(t, account.Snapshot().Used)
		require.Zero(t, control.used)
	})
	input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	t.Cleanup(func() { input.Free(proc.Mp()) })
	require.NoError(t, vector.AppendFixedList(input, make([]int64, 8193), nil, proc.Mp()))
	hb.curVecs = []*vector.Vector{input, input}
	require.NoError(t, hb.appendUniqueKeys(proc, hb.curVecs, 0, 8191, nil))
	control.calls, control.failAt = 0, 1
	control.onFailure = func() {
		// Keep the backing owned but invalidate a captured logical checkpoint.
		// Use the real account rejection boundary, not a production test hook.
		hb.uniqueKeys.first.vecs[0].SetLength(0)
	}
	err = hb.appendUniqueKeys(proc, hb.curVecs, 8191, 2, nil)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountInvariant)
	require.False(t, mpool.IsRetryableAllocationCapacity(err))
	require.ErrorIs(t, hb.fallbackOptionalRuntimeFilterCollection(proc, err), mpool.ErrAllocationAccountInvariant)
	require.Empty(t, hb.uniqueKeys.first.vecs)
	require.Empty(t, hb.uniqueKeys.rest)
	require.Zero(t, hb.uniqueKeys.count())
	require.Zero(t, account.Snapshot().Used)
	require.Zero(t, control.used)
}

func TestUniqueKeyBatchesAligned(t *testing.T) {
	for _, selected := range []bool{false, true} {
		for _, rows := range []int{0, 1, 8191, 8192, 8193, 16385} {
			t.Run(fmt.Sprintf("selected=%v/rows=%d", selected, rows), func(t *testing.T) {
				proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
				defer proc.Free()
				hb := newTestHashmapBuilder(t)
				defer hb.Free(proc)
				left := vector.NewVec(types.T_int64.ToType(), proc.Mp())
				defer left.Free(proc.Mp())
				right := vector.NewVec(types.T_int64.ToType(), proc.Mp())
				defer right.Free(proc.Mp())
				var sels []int64
				for i := 0; i < rows; i++ {
					require.NoError(t, vector.AppendFixed(left, int64(i), false, proc.Mp()))
					require.NoError(t, vector.AppendFixed(right, int64(-i), false, proc.Mp()))
					if selected {
						sels = append(sels, int64(rows-i-1))
					}
				}
				hb.curVecs = []*vector.Vector{left, nil, right}
				hb.uniqueKeySlots = []bool{true, false, true}
				require.NoError(t, hb.appendUniqueKeys(proc, hb.curVecs, 0, rows, sels))
				require.Equal(t, rows, hb.uniqueKeys.count())
				next := 0
				require.NoError(t, hb.uniqueKeys.visit(func(vecs []*vector.Vector) error {
					require.Nil(t, vecs[1])
					require.LessOrEqual(t, vecs[0].Length(), 8192)
					require.Equal(t, vecs[0].Length(), vecs[2].Length())
					for i, value := range vector.MustFixedColNoTypeCheck[int64](vecs[0]) {
						want := next
						if selected {
							want = rows - next - 1
						}
						require.EqualValues(t, want, value)
						require.EqualValues(t, -want, vector.MustFixedColNoTypeCheck[int64](vecs[2])[i])
						next++
					}
					return nil
				}))
				require.Equal(t, rows, next)
				// curVecs are executor-owned in production, but borrowed here.
				hb.curVecs = nil
				hb.uniqueKeys.free(proc.Mp())
				require.Zero(t, hb.mapAllocationAccount.Snapshot().Used)
			})
		}
	}
}

func TestUniqueKeyBytePreflight(t *testing.T) {
	mp := mpool.MustNewZero()
	dst := vector.NewVec(types.T_varchar.ToType(), mp)
	defer dst.Free(mp)
	src := vector.NewVec(types.T_varchar.ToType(), mp)
	defer src.Free(mp)
	require.NoError(t, vector.AppendBytesList(src, [][]byte{make([]byte, 100), make([]byte, 100)}, nil, mp))
	n, err := keyAppendCount([]*vector.Vector{dst}, []*vector.Vector{src}, 0, 2, nil, 4096+24+100)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	_, err = keyAppendCount([]*vector.Vector{dst}, []*vector.Vector{src}, 0, 2, nil, 4096+24+99)
	require.ErrorIs(t, err, runtimefilter.ErrOptionalKeySize)
	require.Zero(t, dst.Length())
}

func TestUniqueKeyByteBoundedCollection(t *testing.T) {
	for _, selected := range []bool{false, true} {
		t.Run(fmt.Sprint(selected), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			hb := newTestHashmapBuilder(t)
			left := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			right := vector.NewVec(types.T_int64.ToType(), proc.Mp())
			t.Cleanup(func() {
				hb.curVecs = nil // The test, rather than an executor, owns the sources.
				hb.Free(proc)
				left.Free(proc.Mp())
				right.Free(proc.Mp())
				require.Zero(t, hb.mapAllocationAccount.Snapshot().Used)
				require.Zero(t, proc.Mp().CurrNB())
			})
			for row := 0; row < 5; row++ {
				value := make([]byte, 100)
				value[0] = byte(row)
				require.NoError(t, vector.AppendBytes(left, value, false, proc.Mp()))
				require.NoError(t, vector.AppendFixed(right, int64(row), false, proc.Mp()))
			}
			hb.curVecs = []*vector.Vector{left, nil, right}
			hb.uniqueKeySlots = []bool{true, false, true}
			var sels []int64
			if selected {
				sels = []int64{4, 3, 2, 1, 0}
			}
			// Admit exactly two varlen descriptors and payloads per chunk.
			require.NoError(t, hb.appendUniqueKeysWithin(proc, hb.curVecs, 0, 5, sels, 4096+2*(24+100)))
			require.Len(t, hb.uniqueKeys.rest, 2)
			require.Equal(t, 5, hb.uniqueKeys.count())
			next := 0
			require.NoError(t, hb.uniqueKeys.visit(func(vecs []*vector.Vector) error {
				require.Nil(t, vecs[1])
				require.LessOrEqual(t, vecs[0].Length(), 2)
				require.Equal(t, vecs[0].Length(), vecs[2].Length())
				for row := 0; row < vecs[0].Length(); row++ {
					want := next
					if selected {
						want = 4 - next
					}
					require.Equal(t, left.GetRawBytesAt(want), vecs[0].GetRawBytesAt(row))
					require.EqualValues(t, want, vector.MustFixedColNoTypeCheck[int64](vecs[2])[row])
					next++
				}
				return nil
			}))
			require.Equal(t, 5, next)
		})
	}
}

func TestHashBuildMembershipUnpublishedFilterReleasedByReset(t *testing.T) {
	typ := types.T_int64.ToType()
	tc := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
	admission := &countingMembershipAdmission{}
	rt := moruntime.ServiceRuntime(tc.proc.GetService())
	saved, exists := rt.GetGlobalVariables(moruntime.CNMemoryThrottler)
	rt.SetGlobalVariables(moruntime.CNMemoryThrottler, admission)
	defer func() {
		if exists {
			rt.SetGlobalVariables(moruntime.CNMemoryThrottler, saved)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.CNMemoryThrottler, admission)
		}
		tc.arg.Free(tc.proc, false, nil)
		tc.proc.GetMessageBoard().Reset()
		tc.proc.Free()
		require.Zero(t, tc.proc.Mp().CurrNB())
	}()
	tc.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 189, Expr: newExpr(0, typ), UseMembershipFilter: true, MustApply: true}
	require.NoError(t, tc.arg.Prepare(tc.proc))
	builder := &tc.arg.ctr.hashmapBuilder
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 5, 9}, nil, tc.proc.Mp())
	input.SetRowCount(3)
	require.NoError(t, builder.CopyBuildBatch(input, tc.proc))
	builder.InputBatchRowCount = 3
	require.NoError(t, collectMembership(tc.arg, tc.proc, input))
	input.Clean(tc.proc.Mp())
	require.NoError(t, builder.BuildHashmap(false, false, false, tc.proc))
	require.NotNil(t, tc.arg.ctr.membership.filter)
	require.Positive(t, admission.acquired)
	built := admission.releases
	tc.arg.Reset(tc.proc, true, nil)
	require.Nil(t, tc.arg.ctr.membership.filter)
	require.Equal(t, built+1, admission.releases)
	require.Equal(t, admission.acquired, admission.released)
}

func TestHashBuildMembershipFromCollectorGroup(t *testing.T) {
	typ := types.T_int64.ToType()
	for _, tc := range []struct {
		name      string
		mustApply bool
		missing   bool
	}{
		{"merged", true, false},
		{"required collector missing", true, true},
		{"optional collector missing", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc2 := newTestCase(t, []types.Type{typ}, []*plan.Expr{newExpr(0, typ)})
			defer func() {
				tc2.arg.Free(tc2.proc, false, nil)
				tc2.proc.GetMessageBoard().Reset()
				tc2.proc.Free()
			}()
			group := membershipcollect.NewGroup(0, false)
			tc2.arg.MembershipGroup = group
			tc2.arg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 191, Expr: newExpr(0, typ), UseMembershipFilter: true, MustApply: tc.mustApply}
			require.NoError(t, tc2.arg.Prepare(tc2.proc))
			publish := func(keys ...int64) {
				c, err := membershipcollect.NewKeyCollector(types.T_int64, membershipcollect.BloomSize{}, nil)
				require.NoError(t, err)
				v := testutil.MakeInt64Vector(keys, nil, tc2.proc.Mp())
				defer v.Free(tc2.proc.Mp())
				require.NoError(t, c.Add(v))
				group.Publish(c, nil)
			}
			group.Register()
			group.Register()
			publish(1, 5)
			if !tc.missing {
				publish(5, 70000)
			}
			require.NoError(t, tc2.arg.startMembershipKeys(tc2.proc))
			tc2.arg.ctr.hashmapBuilder.InputBatchRowCount = 4
			buildErr := tc2.arg.buildMembershipFromKeys(tc2.proc)
			m := &tc2.arg.ctr.membership
			switch {
			case !tc.missing:
				require.NoError(t, buildErr)
				require.NoError(t, m.err)
				require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, m.typ)
				require.EqualValues(t, 3, m.card)
				for _, k := range []int64{1, 5, 70000} {
					require.True(t, m.filter.Test(types.EncodeFixed(k)))
				}
			case tc.mustApply:
				require.ErrorContains(t, buildErr, "published 1 of 2", "a required membership fails the build")
			default:
				require.NoError(t, buildErr)
				require.NoError(t, m.err)
				require.EqualValues(t, message.RuntimeFilter_PASS, m.typ)
			}
		})
	}
}

func TestHashBuildMembershipFloatKeysHoldBothZeros(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	for _, keys := range [][]float64{{0}, {negativeZero}, {0, negativeZero, 2.5}} {
		typ := types.T_float64.ToType()
		_, msg := buildMembershipFilter(t, typ, func(mp *mpool.MPool) *vector.Vector {
			v := vector.NewVec(typ, mp)
			require.NoError(t, vector.AppendFixedList(v, keys, nil, mp))
			return v
		}, &plan.RuntimeFilterSpec{Tag: 192}, nil, false)
		require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, msg.Typ)
		require.False(t, msg.Filter.Exact())
		for _, k := range append(keys, 0, negativeZero) {
			require.True(t, msg.Filter.Test(types.EncodeFixed(k)), "+0 and -0 are one hash key but two byte strings")
		}
		msg.Destroy()
	}
}

func TestHashBuildMembershipSerialFloatKeysAreExactBits(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	nanA, nanB, nanC := math.Float64frombits(0x7ff8000000000001), math.Float64frombits(0x7ff8000000000002), math.Float64frombits(0x7ff8000000000003)
	for _, typ := range []types.Type{types.T_float64.ToType(), types.T_float32.ToType()} {
		t.Run(typ.String(), func(t *testing.T) {
			values := func(fs ...float64) func(*mpool.MPool) *vector.Vector {
				return func(mp *mpool.MPool) *vector.Vector {
					v := vector.NewVec(typ, mp)
					for _, f := range fs {
						var err error
						if typ.Oid == types.T_float32 {
							f32 := float32(f)
							if math.IsNaN(f) {
								f32 = math.Float32frombits(0x7fc00000 | uint32(math.Float64bits(f)&0xff))
							}
							err = vector.AppendFixed(v, f32, false, mp)
						} else {
							err = vector.AppendFixed(v, f, false, mp)
						}
						require.NoError(t, err)
					}
					return v
				}
			}
			cond, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "serial", []*plan.Expr{newExpr(0, typ)})
			require.NoError(t, err)
			tc, msg := buildMembershipFilterOn(t, typ, cond, values(0, nanA, nanB, 2.5, nanA), &plan.RuntimeFilterSpec{Tag: 193, MustApply: true}, nil, false)
			require.EqualValues(t, message.RuntimeFilter_MEMBERSHIP, msg.Typ)
			require.EqualValues(t, 4, msg.Card)
			require.True(t, msg.Filter.Exact())
			_, err = docfilter.CExactMembershipOf(msg.Filter)
			require.NoError(t, err)
			probe := values(0, negativeZero, nanA, nanB, nanC, 2.5, 7)(tc.proc.Mp())
			defer probe.Free(tc.proc.Mp())
			require.Equal(t, []uint8{1, 0, 1, 1, 0, 1, 0}, msg.Filter.TestVector(probe, nil),
				"each NaN payload and each zero is its own key")
			msg.Destroy()
		})
	}
}
