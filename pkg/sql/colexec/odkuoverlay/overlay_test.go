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

package odkuoverlay

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type stubTableReader struct {
	baseRows map[string][]BaseStorageRow
	ukRows   map[int]map[string][]UKStorageEntry
}

func (s *stubTableReader) LookupBaseByPK(
	_ context.Context,
	_ *process.Process,
	mp *mpool.MPool,
	_ *vector.Vector,
	canonicalKey string,
	_ bool,
) ([]BaseStorageRow, error) {
	src := s.baseRows[canonicalKey]
	if len(src) == 0 {
		return nil, nil
	}
	out := make([]BaseStorageRow, len(src))
	for i, r := range src {
		vals := make([]*vector.Vector, len(r.Values))
		for c, v := range r.Values {
			cloned, err := cloneSingleRowVec(v, 0, mp)
			if err != nil {
				return nil, err
			}
			vals[c] = cloned
		}
		out[i] = BaseStorageRow{RowID: r.RowID, Values: vals}
	}
	return out, nil
}

func (s *stubTableReader) LookupUKByKey(
	_ context.Context,
	_ *process.Process,
	mp *mpool.MPool,
	uIdx int,
	_ *vector.Vector,
	canonicalKey string,
	_ bool,
) ([]UKStorageEntry, error) {
	src := s.ukRows[uIdx][canonicalKey]
	if len(src) == 0 {
		return nil, nil
	}
	out := make([]UKStorageEntry, len(src))
	for i, e := range src {
		owner, err := cloneSingleRowVec(e.OwnerPKVec, 0, mp)
		if err != nil {
			return nil, err
		}
		out[i] = UKStorageEntry{
			KeyBytes:   e.KeyBytes,
			OwnerPKVec: owner,
			RowID:      e.RowID,
		}
	}
	return out, nil
}

func TestRowStoreVarlenCompactionAndValuesEqual(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	rs := newRowStore(mp, []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}, 0)
	defer rs.free()

	idVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer idVec.Free(mp)
	require.NoError(t, vector.AppendFixed(idVec, int64(1), false, mp))

	strVec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer strVec.Free(mp)
	require.NoError(t, vector.AppendBytes(strVec, []byte(strings.Repeat("a", 4096)), false, mp))

	slot, err := rs.appendRow([]*vector.Vector{idVec, strVec}, 0, false, types.Rowid{}, "k1", 1)
	require.NoError(t, err)
	require.Equal(t, int32(0), slot)

	workBat := batch.NewWithSize(2)
	owned := []*vector.Vector{
		vector.NewVec(types.T_int64.ToType(), mp),
		vector.NewVec(types.T_varchar.ToType(), mp),
	}
	defer func() {
		owned[0].Free(mp)
		owned[1].Free(mp)
	}()

	// Repeatedly overwrite the external varlena payload so deadExt exceeds threshold
	// and triggers compaction; verify area stays strictly bounded and data intact.
	for i := 0; i < 40; i++ {
		require.NoError(t, rs.loadSlotIntoWorkBat(slot, workBat, owned))
		owned[1].CleanOnlyData()
		payload := []byte(strings.Repeat(string(byte('a'+(i%26))), 4096))
		require.NoError(t, vector.AppendBytes(owned[1], payload, false, mp))
		require.NoError(t, rs.updateSlotFromWorkBat(slot, workBat))
	}
	require.LessOrEqual(t, len(rs.curVecs[1].GetArea()), 96*1024)
	require.Equal(t, strings.Repeat(string(byte('a'+(39%26))), 4096), string(rs.curVecs[1].GetBytesAt(0)))

	// CHAR PAD SPACE equality check.
	c1 := vector.NewVec(types.T_char.ToType(), mp)
	c2 := vector.NewVec(types.T_char.ToType(), mp)
	defer c1.Free(mp)
	defer c2.Free(mp)
	require.NoError(t, vector.AppendBytes(c1, []byte("abc"), false, mp))
	require.NoError(t, vector.AppendBytes(c2, []byte("abc   "), false, mp))
	require.True(t, odkuValuesEqualAt(c1, 0, c2, 0))
	k1, ok1 := canonicalKeyBytes(c1, 0)
	k2, ok2 := canonicalKeyBytes(c2, 0)
	require.True(t, ok1 && ok2)
	require.Equal(t, k1, k2)
}

func TestConstructInExprAtPosBoundsAndRelease(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	// 1. Single key exceeding maxBytes fails fast with ErrInExprSingleKeyTooLarge.
	bigVec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer bigVec.Free(mp)
	require.NoError(t, vector.AppendBytes(bigVec, make([]byte, 2048), false, mp))
	_, err := readutil.ConstructInExprAtPos(context.Background(), "u", 0, bigVec, mp, 512)
	require.ErrorIs(t, err, readutil.ErrInExprSingleKeyTooLarge)
	require.NotErrorIs(t, err, readutil.ErrInExprPayloadTooLarge)

	// 2. Valid small vector with raw MPool (non-view) builds IN expr at exact colPos cleanly.
	okVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer okVec.Free(mp)
	require.NoError(t, vector.AppendFixed(okVec, int64(30), false, mp))
	require.NoError(t, vector.AppendFixed(okVec, int64(10), false, mp))
	const singleInt64WireLowerBound = 64 + 8
	_, err = readutil.ConstructInExprAtPos(context.Background(), "pk", 2, okVec, mp, singleInt64WireLowerBound)
	require.ErrorIs(t, err, readutil.ErrInExprPayloadTooLarge)
	require.NotErrorIs(t, err, readutil.ErrInExprSingleKeyTooLarge)

	handle, err := readutil.ConstructInExprAtPos(context.Background(), "pk", 2, okVec, mp, 4096)
	require.NoError(t, err)
	require.NotNil(t, handle.Expr)
	handle.Close()

	// 3. Accounted MPool view charges ReservePinnedCapacity and releases back to 0 on Close.
	registry, err := mpool.NewAllocationAccountRegistry(4, 1024)
	require.NoError(t, err)
	account, err := registry.Open(64 * 1024)
	require.NoError(t, err)
	defer func() {
		_, _, err := registry.CompleteTerminal(account)
		require.NoError(t, err)
	}()
	view, err := mp.WithAccount(account, mpool.AllocationOwnerDML, mpool.AllocationSite(10), mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)
	viewHandle, err := readutil.ConstructInExprAtPos(context.Background(), "pk", 2, okVec, view, 4096)
	require.NoError(t, err)
	require.NotNil(t, viewHandle.Expr)
	require.Greater(t, registry.CommittedCapacity(), uint64(0))
	viewHandle.Close()
	require.Zero(t, registry.CommittedCapacity())
}

func TestOdkuOverlayExecYieldAndOldUKCardinalityGuard(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	int64PlanTyp := plan.Type{Id: int32(types.T_int64)}
	rowidPlanTyp := plan.Type{Id: int32(types.T_Rowid)}

	baseTableDef := &plan.TableDef{
		TblId: 100,
		Name:  "t_test",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: int64PlanTyp},
			{Name: "u", Typ: int64PlanTyp},
			{Name: catalog.Row_ID, Typ: rowidPlanTyp},
		},
		Name2ColIndex: map[string]int32{"id": 0, "u": 1, catalog.Row_ID: 2},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	ukTableDef := &plan.TableDef{
		TblId: 101,
		Name:  "__mo_index_unique_u",
		Cols: []*plan.ColDef{
			{Name: catalog.IndexTableIndexColName, Typ: int64PlanTyp},
			{Name: catalog.IndexTablePrimaryColName, Typ: int64PlanTyp},
			{Name: catalog.Row_ID, Typ: rowidPlanTyp},
		},
		Name2ColIndex: map[string]int32{
			catalog.IndexTableIndexColName:   0,
			catalog.IndexTablePrimaryColName: 1,
			catalog.Row_ID:                   2,
		},
	}

	makeIntVec := func(v int64) *vector.Vector {
		vec := vector.NewVec(types.T_int64.ToType(), mp)
		require.NoError(t, vector.AppendFixed(vec, v, false, mp))
		return vec
	}

	// Build base row (id=1, u=10) in storage, but intentionally provide 0 UK entries
	// for u=10 when resolving oldIdxRowID -> MUST fail with cardinality error (INV-5)!
	baseID := makeIntVec(1)
	baseU := makeIntVec(10)
	defer baseID.Free(mp)
	defer baseU.Free(mp)
	pkKey, ok := canonicalKeyBytes(baseID, 0)
	require.True(t, ok)

	reader := &stubTableReader{
		baseRows: map[string][]BaseStorageRow{
			pkKey: {{RowID: types.Rowid{1}, Values: []*vector.Vector{baseID, baseU}}},
		},
		ukRows: map[int]map[string][]UKStorageEntry{
			0: {}, // missing old UK entry -> must trigger INV-5 exact cardinality 1 error
		},
	}

	ctx := &plan.OdkuOverlayCtx{
		BaseTableDef:              baseTableDef,
		BasePkColPos:              0,
		BaseRowidColPos:           2,
		BaseAutoIncrColPos:        -1,
		BasePkPointLookupEligible: true,
		InputBaseCols: []plan.ColRef{
			{RelPos: 0, ColPos: 0},
			{RelPos: 0, ColPos: 1},
		},
		InputPkCol: &plan.ColRef{RelPos: 0, ColPos: 0},
		InputPkIdentityExpr: &plan.Expr{
			Typ:  int64PlanTyp,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}},
		},
		BasePkIdentityExpr: &plan.Expr{
			Typ:  int64PlanTyp,
			Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}},
		},
		UpdateColIdxList:      []int32{1},
		UpdateCheckColIdxList: []int32{1},
		UniqueIndexes: []*plan.OdkuOverlayUniqueIndex{{
			TableDef:           ukTableDef,
			IndexName:          "uk_u",
			LookupColName:      catalog.IndexTableIndexColName,
			InputKeyExpr:       &plan.Expr{Typ: int64PlanTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
			CurrentKeyExpr:     &plan.Expr{Typ: int64PlanTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
			KeyTypes:           []plan.Type{int64PlanTyp},
			IsInputArbitration: true,
			NeedsOldRowid:      true,
			InsIdxKeyOutCol:    5,
			InsIdxPriOutCol:    6,
			OldIdxRowidOutCol:  7,
			OldIdxDelKeyOutCol: 8,
		}},
		OrigRowidOutCol:          2,
		AffectedRowsWeightOutCol: 3,
		PhysicalChangedOutCol:    4,
	}

	inBat := batch.NewWithSize(2)
	inBat.Vecs[0] = makeIntVec(1)
	inBat.Vecs[1] = makeIntVec(20)
	inBat.SetRowCount(1)
	defer inBat.Clean(mp)

	// Yield once on UpdateExpressions, then return u = 20 on second call.
	yieldCalls := 0
	newU := makeIntVec(20)
	defer newU.Free(mp)

	op := NewArgument()
	op.Ctx = ctx
	op.Reader = reader
	op.UpdateExpressions = func(_ *process.Process, _, _ *batch.Batch) ([]*vector.Vector, error) {
		yieldCalls++
		if yieldCalls == 1 {
			return nil, nil // ExecYield
		}
		return []*vector.Vector{newU}, nil
	}
	child := &mockBatchOp{bat: inBat}
	require.NoError(t, child.Prepare(proc))
	op.AppendChild(child)
	require.NoError(t, op.Prepare(proc))
	defer op.Free(proc, false, nil)

	// Call 1 yields without mutating store or pulling again from child.
	res1, err := op.Call(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecYield, res1.Status)
	require.Equal(t, 1, child.calls)

	// Call 2 resumes, updates u: 10->20, hits EOF, then fails INV-5 because old UK rowid is missing!
	_, err = op.Call(proc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected 1 owner match, got 0")
	require.Equal(t, 2, yieldCalls)
	// Child batch was strictly borrowed (still valid and readable after Free/Reset).
	require.Equal(t, int64(1), vector.GetFixedAtNoTypeCheck[int64](inBat.Vecs[0], 0))
}

type mockBatchOp struct {
	vm.OperatorBase
	bat   *batch.Batch
	calls int
}

func (m *mockBatchOp) Call(_ *process.Process) (vm.CallResult, error) {
	m.calls++
	if m.calls == 1 {
		return vm.CallResult{Status: vm.ExecNext, Batch: m.bat}, nil
	}
	return vm.CallResult{Status: vm.ExecStop}, nil
}
func (m *mockBatchOp) String(_ *bytes.Buffer)            {}
func (m *mockBatchOp) OpType() vm.OpType                 { return vm.Mock }
func (m *mockBatchOp) GetOperatorBase() *vm.OperatorBase { return &m.OperatorBase }
func (m *mockBatchOp) Prepare(_ *process.Process) error {
	if m.OpAnalyzer == nil {
		m.OpAnalyzer = process.NewAnalyzer(0, false, false, "mock")
	}
	return nil
}
func (m *mockBatchOp) Reset(_ *process.Process, _ bool, _ error) {
	m.calls = 0
}
func (m *mockBatchOp) Free(_ *process.Process, _ bool, _ error) {}
func (m *mockBatchOp) Release()                                 {}
