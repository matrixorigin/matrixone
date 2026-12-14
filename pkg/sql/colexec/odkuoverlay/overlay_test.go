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
	"fmt"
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

func TestRowStoreUniqueKeyChurnStaysWithinStatementBudget(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	registry, err := mpool.NewAllocationAccountRegistry(4, 1024)
	require.NoError(t, err)
	const budget = 32 * 1024
	account, err := registry.Open(budget)
	require.NoError(t, err)
	defer func() {
		_, _, err := registry.CompleteTerminal(account)
		require.NoError(t, err)
	}()
	view, err := mp.WithAccount(account, mpool.AllocationOwnerDML, mpool.AllocationSite(10), mpool.AllocationCapacityClassDefault)
	require.NoError(t, err)

	typ := types.T_varchar.ToType()
	keyVec := vector.NewVec(typ, mp)
	defer keyVec.Free(mp)
	rs := newRowStore(view, []types.Type{typ}, 1)
	op := &OdkuOverlay{}
	op.ctr.store = rs
	op.ctr.retainedMP = view
	defer op.Reset(nil, false, nil)

	makeKey := func(value string) *ukSlotKey {
		t.Helper()
		keyVec.CleanOnlyData()
		require.NoError(t, vector.AppendBytes(keyVec, []byte(value), false, mp))
		key, err := rs.retainUK(keyVec, value)
		require.NoError(t, err)
		return key
	}
	orig := makeKey("snapshot-key")
	slot, err := rs.appendRow([]*vector.Vector{keyVec}, 0, true, types.Rowid{}, "pk", 0)
	require.NoError(t, err)
	rs.slots[slot].origUK[0] = orig
	rs.setCurrentUK(slot, 0, orig)
	initialCapacity := registry.CommittedCapacity()
	require.Positive(t, initialCapacity)

	suffix := strings.Repeat("z", 256)
	rs.setCurrentUK(slot, 0, makeKey("000"+suffix))
	steadyCapacity := registry.CommittedCapacity()
	require.Greater(t, steadyCapacity, initialCapacity)
	for i := 1; i <= 300; i++ {
		value := fmt.Sprintf("%03d%s", i, suffix)
		rs.setCurrentUK(slot, 0, makeKey(value))
		require.Equal(t, map[string]int32{value: slot}, rs.ukOverlays[0])
		require.Equal(t, steadyCapacity, registry.CommittedCapacity())
	}
	rs.setCurrentUK(slot, 0, nil)
	require.Empty(t, rs.ukOverlays[0])
	require.Equal(t, initialCapacity, registry.CommittedCapacity())
	rs.setCurrentUK(slot, 0, makeKey("000"+suffix))
	rs.setCurrentUK(slot, 0, orig)
	require.Equal(t, map[string]int32{orig.canonical: slot}, rs.ukOverlays[0])
	require.Equal(t, initialCapacity, registry.CommittedCapacity())

	_, err = rs.retainUK(keyVec, strings.Repeat("x", budget))
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Same(t, orig, rs.slots[slot].curUK[0])
	require.Equal(t, initialCapacity, registry.CommittedCapacity())
	_, err = rs.appendRow([]*vector.Vector{keyVec}, 0, false, types.Rowid{}, strings.Repeat("p", budget), 1)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountCapacity)
	require.Len(t, rs.slots, 1)

	op.Reset(nil, true, err)
	require.Nil(t, op.ctr.store)
	require.Zero(t, registry.CommittedCapacity())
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

func TestConstructInExprAtPosConstantVectors(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	typ := types.T_varchar.ToType()
	for _, tc := range []struct {
		name string
		new  func() (*vector.Vector, error)
	}{
		{"inline", func() (*vector.Vector, error) { return vector.NewConstBytes(typ, []byte("short"), 1024, mp) }},
		{"external", func() (*vector.Vector, error) {
			return vector.NewConstBytes(typ, bytes.Repeat([]byte{'a'}, 256), 1024, mp)
		}},
		{"null", func() (*vector.Vector, error) { return vector.NewConstNull(typ, 1024, mp), nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, err := tc.new()
			require.NoError(t, err)
			defer v.Free(mp)
			handle, err := readutil.ConstructInExprAtPos(t.Context(), "pk", 0, v, mp, 512)
			require.NoError(t, err)
			defer handle.Close()
			payload := handle.Expr.GetF().Args[1].GetVec()
			decoded := vector.NewVec(typ, mp)
			defer decoded.Free(mp)
			require.NoError(t, decoded.UnmarshalBinary(payload.Data))
			require.Equal(t, v.Length(), decoded.Length())
			require.Equal(t, v.IsConstNull(), decoded.IsConstNull())
			if !v.IsConstNull() {
				require.Equal(t, v.GetBytesAt(0), decoded.GetBytesAt(decoded.Length()-1))
			}
			require.True(t, v.IsConst())
			if tc.name == "external" {
				_, err = readutil.ConstructInExprAtPos(t.Context(), "pk", 0, v, mp, 128)
				require.ErrorIs(t, err, readutil.ErrInExprSingleKeyTooLarge)
			}
		})
	}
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

func TestFilterColNameLowercasesOriginCase(t *testing.T) {
	require.Equal(t, "mypk", filterColName(&plan.ColDef{Name: "mypk", OriginName: "MyPK"}))
	require.Equal(t, "mypk", filterColName(&plan.ColDef{Name: "MyPK", OriginName: "MyPK"}))
	require.Equal(t, "mypk", filterColName(&plan.ColDef{OriginName: "MyPK"}))
	require.Equal(t, "", filterColName(nil))
}

func TestOdkuOverlayInRowBatAccountedAndResetCleanup(t *testing.T) {
	proc := testutil.NewProcess(t)
	mp := proc.Mp()

	int64PlanTyp := plan.Type{Id: int32(types.T_int64)}
	varcharPlanTyp := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	rowidPlanTyp := plan.Type{Id: int32(types.T_Rowid)}

	baseTableDef := &plan.TableDef{
		TblId: 200,
		Name:  "t_acct",
		Cols: []*plan.ColDef{
			{Name: "id", Typ: int64PlanTyp},
			{Name: "u", Typ: int64PlanTyp},
			{Name: "payload", Typ: varcharPlanTyp},
			{Name: catalog.Row_ID, Typ: rowidPlanTyp},
		},
		Name2ColIndex: map[string]int32{"id": 0, "u": 1, "payload": 2, catalog.Row_ID: 3},
		Pkey:          &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	ukTableDef := &plan.TableDef{
		TblId: 201,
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

	// Build a 16-row input batch with 4 KiB varlen payloads (all updating the same row).
	inBat := batch.NewWithSize(3)
	inBat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
	inBat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp)
	inBat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), mp)
	for i := 0; i < 16; i++ {
		require.NoError(t, vector.AppendFixed(inBat.Vecs[0], int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(inBat.Vecs[1], int64(10+i), false, mp))
		require.NoError(t, vector.AppendBytes(inBat.Vecs[2], []byte(strings.Repeat(string(byte('a'+(i%26))), 4096)), false, mp))
	}
	inBat.SetRowCount(16)
	defer inBat.Clean(mp)

	ctx := &plan.OdkuOverlayCtx{
		BaseTableDef:              baseTableDef,
		BasePkColPos:              0,
		BaseRowidColPos:           3,
		BaseAutoIncrColPos:        -1,
		BasePkPointLookupEligible: true,
		InputBaseCols: []plan.ColRef{
			{RelPos: 0, ColPos: 0},
			{RelPos: 0, ColPos: 1},
			{RelPos: 0, ColPos: 2},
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
		UpdateColIdxList:      []int32{1, 2},
		UpdateCheckColIdxList: []int32{1, 2},
		UpdateColExprList: []*plan.Expr{
			{Typ: int64PlanTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 1}}},
			{Typ: varcharPlanTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 2}}},
		},
		UniqueIndexes: []*plan.OdkuOverlayUniqueIndex{{
			TableDef:           ukTableDef,
			IndexName:          "u",
			LookupColName:      catalog.IndexTableIndexColName,
			InputKeyExpr:       &plan.Expr{Typ: int64PlanTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
			CurrentKeyExpr:     &plan.Expr{Typ: int64PlanTyp, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 1}}},
			KeyTypes:           []plan.Type{int64PlanTyp},
			IsInputArbitration: true,
			NeedsOldRowid:      true,
			InsIdxKeyOutCol:    6,
			InsIdxPriOutCol:    7,
			OldIdxRowidOutCol:  8,
			OldIdxDelKeyOutCol: 9,
		}},
		OrigRowidOutCol:          3,
		AffectedRowsWeightOutCol: 4,
		PhysicalChangedOutCol:    5,
	}

	// 1. Accounted reuse across two PREPARE/EXECUTE cycles (Reset -> ClearAllocationAccount):
	// inRowBat must stay O(1 row) in varlen area and leave 0 live bytes after Reset.
	registry, err := mpool.NewAllocationAccountRegistry(8, 4096)
	require.NoError(t, err)
	child := &mockBatchOp{bat: inBat}
	require.NoError(t, child.Prepare(proc))

	op := NewArgument()
	op.Ctx = ctx
	op.Reader = &stubTableReader{}
	op.AppendChild(child)
	defer op.Free(proc, false, nil)

	for cycle := 0; cycle < 2; cycle++ {
		account, aErr := registry.Open(4 * 1024 * 1024)
		require.NoError(t, aErr)
		require.NoError(t, op.SetAllocationAccount(account))
		require.NoError(t, op.Prepare(proc))

		child.Reset(proc, false, nil)
		res, cErr := op.Call(proc)
		require.NoError(t, cErr)
		require.Equal(t, vm.ExecNext, res.Status)
		require.NotNil(t, op.ctr.inRowBat)
		// CleanOnlyData before each row keeps inRowBat varlen area bounded to ~1 row (<= 8 KiB).
		require.LessOrEqual(t, len(op.ctr.inRowBat.Vecs[2].GetArea()), 8*1024)

		res2, cErr := op.Call(proc)
		require.NoError(t, cErr)
		require.Equal(t, vm.ExecStop, res2.Status)

		op.Reset(proc, false, nil)
		require.Nil(t, op.ctr.inRowBat)
		require.NoError(t, op.ClearAllocationAccount(account))
		snap, first, termErr := registry.CompleteTerminal(account)
		require.NoError(t, termErr)
		require.True(t, first)
		require.Greater(t, snap.Peak, uint64(0), "cycle %d should charge retainedMP", cycle)
		require.Zero(t, snap.Used, "cycle %d leaked bytes on AllocationAccount", cycle)
		require.Zero(t, snap.LiveAllocations, "cycle %d leaked live allocations on AllocationAccount", cycle)
	}

	// 2. Tight account budget rejecting inRowBat varlen copy must fail cleanly and release to 0 on Reset.
	tightAccount, err := registry.Open(1024)
	require.NoError(t, err)
	require.NoError(t, op.SetAllocationAccount(tightAccount))
	require.NoError(t, op.Prepare(proc))
	child.Reset(proc, false, nil)
	_, err = op.Call(proc)
	require.Error(t, err)
	op.Reset(proc, true, err)
	require.Nil(t, op.ctr.inRowBat)
	require.NoError(t, op.ClearAllocationAccount(tightAccount))
	snap, first, termErr := registry.CompleteTerminal(tightAccount)
	require.NoError(t, termErr)
	require.True(t, first)
	require.Zero(t, snap.Used)
	require.Zero(t, snap.LiveAllocations)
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
