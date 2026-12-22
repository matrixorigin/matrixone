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

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func firstFunctionOverload(expr *Expr, fid int32) (int64, bool) {
	var found int64
	var ok bool
	_ = visitPlanExprTree(expr, func(node *Expr) error {
		if ok {
			return nil
		}
		if fn := node.GetF(); fn != nil && fn.GetFunc() != nil {
			gotFID, _ := function.DecodeOverloadID(fn.GetFunc().GetObj())
			if gotFID == fid {
				found = fn.GetFunc().GetObj()
				ok = true
			}
		}
		return nil
	})
	return found, ok
}

func TestAlterCopyPreservesLegacyPeriodOverloadFamily(t *testing.T) {
	int32Typ := plan.Type{Id: int32(types.T_int32), Width: 32}
	int64Typ := plan.Type{Id: int32(types.T_int64), Width: 64}
	uint64Typ := plan.Type{Id: int32(types.T_uint64), Width: 64}
	float64Typ := plan.Type{Id: int32(types.T_float64), Width: 64}

	makeTable := func(pTyp plan.Type) *TableDef {
		return &TableDef{
			Name: "t",
			Cols: []*ColDef{
				{ColId: 1, Name: "id", Typ: int32Typ},
				{ColId: 2, Name: "p", Typ: pTyp},
				{ColId: 3, Name: "g", Typ: int64Typ},
			},
		}
	}

	legacyCtx := context.WithValue(t.Context(), legacyPeriodBindingKey{}, true)
	source := makeTable(int32Typ)

	legacyCheckExpr, err := bindCheckExpr(legacyCtx, source, "period_diff(p, 200001) is not null", -1)
	require.NoError(t, err)
	origCheckID, ok := firstFunctionOverload(legacyCheckExpr, function.PERIOD_DIFF)
	require.True(t, ok)
	require.True(t, function.IsLegacyPeriodOverload(origCheckID))

	legacyGen, err := bindGeneratedColumnOrigin(legacyCtx, "period_add(p, 1)", source.Cols[2], source.Cols, true)
	require.NoError(t, err)
	origGenID, ok := firstFunctionOverload(legacyGen.Expr, function.PERIOD_ADD)
	require.True(t, ok)
	require.True(t, function.IsLegacyPeriodOverload(origGenID))
	source.Cols[2].GeneratedCol = legacyGen
	source.Checks = []*plan.CheckDef{{
		Name:      "t_chk_1",
		OriginSql: "period_diff(p, 200001) is not null",
		Check:     legacyCheckExpr,
	}}

	for _, tc := range []struct {
		name     string
		newTyp   plan.Type
		wantSlot int32
	}{
		{name: "int to bigint", newTyp: int64Typ, wantSlot: 0},
		{name: "int to bigint unsigned", newTyp: uint64Typ, wantSlot: 1},
		{name: "int to double", newTyp: float64Typ, wantSlot: 4},
	} {
		t.Run("legacy "+tc.name, func(t *testing.T) {
			target := makeTable(tc.newTyp)
			target.Checks = []*plan.CheckDef{{
				Name:      "t_chk_1",
				OriginSql: source.Checks[0].OriginSql,
				Check:     DeepCopyExpr(source.Checks[0].Check),
			}}
			target.Cols[2].GeneratedCol = &plan.GeneratedCol{
				OriginString: legacyGen.OriginString,
				IsStored:     true,
			}

			alterCtx := &AlterTableContext{modifiedGenerated: map[uint64]bool{}}
			require.NoError(t, remapAlterCopySchemaExpressions(NewMockCompilerContext(false), source, target, alterCtx))

			gotCheckID, ok := firstFunctionOverload(target.Checks[0].Check, function.PERIOD_DIFF)
			require.True(t, ok)
			require.True(t, function.IsLegacyPeriodOverload(gotCheckID))
			_, gotCheckSlot := function.DecodeOverloadID(gotCheckID)
			require.Equal(t, tc.wantSlot, gotCheckSlot)

			gotGenID, ok := firstFunctionOverload(target.Cols[2].GeneratedCol.Expr, function.PERIOD_ADD)
			require.True(t, ok)
			require.True(t, function.IsLegacyPeriodOverload(gotGenID))
			_, gotGenSlot := function.DecodeOverloadID(gotGenID)
			require.Equal(t, tc.wantSlot, gotGenSlot)
		})
	}

	t.Run("fresh check and generated stay on current overloads after widening", func(t *testing.T) {
		freshSource := makeTable(int32Typ)
		freshCheck, err := bindCheckExpr(t.Context(), freshSource, "period_diff(p, 200001) is not null", -1)
		require.NoError(t, err)
		freshCheckID, ok := firstFunctionOverload(freshCheck, function.PERIOD_DIFF)
		require.True(t, ok)
		require.False(t, function.IsLegacyPeriodOverload(freshCheckID))

		freshGen, err := bindGeneratedColumnOrigin(t.Context(), "period_add(p, 1)", freshSource.Cols[2], freshSource.Cols, true)
		require.NoError(t, err)
		freshSource.Cols[2].GeneratedCol = freshGen
		freshSource.Checks = []*plan.CheckDef{{
			Name:      "t_chk_1",
			OriginSql: "period_diff(p, 200001) is not null",
			Check:     freshCheck,
		}}

		target := makeTable(int64Typ)
		target.Checks = []*plan.CheckDef{{
			Name:      "t_chk_1",
			OriginSql: freshSource.Checks[0].OriginSql,
			Check:     DeepCopyExpr(freshSource.Checks[0].Check),
		}}
		target.Cols[2].GeneratedCol = &plan.GeneratedCol{
			OriginString: freshGen.OriginString,
			IsStored:     true,
		}

		alterCtx := &AlterTableContext{modifiedGenerated: map[uint64]bool{}}
		require.NoError(t, remapAlterCopySchemaExpressions(NewMockCompilerContext(false), freshSource, target, alterCtx))

		gotCheckID, ok := firstFunctionOverload(target.Checks[0].Check, function.PERIOD_DIFF)
		require.True(t, ok)
		require.False(t, function.IsLegacyPeriodOverload(gotCheckID))

		gotGenID, ok := firstFunctionOverload(target.Cols[2].GeneratedCol.Expr, function.PERIOD_ADD)
		require.True(t, ok)
		require.False(t, function.IsLegacyPeriodOverload(gotGenID))
	})

	t.Run("preserveRetypedSchemaSubtree rejects legacy to current family switch", func(t *testing.T) {
		target := makeTable(int64Typ)
		freshRebound, err := bindCheckExpr(t.Context(), target, "period_diff(p, 200001) is not null", -1)
		require.NoError(t, err)
		_, ok := preserveRetypedSchemaSubtree(legacyCheckExpr, freshRebound, []bool{false, true, false})
		require.False(t, ok)
	})
}
