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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestStrToDateScanAdmissionAndFoldGuard(t *testing.T) {
	ctx := NewMockCompilerContext(true)
	sval := func(v string) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: v}}},
		}
	}

	invalidStd, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{
		sval("2024-02-31"), sval("%Y-%m-%d"),
	})
	require.NoError(t, err)

	wrappedIsNull, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{
		DeepCopyExpr(invalidStd),
	})
	require.NoError(t, err)

	dtTarget := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_datetime)}, Expr: &planpb.Expr_T{T: &planpb.TargetType{}}}
	wrappedCast, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "cast", []*planpb.Expr{
		DeepCopyExpr(invalidStd), dtTarget,
	})
	require.NoError(t, err)

	dtCol := GetColExpr(planpb.Type{Id: int32(types.T_datetime)}, 0, 1)
	colEqCast, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{
		DeepCopyExpr(dtCol), DeepCopyExpr(wrappedCast),
	})
	require.NoError(t, err)

	dateCol := GetColExpr(planpb.Type{Id: int32(types.T_date)}, 0, 1)
	validDateLit := &planpb.Expr{
		Typ:  dateCol.Typ,
		Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Dateval{Dateval: 0}}},
	}
	inList := &planpb.Expr{
		Typ:  dateCol.Typ,
		Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{DeepCopyExpr(invalidStd), validDateLit}}},
	}
	inFn, err := function.GetFunctionByName(ctx.GetContext(), "in", []types.Type{types.T_date.ToType(), types.T_date.ToType()})
	require.NoError(t, err)
	colInList := &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_bool)},
		Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &planpb.ObjectRef{Obj: inFn.GetEncodedOverloadID(), ObjName: "in"},
			Args: []*planpb.Expr{DeepCopyExpr(dateCol), DeepCopyExpr(inList)},
		}},
	}
	require.Equal(t, "in", colInList.GetF().GetFunc().GetObjName())
	require.NotNil(t, colInList.GetF().Args[1].GetList())

	// Unfolded STR_TO_DATE trees must never be treated as scan-bound runtime
	// constants or admitted into block zonemap filters.
	require.False(t, function.IsRuntimeConstant(invalidStd))
	require.False(t, function.IsRuntimeConstant(wrappedIsNull))
	require.False(t, function.IsRuntimeConstant(wrappedCast))
	require.False(t, function.IsRuntimeConstant(inList))

	require.False(t, ExprIsZonemappable(ctx.GetContext(), invalidStd))
	require.False(t, ExprIsZonemappable(ctx.GetContext(), wrappedIsNull))
	require.False(t, ExprIsZonemappable(ctx.GetContext(), wrappedCast))
	require.False(t, ExprIsZonemappable(ctx.GetContext(), colEqCast))
	require.False(t, ExprIsZonemappable(ctx.GetContext(), inList))
	require.False(t, ExprIsZonemappable(ctx.GetContext(), colInList))

	// ReplaceFoldExpr must not replace an IN Expr_List containing STR_TO_DATE with Expr_Fold.
	var exes []colexec.ExpressionExecutor
	defer func() {
		for _, exe := range exes {
			exe.Free()
		}
	}()
	inExprCopy := DeepCopyExpr(colInList)
	canFold, err := ReplaceFoldExpr(ctx.GetProcess(), inExprCopy, &exes)
	require.NoError(t, err)
	require.False(t, canFold)
	require.Empty(t, exes)
	require.NotNil(t, inExprCopy.GetF().Args[1].GetList(), "diagnostic IN list must stay unfolded for row execution")

	// Valid constant STR_TO_DATE folds to a plain literal, preserving scan-bound optimization.
	validStd, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{
		sval("2024-01-02"), sval("%Y-%m-%d"),
	})
	require.NoError(t, err)
	foldedValid, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(validStd), ctx.GetProcess(), false, true)
	require.NoError(t, err)
	require.NotNil(t, foldedValid.GetLit())
	require.True(t, function.IsRuntimeConstant(foldedValid))
	colEqFoldedValid, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{
		DeepCopyExpr(dateCol), foldedValid,
	})
	require.NoError(t, err)
	require.True(t, ExprIsZonemappable(ctx.GetContext(), colEqFoldedValid))

	// End-to-end BuildPlan verification: invalid STR_TO_DATE filters must stay out
	// of BlockFilterList, while valid constant STR_TO_DATE still pushes down.
	table := &planpb.TableDef{
		TblId: 49201,
		Name:  "dt_diag_probe",
		Cols: []*planpb.ColDef{
			{
				ColId:   0,
				Name:    "id",
				Typ:     planpb.Type{Id: int32(types.T_int64), NotNullable: true},
				Primary: true,
			},
			{
				ColId: 1,
				Name:  "d",
				Typ:   planpb.Type{Id: int32(types.T_datetime)},
			},
			{
				ColId: 2,
				Name:  "raw",
				Typ:   planpb.Type{Id: int32(types.T_varchar), Width: 64},
			},
		},
		Pkey: &planpb.PrimaryKeyDef{
			Names:       []string{"id"},
			PkeyColName: "id",
		},
	}
	ctx.tables[table.Name] = table
	ctx.objects[table.Name] = &planpb.ObjectRef{Obj: int64(table.TblId), ObjName: table.Name, SchemaName: "tpch"}

	for _, tc := range []struct {
		name            string
		sql             string
		wantBlockFilter bool
	}{
		{
			name:            "zero_col_invalid_is_null_not_in_block_filter",
			sql:             "select id from dt_diag_probe where str_to_date('2024-02-31', '%Y-%m-%d') is null",
			wantBlockFilter: false,
		},
		{
			name:            "nested_cast_invalid_not_in_block_filter",
			sql:             "select id from dt_diag_probe where d = cast(str_to_date('2024-02-31', '%Y-%m-%d') as datetime)",
			wantBlockFilter: false,
		},
		{
			name:            "in_list_invalid_not_in_block_filter",
			sql:             "select id from dt_diag_probe where d in (str_to_date('2024-02-31', '%Y-%m-%d'))",
			wantBlockFilter: false,
		},
		{
			name:            "valid_folded_cast_still_in_block_filter",
			sql:             "select id from dt_diag_probe where d = cast(str_to_date('2024-01-02', '%Y-%m-%d') as datetime)",
			wantBlockFilter: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)

			foundScan := false
			for _, node := range built.GetQuery().Nodes {
				if node.NodeType != planpb.Node_TABLE_SCAN {
					continue
				}
				foundScan = true
				require.NotEmpty(t, node.FilterList)
				if tc.wantBlockFilter {
					require.NotEmpty(t, node.BlockFilterList)
				} else {
					require.Empty(t, node.BlockFilterList)
				}
			}
			require.True(t, foundScan)
		})
	}

	// Disjunction optimizer must preserve left-to-right arm order when an OR
	// branch contains row-scoped diagnostics (e.g., STR_TO_DATE).
	t.Run("or_preserves_short_circuit_arm_order", func(t *testing.T) {
		stmt, err := mysql.ParseOne(ctx.GetContext(),
			"select id from dt_diag_probe where (id = 1) or (str_to_date(raw, '%Y-%m-%d') is not null)", 1)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := BuildPlan(ctx, stmt, false)
		require.NoError(t, err)

		foundOr := false
		for _, node := range built.GetQuery().Nodes {
			if node.NodeType != planpb.Node_TABLE_SCAN {
				continue
			}
			require.Empty(t, node.BlockFilterList)
			require.Len(t, node.FilterList, 1)
			orFn := node.FilterList[0].GetF()
			require.NotNil(t, orFn)
			require.Equal(t, "or", orFn.Func.ObjName)
			require.Len(t, orFn.Args, 2)
			require.Equal(t, "=", orFn.Args[0].GetF().GetFunc().GetObjName(), "short-circuit guard must stay first")
			require.Equal(t, "isnotnull", orFn.Args[1].GetF().GetFunc().GetObjName(), "diagnostic branch must stay second")
			foundOr = true
		}
		require.True(t, foundOr)
	})
}

func TestStrToDatePlannerOrderAndRepeatGuards(t *testing.T) {
	sval := func(v string) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: v}}},
		}
	}

	makeOrderTable := func(tblID uint64, name string) *planpb.TableDef {
		return &planpb.TableDef{
			TblId: tblID,
			Name:  name,
			Cols: []*planpb.ColDef{
				{ColId: 0, Name: "id", Typ: planpb.Type{Id: int32(types.T_int64), NotNullable: true}, Primary: true},
				{ColId: 1, Name: "raw", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 64}},
			},
			Name2ColIndex: map[string]int32{"id": 0, "raw": 1},
			Pkey:          &planpb.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		}
	}

	t.Run("sort_filter_list_preserves_guard_before_str_to_date", func(t *testing.T) {
		for _, withStats := range []bool{true, false} {
			modeName := "with_stats"
			if !withStats {
				modeName = "no_stats"
			}
			for _, tc := range []struct {
				name      string
				sql       string
				wantFirst string
				wantLast  string
			}{
				{
					name:      "like_before_invalid_str_to_date_is_null",
					sql:       "select raw from r3_order_t where raw like '%needle%' and str_to_date(raw, '%Y-%m-%d') is null",
					wantFirst: "like",
					wantLast:  "isnull",
				},
				{
					name:      "like_before_trailing_str_to_date_is_not_null",
					sql:       "select raw from r3_order_t where raw like '%xyz%' and str_to_date(raw, '%Y-%m-%d') is not null",
					wantFirst: "like",
					wantLast:  "isnotnull",
				},
				{
					name:      "str_to_date_before_like_preserved",
					sql:       "select raw from r3_order_t where str_to_date(raw, '%Y-%m-%d') is null and raw like '%needle%'",
					wantFirst: "isnull",
					wantLast:  "like",
				},
			} {
				t.Run(modeName+"/"+tc.name, func(t *testing.T) {
					mock := NewMockCompilerContext(false)
					tbl := makeOrderTable(49301, "r3_order_t")
					mock.tables[tbl.Name] = tbl
					mock.objects[tbl.Name] = &planpb.ObjectRef{Obj: int64(tbl.TblId), ObjName: tbl.Name, SchemaName: "tpch"}
					var compCtx CompilerContext = mock
					if withStats {
						compCtx = &zoneMapStatsTestCompilerContext{
							MockCompilerContext: mock,
							stats: &statsinfo.StatsInfo{
								TableCnt:    60000,
								BlockNumber: 9,
								ShuffleRangeMap: map[string]*statsinfo.ShuffleRange{
									"id":  {Overlap: 1},
									"raw": {Overlap: 1},
								},
							},
						}
					}

					stmt, err := mysql.ParseOne(compCtx.GetContext(), tc.sql, 1)
					require.NoError(t, err)
					defer stmt.Free()
					built, err := BuildPlan(compCtx, stmt, false)
					require.NoError(t, err)

					foundScan := false
					for _, node := range built.GetQuery().Nodes {
						if node.NodeType != planpb.Node_TABLE_SCAN {
							continue
						}
						foundScan = true
						require.Empty(t, node.BlockFilterList)
						require.Len(t, node.FilterList, 2)
						require.Equal(t, tc.wantFirst, node.FilterList[0].GetF().GetFunc().GetObjName())
						require.Equal(t, tc.wantLast, node.FilterList[1].GetF().GetFunc().GetObjName())
					}
					require.True(t, foundScan)
				})
			}
		}
	})

	t.Run("normalize_column_domain_and_distributivity_preserve_diagnostics", func(t *testing.T) {
		ctx := NewMockCompilerContext(true)
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
		tag := builder.genNewBindTag()
		kCol := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, tag, 0)
		rawCol := GetColExpr(planpb.Type{Id: int32(types.T_varchar), Width: 64}, tag, 1)

		inList := &planpb.Expr{
			Typ: kCol.Typ,
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{
				MakePlan2Int64ConstExprWithType(1),
				MakePlan2Int64ConstExprWithType(2),
			}}},
		}
		kIn, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "in", []*planpb.Expr{DeepCopyExpr(kCol), inList})
		require.NoError(t, err)
		kNeq, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "<>", []*planpb.Expr{DeepCopyExpr(kCol), MakePlan2Int64ConstExprWithType(2)})
		require.NoError(t, err)
		std, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{DeepCopyExpr(rawCol), sval("%Y-%m-%d")})
		require.NoError(t, err)
		stdIsNull, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{std})
		require.NoError(t, err)

		// Domain merge must not move merged k=1 behind the diagnostic conjunct.
		filters := []*planpb.Expr{kIn, kNeq, stdIsNull}
		got := builder.normalizeColumnDomain(filters)
		require.Len(t, got, 3)
		require.Equal(t, "isnull", got[2].GetF().GetFunc().GetObjName())

		// Distributivity must not factor a cross-input common predicate ahead of a diagnostic OR arm.
		otherTag := builder.genNewBindTag()
		otherCol := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, otherTag, 0)
		kEq1, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(kCol), MakePlan2Int64ConstExprWithType(1)})
		require.NoError(t, err)
		otherEq2, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(otherCol), MakePlan2Int64ConstExprWithType(2)})
		require.NoError(t, err)
		leftArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(stdIsNull), DeepCopyExpr(kEq1)})
		require.NoError(t, err)
		rightArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{otherEq2, DeepCopyExpr(kEq1)})
		require.NoError(t, err)
		require.Equal(t, int32(-1), HasColExpr(rightArm, -1), "cross-input right arm reaches factoring branch")
		orExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{leftArm, rightArm})
		require.NoError(t, err)
		dist := applyDistributivity(ctx.GetContext(), DeepCopyExpr(orExpr))
		require.Equal(t, "or", dist.GetF().GetFunc().GetObjName())
	})

	t.Run("apply_distributivity_preserves_row_scoped_diagnostics_and_sequence_keys", func(t *testing.T) {
		ctx := NewMockCompilerContext(true)
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
		leftTag := builder.genNewBindTag()
		rightTag := builder.genNewBindTag()

		lkCol := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, leftTag, 0)
		laCol := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, leftTag, 1)
		lRawCol := GetColExpr(planpb.Type{Id: int32(types.T_varchar), Width: 64}, leftTag, 2)
		rnCol := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, rightTag, 0)
		rbCol := GetColExpr(planpb.Type{Id: int32(types.T_int64)}, rightTag, 1)
		rRawCol := GetColExpr(planpb.Type{Id: int32(types.T_varchar), Width: 64}, rightTag, 2)

		joinEq, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(lkCol), DeepCopyExpr(rnCol)})
		require.NoError(t, err)
		otherJoinEq, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(laCol), DeepCopyExpr(rbCol)})
		require.NoError(t, err)
		laEq1, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(laCol), MakePlan2Int64ConstExprWithType(1)})
		require.NoError(t, err)

		makeNextvalCmp := func(seq, op string) *planpb.Expr {
			nv, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), "nextval", []*planpb.Expr{sval(seq)})
			require.NoError(t, bindErr)
			casted, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), "cast", []*planpb.Expr{
				nv,
				{Typ: planpb.Type{Id: int32(types.T_int64)}, Expr: &planpb.Expr_T{T: &planpb.TargetType{}}},
			})
			require.NoError(t, bindErr)
			cmp, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), op, []*planpb.Expr{casted, MakePlan2Int64ConstExprWithType(0)})
			require.NoError(t, bindErr)
			return cmp
		}
		makeStdPred := func(col *planpb.Expr, fn string) *planpb.Expr {
			std, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{DeepCopyExpr(col), sval("%Y-%m-%d")})
			require.NoError(t, bindErr)
			pred, bindErr := BindFuncExprImplByPlanExpr(ctx.GetContext(), fn, []*planpb.Expr{std})
			require.NoError(t, bindErr)
			return pred
		}

		// 1. Sequence row-values (#34799): (l.k=r.n AND nextval<0) OR (l.k=r.n AND nextval<0)
		// must extract common l.k=r.n while retaining both nextval calls.
		lSeqArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), makeNextvalCmp("or_seq", "<")})
		require.NoError(t, err)
		rSeqArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), makeNextvalCmp("or_seq", "<")})
		require.NoError(t, err)
		seqOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{lSeqArm, rSeqArm})
		require.NoError(t, err)
		distSeq := applyDistributivity(ctx.GetContext(), DeepCopyExpr(seqOr))
		require.Equal(t, "and", distSeq.GetF().GetFunc().GetObjName())
		require.Equal(t, "=", distSeq.GetF().Args[0].GetF().GetFunc().GetObjName())
		remOr := distSeq.GetF().Args[1].GetF()
		require.NotNil(t, remOr)
		require.Equal(t, "or", remOr.Func.ObjName)
		require.Equal(t, "<", remOr.Args[0].GetF().GetFunc().GetObjName())
		require.Equal(t, "<", remOr.Args[1].GetF().GetFunc().GetObjName())

		// 2. Leading common join key with STR_TO_DATE must NOT be factored because
		// an UNKNOWN common predicate would let a TRUE left arm suppress right diagnostics.
		lDiagArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), makeStdPred(lRawCol, "isnull")})
		require.NoError(t, err)
		rDiagArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), makeStdPred(rRawCol, "isnotnull")})
		require.NoError(t, err)
		diagOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{lDiagArm, rDiagArm})
		require.NoError(t, err)
		distDiag := applyDistributivity(ctx.GetContext(), DeepCopyExpr(diagOr))
		require.Equal(t, "or", distDiag.GetF().GetFunc().GetObjName())

		// 3. Wrapped inside IS NULL (Reproduction A): inner diagnostic OR must stay unfactored.
		wrappedDiagOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{DeepCopyExpr(diagOr)})
		require.NoError(t, err)
		distWrappedDiag := applyDistributivity(ctx.GetContext(), DeepCopyExpr(wrappedDiagOr))
		require.Equal(t, "isnull", distWrappedDiag.GetF().GetFunc().GetObjName())
		require.Equal(t, "or", distWrappedDiag.GetF().Args[0].GetF().GetFunc().GetObjName())

		// 4. Mixed NEXTVAL + STR_TO_DATE under IS NULL (Reproduction B): must stay unfactored
		// so the sequence-only arm does not fall under a diagnostic-masked outer AND.
		lSeqGtArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), makeNextvalCmp("mix_seq", ">")})
		require.NoError(t, err)
		mixedSeqDiagOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{lSeqGtArm, DeepCopyExpr(rDiagArm)})
		require.NoError(t, err)
		wrappedMixedOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{mixedSeqDiagOr})
		require.NoError(t, err)
		distWrappedMixed := applyDistributivity(ctx.GetContext(), DeepCopyExpr(wrappedMixedOr))
		require.Equal(t, "isnull", distWrappedMixed.GetF().GetFunc().GetObjName())
		require.Equal(t, "or", distWrappedMixed.GetF().Args[0].GetF().GetFunc().GetObjName())

		// 5. Nested 3-way OR trees with diagnostics in either the inner or outer arm
		// must leave both outer and inner OR nodes unfactored.
		thirdDiagArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), makeStdPred(lRawCol, "isnull")})
		require.NoError(t, err)
		nestedAllDiag, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{DeepCopyExpr(diagOr), thirdDiagArm})
		require.NoError(t, err)
		distNestedAllDiag := applyDistributivity(ctx.GetContext(), DeepCopyExpr(nestedAllDiag))
		require.Equal(t, "or", distNestedAllDiag.GetF().GetFunc().GetObjName())
		require.Equal(t, "or", distNestedAllDiag.GetF().Args[0].GetF().GetFunc().GetObjName())

		// Inner OR is sequence-only while 3rd arm carries STR_TO_DATE: outer guard fires before recursing.
		nestedOuterDiag, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{DeepCopyExpr(seqOr), DeepCopyExpr(rDiagArm)})
		require.NoError(t, err)
		distNestedOuterDiag := applyDistributivity(ctx.GetContext(), DeepCopyExpr(nestedOuterDiag))
		require.Equal(t, "or", distNestedOuterDiag.GetF().GetFunc().GetObjName())
		require.Equal(t, "or", distNestedOuterDiag.GetF().Args[0].GetF().GetFunc().GetObjName())

		// Inner OR has STR_TO_DATE in arm 1 while arm 2 and 3 are sequence-only.
		nestedInnerDiagArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{DeepCopyExpr(lDiagArm), DeepCopyExpr(rSeqArm)})
		require.NoError(t, err)
		nestedInnerDiag, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{nestedInnerDiagArm, DeepCopyExpr(rSeqArm)})
		require.NoError(t, err)
		distNestedInnerDiag := applyDistributivity(ctx.GetContext(), DeepCopyExpr(nestedInnerDiag))
		require.Equal(t, "or", distNestedInnerDiag.GetF().GetFunc().GetObjName())
		require.Equal(t, "or", distNestedInnerDiag.GetF().Args[0].GetF().GetFunc().GetObjName())

		// 6. Top-level AND combining a non-diagnostic sequence OR with a sibling STR_TO_DATE
		// still extracts the sequence OR's common join key.
		topAndWithDiagSibling, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(seqOr), makeStdPred(lRawCol, "isnull")})
		require.NoError(t, err)
		distTopAnd := applyDistributivity(ctx.GetContext(), DeepCopyExpr(topAndWithDiagSibling))
		require.Equal(t, "and", distTopAnd.GetF().GetFunc().GetObjName())
		require.Equal(t, "and", distTopAnd.GetF().Args[0].GetF().GetFunc().GetObjName())
		require.Equal(t, "=", distTopAnd.GetF().Args[0].GetF().Args[0].GetF().GetFunc().GetObjName())
		require.Equal(t, "isnull", distTopAnd.GetF().Args[1].GetF().GetFunc().GetObjName())

		// 7. Common key AFTER sensitive STR_TO_DATE predicate in right arm stays unfactored.
		lPureArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), DeepCopyExpr(laEq1)})
		require.NoError(t, err)
		rAfterDiagArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{makeStdPred(rRawCol, "isnull"), DeepCopyExpr(joinEq)})
		require.NoError(t, err)
		rightSensitiveOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{lPureArm, rAfterDiagArm})
		require.NoError(t, err)
		distRightSensitive := applyDistributivity(ctx.GetContext(), DeepCopyExpr(rightSensitiveOr))
		require.Equal(t, "or", distRightSensitive.GetF().GetFunc().GetObjName())

		// 8. Duplicate leading common predicate in sequence OR matches only once.
		lDupInner, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), DeepCopyExpr(joinEq)})
		require.NoError(t, err)
		lDupArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{lDupInner, makeNextvalCmp("or_seq", "<")})
		require.NoError(t, err)
		dupOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{lDupArm, DeepCopyExpr(rSeqArm)})
		require.NoError(t, err)
		distDup := applyDistributivity(ctx.GetContext(), DeepCopyExpr(dupOr))
		require.Equal(t, "and", distDup.GetF().GetFunc().GetObjName())
		require.Equal(t, "or", distDup.GetF().Args[1].GetF().GetFunc().GetObjName())
		require.Equal(t, "and", distDup.GetF().Args[1].GetF().Args[0].GetF().GetFunc().GetObjName())

		// 9. Absorption with sensitive sequence arm must not discard the sensitive arm;
		// pure absorption simplifies X OR (X AND Y) => X; disjoint pure keys stay OR.
		absorbSeqOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{DeepCopyExpr(joinEq), DeepCopyExpr(rSeqArm)})
		require.NoError(t, err)
		distAbsorbSeq := applyDistributivity(ctx.GetContext(), DeepCopyExpr(absorbSeqOr))
		require.Equal(t, "or", distAbsorbSeq.GetF().GetFunc().GetObjName())

		rPureAbsorbArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(joinEq), DeepCopyExpr(otherJoinEq)})
		require.NoError(t, err)
		pureAbsorbOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{DeepCopyExpr(joinEq), rPureAbsorbArm})
		require.NoError(t, err)
		distPureAbsorb := applyDistributivity(ctx.GetContext(), DeepCopyExpr(pureAbsorbOr))
		require.Equal(t, "=", distPureAbsorb.GetF().GetFunc().GetObjName())

		rDisjointArm, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "and", []*planpb.Expr{DeepCopyExpr(otherJoinEq), makeNextvalCmp("or_seq", "<")})
		require.NoError(t, err)
		disjointOr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "or", []*planpb.Expr{DeepCopyExpr(lSeqArm), rDisjointArm})
		require.NoError(t, err)
		distDisjoint := applyDistributivity(ctx.GetContext(), DeepCopyExpr(disjointOr))
		require.Equal(t, "or", distDisjoint.GetF().GetFunc().GetObjName())
	})

	t.Run("build_plan_extracts_hash_join_key_for_sequence_or_predicates", func(t *testing.T) {
		ctx := NewMockCompilerContext(false)
		srcTbl := &planpb.TableDef{
			TblId: 49311,
			Name:  "seq_src_plan",
			Cols: []*planpb.ColDef{
				{ColId: 0, Name: "k", Typ: planpb.Type{Id: int32(types.T_int32), NotNullable: true}, Primary: true},
			},
			Name2ColIndex: map[string]int32{"k": 0},
			Pkey:          &planpb.PrimaryKeyDef{Names: []string{"k"}, PkeyColName: "k"},
		}
		dstTbl := &planpb.TableDef{
			TblId: 49312,
			Name:  "seq_dst_plan",
			Cols: []*planpb.ColDef{
				{ColId: 0, Name: "k", Typ: planpb.Type{Id: int32(types.T_int32), NotNullable: true}, Primary: true},
				{ColId: 1, Name: "n", Typ: planpb.Type{Id: int32(types.T_int64)}},
			},
			Name2ColIndex: map[string]int32{"k": 0, "n": 1},
			Pkey:          &planpb.PrimaryKeyDef{Names: []string{"k"}, PkeyColName: "k"},
		}
		ctx.tables[srcTbl.Name] = srcTbl
		ctx.objects[srcTbl.Name] = &planpb.ObjectRef{Obj: int64(srcTbl.TblId), ObjName: srcTbl.Name, SchemaName: "tpch"}
		ctx.tables[dstTbl.Name] = dstTbl
		ctx.objects[dstTbl.Name] = &planpb.ObjectRef{Obj: int64(dstTbl.TblId), ObjName: dstTbl.Name, SchemaName: "tpch"}

		for _, tc := range []struct {
			name string
			sql  string
		}{
			{
				name: "inner_join_or_seq",
				sql: "select count(*) as n from seq_src_plan l join seq_dst_plan r on " +
					"(l.k=r.n and cast(nextval('or_seq') as signed)<0) or (l.k=r.n and cast(nextval('or_seq') as signed)<0)",
			},
			{
				name: "left_join_elim_seq",
				sql: "select count(*) as n from seq_src_plan l left join seq_src_plan r on " +
					"(l.k=r.k and cast(nextval('elim_seq') as signed)<0) or (l.k=r.k and cast(nextval('elim_seq') as signed)<0)",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stmt, err := mysql.ParseOne(ctx.GetContext(), tc.sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				built, err := BuildPlan(ctx, stmt, false)
				require.NoError(t, err)

				foundJoin := false
				for _, node := range built.GetQuery().Nodes {
					if node.NodeType != planpb.Node_JOIN {
						continue
					}
					foundJoin = true
					hasEquiKey := false
					for _, cond := range node.OnList {
						if HashJoinKeySide(cond) >= 0 {
							hasEquiKey = true
							break
						}
					}
					require.True(t, hasEquiKey, "leading common equality key must be extracted as hash join key; OnList=%v", node.OnList)
				}
				require.True(t, foundJoin)
			})
		}
	})

	t.Run("repeat_and_subquery_guards_reject_row_scoped_diagnostics", func(t *testing.T) {
		ctx := NewMockCompilerContext(true)
		invalidStd, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{
			sval("2024-02-31"), sval("%Y-%m-%d"),
		})
		require.NoError(t, err)
		wrappedIsNull, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{DeepCopyExpr(invalidStd)})
		require.NoError(t, err)
		inList := &planpb.Expr{
			Typ:  invalidStd.Typ,
			Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{DeepCopyExpr(invalidStd)}}},
		}

		require.True(t, exprMayChangeWhenRepeated(invalidStd))
		require.True(t, exprMayChangeWhenRepeated(wrappedIsNull))
		require.True(t, exprMayChangeWhenRepeated(inList))
		require.True(t, scalarResultMayChangeWhenRepeated(wrappedIsNull))
		// Guarded correlated scalar projection lifting evaluates once per matched row behind CASE.
		require.True(t, scalarProjectionLiftable(wrappedIsNull))
		require.False(t, paginationPreservableExpr(wrappedIsNull))
		require.False(t, canDiscardProjection(wrappedIsNull, false))
		require.False(t, queryPublicationExprIsTotalWithParams(wrappedIsNull, nil))
		require.True(t, vectorCandidateExprUnsafe(wrappedIsNull))

		// Positive control: a warning-free folded literal stays repeatable.
		validStd, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{
			sval("2024-01-02"), sval("%Y-%m-%d"),
		})
		require.NoError(t, err)
		folded, err := ConstantFold(batch.EmptyForConstFoldBatch, DeepCopyExpr(validStd), ctx.GetProcess(), false, true)
		require.NoError(t, err)
		require.NotNil(t, folded.GetLit())
		require.False(t, exprMayChangeWhenRepeated(folded))
		require.False(t, scalarResultMayChangeWhenRepeated(folded))
	})

	t.Run("apply_extra_filters_on_index_does_not_duplicate_diagnostic_residual", func(t *testing.T) {
		ctx := NewMockCompilerContext(true)
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
		scanTag := builder.genNewBindTag()
		indexTag := builder.genNewBindTag()

		intType := planpb.Type{Id: int32(types.T_int32), NotNullable: true}
		table := &planpb.TableDef{
			TblId: 49302,
			Name:  "r3_dup_t",
			Cols: []*planpb.ColDef{
				{ColId: 0, Name: "id", Typ: intType, Primary: true},
				{ColId: 1, Name: "k", Typ: intType},
				{ColId: 2, Name: "payload", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 64}},
			},
			Name2ColIndex: map[string]int32{"id": 0, "k": 1, "payload": 2},
			Pkey:          &planpb.PrimaryKeyDef{Names: []string{"id"}, PkeyColName: "id"},
		}
		idxDef := &planpb.IndexDef{
			IndexName:      "uk_k",
			Unique:         true,
			TableExist:     true,
			IndexTableName: "__mo_index_unique_r3_dup_t_uk_k",
			Parts:          []string{"k"},
		}
		idxTable := &planpb.TableDef{
			Name: idxDef.IndexTableName,
			Cols: []*planpb.ColDef{
				{ColId: 0, Name: catalog.IndexTableIndexColName, Typ: intType},
				{ColId: 1, Name: catalog.IndexTablePrimaryColName, Typ: intType},
			},
			Name2ColIndex: map[string]int32{
				catalog.IndexTableIndexColName:   0,
				catalog.IndexTablePrimaryColName: 1,
			},
		}

		kCol := GetColExpr(intType, scanTag, 1)
		eq, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(kCol), makePlan2Int32ConstExprWithType(7)})
		require.NoError(t, err)
		invalidStd, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{sval("2024-02-31"), sval("%Y-%m-%d")})
		require.NoError(t, err)
		diagResidual, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{invalidStd})
		require.NoError(t, err)
		pureResidual, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">", []*planpb.Expr{DeepCopyExpr(kCol), makePlan2Int32ConstExprWithType(0)})
		require.NoError(t, err)

		scan := &planpb.Node{
			NodeType:    planpb.Node_TABLE_SCAN,
			BindingTags: []int32{scanTag},
			TableDef:    table,
			FilterList:  []*planpb.Expr{eq, diagResidual, pureResidual},
		}
		idxScan := &planpb.Node{
			NodeType:    planpb.Node_TABLE_SCAN,
			BindingTags: []int32{indexTag},
			TableDef:    idxTable,
			FilterList:  []*planpb.Expr{builder.replaceEqualCondition(idxDef, scan.FilterList, []int32{0}, indexTag, idxTable)},
		}

		builder.applyExtraFiltersOnIndex(idxDef, scan, idxScan, []int32{0})
		// Base scan retains all 3 predicates; index scan copies only pure k > 0, never STR_TO_DATE IS NULL.
		require.Len(t, scan.FilterList, 3)
		require.Len(t, idxScan.FilterList, 2)
		require.Equal(t, "=", idxScan.FilterList[0].GetF().GetFunc().GetObjName())
		require.Equal(t, ">", idxScan.FilterList[1].GetF().GetFunc().GetObjName())
	})

	t.Run("check_index_filter_rejects_diagnostic_in_and_between", func(t *testing.T) {
		ctx := NewMockCompilerContext(true)
		dtCol := GetColExpr(planpb.Type{Id: int32(types.T_datetime), Scale: 6}, 0, 1)
		param := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_any)}, Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}}
		dynStd, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{sval("2024-02-31"), param})
		require.NoError(t, err)

		betweenExpr, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "between", []*planpb.Expr{
			DeepCopyExpr(dtCol), DeepCopyExpr(dynStd), DeepCopyExpr(dynStd),
		})
		require.NoError(t, err)
		kind, _ := checkIndexFilter(betweenExpr.GetF())
		require.Equal(t, UnsupportedIndexCondition, kind)

		inFn, err := function.GetFunctionByName(ctx.GetContext(), "in", []types.Type{types.T_datetime.ToType(), types.T_datetime.ToType()})
		require.NoError(t, err)
		inExpr := &planpb.Expr{
			Typ: planpb.Type{Id: int32(types.T_bool)},
			Expr: &planpb.Expr_F{F: &planpb.Function{
				Func: &planpb.ObjectRef{Obj: inFn.GetEncodedOverloadID(), ObjName: "in"},
				Args: []*planpb.Expr{
					DeepCopyExpr(dtCol),
					{Typ: dtCol.Typ, Expr: &planpb.Expr_List{List: &planpb.ExprList{List: []*planpb.Expr{DeepCopyExpr(dynStd)}}}},
				},
			}},
		}
		kind, _ = checkIndexFilter(inExpr.GetF())
		require.Equal(t, UnsupportedIndexCondition, kind)
	})
}

func TestStrToDateCompositeKeyRangeOrderPreserved(t *testing.T) {
	sval := func(v string) *planpb.Expr {
		return &planpb.Expr{
			Typ:  planpb.Type{Id: int32(types.T_varchar), Width: int32(len(v))},
			Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: v}}},
		}
	}

	makeCompositeTable := func() *planpb.TableDef {
		return &planpb.TableDef{
			TblId: 49401,
			Name:  "r4_range_order_t",
			Cols: []*planpb.ColDef{
				{ColId: 0, Name: "a", Typ: planpb.Type{Id: int32(types.T_int64), NotNullable: true}},
				{ColId: 1, Name: "b", Typ: planpb.Type{Id: int32(types.T_int64), NotNullable: true}},
				{ColId: 2, Name: "raw", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 64}},
				{ColId: 3, Name: catalog.CPrimaryKeyColName, Typ: planpb.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}, Hidden: true, Primary: true},
			},
			Name2ColIndex: map[string]int32{
				"a":                        0,
				"b":                        1,
				"raw":                      2,
				catalog.CPrimaryKeyColName: 3,
			},
			Pkey: &planpb.PrimaryKeyDef{
				PkeyColName: catalog.CPrimaryKeyColName,
				Names:       []string{"a", "b"},
			},
		}
	}

	t.Run("direct_doMergeFiltersOnCompositeKey_preserves_range_guards_around_diagnostic", func(t *testing.T) {
		ctx := NewMockCompilerContext(true)
		builder := NewQueryBuilder(planpb.Query_SELECT, ctx, false, false)
		tag := builder.genNewBindTag()
		tableDef := makeCompositeTable()

		aCol := GetColExpr(planpb.Type{Id: int32(types.T_int64), NotNullable: true}, tag, 0)
		bCol := GetColExpr(planpb.Type{Id: int32(types.T_int64), NotNullable: true}, tag, 1)
		rawCol := GetColExpr(planpb.Type{Id: int32(types.T_varchar), Width: 64}, tag, 2)

		bLe10, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "<=", []*planpb.Expr{DeepCopyExpr(bCol), MakePlan2Int64ConstExprWithType(10)})
		require.NoError(t, err)
		bGe1, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), ">=", []*planpb.Expr{DeepCopyExpr(bCol), MakePlan2Int64ConstExprWithType(1)})
		require.NoError(t, err)
		aEq1, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(aCol), MakePlan2Int64ConstExprWithType(1)})
		require.NoError(t, err)
		bEq5, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "=", []*planpb.Expr{DeepCopyExpr(bCol), MakePlan2Int64ConstExprWithType(5)})
		require.NoError(t, err)
		std, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "str_to_date", []*planpb.Expr{DeepCopyExpr(rawCol), sval("%Y-%m-%d")})
		require.NoError(t, err)
		diag, err := BindFuncExprImplByPlanExpr(ctx.GetContext(), "isnull", []*planpb.Expr{std})
		require.NoError(t, err)

		// Upper guard before diagnostic, lower guard after: must NOT turn upper guard into TRUE or move merged BETWEEN after diagnostic.
		got := builder.doMergeFiltersOnCompositeKey(true, tableDef, tag, DeepCopyExpr(bLe10), DeepCopyExpr(diag), DeepCopyExpr(bGe1))
		require.Len(t, got, 3)
		require.Equal(t, "<=", got[0].GetF().GetFunc().GetObjName())
		require.Equal(t, "isnull", got[1].GetF().GetFunc().GetObjName())
		require.Equal(t, ">=", got[2].GetF().GetFunc().GetObjName())

		// Reversed order: lower guard before diagnostic, upper guard after.
		gotRev := builder.doMergeFiltersOnCompositeKey(true, tableDef, tag, DeepCopyExpr(bGe1), DeepCopyExpr(diag), DeepCopyExpr(bLe10))
		require.Len(t, gotRev, 3)
		require.Equal(t, ">=", gotRev[0].GetF().GetFunc().GetObjName())
		require.Equal(t, "isnull", gotRev[1].GetF().GetFunc().GetObjName())
		require.Equal(t, "<=", gotRev[2].GetF().GetFunc().GetObjName())

		// Compound-key equality after diagnostic must NOT be prepended ahead of diagnostic.
		gotComp := builder.doMergeFiltersOnCompositeKey(true, tableDef, tag, DeepCopyExpr(diag), DeepCopyExpr(aEq1), DeepCopyExpr(bEq5))
		require.Len(t, gotComp, 3)
		require.Equal(t, "isnull", gotComp[0].GetF().GetFunc().GetObjName())
		require.Equal(t, "=", gotComp[1].GetF().GetFunc().GetObjName())
		require.Equal(t, "=", gotComp[2].GetF().GetFunc().GetObjName())

		// Positive control: pure composite-key range pair still coalesces into compound-key lookup.
		gotPure := builder.doMergeFiltersOnCompositeKey(true, tableDef, tag, DeepCopyExpr(aEq1), DeepCopyExpr(bLe10), DeepCopyExpr(bGe1))
		require.GreaterOrEqual(t, len(gotPure), 1)
		require.Equal(t, "between", gotPure[0].GetF().GetFunc().GetObjName())
	})

	t.Run("build_plan_preserves_composite_pk_range_guard_order", func(t *testing.T) {
		ctx := NewMockCompilerContext(false)
		tableDef := makeCompositeTable()
		ctx.tables[tableDef.Name] = tableDef
		ctx.objects[tableDef.Name] = &planpb.ObjectRef{Obj: int64(tableDef.TblId), ObjName: tableDef.Name, SchemaName: "tpch"}

		stmt, err := mysql.ParseOne(ctx.GetContext(),
			"select b from r4_range_order_t where b <= 10 and str_to_date(raw, '%Y-%m-%d') is null and b >= 1", 1)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := BuildPlan(ctx, stmt, false)
		require.NoError(t, err)

		foundScan := false
		for _, node := range built.GetQuery().Nodes {
			if node.NodeType != planpb.Node_TABLE_SCAN {
				continue
			}
			foundScan = true
			require.Len(t, node.FilterList, 3)
			require.Equal(t, "<=", node.FilterList[0].GetF().GetFunc().GetObjName())
			require.Equal(t, "isnull", node.FilterList[1].GetF().GetFunc().GetObjName())
			require.Equal(t, ">=", node.FilterList[2].GetF().GetFunc().GetObjName())
		}
		require.True(t, foundScan)
	})
}
