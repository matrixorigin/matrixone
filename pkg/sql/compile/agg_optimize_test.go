// Copyright 2021 Matrix Origin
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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/group"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestCheckAggOptimizeBoolMax(t *testing.T) {
	for _, tc := range []struct {
		name     string
		typ      types.T
		aggs     []string
		notNull  bool
		eligible bool
	}{
		{"nullable max", types.T_bool, []string{"max"}, false, false},
		{"not null max", types.T_bool, []string{"max"}, true, false},
		{"min before max", types.T_bool, []string{"min", "max"}, false, false},
		{"max before min", types.T_bool, []string{"max", "min"}, false, false},
		{"count before max", types.T_bool, []string{"count", "max"}, false, false},
		{"literal count before max", types.T_bool, []string{"literal count", "max"}, false, false},
		{"bool min", types.T_bool, []string{"min"}, false, true},
		{"integer max", types.T_int64, []string{"max"}, false, true},
		{"NULL count after decimal max", types.T_decimal64, []string{"max", "null count"}, false, false},
		{"literal count before decimal max", types.T_decimal64, []string{"literal count", "max"}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &plan.Node{TableDef: &plan.TableDef{Cols: []*plan.ColDef{
				{Seqnum: 3, Typ: plan.Type{Id: int32(tc.typ), NotNullable: tc.notNull}},
			}}}
			for _, name := range tc.aggs {
				if name == "literal count" || name == "null count" {
					lit := &plan.Literal{Isnull: name == "null count"}
					if !lit.Isnull {
						lit.Value = &plan.Literal_I64Val{I64Val: 1}
					}
					node.AggList = append(node.AggList, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "count"},
						Args: []*plan.Expr{{Expr: &plan.Expr_Lit{Lit: lit}}},
					}}})
					continue
				}
				node.AggList = append(node.AggList, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
					Func: &plan.ObjectRef{ObjName: name},
					Args: []*plan.Expr{{Typ: plan.Type{Id: int32(tc.typ)}, Expr: &plan.Expr_Col{
						Col: &plan.ColRef{ColPos: 0},
					}}},
				}}})
			}
			results, resultTypes, columns := checkAggOptimize(node)
			if tc.eligible {
				require.Len(t, results, len(tc.aggs))
				require.Len(t, resultTypes, len(tc.aggs))
				require.Equal(t, map[int]int{0: 3}, columns)
			} else {
				require.Nil(t, results)
				require.Nil(t, resultTypes)
				require.Nil(t, columns)
				if tc.name == "literal count before max" {
					require.Equal(t, "count", node.AggList[0].GetF().Func.ObjName, "回落前不应部分改写聚合")
				}
			}
		})
	}
}

// wantObj: expected overload id after rewrite; 0 means do not assert (e.g. count unchanged).
var wantCountStarObj = function.EncodeOverloadID(int32(function.STARCOUNT), 0)

func TestCheckAggOptimize_CountNotNull(t *testing.T) {
	tests := []struct {
		name              string
		node              *plan.Node
		wantObjName       string
		wantObj           int64 // 0 = skip assert (e.g. count unchanged)
		wantColumnMapSize int
	}{
		{
			name: "COUNT(not_null_col) should rewrite to starcount and set Obj to CountStar",
			node: &plan.Node{
				TableDef: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "id", Seqnum: 0, Typ: plan.Type{NotNullable: true}},
						{Name: "name", Seqnum: 1, Typ: plan.Type{NotNullable: false}},
					},
				},
				AggList: []*plan.Expr{
					{
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "count"},
								Args: []*plan.Expr{
									{
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{ColPos: 0},
										},
									},
								},
							},
						},
					},
				},
			},
			wantObjName:       "starcount",
			wantObj:           wantCountStarObj,
			wantColumnMapSize: 0,
		},
		{
			name: "COUNT(lit) should rewrite to starcount and set Obj to CountStar",
			node: &plan.Node{
				TableDef: &plan.TableDef{Cols: []*plan.ColDef{}},
				AggList: []*plan.Expr{
					{
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "count"},
								Args: []*plan.Expr{
									{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}},
								},
							},
						},
					},
				},
			},
			wantObjName:       "starcount",
			wantObj:           wantCountStarObj,
			wantColumnMapSize: 0,
		},
		{
			name: "COUNT(nullable_col) should not rewrite",
			node: &plan.Node{
				TableDef: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "id", Seqnum: 0, Typ: plan.Type{NotNullable: true}},
						{Name: "name", Seqnum: 1, Typ: plan.Type{NotNullable: false}},
					},
				},
				AggList: []*plan.Expr{
					{
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{ObjName: "count"},
								Args: []*plan.Expr{
									{
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{ColPos: 1},
										},
									},
								},
							},
						},
					},
				},
			},
			wantObjName:       "count",
			wantObj:           0,
			wantColumnMapSize: 1,
		},
		{
			name: "COUNT(DISTINCT not_null_col) should not optimize",
			node: &plan.Node{
				TableDef: &plan.TableDef{
					Cols: []*plan.ColDef{
						{Name: "id", Seqnum: 0, Typ: plan.Type{NotNullable: true}},
					},
				},
				AggList: []*plan.Expr{
					{
						Expr: &plan.Expr_F{
							F: &plan.Function{
								Func: &plan.ObjectRef{
									ObjName: "count",
									Obj:     0,
								},
								Args: []*plan.Expr{
									{
										Expr: &plan.Expr_Col{
											Col: &plan.ColRef{ColPos: 0},
										},
									},
								},
							},
						},
					},
				},
			},
			wantObjName:       "",
			wantObj:           0,
			wantColumnMapSize: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Set Distinct flag if test name contains "DISTINCT"
			if tt.name == "COUNT(DISTINCT not_null_col) should not optimize" {
				tt.node.AggList[0].Expr.(*plan.Expr_F).F.Func.Obj = -9223372036854775808
			}

			partialResults, partialResultTypes, columnMap := checkAggOptimize(tt.node)

			if tt.wantObjName == "" {
				require.Nil(t, partialResults)
				require.Nil(t, partialResultTypes)
				require.Nil(t, columnMap)
			} else {
				require.NotNil(t, partialResults)
				require.NotNil(t, partialResultTypes)
				require.NotNil(t, columnMap)

				actualObjName := tt.node.AggList[0].Expr.(*plan.Expr_F).F.Func.ObjName
				require.Equal(t, tt.wantObjName, actualObjName)
				if tt.wantObj != 0 {
					actualObj := tt.node.AggList[0].Expr.(*plan.Expr_F).F.Func.Obj
					require.Equal(t, tt.wantObj, actualObj, "Obj (overload id) must be CountStar so runtime uses countStarExec")
				}
				require.Equal(t, tt.wantColumnMapSize, len(columnMap))
			}
		})
	}
}

func TestScopeReuseDropsBlockAggregates(t *testing.T) {
	// The next snapshot may have only in-memory rows, so no new partials
	// will overwrite the previous execution's MAX and COUNT.
	merge := &group.MergeGroup{
		PartialResults:     []any{types.Decimal64(42), int64(2)},
		PartialResultTypes: []types.T{types.T_decimal64, types.T_int64},
	}
	scope := &Scope{RootOp: merge}
	require.NoError(t, scope.resetForReuse(&Compile{}))
	require.Nil(t, merge.PartialResults)
	require.Nil(t, merge.PartialResultTypes)
}
