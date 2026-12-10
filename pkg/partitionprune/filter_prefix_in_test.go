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

package partitionprune

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestListFilterPrefixInInputEligibility(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	metadata := testStringListMetadata()

	t.Run("constant candidate prunes", func(t *testing.T) {
		rhs := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varbinary)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_Sval{Sval: "a"},
			}},
		}
		targets, canPrune, err := listFilterExpr(proc, 0, testPrefixInExpr(t, rhs), metadata)
		require.NoError(t, err)
		require.True(t, canPrune)
		require.Equal(t, []int{0}, targets)
	})

	t.Run("null candidate prunes to empty", func(t *testing.T) {
		rhs := &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_varbinary)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
		}
		targets, canPrune, err := listFilterExpr(proc, 0, testPrefixInExpr(t, rhs), metadata)
		require.NoError(t, err)
		require.True(t, canPrune)
		require.Empty(t, targets)
	})

	t.Run("row dependent candidate fails open", func(t *testing.T) {
		rhs := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varbinary)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				RelPos: 0, ColPos: 1, Name: "row_candidate",
			}},
		}
		_, canPrune, err := listFilterExpr(proc, 0, testPrefixInExpr(t, rhs), metadata)
		require.NoError(t, err)
		require.False(t, canPrune)
	})

	t.Run("correlated candidate fails open", func(t *testing.T) {
		rhs := &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_varbinary)},
			Expr: &plan.Expr_Corr{Corr: &plan.CorrColRef{
				RelPos: 1, ColPos: 0, Depth: 1,
			}},
		}
		_, canPrune, err := listFilterExprNormalized(proc, 0, testPrefixInExpr(t, rhs), metadata)
		require.NoError(t, err)
		require.False(t, canPrune)
	})
}

func testPrefixInExpr(t *testing.T, rhs *plan.Expr) *plan.Expr {
	lhs := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			RelPos: 0, ColPos: 0, Name: "a",
		}},
	}
	resolved, err := function.GetFunctionByName(context.Background(), "prefix_in", []types.Type{
		types.T_varchar.ToType(), types.T_varbinary.ToType(),
	})
	require.NoError(t, err)
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: getFunctionObjRef(resolved.GetEncodedOverloadID(), "prefix_in"),
			Args: []*plan.Expr{lhs, rhs},
		}},
	}
}

func testStringListMetadata() partition.PartitionMetadata {
	return partition.PartitionMetadata{
		Method: partition.PartitionMethod_List,
		Partitions: []partition.Partition{
			{Position: 0, Expr: testStringListExpr("aa")},
			{Position: 1, Expr: testStringListExpr("bb")},
		},
	}
}

func testStringListExpr(value string) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "in", Obj: 506806140934},
			Args: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_varchar)},
					Expr: &plan.Expr_Col{Col: &plan.ColRef{
						RelPos: 1, ColPos: 0, Name: "a",
					}},
				},
				{
					Typ: plan.Type{Id: int32(types.T_tuple)},
					Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{
						{
							Typ: plan.Type{Id: int32(types.T_varchar)},
							Expr: &plan.Expr_Lit{Lit: &plan.Literal{
								Value: &plan.Literal_Sval{Sval: value},
							}},
						},
					}}},
				},
			},
		}},
	}
}
