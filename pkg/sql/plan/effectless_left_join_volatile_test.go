// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func effectlessLeftJoinStringLiteral(value string) *planpb.Expr {
	return &planpb.Expr{
		Typ: planpb.Type{Id: int32(types.T_varchar), NotNullable: true},
		Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{
			Value: &planpb.Literal_Sval{Sval: value},
		}},
	}
}

func makeEffectlessLeftJoinWithPredicate(predicate *planpb.Expr) *QueryBuilder {
	return &QueryBuilder{qry: &planpb.Query{Nodes: []*planpb.Node{
		{NodeId: 0, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{1}},
		{NodeId: 1, NodeType: planpb.Node_TABLE_SCAN, BindingTags: []int32{2}},
		{
			NodeId: 2, NodeType: planpb.Node_JOIN, JoinType: planpb.Node_LEFT,
			Children: []int32{0, 1}, OnList: []*planpb.Expr{predicate},
			Stats: &planpb.Stats{HashmapStats: &planpb.HashMapStats{HashOnPK: true}},
		},
	}}}
}

func TestEffectlessLeftJoinRetainsVolatileOnPredicate(t *testing.T) {
	nextval, err := BindFuncExprImplByPlanExpr(context.Background(), "nextval", []*planpb.Expr{
		effectlessLeftJoinStringLiteral("s_bug"),
		effectlessLeftJoinStringLiteral("test"),
	})
	require.NoError(t, err)
	require.True(t, ContainsVolatileFunction(nextval))

	predicate, err := BindFuncExprImplByPlanExpr(context.Background(), "=", []*planpb.Expr{
		nextval,
		effectlessLeftJoinStringLiteral("1"),
	})
	require.NoError(t, err)
	builder := makeEffectlessLeftJoinWithPredicate(predicate)
	root := builder.removeEffectlessLeftJoins(2, make(map[int32]int))
	require.Equal(t, int32(2), root, "an effectful ON predicate must keep the join that evaluates it")
}

func TestEffectlessLeftJoinStillRemovesDeterministicPredicate(t *testing.T) {
	builder := makeEffectlessLeftJoinWithPredicate(makeRedundantJoinCondEquality(t, 1, 2))
	root := builder.removeEffectlessLeftJoins(2, make(map[int32]int))
	require.Equal(t, int32(0), root, "a deterministic PK LEFT JOIN should still be removable")
}
