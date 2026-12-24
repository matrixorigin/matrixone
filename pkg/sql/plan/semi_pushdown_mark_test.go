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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func tagColExpr(tag int32) *plan.Expr {
	return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: tag}}}
}

// A SEMI or ANTI join stays above a join whose own output column one of its
// conditions reads, such as the result of a MARK join (#35909).
func TestExprsReadTags(t *testing.T) {
	eq := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{tagColExpr(3), tagColExpr(18)}}}}
	list := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{tagColExpr(18)}}}}
	require.True(t, exprsReadTags([]*plan.Expr{tagColExpr(1), eq}, []int32{18}))
	require.True(t, exprsReadTags([]*plan.Expr{list}, []int32{18}))
	require.False(t, exprsReadTags([]*plan.Expr{eq}, []int32{7}))
	require.False(t, exprsReadTags([]*plan.Expr{eq}, nil))
}
