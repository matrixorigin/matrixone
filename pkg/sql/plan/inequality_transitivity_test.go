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
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func inequalityTestCol(typ types.T, tag int32) *plan.Expr {
	return GetColExpr(plan.Type{Id: int32(typ), NotNullable: true}, tag, 0)
}

func inequalityTestCmp(t *testing.T, op string, a, b *plan.Expr) *plan.Expr {
	expr, err := BindFuncExprImplByPlanExpr(context.Background(), op, []*plan.Expr{a, b})
	require.NoError(t, err)
	return expr
}

func inequalityString(e *plan.Expr) string {
	f := e.GetF()
	return fmt.Sprintf("%d %s %d", f.Args[0].GetCol().RelPos, f.Func.ObjName, f.Args[1].GetCol().RelPos)
}

func TestDeduceInequalityTransitivity(t *testing.T) {
	col := func(tag int32) *plan.Expr { return inequalityTestCol(types.T_int64, tag) }
	for _, tc := range []struct {
		name  string
		conds func() []*plan.Expr
		want  []string
	}{
		{"the BI 11 triangle", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "<", col(1), col(2)), inequalityTestCmp(t, "<", col(2), col(3))}
		}, []string{"1 < 3"}},
		{"a strict step makes the result strict", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "<=", col(1), col(2)), inequalityTestCmp(t, "<", col(2), col(3))}
		}, []string{"1 < 3"}},
		{"no strict step", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "<=", col(1), col(2)), inequalityTestCmp(t, "<=", col(2), col(3))}
		}, []string{"1 <= 3"}},
		{"greater than reads the other way", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, ">", col(3), col(2)), inequalityTestCmp(t, ">=", col(2), col(1))}
		}, []string{"3 > 1"}},
		{"a longer chain", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "<", col(1), col(2)), inequalityTestCmp(t, "<", col(2), col(3)),
				inequalityTestCmp(t, "<", col(3), col(4))}
		}, []string{"1 < 3", "1 < 4", "2 < 4"}},
		{"already known", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "<", col(1), col(2)), inequalityTestCmp(t, "<", col(2), col(3)),
				inequalityTestCmp(t, ">", col(3), col(1))}
		}, nil},
		{"a cycle implies nothing about one column", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "<", col(1), col(2)), inequalityTestCmp(t, "<", col(2), col(1))}
		}, nil},
		{"different types", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "<", col(1), col(2)),
				inequalityTestCmp(t, "<", inequalityTestCol(types.T_int32, 2), inequalityTestCol(types.T_int32, 3))}
		}, nil},
		{"strings are not chained", func() []*plan.Expr {
			s := func(tag int32) *plan.Expr { return inequalityTestCol(types.T_varchar, tag) }
			return []*plan.Expr{inequalityTestCmp(t, "<", s(1), s(2)), inequalityTestCmp(t, "<", s(2), s(3))}
		}, nil},
		{"an equality is not an order", func() []*plan.Expr {
			return []*plan.Expr{inequalityTestCmp(t, "=", col(1), col(2)), inequalityTestCmp(t, "<", col(2), col(3))}
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conds := tc.conds()
			var got []string
			for _, e := range deduceInequalityTransitivity(conds) {
				got = append(got, inequalityString(e))
			}
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

// The deduced comparison is a new expression: changing it leaves the
// conditions it follows from as they were.
func TestDeducedInequalityIsACopy(t *testing.T) {
	a, b, c := inequalityTestCol(types.T_int64, 1), inequalityTestCol(types.T_int64, 2), inequalityTestCol(types.T_int64, 3)
	conds := []*plan.Expr{inequalityTestCmp(t, "<", a, b), inequalityTestCmp(t, "<", b, c)}
	deduced := deduceInequalityTransitivity(conds)
	require.Len(t, deduced, 1)
	deduced[0].GetF().Args[0].GetCol().RelPos = 9
	require.Equal(t, "1 < 2", inequalityString(conds[0]))
	require.Equal(t, "2 < 3", inequalityString(conds[1]))
}
