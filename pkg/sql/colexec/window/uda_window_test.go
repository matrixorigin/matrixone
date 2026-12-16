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

package window

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/udaexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// movingConcat is a concatenating aggregate whose moving definition takes
// the leaving value off the front of the state, and cannot take a "z" off.
func movingConcat(t *testing.T) []byte {
	str := types.T_varchar.ToType()
	typ := plan.Type{Id: int32(str.Oid), Width: str.Width}
	col := func(i int32) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: i}}}
	}
	lit := func(e plan.Literal) *plan.Expr {
		t := typ
		if _, ok := e.Value.(*plan.Literal_I64Val); ok {
			t = plan.Type{Id: int32(types.T_int64)}
		}
		return &plan.Expr{Typ: t, Expr: &plan.Expr_Lit{Lit: &e}}
	}
	call := func(name string, args ...*plan.Expr) *plan.Expr {
		e, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), name, args)
		require.NoError(t, err)
		return e
	}
	empty := lit(plan.Literal{Value: &plan.Literal_Sval{Sval: ""}})
	def := &plan.UdaDefinition{
		Name:       "cat",
		StateTypes: []*plan.Type{&typ},
		Initcond:   []*plan.Expr{empty},
		Sfunc:      []*plan.Expr{call("concat", col(0), col(1))},
		Moving: &plan.UdaDefinition{
			Name:       "cat",
			StateTypes: []*plan.Type{&typ},
			Initcond:   []*plan.Expr{empty},
			Sfunc:      []*plan.Expr{call("concat", col(0), col(1))},
			Invfunc: []*plan.Expr{call("iff",
				call("=", col(1), lit(plan.Literal{Value: &plan.Literal_Sval{Sval: "z"}})),
				lit(plan.Literal{Isnull: true}),
				call("substring", col(0), call("+", call("length", col(1)), lit(plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}))))},
		},
	}
	encoded, err := def.Marshal()
	require.NoError(t, err)
	config, err := (&plan.UdaConfig{Definition: encoded}).Marshal()
	require.NoError(t, err)
	return config
}

// TestUdaMovingWindow slides a frame of a UDA with a moving definition,
// which recomputes the frame when MINVFUNC cannot take a row out, and runs
// the aggregate itself for a frame whose start does not move.
func TestUdaMovingWindow(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	vals := []string{"a", "z", "bc", "d", "z", "z", "e", "fg"}
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	for _, v := range vals {
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(v), false, proc.Mp()))
	}
	bat.SetRowCount(len(vals))
	config := movingConcat(t)

	for _, tc := range []struct {
		frame   *plan.FrameClause
		sliding bool
		want    func(j int) string
	}{
		{makeFiniteCumulativeFrame(2), true, func(j int) string {
			return strings.Join(vals[max(0, j-2):j+1], "")
		}},
		{&plan.FrameClause{
			Type:  plan.FrameClause_ROWS,
			Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
			End:   &plan.FrameBound{Type: plan.FrameBound_CURRENT_ROW},
		}, false, func(j int) string { return strings.Join(vals[:j+1], "") }},
		// The whole partition is evaluated once.
		{&plan.FrameClause{
			Type:  plan.FrameClause_ROWS,
			Start: &plan.FrameBound{Type: plan.FrameBound_PRECEDING, UnBounded: true},
			End:   &plan.FrameBound{Type: plan.FrameBound_FOLLOWING, UnBounded: true},
		}, false, func(int) string { return strings.Join(vals, "") }},
	} {
		spec := makeWindowSpec()
		spec.GetW().Frame = tc.frame
		arg := &Window{
			WinSpecList: []*plan.Expr{spec},
			Aggs: []aggexec.AggFuncExecExpression{aggexec.MakeAggFunctionExpression(aggexec.AggIdOfUda, false,
				[]*plan.Expr{newColExprWithType(0, types.T_varchar.ToType())}, config)},
		}
		prog, err := udaexec.New(proc, config, nil)
		require.NoError(t, err)
		ctr := &container{
			bat:     bat,
			aggVecs: []colexec.ExprEvalVector{{Vec: []*vector.Vector{bat.Vecs[0]}}},
			udas:    []*udaexec.Program{prog},
		}
		require.Equal(t, tc.sliding, ctr.slidingFrame(0, arg))

		result, err := ctr.processAggregateFuncRange(0, arg, proc, 0, bat.RowCount())
		require.NoError(t, err)
		for j := range vals {
			require.Equal(t, tc.want(j), result.GetStringAt(j), "row %d", j)
		}
		require.Nil(t, ctr.runningAgg)
		result.Free(result.MPool())
		ctr.freeFullPartitionResults(proc)
		ctr.freeAggFun()
		ctr.freeUdas()
	}
	bat.Clean(proc.Mp())
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}
