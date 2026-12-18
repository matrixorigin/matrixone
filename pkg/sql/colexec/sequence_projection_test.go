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

package colexec

import (
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestSequenceProjectionBatchAndReset(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := plan.Type{Id: int32(types.T_varchar)}
	seq := &plan.Expr{Typ: typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "s"}}}}
	call := func(name string, args ...*plan.Expr) *plan.Expr {
		t.Helper()
		params := make([]types.Type, len(args))
		for i := range params {
			params[i] = types.T_varchar.ToType()
		}
		fn, err := function.GetFunctionByName(proc.Ctx, name, params)
		require.NoError(t, err)
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: name}, Args: args,
		}}}
	}

	// Simulate a vectorized allocation without a storage engine. Reading
	// before the write requires row order and the preceding row's state.
	for _, before := range []bool{false, true} {
		p := Projection{ProjectList: []*plan.Expr{call("nextval", seq), call("currval", seq)}}
		write, read := 0, 1
		if before {
			p.ProjectList[0], p.ProjectList[1] = p.ProjectList[1], p.ProjectList[0]
			write, read = 1, 0
		} else {
			// A pure wrapper must not turn one allocation into one per row.
			p.ProjectList = append(p.ProjectList, call("concat", seq, call("currval", seq)))
		}
		base := proc.Mp().CurrNB()
		require.NoError(t, p.PrepareProjection(proc))
		calls, value := 0, 0
		for _, size := range []int{4, 2} {
			writer := p.ProjectExecutors[write].(*FunctionExpressionExecutor)
			writer.evalFn = func(_ []*vector.Vector, res vector.FunctionResultWrapper, _ *process.Process, n int, _ *function.FunctionSelectList) error {
				calls++
				dst := vector.MustFunctionResult[types.Varlena](res)
				for range n {
					value++
					if err := dst.AppendBytes([]byte(strconv.Itoa(value)), false); err != nil {
						return err
					}
				}
				return nil
			}
			proc.InsertWarningRowBase = uint64(value + 17)
			rowBase := proc.InsertWarningRowBase
			if before {
				reader := p.ProjectExecutors[read].(*FunctionExpressionExecutor)
				reader.evalFn = func(_ []*vector.Vector, res vector.FunctionResultWrapper, child *process.Process, n int, _ *function.FunctionSelectList) error {
					require.Equal(t, 1, n)
					require.Equal(t, uint64(value+17), child.InsertWarningRowBase)
					return vector.MustFunctionResult[types.Varlena](res).AppendBytes([]byte(strconv.Itoa(value)), false)
				}
			}
			in := batch.NewWithSize(0)
			in.SetRowCount(size)
			start := value
			out, err := p.EvalProjection(in, proc)
			require.NoError(t, err)
			require.Equal(t, rowBase, proc.InsertWarningRowBase)
			for i := 0; i < size; i++ {
				require.Equal(t, strconv.Itoa(start+i+1), string(out.Vecs[write].GetBytesAt(i)))
				want := start + i + 1
				if before {
					want--
				} else {
					require.Equal(t, "s"+strconv.Itoa(want), string(out.Vecs[2].GetBytesAt(i)))
				}
				require.Equal(t, strconv.Itoa(want), string(out.Vecs[read].GetBytesAt(i)))
			}
			p.ResetProjection(proc)
		}
		if before {
			require.Equal(t, 6, calls)
		} else {
			require.Equal(t, 2, calls)
		}
		p.FreeProjection(proc)
		require.Equal(t, base, proc.Mp().CurrNB())
	}
}

func TestSequenceProjectionTemporalScale(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.Base.UnixTime = 1_700_000_000_123_456_000
	base := proc.Mp().CurrNB()

	// Supply the per-row precision directly so the real NOW executor
	// and the accumulator can be tested without a sequence table.
	fn, err := function.GetFunctionByName(proc.Ctx, "now", []types.Type{types.T_int64.ToType()})
	require.NoError(t, err)
	arg := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	exec, err := NewExpressionExecutor(proc, &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_timestamp), Scale: 6},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: fn.GetEncodedOverloadID(), ObjName: "now"}, Args: []*plan.Expr{arg},
		}},
	})
	require.NoError(t, err)
	p := &SequenceProjection{columns: []int{0}, values: make([]*vector.Vector, 1)}
	// Only the second batch needs all six digits, but a consumer may
	// already have taken its output type from the first batch.
	for _, scales := range [][]int64{{1, 2}, {6, 3}, {0}} {
		in := batch.NewWithSize(1)
		in.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		require.NoError(t, vector.AppendFixedList(in.Vecs[0], scales, nil, proc.Mp()))
		in.SetRowCount(len(scales))
		require.NoError(t, p.evalRows(proc, in, []ExpressionExecutor{exec}))
		got := p.values[0]
		require.Equal(t, int32(6), got.GetType().Scale)
		require.Equal(t, len(scales), got.Length())
		values := vector.MustFixedColWithTypeCheck[types.Timestamp](got)
		for i, scale := range scales {
			require.Equal(t, types.UnixNanoToTimestamp(proc.GetUnixTime()).TruncateToScale(int32(scale)), values[i])
		}
		exec.ResetForNextQuery()
		in.Clean(proc.Mp())
	}
	exec.Free()
	p.Free(proc)
	require.Equal(t, base, proc.Mp().CurrNB())
}
