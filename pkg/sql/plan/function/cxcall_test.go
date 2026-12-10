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

package function

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type boundOp struct {
	exec     executeLogicOfOverload
	reset    executeResetOfOverload
	free     executeFreeOfOverload
	retained executeRetainedBytesOfOverload
	ret      types.Type
}

func bindOp(t *testing.T, name string, args []types.Type) boundOp {
	t.Helper()
	bound, err := GetFunctionByName(context.Background(), name, args)
	require.NoError(t, err)
	ov, err := GetFunctionById(context.Background(), bound.GetEncodedOverloadID())
	require.NoError(t, err)
	op := boundOp{ret: bound.GetReturnType()}
	if ov.newOpWithFree != nil {
		op.exec, op.reset, op.free, op.retained = ov.newOpWithFree()
	} else {
		op.exec = ov.newOp()
	}
	return op
}

func runOp(t *testing.T, op boundOp, proc *process.Process, args []*vector.Vector, n int) *vector.Vector {
	t.Helper()
	rs := vector.NewFunctionResultWrapper(op.ret, proc.Mp())
	require.NoError(t, rs.PreExtendAndReset(n))
	require.NoError(t, op.exec(args, rs, proc, n))
	return rs.GetResultVector()
}

// l2_distance_xc and l2_distance_sq_xc agree with their Go counterparts over
// FLAT, CONST and NULL inputs across several batches, keep their SDK buffers
// between batches, and release them on free.
func TestXCallL2DistanceLifecycle(t *testing.T) {
	require.NoError(t, xcall.Load(xcall.SourceTreeSDKPath()), "build the SDK with make")
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return nil, nil })
	mp := proc.Mp()
	const dim = 16

	for _, tc := range []struct{ xc, golang string }{
		{"l2_distance_xc", "l2_distance"},
		{"l2_distance_sq_xc", "l2_distance_sq"},
	} {
		t.Run(tc.xc, func(t *testing.T) {
			typ := types.New(types.T_array_float32, dim, 0)
			args := []types.Type{typ, typ}
			xc := bindOp(t, tc.xc, args)
			ref := bindOp(t, tc.golang, args)
			require.NotNil(t, xc.free, "an XCall builtin must release its SDK buffers")

			for batch, n := range []int{10, 3000, 7} {
				a := vector.NewVec(typ, mp)
				b := vector.NewVec(typ, mp)
				for i := 0; i < n; i++ {
					va := make([]float32, dim)
					vb := make([]float32, dim)
					for j := range va {
						va[j] = float32((i+j+batch)%13) * 0.5
						vb[j] = float32((i*j)%7) - 1
					}
					require.NoError(t, vector.AppendArray(a, va, i%17 == 3, mp))
					require.NoError(t, vector.AppendArray(b, vb, i%23 == 5, mp))
				}
				c, err := vector.NewConstArray(typ, []float32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}, n, mp)
				require.NoError(t, err)

				for _, in := range [][]*vector.Vector{{a, b}, {a, c}, {c, b}} {
					got := runOp(t, xc, proc, in, n)
					want := runOp(t, ref, proc, in, n)
					gv := vector.MustFixedColNoTypeCheck[float64](got)
					wv := vector.MustFixedColNoTypeCheck[float64](want)
					for i := 0; i < n; i++ {
						require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "row %d", i)
						if !want.IsNull(uint64(i)) {
							require.InDelta(t, wv[i], gv[i], 1e-3*math.Max(1, math.Abs(wv[i])), "row %d", i)
						}
					}
					got.Free(mp)
					want.Free(mp)
				}
				require.NotZero(t, xc.retained(), "the SDK keeps its output buffer between batches")
				a.Free(mp)
				b.Free(mp)
				c.Free(mp)
			}

			// A constant NULL argument short-circuits without calling the SDK.
			nullArg := vector.NewConstNull(typ, 4, mp)
			got := runOp(t, xc, proc, []*vector.Vector{nullArg, nullArg}, 4)
			for i := 0; i < 4; i++ {
				require.True(t, got.IsNull(uint64(i)))
			}
			got.Free(mp)
			nullArg.Free(mp)

			require.NoError(t, xc.reset())
			require.NoError(t, xc.free())
			require.Zero(t, xc.retained())
			require.NoError(t, xc.free(), "free twice is harmless")
		})
	}
}

// Vectors of different dimensions are an error from the kernel.
func TestXCallL2DistanceDimMismatch(t *testing.T) {
	require.NoError(t, xcall.Load(xcall.SourceTreeSDKPath()))
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "C", nil })
	mp := proc.Mp()
	typ := types.T_array_float32.ToType()
	xc := bindOp(t, "l2_distance_xc", []types.Type{typ, typ})
	defer func() { _ = xc.free() }()

	a, err := vector.NewConstArray(typ, []float32{1, 2, 3}, 2, mp)
	require.NoError(t, err)
	b, err := vector.NewConstArray(typ, []float32{1, 2}, 2, mp)
	require.NoError(t, err)
	rs := vector.NewFunctionResultWrapper(xc.ret, mp)
	require.NoError(t, rs.PreExtendAndReset(2))
	err = xc.exec([]*vector.Vector{a, b}, rs, proc, 2)
	require.ErrorContains(t, err, "vector dimensions differ")
	rs.Free()
	a.Free(mp)
	b.Free(mp)

	// An unknown runtime is refused before the call.
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "TPU", nil })
	xc2 := bindOp(t, "l2_distance_xc", []types.Type{typ, typ})
	a, err = vector.NewConstArray(typ, []float32{1}, 1, mp)
	require.NoError(t, err)
	rs = vector.NewFunctionResultWrapper(xc2.ret, mp)
	require.NoError(t, rs.PreExtendAndReset(1))
	require.ErrorContains(t, xc2.exec([]*vector.Vector{a, a}, rs, proc, 1), "unsupported xcall runtime")
	rs.Free()
	a.Free(mp)
}
