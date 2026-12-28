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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestIntegerAssignment15345(t *testing.T) {
	for _, mode := range []string{"", "STRICT_TRANS_TABLES"} {
		t.Run(mode, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return mode, nil })
			warnings := process.NewWarningDiagnosticBatch(10, true, process.NewWarningDiagnosticBudget(4096))
			proc.SetWarningDiagnosticBatch(warnings)
			defer warnings.Discard()
			src := vector.NewVec(types.T_int64.ToType())
			defer src.Free(proc.Mp())
			for i, v := range []int64{300, -1, 42, 300, 300} {
				require.NoError(t, vector.AppendFixed(src, v, i == 3, proc.Mp()))
			}
			target := types.T_uint8.ToType()
			dst := vector.NewVec(target)
			defer dst.Free(proc.Mp())
			rs := vector.NewFunctionResultWrapper(target, proc.Mp())
			defer rs.Free()
			require.NoError(t, rs.PreExtendAndReset(5))
			sel := &FunctionSelectList{AnyNull: true, SelectList: []bool{true, true, true, true, false}}
			cast := NewAssignCast
			if mode != "" {
				cast = NewAssignIgnoreCast
			}
			require.NoError(t, cast([]*vector.Vector{src, dst}, rs, proc, 5, sel))
			out := vector.GenerateFunctionFixedTypeParameter[uint8](rs.GetResultVector())
			for i, want := range []uint8{255, 0, 42, 0, 0} {
				got, isNull := out.GetValue(uint64(i))
				require.Equal(t, i >= 3, isNull)
				if !isNull {
					require.Equal(t, want, got)
				}
			}
			total, records, budget, charge, _ := warnings.Take()
			defer budget.Release(charge)
			require.EqualValues(t, 2, total)
			for _, rec := range records {
				require.EqualValues(t, 1264, rec.Code)
			}
		})
	}
	t.Run("uint64", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_uint64.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint64(math.MaxUint64), false, proc.Mp()))
		dst := vector.NewVec(types.T_int64.ToType())
		defer dst.Free(proc.Mp())
		rs := vector.NewFunctionResultWrapper(types.T_int64.ToType(), proc.Mp())
		defer rs.Free()
		require.NoError(t, rs.PreExtendAndReset(1))
		require.NoError(t, NewAssignIgnoreCast([]*vector.Vector{src, dst}, rs, proc, 1, nil))
		require.EqualValues(t, math.MaxInt64, vector.GetFixedAtNoTypeCheck[int64](rs.GetResultVector(), 0))
		require.NoError(t, rs.PreExtendAndReset(1))
		require.Error(t, NewStrictCast([]*vector.Vector{src, dst}, rs, proc, 1, nil))
	})
}

func TestIntegerAssignment15345ExactNumericSources(t *testing.T) {
	cases := []struct {
		name         string
		typ          types.Type
		appendValues func(*testing.T, *vector.Vector, *process.Process)
		want         []uint64
		count        uint64
	}{
		{"string", types.T_varchar.ToType(), func(t *testing.T, src *vector.Vector, proc *process.Process) {
			for _, v := range []string{"18446744073709551615", "18446744073709551616", "-1", "18446744073709551614.6", "1e20", "1.4e1"} {
				require.NoError(t, vector.AppendBytes(src, []byte(v), false, proc.Mp()))
			}
		}, []uint64{math.MaxUint64, math.MaxUint64, 0, math.MaxUint64, math.MaxUint64, 14}, 3},
		{"decimal", types.New(types.T_decimal128, 30, 0), func(t *testing.T, src *vector.Vector, proc *process.Process) {
			for _, v := range []string{"18446744073709551615", "18446744073709551616", "-1"} {
				d, err := types.ParseDecimal128(v, 30, 0)
				require.NoError(t, err)
				require.NoError(t, vector.AppendFixed(src, d, false, proc.Mp()))
			}
		}, []uint64{math.MaxUint64, math.MaxUint64, 0}, 2},
		{"double", types.T_float64.ToType(), func(t *testing.T, src *vector.Vector, proc *process.Process) {
			for _, v := range []float64{math.Exp2(64), math.Nextafter(math.Exp2(64), 0), -1} {
				require.NoError(t, vector.AppendFixed(src, v, false, proc.Mp()))
			}
		}, []uint64{math.MaxUint64, math.MaxUint64 - 2047, 0}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			warnings := process.NewWarningDiagnosticBatch(0, true, process.NewWarningDiagnosticBudget(0))
			proc.SetWarningDiagnosticBatch(warnings)
			defer warnings.Discard()
			src := vector.NewVec(tc.typ)
			defer src.Free(proc.Mp())
			tc.appendValues(t, src, proc)
			dst := vector.NewVec(types.T_uint64.ToType())
			defer dst.Free(proc.Mp())
			rs := vector.NewFunctionResultWrapper(types.T_uint64.ToType(), proc.Mp())
			defer rs.Free()
			require.NoError(t, rs.PreExtendAndReset(len(tc.want)))
			require.NoError(t, NewAssignIgnoreCast([]*vector.Vector{src, dst}, rs, proc, len(tc.want), nil))
			require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[uint64](rs.GetResultVector()))
			total, records, _, _, _ := warnings.Take()
			require.Equal(t, tc.count, total)
			require.Empty(t, records)
		})
	}
	t.Run("strict and explicit", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "STRICT_ALL_TABLES", nil })
		src := vector.NewVec(types.T_int64.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int64(-1), false, proc.Mp()))
		dst := vector.NewVec(types.T_uint64.ToType())
		defer dst.Free(proc.Mp())
		rs := vector.NewFunctionResultWrapper(types.T_uint64.ToType(), proc.Mp())
		defer rs.Free()
		require.NoError(t, rs.PreExtendAndReset(1))
		err := NewAssignCast([]*vector.Vector{src, dst}, rs, proc, 1, nil)
		var diagnostic *moerr.Error
		require.ErrorAs(t, err, &diagnostic)
		require.EqualValues(t, 1264, diagnostic.MySQLCode())
		require.Equal(t, "22003", diagnostic.SqlState())
		require.NoError(t, rs.PreExtendAndReset(1))
		require.NoError(t, NewExplicitCast([]*vector.Vector{src, dst}, rs, proc, 1, nil))
		require.EqualValues(t, uint64(math.MaxUint64), vector.GetFixedAtNoTypeCheck[uint64](rs.GetResultVector(), 0))
	})
}

func TestIntegerAssignment15345LegacyControls(t *testing.T) {
	t.Run("internal copy", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "", nil })
		proc.Ctx = context.WithValue(proc.Ctx, defines.InternalInsertOptionsKey{}, &executor.InternalInsertOptions{
			Purpose: executor.InternalInsertCopy,
		})
		warnings := process.NewWarningDiagnosticBatch(10, true, process.NewWarningDiagnosticBudget(4096))
		proc.SetWarningDiagnosticBatch(warnings)
		defer warnings.Discard()
		src := vector.NewVec(types.T_int64.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int64(300), false, proc.Mp()))
		dst := vector.NewVec(types.T_uint8.ToType())
		defer dst.Free(proc.Mp())
		rs := vector.NewFunctionResultWrapper(types.T_uint8.ToType(), proc.Mp())
		defer rs.Free()
		require.NoError(t, rs.PreExtendAndReset(1))
		require.ErrorContains(t, NewAssignCast([]*vector.Vector{src, dst}, rs, proc, 1, nil), "data out of range")
		total, _, _, _, _ := warnings.Take()
		require.Zero(t, total)
	})
	t.Run("malformed text", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_varchar.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendBytes(src, []byte("invalid"), false, proc.Mp()))
		dst := vector.NewVec(types.T_int8.ToType())
		defer dst.Free(proc.Mp())
		rs := vector.NewFunctionResultWrapper(types.T_int8.ToType(), proc.Mp())
		defer rs.Free()
		require.NoError(t, rs.PreExtendAndReset(1))
		require.ErrorContains(t, NewAssignIgnoreCast([]*vector.Vector{src, dst}, rs, proc, 1, nil), "cast to int, bad value invalid")
	})
}
