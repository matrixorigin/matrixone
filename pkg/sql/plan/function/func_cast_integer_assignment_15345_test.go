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
	"fmt"
	"math"
	"strings"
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
			for _, v := range []string{"18446744073709551615", "18446744073709551616", "-1", "18446744073709551614", "0x10000000000000000", "14"} {
				require.NoError(t, vector.AppendBytes(src, []byte(v), false, proc.Mp()))
			}
		}, []uint64{math.MaxUint64, math.MaxUint64, 0, math.MaxUint64 - 1, math.MaxUint64, 14}, 3},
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

func TestIntegerAssignment15345PreparedKindsAndLexical(t *testing.T) {
	for _, tc := range []struct {
		name      string
		text      string
		kind      vector.PrepareParamKind
		binary    bool
		want      uint64
		wantError bool
	}{
		{"float64", "1.844674407370955e+19", vector.PrepareParamFloat, false, math.MaxUint64 - 2047, false},
		{"float32", "1.0000001e+08", vector.PrepareParamFloat32, false, 100000008, false},
		{"decimal", "18446744073709551614.6", vector.PrepareParamDecimal, false, math.MaxUint64, false},
		{"decimal exponent", "1.4e1", vector.PrepareParamDecimal, false, 14, false},
		{"decimal huge exponent", "1e99999999", vector.PrepareParamDecimal, false, math.MaxUint64, false},
		{"decimal tiny exponent", "1e-99999999", vector.PrepareParamDecimal, false, 0, false},
		{"decimal zero exponent", "0e99999999", vector.PrepareParamDecimal, false, 0, false},
		{"nan", "NaN", vector.PrepareParamFloat, false, 0, false},
		{"fraction", "1.5", vector.PrepareParamNone, false, 0, true},
		{"scientific", "1e2", vector.PrepareParamNone, false, 0, true},
		{"hex suffix", "0x10000000000000000Z", vector.PrepareParamNone, false, 0, true},
		{"hex early suffix", "0xZ10000000000000000", vector.PrepareParamNone, false, 0, true},
		{"octal suffix", "0o2000000000000000000000Z", vector.PrepareParamNone, false, 0, true},
		{"binary suffix", "0b1" + strings.Repeat("0", 64) + "2", vector.PrepareParamNone, false, 0, true},
		{"valid hex overflow", "0x10000000000000000", vector.PrepareParamNone, false, math.MaxUint64, false},
		{"empty binary", "", vector.PrepareParamNone, true, 0, true},
		{"binary", "\x01\x02", vector.PrepareParamNone, true, 258, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			src := vector.NewVec(types.T_varchar.ToType())
			defer src.Free(proc.Mp())
			src.SetPrepareParamKind(tc.kind)
			src.SetIsBin(tc.binary)
			require.NoError(t, vector.AppendBytes(src, []byte(tc.text), false, proc.Mp()))
			dst := vector.NewVec(types.T_uint64.ToType())
			defer dst.Free(proc.Mp())
			rs := vector.NewFunctionResultWrapper(types.T_uint64.ToType(), proc.Mp())
			defer rs.Free()
			require.NoError(t, rs.PreExtendAndReset(1))
			err := NewAssignIgnoreCast([]*vector.Vector{src, dst}, rs, proc, 1, nil)
			if tc.wantError {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidArg))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[uint64](rs.GetResultVector(), 0))
		})
	}
}

func TestIntegerAssignment15345AdditionalSourceKinds(t *testing.T) {
	check := func(t *testing.T, src *vector.Vector, proc *process.Process, want uint8) {
		t.Helper()
		dst := vector.NewVec(types.T_uint8.ToType())
		defer dst.Free(proc.Mp())
		rs := vector.NewFunctionResultWrapper(types.T_uint8.ToType(), proc.Mp())
		defer rs.Free()
		require.NoError(t, rs.PreExtendAndReset(1))
		require.NoError(t, NewAssignIgnoreCast([]*vector.Vector{src, dst}, rs, proc, 1, nil))
		require.Equal(t, want, vector.GetFixedAtNoTypeCheck[uint8](rs.GetResultVector(), 0))
	}
	t.Run("nil process", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_int64.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int64(300), false, proc.Mp()))
		dst := vector.NewVec(types.T_uint8.ToType())
		defer dst.Free(proc.Mp())
		rs := vector.NewFunctionResultWrapper(types.T_uint8.ToType(), proc.Mp())
		defer rs.Free()
		require.NoError(t, rs.PreExtendAndReset(1))
		require.NoError(t, NewAssignIgnoreCast([]*vector.Vector{src, dst}, rs, nil, 1, nil))
		require.EqualValues(t, 255, vector.GetFixedAtNoTypeCheck[uint8](rs.GetResultVector(), 0))
	})
	t.Run("int8", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_int8.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int8(-1), false, proc.Mp()))
		check(t, src, proc, 0)
	})
	t.Run("int16", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_int16.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int16(300), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("int32", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_int32.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, int32(300), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("uint8", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_uint8.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint8(255), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("uint16", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_uint16.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint16(300), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("uint32", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_uint32.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, uint32(300), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("year", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_year.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, types.MoYear(2026), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("enum", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_enum.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, types.Enum(300), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("nan", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_float64.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, math.NaN(), false, proc.Mp()))
		check(t, src, proc, 0)
	})
	t.Run("decimal64", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_decimal64.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, types.Decimal64(300), false, proc.Mp()))
		check(t, src, proc, 255)
	})
	t.Run("decimal256", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		src := vector.NewVec(types.T_decimal256.ToType())
		defer src.Free(proc.Mp())
		require.NoError(t, vector.AppendFixed(src, types.Decimal256FromInt64(300), false, proc.Mp()))
		check(t, src, proc, 255)
	})
}

func TestIntegerAssignment15345StrictPreparedNumeric(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		kind       vector.PrepareParamKind
		want       uint64
		rangeError bool
	}{
		{"float32", "1.0000001e+08", vector.PrepareParamFloat32, 100000008, false},
		{"float64", "1.844674407370955e+19", vector.PrepareParamFloat, math.MaxUint64 - 2047, false},
		{"negative integer", "-1", vector.PrepareParamInteger, 0, true},
		{"negative float", "-1.5", vector.PrepareParamFloat, 0, true},
		{"positive overflow", "1.8446744073709552e+19", vector.PrepareParamFloat, 0, true},
		{"decimal", "18446744073709551614.6", vector.PrepareParamDecimal, math.MaxUint64, false},
		{"decimal overflow", "18446744073709551615.5", vector.PrepareParamDecimal, 0, true},
		{"nan", "NaN", vector.PrepareParamFloat, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "STRICT_ALL_TABLES", nil })
			src := vector.NewVec(types.T_varchar.ToType())
			defer src.Free(proc.Mp())
			src.SetPrepareParamKind(tc.kind)
			require.NoError(t, vector.AppendBytes(src, []byte(tc.text), false, proc.Mp()))
			dst := vector.NewVec(types.T_uint64.ToType())
			defer dst.Free(proc.Mp())
			rs := vector.NewFunctionResultWrapper(types.T_uint64.ToType(), proc.Mp())
			defer rs.Free()
			require.NoError(t, rs.PreExtendAndReset(1))
			err := NewAssignCast([]*vector.Vector{src, dst}, rs, proc, 1, nil)
			if tc.rangeError {
				var diagnostic *moerr.Error
				require.ErrorAs(t, err, &diagnostic)
				require.EqualValues(t, 1264, diagnostic.MySQLCode())
				require.Equal(t, "22003", diagnostic.SqlState())
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, vector.GetFixedAtNoTypeCheck[uint64](rs.GetResultVector(), 0))
		})
	}
}

// Exercise the same cast entry point used by vectorized projections with a
// later-row warning delivered before an earlier row. The byte budget is
// deliberately exhausted before the earlier row arrives.
func TestIntegerAssignment15345WarningRetention(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	source, err := vector.NewConstFixed(types.T_int64.ToType(), int64(300), 1, proc.Mp())
	require.NoError(t, err)
	defer source.Free(proc.Mp())
	target := types.T_uint8.ToType()
	dst := vector.NewVec(target)
	defer dst.Free(proc.Mp())
	result := vector.NewFunctionResultWrapper(target, proc.Mp())
	defer result.Free()
	message := "Out of range value for TINYINT UNSIGNED assignment at row "
	for _, budgetLimit := range []uint64{4096, process.WarningDiagnosticRecordBytes(message + "100")} {
		for _, limit := range []int{0, 1, 2, 3} {
			t.Run(fmt.Sprintf("%d_%d", budgetLimit, limit), func(t *testing.T) {
				budget := process.NewWarningDiagnosticBudget(budgetLimit)
				warnings := process.NewWarningDiagnosticBatch(limit, true, budget)
				proc.SetWarningDiagnosticBatch(warnings)
				defer warnings.Discard()
				for _, row := range []int{100, 101, 1, 2} {
					proc.WarningRowOffset = uint64(row - 1)
					require.NoError(t, result.PreExtendAndReset(1))
					require.NoError(t, NewAssignIgnoreCast([]*vector.Vector{source, dst}, result, proc, 1, nil))
				}
				total, records, owner, charge, _ := warnings.Take()
				defer owner.Release(charge)
				require.EqualValues(t, 4, total)
				retained := limit
				if budgetLimit < 4096 {
					retained = min(retained, 1)
				}
				require.Len(t, records, retained)
				for i, row := range []int{1, 2, 100}[:retained] {
					require.Equal(t, message+fmt.Sprint(row), records[i].Message)
				}
			})
		}
	}
}

func TestIntegerAssignment15345TinyIntOneCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "STRICT_TRANS_TABLES", nil })
	warnings := process.NewWarningDiagnosticBatch(2, true, process.NewWarningDiagnosticBudget(4096))
	proc.SetWarningDiagnosticBatch(warnings)
	defer warnings.Discard()
	src, err := vector.NewConstFixed(types.T_int64.ToType(), int64(300), 1, proc.Mp())
	require.NoError(t, err)
	defer src.Free(proc.Mp())
	target := types.New(types.T_int8, 1, -1)
	dst := vector.NewVec(target)
	defer dst.Free(proc.Mp())
	args := []*vector.Vector{src, dst}
	result := vector.NewFunctionResultWrapper(target, proc.Mp())
	defer result.Free()

	require.NoError(t, result.PreExtendAndReset(1))
	err = NewAssignCast(args, result, proc, 1, nil)
	var diagnostic *moerr.Error
	require.ErrorAs(t, err, &diagnostic)
	require.EqualValues(t, 1264, diagnostic.MySQLCode())
	require.Equal(t, "22003", diagnostic.SqlState())
	require.EqualError(t, err, "data out of range: data type int8, value '300'")

	require.NoError(t, result.PreExtendAndReset(1))
	require.NoError(t, NewAssignIgnoreCast(args, result, proc, 1, nil))
	require.Equal(t, []int8{127}, vector.MustFixedColWithTypeCheck[int8](result.GetResultVector()))
	total, records, budget, charge, _ := warnings.Take()
	defer budget.Release(charge)
	require.EqualValues(t, 1, total)
	require.Len(t, records, 1)
	require.EqualValues(t, 1264, records[0].Code)
}
