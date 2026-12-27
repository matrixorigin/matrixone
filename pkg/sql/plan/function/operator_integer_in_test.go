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

package function

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/constraints"
)

func checkIntegerMembership[T constraints.Integer](t *testing.T, typ types.T, members, probes []T, sorted, nullable bool) {
	t.Helper()
	proc := testutil.NewProcess(t)
	list := vector.NewVec(typ.ToType(), proc.Mp())
	defer list.Free(proc.Mp())
	for i, v := range members {
		require.NoError(t, vector.AppendFixed(list, v, nullable && i == 0, proc.Mp()))
	}
	list.SetSorted(sorted)
	for _, name := range []string{"in", "not_in"} {
		t.Run(name, func(t *testing.T) {
			resolved, err := GetFunctionByName(proc.Ctx, name, []types.Type{typ.ToType(), typ.ToType()})
			require.NoError(t, err)
			ov, err := GetFunctionById(proc.Ctx, resolved.GetEncodedOverloadID())
			require.NoError(t, err)
			fn := ov.testEval(t)
			for _, mode := range []string{"flat", "all_null", "constant", "const_null"} {
				constant := mode == "constant" || mode == "const_null"
				t.Run(mode, func(t *testing.T) {
					input := vector.NewVec(typ.ToType(), proc.Mp())
					defer input.Free(proc.Mp())
					for _, v := range probes {
						require.NoError(t, vector.AppendFixed(input, v, false, proc.Mp()))
					}
					// Constant vectors may retain irrelevant NULL bits beyond row zero.
					input.GetNulls().Add(uint64(len(probes) - 1))
					if mode == "all_null" {
						input.GetNulls().AddRange(0, uint64(len(probes)))
					}
					if mode == "const_null" {
						input.GetNulls().Add(0)
					}
					if constant {
						input.ToConst()
					}
					out := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
					defer out.Free()
					// The same closure processes multiple batches and vector shapes.
					// A LIMIT shortens a vector without clearing its NULL bits past
					// the new length: the shortened batch drops the NULL last row.
					for _, rows := range []int{len(probes), 0, len(probes) - 1, len(probes)} {
						if !constant {
							input.SetLength(rows)
						}
						require.NoError(t, out.PreExtendAndReset(rows))
						require.NoError(t, fn([]*vector.Vector{input, list}, out, proc, rows))
						result := out.GetResultVector()
						wantNulls := 0
						for i := 0; i < rows; i++ {
							physical := i
							v := probes[physical]
							if constant {
								v = probes[0]
							}
							// Independent equality oracle, without production set helpers.
							found := false
							for j, member := range members {
								if (!nullable || j != 0) && member == v {
									found = true
								}
							}
							wantNull := mode == "all_null" || mode == "const_null" || !constant && physical == len(probes)-1 || !found && nullable
							require.Equal(t, wantNull, result.IsNull(uint64(i)), "row %d", i)
							if wantNull {
								wantNulls++
							} else {
								require.Equal(t, found != (name == "not_in"), vector.GetFixedAtWithTypeCheck[bool](result, i), "row %d", i)
							}
						}
						// Sort trusts the NULL count, so no NULL may sit past the rows.
						require.Equal(t, wantNulls, result.GetNulls().Count(), "rows %d", rows)
					}
				})
			}
		})
	}
}

func checkIntegerMembershipBoundary[T constraints.Integer](t *testing.T, typ types.T, lower T) {
	t.Helper()
	members := make([]T, 16)
	for i := range members {
		members[i] = lower + T(i)*2
	}
	probes := []T{lower, lower + 1, lower + 30, lower + 31, lower - 1, 0}
	checkIntegerMembership(t, typ, members, probes, true, false)
}

func TestIntegerMembershipBoundaries(t *testing.T) {
	t.Run("int8", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_int8, int8(-15)) })
	t.Run("int16", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_int16, int16(math.MinInt16)) })
	t.Run("int32", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_int32, int32(math.MaxInt32-30)) })
	t.Run("int64_min", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_int64, int64(math.MinInt64)) })
	t.Run("int64_cross_zero", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_int64, int64(-15)) })
	t.Run("uint8", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_uint8, uint8(math.MaxUint8-30)) })
	t.Run("uint16", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_uint16, uint16(0)) })
	t.Run("uint32", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_uint32, uint32(math.MaxUint32-30)) })
	t.Run("uint64", func(t *testing.T) { checkIntegerMembershipBoundary(t, types.T_uint64, uint64(math.MaxUint64-30)) })
}

func TestIntegerMembershipFallbacks(t *testing.T) {
	for _, tc := range []struct {
		name             string
		members          []int64
		sorted, nullable bool
	}{
		{"empty", nil, true, false},
		{"single", []int64{2}, true, false},
		{"all_null", []int64{2}, false, true},
		{"nullable", []int64{2, 4, 8}, false, true},
		{"unsorted", []int64{8, 2, 4, 0, 10, 12, 16, 14, 18, 20, 22, 24, 26, 28, 30, 32}, false, false},
		{"duplicate", []int64{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2}, true, false},
		{"full_signed_span", []int64{math.MinInt64, 0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, math.MaxInt64}, true, false},
		{"sparse", []int64{0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 1000000}, true, false},
		{"unsorted_over_linear", []int64{8, 2, 4, 0, 10, 12, 16, 14, 18, 20, 22, 24, 26, 28, 30, 32, 34}, false, false},
		{"sparse_over_linear", []int64{0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 1000000}, true, false},
		{"nullable_over_linear", []int64{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkIntegerMembership(t, types.T_int64, tc.members, []int64{2, 3, math.MinInt64, math.MaxInt64, 0}, tc.sorted, tc.nullable)
		})
	}
}

// Admission is a storage bound, independent of the number of probe batches.
// Two expressions can bind the same overload with different constant lists.
// Each keeps its own set, even after the other expression has been released.
func TestIntegerMembershipExpressionLifetime(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.T_int64.ToType()
	bound, err := GetFunctionByName(proc.Ctx, "in", []types.Type{typ, typ})
	require.NoError(t, err)
	ov, err := GetFunctionById(proc.Ctx, bound.GetEncodedOverloadID())
	require.NoError(t, err)

	run := func(t *testing.T, eval executeLogicOfOverload, start int64, want bool) {
		t.Helper()
		members := make([]int64, 16)
		for i := range members {
			members[i] = start + int64(i)
		}
		fc := NewFunctionTestCase(proc, []FunctionTestInput{
			NewFunctionTestInput(typ, []int64{7}, nil),
			NewFunctionTestInput(typ, members, nil),
		}, NewFunctionTestResult(types.T_bool.ToType(), false, []bool{want}, nil), eval)
		fc.parameters[1].SetSorted(true)
		ok, reason := fc.RunAndFree()
		require.True(t, ok, reason)
	}
	before := proc.Mp().CurrNB()
	t.Run("first", func(t *testing.T) {
		first := ov.testEval(t)
		run(t, first, 0, true)
		secondOK := t.Run("second", func(t *testing.T) {
			run(t, ov.testEval(t), 16, false)
		})
		if secondOK {
			run(t, first, 0, true)
		}
	})
	require.Equal(t, before, proc.Mp().CurrNB())
}

func TestIntegerMembershipBitmapAdmission(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count int
		last  int64
		want  bool
	}{
		{"below_minimum", 15, 28, false},
		{"minimum", 16, 30, true},
		{"density_boundary", 16, 1023, true},
		{"too_sparse", 16, 1024, false},
		{"memory_boundary", 8192, 524287, true},
		{"over_memory_bound", 8193, 524288, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			list := vector.NewVec(types.T_int64.ToType(), proc.Mp())
			defer list.Free(proc.Mp())
			for i := 0; i < tc.count-1; i++ {
				require.NoError(t, vector.AppendFixed(list, int64(i), false, proc.Mp()))
			}
			require.NoError(t, vector.AppendFixed(list, tc.last, false, proc.Mp()))
			list.SetSorted(true)
			op := newOpOperatorIntegerIn[int64]()
			defer func() { require.NoError(t, op.free()) }()
			require.Equal(t, tc.want, op.initBitmap(list, proc.Mp()))
			if tc.want {
				require.True(t, op.bits.Contains(uint64(tc.last)-op.lower))
				require.False(t, op.bits.Contains(uint64(tc.last+1)-op.lower))
				// The retained set owns its storage, independently of input reuse.
				vector.MustFixedColWithTypeCheck[int64](list)[tc.count-1] = tc.last + 1
				require.True(t, op.bits.Contains(uint64(tc.last)-op.lower))
				require.False(t, op.bits.Contains(uint64(tc.last+1)-op.lower))
			}
		})
	}
}

// Each list shape gets exactly one representation: the bitmap where it fits,
// comparisons for a short list, otherwise the set.
func TestIntegerMembershipRepresentation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		count    int
		stride   int64
		sorted   bool
		constant bool
		want     string
	}{
		{"empty", 0, 1, true, false, "linear"},
		{"constant", 1, 1, true, true, "linear"},
		{"short_sorted", 4, 1, true, false, "linear"},
		{"linear_limit_unsorted", maxLinearIntegerIn, 1, false, false, "linear"},
		{"linear_limit_sparse", maxLinearIntegerIn, 1 << 20, true, false, "linear"},
		{"dense_sorted", 16, 1, true, false, "bitmap"},
		{"over_limit_dense_short", maxLinearIntegerIn + 1, 1, true, false, "set"},
		{"over_limit_unsorted", maxLinearIntegerIn + 1, 1, false, false, "set"},
		{"over_limit_sparse", maxLinearIntegerIn + 1, 1 << 20, true, false, "set"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			list := vector.NewVec(types.T_int64.ToType(), proc.Mp())
			defer list.Free(proc.Mp())
			for i := 0; i < tc.count; i++ {
				require.NoError(t, vector.AppendFixed(list, int64(i)*tc.stride, false, proc.Mp()))
			}
			list.SetSorted(tc.sorted)
			if tc.constant {
				list.ToConst()
			}
			input := vector.NewVec(types.T_int64.ToType(), proc.Mp())
			defer input.Free(proc.Mp())
			require.NoError(t, vector.AppendFixed(input, int64(0), false, proc.Mp()))
			out := vector.NewFunctionResultWrapper(types.T_bool.ToType(), proc.Mp())
			defer out.Free()
			require.NoError(t, out.PreExtendAndReset(1))
			op := newOpOperatorIntegerIn[int64]()
			defer func() { require.NoError(t, op.free()) }()
			require.NoError(t, op.operatorIn([]*vector.Vector{input, list}, out, proc, 1))
			got := "none"
			switch {
			case op.bits != nil:
				got = "bitmap"
			case op.linear:
				got = "linear"
			case op.set != nil:
				got = "set"
			}
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.count > 0, vector.GetFixedAtWithTypeCheck[bool](out.GetResultVector(), 0))
			if got == "linear" && tc.count > 0 && !tc.constant {
				// The kept values are a copy, independent of later list reuse.
				vector.MustFixedColWithTypeCheck[int64](list)[0] = -1
				require.True(t, op.containsLinear(0))
				require.False(t, op.containsLinear(-1))
			}
			if got == "set" {
				vector.MustFixedColWithTypeCheck[int64](list)[0] = -1
				require.True(t, op.set.contains(0))
				require.False(t, op.set.contains(-1))
			}
		})
	}
}

// TestIntegerMembershipShortenedProbeNulls: a fresh result over a probe
// shortened to two rows, whose NULL bits span 128 words, gets the NULLs of
// its two rows and a one-word bitmap, not the probe's full bitmap.
func TestIntegerMembershipShortenedProbeNulls(t *testing.T) {
	const n, rows = 8192, 2
	proc := testutil.NewProcess(t)
	mp := proc.Mp()
	list := vector.NewVec(types.T_int64.ToType(), mp)
	defer list.Free(mp)
	for _, v := range []int64{0, 3, 70000} {
		require.NoError(t, vector.AppendFixed(list, v, false, mp))
	}
	probe := vector.NewVec(types.T_int64.ToType(), mp)
	defer probe.Free(mp)
	for i := 0; i < n; i++ {
		require.NoError(t, vector.AppendFixed(probe, int64(i%5), i == 1 || i%64 == 63, mp))
	}
	probe.SetLength(rows)
	for _, name := range []string{"in", "not_in"} {
		t.Run(name, func(t *testing.T) {
			resolved, err := GetFunctionByName(proc.Ctx, name, []types.Type{types.T_int64.ToType(), types.T_int64.ToType()})
			require.NoError(t, err)
			ov, err := GetFunctionById(proc.Ctx, resolved.GetEncodedOverloadID())
			require.NoError(t, err)
			fn := ov.testEval(t)
			out := vector.NewFunctionResultWrapper(types.T_bool.ToType(), mp)
			defer out.Free()
			require.NoError(t, out.PreExtendAndReset(rows))
			require.NoError(t, fn([]*vector.Vector{probe, list}, out, proc, rows))
			result := out.GetResultVector()
			require.False(t, result.IsNull(0))
			require.Equal(t, name == "in", vector.GetFixedAtWithTypeCheck[bool](result, 0))
			require.True(t, result.IsNull(1))
			require.Equal(t, 1, result.GetNulls().Count())
			require.LessOrEqual(t, result.GetNulls().GetBitmap().CapWords(), 1)
		})
	}
}
