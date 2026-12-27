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

package dedupjoin

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const noValue = ^uint64(0) // NULL

// TestODKUChecksNumbersWithoutLabel updates one row with s = VALUES(s), n = s for
// each new value. Only the number that stays in the ENUM or SET column counts.
func TestODKUChecksNumbersWithoutLabel(t *testing.T) {
	column := func(rel, pos int32, typ plan.Type) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: pos}}}
	}
	set := plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b,c"}
	enum := plan.Type{Id: int32(types.T_enum), Enumvalues: "7#1:a1:b1:c1:d1:e1:f1:g", Charset: types.EnumEncodingFramed}
	legacyEnum := plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,c,d,e,f,g"}
	for _, test := range []struct {
		name   string
		before uint64
		values []uint64
		fails  bool
	}{
		{name: "largest number with labels", before: 2, values: []uint64{7}},
		{name: "0", before: 2, values: []uint64{0}},
		{name: "NULL", before: 2, values: []uint64{noValue}},
		{name: "unknown", before: 2, values: []uint64{9}, fails: true},
		{name: "unknown in a row with NULL", before: noValue, values: []uint64{9}, fails: true},
		{name: "unknown, but does not stay", before: 2, values: []uint64{9, 1}},
		{name: "unknown twice, the second time without a change", before: 2, values: []uint64{9, 9}, fails: true},
		{name: "the row had it before", before: 9, values: []uint64{9}},
		{name: "the row had it before, set again", before: 9, values: []uint64{1, 9}},
		{name: "another one than before", before: 8, values: []uint64{9}, fails: true},
	} {
		for kind, typ := range map[string]plan.Type{"SET": set, "ENUM": enum, "old ENUM": legacyEnum} {
			t.Run(kind+" "+test.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				defer proc.Free()
				row := func(numbers ...uint64) *batch.Batch {
					bat := batch.NewWithSize(len(numbers))
					for i, number := range numbers {
						bat.Vecs[i] = vector.NewVec(types.T(typ.Id).ToType(), proc.Mp())
						if types.T(typ.Id) == types.T_enum {
							require.NoError(t, vector.AppendFixed(bat.Vecs[i], types.Enum(number), number == noValue, proc.Mp()))
						} else {
							require.NoError(t, vector.AppendFixed(bat.Vecs[i], number, number == noValue, proc.Mp()))
						}
					}
					bat.SetRowCount(1)
					return bat
				}
				join := &DedupJoin{}
				ctr := &join.ctr
				ctr.joinBat1, ctr.stableCols = row(test.before, 7), []int32{0, 1}
				defer ctr.joinBat1.Clean(proc.Mp())
				exprs, cols := []*plan.Expr{column(1, 0, typ), column(0, 0, plan.Type{Id: typ.Id, Enumvalues: typ.Enumvalues, Charset: typ.Charset})}, []int32{0, 1}
				for _, expr := range exprs {
					exec, err := colexec.NewExpressionExecutor(proc, expr)
					require.NoError(t, err)
					ctr.exprExecs = append(ctr.exprExecs, exec)
				}
				defer ctr.cleanExprExecutor()
				defer ctr.cleanStableUpdateVecs(proc)
				require.NoError(t, ctr.prepareLabelChecks(exprs[:1], cols, []colexec.ResultPos{{Rel: 1, Pos: 0}}))

				require.NoError(t, ctr.withRestoredJoinBat1Vectors(cols, func() error {
					for i, value := range test.values {
						ctr.joinBat2 = row(value)
						_, err := ctr.applyUpdateExpressions(proc, cols, cols, i == len(test.values)-1)
						ctr.joinBat2.Clean(proc.Mp())
						if err != nil {
							return err
						}
					}
					return nil
				}))

				// The statement gets the number from the operator when it ends.
				ctr.state = End
				_, err := join.Call(proc)
				require.NoError(t, err)
				expected := process.ODKUResultSummary{}
				if test.fails && kind == "SET" {
					expected.UnknownSetNumber = 9
				} else if test.fails {
					expected.UnknownEnumNumber = 9
				}
				require.Equal(t, expected, proc.GetODKUResultSummary())
			})
		}
	}
}

func TestPrepareLabelChecks(t *testing.T) {
	expr := func(oid types.T, labels string) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(oid), Enumvalues: labels}}
	}
	var ctr container
	require.NoError(t, ctr.prepareLabelChecks(
		[]*plan.Expr{expr(types.T_uint64, ""), expr(types.T_uint64, "a"), expr(types.T_enum, "x,y"), expr(types.T_uint64, "a"), expr(types.T_int64, "")},
		[]int32{0, 3, 2, 3, 4}, []colexec.ResultPos{{Rel: 1, Pos: 2}, {Rel: 0, Pos: 3}, {Rel: 1, Pos: 3}}))
	require.Equal(t, []labelCheck{{col: 3, assignment: 1, result: 2, unknown: ^uint64(1)}, {col: 2, assignment: 2, result: 0, members: 2}}, ctr.labelChecks)

	// without labels nothing is checked
	require.NoError(t, ctr.prepareLabelChecks(
		[]*plan.Expr{expr(types.T_uint64, ""), expr(types.T_enum, "")}, []int32{0, 1}, []colexec.ResultPos{{Rel: 1, Pos: 0}, {Rel: 1, Pos: 1}}))
	require.Empty(t, ctr.labelChecks)

	broken := expr(types.T_enum, "not framed")
	broken.Typ.Charset = types.EnumEncodingFramed
	require.Error(t, ctr.prepareLabelChecks([]*plan.Expr{broken}, []int32{0}, []colexec.ResultPos{{Rel: 1}}))
}

// TestCheckProbedRows checks a result with one row for each third row of the
// input. Every input row had the number 9 before, only row 297 had 8.
func TestCheckProbedRows(t *testing.T) {
	const rows = hashmap.UnitLimit + 50
	const last = 297 / 3 // the result row of input row 297, in the second unit
	for _, test := range []struct {
		name    string
		numbers map[int]uint64 // by result row, 1 in all others
		found   uint64
	}{
		{name: "all have labels"},
		{name: "NULL", numbers: map[int]uint64{last: noValue}},
		{name: "the same number as before", numbers: map[int]uint64{0: 9, last: 8}},
		{name: "another number than before", numbers: map[int]uint64{0: 9, last: 9}, found: 9},
		{name: "another number in the first row", numbers: map[int]uint64{0: 8, last: 8}, found: 8},
	} {
		for _, oid := range []types.T{types.T_enum, types.T_uint64} {
			t.Run(test.name+" "+oid.String(), func(t *testing.T) {
				proc := testutil.NewProcess(t)
				defer proc.Free()
				number := func(vec *vector.Vector, value uint64) {
					if oid == types.T_enum {
						require.NoError(t, vector.AppendFixed(vec, types.Enum(value), value == noValue, proc.Mp()))
					} else {
						require.NoError(t, vector.AppendFixed(vec, value, value == noValue, proc.Mp()))
					}
				}
				input, result := batch.NewWithSize(2), batch.NewWithSize(1)
				defer input.Clean(proc.Mp())
				defer result.Clean(proc.Mp())
				input.Vecs[0], input.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp()), vector.NewVec(oid.ToType(), proc.Mp())
				result.Vecs[0] = vector.NewVec(oid.ToType(), proc.Mp())
				keys := vector.NewVec(types.T_int64.ToType(), proc.Mp())
				defer keys.Free(proc.Mp())
				for i := range rows {
					before := uint64(9)
					if i == 297 {
						before = 8
					}
					require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), false, proc.Mp()))
					number(input.Vecs[1], before)
					if i%3 == 0 {
						require.NoError(t, vector.AppendFixed(keys, int64(i), false, proc.Mp()))
						value, ok := test.numbers[i/3]
						if !ok {
							value = 1
						}
						number(result.Vecs[0], value)
					}
				}
				input.SetRowCount(rows)
				result.SetRowCount(keys.Length())
				groups, err := hashmap.NewIntHashMap(false, proc.Mp())
				require.NoError(t, err)
				defer groups.Free()
				_, _, err = groups.NewIterator().Insert(0, keys.Length(), []*vector.Vector{keys})
				require.NoError(t, err)

				check := labelCheck{col: 1, unknown: ^uint64(3)}
				if oid == types.T_enum {
					check = labelCheck{col: 1, members: 3}
				}
				ctr := &container{rbat: result, vecs: input.Vecs[:1], cachedItr: groups.NewIterator(), labelChecks: []labelCheck{check}}
				require.NoError(t, ctr.checkProbedRows(input, 0, nil))
				expected := process.ODKUResultSummary{UnknownSetNumber: test.found}
				if oid == types.T_enum {
					expected = process.ODKUResultSummary{UnknownEnumNumber: test.found}
				}
				require.Equal(t, expected, ctr.odkuSummary)
			})
		}
	}
}

// TestCheckProbedActionRows has several result rows for one input row, and only
// the final one counts. The result starts with input row 2 and ends before the
// final row of input row 6.
func TestCheckProbedActionRows(t *testing.T) {
	for _, test := range []struct {
		name   string
		before []types.Enum // of input rows 2 to 6
		rows   []types.Enum
		final  []bool
		found  uint64
	}{
		{"other rows", []types.Enum{1, 1, 1, 1, 1}, []types.Enum{9, 1, 9, 9, 2, 3, 9}, []bool{false, true, false, false, true, true, false}, 0},
		{"kept", []types.Enum{9, 1, 8, 1, 7}, []types.Enum{1, 9, 8, 7}, []bool{false, true, true, false}, 0},
		{"changed", []types.Enum{9, 1, 8, 1, 7}, []types.Enum{1, 9, 7, 7}, []bool{false, true, true, false}, 7},
		{"first", []types.Enum{8, 1, 1, 1, 1}, []types.Enum{9, 1}, []bool{true, true}, 9},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			mp := proc.Mp()
			input, result := batch.NewWithSize(2), batch.NewWithSize(2)
			defer input.Clean(mp)
			defer result.Clean(mp)
			input.Vecs[0], input.Vecs[1] = vector.NewVec(types.T_int64.ToType(), mp), vector.NewVec(types.T_enum.ToType(), mp)
			result.Vecs[0], result.Vecs[1] = vector.NewVec(types.T_enum.ToType(), mp), vector.NewVec(types.T_bool.ToType(), mp)
			require.NoError(t, vector.AppendFixedList(input.Vecs[0], []int64{0, 1, 2, 3, 4, 5, 6}, nil, mp))
			require.NoError(t, vector.AppendFixedList(input.Vecs[1], append([]types.Enum{1, 1}, test.before...), nil, mp))
			require.NoError(t, vector.AppendFixedList(result.Vecs[0], test.rows, nil, mp))
			require.NoError(t, vector.AppendFixedList(result.Vecs[1], test.final, nil, mp))
			input.SetRowCount(7)
			result.SetRowCount(len(test.rows))
			keys := vector.NewVec(types.T_int64.ToType(), mp)
			defer keys.Free(mp)
			require.NoError(t, vector.AppendFixedList(keys, []int64{0, 2, 4, 5, 6}, nil, mp)) // 1 and 3 have no duplicate
			groups, err := hashmap.NewIntHashMap(false, mp)
			require.NoError(t, err)
			defer groups.Free()
			_, _, err = groups.NewIterator().Insert(0, keys.Length(), []*vector.Vector{keys})
			require.NoError(t, err)

			ctr := &container{rbat: result, vecs: input.Vecs[:1], cachedItr: groups.NewIterator(), labelChecks: []labelCheck{{col: 1, members: 3}}}
			require.NoError(t, ctr.checkProbedRows(input, 2, result.Vecs[1]))
			require.Equal(t, process.ODKUResultSummary{UnknownEnumNumber: test.found}, ctr.odkuSummary)
		})
	}
}
