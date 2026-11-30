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

package dedupjoin

import (
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestODKUAffectedRowsRules(t *testing.T) {
	require.EqualValues(t, 2, updateChanged.affectedRows(false))
	require.EqualValues(t, 0, updateUnchanged.affectedRows(false))
	require.EqualValues(t, 1, updateUnchanged.affectedRows(true))
	require.EqualValues(t, 0, updateRejected.affectedRows(true))
}

func TestODKUResultTrackingRecordsGeneratedAndPerActionValidity(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.ResetODKUResult()

	marker := vector.NewVec(types.T_bool.ToType(), proc.Mp())
	ordinal := vector.NewVec(types.T_uint64.ToType(), proc.Mp())
	generatedID := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	targetID := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	for _, vec := range []*vector.Vector{marker, ordinal, generatedID, targetID} {
		defer vec.Free(proc.Mp())
	}
	require.NoError(t, vector.AppendFixed(marker, true, false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(ordinal, uint64(4), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(generatedID, int64(9), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(targetID, int64(7), false, proc.Mp()))
	input := &batch.Batch{Vecs: []*vector.Vector{marker, ordinal, generatedID}}
	target := &batch.Batch{Vecs: []*vector.Vector{targetID}}
	input.SetRowCount(1)
	target.SetRowCount(1)
	ap := &DedupJoin{
		ODKUResultTracking:            true,
		ODKUGeneratedCol:              0,
		ODKUOrdinalCol:                1,
		ODKUGeneratedAutoIncrementCol: 2,
		ODKUTargetAutoIncrementCol:    0,
	}
	ctr := &container{}
	ctr.recordODKUAction(ap, input, 0, target, 0, updateRejected, proc)
	require.Equal(t, process.ODKUResultSummary{}, ctr.odkuSummary)
	ctr.recordODKUGenerated(ap, input, 0, proc)
	ctr.recordODKUAction(ap, input, 0, target, 0, updateChanged, proc)
	ctr.recordODKUAction(ap, input, 0, target, 0, updateUnchanged, proc)
	ctr.flushODKUResult(proc)

	summary := proc.GetODKUResultSummary()
	require.True(t, summary.HasGenerated)
	require.Equal(t, uint64(4), summary.FirstGeneratedOrdinal)
	require.Equal(t, uint64(9), summary.FirstGeneratedID)
	require.Equal(t, uint64(4), summary.LastActionOrdinal)
	require.Equal(t, uint64(7), summary.LastActionID)
	require.True(t, summary.HasSuccessfulAction)
	require.Equal(t, uint64(7), summary.LastSuccessfulID)
}

func TestODKUUint64AtAcceptsIntegerStorageDomains(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	tests := []struct {
		name   string
		typ    types.Type
		append func(*vector.Vector) error
		want   uint64
		ok     bool
	}{
		{
			name: "int8", typ: types.T_int8.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, int8(8), false, proc.Mp())
			}, want: 8, ok: true,
		},
		{
			name: "int16", typ: types.T_int16.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, int16(16), false, proc.Mp())
			}, want: 16, ok: true,
		},
		{
			name: "int32", typ: types.T_int32.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, int32(32), false, proc.Mp())
			}, want: 32, ok: true,
		},
		{
			name: "int64", typ: types.T_int64.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, int64(64), false, proc.Mp())
			}, want: 64, ok: true,
		},
		{
			name: "uint8", typ: types.T_uint8.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, uint8(8), false, proc.Mp())
			}, want: 8, ok: true,
		},
		{
			name: "uint16", typ: types.T_uint16.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, uint16(16), false, proc.Mp())
			}, want: 16, ok: true,
		},
		{
			name: "uint32", typ: types.T_uint32.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, uint32(32), false, proc.Mp())
			}, want: 32, ok: true,
		},
		{
			name: "uint64", typ: types.T_uint64.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, uint64(64), false, proc.Mp())
			}, want: 64, ok: true,
		},
		{
			name: "negative signed value", typ: types.T_int64.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendFixed(vec, int64(-1), false, proc.Mp())
			}, want: ^uint64(0), ok: true,
		},
		{
			name: "unsupported type", typ: types.T_varchar.ToType(),
			append: func(vec *vector.Vector) error {
				return vector.AppendBytes(vec, []byte("8"), false, proc.Mp())
			}, want: 0, ok: false,
		},
		{
			name: "null", typ: types.T_int64.ToType(),
			append: func(vec *vector.Vector) error {
				if err := vector.AppendFixed(vec, int64(8), false, proc.Mp()); err != nil {
					return err
				}
				vec.GetNulls().Add(0)
				return nil
			}, want: 0, ok: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			vec := vector.NewVec(test.typ, proc.Mp())
			t.Cleanup(func() { vec.Free(proc.Mp()) })
			require.NoError(t, test.append(vec))
			got, ok := odkuUint64At(vec, 0)
			require.Equal(t, test.ok, ok)
			if test.ok {
				require.Equal(t, test.want, got)
			}
			_, ok = odkuUint64At(vec, 1)
			require.False(t, ok, "out-of-range rows must not produce an ODKU id")
		})
	}

	var nilVec *vector.Vector
	_, ok := odkuUint64At(nilVec, 0)
	require.False(t, ok)
}

func TestODKUMetadataContractRejectsMalformedPlans(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	keyType := types.T_int32.ToType()
	uint64Type := types.T_uint64.ToType()
	boolType := types.T_bool.ToType()
	condition := newExpr(0, keyType)

	newValidArg := func() *DedupJoin {
		return &DedupJoin{
			LeftTypes:  []types.Type{keyType},
			RightTypes: []types.Type{uint64Type, boolType, boolType, boolType},
			Conditions: [][]*plan.Expr{{condition}, {condition}},
			Result: []colexec.ResultPos{
				colexec.NewResultPos(1, 0),
				colexec.NewResultPos(1, 1),
				colexec.NewResultPos(1, 2),
				colexec.NewResultPos(1, 3),
			},
			HasODKUAffectedRows:      true,
			AffectedRowsResultPos:    0,
			PhysicalChangedResultPos: 1,
			EmitActionRows:           true,
			ActionFinalResultPos:     2,
		}
	}

	tests := []struct {
		name    string
		wantErr string
		mutate  func(*DedupJoin)
	}{
		{
			name:    "update column and expression counts differ",
			wantErr: "update column/expression count mismatch",
			mutate:  func(arg *DedupJoin) { arg.UpdateColIdxList = []int32{0} },
		},
		{
			name:    "update column is out of range",
			wantErr: "update column out of range",
			mutate: func(arg *DedupJoin) {
				arg.UpdateColIdxList = []int32{1}
				arg.UpdateColExprList = []*plan.Expr{condition}
			},
		},
		{
			name:    "metadata result column is out of range",
			wantErr: "result column out of range",
			mutate:  func(arg *DedupJoin) { arg.AffectedRowsResultPos = 4 },
		},
		{
			name:    "metadata left source column is out of range",
			wantErr: "source column out of range",
			mutate:  func(arg *DedupJoin) { arg.Result[0] = colexec.NewResultPos(0, 1) },
		},
		{
			name:    "action marker has the wrong type with left-side affected-row metadata",
			wantErr: "expected BOOL",
			mutate: func(arg *DedupJoin) {
				arg.LeftTypes[0] = uint64Type
				arg.Result[0] = colexec.NewResultPos(0, 0)
				arg.Result[2] = colexec.NewResultPos(1, 0)
			},
		},
		{
			name:    "metadata right source column is out of range",
			wantErr: "source column out of range",
			mutate:  func(arg *DedupJoin) { arg.Result[0] = colexec.NewResultPos(1, 4) },
		},
		{
			name:    "metadata source has the wrong type",
			wantErr: "expected BIGINT UNSIGNED",
			mutate:  func(arg *DedupJoin) { arg.Result[0] = colexec.NewResultPos(1, 1) },
		},
		{
			name:    "metadata result position is shared",
			wantErr: "result column is shared",
			mutate:  func(arg *DedupJoin) { arg.PhysicalChangedResultPos = 0 },
		},
		{
			name:    "FK eligibility result column is out of range",
			wantErr: "result column out of range",
			mutate: func(arg *DedupJoin) {
				arg.ForeignKeyChecks = []ODKUForeignKeyCheck{{ColIdxList: []int32{0}, EligibilityResultPos: 4}}
			},
		},
		{
			name:    "FK eligibility marker has the wrong type",
			wantErr: "expected BOOL",
			mutate: func(arg *DedupJoin) {
				arg.ForeignKeyChecks = []ODKUForeignKeyCheck{{ColIdxList: []int32{0}, EligibilityResultPos: 3}}
				arg.Result[3] = colexec.NewResultPos(1, 0)
			},
		},
		{
			name:    "FK check has no child columns",
			wantErr: "FK check has no columns",
			mutate: func(arg *DedupJoin) {
				arg.ForeignKeyChecks = []ODKUForeignKeyCheck{{EligibilityResultPos: 3}}
			},
		},
		{
			name:    "FK child column is out of range",
			wantErr: "FK column out of range",
			mutate: func(arg *DedupJoin) {
				arg.ForeignKeyChecks = []ODKUForeignKeyCheck{{ColIdxList: []int32{1}, EligibilityResultPos: 3}}
			},
		},
		{
			name:    "ODKU comparison column is out of range",
			wantErr: "ODKU check column out of range",
			mutate:  func(arg *DedupJoin) { arg.UpdateCheckColIdxList = []int32{1} },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			arg := newValidArg()
			test.mutate(arg)
			installTestAllocation(t, arg)
			t.Cleanup(func() { arg.Free(proc, false, nil) })
			require.ErrorContains(t, arg.Prepare(proc), test.wantErr)
		})
	}
}

func TestODKUValueEqualityUsesSQLJSONAndScaledFloatSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	jsonLeft := vector.NewVec(types.T_json.ToType(), proc.Mp())
	jsonRight := vector.NewVec(types.T_json.ToType(), proc.Mp())
	defer jsonLeft.Free(proc.Mp())
	defer jsonRight.Free(proc.Mp())
	one, err := bytejson.ParseJsonByteFromString("1")
	require.NoError(t, err)
	onePointZero, err := bytejson.ParseJsonByteFromString("1.0")
	require.NoError(t, err)
	require.NoError(t, vector.AppendBytes(jsonLeft, one, false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(jsonRight, onePointZero, false, proc.Mp()))
	require.True(t, odkuValuesEqual(jsonLeft, jsonRight),
		"JSON numeric encodings that compare equal must remain a no-op")

	floatType := types.T_float32.ToType()
	floatType.Scale = 2
	floatLeft := vector.NewVec(floatType, proc.Mp())
	floatRight := vector.NewVec(floatType, proc.Mp())
	defer floatLeft.Free(proc.Mp())
	defer floatRight.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(floatLeft, float32(1.234), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(floatRight, float32(1.231), false, proc.Mp()))
	require.True(t, odkuValuesEqual(floatLeft, floatRight),
		"FLOAT32 comparisons normalize values to the declared scale")
}

func TestODKUNoOpActionRestoresImplicitColumnsImmediately(t *testing.T) {
	type updateCase struct {
		name                                     string
		typ                                      types.Type
		before, after                            any
		beforeNull, afterNull, constant, changed bool
	}
	cases := []updateCase{{name: "integer", typ: types.T_int64.ToType(), before: int64(10), after: int64(10)}}
	for _, format := range []types.BlockScaledFormat{types.BlockScaledMXFP8, types.BlockScaledNVFP4} {
		oid := types.T_array_float8
		if format == types.BlockScaledNVFP4 {
			oid = types.T_array_float4
		}
		cell := func(text string) []byte {
			value, err := types.BlockScaledFromJSON(format, text)
			require.NoError(t, err)
			return value
		}
		one := cell(`{"g":1,"s":[1],"v":[1]}`)
		alias := cell(`{"g":1,"s":[2],"v":[0.5]}`)
		require.NotEqual(t, one, alias)
		for _, tc := range []updateCase{
			{name: "different_encoding", before: one, after: alias},
			{name: "identical_constant", before: one, after: one, constant: true},
			{name: "changed_value", before: one, after: cell(`{"g":1,"s":[1],"v":[2]}`), changed: true},
			{name: "signed_zero", before: cell(`{"g":1,"s":[1],"v":[0]}`), after: cell(`{"g":1,"s":[1],"v":[-0]}`)},
			{name: "both_null", beforeNull: true, afterNull: true},
			{name: "null_to_value", beforeNull: true, after: one, changed: true},
			{name: "value_to_null", before: one, afterNull: true, changed: true},
		} {
			tc.name = oid.String() + "/" + tc.name
			tc.typ = types.New(oid, 1, 0)
			cases = append(cases, tc)
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			newValue := func(value any, isNull bool) *vector.Vector {
				if tc.constant {
					v, err := vector.NewConstBytes(tc.typ, value.([]byte), 1, proc.Mp())
					require.NoError(t, err)
					return v
				}
				v := vector.NewVec(tc.typ, proc.Mp())
				require.NoError(t, vector.AppendAny(v, value, isNull, proc.Mp()))
				return v
			}
			storedValue := newValue(tc.before, tc.beforeNull)
			incomingValue := newValue(tc.after, tc.afterNull)
			storedTimestamp := testutil.MakeInt64Vector([]int64{100}, nil, proc.Mp())
			incomingTimestamp := testutil.MakeInt64Vector([]int64{101}, nil, proc.Mp())
			for _, vec := range []*vector.Vector{storedValue, storedTimestamp, incomingValue, incomingTimestamp} {
				defer vec.Free(proc.Mp())
			}
			left := &batch.Batch{Vecs: []*vector.Vector{storedValue, storedTimestamp}}
			right := &batch.Batch{Vecs: []*vector.Vector{incomingValue, incomingTimestamp}}
			left.SetRowCount(1)
			right.SetRowCount(1)
			execs := make([]colexec.ExpressionExecutor, 2)
			for i, typ := range []types.Type{tc.typ, types.T_int64.ToType()} {
				var err error
				execs[i], err = colexec.NewExpressionExecutor(proc, &plan.Expr{
					Typ: typ.PlanType(), Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: int32(i)}},
				})
				require.NoError(t, err)
				defer execs[i].Free()
			}
			ctr := &container{joinBat1: left, joinBat2: right, exprExecs: execs, stableCols: []int32{0, 1}}
			defer ctr.cleanStableUpdateVecs(proc)
			changed, err := ctr.applyUpdateExpressions(proc, []int32{0, 1}, []int32{0})
			require.NoError(t, err)
			require.Equal(t, tc.changed, changed == updateChanged)
			if !tc.changed {
				require.Same(t, storedValue, ctr.joinBat1.Vecs[0])
				require.Same(t, storedTimestamp, ctr.joinBat1.Vecs[1], "no-op must restore implicit values immediately")
			} else {
				require.Equal(t, tc.afterNull, ctr.joinBat1.Vecs[0].IsNull(0))
				if !tc.afterNull {
					require.Equal(t, tc.after, ctr.joinBat1.Vecs[0].GetBytesAt(0))
				}
				require.Equal(t, int64(101), vector.GetFixedAtNoTypeCheck[int64](ctr.joinBat1.Vecs[1], 0))
			}
		})
	}
}

func TestODKUValueEqualityUsesSQLFloatSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	left := vector.NewVec(types.T_float64.ToType(), proc.Mp())
	right := vector.NewVec(types.T_float64.ToType(), proc.Mp())
	defer left.Free(proc.Mp())
	defer right.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(left, math.Copysign(0, -1), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(right, float64(0), false, proc.Mp()))
	require.True(t, odkuValuesEqual(left, right), "-0 and +0 are SQL-equal and must remain a no-op")

	left.CleanOnlyData()
	right.CleanOnlyData()
	require.NoError(t, vector.AppendFixed(left, math.Float64frombits(0x7ff8000000000001), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(right, math.Float64frombits(0x7ff8000000000002), false, proc.Mp()))
	require.True(t, odkuValuesEqual(left, right), "all FLOAT NaN values are one SQL comparison peer")

	float32Left := vector.NewVec(types.T_float32.ToType(), proc.Mp())
	float32Right := vector.NewVec(types.T_float32.ToType(), proc.Mp())
	defer float32Left.Free(proc.Mp())
	defer float32Right.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(float32Left, math.Float32frombits(0x7fc00001), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(float32Right, math.Float32frombits(0x7fc00002), false, proc.Mp()))
	require.True(t, odkuValuesEqual(float32Left, float32Right),
		"FLOAT32 NaN payloads must not turn an otherwise unchanged action into a write")
}

func TestODKUValueEqualityUsesSQLNarrowVectorSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	for _, tc := range []struct {
		name  string
		typ   types.Type
		left  []byte
		right []byte
	}{
		{
			name: "float16 signed zero", typ: types.T_array_float16.ToType(),
			left:  types.ArrayToBytes([]types.Float16{types.Float16(0x8000)}),
			right: types.ArrayToBytes([]types.Float16{types.Float16(0x0000)}),
		},
		{
			name: "float16 NaN payload", typ: types.T_array_float16.ToType(),
			left:  types.ArrayToBytes([]types.Float16{types.Float16(0x7e01)}),
			right: types.ArrayToBytes([]types.Float16{types.Float16(0x7e02)}),
		},
		{
			name: "bf16 signed zero", typ: types.T_array_bf16.ToType(),
			left:  types.ArrayToBytes([]types.BF16{types.BF16(0x8000)}),
			right: types.ArrayToBytes([]types.BF16{types.BF16(0x0000)}),
		},
		{
			name: "bf16 NaN payload", typ: types.T_array_bf16.ToType(),
			left:  types.ArrayToBytes([]types.BF16{types.BF16(0x7fc1)}),
			right: types.ArrayToBytes([]types.BF16{types.BF16(0x7fc2)}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := vector.NewVec(tc.typ, proc.Mp())
			right := vector.NewVec(tc.typ, proc.Mp())
			defer left.Free(proc.Mp())
			defer right.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(left, tc.left, false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(right, tc.right, false, proc.Mp()))
			require.True(t, odkuValuesEqual(left, right))
		})
	}
}

func TestODKUFixedValueEqualityDoesNotAllocate(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	left := testutil.MakeInt64Vector([]int64{42}, nil, proc.Mp())
	right := testutil.MakeInt64Vector([]int64{42}, nil, proc.Mp())
	defer left.Free(proc.Mp())
	defer right.Free(proc.Mp())

	require.Zero(t, testing.AllocsPerRun(1000, func() {
		if !odkuValuesEqual(left, right) {
			t.Fatal("equal fixed values compared unequal")
		}
	}))
}

func TestODKUValueEqualityTreatsNullsAsEqualOnlyWhenBothAreNull(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()

	left := vector.NewVec(types.T_int32.ToType(), proc.Mp())
	right := vector.NewVec(types.T_int32.ToType(), proc.Mp())
	defer left.Free(proc.Mp())
	defer right.Free(proc.Mp())
	require.NoError(t, vector.AppendNull(left, proc.Mp()))
	require.NoError(t, vector.AppendNull(right, proc.Mp()))

	after := &batch.Batch{Vecs: []*vector.Vector{right}}
	after.SetRowCount(1)
	require.False(t, snapshotChanged([]*vector.Vector{left}, after, []int32{0}),
		"NULL to NULL is a no-op for ODKU change detection")

	right.CleanOnlyData()
	require.NoError(t, vector.AppendFixed(right, int32(1), false, proc.Mp()))
	require.True(t, snapshotChanged([]*vector.Vector{left}, after, []int32{0}),
		"NULL to a value is a logical change")
}

func TestODKUValueEqualityUsesSQLStringSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	charType := types.T_char.ToType()
	charType.Width = 4
	varcharType := types.T_varchar.ToType()
	varcharType.Width = 4

	for _, tc := range []struct {
		name  string
		typ   types.Type
		equal bool
	}{
		{name: "CHAR ignores trailing spaces", typ: charType, equal: true},
		{name: "VARCHAR preserves trailing spaces", typ: varcharType, equal: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left := vector.NewVec(tc.typ, proc.Mp())
			right := vector.NewVec(tc.typ, proc.Mp())
			defer left.Free(proc.Mp())
			defer right.Free(proc.Mp())
			require.NoError(t, vector.AppendBytes(left, []byte("a"), false, proc.Mp()))
			require.NoError(t, vector.AppendBytes(right, []byte("a   "), false, proc.Mp()))
			require.Equal(t, tc.equal, odkuValuesEqual(left, right))
		})
	}
}

func TestODKUSequentialValuesSurviveProbeAdvance(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := types.T_int32.ToType()
	leftValue := vector.NewVec(typ, proc.Mp())
	rightValue := vector.NewVec(typ, proc.Mp())
	defer leftValue.Free(proc.Mp())
	defer rightValue.Free(proc.Mp())
	require.NoError(t, vector.AppendFixed(leftValue, int32(10), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(rightValue, int32(11), false, proc.Mp()))

	exec, err := colexec.NewExpressionExecutor(proc, &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 1, ColPos: 0}},
	})
	require.NoError(t, err)
	defer exec.Free()
	leftBat := &batch.Batch{Vecs: []*vector.Vector{leftValue}}
	rightBat := &batch.Batch{Vecs: []*vector.Vector{rightValue}}
	leftBat.SetRowCount(1)
	rightBat.SetRowCount(1)
	ctr := &container{
		joinBat1:   leftBat,
		joinBat2:   rightBat,
		exprExecs:  []colexec.ExpressionExecutor{exec},
		stableCols: []int32{0}, // normally derived once by Prepare
	}
	defer ctr.cleanStableUpdateVecs(proc)

	changed, err := ctr.applyUpdateExpressions(proc, []int32{0}, []int32{0})
	require.NoError(t, err)
	require.Equal(t, updateChanged, changed)
	require.Equal(t, int32(11), vector.GetFixedAtNoTypeCheck[int32](ctr.joinBat1.Vecs[0], 0))
	require.NotSame(t, rightValue, ctr.joinBat1.Vecs[0],
		"the current row must not alias the next incoming VALUES vector")

	rightValue.CleanOnlyData()
	require.NoError(t, vector.AppendFixed(rightValue, int32(12), false, proc.Mp()))
	require.Equal(t, int32(11), vector.GetFixedAtNoTypeCheck[int32](ctr.joinBat1.Vecs[0], 0),
		"advancing the probe row must not mutate the prior logical result")
	changed, err = ctr.applyUpdateExpressions(proc, []int32{0}, []int32{0})
	require.NoError(t, err)
	require.Equal(t, updateChanged, changed)
	require.Equal(t, int32(12), vector.GetFixedAtNoTypeCheck[int32](ctr.joinBat1.Vecs[0], 0))

	for value := int32(13); value < 100; value++ {
		rightValue.CleanOnlyData()
		require.NoError(t, vector.AppendFixed(rightValue, value, false, proc.Mp()))
		changed, err = ctr.applyUpdateExpressions(proc, []int32{0}, []int32{0})
		require.NoError(t, err)
		require.Equal(t, updateChanged, changed)
	}
	require.LessOrEqual(t, len(ctr.stableUpdateVecs[0]), 2,
		"replaying an arbitrarily long duplicate group must use bounded scratch vectors")
}

func TestODKUPhysicalChangeSeparatesImplicitColumnsFromNoOp(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	typ := types.T_int64.ToType()
	oldValue := vector.NewVec(typ, proc.Mp())
	oldTimestamp := vector.NewVec(typ, proc.Mp())
	finalValue := vector.NewVec(typ, proc.Mp())
	finalTimestamp := vector.NewVec(typ, proc.Mp())
	for _, vec := range []*vector.Vector{oldValue, oldTimestamp, finalValue, finalTimestamp} {
		defer vec.Free(proc.Mp())
	}
	require.NoError(t, vector.AppendFixed(oldValue, int64(10), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(oldTimestamp, int64(100), false, proc.Mp()))
	// Repeated logical updates restored the explicit value but an implicit ON
	// UPDATE column retained the effect of the earlier changing action.
	require.NoError(t, vector.AppendFixed(finalValue, int64(10), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(finalTimestamp, int64(101), false, proc.Mp()))
	final := &batch.Batch{Vecs: []*vector.Vector{finalValue, finalTimestamp}}
	final.SetRowCount(1)

	require.True(t, odkuPhysicalChanged(
		false, true, []*vector.Vector{oldValue, oldTimestamp}, final, []int32{0, 1}),
		"an implicit-column change must survive when an earlier logical action changed the row")
	require.False(t, odkuPhysicalChanged(
		false, false, []*vector.Vector{oldValue, oldTimestamp}, final, []int32{0, 1}),
		"a pure no-op must not fire an implicit ON UPDATE expression")
	require.True(t, odkuPhysicalChanged(
		true, false, []*vector.Vector{oldValue, oldTimestamp},
		&batch.Batch{Vecs: []*vector.Vector{oldValue, oldTimestamp}}, []int32{0, 1}),
		"a new-key group must retain its INSERT write even when later actions restore the image")
}

func TestODKUStableVectorPoolSurvivesJoinBatchWidthChange(t *testing.T) {
	proc := testutil.NewProcess(t)
	baseline := proc.Mp().CurrNB()
	typ := types.T_varchar.ToType()
	first := vector.NewVec(typ, proc.Mp())
	second := vector.NewVec(typ, proc.Mp())
	extra := vector.NewVec(types.T_int32.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(first, []byte("first allocation"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(second, []byte("second allocation"), false, proc.Mp()))
	require.NoError(t, vector.AppendFixed(extra, int32(1), false, proc.Mp()))

	ctr := container{stableCols: []int32{0}}
	ctr.joinBat1 = &batch.Batch{Vecs: []*vector.Vector{first}}
	ctr.joinBat1.SetRowCount(1)
	require.NoError(t, ctr.stabilizeUpdateVectors(proc))
	owned := ctr.stableUpdateVecs[0][0]

	ctr.joinBat1 = &batch.Batch{Vecs: []*vector.Vector{second, extra}}
	ctr.joinBat1.SetRowCount(1)
	require.NoError(t, ctr.stabilizeUpdateVectors(proc))
	require.Contains(t, ctr.stableUpdateVecs[0], owned,
		"widening the join batch must preserve ownership of prior scratch vectors")

	ctr.cleanStableUpdateVecs(proc)
	first.Free(proc.Mp())
	second.Free(proc.Mp())
	extra.Free(proc.Mp())
	require.Equal(t, baseline, proc.Mp().CurrNB())
	proc.Free()
}

func TestODKUOrdinalRejectsSignedIDReinterpretation(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	for _, value := range []int64{-1, 1} {
		vec := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		require.NoError(t, vector.AppendFixed(vec, value, false, proc.Mp()))
		_, validID := odkuUint64At(vec, 0)
		require.True(t, validID)
		_, validOrdinal := odkuOrdinalAt(vec, 0)
		require.False(t, validOrdinal)
		vec.Free(proc.Mp())
	}
}

func TestODKUParentMembershipLifetime(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	registry, err := mpool.NewAllocationAccountRegistry(1, 64)
	require.NoError(t, err)
	account, err := registry.Open(32 << 20)
	require.NoError(t, err)
	row := batch.NewWithSize(1)
	row.Vecs[0] = vector.NewVec(types.T_int32.ToType(), proc.Mp())
	defer row.Clean(proc.Mp())
	require.NoError(t, vector.AppendFixed(row.Vecs[0], int32(7), false, proc.Mp()))
	row.SetRowCount(1)
	key := &plan.Expr{Typ: plan.Type{Id: int32(types.T_int32)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{}}}
	opens := 0
	p := parentMembership{account: account, allocation: proc.Mp(), constraint: &ParentConstraint{
		Cols: []int32{0}, ParentKeys: []*plan.Expr{key}, ChildKeys: []*plan.Expr{key},
		Visit: func(_ *process.Process, _ *mpool.MPool, _ *mpool.AllocationAccount, visit func(*batch.Batch) error) error {
			opens++
			if err := visit(row); err != nil {
				return err
			}
			if opens == 1 {
				return context.Canceled
			}
			return nil
		},
	}}
	_, err = p.contains(proc, row, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, account.Snapshot().Used)
	ok, err := p.contains(proc, row, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, vector.SetFixedAtNoTypeCheck(row.Vecs[0], 0, int32(9)))
	ok, err = p.contains(proc, row, nil)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, 2, opens)
	p.free()
	require.Zero(t, account.Snapshot().Used)
}
