// Copyright 2022 Matrix Origin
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

package table_function

import (
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type Kase[T int32 | int64] struct {
	start T
	end   T
	step  T
	res   []T
	err   bool
}

func TestDoGenerateInt32(t *testing.T) {
	numTest[int32](t, types.T_int32)
}
func TestDoGenerateInt64(t *testing.T) {
	numTest[int64](t, types.T_int64)
}

func numTest[T int32 | int64](t *testing.T, typ types.T) {
	kases := []Kase[T]{
		{
			start: 1,
			end:   10,
			step:  1,
			res:   []T{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
		},
		{
			start: 1,
			end:   10,
			step:  2,
			res:   []T{1, 3, 5, 7, 9},
		},
		{
			start: 1,
			end:   10,
			step:  -1,
			res:   []T{},
		},
		{
			start: 10,
			end:   1,
			step:  -1,
			res:   []T{10, 9, 8, 7, 6, 5, 4, 3, 2, 1},
		},
		{
			start: 10,
			end:   1,
			step:  -2,
			res:   []T{10, 8, 6, 4, 2},
		},
		{
			start: 10,
			end:   1,
			step:  1,
			res:   []T{},
		},
		{
			start: 1,
			end:   10,
			step:  0,
			err:   true,
		},
		{
			start: 1,
			end:   10,
			step:  -1,
			res:   []T{},
		},
		{
			start: 1,
			end:   1,
			step:  0,
			err:   true,
		},
		{
			start: 1,
			end:   1,
			step:  1,
			res:   []T{1},
		},
		{
			start: math.MaxInt32 - 1,
			end:   math.MaxInt32,
			step:  1,
			res:   []T{math.MaxInt32 - 1, math.MaxInt32},
		},
		{
			start: math.MaxInt32,
			end:   math.MaxInt32 - 1,
			step:  -1,
			res:   []T{math.MaxInt32, math.MaxInt32 - 1},
		},
		{
			start: math.MinInt32,
			end:   math.MinInt32 + 100,
			step:  19,
			res:   []T{math.MinInt32, math.MinInt32 + 19, math.MinInt32 + 38, math.MinInt32 + 57, math.MinInt32 + 76, math.MinInt32 + 95},
		},
		{
			start: math.MinInt32 + 100,
			end:   math.MinInt32,
			step:  -19,
			res:   []T{math.MinInt32 + 100, math.MinInt32 + 81, math.MinInt32 + 62, math.MinInt32 + 43, math.MinInt32 + 24, math.MinInt32 + 5},
		},
	}

	proc := testutil.NewProc(t)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(typ.ToType(), proc.Mp())
	defer bat.Clean(proc.Mp())

	check := func(kase Kase[T]) {
		t.Helper()
		startVec, err := vector.NewConstFixed[T](typ.ToType(), kase.start, 1, proc.Mp())
		require.NoError(t, err)
		defer startVec.Free(proc.Mp())
		endVec, err := vector.NewConstFixed[T](typ.ToType(), kase.end, 1, proc.Mp())
		require.NoError(t, err)
		defer endVec.Free(proc.Mp())
		stepVec, err := vector.NewConstFixed[T](typ.ToType(), kase.step, 1, proc.Mp())
		require.NoError(t, err)
		defer stepVec.Free(proc.Mp())

		var gs genNumState[int64]
		err = initStartAndEndNumNoTypeCheck(&gs, proc, startVec, endVec, stepVec, 0)
		if kase.err {
			require.Error(t, err)
			return
		}
		require.NoError(t, err)

		result := make([]T, 0, len(kase.res))
		for {
			bat.CleanOnlyData()
			require.NoError(t, buildNextNumBatch[T](&gs, bat, 3, proc))
			if bat.RowCount() == 0 {
				break
			}
			require.LessOrEqual(t, len(result)+bat.RowCount(), len(kase.res))
			result = append(result, vector.MustFixedColWithTypeCheck[T](bat.Vecs[0])...)
		}
		require.Equal(t, kase.res, result)
	}
	for _, kase := range kases {
		check(kase)
	}
}

func TestIntegerSeriesBatchBoundaries(t *testing.T) {
	proc := testutil.NewProc(t)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer bat.Clean(proc.Mp())

	for _, tc := range []struct {
		name             string
		start, end, step int64
		batches          [][]int64
	}{
		{"exact full batch", 0, math.MinInt64, math.MinInt64, [][]int64{{0, math.MinInt64}, nil}},
		{"partial last batch", math.MinInt64, math.MaxInt64, math.MaxInt64, [][]int64{{math.MinInt64, -1}, {math.MaxInt64 - 1}, nil}},
		// The complete series has 2^64 rows. Check only the first two batches.
		{"full width", math.MinInt64, math.MaxInt64, 1, [][]int64{{math.MinInt64, math.MinInt64 + 1}, {math.MinInt64 + 2, math.MinInt64 + 3}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gs := genNumState[int64]{start: tc.start, next: tc.start, end: tc.end, step: tc.step}
			for _, want := range tc.batches {
				bat.CleanOnlyData()
				require.NoError(t, buildNextNumBatch[int64](&gs, bat, 2, proc))
				require.Equal(t, len(want), bat.RowCount())
				for i, value := range want {
					require.Equal(t, value, vector.GetFixedAtWithTypeCheck[int64](bat.Vecs[0], i))
				}
			}
		})
	}
}

func TestGenerateTimestamp(t *testing.T) {
	kases := []struct {
		start string
		end   string
		step  string
		res   []types.Datetime
		err   bool
	}{
		{
			start: "2019-01-01 00:00:00",
			end:   "2019-01-01 00:01:00",
			step:  "30 second",
			res: []types.Datetime{
				transStr2Datetime("2019-01-01 00:00:00"),
				transStr2Datetime("2019-01-01 00:00:30"),
				transStr2Datetime("2019-01-01 00:01:00"),
			},
		},
		{
			start: "2019-01-01 00:01:00",
			end:   "2019-01-01 00:00:00",
			step:  "-30 second",
			res: []types.Datetime{
				transStr2Datetime("2019-01-01 00:01:00"),
				transStr2Datetime("2019-01-01 00:00:30"),
				transStr2Datetime("2019-01-01 00:00:00"),
			},
		},
		{
			start: "2019-01-01 00:00:00",
			end:   "2019-01-01 00:01:00",
			step:  "30 minute",
			res: []types.Datetime{
				transStr2Datetime("2019-01-01 00:00:00"),
			},
		},
		{
			start: "2020-02-29 00:01:00",
			end:   "2021-03-01 00:00:00",
			step:  "1 year",
			res: []types.Datetime{
				transStr2Datetime("2020-02-29 00:01:00"),
				transStr2Datetime("2021-02-28 00:01:00"),
			},
		},
		{
			start: "2020-02-29 00:01:00",
			end:   "2021-03-01 00:00:00",
			step:  "1 month",
			res: []types.Datetime{
				transStr2Datetime("2020-02-29 00:01:00"),
				transStr2Datetime("2020-03-29 00:01:00"),
				transStr2Datetime("2020-04-29 00:01:00"),
				transStr2Datetime("2020-05-29 00:01:00"),
				transStr2Datetime("2020-06-29 00:01:00"),
				transStr2Datetime("2020-07-29 00:01:00"),
				transStr2Datetime("2020-08-29 00:01:00"),
				transStr2Datetime("2020-09-29 00:01:00"),
				transStr2Datetime("2020-10-29 00:01:00"),
				transStr2Datetime("2020-11-29 00:01:00"),
				transStr2Datetime("2020-12-29 00:01:00"),
				transStr2Datetime("2021-01-29 00:01:00"),
				transStr2Datetime("2021-02-28 00:01:00"),
			},
		},
		{
			start: "2020-02-29 00:01:00",
			end:   "2021-03-01 00:00:00",
			step:  "1 year",
			res: []types.Datetime{
				transStr2Datetime("2020-02-29 00:01:00"),
				transStr2Datetime("2021-02-28 00:01:00"),
			},
		},
		{
			start: "2020-02-28 00:01:00",
			end:   "2021-03-01 00:00:00",
			step:  "1 year",
			res: []types.Datetime{
				transStr2Datetime("2020-02-28 00:01:00"),
				transStr2Datetime("2021-02-28 00:01:00"),
			},
		},
	}

	proc := testutil.NewProc(t)
	for _, kase := range kases {
		var err error
		var gs genDatetimeState

		var scale int32
		p1, p2 := getScale(kase.start), getScale(kase.end)
		if p1 > p2 {
			scale = p1
		} else {
			scale = p2
		}

		start, err := types.ParseDatetime(kase.start, scale)
		require.Nil(t, err)
		end, err := types.ParseDatetime(kase.end, scale)
		require.Nil(t, err)

		startVec, _ := vector.NewConstFixed[types.Datetime](types.T_datetime.ToType(), start, 1, proc.Mp())
		endVec, _ := vector.NewConstFixed[types.Datetime](types.T_datetime.ToType(), end, 1, proc.Mp())
		stepVec, _ := vector.NewConstBytes(types.T_varchar.ToType(), []byte(kase.step), 1, proc.Mp())

		err = initDateTimeStep(&gs, proc, stepVec, 0)
		if err != nil {
			require.True(t, kase.err)
			continue
		}
		err = initStartAndEndDatetime(&gs, proc, startVec, endVec, 0)
		if err != nil {
			require.True(t, kase.err)
			continue
		}

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_datetime.ToType(), proc.Mp())
		var res []types.Datetime

		for {
			bat.CleanOnlyData()
			require.NoError(t, buildNextDatetimeBatch(&gs, bat, 3, proc))
			if bat.RowCount() == 0 {
				break
			}
			vec := bat.GetVector(0)
			for i := 0; i < bat.RowCount(); i++ {
				val := vector.GetFixedAtWithTypeCheck[types.Datetime](vec, i)
				res = append(res, val)
			}
		}
		if len(kase.res) == 0 {
			require.True(t, len(res) == 0)
		} else {
			require.Equal(t, kase.res, res)
		}
	}
}

func TestGenerateSeriesUsesPreparedResultSchema(t *testing.T) {
	proc := testutil.NewProc(t)
	datetimeType := types.T_datetime.ToTypeWithScale(6)
	start, err := types.ParseDatetime("2020-02-29 23:59:59.124356", datetimeType.Scale)
	require.NoError(t, err)
	end, err := types.ParseDatetime("2020-02-29 23:59:59.124360", datetimeType.Scale)
	require.NoError(t, err)

	startVec, err := vector.NewConstFixed[types.Datetime](datetimeType, start, 1, proc.Mp())
	require.NoError(t, err)
	defer startVec.Free(proc.Mp())
	endVec, err := vector.NewConstFixed[types.Datetime](datetimeType, end, 1, proc.Mp())
	require.NoError(t, err)
	defer endVec.Free(proc.Mp())
	stepVec, err := vector.NewConstBytes(types.T_varchar.ToType(), []byte("1 microsecond"), 1, proc.Mp())
	require.NoError(t, err)
	defer stepVec.Free(proc.Mp())

	tf := &TableFunction{
		Attrs: []string{"result"},
		Rets: []*plan.ColDef{{
			Name: "result",
			Typ: plan.Type{
				Id:    int32(types.T_datetime),
				Scale: datetimeType.Scale,
			},
		}},
	}
	tf.ctr.executorsForArgs = make([]colexec.ExpressionExecutor, 3)
	tf.ctr.argVecs = []*vector.Vector{startVec, endVec, stepVec}
	tf.ctr.retSchema = []types.Type{datetimeType}
	originalRet := tf.Rets[0].Typ
	originalSchema := tf.ctr.retSchema[0]

	state := new(generateSeriesArg)
	require.NoError(t, state.start(tf, proc, 0, nil))
	defer state.free(tf, proc, false, nil)
	require.Equal(t, originalRet, tf.Rets[0].Typ)
	require.Equal(t, originalSchema, tf.ctr.retSchema[0])

	result, err := state.call(tf, proc)
	require.NoError(t, err)
	require.Equal(t, datetimeType, *result.Batch.Vecs[0].GetType())
	require.Equal(t, "2020-02-29 23:59:59.124356", vector.GetFixedAtWithTypeCheck[types.Datetime](result.Batch.Vecs[0], 0).String2(datetimeType.Scale))

	stringType := types.T_varchar.ToType()
	stringTF := &TableFunction{
		Attrs: []string{"result"},
		Rets: []*plan.ColDef{{
			Name: "result",
			Typ:  plan.Type{Id: int32(types.T_varchar), Width: stringType.Width},
		}},
	}
	stringTF.ctr.executorsForArgs = make([]colexec.ExpressionExecutor, 3)
	stringTF.ctr.argVecs = []*vector.Vector{startVec, endVec, stepVec}
	stringTF.ctr.retSchema = []types.Type{stringType}
	originalStringRet := stringTF.Rets[0].Typ

	stringState := new(generateSeriesArg)
	require.NoError(t, stringState.start(stringTF, proc, 0, nil))
	defer stringState.free(stringTF, proc, false, nil)
	require.Equal(t, originalStringRet, stringTF.Rets[0].Typ)
	stringResult, err := stringState.call(stringTF, proc)
	require.NoError(t, err)
	require.Equal(t, types.T_varchar, stringResult.Batch.Vecs[0].GetType().Oid)
	require.Equal(t, "2020-02-29 23:59:59.124356", stringResult.Batch.Vecs[0].GetStringAt(0))
}

func TestGenerateDatetimeSeriesRejectsInvalidNextStep(t *testing.T) {
	proc := testutil.NewProc(t)
	minimum := types.DatetimeFromClock(types.MinDatetimeYear, 1, 1, 0, 0, 0, 0)

	for _, test := range []struct {
		name   string
		newVec func() *vector.Vector
		build  func(*genDatetimeState, *batch.Batch, int, *process.Process) error
	}{
		{
			name:   "datetime",
			newVec: func() *vector.Vector { return vector.NewVec(types.T_datetime.ToTypeWithScale(6), proc.Mp()) },
			build:  buildNextDatetimeBatch,
		},
		{
			name:   "string",
			newVec: func() *vector.Vector { return vector.NewVec(types.T_varchar.ToType(), proc.Mp()) },
			build:  buildNextDatetimeStringBatch,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			state := &genDatetimeState{
				start: minimum,
				end:   minimum,
				next:  minimum,
				step:  -1,
				tp:    types.MicroSecond,
				scale: 6,
			}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = test.newVec()
			owner := &generateSeriesArg{batch: bat}
			t.Cleanup(func() { owner.free(nil, proc, false, nil) })

			err := test.build(state, bat, 1, proc)
			require.Error(t, err)
			require.Contains(t, err.Error(), "invalid step")
			require.Equal(t, state.start, state.next)

			owner.reset(nil, proc)
			require.Zero(t, owner.batch.RowCount())
		})
	}
}

func TestGenerateDatetimeSeriesRejectsFixedUnitStepOverflow(t *testing.T) {
	proc := testutil.NewProc(t)
	units := []struct {
		name string
		tp   types.IntervalType
	}{
		{name: "second", tp: types.Second},
		{name: "minute", tp: types.Minute},
		{name: "hour", tp: types.Hour},
		{name: "day", tp: types.Day},
		{name: "week", tp: types.Week},
	}
	builders := []struct {
		name   string
		newVec func() *vector.Vector
		build  func(*genDatetimeState, *batch.Batch, int, *process.Process) error
	}{
		{
			name:   "datetime",
			newVec: func() *vector.Vector { return vector.NewVec(types.T_datetime.ToTypeWithScale(6), proc.Mp()) },
			build:  buildNextDatetimeBatch,
		},
		{
			name:   "varchar",
			newVec: func() *vector.Vector { return vector.NewVec(types.T_varchar.ToType(), proc.Mp()) },
			build:  buildNextDatetimeStringBatch,
		},
	}

	for _, unit := range units {
		for _, step := range []int64{1 << 58, -(1 << 58)} {
			for _, builder := range builders {
				name := unit.name + "/" + builder.name
				if step < 0 {
					name += "/negative"
				} else {
					name += "/positive"
				}
				t.Run(name, func(t *testing.T) {
					start := types.DatetimeFromClock(2020, 1, 1, 0, 0, 0, 0)
					end := types.DatetimeFromClock(2021, 1, 1, 0, 0, 0, 0)
					if step < 0 {
						start, end = end, start
					}
					state := &genDatetimeState{
						start: start,
						end:   end,
						next:  start,
						step:  step,
						tp:    unit.tp,
						scale: 6,
					}
					bat := batch.NewWithSize(1)
					bat.Vecs[0] = builder.newVec()
					owner := &generateSeriesArg{batch: bat}
					t.Cleanup(func() { owner.free(nil, proc, false, nil) })

					// A single-row call used to return nil with next unchanged,
					// allowing the caller to request identical batches forever.
					err := builder.build(state, bat, 1, proc)
					require.Error(t, err)
					require.Contains(t, err.Error(), "invalid step")
					require.Equal(t, state.start, state.next)
				})
			}
		}
	}
}

func TestInitStartAndEndNumNoTypeCheck(t *testing.T) {
	proc := testutil.NewProc(t)
	tests := []struct {
		name    string
		start   interface{}
		end     interface{}
		step    interface{}
		wantErr bool
	}{
		{"ValidInt32", int32(1), int32(10), int32(1), false},
		{"ValidInt64", int64(1), int64(10), int64(1), false},
		{"StepZero", int32(1), int32(10), int32(0), true},
		{"InvalidStartType", "1", int32(10), int32(1), true},
		{"InvalidEndType", int32(1), "10", int32(1), true},
		{"InvalidStepType", int32(1), int32(10), "1", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gs genNumState[int64]
			startVec, endVec, stepVec := createVectors(tt.start, tt.end, tt.step, proc)
			err := initStartAndEndNumNoTypeCheck(&gs, proc, startVec, endVec, stepVec, 0)
			if (err != nil) != tt.wantErr {
				t.Errorf("initStartAndEndNumNoTypeCheck() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func createVectors(start, end, step interface{}, proc *process.Process) (*vector.Vector, *vector.Vector, *vector.Vector) {
	var startVec, endVec, stepVec *vector.Vector
	if start != nil {
		startVec = createVector(start, proc)
	}
	if end != nil {
		endVec = createVector(end, proc)
	}
	if step != nil {
		stepVec = createVector(step, proc)
	}
	return startVec, endVec, stepVec
}

func createVector(value interface{}, proc *process.Process) *vector.Vector {
	switch v := value.(type) {
	case int32:
		vec, _ := vector.NewConstFixed(types.T_int32.ToType(), v, 1, proc.Mp())
		return vec
	case int64:
		vec, _ := vector.NewConstFixed(types.T_int64.ToType(), v, 1, proc.Mp())
		return vec
	case string:
		vec, _ := vector.NewConstBytes(types.T_varchar.ToType(), []byte(v), 1, proc.Mp())
		return vec
	default:
		return nil
	}
}

func transStr2Datetime(s string) types.Datetime {
	scale := getScale(s)
	t, err := types.ParseDatetime(s, scale)
	if err != nil {
		logutil.Errorf("parse timestamp '%s' failed", s)
	}
	return t
}

func getScale(s string) int32 {
	var scale int32
	ss := strings.Split(s, ".")
	if len(ss) > 1 {
		scale = int32(len(ss[1]))
	}
	return scale
}

func TestGenerateDatetimeSeriesAllocationFailure(t *testing.T) {
	mp, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	start := types.DatetimeFromClock(2020, 1, 1, 0, 0, 0, 0)
	end := types.DatetimeFromClock(2020, 1, 3, 0, 0, 0, 0)
	for _, oid := range []types.T{types.T_datetime, types.T_varchar} {
		t.Run(oid.String(), func(t *testing.T) {
			g := generateSeriesArg{dtState: genDatetimeState{start: start, next: start, end: end, step: 1, tp: types.Day, scale: 6}}
			g.batch = batch.NewWithTypes([]types.Type{oid.ToType()}, mp)
			defer g.free(nil, proc, false, nil)
			held, err := mp.Alloc(1<<20-int(mp.CurrNB()), true)
			require.NoError(t, err)
			res, err := g.call(nil, proc)
			mp.Free(held)
			require.Zero(t, g.batch.RowCount())
			require.Error(t, err)
			require.Nil(t, res.Batch)
			require.Equal(t, start, g.dtState.next)
			res, err = g.call(nil, proc)
			require.NoError(t, err)
			require.Equal(t, 3, res.Batch.RowCount())
			vec := res.Batch.Vecs[0]
			require.Equal(t, 3, vec.Length())
			if oid == types.T_datetime {
				require.Equal(t, start, vector.GetFixedAtWithTypeCheck[types.Datetime](vec, 0))
				require.Equal(t, end, vector.GetFixedAtWithTypeCheck[types.Datetime](vec, 2))
			} else {
				require.Equal(t, start.String2(6), string(vec.GetBytesAt(0)))
				require.Equal(t, end.String2(6), string(vec.GetBytesAt(2)))
			}
		})
	}
}
