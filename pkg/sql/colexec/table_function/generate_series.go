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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type genNumState[T int32 | int64] struct {
	start, end, step, next T
	exhausted              bool
}

func (g *genNumState[T]) rewind() {
	g.next = g.start
	g.exhausted = false
}

type genDatetimeState struct {
	start, end, next types.Datetime
	step             int64
	tp               types.IntervalType // used by handleDateTime
	scale            int32
}

type generateSeriesArg struct {
	i64State genNumState[int64]
	dtState  genDatetimeState

	// holding output batch of generate_series, we own it.
	batch *batch.Batch
}

func getInt64Value(proc *process.Process, vec *vector.Vector, nth int, nullOK bool, errMsg string) (int64, bool, error) {
	// Vector.IsNull, inlined because this runs for every input row: a constant
	// NULL may have no data and no bit in its null bitmap.
	row, constant := nth, vec.IsConst()
	if constant {
		row = 0
	}
	if vec.GetNulls().Contains(uint64(row)) || constant && len(vec.GetData()) == 0 {
		if nullOK {
			return 0, false, nil
		}
		return 0, false, moerr.NewInvalidInputf(proc.Ctx, "the value of %s can't be NULL", errMsg)
	}
	switch vec.GetType().Oid {
	case types.T_int32:
		return int64(vector.GetFixedAtNoTypeCheck[int32](vec, row)), true, nil
	case types.T_int64:
		return vector.GetFixedAtNoTypeCheck[int64](vec, row), true, nil
	default:
		return 0, false, moerr.NewInvalidInputf(proc.Ctx, "the type of %s must be int32 or int64", errMsg)
	}
}

func initStartAndEndNumNoTypeCheck(gs *genNumState[int64], proc *process.Process, startVec, endVec, stepVec *vector.Vector, nth int) error {
	if startVec == nil {
		gs.start = 1
	} else {
		start, _, err := getInt64Value(proc, startVec, nth, false, "generate_series start")
		if err != nil {
			return err
		}
		gs.start = start
	}

	// end vec is always not null
	end, _, err := getInt64Value(proc, endVec, nth, false, "generate_series end")
	if err != nil {
		return err
	}
	gs.end = end

	if stepVec == nil {
		if gs.start < gs.end {
			gs.step = 1
		} else {
			gs.step = -1
		}
	} else {
		step, _, err := getInt64Value(proc, stepVec, nth, false, "generate_series step")
		if err != nil {
			return err
		}
		gs.step = step
	}
	if gs.step == 0 {
		return moerr.NewInvalidInput(proc.Ctx, "generate_series step cannot be zero")
	}
	gs.rewind()
	return nil
}

func initDateTimeStep(gs *genDatetimeState,
	proc *process.Process, stepVec *vector.Vector, nthRow int) error {
	var err error
	if stepVec == nil || stepVec.GetType().Oid != types.T_varchar {
		return moerr.NewInvalidInput(proc.Ctx, "generate_series datetime must specify step using varchar")
	}
	if stepVec.IsNull(uint64(nthRow)) {
		return moerr.NewInvalidInput(proc.Ctx, "generate_series datetime step can't be NULL")
	}
	stepStr := stepVec.GetStringAt(nthRow)
	stepStr = strings.TrimSpace(stepStr)
	stepStr = strings.TrimSuffix(stepStr, "s")
	stepStr = strings.TrimSuffix(stepStr, "(s)")
	s := strings.Split(stepStr, " ")
	if len(s) != 2 {
		return moerr.NewInvalidInputf(proc.Ctx, "invalid step '%s'", stepStr)
	}
	gs.step, err = strconv.ParseInt(s[0], 10, 64)
	if err != nil {
		return err
	}
	if gs.step == 0 {
		return moerr.NewInvalidInput(proc.Ctx, "generate_series step cannot be zero")
	}
	gs.tp, err = types.IntervalTypeOf(s[1])
	return err
}

func initStartAndEndDatetime(gs *genDatetimeState,
	proc *process.Process, startVec, endVec *vector.Vector, nthRow int) error {
	if startVec.IsNull(uint64(nthRow)) {
		return moerr.NewInvalidInput(proc.Ctx, "generate_series datetime start can't be NULL")
	}
	gs.start = vector.GetFixedAtWithTypeCheck[types.Datetime](startVec, nthRow)
	if endVec.IsNull(uint64(nthRow)) {
		return moerr.NewInvalidInput(proc.Ctx, "generate_series datetime end can't be NULL")
	}
	gs.end = vector.GetFixedAtWithTypeCheck[types.Datetime](endVec, nthRow)
	gs.next = gs.start
	return nil
}

func generateSeriesPrepare(proc *process.Process, tableFunction *TableFunction) (tvfState, error) {
	st := new(generateSeriesArg)
	var err error
	tableFunction.ctr.executorsForArgs, err = colexec.NewExpressionExecutorsFromPlanExpressions(proc, tableFunction.Args)
	if err != nil {
		return st, err
	}
	if _, sarg, ok := fault.TriggerFault("fj/cn/generate_series_partial_prepare"); ok {
		return st, moerr.NewInvalidStatef(proc.Ctx, "generate_series partial prepare fault: %s", sarg)
	}
	tableFunction.ctr.argVecs = make([]*vector.Vector, len(tableFunction.Args))
	return st, err
}

func (g *generateSeriesArg) end(tf *TableFunction, proc *process.Process) error {
	return nil
}

func (g *generateSeriesArg) reset(tf *TableFunction, proc *process.Process) {
	g.i64State.rewind()
	if g.batch != nil {
		g.batch.CleanOnlyData()
	}
}

func (g *generateSeriesArg) free(tf *TableFunction, proc *process.Process, pipelineFailed bool, err error) {
	if g.batch != nil {
		g.batch.Clean(proc.Mp())
	}
}

func (g *generateSeriesArg) start(tf *TableFunction, proc *process.Process, nthRow int, analyzer process.Analyzer) error {
	var err error
	if tf.CanOpt {
		if g.batch == nil {
			g.batch = tf.createResultBatch(proc.Mp())
		} else {
			g.batch.CleanOnlyData()
		}
		return err
	}
	var startVec, endVec, stepVec *vector.Vector
	// get result type, this should happen in parpare.
	// no matter how many args, the first arg is always the correct output type.
	if len(tf.ctr.executorsForArgs) == 1 {
		endVec = tf.ctr.argVecs[0]
	} else if len(tf.ctr.executorsForArgs) == 2 {
		startVec = tf.ctr.argVecs[0]
		endVec = tf.ctr.argVecs[1]
	} else {
		startVec = tf.ctr.argVecs[0]
		endVec = tf.ctr.argVecs[1]
		stepVec = tf.ctr.argVecs[2]
	}

	resTyp := tf.ctr.argVecs[0].GetType()
	switch resTyp.Oid {
	case types.T_int32, types.T_int64:
		if err = initStartAndEndNumNoTypeCheck(&g.i64State, proc, startVec, endVec, stepVec, nthRow); err != nil {
			return err
		}
		if stepVec == nil && startVec != nil {
			g.i64State.capUnitStepSeries(tf.Limit.GetLit().GetU64Val())
		}

	case types.T_datetime:
		g.dtState.scale = resTyp.Scale
		if err = initDateTimeStep(&g.dtState, proc, stepVec, nthRow); err != nil {
			return err
		}
		// step has been handled, here pass in nil
		if err = initStartAndEndDatetime(&g.dtState, proc, startVec, endVec, nthRow); err != nil {
			return err
		}
	default:
		return moerr.NewNotSupportedf(proc.Ctx, "generate_series not support type %s", resTyp.Oid.String())
	}

	// call cleans the batch before it fills it.
	if g.batch == nil {
		g.batch = tf.createResultBatch(proc.Mp())
	}

	return nil
}

// capUnitStepSeries shortens the validated two-argument range once per start.
// Using an endpoint keeps the bound cumulative across all generated batches.
func (g *genNumState[T]) capUnitStepSeries(limit uint64) {
	if limit == 0 {
		return
	}
	lastIndex := limit - 1
	// Unsigned distances can represent the full signed endpoint range. Only
	// reconstruct an endpoint when the index is inside the original range.
	if g.step > 0 && lastIndex < uint64(g.end)-uint64(g.start) {
		g.end = T(uint64(g.start) + lastIndex)
	}
	if g.step < 0 && lastIndex < uint64(g.start)-uint64(g.end) {
		g.end = T(uint64(g.start) - lastIndex)
	}
}

func buildNextNumBatch[T int32 | int64](g *genNumState[int64], rbat *batch.Batch, maxSz int, proc *process.Process) error {
	if g.exhausted || maxSz <= 0 {
		return nil
	}

	// Unsigned distances cover the entire BIGINT domain, including a
	// descending step of MinInt64. Count steps before adding the first row
	// because a unit-step series can contain 2^64 rows.
	var distance, stride uint64
	switch {
	case g.step > 0 && g.start <= g.next && g.next <= g.end:
		distance, stride = uint64(g.end)-uint64(g.next), uint64(g.step)
	case g.step < 0 && g.start >= g.next && g.next >= g.end:
		distance, stride = uint64(g.next)-uint64(g.end), -uint64(g.step)
	default:
		return nil
	}
	steps := distance / stride
	lastBatch := steps < uint64(maxSz)
	n := maxSz
	if lastBatch {
		n = int(steps) + 1
	}

	vec := rbat.Vecs[0]
	if err := vec.PreExtend(n, proc.Mp()); err != nil {
		return err
	}
	vec.SetLength(n)
	values := vector.MustFixedColWithTypeCheck[T](vec)
	value := g.next
	values[0] = T(value)
	for i := 1; i < n; i++ {
		value += g.step
		values[i] = T(value)
	}
	// No out-of-range sentinel exists when the last step would wrap.
	g.exhausted = lastBatch
	if !lastBatch {
		g.next = value + g.step
	}
	rbat.SetRowCount(n)
	return nil
}

func (g *genDatetimeState) contains(value types.Datetime) bool {
	if g.step > 0 {
		return value >= g.start && value <= g.end
	}
	return value <= g.start && value >= g.end
}

func buildNextDatetimeBatch(g *genDatetimeState, rbat *batch.Batch, maxSz int, proc *process.Process) error {
	vec, mp := rbat.Vecs[0], proc.Mp()
	next := g.next
	for i := 0; i < maxSz; i++ {
		if !g.contains(next) {
			break
		}
		if err := vector.AppendFixed(vec, next, false, mp); err != nil {
			return err
		}
		var ok bool
		next, ok = next.AddInterval(g.step, g.tp, types.DateTimeType)
		if !ok {
			return moerr.NewInvalidInputf(proc.Ctx, "invalid step '%v %v'", g.step, g.tp)
		}
	}
	g.next = next
	rbat.SetRowCount(vec.Length())
	return nil
}

func buildNextDatetimeStringBatch(g *genDatetimeState, rbat *batch.Batch, maxSz int, proc *process.Process) error {
	vec, mp := rbat.Vecs[0], proc.Mp()
	next := g.next
	for i := 0; i < maxSz; i++ {
		if !g.contains(next) {
			break
		}
		if err := vector.AppendBytes(vec, []byte(next.String2(g.scale)), false, mp); err != nil {
			return err
		}
		var ok bool
		next, ok = next.AddInterval(g.step, g.tp, types.DateTimeType)
		if !ok {
			return moerr.NewInvalidInputf(proc.Ctx, "invalid step '%v %v'", g.step, g.tp)
		}
	}
	g.next = next
	rbat.SetRowCount(vec.Length())
	return nil
}

func (g *generateSeriesArg) call(tf *TableFunction, proc *process.Process) (vm.CallResult, error) {
	// clean up previous batch
	g.batch.CleanOnlyData()
	var err error
	switch g.batch.Vecs[0].GetType().Oid {
	case types.T_int32:
		err = buildNextNumBatch[int32](&g.i64State, g.batch, 8192, proc)
	case types.T_int64:
		err = buildNextNumBatch[int64](&g.i64State, g.batch, 8192, proc)
	case types.T_datetime:
		err = buildNextDatetimeBatch(&g.dtState, g.batch, 8192, proc)
	case types.T_varchar:
		err = buildNextDatetimeStringBatch(&g.dtState, g.batch, 8192, proc)
	}
	if err != nil {
		return vm.CancelResult, err
	}
	if g.batch.RowCount() == 0 {
		// we are done
		return vm.CancelResult, nil
	}
	return vm.CallResult{Status: vm.ExecNext, Batch: g.batch}, nil
}
