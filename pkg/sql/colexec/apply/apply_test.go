// Copyright 2024 Matrix Origin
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

package apply

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	_ "github.com/matrixorigin/matrixone/pkg/indexplugin/all"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestString(t *testing.T) {
	tests := []struct {
		name      string
		applyType int
		want      string
	}{
		{name: "cross", applyType: CROSS, want: "apply: cross apply "},
		{name: "outer", applyType: OUTER, want: "apply: outer apply "},
		{name: "unknown", applyType: -1, want: "apply"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			arg := NewArgument()
			arg.ApplyType = test.applyType
			buf := new(bytes.Buffer)
			arg.String(buf)
			require.Equal(t, test.want, buf.String())
		})
	}
}

func TestNilTableFunctionLifecycle(t *testing.T) {
	proc := testutil.NewProc(t)
	arg := NewArgument()

	err := arg.Prepare(proc)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
	require.ErrorContains(t, err, "apply operator missing parameterized source")

	_, err = arg.Call(proc)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
	require.ErrorContains(t, err, "apply operator missing parameterized source")

	require.NotPanics(t, func() {
		arg.Reset(proc, false, nil)
	})

	require.NotPanics(t, func() {
		arg.Free(proc, false, nil)
	})
}

func TestApplyPredicateReusesReferencedLeftValues(t *testing.T) {
	proc := testutil.NewProc(t)
	mp := proc.Mp()
	typ := types.T_varchar.ToType()
	value := strings.Repeat("value", 20)
	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeJsonVector([]string{`["` + strings.Repeat("unused", 1024) + `"]`}, nil, mp)
	input.Vecs[1] = vector.NewVec(typ, mp)
	require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(value), false, mp))
	input.SetRowCount(1)
	right := batch.NewWithSize(1)
	right.Vecs[0] = vector.NewVec(typ, mp)
	require.NoError(t, vector.AppendBytes(right.Vecs[0], []byte(value), false, mp))
	require.NoError(t, vector.AppendBytes(right.Vecs[0], nil, true, mp))
	right.SetRowCount(2)

	condition, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "=", []*plan.Expr{
		plan2.GetColExpr(typ.PlanType(), 0, 1),
		plan2.GetColExpr(typ.PlanType(), 1, 0),
	})
	require.NoError(t, err)
	arg := NewArgument()
	arg.Source = &scriptedAppliedSource{}
	arg.Conditions = []*plan.Expr{condition}
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		arg.Release()
		input.Clean(mp)
		right.Clean(mp)
		proc.Free()
		require.Zero(t, mp.CurrNB())
	})
	require.NoError(t, arg.Prepare(proc))
	ctr := &arg.ctr
	ctr.inbat = input
	selected, err := ctr.selectRows(right, 0, proc)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, selected)
	require.Nil(t, ctr.conditionLeft.Vecs[0], "the unreferenced JSON document must stay unbound")
	require.Len(t, ctr.conditionColumns, 1)

	// The next right batch for the same row must only update vector lengths.
	ctr.conditionColumns[0].set = func(*vector.Vector, *vector.Vector, int64, int) error {
		return errors.New("left column was rebound for the same left row")
	}
	right.Vecs[0].SetLength(1)
	right.SetRowCount(1)
	selected, err = ctr.selectRows(right, 0, proc)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, selected)
	require.Equal(t, 1, ctr.conditionLeft.Vecs[1].Length())
}

func TestOuterApplyNullExtendsEmptyGenerateSeries(t *testing.T) {
	proc := testutil.NewProc(t)
	input := batch.NewWithSize(3)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeInt32Vector([]int32{1, 1}, nil, proc.Mp())
	input.Vecs[2] = testutil.MakeInt32Vector([]int32{3, -1}, nil, proc.Mp())
	input.SetRowCount(2)

	tf := table_function.NewArgument()
	tf.FuncName = "generate_series"
	tf.Attrs = []string{"result"}
	tf.Rets = []*plan.ColDef{{
		Name: "result",
		Typ:  plan.Type{Id: int32(types.T_int64)},
	}}
	tf.Args = []*plan.Expr{
		makeColumnExpr(1, types.T_int32),
		makeColumnExpr(2, types.T_int32),
		plan2.MakePlan2Int32ConstExprWithType(1),
	}

	arg := NewArgument()
	arg.ApplyType = OUTER
	arg.Result = []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 0}}
	arg.Typs = []types.Type{types.T_int64.ToType()}
	arg.TableFunction = tf
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(child)
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		child.Free(proc, false, nil)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 4, result.Batch.RowCount())
	require.Equal(t, []int32{1, 1, 1, 2}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
	require.Equal(t, []int64{1, 2, 3, 0}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
	require.True(t, result.Batch.Vecs[1].IsNull(3))
}

func TestOuterApplyNullExtendsNullUnnestInput(t *testing.T) {
	proc := testutil.NewProc(t)
	input := batch.NewWithSize(2)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	input.Vecs[1] = testutil.MakeJsonVector([]string{`{"a":1}`, "null"}, []uint64{1}, proc.Mp())
	input.SetRowCount(2)

	tf := table_function.NewArgument()
	tf.FuncName = "unnest"
	tf.Attrs = []string{"value"}
	tf.Rets = []*plan.ColDef{{
		Name: "value",
		Typ:  plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
	}}
	tf.Args = []*plan.Expr{makeColumnExpr(1, types.T_json)}

	arg := NewArgument()
	arg.ApplyType = OUTER
	arg.Result = []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 0}}
	arg.Typs = []types.Type{types.New(types.T_varchar, types.MaxVarcharLen, 0)}
	arg.TableFunction = tf
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(child)
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		child.Free(proc, false, nil)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})

	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, 2, result.Batch.RowCount())
	require.Equal(t, []int32{1, 2}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
	require.False(t, result.Batch.Vecs[1].IsNull(0))
	require.True(t, result.Batch.Vecs[1].IsNull(1))
}

type scriptedAppliedSource struct {
	row     int
	emitted bool
	prepare int
	starts  int
	ends    int
	resets  int
	frees   int
	result  *batch.Batch
}

func (s *scriptedAppliedSource) ApplyPrepare(*process.Process) error              { s.prepare++; return nil }
func (*scriptedAppliedSource) ApplyArgsEval(*batch.Batch, *process.Process) error { return nil }
func (s *scriptedAppliedSource) ApplyStart(row int, proc *process.Process, _ process.Analyzer) error {
	s.row, s.emitted = row, false
	s.starts++
	if s.result == nil {
		s.result = batch.NewWithSize(1)
		s.result.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	} else {
		s.result.CleanOnlyData()
	}
	if err := vector.AppendFixed(s.result.Vecs[0], int64(row+10), false, proc.Mp()); err != nil {
		return err
	}
	s.result.SetRowCount(1)
	return nil
}
func (s *scriptedAppliedSource) ApplyCall(*process.Process) (vm.CallResult, error) {
	if s.emitted {
		return vm.CancelResult, nil
	}
	s.emitted = true
	return vm.CallResult{Status: vm.ExecNext, Batch: s.result}, nil
}
func (s *scriptedAppliedSource) ApplyEnd(*process.Process) error     { s.ends++; return nil }
func (s *scriptedAppliedSource) Reset(*process.Process, bool, error) { s.resets++ }
func (s *scriptedAppliedSource) Free(proc *process.Process, _ bool, _ error) {
	s.frees++
	if s.result != nil {
		s.result.Clean(proc.Mp())
		s.result = nil
	}
}

func TestApplyUsesParameterizedSourceLifecycle(t *testing.T) {
	proc := testutil.NewProc(t)
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
	input.SetRowCount(2)
	source := &scriptedAppliedSource{}
	arg := NewArgument()
	arg.Source = source
	arg.Result = []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 0}}
	arg.Typs = []types.Type{types.T_int64.ToType()}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
	arg.AppendChild(child)
	t.Cleanup(func() {
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		child.Free(proc, false, nil)
		arg.Release()
		proc.Free()
	})

	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []int32{1, 2}, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
	require.Equal(t, []int64{10, 11}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
	require.Equal(t, 1, source.prepare)
	require.Equal(t, 2, source.starts)
}

// A recursive CTE ends each round with a batch that has no rows to apply and
// other columns than the rows. The source ends only after the last round.
func TestApplyPassesEndOfRecursiveRound(t *testing.T) {
	proc := testutil.NewProc(t)
	round := func(values ...int32) *batch.Batch {
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeInt32Vector(values, nil, proc.Mp())
		bat.SetRowCount(len(values))
		return bat
	}
	marker := func() *batch.Batch {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = testutil.MakeVarcharVector([]string{"check recursive status"}, nil, proc.Mp())
		bat.SetRowCount(1)
		bat.SetLast()
		return bat
	}
	source := &scriptedAppliedSource{}
	arg := NewArgument()
	arg.Source = source
	arg.Result = []colexec.ResultPos{{Rel: 0, Pos: 1}, {Rel: 1, Pos: 0}}
	arg.Typs = []types.Type{types.T_int64.ToType()}
	child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{round(1, 2), marker(), round(3), marker()})
	arg.AppendChild(child)
	t.Cleanup(func() {
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		child.Free(proc, false, nil)
		arg.Release()
		proc.Free()
	})

	require.NoError(t, arg.Prepare(proc))
	for _, want := range [][]int32{{1, 2}, {3}} {
		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.Equal(t, want, vector.MustFixedColWithTypeCheck[int32](result.Batch.Vecs[0]))
		result, err = arg.Call(proc)
		require.NoError(t, err)
		require.True(t, result.Batch.Last())
		require.Zero(t, source.ends)
	}
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)
	require.Equal(t, 1, source.ends)
	require.Equal(t, 3, source.starts)
}

type boundedAppliedSource struct{ scriptedAppliedSource }

func (*boundedAppliedSource) ApplyPreserveBatch() bool { return true }

func TestApplyPreservesBoundedSourcePages(t *testing.T) {
	for _, early := range []bool{false, true} {
		t.Run(fmt.Sprint("early=", early), func(t *testing.T) {
			proc := testutil.NewProc(t)
			input := batch.NewWithSize(1)
			input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
			input.SetRowCount(2)
			source := &boundedAppliedSource{}
			arg := NewArgument()
			arg.Source = source
			arg.Result = []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 0}}
			arg.Typs = []types.Type{types.T_int64.ToType()}
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			arg.AppendChild(child)
			t.Cleanup(func() {
				arg.Reset(proc, false, nil)
				arg.Free(proc, false, nil)
				child.Free(proc, false, nil)
				arg.Release()
				proc.Free()
				require.Zero(t, proc.Mp().CurrNB())
			})
			require.NoError(t, arg.Prepare(proc))
			for row := 0; row < 2; row++ {
				result, err := arg.Call(proc)
				require.NoError(t, err)
				require.Equal(t, 1, result.Batch.RowCount(), "do not coalesce bounded pages across candidates")
				require.Equal(t, []int64{int64(row + 10)}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[1]))
				if early {
					return
				}
			}
			for attempts := 0; attempts < 3; attempts++ {
				result, err := arg.Call(proc)
				require.NoError(t, err)
				if result.Batch.IsDone() {
					return
				}
				require.Zero(t, result.Batch.RowCount())
			}
			t.Fatal("bounded source did not terminate")
		})
	}
}

func makeColumnExpr(pos int32, typ types.T) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(typ)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}},
	}
}

type scriptedVectorReader struct {
	values   []int64
	next     int
	closed   int
	closeErr error
	readErr  error
}

var _ engine.Reader = (*scriptedVectorReader)(nil)

func (r *scriptedVectorReader) Read(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if r.readErr != nil {
		return false, r.readErr
	}
	if r.next >= len(r.values) {
		return true, nil
	}
	out.CleanOnlyData()
	if err := vector.AppendFixed(out.Vecs[0], r.values[r.next], false, mp); err != nil {
		return false, err
	}
	out.SetRowCount(1)
	r.next++
	return false, nil
}

func (r *scriptedVectorReader) Close() error                  { r.closed++; return r.closeErr }
func (*scriptedVectorReader) SetOrderBy([]*plan.OrderBySpec)  {}
func (*scriptedVectorReader) GetOrderBy() []*plan.OrderBySpec { return nil }
func (*scriptedVectorReader) SetIndexParam(*plan.IndexReaderParam) {
}
func (*scriptedVectorReader) SetFilterZM(objectio.ZoneMap) {}

func vectorSourceSpec() *plan.IndexSearchScan {
	return &plan.IndexSearchScan{
		Index:          &plan.IndexDef{IndexAlgo: "ivfflat"},
		QueryPayload:   plan2.MakePlan2Vecf32ConstExprWithType("[1,2]", 2),
		CandidateLimit: plan2.MakePlan2Uint64ConstExprWithType(3),
		AlgoExprs:      []*plan.Expr{plan2.MakePlan2Uint64ConstExprWithType(1)},
		AlgoExprNames:  []string{"first_round_limit"},
	}
}

func TestVectorSourceEvaluatesArgumentsAndUsesSearchPlugin(t *testing.T) {
	proc := testutil.NewProc(t)
	source := NewVectorSource(vectorSourceSpec(), []string{"pkid"}, []types.Type{types.T_int64.ToType()}).(*vectorSource)
	t.Cleanup(func() {
		source.Free(proc, false, nil)
		proc.Free()
	})

	require.NoError(t, source.ApplyPrepare(proc))
	in := batch.NewWithSize(0)
	in.SetRowCount(1)
	require.NoError(t, source.ApplyArgsEval(in, proc))
	req, hasQuery, err := source.execution.RequestAt(0, searchplugin.ScanIdentity{})
	require.NoError(t, err)
	require.True(t, hasQuery)
	require.Equal(t, uint64(3), req.ResultLimit)
	require.Equal(t, uint64(3), req.CandidateBudget)
	firstRound, ok := req.AlgoValue("first_round_limit")
	require.True(t, ok)
	require.Equal(t, uint64(1), firstRound.GetU64Val())

	// The registered IVF plugin is reached. The test process deliberately has
	// no transaction, so NewPlanReader rejects it after ApplyStart has passed
	// the registry and SearchPlugin dispatch boundary.
	err = source.ApplyStart(0, proc, nil)
	require.ErrorContains(t, err, "requires a process, transaction, and storage engine")
}

func TestApplyCarriesStatementTxnOffsetIntoVectorSource(t *testing.T) {
	proc := testutil.NewProc(t)
	apply := NewArgument()
	apply.IndexSearchScan = vectorSourceSpec()
	apply.VectorAttrs = []string{"pkid"}
	apply.Typs = []types.Type{types.T_int64.ToType()}
	apply.TxnOffset = 17
	t.Cleanup(func() {
		apply.Free(proc, false, nil)
		apply.Release()
		proc.Free()
	})
	require.NoError(t, apply.Prepare(proc))
	source, ok := apply.Source.(*vectorSource)
	require.True(t, ok)
	require.Equal(t, 17, source.txnOffset)
}

func TestApplyPreparedVectorSourceRebindsPreFiltersPerGeneration(t *testing.T) {
	proc := testutil.NewProc(t)
	parameter := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	concat, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "concat", []*plan.Expr{
		parameter,
		plan2.MakePlan2StringConstExprWithType(""),
	})
	require.NoError(t, err)
	preFilter, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, "=", []*plan.Expr{
		{
			Typ: plan.Type{Id: int32(types.T_varchar)},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{
				ColPos: 2,
				Name:   "__mo_index_include_category",
			}},
		},
		concat,
	})
	require.NoError(t, err)
	spec := vectorSourceSpec()
	spec.SourceTable = &plan.ObjectRef{}
	spec.PreFilters = []*plan.Expr{preFilter}

	arg := NewArgument()
	arg.IndexSearchScan = spec
	arg.VectorAttrs = []string{"pkid"}
	arg.Typs = []types.Type{types.T_int64.ToType()}
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		arg.Release()
		proc.Free()
	})

	execute := func(value string) string {
		t.Helper()
		params := vector.NewVec(types.T_text.ToType(), proc.Mp())
		require.NoError(t, vector.AppendBytes(params, []byte(value), false, proc.Mp()))
		proc.SetPrepareParams(params)
		require.NoError(t, arg.Prepare(proc))
		in := batch.NewWithSize(0)
		in.SetRowCount(1)
		require.NoError(t, arg.Source.ApplyArgsEval(in, proc))
		source := arg.Source.(*vectorSource)
		req, hasQuery, requestErr := source.execution.RequestAt(0, searchplugin.ScanIdentity{})
		require.NoError(t, requestErr)
		require.True(t, hasQuery)
		require.Len(t, req.PreFilters, 1)
		got := req.PreFilters[0].GetF().Args[1].GetLit().GetSval()
		arg.Reset(proc, false, nil)
		proc.SetPrepareParams(nil)
		params.Free(proc.Mp())
		return got
	}

	require.Equal(t, "x", execute("x"))
	require.Equal(t, "y", execute("y"))
	source := arg.Source.(*vectorSource)
	require.NotNil(t, source.template.PreFilters[0].GetF().Args[1].GetF(),
		"the immutable template must retain the parameterized concat expression")
}

func TestVectorSourceReaderLifecycle(t *testing.T) {
	proc := testutil.NewProc(t)
	source := &vectorSource{
		attrs:  []string{"pkid"},
		types:  []types.Type{types.T_int64.ToType()},
		reader: &scriptedVectorReader{values: []int64{42}},
	}
	t.Cleanup(func() {
		source.Free(proc, false, nil)
		proc.Free()
	})

	result, err := source.ApplyCall(proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecNext, result.Status)
	require.Equal(t, []int64{42}, vector.MustFixedColWithTypeCheck[int64](result.Batch.Vecs[0]))

	result, err = source.ApplyCall(proc)
	require.NoError(t, err)
	require.Equal(t, vm.CancelResult.Status, result.Status)
	require.Nil(t, source.reader)

	readErr := errors.New("reader failed")
	source.reader = &scriptedVectorReader{readErr: readErr}
	result, err = source.ApplyCall(proc)
	require.ErrorIs(t, err, readErr)
	require.Equal(t, vm.CancelResult.Status, result.Status)
}

func TestVectorSourceHandlesNullQueryAndCleansUp(t *testing.T) {
	proc := testutil.NewProc(t)
	spec := vectorSourceSpec()
	spec.QueryPayload = &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_array_float32), Width: 2},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{
			Isnull: true,
			Value:  &plan.Literal_VecVal{},
		}},
	}
	source := NewVectorSource(spec, []string{"pkid"}, []types.Type{types.T_int64.ToType()}).(*vectorSource)
	t.Cleanup(func() { proc.Free() })

	require.NoError(t, source.ApplyPrepare(proc))
	in := batch.NewWithSize(0)
	in.SetRowCount(1)
	require.NoError(t, source.ApplyArgsEval(in, proc))
	require.NoError(t, source.ApplyStart(0, proc, nil))
	require.NotNil(t, source.reader)
	require.NoError(t, source.ApplyEnd(proc))
	require.Nil(t, source.reader)

	source.reader = &scriptedVectorReader{values: []int64{7}}
	source.output = batch.NewWithSize(1)
	source.output.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	require.NoError(t, vector.AppendFixed(source.output.Vecs[0], int64(7), false, proc.Mp()))
	source.output.SetRowCount(1)
	source.Reset(proc, false, nil)
	require.Nil(t, source.reader)
	require.Nil(t, source.execution)
	require.Zero(t, source.output.RowCount())

	source.reader = &scriptedVectorReader{closeErr: errors.New("close failed")}
	require.Error(t, source.closeReader())
	require.Nil(t, source.reader)
	source.Free(proc, false, nil)
	require.Nil(t, source.output)
}

// seriesUdtf is the callback table function series(lo, hi) returning n:
// the arguments are the state, and NEXTFUNC is (lo <= hi, lo, lo + 1, hi).
func seriesUdtf(t *testing.T) *table_function.TableFunction {
	i64 := types.T_int64.ToType().PlanType()
	call := func(name string, args ...*plan.Expr) *plan.Expr {
		e, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), name, args)
		require.NoError(t, err)
		return e
	}
	col := func(rel, pos int32) *plan.Expr { return plan2.GetColExpr(i64, rel, pos) }
	def := &plan.UdtfDefinition{
		Name:       "d.series",
		StateTypes: []*plan.Type{&i64, &i64},
		Columns:    []string{"n"},
		Nextfunc: []*plan.Expr{
			call("<=", col(0, 0), col(0, 1)),
			col(0, 0),
			call("+", col(0, 0), plan2.MakePlan2Int64ConstExprWithType(1)),
			col(0, 1),
		},
	}
	param, err := def.Marshal()
	require.NoError(t, err)
	tf := table_function.NewArgument()
	tf.FuncName = plan2.UdtfFunctionName
	tf.Params = param
	tf.Args = []*plan.Expr{col(0, 0), col(0, 1)}
	tf.Attrs = []string{"n"}
	tf.Rets = []*plan.ColDef{{Name: "n", Typ: i64}}
	return tf
}

// APPLY over a callback table function starts every left row of a batch at
// once and runs the invocations in lockstep; each output row still joins
// the left row that produced it.
func TestApplyBatchUdtf(t *testing.T) {
	const rows = 6000
	type pair struct {
		lo int64
		n  int64 // -1: NULL extended
	}
	for _, c := range []struct {
		name  string
		outer bool
		on    bool // ON n > lo
	}{{"cross", false, false}, {"outer", true, false}, {"outer on", true, true}} {
		t.Run(c.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			mp := proc.Mp()
			lo := make([]int64, rows)
			hi := make([]int64, rows)
			nulls := make([]bool, rows)
			var want []pair
			for i := range lo {
				// Invocations of 0 to 4 rows; every seventh hi is NULL.
				lo[i], hi[i], nulls[i] = int64(i), int64(i+i%5-1), i%7 == 0
				matched := false
				for n := lo[i]; !nulls[i] && n <= hi[i]; n++ {
					if !c.on || n > lo[i] {
						want, matched = append(want, pair{lo[i], n}), true
					}
				}
				if c.outer && !matched {
					want = append(want, pair{lo[i], -1})
				}
			}
			input := batch.NewWithSize(2)
			input.Vecs[0] = testutil.NewInt64Vector(rows, types.T_int64.ToType(), mp, false, nil, lo)
			input.Vecs[1] = testutil.NewInt64Vector(rows, types.T_int64.ToType(), mp, false, nulls, hi)
			input.SetRowCount(rows)

			arg := NewArgument()
			arg.TableFunction = seriesUdtf(t)
			arg.Result = []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 0}}
			arg.Typs = []types.Type{types.T_int64.ToType()}
			if c.outer {
				arg.ApplyType = OUTER
			}
			if c.on {
				cond, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, ">", []*plan.Expr{
					plan2.GetColExpr(types.T_int64.ToType().PlanType(), 1, 0),
					plan2.GetColExpr(types.T_int64.ToType().PlanType(), 0, 0),
				})
				require.NoError(t, err)
				arg.Conditions = []*plan.Expr{cond}
			}
			child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{input})
			arg.AppendChild(child)

			require.NoError(t, arg.Prepare(proc))
			require.NotNil(t, arg.ctr.batchSource, "a callback table function runs a whole left batch at once")
			var got []pair
			calls := 0
			for {
				res, err := arg.Call(proc)
				require.NoError(t, err)
				if res.Batch == nil {
					break
				}
				calls++
				require.LessOrEqual(t, res.Batch.RowCount(), colexec.DefaultBatchSize)
				left := vector.MustFixedColWithTypeCheck[int64](res.Batch.Vecs[0])
				right := vector.MustFixedColWithTypeCheck[int64](res.Batch.Vecs[1])
				for i := 0; i < res.Batch.RowCount(); i++ {
					p := pair{left[i], right[i]}
					if res.Batch.Vecs[1].IsNull(uint64(i)) {
						p.n = -1
					}
					got = append(got, p)
				}
			}
			require.Greater(t, calls, 1)
			sortPairs := func(ps []pair) {
				sort.Slice(ps, func(i, j int) bool {
					return ps[i].lo < ps[j].lo || ps[i].lo == ps[j].lo && ps[i].n < ps[j].n
				})
			}
			sortPairs(got)
			sortPairs(want)
			require.Equal(t, want, got)

			arg.Reset(proc, false, nil)
			arg.Free(proc, false, nil)
			child.Free(proc, false, nil)
			arg.Release()
			input.Clean(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
}
