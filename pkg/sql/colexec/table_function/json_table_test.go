// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_function

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/jsonvalue"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type jsonTableTestWarnings struct {
	total    uint64
	codes    []uint16
	messages []string
}

func (w *jsonTableTestWarnings) AppendWarningBatch(total uint64, codes []uint16, messages []string) {
	w.total += total
	w.codes = append(w.codes, codes...)
	w.messages = append(w.messages, messages...)
}

func newJSONTableTestFunction(t *testing.T, source string, typ types.Type, onError string) (*TableFunction, *process.Process, *jsonTableTestWarnings) {
	t.Helper()
	return prepareJSONTableTest(t, source, []jsonvalue.TableColumn{{
		Name: "v", Kind: "path", Path: "$", Type: typ,
		OnEmpty: jsonvalue.TableResponse{Action: "null"}, OnError: jsonvalue.TableResponse{Action: onError},
	}}, "v", typ)
}

func prepareJSONTableTest(t *testing.T, source string, columns []jsonvalue.TableColumn, attr string, typ types.Type) (*TableFunction, *process.Process, *jsonTableTestWarnings) {
	t.Helper()
	proc := testutil.NewProcess(t)
	sink := &jsonTableTestWarnings{}
	proc.WarningSink = sink
	params, err := json.Marshal(jsonvalue.TableSpec{Version: 1, RootPath: "$[*]", Columns: columns})
	require.NoError(t, err)
	tf := &TableFunction{FuncName: "json_table", Params: params, Attrs: []string{attr},
		Rets: []*plan.ColDef{{Name: attr, Typ: plan.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale}}},
		Args: []*plan.Expr{plan2.MakePlan2StringConstExprWithType(source)}}
	t.Cleanup(func() {
		tf.Free(proc, false, nil)
		require.Zero(t, proc.Mp().CurrNB(), "owned result/executor memory must be released")
	})
	require.NoError(t, tf.Prepare(proc))
	return tf, proc, sink
}

func TestJSONTableWarningAndResourceLifecycle(t *testing.T) {
	t.Run("cross_batch_once", func(t *testing.T) {
		source := `[` + strings.Repeat(`1.25,`, colexec.DefaultBatchSize) + `1.25]`
		tf, proc, sink := newJSONTableTestFunction(t, source, types.New(types.T_decimal64, 3, 1), "null")
		out, err := tf.Call(proc)
		require.NoError(t, err)
		require.Equal(t, colexec.DefaultBatchSize, out.Batch.RowCount())
		require.Equal(t, uint64(1), sink.total)
		out, err = tf.Call(proc)
		require.NoError(t, err)
		require.Equal(t, 1, out.Batch.RowCount())
		require.Equal(t, uint64(1), sink.total)
	})
	t.Run("early_stop_reset_reuse_free", func(t *testing.T) {
		tf, proc, sink := newJSONTableTestFunction(t, `[1.25,2.75]`, types.New(types.T_decimal64, 3, 1), "null")
		out, err := tf.Call(proc)
		require.NoError(t, err)
		require.Equal(t, 2, out.Batch.RowCount())
		require.Equal(t, []types.Decimal64{13, 28}, vector.MustFixedColWithTypeCheck[types.Decimal64](out.Batch.Vecs[0]))
		require.Equal(t, uint64(1), sink.total, "successful output is published before end, including early LIMIT")
		require.Equal(t, []uint16{1265}, sink.codes)
		require.Equal(t, []string{"Data truncated for column 'v' at row 1"}, sink.messages)
		tf.Reset(proc, false, nil)
		sink.total = 0 // models the next attempt's fresh sink, not row-level reset
		out, err = tf.Call(proc)
		require.NoError(t, err)
		require.Equal(t, 2, out.Batch.RowCount())
		require.Equal(t, uint64(1), sink.total)
		require.NoError(t, tf.ApplyEnd(proc))
		require.NoError(t, tf.ApplyEnd(proc))
		require.Equal(t, uint64(1), sink.total, "end cannot publish the same warning twice")
		tf.Free(proc, false, nil)
		tf.Free(proc, false, nil)
	})
	t.Run("partial_batch_error_discards_pending", func(t *testing.T) {
		tf, proc, sink := newJSONTableTestFunction(t, `[1.25,{}]`, types.New(types.T_decimal64, 3, 1), "error")
		_, err := tf.Call(proc)
		require.Error(t, err)
		require.Zero(t, sink.total)
		state := tf.ctr.state.(*jsonTableState)
		require.Empty(t, state.frames)
		require.Zero(t, state.batch.RowCount())
		require.Zero(t, state.warnings.Total)
		tf.Reset(proc, true, err)
	})
	t.Run("cancel_then_fresh_attempt", func(t *testing.T) {
		tf, proc, sink := newJSONTableTestFunction(t, `[1,2]`, types.T_int32.ToType(), "null")
		oldCtx := proc.Ctx
		ctx, cancel := context.WithCancel(oldCtx)
		proc.Ctx = ctx
		cancel()
		_, err := tf.Call(proc)
		require.Error(t, err)
		require.Zero(t, sink.total)
		tf.Reset(proc, true, err)
		proc.Ctx = oldCtx
		out, err := tf.Call(proc)
		require.NoError(t, err)
		require.Equal(t, []int32{1, 2}, vector.MustFixedColWithTypeCheck[int32](out.Batch.Vecs[0]))
	})
	t.Run("unsupported_lossy_conversion_is_not_on_error", func(t *testing.T) {
		for _, tc := range []struct {
			source string
			typ    types.Type
		}{
			{`["ab"]`, types.New(types.T_varchar, 1, 0)},
			{`[1.25]`, types.T_int32.ToType()},
		} {
			tf, proc, sink := newJSONTableTestFunction(t, tc.source, tc.typ, "null")
			_, err := tf.Call(proc)
			require.ErrorContains(t, err, "requires the scalar compatibility gate")
			require.Zero(t, sink.total)
		}
	})
}

func TestJSONTablePrunedColumns(t *testing.T) {
	columns := []jsonvalue.TableColumn{
		{Name: "s", Kind: "path", Path: "$.waste", Type: types.New(types.T_varchar, 2048, 0)},
		{Name: "t", Kind: "path", Path: "$.waste", Type: types.T_text.ToType()},
		{Name: "i", Kind: "path", Path: "$.number", Type: types.T_int64.ToType()},
		{Name: "f", Kind: "path", Path: "$.number", Type: types.T_float64.ToType()},
		{Name: "n", Kind: "ordinality"},
	}
	for i := range columns[:4] {
		columns[i].OnEmpty.Action, columns[i].OnError.Action = "null", "null"
	}
	obj := `{"waste":"` + strings.Repeat("x", 2048) + `","number":1}`
	source := "[" + obj + "," + obj + "]"
	tf, proc, sink := prepareJSONTableTest(t, source, columns, "n", types.T_uint32.ToType())
	st := tf.ctr.state.(*jsonTableState)
	require.Equal(t, []int{4}, st.output)
	require.NoError(t, tf.ApplyArgsEval(batch.EmptyForConstFoldBatch, proc))
	require.NoError(t, tf.ApplyStart(0, proc, tf.OpAnalyzer))
	materialized := 0
	for n := uint32(1); n <= 2; n++ {
		row, err := st.nextRow(proc)
		require.NoError(t, err)
		require.Len(t, row, 5)
		require.Equal(t, n, row[4].Value)
		for _, result := range row[:4] {
			if result.Value != nil {
				materialized++
			}
		}
	}
	require.Zero(t, materialized)
	require.Zero(t, sink.total)
}

func TestJSONTablePrunedWarningRetry(t *testing.T) {
	columns := []jsonvalue.TableColumn{
		{Name: "v", Kind: "path", Path: "$", Type: types.New(types.T_decimal64, 3, 1), OnError: jsonvalue.TableResponse{Action: "error"}},
		{Name: "n", Kind: "ordinality"},
	}
	tf, proc, sink := prepareJSONTableTest(t, "[1.25,2.75]", columns, "n", types.T_uint32.ToType())
	old := proc.Ctx
	ctx, cancel := context.WithCancel(old)
	proc.Ctx = ctx
	cancel()
	_, err := tf.Call(proc)
	require.Error(t, err)
	require.Zero(t, sink.total)
	tf.Reset(proc, true, err)
	proc.Ctx = old
	out, err := tf.Call(proc)
	require.NoError(t, err)
	require.Equal(t, []uint32{1, 2}, vector.MustFixedColWithTypeCheck[uint32](out.Batch.Vecs[0]))
	require.Equal(t, []uint16{1265}, sink.codes)
	require.Equal(t, []string{"Data truncated for column 'v' at row 1"}, sink.messages)
}
