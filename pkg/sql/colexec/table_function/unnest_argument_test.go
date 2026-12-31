// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_function

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// unnestArg is one argument of an input batch. A nil value is a NULL. A
// constant has one value for every row of the batch.
type unnestArg struct {
	constant bool
	values   []any
}

func constArg(value any) unnestArg      { return unnestArg{constant: true, values: []any{value}} }
func columnArg(values ...any) unnestArg { return unnestArg{values: values} }

func (a unnestArg) vector(t testing.TB, typ types.Type, rows int, mp *mpool.MPool) *vector.Vector {
	if a.constant {
		var vec *vector.Vector
		var err error
		switch v := a.values[0].(type) {
		case nil:
			vec = vector.NewConstNull(typ, rows, mp)
		case string:
			vec, err = vector.NewConstBytes(typ, []byte(v), rows, mp)
		case bool:
			vec, err = vector.NewConstFixed(typ, v, rows, mp)
		}
		require.NoError(t, err)
		return vec
	}
	require.Len(t, a.values, rows)
	vec := vector.NewVec(typ, mp)
	for _, value := range a.values {
		if s, ok := value.(string); ok {
			value = []byte(s)
		}
		require.NoError(t, vector.AppendAny(vec, value, value == nil, mp))
	}
	return vec
}

type unnestInput struct {
	rows             int
	doc, path, outer unnestArg
}

func newUnnestTest(t testing.TB) (*TableFunction, *unnestState, *process.Process) {
	proc := testutil.NewProc(t)
	tf := &TableFunction{Attrs: []string{"value"}}
	tf.ctr.retSchema = []types.Type{types.T_varchar.ToType()}
	tf.ctr.argVecs = make([]*vector.Vector, 3)
	return tf, &unnestState{param: unnestParam{FilterMap: genFilterMap(tf.Attrs)}}, proc
}

// Each input batch brings its own path and outer flag, as constants or as
// columns, and any argument may be NULL.
func TestUnnestArgumentsOfEachBatch(t *testing.T) {
	const doc = `{"a":[1],"b":[2,3],"c":[]}`
	varcharType, boolType := types.T_varchar.ToType(), types.T_bool.ToType()

	for _, tc := range []struct {
		name    string
		batches []unnestInput
		// want has the values of each input row; nil within is a NULL.
		want    [][]any
		wantErr string
	}{
		{
			name: "constant path differs between batches",
			batches: []unnestInput{
				{1, constArg(doc), constArg("$.a"), constArg(false)},
				{2, constArg(doc), constArg("$.b"), constArg(false)},
				{1, constArg(doc), constArg("$.a"), constArg(false)},
			},
			want: [][]any{{"1"}, {"2", "3"}, {"2", "3"}, {"1"}},
		},
		{
			name: "constant outer flag differs between batches",
			batches: []unnestInput{
				{1, constArg(doc), constArg("$.c"), constArg(false)},
				{2, constArg(doc), constArg("$.c"), constArg(true)},
				{1, constArg(doc), constArg("$.c"), constArg(false)},
			},
			want: [][]any{nil, {nil}, {nil}, nil},
		},
		{
			name: "path and outer flag are columns",
			batches: []unnestInput{
				{1, constArg(doc), constArg("$.a"), constArg(false)},
				{4, constArg(doc), columnArg("$.b", "$.c", "$.c", "$.a"), columnArg(true, true, false, nil)},
				{2, constArg(doc), columnArg("$.a", "$.b"), constArg(false)},
				{2, constArg(doc), constArg("$.c"), columnArg(false, true)},
			},
			want: [][]any{{"1"}, {"2", "3"}, {nil}, nil, {"1"}, {"1"}, {"2", "3"}, nil, {nil}},
		},
		{
			name: "NULL document",
			batches: []unnestInput{
				{2, constArg(nil), constArg("$.a"), constArg(true)},
				{2, columnArg(nil, doc), constArg("$.b"), constArg(false)},
				{1, constArg(nil), constArg("$.a"), constArg(nil)},
				{2, columnArg(nil, doc), columnArg("$.b", "$.a"), constArg(false)},
			},
			want: [][]any{nil, nil, nil, {"2", "3"}, nil, nil, {"1"}},
		},
		{
			name: "NULL outer flag",
			batches: []unnestInput{
				{1, constArg(doc), constArg("$.c"), constArg(true)},
				{1, constArg(doc), constArg("$.c"), constArg(nil)},
				{2, constArg(doc), constArg("$.c"), columnArg(nil, true)},
			},
			want: [][]any{{nil}, nil, nil, {nil}},
		},
		{
			name:    "constant NULL path",
			batches: []unnestInput{{1, constArg(doc), constArg(nil), constArg(false)}},
			wantErr: "second argument can't be NULL",
		},
		{
			name:    "constant NULL document and path",
			batches: []unnestInput{{1, constArg(nil), constArg(nil), constArg(false)}},
			wantErr: "second argument can't be NULL",
		},
		{
			name: "NULL path in a later row",
			batches: []unnestInput{
				{2, constArg(doc), columnArg("$.a", nil), constArg(false)},
			},
			want:    [][]any{{"1"}},
			wantErr: "second argument can't be NULL",
		},
		{
			name: "invalid path in a later batch",
			batches: []unnestInput{
				{1, constArg(doc), constArg("$.a"), constArg(false)},
				{1, constArg(doc), constArg("a"), constArg(false)},
			},
			want:    [][]any{{"1"}},
			wantErr: "invalid json path 'a'",
		},
		{
			name:    "empty path",
			batches: []unnestInput{{1, constArg(doc), constArg(""), constArg(false)}},
			wantErr: "invalid json path ''",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tf, state, proc := newUnnestTest(t)
			defer state.free(tf, proc, false, nil)
			mp := proc.Mp()

			run := func(row int) ([]any, error) {
				if err := state.start(tf, proc, row, nil); err != nil {
					return nil, err
				}
				var got []any
				for {
					res, err := state.call(tf, proc)
					if err != nil || res.Batch.IsDone() {
						return got, err
					}
					vec := res.Batch.Vecs[0]
					for i := range res.Batch.RowCount() {
						if vec.IsNull(uint64(i)) {
							got = append(got, nil)
							continue
						}
						value := types.DecodeJson(vec.GetBytesAt(i))
						got = append(got, value.String())
					}
				}
			}

			var got [][]any
			var gotErr error
			for _, in := range tc.batches {
				tf.ctr.argVecs[0] = in.doc.vector(t, varcharType, in.rows, mp)
				tf.ctr.argVecs[1] = in.path.vector(t, varcharType, in.rows, mp)
				tf.ctr.argVecs[2] = in.outer.vector(t, boolType, in.rows, mp)
				for row := 0; row < in.rows && gotErr == nil; row++ {
					var values []any
					if values, gotErr = run(row); gotErr == nil {
						got = append(got, values)
					}
				}
				// The next batch reuses the memory of the arguments.
				for _, vec := range tf.ctr.argVecs {
					clear(vec.GetData())
					clear(vec.GetArea())
					vec.Free(mp)
				}
			}
			if tc.wantErr == "" {
				require.NoError(t, gotErr)
			} else {
				require.ErrorContains(t, gotErr, tc.wantErr)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

// A UNION ALL of JSON and strings gives batches of different string types.
func TestUnnestDocumentTypeOfEachBatch(t *testing.T) {
	tf, state, proc := newUnnestTest(t)
	defer state.free(tf, proc, false, nil)
	mp := proc.Mp()
	for _, tc := range []struct {
		typ     types.T
		wantErr string
	}{
		{typ: types.T_varchar},
		{typ: types.T_text, wantErr: "first argument must be json or string, but got TEXT"},
		{typ: types.T_varchar},
	} {
		tf.ctr.argVecs[0] = constArg(`[1]`).vector(t, tc.typ.ToType(), 1, mp)
		tf.ctr.argVecs[1] = constArg("$").vector(t, types.T_varchar.ToType(), 1, mp)
		tf.ctr.argVecs[2] = constArg(false).vector(t, types.T_bool.ToType(), 1, mp)
		err := state.start(tf, proc, 0, nil)
		if tc.wantErr == "" {
			require.NoError(t, err)
			require.Equal(t, 1, state.batch.RowCount())
		} else {
			require.ErrorContains(t, err, tc.wantErr)
		}
		for _, vec := range tf.ctr.argVecs {
			vec.Free(mp)
		}
	}
}

// The cost of an input row by the size of its batch and by its document.
func BenchmarkUnnestStart(b *testing.B) {
	for _, bc := range []struct {
		name string
		rows int
		doc  any
	}{
		{"one_row_batches", 1, `[1]`},
		{"full_batches", 8192, `[1]`},
		{"null_documents", 8192, nil},
		{"one_null_document_batches", 1, nil},
	} {
		b.Run(bc.name, func(b *testing.B) {
			tf, state, proc := newUnnestTest(b)
			defer state.free(tf, proc, false, nil)
			mp := proc.Mp()
			docs := make([]any, bc.rows)
			for i := range docs {
				docs[i] = bc.doc
			}
			tf.ctr.argVecs[0] = columnArg(docs...).vector(b, types.T_varchar.ToType(), bc.rows, mp)
			tf.ctr.argVecs[1] = constArg("$").vector(b, types.T_varchar.ToType(), bc.rows, mp)
			tf.ctr.argVecs[2] = constArg(false).vector(b, types.T_bool.ToType(), bc.rows, mp)
			defer func() {
				for _, vec := range tf.ctr.argVecs {
					vec.Free(mp)
				}
			}()
			b.ReportAllocs()
			row := 0
			for b.Loop() {
				if err := state.start(tf, proc, row, nil); err != nil {
					b.Fatal(err)
				}
				if row++; row == bc.rows {
					row = 0
				}
			}
		})
	}
}
