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

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// A NULL argument is either a set bit in the null bitmap of a flat vector or a
// constant vector without data, whose bitmap is empty. Both must behave alike.
func TestTableFunctionNullArguments(t *testing.T) {
	const rows = 2
	int64Type, datetimeType := types.T_int64.ToType(), types.T_datetime.ToType()
	varcharType, jsonType := types.T_varchar.ToType(), types.T_json.ToType()
	number := func(v int64) any { return v }
	noon := any(types.DatetimeFromClock(2020, 1, 1, 12, 0, 0, 0))

	// A types.Type among args is a NULL of this type.
	for _, tc := range []struct {
		name     string
		newState func() tvfState
		args     []any
		attrs    []string
		rets     []types.Type
		wantErr  string
		wantRows int
		// The function takes this argument only as a constant.
		constantOnly bool
	}{
		{
			name:     "generate_series only argument",
			newState: func() tvfState { return new(generateSeriesArg) },
			args:     []any{int64Type},
			wantErr:  "generate_series end can't be NULL",
		},
		{
			name:     "generate_series start",
			newState: func() tvfState { return new(generateSeriesArg) },
			args:     []any{int64Type, number(3)},
			wantErr:  "generate_series start can't be NULL",
		},
		{
			name:     "generate_series int32 end",
			newState: func() tvfState { return new(generateSeriesArg) },
			args:     []any{number(1), types.T_int32.ToType()},
			wantErr:  "generate_series end can't be NULL",
		},
		{
			name:     "generate_series step",
			newState: func() tvfState { return new(generateSeriesArg) },
			args:     []any{number(1), number(3), int64Type},
			wantErr:  "generate_series step can't be NULL",
		},
		{
			name:     "generate_series datetime start",
			newState: func() tvfState { return new(generateSeriesArg) },
			args:     []any{datetimeType, noon, "1 day"},
			wantErr:  "generate_series datetime start can't be NULL",
		},
		{
			name:     "generate_series datetime end",
			newState: func() tvfState { return new(generateSeriesArg) },
			args:     []any{noon, datetimeType, "1 day"},
			wantErr:  "generate_series datetime end can't be NULL",
		},
		{
			name:     "generate_series datetime step",
			newState: func() tvfState { return new(generateSeriesArg) },
			args:     []any{noon, noon, varcharType},
			wantErr:  "generate_series datetime step can't be NULL",
		},
		{
			name:     "generate_random_int64 total",
			newState: func() tvfState { return &genRandomState{genInt64: true} },
			args:     []any{int64Type},
			wantErr:  "gen_random total can't be NULL",
		},
		{
			name:     "generate_random_int64 seed",
			newState: func() tvfState { return &genRandomState{genInt64: true} },
			args:     []any{number(3), int64Type},
			attrs:    []string{"nth"},
			rets:     []types.Type{int64Type},
			wantRows: 3,
		},
		{
			name:     "generate_random_int64 method",
			newState: func() tvfState { return &genRandomState{genInt64: true} },
			args:     []any{number(3), number(42), varcharType},
			attrs:    []string{"nth"},
			rets:     []types.Type{int64Type},
			wantRows: 3,
		},
		{
			name:     "generate_random_int64 max",
			newState: func() tvfState { return &genRandomState{genInt64: true} },
			args:     []any{number(3), number(42), "int64n", int64Type},
			wantErr:  "gen_random iMax can't be NULL",
		},
		{
			name:     "generate_random_int64 seed without a positive max",
			newState: func() tvfState { return &genRandomState{genInt64: true} },
			args:     []any{number(3), int64Type, "int64n", number(0)},
			wantErr:  "gen_random iMax must be positive",
		},
		{
			name:     "generate_random_int64 no rows without a positive max",
			newState: func() tvfState { return &genRandomState{genInt64: true} },
			args:     []any{number(0), int64Type, "int64n", number(0)},
		},
		{
			name:     "unnest json",
			newState: func() tvfState { return new(unnestState) },
			args:     []any{jsonType, "$", true},
			attrs:    []string{"value"},
			rets:     []types.Type{jsonType},
		},
		{
			name:     "unnest string",
			newState: func() tvfState { return new(unnestState) },
			args:     []any{varcharType, "$", false},
			attrs:    []string{"value"},
			rets:     []types.Type{jsonType},
		},
		{
			name:         "unnest path",
			newState:     func() tvfState { return new(unnestState) },
			args:         []any{"[1]", varcharType, false},
			wantErr:      "invalid json path",
			constantOnly: true,
		},
		{
			name:         "unnest outer",
			newState:     func() tvfState { return new(unnestState) },
			args:         []any{"[1]", "$", types.T_bool.ToType()},
			attrs:        []string{"value"},
			rets:         []types.Type{jsonType},
			wantRows:     1,
			constantOnly: true,
		},
		{
			name:     "load_file_chunks file",
			newState: func() tvfState { return new(loadFileChunksState) },
			args:     []any{varcharType, number(10)},
		},
		{
			name:     "load_file_chunks chunk size",
			newState: func() tvfState { return new(loadFileChunksState) },
			args:     []any{"file:///unused", int64Type},
			wantErr:  "chunk_size cannot be NULL",
		},
		{
			name:     "table_changes after",
			newState: func() tvfState { return new(tableChangesState) },
			args:     []any{"db", "t", varcharType, ""},
			wantErr:  "table_changes after cannot be NULL",
		},
	} {
		for _, constant := range []bool{false, true} {
			if tc.constantOnly && !constant {
				continue
			}
			name := tc.name + "/flat"
			if constant {
				name = tc.name + "/constant"
			}
			t.Run(name, func(t *testing.T) {
				proc := testutil.NewProc(t)
				mp := proc.Mp()
				tf := &TableFunction{Attrs: tc.attrs}
				tf.ctr.retSchema = tc.rets
				tf.ctr.executorsForArgs = make([]colexec.ExpressionExecutor, len(tc.args))
				for _, arg := range tc.args {
					var vec *vector.Vector
					var err error
					switch v := arg.(type) {
					case types.Type:
						if constant {
							vec = vector.NewConstNull(v, rows, mp)
							break
						}
						vec = vector.NewVec(v, mp)
						for range rows {
							require.NoError(t, vector.AppendAny(vec, nil, true, mp))
						}
					case int64:
						vec, err = vector.NewConstFixed(int64Type, v, rows, mp)
					case bool:
						vec, err = vector.NewConstFixed(types.T_bool.ToType(), v, rows, mp)
					case types.Datetime:
						vec, err = vector.NewConstFixed(datetimeType, v, rows, mp)
					case string:
						vec, err = vector.NewConstBytes(varcharType, []byte(v), rows, mp)
					}
					require.NoError(t, err)
					defer vec.Free(mp)
					tf.ctr.argVecs = append(tf.ctr.argVecs, vec)
				}

				state := tc.newState()
				defer state.free(tf, proc, false, nil)
				for row := range rows {
					err := state.start(tf, proc, row, nil)
					if tc.wantErr != "" {
						require.ErrorContains(t, err, tc.wantErr)
						continue
					}
					require.NoError(t, err)
					got := 0
					for {
						res, err := state.call(tf, proc)
						require.NoError(t, err)
						if res.Batch.IsDone() {
							break
						}
						got += res.Batch.RowCount()
					}
					require.Equal(t, tc.wantRows, got)
				}
			})
		}
	}
}
