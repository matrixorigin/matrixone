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

package table_function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// A constant NULL vector may hold no data, so reading its value panics. These
// table functions must report the NULL instead.
func TestConstantNullArguments(t *testing.T) {
	varchar, int64Type := types.T_varchar.ToType(), types.T_int64.ToType()

	// A types.Type among args is a NULL of this type.
	for _, tc := range []struct {
		name     string
		newState func() tvfState
		params   string
		args     []any
		wantErr  string
		// Only constants are allowed, so there is no flat form.
		constOnly bool
	}{
		{
			name:     "table_stats path",
			newState: func() tvfState { return new(tableStatsState) },
			args:     []any{varchar},
			wantErr:  "table_stats table path cannot be NULL",
		},
		{
			name:     "table_stats untyped path",
			newState: func() tvfState { return new(tableStatsState) },
			args:     []any{types.T_any.ToType(), "get", "verbose"},
			wantErr:  "table_stats table path cannot be NULL",
		},
		{
			name:     "metadata_scan source",
			newState: func() tvfState { return new(metadataScanState) },
			args:     []any{varchar, "*"},
			wantErr:  "metadata_scan source cannot be NULL",
		},
		{
			name:     "metadata_scan column",
			newState: func() tvfState { return new(metadataScanState) },
			args:     []any{"db.t", varchar},
			wantErr:  "metadata_scan column name cannot be NULL",
		},
		{
			name:      "fulltext_index_tokenize document id",
			newState:  func() tvfState { return new(tokenizeState) },
			args:      []any{int64Type, "abc"},
			wantErr:   "fulltext_index_tokenize document id cannot be NULL",
			constOnly: true,
		},
		{
			name:      "fulltext2_create config",
			newState:  func() tvfState { return new(fulltext2CreateState) },
			args:      []any{varchar, "1", "abc"},
			wantErr:   "fulltext2_create: config is empty",
			constOnly: true,
		},
		{
			name:      "fulltext2_compact database",
			newState:  func() tvfState { return new(fulltext2CompactState) },
			args:      []any{varchar, "store", "meta", "1"},
			wantErr:   "fulltext2_compact: args cannot be NULL",
			constOnly: true,
		},
		{
			name:      "fulltext2_compact capacity",
			newState:  func() tvfState { return new(fulltext2CompactState) },
			args:      []any{"db", "store", "meta", varchar},
			wantErr:   "fulltext2_compact: args cannot be NULL",
			constOnly: true,
		},
		{
			name:      "fulltext2_compact position_free",
			newState:  func() tvfState { return new(fulltext2CompactState) },
			args:      []any{"db", "store", "meta", "1", varchar},
			wantErr:   "fulltext2_compact: args cannot be NULL",
			constOnly: true,
		},
		{
			name:      "fulltext2_compact posting_capacity",
			newState:  func() tvfState { return new(fulltext2CompactState) },
			args:      []any{"db", "store", "meta", "1", "true", varchar},
			wantErr:   "fulltext2_compact: args cannot be NULL",
			constOnly: true,
		},
		{
			name:      "hnsw_create config",
			newState:  func() tvfState { return new(hnswCreateState) },
			params:    `{"op_type":"vector_l2_ops","m":"16"}`,
			args:      []any{varchar},
			wantErr:   "IndexTableConfig is empty",
			constOnly: true,
		},
		{
			name:      "ivf_create config",
			newState:  func() tvfState { return new(ivfCreateState) },
			params:    `{"op_type":"vector_l2_ops","lists":"1"}`,
			args:      []any{varchar},
			wantErr:   "IndexTableConfig is empty",
			constOnly: true,
		},
	} {
		for _, constant := range []bool{true, false} {
			name := tc.name + "/constant"
			if !constant {
				if tc.constOnly {
					continue
				}
				name = tc.name + "/flat"
			}
			t.Run(name, func(t *testing.T) {
				proc := testutil.NewProc(t)
				mp := proc.Mp()
				tf := &TableFunction{Params: []byte(tc.params)}
				for _, arg := range tc.args {
					var vec *vector.Vector
					var err error
					switch v := arg.(type) {
					case types.Type:
						if constant {
							vec = vector.NewConstNull(v, 1, mp)
						} else {
							vec = vector.NewVec(v, mp)
							err = vector.AppendAny(vec, nil, true, mp)
						}
					case string:
						vec, err = vector.NewConstBytes(varchar, []byte(v), 1, mp)
					}
					require.NoError(t, err)
					defer vec.Free(mp)
					tf.ctr.argVecs = append(tf.ctr.argVecs, vec)
				}

				state := tc.newState()
				defer state.free(tf, proc, false, nil)
				require.ErrorContains(t, state.start(tf, proc, 0, nil), tc.wantErr)
			})
		}
	}
}
