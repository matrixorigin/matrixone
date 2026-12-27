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

package partitionservice

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR9ReconstructUnicodeKey(t *testing.T) {
	const marker = `{"key_encoding":"utf8mb4_unicode_ci_v1"}`
	for _, tc := range []struct {
		name   string
		typ    types.T
		unique bool
		params string
		ok     bool
	}{
		{"weighted", types.T_varchar, true, marker, true},
		{"raw", types.T_varchar, true, "", true},
		{"unknown", types.T_varchar, true, `{"key_encoding":"v99"}`, false},
		{"wrong_column", types.T_int32, true, marker, false},
		{"non_unique", types.T_varchar, false, marker, false},
		{"prefix", types.T_varchar, true, `{"key_encoding":"utf8mb4_unicode_ci_v1","prefix_lengths":"s:3"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table := &plan.TableDef{
				Name: "u",
				Cols: []*plan.ColDef{{Name: "s", Typ: plan.Type{Id: int32(tc.typ), Width: 16}}},
				Indexes: []*plan.IndexDef{{
					IndexName: "uk", Parts: []string{"s"}, Unique: tc.unique,
					IndexTableName: "hidden", TableExist: true, IndexAlgoParams: tc.params,
				}},
			}
			defs, err := reconstructPartitionIndexes(t.Context(), table, nil)
			if !tc.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, defs, 1)
			defs[0].(interface{ Free() }).Free()
			require.Equal(t, tc.params, table.Indexes[0].IndexAlgoParams)
		})
	}
}
