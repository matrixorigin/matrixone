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

package plan

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestUnicodeCIIndexEncoding(t *testing.T) {
	for _, tc := range []struct {
		collation string
		marked    bool
	}{
		{"utf8mb4_unicode_ci", true}, {"utf8mb4_bin", false}, {"utf8mb4_general_ci", false},
	} {
		stmt, err := mysql.ParseOne(t.Context(), "create table ci(s varchar(30) collate "+tc.collation+" unique)", 1)
		require.NoError(t, err)
		idx := &IndexDef{Unique: true, IndexTableName: "hidden", Parts: []string{"s"}}
		hidden := &ColDef{Typ: Type{Id: int32(types.T_varchar)}}
		create := &pb.CreateTable{TableDef: &TableDef{Indexes: []*IndexDef{idx}}, IndexTables: []*TableDef{{Name: "hidden", Cols: []*ColDef{hidden}}}}
		// No rewrite is inferred from a declaration on a released table.
		require.False(t, unicodeCIIndex(idx))
		require.NoError(t, markUnicodeCIIndexes(stmt.(*tree.CreateTable), create))
		require.Equal(t, tc.marked, unicodeCIIndex(idx))
		require.Equal(t, tc.marked, types.T(hidden.Typ.Id) == types.T_varbinary)
		keys, materialize, err := insertUniqueLockKeyPrefixLengths(idx, false)
		require.NoError(t, err)
		require.Equal(t, tc.marked, materialize)
		require.Equal(t, tc.marked, keys["s"] == unicodeCIWeightPart)
		stmt.Free()
	}
}
