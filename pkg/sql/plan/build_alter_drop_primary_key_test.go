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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func newCopyDropPrimaryKeyOptimizer(t *testing.T) *MockOptimizer {
	t.Helper()
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	tableDef := mock.ctxt.tables["test_idx"]
	tableDef.Pkey = &planpb.PrimaryKeyDef{
		Names:       []string{"n_nationkey"},
		PkeyColName: "n_nationkey",
	}
	tableDef.Indexes = nil
	tableDef.RefChildTbls = nil
	tableDef.Fkeys = nil
	for _, col := range tableDef.Cols {
		col.Primary = col.Name == "n_nationkey"
	}
	return mock
}

func TestAlterCopyDropPrimaryKeyClauses(t *testing.T) {
	tests := []struct {
		name       string
		sql        string
		renamedCol string
		indexName  string
		unique     bool
	}{
		{
			name:       "drop_then_rename",
			sql:        "alter table test_idx algorithm=copy, drop primary key, rename column n_name to renamed_name",
			renamedCol: "renamed_name",
		},
		{
			name:       "rename_then_drop",
			sql:        "alter table test_idx algorithm=copy, rename column n_name to renamed_name, drop primary key",
			renamedCol: "renamed_name",
		},
		{
			name:       "drop_then_change",
			sql:        "alter table test_idx algorithm=copy, drop primary key, change column n_name renamed_name varchar(25)",
			renamedCol: "renamed_name",
		},
		{
			name:       "change_then_drop",
			sql:        "alter table test_idx algorithm=copy, change column n_name renamed_name varchar(25), drop primary key",
			renamedCol: "renamed_name",
		},
		{
			name:      "drop_then_add_index",
			sql:       "alter table test_idx algorithm=copy, drop primary key, add index ix_name(n_name)",
			indexName: "ix_name",
		},
		{
			name:      "add_index_then_drop",
			sql:       "alter table test_idx algorithm=copy, add index ix_name(n_name), drop primary key",
			indexName: "ix_name",
		},
		{
			name:      "drop_then_add_unique",
			sql:       "alter table test_idx algorithm=copy, drop primary key, add unique key uk_name(n_name)",
			indexName: "uk_name",
			unique:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCopyDropPrimaryKeyOptimizer(t)
			logicPlan, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			alter := logicPlan.GetDdl().GetAlterTable()
			require.NotNil(t, alter)
			copyDef := alter.CopyTableDef
			require.NotNil(t, copyDef.Pkey)
			require.Equal(t, catalog.FakePrimaryKeyColName, copyDef.Pkey.PkeyColName)
			require.Equal(t, []string{catalog.FakePrimaryKeyColName}, copyDef.Pkey.Names)

			fakeCol := FindColumn(copyDef.Cols, catalog.FakePrimaryKeyColName)
			require.NotNil(t, fakeCol)
			require.True(t, fakeCol.Hidden)
			require.True(t, fakeCol.Primary)
			require.True(t, fakeCol.Typ.AutoIncr)
			require.Equal(t, int32(types.T_uint64), fakeCol.Typ.Id)
			require.False(t, FindColumn(copyDef.Cols, "n_nationkey").Primary)

			if tc.renamedCol != "" {
				require.Nil(t, FindColumn(copyDef.Cols, "n_name"))
				require.NotNil(t, FindColumn(copyDef.Cols, tc.renamedCol))
			}
			if tc.indexName != "" {
				var indexDef *planpb.IndexDef
				for _, candidate := range copyDef.Indexes {
					if IndexNamesEqual(candidate.IndexName, tc.indexName) {
						indexDef = candidate
						break
					}
				}
				require.NotNil(t, indexDef)
				require.Equal(t, tc.unique, indexDef.Unique)
				require.Equal(t, "n_name", catalog.ResolveAlias(indexDef.Parts[0]))
				if !tc.unique {
					pkPart := indexDef.Parts[len(indexDef.Parts)-1]
					require.True(t, catalog.IsAlias(pkPart))
					require.Equal(t, catalog.FakePrimaryKeyColName, catalog.ResolveAlias(pkPart))
				}
			}
		})
	}
}

func TestAlterCopyDropPrimaryKeyReplacement(t *testing.T) {
	tests := []struct {
		name      string
		sql       string
		pkeyName  string
		pkeyParts []string
		composite bool
	}{
		{
			name:      "single",
			sql:       "alter table test_idx algorithm=copy, drop primary key, add primary key(n_nationkey)",
			pkeyName:  "n_nationkey",
			pkeyParts: []string{"n_nationkey"},
		},
		{
			name:      "composite",
			sql:       "alter table test_idx algorithm=copy, drop primary key, add primary key(n_nationkey,n_name)",
			pkeyName:  catalog.CPrimaryKeyColName,
			pkeyParts: []string{"n_nationkey", "n_name"},
			composite: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCopyDropPrimaryKeyOptimizer(t)
			logicPlan, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			alter := logicPlan.GetDdl().GetAlterTable()
			copyDef := alter.CopyTableDef
			require.NotNil(t, copyDef.Pkey)
			require.Equal(t, tc.pkeyName, copyDef.Pkey.PkeyColName)
			require.Equal(t, tc.pkeyParts, copyDef.Pkey.Names)
			require.Equal(t, tc.composite, copyDef.Pkey.CompPkeyCol != nil)
			require.NotContains(t, alter.CreateTmpTableSql, catalog.FakePrimaryKeyColName)
		})
	}
}
