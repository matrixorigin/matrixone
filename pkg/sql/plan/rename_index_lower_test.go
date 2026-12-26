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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRenameIndexLower(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "create table lower_keys(id int primary key, label varchar(24), k int, key s ((lower(label))), key plain(k))")
	require.NoError(t, err)
	table := p.GetDdl().GetCreateTable().GetTableDef()
	mock.ctxt.tables[table.Name] = table
	mock.ctxt.objects[table.Name] = &ObjectRef{ObjName: table.Name, SchemaName: mock.ctxt.DefaultDatabase()}
	const prefix = "alter table lower_keys "
	for _, clause := range []string{
		"rename index S to Middle, drop key middle",
		"rename key s to x, rename index X to y, drop index Y, algorithm=copy",
		"rename index plain to old_key, rename key s to plain, drop index plain",
	} {
		t.Run(clause, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, prefix+clause)
			require.NoError(t, err)
			a := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, a.AlgorithmType)
			require.Len(t, a.CopyTableDef.Indexes, 1)
			for _, col := range a.CopyTableDef.Cols {
				require.False(t, isLowerIndexColumn(col))
			}
		})
	}
	t.Run("reuse released name", func(t *testing.T) {
		p, err := buildSingleStmt(mock, t, prefix+"rename key s to Saved, rename index plain to s, drop index S, algorithm=inplace")
		require.NoError(t, err)
		require.Equal(t, plan.AlterTable_INPLACE, p.GetDdl().GetAlterTable().AlgorithmType)
	})
	t.Run("distinct identifiers", func(t *testing.T) {
		require.False(t, hasLowerIndex(table, "ſ"))
		_, err := buildSingleStmt(mock, t, prefix+"drop index `ſ`")
		require.Error(t, err)
	})
	t.Run("private column", func(t *testing.T) {
		_, err := buildSingleStmt(mock, t, prefix+"rename index s to ix, rename column __mo_lower_idx_0 to stolen")
		require.Error(t, err)
	})
	t.Run("user generated dependency", func(t *testing.T) {
		p, err := buildSingleStmt(mock, t, "create table lower_dep(id int primary key, label varchar(24), g varchar(24) as (lower(label)) stored, key s ((lower(label))))")
		require.NoError(t, err)
		mock.ctxt.tables["lower_dep"] = p.GetDdl().GetCreateTable().GetTableDef()
		mock.ctxt.objects["lower_dep"] = &ObjectRef{ObjName: "lower_dep", SchemaName: mock.ctxt.DefaultDatabase()}
		_, err = buildSingleStmt(mock, t, "alter table lower_dep rename key s to x, rename column label to title")
		require.ErrorContains(t, err, "generated column 'g'")
	})
	require.True(t, hasLowerIndex(table, "S"))
}
