// Copyright 2021 - 2022 Matrix Origin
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

	"github.com/stretchr/testify/require"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestLowerIndexColumnsAllocateOwnedNames(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table t (id int primary key, s varchar(32), t varchar(32), __mo_lower_idx_0 varchar(32), "+
			"key functional_index (id), key ((lower(s))), key ((lower(t))))", 1)
	require.NoError(t, err)
	defer stmt.Free()

	create := stmt.(*tree.CreateTable)
	rewritten, hidden := lowerIndexColumns(create)
	require.Len(t, hidden, 2)

	var names []string
	var generated []string
	for _, def := range rewritten.Defs {
		switch def := def.(type) {
		case *tree.Index:
			names = append(names, def.Name)
		case *tree.ColumnTableDef:
			if hidden[def.Name.ColName()] {
				generated = append(generated, def.Name.ColName())
			}
		}
	}
	require.ElementsMatch(t, []string{"functional_index", "functional_index_2", "functional_index_3"}, names)
	require.ElementsMatch(t, []string{"__mo_lower_idx_1", "__mo_lower_idx_2"}, generated)
}

func TestDropLowerIndexFromTableDefRemovesOnlyOwnedColumn(t *testing.T) {
	owned := &ColDef{
		Name:         "__mo_lower_idx_0",
		Hidden:       true,
		GeneratedCol: &planpb.GeneratedCol{IsStored: true},
	}
	user := &ColDef{Name: "s"}
	table := &TableDef{
		Cols: []*ColDef{user, owned},
		Indexes: []*IndexDef{
			{IndexName: "functional_index", Parts: []string{owned.Name, "__mo_alias_id"}},
		},
	}

	require.True(t, hasLowerIndex(table, "FUNCTIONAL_INDEX"))
	require.True(t, dropLowerIndexFromTableDef(table, "FUNCTIONAL_INDEX"))
	require.Len(t, table.Indexes, 0)
	require.Equal(t, []*ColDef{user}, table.Cols)
}

func TestDropIndexLowerUsesCopyAndRemovesOwnedColumn(t *testing.T) {
	ctx := NewMockCompilerContext(false)
	createStmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"create table lower_drop (id int primary key, s varchar(32), key ix_lower ((lower(s))))", 1)
	require.NoError(t, err)
	defer createStmt.Free()
	createPlan, err := BuildPlan(ctx, createStmt, false)
	require.NoError(t, err)
	created := createPlan.GetDdl().GetCreateTable().GetTableDef()
	ctx.tables[created.Name] = created
	ctx.objects[created.Name] = &ObjectRef{ObjName: created.Name, SchemaName: ctx.DefaultDatabase()}

	dropStmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "drop index ix_lower on lower_drop", 1)
	require.NoError(t, err)
	defer dropStmt.Free()
	dropPlan, err := BuildPlan(ctx, dropStmt, false)
	require.NoError(t, err)
	alter := dropPlan.GetDdl().GetAlterTable()
	require.NotNil(t, alter)
	require.NotNil(t, alter.GetCopyTableDef())
	require.Empty(t, alter.GetCopyTableDef().GetIndexes())
	for _, col := range alter.GetCopyTableDef().GetCols() {
		require.False(t, isLowerIndexColumn(col))
	}
}
