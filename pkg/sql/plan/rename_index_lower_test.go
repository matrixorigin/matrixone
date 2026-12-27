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

// U+017F and ASCII s are distinct identifiers even though Unicode simple
// folding equates them. Give the columns non-positional sequence numbers.
func TestRenameIndexLowerColumnIdentity(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "create table lower_src(id int primary key,s varchar(24),`ſ` varchar(24),key ix ((lower(`ſ`))),key plain(s(3)))")
	require.NoError(t, err)
	src := p.GetDdl().GetCreateTable().GetTableDef()
	for i, col := range src.Cols {
		col.Seqnum = uint32(10 + i)
	}
	mock.ctxt.tables[src.Name] = src
	mock.ctxt.objects[src.Name] = &ObjectRef{ObjName: src.Name, SchemaName: mock.ctxt.DefaultDatabase()}
	const prefix = "alter table lower_src rename index ix to iy, rename column "
	for _, tc := range []struct {
		clause      string
		pos         int
		ascii, long string
	}{
		{"`ſ` to title", 2, "s", "title"},
		{"S to other_col", 1, "other_col", "ſ"},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			p, err := buildSingleStmt(mock, t, prefix+tc.clause+", algorithm=inplace")
			require.NoError(t, err)
			a := p.GetDdl().GetAlterTable()
			var rename *plan.AlterRenameColumn
			for _, act := range a.Actions {
				if r := act.GetAlterRenameColumn(); r != nil {
					rename = r
				}
			}
			require.NotNil(t, rename)
			require.Equal(t, src.Cols[tc.pos].OriginName, rename.GetOldName())
			require.Equal(t, int32(src.Cols[tc.pos].Seqnum), rename.GetSequenceNum())
			dst := a.CopyTableDef
			require.Equal(t, tc.ascii, dst.Cols[1].Name)
			require.Equal(t, tc.long, dst.Cols[2].Name)
			_, hidden := findLowerIndex(dst, "ix")
			require.NotNil(t, hidden)
			input := lowerIndexFunction(hidden).Args[0].GetCol()
			require.Equal(t, int32(0), input.RelPos)
			require.Equal(t, int32(2), input.ColPos)
			if tc.pos == 2 {
				require.Equal(t, tc.long, input.Name)
			} else {
				_, original := findLowerIndex(src, "ix")
				require.Equal(t, original.GeneratedCol, hidden.GeneratedCol)
			}
			require.Contains(t, hidden.GeneratedCol.OriginString, tc.long)
			require.Contains(t, dst.Createsql, hidden.GeneratedCol.OriginString)
			require.Contains(t, dst.Createsql, "`iy`")
			require.Equal(t, tc.ascii, dst.Indexes[1].Parts[0])
		})
	}
	t.Run("duplicate", func(t *testing.T) {
		_, err := buildSingleStmt(mock, t, prefix+"s to `ſ`")
		require.ErrorContains(t, err, "Duplicate column name")
	})
}

func TestRenameIndexCopyColumnIdentity(t *testing.T) {
	copyTable := func(t *testing.T, schema, changes string) (Optimizer, *plan.AlterTable) {
		t.Helper()
		mock := NewMockOptimizer(false)
		src, err := buildTestCreateTableStmt(mock, "create table copy_cols("+schema+")")
		require.NoError(t, err)
		for i, col := range src.Cols {
			col.ColId, col.Seqnum = uint64(i+1), uint32(i)
		}
		mock.ctxt.tables[src.Name] = src
		mock.ctxt.objects[src.Name] = &ObjectRef{ObjName: src.Name, SchemaName: mock.ctxt.DefaultDatabase()}
		p, err := buildSingleStmt(mock, t, "alter table copy_cols "+changes+", algorithm=copy")
		require.NoError(t, err)
		return mock, p.GetDdl().GetAlterTable()
	}
	// A colon selects the lossless prefix encoding instead of the legacy list.
	for _, suffix := range []string{"", ":x"} {
		drop, keep := "`s"+suffix+"`", "ſ"+suffix
		for _, cols := range []string{drop + " varchar(24), a varchar(24)", "a varchar(24), " + drop + " varchar(24)"} {
			t.Run(cols, func(t *testing.T) {
				mock, a := copyTable(t, "id int primary key, "+cols+", unique key uq("+drop+",a(2)), key lx ((lower(a)))",
					"rename index uq to ux, rename column a to `"+keep+"`, drop column "+drop)
				replay, err := buildTestCreateTableStmt(mock, a.CreateTmpTableSql)
				require.NoError(t, err)
				for _, def := range []*TableDef{a.CopyTableDef, replay} {
					require.Len(t, def.Indexes, 2)
					idx := def.Indexes[0]
					require.Equal(t, "ux", idx.IndexName)
					require.True(t, idx.Unique)
					require.Equal(t, []string{keep}, idx.Parts)
					prefix, err := catalog.IndexPrefixLengthsFromParamsWithError(idx.IndexAlgoParams)
					require.NoError(t, err)
					require.Equal(t, map[string]int{keep: 2}, prefix)
				}
			})
		}
	}
	t.Run("generated dependency", func(t *testing.T) {
		_, a := copyTable(t, "s int, `ſ` int as (s+1) stored, key ix(s)", "rename key ix to iy")
		require.NotNil(t, a.CopyTableDef.Cols[1].GeneratedCol)
	})
	t.Run("unassigned column IDs", func(t *testing.T) {
		_, a := copyTable(t, "id int primary key", "add s int, add `ſ` int, modify `ſ` bigint")
		require.Equal(t, "s", a.CopyTableDef.Cols[1].Name)
		require.Equal(t, "ſ", a.CopyTableDef.Cols[2].Name)
		require.NotEqual(t, a.CopyTableDef.Cols[1].Typ.Id, a.CopyTableDef.Cols[2].Typ.Id)
	})
}
