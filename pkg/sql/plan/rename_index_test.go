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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRenameIndexPlan(t *testing.T) {
	const prefix = "alter table constraint_test.single_idx_t "
	for _, tc := range []struct {
		clause string
		code   uint16
	}{
		{"rename key missing to dst", moerr.ErrKeyDoesNotExist},
		{"rename key `PRIMARY` to dst", moerr.ErrWrongNameForIndex},
		{"rename index idx_val to `Primary`", moerr.ErrWrongNameForIndex},
		{"add index another(id), rename key idx_val to ANOTHER", moerr.ErrDuplicateKey},
		{"rename index idx_val to b, rename index idx_val to c", moerr.ErrKeyDoesNotExist},
		{"drop index idx_val, rename key idx_val to b", moerr.ErrKeyDoesNotExist},
		{"rename key idx_val to b, add index B(id)", moerr.ErrDuplicateKey},
		{"algorithm=copy, rename key missing to dst", moerr.ErrKeyDoesNotExist},
		{"rename key idx_val to b, rename index b to c, alter index C invisible, drop index c", 0},
		{"rename key idx_val to b, add index idx_val(id), rename key idx_val to c", 0},
		{"add index other_idx(id), rename key other_idx to c, algorithm=inplace, lock=none", 0},
		{"rename key idx_val to idx_val, rename index IDX_VAL to IDX_VAL", 0},
		{"rename key idx_val to `odd`` name`, rename column val to v", 0},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			src := mock.ctxt.tables["single_idx_t"]
			before := DeepCopyIndexDef(src.Indexes[0])
			p, err := buildSingleStmt(mock, t, prefix+tc.clause)
			require.Equal(t, before, src.Indexes[0])
			if tc.code != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
				return
			}
			require.NoError(t, err)
			a := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_INPLACE, a.AlgorithmType)
			clone := DeepCopyPlan(p).GetDdl().GetAlterTable()
			require.Equal(t, a.Actions, clone.Actions)
			for i, action := range a.Actions {
				require.NotSame(t, action, clone.Actions[i])
			}
			data, err := a.Marshal()
			require.NoError(t, err)
			var decoded plan.AlterTable
			require.NoError(t, decoded.Unmarshal(data))
			require.Equal(t, a.String(), decoded.String())
			require.Equal(t, before, a.TableDef.Indexes[0])
			if a.CopyTableDef != nil {
				require.Contains(t, a.CopyTableDef.Createsql, "`odd`` name`")
			}
		})
	}
	for _, clause := range []string{"algorithm=copy, rename index idx_val to renamed", "add column x int, rename key IDX_VAL to renamed"} {
		t.Run(clause, func(t *testing.T) {
			p, err := buildSingleStmt(NewMockOptimizer(false), t, prefix+clause)
			require.NoError(t, err)
			a := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, a.AlgorithmType)
			require.Equal(t, "idx_val", a.TableDef.Indexes[0].IndexName)
			require.Equal(t, "renamed", a.CopyTableDef.Indexes[0].IndexName)
			require.Contains(t, a.CreateTmpTableSql, "`renamed`")
			require.False(t, a.Options.SkipIndexesCopy["renamed"])
		})
	}
}

func TestRenameIndexDropPreservesIndependentConstraintsPlan(t *testing.T) {
	mock := NewMockOptimizer(false)
	parent, err := buildTestCreateTableStmt(mock, "create table parent_c(id int primary key, k int, unique key pu(k))")
	require.NoError(t, err)
	parent.TblId, parent.DbName = 9100, mock.ctxt.DefaultDatabase()
	for i, col := range parent.Cols {
		col.ColId, col.Seqnum = uint64(i+1), uint32(i)
	}
	mock.ctxt.tables[parent.Name] = parent
	mock.ctxt.objects[parent.Name] = &ObjectRef{Obj: int64(parent.TblId), ObjName: parent.Name, SchemaName: parent.DbName}
	mock.ctxt.id2name[parent.TblId] = parent.Name

	child, err := buildTestCreateTableStmt(mock,
		"create table child_c(id int primary key, k int, v int, key ix(k), key iy(v), key `ſ`(k), "+
			"constraint fk_ref foreign key (k) references parent_c(k), constraint chk_pos check (v > 0))")
	require.NoError(t, err)
	child.TblId, child.DbName = 9101, mock.ctxt.DefaultDatabase()
	for i, col := range child.Cols {
		col.ColId, col.Seqnum = uint64(i+1), uint32(i)
	}
	child.Fkeys[0].Cols = []uint64{child.Cols[1].ColId}
	mock.ctxt.tables[child.Name] = child
	mock.ctxt.objects[child.Name] = &ObjectRef{Obj: int64(child.TblId), ObjName: child.Name, SchemaName: child.DbName}
	mock.ctxt.id2name[child.TblId] = child.Name

	// Dropping a non-index constraint name through index DDL must never resolve to FK or CHECK.
	for _, q := range []string{
		"drop index fk_ref on child_c",
		"drop index chk_pos on child_c",
		"alter table child_c drop index fk_ref",
		"alter table child_c drop key chk_pos",
		"drop index s on child_c",
		"alter table child_c drop index s",
	} {
		_, err := buildSingleStmt(mock, t, q)
		require.Error(t, err, q)
	}
	noopPlan, err := buildSingleStmt(mock, t, "drop index if exists fk_ref on child_c")
	require.NoError(t, err)
	require.Empty(t, noopPlan.GetDdl().GetDropIndex().GetIndexName())

	// Renaming indexes to match FK/CHECK constraint names must leave non-index constraints intact
	// in both INPLACE and COPY modes.
	for _, mode := range []string{"inplace", "copy"} {
		p, err := buildSingleStmt(mock, t, "alter table child_c rename index ix to fk_ref, rename key iy to chk_pos, algorithm="+mode)
		require.NoError(t, err, mode)
		alter := p.GetDdl().GetAlterTable()
		require.Len(t, alter.TableDef.Fkeys, 1)
		require.Equal(t, "fk_ref", alter.TableDef.Fkeys[0].Name)
		require.Len(t, alter.TableDef.Checks, 1)
		require.Equal(t, "chk_pos", alter.TableDef.Checks[0].Name)
		if mode == "copy" {
			require.Len(t, alter.CopyTableDef.Fkeys, 1)
			require.Equal(t, "fk_ref", alter.CopyTableDef.Fkeys[0].Name)
			require.Len(t, alter.CopyTableDef.Checks, 1)
			require.Equal(t, "chk_pos", alter.CopyTableDef.Checks[0].Name)
			require.Contains(t, alter.CreateTmpTableSql, "`fk_ref`")
			require.Contains(t, alter.CreateTmpTableSql, "`chk_pos`")
		}
	}

	// Simulate post-rename catalog where indexes share names with FK and CHECK constraints.
	child.Indexes[0].IndexName = "fk_ref"
	child.Indexes[1].IndexName = "chk_pos"
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{"drop index FK_REF on child_c", "fk_ref"},
		{"drop index CHK_POS on child_c", "chk_pos"},
	} {
		p, err := buildSingleStmt(mock, t, tc.sql)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.want, p.GetDdl().GetDropIndex().GetIndexName())
	}
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{"alter table child_c drop index FK_REF", "fk_ref"},
		{"alter table child_c drop key CHK_POS", "chk_pos"},
	} {
		p, err := buildSingleStmt(mock, t, tc.sql)
		require.NoError(t, err, tc.sql)
		actions := p.GetDdl().GetAlterTable().GetActions()
		require.Len(t, actions, 1)
		drop := actions[0].GetDrop()
		require.NotNil(t, drop)
		require.Equal(t, plan.AlterTableDrop_INDEX, drop.Typ)
		require.Equal(t, tc.want, drop.Name)
	}
}
