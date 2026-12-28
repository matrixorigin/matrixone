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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyAddConstraints(t *testing.T) {
	for _, clauses := range []string{
		"add column x int, add column y int, add unique index uq(x,y), add constraint fk foreign key(x,y) references parent(a,b)",
		"add constraint fk foreign key(x,y) references parent(a,b), add unique index uq(x,y), add column x int, add column y int",
	} {
		t.Run(clauses, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			registerCreateTableWithIndexesForTest(t, mock, "create table parent(a int,b int,primary key(a,b))", 8100)
			registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int,key old_v(v))", 8200)
			p, err := buildSingleStmt(mock, t, "alter table tpch.child algorithm=copy, "+clauses)
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			require.Len(t, alter.CopyTableDef.Fkeys, 1)
			fk := alter.CopyTableDef.Fkeys[0]
			require.NotEqual(t, fk.Cols[0], fk.Cols[1])
			require.Equal(t, uint64(8100), fk.ForeignTbl)
			require.Len(t, alter.CopyTableDef.Indexes, 2)
			require.True(t, alter.Options.SkipIndexesCopy["old_v"])
			require.False(t, alter.Options.SkipIndexesCopy["uq"])
			require.False(t, alter.Options.SkipUniqueIdxDedup["uq"])
			require.Contains(t, alter.CreateTmpTableSql, "FOREIGN KEY (`x`,`y`)")
			require.Len(t, alter.DetectSqls, 1)
			require.Len(t, alter.UpdateFkSqls, 1)
		})
	}
	t.Run("invalid definitions", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int,key old_v(v))", 8200)
		for _, clause := range []string{
			"add column x int, add index old_v(x)",
			"add column x int, add index ix(missing)",
			"add constraint fk foreign key(id,v) references child(id), add column x int",
			"add column x int, add index `PRIMARY`(x)",
		} {
			_, err := buildSingleStmt(mock, t, "alter table tpch.child algorithm=copy, "+clause)
			require.Error(t, err, clause)
		}
	})
	t.Run("self reference to new unique", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int)", 8200)
		p, err := buildSingleStmt(mock, t, "alter table tpch.child add constraint sfk foreign key(x) references child(v), add column x int, add unique index uk(v)")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		require.Len(t, alter.CopyTableDef.Fkeys, 1)
		require.Zero(t, alter.CopyTableDef.Fkeys[0].ForeignTbl)
		require.Contains(t, alter.CreateTmpTableSql, "REFERENCES `tpch`.`"+alter.CopyTableDef.Name+"`")
		require.False(t, alter.Options.SkipUniqueIdxDedup["uk"])
	})

}

func TestAlterCopyAddConstraintsR2(t *testing.T) {
	for _, tc := range []struct {
		name, ddl, clauses string
		indexes            []string
		code               uint16
	}{
		{"drop primary", "id int primary key,v int", "drop primary key, add index ix(v)", []string{"ix"}, 0},
		{"drop primary column", "id int primary key,v int", "drop column id, add index ix(v)", []string{"ix"}, 0},
		{"drop primary unique", "id int primary key,v int", "drop primary key, add unique index ix(v)", []string{"ix"}, 0},
		{"add rename", "id int primary key,v int", "add column x int, add index ix(x), rename index ix to ix2", []string{"ix2"}, 0},
		{"explicit copy", "id int primary key,v int", "add index ix(v), rename index ix to ix2", []string{"ix2"}, 0},
		{"duplicate before rename", "id int primary key,v int,key ix(v)", "add column x int, add index ix(x), rename index ix to ix_old", nil, moerr.ErrDuplicateKey},
		{"duplicate before lower drop", "id int primary key,s varchar(20), key low_s ((lower(s)))", "add index low_s(s), drop index low_s", nil, moerr.ErrDuplicateKey},
		{"rename reuse", "id int primary key,v int,key ix(v)", "rename index ix to ix_old, add index ix(v), rename index ix to ix2", []string{"ix_old", "ix2"}, 0},
		{"drop lower before column", "id int primary key,s varchar(20), key low_s ((lower(s)))", "rename index low_s to gone, drop index gone, drop column s, add index low_s(id)", []string{"low_s"}, 0},
		{"anonymous names", "id int primary key,v int,s text,key v(v)", "add index(v), add unique(v), add fulltext(s), rename index v_2 to moved", []string{"v", "moved", "v_3", "s"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			registerCreateTableWithIndexesForTest(t, mock, "create table child("+tc.ddl+")", 8200)
			p, err := buildSingleStmt(mock, t, "alter table tpch.child algorithm=copy, "+tc.clauses)
			if tc.code != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.code), "%v", err)
				return
			}
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			var names []string
			for _, index := range alter.CopyTableDef.Indexes {
				names = append(names, index.IndexName)
			}
			require.ElementsMatch(t, tc.indexes, names)
		})
	}
	t.Run("invisible", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int,s text)", 8200)
		p, err := buildSingleStmt(mock, t, "alter table child algorithm=copy, add index ix(v) invisible, add unique index ux(v) invisible, add fulltext index fx(s) invisible")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		for _, index := range alter.CopyTableDef.Indexes {
			require.False(t, index.Visible, index.IndexName)
		}
		require.Equal(t, 3, strings.Count(alter.CreateTmpTableSql, "INVISIBLE"))
		for _, name := range []string{"ix", "ux", "fx"} {
			require.Contains(t, alter.CreateTmpTableSql, "`"+name+"`")
		}
	})
	t.Run("retry anonymous AST", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int,s text)", 8200)
		stmts, err := mysql.Parse(t.Context(), "alter table child algorithm=copy, add index(v), add unique(v), add fulltext(s)", 1)
		require.NoError(t, err)
		defer stmts[0].Free()
		before := tree.String(stmts[0], dialect.MYSQL)
		for range 2 {
			p, err := BuildPlan(mock.CurrentContext(), stmts[0], false)
			require.NoError(t, err)
			require.Equal(t, before, tree.String(stmts[0], dialect.MYSQL))
			require.Len(t, p.GetDdl().GetAlterTable().CopyTableDef.Indexes, 3)
		}
	})
	t.Run("duplicate FK", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table parent(id int primary key)", 8100)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int)", 8200)
		_, err := buildSingleStmt(mock, t, "alter table child algorithm=copy, add constraint fk foreign key(v) references parent(id), add constraint FK foreign key(v) references parent(id)")
		require.Error(t, err)
	})
	t.Run("FK system database", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table parent(id int primary key)", 8100)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int)", 8200)
		_, err := buildSingleStmt(mock, t, "alter table mo_catalog.child algorithm=copy, add constraint fk foreign key(v) references tpch.parent(id)")
		require.Error(t, err)
	})
	t.Run("fulltext requires real primary key", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,s text)", 8200)
		_, err := buildSingleStmt(mock, t, "alter table child algorithm=copy, drop primary key, add fulltext index ft(s)")
		require.ErrorContains(t, err, "primary key")
	})
}

func TestAlterCopyAddConstraintsR3(t *testing.T) {
	for _, tc := range []struct {
		name, ddl, clauses    string
		other, unique, column string
		parts                 []string
		otherUnique           bool
	}{
		{"add", "y int", "add index(x,y), add column x int unique", "x", "x_2", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"reverse", "y int", "add column x int unique key, add index(x,y)", "x_2", "x", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"change", "z int,y int", "add index(x,y), change column z x int unique", "x", "x_2", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"modify", "x int,y int", "add index(x,y), modify column x int unique", "x", "x_2", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"reverse change", "z int,y int", "change column z x int unique key, add index(x,y)", "x_2", "x", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"reverse modify", "x int,y int", "modify column x int unique key, add index(x,y)", "x_2", "x", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"explicit", "x int", "add index ix(x), add column ix int unique", "ix", "ix_2", "ix", []string{"x", catalog.CreateAlias("id")}, false},
		{"case folded", "x int", "add index ix(x), rename index ix to IX, add column ix int unique", "IX", "ix_2", "ix", []string{"x", catalog.CreateAlias("id")}, false},
		{"rename inline", "y int", "add column x int unique, rename index x to x_renamed, add index(x,y)", "x", "x_renamed", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"rename pending", "y int", "add index(x,y), rename index x to moved, add column x int unique", "moved", "x", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"rename suffix", "y int", "add index(x,y), add column x int unique, rename index x_2 to moved", "x", "moved", "x", []string{"x", "y", catalog.CreateAlias("id")}, false},
		{"pending unique", "y int", "add unique(x,y), add column x int unique", "x", "x_2", "x", []string{"x", "y"}, true},
		{"pending fulltext", "body text", "add fulltext index x(body), add column x int unique", "x", "x_2", "x", []string{"body"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,"+tc.ddl+")", 8200)
			p, err := buildSingleStmt(mock, t, "alter table child algorithm=copy, "+tc.clauses)
			require.NoError(t, err)
			indexes := p.GetDdl().GetAlterTable().CopyTableDef.Indexes
			require.Len(t, indexes, 2)
			byName := make(map[string]*plan.IndexDef)
			for _, index := range indexes {
				byName[index.IndexName] = index
			}
			require.Contains(t, byName, tc.other)
			require.Contains(t, byName, tc.unique)
			require.Equal(t, tc.otherUnique, byName[tc.other].Unique)
			require.Equal(t, tc.parts, byName[tc.other].Parts)
			require.True(t, byName[tc.unique].Unique)
			require.Equal(t, []string{tc.column}, byName[tc.unique].Parts)
		})
	}
	t.Run("explicit duplicate", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,x int,y int)", 8200)
		for _, clauses := range []string{
			"add index ix(x), add index IX(y)",
			"add column z int unique, add index z(y)",
			"add index x(x,y), modify column x int unique, rename index x_2 to x",
		} {
			_, err := buildSingleStmt(mock, t, "alter table child algorithm=copy, "+clauses)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateKey), "%s: %v", clauses, err)
		}
	})
}

// The regular mock resolves tables by name alone. Isolate the database
// namespace here so a wrong schema cannot accidentally find the right table.
type alterCopyFKNamespaceContext struct {
	CompilerContext
	dbs    map[string]*MockCompilerContext
	denied error
}

func (c *alterCopyFKNamespaceContext) DatabaseExists(db string, snapshot *Snapshot) bool {
	return c.dbs[db] != nil || c.CompilerContext.DatabaseExists(db, snapshot)
}

func (c *alterCopyFKNamespaceContext) Resolve(db, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	if db == "db2" && name == "parent" && c.denied != nil {
		return nil, nil, c.denied
	}
	if mock := c.dbs[db]; mock != nil {
		return mock.Resolve(db, name, snapshot)
	}
	return nil, nil, nil
}

func (c *alterCopyFKNamespaceContext) ResolveById(id uint64, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	for db, mock := range c.dbs {
		if name, ok := mock.id2name[id]; ok {
			return mock.Resolve(db, name, snapshot)
		}
	}
	return nil, nil, nil
}

func TestAlterCopyAddConstraintsR4(t *testing.T) {
	t.Run("index spelling", func(t *testing.T) {
		mock := NewMockOptimizer(false)
		registerCreateTableWithIndexesForTest(t, mock, "create table child(id int primary key,v int)", 8200)
		p, err := buildSingleStmt(mock, t, "alter table child algorithm=copy, add index MiXeD(v), add index rename_me(v), rename index rename_me to Renamed")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		var names []string
		for _, index := range alter.CopyTableDef.Indexes {
			names = append(names, index.IndexName)
		}
		require.ElementsMatch(t, []string{"mixed", "Renamed"}, names)
	})
	for _, tc := range []struct {
		name, sessionDB, decoy, reference, parentDB, parentTable, rename, extra, errorText string
		parentID                                                                           uint64
		missing, denied                                                                    bool
	}{
		{name: "implicit", sessionDB: "db1", reference: "parent(id)", parentDB: "db2", parentTable: "parent", parentID: 8100},
		{name: "implicit decoy", sessionDB: "db1", decoy: "id varchar(20) primary key", reference: "parent(id)", parentDB: "db2", parentTable: "parent", parentID: 8100},
		{name: "implicit compatible decoy", sessionDB: "db1", decoy: "id int primary key", reference: "parent(id)", parentDB: "db2", parentTable: "parent", parentID: 8100},
		{name: "no default", reference: "parent(id)", parentDB: "db2", parentTable: "parent", parentID: 8100},
		{name: "no default decoy", decoy: "id varchar(20) primary key", reference: "parent(id)", parentDB: "db2", parentTable: "parent", parentID: 8100},
		{name: "banned session database", sessionDB: "mo_catalog", reference: "parent(id)", parentDB: "db2", parentTable: "parent", parentID: 8100},
		{name: "explicit", sessionDB: "db1", decoy: "id int primary key", reference: "db1.parent(id)", parentDB: "db1", parentTable: "parent", parentID: 8300},
		{name: "implicit self", sessionDB: "db1", reference: "child(id)", parentDB: "db2", parentTable: "child"},
		{name: "explicit self", sessionDB: "db1", reference: "db2.child(id)", parentDB: "db2", parentTable: "child"},
		{name: "self final unique", sessionDB: "db1", reference: "child(code)", parentDB: "db2", parentTable: "child", extra: ", add column code int unique"},
		{name: "self without default", reference: "child(id)", parentDB: "db2", parentTable: "child"},
		{name: "self rename", sessionDB: "db1", reference: "child(id)", parentDB: "db2", parentTable: "child", rename: ", rename to renamed_child"},
		{name: "missing", sessionDB: "db1", reference: "missing(id)", missing: true, errorText: "db2.missing"},
		{name: "banned parent", sessionDB: "db1", reference: "mo_catalog.parent(id)", errorText: "can not refer foreign keys in mo_catalog"},
		{name: "invalid self column", sessionDB: "db1", reference: "child(missing)", errorText: "column 'missing' no exists in table 'child'"},
		{name: "resolver error", sessionDB: "db1", reference: "parent(id)", denied: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := NewMockOptimizer(false)
			registerCreateTableWithIndexesForTest(t, target, "create table parent(id int primary key)", 8100)
			registerCreateTableWithIndexesForTest(t, target, "create table child(id int primary key,pid int,v int)", 8200)
			session := NewMockOptimizer(false)
			if tc.decoy != "" {
				registerCreateTableWithIndexesForTest(t, session, "create table parent("+tc.decoy+")", 8300)
			}
			session.ctxt.SetDefaultDatabase(tc.sessionDB)
			ctx := &alterCopyFKNamespaceContext{CompilerContext: &session.ctxt, dbs: map[string]*MockCompilerContext{"db1": &session.ctxt, "db2": &target.ctxt}}
			if tc.denied {
				ctx.denied = moerr.NewInternalError(t.Context(), "parent lookup denied")
			}
			stmts, err := mysql.Parse(t.Context(), "alter table db2.child algorithm=copy, modify v bigint, add constraint fk foreign key(pid) references "+tc.reference+tc.rename+tc.extra, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			before := tree.String(stmts[0], dialect.MYSQL)
			p, err := BuildPlan(ctx, stmts[0], false)
			require.Equal(t, before, tree.String(stmts[0], dialect.MYSQL))
			if tc.denied {
				require.ErrorIs(t, err, ctx.denied)
				return
			}
			if tc.errorText != "" {
				require.ErrorContains(t, err, tc.errorText)
				if tc.missing {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
				}
				return
			}
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			require.Len(t, alter.CopyTableDef.Fkeys, 1)
			require.Equal(t, tc.parentID, alter.CopyTableDef.Fkeys[0].ForeignTbl)
			var fk *plan.AlterTableAddFk
			for _, action := range alter.Actions {
				if add := action.GetAddFk(); add != nil {
					fk = add
				}
			}
			require.NotNil(t, fk)
			require.Equal(t, tc.parentDB, fk.DbName)
			require.Equal(t, tc.parentTable, fk.TableName)
			parent := tc.parentTable
			if tc.parentID == 0 {
				parent = alter.CopyTableDef.Name
			}
			require.Contains(t, alter.CreateTmpTableSql, "REFERENCES `"+tc.parentDB+"`.`"+parent+"`")
			require.Len(t, alter.DetectSqls, 1)
			if tc.rename != "" {
				parent = "renamed_child"
			} else {
				parent = tc.parentTable
			}
			require.Contains(t, alter.DetectSqls[0], "`"+tc.parentDB+"`.`"+parent+"`")
			require.Len(t, alter.UpdateFkSqls, 1)
			require.Contains(t, alter.UpdateFkSqls[0], "'"+tc.parentDB+"'")
		})
	}
}
