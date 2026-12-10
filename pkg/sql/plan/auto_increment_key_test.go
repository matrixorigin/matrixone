// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	icebergsql "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func requireWrongAutoKey(t *testing.T, err error) {
	t.Helper()
	var sqlErr *moerr.Error
	require.ErrorAs(t, err, &sqlErr)
	require.Equal(t, moerr.ErrWrongAutoKey, sqlErr.ErrorCode(), sqlErr.Error())
	require.Equal(t, uint16(1075), sqlErr.MySQLCode())
	require.Equal(t, "42000", sqlErr.SqlState())
}

func TestAutoIncrementKeyDDL(t *testing.T) {
	mock := newCheckAlterOptimizer(t,
		"create table ai(k int not null, id int auto_increment, spare int auto_increment, key tail_idx(k,id), key head_idx(id))")
	for _, tc := range []struct {
		name   string
		sql    string
		reject bool
	}{
		{"primary tail", "create table dst (k int, id int auto_increment, primary key(k,id))", true},
		{"unique tail", "create table dst (k int primary key, id int auto_increment, unique key(k,id))", true},
		{"ordinary tail", "create table dst (k int, id int auto_increment, key(k,id))", true},
		{"primary head", "create table dst (k int, id int auto_increment, primary key(id,k), key(k,id))", false},
		{"ordinary head rescues primary", "create table dst (k int, id int auto_increment, primary key(k,id), key(id))", false},
		{"only one of two columns leads", "create table dst (a int auto_increment, b int auto_increment, key(a,b))", true},
		{"two unindexed columns", "create table dst (a int auto_increment, b int auto_increment)", false},
		{"ordinary alias is not a key part", "create table dst (id int auto_increment primary key, k int, key(k))", false},
		{"create new tail", "create index new_tail on ai (k,spare)", true},
		{"create new head", "create index new_head on ai (spare,k)", false},
		{"create an extra tail with a head", "create unique index new_tail on ai (k,id)", false},
		{"drop last head", "drop index head_idx on ai", true},
		{"drop tail", "drop index tail_idx on ai", false},
		{"drop missing no-op", "drop index if exists absent_idx on ai", false},
		{"inplace add tail", "alter table ai add key spare_idx(k,spare)", true},
		{"inplace drop last head", "alter table ai drop index head_idx", true},
		{"inplace replace last head", "alter table ai drop index head_idx, add key next_idx(id,k)", false},
		{"inplace replace head with tail", "alter table ai drop index head_idx, add key next_idx(k,id)", true},
		{"copy add tail", "alter table ai algorithm=copy, add key spare_idx(k,spare)", true},
		{"copy add head and tail", "alter table ai algorithm=copy, add key spare_tail(k,spare), add key spare_head(spare)", false},
		{"copy add auto column with tail", "alter table ai add column third_id int auto_increment, add key third_idx(k,third_id)", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runOneStmt(mock, t, tc.sql)
			if tc.reject {
				requireWrongAutoKey(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestAutoIncrementKeyStoredDefinition(t *testing.T) {
	// Simulate a catalog definition written before the key-position rule.
	const ddl = "create table legacy_ai (k int primary key, id int not null, spare int auto_increment, unique key tail_idx(k,id), key other_idx(k))"
	mock := newCheckAlterOptimizer(t, ddl)
	source := mock.ctxt.tables["legacy_ai"]
	// The DML plan also resolves the physical tables for both indexes.
	p, err := runOneStmt(mock, t, ddl)
	require.NoError(t, err)
	for i, indexTable := range p.GetDdl().GetCreateTable().GetIndexTables() {
		name := source.Indexes[i].IndexTableName
		indexTable.Name = name
		mock.ctxt.tables[name] = indexTable
		mock.ctxt.objects[name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: name}
	}
	FindColumn(source.Cols, "id").Typ.AutoIncr = true

	for _, sql := range []string{
		"select id from legacy_ai",
		"insert into legacy_ai(k) values (1)",
		"drop index other_idx on legacy_ai",
		"drop index tail_idx on legacy_ai",
		"alter table legacy_ai rename column id to renamed_id",
		"create index id_head on legacy_ai(id)",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
		})
	}

	for _, sql := range []string{
		"create table new_ai like legacy_ai",
		"create index spare_tail on legacy_ai(k,spare)",
		"alter table legacy_ai drop column id, add column id int auto_increment",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := runOneStmt(mock, t, sql)
			requireWrongAutoKey(t, err)
		})
	}

	t.Run("physical clone replay", func(t *testing.T) {
		for _, temporary := range []bool{false, true} {
			sql := "create table copied_ai clone legacy_ai"
			if temporary {
				sql = "create temporary table copied_ai clone legacy_ai"
			}
			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			copy := p.GetDdl().GetCloneTable().GetCreateTable().GetDdl().GetCreateTable()
			require.Equal(t, temporary, copy.Temporary)
			require.Equal(t, map[string]struct{}{"id": {}}, autoIncrementTailColumns(copy.TableDef))
			if !temporary {
				mock.ctxt.tables["copied_ai"] = copy.TableDef
				mock.ctxt.objects["copied_ai"] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: "copied_ai"}
			}
		}

		for _, sql := range []string{
			"create index spare_tail on copied_ai(k,spare)",
			"alter table copied_ai add key spare_tail(k,spare)",
			"create temporary table copied_ai (k int primary key, id int auto_increment, key tail_idx(k,id))",
		} {
			_, err := runOneStmt(mock, t, sql)
			requireWrongAutoKey(t, err)
		}
	})

	t.Run("copy rename and replay", func(t *testing.T) {
		p, err := runOneStmt(mock, t, "alter table legacy_ai algorithm=copy, rename column id to renamed_id")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		require.Equal(t, pb.AlterTable_COPY, alter.AlgorithmType)
		require.Equal(t, map[string]struct{}{"renamed_id": {}}, autoIncrementTailColumns(alter.CopyTableDef))

		base := mock.ctxt.GetContext()
		_, err = runOneStmt(mock, t, alter.CreateTmpTableSql)
		requireWrongAutoKey(t, err)
		replayCtx, err := WithAlterTableDDLReplay(base, alter.Database, alter.TableDef, alter.CopyTableDef)
		require.NoError(t, err)
		mock.ctxt.SetContext(replayCtx)
		defer mock.ctxt.SetContext(base)
		_, err = runOneStmt(mock, t, alter.CreateTmpTableSql)
		require.NoError(t, err)
		_, err = runOneStmt(mock, t, "create table another_ai (k int, id int auto_increment, primary key(k,id))")
		requireWrongAutoKey(t, err)
	})

	t.Run("truncate replay", func(t *testing.T) {
		base := mock.ctxt.GetContext()
		mock.ctxt.SetContext(WithTruncateDDLReplay(base, source.Name, source))
		defer mock.ctxt.SetContext(base)
		_, err := runOneStmt(mock, t,
			"create table legacy_ai (k int primary key, id int auto_increment, spare int auto_increment, key tail_idx(k,id))")
		require.NoError(t, err)
		_, err = runOneStmt(mock, t,
			"create table legacy_ai (k int primary key, id int auto_increment, spare int auto_increment, key tail_idx(k,id), key spare_tail(k,spare))")
		requireWrongAutoKey(t, err)
	})

	t.Run("truncate temporary alias", func(t *testing.T) {
		temp := *source
		temp.Name = "__mo_tmp_0123456789abcdef0123456789abcdef_1"
		temp.IsTemporary = true
		base := mock.ctxt.GetContext()
		mock.ctxt.SetContext(WithTruncateDDLReplay(base, "tmp_ai", &temp))
		defer mock.ctxt.SetContext(base)
		const definition = "tmp_ai (k int primary key, id int auto_increment, key tail_idx(k,id))"
		_, err := runOneStmt(mock, t, "create temporary table "+definition)
		require.NoError(t, err)
		_, err = runOneStmt(mock, t, "create table "+definition)
		requireWrongAutoKey(t, err)
	})

	t.Run("physical archive replay", func(t *testing.T) {
		const sql = "create table archive_ai (k int primary key, id int auto_increment, unique key tail_idx(k,id))"
		base := mock.ctxt.GetContext()
		mock.ctxt.SetContext(WithLegacyTableExpressionReplay(base))
		defer mock.ctxt.SetContext(base)
		_, err := runOneStmt(mock, t, sql)
		requireWrongAutoKey(t, err)
		mock.ctxt.SetContext(WithTableDumpSchemaReplay(base, nil))
		p, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		require.Equal(t, map[string]struct{}{"id": {}}, autoIncrementTailColumns(p.GetDdl().GetCreateTable().GetTableDef()))
	})

	t.Run("restore replay", func(t *testing.T) {
		base := mock.ctxt.GetContext()
		mock.ctxt.SetContext(context.WithValue(base, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelTable))
		defer mock.ctxt.SetContext(base)
		_, err := runOneStmt(mock, t, "create table new_ai clone legacy_ai")
		require.NoError(t, err)
	})
}

func TestAutoIncrementKeyParts(t *testing.T) {
	table := &TableDef{
		Cols: []*ColDef{
			{Name: "id", Typ: Type{AutoIncr: true}},
			{Name: "k"},
			{Name: "expr", Hidden: true, Typ: Type{AutoIncr: true}},
		},
		Indexes: []*IndexDef{
			{Parts: []string{"k", catalog.CreateAlias("id"), "expr"}},
			{IndexAlgo: catalog.MOIndexMasterAlgo.ToString(), Parts: []string{"k", "id"}},
		},
	}
	require.Empty(t, autoIncrementTailColumns(table))
	table.Indexes = append(table.Indexes, &IndexDef{Parts: []string{"expr", "id"}})
	require.Equal(t, map[string]struct{}{"id": {}}, autoIncrementTailColumns(table))
	table.Indexes = append(table.Indexes, &IndexDef{Parts: []string{"ID", "expr"}})
	require.Empty(t, autoIncrementTailColumns(table))
}

// Catalog bootstrap owns the root SQL and marks its compiler context as internal.
type autoIncrementKeyCatalogContext struct {
	*MockCompilerContext
	sql string
}

func (ctx autoIncrementKeyCatalogContext) GetRootSql() string {
	return ctx.sql
}

func TestAutoIncrementKeyCatalogDDL(t *testing.T) {
	mock := newCheckAlterOptimizer(t, strings.Replace(
		icebergsql.CatalogsDDL, "not null auto_increment", "not null", 1))
	// The historical catalog predates both v4.0.5 AUTO_INCREMENT and v4.0.7's
	// leading index. Keep only the existing primary key for this migration probe.
	mock.ctxt.tables[icebergsql.TableCatalogs].Indexes = nil
	ctx := autoIncrementKeyCatalogContext{MockCompilerContext: &mock.ctxt}
	for _, tc := range []struct {
		name     string
		sql      string
		internal bool
		reject   bool
	}{
		{"connection bootstrap", mongodb.ConnectionsDDL, true, false},
		{"mapping bootstrap", mongodb.MappingsDDL, true, false},
		{"historical allocator migration", icebergsql.CatalogIDAllocatorUpgradeDDL, true, false},
		{"user spelling of exact catalog DDL", mongodb.ConnectionsDDL, false, true},
		{"user spelling of exact migration", icebergsql.CatalogIDAllocatorUpgradeDDL, false, true},
		{"internal different ddl for same table", strings.Replace(mongodb.ConnectionsDDL, "varchar(300)", "varchar(301)", 1), true, true},
		{"internal same table name in a different database", strings.Replace(mongodb.ConnectionsDDL, "mo_catalog.", "tpch.", 1), true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx.sql = tc.sql
			ctx.SetContext(t.Context())
			if tc.internal {
				ctx.SetContext(defines.AttachInternalExecutor(t.Context()))
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildPlan(ctx, stmt, false, nil)
			if tc.reject {
				requireWrongAutoKey(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestAutoIncrementKeyCatalogClone(t *testing.T) {
	for _, tc := range []struct {
		table, column, ddl string
	}{
		{mongodb.TableConnections, "connection_id", mongodb.ConnectionsDDL},
		{mongodb.TableMappings, "mapping_id", mongodb.MappingsDDL},
		{icebergsql.TableCatalogs, "catalog_id", icebergsql.CatalogsDDL},
	} {
		t.Run(tc.table, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, strings.Replace(tc.ddl, " not null auto_increment", " not null", 1))
			source := mock.ctxt.tables[tc.table]
			source.TableType = catalog.SystemOrdinaryRel
			FindColumn(source.Cols, tc.column).Typ.AutoIncr = true
			source.Indexes = slices.DeleteFunc(source.Indexes, func(idx *IndexDef) bool {
				return idx.IndexName == "catalog_id_allocator"
			})
			// Physical CLONE through the table entry and the child plan used
			// by database CLONE keeps the existing allocation layout.
			p, err := runOneStmt(mock, t, "create table first_copy clone mo_catalog."+tc.table)
			require.NoError(t, err)
			first := p.GetDdl().GetCloneTable().GetCreateTable().GetDdl().GetCreateTable().GetTableDef()
			require.Equal(t, map[string]struct{}{tc.column: {}}, autoIncrementTailColumns(first))
			first.TblId = source.TblId + 1
			first.TableType = catalog.SystemOrdinaryRel
			mock.ctxt.tables["first_copy"] = first
			mock.ctxt.objects["first_copy"] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: "first_copy"}

			base := mock.ctxt.GetContext()
			mock.ctxt.SetContext(context.WithValue(base, tree.CloneLevelCtxKey{}, tree.NormalCloneLevelDatabase))
			p, err = runOneStmt(mock, t, "create table second_copy clone first_copy")
			mock.ctxt.SetContext(base)
			require.NoError(t, err)
			second := p.GetDdl().GetCloneTable().GetCreateTable().GetDdl().GetCreateTable().GetTableDef()
			require.Equal(t, map[string]struct{}{tc.column: {}}, autoIncrementTailColumns(second))

			_, err = runOneStmt(mock, t, "create table like_copy like first_copy")
			requireWrongAutoKey(t, err)

		})
	}
}
