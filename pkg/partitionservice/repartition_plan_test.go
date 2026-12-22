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

package partitionservice_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

type repartitionPlannerContext struct {
	*sqlplan.MockCompilerContext
	tables map[string]*plan.TableDef
}

func (c *repartitionPlannerContext) Resolve(db, table string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	def := c.tables[table]
	if def == nil {
		return nil, nil, nil
	}
	return &plan.ObjectRef{SchemaName: db, ObjName: table, Obj: int64(def.TblId)}, sqlplan.DeepCopyTableDef(def, true), nil
}

func (c *repartitionPlannerContext) ResolveIndexTableByRef(ref *plan.ObjectRef, table string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	return c.Resolve(ref.SchemaName, table, snapshot)
}

func TestRepartitionCopyMaintainsIndexes(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	compiler := &repartitionPlannerContext{
		MockCompilerContext: sqlplan.NewMockCompilerContext(true),
		tables:              make(map[string]*plan.TableDef),
	}
	build := func(stmt tree.Statement, opts executor.StatementOption) *plan.Plan {
		t.Helper()
		compiler.SetContext(context.WithValue(ctx, defines.InternalInsertOptionsKey{}, opts.InternalInsertOptions()))
		p, err := sqlplan.BuildPlan(compiler, stmt, false)
		require.NoError(t, err)
		return p
	}
	register := func(create *plan.CreateTable) {
		for _, table := range append([]*plan.TableDef{create.TableDef}, create.IndexTables...) {
			table.TblId = uint64(len(compiler.tables) + 1)
			table.DbName = compiler.DefaultDatabase()
			table.Cols = append(table.Cols, sqlplan.MakeRowIdColDef())
			compiler.tables[table.Name] = table
		}
	}

	const sourceSQL = "create table p (id int primary key auto_increment, body varchar(40), " +
		"g int as (char_length(body)) stored, check (g >= 0), index ri(body), index mi using master(body), fulltext index ft(body)) " +
		"partition by key(id) partitions 2"
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sourceSQL, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create := build(stmt, executor.StatementOption{}).GetDdl().GetCreateTable()
	source := create.TableDef
	source.Createsql = sourceSQL
	register(create)
	partition := stmt.(*tree.CreateTable).PartitionOption
	partition.PartBy.Num = 4

	var target *plan.TableDef
	calls := 0
	storage := partitionservice.NewRepartitionStorageForTest(source, func(sql string, opts executor.StatementOption) (executor.Result, error) {
		calls++
		switch calls {
		case 1:
			require.Equal(t, fmt.Sprintf("select distinct name from mo_catalog.mo_indexes where table_id = %d and is_visible = 0", source.TblId), sql)
		case 2:
			require.Equal(t, fmt.Sprintf("select col_name, col_index, offset from mo_catalog.mo_increment_columns where table_id = %d", source.TblId), sql)
		case 3:
			require.Contains(t, sql, "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from")
		case 4:
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			replacement := stmt.(*tree.CreateTable)
			require.Equal(t, uint64(4), replacement.PartitionOption.PartBy.Num)
			replacement.InheritedTableDefault = opts.InheritedTableDefault()
			replacement.InheritedChecks = opts.InheritedChecks()
			replacement.InheritedGenerated = opts.InheritedGenerated()
			create := build(replacement, opts).GetDdl().GetCreateTable()
			target = create.TableDef
			require.True(t, features.IsPartitioned(target.FeatureFlag))
			require.Len(t, target.Indexes, 3)
			register(create)
		case 5:
			require.Equal(t, []string{"id"}, opts.InternalInsertOptions().PreservedAutoCols)
			stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			query := build(stmt, opts).GetQuery()
			indexInserts := make(map[string]int)
			for _, step := range query.Steps {
				if node := query.Nodes[step]; node.NodeType == plan.Node_INSERT {
					indexInserts[node.InsertCtx.Ref.ObjName]++
				}
			}
			for _, index := range target.Indexes {
				require.Equal(t, 1, indexInserts[index.IndexTableName], index.IndexName)
			}
		}
		return executor.Result{}, nil
	})
	require.NoError(t, storage.Redefine(ctx, source.TblId, partition, nil))
	require.Equal(t, 7, calls)
}
