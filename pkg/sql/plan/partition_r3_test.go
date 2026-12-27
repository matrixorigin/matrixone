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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// Simulate persisted bounds accepted by older binders. DROP keeps the
// original predicate, ADD must never evaluate a column on an empty batch.
func TestPartitionDDLR3RetainedBounds(t *testing.T) {
	for _, method := range []string{"range", "range columns", "list", "list columns"} {
		t.Run(method, func(t *testing.T) {
			ctx := NewMockOptimizer(false).CurrentContext()
			def := newTestTableDef(1, []string{"a"}, []types.T{types.T_int32})
			op, tail := "less than", "maxvalue"
			if method == "list" || method == "list columns" {
				op, tail = "in", "30"
			}
			prefix := "create table c(a int) partition by " + method + "(a) (partition p0 values " + op + " (a)"
			drop := &tree.AlterPartitionDropPartitionClause{PartitionNames: tree.IdentifierList{"tail"}}
			kept, err := bindManualPartitionChange(ctx, def, prefix+", partition tail values "+op+" ("+tail+"))", drop)
			require.NoError(t, err)
			require.Len(t, kept, 1)
			require.Nil(t, kept[0].Def)
			add, err := mysql.ParseOne(t.Context(), "alter table c add partition (partition hi values "+op+" (20))", 1)
			require.NoError(t, err)
			defer add.Free()
			require.NotPanics(t, func() {
				var defs []*plan.PartitionDef
				defs, err = bindManualPartitionChange(ctx, def, prefix+")", add.(*tree.AlterTable).PartitionOption)
				require.Nil(t, defs)
			})
			var sqlErr *moerr.Error
			require.ErrorAs(t, err, &sqlErr)
			require.EqualValues(t, 1563, sqlErr.MySQLCode())
		})
	}
}

func TestPartitionDDLR3ScanDependencies(t *testing.T) {
	scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{ObjName: "t"}, TableDef: &plan.TableDef{Name: "t"}, PartitionNames: []string{"p0"}, NotCacheable: true}
	b := &QueryBuilder{qry: &plan.Query{Nodes: []*plan.Node{scan}}}
	t.Run("join", func(t *testing.T) {
		require.False(t, b.canDiscardJoinInput(0))
	})
	t.Run("window", func(t *testing.T) {
		c := windowValidationPrivilegeCarrier(scan)
		require.Equal(t, scan.PartitionNames, c.PartitionNames)
		require.True(t, c.NotCacheable)
		key := windowValidationPrivilegeCarrierKey(c)
		c.PartitionNames[0] = "p1"
		require.Equal(t, "p0", scan.PartitionNames[0])
		require.NotEqual(t, key, windowValidationPrivilegeCarrierKey(c))
		c.PartitionNames[0] = "p0"
		c.NotCacheable = false
		require.NotEqual(t, key, windowValidationPrivilegeCarrierKey(c))
	})
}

// The SQL binder can normalize approx_count to count before this pass.
// Test the optimizer's own input directly, including the unfiltered control.
func TestPartitionDDLR3ApproxCount(t *testing.T) {
	for _, named := range []bool{false, true} {
		b := NewQueryBuilder(plan.Query_SELECT, NewMockOptimizer(false).CurrentContext(), false, true)
		scan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: &plan.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: newTestTableDef(1, []string{"id"}, []types.T{types.T_int32}), BindingTags: []int32{b.genNewBindTag()}}
		if named {
			scan.PartitionNames = []string{"p0"}
			scan.NotCacheable = true
		}
		child := b.appendNode(scan, nil)
		fn := &plan.Function{Func: &plan.ObjectRef{ObjName: "approx_count"}, Args: []*plan.Expr{{}}}
		agg := &plan.Node{NodeType: plan.Node_AGG, Children: []int32{child}, AggList: []*plan.Expr{{Expr: &plan.Expr_F{F: fn}}}}
		root := b.appendNode(agg, nil)
		b.rewriteStarApproxCount(root)
		if named {
			require.Equal(t, "approx_count", fn.Func.ObjName)
			require.Same(t, scan, b.qry.Nodes[agg.Children[0]])
		} else {
			require.Equal(t, "sum", fn.Func.ObjName)
			require.Equal(t, "metadata_scan", b.qry.Nodes[agg.Children[0]].TableDef.TblFunc.Name)
		}
	}
}

func TestPartitionDDLR6DropIndexAndFK(t *testing.T) {
	newCtx := func() *MockCompilerContext {
		ctx := NewMockCompilerContext(false)
		pt := DeepCopyTableDef(ctx.tables["nation"], true)
		pt.Name = "pt"
		pt.TblId = 9001
		pt.FeatureFlag |= features.Partitioned
		pt.Indexes = []*plan.IndexDef{{IndexName: "k0", TableExist: true, Parts: []string{"n_regionkey"}}}
		ctx.tables["pt"] = pt
		ctx.objects["pt"] = &ObjectRef{SchemaName: "tpch", ObjName: "pt"}

		plain := DeepCopyTableDef(ctx.tables["nation"], true)
		plain.Name = "plain"
		plain.TblId = 9002
		plain.Indexes = []*plan.IndexDef{{IndexName: "k0", TableExist: true, Parts: []string{"n_regionkey"}}}
		ctx.tables["plain"] = plain
		ctx.objects["plain"] = &ObjectRef{SchemaName: "tpch", ObjName: "plain"}
		return ctx
	}
	parse := func(t *testing.T, sql string) tree.Statement {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		t.Cleanup(stmt.Free)
		return stmt
	}

	t.Run("drop_index_partitioned_routes_to_alter", func(t *testing.T) {
		ctx := newCtx()
		p, err := BuildPlan(ctx, parse(t, "drop index k0 on pt"), false)
		require.NoError(t, err)
		require.Equal(t, plan.DataDefinition_ALTER_TABLE, p.GetDdl().GetDdlType())
		alter := p.GetDdl().GetAlterTable()
		require.Equal(t, plan.AlterTable_INPLACE, alter.GetAlgorithmType())
		require.Len(t, alter.GetActions(), 1)
		drop := alter.GetActions()[0].GetDrop()
		require.NotNil(t, drop)
		require.Equal(t, plan.AlterTableDrop_INDEX, drop.GetTyp())
		require.Equal(t, "k0", drop.GetName())
	})

	t.Run("drop_index_if_exists_missing_stays_noop", func(t *testing.T) {
		ctx := newCtx()
		p, err := BuildPlan(ctx, parse(t, "drop index if exists missing on pt"), false)
		require.NoError(t, err)
		require.Equal(t, plan.DataDefinition_DROP_INDEX, p.GetDdl().GetDdlType())
		require.Empty(t, p.GetDdl().GetDropIndex().GetIndexName())

		_, err = BuildPlan(ctx, parse(t, "drop index missing on pt"), false)
		require.ErrorContains(t, err, "not found index")
	})

	t.Run("drop_index_non_partitioned_stays_drop_index", func(t *testing.T) {
		ctx := newCtx()
		p, err := BuildPlan(ctx, parse(t, "drop index k0 on plain"), false)
		require.NoError(t, err)
		require.Equal(t, plan.DataDefinition_DROP_INDEX, p.GetDdl().GetDdlType())
		require.Equal(t, "k0", p.GetDdl().GetDropIndex().GetIndexName())
	})

	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"create_fk_referencing_partitioned", "create table child(x int primary key, constraint fk foreign key(x) references pt(n_nationkey))"},
		{"alter_add_fk_referencing_partitioned", "alter table nation add constraint fk foreign key(n_regionkey) references pt(n_nationkey)"},
		{"alter_partitioned_add_fk", "alter table pt add constraint fk foreign key(n_regionkey) references region(r_regionkey)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newCtx()
			_, err := BuildPlan(ctx, parse(t, tc.sql), false)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrForeignKeyOnPartitioned), "got %v", err)
		})
	}
}

func TestPartitionDDLR7DropIndexReplayQuoting(t *testing.T) {
	newCtx := func(tblName string, idxName string) *MockCompilerContext {
		ctx := NewMockCompilerContext(false)
		pt := DeepCopyTableDef(ctx.tables["nation"], true)
		pt.Name = tblName
		pt.TblId = 9101
		pt.FeatureFlag |= features.Partitioned
		pt.Indexes = []*plan.IndexDef{{IndexName: idxName, TableExist: true, Parts: []string{"n_regionkey"}}}
		ctx.tables[tblName] = pt
		ctx.objects[tblName] = &ObjectRef{SchemaName: "tpch", ObjName: tblName}
		return ctx
	}
	parse := func(t *testing.T, sql string) tree.Statement {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err, sql)
		t.Cleanup(stmt.Free)
		return stmt
	}

	for _, tc := range []struct {
		name    string
		tbl     string
		idx     string
		sql     string
		optKind string
	}{
		{"drop_index_hyphen", "t-1", "k-0", "drop index `k-0` on `t-1`", "drop"},
		{"drop_index_space", "t-1", "k 0", "drop index `k 0` on `t-1`", "drop"},
		{"drop_index_reserved", "t-1", "select", "drop index `select` on `t-1`", "drop"},
		{"drop_index_backtick", "t-1", "k`0", "drop index `k``0` on `t-1`", "drop"},
		{"alter_drop_key_hyphen", "t-1", "k-0", "alter table `t-1` drop key `k-0`", "drop"},
		{"alter_index_invisible_hyphen", "t-1", "k-0", "alter table `t-1` alter index `k-0` invisible", "alter_index"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newCtx(tc.tbl, tc.idx)
			p, err := BuildPlan(ctx, parse(t, tc.sql), false)
			require.NoError(t, err)
			require.Equal(t, plan.DataDefinition_ALTER_TABLE, p.GetDdl().GetDdlType())
			rawSQL := p.GetDdl().GetAlterTable().GetRawSQL()
			require.NotEmpty(t, rawSQL)
			reparsed, err := mysql.ParseOne(t.Context(), rawSQL, 1)
			require.NoError(t, err, "RawSQL must re-parse cleanly: %s", rawSQL)
			defer reparsed.Free()
			alterStmt, ok := reparsed.(*tree.AlterTable)
			require.True(t, ok)
			require.Len(t, alterStmt.Options, 1)
			if tc.optKind == "drop" {
				dropOpt, ok := alterStmt.Options[0].(*tree.AlterOptionDrop)
				require.True(t, ok)
				require.Equal(t, tc.idx, string(dropOpt.Name))
			} else {
				idxOpt, ok := alterStmt.Options[0].(*tree.AlterOptionAlterIndex)
				require.True(t, ok)
				require.Equal(t, tc.idx, string(idxOpt.Name))
				require.Equal(t, tree.VISIBLE_TYPE_INVISIBLE, idxOpt.Visibility)
			}
		})
	}
}
