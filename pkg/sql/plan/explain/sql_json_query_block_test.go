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

package explain

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	planpkg "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

const sqlJSONQBUniqueIdxTable = "__mo_index_unique_0193c536-0002-7000-8000-000000000001"

// sqlJSONQBFunc builds a typed function call for every predicate name the
// query_block classifier recognizes.
func sqlJSONQBFunc(t *testing.T, name string, args ...*plan.Expr) *plan.Expr {
	t.Helper()
	ids := map[string]int32{
		"=": function.EQUAL, ">": function.GREAT_THAN, ">=": function.GREAT_EQUAL,
		"<": function.LESS_THAN, "<=": function.LESS_EQUAL, "between": function.BETWEEN,
		"and": function.AND, "or": function.OR, "in": function.IN,
		"prefix_eq": function.PREFIX_EQ, "prefix_in": function.PREFIX_IN,
		"prefix_between": function.PREFIX_BETWEEN, "in_range": function.IN_RANGE,
		"prefix_in_range": function.PREFIX_IN_RANGE, "serial": function.SERIAL,
		"serial_full": function.SERIAL_FULL, "+": function.PLUS, "rand": function.RANDOM,
	}
	fid, ok := ids[name]
	require.True(t, ok, "unsupported test function %q", name)
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(fid, 0), ObjName: name},
			Args: args,
		}},
	}
}

func sqlJSONQBCol(rel, pos int32, name string) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int32)},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: pos, Name: name}},
	}
}

func sqlJSONQBIndexTableDef(name string) *plan.TableDef {
	return &plan.TableDef{
		DbName: "appdb",
		Name:   name,
		Cols: []*plan.ColDef{
			sqlJSONTestVarcharColumn(catalog.IndexTableIndexColName),
			sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
		},
	}
}

func sqlJSONQBScan(id int32, name string) *plan.Node {
	return &plan.Node{
		NodeId:   id,
		NodeType: plan.Node_TABLE_SCAN,
		ObjRef:   &plan.ObjectRef{SchemaName: "appdb", ObjName: name},
		TableDef: &plan.TableDef{DbName: "appdb", Name: name, Cols: []*plan.ColDef{sqlJSONTestColumn("id")}},
	}
}

// sqlJSONQBBuilder indexes a query the same way BuildSQLJSONPlan does, for
// tests that drive a single builder step directly.
func sqlJSONQBBuilder(ctx context.Context, query *plan.Query) *sqlJSONPlanBuilder {
	b := &sqlJSONPlanBuilder{
		ctx:        ctx,
		query:      query,
		textOpts:   ExplainOptions{Format: EXPLAIN_FORMAT_TEXT, CompleteLiteralVectors: true},
		byID:       make(map[int32]*plan.Node),
		bindings:   make(map[int32][]*plan.Node),
		state:      make(map[int32]uint8),
		duplicates: make(map[int32]struct{}),
	}
	for _, node := range query.Nodes {
		b.byID[node.NodeId] = node
		for _, tag := range node.BindingTags {
			b.bindings[tag] = append(b.bindings[tag], node)
		}
	}
	return b
}

func sqlJSONQBDecode(t *testing.T, query *plan.Query) sqlJSONPlan {
	t.Helper()
	data, err := BuildSQLJSONPlan(context.Background(), query)
	require.NoError(t, err)
	var decoded sqlJSONPlan
	require.NoError(t, json.Unmarshal(data, &decoded), string(data))
	return decoded
}

func sqlJSONQBLoopTables(qb sqlJSONQueryBlock) []sqlJSONTable {
	if qb.NestedLoop == nil {
		return nil
	}
	tables := make([]sqlJSONTable, len(qb.NestedLoop))
	for i, el := range qb.NestedLoop {
		tables[i] = *el.Table
	}
	return tables
}

func sqlJSONQBOptimize(t *testing.T, sql string) (*plan.Query, sqlJSONPlan) {
	t.Helper()
	stmt, err := mysql.ParseOne(context.Background(), sql, 1)
	require.NoError(t, err, sql)
	defer stmt.Free()
	query, err := planpkg.NewBaseOptimizer(planpkg.NewMockCompilerContext(true)).Optimize(stmt, false)
	require.NoError(t, err, sql)
	return query, sqlJSONQBDecode(t, query)
}

func sqlJSONQBFindNode(query *plan.Query, match func(*plan.Node) bool) *plan.Node {
	for _, node := range query.Nodes {
		if node != nil && match(node) {
			return node
		}
	}
	return nil
}

func TestSQLJSONQueryBlockPlannerAccessTypes(t *testing.T) {
	compositePKScan := func(t *testing.T, query *plan.Query) {
		scan := sqlJSONQBFindNode(query, func(n *plan.Node) bool {
			return n.NodeType == plan.Node_TABLE_SCAN && n.TableDef != nil && n.TableDef.Name == "partsupp"
		})
		require.NotNil(t, scan)
		require.Contains(t, scan.TableDef.Pkey.PkeyColName, catalog.PrefixCBColName, "partsupp has a composite primary key")
		require.Subset(t, scan.TableDef.Pkey.Names, []string{"ps_partkey", "ps_suppkey"})
	}
	innerJoin := func(t *testing.T, query *plan.Query) {
		require.NotNil(t, sqlJSONQBFindNode(query, func(n *plan.Node) bool {
			return n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_INNER && len(n.Children) == 2
		}))
	}
	nodeType := func(typ plan.Node_NodeType) func(*testing.T, *plan.Query) {
		return func(t *testing.T, query *plan.Query) {
			require.NotNil(t, sqlJSONQBFindNode(query, func(n *plan.Node) bool { return n.NodeType == typ }))
		}
	}
	indexBackLookup := func(t *testing.T, query *plan.Query) {
		require.NotNil(t, sqlJSONQBFindNode(query, func(n *plan.Node) bool {
			return n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_INDEX
		}))
		require.NotNil(t, sqlJSONQBFindNode(query, func(n *plan.Node) bool { return n.IndexScanInfo.IsIndexScan }))
	}
	noIndexScan := func(t *testing.T, query *plan.Query) {
		require.Nil(t, sqlJSONQBFindNode(query, func(n *plan.Node) bool { return n.IndexScanInfo.IsIndexScan }))
	}

	for _, tc := range []struct {
		name  string
		sql   string
		shape func(*testing.T, *plan.Query)
		table *sqlJSONTable
		loop  []sqlJSONTable
	}{
		{
			name:  "composite primary key fully bound by constants is const",
			sql:   "select * from partsupp where ps_partkey = 1 and ps_suppkey = 2",
			shape: compositePKScan,
			table: &sqlJSONTable{TableName: "partsupp", AccessType: "const", PossibleKeys: []string{"PRIMARY"}, Key: "PRIMARY",
				AttachedCondition: "(partsupp.ps_partkey = 1), (partsupp.ps_suppkey = 2)"},
		},
		{
			name:  "composite primary key leading part only is ref",
			sql:   "select * from partsupp where ps_partkey = 1",
			shape: compositePKScan,
			table: &sqlJSONTable{TableName: "partsupp", AccessType: "ref", PossibleKeys: []string{"PRIMARY"}, Key: "PRIMARY",
				AttachedCondition: "(partsupp.ps_partkey = 1)"},
		},
		{
			name:  "range on primary key leading part is range",
			sql:   "select * from partsupp where ps_partkey > 1",
			shape: compositePKScan,
			table: &sqlJSONTable{TableName: "partsupp", AccessType: "range", PossibleKeys: []string{"PRIMARY"}, Key: "PRIMARY",
				AttachedCondition: "(partsupp.ps_partkey > 1)"},
		},
		{
			name:  "in list on primary key leading part is range",
			sql:   "select * from partsupp where ps_partkey in (1, 2)",
			shape: compositePKScan,
			table: &sqlJSONTable{TableName: "partsupp", AccessType: "range", PossibleKeys: []string{"PRIMARY"}, Key: "PRIMARY",
				AttachedCondition: "partsupp.ps_partkey in ([1, 2])"},
		},
		{
			name:  "join probing every primary key part is eq_ref",
			sql:   "select * from lineitem l join partsupp ps on l.l_partkey = ps.ps_partkey and l.l_suppkey = ps.ps_suppkey",
			shape: innerJoin,
			loop: []sqlJSONTable{
				{TableName: "l", AccessType: "ALL"},
				{TableName: "ps", AccessType: "eq_ref", PossibleKeys: []string{"PRIMARY"}, Key: "PRIMARY"},
			},
		},
		{
			name:  "join probing only the leading primary key part is ref",
			sql:   "select * from lineitem l join partsupp ps on l.l_partkey = ps.ps_partkey",
			shape: innerJoin,
			loop: []sqlJSONTable{
				{TableName: "l", AccessType: "ALL"},
				{TableName: "ps", AccessType: "ref", PossibleKeys: []string{"PRIMARY"}, Key: "PRIMARY"},
			},
		},
		{
			name:  "union all of two tables reports neither table nor nested_loop",
			sql:   "select n_name from nation union all select r_name from region",
			shape: nodeType(plan.Node_UNION_ALL),
		},
		{
			name:  "distinct union of two tables reports neither table nor nested_loop",
			sql:   "select n_name from nation union select r_name from region",
			shape: nodeType(plan.Node_UNION),
		},
		{
			name:  "unique composite index fully bound by constants is const on that index",
			sql:   "select * from dept_composite_uk where dname = 'a' and loc = 'b'",
			shape: indexBackLookup,
			table: &sqlJSONTable{TableName: "dept_composite_uk", AccessType: "const", PossibleKeys: []string{"uk_dname_loc"}, Key: "uk_dname_loc",
				AttachedCondition: "(dept_composite_uk.dname = 'a'), (dept_composite_uk.loc = 'b')"},
		},
		{
			name:  "unused unique index whose leading part is filtered stays a possible key of a full scan",
			sql:   "select * from dept_composite_uk where dname = 'a'",
			shape: noIndexScan,
			table: &sqlJSONTable{TableName: "dept_composite_uk", AccessType: "ALL", PossibleKeys: []string{"uk_dname_loc"},
				AttachedCondition: "(dept_composite_uk.dname = 'a')"},
		},
		{
			// The mock catalog leaves this unique index unnamed: it can classify
			// the access but must not be reported as a key or possible key.
			name:  "unnamed unique index is never reported as a key",
			sql:   "select * from dept where dname = 'a'",
			shape: indexBackLookup,
			table: &sqlJSONTable{TableName: "dept", AccessType: "const", AttachedCondition: "(dept.dname = 'a')"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, decoded := sqlJSONQBOptimize(t, tc.sql)
			tc.shape(t, query)
			require.Equal(t, 1, decoded.QueryBlock.SelectID)
			require.Equal(t, tc.table, decoded.QueryBlock.Table)
			require.Equal(t, tc.loop, sqlJSONQBLoopTables(decoded.QueryBlock))
			for _, node := range decoded.MatrixOne.Nodes {
				require.NotContains(t, node.TableName, catalog.IndexTableNamePrefix)
			}
		})
	}

	t.Run("planner index scan node is labeled with its owning table and index", func(t *testing.T) {
		_, decoded := sqlJSONQBOptimize(t, "select * from dept_composite_uk where dname = 'a' and loc = 'b'")
		var labels []string
		for _, node := range decoded.MatrixOne.Nodes {
			if node.Operator == IndexTableScan {
				labels = append(labels, node.TableName)
			}
		}
		require.Equal(t, []string{"dept_composite_uk.uk_dname_loc"}, labels)
	})

	t.Run("row-dependent and volatile primary-key filters report ALL while literal equality reports const", func(t *testing.T) {
		for _, sql := range []string{
			"select n_name from nation where n_nationkey = 1",
			"select n_name from nation where 1 = n_nationkey",
		} {
			_, decoded := sqlJSONQBOptimize(t, sql)
			require.NotNil(t, decoded.QueryBlock.Table, sql)
			require.Equal(t, "nation", decoded.QueryBlock.Table.TableName, sql)
			require.Equal(t, "PRIMARY", decoded.QueryBlock.Table.Key, sql)
			require.Equal(t, "const", decoded.QueryBlock.Table.AccessType, sql)
			require.Contains(t, decoded.QueryBlock.Table.PossibleKeys, "PRIMARY", sql)
			require.NotEmpty(t, decoded.MatrixOne.Steps, sql)
			require.NotEmpty(t, decoded.MatrixOne.Nodes, sql)
		}

		for _, sql := range []string{
			"select n_name from nation where n_nationkey = n_regionkey + 1",
			"select n_name from nation where n_regionkey + 1 = n_nationkey",
			"select n_name from nation where n_nationkey > n_regionkey + 1",
			"select n_name from nation where n_nationkey in (1, n_regionkey + 1)",
			"select n_name from nation where n_nationkey = cast(rand() as int)",
		} {
			_, decoded := sqlJSONQBOptimize(t, sql)
			require.NotNil(t, decoded.QueryBlock.Table, sql)
			require.Equal(t, "nation", decoded.QueryBlock.Table.TableName, sql)
			require.Empty(t, decoded.QueryBlock.Table.Key, sql)
			require.Equal(t, "ALL", decoded.QueryBlock.Table.AccessType, sql)
			require.Empty(t, decoded.QueryBlock.Table.PossibleKeys, sql)
			require.NotEmpty(t, decoded.QueryBlock.Table.AttachedCondition, sql)
			require.NotEmpty(t, decoded.MatrixOne.Steps, sql)
			require.NotEmpty(t, decoded.MatrixOne.Nodes, sql)
		}
	})
}

func TestSQLJSONQueryBlockStepAndJoinTraversal(t *testing.T) {
	all := func(name string) sqlJSONTable { return sqlJSONTable{TableName: name, AccessType: "ALL"} }
	join := func(id int32, typ plan.Node_JoinType, children ...int32) *plan.Node {
		return &plan.Node{NodeId: id, NodeType: plan.Node_JOIN, JoinType: typ, Children: children}
	}
	query := func(steps []int32, nodes ...*plan.Node) *plan.Query {
		return &plan.Query{StmtType: plan.Query_SELECT, Steps: steps, Nodes: nodes}
	}
	sourceStepPlan := func(producer *plan.Node) *plan.Query {
		// Step 0 materializes producer; step 1 reads it back through a SINK_SCAN.
		return query([]int32{0, 1},
			&plan.Node{NodeId: 0, NodeType: plan.Node_SINK, Children: []int32{2}},
			&plan.Node{NodeId: 1, NodeType: plan.Node_PROJECT, Children: []int32{4}},
			producer,
			sqlJSONQBScan(3, "a"),
			&plan.Node{NodeId: 4, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
			sqlJSONQBScan(5, "b"),
		)
	}
	external := &plan.Node{NodeId: 1, NodeType: plan.Node_EXTERNAL_SCAN, TableDef: &plan.TableDef{Name: "ext", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}}}
	material := &plan.Node{NodeId: 2, NodeType: plan.Node_MATERIAL_SCAN, TableDef: &plan.TableDef{Name: "mat", Cols: []*plan.ColDef{sqlJSONTestColumn("id")}}}

	for _, tc := range []struct {
		name  string
		query *plan.Query
		table *sqlJSONTable
		loop  []sqlJSONTable
	}{
		{
			name:  "plan without steps has an empty query block",
			query: query(nil, sqlJSONQBScan(0, "a")),
		},
		{
			name: "final step is listed first and unconsumed earlier steps follow",
			query: query([]int32{0, 1},
				sqlJSONQBScan(0, "a"),
				join(1, plan.Node_INNER, 2, 3),
				sqlJSONQBScan(2, "b"),
				sqlJSONQBScan(3, "c"),
			),
			loop: []sqlJSONTable{all("b"), all("c"), all("a")},
		},
		{
			name: "negative and out-of-range sink sources contribute no table",
			query: query([]int32{0},
				join(0, plan.Node_INNER, 1, 2),
				&plan.Node{NodeId: 1, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{-1, 7}},
				sqlJSONQBScan(2, "b"),
			),
			table: &sqlJSONTable{TableName: "b", AccessType: "ALL"},
		},
		{
			name:  "user join inside a consumed source step yields one nested_loop without repeating the step",
			query: sourceStepPlan(join(2, plan.Node_INNER, 3, 5)),
			loop:  []sqlJSONTable{all("a"), all("b")},
		},
		{
			name:  "union inside a consumed source step is not a nested_loop",
			query: sourceStepPlan(&plan.Node{NodeId: 2, NodeType: plan.Node_UNION_ALL, Children: []int32{3, 5}}),
		},
		{
			// Synthetic: the planner emits binary joins; a wider user join must
			// still list every input.
			name: "user join with three inputs lists every input",
			query: query([]int32{0},
				join(0, plan.Node_INNER, 1, 2, 3),
				sqlJSONQBScan(1, "a"), sqlJSONQBScan(2, "b"), sqlJSONQBScan(3, "c"),
			),
			loop: []sqlJSONTable{all("a"), all("b"), all("c")},
		},
		{
			// Synthetic control for the row above: Node_INDEX is never a user join.
			name: "index join with three inputs is not a user join",
			query: query([]int32{0},
				join(0, plan.Node_INDEX, 1, 2, 3),
				sqlJSONQBScan(1, "a"), sqlJSONQBScan(2, "b"), sqlJSONQBScan(3, "c"),
			),
		},
		{
			name:  "scan shared by both join inputs is collected once",
			query: query([]int32{0}, join(0, plan.Node_INNER, 1, 1), sqlJSONQBScan(1, "a")),
			table: &sqlJSONTable{TableName: "a", AccessType: "ALL"},
		},
		{
			name:  "external and material scans are user tables",
			query: query([]int32{0}, join(0, plan.Node_INNER, 1, 2), external, material),
			loop:  []sqlJSONTable{all("ext"), all("mat")},
		},
		{
			name: "scan without any table name is not reported",
			query: query([]int32{0},
				join(0, plan.Node_INNER, 1, 2),
				&plan.Node{NodeId: 1, NodeType: plan.Node_TABLE_SCAN},
				sqlJSONQBScan(2, "b"),
			),
			table: &sqlJSONTable{TableName: "b", AccessType: "ALL"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoded := sqlJSONQBDecode(t, tc.query)
			require.Equal(t, tc.table, decoded.QueryBlock.Table)
			require.Equal(t, tc.loop, sqlJSONQBLoopTables(decoded.QueryBlock))
		})
	}

	t.Run("filter serialization failure aborts the query block", func(t *testing.T) {
		// BuildSQLJSONPlan serializes every reachable filter before the query
		// block, so this failure is only observable by driving the step directly.
		bad := sqlJSONQBScan(0, "a")
		bad.FilterList = []*plan.Expr{{}}
		b := sqlJSONQBBuilder(context.Background(), query([]int32{0}, bad))
		qb := &sqlJSONQueryBlock{SelectID: 1}
		err := b.populateQueryBlock(qb)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
		require.Contains(t, err.Error(), "failed to serialize plan expression")
		require.Nil(t, qb.Table)

		require.NoError(t, b.populateQueryBlock(nil), "a missing destination is a no-op")
		tbl, err := b.buildQueryBlockTable(nil)
		require.NoError(t, err)
		require.Nil(t, tbl)
	})
}

func TestSQLJSONQueryBlockJoinKeyConstraints(t *testing.T) {
	leftScan := &plan.Node{
		NodeId:      1,
		NodeType:    plan.Node_TABLE_SCAN,
		ObjRef:      &plan.ObjectRef{SchemaName: "appdb", ObjName: "l", Obj: 201},
		TableDef:    &plan.TableDef{DbName: "appdb", Name: "l", Cols: []*plan.ColDef{sqlJSONTestColumn("id"), sqlJSONTestColumn("x")}},
		BindingTags: []int32{10},
	}
	rightBase := func() *plan.Node {
		return &plan.Node{
			NodeId:   2,
			NodeType: plan.Node_TABLE_SCAN,
			ObjRef:   &plan.ObjectRef{SchemaName: "appdb", ObjName: "r", Obj: 202},
			TableDef: &plan.TableDef{
				DbName: "appdb",
				Name:   "r",
				Cols:   []*plan.ColDef{sqlJSONTestColumn("id"), sqlJSONTestColumn("a"), sqlJSONTestColumn("b")},
				Pkey:   &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				Indexes: []*plan.IndexDef{{
					IndexName: "uq_a", TableExist: true, Unique: true, Parts: []string{"a"}, IndexTableName: sqlJSONQBUniqueIdxTable,
				}},
			},
			BindingTags: []int32{20},
		}
	}
	rightIndex := func(unique bool) *plan.Node {
		return &plan.Node{
			NodeId:       4,
			NodeType:     plan.Node_TABLE_SCAN,
			ObjRef:       &plan.ObjectRef{SchemaName: "appdb", ObjName: sqlJSONQBUniqueIdxTable},
			ParentObjRef: &plan.ObjectRef{SchemaName: "appdb", ObjName: "r", Obj: 202},
			TableDef:     sqlJSONQBIndexTableDef(sqlJSONQBUniqueIdxTable),
			BindingTags:  []int32{21},
			IndexScanInfo: plan.IndexScanInfo{
				IsIndexScan: true, IndexName: "uq_a", BelongToTable: "r", Parts: []string{"a"},
				IsUnique: unique, IndexTableName: sqlJSONQBUniqueIdxTable,
			},
		}
	}
	// rightIndexed returns a Node_INDEX back-lookup (node 3) over the base scan
	// and its index scan; projection optionally re-exports index scan slots.
	rightIndexed := func(unique bool, projection ...*plan.Expr) []*plan.Node {
		return []*plan.Node{
			{NodeId: 3, NodeType: plan.Node_JOIN, JoinType: plan.Node_INDEX, Children: []int32{2, 4}, ProjectList: projection},
			rightBase(),
			rightIndex(unique),
		}
	}
	plain := func() []*plan.Node { return []*plan.Node{rightBase()} }
	q := func(right []*plan.Node, onList ...*plan.Expr) *plan.Query {
		nodes := []*plan.Node{
			{NodeId: 0, NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Children: []int32{1, right[0].NodeId}, OnList: onList},
			leftScan,
		}
		return &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: append(nodes, right...)}
	}
	eq := func(t *testing.T, a, b *plan.Expr) *plan.Expr { return sqlJSONQBFunc(t, "=", a, b) }
	lx := sqlJSONQBCol(10, 1, "l.x")

	pkEqRef := sqlJSONTable{TableName: "r", AccessType: "eq_ref", PossibleKeys: []string{"PRIMARY"}, Key: "PRIMARY"}
	fullScan := sqlJSONTable{TableName: "r", AccessType: "ALL"}
	uniqueEqRef := sqlJSONTable{TableName: "r", AccessType: "eq_ref", PossibleKeys: []string{"uq_a"}, Key: "uq_a"}

	for _, tc := range []struct {
		name  string
		right func() []*plan.Node
		on    func(t *testing.T) []*plan.Expr
		want  sqlJSONTable
	}{
		{
			name:  "remapped left-right operands trace the right primary key",
			right: plain,
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, sqlJSONQBCol(0, 1, "l.x"), sqlJSONQBCol(1, 0, "r.id"))}
			},
			want: pkEqRef,
		},
		{
			name:  "remapped right-left operands trace the right primary key",
			right: plain,
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, sqlJSONQBCol(1, 0, "r.id"), sqlJSONQBCol(0, 1, "l.x"))}
			},
			want: pkEqRef,
		},
		{
			name:  "binding-tag operands with the right table second",
			right: plain,
			on:    func(t *testing.T) []*plan.Expr { return []*plan.Expr{eq(t, lx, sqlJSONQBCol(20, 0, "r.id"))} },
			want:  pkEqRef,
		},
		{
			name:  "binding-tag operands with the right table first",
			right: plain,
			on:    func(t *testing.T) []*plan.Expr { return []*plan.Expr{eq(t, sqlJSONQBCol(20, 0, "r.id"), lx)} },
			want:  pkEqRef,
		},
		{
			name:  "equality nested under and still binds the key",
			right: plain,
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{sqlJSONQBFunc(t, "and",
					eq(t, lx, sqlJSONQBCol(20, 0, "r.id")),
					sqlJSONQBFunc(t, ">", sqlJSONQBCol(20, 1, "r.a"), sqlJSONTestInt32(0)))}
			},
			want: pkEqRef,
		},
		{
			name:  "inequality join does not bind the key",
			right: plain,
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{sqlJSONQBFunc(t, ">", lx, sqlJSONQBCol(20, 0, "r.id"))}
			},
			want: fullScan,
		},
		{
			name:  "equality with a constant operand is not a join key",
			right: plain,
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, sqlJSONQBCol(20, 0, "r.id"), sqlJSONTestInt32(1))}
			},
			want: fullScan,
		},
		{
			name:  "equality between two right-side columns is not a join key",
			right: plain,
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, sqlJSONQBCol(20, 0, "r.id"), sqlJSONQBCol(20, 1, "r.a"))}
			},
			want: fullScan,
		},
		{
			name: "remapped operand whose right slot is not a column is ignored",
			right: func() []*plan.Node {
				return []*plan.Node{{NodeId: 3, NodeType: plan.Node_PROJECT, Children: []int32{2}, ProjectList: []*plan.Expr{sqlJSONTestInt32(5)}}, rightBase()}
			},
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, sqlJSONQBCol(0, 1, "l.x"), sqlJSONQBCol(1, 0, ""))}
			},
			want: fullScan,
		},
		{
			name:  "binding-tag join on the unique index key column is eq_ref",
			right: func() []*plan.Node { return rightIndexed(true) },
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, lx, sqlJSONQBCol(21, 0, catalog.IndexTableIndexColName))}
			},
			want: uniqueEqRef,
		},
		{
			name:  "binding-tag join on a non-unique index key column is ref",
			right: func() []*plan.Node { return rightIndexed(false) },
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, lx, sqlJSONQBCol(21, 0, catalog.IndexTableIndexColName))}
			},
			want: sqlJSONTable{TableName: "r", AccessType: "ref", PossibleKeys: []string{"uq_a"}, Key: "uq_a"},
		},
		{
			name:  "remapped join traced through the back-lookup projection to the index key is eq_ref",
			right: func() []*plan.Node { return rightIndexed(true, sqlJSONQBCol(1, 0, catalog.IndexTableIndexColName)) },
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, sqlJSONQBCol(0, 1, "l.x"), sqlJSONQBCol(1, 0, ""))}
			},
			want: uniqueEqRef,
		},
		{
			name:  "join on the index primary-key column only scans the index",
			right: func() []*plan.Node { return rightIndexed(true) },
			on: func(t *testing.T) []*plan.Expr {
				return []*plan.Expr{eq(t, lx, sqlJSONQBCol(21, 1, catalog.IndexTablePrimaryColName))}
			},
			want: sqlJSONTable{TableName: "r", AccessType: "index", Key: "uq_a"},
		},
		{
			name:  "join on the base column of the chosen unique index is eq_ref",
			right: func() []*plan.Node { return rightIndexed(true) },
			on:    func(t *testing.T) []*plan.Expr { return []*plan.Expr{eq(t, lx, sqlJSONQBCol(20, 1, "r.a"))} },
			want:  uniqueEqRef,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoded := sqlJSONQBDecode(t, q(tc.right(), tc.on(t)...))
			require.Nil(t, decoded.QueryBlock.Table)
			require.Equal(t, []sqlJSONTable{{TableName: "l", AccessType: "ALL"}, tc.want}, sqlJSONQBLoopTables(decoded.QueryBlock))
		})
	}

	t.Run("malformed join predicates leave the right access unbound", func(t *testing.T) {
		// Synthetic shapes the planner does not emit; they must be ignored
		// rather than bind a key.
		b := sqlJSONQBBuilder(context.Background(), q(plain()))
		c := &sqlJSONQueryBlockCollector{builder: b, visited: map[int32]bool{}, consumedSteps: map[int32]bool{}}
		right := rightBase()
		for _, tc := range []struct {
			name string
			on   []*plan.Expr
		}{
			{"no predicates", nil},
			{"nil predicate", []*plan.Expr{nil}},
			{"column predicate", []*plan.Expr{lx}},
			{"function without a definition", []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{}}}}},
			{"three-argument equality", []*plan.Expr{sqlJSONQBFunc(t, "=", lx, sqlJSONQBCol(20, 0, "r.id"), sqlJSONTestInt32(1))}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				acc := &sqlJSONTableAccess{baseScan: right}
				c.recordJoinKeyConstraints(tc.on, leftScan, right, []*sqlJSONTableAccess{{baseScan: leftScan}}, []*sqlJSONTableAccess{acc})
				require.Equal(t, &sqlJSONTableAccess{baseScan: right}, acc)
			})
		}
		t.Run("control: a well-formed equality binds the key", func(t *testing.T) {
			acc := &sqlJSONTableAccess{baseScan: right}
			c.recordJoinKeyConstraints([]*plan.Expr{eq(t, lx, sqlJSONQBCol(20, 0, "r.id"))}, leftScan, right,
				[]*sqlJSONTableAccess{{baseScan: leftScan}}, []*sqlJSONTableAccess{acc})
			require.Equal(t, &sqlJSONTableAccess{baseScan: right, drivenByJoin: true, joinKeyCols: map[string]struct{}{"id": {}}}, acc)
		})
		t.Run("no right access", func(t *testing.T) {
			left := &sqlJSONTableAccess{baseScan: leftScan}
			c.recordJoinKeyConstraints([]*plan.Expr{eq(t, lx, sqlJSONQBCol(20, 0, "r.id"))}, leftScan, right,
				[]*sqlJSONTableAccess{left}, nil)
			require.Equal(t, &sqlJSONTableAccess{baseScan: leftScan}, left)
		})
	})

	require.False(t, nodeHasTag(nil, 10))
	require.True(t, nodeHasTag(leftScan, 10))
	require.False(t, nodeHasTag(leftScan, 20))
}

func TestSQLJSONResolveJoinOutputCol(t *testing.T) {
	col := func(rel, pos int32) *plan.Expr { return sqlJSONQBCol(rel, pos, "") }
	nodes := []*plan.Node{
		{NodeId: 0, NodeType: plan.Node_TABLE_SCAN},
		{NodeId: 1, NodeType: plan.Node_TABLE_SCAN, ProjectList: []*plan.Expr{col(5, 2)}},
		{NodeId: 2, NodeType: plan.Node_PROJECT, Children: []int32{0}},
		{NodeId: 3, NodeType: plan.Node_FILTER, Children: []int32{0, 1}},
		{NodeId: 4, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0}},
		{NodeId: 5, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{7}},
		{NodeId: 6, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{0, 0}},
		{NodeId: 7, NodeType: plan.Node_JOIN, Children: []int32{0, 1}, ProjectList: []*plan.Expr{col(1, 0), col(2, 0), sqlJSONTestInt32(1)}},
		{NodeId: 8, NodeType: plan.Node_PROJECT, Children: []int32{1}, ProjectList: []*plan.Expr{col(0, 0), col(1, 0)}},
		{NodeId: 9, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{1}, ProjectList: []*plan.Expr{col(0, 0)}},
		{NodeId: 10, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{9}, ProjectList: []*plan.Expr{col(0, 0)}},
		{NodeId: 11, NodeType: plan.Node_AGG, Children: []int32{0}, ProjectList: []*plan.Expr{col(0, 0)}},
		{NodeId: 12, NodeType: plan.Node_JOIN, Children: []int32{0, 1}},
		{NodeId: 13, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{2}},
		{NodeId: 14, NodeType: plan.Node_SORT, Children: []int32{2}},
		{NodeId: 15, NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{2}, ProjectList: []*plan.Expr{col(0, 0)}},
		{NodeId: 16, NodeType: plan.Node_PROJECT, Children: []int32{16}},
		{NodeId: 17, NodeType: plan.Node_MATERIAL_SCAN},
	}
	// Step 2 points at a node index that does not exist.
	query := &plan.Query{Steps: []int32{0, 1, 99}, Nodes: nodes}
	c := &sqlJSONQueryBlockCollector{builder: sqlJSONQBBuilder(context.Background(), query)}

	type leaf struct{ scan, colPos int32 }
	for _, tc := range []struct {
		name    string
		node    *plan.Node
		slot    int32
		visited map[int32]bool
		want    *leaf
	}{
		{name: "nil node", node: nil},
		{name: "negative slot", node: nodes[0], slot: -1},
		{name: "already visited node", node: nodes[0], visited: map[int32]bool{0: true}},
		{name: "scan without projection exposes its own slot", node: nodes[0], slot: 3, want: &leaf{0, 3}},
		{name: "material scan without projection exposes its own slot", node: nodes[17], slot: 2, want: &leaf{17, 2}},
		{name: "project without projection passes the slot through", node: nodes[2], slot: 4, want: &leaf{0, 4}},
		{name: "sort passes through a nested project", node: nodes[14], slot: 1, want: &leaf{0, 1}},
		{name: "passthrough requires exactly one child", node: nodes[3]},
		{name: "self-referencing passthrough stops at the cycle", node: nodes[16]},
		{name: "sink scan without projection follows its source step", node: nodes[4], slot: 2, want: &leaf{0, 2}},
		{name: "sink scan with an out-of-range source step", node: nodes[5]},
		{name: "sink scan with several source steps", node: nodes[6]},
		{name: "sink scan whose source step has no root", node: nodes[13]},
		{name: "join without projection is opaque", node: nodes[12]},
		{name: "scan projection returns its column reference", node: nodes[1], want: &leaf{1, 2}},
		{name: "slot beyond the projection", node: nodes[1], slot: 1},
		{name: "non-column projection slot", node: nodes[7], slot: 2},
		{name: "join projection follows the referenced child", node: nodes[7], want: &leaf{1, 2}},
		{name: "join projection with a child position out of range", node: nodes[7], slot: 1},
		{name: "single-child projection follows relation 0", node: nodes[8], want: &leaf{1, 2}},
		{name: "single-child projection rejects relation 1", node: nodes[8], slot: 1},
		{name: "sink scan projection follows its source step", node: nodes[9], want: &leaf{1, 2}},
		{name: "sink scan projection with an out-of-range source step", node: nodes[10]},
		{name: "sink scan projection whose source step has no root", node: nodes[15]},
		{name: "aggregate projection is opaque", node: nodes[11]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			visited := tc.visited
			if visited == nil {
				visited = make(map[int32]bool)
			}
			scan, ref := c.resolveJoinOutputCol(tc.node, tc.slot, visited)
			if tc.want == nil {
				require.Nil(t, scan)
				require.Nil(t, ref)
				return
			}
			require.NotNil(t, scan)
			require.Equal(t, tc.want.scan, scan.NodeId)
			require.Equal(t, tc.want.colPos, ref.ColPos)
		})
	}
}

func TestSQLJSONMergeIndexBackLookup(t *testing.T) {
	base := func() *plan.Node {
		return &plan.Node{
			NodeType: plan.Node_TABLE_SCAN,
			ObjRef:   &plan.ObjectRef{ObjName: "t", Obj: 101},
			TableDef: &plan.TableDef{Name: "t", Indexes: []*plan.IndexDef{{IndexName: "uq", IndexTableName: "idx_t_uq"}}},
		}
	}
	index := func(id int32, parent int64, name, table string) *plan.Node {
		return &plan.Node{
			NodeId:        id,
			NodeType:      plan.Node_TABLE_SCAN,
			ParentObjRef:  &plan.ObjectRef{ObjName: "t", Obj: parent},
			IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true, IndexName: name, IndexTableName: table},
		}
	}
	b1, b2 := base(), base()
	b1.NodeId, b2.NodeId = 1, 2
	idx := index(3, 101, "uq", "idx_t_uq")
	existing := index(4, 101, "uq", "idx_t_uq")
	foreign := index(5, 202, "other", "idx_o")

	// pair holds (base scan id, index scan id), -1 for an absent side.
	type pair [2]int32
	id := func(node *plan.Node) int32 {
		if node == nil {
			return -1
		}
		return node.NodeId
	}
	flatten := func(accesses []*sqlJSONTableAccess) []pair {
		out := make([]pair, len(accesses))
		for i, acc := range accesses {
			out[i] = pair{id(acc.baseScan), id(acc.indexScan)}
		}
		return out
	}
	for _, tc := range []struct {
		name        string
		left, right func() []*sqlJSONTableAccess
		want        []pair
	}{
		{
			name:  "index scan on the right folds into the base scan",
			left:  func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b1}} },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{indexScan: idx}} },
			want:  []pair{{1, 3}},
		},
		{
			name:  "index scan on the left folds into the base scan",
			left:  func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{indexScan: idx}} },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b1}} },
			want:  []pair{{1, 3}},
		},
		{
			name:  "two base scans are kept side by side",
			left:  func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b1}} },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b2}} },
			want:  []pair{{1, -1}, {2, -1}},
		},
		{
			name:  "an already merged access is not an index-only side",
			left:  func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b1}} },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b2, indexScan: idx}} },
			want:  []pair{{1, -1}, {2, 3}},
		},
		{
			name: "base scan that already has an index keeps it and the next free base takes the new one",
			left: func() []*sqlJSONTableAccess {
				return []*sqlJSONTableAccess{{baseScan: b1, indexScan: existing}, {baseScan: b2}}
			},
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{indexScan: idx}} },
			want:  []pair{{1, 4}, {2, 3}},
		},
		{
			name:  "base scan that already has an index is not overwritten",
			left:  func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b1, indexScan: existing}} },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{indexScan: idx}} },
			want:  []pair{{1, 4}},
		},
		{
			name:  "unmatched index scans are kept after the merged bases",
			left:  func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b1}} },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{indexScan: idx}, {indexScan: foreign}} },
			want:  []pair{{1, 3}, {-1, 5}},
		},
		{
			name:  "no index scan belongs to the base",
			left:  func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{baseScan: b1}} },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{indexScan: foreign}} },
			want:  []pair{{1, -1}, {-1, 5}},
		},
		{
			name:  "empty side",
			left:  func() []*sqlJSONTableAccess { return nil },
			right: func() []*sqlJSONTableAccess { return []*sqlJSONTableAccess{{indexScan: idx}} },
			want:  []pair{{-1, 3}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, flatten(mergeIndexBackLookup(tc.left(), tc.right())))
		})
	}
}

func TestSQLJSONIndexScanBelongsToBaseScan(t *testing.T) {
	idx := func(parent *plan.ObjectRef, info plan.IndexScanInfo) *plan.Node {
		info.IsIndexScan = true
		return &plan.Node{ParentObjRef: parent, IndexScanInfo: info}
	}
	base := func(ref *plan.ObjectRef, indexes ...*plan.IndexDef) *plan.Node {
		return &plan.Node{ObjRef: ref, TableDef: &plan.TableDef{Name: "t", Indexes: indexes}}
	}
	byID := &plan.ObjectRef{ObjName: "t", Obj: 101}
	for _, tc := range []struct {
		name      string
		base, idx *plan.Node
		want      bool
	}{
		{"nil base", nil, idx(byID, plan.IndexScanInfo{}), false},
		{"nil index", base(byID), nil, false},
		{"index-side node is not an index scan", base(byID), &plan.Node{ParentObjRef: byID}, false},
		{"same table id and no index metadata", base(byID), idx(byID, plan.IndexScanInfo{}), true},
		{"different table id", base(byID), idx(&plan.ObjectRef{ObjName: "t", Obj: 202}, plan.IndexScanInfo{}), false},
		{"name fallback through BelongToTable is case-insensitive",
			base(&plan.ObjectRef{ObjName: "T"}), idx(byID, plan.IndexScanInfo{BelongToTable: "t"}), true},
		{"name fallback through the parent object name",
			base(&plan.ObjectRef{ObjName: "t"}), idx(&plan.ObjectRef{ObjName: "t"}, plan.IndexScanInfo{}), true},
		{"name fallback without a parent reference", base(nil), idx(nil, plan.IndexScanInfo{BelongToTable: "t"}), true},
		{"name fallback with a different table", base(nil), idx(nil, plan.IndexScanInfo{BelongToTable: "u"}), false},
		{"name fallback without an owning table name", base(nil), idx(nil, plan.IndexScanInfo{}), false},
		{"base without any name", &plan.Node{}, idx(nil, plan.IndexScanInfo{BelongToTable: "t"}), false},
		{"matched by index table name",
			base(byID, nil, &plan.IndexDef{IndexName: "k", IndexTableName: "IDX_T"}),
			idx(byID, plan.IndexScanInfo{IndexTableName: "idx_t"}), true},
		{"matched by index name",
			base(byID, &plan.IndexDef{IndexName: "K", IndexTableName: "idx_t"}),
			idx(byID, plan.IndexScanInfo{IndexName: "k"}), true},
		{"index metadata without a matching index",
			base(byID, &plan.IndexDef{IndexName: "k", IndexTableName: "idx_t"}),
			idx(byID, plan.IndexScanInfo{IndexName: "other", IndexTableName: "idx_other"}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, indexScanBelongsToBaseScan(tc.base, tc.idx))
		})
	}

	for _, tc := range []struct {
		name string
		node *plan.Node
		want bool
	}{
		{"nil node", nil, false},
		{"index scan", &plan.Node{ObjRef: &plan.ObjectRef{ObjName: sqlJSONQBUniqueIdxTable}, IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true}}, false},
		{"hidden index object", &plan.Node{ObjRef: &plan.ObjectRef{ObjName: sqlJSONQBUniqueIdxTable}}, true},
		{"hidden index table definition", &plan.Node{TableDef: &plan.TableDef{Name: sqlJSONQBUniqueIdxTable}}, true},
		{"user table", &plan.Node{ObjRef: &plan.ObjectRef{ObjName: "t"}, TableDef: &plan.TableDef{Name: "t"}}, false},
	} {
		t.Run("hidden scan/"+tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isInternalHiddenIndexScan(tc.node))
		})
	}
}

func TestSQLJSONQueryBlockTableNames(t *testing.T) {
	cols := []*plan.ColDef{sqlJSONTestColumn("id")}
	aliased := func(node *plan.Node, alias string) *plan.Node {
		node.ProjectList = []*plan.Expr{sqlJSONQBCol(0, 0, alias+".id")}
		return node
	}
	index := func(info plan.IndexScanInfo, parent *plan.ObjectRef) *plan.Node {
		info.IsIndexScan = true
		return &plan.Node{TableDef: &plan.TableDef{Name: "idx_tbl", Cols: cols}, IndexScanInfo: info, ParentObjRef: parent}
	}
	for _, tc := range []struct {
		name   string
		access *sqlJSONTableAccess
		want   string
	}{
		{"nil access", nil, ""},
		{"empty access", &sqlJSONTableAccess{}, ""},
		{"base scan alias", &sqlJSONTableAccess{baseScan: aliased(&plan.Node{ObjRef: &plan.ObjectRef{ObjName: "t"}, TableDef: &plan.TableDef{Name: "t", Cols: cols}}, "x")}, "x"},
		{"base scan object name", &sqlJSONTableAccess{baseScan: &plan.Node{ObjRef: &plan.ObjectRef{SchemaName: "db", ObjName: "t"}, TableDef: &plan.TableDef{Name: "def"}}}, "t"},
		{"base scan table definition name", &sqlJSONTableAccess{baseScan: &plan.Node{ObjRef: &plan.ObjectRef{SchemaName: "db"}, TableDef: &plan.TableDef{Name: "def"}}}, "def"},
		{"base scan without names", &sqlJSONTableAccess{baseScan: &plan.Node{}}, ""},
		{"base scan wins over its index scan", &sqlJSONTableAccess{baseScan: &plan.Node{TableDef: &plan.TableDef{Name: "def"}}, indexScan: index(plan.IndexScanInfo{BelongToTable: "t"}, nil)}, "def"},
		{"index-only alias", &sqlJSONTableAccess{indexScan: aliased(index(plan.IndexScanInfo{BelongToTable: "t"}, nil), "x")}, "x"},
		{"index-only owning table", &sqlJSONTableAccess{indexScan: index(plan.IndexScanInfo{BelongToTable: "t"}, &plan.ObjectRef{ObjName: "p"})}, "t"},
		{"index-only parent object", &sqlJSONTableAccess{indexScan: index(plan.IndexScanInfo{}, &plan.ObjectRef{ObjName: "p"})}, "p"},
		{"index-only without owner", &sqlJSONTableAccess{indexScan: index(plan.IndexScanInfo{}, &plan.ObjectRef{})}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sqlJSONQueryBlockTableName(tc.access))
		})
	}

	for _, tc := range []struct {
		name string
		node *plan.Node
		want string
	}{
		{"nil node", nil, ""},
		{"index scan owning table", index(plan.IndexScanInfo{BelongToTable: "t"}, &plan.ObjectRef{ObjName: "p"}), "t"},
		{"index scan parent object", index(plan.IndexScanInfo{}, &plan.ObjectRef{ObjName: "p"}), "p"},
		{"index scan without owner falls back to its own definition", index(plan.IndexScanInfo{}, nil), "idx_tbl"},
		{"object name", &plan.Node{ObjRef: &plan.ObjectRef{ObjName: "t"}, TableDef: &plan.TableDef{Name: "def"}}, "t"},
		{"table definition name", &plan.Node{TableDef: &plan.TableDef{Name: "def"}}, "def"},
		{"no names", &plan.Node{ObjRef: &plan.ObjectRef{}, TableDef: &plan.TableDef{}}, ""},
	} {
		t.Run("unqualified/"+tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sqlJSONUnqualifiedTableName(tc.node))
		})
	}
}

func TestSQLJSONIndexScanNodeNaming(t *testing.T) {
	t.Run("index scan operator and graph table name", func(t *testing.T) {
		indexScan := func(id int32, info plan.IndexScanInfo) *plan.Node {
			info.IsIndexScan = true
			return &plan.Node{NodeId: id, NodeType: plan.Node_TABLE_SCAN, TableDef: sqlJSONQBIndexTableDef("idx_def"), IndexScanInfo: info}
		}
		decoded := sqlJSONQBDecode(t, &plan.Query{StmtType: plan.Query_SELECT, Steps: []int32{0}, Nodes: []*plan.Node{
			{NodeId: 0, NodeType: plan.Node_UNION_ALL, Children: []int32{1, 2, 3}},
			indexScan(1, plan.IndexScanInfo{BelongToTable: "t", IndexName: "k"}),
			indexScan(2, plan.IndexScanInfo{BelongToTable: "t"}),
			{NodeId: 3, NodeType: plan.Node_TABLE_SCAN, TableDef: &plan.TableDef{DbName: "appdb", Name: "t"}},
		}})
		got := map[string][2]string{}
		for _, node := range decoded.MatrixOne.Nodes {
			got[node.ID] = [2]string{node.Operator, node.TableName}
		}
		require.Equal(t, [2]string{IndexTableScan, "t.k"}, got["1"])
		require.Equal(t, [2]string{IndexTableScan, "t"}, got["2"], "an unnamed index reports its owning table")
		require.Equal(t, [2]string{"Table Scan", "appdb.t"}, got["3"], "a regular scan is not an index scan")
	})

	t.Run("index scan physical names are not aliases", func(t *testing.T) {
		const indexTable = "__mo_index_secondary_0193c536-0002-7000-8000-000000000002"
		node := func(parent *plan.ObjectRef, belong string, isIndex bool, names ...string) *plan.Node {
			projection := make([]*plan.Expr, len(names))
			for i, name := range names {
				projection[i] = sqlJSONQBCol(0, int32(i%2), name)
			}
			return &plan.Node{
				TableDef:      &plan.TableDef{DbName: "idb", Name: "idx_def", Cols: sqlJSONQBIndexTableDef("idx_def").Cols},
				ParentObjRef:  parent,
				ProjectList:   projection,
				IndexScanInfo: plan.IndexScanInfo{IsIndexScan: isIndex, BelongToTable: belong, IndexTableName: indexTable},
			}
		}
		dbParent := &plan.ObjectRef{DbName: "pdb", ObjName: "t"}
		schemaParent := &plan.ObjectRef{SchemaName: "ps", DbName: "pdb", ObjName: "t"}
		for _, tc := range []struct {
			name string
			node *plan.Node
			want string
		}{
			{"parent object qualified by its db name", node(dbParent, "", true, "pdb.t.c"), ""},
			{"parent schema name takes precedence over its db name", node(schemaParent, "", true, "ps.t.c"), ""},
			{"db-qualified parent is an alias once the schema name differs", node(schemaParent, "", true, "pdb.t.c"), "pdb.t"},
			{"owning table without a parent reference", node(nil, "bt", true, "bt.c"), ""},
			{"index table name qualified by the index definition db", node(nil, "", true, "idb."+indexTable+".c"), ""},
			{"hidden index table name", node(nil, "", true, catalog.IndexTableNamePrefix+"other.c"), ""},
			{"real alias on an index scan", node(dbParent, "t", true, "a.c", "t.c"), "a"},
			{"conflicting aliases on an index scan", node(dbParent, "t", true, "a.c", "b.c"), ""},
			{"control: owner names only count for index scans", node(dbParent, "t", false, "t.c"), "t"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				require.Equal(t, tc.want, sqlJSONBoundTableAlias(tc.node))
			})
		}
	})
}

func TestSQLJSONClassifyIndexScanAccessType(t *testing.T) {
	key := sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName)
	lit := sqlJSONTestString("v")
	idx := func(unique bool, parts []string) *plan.Node {
		return &plan.Node{
			NodeType:      plan.Node_TABLE_SCAN,
			TableDef:      sqlJSONQBIndexTableDef("idx"),
			IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true, IndexName: "k", IsUnique: unique, Parts: parts},
		}
	}
	withFilter := func(node *plan.Node, exprs ...*plan.Expr) *plan.Node {
		node.FilterList = exprs
		return node
	}
	withBlockFilter := func(node *plan.Node, exprs ...*plan.Expr) *plan.Node {
		node.BlockFilterList = exprs
		return node
	}
	cols := func(names ...string) map[string]struct{} {
		out := make(map[string]struct{}, len(names))
		for _, name := range names {
			out[name] = struct{}{}
		}
		return out
	}
	single, composite := []string{"a"}, []string{"a", "b"}
	eq, rng := predEq, predRange

	for _, tc := range []struct {
		name   string
		access *sqlJSONTableAccess
		preds  map[string]sqlJSONPredicateKind
		want   string
	}{
		{"unique full-key equality on the index is const",
			&sqlJSONTableAccess{indexScan: withFilter(idx(true, single), sqlJSONQBFunc(t, "=", key, lit))}, nil, "const"},
		{"unique full-key equality driven by a join is eq_ref",
			&sqlJSONTableAccess{indexScan: withFilter(idx(true, single), sqlJSONQBFunc(t, "=", key, lit)), drivenByJoin: true}, nil, "eq_ref"},
		{"non-unique equality on the index is ref",
			&sqlJSONTableAccess{indexScan: withFilter(idx(false, single), sqlJSONQBFunc(t, "=", key, lit))}, nil, "ref"},
		{"unique prefix equality over the leading part only is ref",
			&sqlJSONTableAccess{indexScan: withFilter(idx(true, composite), sqlJSONQBFunc(t, "prefix_eq", key, sqlJSONQBFunc(t, "serial", lit)))}, nil, "ref"},
		{"unique prefix equality covering every part is const",
			&sqlJSONTableAccess{indexScan: withFilter(idx(true, composite), sqlJSONQBFunc(t, "prefix_eq", key, sqlJSONQBFunc(t, "serial", lit, lit)))}, nil, "const"},
		{"range on the index key is range",
			&sqlJSONTableAccess{indexScan: withFilter(idx(true, single), sqlJSONQBFunc(t, ">", key, lit))}, nil, "range"},
		{"block filter equality on the index key is const",
			&sqlJSONTableAccess{indexScan: withBlockFilter(idx(true, single), sqlJSONQBFunc(t, "=", key, lit))}, nil, "const"},
		{"base predicates binding every unique part are const",
			&sqlJSONTableAccess{indexScan: idx(true, composite)}, map[string]sqlJSONPredicateKind{"a": eq, "b": eq}, "const"},
		{"base predicates binding every unique part driven by a join are eq_ref",
			&sqlJSONTableAccess{indexScan: idx(true, composite), drivenByJoin: true}, map[string]sqlJSONPredicateKind{"a": eq, "b": eq}, "eq_ref"},
		{"base predicate on the unique leading part only is ref",
			&sqlJSONTableAccess{indexScan: idx(true, composite)}, map[string]sqlJSONPredicateKind{"a": eq, "b": rng}, "ref"},
		{"base predicate on a non-unique leading part is ref",
			&sqlJSONTableAccess{indexScan: idx(false, composite)}, map[string]sqlJSONPredicateKind{"a": eq, "b": eq}, "ref"},
		{"base range on the leading part is range",
			&sqlJSONTableAccess{indexScan: idx(true, composite)}, map[string]sqlJSONPredicateKind{"a": rng}, "range"},
		{"base predicate on a trailing part only scans the index",
			&sqlJSONTableAccess{indexScan: idx(true, composite)}, map[string]sqlJSONPredicateKind{"b": eq}, "index"},
		{"join on the unique index key is eq_ref",
			&sqlJSONTableAccess{indexScan: idx(true, composite), joinIdxKey: true}, nil, "eq_ref"},
		{"join on a non-unique index key is ref",
			&sqlJSONTableAccess{indexScan: idx(false, composite), joinIdxKey: true}, nil, "ref"},
		{"join binding every unique part is eq_ref",
			&sqlJSONTableAccess{indexScan: idx(true, composite), joinKeyCols: cols("a", "b")}, nil, "eq_ref"},
		{"join binding the unique leading part only is ref",
			&sqlJSONTableAccess{indexScan: idx(true, composite), joinKeyCols: cols("a")}, nil, "ref"},
		{"join binding a non-unique leading part is ref",
			&sqlJSONTableAccess{indexScan: idx(false, composite), joinKeyCols: cols("a", "b")}, nil, "ref"},
		{"join binding a trailing part only scans the index",
			&sqlJSONTableAccess{indexScan: idx(true, composite), joinKeyCols: cols("b")}, nil, "index"},
		{"join columns without logical parts scan the index",
			&sqlJSONTableAccess{indexScan: idx(true, []string{catalog.AliasPrefix + "id"}), joinKeyCols: cols("a")}, nil, "index"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			preds := tc.preds
			if preds == nil {
				preds = map[string]sqlJSONPredicateKind{}
			}
			require.Equal(t, tc.want, classifyIndexScanAccessType(tc.access, preds))
		})
	}

	t.Run("key metadata guards and unnamed index", func(t *testing.T) {
		b := sqlJSONQBBuilder(context.Background(), &plan.Query{})
		tbl := &sqlJSONTable{TableName: "t"}
		b.populateTableKeyMetadata(tbl, nil)
		b.populateTableKeyMetadata(nil, &sqlJSONTableAccess{indexScan: idx(true, single)})
		require.Equal(t, &sqlJSONTable{TableName: "t"}, tbl)

		unnamed := withFilter(idx(true, single), sqlJSONQBFunc(t, "=", key, lit))
		unnamed.IndexScanInfo.IndexName = ""
		b.populateTableKeyMetadata(tbl, &sqlJSONTableAccess{indexScan: unnamed})
		require.Equal(t, &sqlJSONTable{TableName: "t", AccessType: "const"}, tbl)
	})
}

func TestSQLJSONInspectIndexKeyExpr(t *testing.T) {
	key := sqlJSONQBCol(0, 0, catalog.IndexTableIndexColName)
	other := sqlJSONQBCol(0, 1, catalog.IndexTablePrimaryColName)
	lit := sqlJSONTestString("v")
	scan := &plan.Node{TableDef: sqlJSONQBIndexTableDef("idx")}
	uniqueSingle := plan.IndexScanInfo{IsUnique: true, Parts: []string{"a"}}
	uniqueComposite := plan.IndexScanInfo{IsUnique: true, Parts: []string{"a", catalog.AliasPrefix + "x", "b"}}
	nonUnique := plan.IndexScanInfo{Parts: []string{"a"}}

	for _, tc := range []struct {
		name   string
		expr   *plan.Expr
		info   plan.IndexScanInfo
		kind   sqlJSONPredicateKind
		fullEq bool
	}{
		{name: "nil expression", expr: nil, kind: predNone},
		{name: "non-function expression", expr: key, kind: predNone},
		{name: "function without a definition", expr: &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{}}}, kind: predNone},
		{name: "and keeps the strongest key predicate", info: uniqueSingle, kind: predEq, fullEq: true,
			expr: sqlJSONQBFunc(t, "and", sqlJSONQBFunc(t, ">", key, lit), sqlJSONQBFunc(t, "=", key, lit))},
		{name: "or without arms", expr: sqlJSONQBFunc(t, "or"), kind: predNone},
		{name: "or with an arm off the key", kind: predNone,
			expr: sqlJSONQBFunc(t, "or", sqlJSONQBFunc(t, "=", key, lit), sqlJSONQBFunc(t, "=", other, lit))},
		{name: "or with every arm on the key is a range", info: uniqueSingle, kind: predRange,
			expr: sqlJSONQBFunc(t, "or", sqlJSONQBFunc(t, "=", key, lit), sqlJSONQBFunc(t, ">", key, lit))},
		{name: "equality with the key on the right", expr: sqlJSONQBFunc(t, "=", lit, key), kind: predEq, fullEq: true},
		{name: "equality off the key", expr: sqlJSONQBFunc(t, "=", other, lit), kind: predNone},
		{name: "prefix equality on a unique composite key with serial covering every part", info: uniqueComposite, kind: predEq, fullEq: true,
			expr: sqlJSONQBFunc(t, "prefix_eq", key, sqlJSONQBFunc(t, "serial", lit, lit))},
		{name: "prefix equality on a unique composite key with serial_full covering every part", info: uniqueComposite, kind: predEq, fullEq: true,
			expr: sqlJSONQBFunc(t, "prefix_eq", key, sqlJSONQBFunc(t, "serial_full", lit, lit))},
		{name: "prefix equality on a unique composite key with a shorter serial", info: uniqueComposite, kind: predEq,
			expr: sqlJSONQBFunc(t, "prefix_eq", key, sqlJSONQBFunc(t, "serial", lit))},
		{name: "prefix equality on a unique composite key without serial", info: uniqueComposite, kind: predEq,
			expr: sqlJSONQBFunc(t, "prefix_eq", key, lit)},
		{name: "prefix equality on a unique single-part key", info: uniqueSingle, kind: predEq, fullEq: true,
			expr: sqlJSONQBFunc(t, "prefix_eq", key, lit)},
		{name: "prefix equality on a non-unique key", info: nonUnique, kind: predEq,
			expr: sqlJSONQBFunc(t, "prefix_eq", key, sqlJSONQBFunc(t, "serial", lit))},
		{name: "prefix equality on a unique key without logical parts", info: plan.IndexScanInfo{IsUnique: true}, kind: predEq,
			expr: sqlJSONQBFunc(t, "prefix_eq", key, lit)},
		{name: "prefix equality with the key on the right is not a key predicate", expr: sqlJSONQBFunc(t, "prefix_eq", lit, key), kind: predNone},
		{name: "range with fewer than two arguments", expr: sqlJSONQBFunc(t, "in", key), kind: predNone},
		{name: "range off the key", expr: sqlJSONQBFunc(t, "between", other, lit, lit), kind: predNone},
		{name: "range with the key on the right", expr: sqlJSONQBFunc(t, "<", lit, key), kind: predRange},
		{name: "unknown function", expr: sqlJSONQBFunc(t, "serial", key, lit), kind: predNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kind, fullEq := inspectIndexKeyExpr(scan, tc.expr, tc.info)
			require.Equal(t, tc.kind, kind)
			require.Equal(t, tc.fullEq, fullEq)
		})
	}

	for _, tc := range []struct {
		name string
		args []*plan.Expr
	}{
		{"in", []*plan.Expr{key, lit}},
		{"prefix_in", []*plan.Expr{key, lit}},
		{"between", []*plan.Expr{key, lit, lit}},
		{"prefix_between", []*plan.Expr{key, lit, lit}},
		{"in_range", []*plan.Expr{key, lit, lit, lit}},
		{"prefix_in_range", []*plan.Expr{key, lit, lit, lit}},
		{"<", []*plan.Expr{key, lit}},
		{"<=", []*plan.Expr{key, lit}},
		{">", []*plan.Expr{key, lit}},
		{">=", []*plan.Expr{key, lit}},
	} {
		t.Run("range operator "+tc.name, func(t *testing.T) {
			kind, fullEq := inspectIndexKeyExpr(scan, sqlJSONQBFunc(t, tc.name, tc.args...), uniqueSingle)
			require.Equal(t, predRange, kind)
			require.False(t, fullEq)
		})
	}

	rowDep := sqlJSONQBFunc(t, "+", other, lit)
	rowDepSerial := sqlJSONQBFunc(t, "serial", lit, other)
	rowDepList := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{lit, rowDep}}}}
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		info plan.IndexScanInfo
	}{
		{"eq row-dependent right", sqlJSONQBFunc(t, "=", key, rowDep), uniqueSingle},
		{"eq row-dependent left", sqlJSONQBFunc(t, "=", rowDep, key), uniqueSingle},
		{"eq other column", sqlJSONQBFunc(t, "=", key, other), uniqueSingle},
		{"prefix_eq row-dependent serial", sqlJSONQBFunc(t, "prefix_eq", key, rowDepSerial), plan.IndexScanInfo{IsUnique: true, Parts: []string{"a", "b"}}},
		{"in row-dependent list", sqlJSONQBFunc(t, "in", key, rowDepList), uniqueSingle},
		{"between row-dependent high", sqlJSONQBFunc(t, "between", key, lit, rowDep), uniqueSingle},
		{"in_range row-dependent high", sqlJSONQBFunc(t, "in_range", key, lit, rowDep, lit), uniqueSingle},
		{"ge row-dependent right", sqlJSONQBFunc(t, ">=", key, rowDep), uniqueSingle},
		{"le row-dependent left", sqlJSONQBFunc(t, "<=", rowDep, key), uniqueSingle},
	} {
		t.Run("non-constant/"+tc.name, func(t *testing.T) {
			kind, fullEq := inspectIndexKeyExpr(scan, tc.expr, tc.info)
			require.Equal(t, predNone, kind)
			require.False(t, fullEq)
		})
	}
}

func TestSQLJSONIsIndexKeyColExpr(t *testing.T) {
	withDef := &plan.Node{TableDef: &plan.TableDef{Cols: []*plan.ColDef{
		sqlJSONTestVarcharColumn(catalog.IndexTableIndexColName),
		sqlJSONTestColumn(catalog.IndexTablePrimaryColName),
		nil,
	}}}
	noDef := &plan.Node{}
	for _, tc := range []struct {
		name string
		scan *plan.Node
		expr *plan.Expr
		want bool
	}{
		{"nil expression", withDef, nil, false},
		{"non-column expression", withDef, sqlJSONTestInt32(1), false},
		{"index key column by position", withDef, sqlJSONQBCol(0, 0, "renamed"), true},
		{"primary column by position", withDef, sqlJSONQBCol(0, 1, catalog.IndexTableIndexColName), false},
		{"nil column definition falls back to the name", withDef, sqlJSONQBCol(0, 2, "x."+catalog.IndexTableIndexColName), true},
		{"position beyond the definition with the key name", withDef, sqlJSONQBCol(0, 9, catalog.IndexTableIndexColName), true},
		{"position beyond the definition with another name", withDef, sqlJSONQBCol(0, 9, "x.c"), false},
		{"no definition and position 0", noDef, sqlJSONQBCol(0, 0, "c"), true},
		{"no definition and the key name", noDef, sqlJSONQBCol(0, 3, "x."+catalog.IndexTableIndexColName), true},
		{"no definition and another name", noDef, sqlJSONQBCol(0, 3, "x.c"), false},
		{"nil scan and position 0", nil, sqlJSONQBCol(0, 0, "c"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isIndexKeyColExpr(tc.scan, tc.expr))
		})
	}

	require.Equal(t, []string{"a", "b"}, logicalIndexParts([]string{catalog.AliasPrefix + "id", "", "a", "b"}))
	require.Empty(t, logicalIndexParts(nil))
}

func TestSQLJSONPrimaryKeyAccess(t *testing.T) {
	def := func(pkName string, names ...string) *plan.TableDef {
		return &plan.TableDef{Pkey: &plan.PrimaryKeyDef{PkeyColName: pkName, Names: names}}
	}
	for _, tc := range []struct {
		name   string
		def    *plan.TableDef
		cols   []string
		pkName string
	}{
		{name: "nil table definition", def: nil},
		{name: "no primary key", def: &plan.TableDef{}},
		{name: "empty primary key column", def: def("")},
		{name: "fake primary key", def: def(catalog.FakePrimaryKeyColName, catalog.FakePrimaryKeyColName)},
		{name: "composite primary key lists its parts", def: def("__mo_cpkey_ab", "a", "b"), cols: []string{"a", "b"}, pkName: "__mo_cpkey_ab"},
		{name: "primary key without part names", def: def("id"), cols: []string{"id"}, pkName: "id"},
		{name: "only fake or empty part names fall back to the key column", def: def("id", catalog.FakePrimaryKeyColName, ""), cols: []string{"id"}, pkName: "id"},
	} {
		t.Run("columns/"+tc.name, func(t *testing.T) {
			cols, pkName := primaryKeyColumns(tc.def)
			require.Equal(t, tc.cols, cols)
			require.Equal(t, tc.pkName, pkName)
		})
	}

	composite := &plan.Node{TableDef: def("__mo_cpkey_ab", "a", "b")}
	single := &plan.Node{TableDef: def("id", "id")}
	preds := func(kv ...any) map[string]sqlJSONPredicateKind {
		out := make(map[string]sqlJSONPredicateKind)
		for i := 0; i < len(kv); i += 2 {
			out[kv[i].(string)] = kv[i+1].(sqlJSONPredicateKind)
		}
		return out
	}
	joined := func(names ...string) map[string]struct{} {
		out := make(map[string]struct{})
		for _, name := range names {
			out[name] = struct{}{}
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		scan  *plan.Node
		preds map[string]sqlJSONPredicateKind
		join  map[string]struct{}
		want  string
	}{
		{name: "nil scan", scan: nil, want: ""},
		{name: "scan without a table definition", scan: &plan.Node{}, preds: preds("id", predEq), want: ""},
		{name: "table without a primary key", scan: &plan.Node{TableDef: &plan.TableDef{}}, preds: preds("id", predEq), want: ""},
		{name: "equality on the composite key column is const", scan: composite, preds: preds("__mo_cpkey_ab", predEq), want: "const"},
		{name: "range on the composite key column is range", scan: composite, preds: preds("__mo_cpkey_ab", predRange), want: "range"},
		{name: "every part bound by constants is const", scan: composite, preds: preds("a", predEq, "b", predEq), want: "const"},
		{name: "leading constant and trailing join key is eq_ref", scan: composite, preds: preds("a", predEq), join: joined("b"), want: "eq_ref"},
		{name: "leading constant only is ref", scan: composite, preds: preds("a", predEq, "b", predRange), want: "ref"},
		{name: "range on the leading part is range", scan: composite, preds: preds("a", predRange, "b", predEq), want: "range"},
		{name: "every part bound by the join is eq_ref", scan: composite, join: joined("a", "b"), want: "eq_ref"},
		{name: "join key plus a trailing constant is eq_ref", scan: composite, preds: preds("b", predEq), join: joined("a"), want: "eq_ref"},
		{name: "join on the leading part only is ref", scan: composite, join: joined("a"), want: "ref"},
		{name: "join on a trailing part only is not a key access", scan: composite, join: joined("b"), want: ""},
		{name: "single-column key bound by the join is eq_ref", scan: single, join: joined("id"), want: "eq_ref"},
		{name: "no predicate and no join is not a key access", scan: single, want: ""},
	} {
		t.Run("access/"+tc.name, func(t *testing.T) {
			p := tc.preds
			if p == nil {
				p = map[string]sqlJSONPredicateKind{}
			}
			require.Equal(t, tc.want, classifyPrimaryKeyAccessType(tc.scan, p, tc.join))
		})
	}

	for _, tc := range []struct{ a, b, want sqlJSONPredicateKind }{
		{predNone, predNone, predNone},
		{predRange, predNone, predRange},
		{predNone, predRange, predRange},
		{predRange, predEq, predEq},
		{predEq, predNone, predEq},
	} {
		require.Equal(t, tc.want, mergePredicateKind(tc.a, tc.b), "%d,%d", tc.a, tc.b)
	}
}

func TestSQLJSONCollectPossibleKeys(t *testing.T) {
	scan := &plan.Node{TableDef: &plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "__mo_cpkey_ab", Names: []string{"a", "b"}},
		Indexes: []*plan.IndexDef{
			nil,
			{IndexName: "", TableExist: true, Parts: []string{"c"}},
			{IndexName: "idx_dropped", TableExist: false, Parts: []string{"c"}},
			{IndexName: "idx_c", TableExist: true, Parts: []string{"c", catalog.AliasPrefix + "a"}},
			{IndexName: "idx_dc", TableExist: true, Parts: []string{"d", "c"}},
			{IndexName: "IDX_C", TableExist: true, Parts: []string{"c"}},
		},
	}}
	preds := func(cols ...string) map[string]sqlJSONPredicateKind {
		out := make(map[string]sqlJSONPredicateKind)
		for _, col := range cols {
			out[col] = predEq
		}
		return out
	}
	for _, tc := range []struct {
		name          string
		scan          *plan.Node
		preds         map[string]sqlJSONPredicateKind
		join          map[string]struct{}
		chosen        string
		includeChosen bool
		want          []string
	}{
		{name: "leading primary key part referenced", scan: scan, preds: preds("a"), want: []string{"PRIMARY"}},
		{name: "composite key column referenced", scan: scan, preds: preds("__mo_cpkey_ab"), want: []string{"PRIMARY"}},
		{name: "trailing primary key part only", scan: scan, preds: preds("b"), want: nil},
		{name: "index leading part via predicate, deduplicated case-insensitively", scan: scan, preds: preds("c"), want: []string{"idx_c"}},
		{name: "index leading part via join key", scan: scan, join: map[string]struct{}{"d": {}}, want: []string{"idx_dc"}},
		{name: "chosen key appended when included", scan: scan, preds: preds("a"), chosen: "uq_x", includeChosen: true, want: []string{"PRIMARY", "uq_x"}},
		{name: "chosen key omitted when not included", scan: scan, preds: preds("a"), chosen: "uq_x", want: []string{"PRIMARY"}},
		{name: "chosen key already listed is not repeated", scan: scan, preds: preds("c"), chosen: "Idx_C", includeChosen: true, want: []string{"idx_c"}},
		{name: "no base scan lists only the chosen key", scan: nil, preds: preds("a"), chosen: "k", includeChosen: true, want: []string{"k"}},
		{name: "empty chosen key", scan: nil, chosen: "", includeChosen: true, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := tc.preds
			if p == nil {
				p = map[string]sqlJSONPredicateKind{}
			}
			require.Equal(t, tc.want, collectPossibleKeys(tc.scan, p, tc.join, tc.chosen, tc.includeChosen))
		})
	}
}

func TestSQLJSONCollectScanColumnPredicates(t *testing.T) {
	scan := &plan.Node{TableDef: &plan.TableDef{Cols: []*plan.ColDef{sqlJSONTestColumn("A"), sqlJSONTestColumn("b"), nil}}}
	a, b := sqlJSONQBCol(0, 0, "t.a"), sqlJSONQBCol(0, 1, "t.b")
	lit := sqlJSONTestInt32(1)
	for _, tc := range []struct {
		name string
		expr func(t *testing.T) *plan.Expr
		want map[string]sqlJSONPredicateKind
	}{
		{"nil expression", func(*testing.T) *plan.Expr { return nil }, map[string]sqlJSONPredicateKind{}},
		{"non-function expression", func(*testing.T) *plan.Expr { return a }, map[string]sqlJSONPredicateKind{}},
		{"and collects every conjunct", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "and", sqlJSONQBFunc(t, "=", a, lit), sqlJSONQBFunc(t, ">", b, lit))
		}, map[string]sqlJSONPredicateKind{"a": predEq, "b": predRange}},
		{"equality wins over a range on the same column", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "and", sqlJSONQBFunc(t, ">", a, lit), sqlJSONQBFunc(t, "=", lit, a))
		}, map[string]sqlJSONPredicateKind{"a": predEq}},
		{"or without arms", func(t *testing.T) *plan.Expr { return sqlJSONQBFunc(t, "or") }, map[string]sqlJSONPredicateKind{}},
		{"or keeps only columns common to every arm as a range", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "or",
				sqlJSONQBFunc(t, "and", sqlJSONQBFunc(t, "=", a, lit), sqlJSONQBFunc(t, "=", b, lit)),
				sqlJSONQBFunc(t, "=", a, lit))
		}, map[string]sqlJSONPredicateKind{"a": predRange}},
		{"or over different columns keeps nothing", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "or", sqlJSONQBFunc(t, "=", a, lit), sqlJSONQBFunc(t, "=", b, lit))
		}, map[string]sqlJSONPredicateKind{}},
		{"column equal to column is not a constant predicate", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "=", a, b)
		}, map[string]sqlJSONPredicateKind{}},
		{"equality with three arguments is ignored", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "=", a, lit, lit)
		}, map[string]sqlJSONPredicateKind{}},
		{"prefix equality is a range on its column", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "prefix_eq", b, lit)
		}, map[string]sqlJSONPredicateKind{"b": predRange}},
		{"prefix equality without a leading column is ignored", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "prefix_eq", lit, b)
		}, map[string]sqlJSONPredicateKind{}},
		{"range with the column on the right", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "<=", lit, b)
		}, map[string]sqlJSONPredicateKind{"b": predRange}},
		{"range with a single argument is ignored", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "in", b)
		}, map[string]sqlJSONPredicateKind{}},
		{"unknown function is ignored", func(t *testing.T) *plan.Expr {
			return sqlJSONQBFunc(t, "serial", a, lit)
		}, map[string]sqlJSONPredicateKind{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := map[string]sqlJSONPredicateKind{}
			collectScanColumnPredicates(scan, []*plan.Expr{tc.expr(t)}, out)
			require.Equal(t, tc.want, out)
		})
	}
	for _, tc := range []struct {
		name string
		args []*plan.Expr
	}{
		{"in", []*plan.Expr{a, lit}},
		{"prefix_in", []*plan.Expr{a, lit}},
		{"between", []*plan.Expr{a, lit, lit}},
		{"prefix_between", []*plan.Expr{a, lit, lit}},
		{"in_range", []*plan.Expr{a, lit, lit, lit}},
		{"prefix_in_range", []*plan.Expr{a, lit, lit, lit}},
		{"<", []*plan.Expr{a, lit}},
		{"<=", []*plan.Expr{a, lit}},
		{">", []*plan.Expr{a, lit}},
		{">=", []*plan.Expr{a, lit}},
	} {
		t.Run("range operator "+tc.name, func(t *testing.T) {
			out := map[string]sqlJSONPredicateKind{}
			collectExprColumnPredicates(scan, sqlJSONQBFunc(t, tc.name, tc.args...), out)
			require.Equal(t, map[string]sqlJSONPredicateKind{"a": predRange}, out)
		})
	}

	rowDep := sqlJSONQBFunc(t, "+", b, lit)
	volatile := sqlJSONQBFunc(t, "rand")
	rowDepList := &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{lit, rowDep}}}}
	rowDepOut := map[string]sqlJSONPredicateKind{}
	collectScanColumnPredicates(scan, []*plan.Expr{
		sqlJSONQBFunc(t, "=", a, rowDep),
		sqlJSONQBFunc(t, "=", rowDep, a),
		sqlJSONQBFunc(t, "=", a, volatile),
		sqlJSONQBFunc(t, ">", a, rowDep),
		sqlJSONQBFunc(t, "<", rowDep, a),
		sqlJSONQBFunc(t, "prefix_eq", a, rowDep),
		sqlJSONQBFunc(t, "in", a, rowDepList),
		sqlJSONQBFunc(t, "between", a, lit, rowDep),
		sqlJSONQBFunc(t, "in_range", a, lit, rowDep, lit),
	}, rowDepOut)
	require.Empty(t, rowDepOut)
	require.Empty(t, singleSideScanCol(scan, nil, lit))
	require.Empty(t, singleSideScanCol(scan, lit, nil))
	require.False(t, allRuntimeConstants(nil))

	for _, tc := range []struct {
		name string
		col  *plan.ColRef
		want string
	}{
		{"nil column", nil, ""},
		{"position in the table definition", &plan.ColRef{ColPos: 1, Name: "x.y"}, "b"},
		{"nil column definition uses the qualified name", &plan.ColRef{ColPos: 2, Name: " t.c "}, "c"},
		{"position beyond the definition uses the unqualified name", &plan.ColRef{ColPos: 9, Name: "c"}, "c"},
		{"negative position with a trailing dot keeps the name", &plan.ColRef{ColPos: -1, Name: "t."}, "t."},
	} {
		t.Run("column name/"+tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, resolveScanColName(scan, tc.col))
		})
	}
	require.Equal(t, "c", resolveScanColName(nil, &plan.ColRef{Name: "db.t.c"}))
	require.Empty(t, singleSideScanCol(scan, lit, lit))
}

func TestSQLJSONUpdateAssignmentsResolveExpressionInputs(t *testing.T) {
	ref := sqlJSONQBCol
	// Both arguments read the same right input: reuse is not a reference cycle.
	sum, err := planpkg.BindFuncExprImplByPlanExpr(t.Context(), "+", []*plan.Expr{ref(1, 0, ""), ref(1, 0, "")})
	require.NoError(t, err)
	query := &plan.Query{StmtType: plan.Query_UPDATE, Steps: []int32{0}, Nodes: []*plan.Node{
		{NodeId: 1, NodeType: plan.Node_MULTI_UPDATE, Children: []int32{2}, UpdateCtxList: []*plan.UpdateCtx{{
			TableDef: &plan.TableDef{DbName: "db", Name: "t", Cols: []*plan.ColDef{
				sqlJSONTestColumn("id"), sqlJSONTestColumn("v"), sqlJSONTestColumn("w"), sqlJSONTestColumn("z"), sqlJSONTestColumn("k"),
			}},
			InsertCols: []plan.ColRef{
				{RelPos: 0, ColPos: 0, Name: "target.id"}, {RelPos: 0, ColPos: 1}, {RelPos: 0, ColPos: 2}, {RelPos: 0, ColPos: 3}, {RelPos: 0, ColPos: 4},
			},
		}}},
		{NodeId: 2, NodeType: plan.Node_LOCK_OP, Children: []int32{3}, ProjectList: []*plan.Expr{
			ref(0, 1, ""), ref(0, 0, ""), ref(0, 2, ""),
			// Named references inside the lock node are re-resolved through it;
			// one that cannot be resolved keeps its name.
			ref(0, 3, "lock.z"), ref(0, 9, "lock.k"),
		}},
		{NodeId: 3, NodeType: plan.Node_JOIN, Children: []int32{4, 5}, ProjectList: []*plan.Expr{
			sum, ref(0, 0, ""), ref(0, 1, "left.v"), sqlJSONTestInt32(5),
		}},
		{NodeId: 4, NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{sqlJSONTestInt32(1), sqlJSONTestInt32(99)}},
		{NodeId: 5, NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{sqlJSONTestInt32(2)}},
	}}
	before, err := json.Marshal(query)
	require.NoError(t, err)
	data, err := BuildSQLJSONPlan(t.Context(), query)
	require.NoError(t, err)
	var decoded sqlJSONPlan
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, []sqlJSONAssignment{
		{Target: "db.t.id", Value: "1"},
		{Target: "db.t.v", Value: "(2 + 2)"},
		{Target: "db.t.w", Value: "left.v"},
		{Target: "db.t.z", Value: "5"},
		{Target: "db.t.k", Value: "lock.k"},
	}, decoded.MatrixOne.Nodes[0].Assignments)
	after, err := json.Marshal(query)
	require.NoError(t, err)
	require.Equal(t, before, after, "rendering must not mutate execution expressions")
	second, err := BuildSQLJSONPlan(t.Context(), query)
	require.NoError(t, err)
	require.Equal(t, data, second)
}

func TestSQLJSONResolveUpdateExpressionBoundaries(t *testing.T) {
	ref := func(rel, col int32) *plan.Expr { return sqlJSONQBCol(rel, col, "") }
	rowNumber, err := planpkg.BindFuncExprImplByPlanExpr(t.Context(), "row_number", nil)
	require.NoError(t, err)
	window := func(spec *plan.WindowSpec) *plan.Expr { return &plan.Expr{Expr: &plan.Expr_W{W: spec}} }
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		want string
	}{
		{"logical_chain", ref(42, 0), "7"},
		{"named_column_is_terminal", sqlJSONQBCol(42, 0, "src.c"), "src.c"},
		{"null", &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}, "(null)"},
		{"list", &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{ref(42, 0), sqlJSONTestInt32(8)}}}}, "7, 8"},
		{"list_with_unresolved_item", &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{ref(43, 0)}}}}, ""},
		{"function_with_unresolved_argument", sqlJSONQBFunc(t, "=", ref(42, 0), ref(43, 0)), ""},
		{"window", window(&plan.WindowSpec{WindowFunc: rowNumber, PartitionBy: []*plan.Expr{ref(42, 0)}, OrderBy: []*plan.OrderBySpec{{Expr: ref(42, 0)}}}),
			"row_number(); Partition By: 7; Order By: 7"},
		{"nil_window", &plan.Expr{Expr: &plan.Expr_W{}}, ""},
		{"window_without_function", window(&plan.WindowSpec{}), ""},
		{"window_function_unresolved", window(&plan.WindowSpec{WindowFunc: ref(43, 0)}), ""},
		{"window_partition_unresolved", window(&plan.WindowSpec{WindowFunc: rowNumber, PartitionBy: []*plan.Expr{ref(43, 0)}}), ""},
		{"window_nil_order", window(&plan.WindowSpec{WindowFunc: rowNumber, OrderBy: []*plan.OrderBySpec{nil}}), ""},
		{"window_order_unresolved", window(&plan.WindowSpec{WindowFunc: rowNumber, OrderBy: []*plan.OrderBySpec{{Expr: ref(43, 0)}}}), ""},
		{"missing_binding", ref(43, 0), ""},
		{"negative_column", ref(42, -1), ""},
		{"out_of_range", ref(42, 1), ""},
		{"nil_column", &plan.Expr{Expr: &plan.Expr_Col{}}, ""},
		{"nil_function", &plan.Expr{Expr: &plan.Expr_F{}}, ""},
		{"nil_list", &plan.Expr{Expr: &plan.Expr_List{}}, ""},
		{"nil_expression", nil, ""},
		{"logical_cycle", ref(41, 0), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer := &plan.Node{ProjectList: []*plan.Expr{tc.expr}}
			value := &plan.Node{ProjectList: []*plan.Expr{sqlJSONTestInt32(7)}}
			before, err := json.Marshal(producer)
			require.NoError(t, err)
			builder := &sqlJSONPlanBuilder{ctx: t.Context(), bindings: map[int32][]*plan.Node{41: {producer}, 42: {value}}}
			expr, ok := builder.resolveUpdateColumnExpr(nil, &plan.ColRef{RelPos: 41, ColPos: 0})
			if tc.want == "" {
				require.False(t, ok)
				require.Nil(t, expr)
			} else {
				require.True(t, ok)
				text, err := sqlJSONExpr(t.Context(), expr, &ExplainOptions{})
				require.NoError(t, err)
				require.Equal(t, tc.want, text)
			}
			after, err := json.Marshal(producer)
			require.NoError(t, err)
			require.Equal(t, before, after, "resolution must copy rather than rewrite producer expressions")
		})
	}

	t.Run("malformed local slot does not fall back to binding tag 0", func(t *testing.T) {
		builder := &sqlJSONPlanBuilder{ctx: t.Context(), byID: map[int32]*plan.Node{2: {}}, bindings: map[int32][]*plan.Node{0: {{ProjectList: []*plan.Expr{sqlJSONTestInt32(7)}}}}}
		_, ok := builder.resolveUpdateColumnExpr(&plan.Node{Children: []int32{2}}, &plan.ColRef{})
		require.False(t, ok)
		_, ok = builder.resolveUpdateColumnExpr(&plan.Node{Children: []int32{99}}, &plan.ColRef{})
		require.False(t, ok, "a missing local child is unresolved")
		_, ok = builder.resolveUpdateColumnExpr(nil, nil)
		require.False(t, ok, "a missing reference is unresolved")
	})

	t.Run("canceled context stops resolution", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		builder := &sqlJSONPlanBuilder{ctx: ctx, bindings: map[int32][]*plan.Node{42: {{ProjectList: []*plan.Expr{sqlJSONTestInt32(7)}}}}}
		_, ok := builder.resolveUpdateColumnExpr(nil, &plan.ColRef{RelPos: 42})
		require.False(t, ok)
	})
}

func TestSQLJSONResolveUpdateProducerOutputs(t *testing.T) {
	ref := func(rel, col int32) *plan.Expr { return sqlJSONQBCol(rel, col, "") }
	rowNumber, err := planpkg.BindFuncExprImplByPlanExpr(t.Context(), "row_number", nil)
	require.NoError(t, err)
	for _, tc := range []struct {
		name     string
		kind     plan.Node_NodeType
		rel, col int32
		want     string
		change   func(*plan.Node, *plan.Query)
		noQuery  bool
		cancel   bool
	}{
		{name: "source_projection_reordering", kind: plan.Node_SINK_SCAN, want: "7"},
		{name: "source_without_query", kind: plan.Node_SINK_SCAN, noQuery: true},
		{name: "missing_source", kind: plan.Node_SINK_SCAN, change: func(n *plan.Node, _ *plan.Query) { n.SourceStep = nil }},
		{name: "multiple_sources", kind: plan.Node_SINK_SCAN, change: func(n *plan.Node, _ *plan.Query) { n.SourceStep = []int32{0, 1} }},
		{name: "negative_source", kind: plan.Node_SINK_SCAN, change: func(n *plan.Node, _ *plan.Query) { n.SourceStep = []int32{-1} }},
		{name: "source_out_of_range", kind: plan.Node_SINK_SCAN, change: func(n *plan.Node, _ *plan.Query) { n.SourceStep = []int32{2} }},
		{name: "missing_root", kind: plan.Node_SINK_SCAN, change: func(_ *plan.Node, q *plan.Query) { q.Steps[1] = 99 }},
		{name: "wrong_source_type", kind: plan.Node_SINK_SCAN, change: func(_ *plan.Node, q *plan.Query) { q.Nodes[1].NodeType = plan.Node_PROJECT }},
		{name: "source_slot_out_of_range", kind: plan.Node_SINK_SCAN, col: 2},
		{name: "source_cycle", kind: plan.Node_SINK_SCAN, change: func(n *plan.Node, q *plan.Query) { q.Nodes[1].Children = []int32{n.NodeId} }},
		{name: "group_slot", kind: plan.Node_AGG, rel: -1, want: "8"},
		{name: "positional_group_slot", kind: plan.Node_AGG, rel: -2, want: "8"},
		{name: "aggregate_slot_after_group_slots", kind: plan.Node_AGG, rel: -2, col: 1, want: "any_value(7)"},
		{name: "aggregate_out_of_range", kind: plan.Node_AGG, rel: -2, col: 2},
		{name: "window_slot", kind: plan.Node_WINDOW, rel: -1, col: 2, want: "row_number(); Partition By: 7; Order By: 8"},
		{name: "window_second_spec_slot", kind: plan.Node_WINDOW, rel: -1, col: 3, want: "row_number(); Partition By: 8",
			change: func(n *plan.Node, _ *plan.Query) {
				n.WinSpecList = append(n.WinSpecList, &plan.Expr{Expr: &plan.Expr_W{W: &plan.WindowSpec{WindowFunc: rowNumber, PartitionBy: []*plan.Expr{ref(0, 1)}}}})
			}},
		{name: "window_input_slot", kind: plan.Node_WINDOW, rel: -1, col: 1},
		{name: "window_out_of_range", kind: plan.Node_WINDOW, rel: -1, col: 3},
		{name: "missing_window", kind: plan.Node_WINDOW, rel: -1, col: 2, change: func(n *plan.Node, _ *plan.Query) { n.WinSpecList = nil }},
		{name: "window_with_two_inputs", kind: plan.Node_WINDOW, rel: -1, col: 2, change: func(n *plan.Node, _ *plan.Query) { n.Children = []int32{10, 40} }},
		{name: "window_missing_input", kind: plan.Node_WINDOW, rel: -1, col: 2, change: func(n *plan.Node, _ *plan.Query) { n.Children = []int32{99} }},
		{name: "union_both_branches", kind: plan.Node_UNION_ALL, want: "UNION_ALL[branch 1: 7; branch 2: 9]"},
		{name: "union_null_branch", kind: plan.Node_UNION, col: 1, want: "UNION[branch 1: 8; branch 2: (null)]"},
		{name: "union_out_of_range", kind: plan.Node_UNION_ALL, col: 2},
		{name: "union_single_input", kind: plan.Node_UNION_ALL, change: func(n *plan.Node, _ *plan.Query) { n.Children = []int32{10} }},
		{name: "missing_union_input", kind: plan.Node_UNION_ALL, change: func(n *plan.Node, _ *plan.Query) { n.Children[1] = 99 }},
		{name: "union_cycle", kind: plan.Node_UNION_ALL, change: func(n *plan.Node, _ *plan.Query) { n.Children[1] = n.NodeId }},
		{name: "union_unserializable_branch", kind: plan.Node_UNION_ALL, change: func(_ *plan.Node, q *plan.Query) { q.Nodes[3].ProjectList[0] = &plan.Expr{} }},
		{name: "mark_predicate_inputs", kind: plan.Node_JOIN, rel: -1, want: "MARK[on: (7 = 9)]"},
		{name: "mark_multiple_predicates", kind: plan.Node_JOIN, rel: -1, want: "MARK[on: (7 = 9) AND (8 = (null))]", change: func(n *plan.Node, _ *plan.Query) {
			n.OnList = append(n.OnList, &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: n.OnList[0].GetF().Func, Args: []*plan.Expr{ref(0, 1), ref(1, 1)}}}})
		}},
		{name: "mark_no_predicates", kind: plan.Node_JOIN, rel: -1, want: "MARK[on: TRUE]", change: func(n *plan.Node, _ *plan.Query) { n.OnList = nil }},
		{name: "mark_invalid_slot", kind: plan.Node_JOIN, rel: -1, col: 1},
		{name: "non_mark_join", kind: plan.Node_JOIN, rel: -1, change: func(n *plan.Node, _ *plan.Query) { n.JoinType = plan.Node_INNER }},
		{name: "mark_single_input", kind: plan.Node_JOIN, rel: -1, change: func(n *plan.Node, _ *plan.Query) { n.Children = []int32{10} }},
		{name: "mark_missing_left_input", kind: plan.Node_JOIN, rel: -1, change: func(n *plan.Node, _ *plan.Query) { n.Children[0] = 99 }},
		{name: "mark_missing_input", kind: plan.Node_JOIN, rel: -1, change: func(n *plan.Node, _ *plan.Query) { n.Children[1] = 99 }},
		{name: "mark_predicate_cycle", kind: plan.Node_JOIN, rel: -1, change: func(n *plan.Node, _ *plan.Query) { n.OnList = n.ProjectList }},
		{name: "mark_unserializable_predicate", kind: plan.Node_JOIN, rel: -1, change: func(n *plan.Node, _ *plan.Query) { n.OnList = []*plan.Expr{{}} }},
		{name: "mark_canceled", kind: plan.Node_JOIN, rel: -1, cancel: true},
		{name: "local_child_slot", kind: plan.Node_PROJECT, col: 1, want: "8"},
		{name: "local_child_slot_out_of_range", kind: plan.Node_PROJECT, col: 2},
		{name: "missing_local_child", kind: plan.Node_PROJECT, change: func(n *plan.Node, _ *plan.Query) { n.Children = []int32{99} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leaf := &plan.Node{NodeId: 10, NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{sqlJSONTestInt32(7), sqlJSONTestInt32(8)}}
			sink := &plan.Node{NodeId: 20, NodeType: plan.Node_SINK, Children: []int32{10}, ProjectList: []*plan.Expr{ref(0, 1), ref(0, 0)}}
			node := &plan.Node{NodeId: 30, NodeType: tc.kind, Children: []int32{10}, ProjectList: []*plan.Expr{ref(tc.rel, tc.col)}}
			right := &plan.Node{NodeId: 40, NodeType: plan.Node_PROJECT, ProjectList: []*plan.Expr{sqlJSONTestInt32(9), {Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}}}
			query := &plan.Query{Nodes: []*plan.Node{leaf, sink, node, right}, Steps: []int32{2, 1}}
			switch tc.kind {
			case plan.Node_SINK_SCAN:
				node.Children, node.SourceStep = nil, []int32{1}
				node.ProjectList = []*plan.Expr{ref(0, tc.col+1)}
			case plan.Node_AGG:
				node.GroupBy = []*plan.Expr{ref(0, 1)}
				value, err := planpkg.BindFuncExprImplByPlanExpr(t.Context(), "any_value", []*plan.Expr{ref(0, 0)})
				require.NoError(t, err)
				node.AggList = []*plan.Expr{value}
			case plan.Node_WINDOW:
				node.WinSpecList = []*plan.Expr{{Expr: &plan.Expr_W{W: &plan.WindowSpec{WindowFunc: rowNumber, PartitionBy: []*plan.Expr{ref(0, 0)}, OrderBy: []*plan.OrderBySpec{{Expr: ref(0, 1)}}}}}}
			case plan.Node_UNION, plan.Node_UNION_ALL:
				node.Children = []int32{10, 40}
			case plan.Node_JOIN:
				node.JoinType, node.Children = plan.Node_MARK, []int32{10, 40}
				predicate, err := planpkg.BindFuncExprImplByPlanExpr(t.Context(), "=", []*plan.Expr{ref(0, 0), ref(1, 0)})
				require.NoError(t, err)
				node.OnList = []*plan.Expr{predicate}
			}
			if tc.change != nil {
				tc.change(node, query)
			}
			before, err := json.Marshal(query)
			require.NoError(t, err)
			ctx := t.Context()
			if tc.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			builder := &sqlJSONPlanBuilder{ctx: ctx, query: query, byID: map[int32]*plan.Node{10: leaf, 20: sink, 30: node, 40: right}}
			if tc.noQuery {
				builder.query = nil
			}
			expr, ok := builder.resolveUpdateExpr(node, node.ProjectList[0], make(map[sqlJSONUpdateExprKey]bool))
			if tc.want == "" {
				require.False(t, ok)
			} else {
				require.True(t, ok)
				value, err := sqlJSONExpr(t.Context(), expr, &ExplainOptions{})
				require.NoError(t, err)
				require.Equal(t, tc.want, value)
			}
			after, err := json.Marshal(query)
			require.NoError(t, err)
			require.Equal(t, before, after, "producer expansion must not mutate the plan")
		})
	}
}

func TestSQLJSONUpdateAssignmentsFromPlanner(t *testing.T) {
	multiUpdateOverLock := func(t *testing.T, query *plan.Query) {
		update := sqlJSONQBFindNode(query, func(n *plan.Node) bool { return n.NodeType == plan.Node_MULTI_UPDATE })
		require.NotNil(t, update)
		require.Len(t, update.Children, 1)
		lock := sqlJSONQBFindNode(query, func(n *plan.Node) bool { return n.NodeId == update.Children[0] })
		require.Equal(t, plan.Node_LOCK_OP, lock.NodeType)
	}
	markJoin := func(t *testing.T, query *plan.Query) {
		multiUpdateOverLock(t, query)
		require.NotNil(t, sqlJSONQBFindNode(query, func(n *plan.Node) bool {
			return n.NodeType == plan.Node_JOIN && n.JoinType == plan.Node_MARK
		}))
	}
	aggregate := func(t *testing.T, query *plan.Query) {
		multiUpdateOverLock(t, query)
		require.NotNil(t, sqlJSONQBFindNode(query, func(n *plan.Node) bool { return n.NodeType == plan.Node_AGG }))
	}
	rowImage := func(qualifier, regionKey string) []sqlJSONAssignment {
		return []sqlJSONAssignment{
			{Target: "tpch.nation.n_nationkey", Value: qualifier + ".n_nationkey"},
			{Target: "tpch.nation.n_name", Value: qualifier + ".n_name"},
			{Target: "tpch.nation.n_regionkey", Value: regionKey},
			{Target: "tpch.nation.n_comment", Value: qualifier + ".n_comment"},
		}
	}
	for _, tc := range []struct {
		name  string
		sql   string
		shape func(*testing.T, *plan.Query)
		want  []sqlJSONAssignment
	}{
		{
			name:  "constant assignment keeps unchanged columns in the row image",
			sql:   "update nation set n_regionkey = 2 where n_nationkey = 1",
			shape: multiUpdateOverLock,
			want:  rowImage("nation", "2"),
		},
		{
			name:  "expression assignment reads the old value",
			sql:   "update nation set n_regionkey = n_regionkey + 1 where n_nationkey = 1",
			shape: multiUpdateOverLock,
			want:  rowImage("nation", "cast((cast(nation.n_regionkey AS BIGINT) + 1) AS INT)"),
		},
		{
			name:  "exists subquery resolves to its mark join predicate",
			sql:   "update nation n set n_regionkey = case when exists (select 1 from region r where r.r_regionkey = n.n_regionkey) then 1 else 0 end",
			shape: markJoin,
			want:  rowImage("n", "cast(CASE WHEN MARK[on: (n.n_regionkey = r.r_regionkey)] THEN 1 ELSE 0 END AS INT)"),
		},
		{
			name:  "in subquery resolves to its mark join predicate",
			sql:   "update nation n set n_regionkey = case when n.n_regionkey in (select r_regionkey from region) then 1 else 0 end",
			shape: markJoin,
			want:  rowImage("n", "cast(CASE WHEN MARK[on: (n.n_regionkey = region.r_regionkey)] THEN 1 ELSE 0 END AS INT)"),
		},
		{
			name:  "not exists subquery keeps the negation around the mark",
			sql:   "update nation n set n_regionkey = case when not exists (select 1 from region r where r.r_regionkey = n.n_regionkey) then 1 else 0 end",
			shape: markJoin,
			want:  rowImage("n", "cast(CASE WHEN (not MARK[on: (n.n_regionkey = r.r_regionkey)]) THEN 1 ELSE 0 END AS INT)"),
		},
		{
			name:  "not in subquery keeps the negation around the mark",
			sql:   "update nation n set n_regionkey = case when n.n_regionkey not in (select r_regionkey from region) then 1 else 0 end",
			shape: markJoin,
			want:  rowImage("n", "cast(CASE WHEN (not MARK[on: (n.n_regionkey = region.r_regionkey)]) THEN 1 ELSE 0 END AS INT)"),
		},
		{
			name:  "scalar aggregate subquery resolves to the aggregate expression",
			sql:   "update nation set n_regionkey = (select max(r_regionkey) from region)",
			shape: aggregate,
			want:  rowImage("nation", "max(region.r_regionkey)"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, decoded := sqlJSONQBOptimize(t, tc.sql)
			tc.shape(t, query)
			var got []sqlJSONAssignment
			for _, node := range decoded.MatrixOne.Nodes {
				got = append(got, node.Assignments...)
			}
			require.Equal(t, tc.want, got)
		})
	}
}
