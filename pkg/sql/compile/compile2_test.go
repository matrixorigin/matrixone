// Copyright 2024 Matrix Origin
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

package compile

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	limitop "github.com/matrixorigin/matrixone/pkg/sql/colexec/limit"
	offsetop "github.com/matrixorigin/matrixone/pkg/sql/colexec/offset"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sqlCalcFoundRowsTestStatement() *tree.Select {
	return &tree.Select{Select: &tree.SelectClause{
		Option: tree.QuerySpecOptionSqlCalcFoundRows,
	}}
}

func TestStatementHasSQLCalcFoundRows(t *testing.T) {
	withFoundRows := func() *tree.Select {
		return sqlCalcFoundRowsTestStatement()
	}

	tests := []struct {
		name string
		stmt tree.Statement
		want bool
	}{
		{name: "nil interface", stmt: nil, want: false},
		{name: "nil select", stmt: (*tree.Select)(nil), want: false},
		{name: "select clause", stmt: withFoundRows(), want: true},
		{name: "plain select clause", stmt: &tree.Select{Select: &tree.SelectClause{}}, want: false},
		{name: "parenthesized select", stmt: &tree.Select{Select: &tree.ParenSelect{Select: withFoundRows()}}, want: true},
		{name: "union left select", stmt: &tree.Select{Select: &tree.UnionClause{Left: withFoundRows(), Right: &tree.ValuesClause{}}}, want: true},
		{name: "union left parenthesized select", stmt: &tree.Select{Select: &tree.UnionClause{Left: &tree.ParenSelect{Select: withFoundRows()}, Right: &tree.ValuesClause{}}}, want: true},
		{name: "union without select clause", stmt: &tree.Select{Select: &tree.UnionClause{Left: &tree.ValuesClause{}, Right: withFoundRows()}}, want: false},
		{name: "non select statement", stmt: &tree.ValuesStatement{}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, statementHasSQLCalcFoundRows(tt.stmt))
		})
	}

	require.True(t, selectStatementHasSQLCalcFoundRows(withFoundRows()))
	require.True(t, selectStatementHasSQLCalcFoundRows(&tree.ParenSelect{Select: withFoundRows()}))
	require.False(t, selectStatementHasSQLCalcFoundRows(&tree.SelectClause{}))
	require.True(t, selectStatementHasSQLCalcFoundRows(withFoundRows().Select))
	require.True(t, selectStatementHasSQLCalcFoundRows(&tree.UnionClause{
		Left:  &tree.UnionClause{Left: withFoundRows().Select, Right: &tree.SelectClause{}},
		Right: &tree.SelectClause{},
	}))
	require.False(t, selectStatementHasSQLCalcFoundRows(&tree.UnionClause{
		Left: &tree.SelectClause{}, Right: withFoundRows().Select,
	}))
}

func TestStatementHasSQLCalcFoundRowsPagination(t *testing.T) {
	count := func(value int64) *tree.Limit {
		return &tree.Limit{Count: tree.NewNumVal(value, "1", false, tree.P_int64)}
	}
	offset := &tree.Limit{Offset: tree.NewNumVal(int64(1), "1", false, tree.P_int64)}
	withFoundRows := func() *tree.Select {
		return sqlCalcFoundRowsTestStatement()
	}

	tests := []struct {
		name string
		stmt tree.Statement
		want bool
	}{
		{name: "no final pagination", stmt: withFoundRows(), want: false},
		{name: "direct limit", stmt: func() *tree.Select { stmt := withFoundRows(); stmt.Limit = count(1); return stmt }(), want: true},
		{name: "direct offset", stmt: func() *tree.Select { stmt := withFoundRows(); stmt.Limit = offset; return stmt }(), want: true},
		{name: "outer parenthesized limit", stmt: &tree.Select{Select: &tree.ParenSelect{Select: withFoundRows()}, Limit: count(1)}, want: true},
		{name: "inner parenthesized limit", stmt: &tree.Select{Select: &tree.ParenSelect{Select: func() *tree.Select { stmt := withFoundRows(); stmt.Limit = count(1); return stmt }()}}, want: true},
		{name: "outer union limit", stmt: &tree.Select{Select: &tree.UnionClause{Left: withFoundRows(), Right: &tree.ValuesClause{}}, Limit: count(1)}, want: true},
		{name: "right union pagination is not final SQL calc pagination", stmt: &tree.Select{Select: &tree.UnionClause{Left: withFoundRows(), Right: &tree.Select{Select: &tree.SelectClause{}, Limit: count(1)}}}, want: false},
		{name: "plain select limit", stmt: &tree.Select{Select: &tree.SelectClause{}, Limit: count(1)}, want: false},
		{name: "non select", stmt: &tree.ValuesStatement{}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, statementHasSQLCalcFoundRowsPagination(tt.stmt))
		})
	}
}

func TestSQLCalcFoundRowsDisablesLiteralLimitZeroFastPath(t *testing.T) {
	c := &Compile{}
	node := &plan.Node{Limit: plan2.MakePlan2Uint64ConstExprWithType(0)}
	require.True(t, c.canUseLiteralLimitZeroFastPath(node))

	c.stmt = sqlCalcFoundRowsTestStatement()
	c.foundRowsOwnerNode = node
	require.False(t, c.canUseLiteralLimitZeroFastPath(node))

	nested := &plan.Node{Limit: plan2.MakePlan2Uint64ConstExprWithType(0)}
	require.True(t, c.canUseLiteralLimitZeroFastPath(nested))

	node.Limit = plan2.MakePlan2Uint64ConstExprWithType(1)
	require.False(t, c.canUseLiteralLimitZeroFastPath(node))
}

func TestFindFoundRowsOwnerBelowResultProjection(t *testing.T) {
	outerLimit := &plan.Node{
		NodeType: plan.Node_SORT,
		Children: []int32{0},
		Limit:    plan2.MakePlan2Uint64ConstExprWithType(2),
	}
	root := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{1}}
	query := &plan.Query{
		Nodes: []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN},
			outerLimit,
			root,
		},
		Steps: []int32{2},
	}

	stmt := sqlCalcFoundRowsTestStatement()
	stmt.Limit = &tree.Limit{Count: tree.NewNumVal(int64(2), "2", false, tree.P_int64)}
	c := &Compile{stmt: stmt}
	require.True(t, statementHasSQLCalcFoundRowsPagination(stmt))
	require.Same(t, outerLimit, findFoundRowsOwnerNode(query, query.Steps[0]))
	require.Same(t, outerLimit, c.selectFoundRowsOwnerNode(query))

	stmt.Limit = nil
	require.False(t, statementHasSQLCalcFoundRowsPagination(stmt))
	// Without top-level pagination, the same plan shape represents pagination
	// owned by a derived table or CTE and must not publish the outer count.
	require.Nil(t, c.selectFoundRowsOwnerNode(query))
}

func TestFindFoundRowsOwnerPrefersOuterPagination(t *testing.T) {
	nestedLimit := &plan.Node{
		NodeType: plan.Node_PROJECT,
		Children: []int32{0},
		Limit:    plan2.MakePlan2Uint64ConstExprWithType(5),
	}
	outerLimit := &plan.Node{
		NodeType: plan.Node_SORT,
		Children: []int32{1},
		Limit:    plan2.MakePlan2Uint64ConstExprWithType(1),
	}
	root := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{2}}
	query := &plan.Query{
		Nodes: []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN},
			nestedLimit,
			outerLimit,
			root,
		},
		Steps: []int32{3},
	}

	stmt := sqlCalcFoundRowsTestStatement()
	stmt.Limit = &tree.Limit{Count: tree.NewNumVal(int64(1), "1", false, tree.P_int64)}
	c := &Compile{stmt: stmt}
	require.Same(t, outerLimit, findFoundRowsOwnerNode(query, query.Steps[0]))
	require.Same(t, outerLimit, c.selectFoundRowsOwnerNode(query))
}

func TestSelectFoundRowsOwnerRejectsNestedOnlyPagination(t *testing.T) {
	nestedLimit := &plan.Node{
		NodeType: plan.Node_PROJECT,
		Children: []int32{0},
		Limit:    plan2.MakePlan2Uint64ConstExprWithType(5),
	}
	root := &plan.Node{NodeType: plan.Node_PROJECT, Children: []int32{1}}
	query := &plan.Query{
		Nodes: []*plan.Node{
			{NodeType: plan.Node_TABLE_SCAN},
			nestedLimit,
			root,
		},
		Steps: []int32{2},
	}
	c := &Compile{stmt: sqlCalcFoundRowsTestStatement()}

	require.Same(t, nestedLimit, findFoundRowsOwnerNode(query, query.Steps[0]))
	require.Nil(t, c.selectFoundRowsOwnerNode(query))

	query.Steps[0] = -1
	require.Nil(t, c.selectFoundRowsOwnerNode(query))
	query.Steps[0] = int32(len(query.Nodes))
	require.Nil(t, c.selectFoundRowsOwnerNode(query))
}

func TestSQLCalcFoundRowsLimitHasSingleCoordinatorOwner(t *testing.T) {
	c := newFoundRowsTestCompile(t)
	c.stmt = sqlCalcFoundRowsTestStatement()
	node := &plan.Node{Limit: plan2.MakePlan2Uint64ConstExprWithType(1)}
	c.foundRowsOwnerNode = node
	left := newFoundRowsLeaf(c)
	right := newFoundRowsLeaf(c)

	result := c.compileLimit(node, []*Scope{left, right})
	require.Len(t, result, 1)
	_, leftHasLimit := left.RootOp.(*limitop.Limit)
	_, rightHasLimit := right.RootOp.(*limitop.Limit)
	coordinatorLimit, coordinatorHasLimit := result[0].RootOp.(*limitop.Limit)
	require.False(t, leftHasLimit)
	require.False(t, rightHasLimit)
	require.True(t, coordinatorHasLimit)
	require.True(t, coordinatorLimit.IsFoundRowsOwner())

	freeFoundRowsScope(c, result[0])
}

func TestSQLCalcFoundRowsOffsetHasSingleCoordinatorOwner(t *testing.T) {
	c := newFoundRowsTestCompile(t)
	c.stmt = sqlCalcFoundRowsTestStatement()
	node := &plan.Node{Offset: plan2.MakePlan2Uint64ConstExprWithType(1)}
	c.foundRowsOwnerNode = node
	input := newFoundRowsLeaf(c)

	result := c.compileOffset(node, []*Scope{input})
	require.Len(t, result, 1)
	_, inputHasOffset := input.RootOp.(*offsetop.Offset)
	coordinatorOffset, coordinatorHasOffset := result[0].RootOp.(*offsetop.Offset)
	require.False(t, inputHasOffset)
	require.True(t, coordinatorHasOffset)
	require.True(t, coordinatorOffset.IsFoundRowsOwner())

	freeFoundRowsScope(c, result[0])
}

func TestNestedLimitDoesNotBecomeFoundRowsOwner(t *testing.T) {
	c := newFoundRowsTestCompile(t)
	c.stmt = sqlCalcFoundRowsTestStatement()
	c.foundRowsOwnerNode = &plan.Node{}
	nested := &plan.Node{Limit: plan2.MakePlan2Uint64ConstExprWithType(1)}
	input := newFoundRowsLeaf(c)

	result := c.compileLimit(nested, []*Scope{input})
	require.Len(t, result, 1)
	nestedLimit, ok := result[0].RootOp.(*limitop.Limit)
	require.True(t, ok)
	require.False(t, nestedLimit.IsFoundRowsOwner())

	freeFoundRowsScope(c, result[0])
}

func TestCompileResetBeginsSQLCalcFoundRowsExecution(t *testing.T) {
	proc := testutil.NewProcess(t)
	c := NewCompile("test", "test", "", "", "", newStubEngine(), proc,
		sqlCalcFoundRowsTestStatement(), false, nil, time.Now())
	t.Cleanup(c.Release)
	proc.BeginFoundRowsStatement(false)
	proc.SetFoundRows(9)
	proc.StageFoundRows(100)
	proc.AddResultRows(1)

	require.NoError(t, c.Reset(proc, time.Now(), nil, "execute prepared_found_rows"))
	require.True(t, proc.IsSqlCalcFoundRows())
	require.False(t, proc.FoundRowsRecorded())
	require.Zero(t, proc.GetResultRows())
	require.Equal(t, uint64(9), proc.GetFoundRows())
}

// ============================================================================
// Tests for rewriteAutoModeToPre
// ============================================================================

func TestRewriteAutoModeToPre_Select(t *testing.T) {
	tests := []struct {
		name     string
		stmt     tree.Statement
		expected bool
		validate func(t *testing.T, stmt tree.Statement)
	}{
		{
			name: "rewrite select with mode=auto",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{"mode": "auto"},
				},
			},
			expected: true,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "pre", sel.RankOption.Option["mode"])
			},
		},
		{
			name: "rewrite select with mode=AUTO (case insensitive)",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{"mode": "AUTO"},
				},
			},
			expected: true,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "pre", sel.RankOption.Option["mode"])
			},
		},
		{
			name: "no rewrite for mode=post",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{"mode": "post"},
				},
			},
			expected: false,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "post", sel.RankOption.Option["mode"])
			},
		},
		{
			name: "no rewrite for mode=pre",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{"mode": "pre"},
				},
			},
			expected: false,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "pre", sel.RankOption.Option["mode"])
			},
		},
		{
			name: "no rewrite for mode=force",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{"mode": "force"},
				},
			},
			expected: false,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "force", sel.RankOption.Option["mode"])
			},
		},
		{
			name:     "no rewrite for nil RankOption",
			stmt:     &tree.Select{},
			expected: false,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Nil(t, sel.RankOption)
			},
		},
		{
			name: "no rewrite for empty Option map",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{},
				},
			},
			expected: false,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				_, exists := sel.RankOption.Option["mode"]
				assert.False(t, exists)
			},
		},
		{
			name: "no rewrite for nil Option map",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{},
			},
			expected: false,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Nil(t, sel.RankOption.Option)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := rewriteAutoModeToPre(tt.stmt)
			assert.Equal(t, tt.expected, result)
			if tt.validate != nil {
				tt.validate(t, tt.stmt)
			}
		})
	}
}

func TestRewriteAutoModeToPre_ExplainStmts(t *testing.T) {
	// Test that rewrite works through ExplainStmt wrapper
	innerSelect := &tree.Select{
		RankOption: &tree.RankOption{
			Option: map[string]string{"mode": "auto"},
		},
	}
	explainStmt := tree.NewExplainStmt(innerSelect, "text")

	result := rewriteAutoModeToPre(explainStmt)
	assert.True(t, result)
	assert.Equal(t, "pre", innerSelect.RankOption.Option["mode"])
}

func TestRewriteAutoModeToPre_ExplainAnalyze(t *testing.T) {
	innerSelect := &tree.Select{
		RankOption: &tree.RankOption{
			Option: map[string]string{"mode": "auto"},
		},
	}
	explainAnalyze := tree.NewExplainAnalyze(innerSelect, "text")

	result := rewriteAutoModeToPre(explainAnalyze)
	assert.True(t, result)
	assert.Equal(t, "pre", innerSelect.RankOption.Option["mode"])
}

func TestRewriteAutoModeToPre_Insert(t *testing.T) {
	// Test INSERT ... SELECT with mode=auto
	innerSelect := &tree.Select{
		RankOption: &tree.RankOption{
			Option: map[string]string{"mode": "auto"},
		},
	}
	insertStmt := &tree.Insert{
		Rows: innerSelect,
	}

	result := rewriteAutoModeToPre(insertStmt)
	assert.True(t, result)
	assert.Equal(t, "pre", innerSelect.RankOption.Option["mode"])
}

func TestRewriteAutoModeToPre_Replace(t *testing.T) {
	// Test REPLACE ... SELECT with mode=auto
	innerSelect := &tree.Select{
		RankOption: &tree.RankOption{
			Option: map[string]string{"mode": "auto"},
		},
	}
	replaceStmt := &tree.Replace{
		Rows: innerSelect,
	}

	result := rewriteAutoModeToPre(replaceStmt)
	assert.True(t, result)
	assert.Equal(t, "pre", innerSelect.RankOption.Option["mode"])
}

func TestRewriteAutoModeToPre_NilStatement(t *testing.T) {
	result := rewriteAutoModeToPre(nil)
	assert.False(t, result)
}

func TestRewriteAutoModeToPre_UnsupportedStatement(t *testing.T) {
	// CreateTable should not be affected
	createTable := &tree.CreateTable{}
	result := rewriteAutoModeToPre(createTable)
	assert.False(t, result)
}

// ============================================================================
// Tests for forceModePre
// ============================================================================

func TestForceModePre_Select(t *testing.T) {
	tests := []struct {
		name     string
		stmt     tree.Statement
		expected bool
		validate func(t *testing.T, stmt tree.Statement)
	}{
		{
			name:     "force mode on select with nil RankOption",
			stmt:     &tree.Select{},
			expected: true,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				require.NotNil(t, sel.RankOption)
				assert.Equal(t, "pre", sel.RankOption.Option["mode"])
			},
		},
		{
			name: "force mode on select with empty Option",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{},
			},
			expected: true,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "pre", sel.RankOption.Option["mode"])
			},
		},
		{
			name: "force mode overwrites existing mode=post",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{"mode": "post"},
				},
			},
			expected: true,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "pre", sel.RankOption.Option["mode"])
			},
		},
		{
			name: "force mode preserves other options",
			stmt: &tree.Select{
				RankOption: &tree.RankOption{
					Option: map[string]string{"mode": "post", "other": "value"},
				},
			},
			expected: true,
			validate: func(t *testing.T, stmt tree.Statement) {
				sel := stmt.(*tree.Select)
				assert.Equal(t, "pre", sel.RankOption.Option["mode"])
				assert.Equal(t, "value", sel.RankOption.Option["other"])
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := forceModePre(tt.stmt)
			assert.Equal(t, tt.expected, result)
			if tt.validate != nil {
				tt.validate(t, tt.stmt)
			}
		})
	}
}

func TestForceModePre_ExplainStmts(t *testing.T) {
	innerSelect := &tree.Select{}
	explainStmt := tree.NewExplainStmt(innerSelect, "text")

	result := forceModePre(explainStmt)
	assert.True(t, result)
	require.NotNil(t, innerSelect.RankOption)
	assert.Equal(t, "pre", innerSelect.RankOption.Option["mode"])
}

func TestForceModePre_Insert(t *testing.T) {
	innerSelect := &tree.Select{}
	insertStmt := &tree.Insert{
		Rows: innerSelect,
	}

	result := forceModePre(insertStmt)
	assert.True(t, result)
	require.NotNil(t, innerSelect.RankOption)
	assert.Equal(t, "pre", innerSelect.RankOption.Option["mode"])
}

func TestForceModePre_NilStatement(t *testing.T) {
	result := forceModePre(nil)
	assert.False(t, result)
}

func TestForceModePre_NilRows(t *testing.T) {
	insertStmt := &tree.Insert{
		Rows: nil,
	}
	result := forceModePre(insertStmt)
	assert.False(t, result)
}

// ============================================================================
// Tests for rewriteAutoModeInSelect
// ============================================================================

func TestRewriteAutoModeInSelect_NilSelect(t *testing.T) {
	result := rewriteAutoModeInSelect(nil)
	assert.False(t, result)
}

// ============================================================================
// Tests for isAdaptiveVectorSearch
// ============================================================================

func TestIsAdaptiveVectorSearch(t *testing.T) {
	c := &Compile{}

	tests := []struct {
		name     string
		qry      *plan.Query
		expected bool
	}{
		{
			name:     "nil query",
			qry:      nil,
			expected: false,
		},
		{
			name: "no nodes",
			qry: &plan.Query{
				Nodes: []*plan.Node{},
			},
			expected: false,
		},
		{
			name: "nodes without RankOption",
			qry: &plan.Query{
				Nodes: []*plan.Node{
					{NodeType: plan.Node_TABLE_SCAN},
					{NodeType: plan.Node_SORT},
				},
			},
			expected: false,
		},
		{
			name: "node with RankOption but mode is not auto",
			qry: &plan.Query{
				Nodes: []*plan.Node{
					{
						NodeType:   plan.Node_SORT,
						RankOption: &plan.RankOption{Mode: "post"},
					},
				},
			},
			expected: false,
		},
		{
			name: "node with RankOption mode=pre",
			qry: &plan.Query{
				Nodes: []*plan.Node{
					{
						NodeType:   plan.Node_SORT,
						RankOption: &plan.RankOption{Mode: "pre"},
					},
				},
			},
			expected: false,
		},
		{
			name: "node with RankOption mode=auto",
			qry: &plan.Query{
				Nodes: []*plan.Node{
					{
						NodeType:   plan.Node_SORT,
						RankOption: &plan.RankOption{Mode: "auto"},
					},
				},
			},
			expected: true,
		},
		{
			name: "multiple nodes, one with mode=auto",
			qry: &plan.Query{
				Nodes: []*plan.Node{
					{NodeType: plan.Node_TABLE_SCAN},
					{
						NodeType:   plan.Node_SORT,
						RankOption: &plan.RankOption{Mode: "auto"},
					},
					{NodeType: plan.Node_PROJECT},
				},
			},
			expected: true,
		},
		{
			name: "node with empty RankOption",
			qry: &plan.Query{
				Nodes: []*plan.Node{
					{
						NodeType:   plan.Node_SORT,
						RankOption: &plan.RankOption{},
					},
				},
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := c.isAdaptiveVectorSearch(tt.qry)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// ============================================================================
// Tests for recursive rewrite functions
// ============================================================================

func TestRewriteAutoModeToPre_Complex(t *testing.T) {
	// 1. Test UnionClause
	unionSelect := &tree.Select{
		Select: &tree.UnionClause{
			Left: &tree.Select{
				RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
			},
			Right: &tree.Select{
				RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
			},
			Type: tree.UNION,
		},
	}
	assert.True(t, rewriteAutoModeToPre(unionSelect))
	left := unionSelect.Select.(*tree.UnionClause).Left.(*tree.Select)
	right := unionSelect.Select.(*tree.UnionClause).Right.(*tree.Select)
	assert.Equal(t, "pre", left.RankOption.Option["mode"])
	assert.Equal(t, "pre", right.RankOption.Option["mode"])

	// 2. Test Subquery in FROM clause (AliasedTableExpr -> Subquery)
	subquerySelect := &tree.Select{
		Select: &tree.SelectClause{
			From: &tree.From{
				Tables: []tree.TableExpr{
					&tree.AliasedTableExpr{
						Expr: &tree.Subquery{
							Select: &tree.Select{
								RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
							},
						},
					},
				},
			},
		},
	}
	assert.True(t, rewriteAutoModeToPre(subquerySelect))
	tbl := subquerySelect.Select.(*tree.SelectClause).From.Tables[0].(*tree.AliasedTableExpr)
	inner := tbl.Expr.(*tree.Subquery).Select.(*tree.Select)
	assert.Equal(t, "pre", inner.RankOption.Option["mode"])

	// 3. Test JoinTableExpr
	joinSelect := &tree.Select{
		Select: &tree.SelectClause{
			From: &tree.From{
				Tables: []tree.TableExpr{
					&tree.JoinTableExpr{
						Left: &tree.AliasedTableExpr{
							Expr: &tree.Subquery{
								Select: &tree.Select{
									RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
								},
							},
						},
						Right: &tree.AliasedTableExpr{
							Expr: &tree.Subquery{
								Select: &tree.Select{
									RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
								},
							},
						},
						JoinType: tree.JOIN_TYPE_INNER,
					},
				},
			},
		},
	}
	assert.True(t, rewriteAutoModeToPre(joinSelect))
	jt := joinSelect.Select.(*tree.SelectClause).From.Tables[0].(*tree.JoinTableExpr)
	leftSub := jt.Left.(*tree.AliasedTableExpr).Expr.(*tree.Subquery).Select.(*tree.Select)
	rightSub := jt.Right.(*tree.AliasedTableExpr).Expr.(*tree.Subquery).Select.(*tree.Select)
	assert.Equal(t, "pre", leftSub.RankOption.Option["mode"])
	assert.Equal(t, "pre", rightSub.RankOption.Option["mode"])

	// 4. Test ParenSelect and ParenTableExpr
	parenSelect := &tree.Select{
		Select: &tree.ParenSelect{
			Select: &tree.Select{
				Select: &tree.SelectClause{
					From: &tree.From{
						Tables: []tree.TableExpr{
							&tree.ParenTableExpr{
								Expr: &tree.AliasedTableExpr{
									Expr: &tree.Subquery{
										Select: &tree.Select{
											RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	assert.True(t, rewriteAutoModeToPre(parenSelect))
	innerParen := parenSelect.Select.(*tree.ParenSelect).Select.Select.(*tree.SelectClause)
	innerTable := innerParen.From.Tables[0].(*tree.ParenTableExpr).Expr.(*tree.AliasedTableExpr)
	finalInner := innerTable.Expr.(*tree.Subquery).Select.(*tree.Select)
	assert.Equal(t, "pre", finalInner.RankOption.Option["mode"])
}

func TestForceModePre_EdgeCases(t *testing.T) {
	// explain wrappers
	assert.True(t, forceModePre(tree.NewExplainPhyPlan(&tree.Select{}, "text")))

	// ExplainFor usually has nil statement in NewExplainFor, so it returns false
	assert.False(t, forceModePre(tree.NewExplainFor("text", 1)))

	// unsupported
	assert.False(t, forceModePre(&tree.ShowDatabases{}))

	// ExplainStmt through unsupported
	assert.False(t, forceModePre(tree.NewExplainStmt(&tree.ShowDatabases{}, "text")))
}

func TestRewriteAutoModeInTableExpr_StatementSource(t *testing.T) {
	stmtSource := &tree.StatementSource{
		Statement: &tree.Select{
			RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
		},
	}
	assert.True(t, rewriteAutoModeInTableExpr(stmtSource))
	assert.Equal(t, "pre", stmtSource.Statement.(*tree.Select).RankOption.Option["mode"])
}

func TestRewriteAutoModeInTableExpr_ApplyTableExpr(t *testing.T) {
	applyExpr := &tree.ApplyTableExpr{
		Left: &tree.AliasedTableExpr{
			Expr: &tree.Subquery{
				Select: &tree.Select{
					RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
				},
			},
		},
		Right: &tree.AliasedTableExpr{
			Expr: &tree.Subquery{
				Select: &tree.Select{
					RankOption: &tree.RankOption{Option: map[string]string{"mode": "auto"}},
				},
			},
		},
	}
	assert.True(t, rewriteAutoModeInTableExpr(applyExpr))
	left := applyExpr.Left.(*tree.AliasedTableExpr).Expr.(*tree.Subquery).Select.(*tree.Select)
	right := applyExpr.Right.(*tree.AliasedTableExpr).Expr.(*tree.Subquery).Select.(*tree.Select)
	assert.Equal(t, "pre", left.RankOption.Option["mode"])
	assert.Equal(t, "pre", right.RankOption.Option["mode"])
}

func TestHasUnresolvedFullTextPlannerPaths(t *testing.T) {
	for _, tc := range []struct {
		sql        string
		unresolved bool
	}{
		{"select empno from constraint_test.emp where ename = 'hello'", false},
		{"select empno from constraint_test.emp where match(ename) against('hello')", true},
		{"select empno from constraint_test.emp order by match(ename) against('hello')", true},
		{"select l.empno from constraint_test.emp l join constraint_test.emp r on match(l.ename) against('hello')", true},
		{"select count(*) from constraint_test.emp group by match(ename) against('hello')", true},
		{"select max(match(ename) against('hello')) from constraint_test.emp", true},
		{"select row_number() over (order by match(ename) against('hello')) from constraint_test.emp", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			ctx := plan2.NewMockOptimizer(true).CurrentContext()
			ctx.GetProcess().SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return "BM25", nil })
			stmts, err := mysql.Parse(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			built, err := plan2.BuildPlan(ctx, stmts[0], false)
			require.NoError(t, err)
			require.Equal(t, tc.unresolved, hasUnresolvedFullText(built.GetQuery()))
		})
	}
}

func TestHasUnresolvedFullTextReachability(t *testing.T) {
	call := func(name string, args ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name}, Args: args,
		}}}
	}
	match := call("fulltext_match")
	score := call("round", call("fulltext_match_score"))
	q := &plan.Query{
		Steps: []int32{0, 2},
		Nodes: []*plan.Node{
			{NodeType: plan.Node_SINK_SCAN, SourceStep: []int32{1}},
			{NodeType: plan.Node_FILTER, FilterList: []*plan.Expr{match}},
			{NodeType: plan.Node_PROJECT, Children: []int32{3, 3}},
			{NodeType: plan.Node_FUNCTION_SCAN, TblFuncExprList: []*plan.Expr{call("fulltext2_search")}},
		},
	}
	// Rewriting can leave an orphan filter and source table metadata.
	q.Nodes[3].TableDef = &plan.TableDef{Cols: []*plan.ColDef{{Default: &plan.Default{Expr: match}}}}
	require.False(t, hasUnresolvedFullText(q))
	q.Nodes[3].ProjectList = []*plan.Expr{score}
	require.True(t, hasUnresolvedFullText(q))
	q.Nodes[3].ProjectList = nil
	q.Nodes[2].Children = []int32{1}
	require.True(t, hasUnresolvedFullText(q))

	for _, node := range []*plan.Node{
		{OnList: []*plan.Expr{{Expr: &plan.Expr_List{List: &plan.ExprList{List: []*plan.Expr{match}}}}}},
		{SingleJoinDistinctKey: score},
		{IndexReaderParam: &plan.IndexReaderParam{DistRange: &plan.DistRange{LowerBound: score}}},
		{RuntimeFilterProbeList: []*plan.RuntimeFilterSpec{{Expr: match}}},
		{RuntimeFilterBuildList: []*plan.RuntimeFilterSpec{{BuildExpr: score}}},
		{RowsetData: &plan.RowsetData{Cols: []*plan.ColData{{Data: []*plan.RowsetExpr{{Expr: match}}}}}},
	} {
		require.True(t, nodeContainsUnresolvedFullText(node))
	}
}

func TestMarkInsertTableScansNotLockMetaDoesNotMutateWriteTarget(t *testing.T) {
	targetRef := &plan.ObjectRef{SchemaName: "db", ObjName: "target"}
	sourceRef := &plan.ObjectRef{SchemaName: "db", ObjName: "source"}
	indexRef := &plan.ObjectRef{SchemaName: "db", ObjName: "__mo_index_unique_target"}
	indexScan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: indexRef}
	targetScan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: targetRef}
	sourceScan := &plan.Node{NodeType: plan.Node_TABLE_SCAN, ObjRef: sourceRef}
	write := &plan.Node{
		NodeType: plan.Node_MULTI_UPDATE,
		UpdateCtxList: []*plan.UpdateCtx{{
			ObjRef: targetRef,
		}, {
			ObjRef: indexRef,
		}},
	}
	query := &plan.Query{Nodes: []*plan.Node{
		targetScan,
		indexScan,
		sourceScan,
		{NodeType: plan.Node_TABLE_SCAN},
		write,
	}}

	markInsertTableScansNotLockMeta(query)

	require.NotSame(t, targetRef, targetScan.ObjRef)
	require.NotSame(t, indexRef, indexScan.ObjRef)
	require.True(t, indexScan.ObjRef.NotLockMeta)
	require.False(t, indexRef.NotLockMeta)
	require.Same(t, indexRef, write.UpdateCtxList[1].ObjRef)
	require.NotSame(t, sourceRef, sourceScan.ObjRef)
	require.True(t, targetScan.ObjRef.NotLockMeta)
	require.True(t, sourceScan.ObjRef.NotLockMeta)
	require.False(t, targetRef.NotLockMeta)
	require.False(t, sourceRef.NotLockMeta)
	require.Same(t, targetRef, write.UpdateCtxList[0].ObjRef)

	c := &Compile{needLockMeta: true, lockMeta: NewLockMeta()}
	c.appendMetaTables(targetScan.ObjRef)
	c.appendMetaTables(indexScan.ObjRef)
	c.appendMetaTables(write.UpdateCtxList[1].ObjRef)
	c.appendMetaTables(sourceScan.ObjRef)
	c.appendMetaTables(write.UpdateCtxList[0].ObjRef)
	require.Equal(t, map[metaTableKey]struct{}{
		{database: "db", table: "target"}:                   {},
		{database: "db", table: "__mo_index_unique_target"}: {},
	}, c.lockMeta.metaTables)
}

func newFoundRowsTestCompile(t *testing.T) *Compile {
	c := NewMockCompile(t)
	c.anal = &AnalyzeModule{curNodeIdx: 1, isFirst: true}
	c.isPrepare = true
	c.counterSet = &perfcounter.CounterSet{}
	return c
}

func newFoundRowsLeaf(c *Compile) *Scope {
	return &Scope{
		Magic:    Normal,
		NodeInfo: engine.Node{Mcpu: 1},
		Proc:     c.proc.NewNoContextChildProc(0),
	}
}

func freeFoundRowsScope(c *Compile, scope *Scope) {
	scope.FreeOperator(c)
	scope.release()
	c.proc.Free()
}

func TestFoundRowsOwnerBoundaries(t *testing.T) {
	limit := plan2.MakePlan2Uint64ConstExprWithType(2)
	page := &plan.Node{NodeType: plan.Node_SORT, Limit: limit}
	scalar := &plan.Node{NodeType: plan.Node_PROJECT, Limit: limit}
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SINGLE, Children: []int32{0, 1}}
	query := &plan.Query{Nodes: []*plan.Node{page, scalar, join,
		{NodeType: plan.Node_PROJECT, Children: []int32{2}},
		{NodeType: plan.Node_SORT, Children: []int32{3}}},
		Steps: []int32{1, 4}}
	stmt := sqlCalcFoundRowsTestStatement()
	stmt.Limit = &tree.Limit{Count: tree.NewNumVal(int64(2), "2", false, tree.P_int64)}
	c := &Compile{stmt: stmt}
	require.Same(t, page, c.selectFoundRowsOwnerNode(query))
	page.Limit = nil
	require.Nil(t, c.selectFoundRowsOwnerNode(query), "never count the scalar subquery")
	page.Limit = limit
	for _, boundary := range []plan.Node_NodeType{plan.Node_UNION, plan.Node_UNION_ALL, plan.Node_SINK_SCAN} {
		join.NodeType = boundary
		require.Nil(t, c.selectFoundRowsOwnerNode(query), "set arms and materialized producers own their pages")
	}
}
