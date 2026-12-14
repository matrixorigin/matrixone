// Copyright 2021 Matrix Origin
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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func statementHasSQLCalcFoundRows(stmt tree.Statement) bool {
	selectStmt, ok := stmt.(*tree.Select)
	if !ok || selectStmt == nil {
		return false
	}
	for selectStmt != nil {
		switch body := selectStmt.Select.(type) {
		case *tree.SelectClause:
			return body.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0
		case *tree.ParenSelect:
			selectStmt = body.Select
		case *tree.UnionClause:
			return selectStatementHasSQLCalcFoundRows(body.Left)
		default:
			return false
		}
	}
	return false
}

func statementHasSQLCalcFoundRowsPagination(stmt tree.Statement) bool {
	selectStmt, ok := stmt.(*tree.Select)
	if !ok || selectStmt == nil {
		return false
	}
	hasPagination := false
	for selectStmt != nil {
		hasPagination = hasPagination || selectStmt.Limit != nil
		switch body := selectStmt.Select.(type) {
		case *tree.SelectClause:
			return hasPagination && body.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0
		case *tree.ParenSelect:
			selectStmt = body.Select
		case *tree.UnionClause:
			return hasPagination && selectStatementHasSQLCalcFoundRows(body.Left)
		default:
			return false
		}
	}
	return false
}

func selectStatementHasSQLCalcFoundRows(stmt tree.SelectStatement) bool {
	switch stmt := stmt.(type) {
	case *tree.SelectClause:
		// The parser stores an unparenthesized UNION term as a bare clause.
		return stmt != nil && stmt.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0
	case *tree.UnionClause:
		return stmt != nil && selectStatementHasSQLCalcFoundRows(stmt.Left)
	case *tree.Select:
		return statementHasSQLCalcFoundRows(stmt)
	case *tree.ParenSelect:
		return statementHasSQLCalcFoundRows(stmt.Select)
	default:
		return false
	}
}

func (c *Compile) canUseLiteralLimitZeroFastPath(node *plan.Node) bool {
	return !c.ownsFoundRows(node) && plan2.HasLiteralZeroLimit(node)
}

func (c *Compile) ownsFoundRows(node *plan.Node) bool {
	return node != nil && node == c.foundRowsOwnerNode
}

// Look through projection wrappers only when the statement itself had
// pagination. A derived table's LIMIT remains part of the result semantics.
func (c *Compile) selectFoundRowsOwnerNode(qry *plan.Query) *plan.Node {
	if qry == nil || len(qry.Steps) == 0 || !statementHasSQLCalcFoundRowsPagination(c.stmt) {
		return nil
	}
	return findFoundRowsOwnerNode(qry, qry.Steps[len(qry.Steps)-1])
}

func findFoundRowsOwnerNode(qry *plan.Query, rootID int32) *plan.Node {
	if qry == nil || rootID < 0 || int(rootID) >= len(qry.Nodes) {
		return nil
	}

	queue := []int32{rootID}
	visited := make(map[int32]struct{})
	for len(queue) > 0 {
		nodeID := queue[0]
		queue = queue[1:]
		if _, ok := visited[nodeID]; ok || nodeID < 0 || int(nodeID) >= len(qry.Nodes) {
			continue
		}
		visited[nodeID] = struct{}{}

		node := qry.Nodes[nodeID]
		if node == nil {
			continue
		}
		if node.Limit != nil || node.Offset != nil {
			return node
		}
		queue = append(queue, node.Children...)
	}
	return nil
}
