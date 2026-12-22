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
	return selectStatementHasSQLCalcFoundRows(stmt)
}

// Only parentheses can move the outer page inside another SELECT.
// In particular, a set arm's own page is never the result page.
func resultPagination(stmt tree.Statement) *tree.Limit {
	sel, _ := stmt.(*tree.Select)
	for sel != nil {
		if sel.Limit != nil {
			return sel.Limit
		}
		paren, ok := sel.Select.(*tree.ParenSelect)
		if !ok {
			break
		}
		sel = paren.Select
	}
	return nil
}

func statementHasSQLCalcFoundRowsPagination(stmt tree.Statement) bool {
	return resultPagination(stmt) != nil && statementHasSQLCalcFoundRows(stmt)
}

func selectStatementHasSQLCalcFoundRows(stmt tree.SelectStatement) bool {
	clause := tree.LeftmostSelectClause(stmt)
	return clause != nil && clause.Option&tree.QuerySpecOptionSqlCalcFoundRows != 0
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
	if qry == nil {
		return nil
	}
	// A delayed correlated projection can restore order above a scalar
	// join. Follow its driving input only, never the scalar side, a set
	// arm or a materialized CTE producer. Bound malformed cyclic plans.
	for depth := 0; depth < len(qry.Nodes) && rootID >= 0 && int(rootID) < len(qry.Nodes); depth++ {
		node := qry.Nodes[rootID]
		if node == nil {
			return nil
		}
		if node.Limit != nil || node.Offset != nil {
			return node
		}
		if len(node.Children) == 0 {
			return nil
		}
		switch node.NodeType {
		case plan.Node_PROJECT, plan.Node_SORT:
		case plan.Node_JOIN:
			if node.JoinType != plan.Node_LEFT && node.JoinType != plan.Node_SINGLE && node.JoinType != plan.Node_MARK {
				return nil
			}
		default:
			return nil
		}
		rootID = node.Children[0]
	}
	return nil
}
