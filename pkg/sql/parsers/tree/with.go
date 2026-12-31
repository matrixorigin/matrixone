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

package tree

type With struct {
	statementImpl
	IsRecursive bool
	CTEs        []*CTE
}

func (node *With) Format(ctx *FmtCtx) {
	ctx.WriteString("with ")
	if node.IsRecursive {
		ctx.WriteString("recursive ")
	}
	prefix := ""
	for _, cte := range node.CTEs {
		ctx.WriteString(prefix)
		cte.Format(ctx)
		prefix = ", "
	}
}
func (node *With) GetStatementType() string { return "With" }
func (node *With) GetQueryType() string     { return QueryTypeDQL }

type CTE struct {
	Name *AliasClause
	Stmt Statement

	// DedupKeys holds the positions of the columns by which a recursive UNION
	// DISTINCT compares rows; empty compares the whole row. The first row of a
	// key is kept. Only the planner sets it, on CTEs it generates, and it is
	// deliberately not formatted as SQL. Such a CTE is not limited by
	// cte_max_recursion_depth: the planner makes sure it ends.
	DedupKeys []int32
}

func (node *CTE) Format(ctx *FmtCtx) {
	if ctx.visitQueryAlias != nil {
		ctx.visitQueryAlias(node.Stmt, node.Name)
	}
	node.Name.Format(ctx)
	ctx.WriteString(" as (")
	node.Stmt.Format(ctx)
	ctx.WriteString(")")
}
