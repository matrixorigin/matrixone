// Copyright 2021 - 2022 Matrix Origin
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

import "github.com/matrixorigin/matrixone/pkg/common/reuse"

func init() {
	reuse.CreatePool[Replace](
		func() *Replace { return &Replace{} },
		func(r *Replace) { r.reset() },
		reuse.DefaultOptions[Replace](), //.
	) //WithEnableChecker()
}

// the REPLACE statement.
type Replace struct {
	statementImpl
	Table              TableExpr
	TargetDatabaseName Identifier
	TargetTableName    Identifier
	PartitionNames     IdentifierList
	Columns            IdentifierList
	ColumnNames        []*UnresolvedName
	Rows               *Select
	Returning          SelectExprs
	// IsSetFormat marks the `REPLACE ... SET col = expr` form. The parser
	// lowers it to the same Columns + ValuesClause shape as the VALUES form,
	// so this flag is needed to keep the SET-only semantics where an RHS
	// column reference is evaluated as DEFAULT(col), matching MySQL.
	IsSetFormat bool
}

func (node *Replace) Format(ctx *FmtCtx) {
	ctx.WriteString("replace into ")
	node.Table.Format(ctx)

	if node.PartitionNames != nil {
		ctx.WriteString(" partition(")
		node.PartitionNames.Format(ctx)
		ctx.WriteByte(')')
	}

	if node.IsSetFormat {
		ctx.WriteString(" set ")
		values := node.Rows.Select.(*ValuesClause).Rows[0]
		for i, value := range values {
			if i > 0 {
				ctx.WriteString(", ")
			}
			node.ColumnNames[i].Format(ctx)
			ctx.WriteString(" = ")
			value.Format(ctx)
		}
	} else {
		if node.ColumnNames != nil {
			ctx.WriteString(" (")
			formatUnresolvedNames(ctx, node.ColumnNames)
			ctx.WriteByte(')')
		} else if node.Columns != nil {
			ctx.WriteString(" (")
			node.Columns.Format(ctx)
			ctx.WriteByte(')')
		}
		if node.Rows != nil {
			ctx.WriteByte(' ')
			node.Rows.Format(ctx)
		}
	}
	if len(node.Returning) > 0 {
		ctx.WriteString(" returning ")
		node.Returning.Format(ctx)
	}
}

func (node *Replace) HasReturning() bool { return len(node.Returning) > 0 }

func (node *Replace) GetStatementType() string { return "Replace" }
func (node *Replace) GetQueryType() string     { return QueryTypeDML }

func NewReplace(t TableExpr, c IdentifierList, r *Select, p IdentifierList) *Replace {
	replace := reuse.Alloc[Replace](nil)
	replace.Table = t
	replace.Columns = c
	replace.Rows = r
	replace.PartitionNames = p
	return replace
}

func (node *Replace) Free() {
	reuse.Free[Replace](node, nil)
}

func (node *Replace) reset() {
	// if node.Rows != nil {
	// node.Rows.Free()
	// }
	*node = Replace{}
}

func (node Replace) TypeName() string { return "tree.Replace" }
