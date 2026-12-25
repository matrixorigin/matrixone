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

package tree

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

// CollateExpr preserves an explicit COLLATE clause on a non-literal expression.
type CollateExpr struct {
	exprImpl
	Expr      Expr
	Collation string
}

func isCanonicalUnquotedCollation(name string) bool {
	switch strings.ToLower(name) {
	case "utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci", "utf8mb4_general_ci", "utf8mb4_bin",
		"utf8_unicode_ci", "utf8_general_ci", "utf8_bin",
		"utf8mb3_unicode_ci", "utf8mb3_general_ci", "utf8mb3_bin",
		"binary":
		return true
	default:
		return false
	}
}

func (node *CollateExpr) Format(ctx *FmtCtx) {
	_, parenthesized := node.Expr.(*ParenExpr)
	if !parenthesized {
		ctx.WriteByte('(')
	}
	node.Expr.Format(ctx)
	if !parenthesized {
		ctx.WriteByte(')')
	}
	ctx.WriteString(" collate ")
	if isCanonicalUnquotedCollation(node.Collation) {
		ctx.WriteString(node.Collation)
	} else {
		ctx.WriteString(sqlquote.StringWithMode(node.Collation, ctx.NoBackslashEscape()))
	}
}

func (node *CollateExpr) Accept(v Visitor) (Expr, bool) {
	newNode, skipChildren := v.Enter(node)
	if skipChildren {
		return v.Exit(newNode)
	}
	node = newNode.(*CollateExpr)
	if node.Expr != nil {
		child, ok := node.Expr.Accept(v)
		if !ok {
			return node, false
		}
		node.Expr = child
	}
	return v.Exit(node)
}
