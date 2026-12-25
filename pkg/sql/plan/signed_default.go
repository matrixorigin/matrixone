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

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// signedNumericDefaultOrigin accepts one sign directly on a numeric token.
// Do not unwrap ParenExpr: DEFAULT (-1) is an expression even after folding.
func signedNumericDefaultOrigin(expr tree.Expr) string {
	sign, ok := expr.(*tree.UnaryExpr)
	if !ok || (sign.Op != tree.UNARY_PLUS && sign.Op != tree.UNARY_MINUS) {
		return ""
	}
	num, ok := sign.Expr.(*tree.NumVal)
	if !ok || num.String() == "" {
		return ""
	}
	switch num.ValType {
	case tree.P_int64, tree.P_uint64, tree.P_decimal, tree.P_float64:
		return sign.Op.ToString() + num.String()
	}
	return ""
}

// Older writers stored the same (-1) and folded value for DEFAULT -1 and
// DEFAULT (-1). COPY can replace the physical table, and an in-place
// MODIFY can change a default without changing the original CREATE SQL.
// Only trust the original schema, matching by the declaration's Seqnum.
// Keep the catalog's typed value and detach only the changed metadata.
func recoverLegacySignedDefaults(ctx context.Context, table *plan.TableDef) {
	if table.Version != 0 || !hasAuthoritativeLegacyCreate(table) || table.Createsql == "" {
		return
	}
	var origins []signedDefaultDeclaration
	owned := false
	for i, col := range table.Cols {
		origin := col.GetDefault().GetOriginString()
		if len(origin) < 4 || origin[0] != '(' || (origin[1] != '-' && origin[1] != '+') ||
			origin[len(origin)-1] != ')' || col.Hidden || col.Default.Expr == nil {
			continue
		}
		if origins == nil {
			origins = legacySignedDefaultOrigins(ctx, table.Createsql)
			if len(origins) == 0 {
				return
			}
		}
		if int(col.Seqnum) >= len(origins) {
			continue
		}
		decl := origins[col.Seqnum]
		if decl.literal != origin[1:len(origin)-1] || !strings.EqualFold(decl.name, col.Name) {
			continue
		}
		if !owned {
			table.Cols = slices.Clone(table.Cols)
			owned = true
		}
		column, def := *col, *col.Default
		def.OriginString = decl.literal
		column.Default = &def
		table.Cols[i] = &column
	}
}

type signedDefaultDeclaration struct {
	name, literal string
}

// Only quoting and escaping can change the column boundaries and the
// presence of parentheses around a signed number. Require agreement across
// successful readings when the stored SQL contains those delimiters.
func legacySignedDefaultOrigins(ctx context.Context, sql string) []signedDefaultDeclaration {
	modes := []string{""}
	if strings.ContainsAny(sql, "\\\"") {
		modes = append(modes, "ANSI_QUOTES", "NO_BACKSLASH_ESCAPES", "ANSI_QUOTES,NO_BACKSLASH_ESCAPES")
	}
	var origins []signedDefaultDeclaration
	for _, mode := range modes {
		stmt, err := mysql.ParseOneWithSQLMode(ctx, sql, 1, mode)
		if err != nil {
			continue
		}
		create, ok := stmt.(*tree.CreateTable)
		if !ok || create.IsAsSelect || create.IsAsLike {
			stmt.Free()
			return nil
		}
		found := make([]signedDefaultDeclaration, 0, len(create.Defs))
		for _, def := range create.Defs {
			col, ok := def.(*tree.ColumnTableDef)
			if !ok {
				continue
			}
			var literal string
			for _, attr := range col.Attributes {
				if d, ok := attr.(*tree.AttributeDefault); ok {
					literal = signedNumericDefaultOrigin(d.Expr)
					break
				}
			}
			found = append(found, signedDefaultDeclaration{name: col.Name.ColName(), literal: literal})
		}
		stmt.Free()
		if origins != nil && !slices.Equal(origins, found) {
			return nil
		}
		origins = found
	}
	return origins
}
