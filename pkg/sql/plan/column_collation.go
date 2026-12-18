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
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func textColumnCollationScale(name string) (int32, bool) {
	switch name {
	case "", "utf8mb4_bin":
		return types.UTF8MB4BinColumnScale, true
	case "utf8_bin", "utf8_general_ci", "utf8_unicode_ci",
		"utf8mb3_bin", "utf8mb3_general_ci", "utf8mb3_unicode_ci",
		"utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci":
		// The declaration lives in rel_createsql. The released COLUMNS view
		// only reads text selectors 0 and 1.
		return 0, true
	default:
		return 0, false
	}
}

// CREATE accepts text collation declarations independently of the names
// represented by a released storage selector. Render either kind for replay.
func declaredTextColumnCollationClause(typ *Type, name, redundant string) string {
	if name == "" || !supportsColumnCharset(typ) {
		return ""
	}
	prefix := ""
	if strings.HasPrefix(name, "utf8mb4_") {
		prefix = " CHARACTER SET utf8mb4"
	}
	if _, supported := textColumnCollationScale(name); !supported {
		name = sqlquote.Ident(name)
	} else if strings.EqualFold(name, redundant) {
		return ""
	}
	return prefix + " COLLATE " + name
}

func columnCollationAttribute(attrs []tree.ColumnAttribute) string {
	var name string
	for _, attr := range attrs {
		if collate, ok := attr.(*tree.AttributeCollate); ok {
			name = strings.ToLower(collate.Collate)
		}
	}
	return name
}

// declaredColumnCollations reads display and replay metadata without changing
// the released encoding of column types in mo_columns.
func declaredColumnCollations(ctx context.Context, table *TableDef) (map[string]string, enumDDLDefault) {
	if table == nil {
		return nil, enumDDLDefault{}
	}
	sql := strings.ToLower(table.Createsql)
	if !strings.Contains(sql, "collate") && !strings.Contains(sql, "like") &&
		!strings.Contains(sql, "charset") && !strings.Contains(sql, "character") {
		return nil, enumDDLDefault{}
	}
	var stmt tree.Statement
	for _, mode := range [...]string{"", "ANSI_QUOTES", "NO_BACKSLASH_ESCAPES", "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"} {
		parsed, err := parsers.ParseOneWithSQLMode(ctx, dialect.MYSQL, table.Createsql, 1, mode)
		if err == nil {
			stmt = parsed
			break
		}
	}
	if stmt == nil {
		return nil, enumDDLDefault{}
	}
	defer stmt.Free()
	create, ok := stmt.(*tree.CreateTable)
	if !ok {
		return nil, enumDDLDefault{}
	}

	declared, tableDefault := createColumnCollations(create)
	if create.IsAsLike {
		// Older CREATE LIKE statements retain the source default separately.
		if fallback := table.EnumUnsupportedDefault; fallback != nil {
			tableDefault = enumDDLDefault{charset: fallback.Charset, collation: fallback.Collation}
		} else {
			tableDefault.collation = types.EnumCollationName(table.DefaultCharset)
		}
	}
	return declared, tableDefault
}

func createColumnCollations(create *tree.CreateTable) (map[string]string, enumDDLDefault) {
	tableDefault := enumCreateTableDefault(create.Options)
	tableDefault.collation = strings.ToLower(tableDefault.collation)
	var declared map[string]string
	for _, def := range create.Defs {
		if col, ok := def.(*tree.ColumnTableDef); ok {
			if name := columnCollationAttribute(col.Attributes); name != "" {
				if declared == nil {
					declared = make(map[string]string)
				}
				declared[col.Name.ColName()] = name
			}
		}
	}
	return declared, tableDefault
}
