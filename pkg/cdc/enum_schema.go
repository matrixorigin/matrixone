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

package cdc

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// A SQL sink sends stored ENUM ordinals. Verify their meaning once at sink
// initialization, including when CREATE TABLE IF NOT EXISTS found a table.
func validateSinkEnumSchema(ctx context.Context, db *sql.DB, database, table string, def *plan.TableDef, isMO bool) error {
	type enumSpec struct {
		members   types.EnumMembers
		collation uint32
	}
	expected := make(map[string]enumSpec)
	for _, col := range def.Cols {
		if col == nil || col.Typ.Id != int32(types.T_enum) {
			continue
		}
		if _, internal := catalog.InternalColumns[col.Name]; internal {
			continue
		}
		if err := types.ValidateEnumCollation(col.Typ.EnumCollation); err != nil {
			return err
		}
		members, err := types.DecodeEnumMembers(col.Typ.Enumvalues, col.Typ.EnumEncoding)
		if err != nil {
			return err
		}
		expected[strings.ToLower(col.Name)] = enumSpec{members: members, collation: col.Typ.EnumCollation}
	}
	if len(expected) == 0 {
		return nil
	}

	rows, err := db.QueryContext(ctx, "SELECT COLUMN_NAME, COLUMN_TYPE, COLLATION_NAME FROM information_schema.columns WHERE table_schema = ? AND table_name = ?", database, table)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name, columnType string
		var collation sql.NullString
		if err := rows.Scan(&name, &columnType, &collation); err != nil {
			return err
		}
		key := strings.ToLower(name)
		spec, ok := expected[key]
		if !ok {
			continue
		}
		// Released MO metadata renders a legacy singleton empty domain as
		// bare ENUM because its serialized member payload is empty.
		legacyEmpty := isMO && spec.collation == types.EnumCollationLegacy && len(spec.members) == 1 && spec.members[0] == "" && strings.EqualFold(strings.TrimSpace(columnType), "enum")
		if !legacyEmpty {
			stmt, err := mysql.ParseOne(ctx, "create table t(e "+columnType+")", 1)
			if err != nil {
				return moerr.NewInvalidInputf(ctx, "CDC sink ENUM column %q has an invalid type", name)
			}
			decl, ok := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef).Type.(*tree.T)
			if !ok || decl.InternalType.Oid != uint32(defines.MYSQL_TYPE_ENUM) {
				stmt.Free()
				return moerr.NewInvalidInputf(ctx, "CDC sink column %q is not ENUM", name)
			}
			matches := slices.Equal(spec.members, decl.InternalType.EnumValues)
			stmt.Free()
			if !matches {
				return moerr.NewInvalidInputf(ctx, "CDC sink ENUM column %q has different ordered members", name)
			}
		}
		// Legacy identity has no SQL spelling. Keep its existing sink support:
		// identical ordered domains preserve stored ordinals even if the sink's
		// own assignments follow its collation.
		if spec.collation != types.EnumCollationLegacy &&
			(!collation.Valid || !strings.EqualFold(collation.String, types.EnumCollationName(spec.collation))) {
			return moerr.NewInvalidInputf(ctx, "CDC sink ENUM column %q has a different collation", name)
		}
		delete(expected, key)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(expected) != 0 {
		return moerr.NewInvalidInput(ctx, "CDC sink is missing an ENUM column")
	}
	return nil
}
