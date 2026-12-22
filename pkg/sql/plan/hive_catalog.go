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

package plan

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/hive/hms"
	"github.com/matrixorigin/matrixone/pkg/sql/hivecatalog"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

// Rebind a private AST so PREPARE and retries always infer the current schema.
func bindHiveAlias(ctx CompilerContext, stmt *tree.CreateTable) (*tree.CreateTable, error) {
	auth, ok := ctx.(interface{ CanCreateHiveCatalogAlias() bool })
	if !ok || !auth.CanCreateHiveCatalogAlias() {
		return nil, moerr.NewInvalidInput(ctx.GetContext(), "creating Hive external table aliases requires the account admin role")
	}
	ref := *stmt.Param.HiveTable
	c, err := hivecatalog.Resolve(ctx.GetContext(), ctx.GetProcess(), ref.Catalog)
	if err != nil {
		return nil, err
	}
	table, err := hms.GetTable(ctx.GetContext(), c.Endpoint, ref.Database, ref.Table)
	if err != nil {
		return nil, err
	}
	ref.CatalogID = c.ID
	ref.AccountID, err = ctx.GetAccountId()
	if err != nil {
		return nil, err
	}
	out := *stmt
	param := *stmt.Param
	out.Param = &param
	param.ScanType = tree.S3
	param.Format = tree.PARQUET
	param.HiveTable = &ref
	param.HivePartitioning = true
	param.Tail = &tree.TailParameter{}
	out.Defs = nil
	for i, group := range [][]hms.Column{table.Columns, table.PartitionKeys} {
		for _, column := range group {
			if column.Name == catalog.Row_ID || column.Name == catalog.FakePrimaryKeyColName || column.Name == catalog.CPrimaryKeyColName || strings.ContainsRune(column.Name, 0) {
				return nil, moerr.NewInvalidInputf(ctx.GetContext(), "invalid or reserved Hive column name %q", column.Name)
			}
			typ := hiveSQLTypes[column.Type]
			if typ == nil {
				return nil, moerr.NewNotSupportedf(ctx.GetContext(), "Hive column type %s", column.Type)
			}
			// Give each definition its own type: the binder may apply column defaults.
			copyType := *typ
			out.Defs = append(out.Defs, &tree.ColumnTableDef{Name: tree.NewUnresolvedColName(column.Name), Type: &copyType})
			col := tree.HiveColumn{Name: column.Name, Type: column.Type}
			if i == 0 {
				ref.Columns = append(ref.Columns, col)
			} else {
				ref.PartitionKeys = append(ref.PartitionKeys, col)
				param.HivePartitionCols = append(param.HivePartitionCols, strings.ToLower(col.Name))
			}
		}
	}
	return &out, validateTableDefinitionIdentifiers(ctx.GetContext(), out.Defs)
}

var hiveSQLTypes = map[string]*tree.T{"boolean": tree.TYPE_BOOL, "tinyint": tree.TYPE_TINY, "smallint": tree.TYPE_SHORT, "int": tree.TYPE_LONG, "bigint": tree.TYPE_LONGLONG, "float": tree.TYPE_FLOAT, "double": tree.TYPE_DOUBLE, "string": tree.TYPE_TEXT, "date": tree.TYPE_DATE}
