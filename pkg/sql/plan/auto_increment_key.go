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
	"maps"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/defines"
	icebergsql "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	"github.com/matrixorigin/matrixone/pkg/sql/mongodb"
)

// autoIncrementTailColumns identifies visible auto-increment columns that
// participate in user keys but never lead one. Columns without a key remain
// valid, as do columns that lead one key and occur later in another.
func autoIncrementTailColumns(table *TableDef) map[string]struct{} {
	if table == nil || !tableHasAutoIncrementColumn(table) {
		return nil
	}

	// Each recorded column occurs in a user key. True means it leads at least
	// one key. A functional key part occupies its original position, but only
	// the hidden expression column appears in Parts.
	leading := make(map[string]bool)
	record := func(parts []string) {
		for position, part := range parts {
			if catalog.IsAlias(part) {
				continue // automatically appended primary-key payload
			}
			name := commonutil.EqualFoldKey(part)
			leading[name] = leading[name] || position == 0
		}
	}
	if pk := table.Pkey; pk != nil {
		if len(pk.Names) != 0 {
			record(pk.Names)
		} else if pk.PkeyColName != "" {
			record([]string{pk.PkeyColName})
		}
	}
	for _, index := range table.Indexes {
		if index != nil && catalog.IsRegularIndexAlgo(index.IndexAlgo) && !catalog.IsRTreeIndexAlgo(index.IndexAlgo) {
			record(index.Parts)
		}
	}

	var tails map[string]struct{}
	for _, col := range table.Cols {
		if col == nil || col.Hidden || !col.Typ.AutoIncr {
			continue
		}
		if first, indexed := leading[commonutil.EqualFoldKey(col.Name)]; indexed && !first {
			if tails == nil {
				tails = make(map[string]struct{})
			}
			tails[col.Name] = struct{}{}
		}
	}
	return tails
}

// Older tables can retain an existing tail-only auto-increment column. The
// caller maps that allowance to the final column name after any renames.
func validateAutoIncrementKeys(ctx context.Context, table *TableDef, allowedTails map[string]struct{}) error {
	for name := range autoIncrementTailColumns(table) {
		if _, allowed := allowedTails[name]; !allowed {
			return moerr.NewErrWrongAutoKey(ctx)
		}
	}
	return nil
}

// allowLegacyCatalogAutoIncrement preserves the index and primary-key layout
// in released catalog definitions. Require the exact binary-owned statement
// in a trusted execution context, and allow only the intended table and column.
func allowLegacyCatalogAutoIncrement(
	ctx CompilerContext, database, table string, allowedTails map[string]struct{},
) map[string]struct{} {
	if database != catalog.MO_CATALOG || !defines.IsInternalExecutor(ctx.GetContext()) {
		return allowedTails
	}

	var expectedTable, column string
	switch strings.TrimSpace(ctx.GetRootSql()) {
	case mongodb.ConnectionsDDL:
		expectedTable, column = mongodb.TableConnections, "connection_id"
	case mongodb.MappingsDDL:
		expectedTable, column = mongodb.TableMappings, "mapping_id"
	case icebergsql.CatalogIDAllocatorUpgradeDDL:
		expectedTable, column = icebergsql.TableCatalogs, "catalog_id"
	}
	if table != expectedTable {
		return allowedTails
	}
	allowed := maps.Clone(allowedTails)
	if allowed == nil {
		allowed = make(map[string]struct{}, 1)
	}
	allowed[column] = struct{}{}
	return allowed
}
