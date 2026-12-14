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

package frontend

import (
	"context"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

// Database restore keeps the account's routine catalogs and other databases'
// rows. Replace this database's procedures and SQL functions in the restore
// transaction, preserving their historical signatures and active revisions.
func restoreDatabaseRoutines(ctx context.Context, bh BackgroundExec, source *plan.Snapshot, account uint32, database string) error {
	const (
		procedures = "mo_stored_procedure"
		functions  = "mo_user_defined_function"
		revisions  = "mo_function_revisions"
	)
	if source.GetTenant() == nil || source.GetTenant().GetTenantID() != account {
		return moerr.NewInternalError(ctx, "database routine restore requires the same account")
	}
	ctx = defines.AttachAccountId(ctx, account)
	at := moTimestampSQL(snapshotTimestamp(source))
	if at == "" || database == "" {
		return moerr.NewInternalError(ctx, "database routine restore requires a database and historical timestamp")
	}
	databaseFilter := " where db = " + quoteSQLStringLiteral(database)
	sqlFilter := databaseFilter + " and lower(language) = 'sql'"
	functionTable := qualifiedTableName(moCatalog, functions)
	revisionTable := qualifiedTableName(moCatalog, revisions)

	functionDDL, err := getCreateTableSql(ctx, bh, source, moCatalog, functions)
	if err != nil {
		return err
	}
	revisionDDL, err := getCreateTableSql(ctx, bh, source, moCatalog, revisions)
	if err != nil && !moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
		return err
	}

	// Revisions carry the function ID but no database name. Delete using
	// the live heads before replacing them, and copy using the historical
	// heads at the same timestamp as the revision rows.
	if err = bh.Exec(ctx, fmt.Sprintf("delete from %s where function_id in (select function_id from %s%s)",
		revisionTable, functionTable, sqlFilter)); err != nil {
		return err
	}
	if err = replaceDatabaseRoutineRows(ctx, bh, procedures, at, databaseFilter, account, ""); err != nil {
		return err
	}
	if err = replaceDatabaseRoutineRows(ctx, bh, functions, at, sqlFilter, account, functionDDL); err != nil {
		return err
	}
	if hasCurrentFunctionRevisionColumns(revisionDDL) {
		copyRevisions := fmt.Sprintf(
			"insert into %s (%s) select %s from %s%s where function_id in (select function_id from %s%s%s)",
			revisionTable, functionRevisionCatalogColumns, functionRevisionCatalogColumns,
			revisionTable, at, functionTable, at, sqlFilter,
		)
		if err = bh.Exec(ctx, copyRevisions); err != nil {
			return err
		}
	}
	if err = validateRestoredFunctionCatalogHeadsInScope(ctx, bh, ctx, database); err != nil {
		return err
	}
	if _, db, enabled := fault.TriggerFaultWithContext(ctx, "restore-after-database-routines"); enabled && db == database {
		return moerr.NewInternalError(ctx, "injected failure after database routine restore")
	}
	return nil
}

func replaceDatabaseRoutineRows(ctx context.Context, bh BackgroundExec, table, at, filter string, account uint32, sourceDDL string) error {
	mode, err := historicalRoutineSQLModeExpression(ctx, bh, table, at, account)
	if err != nil {
		return err
	}
	_, targetColumns, sourceColumns, err := routineCatalogRestoreProjection(table, sourceDDL, mode)
	if err != nil {
		return err
	}
	qualified := qualifiedTableName(moCatalog, table)
	if err = bh.Exec(ctx, "delete from "+qualified+filter); err != nil {
		return err
	}
	return bh.Exec(ctx, fmt.Sprintf("insert into %s (%s) select %s from %s%s%s",
		qualified, targetColumns, sourceColumns, qualified, at, filter))
}
