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
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/catalog"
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
	if err = validateDatabaseRoutinePrincipals(ctx, bh, snapshotTimestamp(source).PhysicalTime, account, database, at); err != nil {
		return err
	}
	if err = checkDatabaseRoutineSignatures(ctx, bh, functionTable, at, databaseFilter, sqlFilter); err != nil {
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

// CREATE FUNCTION compares logical signatures against all languages. The
// physical index alone permits a SQL head and a Python descriptor to coexist.
func checkDatabaseRoutineSignatures(ctx context.Context, bh BackgroundExec, table, at, databaseFilter, sqlFilter string) error {
	rows, err := getStringColsList(ctx, bh, "select name, "+catalog.UserDefinedFunctionArgumentTypesSQL+
		" from "+table+at+sqlFilter+" order by name", 0, 1)
	if err != nil {
		return err
	}
	var lastName string
	var candidates []ExecResult
	for i, row := range rows {
		name, logicalArgTypes := row[0], row[1]
		if i == 0 || name != lastName {
			bh.ClearExecResultSet()
			query := "select function_id, args, language, arg_types from " + table + databaseFilter +
				" and coalesce(lower(language), '') <> 'sql' and name = " + quoteSQLStringLiteral(name)
			if err = bh.Exec(ctx, query); err != nil {
				return err
			}
			candidates, err = getResultSet(ctx, bh)
			if err != nil {
				return err
			}
			lastName = name
		}
		conflicts, err := matchUserDefinedFunctionCandidates(ctx, candidates, "sql", logicalArgTypes, "")
		if err != nil {
			return err
		}
		if len(conflicts) != 0 {
			return moerr.NewInvalidInputNoCtxf("cannot restore SQL function %s: signature conflicts with an existing non-SQL function", name)
		}
	}
	return nil
}

// Resolve historical definer names in the historical user catalog. Partial
// restore preserves the current user and role catalogs, so the ID must still
// identify the same principal before we can copy the historical name.
func validateDatabaseRoutinePrincipals(ctx context.Context, bh BackgroundExec, ts int64, account uint32, database, at string) error {
	users, roles := make(map[uint32]struct{}), make(map[uint32]struct{})
	for _, routine := range []struct {
		table, identity, filter string
	}{
		{"mo_stored_procedure", "creator", ""},
		{"mo_user_defined_function", "owner", " and lower(r.language) = 'sql'"},
	} {
		query := fmt.Sprintf(
			"select distinct coalesce(cast(u.user_id as char), ''), coalesce(cast(r.%s as char), '') "+
				"from mo_catalog.%s%s r left join mo_catalog.mo_user%s u on u.user_name = r.definer "+
				"where r.db = %s%s",
			routine.identity, routine.table, at, at, quoteSQLStringLiteral(database), routine.filter,
		)
		rows, err := getStringColsList(ctx, bh, query, 0, 1)
		if err != nil {
			return err
		}
		for _, row := range rows {
			definerID, err := strconv.ParseUint(row[0], 10, 32)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("cannot restore database %s: historical routine definer cannot be established", database)
			}
			users[uint32(definerID)] = struct{}{}
			if row[1] == "" && routine.identity == "creator" {
				// Past CREATE PROCEDURE did not populate the nullable creator.
				continue
			}
			id, err := strconv.ParseUint(row[1], 10, 32)
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("cannot restore database %s: invalid historical routine %s", database, routine.identity)
			}
			if routine.identity == "creator" {
				users[uint32(id)] = struct{}{}
			} else {
				roles[uint32(id)] = struct{}{}
			}
		}
	}
	currentUsers, err := restorePrincipalMap(ctx, bh, ts, account, "mo_user", "user_id", "user_name", users)
	if err != nil {
		return err
	}
	if len(currentUsers) != len(users) {
		return moerr.NewInvalidInputNoCtxf("cannot restore database %s: a routine definer or creator changed or no longer exists", database)
	}
	currentRoles, err := restorePrincipalMap(ctx, bh, ts, account, "mo_role", "role_id", "role_name", roles)
	if err != nil {
		return err
	}
	if len(currentRoles) != len(roles) {
		return moerr.NewInvalidInputNoCtxf("cannot restore database %s: a routine owner role no longer exists", database)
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
