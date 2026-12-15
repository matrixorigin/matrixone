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

package frontend

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

// Restore only the routine formats owned by this release's SQL executor.
// Non-SQL UDFs can reference external artifacts outside this transaction.
func restoreDatabaseRoutineCatalogs(ctx context.Context, bh BackgroundExec, database string, ts int64, account uint32) error {
	ctx = defines.AttachAccountId(ctx, account)
	at := fmt.Sprintf(" {MO_TS = %d}", ts)
	filter := "db = " + quoteSQLStringLiteral(database)
	const metadata = ", db, definer, modified_time, created_time, type, security_type, comment, character_set_client, collation_connection, database_collation, sql_mode"
	entries := []struct {
		table, columns, predicate, identity string
	}{
		{"mo_stored_procedure", "proc_id, name, creator, args, lang, body" + metadata, filter, "creator"},
		{"mo_user_defined_function", "function_id, name, owner, args, retType, body, language" + metadata, filter + " and language = 'sql'", "owner"},
	}
	users, roles := make(map[uint32]struct{}), make(map[uint32]struct{})
	for _, entry := range entries {
		if err := collectDatabaseRoutinePrincipals(ctx, bh, account, database, entry.table, at, entry.predicate, entry.identity, users, roles); err != nil {
			return err
		}
	}
	if err := validateDatabaseRoutinePrincipals(ctx, bh, ts, account, database, users, roles); err != nil {
		return err
	}
	for _, entry := range entries {
		table := "mo_catalog." + entry.table
		mode, err := databaseRoutineHistoricalSQLMode(ctx, bh, at, entry.table, account)
		if err != nil {
			return err
		}
		source := strings.TrimSuffix(entry.columns, "sql_mode") + mode
		if err = bh.Exec(ctx, "delete from "+table+" where "+entry.predicate); err != nil {
			return err
		}
		if err = bh.Exec(ctx, fmt.Sprintf("insert into %s (%s) select %s from %s%s where %s",
			table, entry.columns, source, table, at, entry.predicate)); err != nil {
			return err
		}
	}
	if _, db, enabled := fault.TriggerFaultWithContext(ctx, "restore-after-database-routines"); enabled && db == database {
		return moerr.NewInternalError(ctx, "injected failure after database routine restore")
	}
	return nil
}

func databaseRoutineHistoricalSQLMode(ctx context.Context, bh BackgroundExec, at, table string, account uint32) (string, error) {
	rows, err := getStringColsList(ctx, bh, fmt.Sprintf(
		"select attname from mo_catalog.mo_columns%s where account_id = %d and att_database = 'mo_catalog' and att_relname = %s and attname = 'sql_mode'",
		at, account, quoteSQLStringLiteral(table)), 0)
	if err != nil {
		return "", err
	}
	if len(rows) == 0 {
		return "'PIPES_AS_CONCAT'", nil
	}
	return "sql_mode", nil
}

func collectDatabaseRoutinePrincipals(
	ctx context.Context, bh BackgroundExec, account uint32, database, table, at, filter, identity string,
	users, roles map[uint32]struct{},
) error {
	query := fmt.Sprintf(
		"select distinct coalesce(cast(u.user_id as char), ''), coalesce(r.definer, ''), coalesce(cast(r.%s as char), '') "+
			"from mo_catalog.%s%s r left join mo_catalog.mo_user%s u on u.user_name = r.definer "+
			"where %s",
		identity, table, at, at, filter,
	)
	rows, err := getStringColsList(ctx, bh, query, 0, 1, 2)
	if err != nil {
		return err
	}
	for _, row := range rows {
		definerID, err := strconv.ParseUint(row[0], 10, 32)
		special := false
		if account == sysAccountID && row[0] == "" {
			registered, _, tenant := isSpecialUser(row[1])
			special = registered && tenant.GetTenantID() == sysAccountID
		}
		if !special {
			if err != nil {
				return moerr.NewInvalidInputNoCtxf("cannot restore database %s: historical routine definer cannot be established", database)
			}
			users[uint32(definerID)] = struct{}{}
		}
		if row[2] == "" && identity == "creator" {
			// Past CREATE PROCEDURE did not populate the nullable creator.
			continue
		}
		id, err := strconv.ParseUint(row[2], 10, 32)
		if err != nil {
			return moerr.NewInvalidInputNoCtxf("cannot restore database %s: invalid historical routine %s", database, identity)
		}
		if identity == "owner" {
			roles[uint32(id)] = struct{}{}
		} else if !special || id != math.MaxUint32 {
			users[uint32(id)] = struct{}{}
		}
	}
	return nil
}

// Lock the matching principal rows in user-then-role order for all restores.
func validateDatabaseRoutinePrincipals(
	ctx context.Context, bh BackgroundExec, ts int64, account uint32, database string,
	users, roles map[uint32]struct{},
) error {
	currentUsers, err := lockDatabaseRoutinePrincipals(ctx, bh, ts, account, "mo_user", "user_id", "user_name", users)
	if err != nil {
		return err
	}
	if len(currentUsers) != len(users) {
		return moerr.NewInvalidInputNoCtxf("cannot restore database %s: a routine definer or creator changed or no longer exists", database)
	}
	currentRoles, err := lockDatabaseRoutinePrincipals(ctx, bh, ts, account, "mo_role", "role_id", "role_name", roles)
	if err != nil {
		return err
	}
	if len(currentRoles) != len(roles) {
		return moerr.NewInvalidInputNoCtxf("cannot restore database %s: a routine owner role no longer exists", database)
	}
	return nil
}

// Principal IDs are not reused by ordinary DROP/CREATE, but account restore
// replaces these auto-increment catalogs and can rewind their allocators. Across
// generations only reserved slots with their bootstrap protections are provable;
// ordinary principals fail before DROP even if names and numeric IDs match.
func lockDatabaseRoutinePrincipals(ctx context.Context, bh BackgroundExec, ts int64, account uint32, table, id, name string, needed map[uint32]struct{}) (map[uint32]uint32, error) {
	if len(needed) == 0 {
		return map[uint32]uint32{}, nil
	}
	ctx = defines.AttachAccountId(ctx, account)
	filter := fmt.Sprintf(" where account_id = %d and reldatabase = 'mo_catalog' and relname = %s", account, quoteSQLStringLiteral(table))
	generationQuery := "select cast(rel_id as char) from mo_catalog.mo_tables"
	oldGeneration, err := getStringColsListFromTS(ctx, bh, fmt.Sprintf("%s {MO_TS = %d}%s", generationQuery, ts, filter), account, account, 0)
	if err != nil {
		return nil, err
	}
	newGeneration, err := getStringColsList(ctx, bh, generationQuery+filter+" for update", 0)
	if err != nil {
		return nil, err
	}
	parseGeneration := func(rows [][]string) (uint64, error) {
		if len(rows) != 1 || len(rows[0]) != 1 {
			return 0, moerr.NewInternalErrorNoCtx("invalid restore principal catalog identity")
		}
		value, err := parseCatalogID(rows[0], 1)
		if err != nil {
			return 0, err
		}
		if value == 0 {
			return 0, moerr.NewInternalErrorNoCtx("invalid restore principal catalog identity")
		}
		return value, nil
	}
	oldID, err := parseGeneration(oldGeneration)
	if err != nil {
		return nil, err
	}
	newID, err := parseGeneration(newGeneration)
	if err != nil {
		return nil, err
	}
	ids := make([]uint32, 0, len(needed))
	for value := range needed {
		ids = append(ids, value)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	values := make([]string, len(ids))
	for i, value := range ids {
		values[i] = strconv.FormatUint(uint64(value), 10)
	}
	predicate := " where " + id + " in (" + strings.Join(values, ",") + ")"
	query := fmt.Sprintf("select cast(%s as char), %s from mo_catalog.%s", id, name, table)
	oldRows, err := getStringColsListFromTS(ctx, bh, fmt.Sprintf("%s {MO_TS = %d}%s", query, ts, predicate), account, account, 0, 1)
	if err != nil {
		return nil, err
	}
	newRows, err := getStringColsList(ctx, bh, query+predicate+" order by "+id+" for update", 0, 1)
	if err != nil {
		return nil, err
	}
	parseRows := func(rows [][]string) (map[uint32]string, error) {
		result := make(map[uint32]string, len(rows))
		for _, row := range rows {
			rawKey, err := strconv.ParseUint(row[0], 10, 32)
			key := uint32(rawKey)
			if err != nil {
				return nil, err
			}
			if _, duplicate := result[key]; duplicate {
				return nil, moerr.NewInternalErrorNoCtx("duplicate restore principal identity")
			}
			result[key] = row[1]
		}
		return result, nil
	}
	oldNames, err := parseRows(oldRows)
	if err != nil {
		return nil, err
	}
	newNames, err := parseRows(newRows)
	if err != nil {
		return nil, err
	}
	result := make(map[uint32]uint32, len(ids))
	for _, value := range ids {
		oldName, existed := oldNames[value]
		newName, exists := newNames[value]
		if !existed || !exists {
			continue
		}
		if oldID != newID {
			reserved := false
			if oldName == newName {
				if table == "mo_role" {
					reserved = value == publicRoleID && oldName == publicRoleName ||
						account == sysAccountID && value == moAdminRoleID && oldName == moAdminRoleName ||
						account != sysAccountID && value == accountAdminRoleID && oldName == accountAdminRoleName
				} else {
					reserved = account != sysAccountID && value == GetAdminUserId() ||
						account == sysAccountID && (value == rootID && oldName == rootName || value == dumpID && oldName == dumpName)
					if reserved {
						adminRole := uint32(accountAdminRoleID)
						if account == sysAccountID {
							adminRole = moAdminRoleID
						}
						grantQuery := "select cast(user_id as char) from mo_catalog.mo_user_grant"
						grantFilter := fmt.Sprintf(" where user_id = %d and role_id = %d", value, adminRole)
						oldGrants, err := getStringColsListFromTS(ctx, bh, fmt.Sprintf("%s {MO_TS = %d}%s", grantQuery, ts, grantFilter), account, account, 0)
						if err != nil {
							return nil, err
						}
						newGrants, err := getStringColsList(ctx, bh, grantQuery+grantFilter, 0)
						if err != nil {
							return nil, err
						}
						isProtected := func(rows [][]string) bool {
							return len(rows) == 1 && len(rows[0]) == 1 && rows[0][0] == strconv.FormatUint(uint64(value), 10)
						}
						reserved = isProtected(oldGrants) && isProtected(newGrants)
					}
				}
			}
			if !reserved {
				return nil, moerr.NewInternalErrorf(ctx, "cannot restore: %s principal catalog was rebuilt; identity continuity cannot be established", table)
			}
		}
		if table == "mo_user" && oldName != newName {
			continue
		}
		result[value] = value
	}
	return result, nil
}
