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

package frontend

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

// showMetadataTarget follows the planner's database qualification precedence.
// Historical metadata and view definitions retain their existing database gate.
func showMetadataTarget(stmt tree.Statement) (database, table string, baseTableOnly, supported bool) {
	switch st := stmt.(type) {
	case *tree.ShowTables:
		return st.DBName, "", false, st.AtTsExpr == nil
	case *tree.ShowColumns:
		if st.Table == nil {
			return st.DBName, "", false, false
		}
		database = st.Table.GetDBName()
		if database == "" {
			database = st.DBName
		}
		return database, st.Table.GetTableName(), false, st.Table.GetTableName() != ""
	case *tree.ShowCreateTable:
		if st.Name == nil {
			return "", "", true, false
		}
		return st.Name.GetDBName(), st.Name.GetTableName(), true, st.AtTsExpr == nil && st.Name.GetTableName() != ""
	}
	return "", "", false, false
}

func showMetadataVisibilitySQL(stmt tree.Statement, currentDatabase string, protocolVersion int64) (string, string) {
	database, table, baseTableOnly, supported := showMetadataTarget(stmt)
	if !supported {
		return "", ""
	}
	if database == "" {
		database = currentDatabase
	}
	if database == "" {
		return "", ""
	}
	dbLiteral := escapeSQLString(database)
	local := sysview.MetadataVisibilityCTE(protocolVersion) +
		"SELECT 1 FROM __mo_visible_tables WHERE reldatabase = " + dbLiteral
	if table != "" {
		local += " AND relname = " + escapeSQLString(table)
	}
	if baseTableOnly {
		local += " AND relkind != '" + catalog.SystemViewRel + "'"
	}
	local += " LIMIT 1"
	// Subscription tables have no local catalog row. Only broad grants on the
	// subscriber database apply; never compare subscriber roles to publisher IDs.
	subscription := sysview.SubscriptionMetadataVisibilitySQL(dbLiteral, protocolVersion) +
		fmt.Sprintf(" WHERE EXISTS (SELECT 1 FROM mo_catalog.mo_database d WHERE d.account_id = current_account_id() AND d.datname = %s AND d.dat_type = '%s') LIMIT 1", dbLiteral, catalog.SystemDBTypeSubscription)
	return local, subscription
}

func showSubscriptionBaseTableSQL(database, table string) string {
	return fmt.Sprintf("SHOW FULL TABLES FROM %s WHERE %s = %s AND Table_type != 'VIEW'",
		sqlquote.Ident(database), sqlquote.Ident("Tables_in_"+database), escapeSQLString(table))
}

func authenticateShowMetadata(ctx context.Context, ses *Session, stmt tree.Statement) (allowed bool, stats statistic.StatsArray, err error) {
	stats.Reset()
	protocol := currentProtocolVersion(ses.GetProc())
	// SHOW TABLES object-level admission and its per-table filter must be
	// enabled together. Older protocols retain the existing database gate;
	// their role SQL cannot represent the full inherited-role closure.
	if _, ok := stmt.(*tree.ShowTables); ok && protocol < defines.MORPCVersion41 {
		return false, stats, nil
	}
	localSQL, subscriptionSQL := showMetadataVisibilitySQL(stmt, ses.GetDatabaseName(), protocol)
	if localSQL == "" {
		return false, stats, nil
	}
	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		return false, stats, optErr
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer func() { stats = bh.GetExecStatsArray(); bh.Close() }()
	if err = bh.Exec(ctx, "begin;"); err != nil {
		return false, stats, err
	}
	defer func() { err = finishTxn(ctx, bh, err) }()
	hasRows := func(sql string) (bool, error) {
		bh.ClearExecResultSet()
		if execErr := bh.Exec(ctx, sql); execErr != nil {
			return false, execErr
		}
		results, resultErr := getResultSet(ctx, bh)
		return execResultArrayHasData(results), resultErr
	}
	allowed, err = hasRows(localSQL)
	if err != nil || allowed {
		return allowed, stats, err
	}
	allowed, err = hasRows(subscriptionSQL)
	if err != nil || !allowed {
		return allowed, stats, err
	}
	database, table, baseTableOnly, _ := showMetadataTarget(stmt)
	if baseTableOnly {
		if database == "" {
			database = ses.GetDatabaseName()
		}
		// A subscriber-local broad grant cannot authorize publisher view
		// definitions. Reuse subscription resolution and the publication
		// allowlist in SHOW TABLES, in this already initialized background txn.
		allowed, err = hasRows(showSubscriptionBaseTableSQL(database, table))
	}
	return allowed, stats, err
}

func checkSubscriptionShowCoverage(ctx context.Context, ses *Session, database, table string) (covered bool, retErr error) {
	if ses == nil || table == "" {
		return true, nil
	}
	if database == "" {
		database = ses.GetDatabaseName()
	}
	if database == "" {
		return true, nil
	}
	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		return false, optErr
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer bh.Close()
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return false, err
	}
	defer func() {
		if finishErr := finishTxn(ctx, bh, retErr); retErr == nil && finishErr != nil {
			covered = false
			retErr = finishErr
		}
	}()
	var authTxn TxnOperator
	if back, ok := bh.(*backExec); ok && back != nil && back.backSes != nil && back.backSes.GetTxnHandler() != nil {
		authTxn = back.backSes.GetTxnHandler().GetTxn()
	} else if ses.GetTxnHandler() != nil {
		authTxn = ses.GetTxnHandler().GetTxn()
	}
	if authTxn == nil {
		return true, nil
	}
	subMeta, confirmedAbsent, subErr := readSubscriptionMetaStrict(ctx, database, ses, authTxn, bh)
	if subErr != nil {
		retErr = subErr
		return false, subErr
	}
	if confirmedAbsent {
		return false, nil
	}
	if subMeta != nil && !subscriptionCoversTable(subMeta, table) {
		return false, nil
	}
	return true, nil
}

type viewDatabaseAdmissionEntry struct {
	once               sync.Once
	visibleTables      map[string]struct{}
	subAllowed         bool
	subConfirmedAbsent bool
	subMeta            *plan.SubscriptionMeta
	err                error
}

func (e *authorizationEpoch) getOrLoadDatabaseAdmission(ctx context.Context, ses *Session, database string, protocol int64) (*viewDatabaseAdmissionEntry, error) {
	key := strings.ToLower(database)
	e.mu.Lock()
	if e.viewAdmissionByDB == nil {
		e.viewAdmissionByDB = make(map[string]*viewDatabaseAdmissionEntry)
	}
	entry := e.viewAdmissionByDB[key]
	if entry == nil {
		entry = &viewDatabaseAdmissionEntry{}
		e.viewAdmissionByDB[key] = entry
	}
	e.mu.Unlock()

	entry.once.Do(func() {
		entry.load(ctx, ses, database, protocol)
	})
	if entry.err != nil {
		return nil, entry.err
	}
	return entry, nil
}

func (entry *viewDatabaseAdmissionEntry) load(ctx context.Context, ses *Session, database string, protocol int64) {
	dbLiteral := escapeSQLString(database)
	localSQL := sysview.MetadataVisibilityCTE(protocol) +
		"SELECT relname FROM __mo_visible_tables WHERE reldatabase = " + dbLiteral
	subSQL := sysview.SubscriptionMetadataVisibilitySQL(dbLiteral, protocol) +
		fmt.Sprintf(" WHERE EXISTS (SELECT 1 FROM mo_catalog.mo_database d WHERE d.account_id = current_account_id() AND d.datname = %s AND d.dat_type = '%s') LIMIT 1", dbLiteral, catalog.SystemDBTypeSubscription)

	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		entry.err = optErr
		return
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer bh.Close()
	if err := bh.Exec(ctx, "begin;"); err != nil {
		entry.err = err
		return
	}
	var txnErr error
	defer func() {
		if finishErr := finishTxn(ctx, bh, txnErr); txnErr == nil && finishErr != nil {
			entry.err = finishErr
		}
	}()

	bh.ClearExecResultSet()
	if execErr := bh.Exec(ctx, localSQL); execErr != nil {
		txnErr = execErr
		entry.err = execErr
		return
	}
	results, resErr := getResultSet(ctx, bh)
	if resErr != nil {
		txnErr = resErr
		entry.err = resErr
		return
	}
	visible := make(map[string]struct{})
	for _, er := range results {
		if er == nil {
			continue
		}
		rows := er.GetRowCount()
		for i := uint64(0); i < rows; i++ {
			name, nameErr := er.GetString(ctx, i, 0)
			if nameErr != nil {
				txnErr = nameErr
				entry.err = nameErr
				return
			}
			visible[strings.ToLower(name)] = struct{}{}
		}
	}
	entry.visibleTables = visible

	bh.ClearExecResultSet()
	if execErr := bh.Exec(ctx, subSQL); execErr != nil {
		txnErr = execErr
		entry.err = execErr
		return
	}
	subResults, subResErr := getResultSet(ctx, bh)
	if subResErr != nil {
		txnErr = subResErr
		entry.err = subResErr
		return
	}
	entry.subAllowed = execResultArrayHasData(subResults)
	if !entry.subAllowed {
		return
	}

	var authTxn TxnOperator
	if back, ok := bh.(*backExec); ok && back != nil && back.backSes != nil && back.backSes.GetTxnHandler() != nil {
		authTxn = back.backSes.GetTxnHandler().GetTxn()
	} else if ses.GetTxnHandler() != nil {
		authTxn = ses.GetTxnHandler().GetTxn()
	}
	if authTxn == nil {
		return
	}
	subMeta, confirmedAbsent, subErr := readSubscriptionMetaStrict(ctx, database, ses, authTxn, bh)
	if subErr != nil {
		txnErr = subErr
		entry.err = subErr
		return
	}
	entry.subMeta = subMeta
	entry.subConfirmedAbsent = confirmedAbsent
}

func readSubscriptionMetaStrict(ctx context.Context, database string, ses *Session, authTxn TxnOperator, bh BackgroundExec) (*plan.SubscriptionMeta, bool, error) {
	pu := getPu(ses.GetService())
	if pu == nil || pu.StorageEngine == nil {
		return nil, false, moerr.NewInternalError(ctx, "missing storage engine for subscription authorization")
	}
	dbMeta, dbErr := pu.StorageEngine.Database(ctx, database, authTxn)
	if dbErr != nil {
		if moerr.IsMoErrCode(dbErr, moerr.OkExpectedEOB) || moerr.IsMoErrCode(dbErr, moerr.ErrBadDB) {
			return nil, true, nil
		}
		return nil, false, dbErr
	}
	if !dbMeta.IsSubscription(ctx) {
		return nil, false, nil
	}
	subMeta, subErr := checkSubscriptionValid(ctx, ses, database, bh)
	if subErr != nil {
		if isConfirmedSubscriptionAbsenceErr(subErr) {
			return nil, true, nil
		}
		return nil, false, subErr
	}
	if subMeta == nil {
		return nil, true, nil
	}
	return subMeta, false, nil
}

func isConfirmedSubscriptionAbsenceErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "there is no subscription for database ") ||
		strings.Contains(msg, "there is no publication ") ||
		strings.Contains(msg, "is not allowed to subscribe the publication ") ||
		strings.Contains(msg, "there is no publication account ") ||
		strings.Contains(msg, "can not subscribe to self") ||
		strings.Contains(msg, "is suspended")
}

func subscriptionCoversTable(sub *plan.SubscriptionMeta, table string) bool {
	if sub == nil || table == "" {
		return false
	}
	if strings.TrimSpace(sub.Tables) == "*" {
		return true
	}
	for _, entry := range strings.Split(sub.Tables, ",") {
		if strings.EqualFold(strings.TrimSpace(entry), table) {
			return true
		}
	}
	return false
}

func verifyUncommittedLocalRelationInAuthSnapshot(ctx context.Context, ses *Session, database, table string) (allowed bool, retErr error) {
	if ses == nil || database == "" || table == "" {
		return false, nil
	}
	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		return false, optErr
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer bh.Close()
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return false, err
	}
	defer func() { retErr = finishTxn(ctx, bh, retErr) }()

	dbLiteral := escapeSQLString(database)
	tblLiteral := escapeSQLString(table)
	committedSQL := fmt.Sprintf(
		"SELECT 1 FROM mo_catalog.mo_tables WHERE account_id = current_account_id() AND reldatabase = %s AND relname = %s LIMIT 1",
		dbLiteral, tblLiteral,
	)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, committedSQL); err != nil {
		return false, err
	}
	committedRes, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	if execResultArrayHasData(committedRes) {
		// Already committed in domain A: visibility denial came from revoked privileges, not an uncommitted object.
		return false, nil
	}

	if tenant := ses.GetTenantInfo(); tenant != nil && tenant.IsAdminRole() {
		return true, nil
	}

	protocol := currentProtocolVersion(ses.GetProc())
	activeRolesSQL := "SELECT role_id FROM mo_current_roles() role_closure"
	if protocol < defines.MORPCVersion41 {
		activeRolesSQL = "SELECT current_role_id() UNION SELECT rg.granted_id FROM mo_catalog.mo_role_grant rg WHERE rg.grantee_id = current_role_id()"
	}
	privSQL := fmt.Sprintf(
		"WITH __mo_active_roles(role_id) AS (%s) "+
			"SELECT 1 FROM mo_catalog.mo_role_privs p JOIN __mo_active_roles ar ON p.role_id = ar.role_id "+
			"WHERE p.account_id = current_account_id() AND (p.obj_type = 'account' OR (p.obj_type = 'database' AND lower(p.obj_name) = lower(%s))) LIMIT 1",
		activeRolesSQL, dbLiteral,
	)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, privSQL); err != nil {
		return false, err
	}
	privRes, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	return execResultArrayHasData(privRes), nil
}
