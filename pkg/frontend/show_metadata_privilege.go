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
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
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
	covered, _, retErr = checkSubscriptionShowCoverageWithOrigin(ctx, ses, database, table)
	return covered, retErr
}

func checkSubscriptionShowCoverageWithOrigin(ctx context.Context, ses *Session, database, table string) (covered bool, isSub bool, retErr error) {
	covered, isSub, _, retErr = checkSubscriptionShowCoverageWithMeta(ctx, ses, database, table)
	return covered, isSub, retErr
}

func checkSubscriptionShowCoverageWithMeta(ctx context.Context, ses *Session, database, table string) (covered bool, isSub bool, subMeta *plan.SubscriptionMeta, retErr error) {
	if ses == nil || table == "" {
		return true, false, nil, nil
	}
	if database == "" {
		database = ses.GetDatabaseName()
	}
	if database == "" {
		return true, false, nil, nil
	}
	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		return false, false, nil, optErr
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer bh.Close()
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return false, false, nil, err
	}
	defer func() {
		if finishErr := finishTxn(ctx, bh, retErr); retErr == nil && finishErr != nil {
			covered = false
			isSub = false
			subMeta = nil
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
		return true, false, nil, nil
	}
	readMeta, confirmedAbsent, subErr := readSubscriptionMetaStrict(ctx, database, ses, authTxn, bh)
	if subErr != nil {
		retErr = subErr
		return false, false, nil, subErr
	}
	if confirmedAbsent {
		return false, false, nil, nil
	}
	if readMeta != nil {
		isSub = true
		subMeta = readMeta
		if !subscriptionCoversTable(readMeta, table) {
			return false, true, readMeta, nil
		}
	}
	return true, isSub, subMeta, nil
}

const (
	viewMetadataEpochAdmissionMaxTables = 4096
	viewMetadataPrefetchBatchSize       = 256
	viewMetadataLargeCacheMaxEntries    = 8192
)

type viewCatalogIdentity struct {
	relID     uint64
	logicalID uint64
}

type viewPointAdmissionResult struct {
	visible            bool
	relID              uint64
	logicalID          uint64
	subAllowed         bool
	subConfirmedAbsent bool
	subMeta            *plan.SubscriptionMeta
}

type viewDatabaseAdmissionEntry struct {
	mu                 sync.Mutex
	hasFirstTarget     bool
	firstTarget        string
	firstResult        viewPointAdmissionResult
	batchLoaded        bool
	batchTooLarge      bool
	visibleTables      map[string]viewCatalogIdentity
	windowTables       map[string]viewCatalogIdentity
	negativeCache      map[string]struct{}
	subLoaded          bool
	subAllowed         bool
	subConfirmedAbsent bool
	subMeta            *plan.SubscriptionMeta
}

func viewAdmissionNameKey(ses *Session, name string) string {
	if ses != nil && parserLowerCaseTableNames(ses) == 0 {
		return name
	}
	return strings.ToLower(name)
}

func authTxnFromBackgroundExec(ses *Session, bh BackgroundExec) TxnOperator {
	if back, ok := bh.(*backExec); ok && back != nil && back.backSes != nil && back.backSes.GetTxnHandler() != nil {
		return back.backSes.GetTxnHandler().GetTxn()
	}
	if ses != nil && ses.GetTxnHandler() != nil {
		return ses.GetTxnHandler().GetTxn()
	}
	return nil
}

func (e *authorizationEpoch) checkInfoSchemaCandidate(
	ctx context.Context,
	ses *Session,
	database string,
	table string,
	protocol int64,
) (viewPointAdmissionResult, error) {
	key := viewAdmissionNameKey(ses, database)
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

	targetKey := viewAdmissionNameKey(ses, table)
	entry.mu.Lock()
	defer entry.mu.Unlock()

	if !entry.hasFirstTarget {
		res, err := loadPointInfoSchemaAdmission(ctx, ses, database, table, protocol)
		if err != nil {
			return viewPointAdmissionResult{}, err
		}
		entry.hasFirstTarget = true
		entry.firstTarget = targetKey
		entry.firstResult = res
		return res, nil
	}
	if entry.firstTarget == targetKey {
		return entry.firstResult, nil
	}
	if entry.batchTooLarge {
		return entry.checkLargeSchemaCandidate(ctx, ses, database, table, targetKey, protocol)
	}
	if !entry.batchLoaded {
		if err := entry.loadBatch(ctx, ses, database, protocol); err != nil {
			return viewPointAdmissionResult{}, err
		}
		if entry.batchTooLarge {
			return entry.checkLargeSchemaCandidate(ctx, ses, database, table, targetKey, protocol)
		}
	}
	ident, visible := entry.visibleTables[targetKey]
	return viewPointAdmissionResult{
		visible:            visible,
		relID:              ident.relID,
		logicalID:          ident.logicalID,
		subAllowed:         entry.subAllowed,
		subConfirmedAbsent: entry.subConfirmedAbsent,
		subMeta:            entry.subMeta,
	}, nil
}

func loadPointInfoSchemaAdmission(
	ctx context.Context,
	ses *Session,
	database string,
	table string,
	protocol int64,
) (res viewPointAdmissionResult, retErr error) {
	dbLiteral := escapeSQLString(database)
	tblLiteral := escapeSQLString(table)
	localSQL := sysview.MetadataVisibilityCTE(protocol) +
		"SELECT rel_id, rel_logical_id FROM __mo_visible_tables WHERE reldatabase = " + dbLiteral + " AND relname = " + tblLiteral + " LIMIT 1"
	subSQL := sysview.SubscriptionMetadataVisibilitySQL(dbLiteral, protocol) +
		fmt.Sprintf(" WHERE EXISTS (SELECT 1 FROM mo_catalog.mo_database d WHERE d.account_id = current_account_id() AND d.datname = %s AND d.dat_type = '%s') LIMIT 1", dbLiteral, catalog.SystemDBTypeSubscription)

	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		return res, optErr
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer bh.Close()
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return res, err
	}
	defer func() { retErr = finishTxn(ctx, bh, retErr) }()

	bh.ClearExecResultSet()
	if execErr := bh.Exec(ctx, localSQL); execErr != nil {
		return res, execErr
	}
	results, resErr := getResultSet(ctx, bh)
	if resErr != nil {
		return res, resErr
	}
	if execResultArrayHasData(results) {
		res.visible = true
		if results[0].GetRowCount() > 0 {
			if results[0].GetColumnCount() > 0 {
				relID, idErr := results[0].GetUint64(ctx, 0, 0)
				if idErr != nil {
					return res, idErr
				}
				res.relID = relID
			}
			if results[0].GetColumnCount() > 1 {
				logicalID, lidErr := results[0].GetUint64(ctx, 0, 1)
				if lidErr != nil {
					return res, lidErr
				}
				res.logicalID = logicalID
			}
		}
		return res, nil
	}

	bh.ClearExecResultSet()
	if execErr := bh.Exec(ctx, subSQL); execErr != nil {
		return res, execErr
	}
	subResults, subResErr := getResultSet(ctx, bh)
	if subResErr != nil {
		return res, subResErr
	}
	res.subAllowed = execResultArrayHasData(subResults)
	if !res.subAllowed {
		return res, nil
	}
	authTxn := authTxnFromBackgroundExec(ses, bh)
	if authTxn == nil {
		return res, nil
	}
	subMeta, absent, subErr := readSubscriptionMetaStrict(ctx, database, ses, authTxn, bh)
	if subErr != nil {
		return res, subErr
	}
	res.subMeta = subMeta
	res.subConfirmedAbsent = absent
	return res, nil
}

func (entry *viewDatabaseAdmissionEntry) loadBatch(ctx context.Context, ses *Session, database string, protocol int64) (retErr error) {
	dbLiteral := escapeSQLString(database)
	localSQL := sysview.MetadataVisibilityCTE(protocol) +
		fmt.Sprintf("SELECT relname, rel_id, rel_logical_id FROM __mo_visible_tables WHERE reldatabase = %s AND relkind = '%s' LIMIT %d", dbLiteral, catalog.SystemViewRel, viewMetadataEpochAdmissionMaxTables+1)
	subSQL := sysview.SubscriptionMetadataVisibilitySQL(dbLiteral, protocol) +
		fmt.Sprintf(" WHERE EXISTS (SELECT 1 FROM mo_catalog.mo_database d WHERE d.account_id = current_account_id() AND d.datname = %s AND d.dat_type = '%s') LIMIT 1", dbLiteral, catalog.SystemDBTypeSubscription)

	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		return optErr
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer bh.Close()
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() { retErr = finishTxn(ctx, bh, retErr) }()

	bh.ClearExecResultSet()
	if execErr := bh.Exec(ctx, localSQL); execErr != nil {
		return execErr
	}
	results, resErr := getResultSet(ctx, bh)
	if resErr != nil {
		return resErr
	}
	visible := make(map[string]viewCatalogIdentity)
	var totalRows uint64
	for _, er := range results {
		if er == nil {
			continue
		}
		rows := er.GetRowCount()
		totalRows += rows
		if totalRows > viewMetadataEpochAdmissionMaxTables {
			entry.batchLoaded = true
			entry.batchTooLarge = true
			return nil
		}
		for i := uint64(0); i < rows; i++ {
			name, nameErr := er.GetString(ctx, i, 0)
			if nameErr != nil {
				return nameErr
			}
			var ident viewCatalogIdentity
			if er.GetColumnCount() > 1 {
				id, idErr := er.GetUint64(ctx, i, 1)
				if idErr != nil {
					return idErr
				}
				ident.relID = id
			}
			if er.GetColumnCount() > 2 {
				lid, lidErr := er.GetUint64(ctx, i, 2)
				if lidErr != nil {
					return lidErr
				}
				ident.logicalID = lid
			}
			visible[viewAdmissionNameKey(ses, name)] = ident
		}
	}

	if err := entry.loadSubscriptionStateInTxn(ctx, ses, bh, database, subSQL); err != nil {
		return err
	}
	entry.visibleTables = visible
	entry.batchLoaded = true
	return nil
}

func (entry *viewDatabaseAdmissionEntry) loadSubscriptionStateInTxn(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	database string,
	subSQL string,
) error {
	if entry.subLoaded {
		return nil
	}
	bh.ClearExecResultSet()
	if execErr := bh.Exec(ctx, subSQL); execErr != nil {
		return execErr
	}
	subResults, subResErr := getResultSet(ctx, bh)
	if subResErr != nil {
		return subResErr
	}
	entry.subAllowed = execResultArrayHasData(subResults)
	if entry.subAllowed {
		authTxn := authTxnFromBackgroundExec(ses, bh)
		if authTxn != nil {
			subMeta, absent, subErr := readSubscriptionMetaStrict(ctx, database, ses, authTxn, bh)
			if subErr != nil {
				return subErr
			}
			entry.subMeta = subMeta
			entry.subConfirmedAbsent = absent
		}
	}
	entry.subLoaded = true
	return nil
}

func (entry *viewDatabaseAdmissionEntry) checkLargeSchemaCandidate(
	ctx context.Context,
	ses *Session,
	database string,
	table string,
	targetKey string,
	protocol int64,
) (viewPointAdmissionResult, error) {
	if ident, visible := entry.windowTables[targetKey]; visible {
		return viewPointAdmissionResult{
			visible:            true,
			relID:              ident.relID,
			logicalID:          ident.logicalID,
			subAllowed:         entry.subAllowed,
			subConfirmedAbsent: entry.subConfirmedAbsent,
			subMeta:            entry.subMeta,
		}, nil
	}
	if _, absent := entry.negativeCache[targetKey]; absent {
		return viewPointAdmissionResult{
			visible:            false,
			subAllowed:         entry.subAllowed,
			subConfirmedAbsent: entry.subConfirmedAbsent,
			subMeta:            entry.subMeta,
		}, nil
	}
	if err := entry.loadCandidateNamesBatch(ctx, ses, database, []string{table}, protocol); err != nil {
		return viewPointAdmissionResult{}, err
	}
	if ident, visible := entry.windowTables[targetKey]; visible {
		return viewPointAdmissionResult{
			visible:            true,
			relID:              ident.relID,
			logicalID:          ident.logicalID,
			subAllowed:         entry.subAllowed,
			subConfirmedAbsent: entry.subConfirmedAbsent,
			subMeta:            entry.subMeta,
		}, nil
	}
	return viewPointAdmissionResult{
		visible:            false,
		subAllowed:         entry.subAllowed,
		subConfirmedAbsent: entry.subConfirmedAbsent,
		subMeta:            entry.subMeta,
	}, nil
}

func (entry *viewDatabaseAdmissionEntry) ensureLargeCacheCapacity() {
	if entry.windowTables == nil {
		entry.windowTables = make(map[string]viewCatalogIdentity)
	}
	if entry.negativeCache == nil {
		entry.negativeCache = make(map[string]struct{})
	}
	if len(entry.windowTables) >= viewMetadataLargeCacheMaxEntries {
		clear(entry.windowTables)
	}
	if len(entry.negativeCache) >= viewMetadataLargeCacheMaxEntries {
		clear(entry.negativeCache)
	}
}

func (entry *viewDatabaseAdmissionEntry) loadCandidateNamesBatch(
	ctx context.Context,
	ses *Session,
	database string,
	tables []string,
	protocol int64,
) (retErr error) {
	if len(tables) == 0 {
		return nil
	}
	entry.ensureLargeCacheCapacity()

	// Deduplicate requested names that are not already cached.
	pendingKeys := make([]string, 0, len(tables))
	pendingLiterals := make([]string, 0, len(tables))
	seen := make(map[string]struct{}, len(tables))
	for _, tbl := range tables {
		if tbl == "" {
			continue
		}
		k := viewAdmissionNameKey(ses, tbl)
		if entry.hasFirstTarget && entry.firstTarget == k {
			continue
		}
		if _, ok := entry.windowTables[k]; ok {
			continue
		}
		if _, ok := entry.negativeCache[k]; ok {
			continue
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		pendingKeys = append(pendingKeys, k)
		pendingLiterals = append(pendingLiterals, escapeSQLString(tbl))
	}
	if len(pendingLiterals) == 0 {
		return nil
	}

	dbLiteral := escapeSQLString(database)
	subSQL := sysview.SubscriptionMetadataVisibilitySQL(dbLiteral, protocol) +
		fmt.Sprintf(" WHERE EXISTS (SELECT 1 FROM mo_catalog.mo_database d WHERE d.account_id = current_account_id() AND d.datname = %s AND d.dat_type = '%s') LIMIT 1", dbLiteral, catalog.SystemDBTypeSubscription)

	readOption, optErr := authorizationReadOption(ctx, ses, &BackgroundExecOption{forcePessimisticRC: true})
	if optErr != nil {
		return optErr
	}
	bh := ses.GetBackgroundExec(ctx, readOption)
	defer bh.Close()
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() { retErr = finishTxn(ctx, bh, retErr) }()

	ctePrefix := sysview.MetadataVisibilityCTE(protocol)
	for start := 0; start < len(pendingLiterals); start += viewMetadataPrefetchBatchSize {
		end := start + viewMetadataPrefetchBatchSize
		if end > len(pendingLiterals) {
			end = len(pendingLiterals)
		}
		localSQL := ctePrefix + fmt.Sprintf(
			"SELECT relname, rel_id, rel_logical_id FROM __mo_visible_tables WHERE reldatabase = %s AND relkind = '%s' AND relname IN (%s)",
			dbLiteral, catalog.SystemViewRel, strings.Join(pendingLiterals[start:end], ","))
		bh.ClearExecResultSet()
		if execErr := bh.Exec(ctx, localSQL); execErr != nil {
			return execErr
		}
		results, resErr := getResultSet(ctx, bh)
		if resErr != nil {
			return resErr
		}
		for _, er := range results {
			if er == nil {
				continue
			}
			rows := er.GetRowCount()
			for i := uint64(0); i < rows; i++ {
				name, nameErr := er.GetString(ctx, i, 0)
				if nameErr != nil {
					return nameErr
				}
				var ident viewCatalogIdentity
				if er.GetColumnCount() > 1 {
					id, idErr := er.GetUint64(ctx, i, 1)
					if idErr != nil {
						return idErr
					}
					ident.relID = id
				}
				if er.GetColumnCount() > 2 {
					lid, lidErr := er.GetUint64(ctx, i, 2)
					if lidErr != nil {
						return lidErr
					}
					ident.logicalID = lid
				}
				entry.windowTables[viewAdmissionNameKey(ses, name)] = ident
			}
		}
		for _, k := range pendingKeys[start:end] {
			if _, ok := entry.windowTables[k]; !ok {
				entry.negativeCache[k] = struct{}{}
			}
		}
	}

	return entry.loadSubscriptionStateInTxn(ctx, ses, bh, database, subSQL)
}

func (e *authorizationEpoch) prefetchInfoSchemaCandidates(
	ctx context.Context,
	ses *Session,
	candidates []plan2.ViewMetadataCandidate,
	protocol int64,
) error {
	if e == nil || ses == nil || len(candidates) <= 1 {
		return nil
	}
	type dbGroup struct {
		dbName string
		tables []string
	}
	groups := make(map[string]*dbGroup)
	order := make([]string, 0)
	for _, cand := range candidates {
		if cand.Database == "" || cand.Name == "" || isSystemVisibleMetadataDatabase(cand.Database, ses) {
			continue
		}
		dbKey := viewAdmissionNameKey(ses, cand.Database)
		g := groups[dbKey]
		if g == nil {
			g = &dbGroup{dbName: cand.Database}
			groups[dbKey] = g
			order = append(order, dbKey)
		}
		g.tables = append(g.tables, cand.Name)
	}
	for _, dbKey := range order {
		g := groups[dbKey]
		if len(g.tables) <= 1 {
			continue
		}
		e.mu.Lock()
		if e.viewAdmissionByDB == nil {
			e.viewAdmissionByDB = make(map[string]*viewDatabaseAdmissionEntry)
		}
		entry := e.viewAdmissionByDB[dbKey]
		if entry == nil {
			entry = &viewDatabaseAdmissionEntry{}
			e.viewAdmissionByDB[dbKey] = entry
		}
		e.mu.Unlock()

		entry.mu.Lock()
		var err error
		if !entry.batchLoaded && !entry.batchTooLarge {
			err = entry.loadBatch(ctx, ses, g.dbName, protocol)
		}
		if err == nil && entry.batchTooLarge {
			err = entry.loadCandidateNamesBatch(ctx, ses, g.dbName, g.tables, protocol)
		}
		entry.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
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

func verifyUncommittedLocalRelationInAuthSnapshot(ctx context.Context, ses *Session, database, table string, relID uint64) (allowed bool, retErr error) {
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
	if relID != 0 {
		committedSQL = fmt.Sprintf(
			"SELECT 1 FROM mo_catalog.mo_tables WHERE account_id = current_account_id() AND rel_id = %d LIMIT 1",
			relID,
		)
	}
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
