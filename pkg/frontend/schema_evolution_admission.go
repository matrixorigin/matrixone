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
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

type schemaEvolutionExclusiveAdmissionKey struct{}

// withSchemaEvolutionExclusiveAdmission requests Exclusive mode on the global
// admission row A when a restore transaction already contains evolved tables,
// avoiding an A-S -> A-X lock upgrade when publication replay runs before the
// deferred coverage check.
func withSchemaEvolutionExclusiveAdmission(ctx context.Context) context.Context {
	return context.WithValue(ctx, schemaEvolutionExclusiveAdmissionKey{}, true)
}

func useExclusiveSchemaEvolutionAdmission(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	exclusive, _ := ctx.Value(schemaEvolutionExclusiveAdmissionKey{}).(bool)
	return exclusive
}

func quotedSystemDatabasesSQL() string {
	quoted := make([]string, 0, len(catalog.SystemDatabases))
	for _, db := range catalog.SystemDatabases {
		quoted = append(quoted, sqlquote.String(db))
	}
	return strings.Join(quoted, ",")
}

func readExecResultExtraInfo(ctx context.Context, er ExecResult, row, col uint64) ([]byte, error) {
	isNull, err := er.ColumnIsNull(ctx, row, col)
	if err != nil || isNull {
		return nil, err
	}
	raw, err := er.GetString(ctx, row, col)
	if err != nil {
		return nil, err
	}
	return []byte(raw), nil
}

func buildPublicationListedMembersSQL(dbId uint64, members []string, lowerCaseTableNames int64) string {
	if lowerCaseTableNames == 2 {
		needsSuperset := false
		lowerQuoted := make([]string, 0, len(members))
		for _, member := range members {
			if !utf8.ValidString(member) {
				needsSuperset = true
				break
			}
			lowerQuoted = append(lowerQuoted, sqlquote.String(tree.NewCStr(member, 2).Compare()))
		}
		if needsSuperset {
			return fmt.Sprintf(
				"select relname, relkind, extra_info from mo_catalog.mo_tables where reldatabase_id = %d",
				dbId,
			)
		}
		return fmt.Sprintf(
			"select relname, relkind, extra_info from mo_catalog.mo_tables where reldatabase_id = %d and lower(relname) in (%s)",
			dbId, strings.Join(lowerQuoted, ","),
		)
	}
	quoted := make([]string, 0, len(members))
	for _, member := range members {
		quoted = append(quoted, sqlquote.String(member))
	}
	return fmt.Sprintf(
		"select relname, relkind, extra_info from mo_catalog.mo_tables where reldatabase_id = %d and relname in (%s)",
		dbId, strings.Join(quoted, ","),
	)
}

func findEvolvedTableInDatabase(ctx context.Context, bh BackgroundExec, dbId uint64) (bool, string, error) {
	if useExclusiveSchemaEvolutionAdmission(ctx) {
		batch := compile.SchemaEvolutionDeferredBatchFromContext(ctx)
		if batch != nil {
			table, known := batch.DatabaseEvolution(dbId)
			if known {
				return table != "", table, nil
			}
		}
		return false, "", moerr.NewInternalErrorf(ctx, "cannot scan existing database %d under exclusive schema evolution admission", dbId)
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	query := fmt.Sprintf(
		"select relname, extra_info from mo_catalog.mo_tables where reldatabase_id = %d and relkind = '%s'",
		dbId, catalog.SystemOrdinaryRel,
	)
	bh.ClearExecResultSet()
	defer bh.ClearExecResultSet()
	if err := bh.Exec(sysCtx, query); err != nil {
		return false, "", err
	}
	results, err := getResultSet(sysCtx, bh)
	if err != nil {
		return false, "", err
	}
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			extraBytes, err := readExecResultExtraInfo(sysCtx, er, row, 1)
			if err != nil {
				return false, "", err
			}
			evolved, err := catalog.ExtraInfoHasSchemaEvolved(extraBytes)
			if err != nil {
				return false, "", err
			}
			if evolved {
				relName, err := er.GetString(sysCtx, row, 0)
				if err != nil {
					return false, "", err
				}
				return true, relName, nil
			}
		}
	}
	return false, "", nil
}

// Account-level replay under A-X can use the private databases created by
// the restore transaction. The database catalog read also detects an unknown
// live database, for which the batch cannot prove absence of evolved tables.
func rejectExclusiveAccountPublication(ctx context.Context, bh BackgroundExec, accountID uint32) error {
	batch := compile.SchemaEvolutionDeferredBatchFromContext(ctx)
	if batch == nil {
		return moerr.NewInternalError(ctx, "exclusive publication replay requires a schema evolution batch")
	}
	for _, target := range batch.Tables() {
		if target.AccountID == accountID {
			return moerr.NewNotSupportedf(ctx, "publication cannot cover schema-evolved table %s.%s", target.Database, target.Table)
		}
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf("select dat_id from mo_catalog.mo_database where account_id = %d and datname not in (%s) and coalesce(dat_type, '') <> '%s'", accountID, quotedSystemDatabasesSQL(), catalog.SystemDBTypeSubscription)
	bh.ClearExecResultSet()
	defer bh.ClearExecResultSet()
	if err := bh.Exec(sysCtx, sql); err != nil {
		return err
	}
	results, err := getResultSet(sysCtx, bh)
	if err != nil {
		return err
	}
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			id, err := er.GetUint64(sysCtx, row, 0)
			if err != nil {
				return err
			}
			if !batch.CreatedDatabase(id) {
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		}
	}
	return nil
}

// rejectEvolvedPublicationTables enforces Invariant I1 on the publication
// consumer side. Callers MUST invoke this strictly AFTER acquiring A-S via
// lockPublicationSchemaEvolution and advancing past the TN logtail read barrier.
//
// Rules (symmetric with compile.CheckSchemaEvolutionSourceCovered):
//   - DATABASE *: reject if any user table in pubAccountID is SchemaEvolved.
//   - DATABASE db / TABLE *: reject if any ordinary table in dbId is SchemaEvolved.
//   - Explicit table_list on dbId: point-query only the listed members in dbId.
//     Reject if any listed member is an evolved table, or if any listed member is
//     a view (relkind = 'v') and dbId contains any evolved ordinary table (no
//     view SQL parsing).
func rejectEvolvedPublicationTables(
	ctx context.Context,
	bh BackgroundExec,
	pubAccountID uint32,
	dbId uint64,
	dbName string,
	tablesStr string,
	lowerCaseTableNames int64,
) error {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	if dbName == pubsub.TableAll {
		if useExclusiveSchemaEvolutionAdmission(ctx) {
			return rejectExclusiveAccountPublication(ctx, bh, pubAccountID)
		}
		query := fmt.Sprintf(
			"select reldatabase, relname, extra_info from mo_catalog.mo_tables "+
				"where account_id = %d and relkind = '%s' and reldatabase not in (%s)",
			pubAccountID, catalog.SystemOrdinaryRel, quotedSystemDatabasesSQL(),
		)
		bh.ClearExecResultSet()
		defer bh.ClearExecResultSet()
		if err := bh.Exec(sysCtx, query); err != nil {
			return err
		}
		results, err := getResultSet(sysCtx, bh)
		if err != nil {
			return err
		}
		for _, er := range results {
			for row := uint64(0); row < er.GetRowCount(); row++ {
				extraBytes, err := readExecResultExtraInfo(sysCtx, er, row, 2)
				if err != nil {
					return err
				}
				evolved, err := catalog.ExtraInfoHasSchemaEvolved(extraBytes)
				if err != nil {
					return err
				}
				if evolved {
					rowDB, err := er.GetString(sysCtx, row, 0)
					if err != nil {
						return err
					}
					rowTbl, err := er.GetString(sysCtx, row, 1)
					if err != nil {
						return err
					}
					return moerr.NewNotSupportedf(
						ctx,
						"publication cannot cover schema-evolved table %s.%s",
						rowDB, rowTbl,
					)
				}
			}
		}
		return nil
	}

	if dbId == 0 {
		return moerr.NewInternalErrorf(ctx, "publication evolution check requires non-zero database id for '%s'", dbName)
	}

	if tablesStr == pubsub.TableAll {
		evolved, tblName, err := findEvolvedTableInDatabase(ctx, bh, dbId)
		if err != nil {
			return err
		}
		if evolved {
			return moerr.NewNotSupportedf(
				ctx,
				"publication cannot cover schema-evolved table %s.%s",
				dbName, tblName,
			)
		}
		return nil
	}

	members := splitPublicationPersistedTableList(tablesStr)
	if len(members) == 0 {
		return nil
	}

	// A private restored database has no unrecorded evolved tables. Under
	// A-X inspect only the batch targets and the listed view names.
	if useExclusiveSchemaEvolutionAdmission(ctx) {
		batch := compile.SchemaEvolutionDeferredBatchFromContext(ctx)
		if batch != nil && batch.CreatedDatabase(dbId) {
			var evolvedTable string
			for _, target := range batch.Tables() {
				if target.DatabaseID != dbId {
					continue
				}
				evolvedTable = target.Table
				for _, member := range members {
					if compile.SchemaEvolutionNameMatches(member, target.Table, lowerCaseTableNames) {
						return moerr.NewNotSupportedf(ctx, "publication cannot cover schema-evolved table %s.%s", dbName, target.Table)
					}
				}
			}
			if evolvedTable == "" {
				return nil
			}
			views, err := (bgSchemaEvolutionCatalogReader{bh: bh}).QueryMoTablesViews(ctx, compile.BuildListedViewsPointQuerySQL(dbId, members, lowerCaseTableNames))
			if err != nil {
				return err
			}
			for _, view := range views {
				for _, member := range members {
					if compile.SchemaEvolutionNameMatches(member, view, lowerCaseTableNames) {
						return moerr.NewNotSupportedf(ctx, "publication cannot cover view %s.%s while database contains schema-evolved table %s.%s", dbName, view, dbName, evolvedTable)
					}
				}
			}
			return nil
		}
		// Mode 2's malformed-byte fallback reads the whole relation catalog.
		// A-X must never enter that path for a live database.
		if lowerCaseTableNames == 2 {
			for _, member := range members {
				if !utf8.ValidString(member) {
					return moerr.NewInternalErrorf(ctx, "cannot evaluate non-UTF8 publication member %q under exclusive schema evolution admission", member)
				}
			}
		}
	}

	memberKeys := make(map[string]struct{}, len(members))
	for _, member := range members {
		key := member
		if lowerCaseTableNames != 0 {
			key = tree.NewCStr(member, lowerCaseTableNames).Compare()
		}
		memberKeys[key] = struct{}{}
	}

	query := buildPublicationListedMembersSQL(dbId, members, lowerCaseTableNames)
	bh.ClearExecResultSet()
	if err := bh.Exec(sysCtx, query); err != nil {
		bh.ClearExecResultSet()
		return err
	}
	results, err := getResultSet(sysCtx, bh)
	bh.ClearExecResultSet()
	if err != nil {
		return err
	}

	var matchedView string
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			relName, err := er.GetString(sysCtx, row, 0)
			if err != nil {
				return err
			}
			key := relName
			if lowerCaseTableNames != 0 {
				key = tree.NewCStr(relName, lowerCaseTableNames).Compare()
			}
			if _, ok := memberKeys[key]; !ok {
				continue
			}
			relKind, err := er.GetString(sysCtx, row, 1)
			if err != nil {
				return err
			}
			switch relKind {
			case catalog.SystemOrdinaryRel:
				extraBytes, err := readExecResultExtraInfo(sysCtx, er, row, 2)
				if err != nil {
					return err
				}
				evolved, err := catalog.ExtraInfoHasSchemaEvolved(extraBytes)
				if err != nil {
					return err
				}
				if evolved {
					return moerr.NewNotSupportedf(
						ctx,
						"publication cannot cover schema-evolved table %s.%s",
						dbName, relName,
					)
				}
			case catalog.SystemViewRel:
				if matchedView == "" {
					matchedView = relName
				}
			}
		}
	}

	if matchedView != "" {
		evolved, evolvedTbl, err := findEvolvedTableInDatabase(ctx, bh, dbId)
		if err != nil {
			return err
		}
		if evolved {
			return moerr.NewNotSupportedf(
				ctx,
				"publication cannot cover view %s.%s while database contains schema-evolved table %s.%s",
				dbName, matchedView, dbName, evolvedTbl,
			)
		}
	}
	return nil
}

type bgSchemaEvolutionCatalogReader struct {
	bh BackgroundExec
}

func (r bgSchemaEvolutionCatalogReader) QueryMoPubsColumns(ctx context.Context) (compile.PublicationCatalogLayout, error) {
	return publicationCatalogLayout(ctx, r.bh, 0)
}

func (r bgSchemaEvolutionCatalogReader) QueryMoPubs(ctx context.Context, sql string) ([]compile.SchemaEvolutionPubRow, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	r.bh.ClearExecResultSet()
	defer r.bh.ClearExecResultSet()
	if err := r.bh.Exec(sysCtx, sql); err != nil {
		return nil, err
	}
	results, err := getResultSet(sysCtx, r.bh)
	if err != nil {
		return nil, err
	}
	var rows []compile.SchemaEvolutionPubRow
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			pubName, err := er.GetString(sysCtx, row, 0)
			if err != nil {
				return nil, err
			}
			dbName, err := er.GetString(sysCtx, row, 1)
			if err != nil {
				return nil, err
			}
			tableList, err := er.GetString(sysCtx, row, 2)
			if err != nil {
				return nil, err
			}
			var scopeKind uint8
			if isNull, err := er.ColumnIsNull(sysCtx, row, 3); err != nil {
				return nil, err
			} else if !isNull {
				val, err := er.GetUint64(sysCtx, row, 3)
				if err != nil {
					return nil, err
				}
				scopeKind = uint8(val)
			}
			var queryDef string
			if isNull, err := er.ColumnIsNull(sysCtx, row, 4); err != nil {
				return nil, err
			} else if !isNull {
				queryDef, err = er.GetString(sysCtx, row, 4)
				if err != nil {
					return nil, err
				}
			}
			rows = append(rows, compile.SchemaEvolutionPubRow{
				PubName:         pubName,
				DatabaseName:    dbName,
				TableList:       tableList,
				ScopeKind:       scopeKind,
				QueryDefinition: queryDef,
			})
		}
	}
	return rows, nil
}

func (r bgSchemaEvolutionCatalogReader) QueryMoTablesViews(ctx context.Context, sql string) ([]string, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	r.bh.ClearExecResultSet()
	defer r.bh.ClearExecResultSet()
	if err := r.bh.Exec(sysCtx, sql); err != nil {
		return nil, err
	}
	results, err := getResultSet(sysCtx, r.bh)
	if err != nil {
		return nil, err
	}
	var views []string
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			name, err := er.GetString(sysCtx, row, 0)
			if err != nil {
				return nil, err
			}
			views = append(views, name)
		}
	}
	return views, nil
}

func (r bgSchemaEvolutionCatalogReader) QueryMoTablesOrdinary(ctx context.Context, sql string) ([]compile.SchemaEvolutionTableRow, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	r.bh.ClearExecResultSet()
	defer r.bh.ClearExecResultSet()
	if err := r.bh.Exec(sysCtx, sql); err != nil {
		return nil, err
	}
	results, err := getResultSet(sysCtx, r.bh)
	if err != nil {
		return nil, err
	}
	var rows []compile.SchemaEvolutionTableRow
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			name, err := er.GetString(sysCtx, row, 0)
			if err != nil {
				return nil, err
			}
			extraBytes, err := readExecResultExtraInfo(sysCtx, er, row, 1)
			if err != nil {
				return nil, err
			}
			rows = append(rows, compile.SchemaEvolutionTableRow{
				TableName: name,
				ExtraInfo: extraBytes,
			})
		}
	}
	return rows, nil
}

func (r bgSchemaEvolutionCatalogReader) QueryMoCDCTasks(ctx context.Context, sql string) ([]compile.SchemaEvolutionCDCRow, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	r.bh.ClearExecResultSet()
	defer r.bh.ClearExecResultSet()
	if err := r.bh.Exec(sysCtx, sql); err != nil {
		return nil, err
	}
	results, err := getResultSet(sysCtx, r.bh)
	if err != nil {
		return nil, err
	}
	var rows []compile.SchemaEvolutionCDCRow
	for _, er := range results {
		for row := uint64(0); row < er.GetRowCount(); row++ {
			taskName, err := er.GetString(sysCtx, row, 0)
			if err != nil {
				return nil, err
			}
			tables, err := er.GetString(sysCtx, row, 1)
			if err != nil {
				return nil, err
			}
			var filters string
			if isNull, err := er.ColumnIsNull(sysCtx, row, 2); err != nil {
				return nil, err
			} else if !isNull {
				filters, err = er.GetString(sysCtx, row, 2)
				if err != nil {
					return nil, err
				}
			}
			rows = append(rows, compile.SchemaEvolutionCDCRow{
				TaskName: taskName,
				Tables:   tables,
				Filters:  filters,
			})
		}
	}
	return rows, nil
}

// flushSchemaEvolutionDeferredBatch verifies all deferred evolved tables and
// guarded views collected during a multi-table clone or restore transaction.
//
// View-only batches hold A-S. Mixed batches hold A-X and use the database
// creation and evolved-table records instead of scanning ordinary tables.
func flushSchemaEvolutionDeferredBatch(
	ctx context.Context,
	bh BackgroundExec,
	batch *compile.SchemaEvolutionDeferredBatch,
	lowerCaseTableNames int64,
) error {
	if batch == nil || !batch.HasChecks() {
		return nil
	}
	tables := batch.Tables()
	views := batch.Views()
	reader := bgSchemaEvolutionCatalogReader{bh: bh}

	// In a private new database, a view-only batch cannot contain any
	// evolved table and concurrent DDL cannot introduce one before commit.
	if len(tables) == 0 {
		views = slices.DeleteFunc(views, func(view compile.SchemaEvolutionDeferredView) bool { return batch.CreatedDatabase(view.DatabaseID) })
		if len(views) == 0 {
			return nil
		}
	}
	if len(tables) > 0 {
		ctx = withSchemaEvolutionExclusiveAdmission(ctx)
	}
	if err := lockPublicationSchemaEvolution(ctx, bh); err != nil {
		return err
	}

	op := backgroundExecTxnOperator(bh)
	tableReader := reader
	if back, native := bh.(*backExec); native {
		if op == nil {
			return moerr.NewInternalError(ctx, "missing schema evolution admission transaction")
		}
		if len(tables) > 1 {
			// Borrow the frontier established by the admission SQL. Running
			// each lookup as another top-level RC statement on bh would
			// advance the snapshot and invalidate the previous catalog reads.
			shared := back.backSes.GetShareTxnBackgroundExec(ctx, false)
			defer shared.Close()
			tableReader.bh = shared
		}
	}
	if err := compile.CheckDeferredSchemaEvolutionTables(ctx, tableReader, op, tables, lowerCaseTableNames); err != nil {
		return err
	}
	for _, view := range views {
		if err := compile.CheckDeferredViewSchemaEvolutionPostBarrier(ctx, reader, view, lowerCaseTableNames, batch); err != nil {
			return err
		}
	}
	return nil
}
