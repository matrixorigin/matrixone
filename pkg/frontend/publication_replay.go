// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"go.uber.org/zap"
)

func accountPublicationsAtTS(ctx context.Context, bh BackgroundExec, accountID uint32, ts int64) ([]*pubsub.PubInfo, error) {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	query := getAllPubInfoSql + fmt.Sprintf(" {MO_TS = %d} where account_id = %d order by pub_name", ts, accountID)
	bh.ClearExecResultSet()
	if err := bh.Exec(sysCtx, publicationCatalogProjection(sysCtx, bh, query, ts)); err != nil {
		return nil, err
	}
	rows, err := getResultSet(sysCtx, bh)
	if err != nil {
		return nil, err
	}
	return extractPubInfosFromExecResult(sysCtx, rows)
}

// Single-account restore cannot safely transfer historical subscriber bindings
// to a different generation of the publisher. Check before account creation,
// which can commit independently of the enclosing restore transaction.
func checkAccountPublicationRestoreGeneration(
	ctx context.Context, bh BackgroundExec, sourceName, targetName string, sourceID, targetID uint32, targetExists bool, ts int64,
) error {
	if sourceName != targetName || targetExists && sourceID == targetID {
		return nil
	}
	pubs, err := accountPublicationsAtTS(ctx, bh, sourceID, ts)
	if err != nil {
		return err
	}
	if len(pubs) != 0 {
		return moerr.NewInternalErrorf(ctx, "cannot restore publication %s: publisher account identity changed", pubs[0].PubName)
	}
	return nil
}

// Before taking database locks, pin the historical explicit grantees to
// their current account identities. An account recreated under the same
// name must not receive the old grant. ACCOUNT ALL keeps its dynamic scope.
func prepareAccountPublicationRestore(
	ctx context.Context, bh BackgroundExec, sourceID, targetID uint32, ts int64,
) ([]*pubsub.PubInfo, error) {
	if sourceID != targetID {
		return nil, nil // Cross-account clones do not copy publication grants.
	}
	pubs, err := accountPublicationsAtTS(ctx, bh, sourceID, ts)
	if err != nil {
		return nil, err
	}
	publisherCtx := defines.AttachAccountId(ctx, targetID)
	if len(pubs) != 0 {
		_, accounts, err := getAccounts(ctx, bh, false)
		if err != nil {
			return nil, err
		}
		sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
		targets := make(map[int32]*pubsub.AccountInfo)
		for _, pub := range pubs {
			if pub.DbName != pubsub.TableAll {
				// Ordinary CREATE can fall back to a database in another
				// account. Single-account restore must own the historical source.
				query := fmt.Sprintf(
					"select datname from mo_catalog.mo_database {MO_TS = %d} where account_id = %d and dat_id = %d and datname = %s",
					ts, sourceID, pub.DbId, quoteSQLStringLiteral(pub.DbName),
				)
				rows, err := getStringColsListFromTS(publisherCtx, bh, query, sourceID, targetID, 0)
				if err != nil {
					return nil, err
				}
				if len(rows) != 1 {
					return nil, moerr.NewInternalErrorf(ctx, "cannot restore publication %s: historical database is outside the account restore", pub.PubName)
				}
			}
			if strings.ToLower(pub.SubAccountsStr) == pubsub.AccountAll {
				continue
			}
			for _, name := range pub.GetSubAccountNames() {
				account := accounts[name]
				if account == nil {
					return nil, moerr.NewInternalErrorf(ctx, "cannot restore publication %s: subscriber account %s no longer exists", pub.PubName, name)
				}
				if _, locked := targets[account.Id]; locked {
					continue
				}
				query := fmt.Sprintf("select account_id from mo_catalog.mo_account {MO_TS = %d} where account_name = %s", ts, quoteSQLStringLiteral(name))
				oldID, err := getAccountIdHelper(sysCtx, bh, query, name)
				if err != nil {
					return nil, err
				}
				if uint32(account.Id) != oldID {
					return nil, moerr.NewInternalErrorf(ctx, "cannot restore publication %s: subscriber account %s identity changed", pub.PubName, name)
				}
				targets[account.Id] = account
			}
		}
		if err := lockPublicationTargetAccounts(ctx, bh, targets, false); err != nil {
			return nil, err
		}
	}

	// Drop publications through the ordinary lifecycle so existing subscriber
	// databases keep their rows. This also covers DATABASE * publications,
	// which are not tied to any database dropped by the restore.
	current, err := getPubInfos(publisherCtx, bh, "")
	if err != nil {
		return nil, err
	}
	for _, pub := range current {
		if err := dropPublication(publisherCtx, bh, true, pub.PubAccountName, pub.PubName); err != nil {
			return nil, err
		}
	}
	if state := queryPublicationRestoreState(ctx); state != nil {
		for _, pub := range pubs {
			if pub.IsQuery() && !pub.InvalidScope {
				state.addDependencies(pub.PubAccountId, pub.DbName, pub.QueryDefinition)
			}
		}
	}
	return pubs, nil
}

func publicationStatementForReplay(pub *pubsub.PubInfo) *tree.CreatePublication {
	// Catalog names are already canonical. Reparsing SQL with a different
	// lower_case_table_names mode could select a case-distinct private table.
	// Build the internal AST directly, preserving both names and grants. This
	// also supports empty account/table lists that CREATE's grammar cannot spell.
	// The caller carries the separate all-tables bit: an empty AST table list
	// alone cannot distinguish zero selected tables from an omitted TABLE clause.
	var tables tree.TableNames
	if pub.TablesStr != pubsub.TableAll && pub.TablesStr != "" {
		names := strings.Split(pub.TablesStr, pubsub.Sep)
		tables = make(tree.TableNames, 0, len(names))
		for _, name := range names {
			tables = append(tables, tree.NewTableName(tree.Identifier(name), tree.ObjectNamePrefix{}, nil))
		}
	}
	allAccounts := strings.EqualFold(pub.SubAccountsStr, pubsub.AccountAll)
	var accounts tree.IdentifierList
	if !allAccounts {
		for _, name := range pub.GetSubAccountNames() {
			accounts = append(accounts, tree.Identifier(name))
		}
	}
	return tree.NewCreatePublication(false, tree.Identifier(pub.PubName), tree.Identifier(pub.DbName), tables,
		tree.NewAccountsSetOption(allAccounts, accounts, nil, nil), pub.Comment)
}

// A restore transaction prepares every publication's recipient and database
// locks, then locks the union of QUERY sources before the first admission lock.
type publicationReplayBatch struct {
	sources []queryPublicationRestoreSource
	writes  []func() error
}

func (batch *publicationReplayBatch) add(meta *plan2.SubscriptionMeta, def *pubsub.QueryPublicationDefinition, write func() error) {
	if def != nil && !def.Unavailable {
		for _, source := range def.Sources {
			batch.sources = append(batch.sources, queryPublicationRestoreSource{
				account: uint32(meta.AccountId), db: meta.DbName, table: source.Name,
			})
		}
	}
	batch.writes = append(batch.writes, write)
}

func publicationMemberSources(ctx context.Context, dbName, tablesStr string) ([]queryPublicationRestoreSource, error) {
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	names := compile.SchemaEvolutionMemberLockNames(splitPublicationPersistedTableList(tablesStr))
	sources := make([]queryPublicationRestoreSource, 0, len(names))
	for _, name := range names {
		sources = append(sources, queryPublicationRestoreSource{account: account, db: dbName, table: name})
	}
	return sources, nil
}

func lockPublicationMemberSources(ctx context.Context, bh BackgroundExec, sources []queryPublicationRestoreSource) error {
	slices.SortFunc(sources, func(a, b queryPublicationRestoreSource) int {
		if a.account != b.account {
			return cmp.Compare(a.account, b.account)
		}
		if a.db != b.db {
			return strings.Compare(a.db, b.db)
		}
		return strings.Compare(a.table, b.table)
	})
	for _, source := range slices.Compact(sources) {
		sourceCtx := defines.AttachAccountId(ctx, source.account)
		if err := lockQueryPublicationSourceRow(sourceCtx, bh, source.account, source.db, source.table); err != nil {
			return err
		}
	}
	return nil
}

func (batch *publicationReplayBatch) write(ctx context.Context, bh BackgroundExec) error {
	if err := lockPublicationMemberSources(ctx, bh, batch.sources); err != nil {
		return err
	}

	for _, write := range batch.writes {
		if err := write(); err != nil {
			return err
		}
	}
	return nil
}

// createPublicationFromRestoreInfo keeps replay on the ordinary creation path,
// including current database identity, historical principals and subscriber state.
func createPublicationFromRestoreInfo(ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64, omittedViews map[restoreObjectName]struct{}, batch *publicationReplayBatch) error {
	if pub.InvalidScope {
		return moerr.NewInvalidInputf(ctx, "cannot restore publication %s with invalid scope", pub.PubName)
	}
	if pub.IsQuery() {
		return replayQueryPublication(ctx, bh, pub, ts, batch)
	}
	replay, err := publicationInfoForBulkRestore(ctx, bh, pub, ts, omittedViews)
	if err != nil {
		return err
	}
	statement := publicationStatementForReplay(replay)
	defer statement.Free()
	var lowerCaseTableNames int64
	if publicationCreateValidatesTableScope(statement) {
		lowerCaseTableNames, err = publicationBackgroundLowerCaseTableNames(ctx, bh)
		if err != nil {
			return err
		}
	}
	return preparePublicationCreate(ctx, bh, statement, replay.TablesStr == pubsub.TableAll, lowerCaseTableNames, batch, nil)
}

// publicationOmittedViews records only omissions confirmed by this restore's
// view owner. Database-qualified keys cannot hide same-named objects elsewhere.
func publicationOmittedViews(views map[string]*tableInfo) map[restoreObjectName]struct{} {
	var omitted map[restoreObjectName]struct{}
	for _, info := range views {
		if info != nil && info.typ == view && info.unservable {
			if omitted == nil {
				omitted = make(map[restoreObjectName]struct{})
			}
			omitted[restoreObjectName{info.dbName, info.tblName}] = struct{}{}
		}
	}
	return omitted
}

// Bulk restore deliberately omits external tables and known unservable views.
// Remove only those historical objects from an explicit selection, not arbitrary missing tables:
// ordinary creation validation must still catch an incomplete restore. Use the
// source tenant and timestamp, since current metadata has already been replaced.
func publicationInfoForBulkRestore(ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64, omittedViews map[restoreObjectName]struct{}) (*pubsub.PubInfo, error) {
	if pub.TablesStr == pubsub.TableAll || pub.TablesStr == "" {
		return pub, nil
	}
	target, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	tables, err := showFullTablesFromTS(ctx, "", bh, pub.DbName, "", ts, pub.PubAccountId, target)
	if err != nil {
		return nil, err
	}
	omitted := make(map[string]struct{})
	for _, table := range tables {
		_, skippedView := omittedViews[restoreObjectName{table.dbName, table.tblName}]
		if shouldSkipRestoreTableInBulk(table) || table.typ == view && skippedView {
			omitted[table.tblName] = struct{}{}
		}
	}
	var selected []string
	for _, name := range strings.Split(pub.TablesStr, pubsub.Sep) {
		if _, skip := omitted[name]; !skip {
			selected = append(selected, name)
		}
	}
	// Never mutate snapshot metadata or turn an emptied explicit list into ALL.
	replay := *pub
	replay.TablesStr = strings.Join(selected, pubsub.Sep)
	return &replay, nil
}

type queryPublicationRestoreKey struct{}

type queryPublicationRestoreSource struct {
	account   uint32
	db, table string
}

type queryPublicationRestoreTarget struct {
	source, target uint32
	db, table      string
}

type queryPublicationRestore struct {
	needed       map[queryPublicationRestoreSource]struct{}
	recreated    map[queryPublicationRestoreTarget]uint64
	pitrReplayDB bool
}

func trackQueryPublicationRestore(ctx context.Context) context.Context {
	return context.WithValue(ctx, queryPublicationRestoreKey{}, &queryPublicationRestore{
		recreated: make(map[queryPublicationRestoreTarget]uint64),
	})
}

func queryPublicationRestoreState(ctx context.Context) *queryPublicationRestore {
	state, _ := ctx.Value(queryPublicationRestoreKey{}).(*queryPublicationRestore)
	return state
}

// Only publications eligible for this restore request influence identity
// capture. A catalog without QUERY has no additional per-table work.
func loadQueryPublicationRestoreDependencies(
	ctx context.Context, bh BackgroundExec, ts int64, sourceAccount *uint32, dbName string,
) error {
	state := queryPublicationRestoreState(ctx)
	scope, definition := publicationCatalogColumns(ctx, bh, ts)
	if scope != "scope_kind" || definition != "query_definition" {
		return nil
	}
	sql := fmt.Sprintf("select account_id, database_name, query_definition from mo_catalog.mo_pubs {MO_TS = %d} where scope_kind = %d",
		ts, pubsub.PublicationScopeQuery)
	if sourceAccount != nil {
		sql += fmt.Sprintf(" and account_id = %d", *sourceAccount)
	}
	if dbName != "" {
		sql += " and database_name = " + sqlquote.String(dbName)
	}
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(systemCtx, sql); err != nil {
		return err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			accountID, err := result.GetUint64(ctx, row, 0)
			if err != nil {
				return err
			}
			db, err := result.GetString(ctx, row, 1)
			if err != nil {
				return err
			}
			raw, err := result.GetString(ctx, row, 2)
			if err != nil {
				continue
			}
			state.addDependencies(uint32(accountID), db, raw)
		}
	}
	return nil
}

func (state *queryPublicationRestore) addDependencies(accountID uint32, db, raw string) {
	def, err := pubsub.DecodeQueryPublication(raw)
	if err != nil || def.Unavailable {
		return
	}
	if state.needed == nil {
		state.needed = make(map[queryPublicationRestoreSource]struct{})
	}
	for _, relation := range def.Sources {
		state.needed[queryPublicationRestoreSource{account: accountID, db: db, table: relation.Name}] = struct{}{}
	}
}

func recordQueryPublicationRestoreTable(ctx context.Context, bh BackgroundExec, source, target uint32, tbl *tableInfo) {
	state := queryPublicationRestoreState(ctx)
	if state == nil || tbl.relKind != catalog.SystemOrdinaryRel || needSkipDb(tbl.dbName) {
		return
	}
	if _, needed := state.needed[queryPublicationRestoreSource{account: source, db: tbl.dbName, table: tbl.tblName}]; !needed {
		return
	}
	back, ok := bh.(*backExec)
	if !ok {
		return
	}
	handler := back.backSes.GetTxnHandler()
	targetCtx := defines.AttachAccountId(ctx, target)
	db, err := handler.GetStorage().Database(targetCtx, tbl.dbName, handler.GetTxn())
	if err != nil {
		return
	}
	relation, err := db.Relation(targetCtx, tbl.tblName, nil)
	if err != nil {
		return
	}
	state.recreated[queryPublicationRestoreTarget{source: source, target: target, db: tbl.dbName, table: tbl.tblName}] = relation.GetTableID(targetCtx)
}

func replayQueryPublication(ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64, batch *publicationReplayBatch) error {
	fail := func() error {
		return moerr.NewInvalidInputf(ctx, "cannot restore query publication %s: source identity or schema changed", pub.PubName)
	}
	state := queryPublicationRestoreState(ctx)
	ses := queryPublicationSessionFromExec(bh)
	if state == nil || ses == nil || ts <= 0 {
		return fail()
	}
	definition, err := pubsub.DecodeQueryPublication(pub.QueryDefinition)
	if err != nil {
		return fail()
	}
	selectStmt, err := plan2.ParseQueryPublicationSelect(ctx, definition)
	if err != nil {
		return fail()
	}
	defer selectStmt.Free()
	target, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	tcc := InitTxnCompilerContext(pub.DbName)
	tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses})
	historicalMeta := &plan.SubscriptionMeta{DbName: pub.DbName, AccountId: int32(pub.PubAccountId), QueryDatabaseId: pub.DbId}
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
	if !definition.Unavailable {
		available, checkErr := queryPublicationHistoricalSourcesMatch(definition, func(name string) (*plan.TableDef, error) {
			_, table, err := tcc.ResolveQueryPublicationSource(historicalMeta, name, snapshot)
			return table, err
		})
		if checkErr != nil {
			return checkErr
		}
		if available {
			historical, bindErr := plan2.RebindQueryPublicationDefinition(tcc, plan2.DeepCopySelect(selectStmt), historicalMeta, snapshot, definition)
			if bindErr != nil {
				return bindErr
			}
			available = plan2.QueryPublicationContractMatches(definition, historical, true)
		}
		definition.Unavailable = !available
	}

	handler := ses.GetTxnHandler()
	db, err := handler.GetStorage().Database(ctx, pub.DbName, handler.GetTxn())
	if err != nil {
		return fail()
	}
	dbID, err := strconv.ParseUint(db.GetDatabaseId(ctx), 10, 64)
	if err != nil || dbID == pub.DbId {
		return fail()
	}
	restored := definition
	if definition.Unavailable {
		getLogger(ses.GetService()).Warn("query publication is unavailable in the restored snapshot",
			zap.String("database", pub.DbName), zap.String("publication", pub.PubName), zap.Int64("snapshot-ts", ts))
	} else {
		meta := &plan.SubscriptionMeta{DbName: pub.DbName, AccountId: int32(target), QueryDatabaseId: dbID}
		restored, err = plan2.RebindQueryPublicationDefinition(tcc, selectStmt, meta, nil, definition)
		if err != nil {
			return err
		}
		if !plan2.QueryPublicationContractMatches(definition, restored, false) {
			return fail()
		}
		for _, relation := range restored.Sources {
			key := queryPublicationRestoreTarget{source: pub.PubAccountId, target: target, db: pub.DbName, table: relation.Name}
			if relation.PhysicalID == 0 || state.recreated[key] != relation.PhysicalID {
				return fail()
			}
		}
		restored.Version, restored.ID = definition.Version, definition.ID
		// Keep the frozen SQL. Only the proved physical binding changes.
		restored.SQL = definition.SQL
	}

	statement := publicationStatementForReplay(pub)
	defer statement.Free()
	statement.Query = selectStmt
	return preparePublicationCreate(ctx, bh, statement, false, restored.LowerCaseTableNames, batch, restored)
}

// Missing historical objects and changed signatures are stale catalog state.
// Continue checking every source so a separate storage error is not masked.
func queryPublicationHistoricalSourcesMatch(definition *pubsub.QueryPublicationDefinition, resolve func(string) (*plan.TableDef, error)) (bool, error) {
	available := true
	for _, source := range definition.Sources {
		table, err := resolve(source.Name)
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrBadDB) {
			available = false
			continue
		}
		if err != nil {
			return false, err
		}
		available = plan2.QueryPublicationSourceMatches(source, table) && available
	}
	return available, nil
}
