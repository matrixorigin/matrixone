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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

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

// createPublicationFromRestoreInfo keeps replay on the ordinary creation path,
// including current database identity, historical principals and subscriber state.
func createPublicationFromRestoreInfo(ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64) error {
	if pub.InvalidScope {
		return moerr.NewInvalidInputf(ctx, "cannot restore publication %s with invalid scope", pub.PubName)
	}
	if pub.IsQuery() {
		return replayQueryPublication(ctx, bh, pub, ts)
	}
	statement := publicationStatementForReplay(pub)
	defer statement.Free()
	return createPublicationWithTableSelection(ctx, bh, statement, pub.TablesStr == pubsub.TableAll, nil)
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
	publications []*pubsub.PubInfo
	physicalPITR map[string][]*pubsub.PubInfo
	ts           int64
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

// A single-account restore can replay QUERY grants after taking its publisher
// row. Reserve the historical recipients first or after the publisher in the
// same account-ID order as CREATE PUBLICATION.
func lockQueryPublicationRestoreTarget(ctx context.Context, bh BackgroundExec, target uint32) (context.Context, error) {
	if defines.QueryPublicationPublisherLocked(ctx, target) {
		return ctx, nil
	}
	var subscribers map[int32]*pubsub.AccountInfo
	if state := queryPublicationRestoreState(ctx); state != nil && len(state.publications) != 0 {
		accountIDs, names, err := getAccounts(ctx, bh, false)
		if err != nil {
			return ctx, err
		}
		subscribers = make(map[int32]*pubsub.AccountInfo)
		for _, pub := range state.publications {
			if strings.EqualFold(pub.SubAccountsStr, pubsub.AccountAll) {
				subscribers = accountIDs
				break
			}
			for _, name := range pub.GetSubAccountNames() {
				if account := names[name]; account != nil {
					subscribers[account.Id] = account
				}
			}
		}
		delete(subscribers, int32(target))
	}
	if err := lockPublicationAccounts(ctx, bh, subscribers, false, &target); err != nil {
		return ctx, err
	}
	return defines.WithQueryPublicationPublisherLocks(ctx, map[uint32]struct{}{target: {}}), nil
}

// Lock every existing account that cluster restore will drop or overwrite.
// Newly restored accounts have no externally visible row until this commits.
func lockQueryPublicationClusterRestore(ctx context.Context, bh BackgroundExec, accounts, dropping, recreating []accountRecord) (context.Context, error) {
	system := defines.AttachAccountId(ctx, catalog.System_Account)
	// CREATE, DROP and ALTER ACCOUNT acquire the name lock before touching
	// mo_account. Reserve only the names whose lifecycle this restore changes.
	names := make([]string, 0, len(dropping)+len(recreating))
	for _, account := range dropping {
		names = append(names, account.accountName)
	}
	for _, account := range recreating {
		names = append(names, account.accountName)
	}
	slices.Sort(names)
	for _, name := range slices.Compact(names) {
		sql, err := getSqlForLockMoAccountNameFormat(system, name)
		if err != nil {
			return ctx, err
		}
		bh.ClearExecResultSet()
		if err := bh.Exec(system, sql); err != nil {
			return ctx, err
		}
	}
	for _, account := range recreating {
		exists, err := checkTenantExistsOrNot(system, bh, account.accountName)
		if err != nil {
			return ctx, err
		}
		if exists {
			return ctx, moerr.NewTxnNeedRetry(ctx)
		}
	}

	ids := make([]uint32, 0, len(accounts))
	for _, account := range accounts {
		ids = append(ids, uint32(account.accountId))
	}
	slices.Sort(ids)
	held := make(map[uint32]struct{}, len(ids))
	for _, id := range ids {
		if err := lockQueryPublicationPublisher(ctx, bh, id); err != nil {
			return ctx, err
		}
		held[id] = struct{}{}
	}
	return defines.WithQueryPublicationPublisherLocks(ctx, held), nil
}

// Capture the publications eligible to replay, and prove table identities only
// for QUERY. In-place PITR also replays database-scoped physical grants.
func loadPublicationRestoreDependencies(
	ctx context.Context, bh BackgroundExec, ts int64, sourceAccount *uint32, dbName string, replayPhysical bool,
) error {
	state := queryPublicationRestoreState(ctx)
	state.ts = ts
	sql := getAllPubInfoSql + fmt.Sprintf(" {MO_TS = %d} where true", ts)
	if replayPhysical {
		state.physicalPITR = make(map[string][]*pubsub.PubInfo)
	} else {
		scope, definition := publicationCatalogColumns(ctx, bh, ts)
		if scope == "" && definition == "" {
			return nil
		}
		if scope != "scope_kind" || definition != "query_definition" {
			return moerr.NewInvalidInput(ctx, "historical query publication catalog is incomplete")
		}
		sql += " and (scope_kind != 0 or query_definition is not null)"
	}
	if sourceAccount != nil {
		sql += fmt.Sprintf(" and account_id = %d", *sourceAccount)
	}
	if dbName != "" {
		sql += " and database_name = " + sqlquote.String(dbName)
	} else if replayPhysical {
		sql += " and database_name != " + sqlquote.String(pubsub.TableAll)
	}
	sys := defines.AttachAccountId(ctx, catalog.System_Account)
	projected, err := historicalPublicationProjection(ctx, bh, sql, ts)
	if err != nil {
		return err
	}
	bh.ClearExecResultSet()
	if err := bh.Exec(sys, projected); err != nil {
		return err
	}
	rows, err := getResultSet(sys, bh)
	if err != nil {
		return err
	}
	publications, err := extractPubInfosFromExecResult(ctx, rows)
	if err != nil {
		return err
	}
	state.publications = publications[:0]
	for _, pub := range publications {
		if pub.InvalidScope {
			return moerr.NewInvalidInputf(ctx, "cannot restore publication %s with invalid scope", pub.PubName)
		}
		if !pub.IsQuery() {
			if replayPhysical && !needSkipDb(pub.DbName) {
				state.publications = append(state.publications, pub)
				state.physicalPITR[pub.DbName] = append(state.physicalPITR[pub.DbName], pub)
			}
			continue
		}
		state.publications = append(state.publications, pub)
		definition, err := pubsub.DecodeQueryPublication(pub.QueryDefinition)
		if err != nil {
			return err
		}
		if state.needed == nil {
			state.needed = make(map[queryPublicationRestoreSource]struct{})
		}
		for _, rel := range definition.Sources {
			state.needed[queryPublicationRestoreSource{account: pub.PubAccountId, db: pub.DbName, table: rel.Name}] = struct{}{}
		}
	}
	return nil
}

func replayScopedQueryPublications(ctx context.Context, bh BackgroundExec, target uint32) error {
	state := queryPublicationRestoreState(ctx)
	if state == nil {
		return nil
	}
	for _, pub := range state.publications {
		if !pub.IsQuery() {
			continue
		}
		targetCtx := defines.AttachAccount(ctx, target, pub.Creator, pub.Owner)
		if err := replayQueryPublication(targetCtx, bh, pub, state.ts); err != nil {
			return err
		}
	}
	return nil
}

func recordQueryPublicationRestoreTable(ctx context.Context, bh BackgroundExec, source, target uint32, tbl *tableInfo) {
	state := queryPublicationRestoreState(ctx)
	if state == nil || tbl.relKind != catalog.SystemOrdinaryRel || needSkipDb(tbl.dbName) {
		return
	}
	if _, needed := state.needed[queryPublicationRestoreSource{account: source, db: tbl.dbName, table: tbl.tblName}]; !needed {
		return
	}
	back, ok := unwrapBackgroundExec(bh).(*backExec)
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

// queryPublicationRestoreSourceMatches checks the frozen table identity at the
// catalog point selected by resolve. Missing catalog objects other than the
// requested source are read failures, not proof that the source was dropped.
func queryPublicationRestoreSourceMatches(
	ctx context.Context,
	dbName string,
	source *pubsub.QueryPublicationSource,
	matchPhysical bool,
	resolve func(string) (*plan.ObjectRef, *plan.TableDef, error),
) (bool, error) {
	obj, table, err := resolve(source.Name)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) &&
			err.Error() == moerr.NewNoSuchTableNoCtx(dbName, source.Name).Error() {
			return false, nil
		}
		return false, err
	}
	if obj == nil || obj.Obj == 0 || table == nil || table.TblId != uint64(obj.Obj) {
		return false, moerr.NewInvalidInput(ctx, "invalid query publication source identity")
	}
	return source.LogicalID == plan2.QueryPublicationLogicalID(table) && (!matchPhysical || source.PhysicalID == uint64(obj.Obj)), nil
}

// verifyHistoricalQueryPublicationSources recognizes durable invalidation without
// binding the query. DROP can also leave a frozen identity that no longer
// matches the historical source. Return that dependency so replay can ensure
// it still cannot bind in the restored database.
func verifyHistoricalQueryPublicationSources(
	ctx context.Context,
	dbName string,
	definition *pubsub.QueryPublicationDefinition,
	resolve func(string) (*plan.ObjectRef, *plan.TableDef, error),
) (invalid bool, lost *pubsub.QueryPublicationSource, err error) {
	for _, source := range definition.Sources {
		if source.PhysicalID == 0 {
			return false, nil, moerr.NewInvalidInput(ctx, "invalid query publication source identity")
		}
		invalid = invalid || source.LogicalID == pubsub.InvalidQueryPublicationTable ||
			slices.ContainsFunc(source.Columns, func(col pubsub.QueryPublicationColumn) bool {
				return col.Sequence == pubsub.InvalidQueryPublicationColumn
			})
	}
	if invalid {
		return true, nil, nil
	}

	for i := range definition.Sources {
		source := &definition.Sources[i]
		matches, err := queryPublicationRestoreSourceMatches(ctx, dbName, source, true, resolve)
		if err != nil {
			return false, nil, err
		}
		if !matches && lost == nil {
			lost = source
		}
	}
	return lost != nil, lost, nil
}

func replayQueryPublication(ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64) error {
	fail := func() error {
		return moerr.NewInvalidInputf(ctx, "cannot restore query publication %s: source identity or schema changed", pub.PubName)
	}
	state := queryPublicationRestoreState(ctx)
	back, ok := unwrapBackgroundExec(bh).(*backExec)
	if state == nil || !ok || ts <= 0 || pub.DbId == 0 {
		return fail()
	}
	definition, err := pubsub.DecodeQueryPublication(pub.QueryDefinition)
	if err != nil {
		return err
	}
	selectStmt, err := plan2.ParseQueryPublicationSelect(ctx, definition)
	if err != nil {
		return err
	}
	defer selectStmt.Free()
	target, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	tcc := InitTxnCompilerContext(pub.DbName)
	tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: back.backSes})
	historicalMeta := &plan.SubscriptionMeta{DbName: pub.DbName, AccountId: int32(pub.PubAccountId), QueryDatabaseId: pub.DbId}
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
	invalid, lost, err := verifyHistoricalQueryPublicationSources(ctx, pub.DbName, definition, func(name string) (*plan.ObjectRef, *plan.TableDef, error) {
		return tcc.ResolveQueryPublicationSource(historicalMeta, name, snapshot)
	})
	if err != nil {
		return err
	}
	if !invalid {
		historical, err := plan2.RebindQueryPublicationDefinition(tcc, selectStmt, historicalMeta, snapshot, definition)
		if err != nil {
			return err
		}
		if !plan2.QueryPublicationContractMatches(definition, historical, true) {
			return fail()
		}
	}

	handler := back.backSes.GetTxnHandler()
	db, err := handler.GetStorage().Database(ctx, pub.DbName, handler.GetTxn())
	if err != nil {
		return err
	}
	dbID, err := strconv.ParseUint(db.GetDatabaseId(ctx), 10, 64)
	if err != nil || dbID == 0 || dbID == pub.DbId {
		return fail()
	}
	meta := &plan.SubscriptionMeta{DbName: pub.DbName, AccountId: int32(target), QueryDatabaseId: dbID}
	if lost != nil {
		// Keep the frozen definition unchanged. Adding an invalidation marker
		// could exceed the catalog limit. Require the stale logical identity to
		// fail even for readers that do not compare the physical table ID.
		matches, err := queryPublicationRestoreSourceMatches(ctx, pub.DbName, lost, false, func(name string) (*plan.ObjectRef, *plan.TableDef, error) {
			return tcc.ResolveQueryPublicationSource(meta, name, nil)
		})
		if err != nil {
			return err
		}
		if matches {
			return fail()
		}
	}
	if !invalid {
		targetSelect, err := plan2.ParseQueryPublicationSelect(ctx, definition)
		if err != nil {
			return err
		}
		defer targetSelect.Free()
		restored, err := plan2.RebindQueryPublicationDefinition(tcc, targetSelect, meta, nil, definition)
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
		// Keep the already frozen SQL. Only the proved physical binding changes.
		restored.SQL = definition.SQL
		definition = restored
	}
	statement := publicationStatementForReplay(pub)
	defer statement.Free()
	statement.Query = selectStmt
	return createPublicationWithTableSelection(ctx, bh, statement, false, definition)
}
