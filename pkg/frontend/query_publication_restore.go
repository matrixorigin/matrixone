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
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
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
	return createPublicationWithTableSelection(ctx, bh, statement, pub.TablesStr == pubsub.TableAll, publicationRestoreCluster, nil)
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

type queryPublicationRestoreAlias struct {
	meta      *plan.SubscriptionMeta
	recipient string
}

type queryPublicationRestoreViewKey struct{}

type queryPublicationRestoreViewSession struct {
	FeSession
	recipient *TenantInfo
}

func (s queryPublicationRestoreViewSession) GetTenantInfo() *TenantInfo {
	return s.recipient
}

type queryPublicationRestore struct {
	needed              map[queryPublicationRestoreSource]struct{}
	recreated           map[queryPublicationRestoreTarget]uint64
	publications        []*pubsub.PubInfo
	accountRecipients   map[int32]*pubsub.AccountInfo
	physicalPITR        map[string][]*pubsub.PubInfo
	table               *tableQueryPublicationRestore
	subscriptionAliases map[queryPublicationRestoreSource]queryPublicationRestoreAlias
	replayedPublishers  map[queryPublicationRestoreSource]uint32
	ts                  int64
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

func (state *queryPublicationRestore) rememberSubscriptionAlias(account uint32, database string, alias queryPublicationRestoreAlias) {
	if state.subscriptionAliases == nil {
		state.subscriptionAliases = make(map[queryPublicationRestoreSource]queryPublicationRestoreAlias)
	}
	state.subscriptionAliases[queryPublicationRestoreSource{account: account, db: database}] = alias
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
		if err := trackRestoredQueryPublicationSources(state, pub); err != nil {
			return err
		}
	}
	return nil
}

func trackRestoredQueryPublicationSources(state *queryPublicationRestore, pub *pubsub.PubInfo) error {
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

type tableQueryPublicationRestore struct {
	target          queryPublicationRestoreTarget
	publications    []tableQueryPublicationRestoreCandidate
	sourceVersion   *uint32
	cloneProof      defines.QueryPublicationRestoreClone
	repairedTableID atomic.Uint64
	dropped         bool
}

type tableQueryPublicationRestoreCandidate struct {
	publication *pubsub.PubInfo
	definition  *pubsub.QueryPublicationDefinition
	sourceIndex int
}

type tableQueryPublicationVersion struct {
	PhysicalID    uint64
	SchemaVersion uint32
}

type tableQueryPublicationSourceIdentity struct {
	version                tableQueryPublicationVersion
	origin                 tableQueryPublicationVersion
	restoreSourceLogicalID uint64
	extra                  *api.SchemaExtra
}

type tableQueryPublicationSourceResolver func(*plan.SubscriptionMeta, string, *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error)

type tableQueryPublicationBindingContext struct {
	plan2.CompilerContext
	resolve   tableQueryPublicationSourceResolver
	sourceErr error
}

func (c *tableQueryPublicationBindingContext) ResolveQueryPublicationSource(
	meta *plan.SubscriptionMeta, name string, snapshot *plan.Snapshot,
) (*plan.ObjectRef, *plan.TableDef, error) {
	obj, table, err := c.resolve(meta, name, snapshot)
	if err != nil && !tableQueryPublicationSourceUnavailable(err, meta.DbName, name) {
		c.sourceErr = err
	}
	return obj, table, err
}

func tableQueryPublicationSourceUnavailable(err error, database, table string) bool {
	return moerr.IsMoErrCode(err, moerr.OkExpectedEOB) ||
		(moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) &&
			err.Error() == moerr.NewNoSuchTableNoCtx(database, table).Error()) ||
		(moerr.IsMoErrCode(err, moerr.ErrInvalidInput) &&
			err.Error() == moerr.NewInvalidInput(context.Background(), queryPublicationDatabaseIdentityChanged).Error())
}

func lockTableQueryPublicationRestorePublisher(ctx context.Context, bh BackgroundExec, account uint32) error {
	if defines.QueryPublicationPublisherLocked(ctx, account) {
		return nil
	}
	// Table restore runs in pessimistic RC. Registration takes the same key
	// exclusively and source DDL can share it before locking its own table.
	return lockQueryPublicationPublisherShared(ctx, bh, account)
}

func prepareTableQueryPublicationRestore(
	ctx context.Context, bh BackgroundExec, account uint32, dbName, tableName string, ts int64,
) (context.Context, error) {
	state := queryPublicationRestoreState(ctx)
	back, ok := unwrapBackgroundExec(bh).(*backExec)
	if state == nil || !ok || needSkipDb(dbName) {
		return ctx, nil
	}
	// CREATE PUBLICATION and source DDL take the same publisher key. Hold it
	// before reading dependencies or taking FK and table locks.
	if err := lockTableQueryPublicationRestorePublisher(ctx, bh, account); err != nil {
		return ctx, err
	}
	owner := defines.AttachAccountId(ctx, account)
	txn := back.GetTxnOperator()
	// Refresh after taking the lock so the directory includes registrations that
	// committed while we waited. Derived SELECTs reuse this statement snapshot.
	if meta := txn.Txn(); meta.IsPessimistic() && meta.IsRCIsolation() {
		if err := txn.GetWorkspace().AdvanceSnapshot(owner, timestamp.Timestamp{}); err != nil {
			return ctx, err
		}
	}
	currentTS := txn.SnapshotTS()
	publications, err := readCurrentTableQueryPublications(owner, bh, account, dbName, tableName)
	if err != nil {
		return ctx, err
	}
	if len(publications) == 0 {
		return ctx, nil
	}
	tcc := InitTxnCompilerContext(dbName)
	tcc.SetExecCtx(&ExecCtx{reqCtx: owner, ses: back.backSes})
	currentSnapshot := &plan.Snapshot{TS: &currentTS}
	historicalSnapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
	// Historical catalog reads can advance the RC transaction. Keep the
	// publication candidates and their current JOIN sources on one snapshot.
	var currentIdentity, historicalIdentity tableQueryPublicationSourceIdentity
	currentResolver := func(meta *plan.SubscriptionMeta, name string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
		if name == tableName {
			return tcc.resolveQueryPublicationSource(meta, name, currentSnapshot, &currentIdentity)
		}
		return tcc.ResolveQueryPublicationSource(meta, name, currentSnapshot)
	}
	historicalResolver := func(meta *plan.SubscriptionMeta, name string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
		if name == tableName {
			return tcc.resolveQueryPublicationSource(meta, name, historicalSnapshot, &historicalIdentity)
		}
		return tcc.ResolveQueryPublicationSource(meta, name, currentSnapshot)
	}
	target := queryPublicationRestoreTarget{source: account, target: account, db: dbName, table: tableName}
	pending := &tableQueryPublicationRestore{target: target}
	for _, pub := range publications {
		if !pub.IsQuery() || pub.InvalidScope {
			continue
		}
		definition, err := pubsub.DecodeQueryPublication(pub.QueryDefinition)
		if err != nil {
			continue
		}
		index := slices.IndexFunc(definition.Sources, func(source pubsub.QueryPublicationSource) bool { return source.Name == tableName })
		if index < 0 {
			continue
		}
		current, err := bindTableQueryPublicationForRestore(tcc, currentResolver, pub, definition)
		if err != nil {
			return ctx, err
		}
		if current == nil || !plan2.QueryPublicationContractMatches(definition, current, true) {
			continue
		}
		previous, err := bindTableQueryPublicationForRestore(tcc, historicalResolver, pub, definition)
		if err != nil {
			return ctx, err
		}
		if previous == nil || !plan2.QueryPublicationContractMatches(definition, previous, false) {
			continue
		}
		currentSource, previousSource := definition.Sources[index], previous.Sources[index]
		sameOrigin := tableQueryPublicationOriginMatches(currentSource, previousSource, currentIdentity, historicalIdentity)
		if !sameOrigin {
			copyHistory := tableQueryPublicationCopyHistory(currentSource, previousSource, currentIdentity, historicalIdentity, ts)
			proven, err := proveTableQueryPublicationRestoreHistory(owner, bh, pub, definition, index, previousSource, currentIdentity, copyHistory, ts)
			if err != nil {
				return ctx, err
			}
			if !proven {
				continue
			}
		}
		version := currentIdentity.version.SchemaVersion
		pending.sourceVersion = &version
		restoreSourceLogicalID := currentIdentity.restoreSourceLogicalID
		if restoreSourceLogicalID == 0 {
			restoreSourceLogicalID = historicalIdentity.restoreSourceLogicalID
		}
		if restoreSourceLogicalID == 0 {
			restoreSourceLogicalID = currentSource.LogicalID
		}
		pending.cloneProof = defines.QueryPublicationRestoreClone{
			Account: account, Database: dbName, Table: tableName, Snapshot: ts,
			SourceTableID:          historicalIdentity.version.PhysicalID,
			SourceVersion:          historicalIdentity.version.SchemaVersion,
			OriginTableID:          historicalIdentity.origin.PhysicalID,
			OriginVersion:          historicalIdentity.origin.SchemaVersion,
			RestoreSourceLogicalID: restoreSourceLogicalID,
			RepairedTableID:        &pending.repairedTableID,
		}
		pending.publications = append(pending.publications, tableQueryPublicationRestoreCandidate{pub, definition, index})
	}
	if len(pending.publications) != 0 {
		state.table = pending
		state.needed = map[queryPublicationRestoreSource]struct{}{{account: account, db: dbName, table: tableName}: {}}
	}
	return ctx, nil
}

// The first actual DROP must delete the same table verified before restore.
// The FK cleanup may have performed it already in this transaction.
func dropQueryPublicationRestoreTable(ctx context.Context, bh BackgroundExec, database, table, sql string) error {
	state := queryPublicationRestoreState(ctx)
	if state == nil || state.table == nil ||
		state.table.target.db != database || state.table.target.table != table {
		return bh.Exec(ctx, sql)
	}
	pending := state.table
	if pending.dropped {
		return nil
	}
	candidate := pending.publications[0]
	expectedID := candidate.definition.Sources[candidate.sourceIndex].PhysicalID
	dropCtx := defines.WithQueryPublicationRestoreDrop(ctx, pending.target.target, database, table, expectedID, pending.sourceVersion)
	if err := bh.Exec(dropCtx, sql); err != nil {
		return err
	}
	if !defines.QueryPublicationRestoreDropState(dropCtx).Deleted.Load() {
		return defines.NewQueryPublicationRestoreGenerationError(ctx)
	}
	pending.dropped = true
	return nil
}

func tableQueryPublicationRestoreCloneContext(ctx context.Context, database, table string) context.Context {
	state := queryPublicationRestoreState(ctx)
	if state == nil || state.table == nil || !state.table.dropped {
		return ctx
	}
	proof := state.table.cloneProof
	if proof.SourceTableID == 0 || proof.Database != database || proof.Table != table {
		return ctx
	}
	return defines.WithQueryPublicationRestoreClone(ctx, proof)
}

func bindTableQueryPublicationForRestore(
	compiler plan2.CompilerContext, resolve tableQueryPublicationSourceResolver, pub *pubsub.PubInfo, definition *pubsub.QueryPublicationDefinition,
) (*pubsub.QueryPublicationDefinition, error) {
	reqCtx := compiler.GetContext()
	stmt, err := plan2.ParseQueryPublicationSelect(reqCtx, definition)
	if err != nil {
		return nil, CancelCheck(reqCtx)
	}
	defer stmt.Free()
	meta := &plan.SubscriptionMeta{DbName: pub.DbName, AccountId: int32(pub.PubAccountId), QueryDatabaseId: pub.DbId}
	resolveCtx := &tableQueryPublicationBindingContext{CompilerContext: compiler, resolve: resolve}
	bound, err := plan2.RebindQueryPublicationDefinition(resolveCtx, stmt, meta, nil, definition)
	if resolveCtx.sourceErr != nil {
		// Preserve storage errors even if the binder rewrites or suppresses
		// the failure while attempting to resolve the frozen SELECT.
		return nil, resolveCtx.sourceErr
	}
	if err != nil {
		if cancelErr := CancelCheck(reqCtx); cancelErr != nil {
			return nil, cancelErr
		}
		if moerr.IsMoErrCode(err, moerr.ErrInvalidInput) ||
			moerr.IsMoErrCode(err, moerr.ErrNotSupported) ||
			moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) ||
			moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return nil, nil
		}
		return nil, err
	}
	return bound, nil
}

func hasTableQueryPublicationCatalog(ctx context.Context, bh BackgroundExec, ts int64) (bool, error) {
	table, err := publicationCatalogTableDef(ctx, bh, ts)
	if err != nil {
		return false, err
	}
	scope := plan2.FindColumn(table.Cols, "scope_kind") != nil
	definition := plan2.FindColumn(table.Cols, "query_definition") != nil
	if scope != definition {
		return false, moerr.NewInvalidInput(ctx, "query publication catalog is incomplete")
	}
	return scope, nil
}

func readCurrentTableQueryPublications(ctx context.Context, bh BackgroundExec, account uint32, dbName, tableName string) ([]*pubsub.PubInfo, error) {
	hasCatalog, err := hasTableQueryPublicationCatalog(ctx, bh, 0)
	if err != nil || !hasCatalog {
		return nil, err
	}

	back := unwrapBackgroundExec(bh).(*backExec)
	handler := back.backSes.GetTxnHandler()
	db, err := handler.GetStorage().Database(ctx, dbName, handler.GetTxn())
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if db.IsSubscription(ctx) || catalog.IsHiddenTable(tableName) || defines.IsTempTableName(tableName) {
		return nil, nil
	}
	table, err := db.Relation(ctx, tableName, nil)
	if tableQueryPublicationSourceUnavailable(err, dbName, tableName) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	def := table.GetTableDef(ctx)
	if def == nil {
		return nil, moerr.NewInternalError(ctx, "query publication source definition is unavailable")
	}
	if def.TableType != catalog.SystemOrdinaryRel || def.IsTemporary || catalog.IsSystemTable(def.TblId) {
		return nil, nil
	}
	databaseID, err := strconv.ParseUint(db.GetDatabaseId(ctx), 10, 64)
	if err != nil {
		return nil, err
	}

	// A regular background Exec advances the RC snapshot at each statement.
	// The shared executor uses the same snapshot as the table lookup for both
	// the reverse index and the corresponding publication rows.
	reader := back.backSes.GetShareTxnBackgroundExec(ctx, false)
	defer reader.Close()
	return readTableQueryPublicationCandidates(ctx, reader, account, databaseID, plan2.QueryPublicationLogicalID(def))
}

func readTableQueryPublicationCandidates(ctx context.Context, reader BackgroundExec, account uint32, databaseID, logicalID uint64) ([]*pubsub.PubInfo, error) {
	system := defines.WithExactCatalogRows(defines.AttachAccountId(ctx, catalog.System_Account))
	candidates, err := getStringColsList(system, reader, pubsub.QueryPublicationSourceCandidatesSQL(account, databaseID, logicalID), 0)
	if err != nil {
		return nil, err
	}
	baseSQL := strings.Replace(getPubInfoSql, "comment from mo_catalog.mo_pubs",
		"comment, all_table, scope_kind, query_definition from mo_catalog.mo_pubs", 1)
	baseSQL = fmt.Sprintf(baseSQL, account)
	var publications []*pubsub.PubInfo
	for _, candidate := range candidates {
		sql := baseSQL + fmt.Sprintf(" and pub_name = %s and database_id = %d and scope_kind = %d",
			sqlquote.String(candidate[0]), databaseID, pubsub.PublicationScopeQuery)
		rows, err := executeSQLInBackgroundSession(system, reader, sql)
		if err != nil {
			return nil, err
		}
		pubs, err := extractPubInfosFromExecResult(system, rows)
		if err != nil {
			return nil, err
		}
		publications = append(publications, pubs...)
	}
	return publications, nil
}

func readTableQueryPublicationAtRestoreTime(
	ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64,
) (*pubsub.QueryPublicationDefinition, error) {
	sql := fmt.Sprintf("select query_definition from mo_catalog.mo_pubs {MO_TS = %d} where account_id = %d and database_id = %d and scope_kind = %d and pub_name = %s",
		ts, pub.PubAccountId, pub.DbId, pubsub.PublicationScopeQuery, sqlquote.String(pub.PubName))
	system := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(system, sql); err != nil {
		return nil, err
	}
	rs, err := getResultSet(system, bh)
	if err != nil {
		return nil, err
	}
	if len(rs) != 1 || rs[0].GetRowCount() != 1 {
		return nil, nil
	}
	missing, err := rs[0].ColumnIsNull(system, 0, 0)
	if err != nil || missing {
		return nil, err
	}
	raw, err := rs[0].GetString(system, 0, 0)
	if err != nil {
		return nil, err
	}
	historical, err := pubsub.DecodeQueryPublication(raw)
	if err != nil {
		return nil, nil
	}
	return historical, nil
}

type tableQueryPublicationColumnHistory uint8

const (
	tableQueryPublicationDifferentColumns tableQueryPublicationColumnHistory = iota
	tableQueryPublicationInheritedColumns
	tableQueryPublicationUnknownColumns
)

// The caller has checked both bindings and their column contracts. Column
// origins prove continuity across COPY and verified table restores. Matching
// logical IDs alone does not prove which columns a COPY inherited.
func tableQueryPublicationCopyHistory(current, previous pubsub.QueryPublicationSource, currentIdentity, historicalIdentity tableQueryPublicationSourceIdentity, restoreTS int64) tableQueryPublicationColumnHistory {
	if current.PhysicalID == 0 || previous.PhysicalID == 0 ||
		current.PhysicalID != currentIdentity.version.PhysicalID || previous.PhysicalID != historicalIdentity.version.PhysicalID ||
		len(current.Columns) != len(previous.Columns) {
		return tableQueryPublicationDifferentColumns
	}
	currentRoot, historicalRoot := currentIdentity.restoreSourceLogicalID, historicalIdentity.restoreSourceLogicalID
	if currentRoot == 0 {
		currentRoot = current.LogicalID
	}
	if historicalRoot == 0 {
		historicalRoot = previous.LogicalID
	}
	if currentRoot == 0 || currentRoot != historicalRoot {
		return tableQueryPublicationDifferentColumns
	}
	// A constant-only SELECT observes the table's rows and has no column
	// dependencies. The verified logical root proves that table identity.
	history := tableQueryPublicationInheritedColumns
	for i, column := range current.Columns {
		a := api.ResolveCopyColumnIdentity(currentIdentity.extra, current.PhysicalID, current.LogicalID, column.Sequence)
		b := api.ResolveCopyColumnIdentity(historicalIdentity.extra, previous.PhysicalID, previous.LogicalID, previous.Columns[i].Sequence)
		if a.PhysicalID == b.PhysicalID && a.Sequence == b.Sequence {
			continue
		}
		if a.PhysicalID == b.PhysicalID || (!a.UnknownAncestor && !b.UnknownAncestor) {
			return tableQueryPublicationDifferentColumns
		}
		// The same slot has been checked above. Even an opaque old slot
		// cannot be the current column when the snapshot predates the COPY
		// that first created it. Later rewrites carry the original bound.
		if !a.UnknownAncestor && restoreTS > 0 && restoreTS < a.BirthAfter {
			return tableQueryPublicationDifferentColumns
		}
		if a.TruncateOrigin.PhysicalID != 0 || b.TruncateOrigin.PhysicalID != 0 {
			left := truncateQueryPublicationColumnOrigin(a, currentIdentity.origin, column.Name)
			right := truncateQueryPublicationColumnOrigin(b, historicalIdentity.origin, previous.Columns[i].Name)
			if left.PhysicalID != 0 && left == right {
				continue
			}
		}
		history = tableQueryPublicationUnknownColumns
	}
	return history
}

func truncateQueryPublicationColumnOrigin(column api.CopyColumnIdentity, schema tableQueryPublicationVersion, name string) api.TruncateColumnIdentity {
	if column.TruncateOrigin.PhysicalID != 0 {
		return column.TruncateOrigin
	}
	return api.TruncateColumnIdentity{PhysicalID: schema.PhysicalID, SchemaVersion: schema.SchemaVersion, Name: name}
}

// The caller has checked the current binding and both column contracts.
func proveTableQueryPublicationRestoreHistory(
	ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, current *pubsub.QueryPublicationDefinition,
	index int, previous pubsub.QueryPublicationSource, identity tableQueryPublicationSourceIdentity,
	copyHistory tableQueryPublicationColumnHistory, ts int64,
) (bool, error) {
	source := current.Sources[index]
	if source.LogicalID == previous.LogicalID && source.PhysicalID == previous.PhysicalID {
		return tableQueryPublicationHistoryMatches(current, index, previous, nil), nil
	}
	hasCatalog, err := hasTableQueryPublicationCatalog(ctx, bh, ts)
	if err != nil {
		return false, err
	}
	if hasCatalog {
		if copyHistory == tableQueryPublicationInheritedColumns {
			return true, nil
		}
		earlier, err := readTableQueryPublicationAtRestoreTime(ctx, bh, pub, ts)
		if err != nil {
			return false, err
		}
		if tableQueryPublicationHistoryMatches(current, index, previous, earlier) {
			return true, nil
		}
		if copyHistory != tableQueryPublicationUnknownColumns {
			return false, nil
		}
	}
	// An older COPY or TRUNCATE can retain a logical ID without recording
	// column or physical ancestry. A verified restore can later change that
	// logical ID, so also check the initial logical ID retained by the table.
	if copyHistory == tableQueryPublicationUnknownColumns || previous.LogicalID != 0 && (previous.LogicalID == source.LogicalID ||
		identity.version.PhysicalID == source.PhysicalID && previous.LogicalID == identity.restoreSourceLogicalID) {
		return false, moerr.NewInvalidInputf(ctx,
			"cannot verify the source identity of %q.%q for query publication %q at this restore point. Choose a restore point with verifiable source identity or explicitly drop the publication before restoring",
			pub.DbName, source.Name, pub.PubName)
	}
	return false, nil
}

func tableQueryPublicationHistoryMatches(
	current *pubsub.QueryPublicationDefinition, index int, previous pubsub.QueryPublicationSource, earlier *pubsub.QueryPublicationDefinition,
) bool {
	source := current.Sources[index]
	if source.LogicalID == previous.LogicalID && source.PhysicalID == previous.PhysicalID {
		return sameQueryPublicationSourceBinding(source, previous)
	}
	// ALTER COPY can reuse column sequences and a prior table restore can
	// replace a logical ID. Within this database incarnation an exact binding
	// in the historical row of the same publication proves the old source.
	if earlier == nil || earlier.ID != current.ID || earlier.Version != current.Version ||
		earlier.SQL != current.SQL || earlier.SQLMode != current.SQLMode ||
		earlier.LowerCaseTableNames != current.LowerCaseTableNames || earlier.DivPrecisionIncrement != current.DivPrecisionIncrement ||
		!slices.EqualFunc(earlier.Columns, current.Columns, pubsub.QueryPublicationColumn.Matches) {
		return false
	}
	return slices.ContainsFunc(earlier.Sources, func(candidate pubsub.QueryPublicationSource) bool {
		return sameQueryPublicationSourceBinding(candidate, previous)
	})
}

func sameQueryPublicationSourceBinding(left, right pubsub.QueryPublicationSource) bool {
	return left.Name == right.Name && left.LogicalID == right.LogicalID && left.PhysicalID == right.PhysicalID &&
		slices.EqualFunc(left.Columns, right.Columns, pubsub.QueryPublicationColumn.Matches)
}

func tableQueryPublicationOriginMatches(
	current, historical pubsub.QueryPublicationSource,
	currentIdentity, historicalIdentity tableQueryPublicationSourceIdentity,
) bool {
	if currentIdentity.version.PhysicalID != current.PhysicalID ||
		historicalIdentity.version.PhysicalID != historical.PhysicalID ||
		current.PhysicalID == 0 || historical.PhysicalID == 0 || current.PhysicalID == historical.PhysicalID {
		return false
	}
	// Equal origins can span logical IDs after a verified restore. An
	// ordinary clone starts a new origin, as does an altered schema.
	return currentIdentity.origin.PhysicalID != 0 && currentIdentity.origin == historicalIdentity.origin
}

func rebindTableQueryPublicationsAfterRestore(ctx context.Context, bh BackgroundExec) error {
	state := queryPublicationRestoreState(ctx)
	if state == nil || state.table == nil {
		return nil
	}
	pending := state.table
	recreated := state.recreated[pending.target]
	if recreated == 0 {
		if pending.dropped {
			return moerr.NewInvalidInput(ctx, "restore could not recreate the dropped query publication source table")
		}
		return nil
	}
	if !pending.dropped {
		return defines.NewQueryPublicationRestoreGenerationError(ctx)
	}
	back := unwrapBackgroundExec(bh).(*backExec)
	tcc := InitTxnCompilerContext(pending.target.db)
	tcc.SetExecCtx(&ExecCtx{reqCtx: defines.AttachAccountId(ctx, pending.target.target), ses: back.backSes})
	system := defines.WithExactCatalogRows(defines.AttachAccountId(ctx, catalog.System_Account))
	for _, candidate := range pending.publications {
		// Source DDL on another JOIN table may have committed while we cloned
		// this one. The exact row lock and comparison reject that stale proof.
		if err := lockPublicationForAlter(system, bh, candidate.publication); err != nil {
			return err
		}
		proof := pending.cloneProof
		var restoredIdentity tableQueryPublicationSourceIdentity
		resolver := func(meta *plan.SubscriptionMeta, name string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
			if name == pending.target.table {
				return tcc.resolveQueryPublicationSource(meta, name, snapshot, &restoredIdentity)
			}
			return tcc.ResolveQueryPublicationSource(meta, name, snapshot)
		}
		bound, err := bindTableQueryPublicationForRestore(tcc, resolver, candidate.publication, candidate.definition)
		if err != nil {
			return err
		}
		definition := remapRestoredTableQueryPublication(candidate.definition, bound, candidate.sourceIndex, recreated)
		originMatches := proof.OriginTableID == 0 ||
			(restoredIdentity.origin.PhysicalID == proof.OriginTableID && restoredIdentity.origin.SchemaVersion == proof.OriginVersion)
		if definition == nil || restoredIdentity.restoreSourceLogicalID != proof.RestoreSourceLogicalID ||
			(!originMatches && pending.repairedTableID.Load() != recreated) {
			return defines.NewQueryPublicationRestoreGenerationError(ctx)
		}
		raw, err := pubsub.EncodeQueryPublication(definition)
		if err != nil {
			return err
		}
		sql := fmt.Sprintf("update mo_catalog.mo_pubs set query_definition = unhex('%s') where account_id = %d and pub_name = %s",
			hex.EncodeToString(raw), candidate.publication.PubAccountId, sqlquote.String(candidate.publication.PubName))
		bh.ClearExecResultSet()
		if err := bh.Exec(system, sql); err != nil {
			return err
		}
		if err := updateRestoredQueryPublicationSource(system, bh, candidate, definition); err != nil {
			return err
		}
	}
	return nil
}

func updateRestoredQueryPublicationSource(ctx context.Context, bh BackgroundExec, candidate tableQueryPublicationRestoreCandidate, restored *pubsub.QueryPublicationDefinition) error {
	oldID := candidate.definition.Sources[candidate.sourceIndex].LogicalID
	newID := restored.Sources[candidate.sourceIndex].LogicalID
	if oldID == newID {
		return nil
	}
	pub := candidate.publication
	if !slices.ContainsFunc(restored.Sources, func(source pubsub.QueryPublicationSource) bool { return source.LogicalID == oldID }) {
		if err := bh.Exec(ctx, pubsub.DeleteQueryPublicationSourceSQL(pub.PubAccountId, pub.DbId, oldID, pub.PubName)); err != nil {
			return err
		}
	}
	if !slices.ContainsFunc(candidate.definition.Sources, func(source pubsub.QueryPublicationSource) bool { return source.LogicalID == newID }) {
		return bh.Exec(ctx, pubsub.InsertQueryPublicationSourcesSQL(pub.PubAccountId, pub.DbId, pub.PubName, []uint64{newID}))
	}
	return nil
}

func remapRestoredTableQueryPublication(
	current, bound *pubsub.QueryPublicationDefinition, index int, recreated uint64,
) *pubsub.QueryPublicationDefinition {
	if bound == nil || !plan2.QueryPublicationContractMatches(current, bound, false) ||
		recreated == 0 || bound.Sources[index].PhysicalID != recreated ||
		current.Sources[index].PhysicalID == recreated {
		return nil
	}
	result := *current
	result.Sources = slices.Clone(current.Sources)
	result.Sources[index] = remapQueryPublicationSource(current.Sources[index], bound.Sources[index])
	// A different source of the same SELECT must still have its exact binding.
	if !plan2.QueryPublicationContractMatches(&result, bound, true) {
		return nil
	}
	return &result
}

// remapQueryPublicationSource updates the identity of an already matched
// source. Keep the frozen type encodings and change only the verified binding.
func remapQueryPublicationSource(source, bound pubsub.QueryPublicationSource) pubsub.QueryPublicationSource {
	source.LogicalID, source.PhysicalID = bound.LogicalID, bound.PhysicalID
	source.Columns = slices.Clone(source.Columns)
	for i := range source.Columns {
		source.Columns[i].Sequence = bound.Columns[i].Sequence
	}
	return source
}

func recordQueryPublicationRestoreTable(ctx context.Context, bh BackgroundExec, source, target uint32, tbl *tableInfo, receipt *cloneReceipt) error {
	state := queryPublicationRestoreState(ctx)
	if state == nil || tbl.relKind != catalog.SystemOrdinaryRel || needSkipDb(tbl.dbName) {
		return nil
	}
	if _, needed := state.needed[queryPublicationRestoreSource{account: source, db: tbl.dbName, table: tbl.tblName}]; !needed {
		return nil
	}
	var tableID uint64
	if receipt != nil {
		tableID = receipt.dstTableID
	} else {
		back, ok := unwrapBackgroundExec(bh).(*backExec)
		if !ok {
			return moerr.NewInternalError(ctx, "query publication restore requires a background transaction")
		}
		handler := back.backSes.GetTxnHandler()
		targetCtx := defines.AttachAccountId(ctx, target)
		db, err := handler.GetStorage().Database(targetCtx, tbl.dbName, handler.GetTxn())
		if err != nil {
			return err
		}
		if db != nil {
			relation, err := db.Relation(targetCtx, tbl.tblName, nil)
			if err != nil {
				return err
			}
			if relation != nil {
				tableID = relation.GetTableID(targetCtx)
			}
		}
	}
	if tableID == 0 {
		return moerr.NewInternalErrorf(ctx, "missing restored query publication table ID for %s.%s", tbl.dbName, tbl.tblName)
	}
	state.recreated[queryPublicationRestoreTarget{source: source, target: target, db: tbl.dbName, table: tbl.tblName}] = tableID
	return nil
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
		// Keep the frozen definition and its unavailable binding. Require the
		// stale logical identity to fail even for readers that do not compare
		// the physical table ID.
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
		definition = remapReplayedQueryPublication(definition, restored, func(name string, physicalID uint64) bool {
			key := queryPublicationRestoreTarget{source: pub.PubAccountId, target: target, db: pub.DbName, table: name}
			return state.recreated[key] == physicalID
		})
		if definition == nil {
			return fail()
		}
	}
	statement := publicationStatementForReplay(pub)
	defer statement.Free()
	statement.Query = selectStmt
	return createPublicationWithTableSelection(ctx, bh, statement, false, publicationRestoreCluster, definition)
}

// remapReplayedQueryPublication preserves the frozen catalog definition while
// remapping every source verified against the tables recreated by the restore.
func remapReplayedQueryPublication(
	definition, restored *pubsub.QueryPublicationDefinition,
	recreated func(name string, physicalID uint64) bool,
) *pubsub.QueryPublicationDefinition {
	if !plan2.QueryPublicationContractMatches(definition, restored, false) {
		return nil
	}
	result := *definition
	result.Sources = slices.Clone(definition.Sources)
	for i, relation := range restored.Sources {
		if relation.PhysicalID == 0 || !recreated(relation.Name, relation.PhysicalID) {
			return nil
		}
		result.Sources[i] = remapQueryPublicationSource(definition.Sources[i], relation)
	}
	return &result
}
