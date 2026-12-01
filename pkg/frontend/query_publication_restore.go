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

// Only publications eligible for this restore request influence identity
// capture. A catalog without QUERY has no additional per-table work.
func loadQueryPublicationRestoreDependencies(
	ctx context.Context, bh BackgroundExec, ts int64, sourceAccount *uint32, dbName string,
) error {
	state := queryPublicationRestoreState(ctx)
	state.ts = ts
	scope, definition := publicationCatalogColumns(ctx, bh, ts)
	if scope == "" && definition == "" {
		return nil
	}
	if scope != "scope_kind" || definition != "query_definition" {
		return moerr.NewInvalidInput(ctx, "historical query publication catalog is incomplete")
	}
	sql := getAllPubInfoSql + fmt.Sprintf(" {MO_TS = %d} where (scope_kind != 0 or query_definition is not null)", ts)
	if sourceAccount != nil {
		sql += fmt.Sprintf(" and account_id = %d", *sourceAccount)
	}
	if dbName != "" {
		sql += " and database_name = " + sqlquote.String(dbName)
	}
	sys := defines.AttachAccountId(ctx, catalog.System_Account)
	projected := publicationCatalogProjection(ctx, bh, sql, ts)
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
	state.publications = publications
	for _, pub := range publications {
		if pub.InvalidScope {
			return moerr.NewInvalidInputf(ctx, "cannot restore publication %s with invalid scope", pub.PubName)
		}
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

func replayQueryPublication(ctx context.Context, bh BackgroundExec, pub *pubsub.PubInfo, ts int64) error {
	fail := func() error {
		return moerr.NewInvalidInputf(ctx, "cannot restore query publication %s: source identity or schema changed", pub.PubName)
	}
	state := queryPublicationRestoreState(ctx)
	back, ok := bh.(*backExec)
	if state == nil || !ok || ts <= 0 {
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
	tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: back.backSes})
	historicalMeta := &plan.SubscriptionMeta{DbName: pub.DbName, AccountId: int32(pub.PubAccountId), QueryDatabaseId: pub.DbId}
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
	historical, err := plan2.RebindQueryPublicationDefinition(tcc, selectStmt, historicalMeta, snapshot, definition)
	if err != nil || !plan2.QueryPublicationContractMatches(definition, historical, true) {
		return fail()
	}
	handler := back.backSes.GetTxnHandler()
	db, err := handler.GetStorage().Database(ctx, pub.DbName, handler.GetTxn())
	if err != nil {
		return fail()
	}
	dbID, err := strconv.ParseUint(db.GetDatabaseId(ctx), 10, 64)
	if err != nil || dbID == pub.DbId {
		return fail()
	}
	meta := &plan.SubscriptionMeta{DbName: pub.DbName, AccountId: int32(target), QueryDatabaseId: dbID}
	targetSelect, err := plan2.ParseQueryPublicationSelect(ctx, definition)
	if err != nil {
		return fail()
	}
	defer targetSelect.Free()
	restored, err := plan2.RebindQueryPublicationDefinition(tcc, targetSelect, meta, nil, definition)
	if err != nil || !plan2.QueryPublicationContractMatches(definition, restored, false) {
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
	statement := publicationStatementForReplay(pub)
	defer statement.Free()
	statement.Query = selectStmt
	err = createPublicationWithTableSelection(ctx, bh, statement, false, restored)
	statement.Query = nil
	return err
}
