// Copyright 2021 Matrix Origin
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
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func publicationCatalogProjection(ctx context.Context, bh BackgroundExec, sql string, restoreTS int64) string {
	if !strings.Contains(sql, "comment from mo_catalog.mo_pubs") {
		return sql
	}
	scope, definition := publicationCatalogColumns(ctx, bh, restoreTS)
	if scope == "" {
		return sql
	}
	return strings.Replace(sql, "comment from mo_catalog.mo_pubs",
		"comment, all_table, "+scope+", "+definition+" from mo_catalog.mo_pubs", 1)
}

func publicationCatalogColumns(ctx context.Context, bh BackgroundExec, restoreTS int64) (scope, definition string) {
	back, ok := bh.(*backExec)
	if !ok {
		return "", ""
	}
	handler := back.backSes.GetTxnHandler()
	txn := handler.GetTxn()
	if txn == nil {
		if restoreTS != 0 {
			return "255", "null"
		}
		defer bh.ClearExecResultSet()
		scopeExists, scopeErr := checkColExists(ctx, bh, catalog.MO_CATALOG, catalog.MO_PUBS, "scope_kind")
		definitionExists, definitionErr := checkColExists(ctx, bh, catalog.MO_CATALOG, catalog.MO_PUBS, "query_definition")
		switch {
		case scopeErr != nil || definitionErr != nil || !scopeExists && definitionExists:
			return "255", "null"
		case !scopeExists:
			return "", ""
		case !definitionExists:
			return "scope_kind", "null"
		default:
			return "scope_kind", "query_definition"
		}
	}
	if restoreTS != 0 {
		ts := timestamp.Timestamp{PhysicalTime: restoreTS}
		if ts.Less(txn.Txn().SnapshotTS) {
			txn = txn.CloneSnapshotOp(ts)
		}
	}
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	db, err := handler.GetStorage().Database(ctx, catalog.MO_CATALOG, txn)
	if err != nil {
		return "255", "null"
	}
	table, err := db.Relation(ctx, catalog.MO_PUBS, nil)
	if err != nil {
		return "255", "null"
	}
	def := table.GetTableDef(ctx)
	if def == nil {
		return "255", "null"
	}
	if plan2.FindColumn(def.Cols, "scope_kind") == nil {
		if plan2.FindColumn(def.Cols, "query_definition") != nil {
			return "255", "null"
		}
		return "", ""
	}
	if plan2.FindColumn(def.Cols, "query_definition") == nil {
		return "scope_kind", "null"
	}
	return "scope_kind", "query_definition"
}

// The database lock is already held. Lock source catalog keys in the
// definition's sorted order and verify the exact generation after each lock.
// COPY ALTER locks these same keys exclusively before changing the source.
func lockQueryPublicationSources(ctx context.Context, bh BackgroundExec, binding *TxnCompilerContext,
	meta *plan2.SubscriptionMeta, definition *pubsub.QueryPublicationDefinition,
) error {
	for _, source := range definition.Sources {
		sql := fmt.Sprintf("select rel_id from mo_catalog.mo_tables where account_id = %d and reldatabase = %s and relname = %s and rel_id = %d for share",
			uint32(meta.AccountId), sqlquote.String(meta.DbName), sqlquote.String(source.Name), source.PhysicalID)
		bh.ClearExecResultSet()
		if err := bh.Exec(ctx, sql); err != nil {
			return err
		}
		rows, err := getResultSet(ctx, bh)
		if err != nil {
			return err
		}
		if !execResultArrayHasData(rows) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		obj, table, err := binding.ResolveQueryPublicationSource(meta, source.Name, nil)
		if err != nil {
			return err
		}
		if uint64(obj.Obj) != source.PhysicalID || !plan2.QueryPublicationSourceMatches(source, table) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}
	return nil
}

// ResolveQueryPublicationSource opens an admitted publisher database directly in
// the statement's data transaction. Its caller owns the restricted name scope
// and verifies the resulting logical table and column identities.
func (tcc *TxnCompilerContext) ResolveQueryPublicationSource(
	meta *plan2.SubscriptionMeta, name string, snapshot *plan2.Snapshot,
) (*plan2.ObjectRef, *plan2.TableDef, error) {
	obj, def, _, err := tcc.resolveQueryPublicationSource(meta, name, snapshot)
	return obj, def, err
}

func (tcc *TxnCompilerContext) resolveQueryPublicationSource(
	meta *plan2.SubscriptionMeta, name string, snapshot *plan2.Snapshot,
) (*plan2.ObjectRef, *plan2.TableDef, engine.Relation, error) {
	if meta.DbName == "" || meta.QueryDatabaseId == 0 || defines.IsTempTableName(name) {
		return nil, nil, nil, moerr.NewInvalidInput(tcc.GetContext(), "invalid query publication source")
	}
	ctx := defines.AttachAccountId(tcc.GetContext(), uint32(meta.AccountId))
	txn := tcc.GetTxnHandler().GetTxn()
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)
	}
	db, err := tcc.GetTxnHandler().GetStorage().Database(ctx, meta.DbName, txn)
	if err != nil {
		return nil, nil, nil, err
	}
	if db.IsSubscription(ctx) || db.GetDatabaseId(ctx) != strconv.FormatUint(meta.QueryDatabaseId, 10) {
		return nil, nil, nil, moerr.NewBadDB(ctx, meta.DbName)
	}
	table, err := db.Relation(ctx, name, nil)
	if err != nil {
		return nil, nil, nil, err
	}
	def := table.GetTableDef(ctx)
	if def == nil {
		return nil, nil, nil, moerr.NewInvalidInput(ctx, "query publication source definition is unavailable")
	}
	return &plan2.ObjectRef{
		SchemaName: meta.DbName, ObjName: name, Obj: int64(table.GetTableID(ctx)),
		PubInfo: &plan.PubInfo{TenantId: meta.AccountId},
	}, def, table, nil
}

func queryPublicationSubscriptionAtStatement(
	ctx context.Context, ses FeSession, sub *pubsub.SubInfo, data, authority BackgroundExec,
) (*plan2.SubscriptionMeta, error) {
	meta, err := checkSubscriptionValidCommon(ctx, ses, sub.SubName, sub.PubAccountName, sub.PubName, authority)
	if err != nil || meta == nil {
		return meta, err
	}

	if meta.QueryDefinition == "" && (data == authority || sub.PubTables != "") {
		return meta, nil
	}
	unavailable := func() error {
		return moerr.NewInvalidInputf(ctx, "query publication result %s is unavailable", sub.PubName)
	}
	if meta.QueryDefinition != "" && (sub.Status != pubsub.SubStatusNormal || sub.PubTables != "" || sub.PubAccountId != meta.AccountId) {
		return nil, unavailable()
	}
	if data != authority {
		// The publication row in D must describe the same admitted definition
		// as A. A reused name cannot redirect an old D alias.
		// Use the historical publisher identity for an empty TABLE alias.
		// Its admitted AccountId can be the physical database's foreign owner.
		publisherID := uint32(sub.PubAccountId)
		if meta.QueryDefinition != "" {
			publisherID = uint32(meta.AccountId)
		}
		historical, lookupErr := getPubInfo(defines.AttachAccountId(ctx, publisherID), data, sub.PubName)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if meta.QueryDefinition == "" && (historical == nil || !historical.IsQuery() && !historical.InvalidScope) {
			return meta, nil
		}
		if meta.QueryDefinition == "" || historical == nil || !historical.IsQuery() ||
			historical.InvalidScope || historical.QueryUnavailable ||
			historical.DbId != meta.QueryDatabaseId || historical.DbName != meta.DbName {
			return nil, unavailable()
		}
		if historical.QueryDefinition != meta.QueryDefinition {
			authorizedDefinition, authErr := pubsub.DecodeQueryPublication(meta.QueryDefinition)
			dataDefinition, dataErr := pubsub.DecodeQueryPublication(historical.QueryDefinition)
			if authErr != nil || dataErr != nil || !pubsub.SameQueryPublicationAuthorization(authorizedDefinition, dataDefinition) {
				return nil, unavailable()
			}
		}
		current, lookupErr := getSubInfosFromSub(ctx, authority, sub.SubName)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if len(current) != 1 || current[0].Status != pubsub.SubStatusNormal ||
			current[0].PubName != sub.PubName || current[0].PubAccountName != sub.PubAccountName ||
			current[0].PubAccountId != meta.AccountId || current[0].PubTables != "" {
			return nil, unavailable()
		}
		subscriber, lookupErr := defines.GetAccountId(ctx)
		if lookupErr != nil {
			return nil, lookupErr
		}
		dataID, _, dataErr := getDbIdAndTypeForAccount(ctx, data, sub.SubName, subscriber)
		authorityID, authorityType, authorityErr := getDbIdAndTypeForAccount(ctx, authority, sub.SubName, subscriber)
		if dataErr != nil || authorityErr != nil || dataID == 0 || dataID != authorityID || authorityType != catalog.SystemDBTypeSubscription {
			return nil, unavailable()
		}
		// Binding opens the old physical layout in D. A only decides whether
		// that same logical definition can still be used.
		meta.QueryDefinition = historical.QueryDefinition
	}
	return meta, nil
}

func (tcc *TxnCompilerContext) QueryPublicationCreateSQL(name string) (string, error) {
	ctx := tcc.GetContext()
	pub, err := getPubInfo(ctx, tcc.getOrCreateBackExec(ctx), name)
	if err != nil || pub == nil {
		return "", err
	}
	if pub.InvalidScope {
		return "", moerr.NewInvalidInputf(ctx, "publication %s is unavailable", name)
	}
	if !pub.IsQuery() {
		return "", nil
	}
	d, err := pubsub.DecodeQueryPublication(pub.QueryDefinition)
	if err != nil {
		return "", moerr.NewInvalidInputf(ctx, "publication %s is unavailable", name)
	}
	stmt, err := plan2.ParseQueryPublicationSelect(ctx, d)
	if err != nil {
		return "", moerr.NewInvalidInputf(ctx, "publication %s is unavailable", name)
	}
	stmt.Free()
	return pub.GetCreateSql(), nil
}

// Recheck the input to an ACCOUNT delta after locking the row. RC gives each
// internal SQL statement a fresh snapshot, so the UPDATE's write lock alone
// cannot detect that the delta was calculated before another ALTER committed.
func lockPublicationForAlter(ctx context.Context, bh BackgroundExec, observed *pubsub.PubInfo) error {
	sql := fmt.Sprintf(getPubInfoSql, observed.PubAccountId) + " and pub_name = " +
		sqlquote.String(observed.PubName) + " for update"
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(systemCtx, publicationCatalogProjection(ctx, bh, sql, 0)); err != nil {
		return err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	rows, err := extractPubInfosFromExecResult(ctx, results)
	if err != nil {
		return err
	}
	if len(rows) != 1 || !samePublicationForAlter(observed, rows[0]) {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return nil
}

func samePublicationForAlter(a, b *pubsub.PubInfo) bool {
	return a.PubAccountId == b.PubAccountId && a.PubName == b.PubName &&
		a.DbName == b.DbName && a.DbId == b.DbId && a.ScopeKind == b.ScopeKind &&
		a.ScopePersisted == b.ScopePersisted && a.TablesStr == b.TablesStr &&
		a.CreateTime == b.CreateTime && a.Owner == b.Owner && a.Creator == b.Creator &&
		a.QueryDefinition == b.QueryDefinition && a.InvalidScope == b.InvalidScope &&
		a.SubAccountsStr == b.SubAccountsStr && a.Comment == b.Comment
}
