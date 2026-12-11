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
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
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
	back, ok := unwrapBackgroundExec(bh).(*backExec)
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
	def, err := publicationCatalogTableDef(ctx, bh, restoreTS)
	if err != nil {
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

func publicationCatalogTableDef(ctx context.Context, bh BackgroundExec, restoreTS int64) (*plan.TableDef, error) {
	back, ok := unwrapBackgroundExec(bh).(*backExec)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "publication catalog requires a SQL transaction")
	}
	handler := back.backSes.GetTxnHandler()
	txn := handler.GetTxn()
	if txn == nil {
		return nil, moerr.NewInternalError(ctx, "publication catalog transaction unavailable")
	}
	if restoreTS != 0 {
		ts := timestamp.Timestamp{PhysicalTime: restoreTS}
		if ts.Less(txn.SnapshotTS()) {
			txn = txn.CloneSnapshotOp(ts)
		}
	}
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	db, err := handler.GetStorage().Database(ctx, catalog.MO_CATALOG, txn)
	if err != nil {
		return nil, err
	}
	table, err := db.Relation(ctx, catalog.MO_PUBS, nil)
	if err != nil {
		return nil, err
	}
	def := table.GetTableDef(ctx)
	if def == nil {
		return nil, moerr.NewInternalError(ctx, "publication catalog definition unavailable")
	}
	return def, nil
}

func historicalPublicationProjection(ctx context.Context, bh BackgroundExec, sql string, ts int64) (string, error) {
	if _, ok := unwrapBackgroundExec(bh).(*backExec); !ok {
		return sql, nil
	}
	catalogDef, err := publicationCatalogTableDef(ctx, bh, ts)
	if err != nil {
		return "", err
	}
	if plan2.FindColumn(catalogDef.Cols, "account_name") == nil {
		if plan2.FindColumn(catalogDef.Cols, "scope_kind") != nil || plan2.FindColumn(catalogDef.Cols, "query_definition") != nil {
			return "", moerr.NewInvalidInput(ctx, "historical publication catalog is inconsistent")
		}
		name := fmt.Sprintf("(select a.account_name from mo_catalog.mo_account {MO_TS = %d} a where a.account_id = mo_pubs.account_id) as account_name", ts)
		return strings.Replace(sql, "select account_id, account_name,", "select account_id, "+name+",", 1), nil
	}
	if scope, definition := publicationCatalogColumns(ctx, bh, ts); scope == "255" || scope != "" && definition != "query_definition" {
		return "", moerr.NewInvalidInput(ctx, "historical query publication catalog is incomplete")
	}
	return publicationCatalogProjection(ctx, bh, sql, ts), nil
}

const queryPublicationDatabaseIdentityChanged = "query publication database identity changed"

// ResolveQueryPublicationSource opens an admitted publisher database directly in
// the statement's data transaction. Its caller owns the restricted name scope
// and verifies the resulting logical table and column identities.
func (tcc *TxnCompilerContext) ResolveQueryPublicationSource(
	meta *plan2.SubscriptionMeta, name string, snapshot *plan2.Snapshot,
) (*plan2.ObjectRef, *plan2.TableDef, error) {
	return tcc.resolveQueryPublicationSource(meta, name, snapshot, nil)
}

func (tcc *TxnCompilerContext) resolveQueryPublicationSource(
	meta *plan2.SubscriptionMeta, name string, snapshot *plan2.Snapshot, identity *tableQueryPublicationSourceIdentity,
) (*plan2.ObjectRef, *plan2.TableDef, error) {
	if meta.DbName == "" || meta.QueryDatabaseId == 0 || defines.IsTempTableName(name) {
		return nil, nil, moerr.NewInvalidInput(tcc.GetContext(), "invalid query publication source")
	}
	ctx := defines.AttachAccountId(tcc.GetContext(), uint32(meta.AccountId))
	txn := tcc.GetTxnHandler().GetTxn()
	if txn == nil {
		return nil, nil, moerr.NewInternalError(ctx, "query publication requires a data transaction")
	}
	if plan2.IsSnapshotValid(snapshot) && snapshot.TS.Less(txn.Txn().SnapshotTS) {
		txn = txn.CloneSnapshotOp(*snapshot.TS)
	}
	db, err := tcc.GetTxnHandler().GetStorage().Database(ctx, meta.DbName, txn)
	if err != nil {
		return nil, nil, err
	}
	if db.IsSubscription(ctx) || db.GetDatabaseId(ctx) != strconv.FormatUint(meta.QueryDatabaseId, 10) {
		return nil, nil, moerr.NewInvalidInput(ctx, queryPublicationDatabaseIdentityChanged)
	}
	table, err := db.Relation(ctx, name, nil)
	if err != nil {
		return nil, nil, err
	}
	def := table.GetTableDef(ctx)
	if def == nil {
		return nil, nil, moerr.NewInternalError(ctx, "query publication source definition is unavailable")
	}
	tableID := table.GetTableID(ctx)
	if identity != nil {
		identity.version = tableQueryPublicationVersion{PhysicalID: tableID, SchemaVersion: def.Version}
		extra := table.GetExtraInfo()
		identity.extra = extra
		identity.restoreSourceLogicalID = extra.GetRestoreSourceLogicalId()
		originTableID, originVersion := extra.TableTruncateOrigin(
			plan2.QueryPublicationLogicalID(def), tableID, def.Version,
		)
		identity.origin = tableQueryPublicationVersion{PhysicalID: originTableID, SchemaVersion: originVersion}
	}
	return &plan2.ObjectRef{
		SchemaName: meta.DbName, ObjName: name, Obj: int64(tableID),
		PubInfo: &plan.PubInfo{TenantId: meta.AccountId},
	}, def, nil
}

// queryPublicationSourcesAvailable verifies that the catalog binding belongs to
// the storage snapshot of the executor that read it. A DROP can leave the
// frozen definition untouched, even when the same table name is reused.
func queryPublicationSourcesAvailable(
	ctx context.Context, bh BackgroundExec, publisher uint32, database string, databaseID uint64, definition *pubsub.QueryPublicationDefinition,
) (bool, error) {
	reader, ok := unwrapBackgroundExec(bh).(interface {
		queryPublicationSourcesAvailable(context.Context, uint32, string, uint64, *pubsub.QueryPublicationDefinition) (bool, error)
	})
	if !ok {
		return false, moerr.NewInternalError(ctx, "query publication source lookup requires a SQL executor")
	}
	return reader.queryPublicationSourcesAvailable(ctx, publisher, database, databaseID, definition)
}

func (back *backExec) queryPublicationSourcesAvailable(
	ctx context.Context, publisher uint32, database string, databaseID uint64, definition *pubsub.QueryPublicationDefinition,
) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	handler := back.backSes.GetTxnHandler()
	txn := handler.GetTxn()
	if txn == nil {
		return false, moerr.NewInternalError(ctx, "query publication source lookup requires a transaction")
	}
	ctx = defines.AttachAccountId(ctx, publisher)
	db, err := handler.GetStorage().Database(ctx, database, txn)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return false, nil
		}
		return false, err
	}
	if db.IsSubscription(ctx) || db.GetDatabaseId(ctx) != strconv.FormatUint(databaseID, 10) {
		return false, nil
	}
	for _, source := range definition.Sources {
		if defines.IsTempTableName(source.Name) || catalog.IsHiddenTable(source.Name) {
			return false, nil
		}
		table, err := db.Relation(ctx, source.Name, nil)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) && err.Error() == moerr.NewNoSuchTableNoCtx(database, source.Name).Error() {
				return false, nil
			}
			return false, err
		}
		if table.GetTableID(ctx) != source.PhysicalID {
			return false, nil
		}
		tableDef := table.GetTableDef(ctx)
		if tableDef == nil {
			return false, moerr.NewInternalError(ctx, "query publication source definition is unavailable")
		}
		if !queryPublicationSourceMatchesTable(source, databaseID, tableDef) {
			return false, nil
		}
	}
	return true, nil
}

func queryPublicationSourceMatchesTable(source pubsub.QueryPublicationSource, database uint64, def *plan.TableDef) bool {
	if def.TableType != catalog.SystemOrdinaryRel || def.IsTemporary || def.DbId != database ||
		def.TblId != source.PhysicalID || catalog.IsSystemTable(def.TblId) || plan2.QueryPublicationLogicalID(def) != source.LogicalID {
		return false
	}
	for _, column := range source.Columns {
		bound := plan2.FindColumn(def.Cols, column.Name)
		if bound == nil || bound.Seqnum != column.Sequence || !column.MatchesSourceColumn(bound) {
			return false
		}
	}
	return true
}

func queryPublicationSubscriptionAtStatement(
	ctx context.Context, ses FeSession, sub *pubsub.SubInfo, data, authority BackgroundExec, source *uint64, viewBinding bool,
) (*plan2.SubscriptionMeta, error) {
	meta, err := readSubscriptionWithSource(ctx, ses, sub.SubName, sub.PubAccountName, sub.PubName, authority, source, false)
	if err != nil || meta == nil {
		return meta, err
	}

	unavailable := func() error {
		return moerr.NewInvalidInputf(ctx, "query publication result %s is unavailable", sub.PubName)
	}
	tableMapping := func() (*plan2.SubscriptionMeta, error) {
		if !viewBinding || data == authority || meta.Tables == sub.PubTables {
			return meta, nil
		}
		// Published views capture their TABLE mapping on D and separately
		// authorize the root and dependencies on A.
		bound, err := checkSubscriptionValidCommon(ctx, ses, sub.SubName, sub.PubAccountName, sub.PubName, data)
		if err != nil {
			return nil, err
		}
		if bound.GetQueryDefinition() != "" {
			return nil, unavailable()
		}
		return bound, nil
	}
	if meta.QueryDefinition == "" && (data == authority || sub.PubTables != "") {
		return tableMapping()
	}
	if meta.QueryDefinition != "" && (sub.Status != pubsub.SubStatusNormal || sub.PubTables != "" || sub.PubAccountId != meta.AccountId || sub.PubDbName != meta.DbName) {
		return nil, unavailable()
	}
	if data != authority {
		// Require the same publication and local alias on both snapshots.
		// Freeze authorization at A and bind the physical definition from D.
		publisherID := uint32(sub.PubAccountId)
		if meta.QueryDefinition != "" {
			publisherID = uint32(meta.AccountId)
		}
		historical, lookupErr := getPubInfo(defines.AttachAccountId(ctx, publisherID), data, sub.PubName)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if meta.QueryDefinition == "" && (historical == nil || !historical.IsQuery() && !historical.InvalidScope) {
			return tableMapping()
		}
		if meta.QueryDefinition == "" || historical == nil || historical.InvalidScope ||
			!historical.IsQuery() || historical.PubAccountId != publisherID ||
			historical.PubAccountName != meta.AccountName || historical.PubName != meta.Name ||
			historical.DbName != meta.DbName || historical.DbId != meta.QueryDatabaseId {
			return nil, unavailable()
		}
		_, authorityDefinition := pubsub.MatchQueryPublicationReadDefinitions(historical.QueryDefinition, meta.QueryDefinition)
		if authorityDefinition == nil {
			return nil, unavailable()
		}
		subscriber := uint32(sub.SubAccountId)
		current, lookupErr := getSubInfosFromSub(defines.AttachAccountId(ctx, subscriber), authority, sub.SubName)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if len(current) != 1 || current[0].Status != pubsub.SubStatusNormal ||
			current[0].PubName != sub.PubName || current[0].PubAccountName != sub.PubAccountName ||
			current[0].PubAccountId != meta.AccountId || current[0].PubTables != "" || current[0].PubDbName != meta.DbName {
			return nil, unavailable()
		}
		dataID, dataType, dataErr := getDbIdAndTypeForAccount(ctx, data, sub.SubName, subscriber)
		authorityID, authorityType, authorityErr := getDbIdAndTypeForAccount(ctx, authority, sub.SubName, subscriber)
		if dataErr != nil || authorityErr != nil || dataID == 0 || dataID != authorityID ||
			dataType != catalog.SystemDBTypeSubscription || authorityType != catalog.SystemDBTypeSubscription {
			return nil, unavailable()
		}
		available, lookupErr := queryPublicationSourcesAvailable(ctx, authority, publisherID, meta.DbName, meta.QueryDatabaseId, authorityDefinition)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if !available {
			return nil, unavailable()
		}
		meta.QueryDefinition = historical.QueryDefinition
	}
	return meta, nil
}

func (tcc *TxnCompilerContext) QueryPublicationCreate(name string) (*plan2.QueryPublicationCreate, error) {
	ctx := tcc.GetContext()
	pub, err := getPubInfo(ctx, tcc.getOrCreateBackExec(ctx), name)
	if err != nil || pub == nil {
		return nil, err
	}
	if pub.InvalidScope {
		return nil, moerr.NewInvalidInputf(ctx, "publication %s is unavailable", name)
	}
	if !pub.IsQuery() {
		return nil, nil
	}
	d, err := pubsub.DecodeQueryPublication(pub.QueryDefinition)
	if err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "publication %s is unavailable", name)
	}
	stmt, err := plan2.ParseQueryPublicationSelect(ctx, d)
	if err != nil {
		return nil, moerr.NewInvalidInputf(ctx, "publication %s is unavailable", name)
	}
	stmt.Free()
	return &plan2.QueryPublicationCreate{
		SQL:                   pub.QueryCreateSQL(d),
		SQLMode:               d.SQLMode,
		DivPrecisionIncrement: d.DivPrecisionIncrement,
		LowerCaseTableNames:   d.LowerCaseTableNames,
	}, nil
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

func lockQueryPublicationPublisher(ctx context.Context, bh BackgroundExec, account uint32) error {
	rows, ok := unwrapBackgroundExec(bh).(backgroundExecAffectedRows)
	if !ok {
		return moerr.NewInternalError(ctx, "query publication publisher lock requires affected row counts")
	}
	system := defines.WithExactCatalogRows(defines.AttachAccountId(ctx, catalog.System_Account))
	bh.ClearExecResultSet()
	if err := bh.Exec(system, pubsub.QueryPublicationPublisherLockSQL(account)); err != nil {
		return err
	}
	if rows.GetLastAffectedRows() != 1 {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return nil
}

func lockQueryPublicationPublisherShared(ctx context.Context, bh BackgroundExec, account uint32) error {
	system := defines.WithExactCatalogRows(defines.AttachAccountId(ctx, catalog.System_Account))
	bh.ClearExecResultSet()
	if err := bh.Exec(system, pubsub.QueryPublicationPublisherShareSQL(account)); err != nil {
		return err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if len(results) != 1 || results[0].GetRowCount() != 1 {
		return moerr.NewTxnNeedRetry(ctx)
	}
	id, err := results[0].GetUint64(ctx, 0, 0)
	if err != nil {
		return err
	}
	if id != uint64(account) {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return nil
}

func bindNewQueryPublication(ctx context.Context, bh BackgroundExec, stmt *tree.CreatePublication, account uint32, database uint64) (*pubsub.QueryPublicationDefinition, error) {
	back, ok := unwrapBackgroundExec(bh).(*backExec)
	if !ok {
		return nil, moerr.NewInternalError(ctx, "query publication requires a SQL transaction")
	}
	name := string(stmt.Database)
	// New registration already holds the publisher write barrier. Read the
	// source at a snapshot taken after acquiring it.
	txn := back.GetTxnOperator()
	if txn.Txn().IsPessimistic() && txn.Txn().IsRCIsolation() {
		if _, err := databranchutils.AdvanceLineageSnapshot(ctx, txn); err != nil {
			return nil, err
		}
	}

	binding := InitTxnCompilerContext(name)
	binding.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: back.backSes})
	meta := &plan.SubscriptionMeta{Name: string(stmt.Name), DbName: name, AccountId: int32(account), QueryDatabaseId: database}
	lower, mode, precision := queryPublicationAuthorSettings(back.backSes)
	return plan2.BuildQueryPublicationDefinition(binding, stmt.Query, meta, lower, mode, precision)
}

func fenceNewQueryPublicationSources(ctx context.Context, bh BackgroundExec, name string, database uint64, definition *pubsub.QueryPublicationDefinition) error {
	back := unwrapBackgroundExec(bh).(*backExec)
	handler := back.backSes.GetTxnHandler()
	txn := handler.GetTxn()
	// The catalog statements may have refreshed this RC transaction since
	// binding. Revalidate against the snapshot that stages the source writes.
	if _, err := databranchutils.AdvanceLineageSnapshot(ctx, txn); err != nil {
		return err
	}
	snapshot := txn.SnapshotTS()
	db, err := handler.GetStorage().Database(ctx, name, txn)
	if err != nil {
		return err
	}
	if db.IsSubscription(ctx) || db.GetDatabaseId(ctx) != strconv.FormatUint(database, 10) {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	sources := slices.Clone(definition.Sources)
	slices.SortFunc(sources, func(left, right pubsub.QueryPublicationSource) int {
		return cmp.Compare(left.LogicalID, right.LogicalID)
	})
	for _, source := range sources {
		relation, err := db.Relation(ctx, source.Name, nil)
		if err != nil {
			return err
		}
		def := relation.GetTableDef(ctx)
		if def == nil || !queryPublicationSourceMatchesTable(source, database, def) || !txn.SnapshotTS().Equal(snapshot) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		// Sources without a durable logical ID retain the publisher barrier.
		if _, err := disttae.QueryPublicationSourceFence(ctx, db, source.Name, def.LogicalId, true); err != nil {
			return err
		}
	}
	return nil
}

func queryPublicationAuthorSettings(ses FeSession) (lower int64, mode string, precision int32) {
	lower, precision = 1, 4
	if owner := upstreamUserSession(ses); owner != nil {
		rawLower, _ := owner.GetSessionSysVar("lower_case_table_names")
		if value, ok := rawLower.(int64); ok {
			lower = value
		}
		rawMode, _ := owner.GetSessionSysVar("sql_mode")
		mode, _ = rawMode.(string)
		rawPrecision, _ := owner.GetSessionSysVar("div_precision_increment")
		if value, ok := rawPrecision.(int64); ok {
			precision = int32(value)
		}
	}
	return
}

// The SQL executor rebinds a CTAS source inside the frontend statement's
// transaction. Its session is explicitly attached by the CTAS owner.
func (ses *feSessionImpl) QueryPublicationCompilerContext() plan2.CompilerContext {
	return ses.GetTxnCompileCtx()
}

func queryPublicationPlanIsDynamic(p *plan.Plan) bool {
	if p == nil {
		return false
	}
	for _, q := range []*plan.Query{p.GetQuery(), p.GetDdl().GetQuery()} {
		if q.GetHasQueryPublicationMetadata() || len(q.GetQueryPublicationReferences()) > 0 {
			return true
		}
	}
	if wrapped := p.GetDcl().GetPrepare(); wrapped != nil {
		return queryPublicationPlanIsDynamic(wrapped.Plan)
	}
	return false
}

func validateQueryPublicationPlan(p *plan.Plan) error {
	for _, q := range []*plan.Query{p.GetQuery(), p.GetDdl().GetQuery()} {
		for _, ref := range q.GetQueryPublicationReferences() {
			if ref == nil || ref.SubscriptionId == 0 || ref.SubscriptionName == "" || ref.PublicationName == "" || ref.DefinitionId == "" {
				return moerr.NewInternalErrorNoCtx("invalid query publication authorization reference")
			}
		}
		for _, node := range q.GetNodes() {
			if index := node.GetQueryPublicationRef(); index != 0 &&
				(node.GetNodeType() != plan.Node_TABLE_SCAN || uint64(index) > uint64(len(q.QueryPublicationReferences)) ||
					node.GetObjRef().GetPubInfo() == nil || uint32(node.GetObjRef().GetPubInfo().GetTenantId()) != q.QueryPublicationReferences[index-1].PublisherId) {
				return moerr.NewInternalErrorNoCtx("invalid query publication scan authorization reference")
			}
		}
	}
	return nil
}

func rejectPhysicalQueryPublication(ctx context.Context, result ExecResult, scopeIndex uint64) error {
	if uint64(result.GetColumnCount()) == scopeIndex {
		return nil
	}
	if uint64(result.GetColumnCount()) != scopeIndex+2 || result.GetRowCount() != 1 {
		return moerr.NewInvalidInput(ctx, "physical publication scope unavailable")
	}
	scope, err := result.GetUint64(ctx, 0, scopeIndex)
	missing, defErr := result.ColumnIsNull(ctx, 0, scopeIndex+1)
	if err != nil || defErr != nil || scope != pubsub.PublicationScopeTables || !missing {
		return moerr.NewNotSupported(ctx, "physical access to a query publication")
	}
	return nil
}

func setQueryPublicationResultMetadata(ctx context.Context, col *plan.ColDef, wire *MysqlColumn) error {
	metadata := col.QueryPublicationMetadata
	if col.Typ.NotNullable {
		wire.SetFlag(wire.Flag() | uint16(defines.NOT_NULL_FLAG))
	}
	oid := types.T(col.Typ.Id)
	if metadata.Charset == 1 {
		wire.SetCharset(charsetBinary)
	}
	if oid == types.T_binary || oid == types.T_varbinary {
		wire.SetFlag(wire.Flag() | uint16(defines.BINARY_FLAG))
	}
	if oid != types.T_char && oid != types.T_varchar && oid != types.T_binary && oid != types.T_varbinary {
		return nil
	}

	width := int64(metadata.Width)
	if declared := metadata.DeclaredType; declared != nil {
		var flag uint32
		if declared.Id == int32(types.T_enum) {
			members, err := types.DecodeEnumMembers(declared.Enumvalues, declared.EnumEncoding)
			if err != nil {
				return err
			}
			width = 0
			for _, label := range members {
				width = max(width, int64(utf8.RuneCountInString(label)))
			}
			flag = defines.ENUM_FLAG
		} else if types.IsSetType(types.T(declared.Id), declared.Enumvalues, declared.EnumCollation) {
			members := strings.Split(declared.Enumvalues, ",")
			width = int64(len(members) - 1)
			for _, label := range members {
				width += int64(utf8.RuneCountInString(label))
			}
			flag = defines.SET_FLAG
		} else {
			return moerr.NewInternalError(ctx, "invalid query publication result declaration")
		}
		wire.SetColumnType(defines.MYSQL_TYPE_STRING)
		wire.SetFlag(wire.Flag() | uint16(flag))
	}
	charSize := int64(3)
	switch metadata.Charset {
	case 1:
		charSize = 1
	case 2, 3:
		charSize = 4
	}
	if width < 0 {
		wire.SetLength(math.MaxUint32)
	} else {
		wire.SetLength(uint32(min(width*charSize, int64(math.MaxUint32))))
	}
	return nil
}
