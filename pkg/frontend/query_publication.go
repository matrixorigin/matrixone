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
	"slices"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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

// Keep the historical SQL projection contract for replay. Admission consumes
// the typed result directly so that unknown never becomes a legacy layout.
func publicationCatalogColumns(ctx context.Context, bh BackgroundExec, restoreTS int64) (scope, definition string) {
	if _, ok := bh.(*backExec); !ok {
		return "", ""
	}
	layout, err := publicationCatalogLayout(ctx, bh, restoreTS)
	if err != nil {
		return "255", "null"
	}
	switch layout {
	case compile.PublicationCatalogLegacy:
		return "", ""
	case compile.PublicationCatalogScope:
		return "scope_kind", "null"
	case compile.PublicationCatalogQuery:
		return "scope_kind", "query_definition"
	default:
		return "255", "null"
	}
}

func publicationCatalogLayout(ctx context.Context, bh BackgroundExec, restoreTS int64) (compile.PublicationCatalogLayout, error) {
	if back, ok := bh.(*backExec); ok {
		if txn := back.getTxn(); txn != nil {
			if restoreTS != 0 {
				ts := timestamp.Timestamp{PhysicalTime: restoreTS}
				if ts.Less(txn.Txn().SnapshotTS) {
					txn = txn.CloneSnapshotOp(ts)
				}
			}
			return compile.ReadPublicationCatalogLayout(ctx, back.backSes.GetTxnHandler().GetStorage(), txn)
		}
	}
	if restoreTS != 0 {
		return 0, moerr.NewInternalError(ctx, "historical mo_pubs lookup requires a transaction")
	}
	defer bh.ClearExecResultSet()
	scope, err := checkColExists(ctx, bh, catalog.MO_CATALOG, catalog.MO_PUBS, "scope_kind")
	if err != nil {
		return 0, err
	}
	definition, err := checkColExists(ctx, bh, catalog.MO_CATALOG, catalog.MO_PUBS, "query_definition")
	if err != nil {
		return 0, err
	}
	return compile.ResolvePublicationCatalogLayout(ctx, scope, definition)
}

type queryPublicationSessionProvider interface {
	queryPublicationSession() FeSession
}

func (back *backExec) queryPublicationSession() FeSession {
	if back == nil || back.backSes == nil {
		return nil
	}
	return back.backSes
}

func queryPublicationSessionFromExec(bh BackgroundExec) FeSession {
	provider, ok := bh.(queryPublicationSessionProvider)
	if !ok {
		return nil
	}
	return provider.queryPublicationSession()
}

var lockQueryPublicationSourceRow = func(
	ctx context.Context,
	bh BackgroundExec,
	accountID uint32,
	dbName, tableName string,
) error {
	return lockTableCatalogRow(ctx, nil, bh, accountID, dbName, tableName, lock.LockMode_Shared)
}

func sortedQueryPublicationSourceNames(definition *pubsub.QueryPublicationDefinition) []string {
	if definition == nil || len(definition.Sources) == 0 {
		return nil
	}
	names := make([]string, 0, len(definition.Sources))
	for _, source := range definition.Sources {
		if source.Name != "" {
			names = append(names, source.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// The database lock is already held and the global schema-evolution admission
// lock has not been acquired yet. Lock every referenced source table catalog
// row in sorted order in the source account's lock group so concurrent DDL
// (lockMoTable in group = sourceAccountID) serializes cleanly without A <-> T
// lock-order inversion.
func lockQueryPublicationSources(
	ctx context.Context,
	bh BackgroundExec,
	meta *plan2.SubscriptionMeta,
	definition *pubsub.QueryPublicationDefinition,
) error {
	if meta == nil || definition == nil || definition.Unavailable {
		return nil
	}
	sourceAccountID := uint32(meta.AccountId)
	sourceCtx := defines.AttachAccountId(ctx, sourceAccountID)
	for _, name := range sortedQueryPublicationSourceNames(definition) {
		if err := lockQueryPublicationSourceRow(sourceCtx, bh, sourceAccountID, meta.DbName, name); err != nil {
			return err
		}
	}
	return nil
}

func isQueryPublicationSourceDriftError(ctx context.Context, err error) bool {
	if err == nil || CancelCheck(ctx) != nil || isPublicationProbeInfrastructureError(err) {
		return false
	}
	return moerr.IsMoErrCode(err, moerr.OkExpectedEOB) ||
		moerr.IsMoErrCode(err, moerr.ErrBadDB) ||
		moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) ||
		moerr.IsMoErrCode(err, moerr.ErrBadFieldError) ||
		moerr.IsMoErrCode(err, moerr.ErrInvalidInput) ||
		moerr.IsMoErrCode(err, moerr.ErrNotSupported)
}

func queryPublicationSourcesCoveredBy(locked, actual []pubsub.QueryPublicationSource) bool {
	for _, source := range actual {
		if !slices.ContainsFunc(locked, func(candidate pubsub.QueryPublicationSource) bool {
			return candidate.Name == source.Name
		}) {
			return false
		}
	}
	return true
}

// verifyQueryPublicationForCreate runs strictly after acquiring A-S and
// advancing the snapshot to the TN logtail read barrier. It performs an
// authoritative rebind and verifies physical rel_id and source contracts
// without acquiring any earlier-order D or T lock.
func verifyQueryPublicationForCreate(
	ctx context.Context,
	ses FeSession,
	stmt *tree.Select,
	meta *plan2.SubscriptionMeta,
	definition *pubsub.QueryPublicationDefinition,
) error {
	rebindCtx := InitTxnCompilerContext(meta.DbName)
	rebindCtx.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses})
	rebound, err := plan2.RebindQueryPublicationDefinition(rebindCtx, plan2.DeepCopySelect(stmt), meta, nil, definition)
	if err != nil {
		if isQueryPublicationSourceDriftError(ctx, err) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return err
	}
	if rebound.SQL != definition.SQL || !plan2.QueryPublicationContractMatches(definition, rebound, true) {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	for i, source := range definition.Sources {
		if rebound.Sources[i].PhysicalID != source.PhysicalID {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		obj, table, resolveErr := rebindCtx.ResolveQueryPublicationSource(meta, source.Name, nil)
		if resolveErr != nil {
			if isQueryPublicationSourceDriftError(ctx, resolveErr) {
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
			return resolveErr
		}
		if uint64(obj.Obj) != source.PhysicalID || !plan2.QueryPublicationSourceMatches(source, table) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if features.IsSchemaEvolved(table.FeatureFlag) {
			return moerr.NewNotSupportedf(ctx, "query publication cannot cover schema-evolved table %s.%s", meta.DbName, source.Name)
		}
	}
	return nil
}

// verifyQueryPublicationForReplay runs strictly after T-S, A-S, and the TN
// logtail read barrier to confirm restored sources still match the proved
// physical bindings without acquiring any earlier-order D or T lock.
func verifyQueryPublicationForReplay(
	ctx context.Context,
	ses FeSession,
	meta *plan2.SubscriptionMeta,
	expected *pubsub.QueryPublicationDefinition,
) error {
	if expected == nil || expected.Unavailable {
		return nil
	}
	stmt, err := plan2.ParseQueryPublicationSelect(ctx, expected)
	if err != nil {
		return err
	}
	defer stmt.Free()
	rebindCtx := InitTxnCompilerContext(meta.DbName)
	rebindCtx.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses})
	current, err := plan2.RebindQueryPublicationDefinition(rebindCtx, stmt, meta, nil, expected)
	if err != nil {
		return err
	}
	if !plan2.QueryPublicationContractMatches(expected, current, true) {
		return moerr.NewInvalidInput(ctx, "restored query publication source changed")
	}
	for i, source := range expected.Sources {
		if current.Sources[i].PhysicalID != source.PhysicalID {
			return moerr.NewInvalidInput(ctx, "restored query publication table was replaced")
		}
		obj, table, resolveErr := rebindCtx.ResolveQueryPublicationSource(meta, source.Name, nil)
		if resolveErr != nil {
			return resolveErr
		}
		if uint64(obj.Obj) != source.PhysicalID || !plan2.QueryPublicationSourceMatches(source, table) {
			return moerr.NewInvalidInput(ctx, "restored query publication table was replaced")
		}
		if features.IsSchemaEvolved(table.FeatureFlag) {
			return moerr.NewNotSupportedf(ctx, "query publication cannot cover schema-evolved table %s.%s", meta.DbName, source.Name)
		}
	}
	return nil
}

func alterQueryPublicationNeedsSourceValidation(
	pub *pubsub.PubInfo,
	ap *tree.AlterPublication,
	accountNamesStr string,
	newSubAccounts, oldSubAccounts map[int32]*pubsub.AccountInfo,
) bool {
	if pub == nil || !pub.IsQuery() || ap == nil || ap.AccountsSet == nil {
		return false
	}
	return !publicationAccountsReduceOnly(accountNamesStr, newSubAccounts, oldSubAccounts)
}

func observeQueryPublicationSourcePhysicalIDs(
	ctx context.Context,
	ses FeSession,
	meta *plan2.SubscriptionMeta,
	definition *pubsub.QueryPublicationDefinition,
) (map[string]uint64, bool, error) {
	if definition == nil || len(definition.Sources) == 0 {
		return nil, true, nil
	}
	tcc := InitTxnCompilerContext(meta.DbName)
	tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses})
	physicalIDs := make(map[string]uint64, len(definition.Sources))
	for _, source := range definition.Sources {
		obj, table, err := tcc.ResolveQueryPublicationSource(meta, source.Name, nil)
		if err != nil {
			if isQueryPublicationSourceDriftError(ctx, err) {
				return nil, false, nil
			}
			return nil, false, err
		}
		if !plan2.QueryPublicationSourceMatches(source, table) {
			return nil, false, nil
		}
		physicalIDs[source.Name] = uint64(obj.Obj)
	}
	return physicalIDs, true, nil
}

// verifyQueryPublicationForAlter runs strictly after acquiring D-S, sorted
// T-S, A-S, the TN logtail read barrier, and the target mo_pubs row lock. It
// rebinds the frozen SELECT against the refreshed snapshot without acquiring
// any earlier-order D or T lock.
func verifyQueryPublicationForAlter(
	ctx context.Context,
	ses FeSession,
	pub *pubsub.PubInfo,
	meta *plan2.SubscriptionMeta,
	definition *pubsub.QueryPublicationDefinition,
	prePhysicalIDs map[string]uint64,
	preHealthy bool,
) error {
	unavailable := func() error {
		return moerr.NewInvalidInputf(ctx, "query publication result %s is unavailable", pub.PubName)
	}
	selectStmt, err := plan2.ParseQueryPublicationSelect(ctx, definition)
	if err != nil {
		return unavailable()
	}
	defer selectStmt.Free()

	rebindCtx := InitTxnCompilerContext(meta.DbName)
	rebindCtx.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses})
	rebound, bindErr := plan2.RebindQueryPublicationDefinition(rebindCtx, selectStmt, meta, nil, definition)
	if bindErr != nil {
		if CancelCheck(ctx) != nil || isPublicationProbeInfrastructureError(bindErr) {
			return bindErr
		}
		if preHealthy {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return unavailable()
	}
	if !plan2.QueryPublicationContractMatches(definition, rebound, true) {
		if preHealthy || !queryPublicationSourcesCoveredBy(definition.Sources, rebound.Sources) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return unavailable()
	}
	for i, source := range definition.Sources {
		obj, table, resolveErr := rebindCtx.ResolveQueryPublicationSource(meta, source.Name, nil)
		if resolveErr != nil {
			if CancelCheck(ctx) != nil || isPublicationProbeInfrastructureError(resolveErr) {
				return resolveErr
			}
			if preHealthy {
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
			return unavailable()
		}
		if uint64(obj.Obj) != rebound.Sources[i].PhysicalID || !plan2.QueryPublicationSourceMatches(source, table) {
			if preHealthy {
				return moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
			return unavailable()
		}
		if preHealthy && prePhysicalIDs[source.Name] != uint64(obj.Obj) {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if features.IsSchemaEvolved(table.FeatureFlag) {
			return moerr.NewNotSupportedf(ctx, "query publication cannot cover schema-evolved table %s.%s", meta.DbName, source.Name)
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
	meta, err := checkBoundSubscription(ctx, ses, sub, authority)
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
		subscriber := uint32(sub.SubAccountId)
		current, lookupErr := getSubInfosFromSub(defines.AttachAccountId(ctx, subscriber), authority, sub.SubName)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if len(current) != 1 || current[0].Status != pubsub.SubStatusNormal ||
			current[0].PubName != sub.PubName || current[0].PubAccountName != sub.PubAccountName ||
			current[0].PubAccountId != meta.AccountId || current[0].PubTables != "" {
			return nil, unavailable()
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
