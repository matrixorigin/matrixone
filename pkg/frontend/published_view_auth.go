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
	"encoding/json"
	"fmt"
	"math"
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
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/tidwall/btree"
)

// Values captured on D, not grants or execution permits. Retain one identity
// per bound occurrence, including occurrences removed by optimization.
type publishedViewObject struct {
	account                  uint32
	database, name           string
	dbID, tableID, logicalID uint64
	version                  uint32
	kind, definition         string
}

type publishedViewMapping struct {
	subscriber, publisher                               uint32
	alias, publication, publisherName, database, tables string
	aliasID, dbID                                       uint64
	databaseKind                                        string
}

type publishedViewSource struct {
	mapping   publishedViewMapping
	root      publishedViewObject
	statement *ExecCtx
	txn       TxnOperator
	dataTS    timestamp.Timestamp
	db        engine.Database
	dataExec  BackgroundExec // borrowed from the statement on D; only for another bound subscription
}

func publishedViewDenied(ctx context.Context) error {
	return moerr.NewInternalError(ctx, "do not have privilege: published view source authorization failed")
}

func publishedViewDatabaseName(name string) bool {
	name = strings.ToLower(name)
	_, system := sysDatabases[name]
	return name != "" && !system && !slices.Contains(catalog.SystemDatabases, name) && !util.DbIsSystemDb(name)
}

func publishedViewRelationName(name string) bool {
	name = strings.ToLower(name)
	return name != "" && !catalog.IsHiddenTable(name)
}

func publishedViewDefinition(ctx context.Context, m publishedViewMapping, name string, def *plan.TableDef) (publishedViewObject, error) {
	return publishedViewObjectFromDefinition(ctx, m, name, def, false)
}

func publishedViewObjectFromDefinition(ctx context.Context, m publishedViewMapping, name string, def *plan.TableDef, publicDependency bool) (publishedViewObject, error) {
	if !publishedViewRelationName(name) || def == nil || def.Name != name || def.DbName != m.database || def.DbId != m.dbID ||
		def.TblId == 0 || def.LogicalId == 0 || def.Hidden || def.IsTemporary || def.IsDynamic || def.TblFunc != nil {
		return publishedViewObject{}, publishedViewDenied(ctx)
	}
	o := publishedViewObject{account: m.publisher, database: m.database, name: name, dbID: m.dbID, tableID: def.TblId, logicalID: def.LogicalId, version: def.Version, kind: def.TableType}
	switch o.kind {
	case catalog.SystemViewRel:
		o.definition = def.GetViewSql().GetView()
		if o.definition == "" {
			return publishedViewObject{}, publishedViewDenied(ctx)
		}
	case catalog.SystemSequenceRel:
		// An ordinary scan can bind a sequence, but private resolution cannot.
		if !publicDependency || def.ViewSql != nil {
			return publishedViewObject{}, publishedViewDenied(ctx)
		}
	case catalog.SystemOrdinaryRel, catalog.SystemExternalRel:
		if def.ViewSql != nil {
			return publishedViewObject{}, publishedViewDenied(ctx)
		}
	default:
		return publishedViewObject{}, publishedViewDenied(ctx)
	}
	return o, nil
}

func (a *publishedViewAuth) named(name string) bool {
	_, ok := a.namedTables[name]
	return ok
}

func readPublishedViewMapping(ctx context.Context, ses *Session, bh BackgroundExec, alias string) (publishedViewMapping, error) {
	subscriber := ses.GetTenantInfo().GetTenantID()
	ctx = defines.AttachAccountId(ctx, subscriber)
	if !publishedViewDatabaseName(alias) {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	subs, err := getSubInfosFromSub(ctx, bh, alias)
	if err != nil {
		return publishedViewMapping{}, err
	}
	if len(subs) != 1 || subs[0].SubName != alias || uint32(subs[0].SubAccountId) != subscriber || subs[0].Status != pubsub.SubStatusNormal {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	sub := subs[0]
	var dbID uint64
	meta, err := checkSubscriptionWithSource(ctx, ses, alias, sub.PubAccountName, sub.PubName, bh, &dbID)
	if err != nil {
		return publishedViewMapping{}, err
	}
	publisher := uint32(meta.AccountId)
	if meta.AccountId != sub.PubAccountId || publisher == subscriber || !publishedViewDatabaseName(meta.DbName) || meta.Name == "" || meta.AccountName == "" || meta.Tables == "" {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	aliasID, aliasKind, err := readPublishedViewDatabase(ctx, bh, subscriber, alias)
	if err != nil {
		return publishedViewMapping{}, err
	}
	if aliasKind != catalog.SystemDBTypeSubscription {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	sourceID, sourceKind, err := readPublishedViewDatabase(ctx, bh, publisher, meta.DbName)
	if err != nil {
		return publishedViewMapping{}, err
	}
	if sourceID != dbID || !isUserDatabaseType(sourceKind) {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	return publishedViewMapping{subscriber: subscriber, publisher: publisher, alias: alias, publication: meta.Name, publisherName: meta.AccountName, database: meta.DbName, tables: meta.Tables, aliasID: aliasID, dbID: dbID, databaseKind: sourceKind}, nil
}

func publishedViewQuery(ctx context.Context, bh BackgroundExec, sql string) ([]ExecResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return nil, err
	}
	return getResultSet(ctx, bh)
}

func publishedViewSingleRow(ctx context.Context, bh BackgroundExec, sql string) (ExecResult, error) {
	rows, err := publishedViewQuery(ctx, bh, sql)
	if err != nil {
		return nil, err
	}
	if len(rows) != 1 || rows[0].GetRowCount() != 1 {
		return nil, publishedViewDenied(ctx)
	}
	return rows[0], nil
}

func readPublishedViewDatabase(ctx context.Context, bh BackgroundExec, account uint32, name string) (uint64, string, error) {
	ctx = defines.AttachAccountId(ctx, account)
	row, err := publishedViewSingleRow(ctx, bh, fmt.Sprintf("select dat_id, datname, coalesce(dat_type, '') from mo_catalog.mo_database where account_id = %d and datname = %s", account, sqlquote.String(name)))
	if err != nil {
		return 0, "", err
	}
	id, err := row.GetUint64(ctx, 0, 0)
	if err != nil {
		return 0, "", err
	}
	actualName, err := row.GetString(ctx, 0, 1)
	if err != nil {
		return 0, "", err
	}
	kind, err := row.GetString(ctx, 0, 2)
	if err != nil {
		return 0, "", err
	}
	if id == 0 || actualName != name {
		return 0, "", publishedViewDenied(ctx)
	}
	return id, kind, nil
}

// capturePublishedViewSource is only for a gated, current-snapshot frontend
// SELECT, after ordinary Resolve of (alias, name). It never opens a dependency.
func (tcc *TxnCompilerContext) capturePublishedViewSource(ctx context.Context, alias, name string, ref *plan.ObjectRef, def *plan.TableDef) (*publishedViewSource, error) {
	if tcc.execCtx == nil || tcc.execCtx.showMetadataRead != nil {
		return nil, publishedViewDenied(ctx)
	}
	ses, ok := tcc.GetSession().(*Session)
	if !ok || statementAuthorizationContext(ses) != tcc.execCtx || ses.GetTenantInfo() == nil {
		return nil, publishedViewDenied(ctx)
	}
	th := tcc.GetTxnHandler()
	if th == nil {
		return nil, publishedViewDenied(ctx)
	}
	return capturePublishedViewOnDataSnapshot(ctx, ses, tcc.execCtx, th.GetTxn(), th.GetStorage(), tcc.getOrCreateBackExec(ctx), alias, name, ref, def)
}

func capturePublishedViewOnDataSnapshot(ctx context.Context, ses *Session, statement *ExecCtx, txn TxnOperator, storage engine.Engine, bh BackgroundExec, alias, name string, ref *plan.ObjectRef, def *plan.TableDef) (*publishedViewSource, error) {
	if ref == nil || ref.PubInfo == nil || ref.Snapshot != nil ||
		ref.SubscriptionName != alias || ref.ObjName != name || def == nil || def.TableType != catalog.SystemViewRel || def.IsTemporary {
		return nil, publishedViewDenied(ctx)
	}
	if txn == nil || txn.IsSnapOp() || txn.SnapshotTS().IsEmpty() {
		return nil, publishedViewDenied(ctx)
	}
	ts := txn.SnapshotTS()
	ctx = defines.AttachAccountId(ctx, ses.GetTenantInfo().GetTenantID())
	mapping, err := readPublishedViewMapping(ctx, ses, bh, alias)
	if err != nil {
		return nil, err
	}
	if mapping.tables == pubsub.TableAll {
		return nil, publishedViewDenied(ctx)
	}
	root, err := publishedViewDefinition(ctx, mapping, name, def)
	if err != nil {
		return nil, err
	}
	if ref.SchemaName != root.database || uint64(ref.Obj) != root.tableID || uint32(ref.PubInfo.TenantId) != root.account {
		return nil, publishedViewDenied(ctx)
	}
	pubCtx := defines.AttachAccountId(ctx, mapping.publisher)
	db, err := storage.Database(pubCtx, mapping.database, txn)
	if err != nil {
		return nil, err
	}
	if db == nil || db.IsSubscription(pubCtx) || db.GetDatabaseId(pubCtx) != strconv.FormatUint(mapping.dbID, 10) || !ts.Equal(txn.SnapshotTS()) {
		return nil, publishedViewDenied(ctx)
	}
	return &publishedViewSource{mapping: mapping, root: root, statement: statement, txn: txn, dataTS: ts, db: db, dataExec: bh}, nil
}

// A view edge belongs to this evaluator, at this occurrence only. The role is
// the real publication-side role active inside the checked definition.
type publishedViewAuthEdge struct {
	auth   *publishedViewAuth
	object publishedViewObject
	role   int64
	owner  int64
	parent *publishedViewAuthEdge
}

type publishedViewAuth struct {
	bh              BackgroundExec
	source          *publishedViewSource
	namedTables     map[string]struct{} // explicit members on D, never A-only names
	currentMembers  map[string]struct{} // A's explicit members
	currentAll      bool
	manifestChanged bool
	sourceRoles     map[int64][]int64
	subscriber      *Session
	subscriberRoles []int64
	// Named occurrences can still fall back to the traditional plan. Apply
	// the private path's role requirements only if a private edge is needed.
	pending []*publishedViewAuthEdge
	private bool
	explain bool
}

// withPublishedViewAuthorization opens a separate, fixed read-only txn on A.
// The callback is lexical and synchronous. Its results are provisional until
// this function returns nil; it must not start a compiler/reader. There is no
// session role switch and no cached grant or checked edge can escape this scope.
func withPublishedViewAuthorization(ctx context.Context, ses *Session, source *publishedViewSource, use func(*publishedViewAuth, *publishedViewAuthEdge) error) error {
	if source == nil || source.statement == nil || source.statement != statementAuthorizationContext(ses) ||
		ses.GetTenantInfo() == nil || ses.GetTxnHandler() == nil || source.txn == nil || source.txn != ses.GetTxnHandler().GetTxn() || !source.dataTS.Equal(source.txn.SnapshotTS()) {
		return publishedViewDenied(ctx)
	}
	snapshot, err := readStatementAuthorizationSnapshot(ctx, ses, true)
	if err != nil {
		return err
	}
	if snapshot.IsEmpty() {
		return publishedViewDenied(ctx)
	}
	ctx = defines.AttachAccountId(ctx, ses.GetTenantInfo().GetTenantID())
	if ses.tStmt != nil {
		ses.tStmt.SetSkipTxn(true)
	}
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, readSnapshot: snapshot})
	return runPublishedViewAuthorization(ctx, ses, bh, snapshot, source, use)
}

func runPublishedViewAuthorization(ctx context.Context, ses *Session, bh BackgroundExec, snapshot timestamp.Timestamp, source *publishedViewSource, use func(*publishedViewAuth, *publishedViewAuthEdge) error) (err error) {
	defer bh.Close()
	if snapshot.IsEmpty() {
		return publishedViewDenied(ctx)
	}
	err = bh.Exec(ctx, "begin;")
	defer func() { err = finishTxn(context.WithoutCancel(ctx), bh, err) }()
	if err != nil {
		return err
	}
	provider, ok := bh.(interface{ GetTxnOperator() TxnOperator })
	if !ok {
		return publishedViewDenied(ctx)
	}
	txn := provider.GetTxnOperator()
	if txn == nil || !txn.SnapshotTS().Equal(snapshot) || txn.Txn().Isolation != pbtxn.TxnIsolation_SI || !txn.TxnOptions().ReadOnly() {
		return publishedViewDenied(ctx)
	}
	auth := &publishedViewAuth{bh: bh, source: source, sourceRoles: make(map[int64][]int64)}
	defer func() { auth.bh = nil }()
	root, err := auth.checkRoot(ctx, ses)
	if err != nil {
		return err
	}
	if err := use(auth, root); err != nil {
		return err
	}
	if !source.dataTS.Equal(source.txn.SnapshotTS()) {
		return publishedViewDenied(ctx)
	}
	return ctx.Err()
}

func (a *publishedViewAuth) checkRoot(ctx context.Context, ses *Session) (*publishedViewAuthEdge, error) {
	source := a.source
	m := source.mapping
	if ses.GetTenantInfo().GetTenantID() != m.subscriber || source.root.kind != catalog.SystemViewRel || m.databaseKind != "" {
		return nil, publishedViewDenied(ctx)
	}
	ctx = defines.AttachAccountId(ctx, m.subscriber)
	current, err := readPublishedViewMapping(ctx, ses, a.bh, m.alias)
	if err != nil {
		return nil, err
	}
	currentTables := current.tables
	current.tables = m.tables
	if current != m {
		return nil, publishedViewDenied(ctx)
	}
	a.namedTables = publishedViewManifestMembers(m.tables)
	a.manifestChanged = currentTables != m.tables
	a.currentAll = currentTables == pubsub.TableAll
	a.currentMembers = a.namedTables
	if a.manifestChanged && !a.currentAll {
		a.currentMembers = publishedViewManifestMembers(currentTables)
	}
	if !a.publicOnBoth(source.root.name) {
		return nil, publishedViewDenied(ctx)
	}
	active := &btree.Set[int64]{}
	if err := loadActiveRolesForAuthorization(ctx, a.bh, ses, active); err != nil {
		return nil, err
	}
	roles, err := publishedViewRoleClosure(ctx, a.bh, active.Keys())
	if err != nil {
		return nil, err
	}
	a.subscriber, a.subscriberRoles = ses, roles
	if err := a.requireSubscriberView(ctx, source.root.name); err != nil {
		return nil, err
	}
	if !a.manifestChanged && defines.IsTempTableName(strings.ToLower(source.root.name)) {
		// With an unchanged manifest, preserve ordinary binding on D for
		// prefix-named views. They never enter the private binding draft.
		return nil, nil
	}
	root, err := a.matchObject(ctx, nil, source.root)
	if err != nil {
		return nil, err
	}
	a.pending = append(a.pending, root)
	return root, nil
}

func publishedViewManifestMembers(tables string) map[string]struct{} {
	members := make(map[string]struct{})
	for name := range strings.SplitSeq(tables, pubsub.Sep) {
		members[name] = struct{}{}
	}
	return members
}

func (a *publishedViewAuth) classifySource(name string) (named, stable bool) {
	_, current := a.currentMembers[name]
	named = a.named(name)
	return named, named == (a.currentAll || current)
}

func (a *publishedViewAuth) publicOnBoth(name string) bool {
	named, stable := a.classifySource(name)
	return named && stable
}

// Check only the relation bound by the ordinary resolver on D. Other
// subscriptions must supply their own mappings and membership on D and A.
func (a *publishedViewAuth) checkPublicDependency(ctx context.Context, relation plan2.PublishedViewBoundRelation) error {
	schema, name, meta, snapshot, ref, def := relation.Schema, relation.Name, relation.Meta, relation.Snapshot, relation.Ref, relation.Def
	if err := ctx.Err(); err != nil {
		return err
	}
	m := a.source.mapping
	if meta.GetQueryDefinition() != "" {
		// The QUERY resolver already matched this logical subscription on D
		// and A. Its plan keeps the subscriber's own SELECT requirement.
		if a.bh == nil || schema == m.alias || meta.SubName != schema || snapshot != nil || ref != nil || def != nil || relation.Local {
			return publishedViewDenied(ctx)
		}
		return nil
	}
	if relation.Local && schema != m.alias && meta == nil && ref != nil && ref.PubInfo == nil && ref.SubscriptionName == "" {
		// An independent local relation retains ordinary subscriber authorization.
		return nil
	}
	// The ordinary resolver and scan only switch transactions for hints older
	// than D. Equal or later hints still read D, but only accept a hint that
	// does not name another subscriber account.
	if snapshot != nil && (!plan2.IsSnapshotValid(snapshot) || snapshot.TS.Less(a.source.dataTS) ||
		snapshot.Tenant != nil && snapshot.Tenant.TenantID != m.subscriber) {
		return publishedViewDenied(ctx)
	}
	if a.bh == nil || ref == nil || ref.PubInfo == nil || ref.Snapshot != nil ||
		meta == nil || meta.SubName != schema || ref.SubscriptionName != schema ||
		ref.SchemaName != meta.DbName || ref.ObjName != name || ref.PubInfo.TenantId != meta.AccountId {
		return publishedViewDenied(ctx)
	}
	if schema == m.alias {
		if !m.matchesSubscription(meta) || !a.publicOnBoth(name) {
			return publishedViewDenied(ctx)
		}
	} else {
		var err error
		m, err = a.checkPublicSubscription(ctx, meta, name)
		if err != nil {
			return err
		}
	}
	object, err := publishedViewObjectFromDefinition(ctx, m, name, def, true)
	if err != nil {
		return err
	}
	if uint64(ref.Obj) != object.tableID {
		return publishedViewDenied(ctx)
	}
	// A prefix alone is not temporary identity. The bound definition rejects
	// session aliases and new temporary kinds; check legacy rows in the same A
	// lookup when the name could be a legacy physical name.
	_, err = matchPublishedViewCatalogObject(defines.AttachAccountId(ctx, m.publisher), a.bh, object, defines.IsTempTableName(strings.ToLower(name)))
	return err
}

// Check the independent mapping's identity and just this member on both
// snapshots. No publisher role is used; subscriber SELECT is still checked
// by ordinary plan authorization using this relation's subscription alias.
func (a *publishedViewAuth) checkPublicSubscription(ctx context.Context, meta *plan.SubscriptionMeta, name string) (publishedViewMapping, error) {
	if a.source.dataExec == nil || !pubsub.InSubMetaTables(meta, name) {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	data, err := readPublishedViewMapping(ctx, a.subscriber, a.source.dataExec, meta.SubName)
	if err != nil {
		return publishedViewMapping{}, err
	}
	if !data.matchesSubscription(meta) {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	current, err := readPublishedViewMapping(ctx, a.subscriber, a.bh, meta.SubName)
	if err != nil {
		return publishedViewMapping{}, err
	}
	currentMeta := plan.SubscriptionMeta{Tables: current.tables}
	current.tables = data.tables
	if current != data || !pubsub.InSubMetaTables(&currentMeta, name) {
		return publishedViewMapping{}, publishedViewDenied(ctx)
	}
	return data, nil
}

func (m publishedViewMapping) matchesSubscription(meta *plan.SubscriptionMeta) bool {
	return meta != nil && meta.SubName == m.alias && meta.Name == m.publication &&
		uint32(meta.AccountId) == m.publisher && meta.DbName == m.database && meta.Tables == m.tables
}

func (a *publishedViewAuth) requireSubscriberView(ctx context.Context, name string) error {
	m := a.source.mapping
	ctx = defines.AttachAccountId(ctx, m.subscriber)
	for _, role := range a.subscriberRoles {
		allowed, err := verifyViewPrivilegeForRole(ctx, a.bh, a.subscriber, nil, role, PrivilegeTypeSelect, m.alias, name, false)
		if err != nil || allowed {
			return err
		}
	}
	return publishedViewDenied(ctx)
}

// checkDependency checks a bound occurrence without reopening D. The caller
// must also keep the ordinary privilege requirements for named occurrences.
func (a *publishedViewAuth) checkDependency(ctx context.Context, parent *publishedViewAuthEdge, object publishedViewObject) (*publishedViewAuthEdge, bool, error) {
	if parent == nil {
		return nil, false, publishedViewDenied(ctx)
	}
	checked, err := a.checkObject(ctx, parent, object)
	if err != nil {
		return nil, false, err
	}
	return checked, a.named(object.name), nil
}

func (a *publishedViewAuth) checkObject(ctx context.Context, parent *publishedViewAuthEdge, object publishedViewObject) (*publishedViewAuthEdge, error) {
	edge, err := a.matchObject(ctx, parent, object)
	if err != nil {
		return nil, err
	}
	if a.private {
		if err := a.authorizeSourceEdge(ctx, edge); err != nil {
			return nil, err
		}
	} else {
		a.pending = append(a.pending, edge)
	}
	return edge, nil
}

func (a *publishedViewAuth) matchObject(ctx context.Context, parent *publishedViewAuthEdge, object publishedViewObject) (*publishedViewAuthEdge, error) {
	m := a.source.mapping
	if a.bh == nil || object.account != m.publisher || object.database != m.database || object.dbID != m.dbID ||
		object.tableID == 0 || object.logicalID == 0 || !publishedViewRelationName(object.name) ||
		(object.kind != catalog.SystemViewRel && object.kind != catalog.SystemOrdinaryRel) {
		return nil, publishedViewDenied(ctx)
	}
	ctx = defines.AttachAccountId(ctx, m.publisher)
	if parent != nil && (parent.auth != a || parent.object.kind != catalog.SystemViewRel) {
		return nil, publishedViewDenied(ctx)
	}
	owner, err := matchPublishedViewCatalogObject(ctx, a.bh, object, defines.IsTempTableName(strings.ToLower(object.name)))
	if err != nil {
		return nil, err
	}
	return &publishedViewAuthEdge{auth: a, object: object, parent: parent, owner: owner}, nil
}

func (a *publishedViewAuth) authorizeSourceEdge(ctx context.Context, edge *publishedViewAuthEdge) error {
	object, parent := edge.object, edge.parent
	ctx = defines.AttachAccountId(ctx, object.account)
	if parent != nil {
		edge.role = parent.role
		ok, err := a.checkSourceSelect(ctx, parent.role, object)
		if err != nil {
			return err
		}
		if !ok {
			return publishedViewDenied(ctx)
		}
	}
	if object.kind == catalog.SystemViewRel {
		if parent != nil && a.named(object.name) {
			if err := a.requireSubscriberView(ctx, object.name); err != nil {
				return err
			}
		}
		var view plan2.ViewData
		if err := json.Unmarshal([]byte(object.definition), &view); err != nil || view.Stmt == "" {
			return publishedViewDenied(ctx)
		}
		switch strings.ToUpper(view.SecurityType) {
		case "", viewSecurityDefiner:
			edge.role = edge.owner
			return a.checkSourceRole(ctx, edge.owner)
		case viewSecurityInvoker:
			if parent == nil {
				return publishedViewDenied(ctx)
			}
		default:
			return publishedViewDenied(ctx)
		}
	}
	return nil
}

func matchPublishedViewCatalogObject(ctx context.Context, bh BackgroundExec, object publishedViewObject, checkLegacyTemporary bool) (int64, error) {
	columns := "rel_id, rel_logical_id, rel_version, relkind, relname, coalesce(viewdef, ''), coalesce(relpersistence, ''), owner"
	if checkLegacyTemporary {
		// Select rather than filter, so a temporary row cannot mask duplicates.
		columns += ", " + catalog.NonTemporaryTableSQLPredicate("")
	}
	row, err := publishedViewSingleRow(ctx, bh, fmt.Sprintf("select %s from mo_catalog.mo_tables where account_id = %d and reldatabase_id = %d and reldatabase = %s and relname = %s",
		columns, object.account, object.dbID, sqlquote.String(object.database), sqlquote.String(object.name)))
	if err != nil {
		return 0, err
	}
	for i, expected := range [...]uint64{object.tableID, object.logicalID, uint64(object.version)} {
		actual, err := row.GetUint64(ctx, 0, uint64(i))
		if err != nil {
			return 0, err
		}
		if actual != expected {
			return 0, publishedViewDenied(ctx)
		}
	}
	for i, expected := range [...]string{object.kind, object.name, object.definition} {
		actual, err := row.GetString(ctx, 0, uint64(i+3))
		if err != nil {
			return 0, err
		}
		if actual != expected {
			return 0, publishedViewDenied(ctx)
		}
	}
	persistence, err := row.GetString(ctx, 0, 6)
	if err != nil {
		return 0, err
	}
	// GenCreateTableTuple writes the empty string for ordinary durable rows.
	// Kind and temporary identity are checked independently; the empty
	// persistence field is not proof by itself.
	if persistence != "" && persistence != catalog.SystemPersistRel {
		return 0, publishedViewDenied(ctx)
	}
	if checkLegacyTemporary {
		nonTemporary, err := row.GetUint64(ctx, 0, 8)
		if err != nil {
			return 0, err
		}
		if nonTemporary != 1 {
			return 0, publishedViewDenied(ctx)
		}
	}
	if object.kind != catalog.SystemViewRel {
		return 0, nil
	}
	owner, err := row.GetInt64(ctx, 0, 7)
	if err != nil {
		return 0, err
	}
	if owner < 0 || owner > math.MaxUint32 {
		return 0, publishedViewDenied(ctx)
	}
	return owner, nil
}

func publishedViewRoleClosure(ctx context.Context, bh BackgroundExec, roots []int64) ([]int64, error) {
	visited := make(map[int64]bool, len(roots))
	roles := make([]int64, 0, len(roots))
	add := func(role int64) {
		if !visited[role] {
			visited[role] = true
			roles = append(roles, role)
		}
	}
	for _, root := range roots {
		add(root)
	}
	for i := 0; i < len(roles); i++ {
		rows, err := publishedViewQuery(ctx, bh, getSqlForInheritedRoleIDsForRuleCache(roles[i]))
		if err != nil {
			return nil, err
		}
		for _, rows := range rows {
			for j := uint64(0); j < rows.GetRowCount(); j++ {
				role, err := rows.GetInt64(ctx, j, 0)
				if err != nil {
					return nil, err
				}
				if role < 0 || role > math.MaxUint32 {
					return nil, publishedViewDenied(ctx)
				}
				add(role)
			}
		}
	}
	return roles, nil
}

func (a *publishedViewAuth) checkSourceRole(ctx context.Context, owner int64) error {
	if _, ok := a.sourceRoles[owner]; ok {
		return nil
	}
	roles, err := publishedViewRoleClosure(ctx, a.bh, []int64{owner})
	if err != nil {
		return err
	}
	for _, role := range roles {
		exists, err := viewRoleExists(ctx, a.bh, a.source.mapping.publisher, role)
		if err != nil {
			return err
		}
		if !exists {
			return publishedViewDenied(ctx)
		}
	}
	rules, err := publishedViewQuery(ctx, a.bh, getSqlForRoleRulesOfRoleIDs(roles))
	if err != nil {
		return err
	}
	for _, rows := range rules {
		if rows.GetRowCount() != 0 {
			return publishedViewDenied(ctx)
		}
	}
	a.sourceRoles[owner] = roles
	return nil
}

func (a *publishedViewAuth) checkSourceSelect(ctx context.Context, parentRole int64, object publishedViewObject) (bool, error) {
	typ := objectTypeTable
	if object.kind == catalog.SystemViewRel {
		typ = objectTypeView
	}
	for _, role := range a.sourceRoles[parentRole] {
		// Implicit VIEW access belongs only to the active publisher role.
		if typ == objectTypeView && role == parentRole && isViewAdmin(object.account, role) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			return true, nil
		}
		// Same coverage as getSqlForPrivilege, but against the already matched
		// catalog IDs. Never look up another table by name to resolve a grant.
		rows, err := publishedViewQuery(ctx, a.bh, fmt.Sprintf(`select privilege_id from mo_catalog.mo_role_privs where obj_type = '%s' and role_id = %d and privilege_id in (%d,%d,%d) and ((obj_id = %d and privilege_level in ('%s','%s')) or (obj_id = %d and privilege_level in ('%s','%s')) or (obj_id = 0 and privilege_level = '%s'))`,
			typ, role, PrivilegeTypeSelect, PrivilegeTypeTableAll, PrivilegeTypeTableOwnership,
			object.logicalID, privilegeLevelDatabaseTable, privilegeLevelTable, object.dbID, privilegeLevelDatabaseStar, privilegeLevelStar, privilegeLevelStarStar))
		if err != nil {
			return false, err
		}
		if execResultArrayHasData(rows) {
			return true, nil
		}
	}
	return false, nil
}

// resolveDependency is called only after the caller's stored-definition AST,
// lexical and recursion checks. It opens one fixed-source relation on D and
// checks its identity and grants on A before handing any definition to binding.
func (a *publishedViewAuth) checkSourceParent(ctx context.Context, parent *publishedViewAuthEdge, name string) error {
	s := a.source
	if a.bh == nil || parent == nil || parent.auth != a || parent.object.kind != catalog.SystemViewRel ||
		!publishedViewRelationName(name) || !s.dataTS.Equal(s.txn.SnapshotTS()) {
		return publishedViewDenied(ctx)
	}
	return ctx.Err()
}

// Stage a D candidate without inspecting its A row or its grants unless the
// root already committed to the private path. Pending edges are in parent order.
func (a *publishedViewAuth) stagePublicSource(ctx context.Context, parent *publishedViewAuthEdge, name string, ref *plan.ObjectRef, def *plan.TableDef) (*publishedViewAuthEdge, error) {
	if err := a.checkSourceParent(ctx, parent, name); err != nil {
		return nil, err
	}
	m := a.source.mapping
	object, err := publishedViewObjectFromDefinition(ctx, m, name, def, true)
	if err != nil {
		return nil, err
	}
	if !a.publicOnBoth(name) || ref == nil || ref.PubInfo == nil || ref.Snapshot != nil ||
		uint32(ref.PubInfo.TenantId) != m.publisher || ref.SubscriptionName != m.alias ||
		ref.SchemaName != m.database || ref.ObjName != name || uint64(ref.Obj) != object.tableID {
		return nil, publishedViewDenied(ctx)
	}
	if defines.IsTempTableName(strings.ToLower(name)) || object.kind == catalog.SystemExternalRel || object.kind == catalog.SystemSequenceRel {
		return nil, plan2.ErrPublishedViewPublicOnly
	}
	if a.private {
		return a.checkObject(ctx, parent, object)
	}
	edge := &publishedViewAuthEdge{auth: a, object: object, parent: parent}
	a.pending = append(a.pending, edge)
	return edge, nil
}

func (a *publishedViewAuth) resolveDependency(ctx context.Context, parent *publishedViewAuthEdge, name string) (*plan.ObjectRef, *plan.TableDef, *publishedViewAuthEdge, bool, error) {
	if err := a.checkSourceParent(ctx, parent, name); err != nil {
		return nil, nil, nil, false, err
	}
	s := a.source
	named := a.named(name)
	if a.manifestChanged {
		if _, stable := a.classifySource(name); named || !stable {
			return nil, nil, nil, false, publishedViewDenied(ctx)
		}
	}
	tempLikeName := defines.IsTempTableName(strings.ToLower(name))
	if tempLikeName && (!named || a.private) {
		return nil, nil, nil, false, publishedViewDenied(ctx)
	}
	if !a.private && !named {
		// Establish the source roles of all earlier named occurrences before
		// opening the first private relation. Each edge follows its parent.
		for _, edge := range a.pending {
			if a.manifestChanged && edge.parent != nil {
				matched, err := a.matchObject(ctx, edge.parent, edge.object)
				if err != nil {
					return nil, nil, nil, false, err
				}
				edge.owner = matched.owner
			}
			if err := a.authorizeSourceEdge(ctx, edge); err != nil {
				return nil, nil, nil, false, err
			}
		}
		if a.explain {
			return nil, nil, nil, false, moerr.NewNotSupported(ctx, "EXPLAIN for a published view with private dependencies")
		}
		a.pending = nil
		a.private = true
	}
	pubCtx := defines.AttachAccountId(ctx, s.mapping.publisher)
	rel, err := s.db.Relation(pubCtx, name, nil)
	if err != nil {
		return nil, nil, nil, false, err
	}
	if rel == nil {
		return nil, nil, nil, false, moerr.NewNoSuchTable(ctx, s.mapping.database, name)
	}
	def := rel.GetTableDef(pubCtx)
	object, err := publishedViewDefinition(ctx, s.mapping, name, def)
	if err != nil {
		return nil, nil, nil, false, err
	}
	if rel.GetDBID(pubCtx) != object.dbID || rel.GetTableID(pubCtx) != object.tableID {
		return nil, nil, nil, false, publishedViewDenied(ctx)
	}
	if tempLikeName || object.kind == catalog.SystemExternalRel {
		// These relations are never private inputs. Only a named, durable
		// object matched on A can be handed back to the legacy public path.
		if !named || a.private {
			return nil, nil, nil, false, publishedViewDenied(ctx)
		}
		if _, err := matchPublishedViewCatalogObject(pubCtx, a.bh, object, false); err != nil {
			return nil, nil, nil, false, err
		}
		return nil, nil, nil, true, plan2.ErrPublishedViewPublicOnly
	}
	checked, named, err := a.checkDependency(ctx, parent, object)
	if err != nil {
		return nil, nil, nil, false, err
	}
	ref := &plan.ObjectRef{SchemaName: object.database, ObjName: object.name, Obj: int64(object.tableID), SubscriptionName: s.mapping.alias, PubInfo: &plan.PubInfo{TenantId: int32(object.account)}}
	owned := plan2.CloneTableDefForPlan(def, true)
	if err := plan2.MigrateLegacyCatalogTableDef(ctx, owned); err != nil {
		return nil, nil, nil, false, err
	}
	return ref, owned, checked, named, nil
}
