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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"
)

const (
	pvSubscriber = uint32(10)
	pvPublisher  = uint32(20)
	pvRoot       = `{"Stmt":"create view v as select * from n","DefaultDatabase":"src"}`
	pvInvoker    = `{"Stmt":"create view n as select * from t","DefaultDatabase":"src","security_type":"INVOKER"}`
	pvDefiner    = `{"Stmt":"create view n as select * from t","DefaultDatabase":"src","security_type":"DEFINER"}`
)

type pvTestTxn struct {
	TxnOperator
	ts       timestamp.Timestamp
	readOnly bool
}

func (p *pvTestTxn) SnapshotTS() timestamp.Timestamp { return p.ts }
func (p *pvTestTxn) IsSnapOp() bool                  { return false }
func (*pvTestTxn) SetFootPrints(int, bool)           {}
func (*pvTestTxn) NextSequence() uint64              { return 0 }
func (p *pvTestTxn) Txn() pbtxn.TxnMeta              { return pbtxn.TxnMeta{Isolation: pbtxn.TxnIsolation_SI} }
func (p *pvTestTxn) TxnOptions() pbtxn.TxnOptions {
	if p.readOnly {
		return (pbtxn.TxnOptions{}).WithReadOnly()
	}
	return pbtxn.TxnOptions{}
}

type pvTestDB struct {
	engine.Database
	open func(context.Context, string) (engine.Relation, error)
}

func (*pvTestDB) GetDatabaseId(context.Context) string { return "45" }
func (*pvTestDB) IsSubscription(context.Context) bool  { return false }
func (d *pvTestDB) Relation(ctx context.Context, name string, _ any) (engine.Relation, error) {
	return d.open(ctx, name)
}

type pvTestEngine struct {
	engine.Engine
	open func(context.Context, string, TxnOperator) (engine.Database, error)
}

func (e *pvTestEngine) Database(ctx context.Context, name string, txn TxnOperator) (engine.Database, error) {
	return e.open(ctx, name, txn)
}

type pvTestRel struct {
	engine.Relation
	def   *plan.TableDef
	reads int
}

func (r *pvTestRel) GetDBID(context.Context) uint64             { return r.def.DbId }
func (r *pvTestRel) GetTableID(context.Context) uint64          { return r.def.TblId }
func (r *pvTestRel) GetTableDef(context.Context) *plan.TableDef { r.reads++; return r.def }

type pvAuthExec struct {
	BackgroundExec
	txn    *pvTestTxn
	result []any
	query  func(uint32, string) (*MysqlResultSet, error)
	calls  []string
	closed bool
}

func (b *pvAuthExec) GetTxnOperator() TxnOperator { return b.txn }
func (b *pvAuthExec) ClearExecResultSet()         { b.result = nil }
func (b *pvAuthExec) GetExecResultSet() []any     { return b.result }
func (b *pvAuthExec) Close()                      { b.closed = true }
func (b *pvAuthExec) Exec(ctx context.Context, sql string) error {
	b.calls = append(b.calls, sql)
	switch sql {
	case "begin;", "commit;", "rollback;":
		return nil
	}
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	rs, err := b.query(account, sql)
	if rs != nil {
		b.result = []any{rs}
	}
	return err
}

func pvRow(data ...any) *MysqlResultSet {
	row := &MysqlResultSet{Columns: make([]Column, len(data))}
	row.AddRow(data)
	return row
}

func pvDefinition(name, definition string, physical, logical uint64) *plan.TableDef {
	d := &plan.TableDef{Name: name, DbName: "src", DbId: 45, TblId: physical, LogicalId: logical, TableType: catalog.SystemOrdinaryRel}
	if definition != "" {
		d.TableType = catalog.SystemViewRel
		d.ViewSql = &plan.ViewDef{View: definition}
	}
	return d
}

type pvAuthCatalog struct {
	t                                           *testing.T
	tenant                                      *TenantInfo
	tables, databaseKind, alias, publication    string
	root, nested, leaf, sibling                 *plan.TableDef
	aliasID, dbID, publicationDBID              uint64
	allowEntry, allowSource, missingOwner, rule bool
	noLeaf, duplicateLeaf, legacyTemporaryLeaf  bool
	pubStatus, allowedSubscribers               string
	wantedTableRole                             int64
	subscriberViewChecks                        int
	sourceViewChecks                            int
}

func pvNewAuthCatalog(t *testing.T) *pvAuthCatalog {
	return &pvAuthCatalog{t: t, tenant: &TenantInfo{Tenant: "subscriber", User: "reader", TenantID: pvSubscriber, UserID: 101, DefaultRoleID: 7}, tables: "v", alias: "sub", publication: "p", root: pvDefinition("v", pvRoot, 71, 171), nested: pvDefinition("n", pvInvoker, 72, 172), leaf: pvDefinition("t", "", 73, 173), aliasID: 44, dbID: 45, publicationDBID: 45, allowEntry: true, allowSource: true, pubStatus: "open", allowedSubscribers: "subscriber", wantedTableRole: 8}
}

func (c *pvAuthCatalog) query(account uint32, sql string) (*MysqlResultSet, error) {
	t := c.t
	switch {
	case strings.Contains(sql, "mo_catalog.mo_columns"):
		require.Equal(t, uint32(0), account)
		return pvRow(int64(1)), nil
	case strings.HasPrefix(sql, getSubsSql):
		require.Equal(t, uint32(0), account)
		require.Contains(t, sql, "sub_account_id = 10 and sub_name = '"+c.alias+"'")
		return pvRow(int64(10), "subscriber", c.alias, "", int64(20), "publisher", c.publication, c.root.DbName, "v", "", "", int64(0)), nil
	case strings.Contains(sql, "mo_catalog.mo_account"):
		require.Equal(t, uint32(0), account)
		require.Contains(t, sql, "account_name = 'publisher'")
		return pvRow(int64(20), c.pubStatus), nil
	case strings.Contains(sql, "mo_catalog.mo_pubs"):
		require.Equal(t, uint32(0), account)
		require.Contains(t, sql, "account_id = 20 and pub_name = '"+c.publication+"'")
		return pvRow(int64(20), "publisher", c.publication, c.root.DbName, c.publicationDBID, c.tables, c.allowedSubscribers, "", nil, uint64(1), uint64(1), ""), nil
	case strings.HasPrefix(sql, "select dat_id"):
		if account == pvSubscriber {
			require.Contains(t, sql, "account_id = 10 and datname = '"+c.alias+"'")
			return pvRow(c.aliasID, c.alias, catalog.SystemDBTypeSubscription), nil
		}
		require.Equal(t, pvPublisher, account)
		require.Contains(t, sql, "account_id = 20 and datname = '"+c.root.DbName+"'")
		return pvRow(c.dbID, c.root.DbName, c.databaseKind), nil
	case sql == getSqlForActiveRolesForAuthorization(c.tenant, false):
		require.Equal(t, pvSubscriber, account)
		return pvRow(int64(7)), nil
	case strings.Contains(sql, "mo_catalog.mo_role_grant"):
		if account == pvPublisher && sql == getSqlForInheritedRoleIDsForRuleCache(8) {
			// Identical role number to the subscriber, in a different account.
			return pvRow(int64(7), false), nil
		}
		if account == pvSubscriber {
			require.Equal(t, getSqlForInheritedRoleIDsForRuleCache(7), sql)
		}
		return nil, nil
	case strings.HasPrefix(sql, "select rel_id"):
		require.Equal(t, pvPublisher, account)
		require.Contains(t, sql, "account_id = 20 and reldatabase_id = 45 and reldatabase = 'src'")
		for i, d := range []*plan.TableDef{c.root, c.nested, c.leaf, c.sibling} {
			if d == nil || !strings.HasSuffix(sql, "relname = '"+d.Name+"'") {
				continue
			}
			if i == 2 && c.noLeaf {
				return nil, nil
			}
			data := []any{d.TblId, d.LogicalId, uint64(d.Version), d.TableType, d.Name, d.GetViewSql().GetView(), "", int64(8 + i)}
			if strings.Contains(sql, catalog.NonTemporaryTableSQLPredicate("")) {
				data = append(data, i != 2 || !c.legacyTemporaryLeaf)
			}
			rs := pvRow(data...)
			if i == 2 && c.duplicateLeaf {
				rs.AddRow(data)
			}
			return rs, nil
		}
	case strings.Contains(sql, "mo_catalog.mo_role_rules") || strings.Contains(sql, "mo_catalog.mo_role_rule"):
		require.Equal(t, pvPublisher, account)
		if c.rule {
			require.Contains(t, sql, "(8,7)")
			return pvRow(int64(7), "mandatory", "rule"), nil
		}
		return nil, nil
	case strings.HasPrefix(sql, "select role_id from mo_catalog.mo_role where"):
		require.Equal(t, pvPublisher, account)
		if c.missingOwner {
			return nil, nil
		}
		return pvRow(int64(1)), nil
	case strings.Contains(sql, "mo_catalog.mo_role_privs"):
		if account == pvSubscriber {
			require.Contains(t, sql, `rp.obj_type = "view"`)
			require.Contains(t, sql, "rp.role_id = 7")
			if c.allowEntry && strings.Contains(sql, "d.datname = 'sub'") && !strings.Contains(sql, "t.relname") {
				c.subscriberViewChecks++
				return pvRow(int64(1), false), nil
			}
			return nil, nil
		}
		require.Equal(t, pvPublisher, account)
		if strings.Contains(sql, "obj_type = 'view'") {
			c.sourceViewChecks++
			require.Contains(t, sql, "obj_id = 172")
			require.Contains(t, sql, "role_id = 8")
			return pvRow(int64(1)), nil
		}
		require.Contains(t, sql, "obj_type = 'table'")
		require.Contains(t, sql, "obj_id = 173")
		if c.allowSource && strings.Contains(sql, fmt.Sprintf("role_id = %d ", c.wantedTableRole)) {
			return pvRow(int64(1)), nil
		}
		return nil, nil
	}
	return nil, fmt.Errorf("unexpected catalog query [%d]: %s", account, sql)
}

func TestPublishedViewSourceStatementSnapshot(t *testing.T) {
	c := pvNewAuthCatalog(t)
	d := &pvTestTxn{ts: timestamp.Timestamp{PhysicalTime: 100}}
	a := timestamp.Timestamp{PhysicalTime: 200, LogicalTime: 3}
	ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
	service := t.Name()
	InitServerLevelVars(service)
	t.Cleanup(func() { serverVarsMap.Delete(service) })
	reader := &authorizationSnapshotReader{}
	setPu(service, &config.ParameterUnit{TxnClient: reader})
	ses := &Session{feSessionImpl: feSessionImpl{service: service, tenant: c.tenant, txnHandler: &TxnHandler{txnOp: d}}}
	statement := &ExecCtx{ses: ses, reqCtx: ctx}
	ses.txnCompileCtx = &TxnCompilerContext{execCtx: statement}
	// An ordinary or historic Resolve result cannot become an entry credential.
	_, err := (&TxnCompilerContext{}).capturePublishedViewSource(ctx, "sub", "v", nil, nil)
	require.Error(t, err)
	m, err := readPublishedViewMapping(ctx, ses, &pvAuthExec{query: c.query}, "sub")
	require.NoError(t, err)
	root, err := publishedViewDefinition(ctx, m, "v", c.root)
	require.NoError(t, err)
	source := &publishedViewSource{mapping: m, root: root, statement: statement, txn: d, dataTS: d.ts}

	b := &pvAuthExec{txn: &pvTestTxn{ts: a, readOnly: true}, query: c.query}
	opened := 0
	stub := gostub.Stub(&NewBackgroundExec, func(_ context.Context, upstream FeSession, opts ...*BackgroundExecOption) BackgroundExec {
		opened++
		require.Same(t, ses, upstream)
		require.Len(t, opts, 1)
		require.True(t, opts[0].forcePessimisticRC)
		require.Equal(t, a, opts[0].readSnapshot)
		return b
	})
	t.Cleanup(stub.Reset)
	calls := 0
	use := func(*publishedViewAuth, *publishedViewAuthEdge) error { calls++; return nil }
	require.Error(t, withPublishedViewAuthorization(ctx, ses, source, use))
	require.Zero(t, opened, "empty A must not open a read transaction")
	reader.snapshot = a
	require.NoError(t, withPublishedViewAuthorization(ctx, ses, source, use))
	require.Equal(t, 1, calls)
	require.Equal(t, a, statement.authorizationSnapshot)
	require.True(t, statement.authorizationSnapshotPinned)
	require.True(t, b.closed)
	ses.txnCompileCtx.execCtx = &ExecCtx{ses: ses, reqCtx: ctx}
	require.Error(t, withPublishedViewAuthorization(ctx, ses, source, use))
	require.Equal(t, 1, opened, "a second statement cannot reuse the captured source")
}

func TestPublishedViewBindingRequiresStatement(t *testing.T) {
	var tcc TxnCompilerContext
	require.Nil(t, tcc.PublishedViewExplainBinding(&tree.Select{}))
	bound, _, err := tcc.buildPublishedViewSelect(nil, false)
	require.ErrorContains(t, err, "do not have privilege")
	require.Nil(t, bound)
}

type pvBindingCompiler struct {
	plan2.CompilerContext
	meta, otherMeta  *plan.SubscriptionMeta
	ref              *plan.ObjectRef
	def              *plan.TableDef
	lookups          []string
	leaf             *plan.TableDef
	nested           *plan.TableDef
	sibling          *plan.TableDef
	local, localView *plan.TableDef
	otherLocal       *plan.TableDef
	missingIdentity  bool
	explainBinding   plan2.PublishedViewBindingEntry
}

func (p *pvBindingCompiler) PublishedViewExplainBinding(*tree.Select) plan2.PublishedViewBindingEntry {
	return p.explainBinding
}

func (p *pvBindingCompiler) ResolvePublishedViewRelation(db, name string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, bool, error) {
	ref, def, err := p.Resolve(db, name, snapshot)
	local := def != nil && (def == p.localView || def == p.otherLocal || def == p.local && !p.missingIdentity)
	return ref, def, local, err
}

func (p *pvBindingCompiler) DatabaseExists(db string, _ *plan.Snapshot) bool {
	return db == "sub" || p.otherMeta != nil && db == p.otherMeta.SubName || p.local != nil && db == p.local.DbName || p.localView != nil && db == p.localView.DbName || p.otherLocal != nil && db == p.otherLocal.DbName
}
func (p *pvBindingCompiler) GetSubscriptionMeta(db string, _ *plan.Snapshot) (*plan.SubscriptionMeta, error) {
	if db == "sub" {
		return p.meta, nil
	}
	if p.otherMeta != nil && db == p.otherMeta.SubName {
		return p.otherMeta, nil
	}
	return nil, nil
}
func (p *pvBindingCompiler) Resolve(db, name string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	p.lookups = append(p.lookups, db+"."+name)
	if db == "sub" && name == p.def.Name {
		return p.ref, p.def, nil
	}
	meta, _ := p.GetSubscriptionMeta(db, nil)
	if meta != nil && pubsub.InSubMetaTables(meta, name) {
		for _, def := range []*plan.TableDef{p.leaf, p.nested, p.sibling} {
			if def != nil && name == def.Name {
				if p.missingIdentity {
					return &plan.ObjectRef{SchemaName: "src", ObjName: name, Obj: int64(def.TblId)}, def, nil
				}
				return &plan.ObjectRef{SchemaName: "src", SubscriptionName: db, ObjName: name, Obj: int64(def.TblId), PubInfo: p.ref.PubInfo}, def, nil
			}
		}
	}
	if p.localView != nil && db == p.localView.DbName && name == p.localView.Name {
		return &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(p.localView.TblId)}, p.localView, nil
	}
	for _, def := range []*plan.TableDef{p.local, p.otherLocal} {
		if def != nil && db == def.DbName && name == def.Name {
			return &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(def.TblId)}, def, nil
		}
	}
	return nil, nil, nil
}

func TestPublishedViewBindingAuthorizationAdapter(t *testing.T) {
	for _, tc := range []struct {
		name, explainSQL string
		tables           string
		denyEntry        bool
		missingOwner     bool
		wantError        uint16
		opens            []string
	}{
		{name: "authorized select", opens: []string{"n", "t"}},
		{name: "select entry role denied", denyEntry: true, wantError: moerr.ErrInternal},
		{name: "explain", explainSQL: "explain select k from sub.v", wantError: moerr.ErrNotSupported},
		{name: "analyze", explainSQL: "explain analyze select k from sub.v", wantError: moerr.ErrNotSupported},
		{name: "physical", explainSQL: "explain phyplan select k from sub.v", wantError: moerr.ErrNotSupported},
		{name: "physical analyze with local shadow", explainSQL: "explain phyplan analyze select k from sub.v", wantError: moerr.ErrNotSupported},
		{name: "prepared", explainSQL: "prepare pv_expl from 'explain select k from sub.v'", wantError: moerr.ErrNotSupported},
		{name: "explain entry role denied", explainSQL: "explain select k from sub.v", denyEntry: true, wantError: moerr.ErrInternal},
		{name: "explain source role denied before private open", explainSQL: "explain select k from sub.v", tables: "v,n", missingOwner: true, wantError: moerr.ErrInternal, opens: []string{"n"}},
		{name: "explain after named source view", explainSQL: "explain select k from sub.v", tables: "v,n", wantError: moerr.ErrNotSupported, opens: []string{"n"}},
		{name: "public dependencies", explainSQL: "explain select k from sub.v", tables: "v,n,t", opens: []string{"n", "t"}},
		{name: "wildcard publication", explainSQL: "explain select k from sub.v", tables: pubsub.TableAll},
		{name: "ordinary missing table", explainSQL: "explain select k from src.missing", wantError: moerr.ErrNoSuchTable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := pvNewAuthCatalog(t)
			c.allowEntry = !tc.denyEntry
			c.missingOwner = tc.missingOwner
			if tc.tables != "" {
				c.tables = tc.tables
			}
			shadow := tc.name == "physical analyze with local shadow"
			if shadow {
				c.root.ViewSql.View = `{"Stmt":"create view v as select k from src.n","DefaultDatabase":"src"}`
			}
			for _, def := range []*plan.TableDef{c.root, c.nested, c.leaf} {
				def.Cols = []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(types.T_int64)}}}
			}
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			ses := &Session{}
			ses.SetTenantInfo(c.tenant)
			d := &pvTestTxn{ts: timestamp.Timestamp{PhysicalTime: 100}}
			a := timestamp.Timestamp{PhysicalTime: 200}
			ab := &pvAuthExec{txn: &pvTestTxn{ts: a, readOnly: true}, query: c.query}
			var opens []string
			db := &pvTestDB{open: func(ctx context.Context, name string) (engine.Relation, error) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, pvPublisher, account)
				opens = append(opens, name)
				switch name {
				case "n":
					return &pvTestRel{def: c.nested}, nil
				case "t":
					return &pvTestRel{def: c.leaf}, nil
				default:
					return nil, fmt.Errorf("unexpected dependency %q", name)
				}
			}}
			storage := &pvTestEngine{open: func(ctx context.Context, name string, txn TxnOperator) (engine.Database, error) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, pvPublisher, account)
				require.Equal(t, "src", name)
				require.Same(t, d, txn)
				return db, nil
			}}
			comp := &pvBindingCompiler{
				CompilerContext: plan2.NewMockOptimizer(false).CurrentContext(),
				meta:            &plan.SubscriptionMeta{SubName: "sub", Name: "p", AccountId: int32(pvPublisher), DbName: "src", Tables: c.tables},
				ref:             &plan.ObjectRef{SchemaName: "src", SubscriptionName: "sub", ObjName: "v", Obj: 71, PubInfo: &plan.PubInfo{TenantId: int32(pvPublisher)}},
				def:             c.root,
				leaf:            c.leaf,
				nested:          c.nested,
			}
			if shadow || tc.wantError == moerr.ErrNoSuchTable {
				comp.local = pvDefinition("n", "", 74, 174)
				comp.local.DbId = 54
				comp.local.Cols = c.nested.Cols
			}
			query := tc.explainSQL
			if query == "" {
				query = "select k from sub.v"
			}
			stmt, err := mysql.ParseOne(ctx, query, 1)
			require.NoError(t, err)
			defer stmt.Free()
			rootLookups := []string{"sub.v"}
			if _, prepared := stmt.(*tree.PrepareString); prepared {
				// PREPARE reads the visible columns to seed numeric type
				// inference before resolving the view during binding.
				rootLookups = append(rootLookups, "sub.v")
			}
			entry := func(alias, name string, meta *plan.SubscriptionMeta, ref *plan.ObjectRef, def *plan.TableDef, bind func(plan2.PublishedViewBindingMapping, plan2.PublishedViewBindingAccess) error) error {
				if meta.Tables == pubsub.TableAll {
					return nil
				}
				require.Equal(t, rootLookups, comp.lookups)
				source, err := capturePublishedViewOnDataSnapshot(ctx, ses, nil, d, storage, &pvAuthExec{txn: d, query: c.query}, alias, name, ref, def)
				if err != nil {
					return err
				}
				_, err = bindPublishedViewOnAuthorization(ctx, func(use func(*publishedViewAuth, *publishedViewAuthEdge) error) error {
					return runPublishedViewAuthorization(ctx, ses, ab, a, source, func(auth *publishedViewAuth, root *publishedViewAuthEdge) error {
						auth.explain = tc.explainSQL != ""
						return use(auth, root)
					})
				}, bind)
				return err
			}
			var bound *plan2.PublishedViewBindingPlan
			var p *plan.Plan
			if tc.explainSQL == "" {
				bound, err = plan2.BuildPublishedViewSelect(comp, stmt.(*tree.Select), false, entry)
			} else {
				comp.explainBinding = entry
				p, err = plan2.BuildPlan(comp, stmt, false)
			}

			require.Equal(t, tc.opens, opens)
			if tc.wantError == moerr.ErrNoSuchTable {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "unexpected error: %v", err)
				require.Nil(t, p)
				require.Empty(t, ab.calls)
				return
			}
			require.Equal(t, c.tables != pubsub.TableAll, ab.closed)
			if tc.wantError != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.wantError), "unexpected error: %v", err)
				require.Nil(t, bound)
				require.Nil(t, p)
				require.Equal(t, rootLookups, comp.lookups)
				require.Equal(t, "rollback;", ab.calls[len(ab.calls)-1])
				if tc.wantError == moerr.ErrNotSupported {
					require.EqualError(t, err, "not supported: EXPLAIN for a published view with private dependencies")
				} else {
					require.ErrorContains(t, err, "do not have privilege")
				}
				if tc.name == "explain after named source view" {
					require.Equal(t, 1, c.sourceViewChecks)
				}
				return
			}
			require.NoError(t, err)
			if tc.explainSQL != "" {
				require.Equal(t, []string{"k"}, p.GetQuery().Headings)
				return
			}
			require.Equal(t, rootLookups, comp.lookups)
			require.Equal(t, []string{"k"}, bound.Plan.GetQuery().Headings)
			require.Len(t, bound.Requirements, 3)
			leaf := bound.Requirements[2]
			require.Equal(t, int32(1), leaf.Parent)
			require.Equal(t, uint64(173), leaf.LogicalID)
			require.Equal(t, pvPublisher, leaf.Publisher)
			require.Equal(t, uint64(44), leaf.Mapping.AliasID)
		})
	}
}

func TestPublishedViewPublicDependencyRequiresIndependentQueryAlias(t *testing.T) {
	auth := &publishedViewAuth{
		bh:     &backgroundExecTest{},
		source: &publishedViewSource{mapping: publishedViewMapping{alias: "sub"}},
	}
	relation := plan2.PublishedViewBoundRelation{
		Schema: "other", Name: "export",
		Meta: &plan.SubscriptionMeta{SubName: "other", Name: "export", QueryDefinition: "validated query"},
	}
	require.NoError(t, auth.checkPublicDependency(t.Context(), relation))

	aliased := relation
	aliased.Schema = "sub"
	require.ErrorContains(t, auth.checkPublicDependency(t.Context(), aliased), "authorization failed")
	aliased.Meta = &plan.SubscriptionMeta{SubName: "sub", Name: "export", QueryDefinition: "validated query"}
	require.ErrorContains(t, auth.checkPublicDependency(t.Context(), aliased), "authorization failed")

	relation.Ref = &plan.ObjectRef{SchemaName: "source", ObjName: "hidden"}
	require.ErrorContains(t, auth.checkPublicDependency(t.Context(), relation), "authorization failed")
}

func TestPublishedViewBindingAuthorizationPublicListChange(t *testing.T) {
	const foreignWith = "with q as (select k from other.u), z as (select 1 as k) "
	const nestedWith = "with q as (with u as (select 1 as k) select k from (with p as (select k from u) select k from p) d), u as (select 2 as k) "
	const replacingWith = "with q as (with u as (select 1 as k), p as (with z as (select 3 as k) select u.k from u cross join z) select k from p), u as (select 2 as k) "
	for _, tc := range []struct {
		name, dataTables, authTables, objects, rejection string
		aggregate, nested, denyView, denyTable, replace  bool
		localOutside, redefine, wide, repeated           bool
		missing, duplicate, temporary, legacyTemporary   bool
		prefixSibling, localNested, missingIdentity      bool
		leafName, rootName                               string
		rootRedefined                                    bool
		siblingBefore, siblingAfter, siblingChanged      bool
		siblingHint                                      string
		otherDataTables, otherAuthTables                 string
		otherAliasChanged, sequence, sequenceKindChanged bool
		explicitSource, denySource, nestedDefiner        bool
		crossDB, with, protectedJoin                     string
		implicitCrossDB                                  bool
		localCandidate                                   bool
		protected                                        []bool
		privateOpens                                     []string
	}{
		{name: "private input retained", dataTables: "v,x", authTables: "v", objects: "v,t", explicitSource: true, protected: []bool{true, false}, privateOpens: []string{"t"}},
		{name: "unused foreign CTE private left", dataTables: "v,x", authTables: "v", objects: "v,t", with: foreignWith, protectedJoin: "t cross join z", protected: []bool{true, false}, privateOpens: []string{"t"}},
		{name: "unused foreign CTE private right", dataTables: "v,x", authTables: "v", objects: "v,t", with: foreignWith, protectedJoin: "z cross join t", protected: []bool{true, false}, privateOpens: []string{"t"}},
		{name: "unused foreign CTE source select revoked", dataTables: "v,x", authTables: "v", objects: "v,t", with: foreignWith, protectedJoin: "t cross join z", denySource: true, privateOpens: []string{"t"}, rejection: "authorization failed"},
		{name: "used foreign CTE ordinary left", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "src.t cross join q", with: foreignWith},
		{name: "used foreign CTE ordinary right", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "q cross join src.t", with: foreignWith},
		{name: "used foreign CTE ordinary left without select", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "src.t cross join q", with: foreignWith, denyTable: true},
		{name: "used foreign CTE ordinary right without select", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "q cross join src.t", with: foreignWith, denyTable: true},
		{name: "private input retained on replacement", dataTables: "v,x", authTables: "v,y", objects: "v,t", protected: []bool{true, false}, privateOpens: []string{"t"}},
		{name: "same explicit name on ordinary fallback", dataTables: "v,t,x", authTables: "v,t", objects: "v", explicitSource: true},
		{name: "cross database private candidate first", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "src.t cross join other.u"},
		{name: "cross database private candidate last", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "other.u cross join src.t"},
		{name: "cross database private candidate first without other select", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "src.t cross join other.u", denyTable: true},
		{name: "cross database private candidate last without other select", dataTables: "v,x", authTables: "v", objects: "v", crossDB: "other.u cross join src.t", denyTable: true},
		{name: "implicit cross database private candidate first", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "src.t cross join u", implicitCrossDB: true},
		{name: "implicit cross database private candidate last", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "u cross join src.t", implicitCrossDB: true},
		{name: "implicit cross database private candidate first without subscription select", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "src.t cross join u", implicitCrossDB: true, denyTable: true},
		{name: "implicit cross database private candidate last without subscription select", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "u cross join src.t", implicitCrossDB: true, denyTable: true},
		{name: "nested CTE mask private candidate first", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "src.t cross join q", with: nestedWith, implicitCrossDB: true},
		{name: "nested CTE mask private candidate last", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "q cross join src.t", with: nestedWith, implicitCrossDB: true},
		{name: "nested CTE mask private candidate first without subscription select", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "src.t cross join q", with: nestedWith, implicitCrossDB: true, denyTable: true},
		{name: "nested CTE mask private candidate last without subscription select", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "q cross join src.t", with: nestedWith, implicitCrossDB: true, denyTable: true},
		{name: "replacing WITH private candidate first", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "src.t cross join q", with: replacingWith, implicitCrossDB: true},
		{name: "replacing WITH private candidate last", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "q cross join src.t", with: replacingWith, implicitCrossDB: true},
		{name: "replacing WITH private candidate first without subscription select", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "src.t cross join q", with: replacingWith, implicitCrossDB: true, denyTable: true},
		{name: "replacing WITH private candidate last without subscription select", dataTables: "v,u,x", authTables: "v,u", objects: "v,u", leafName: "u", crossDB: "q cross join src.t", with: replacingWith, implicitCrossDB: true, denyTable: true},
		{name: "changed source candidate not used by ordinary local binding", dataTables: "v,n,x", authTables: "v,n", objects: "v", localCandidate: true, redefine: true},
		{name: "changed source candidate used by ordinary subscription binding", dataTables: "v,n,x", authTables: "v,n", objects: "v,n", nested: true, redefine: true, rejection: "authorization failed"},
		{name: "private leaf after public view", dataTables: "v,n,x", authTables: "v,n", nested: true, objects: "v,n,t", protected: []bool{true, true, false}, privateOpens: []string{"t"}},
		{name: "public leaf after private definer view", dataTables: "v,t,x", authTables: "v,t", nested: true, nestedDefiner: true, objects: "v,n,t", protected: []bool{true, false, true}, privateOpens: []string{"n"}},
		{name: "pending public view changed before private open", dataTables: "v,n,x", authTables: "v,n", nested: true, redefine: true, objects: "v,n", rejection: "authorization failed"},
		{name: "public leaf removed after private view", dataTables: "v,t,x", authTables: "v", nested: true, objects: "v,n", privateOpens: []string{"n"}, rejection: "published view definition or source is not supported"},
		{name: "private leaf publisher select revoked", dataTables: "v,x", authTables: "v", denySource: true, objects: "v,t", privateOpens: []string{"t"}, rejection: "authorization failed"},
		{name: "private input with sibling before", dataTables: "v,s,x", authTables: "v,s", siblingBefore: true, objects: "v,t,v,s", protected: []bool{true, false}, privateOpens: []string{"t"}},
		{name: "private input with sibling after", dataTables: "v,s,x", authTables: "v,s", siblingAfter: true, objects: "v,t,v,s", protected: []bool{true, false}, privateOpens: []string{"t"}},
		{name: "private input with changed sibling", dataTables: "v,s,x", authTables: "v,s", siblingAfter: true, siblingChanged: true, objects: "v,t,v,s", privateOpens: []string{"t"}, rejection: "authorization failed"},
		{name: "private input with removed sibling", dataTables: "v,s,x", authTables: "v", siblingBefore: true, objects: "v,t,v", privateOpens: []string{"t"}, rejection: "authorization failed"},
		{name: "projection unchanged", dataTables: "v,t", authTables: "v,t", objects: "v,t"},
		{name: "projection expanded", dataTables: "v,t", authTables: "v,t,x", objects: "v,t"},
		{name: "other subscription sequence under explicit expansion", rootName: "__mo_tmp_v", dataTables: "__mo_tmp_v", authTables: "__mo_tmp_v,x", otherDataTables: pubsub.TableAll, otherAuthTables: pubsub.TableAll, sequence: true, objects: "__mo_tmp_v,t"},
		{name: "other subscription sequence under wildcard expansion", rootName: "__mo_tmp_v", dataTables: "__mo_tmp_v", authTables: pubsub.TableAll, otherDataTables: pubsub.TableAll, otherAuthTables: pubsub.TableAll, sequence: true, aggregate: true, objects: "__mo_tmp_v,t"},
		{name: "other subscription sequence kind changed", rootName: "__mo_tmp_v", dataTables: "__mo_tmp_v", authTables: pubsub.TableAll, otherDataTables: pubsub.TableAll, otherAuthTables: pubsub.TableAll, sequence: true, sequenceKindChanged: true, objects: "__mo_tmp_v,t", rejection: "authorization failed"},
		{name: "other subscription sequence select revoked", rootName: "__mo_tmp_v", dataTables: "__mo_tmp_v", authTables: pubsub.TableAll, otherDataTables: pubsub.TableAll, otherAuthTables: pubsub.TableAll, sequence: true, denyTable: true, objects: "__mo_tmp_v,t"},
		{name: "other subscription unchanged", dataTables: "v,t", authTables: "v,t,x", otherDataTables: "t", otherAuthTables: "t", objects: "v,t"},
		{name: "other subscription member revoked", dataTables: "v,t", authTables: "v,t,x", otherDataTables: "t", otherAuthTables: "x", objects: "v", rejection: "authorization failed"},
		{name: "other subscription alias replaced", dataTables: "v,t", authTables: pubsub.TableAll, otherDataTables: "t", otherAuthTables: "t", otherAliasChanged: true, objects: "v", rejection: "authorization failed"},
		{name: "other subscription object replaced under aggregate", dataTables: "v,t", authTables: pubsub.TableAll, otherDataTables: pubsub.TableAll, otherAuthTables: "t", aggregate: true, replace: true, objects: "v,t", rejection: "authorization failed"},
		{name: "other subscription select revoked", dataTables: "v,t", authTables: pubsub.TableAll, otherDataTables: pubsub.TableAll, otherAuthTables: "t", aggregate: true, denyTable: true, objects: "v,t"},
		{name: "aggregate unchanged", dataTables: "v,t", authTables: "v,t", aggregate: true, objects: "v"},
		{name: "aggregate expanded", dataTables: "v,t", authTables: "x,t,v", aggregate: true, objects: "v,t"},
		{name: "ordinary sibling unchanged", dataTables: "v,t,s", authTables: "v,t,s,x", siblingAfter: true, objects: "v,t,v,s"},
		{name: "ordinary sibling changed before root", dataTables: "v,t,s", authTables: "v,t,s,x", siblingBefore: true, siblingChanged: true, objects: "v,t,v,s", rejection: "authorization failed"},
		{name: "ordinary sibling changed after root", dataTables: "v,t,s", authTables: pubsub.TableAll, siblingAfter: true, siblingChanged: true, objects: "v,t,v,s", rejection: "authorization failed"},
		{name: "hinted sibling at D unchanged", dataTables: "v,t,s", authTables: "v,t,s,x", siblingAfter: true, siblingHint: "100-1", objects: "v,t,v,s"},
		{name: "hinted sibling at D changed", dataTables: "v,t,s", authTables: pubsub.TableAll, siblingBefore: true, siblingHint: "100-1", siblingChanged: true, objects: "v,t,v,s", rejection: "authorization failed"},
		{name: "hinted sibling after D unchanged", dataTables: "v,t,s", authTables: "v,t,s,x", siblingAfter: true, siblingHint: "100-2", objects: "v,t,v,s"},
		{name: "hinted sibling after D changed", dataTables: "v,t,s", authTables: pubsub.TableAll, siblingBefore: true, siblingHint: "101-0", siblingChanged: true, objects: "v,t,v,s", rejection: "authorization failed"},
		{name: "hinted sibling earlier logical time", dataTables: "v,t,s", authTables: pubsub.TableAll, siblingAfter: true, siblingHint: "100-0", objects: "v,t,v", rejection: "authorization failed"},
		{name: "local name outside view", dataTables: "v,t", authTables: "v,t,x", localOutside: true, objects: "v,t"},
		{name: "local nested view with same source database name", dataTables: "v,t", authTables: "v,t,x", localNested: true, objects: "v"},
		{name: "local nested view without leaf select", dataTables: "v,t", authTables: pubsub.TableAll, localNested: true, denyTable: true, objects: "v"},
		{name: "nested same source name without proven identity", dataTables: "v,t", authTables: "v,t,x", localNested: true, missingIdentity: true, objects: "v", rejection: "authorization failed"},
		{name: "same subscription missing bound identity", dataTables: "v,t", authTables: "v,t,x", missingIdentity: true, objects: "v", rejection: "authorization failed"},
		{name: "other subscription missing bound identity", dataTables: "v,t", authTables: pubsub.TableAll, otherDataTables: "t", otherAuthTables: "t", missingIdentity: true, objects: "v", rejection: "authorization failed"},
		{name: "root removed", dataTables: "v,t", authTables: "t,x,y", rejection: "authorization failed"},
		{name: "used member removed", dataTables: "v,t", authTables: "v,x,y", aggregate: true, objects: "v", rejection: "authorization failed"},
		{name: "used nested member removed", dataTables: "v,t,n", authTables: "v,t", nested: true, objects: "v", rejection: "authorization failed"},
		{name: "used sibling removed before root", dataTables: "v,t,s", authTables: "v,t", siblingBefore: true, objects: "v,t,v", rejection: "authorization failed"},
		{name: "used sibling removed after root", dataTables: "v,t,s", authTables: "v,t,x", siblingAfter: true, objects: "v,t,v", rejection: "authorization failed"},
		{name: "unreferenced member removed", dataTables: "v,t,n", authTables: "v,t", objects: "v,t"},
		{name: "unreferenced member replaced", dataTables: "v,t,n", authTables: "v,t,x", aggregate: true, objects: "v,t"},
		{name: "exact names only", dataTables: "v,t", authTables: "v,T,tt,x", objects: "v", rejection: "authorization failed"},
		{name: "only reordered", dataTables: "v,t", authTables: "t,v", objects: "v,t"},
		{name: "first private edge in nested view", dataTables: "v,n", authTables: "v,n,t,x", nested: true, objects: "v,n", rejection: `table "t" does not exist`},
		{name: "all tables cannot supply D private dependency", dataTables: "v,n", authTables: pubsub.TableAll, nested: true, objects: "v,n", rejection: `table "t" does not exist`},
		{name: "leaf replaced under aggregate", dataTables: "v,t", authTables: "v,t,x", aggregate: true, replace: true, objects: "v,t", rejection: "authorization failed"},
		{name: "unreferenced view redefined", dataTables: "v,t,n", authTables: "v,t,n,x", redefine: true, objects: "v,t"},
		{name: "aggregate with many unreferenced members", dataTables: "v,t,n", authTables: "v,t,n,x", redefine: true, aggregate: true, wide: true, objects: "v,t"},
		{name: "used nested view redefined under aggregate", dataTables: "v,t,n,x", authTables: "v,t,n", redefine: true, aggregate: true, nested: true, objects: "v,n", rejection: "authorization failed"},
		{name: "all tables expanded", dataTables: "v,t", authTables: pubsub.TableAll, objects: "v,t"},
		{name: "all tables with aggregate and nested view", dataTables: "v,t,n", authTables: pubsub.TableAll, aggregate: true, nested: true, objects: "v,n,t"},
		{name: "permanent prefix under explicit expansion", dataTables: "v,__mo_tmp_customer", authTables: "v,__mo_tmp_customer,x", leafName: "__mo_tmp_customer", objects: "v,__mo_tmp_customer"},
		{name: "permanent prefix under wildcard expansion", dataTables: "v,__mo_tmp_customer", authTables: pubsub.TableAll, leafName: "__mo_tmp_customer", objects: "v,__mo_tmp_customer"},
		{name: "redefined permanent prefix root without expansion", rootName: "__mo_tmp_v", rootRedefined: true, dataTables: "__mo_tmp_v,t", authTables: "__mo_tmp_v,t"},
		{name: "redefined permanent prefix root with revoked view select", rootName: "__mo_tmp_v", rootRedefined: true, dataTables: "__mo_tmp_v,t", authTables: "__mo_tmp_v,t", denyView: true, rejection: "authorization failed"},
		{name: "intact permanent prefix root under explicit expansion", rootName: "__mo_tmp_v", dataTables: "__mo_tmp_v,t", authTables: "__mo_tmp_v,t,x", objects: "__mo_tmp_v,t"},
		{name: "redefined permanent prefix root under explicit expansion", rootName: "__mo_tmp_v", rootRedefined: true, dataTables: "__mo_tmp_v,t", authTables: "__mo_tmp_v,t,x", objects: "__mo_tmp_v", rejection: "authorization failed"},
		{name: "redefined permanent prefix root under wildcard expansion", rootName: "__mo_tmp_v", rootRedefined: true, dataTables: "__mo_tmp_v,t", authTables: pubsub.TableAll, objects: "__mo_tmp_v", rejection: "authorization failed"},
		{name: "permanent prefix sibling under explicit expansion", dataTables: "v,t,__mo_tmp_n", authTables: "v,t,__mo_tmp_n,x", prefixSibling: true, objects: "v,t,__mo_tmp_n,t"},
		{name: "permanent prefix sibling under wildcard expansion", dataTables: "v,t,__mo_tmp_n", authTables: pubsub.TableAll, prefixSibling: true, objects: "v,t,__mo_tmp_n,t"},
		{name: "used permanent prefix sibling redefined", dataTables: "v,t,__mo_tmp_n", authTables: "v,t,__mo_tmp_n,x", prefixSibling: true, redefine: true, objects: "v,t,__mo_tmp_n", rejection: "authorization failed"},
		{name: "temporary bound object", dataTables: "v,t", authTables: pubsub.TableAll, temporary: true, objects: "v", rejection: "authorization failed"},
		{name: "legacy temporary catalog object", dataTables: "v,__mo_tmp_0123456789abcdef0123456789abcdef_src_t", authTables: pubsub.TableAll, leafName: "__mo_tmp_0123456789abcdef0123456789abcdef_src_t", legacyTemporary: true, objects: "v,__mo_tmp_0123456789abcdef0123456789abcdef_src_t", rejection: "authorization failed"},
		{name: "repeated bound leaf", dataTables: "v,t", authTables: pubsub.TableAll, repeated: true, objects: "v,t,t"},
		{name: "missing used object", dataTables: "v,t", authTables: "v,t,x", missing: true, objects: "v,t", rejection: "authorization failed"},
		{name: "duplicate used object", dataTables: "v,t", authTables: "v,t,x", duplicate: true, objects: "v,t", rejection: "authorization failed"},
		{name: "view select revoked", dataTables: "v,t", authTables: "v,t,x", denyView: true, rejection: "authorization failed"},
		{name: "table select revoked", dataTables: "v,t,n", authTables: "v,t", denyTable: true, objects: "v,t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dc, ac := pvNewAuthCatalog(t), pvNewAuthCatalog(t)
			dc.tables, ac.tables = tc.dataTables, tc.authTables
			if tc.wide {
				for i := range 256 {
					member := fmt.Sprintf(",unreferenced_%d", i)
					dc.tables += member
					ac.tables += member
				}
			}
			input, projection := "t", "k"
			if tc.leafName != "" {
				input = tc.leafName
				dc.leaf.Name, ac.leaf.Name = input, input
			}
			ac.legacyTemporaryLeaf = tc.legacyTemporary
			if tc.temporary {
				dc.leaf.IsTemporary = true
			}
			if tc.explicitSource {
				input = "src.t"
			}
			if tc.nested {
				input = "n"
			}
			if tc.aggregate {
				projection = "sum(k) as k"
			}
			if tc.repeated {
				projection, input = "a.k", "t a cross join t b"
			}
			leafAlias := "sub"
			if tc.otherDataTables != "" {
				leafAlias = "other_sub"
				input = leafAlias + ".t"
			}
			if tc.localNested {
				input = "helper.lv"
			}
			if tc.crossDB != "" {
				input, projection = tc.crossDB, "t.k"
			}
			if tc.protectedJoin != "" {
				input, projection = tc.protectedJoin, "t.k"
			}
			if tc.localCandidate {
				input = "src.n"
			}
			rootName := dc.root.Name
			if tc.rootName != "" {
				rootName = tc.rootName
				dc.root.Name, ac.root.Name = rootName, rootName
			}
			defaultDB := "src"
			if tc.implicitCrossDB {
				defaultDB = "other"
			}
			definition := fmt.Sprintf(`{"Stmt":"create view %s as %sselect %s from %s","DefaultDatabase":%q}`, rootName, tc.with, projection, input, defaultDB)
			localDefinition := `{"Stmt":"create view helper.lv as select k from t","DefaultDatabase":"src"}`
			if tc.nestedDefiner {
				dc.nested.ViewSql.View, ac.nested.ViewSql.View = pvDefiner, pvDefiner
				ac.wantedTableRole = 9
			}
			if tc.localCandidate || tc.name == "changed source candidate used by ordinary subscription binding" {
				dc.nested.ViewSql.View = `{"Stmt":"create view n as select 1 as k","DefaultDatabase":"src"}`
				ac.nested.Version++
			} else if tc.redefine {
				ac.nested.ViewSql.View = `{"Stmt":"create view n as select 0 as k","DefaultDatabase":"src"}`
			}
			if tc.prefixSibling {
				dc.nested.Name, ac.nested.Name = "__mo_tmp_n", "__mo_tmp_n"
				dc.nested.ViewSql.View = `{"Stmt":"create view __mo_tmp_n as select sum(k) as k from t","DefaultDatabase":"src"}`
				if tc.redefine {
					ac.nested.ViewSql.View = `{"Stmt":"create view __mo_tmp_n as select sum(k) + 0 as k from t","DefaultDatabase":"src"}`
				} else {
					ac.nested.ViewSql.View = dc.nested.ViewSql.View
				}
			}
			ac.noLeaf, ac.duplicateLeaf = tc.missing, tc.duplicate
			dc.root.ViewSql.View, ac.root.ViewSql.View = definition, definition
			dc.root.Cols = []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(types.T_int64)}}}
			if tc.rootRedefined {
				ac.root.ViewSql.View = fmt.Sprintf(`{"Stmt":"create view %s as select k + 0 as k from t","DefaultDatabase":"src"}`, rootName)
			}
			dc.leaf.Cols = []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(types.T_int64)}}}
			dc.nested.Cols = dc.leaf.Cols
			ac.allowSource = !tc.denySource
			if tc.sequence {
				dc.leaf.TableType = catalog.SystemSequenceRel
				if !tc.sequenceKindChanged {
					ac.leaf.TableType = catalog.SystemSequenceRel
				}
			}
			if tc.replace {
				ac.leaf.TblId++
			}
			ac.allowEntry = !tc.denyView
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			ses := &Session{}
			ses.SetTenantInfo(dc.tenant)
			dataTS := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
			d := &pvTestTxn{ts: dataTS}
			a := timestamp.Timestamp{PhysicalTime: 200}
			ab := &pvAuthExec{txn: &pvTestTxn{ts: a, readOnly: true}, query: ac.query}
			db := &pvAuthExec{txn: d, query: dc.query}
			var opened []string
			storage := &pvTestEngine{open: func(_ context.Context, name string, txn TxnOperator) (engine.Database, error) {
				require.Equal(t, "src", name)
				require.Same(t, d, txn)
				return &pvTestDB{open: func(_ context.Context, name string) (engine.Relation, error) {
					opened = append(opened, name)
					switch name {
					case "n":
						return &pvTestRel{def: dc.nested}, nil
					case "t":
						return &pvTestRel{def: dc.leaf}, nil
					default:
						return nil, fmt.Errorf("unexpected relation %q", name)
					}
				}}, nil
			}}
			comp := &pvBindingCompiler{
				CompilerContext: plan2.NewMockOptimizer(false).CurrentContext(),
				meta:            &plan.SubscriptionMeta{SubName: "sub", Name: "p", AccountId: int32(pvPublisher), DbName: "src", Tables: dc.tables},
				ref:             &plan.ObjectRef{SchemaName: "src", SubscriptionName: "sub", ObjName: rootName, Obj: 71, PubInfo: &plan.PubInfo{TenantId: int32(pvPublisher)}},
				def:             dc.root,
				leaf:            dc.leaf,
				nested:          dc.nested,
			}
			if tc.otherDataTables != "" {
				otherCatalog := func(primary *pvAuthCatalog, tables string, id uint64) func(uint32, string) (*MysqlResultSet, error) {
					other := pvNewAuthCatalog(t)
					other.alias, other.publication, other.aliasID, other.tables = leafAlias, "other_p", id, tables
					return func(account uint32, sql string) (*MysqlResultSet, error) {
						if strings.Contains(sql, "'other_sub'") || strings.Contains(sql, "'other_p'") {
							return other.query(account, sql)
						}
						return primary.query(account, sql)
					}
				}
				id := uint64(46)
				db.query = otherCatalog(dc, tc.otherDataTables, id)
				if tc.otherAliasChanged {
					id++
				}
				ab.query = otherCatalog(ac, tc.otherAuthTables, id)
				comp.otherMeta = &plan.SubscriptionMeta{SubName: leafAlias, Name: "other_p", AccountId: int32(pvPublisher), DbName: "src", Tables: tc.otherDataTables}
			}
			comp.missingIdentity = tc.missingIdentity
			if tc.localNested {
				comp.localView = pvDefinition("lv", localDefinition, 78, 178)
				comp.localView.DbName, comp.localView.DbId = "helper", 55
			}
			if tc.localCandidate {
				localDefinition = `{"Stmt":"create view src.n as select k from t","DefaultDatabase":"src"}`
				comp.localView = pvDefinition("n", localDefinition, 78, 178)
				comp.localView.DbId = 54
			}
			if tc.localOutside || tc.localNested || tc.explicitSource || tc.crossDB != "" || tc.localCandidate {
				comp.local = &plan.TableDef{Name: "t", DbName: "src", DbId: 54, TblId: 74, LogicalId: 174, TableType: catalog.SystemOrdinaryRel,
					Cols: []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(types.T_int64)}}}}
			}
			if tc.crossDB != "" && !tc.implicitCrossDB {
				comp.otherLocal = &plan.TableDef{Name: "u", DbName: "other", DbId: 56, TblId: 76, LogicalId: 176, TableType: catalog.SystemOrdinaryRel,
					Cols: dc.leaf.Cols}
			}
			query := "select k from sub." + rootName
			if tc.siblingBefore || tc.siblingAfter {
				dc.sibling, ac.sibling = pvDefinition("s", "", 75, 175), pvDefinition("s", "", 75, 175)
				dc.sibling.Cols = dc.leaf.Cols
				comp.sibling = dc.sibling
				if tc.siblingChanged {
					ac.sibling.Version++
				}
				sibling := "sub.s"
				if tc.siblingHint != "" {
					sibling += fmt.Sprintf(" {MO_TS = '%s'}", tc.siblingHint)
				}
				if tc.siblingBefore {
					query = "select v.k from " + sibling + " cross join sub.v"
				} else {
					query = "select v.k from sub.v cross join " + sibling
				}
			}
			if tc.localOutside {
				query = "select v.k from sub.v cross join src.t"
			}
			if tc.prefixSibling {
				query = "select v.k from sub.v cross join sub.__mo_tmp_n"
			}
			stmt, err := mysql.ParseOne(ctx, query, 1)
			require.NoError(t, err)
			defer stmt.Free()
			bound, err := plan2.BuildPublishedViewSelect(comp, stmt.(*tree.Select), false, func(alias, name string, meta *plan.SubscriptionMeta, ref *plan.ObjectRef, def *plan.TableDef, bind func(plan2.PublishedViewBindingMapping, plan2.PublishedViewBindingAccess) error) error {
				source, err := capturePublishedViewOnDataSnapshot(ctx, ses, nil, d, storage, db, alias, name, ref, def)
				if err != nil {
					return err
				}
				require.Equal(t, meta.Tables, source.mapping.tables)
				_, err = bindPublishedViewOnAuthorization(ctx, func(use func(*publishedViewAuth, *publishedViewAuthEdge) error) error {
					return runPublishedViewAuthorization(ctx, ses, ab, a, source, use)
				}, bind)
				return err
			})
			require.True(t, ab.closed)
			require.Equal(t, dataTS, d.SnapshotTS())
			checkedNames := func(calls []string) string {
				var names []string
				for _, sql := range calls {
					if strings.HasPrefix(sql, "select rel_id") {
						_, name, exact := strings.Cut(sql, " and relname = '")
						require.True(t, exact, "expected a single bound object: %s", sql)
						names = append(names, strings.TrimSuffix(name, "'"))
					}
				}
				return strings.Join(names, ",")
			}
			require.Empty(t, checkedNames(db.calls), "consume ordinary D binding facts instead of rereading the D catalog")
			if tc.rejection != "" {
				require.ErrorContains(t, err, tc.rejection)
				require.Nil(t, bound)
				require.Equal(t, tc.objects, checkedNames(ab.calls))
				require.Equal(t, tc.privateOpens, opened)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.objects, checkedNames(ab.calls))
			if dc.tables != ac.tables || tc.rootName != "" {
				require.Equal(t, tc.privateOpens, opened)
			}
			if tc.protected != nil {
				require.Len(t, bound.Requirements, len(tc.protected))
				for i, req := range bound.Requirements {
					require.Equal(t, tc.protected[i], req.Named)
					require.Equal(t, int32(i-1), req.Parent)
					require.Equal(t, pvPublisher, req.Publisher)
					require.Equal(t, uint64(45), req.DatabaseID)
				}
				leaf := bound.Requirements[len(bound.Requirements)-1]
				require.Equal(t, dc.leaf.TblId, leaf.TableID)
				require.True(t, leaf.MatchesScan(bound.Plan.GetQuery().Nodes[leaf.Node]))
				var namedTables []string
				if leaf.Named {
					namedTables = append(namedTables, "t")
				}
				if tc.siblingBefore || tc.siblingAfter {
					namedTables = append(namedTables, "s")
				}
				tips, _ := extractPrivilegeTipsWithPublishedViews(bound.Plan, bound.Requirements)
				var regularTableChecks []string
				for _, tip := range tips {
					if tip.objType == objectTypeTable && !tip.viewOnly {
						require.Equal(t, PrivilegeTypeSelect, tip.typ)
						require.Equal(t, "sub", tip.databaseName)
						regularTableChecks = append(regularTableChecks, tip.tableName)
					}
				}
				require.ElementsMatch(t, namedTables, regularTableChecks)
				require.Equal(t, []string{"k"}, bound.Plan.GetQuery().Headings)
				return
			}
			wantLookups := []string{"sub." + rootName}
			switch tc.name {
			case "same explicit name on ordinary fallback", "projection expanded", "ordinary sibling unchanged",
				"hinted sibling at D unchanged", "hinted sibling after D unchanged", "local name outside view",
				"unreferenced member removed", "only reordered", "unreferenced view redefined",
				"permanent prefix under explicit expansion", "permanent prefix sibling under explicit expansion", "table select revoked":
				wantLookups = append(wantLookups, "sub."+dc.leaf.Name) // discarded D candidate
			}
			if tc.nested {
				wantLookups = append(wantLookups, "sub.n")
			}
			if tc.crossDB != "" {
				for _, name := range strings.Split(tc.crossDB, " cross join ") {
					if tc.implicitCrossDB && (name == "u" || name == "q") {
						name = "sub.u"
					} else if name == "q" {
						name = "other.u"
					}
					wantLookups = append(wantLookups, name)
				}
			} else if tc.localCandidate {
				wantLookups = append(wantLookups, "sub.n", "src.n", "src.t")
			} else if tc.localNested {
				wantLookups = append(wantLookups, "helper.lv", "src.t")
			} else if tc.explicitSource {
				wantLookups = append(wantLookups, "src.t")
			} else {
				wantLookups = append(wantLookups, leafAlias+"."+dc.leaf.Name)
			}
			if tc.repeated {
				wantLookups = append(wantLookups, "sub.t")
			}
			if tc.siblingAfter {
				wantLookups = append(wantLookups, "sub.s")
			}
			if tc.prefixSibling {
				wantLookups = append(wantLookups, "sub.__mo_tmp_n", "sub.t")
			}
			if tc.localOutside {
				wantLookups = append(wantLookups, "src.t")
			}
			for _, local := range []*plan.TableDef{comp.local, comp.otherLocal} {
				if local == nil {
					continue
				}
				var localScan bool
				for _, node := range bound.Plan.GetQuery().Nodes {
					ref := node.GetObjRef()
					localScan = localScan || node.NodeType == plan.Node_TABLE_SCAN && ref.GetObj() == int64(local.TblId) && ref.GetPubInfo() == nil
				}
				require.True(t, localScan, "expected local scan of %s.%s", local.DbName, local.Name)
			}
			require.Equal(t, wantLookups, comp.lookups)
			require.Empty(t, bound.Requirements)
			var publicScan bool
			for _, node := range bound.Plan.GetQuery().Nodes {
				ref := node.GetObjRef()
				publicScan = publicScan || node.NodeType == plan.Node_TABLE_SCAN && ref.GetObj() == int64(dc.leaf.TblId) && ref.GetSubscriptionName() == leafAlias
			}
			require.Equal(t, !tc.localNested && !tc.explicitSource && (tc.crossDB == "" || tc.implicitCrossDB) && !tc.localCandidate, publicScan, "a published leaf must retain D's leaf and subscription alias")
			require.False(t, checkNodeCanCache(bound.Plan), "a statement must not reuse this authorization snapshot")
			require.Equal(t, []string{"k"}, bound.Plan.GetQuery().Headings)
			// Use the ordinary plan privilege evaluator, including its base-table
			// check on the subscriber alias, not a protected edge grant.
			ordinary := &pvAuthExec{query: func(account uint32, sql string) (*MysqlResultSet, error) {
				require.Equal(t, pvSubscriber, account)
				switch {
				case strings.HasPrefix(sql, "select viewdef, owner"):
					if comp.localView != nil && strings.Contains(sql, "reldatabase = '"+comp.localView.DbName+"'") {
						return pvRow(localDefinition, int64(7)), nil
					}
					require.Contains(t, sql, "reldatabase = 'sub'")
					return pvRow(definition, int64(7)), nil
				case comp.localView != nil && strings.Contains(sql, `rp.obj_type = "view"`) && strings.Contains(sql, "d.datname = '"+comp.localView.DbName+"'") &&
					strings.Contains(sql, fmt.Sprintf("privilege_id = %d", PrivilegeTypeSelect)):
					return pvRow(int64(1), false), nil
				case strings.Contains(sql, `obj_type = "table"`) || strings.Contains(sql, "obj_type = 'table'"):
					localSource := comp.local != nil && strings.Contains(sql, "'src'")
					otherLocal := comp.otherLocal != nil && strings.Contains(sql, "'other'")
					if (!tc.denyTable || tc.crossDB != "" && localSource) &&
						(strings.Contains(sql, "'"+leafAlias+"'") || localSource || otherLocal) &&
						strings.Contains(sql, fmt.Sprintf("privilege_id = %d", PrivilegeTypeSelect)) {
						return pvRow(int64(1), false), nil
					}
					return nil, nil
				}
				return ac.query(account, sql)
			}}
			roles := &btree.Set[int64]{}
			roles.Insert(7)
			req := derivePlanAuthorization(ses, stmt, bound.Plan, determinePrivilegeSetOfStatement(stmt))
			require.True(t, req.required)
			allowed, _, err := determineRoleSetHasPrivilegeSet(ctx, ordinary, ses, roles, &req.privilege, false, nil)
			require.NoError(t, err)
			require.Equal(t, !tc.denyTable, allowed, "ordinary catalog queries: %v", ordinary.calls)
		})
	}
}

func TestPublishedViewSequenceExcludedFromPrivateDefinition(t *testing.T) {
	def := pvDefinition("t", "", 73, 173)
	def.TableType = catalog.SystemSequenceRel
	mapping := publishedViewMapping{publisher: pvPublisher, database: def.DbName, dbID: def.DbId}
	_, err := publishedViewDefinition(t.Context(), mapping, def.Name, def)
	require.ErrorContains(t, err, "authorization failed")
}

func TestPublishedViewExternalDependencyIsPublicOnly(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		named, private, different bool
	}{
		{name: "named durable and matched", named: true},
		{name: "hidden"},
		{name: "following private dependency", named: true, private: true},
		{name: "catalog version changed", named: true, different: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := pvNewAuthCatalog(t)
			c.leaf.TableType = catalog.SystemExternalRel
			def := *c.leaf
			if tc.different {
				c.leaf.Version++
			}
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			d := &pvTestTxn{ts: timestamp.Timestamp{PhysicalTime: 100}}
			bh := &pvAuthExec{query: c.query}
			rel := &pvTestRel{def: &def}
			db := &pvTestDB{open: func(ctx context.Context, name string) (engine.Relation, error) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, pvPublisher, account)
				require.Equal(t, "t", name)
				return rel, nil
			}}
			a := &publishedViewAuth{bh: bh, private: tc.private, namedTables: map[string]struct{}{}}
			a.source = &publishedViewSource{mapping: publishedViewMapping{publisher: pvPublisher, database: "src", dbID: 45}, txn: d, dataTS: d.ts, db: db}
			if tc.named {
				a.namedTables["t"] = struct{}{}
			}
			root := &publishedViewAuthEdge{auth: a, object: publishedViewObject{kind: catalog.SystemViewRel}}
			ref, table, edge, named, err := a.resolveDependency(ctx, root, "t")
			require.Nil(t, ref)
			require.Nil(t, table)
			require.Nil(t, edge)
			if tc.named && !tc.private && !tc.different {
				require.ErrorIs(t, err, plan2.ErrPublishedViewPublicOnly)
				require.NotErrorIs(t, moerr.NewInternalErrorNoCtx("relation is eligible for public binding only"), plan2.ErrPublishedViewPublicOnly)
				require.True(t, named)
			} else {
				require.ErrorContains(t, err, "do not have privilege")
				require.NotErrorIs(t, err, plan2.ErrPublishedViewPublicOnly)
			}
		})
	}
}

func TestPublishedViewRejectsSystemSourceDatabases(t *testing.T) {
	for _, database := range catalog.SystemDatabases {
		t.Run(database, func(t *testing.T) {
			c := pvNewAuthCatalog(t)
			c.root.DbName = database
			d := &pvTestTxn{ts: timestamp.Timestamp{PhysicalTime: 100}}
			ses := &Session{}
			ses.SetTenantInfo(c.tenant)
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			ref := &plan.ObjectRef{SchemaName: database, SubscriptionName: "sub", ObjName: "v", Obj: 71, PubInfo: &plan.PubInfo{TenantId: int32(pvPublisher)}}
			storage := &pvTestEngine{open: func(context.Context, string, TxnOperator) (engine.Database, error) {
				t.Fatal("private binding must reject a system source before opening its database or dependencies")
				return nil, nil
			}}
			source, err := capturePublishedViewOnDataSnapshot(ctx, ses, nil, d, storage, &pvAuthExec{txn: d, query: c.query}, "sub", "v", ref, c.root)
			require.ErrorContains(t, err, "do not have privilege")
			require.Nil(t, source)
		})
	}
}

func TestPublishedViewSourceAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func(*pvAuthCatalog, *pvAuthExec)
		opens   int
		success bool
	}{
		{name: "A newer than D, nested invoker", opens: 2, success: true},
		{name: "nested definer changes source role", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.nested.ViewSql.View = pvDefiner; c.wantedTableRole = 9 }, opens: 2, success: true},
		{name: "source role inherits a grant", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.wantedTableRole = 7 }, opens: 2, success: true},
		{name: "mixed named and private", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.tables = "n,v" }, opens: 2, success: true},
		{name: "repeated references are independently checked", opens: 3, success: true},
		{name: "no subscriber VIEW", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.allowEntry = false }},
		{name: "no publisher TABLE", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.allowSource = false }, opens: 2},
		{name: "definer vanished", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.missingOwner = true }},
		{name: "inherited mandatory rule", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.rule = true }},
		{name: "root invoker", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.root.ViewSql.View = pvInvoker }},
		{name: "wrong A transaction", change: func(_ *pvAuthCatalog, b *pvAuthExec) { b.txn.ts.LogicalTime++ }},
		{name: "A is not read only", change: func(_ *pvAuthCatalog, b *pvAuthExec) { b.txn.readOnly = false }},
		{name: "publication disallows subscriber", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.allowedSubscribers = "other" }},
		{name: "publisher suspended", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.pubStatus = "suspend" }},
		{name: "different alias id", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.aliasID++ }},
		{name: "source kind changed to branch on A", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.databaseKind = catalog.SystemDBTypeDataBranch }},
		{name: "unknown source kind on A", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.databaseKind = "unknown" }},
		{name: "publication db id mismatch", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.publicationDBID++ }},
		{name: "same source db name different id", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.dbID++; c.publicationDBID++ }},
		{name: "root unlisted", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.tables = "n" }},
		{name: "wildcard with redefined root", change: func(c *pvAuthCatalog, _ *pvAuthExec) {
			c.tables = pubsub.TableAll
			c.root.ViewSql.View = pvInvoker
		}},
		{name: "same leaf name new physical id", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.leaf.TblId++ }, opens: 2},
		{name: "same physical id new logical id", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.leaf.LogicalId++ }, opens: 2},
		{name: "version zero does not match new version", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.leaf.Version++ }, opens: 2},
		{name: "missing leaf row", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.noLeaf = true }, opens: 2},
		{name: "duplicate leaf row", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.duplicateLeaf = true }, opens: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := pvNewAuthCatalog(t)
			d := &pvTestTxn{ts: timestamp.Timestamp{PhysicalTime: 100}}
			a := timestamp.Timestamp{PhysicalTime: 200, LogicalTime: 3}
			ses := &Session{}
			ses.SetTenantInfo(c.tenant)
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			ab := &pvAuthExec{txn: &pvTestTxn{ts: a, readOnly: true}, query: c.query}
			nRel, tRel := &pvTestRel{def: pvDefinition("n", pvInvoker, 72, 172)}, &pvTestRel{def: pvDefinition("t", "", 73, 173)}
			if tc.name == "nested definer changes source role" {
				nRel.def.ViewSql.View = pvDefiner
			}
			opens := 0
			db := &pvTestDB{open: func(ctx context.Context, name string) (engine.Relation, error) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, pvPublisher, account)
				opens++
				switch name {
				case "n":
					return nRel, nil
				case "t":
					return tRel, nil
				}
				return nil, errors.New("unexpected dependency")
			}}
			dbOpens := 0
			storage := &pvTestEngine{open: func(ctx context.Context, name string, op TxnOperator) (engine.Database, error) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, pvPublisher, account)
				require.Equal(t, "src", name)
				require.Same(t, d, op)
				dbOpens++
				return db, nil
			}}
			if tc.name == "mixed named and private" || tc.name == "root invoker" {
				tc.change(c, ab)
			}
			def := c.root
			ref := &plan.ObjectRef{SchemaName: "src", SubscriptionName: "sub", ObjName: "v", Obj: 71, PubInfo: &plan.PubInfo{TenantId: 20}}
			dbexec := &pvAuthExec{txn: d, query: c.query}
			source, err := capturePublishedViewOnDataSnapshot(ctx, ses, nil, d, storage, dbexec, "sub", "v", ref, def)
			require.NoError(t, err)
			require.Equal(t, 1, dbOpens)
			require.Zero(t, opens)
			if tc.change != nil {
				tc.change(c, ab)
			}
			var escaped *publishedViewAuth
			var escapedRoot *publishedViewAuthEdge
			err = runPublishedViewAuthorization(ctx, ses, ab, a, source, func(auth *publishedViewAuth, root *publishedViewAuthEdge) error {
				escaped, escapedRoot = auth, root
				access := publishedViewBindingAccess(auth, root)
				nref, ndef, nestedAccess, named, err := access.Resolve(ctx, "n")
				if err != nil {
					return err
				}
				require.Equal(t, tc.name == "mixed named and private", named)
				require.Equal(t, int32(pvPublisher), nref.PubInfo.TenantId)
				require.NotSame(t, nRel.def, ndef)
				require.Equal(t, named, access.Named("n"))
				require.False(t, nestedAccess.Named("t"))
				tref, tdef, _, named, err := nestedAccess.Resolve(ctx, "t")
				if err != nil {
					return err
				}
				require.False(t, named)
				require.Equal(t, "src", tref.SchemaName)
				require.Equal(t, "sub", tref.SubscriptionName)
				require.Equal(t, int64(73), tref.Obj)
				require.Equal(t, uint64(173), tdef.LogicalId)
				leaf, err := publishedViewDefinition(ctx, source.mapping, "t", tdef)
				require.NoError(t, err)
				nested, err := publishedViewDefinition(ctx, source.mapping, "n", ndef)
				require.NoError(t, err)
				nedge, _, err := auth.checkDependency(ctx, root, nested)
				require.NoError(t, err)
				_, named, err = auth.checkDependency(ctx, nedge, leaf)
				require.False(t, named)
				if err != nil || tc.opens != 3 {
					return err
				}
				// Membership is the verified set, not another parse of the raw
				// list on subsequent lookups. Change only the fixture's raw text.
				source.mapping.tables = "t"
				before := len(ab.calls)
				_, _, _, named, err = nestedAccess.Resolve(ctx, "t")
				require.False(t, named)
				require.True(t, access.Named("v"))
				queries := strings.Join(ab.calls[before:], "\n")
				require.Contains(t, queries, "mo_catalog.mo_tables")
				require.Contains(t, queries, "mo_catalog.mo_role_privs")
				require.NotContains(t, queries, "mo_catalog.mo_pubs")
				return err
			})
			require.Equal(t, tc.opens, opens)
			require.Equal(t, opens, nRel.reads+tRel.reads)
			require.True(t, ab.closed)
			if tc.success {
				require.NoError(t, err)
				wantSubscriberChecks := 1 // only the entry, not the hidden nested view
				if tc.name == "mixed named and private" {
					wantSubscriberChecks += 2 // named nested view at binding and at recheck
				}
				require.Equal(t, wantSubscriberChecks, c.subscriberViewChecks)
				require.Positive(t, c.sourceViewChecks)
				require.Equal(t, "commit;", ab.calls[len(ab.calls)-1])
				_, _, _, _, err = escaped.resolveDependency(ctx, escapedRoot, "t")
				require.Error(t, err)
				require.Equal(t, tc.opens, opens)
			} else {
				want := "do not have privilege"
				switch tc.name {
				case "publication disallows subscriber":
					want = "is not allowed to subscribe"
				case "publisher suspended":
					want = "is suspended"
				}
				require.ErrorContains(t, err, want)
				require.Equal(t, "rollback;", ab.calls[len(ab.calls)-1])
			}
			require.Equal(t, uint32(7), ses.GetTenantInfo().GetDefaultRoleID())
		})
	}
}

func TestPublishedViewAdminSourceAuthorization(t *testing.T) {
	catalogErr := errors.New("source grant query failed")
	for _, tc := range []struct {
		name                       string
		account                    uint32
		role                       int64
		roles                      []int64
		table, grant, named, allow bool
		wantErr                    error
	}{
		{name: "sys moadmin reads a private view", account: sysAccountID, role: moAdminRoleID, roles: []int64{moAdminRoleID}, allow: true},
		{name: "tenant accountadmin reads a private view", account: pvPublisher, role: accountAdminRoleID, roles: []int64{accountAdminRoleID}, allow: true},
		{name: "accountadmin role number in sys", account: sysAccountID, role: accountAdminRoleID, roles: []int64{accountAdminRoleID}},
		{name: "moadmin role number in tenant", account: pvPublisher, role: moAdminRoleID, roles: []int64{moAdminRoleID}},
		{name: "ordinary parent of an admin-owned view", account: pvPublisher, role: 8, roles: []int64{8}},
		{name: "ordinary parent inherits an admin role number", account: pvPublisher, role: 8, roles: []int64{8, accountAdminRoleID}},
		{name: "moadmin has no checked closure", account: sysAccountID, role: moAdminRoleID},
		{name: "moadmin absent from checked closure", account: sysAccountID, role: moAdminRoleID, roles: []int64{8}},
		{name: "moadmin still requires a grant for a table", account: sysAccountID, role: moAdminRoleID, roles: []int64{moAdminRoleID}, table: true},
		{name: "moadmin reads a table with a grant", account: sysAccountID, role: moAdminRoleID, roles: []int64{moAdminRoleID}, table: true, grant: true, allow: true},
		{name: "moadmin keeps subscriber checks for named views", account: sysAccountID, role: moAdminRoleID, roles: []int64{moAdminRoleID}, named: true},
		{name: "moadmin propagates table grant query errors", account: sysAccountID, role: moAdminRoleID, roles: []int64{moAdminRoleID}, table: true, wantErr: catalogErr},
		{name: "moadmin propagates cancellation for a view", account: sysAccountID, role: moAdminRoleID, roles: []int64{moAdminRoleID}, wantErr: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			if tc.wantErr == context.Canceled {
				canceledCtx, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceledCtx
			}
			object := publishedViewObject{account: tc.account, name: "n", kind: catalog.SystemViewRel, definition: pvInvoker, dbID: 45, logicalID: 172}
			if tc.table {
				object.kind, object.name, object.definition, object.logicalID = catalog.SystemOrdinaryRel, "t", "", 173
			}
			bh := &pvAuthExec{query: func(account uint32, sql string) (*MysqlResultSet, error) {
				require.Equal(t, tc.account, account)
				require.Contains(t, sql, "mo_catalog.mo_role_privs")
				if tc.table {
					require.Contains(t, sql, "obj_type = 'table'")
					require.Contains(t, sql, "obj_id = 173")
				} else {
					require.Contains(t, sql, "obj_type = 'view'")
					require.Contains(t, sql, "obj_id = 172")
				}
				if tc.grant {
					require.Contains(t, sql, fmt.Sprintf("role_id = %d ", tc.role))
					return pvRow(int64(1)), nil
				}
				return nil, tc.wantErr
			}}
			auth := &publishedViewAuth{
				bh:          bh,
				source:      &publishedViewSource{mapping: publishedViewMapping{publisher: tc.account, subscriber: pvSubscriber}},
				sourceRoles: make(map[int64][]int64),
			}
			if tc.roles != nil {
				auth.sourceRoles[tc.role] = tc.roles
			}
			if tc.named {
				auth.namedTables = map[string]struct{}{object.name: {}}
			}
			owner := int64(accountAdminRoleID)
			if tc.account == sysAccountID {
				owner = moAdminRoleID
			}
			parent := &publishedViewAuthEdge{auth: auth, object: publishedViewObject{account: tc.account, kind: catalog.SystemViewRel}, role: tc.role, owner: owner}
			edge := &publishedViewAuthEdge{auth: auth, parent: parent, object: object, owner: owner}
			err := auth.authorizeSourceEdge(ctx, edge)
			switch {
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
			case tc.allow:
				require.NoError(t, err)
				require.Equal(t, tc.role, edge.role, "an invoker or table edge uses the parent role")
			default:
				require.ErrorContains(t, err, "do not have privilege: published view source authorization failed")
			}
			if tc.wantErr == context.Canceled {
				require.Empty(t, bh.calls)
			}
		})
	}
}

func TestPublishedViewAdminSourceDefinerRoleSwitch(t *testing.T) {
	const owner = int64(9)
	for _, tc := range []struct {
		name         string
		ownerExists  bool
		ownerCanRead bool
	}{
		{name: "checked owner can read its table", ownerExists: true, ownerCanRead: true},
		{name: "checked owner lacks table privilege", ownerExists: true},
		{name: "missing owner is rejected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			bh := &pvAuthExec{query: func(account uint32, sql string) (*MysqlResultSet, error) {
				require.Equal(t, uint32(sysAccountID), account)
				switch {
				case sql == getSqlForInheritedRoleIDsForRuleCache(owner), sql == getSqlForRoleRulesOfRoleIDs([]int64{owner}):
					return nil, nil
				case sql == "select role_id from mo_catalog.mo_role where role_id = 9;":
					if tc.ownerExists {
						return pvRow(owner), nil
					}
				case strings.Contains(sql, "obj_type = 'table'"):
					require.Contains(t, sql, "obj_id = 173")
					switch {
					case strings.Contains(sql, "role_id = 0 "):
						return pvRow(int64(1)), nil // The parent admin can read this table.
					case strings.Contains(sql, "role_id = 9 "):
						if tc.ownerCanRead {
							return pvRow(int64(1)), nil
						}
					default:
						t.Fatalf("unexpected table grant query: %s", sql)
					}
				case strings.Contains(sql, "obj_type = 'view'"):
					// No explicit VIEW grant for moadmin.
				default:
					t.Fatalf("unexpected catalog query: %s", sql)
				}
				return nil, nil
			}}
			auth := &publishedViewAuth{
				bh:          bh,
				source:      &publishedViewSource{mapping: publishedViewMapping{publisher: sysAccountID, subscriber: pvSubscriber}},
				sourceRoles: map[int64][]int64{moAdminRoleID: {moAdminRoleID}},
			}
			root := &publishedViewAuthEdge{auth: auth, object: publishedViewObject{account: sysAccountID, kind: catalog.SystemViewRel}, role: moAdminRoleID}
			view := publishedViewObject{account: sysAccountID, kind: catalog.SystemViewRel, name: "n", definition: pvDefiner, dbID: 45, logicalID: 172}
			viewEdge := &publishedViewAuthEdge{auth: auth, parent: root, object: view, owner: owner}
			err := auth.authorizeSourceEdge(ctx, viewEdge)
			if !tc.ownerExists {
				require.ErrorContains(t, err, "do not have privilege: published view source authorization failed")
				require.Contains(t, bh.calls, "select role_id from mo_catalog.mo_role where role_id = 9;")
				return
			}
			require.NoError(t, err)
			require.Equal(t, owner, viewEdge.role)

			table := publishedViewObject{account: sysAccountID, kind: catalog.SystemOrdinaryRel, name: "t", dbID: 45, logicalID: 173}
			tableEdge := &publishedViewAuthEdge{auth: auth, parent: viewEdge, object: table}
			err = auth.authorizeSourceEdge(ctx, tableEdge)
			if tc.ownerCanRead {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "do not have privilege: published view source authorization failed")
			}
		})
	}
}
