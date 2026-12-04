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
	tables, databaseKind                        string
	root, nested, leaf                          *plan.TableDef
	aliasID, dbID, publicationDBID              uint64
	allowEntry, allowSource, missingOwner, rule bool
	noLeaf, duplicateLeaf                       bool
	pubStatus, allowedSubscribers               string
	wantedTableRole                             int64
	subscriberViewChecks                        int
	sourceViewChecks                            int
}

func pvNewAuthCatalog(t *testing.T) *pvAuthCatalog {
	return &pvAuthCatalog{t: t, tenant: &TenantInfo{Tenant: "subscriber", User: "reader", TenantID: pvSubscriber, UserID: 101, DefaultRoleID: 7}, tables: "v", root: pvDefinition("v", pvRoot, 71, 171), nested: pvDefinition("n", pvInvoker, 72, 172), leaf: pvDefinition("t", "", 73, 173), aliasID: 44, dbID: 45, publicationDBID: 45, allowEntry: true, allowSource: true, pubStatus: "open", allowedSubscribers: "subscriber", wantedTableRole: 8}
}

func (c *pvAuthCatalog) query(account uint32, sql string) (*MysqlResultSet, error) {
	t := c.t
	switch {
	case strings.Contains(sql, "mo_catalog.mo_columns"):
		require.Equal(t, uint32(0), account)
		return pvRow(int64(1)), nil
	case strings.HasPrefix(sql, getSubsSql):
		require.Equal(t, uint32(0), account)
		require.Contains(t, sql, "sub_account_id = 10 and sub_name = 'sub'")
		return pvRow(int64(10), "subscriber", "sub", "", int64(20), "publisher", "p", c.root.DbName, "v", "", "", int64(0)), nil
	case strings.Contains(sql, "mo_catalog.mo_account"):
		require.Equal(t, uint32(0), account)
		require.Contains(t, sql, "account_name = 'publisher'")
		return pvRow(int64(20), c.pubStatus), nil
	case strings.Contains(sql, "mo_catalog.mo_pubs"):
		require.Equal(t, uint32(0), account)
		require.Contains(t, sql, "account_id = 20 and pub_name = 'p'")
		return pvRow(int64(20), "publisher", "p", c.root.DbName, c.publicationDBID, c.tables, c.allowedSubscribers, "", nil, uint64(1), uint64(1), ""), nil
	case strings.HasPrefix(sql, "select dat_id"):
		if account == pvSubscriber {
			require.Contains(t, sql, "account_id = 10 and datname = 'sub'")
			return pvRow(c.aliasID, "sub", catalog.SystemDBTypeSubscription), nil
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
		if _, names, batch := strings.Cut(sql, " and relname in ("); batch {
			rs := &MysqlResultSet{Columns: make([]Column, 7)}
			for _, name := range strings.Split(strings.TrimSuffix(names, ")"), ",") {
				for i, d := range []*plan.TableDef{c.root, c.nested, c.leaf} {
					if name != "'"+d.Name+"'" || i == 2 && c.noLeaf {
						continue
					}
					data := []any{d.TblId, d.LogicalId, uint64(d.Version), d.TableType, d.Name, d.GetViewSql().GetView(), ""}
					rs.AddRow(data)
					if i == 2 && c.duplicateLeaf {
						rs.AddRow(data)
					}
				}
			}
			return rs, nil
		}
		for i, d := range []*plan.TableDef{c.root, c.nested, c.leaf} {
			if !strings.HasSuffix(sql, "relname = '"+d.Name+"'") {
				continue
			}
			if i == 2 && c.noLeaf {
				return nil, nil
			}
			data := []any{d.TblId, d.LogicalId, uint64(d.Version), d.TableType, d.Name, d.GetViewSql().GetView(), "", int64(8 + i)}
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
	bound, _, err := tcc.buildPublishedViewSelect(nil, false)
	require.ErrorContains(t, err, "do not have privilege")
	require.Nil(t, bound)
}

type pvBindingCompiler struct {
	plan2.CompilerContext
	meta    *plan.SubscriptionMeta
	ref     *plan.ObjectRef
	def     *plan.TableDef
	lookups []string
	leaf    *plan.TableDef
	local   *plan.TableDef
}

func (p *pvBindingCompiler) DatabaseExists(db string, _ *plan.Snapshot) bool {
	return db == "sub" || p.local != nil && db == p.local.DbName
}
func (p *pvBindingCompiler) GetSubscriptionMeta(db string, _ *plan.Snapshot) (*plan.SubscriptionMeta, error) {
	if db == "sub" {
		return p.meta, nil
	}
	return nil, nil
}
func (p *pvBindingCompiler) Resolve(db, name string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	p.lookups = append(p.lookups, db+"."+name)
	if db == "sub" && name == "v" {
		return p.ref, p.def, nil
	}
	if db == "sub" && p.leaf != nil && pubsub.InSubMetaTables(p.meta, name) && name == p.leaf.Name {
		return &plan.ObjectRef{SchemaName: "src", SubscriptionName: db, ObjName: name, Obj: int64(p.leaf.TblId), PubInfo: p.ref.PubInfo}, p.leaf, nil
	}
	if p.local != nil && db == p.local.DbName && name == p.local.Name {
		return &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(p.local.TblId)}, p.local, nil
	}
	return nil, nil, nil
}

func TestPublishedViewBindingAuthorizationAdapter(t *testing.T) {
	for _, tc := range []struct {
		name  string
		allow bool
	}{
		{"authorized view", true},
		{"entry role denied", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := pvNewAuthCatalog(t)
			c.allowEntry = tc.allow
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
				meta:            &plan.SubscriptionMeta{SubName: "sub", Name: "p", AccountId: int32(pvPublisher), DbName: "src", Tables: "v"},
				ref:             &plan.ObjectRef{SchemaName: "src", SubscriptionName: "sub", ObjName: "v", Obj: 71, PubInfo: &plan.PubInfo{TenantId: int32(pvPublisher)}},
				def:             c.root,
			}
			stmt, err := mysql.ParseOne(ctx, "select k from sub.v", 1)
			require.NoError(t, err)
			defer stmt.Free()
			bound, err := plan2.BuildPublishedViewSelect(comp, stmt.(*tree.Select), false, func(alias, name string, _ *plan.SubscriptionMeta, ref *plan.ObjectRef, def *plan.TableDef, bind func(plan2.PublishedViewBindingMapping, plan2.PublishedViewBindingAccess) error) error {
				require.Equal(t, []string{"sub.v"}, comp.lookups)
				source, err := capturePublishedViewOnDataSnapshot(ctx, ses, nil, d, storage, &pvAuthExec{txn: d, query: c.query}, alias, name, ref, def)
				if err != nil {
					return err
				}
				return runPublishedViewAuthorization(ctx, ses, ab, a, source, func(auth *publishedViewAuth, root *publishedViewAuthEdge) error {
					return bind(plan2.PublishedViewBindingMapping{Subscriber: source.mapping.subscriber, AliasID: source.mapping.aliasID, Publication: source.mapping.publication}, publishedViewBindingAccess(auth, root))
				})
			})
			require.True(t, ab.closed)
			if !tc.allow {
				require.ErrorContains(t, err, "do not have privilege")
				require.Nil(t, bound)
				require.Empty(t, opens)
				require.Equal(t, []string{"sub.v"}, comp.lookups)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []string{"n", "t"}, opens)
			require.Equal(t, []string{"sub.v"}, comp.lookups)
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

func TestPublishedViewBindingAuthorizationPublicListChange(t *testing.T) {
	for _, tc := range []struct {
		name, dataTables, authTables            string
		aggregate, denyView, denyTable, replace bool
		localOutside, nestedPrivate, redefine   bool
		missing, duplicate, reject, batch       bool
	}{
		{name: "projection unchanged", dataTables: "v,t", authTables: "v,t"},
		{name: "projection expanded", dataTables: "v,t", authTables: "v,t,x", batch: true},
		{name: "aggregate unchanged", dataTables: "v,t", authTables: "v,t", aggregate: true},
		{name: "aggregate expanded", dataTables: "v,t", authTables: "x,t,v", aggregate: true, batch: true},
		{name: "local name outside view", dataTables: "v,t", authTables: "v,t,x", localOutside: true, batch: true},
		{name: "root removed", dataTables: "v,t", authTables: "t,x,y", reject: true},
		{name: "unreferenced member removed", dataTables: "v,t,n", authTables: "v,t,x,y", aggregate: true, reject: true},
		{name: "exact names only", dataTables: "v,t", authTables: "v,T,tt,x", reject: true},
		{name: "only reordered", dataTables: "v,t", authTables: "t,v", reject: true},
		{name: "first private edge in nested view", dataTables: "v,n", authTables: "v,n,t,x", nestedPrivate: true, reject: true, batch: true},
		{name: "leaf replaced before aggregate fallback", dataTables: "v,t", authTables: "v,t,x", aggregate: true, replace: true, reject: true, batch: true},
		{name: "unreferenced view redefined", dataTables: "v,t,n", authTables: "v,t,n,x", redefine: true, reject: true, batch: true},
		{name: "missing old object", dataTables: "v,t", authTables: "v,t,x", missing: true, reject: true, batch: true},
		{name: "duplicate old object", dataTables: "v,t", authTables: "v,t,x", duplicate: true, reject: true, batch: true},
		{name: "view select revoked", dataTables: "v,t", authTables: "v,t,x", denyView: true, reject: true},
		{name: "table select revoked", dataTables: "v,t", authTables: "v,t,x", denyTable: true, batch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dc, ac := pvNewAuthCatalog(t), pvNewAuthCatalog(t)
			dc.tables, ac.tables = tc.dataTables, tc.authTables
			definition := `{"Stmt":"create view v as select k from t","DefaultDatabase":"src"}`
			if tc.aggregate {
				definition = `{"Stmt":"create view v as select sum(k) as k from t","DefaultDatabase":"src"}`
			}
			if tc.nestedPrivate {
				definition = `{"Stmt":"create view v as select k from n","DefaultDatabase":"src"}`
			}
			if tc.redefine {
				ac.nested.ViewSql.View = `{"Stmt":"create view n as select 0 as k","DefaultDatabase":"src"}`
			}
			ac.noLeaf, ac.duplicateLeaf = tc.missing, tc.duplicate
			dc.root.ViewSql.View, ac.root.ViewSql.View = definition, definition
			dc.leaf.Cols = []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(types.T_int64)}}}
			if tc.replace {
				ac.leaf.TblId++
			}
			ac.allowEntry = !tc.denyView
			ctx := defines.AttachAccountId(t.Context(), pvSubscriber)
			ses := &Session{}
			ses.SetTenantInfo(dc.tenant)
			d := &pvTestTxn{ts: timestamp.Timestamp{PhysicalTime: 100}}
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
				ref:             &plan.ObjectRef{SchemaName: "src", SubscriptionName: "sub", ObjName: "v", Obj: 71, PubInfo: &plan.PubInfo{TenantId: int32(pvPublisher)}},
				def:             dc.root,
				leaf:            dc.leaf,
			}
			if tc.localOutside {
				comp.local = &plan.TableDef{Name: "t", DbName: "src", DbId: 54, TblId: 74, LogicalId: 174, TableType: catalog.SystemOrdinaryRel,
					Cols: []*plan.ColDef{{Name: "k", Typ: plan.Type{Id: int32(types.T_int64)}}}}
			}
			query := "select k from sub.v"
			if tc.localOutside {
				query = "select v.k from sub.v cross join src.t"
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
				return runPublishedViewAuthorization(ctx, ses, ab, a, source, func(auth *publishedViewAuth, root *publishedViewAuthEdge) error {
					return bind(plan2.PublishedViewBindingMapping{}, publishedViewBindingAccess(auth, root))
				})
			})
			require.True(t, ab.closed)
			require.Equal(t, timestamp.Timestamp{PhysicalTime: 100}, d.SnapshotTS())
			if tc.reject {
				require.ErrorContains(t, err, "published view source authorization failed")
				require.Nil(t, bound)
				require.Equal(t, []string{"sub.v"}, comp.lookups, "no ordinary fallback")
				if tc.nestedPrivate {
					require.Equal(t, []string{"n"}, opened, "only the named edge may open")
				} else {
					require.Empty(t, opened)
				}
			} else {
				require.NoError(t, err)
			}
			for _, calls := range [][]string{db.calls, ab.calls} {
				var batches []string
				for _, sql := range calls {
					if _, names, ok := strings.Cut(sql, " and relname in ("); ok {
						batches = append(batches, strings.TrimSuffix(names, ")"))
					}
				}
				if tc.batch {
					names := map[string]string{"v,t": "'t','v'", "v,t,n": "'n','t','v'", "v,n": "'n','v'"}
					require.Equal(t, []string{names[dc.tables]}, batches)
				} else {
					require.Empty(t, batches)
				}
			}
			if tc.reject {
				return
			}
			wantLookups := []string{"sub.v", "sub.t"}
			if tc.localOutside {
				wantLookups = append(wantLookups, "src.t")
				var localScan bool
				for _, node := range bound.Plan.GetQuery().Nodes {
					ref := node.GetObjRef()
					localScan = localScan || node.NodeType == plan.Node_TABLE_SCAN && ref.GetObj() == int64(comp.local.TblId) && ref.GetPubInfo() == nil
				}
				require.True(t, localScan)
			}
			require.Equal(t, wantLookups, comp.lookups)
			require.Empty(t, bound.Requirements)
			var publicScan bool
			for _, node := range bound.Plan.GetQuery().Nodes {
				ref := node.GetObjRef()
				publicScan = publicScan || node.NodeType == plan.Node_TABLE_SCAN && ref.GetObj() == int64(dc.leaf.TblId) && ref.GetSubscriptionName() == "sub"
			}
			require.True(t, publicScan, "ordinary scan must retain D's leaf and subscription alias")
			require.False(t, checkNodeCanCache(bound.Plan), "a statement must not reuse this authorization snapshot")
			require.Equal(t, []string{"k"}, bound.Plan.GetQuery().Headings)
			// Use the ordinary plan privilege evaluator, including its base-table
			// check on the subscriber alias, not a protected edge grant.
			ordinary := &pvAuthExec{query: func(account uint32, sql string) (*MysqlResultSet, error) {
				require.Equal(t, pvSubscriber, account)
				switch {
				case strings.HasPrefix(sql, "select viewdef, owner"):
					require.Contains(t, sql, "reldatabase = 'sub'")
					return pvRow(definition, int64(7)), nil
				case strings.Contains(sql, `obj_type = "table"`) || strings.Contains(sql, "obj_type = 'table'"):
					if !tc.denyTable && (strings.Contains(sql, "'sub'") || tc.localOutside && strings.Contains(sql, "'src'")) &&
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
			require.Equal(t, !tc.denyTable, allowed)
		})
	}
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
		{name: "wildcard", change: func(c *pvAuthCatalog, _ *pvAuthExec) { c.tables = "*" }},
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
