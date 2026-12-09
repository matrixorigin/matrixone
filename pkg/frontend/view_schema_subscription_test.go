// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// This directory fixture supplies publication entry metadata explicitly; its
// mocked databases have no mo_subs/mo_pubs SQL catalog. Source lookup remains
// the real frontend adapter. The native fixture separately proves entry routing.
type viewSchemaPublishedRootFixture struct{ *viewSchemaCompilerContext }

func (c *viewSchemaPublishedRootFixture) BindPublishedView(_ *pb.ObjectRef, _ *pb.TableDef, _ *plan.Snapshot, _ int64, _ *pb.SubscriptionMeta) (*pb.SubscriptionMeta, plan.PublishedViewSource, error) {
	return &pb.SubscriptionMeta{AccountId: 23, SubName: "sub", DbName: "pub", Tables: "*"}, nil, nil
}

func (c *viewSchemaPublishedRootFixture) ResolveViewSchemaRoot(database, name string, snapshot *plan.Snapshot) (*pb.ObjectRef, *pb.TableDef, error) {
	if database != "sub" || c.GetQueryingSubscription() != nil {
		return nil, nil, fmt.Errorf("entry root must resolve subscriber alias without inherited subscription")
	}
	obj, def, err := c.viewSchemaCompilerContext.Resolve("pub", name, snapshot, nil)
	if err == nil && obj != nil {
		obj = plan.DeepCopyObjectRef(obj)
		obj.PubInfo = &pb.PubInfo{TenantId: 23}
		obj.SubscriptionName = "sub"
	}
	return obj, def, err
}

type viewSchemaEntryFixtureProvider func(context.Context) (*plan.ViewSchemaBinding, error)

func (p viewSchemaEntryFixtureProvider) OpenViewSchemaBinding(ctx context.Context) (*plan.ViewSchemaBinding, error) {
	return p(ctx)
}

func TestPublishedViewPrivateSource(t *testing.T) {
	f := newViewSchemaOwnedFixture(t)
	ctrl := gomock.NewController(t)
	storage := mock_frontend.NewMockEngine(ctrl)
	f.session.txnHandler.storage = storage
	f.session.respr = &NullResp{database: "binding_db"}
	publisher := &pb.SubscriptionMeta{AccountId: 23, SubName: "sub", DbName: "pub", Tables: "v"}
	obj := &pb.ObjectRef{SchemaName: "pub", ObjName: "v", SubscriptionName: "sub", PubInfo: &pb.PubInfo{TenantId: 23}}
	view := func(sql string, deps []plan.ViewDependency) *pb.TableDef {
		encoded, err := json.Marshal(plan.ViewData{Stmt: "create view v as " + sql, DefaultDatabase: "pub", Dependencies: deps})
		require.NoError(t, err)
		return &pb.TableDef{Name: "v", TableType: catalog.SystemViewRel, ViewSql: &pb.ViewDef{View: string(encoded)}}
	}
	pubDB := mock_frontend.NewMockDatabase(ctrl)
	base := mock_frontend.NewMockRelation(ctrl)
	storage.EXPECT().Database(gomock.Any(), "pub", f.op).DoAndReturn(func(ctx context.Context, _ string, _ TxnOperator) (engine.Database, error) {
		account, err := defines.GetAccountId(ctx)
		require.NoError(t, err)
		require.Equal(t, uint32(23), account)
		return pubDB, nil
	}).Times(3)
	pubDB.EXPECT().Relation(gomock.Any(), "base", gomock.Any()).Return(base, nil).Times(3)
	base.EXPECT().GetTableID(gomock.Any()).Return(uint64(70)).Times(3)
	base.EXPECT().GetTableDef(gomock.Any()).Return(&pb.TableDef{Name: "base", DbName: "pub", TblId: 70, TableType: catalog.SystemOrdinaryRel})
	base.EXPECT().GetTableDef(gomock.Any()).Return(&pb.TableDef{Name: "base", DbName: "pub", TblId: 70, TableType: catalog.SystemExternalRel})
	base.EXPECT().GetTableDef(gomock.Any()).Return(&pb.TableDef{Name: "base", DbName: "pub", TblId: 70, TableType: catalog.SystemIndexRel})
	def := view("select id from base", nil)
	sub, resolve, err := f.parent.BindPublishedView(obj, def, nil, 1, publisher)
	require.NoError(t, err)
	require.Same(t, publisher, sub)
	require.Equal(t, "v", sub.Tables)
	ref, table, physicalAccount, err := resolve("pub", "base", nil)
	require.NoError(t, err)
	require.Equal(t, uint32(23), physicalAccount)
	require.Equal(t, uint64(70), table.TblId)
	require.Equal(t, int32(23), ref.GetPubInfo().GetTenantId())
	require.Equal(t, "sub", ref.SubscriptionName)
	_, _, _, err = resolve("pub", "base", nil)
	require.Error(t, err, "private physical relation is no longer ordinary")
	_, _, _, err = resolve("pub", "other", nil)
	require.Error(t, err, "non-dependency is not opened")
	_, _, _, err = resolve("elsewhere", "base", nil)
	require.Error(t, err, "same relation name does not authorize another database")
	require.Nil(t, f.parent.GetQueryingSubscription())
	_, _, err = f.parent.BindPublishedView(obj, view("select id from pub.base", nil), nil, 1, publisher)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "%v", err)
	_, _, err = f.parent.BindPublishedView(obj, view("select id from elsewhere.base", nil), nil, 1, publisher)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "%v", err)
	_, _, err = f.parent.BindPublishedView(obj, view("select id from base", []plan.ViewDependency{{AccountID: 99, DatabaseName: "pub", RelationName: "base"}}), nil, 1, publisher)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), "%v", err)
	badSub := &pb.SubscriptionMeta{AccountId: 24, SubName: "sub", DbName: "pub", Tables: "v"}
	_, _, err = f.parent.BindPublishedView(obj, def, nil, 1, badSub)
	require.Error(t, err)
	publisher.Tables = "base,v"
	_, resolve, err = f.parent.BindPublishedView(obj, def, nil, 1, publisher)
	require.NoError(t, err)
	_, _, _, err = resolve("pub", "base", nil)
	require.Error(t, err, "explicitly listed objects still need index admission")
	publisher.Tables = "*"
	_, resolve, err = f.parent.BindPublishedView(obj, def, nil, 1, publisher)
	require.NoError(t, err)
	require.Nil(t, resolve, "database-level publications retain their existing resolution")
}

func TestPublishedViewRelationReadSnapshot(t *testing.T) {
	f := newViewSchemaOwnedFixture(t)
	current := timestamp.Timestamp{PhysicalTime: 100}
	prior := timestamp.Timestamp{PhysicalTime: 90}
	f.op.SetSnapshotTS(current)
	other := &pb.SnapshotTenant{TenantID: 19}
	for _, tc := range []struct {
		name       string
		snapshot   *pb.Snapshot
		wantTS     timestamp.Timestamp
		wantTenant uint32
	}{
		{"current", nil, current, 7},
		{"same time", &pb.Snapshot{TS: &current, Tenant: other}, current, 7},
		{"historical caller", &pb.Snapshot{TS: &prior}, prior, 7},
		{"historical target", &pb.Snapshot{TS: &prior, Tenant: other}, prior, 19},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, txn, historical := relationReadSnapshot(f.ctx, f.op, tc.snapshot)
			require.Equal(t, tc.wantTS, txn.Txn().SnapshotTS)
			require.Equal(t, tc.wantTS.Less(current), historical)
			account, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.wantTenant, account)
			require.Equal(t, current, f.op.Txn().SnapshotTS)
		})
	}
}

func TestViewSchemaSubscriptionCrossDatabaseDescribe(t *testing.T) {
	for _, nested := range []bool{false, true} {
		for _, historical := range []bool{false, true} {
			for _, reuseRequest := range []bool{false, true} {
				t.Run(fmt.Sprintf("nested=%t/history=%t/reuse=%t", nested, historical, reuseRequest), func(t *testing.T) {
					f := newViewSchemaOwnedFixture(t)
					f.op.SetSnapshotTS(timestamp.Timestamp{PhysicalTime: 100})
					parentSub := &pb.SubscriptionMeta{AccountId: 23, SubName: "sub", DbName: "pub", Tables: "*"}
					f.parent.SetQueryingSubscription(parentSub)
					ctrl := gomock.NewController(t)
					storage := mock_frontend.NewMockEngine(ctrl)
					f.session.txnHandler.storage = storage
					f.session.respr = &NullResp{database: "binding_db"}
					f.session.pool = f.proc.Mp()
					previousPU := getPuIfPresent(f.session.GetService())
					sv := &config.FrontendParameters{}
					sv.SetDefaultValues()
					setPu(f.session.GetService(), config.NewParameterUnit(sv, storage, nil, nil))
					t.Cleanup(func() { setPu(f.session.GetService(), previousPU) })
					lower := int64(1)
					viewDef := func(name, database, query string, id uint64) *pb.TableDef {
						encoded, err := json.Marshal(plan.ViewData{Stmt: "create view " + database + "." + name + " as " + query,
							DefaultDatabase: "", LowerCaseTableNames: &lower})
						require.NoError(t, err)
						return &pb.TableDef{Name: name, DbName: database, TblId: id, Version: 3, TableType: catalog.SystemViewRel,
							ViewSql: &pb.ViewDef{View: string(encoded)}}
					}
					query := "select x from other.source"
					if nested {
						query = "select x from other.inner_v"
					}
					defs := map[string]*pb.TableDef{
						"pub.published_v": viewDef("published_v", "pub", query, 100),
						"other.inner_v":   viewDef("inner_v", "other", "select x from other.source", 101),
						"other.source":    {Name: "source", DbName: "other", TblId: 99, Version: 3, Cols: []*pb.ColDef{{Name: "x", Typ: pb.Type{Id: int32(types.T_int64)}}}},
					}
					var sourceReads []uint32
					for _, dbName := range []string{"pub", "other"} {
						database := mock_frontend.NewMockDatabase(ctrl)
						database.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
						database.EXPECT().GetDatabaseId(gomock.Any()).Return("8").AnyTimes()
						storage.EXPECT().Database(gomock.Any(), dbName, gomock.Any()).Return(database, nil).AnyTimes()
						for key, def := range defs {
							if def.DbName != dbName {
								continue
							}
							relation := mock_frontend.NewMockRelation(ctrl)
							database.EXPECT().Relation(gomock.Any(), def.Name, gomock.Any()).Return(relation, nil).AnyTimes()
							relation.EXPECT().GetTableID(gomock.Any()).Return(def.TblId).AnyTimes()
							relation.EXPECT().GetTableDef(gomock.Any()).DoAndReturn(func(ctx context.Context) *pb.TableDef {
								if key == "other.source" {
									account, err := defines.GetAccountId(ctx)
									require.NoError(t, err)
									sourceReads = append(sourceReads, account)
									if account != 23 {
										return &pb.TableDef{Name: "source", DbName: "other", TblId: 13,
											Cols: []*pb.ColDef{{Name: "x", Typ: pb.Type{Id: int32(types.T_varchar)}}}}
									}
								}
								return def
							}).AnyTimes()
						}
					}
					provider := &viewSchemaProvider{parent: f.parent, authorize: func(ctx context.Context, _, _ string, _ *plan.Snapshot) error {
						account, err := defines.GetAccountId(ctx)
						require.NoError(t, err)
						require.Equal(t, uint32(7), account, "root authorization remains subscriber-owned")
						return nil
					}}
					var snapshot *plan.Snapshot
					if historical {
						snapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 50}, Tenant: &pb.SnapshotTenant{TenantID: 7}}
					}
					beforeSnapshot := plan.DeepCopySnapshot(snapshot)
					entryProvider := viewSchemaEntryFixtureProvider(func(ctx context.Context) (*plan.ViewSchemaBinding, error) {
						binding, err := provider.OpenViewSchemaBinding(ctx)
						if err == nil {
							binding.Compiler = &viewSchemaPublishedRootFixture{viewSchemaCompilerContext: binding.Compiler.(*viewSchemaCompilerContext)}
						}
						return binding, err
					})
					r := plan.NewViewSchemaRequest(f.ctx, entryProvider)
					t.Cleanup(r.Close)
					for i := 0; i < 2; i++ {
						if i == 1 && !reuseRequest {
							r.Close()
							r = plan.NewViewSchemaRequest(f.ctx, entryProvider)
							t.Cleanup(r.Close)
						}
						result, err := r.Describe("sub", "published_v", snapshot)
						if result != nil {
							t.Cleanup(result.Release)
						}
						require.NoError(t, err)
						columns, err := result.Columns()
						require.NoError(t, err)
						require.Equal(t, int32(types.T_int64), columns[0].Typ.Id)
						dependencies, err := result.Dependencies()
						require.NoError(t, err)
						found := false
						for _, dep := range dependencies {
							if dep.RelationName == "source" || dep.RelationName == "inner_v" {
								require.Equal(t, uint32(23), dep.AccountID)
								require.Equal(t, "other", dep.DatabaseName)
								found = found || dep.RelationName == "source"
							}
						}
						require.True(t, found)
						result.Release()
						require.Same(t, parentSub, f.parent.GetQueryingSubscription())
						require.Equal(t, beforeSnapshot, snapshot)
					}
					require.NotEmpty(t, sourceReads)
					for _, account := range sourceReads {
						require.Equal(t, uint32(23), account)
					}
				})
			}
		}
	}
}
