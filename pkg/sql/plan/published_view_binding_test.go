// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

type publishedViewTestCompiler struct {
	*viewSchemaTestCompiler
	t          *testing.T
	meta       *SubscriptionMeta
	filterMeta *SubscriptionMeta
	reads      []string
	rootSource PublishedViewSource
}

func newPublishedViewTestCompiler(t *testing.T, f *viewSchemaTestFixture) *publishedViewTestCompiler {
	t.Helper()
	c := &publishedViewTestCompiler{viewSchemaTestCompiler: f.compiler, t: t,
		meta: &SubscriptionMeta{AccountId: 17, DbName: "tpch", SubName: "sub", Tables: "root_v"}}
	root := c.objects["root_v"]
	root.PubInfo, root.SubscriptionName = &planpb.PubInfo{TenantId: c.meta.AccountId}, c.meta.SubName
	f.compiler.DatabaseExistsFunc = func(database string, _ *Snapshot) bool { return database == "sub" || database == "tpch" }
	f.compiler.resolveCatalog = func(database, name string, _ *Snapshot, _ *TableResolution) (*ObjectRef, *TableDef, error) {
		if database == c.meta.SubName && name == "root_v" {
			return root, c.tables[name], nil
		}
		return nil, nil, nil
	}
	return c
}

func (c *publishedViewTestCompiler) BindPublishedView(obj *ObjectRef, _ *TableDef, _ *Snapshot, _ int64, inherited *SubscriptionMeta) (*SubscriptionMeta, PublishedViewSource, error) {
	sub := c.meta
	want := "middle_v"
	if obj.ObjName == "filter_v" {
		require.Nil(c.t, inherited)
		sub = c.filterMeta
		require.NotNil(c.t, sub)
		require.Equal(c.t, sub.SubName, obj.SubscriptionName)
		require.Equal(c.t, sub.AccountId, obj.GetPubInfo().GetTenantId())
		want = "nation"
	} else if obj.ObjName == "middle_v" {
		require.Same(c.t, c.meta, inherited)
		want = "nation"
	} else {
		require.Equal(c.t, "root_v", obj.ObjName)
		require.Nil(c.t, inherited)
		if c.rootSource != nil {
			return sub, c.rootSource, nil
		}
	}
	if sub.Tables == "*" {
		return sub, nil, nil
	}
	return sub, func(database, name string, _ *Snapshot) (*ObjectRef, *TableDef, uint32, error) {
		c.reads = append(c.reads, name)
		require.Equal(c.t, sub.DbName, database)
		require.Equal(c.t, want, name)
		require.Same(c.t, sub, c.GetQueryingSubscription())
		ref := DeepCopyObjectRef(c.objects[name])
		ref.SchemaName, ref.SubscriptionName, ref.PubInfo = sub.DbName, sub.SubName, &planpb.PubInfo{TenantId: sub.AccountId}
		return ref, c.tables[name], uint32(sub.AccountId), nil
	}, nil
}

func (c *publishedViewTestCompiler) NewViewDescriptionCompilerContext(context.Context) (CompilerContext, func(), error) {
	child := &viewSchemaTestCompiler{MockCompilerContext: c.MockCompilerContext, lower: c.lower}
	return &publishedViewTestCompiler{viewSchemaTestCompiler: child, t: c.t, meta: c.meta}, func() {}, nil
}

func TestPublishedViewDescriptionRecordsPrivateDependencies(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	f.addView(t, "middle_v", "select n_nationkey as k from nation")
	root := f.addView(t, "root_v", "select k from middle_v")
	compiler := newPublishedViewTestCompiler(t, f)
	obj := f.compiler.objects["root_v"]
	columns, refs, _, err := describeViewForMetadata(compiler, root, obj, 17)
	require.NoError(t, err)
	require.Len(t, columns, 1)
	require.Equal(t, "k", columns[0].Name)
	require.Len(t, refs, 2)
	for i, name := range []string{"middle_v", "nation"} {
		require.Equal(t, name, refs[i].ObjName)
		require.EqualValues(t, f.compiler.tables[name].TblId, refs[i].Obj)
		require.Equal(t, "sub", refs[i].SubscriptionName)
		require.EqualValues(t, 17, refs[i].GetPubInfo().GetTenantId())
	}
	require.Nil(t, compiler.GetQueryingSubscription())
}

type publishedViewProbeCompiler struct {
	*publishedViewTestCompiler
	probes []string
}

func (c *publishedViewProbeCompiler) GetSubscriptionMeta(database string, snapshot *Snapshot) (*SubscriptionMeta, error) {
	c.probes = append(c.probes, database)
	return c.publishedViewTestCompiler.GetSubscriptionMeta(database, snapshot)
}

func TestQueryPublicationProbeSkipsAdmittedViewSources(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	f.addView(t, "middle_v", "select n_nationkey as k from nation")
	f.addView(t, "root_v", "select k from middle_v")
	compiler := &publishedViewProbeCompiler{publishedViewTestCompiler: newPublishedViewTestCompiler(t, f)}
	query, err := mysql.Parse(t.Context(), "select k from sub.root_v", 1)
	require.NoError(t, err)
	defer query[0].Free()

	built, err := BuildPlan(compiler, query[0], false, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"sub"}, compiler.probes)
	require.Equal(t, []string{"middle_v", "nation"}, compiler.reads)
	require.Empty(t, built.GetQuery().GetQueryPublicationReferences())
	require.Nil(t, compiler.GetQueryingSubscription())
}

func TestPublishedViewDatabaseDescriptionInheritsSubscriptionWithoutPrivateResolver(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	f.addView(t, "middle_v", "select n_nationkey as k from nation")
	root := f.addView(t, "root_v", "select k from middle_v")
	compiler := newPublishedViewTestCompiler(t, f)
	compiler.meta.Tables = "*"
	f.compiler.resolveCatalog = func(db, name string, _ *Snapshot, _ *TableResolution) (*ObjectRef, *TableDef, error) {
		require.Equal(t, "tpch", db)
		require.Contains(t, []string{"middle_v", "nation"}, name)
		obj := DeepCopyObjectRef(compiler.objects[name])
		obj.SchemaName = db
		if name == "middle_v" {
			obj.PubInfo = &planpb.PubInfo{TenantId: compiler.meta.AccountId}
			obj.SubscriptionName = compiler.meta.SubName
		}
		return obj, compiler.tables[name], nil
	}
	columns, refs, _, err := describeViewForMetadata(compiler, root, compiler.objects["root_v"], 17)
	require.NoError(t, err)
	require.Len(t, columns, 1)
	require.Equal(t, "k", columns[0].Name)
	require.Len(t, refs, 2)
	require.Nil(t, compiler.GetQueryingSubscription())
}

func TestPrepareViewDDLCollectsBoundPublicationDependencies(t *testing.T) {
	for _, verb := range []string{"create", "alter"} {
		t.Run(verb, func(t *testing.T) {
			f := newViewSchemaTestFixture(t)
			f.addView(t, "middle_v", "select n_nationkey as k from nation")
			f.addView(t, "root_v", "select k from middle_v")
			if verb == "alter" {
				f.addView(t, "target_v", "select 0 as k")
			}
			compiler := newPublishedViewTestCompiler(t, f)
			resolve := f.compiler.resolveCatalog
			f.compiler.resolveCatalog = func(db, name string, snapshot *Snapshot, output *TableResolution) (*ObjectRef, *TableDef, error) {
				if db == "tpch" && name == "target_v" {
					return compiler.objects[name], compiler.tables[name], nil
				}
				return resolve(db, name, snapshot, output)
			}
			f.compiler.rootSQL = verb + " view tpch.target_v as select k from sub.root_v"
			statements, err := mysql.Parse(t.Context(), "prepare p from '"+f.compiler.rootSQL+"'", 1)
			require.NoError(t, err)
			defer statements[0].Free()
			p, err := BuildPlan(compiler, statements[0], false, nil)
			require.NoError(t, err)
			refs := make(map[string]*ObjectRef)
			for _, ref := range p.GetDcl().GetPrepare().GetSchemas() {
				require.NotContains(t, refs, ref.ObjName)
				refs[ref.ObjName] = ref
			}
			require.Len(t, refs, 4)
			for _, name := range []string{"root_v", "middle_v", "nation"} {
				ref := refs[name]
				require.NotNil(t, ref)
				require.EqualValues(t, compiler.tables[name].TblId, ref.Obj)
				require.Equal(t, "sub", ref.SubscriptionName)
				require.Equal(t, compiler.meta.AccountId, ref.GetPubInfo().GetTenantId())
			}
			target := refs["target_v"]
			require.NotNil(t, target)
			require.EqualValues(t, 7, target.Db)
			require.Nil(t, target.PubInfo)
			if verb == "create" {
				require.Zero(t, target.Obj)
			} else {
				require.EqualValues(t, compiler.tables["target_v"].TblId, target.Obj)
			}
			require.Nil(t, compiler.GetQueryingSubscription())
		})
	}
}

func TestPublishedViewBindingRewritesSubscriberSystemSource(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	f.addView(t, "root_v", "select s.n_nationkey as k from information_schema.schemata s join nation n on s.n_nationkey = n.n_nationkey")
	compiler := newPublishedViewTestCompiler(t, f)
	systemRef := &ObjectRef{Obj: 9021, SchemaName: "information_schema", ObjName: "schemata"}
	f.compiler.DatabaseExistsFunc = func(db string, _ *Snapshot) bool {
		return db == "sub" || db == "tpch" || db == systemRef.SchemaName
	}
	systemDef := CloneTableDefForPlan(compiler.tables["nation"], true)
	systemDef.Name, systemDef.TblId = systemRef.ObjName, uint64(systemRef.Obj)
	compiler.rootSource = func(db, name string, _ *Snapshot) (*ObjectRef, *TableDef, uint32, error) {
		require.Same(t, compiler.meta, compiler.GetQueryingSubscription())
		compiler.reads = append(compiler.reads, db+"."+name)
		if db == systemRef.SchemaName && name == systemRef.ObjName {
			return systemRef, systemDef, 9, nil
		}
		require.Equal(t, "tpch", db)
		require.Equal(t, "nation", name)
		ref := DeepCopyObjectRef(compiler.objects[name])
		ref.SchemaName, ref.SubscriptionName, ref.PubInfo = db, "sub", &planpb.PubInfo{TenantId: 17}
		return ref, compiler.tables[name], 17, nil
	}
	resolve := f.compiler.resolveCatalog
	var ordinaryReads int
	f.compiler.resolveCatalog = func(db, name string, snap *Snapshot, out *TableResolution) (*ObjectRef, *TableDef, error) {
		if db == systemRef.SchemaName && name == systemRef.ObjName {
			require.Nil(t, compiler.GetQueryingSubscription())
			ordinaryReads++
			return systemRef, systemDef, nil
		}
		return resolve(db, name, snap, out)
	}
	query, err := mysql.Parse(t.Context(), "select k from sub.root_v", 1)
	require.NoError(t, err)
	defer query[0].Free()
	layer, err := mysql.Parse(t.Context(), "select * from information_schema.schemata where n_nationkey = 2", 1)
	require.NoError(t, err)
	defer layer[0].Free()
	stmt := query[0].(*tree.Select)
	stmt.RewriteOption = &tree.RewriteOption{Rewrites: map[string][]*tree.Rewrite{
		rewriteTableKey(systemRef.SchemaName, systemRef.ObjName, 1): {{Stmt: layer[0].(*tree.Select)}},
	}}
	p, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	require.True(t, p.GetQuery().GetHasTableRewrite())
	require.Equal(t, []string{"information_schema.schemata", "tpch.nation"}, compiler.reads)
	require.Equal(t, 1, ordinaryReads)
	require.Nil(t, compiler.GetQueryingSubscription())
}

func TestPublishedViewBindingAppliesExplicitIcebergRef(t *testing.T) {
	f := newViewSchemaTestFixture(t)
	f.addView(t, "root_v", "select id from gold_orders for iceberg ref 'audit'")
	compiler := newPublishedViewTestCompiler(t, f)
	compiler.meta.Tables = "root_v,gold_orders"
	iceberg := newIcebergTestCompilerContext(t, nil)
	compiler.rootSource = func(db, name string, _ *Snapshot) (*ObjectRef, *TableDef, uint32, error) {
		require.Equal(t, "tpch", db)
		require.Equal(t, "gold_orders", name)
		ref := DeepCopyObjectRef(iceberg.objects[name])
		ref.SchemaName, ref.SubscriptionName, ref.PubInfo = db, "sub", &planpb.PubInfo{TenantId: 17}
		return ref, iceberg.tables[name], 17, nil
	}
	p, err := buildIcebergTestPlan(t, compiler, "select id from sub.root_v")
	require.NoError(t, err)
	scan := requireIcebergScan(t, p)
	require.Equal(t, "audit", scan.Ref)
	require.EqualValues(t, 4242, scan.MappingId)
	for _, n := range p.GetQuery().GetNodes() {
		if n.GetExternScan().GetIcebergScan() == scan {
			require.Equal(t, "sub", n.GetObjRef().GetSubscriptionName())
			require.EqualValues(t, 17, n.GetObjRef().GetPubInfo().GetTenantId())
			require.Len(t, n.GetViewPath(), 1)
		}
	}
}

func TestPublishedViewBindingKeepsOuterRewriteSeparate(t *testing.T) {
	for _, tc := range []struct {
		name, table, rewrite string
	}{
		{"unrelated", "unrelated", "select 0 as k"},
		{"private_target", "middle_v", "select 0 as k"},
		{"explicit_target", "nation", "select * from nation where n_nationkey = 2"},
		{"explicit_target_with_other_subscription", "nation", "select n.* from nation n join sub_filter.filter_v f on n.n_nationkey = f.k"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newViewSchemaTestFixture(t)
			f.addView(t, "middle_v", "select n_nationkey as k from nation")
			f.addView(t, "root_v", "select k from middle_v")
			compiler := newPublishedViewTestCompiler(t, f)
			query, err := mysql.Parse(t.Context(), "select k from sub.root_v", 1)
			require.NoError(t, err)
			defer query[0].Free()
			var ordinaryReads, filterReads int
			if tc.name == "explicit_target_with_other_subscription" {
				f.addView(t, "filter_v", "select n_nationkey as k from nation")
				compiler.filterMeta = &SubscriptionMeta{AccountId: 23, DbName: "tpch", SubName: "sub_filter", Tables: "filter_v"}
				f.compiler.DatabaseExistsFunc = func(db string, _ *Snapshot) bool {
					return db == "sub" || db == "tpch" || db == "sub_filter"
				}
			}
			if tc.table == "nation" {
				compiler.meta.Tables = "root_v,nation"
				resolve := f.compiler.resolveCatalog
				f.compiler.resolveCatalog = func(db, name string, snapshot *Snapshot, result *TableResolution) (*ObjectRef, *TableDef, error) {
					if db == "sub" && name == "nation" {
						ordinaryReads++
						require.Same(t, compiler.meta, compiler.GetQueryingSubscription())
						ref := DeepCopyObjectRef(compiler.objects[name])
						ref.SchemaName, ref.SubscriptionName, ref.PubInfo = "tpch", "sub", &planpb.PubInfo{TenantId: 17}
						return ref, compiler.tables[name], nil
					}
					if db == "sub_filter" && name == "filter_v" {
						filterReads++
						require.Same(t, compiler.meta, compiler.GetQueryingSubscription())
						ref := DeepCopyObjectRef(compiler.objects[name])
						ref.SubscriptionName, ref.PubInfo = "sub_filter", &planpb.PubInfo{TenantId: 23}
						return ref, compiler.tables[name], nil
					}
					return resolve(db, name, snapshot, result)
				}
			}
			layer, err := mysql.Parse(t.Context(), tc.rewrite, 1)
			require.NoError(t, err)
			defer layer[0].Free()
			stmt := query[0].(*tree.Select)
			stmt.RewriteOption = &tree.RewriteOption{Rewrites: map[string][]*tree.Rewrite{
				rewriteTableKey("tpch", tc.table, 1): {{Stmt: layer[0].(*tree.Select)}},
			}}
			p, err := BuildPlan(compiler, stmt, false, nil)
			switch tc.name {
			case "private_target":
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
				require.Nil(t, p)
				require.Equal(t, []string{"middle_v"}, compiler.reads)
			case "explicit_target", "explicit_target_with_other_subscription":
				require.NoError(t, err)
				require.True(t, p.GetQuery().GetHasTableRewrite())
				require.Equal(t, 1, ordinaryReads)
				scans := make(map[string]*Node)
				for _, node := range p.GetQuery().GetNodes() {
					if node.NodeType == planpb.Node_TABLE_SCAN {
						require.NotContains(t, scans, node.ObjRef.SubscriptionName)
						scans[node.ObjRef.SubscriptionName] = node
					}
				}
				scan := scans["sub"]
				require.NotNil(t, scan)
				require.EqualValues(t, 17, scan.ObjRef.GetPubInfo().GetTenantId())
				require.Len(t, scan.ViewPath, 2)
				if tc.name == "explicit_target_with_other_subscription" {
					require.Equal(t, 1, filterReads)
					require.Equal(t, []string{"middle_v", "nation"}, compiler.reads)
					require.Len(t, scans, 2)
					filter := scans["sub_filter"]
					require.NotNil(t, filter)
					require.EqualValues(t, 23, filter.ObjRef.GetPubInfo().GetTenantId())
					require.Len(t, filter.ViewPath, 3)
					require.Equal(t, scan.ViewPath, filter.ViewPath[:2])
					require.Equal(t, "filter_v", filter.ViewPath[2].ViewName)
					require.Equal(t, "sub_filter", filter.ViewPath[2].SubscriptionName)
				} else {
					require.Zero(t, filterReads)
					require.Equal(t, []string{"middle_v"}, compiler.reads)
					require.Len(t, scans, 1)
				}
			default:
				require.NoError(t, err)
				require.NotNil(t, p)
				require.Equal(t, []string{"middle_v", "nation"}, compiler.reads)
			}
			require.Nil(t, compiler.GetQueryingSubscription())
		})
	}
}
