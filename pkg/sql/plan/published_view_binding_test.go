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

package plan

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

type publishedViewBindingFixture struct {
	CompilerContext
	t                             *testing.T
	defs                          map[string]*TableDef
	public, private, stats, views []string
	named                         map[string]bool
	all                           bool
	lower                         int64
	authorization                 error
	context                       context.Context
	afterOpen                     func(*ObjectRef, *TableDef)
	localBase                     *TableDef
	optimizerHints                string
}

func newPublishedViewBindingFixture(t *testing.T) *publishedViewBindingFixture {
	f := &publishedViewBindingFixture{CompilerContext: NewMockOptimizer(false).CurrentContext(), t: t, defs: map[string]*TableDef{}, named: map[string]bool{"v": true}, lower: 1}
	f.defs["base"] = &TableDef{Name: "base", DbId: 17, DbName: "src", TblId: 43, LogicalId: 103, Version: 1, TableType: catalog.SystemOrdinaryRel, Cols: []*ColDef{f.col("k"), f.col("ok"), f.col("secret")}}
	f.view("inner_v", 42, "src", "create view src.inner_v as select k from src.base where ok = 1", "k")
	f.view("v", 41, "src", "create view src.v (n) as select k from inner_v", "n")
	return f
}

func (f *publishedViewBindingFixture) col(name string) *ColDef {
	return &ColDef{Name: name, Typ: Type{Id: int32(types.T_int64)}}
}

func (f *publishedViewBindingFixture) view(name string, id uint64, db, sql, col string) {
	b, err := json.Marshal(ViewData{DefaultDatabase: db, Stmt: sql})
	require.NoError(f.t, err)
	f.defs[name] = &TableDef{Name: name, DbName: "src", DbId: 17, TblId: id, LogicalId: id + 100, TableType: catalog.SystemViewRel, ViewSql: &pb.ViewDef{View: string(b)}, Cols: []*ColDef{f.col(col)}}
}

func (f *publishedViewBindingFixture) GetContext() context.Context {
	if f.context != nil {
		return f.context
	}
	return f.CompilerContext.GetContext()
}

func (f *publishedViewBindingFixture) GetLowerCaseTableNames() int64 { return f.lower }

func (f *publishedViewBindingFixture) DatabaseExists(name string, snapshot *Snapshot) bool {
	return name == "sub" || f.CompilerContext.DatabaseExists(name, snapshot)
}

func (f *publishedViewBindingFixture) GetSubscriptionMeta(db string, _ *Snapshot) (*SubscriptionMeta, error) {
	if db != "sub" {
		return nil, nil
	}
	var tables []string
	for name, named := range f.named {
		if named {
			tables = append(tables, name)
		}
	}
	if f.all {
		tables = []string{"*"}
	}
	return &SubscriptionMeta{Tables: strings.Join(tables, ","), SubName: "sub", DbName: "src", Name: "pub", AccountId: 29}, nil
}

func (f *publishedViewBindingFixture) object(name string) (*ObjectRef, *TableDef) {
	d := f.defs[name]
	if d == nil {
		return nil, nil
	}
	return &ObjectRef{ObjName: name, SchemaName: "src", SubscriptionName: "sub", PubInfo: &pb.PubInfo{TenantId: 29}, Obj: int64(d.TblId)}, CloneTableDefForPlan(d, true)
}

func (f *publishedViewBindingFixture) Resolve(db, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	f.public = append(f.public, db+"."+name)
	if db == "sub" {
		if !f.named[name] && !f.all {
			return nil, nil, nil
		}
		ref, def := f.object(name)
		return ref, def, nil
	}
	if db == "tpch" && name == "base" && f.localBase != nil {
		return &ObjectRef{SchemaName: db, ObjName: name, Obj: int64(f.localBase.TblId)}, CloneTableDefForPlan(f.localBase, true), nil
	}
	if db == "tpch" && name == "local_v" && f.defs[name] != nil {
		def := f.defs[name]
		return &ObjectRef{SchemaName: db, ObjName: name, Obj: int64(def.TblId)}, CloneTableDefForPlan(def, true), nil
	}
	return f.CompilerContext.Resolve(db, name, snapshot)
}

func (f *publishedViewBindingFixture) Stats(ref *ObjectRef, snap *Snapshot) (*statsinfo.StatsInfo, error) {
	f.stats = append(f.stats, ref.GetObjName())
	return f.CompilerContext.Stats(ref, snap)
}

func (f *publishedViewBindingFixture) ResolveVariable(name string, system, global bool) (interface{}, error) {
	if name == "optimizer_hints" && f.optimizerHints != "" {
		return f.optimizerHints, nil
	}
	return f.CompilerContext.ResolveVariable(name, system, global)
}

func (f *publishedViewBindingFixture) SetViews(views []string) { f.views = views }

func (f *publishedViewBindingFixture) access(parent string) PublishedViewBindingAccess {
	return PublishedViewBindingAccess{Named: func(name string) bool { return f.named[name] }, Resolve: func(ctx context.Context, name string) (*ObjectRef, *TableDef, PublishedViewBindingAccess, bool, error) {
		f.private = append(f.private, parent+"->"+name)
		ref, def := f.object(name)
		if def == nil {
			return nil, nil, PublishedViewBindingAccess{}, false, moerr.NewNoSuchTable(ctx, "src", name)
		}
		if f.afterOpen != nil {
			f.afterOpen(ref, def)
		}
		return ref, def, f.access(name), f.named[name], nil
	}}
}

func (f *publishedViewBindingFixture) build(sql string, paired bool) (*PublishedViewBindingPlan, error) {
	return f.buildWithPrepareMode(sql, paired, false)
}

func (f *publishedViewBindingFixture) buildWithPrepareMode(sql string, paired, prepare bool) (*PublishedViewBindingPlan, error) {
	stmt, err := mysql.ParseOne(f.GetContext(), sql, f.lower)
	require.NoError(f.t, err)
	defer stmt.Free()
	if !paired {
		p, err := BuildPlan(f, stmt, prepare)
		return &PublishedViewBindingPlan{Plan: p}, err
	}
	return BuildPublishedViewSelect(f, stmt.(*tree.Select), prepare, func(alias, name string, meta *SubscriptionMeta, ref *ObjectRef, def *TableDef, bind func(PublishedViewBindingMapping, PublishedViewBindingAccess) error) error {
		require.Equal(f.t, "sub", alias)
		require.Equal(f.t, "src", ref.SchemaName)
		if f.all {
			return nil
		}
		if f.authorization != nil {
			return f.authorization
		}
		return bind(PublishedViewBindingMapping{Subscriber: 5, AliasID: 71, Publication: "pub"}, f.access(name))
	})
}

func TestPublishedViewIntegerKeyBlockRange(t *testing.T) {
	for _, tc := range []struct {
		name, where, join, extra, hints string
		wantTable, leftKey              string
		repeat, prepare                 bool
	}{
		{name: "reordered left key", where: "v.left_key <= 7", wantTable: "base"},
		{name: "dotted key with same-name suffix", where: "v.left_key <= 7", wantTable: "base", leftKey: "p.k"},
		{name: "reversed comparison on right key", where: "7 > v.right_key", wantTable: "dim"},
		{name: "only one repeated occurrence", where: "v.left_key >= 7", wantTable: "base", repeat: true},
		{name: "non-key slot", where: "v.payload < 7"},
		{name: "non-integer comparison", where: "v.left_key < 7.5"},
		{name: "implicit string conversion", where: "v.left_key < '7'"},
		{name: "parameter", where: "v.left_key < ?", prepare: true},
		{name: "disabled", where: "v.left_key < 7", hints: "blockFilter=2"},
		{name: "outer join", where: "v.left_key < 7", join: "left join"},
		{name: "partial join condition", where: "v.left_key < 7", extra: " and b.secret + d.secret < 7"},
		{name: "partial sibling filter", where: "v.left_key < 7", extra: " and d.secret + 1 < 7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			f.optimizerHints = tc.hints
			f.defs["dim"] = CloneTableDefForPlan(f.defs["base"], true)
			f.defs["dim"].Name, f.defs["dim"].TblId, f.defs["dim"].LogicalId = "dim", 44, 104
			f.defs["dim"].Cols = []*ColDef{f.col("k"), f.col("ok"), f.col("secret")}
			for _, name := range []string{"base", "dim"} {
				def := f.defs[name]
				def.Cols[0].Primary = true
				def.Pkey = &pb.PrimaryKeyDef{PkeyColName: "k", Names: []string{"k"}}
			}
			leftKey := tc.leftKey
			if leftKey == "" {
				leftKey = "k"
			} else {
				def := f.defs["base"]
				def.Cols[0].Name = leftKey
				def.Pkey.PkeyColName, def.Pkey.Names[0] = leftKey, leftKey
				def.Cols = append(def.Cols, f.col("k"))
			}
			join := tc.join
			if join == "" {
				join = "join"
			}
			f.view("inner_v", 42, "src", "create view inner_v as select b.\x60"+leftKey+"\x60 as lk, d.k as rk, b.secret as val from base b "+
				join+" dim d on b.ok = d.ok"+tc.extra+" where b.ok < 100", "lk")
			f.defs["inner_v"].Cols = append(f.defs["inner_v"].Cols, f.col("rk"), f.col("val"))
			f.view("middle_v", 45, "src", "create view middle_v as select rk, val, lk from inner_v", "rk")
			f.defs["middle_v"].Cols = append(f.defs["middle_v"].Cols, f.col("val"), f.col("lk"))
			f.view("v", 41, "src", "create view v as select val as payload, lk as left_key, rk as right_key from middle_v", "payload")
			f.defs["v"].Cols = append(f.defs["v"].Cols, f.col("left_key"), f.col("right_key"))
			from := "sub.v v"
			if tc.repeat {
				from += " cross join sub.v other"
			}
			sql := "select count(*), sum(v.payload) from " + from + " where " + tc.where
			bound, err := f.buildWithPrepareMode(sql, true, tc.prepare)
			require.NoError(t, err)
			require.NotContains(t, f.stats, "base")
			require.NotContains(t, f.stats, "dim")
			q := bound.Plan.GetQuery()
			streams, err := ValidatePublishedViewStreams(f.GetContext(), q, bound.Requirements)
			require.NoError(t, err)
			wantOccurrences := 1
			if tc.repeat {
				wantOccurrences = 2
			}
			require.Len(t, bound.Requirements, 5*wantOccurrences)
			require.Len(t, streams.LiveScans, 2*wantOccurrences)

			var consumer *Node
			var predicate *Expr
			for _, n := range q.Nodes {
				if n.NodeType == pb.Node_FILTER && len(n.FilterList) == 1 && len(n.Children) == 1 {
					if _, live := streams.LiveConsumers[n.Children[0]]; live {
						require.Nil(t, predicate)
						consumer, predicate = q.Nodes[n.Children[0]], n.FilterList[0]
					}
				}
			}
			require.NotNil(t, predicate, "exact subscriber filter must remain")
			var filtered []string
			for _, id := range streams.LiveScans {
				scan := q.Nodes[id]
				if len(scan.BlockFilterList) == 0 {
					continue
				}
				filtered = append(filtered, scan.TableDef.Name)
				require.Len(t, scan.BlockFilterList, 1)
				rangeExpr := scan.BlockFilterList[0]
				require.Equal(t, predicate.GetF().GetFunc(), rangeExpr.GetF().GetFunc())
				require.Len(t, rangeExpr.GetF().GetArgs(), 2)
				for _, leaf := range bound.Requirements {
					if leaf.Node == id {
						root := leaf
						for root.Parent >= 0 {
							root = bound.Requirements[root.Parent]
						}
						require.Same(t, consumer, q.Nodes[root.Consumer], "the range belongs to the filtered occurrence")
					}
				}
				var key *pb.ColRef
				for _, arg := range rangeExpr.GetF().Args {
					if ref := arg.GetCol(); ref != nil {
						require.Nil(t, key)
						key = ref
					} else {
						require.Equal(t, int64(7), arg.GetLit().GetI64Val())
					}
				}
				require.NotNil(t, key)
				require.Equal(t, int32(0), key.RelPos)
				wantKey := "k"
				if scan.TableDef.Name == "base" {
					wantKey = leftKey
				}
				require.Equal(t, wantKey, scan.TableDef.Cols[key.ColPos].Name)
				require.Equal(t, wantKey, ColRefColumnName(key))
				for _, rowFilter := range scan.FilterList {
					require.NotEqual(t, rangeExpr, rowFilter, "subscriber predicate must stay outside the definition")
				}
			}
			if tc.wantTable != "" {
				require.Equal(t, []string{tc.wantTable}, filtered)
			} else {
				require.Empty(t, filtered)
			}
		})
	}
}

type mixedPublicationBindingFixture struct {
	*publishedViewBindingFixture
	query       queryPublicationOptimizerContext
	queryProbes int
}

func (f *mixedPublicationBindingFixture) GetSubscriptionMeta(db string, snapshot *Snapshot) (*SubscriptionMeta, error) {
	if db == f.query.meta.SubName {
		f.queryProbes++
		return f.query.GetSubscriptionMeta(db, snapshot)
	}
	return f.publishedViewBindingFixture.GetSubscriptionMeta(db, snapshot)
}

func (f *mixedPublicationBindingFixture) ResolveQueryPublicationSource(meta *SubscriptionMeta, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	return f.query.ResolveQueryPublicationSource(meta, name, snapshot)
}

func TestPublishedViewAndQueryPublicationPreparedBinding(t *testing.T) {
	for _, tc := range []struct {
		name, sql         string
		query, view, push bool
		arguments         [][]byte
	}{
		{"QUERY only", "select id from src.export where id = ?", true, false, true, [][]byte{[]byte("7")}},
		{"VIEW only", "select n from sub.v where n = ?", false, true, false, [][]byte{[]byte("7")}},
		{"mixed with valid key", "select q.id, v.n from src.export q cross join sub.v v where q.id = ?", true, true, true, [][]byte{[]byte("7")}},
		{"mixed with invalid key", "select q.id, v.n from sub.v v cross join src.export q where q.id = ?", true, true, false, [][]byte{[]byte("2147483648")}},
		{"mixed with a pruned marker", "select q.id, v.n from (select id, ? as unused from src.export where id = ?) q cross join sub.v v", true, true, true, [][]byte{[]byte("2147483648"), []byte("7")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := newQueryPublicationOptimizerContext(t, "select id from sales.terms where amount > 2")
			// The subscriber's QUERY alias shadows the private view's source
			// database. Only the outer reference may probe that subscription.
			query.meta.SubName = "src"
			query.dbs["src"] = true
			f := &mixedPublicationBindingFixture{publishedViewBindingFixture: newPublishedViewBindingFixture(t), query: query}
			f.CompilerContext = query
			stmt := newQueryPublicationPrepareForTest(t, tc.sql)
			bindQueryPublicationPrepareArgsForTest(t, f, nil, tc.arguments...)
			var last *PublishedViewBindingPlan
			attempts := 0
			prepared, err := BuildPublishedViewPrepare(f, "q", stmt.Stmt.(*tree.Select), stmt.Parameters, func(candidate *tree.Select) (*PublishedViewBindingPlan, error) {
				attempts++
				f.queryProbes, f.private = 0, nil
				var bindErr error
				last, bindErr = BuildPublishedViewSelect(f, candidate, true, func(alias, name string, _ *SubscriptionMeta, _ *ObjectRef, _ *TableDef, bind func(PublishedViewBindingMapping, PublishedViewBindingAccess) error) error {
					require.Equal(t, "sub", alias)
					return bind(PublishedViewBindingMapping{Subscriber: 5, AliasID: 71, Publication: "pub"}, f.access(name))
				})
				return last, bindErr
			})
			require.NoError(t, err)
			control := prepared.GetDcl().GetPrepare()
			require.Len(t, control.GetParamTypes(), len(tc.arguments))
			require.Same(t, last.Plan, control.GetPlan())
			filters, scanFilters := queryPublicationFilterParamSlots(last.Plan)
			keySlot := int32(len(tc.arguments) - 1)
			require.Equal(t, tc.push, scanFilters[keySlot])
			refs := last.Plan.GetQuery().GetQueryPublicationReferences()
			if tc.query {
				require.Equal(t, map[int32]bool{keySlot: true}, filters)
				require.Len(t, refs, 1)
				require.Equal(t, "src", refs[0].GetSubscriptionName())
				require.Equal(t, "export", refs[0].GetPublicationName())
				require.Equal(t, 1, f.queryProbes)
			} else {
				require.Empty(t, refs)
				require.Zero(t, f.queryProbes)
			}
			if tc.view {
				require.Len(t, last.Requirements, 3)
				require.Equal(t, []string{"v->inner_v", "inner_v->base"}, f.private)
				_, err := ValidatePublishedViewStreams(f.GetContext(), last.Plan.GetQuery(), last.Requirements)
				require.NoError(t, err)
			} else {
				require.Empty(t, last.Requirements)
				require.Empty(t, f.private)
			}
			if tc.query && !tc.push {
				require.Greater(t, attempts, 1)
			}
		})
	}
}

func TestPublishedViewPublicFallbackRetainsIndependentQueryPublication(t *testing.T) {
	query := newQueryPublicationOptimizerContext(t, "select id from sales.terms")
	query.meta.SubName = "qsub"
	query.dbs["qsub"] = true
	f := &mixedPublicationBindingFixture{publishedViewBindingFixture: newPublishedViewBindingFixture(t), query: query}
	f.CompilerContext = query
	f.named["inner_v"] = true
	f.view("inner_v", 42, "src", "create view src.inner_v as select id as k from qsub.export", "k")
	stmt, err := mysql.ParseOne(t.Context(), "select n from sub.v", 1)
	require.NoError(t, err)
	defer stmt.Free()

	var checked []string
	bound, err := BuildPublishedViewSelect(f, stmt.(*tree.Select), false, func(alias, name string, _ *SubscriptionMeta, _ *ObjectRef, _ *TableDef, bind func(PublishedViewBindingMapping, PublishedViewBindingAccess) error) error {
		require.Equal(t, "sub", alias)
		require.Equal(t, "v", name)
		return bind(PublishedViewBindingMapping{Subscriber: 5, AliasID: 71, Publication: "pub"}, PublishedViewBindingAccess{
			CheckPublicDependency: func(_ context.Context, dep PublishedViewBoundRelation) error {
				checked = append(checked, dep.Schema+"."+dep.Name)
				if dep.Schema == "qsub" {
					require.Same(t, query.meta, dep.Meta)
					require.Nil(t, dep.Ref)
					require.Nil(t, dep.Def)
				}
				return nil
			},
			CheckPublicSiblings: func([]PublishedViewBoundRelation) error {
				t.Fatal("the QUERY dependency must not enter the ordinary sibling list")
				return nil
			},
		})
	})
	require.NoError(t, err)
	require.Equal(t, []string{"sub.inner_v", "qsub.export"}, checked)
	require.Empty(t, bound.Requirements)
	require.Empty(t, f.private)
	refs := bound.Plan.GetQuery().GetQueryPublicationReferences()
	require.Len(t, refs, 1)
	require.Equal(t, "qsub", refs[0].GetSubscriptionName())
	require.Equal(t, "export", refs[0].GetPublicationName())
	require.Len(t, refs[0].GetOriginViews(), 2)
}

func TestPublishedViewBindingPreparedNumericScalar(t *testing.T) {
	f := newPublishedViewBindingFixture(t)
	f.view("v", 41, "src", "create view src.v as select 1 + (select k from base) as n", "n")
	f.localBase = &TableDef{Name: "base", DbName: "tpch", TblId: 81, TableType: catalog.SystemOrdinaryRel,
		Cols: []*ColDef{{Name: "k", Typ: Type{Id: int32(types.T_varchar), Width: 32}}}}
	build := func(sql string, prepare bool) *Plan {
		t.Helper()
		f.public, f.private = nil, nil
		bound, err := f.buildWithPrepareMode(sql, true, prepare)
		require.NoError(t, err)
		require.NotEmpty(t, f.public)
		for _, name := range f.public {
			require.Equal(t, "sub.v", name, "only outer resolution may use the public resolver")
		}
		require.Equal(t, []string{"v->base"}, f.private)
		require.Len(t, bound.Requirements, 2)
		require.Equal(t, uint64(43), bound.Requirements[1].TableID)
		return bound.Plan
	}
	direct := GetResultColumnsFromPlan(build("select n from sub.v", false))
	prepared := GetResultColumnsFromPlan(build("select n from sub.v", true))
	require.Len(t, direct, 1)
	require.Len(t, prepared, 1)
	require.Equal(t, int32(types.T_int64), direct[0].Typ.Id)
	require.Equal(t, direct[0].Typ, prepared[0].Typ)

	outer := build("select n + ? from sub.v", true)
	params := collectUniquePlanParamTypes(t, outer)
	require.Len(t, params, 1)
	for _, typ := range params {
		require.Equal(t, int32(types.T_int64), typ.Id)
	}
}

func TestPublishedViewBindingMemberDomain(t *testing.T) {
	for _, id := range []types.T{types.T_enum, types.T_uint64} {
		t.Run(id.String(), func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			f.view("v", 41, "src", "create view src.v as select k from base", "k")
			domain := Type{Id: int32(id), Enumvalues: "z,a"}
			f.defs["base"].Cols[0].Typ = domain
			f.defs["v"].Cols[0].Typ = domain
			bound, err := f.build("select k from sub.v order by k", true)
			require.NoError(t, err)
			require.Len(t, bound.Requirements, 2)
			require.Len(t, bound.Requirements[0].Output, 1)
			slot := bound.Requirements[0].Output[0]
			require.Equal(t, int32(types.T_varchar), slot.Id)
			require.Equal(t, slot.Id, GetResultColumnsFromPlan(bound.Plan)[0].Typ.Id)

			f.defs["v"].Cols[0].Typ.Enumvalues = "a,z"
			_, err = f.build("select k from sub.v", true)
			require.Error(t, err, "a different persisted domain cannot be supplied by the same display slot")
			if id == types.T_enum {
				domain.EnumCollation = types.EnumCollationUTF8Bin
				f.defs["base"].Cols[0].Typ = domain
				f.defs["v"].Cols[0].Typ = domain
				_, err = f.build("select k from sub.v order by k", true)
				require.NoError(t, err)
				f.defs["v"].Cols[0].Typ.EnumCollation = types.EnumCollationGeneralCI
				bound, err = f.build("select k from sub.v order by k", true)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList), "%v", err)
				require.Nil(t, bound)
			}
		})
	}
}

func TestPublishedViewBindingDerivedEnumProjection(t *testing.T) {
	f := newPublishedViewBindingFixture(t)
	f.view("v", 41, "src", "create view src.v as select d.k as member from (select k from base) as d", "member")
	domain := Type{Id: int32(types.T_enum), Enumvalues: "z,,a", EnumCollation: types.EnumCollationUTF8Bin}
	f.defs["base"].Cols[0].Typ = domain
	f.defs["v"].Cols[0].Typ = domain
	bound, err := f.build("select * from sub.v", true)
	require.NoError(t, err)
	require.Equal(t, []string{"v->base"}, f.private)
	require.Len(t, bound.Requirements, 2)
	output := bound.Requirements[0].Output
	require.Len(t, output, 1, "the stored ordinal must not be exported as another slot")
	require.Equal(t, int32(types.T_varchar), output[0].Id)
	require.Equal(t, []string{"member"}, bound.Plan.GetQuery().Headings)
}

func TestPublishedViewBindingCaseMode(t *testing.T) {
	for _, lower := range []int64{0, 1, 2} {
		t.Run(fmt.Sprint(lower), func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			f.lower = lower
			f.view("inner_v", 42, "src", "create view src.inner_v as select b.k from src.base as b where b.ok = 1", "k")
			p, err := f.build("select n from sub.v", true)
			require.NoError(t, err)
			require.Equal(t, []string{"v->inner_v", "inner_v->base"}, f.private)
			require.Len(t, p.Requirements, 3)
			require.Equal(t, uint64(43), p.Requirements[2].TableID)

			// A legacy definition doesn't establish which case mode it used.
			// Do not open either spelling of the private source.
			for _, from := range []string{"src.Base as b where b.ok = 1", "Src.base as b where b.ok = 1", "src.base as B where b.ok = 1", "src.base as b where B.ok = 1"} {
				f.private = nil
				f.view("inner_v", 42, "src", "create view src.inner_v as select b.k from "+from, "k")
				_, err := f.build("select n from sub.v", true)
				require.Error(t, err, from)
				require.Equal(t, []string{"v->inner_v"}, f.private, from)
			}
		})
	}
}

func TestPublishedViewBindingNestedOccurrences(t *testing.T) {
	f := newPublishedViewBindingFixture(t)
	// The outer same-named CTE must not enter a persisted definition. An inner
	// CTE, however, must inherit the definition's permitted physical source.
	f.view("inner_v", 42, "src", "create view src.inner_v as with local_rows as (select k from src.base where ok = 1) select k from local_rows", "k")
	p, err := f.build("with inner_v as (select 9 as k) select a.n, b.n from sub.v a join sub.v b on a.n = b.n where a.n > 0", true)
	require.NoError(t, err)
	require.Equal(t, []string{"v->inner_v", "inner_v->base", "v->inner_v", "inner_v->base"}, f.private)
	for _, n := range f.public {
		require.Equal(t, "sub.v", n)
	}
	require.Empty(t, f.stats)
	publicView, err := FormatViewDependencyKey("sub", "v", nil)
	require.NoError(t, err)
	require.Equal(t, []string{publicView, publicView}, f.views)
	q := p.Plan.GetQuery()
	require.Equal(t, []string{"n", "n"}, q.Headings)
	require.Len(t, p.Requirements, 6)
	require.Len(t, q.Steps, 5)
	for i, r := range p.Requirements {
		require.Equal(t, uint32(29), r.Publisher)
		require.Equal(t, uint64(17), r.DatabaseID)
		require.Equal(t, uint64(71), r.Mapping.AliasID)
		switch i % 3 {
		case 0:
			require.Equal(t, int32(-1), r.Parent)
			require.True(t, r.Named)
			require.Equal(t, int32(i/3*2+1), r.Step)
		case 1:
			require.Equal(t, int32(i-1), r.Parent)
			require.Equal(t, int32(i/3*2), r.Step)
		case 2:
			require.Equal(t, int32(i-1), r.Parent)
			node := q.Nodes[r.Node]
			require.Equal(t, pb.Node_TABLE_SCAN, node.NodeType)
			require.Equal(t, uint64(103), r.LogicalID)
			require.Equal(t, int64(43), node.ObjRef.Obj)
			require.Equal(t, "src", node.ObjRef.SchemaName)
			require.Len(t, node.FilterList, 1)
			require.Empty(t, node.RuntimeFilterProbeList)
		}
		if r.Step >= 0 {
			require.Equal(t, pb.Node_SINK, q.Nodes[q.Steps[r.Step]].NodeType)
			scan := q.Nodes[r.Consumer]
			require.Equal(t, pb.Node_SINK_SCAN, scan.NodeType)
			require.Equal(t, []int32{r.Step}, scan.SourceStep)
			require.Empty(t, scan.Children)
		}
	}
}

func TestPublishedViewBindingAuthorizationDomains(t *testing.T) {
	for _, named := range []bool{false, true} {
		t.Run(fmt.Sprintf("named nested=%v", named), func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			f.named["inner_v"] = named
			f.view("local_v", 44, "tpch", "create view tpch.local_v as select 1 as k", "k")
			f.defs["local_v"].DbName = "tpch"
			bound, err := f.build("select v.n, l.k from sub.v v cross join tpch.local_v l", true)
			require.NoError(t, err)
			require.Len(t, bound.Requirements, 3)
			entry, inner, base := bound.Requirements[0], bound.Requirements[1], bound.Requirements[2]
			require.Equal(t, "v", entry.Name)
			require.True(t, entry.Named)
			require.Equal(t, "inner_v", inner.Name)
			require.Equal(t, named, inner.Named)
			require.Equal(t, int32(0), inner.Parent)
			require.Equal(t, "base", base.Name)
			require.False(t, base.Named)
			require.Equal(t, int32(1), base.Parent)
			legacyKey, err := FormatViewDependencyKey("tpch", "local_v", nil)
			require.NoError(t, err)
			var legacyChains [][]string
			for _, node := range bound.Plan.GetQuery().Nodes {
				if len(node.OriginViews) != 0 {
					legacyChains = append(legacyChains, node.OriginViews)
					require.Equal(t, []string{legacyKey}, node.OriginViews)
				} else {
					require.Empty(t, node.DirectView)
				}
			}
			require.NotEmpty(t, legacyChains, "the ordinary outer query branch retains its view authorization")
		})
	}
}

func TestPublishedViewPredicateAdmission(t *testing.T) {
	for _, tc := range []struct {
		predicate string
		allowed   bool
	}{
		{"k between 1 and 2", true},
		{"k not between 1 and 2", true},
		{"(ok = 1) is true", true},
		{"ok is not true", true},
		{"ok is false", true},
		{"ok is not false", true},
		{"ok is unknown", true},
		{"ok is not unknown", true},
		{"abs(k) between 1 and 2", false},
		{"k between abs(1) and 2", false},
		{"k between 1 and abs(2)", false},
		{"abs(ok) is true", false},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "select k from base where "+tc.predicate, 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, tc.allowed, (publishedViewAdmission{}).selectAllowed(stmt.(*tree.Select)))
		})
	}
}

func TestPublishedViewForeignDefaultAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		allowed   bool
	}{
		{"physical name", "select t.k from src.t cross join u", false},
		{"qualified source", "select k from src.t", true},
		{"dual is not physical", "select t.k from src.t cross join dual", true},
		{"qualified dual is physical", "select t.k from src.t cross join other.dual", false},
		{"preceding and enclosing CTEs", "with u as (select k from src.t), v as (select k from u) select k from (select k from v) d", true},
		{"forward reference is physical", "with v as (select k from u), u as (select 1 as k) select k from v", false},
		{"later local declaration masks outer name", "with u as (select 1 as k) select k from (with v as (select k from u), u as (select 2 as k) select k from v) d", false},
		{"active mask survives a nested WITH", "with v as (select k from (with u as (select 1 as k) select k from u) d), u as (select 2 as k) select k from v", false},
		{"enclosing mask precedes lookup in nested declaration context", "with q as (with u as (select 1 as k) select k from (with p as (select k from u) select k from p) d), u as (select 2 as k) select k from q", false},
		{"same block name precedes enclosing mask", "with q as (select k from (with u as (select 1 as k), p as (select k from u) select k from p) d), u as (select 2 as k) select k from q", true},
		{"body WITH replaces inherited declarations", "with q as (with u as (select 1 as k), p as (with z as (select 3 as k) select u.k from u cross join z) select k from p), u as (select 2 as k) select k from q", false},
		{"derived WITH keeps parent declarations", "with u as (select 1 as k) select k from (with z as (select 3 as k) select u.k from u cross join z) d", true},
		{"scalar WITH keeps parent declarations", "with u as (select 1 as k) select (with z as (select 3 as k) select u.k from u cross join z)", true},
		{"unused declaration does not resolve a physical name", "with u as (select k from foreign_input) select k from src.t", true},
		{"unused declaration does not resolve a qualified name", "with u as (select k from other.t) select k from src.t", true},
		{"reachable declaration resolves qualified name", "with u as (select k from other.t) select k from u", false},
		{"unused declaration still checks shape", "with u as (select max(k) from other.t) select k from src.t", false},
		{"ON subquery resolves from the join context", "with u as (select k from src.t) select t.k from src.t join src.s on exists (with z as (select 1 as k) select u.k from z cross join u)", true},
		{"duplicate declarations", "with u as (select 1 as k), u as (select 2 as k) select k from u", false},
		{"nonrecursive self reference", "with u as (select k from u) select k from u", false},
		{"inner CTE does not escape", "select t.k from (with u as (select 1 as k) select k from u) t cross join u", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			admission := publishedViewAdmission{sourceDB: "src", defaultDatabase: "other"}
			require.Equal(t, tc.allowed, admission.selectAllowed(stmt.(*tree.Select)))
		})
	}
}

func TestPublishedViewAdmissionParenSelectScope(t *testing.T) {
	for _, tc := range []struct {
		inner   string
		allowed bool
	}{
		{"select k from u", true},
		{"with z as (select 3 as k) select k from u", false},
	} {
		t.Run(tc.inner, func(t *testing.T) {
			// Exercise bindSelect's same-block wrapper independently of the
			// grammar, which attaches modifiers to WITH ... (SELECT ...).
			outer, err := mysql.ParseOne(t.Context(), "with u as (select 1 as k) select k from u", 1)
			require.NoError(t, err)
			defer outer.Free()
			inner, err := mysql.ParseOne(t.Context(), tc.inner, 1)
			require.NoError(t, err)
			defer inner.Free()
			wrapped := &tree.Select{With: outer.(*tree.Select).With, Select: &tree.ParenSelect{Select: inner.(*tree.Select)}}
			admission := publishedViewAdmission{sourceDB: "src", defaultDatabase: "other"}
			require.Equal(t, tc.allowed, admission.selectAllowed(wrapped))
		})
	}
}

func TestPublishedViewProjectionOptions(t *testing.T) {
	for _, tc := range []struct {
		name, modifiers string
		bits            uint64
		allowed         bool
	}{
		{name: "implicit", allowed: true},
		{name: "all", modifiers: "all ", allowed: true},
		{name: "distinct", modifiers: "distinct "},
		{name: "all plus unknown", modifiers: "all ", bits: 1 << 63},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "select "+tc.modifiers+"k from base where ok = 1", 1)
			require.NoError(t, err)
			defer stmt.Free()
			sel := stmt.(*tree.Select)
			clause := sel.Select.(*tree.SelectClause)
			if tc.modifiers == "all " {
				require.Equal(t, tree.QuerySpecOptionAll, clause.Option)
			}
			clause.Option |= tc.bits
			require.Equal(t, tc.allowed, (publishedViewAdmission{}).selectAllowed(sel))
		})
	}
}

func TestPublishedViewSelectPreservesOrdinaryBinding(t *testing.T) {
	const scalar = "select null + (select n.n_nationkey from tpch.region r where r.r_regionkey > n.n_nationkey limit 0) from tpch.nation n"
	f := newPublishedViewBindingFixture(t)
	f.CompilerContext = NewMockCompilerContext(true)
	bound, err := f.build(scalar, true)
	require.NoError(t, err)
	require.Empty(t, bound.Requirements)
	require.Empty(t, f.private)
	q := bound.Plan.GetQuery()
	root := q.Nodes[q.Steps[0]]
	require.Len(t, root.ProjectList, 1)
	require.False(t, root.ProjectList[0].Typ.NotNullable)
	carriers := 0
	for _, node := range q.Nodes {
		if IsZeroScalarPrivilegeCarrier(node) && node.GetObjRef().GetObjName() == "region" {
			carriers++
		}
	}
	require.Equal(t, 1, carriers)

	// The independent scalar branch keeps its own authorization carrier.
	f = newPublishedViewBindingFixture(t)
	f.CompilerContext = NewMockCompilerContext(true)
	bound, err = f.build(scalar+" cross join sub.v", true)
	require.NoError(t, err)
	require.Len(t, bound.Requirements, 3)
	q = bound.Plan.GetQuery()
	_, err = ValidatePublishedViewStreams(f.GetContext(), q, bound.Requirements)
	require.NoError(t, err)
	carriers = 0
	for _, node := range q.Nodes {
		if IsZeroScalarPrivilegeCarrier(node) {
			require.Equal(t, "region", node.GetObjRef().GetObjName())
			carriers++
		}
	}
	require.Equal(t, 1, carriers)
	require.Equal(t, []string{"v->inner_v", "inner_v->base"}, f.private)
}

func TestPublishedViewBindingIndependentRoots(t *testing.T) {
	for _, tt := range []struct{ name, selectSQL string }{
		{"legacy aggregate", "select max(k) as n from visible"},
		{"discard successful draft", "select k as n from visible"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			f.named["explicit_v"], f.named["visible"] = true, true
			f.view("explicit_v", 44, "src", "create view explicit_v as "+tt.selectSQL, "n")
			f.defs["visible"] = &TableDef{Name: "visible", DbName: "src", DbId: 17, TblId: 45, LogicalId: 105, TableType: catalog.SystemOrdinaryRel, Cols: []*ColDef{f.col("k")}}
			legacy, err := f.build("select * from sub.explicit_v", false)
			require.NoError(t, err)
			p, err := f.build("select a.n, b.n, c.n from sub.v a cross join sub.explicit_v b cross join sub.v c", true)
			require.NoError(t, err)
			require.Len(t, p.Requirements, 6)
			require.Equal(t, int32(-1), p.Requirements[3].Parent)
			require.Equal(t, int32(3), p.Requirements[4].Parent)
			require.Equal(t, int32(4), p.Requirements[5].Parent)
			require.Len(t, p.Plan.GetQuery().Steps, 5)
			require.Equal(t, []string{"n", legacy.Plan.GetQuery().Headings[0], "n"}, p.Plan.GetQuery().Headings)
			ordinaryScans := 0
			for _, node := range p.Plan.GetQuery().Nodes {
				if node.NodeType == pb.Node_TABLE_SCAN && node.ObjRef.GetObjName() == "visible" {
					ordinaryScans++
					require.NotEmpty(t, node.OriginViews)
				}
			}
			require.Equal(t, 1, ordinaryScans, "a discarded draft must not survive in the paired query")
			key, err := FormatViewDependencyKey("sub", "explicit_v", nil)
			require.NoError(t, err)
			require.Len(t, f.views, 3)
			require.Equal(t, key, f.views[1])
		})
	}
}

func TestPublishedViewBindingBoundedPath(t *testing.T) {
	t.Run("unsupported named child after private read", func(t *testing.T) {
		f := newPublishedViewBindingFixture(t)
		f.named["inner_v"] = true
		f.view("v", 41, "src", "create view v as select b.k from base b cross join inner_v", "k")
		f.view("inner_v", 42, "src", "create view inner_v as select max(k) as k from base", "k")
		p, err := f.build("select * from sub.v", true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		require.Nil(t, p)
		require.Equal(t, []string{"v->base", "v->inner_v"}, f.private)
		require.Equal(t, []string{"sub.v"}, f.public)
	})
	t.Run("depth", func(t *testing.T) {
		f := newPublishedViewBindingFixture(t)
		f.view("v", 41, "src", "create view v as select k from v1", "k")
		for i := 1; i <= 32; i++ {
			name := fmt.Sprintf("v%d", i)
			f.view(name, uint64(200+i), "src", fmt.Sprintf("create view %s as select k from v%d", name, i+1), "k")
		}
		p, err := f.build("select * from sub.v", true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		require.Nil(t, p)
		require.Len(t, f.private, 32)
		require.Equal(t, "v31->v32", f.private[31])
	})
	t.Run("wrong source ID", func(t *testing.T) {
		f := newPublishedViewBindingFixture(t)
		f.afterOpen = func(_ *ObjectRef, def *TableDef) { def.DbId++ }
		p, err := f.build("select * from sub.v", true)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		require.Nil(t, p)
		require.Equal(t, []string{"v->inner_v"}, f.private)
		require.Equal(t, []string{"sub.v"}, f.public)
	})
	t.Run("cancel after private open", func(t *testing.T) {
		f := newPublishedViewBindingFixture(t)
		ctx, cancel := context.WithCancel(f.GetContext())
		defer cancel()
		f.context = ctx
		f.afterOpen = func(*ObjectRef, *TableDef) { cancel() }
		p, err := f.build("select * from sub.v", true)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, p)
		require.Equal(t, []string{"v->inner_v"}, f.private)
		require.Equal(t, []string{"sub.v"}, f.public)
	})
}

func TestPublishedViewBindingRequiresCurrentReference(t *testing.T) {
	f := newPublishedViewBindingFixture(t)
	p, err := f.build("select * from sub.v for iceberg snapshot 42", true)
	require.Error(t, err)
	require.Nil(t, p)
	require.Empty(t, f.private)

	p, err = f.build("select * from sub.v", true)
	require.NoError(t, err)
	require.Equal(t, []string{"v->inner_v", "inner_v->base"}, f.private)
	require.Len(t, p.Requirements, 3)
	q := p.Plan.GetQuery()
	require.Equal(t, []string{"n"}, q.Headings)
	require.Len(t, q.Nodes[p.Requirements[2].Node].FilterList, 1)
}

func TestPublishedViewBindingScopeAndPublicControls(t *testing.T) {
	for _, test := range []struct {
		name, sql, db string
		opens         []string
		change        func(*publishedViewBindingFixture)
	}{
		{name: "outer hidden", sql: "select a.n from sub.v a join sub.base b on a.n = b.k", opens: []string{"v->inner_v", "inner_v->base"}},
		{name: "outer projection", sql: "select secret from sub.v", opens: []string{"v->inner_v", "inner_v->base"}},
		{name: "missing default", sql: "select * from sub.v", change: func(f *publishedViewBindingFixture) { f.view("v", 41, "", "create view v as select k from base", "k") }},
		{name: "cross database", sql: "select * from sub.v", change: func(f *publishedViewBindingFixture) {
			f.view("v", 41, "src", "create view v as select k from other.base", "k")
		}},
		{name: "alias not a source", sql: "select * from sub.v", change: func(f *publishedViewBindingFixture) {
			f.view("v", 41, "src", "create view v as select k from sub.base", "k")
		}},
		{name: "function", sql: "select * from sub.v", change: func(f *publishedViewBindingFixture) {
			f.view("v", 41, "src", "create view v as select nextval('s') from base", "k")
		}},
		{name: "entry denied", sql: "select * from sub.v", change: func(f *publishedViewBindingFixture) {
			f.authorization = moerr.NewInternalError(f.GetContext(), "fixture denied")
		}},
		{name: "cycle", sql: "select * from sub.v", opens: []string{"v->inner_v", "inner_v->v"}, change: func(f *publishedViewBindingFixture) {
			f.view("inner_v", 42, "src", "create view inner_v as select n from v", "n")
		}},
		{name: "missing leaf", sql: "select * from sub.v", opens: []string{"v->inner_v", "inner_v->base"}, change: func(f *publishedViewBindingFixture) { delete(f.defs, "base") }},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPublishedViewBindingFixture(t)
			if test.change != nil {
				test.change(f)
			}
			p, err := f.build(test.sql, true)
			require.Error(t, err)
			require.Nil(t, p)
			require.Equal(t, test.opens, f.private)
			before := len(f.private)
			_, err = f.build("select * from sub.base", false)
			require.Error(t, err)
			require.Len(t, f.private, before)
		})
	}
	t.Run("explicit legacy release unchanged", func(t *testing.T) {
		f := newPublishedViewBindingFixture(t)
		f.named["base"] = true
		f.view("v", 41, "src", "create view v as select k from base", "k")
		legacy, err := f.build("select * from sub.v", false)
		require.NoError(t, err)
		paired, err := f.build("select * from sub.v", true)
		require.NoError(t, err)
		require.Empty(t, paired.Requirements)
		require.Equal(t, legacy.Plan.GetQuery().Headings, paired.Plan.GetQuery().Headings)
		require.Len(t, paired.Plan.GetQuery().Steps, 1)
	})
	t.Run("mixed named table and hidden view", func(t *testing.T) {
		f := newPublishedViewBindingFixture(t)
		f.named["base"] = true
		p, err := f.build("select n from sub.v where 1 = 0", true)
		require.NoError(t, err)
		require.Len(t, p.Requirements, 3)
		require.False(t, p.Requirements[1].Named)
		require.True(t, p.Requirements[2].Named)
		require.Equal(t, []string{"v->inner_v", "inner_v->base"}, f.private)
	})
}
