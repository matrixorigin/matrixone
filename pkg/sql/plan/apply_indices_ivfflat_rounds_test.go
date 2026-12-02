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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/stretchr/testify/require"
)

func ivfRoundsPlanFixture(t *testing.T, sql string, configure ...func(*customMockCompilerContext, *plan.TableDef)) *plan.Query {
	t.Helper()
	ctx := newVectorJoinMockCtx(t)
	table := newVectorJoinTableDef(false, true)
	table.Name, table.TblId = "ivf_rounds", 951
	table.Cols[0].Typ = plan.Type{Id: int32(types.T_int64), NotNullable: true}
	table.Cols[1].Typ.Width = 2
	table.Cols = append(table.Cols, &plan.ColDef{Name: "category", Typ: plan.Type{Id: int32(types.T_int32)}})
	table.Name2ColIndex["category"] = 2
	for _, def := range newVectorJoinIvfIndex().IndexDefs {
		def.TableExist = true
		def.IndexAlgoParams = `{"op_type":"vector_l2_ops","lists":"4"}`
		table.Indexes = append(table.Indexes, def)
		ctx.tables[def.IndexTableName] = &plan.TableDef{Name: def.IndexTableName, TblId: uint64(960 + len(table.Indexes))}
		ctx.objects[def.IndexTableName] = &plan.ObjectRef{SchemaName: "tpch", ObjName: def.IndexTableName}
	}
	for _, setup := range configure {
		setup(ctx, table)
	}
	ctx.tables[table.Name] = table
	ctx.objects[table.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: table.Name, Obj: int64(table.TblId)}
	statements, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	defer statements[0].Free()
	p, err := BuildPlan(ctx, statements[0], false, nil)
	require.NoError(t, err)
	if prepared := p.GetDcl().GetPrepare(); prepared != nil {
		return prepared.Plan.GetQuery()
	}
	return p.GetQuery()
}

func TestIvfflatAsyncPreparedNotNullVector(t *testing.T) {
	q := ivfRoundsPlanFixture(t, `prepare p from 'select id from ivf_rounds
		order by l2_distance(v,cast(? as vecf32(2))) limit 3'`, func(_ *customMockCompilerContext, table *plan.TableDef) {
		for _, index := range table.Indexes {
			index.IndexAlgoParams = `{"async":"true","max_bad_records":"2","op_type":"vector_l2_ops","lists":"4"}`
		}
	})
	union := findNodeUnder(q, q.Steps[0], plan.Node_UNION_ALL)
	require.NotNil(t, union, "a NULL binding must still admit eligible base rows")
	require.NotNil(t, findNodeUnder(q, union.Children[0], plan.Node_INDEX_SEARCH_SCAN), "valid bindings retain IVF")
	require.Nil(t, findReachableSemiJoin(q, union.Children[0]), "the NOT NULL schema already proves the branches are disjoint")
}

func TestIvfflatPreparedMembershipFallbackDomain(t *testing.T) {
	const query = "select id from ivf_rounds where id in (select id from eligible) order by l2_distance(v,cast(? as vecf32(2))) limit 3"
	for _, tc := range []struct {
		name, params, rank string
		guard              bool
	}{
		{"tolerant", `"async":"true","max_bad_records":"2",`, "", true},
		{"strict", `"async":"true",`, "", false},
		{"synchronous", "", "", false},
		{"explicit force", `"async":"true","max_bad_records":"2",`, " by rank with option ''mode=force''", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := ivfRoundsPlanFixture(t, "prepare p from '"+query+tc.rank+"'", func(ctx *customMockCompilerContext, tbl *plan.TableDef) {
				for _, index := range tbl.Indexes {
					index.IndexAlgoParams = "{" + tc.params + `"op_type":"vector_l2_ops","lists":"4"}`
				}
				eligible := DeepCopyTableDef(tbl, true)
				eligible.Name, eligible.TblId, eligible.Indexes = "eligible", 999, nil
				ctx.tables[eligible.Name] = eligible
				ctx.objects[eligible.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: eligible.Name, Obj: 999}
			})
			var guardCount func(int32) int
			guardCount = func(id int32) int {
				n := q.Nodes[id]
				count := countExprFunctionCalls(n.FilterList, "mo_ivf_exact_rankable") + countExprFunctionCalls(n.OnList, "mo_ivf_exact_rankable")
				for _, child := range n.Children {
					count += guardCount(child)
				}
				return count
			}
			require.Equal(t, tc.guard, guardCount(q.Steps[0]) > 0)
		})
	}
}

func TestIvfflatOrdinaryTopKPreservesNullableCandidates(t *testing.T) {
	for _, tc := range []struct {
		name, where, rank                                   string
		pre, domain, nullable, nullBranch, useIndex, covers bool
		asyncParams                                         string
	}{
		{name: "covering", nullable: true, nullBranch: true, useIndex: true, covers: true},
		{name: "residual", where: "where category=1", domain: true, nullable: true, nullBranch: true, useIndex: true},
		{name: "session prefilter", where: "where category=1", pre: true, domain: true, nullable: true, nullBranch: true, useIndex: true},
		{name: "NULL excluded by predicate", where: "where v is not null", nullable: true, useIndex: true},
		{name: "NULL excluded by comparison", where: "where l2_distance(v,'[0,0]')<5", nullable: true, useIndex: true},
		{name: "NULL excluded by schema", useIndex: true, covers: true},
		{name: "explicit rank", nullable: true, rank: "by rank with option 'mode=post'", useIndex: true},
		{name: "volatile filter", where: "where rand()<0.5", nullable: true},
		{name: "async nullable exact sort", nullable: true, asyncParams: `{"async":"true","op_type":"vector_l2_ops","lists":"4"}`},
		{name: "async ignored records", nullable: true, nullBranch: true, domain: true, useIndex: true, asyncParams: `{"async":"true","max_bad_records":"2","op_type":"vector_l2_ops","lists":"4"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outputs := "id"
			if tc.covers {
				outputs += ", category"
			}
			var baseTable *plan.TableDef
			query := ivfRoundsPlanFixture(t, `select `+outputs+`, l2_distance(v,'[0,0]') as d from ivf_rounds `+tc.where+
				` order by d limit 2 offset 1 `+tc.rank, func(ctx *customMockCompilerContext, table *plan.TableDef) {
				baseTable = table
				table.Cols[1].Typ.NotNullable = !tc.nullable
				if tc.asyncParams != "" {
					for _, index := range table.Indexes {
						index.IndexAlgoParams = tc.asyncParams
					}
				}
				if tc.covers {
					for _, index := range table.Indexes {
						index.IncludedColumns = []string{"category"}
					}
				}
				if tc.pre {
					resolve := ctx.resolveVarFunc
					ctx.resolveVarFunc = func(name string, system, global bool) (any, error) {
						if name == "enable_vector_prefilter_by_default" {
							return int8(1), nil
						}
						return resolve(name, system, global)
					}
				}
			})
			root := query.Steps[0]
			search := findNodeUnder(query, root, plan.Node_INDEX_SEARCH_SCAN)
			require.Equal(t, tc.useIndex, search != nil)
			union := findNodeUnder(query, root, plan.Node_UNION_ALL)
			require.Equal(t, tc.nullBranch, union != nil)
			if tc.covers {
				require.Nil(t, findNodeUnder(query, root, plan.Node_JOIN))
				require.Equal(t, []string{"category"}, search.IndexSearchScan.IncludedColumns)
				cols := GetResultColumnsFromPlan(&plan.Plan{Plan: &plan.Plan_Query{Query: query}})
				require.Equal(t, "id", cols[0].OriginName)
				require.True(t, cols[0].Primary)
				require.Equal(t, "category", cols[1].OriginName)
				require.Empty(t, cols[2].OriginName)
			}
			if union == nil {
				return
			}
			require.Len(t, union.Children, 2)
			require.Nil(t, union.Offset)
			require.NotNil(t, findNodeUnder(query, union.Children[0], plan.Node_INDEX_SEARCH_SCAN))
			require.Equal(t, tc.domain, findReachableSemiJoin(query, union.Children[0]) != nil)
			if tc.asyncParams != "" {
				require.Len(t, search.RuntimeFilterProbeList, 1)
				require.True(t, search.RuntimeFilterProbeList[0].MustApply)
				semi := findReachableSemiJoin(query, union.Children[0])
				keys := findNodeUnder(query, semi.Children[1], plan.Node_TABLE_SCAN)
				require.NotNil(t, keys)
				require.Equal(t, 1, countExprFunctionCalls(keys.FilterList, "isnotnull"))
			}
			nullScan := findNodeUnder(query, union.Children[1], plan.Node_TABLE_SCAN)
			require.NotNil(t, nullScan)
			require.Equal(t, uint64(3), nullScan.Limit.GetLit().GetU64Val())
			require.Nil(t, nullScan.Offset)
			// The null scan reads whole rows of the base table: only the column rule sets its
			// read policy, when it reads some of the table's columns.
			want := uint64(0)
			if readsSubsetOfColumns(baseTable.Cols, nullScan.TableDef.Cols) {
				want = uint64(fileservice.ColumnPrefetch | fileservice.SkipFullFilePreloads)
			}
			require.Equal(t, want, nullScan.ReadPolicy)
			require.Equal(t, 1, countExprFunctionCalls(nullScan.FilterList, "isnull"))
			require.Equal(t, 1, countExprFunctionCalls(nullScan.BlockFilterList, "isnull"))
			if tc.where != "" {
				require.Equal(t, 1, countExprFunctionCalls(nullScan.FilterList, "="))
			}
			nullScore := query.Nodes[union.Children[1]].ProjectList[1]
			require.True(t, nullScore.GetLit().GetIsnull())
			require.Equal(t, int32(types.T_float64), nullScore.Typ.Id)
			require.False(t, union.ProjectList[1].Typ.NotNullable)
			sort := findNodeUnder(query, root, plan.Node_SORT)
			require.Equal(t, uint64(2), sort.Limit.GetLit().GetU64Val())
			require.Equal(t, uint64(1), sort.Offset.GetLit().GetU64Val())
		})
	}
}

func TestIvfflatImplicitAutoPreservesNullsInBothIndexBranches(t *testing.T) {
	query := ivfRoundsPlanFixture(t, `select id from ivf_rounds where category=1
		order by l2_distance(v,'[0,0]') limit 2 offset 1`, func(ctx *customMockCompilerContext, table *plan.TableDef) {
		table.Cols[1].Typ.NotNullable = false
		resolve := ctx.resolveVarFunc
		ctx.resolveVarFunc = func(name string, system, global bool) (any, error) {
			if name == "enable_vector_auto_mode_by_default" {
				return int8(1), nil
			}
			return resolve(name, system, global)
		}
	})
	adaptive := findNodeUnder(query, query.Steps[0], plan.Node_ADAPTIVE_TOP)
	require.NotNil(t, adaptive)
	require.Len(t, adaptive.Children, 3)
	for _, branch := range adaptive.Children[:2] {
		require.NotNil(t, findNodeUnder(query, branch, plan.Node_UNION_ALL))
		require.NotNil(t, findNodeUnder(query, branch, plan.Node_INDEX_SEARCH_SCAN))
	}
	require.Nil(t, findNodeUnder(query, adaptive.Children[2], plan.Node_UNION_ALL))
	// The exact fallback already contains NULL rows natively.
	require.Nil(t, findNodeUnder(query, adaptive.Children[2], plan.Node_INDEX_SEARCH_SCAN))
}

func TestIvfflatIterativeWidens(t *testing.T) {
	for _, tc := range []struct {
		name             string
		sql              string
		rounds           bool
		iterative        bool
		expandsShortPage bool
	}{
		{"iterative, key filter", `select id from ivf_rounds where id between 3 and 9
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=iterative'`, true, true, false},
		{"iterative, residual filter", `select id from ivf_rounds where category = 1
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=iterative'`, false, true, false},
		{"pre, key filter", `select id from ivf_rounds where id between 3 and 9
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre'`, true, false, true},
		{"pre, residual filter", `select id from ivf_rounds where category = 1
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre'`, true, false, true},
		{"pre, no filter", `select id from ivf_rounds
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre'`, false, false, false},
		{"post, key filter", `select id from ivf_rounds where id between 3 and 9
			order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=post'`, false, false, false},
		{"no mode, key filter", `select id from ivf_rounds where id between 3 and 9
			order by l2_distance(v,'[0,0]') limit 2`, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := ivfRoundsPlanFixture(t, tc.sql)
			search := findNodeOfType(query, plan.Node_INDEX_SEARCH_SCAN)
			require.NotNil(t, search)
			opts, err := ivfflatplan.DecodeScanOptions(search.IndexSearchScan.AlgoOptions)
			require.NoError(t, err)
			rounds, err := ivfflatplan.MultiRound(search.IndexSearchScan)
			require.NoError(t, err)
			require.Equal(t, tc.rounds, rounds)
			require.Equal(t, tc.iterative, opts.Iterative)
			require.Equal(t, tc.expandsShortPage, opts.ExpandShortPage)
			if tc.expandsShortPage {
				require.Nil(t, search.IndexSearchScan.ScanWork)
			}
		})
	}
}
