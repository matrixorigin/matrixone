// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestGeneratedJSONIndex(t *testing.T) {
	ctx := issue32437Context(t)
	ddl, err := issue32437Build(t, ctx, "create table fi(id int primary key, doc json, other json, uid int as (json_extract(doc,'$.user.id')), index jx(uid))")
	require.NoError(t, err)
	create := ddl.GetDdl().GetCreateTable()
	table := create.TableDef
	for _, def := range append([]*TableDef{table}, create.IndexTables...) {
		ctx.tables[def.Name] = def
		ctx.objects[def.Name] = &ObjectRef{ObjName: def.Name, SchemaName: "tpch"}
	}
	for _, tc := range []struct {
		pred  string
		op    string
		bound int32
	}{
		{"json_extract(doc,'$.user.id')=42", "prefix_eq", 42},
		{"42=doc->'$.user.id'", "prefix_eq", 42},
		{"json_extract(doc,'$.user.id')<42", "<", 43},
		{"json_extract(doc,'$.user.id')<=42", "<", 43},
		{"json_extract(doc,'$.user.id') < -42", "<", -41},
		{"42>=doc->'$.user.id'", "<", 43},
		{"json_extract(doc,'$.user.id')>42", "", 0},
		{"42<=doc->'$.user.id'", "", 0},
		{"json_extract(doc,'$.user.id')<=2147483647", "", 0},
		{"json_extract(doc,'$.user.id')=42e0", "", 0},
		{"json_extract(doc,'$.user.id')='42'", "", 0},
		{"json_extract(doc,'$.user.id')=42 and rand()>0", "", 0},
		{"json_extract(other,'$.user.id')=42", "", 0},
		{"json_extract(doc,'$.other.id')=42", "", 0},
		{"json_extract(doc,'$.user.id')=42.5", "", 0},
		{"json_extract(doc,'$.user.id')=2147483648", "", 0},
		{"doc->>'$.user.id'='42'", "", 0},
	} {
		t.Run(tc.pred, func(t *testing.T) {
			qp, err := issue32437Build(t, ctx, "select id from fi where "+tc.pred)
			require.NoError(t, err)
			var probes []*Expr
			var residual bool
			for _, n := range qp.GetQuery().Nodes {
				if n.NodeType != pb.Node_TABLE_SCAN || n.TableDef == nil {
					continue
				}
				if n.TableDef.Name == table.Indexes[0].IndexTableName {
					probes = append(probes, n.FilterList...)
				}
				if n.TableDef.Name == table.Name {
					for _, filter := range n.FilterList {
						residual = residual || findExprFunctionExpr(filter, "json_extract") != nil
					}
				}
			}
			require.True(t, residual, "the base row must still pass the original JSON predicate")
			if tc.op == "" {
				require.Empty(t, probes)
				return
			}
			require.Len(t, probes, 1)
			probe := probes[0].GetF()
			require.NotNil(t, probe)
			require.Equal(t, tc.op, probe.Func.ObjName)
			require.Len(t, probe.Args, 2)
			require.NotNil(t, probe.Args[0].GetCol())
			key := probe.Args[1].GetF()
			require.NotNil(t, key)
			require.Equal(t, "serial", key.Func.ObjName)
			require.Len(t, key.Args, 1)
			require.Equal(t, tc.bound, key.Args[0].GetLit().GetI32Val())
		})
	}
}

func TestGeneratedJSONIndexSearchMembership(t *testing.T) {
	ctx := newIssue24822FullText2Optimizer(t).ctx
	ctx.fulltextBloomFilterPushdown = 1
	ddl, err := issue32437Build(t, issue32437Context(t), "create table fi(id bigint primary key, v vecf32(2), title varchar(512), body text, doc json, uid int as (json_extract(doc,'$.user.id')), index jx(uid))")
	require.NoError(t, err)
	create := ddl.GetDdl().GetCreateTable()
	table := create.TableDef
	table.TblId = 905
	jx := table.Indexes[0].IndexTableName
	for _, def := range append([]*TableDef{table}, create.IndexTables...) {
		ctx.tables[def.Name] = def
		ctx.objects[def.Name] = &ObjectRef{ObjName: def.Name, SchemaName: "tpch", Obj: int64(def.TblId)}
	}
	for _, idx := range ctx.tables["ft"].Indexes {
		ctx.tables[idx.IndexTableName].Cols[1].Typ = table.Cols[0].Typ
		table.Indexes = append(table.Indexes, idx)
	}
	for _, idx := range newVectorJoinHnswIndex().IndexDefs {
		idx.TableExist = true
		table.Indexes = append(table.Indexes, idx)
		ctx.tables[idx.IndexTableName] = &TableDef{Name: idx.IndexTableName, TblId: uint64(910 + len(table.Indexes))}
		ctx.objects[idx.IndexTableName] = &ObjectRef{SchemaName: "tpch", ObjName: idx.IndexTableName}
	}

	const base = "select id from fi where json_extract(doc,'$.user.id')=42"
	checkBranch := func(t *testing.T, q *pb.Query, root int32, search bool) {
		t.Helper()
		var probes, searches, scans, residuals int
		var visit func(int32)
		visit = func(id int32) {
			n := q.Nodes[id]
			if n.IndexSearchScan != nil {
				searches++
			}
			if n.NodeType == pb.Node_TABLE_SCAN {
				switch n.TableDef.Name {
				case jx:
					require.NotEmpty(t, n.FilterList)
					probes++
				case table.Name:
					scans++
					for _, f := range n.FilterList {
						if findExprFunctionExpr(f, "json_extract") != nil {
							residuals++
						}
					}
				}
			}
			for _, child := range n.Children {
				visit(child)
			}
		}
		visit(root)
		require.Positive(t, residuals)
		if search {
			require.Equal(t, 1, searches)
			require.Equal(t, 2, scans)
			require.Zero(t, probes)
		} else {
			require.Zero(t, searches)
			require.Equal(t, 1, scans)
			require.Equal(t, 1, probes)
		}
	}
	for _, tc := range []struct{ name, suffix string }{
		{"ordinary", ""},
		{"hnsw", " order by l2_distance(v,'[0,0]') limit 2 by rank with option 'mode=pre'"},
		{"fulltext2", " and match(title,body) against('needle')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := base + tc.suffix
			p, err := issue32437Build(t, ctx, query)
			require.NoError(t, err)
			q := p.GetQuery()
			checkBranch(t, q, q.Steps[0], tc.suffix != "")
			if tc.suffix == "" {
				return
			}
			for pos, sql := range []string{
				"(" + query + ") union all (" + base + ")",
				"(" + base + ") union all (" + query + ")",
			} {
				t.Run([]string{"search_first", "search_last"}[pos], func(t *testing.T) {
					p, err := issue32437Build(t, ctx, sql)
					require.NoError(t, err)
					q := p.GetQuery()
					union := q.Nodes[q.Steps[0]]
					for len(union.Children) == 1 {
						union = q.Nodes[union.Children[0]]
					}
					require.Equal(t, pb.Node_UNION_ALL, union.NodeType)
					require.Len(t, union.Children, 2)
					checkBranch(t, q, union.Children[pos], true)
					checkBranch(t, q, union.Children[1-pos], false)
				})
			}
		})
	}
}
