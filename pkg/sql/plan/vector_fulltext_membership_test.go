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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// The PRE plan of ivfflat, hnsw, cagra and ivfpq runs a filter-only MATCH once, on the
// membership producer, preserves covered projected MATCH scores, and leaves independent
// projected MATCH expressions on the exact-sort path.
func TestVectorPreFulltextMembershipSearchesOnce(t *testing.T) {
	for _, idx := range []struct {
		algo  string
		roles []string
	}{
		{catalog.MoIndexIvfFlatAlgo.ToString(), nil},
		{catalog.MoIndexHnswAlgo.ToString(), []string{catalog.Hnsw_TblType_Metadata, catalog.Hnsw_TblType_Storage}},
		{catalog.MoIndexCagraAlgo.ToString(), []string{catalog.Cagra_TblType_Metadata, catalog.Cagra_TblType_Storage}},
		{catalog.MoIndexIvfpqAlgo.ToString(), []string{catalog.Ivfpq_TblType_Metadata, catalog.Ivfpq_TblType_Storage}},
	} {
		for _, tc := range []struct {
			name, query, orderBy string
			searches             int
			fulltext2            bool
			exactSort            bool
			offset               bool
			force                bool
			prepare              bool
		}{
			{"filter only", "select id from docs where match(body) against('needle')", "", 1, false, false, false, false, false},
			{"scalar", "select id from docs where match(body) against('needle') and tag = 2", "", 1, false, false, false, false, false},
			{"projected score", "select id, match(body) against('needle') from docs where match(body) against('needle')", "", 2, false, false, false, false, false},
			// PRE evaluates each of the two MATCH filters on the membership producer and row fetch.
			{"both terms covered", "select id, match(body) against('special') from docs where match(body) against('needle') and match(body) against('special')", "", 4, false, false, false, false, false},
			{"wrapped covered driver", "select id, match(body) against('needle') from docs where match(body) against('needle') > 0", "", 2, false, false, false, false, false},
			{"distance alias covered", "select id, match(body) against('needle') as s, l2_distance(v,'[0,0]') as d from docs where match(body) against('needle')", "d", 2, false, false, false, false, false},
			{"if wrapped covered", "select id, if(match(body) against('needle'), 1, 0) from docs where match(body) against('needle')", "", 2, false, false, false, false, false},
			{"independent projected score", "select id, match(body) against('special') from docs where match(body) against('needle')", "", 2, false, true, false, false, false},
			{"independent projected score fulltext2", "select id, match(body) against('special') from docs where match(body) against('needle')", "", 2, true, true, false, false, false},
			{"wrapped independent projected score", "select id, round(match(body) against('special'), 3) from docs where match(body) against('needle')", "", 2, false, true, false, false, false},
			{"distance alias independent", "select id, match(body) against('special') as s, l2_distance(v,'[0,0]') as d from docs where match(body) against('needle')", "d", 2, false, true, false, false, false},
			{"case wrapped independent", "select id, case when match(body) against('special') > 0 then 1 else 0 end from docs where match(body) against('needle')", "", 2, false, true, false, false, false},
			{"covered and independent projection", "select id, match(body) against('needle'), match(body) against('special') from docs where match(body) against('needle')", "", 2, false, true, false, false, false},
			{"different match mode", "select id, match(body) against('needle') from docs where match(body) against('needle' in boolean mode)", "", 2, false, true, false, false, false},
			{"independent projected score with offset", "select id, match(body) against('special') from docs where match(body) against('needle')", "", 2, false, true, true, false, false},
			{"force independent projected score", "select id, match(body) against('special') from docs where match(body) against('needle')", "", 2, false, true, false, true, false},
			{"prepared independent projected score", "select id, match(body) against(?) from docs where match(body) against(?)", "", 2, false, true, false, false, true},
		} {
			t.Run(idx.algo+"/"+tc.name, func(t *testing.T) {
				ctx := newIvfFulltextMembershipTestContext(t, tc.fulltext2)
				if idx.algo != catalog.MoIndexIvfFlatAlgo.ToString() {
					table := ctx.tables["docs"]
					indexes := table.Indexes[:0]
					for _, def := range table.Indexes {
						if def.IndexAlgo != catalog.MoIndexIvfFlatAlgo.ToString() {
							indexes = append(indexes, def)
						}
					}
					for _, role := range idx.roles {
						def := &planpb.IndexDef{
							IndexName: "idx_v", IndexAlgo: idx.algo, IndexAlgoTableType: role,
							IndexTableName: idx.algo + "_" + role, Parts: []string{"v"},
							IndexAlgoParams: `{"op_type":"vector_l2_ops"}`, TableExist: true,
						}
						indexes = append(indexes, def)
						ctx.tables[def.IndexTableName] = &planpb.TableDef{Name: def.IndexTableName, TblId: 503}
						ctx.objects[def.IndexTableName] = &planpb.ObjectRef{Obj: 503, SchemaName: "test", ObjName: def.IndexTableName}
					}
					table.Indexes = indexes
				}

				mode := "pre"
				if tc.force {
					mode = "force"
				}
				pagination := "limit 7"
				if tc.offset {
					pagination = "limit 2 offset 1"
				}
				orderBy := tc.orderBy
				if orderBy == "" {
					orderBy = "l2_distance(v,'[0,0]')"
				}
				qry := buildIvfFulltextMembershipTestPlan(t, ctx,
					tc.query+" order by "+orderBy+" "+pagination+" by rank with option 'mode="+mode+"'", tc.prepare)
				fulltext, vector, membership := 0, 0, 0
				var visit func(int32)
				visit = func(id int32) {
					n := qry.Nodes[id]
					if n.NodeType == planpb.Node_JOIN && n.JoinType == planpb.Node_SEMI {
						membership++
					}
					if n.IndexSearchScan != nil {
						switch n.IndexSearchScan.Index.IndexAlgo {
						case catalog.MOIndexFullTextAlgo.ToString(), catalog.MoIndexFullText2Algo.ToString():
							fulltext++
						case idx.algo:
							vector++
						}
					}
					for _, child := range n.Children {
						visit(child)
					}
				}
				for _, root := range qry.Steps {
					visit(root)
				}
				if tc.exactSort {
					require.Zero(t, vector)
					require.Zero(t, membership)
					require.Equal(t, tc.searches, fulltext)
					require.Zero(t, countReachableFullTextMatches(qry))
					exactSort := false
					for _, node := range booleanFullTextNodes(qry, qry.Steps[0]) {
						if node.NodeType == planpb.Node_SORT {
							for _, order := range node.OrderBy {
								exactSort = exactSort || exprCallsFunc(order.Expr, "l2_distance") || order.Expr.GetCol() != nil
							}
						}
					}
					require.True(t, exactSort, "an independent projected MATCH must retain exact distance ordering")
					return
				}
				require.Equal(t, 1, vector)
				require.Positive(t, membership)
				require.Equal(t, tc.searches, fulltext)
				require.Zero(t, countReachableFullTextMatches(qry))
			})
		}
	}
}

// Equi-join vector Top-K replaces the indexed join side with a candidate PROJECT
// exporting only base columns under a fresh scan binding. When the projection
// requests a MATCH score from that indexed side, equi-join vector rewrite must
// decline so fulltext join-child resolution serves the score without 20105.
// Filter-only MATCH on the indexed side and projected MATCH on the other side
// remain vector-eligible.
func TestEquiJoinVectorFullTextProjectedMatch(t *testing.T) {
	for _, idx := range []struct {
		algo  string
		roles []string
	}{
		{catalog.MoIndexIvfFlatAlgo.ToString(), nil},
		{catalog.MoIndexHnswAlgo.ToString(), []string{catalog.Hnsw_TblType_Metadata, catalog.Hnsw_TblType_Storage}},
		{catalog.MoIndexCagraAlgo.ToString(), []string{catalog.Cagra_TblType_Metadata, catalog.Cagra_TblType_Storage}},
		{catalog.MoIndexIvfpqAlgo.ToString(), []string{catalog.Ivfpq_TblType_Metadata, catalog.Ivfpq_TblType_Storage}},
	} {
		for _, tc := range []struct {
			name    string
			sql     string
			wantVec bool
			minFTS  int
		}{
			{
				name:    "indexed side independent projected match",
				sql:     "select d.id, match(d.body) against('special') as s from docs d join meta m on d.id = m.id where match(d.body) against('needle') order by l2_distance(d.v,'[0,0]') limit 2",
				wantVec: false,
				minFTS:  2,
			},
			{
				name:    "indexed side covered projected match",
				sql:     "select d.id, match(d.body) against('needle') as s from docs d join meta m on d.id = m.id where match(d.body) against('needle') order by l2_distance(d.v,'[0,0]') limit 2",
				wantVec: false,
				minFTS:  1,
			},
			{
				name:    "indexed side projection only match",
				sql:     "select d.id, match(d.body) against('special') as s from docs d join meta m on d.id = m.id order by l2_distance(d.v,'[0,0]') limit 2",
				wantVec: false,
				minFTS:  1,
			},
			{
				name:    "indexed side distance alias and projected match",
				sql:     "select d.id, match(d.body) against('special') as s, l2_distance(d.v,'[0,0]') as dist from docs d join meta m on d.id = m.id where match(d.body) against('needle') order by dist limit 2",
				wantVec: false,
				minFTS:  2,
			},
			{
				name:    "indexed side filter only match stays vector eligible",
				sql:     "select d.id from docs d join meta m on d.id = m.id where match(d.body) against('needle') order by l2_distance(d.v,'[0,0]') limit 2",
				wantVec: true,
				minFTS:  1,
			},
			{
				name:    "other side independent projected match stays vector eligible",
				sql:     "select d.id, match(m.body) against('special') as s from docs d join meta m on d.id = m.id where match(m.body) against('needle') order by l2_distance(d.v,'[0,0]') limit 2",
				wantVec: true,
				minFTS:  2,
			},
		} {
			t.Run(idx.algo+"/"+tc.name, func(t *testing.T) {
				ctx := newIvfFulltextMembershipTestContext(t, false)
				if idx.algo != catalog.MoIndexIvfFlatAlgo.ToString() {
					table := ctx.tables["docs"]
					indexes := table.Indexes[:0]
					for _, def := range table.Indexes {
						if def.IndexAlgo != catalog.MoIndexIvfFlatAlgo.ToString() {
							indexes = append(indexes, def)
						}
					}
					for _, role := range idx.roles {
						def := &planpb.IndexDef{
							IndexName: "idx_v", IndexAlgo: idx.algo, IndexAlgoTableType: role,
							IndexTableName: idx.algo + "_" + role, Parts: []string{"v"},
							IndexAlgoParams: `{"op_type":"vector_l2_ops"}`, TableExist: true,
						}
						indexes = append(indexes, def)
						ctx.tables[def.IndexTableName] = &planpb.TableDef{Name: def.IndexTableName, TblId: 503}
						ctx.objects[def.IndexTableName] = &planpb.ObjectRef{Obj: 503, SchemaName: "test", ObjName: def.IndexTableName}
					}
					table.Indexes = indexes
				}
				meta := &planpb.TableDef{
					Name: "meta", TblId: 510,
					Cols: []*planpb.ColDef{
						{Name: "id", Typ: planpb.Type{Id: int32(types.T_int64), NotNullable: true}},
						{Name: "body", Typ: planpb.Type{Id: int32(types.T_text)}},
					},
					Pkey:          &planpb.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
					Name2ColIndex: map[string]int32{"id": 0, "body": 1},
					Indexes: []*planpb.IndexDef{
						{IndexName: "ix_meta_ft", IndexAlgo: catalog.MOIndexFullTextAlgo.ToString(), IndexTableName: "meta_ft", TableExist: true, Parts: []string{"body"}},
					},
				}
				ctx.tables["meta"] = meta
				ctx.objects["meta"] = &planpb.ObjectRef{Obj: 510, SchemaName: "test", ObjName: "meta"}
				ctx.tables["meta_ft"] = &planpb.TableDef{Name: "meta_ft", TblId: 511}
				ctx.objects["meta_ft"] = &planpb.ObjectRef{Obj: 511, SchemaName: "test", ObjName: "meta_ft"}

				qry := buildIvfFulltextMembershipTestPlan(t, ctx, tc.sql, false)
				require.Zero(t, countReachableFullTextMatches(qry))

				fulltext, vector := 0, 0
				var visit func(int32)
				visit = func(id int32) {
					n := qry.Nodes[id]
					if n.IndexSearchScan != nil {
						switch n.IndexSearchScan.Index.IndexAlgo {
						case catalog.MOIndexFullTextAlgo.ToString(), catalog.MoIndexFullText2Algo.ToString():
							fulltext++
						case idx.algo:
							vector++
						}
					}
					for _, child := range n.Children {
						visit(child)
					}
				}
				for _, root := range qry.Steps {
					visit(root)
				}
				require.GreaterOrEqual(t, fulltext, tc.minFTS)
				if tc.wantVec {
					require.Equal(t, 1, vector)
				} else {
					require.Zero(t, vector)
				}
			})
		}
	}
}
