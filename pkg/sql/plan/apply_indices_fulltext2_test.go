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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	fulltext2engine "github.com/matrixorigin/matrixone/pkg/fulltext2"
	ft2plan "github.com/matrixorigin/matrixone/pkg/fulltext2/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestFulltext2ParserFromParams(t *testing.T) {
	require.Equal(t, "", fulltext2ParserFromParams(""))
	require.Equal(t, "ngram", fulltext2ParserFromParams(`{"parser":"ngram"}`))
	require.Equal(t, "gojieba", fulltext2ParserFromParams(`{"parser":"gojieba","position_free":"true"}`))
	require.Equal(t, "", fulltext2ParserFromParams(`{no json`)) // malformed → default
	require.Equal(t, "", fulltext2ParserFromParams(`{"other":"x"}`))
}

func TestFulltext2PositionFreeFromParams(t *testing.T) {
	require.False(t, fulltext2PositionFreeFromParams(""))
	require.True(t, fulltext2PositionFreeFromParams(`{"position_free":"true"}`))
	require.False(t, fulltext2PositionFreeFromParams(`{"position_free":"false"}`))
	require.False(t, fulltext2PositionFreeFromParams(`{bad json`))
	require.False(t, fulltext2PositionFreeFromParams(`{"parser":"ngram"}`))
}

func ft2ScanNode(indexName, storeTbl, metaTbl string) *plan.Node {
	return &plan.Node{
		ObjRef: &plan.ObjectRef{SchemaName: "db"},
		TableDef: &plan.TableDef{
			Indexes: []*plan.IndexDef{
				{IndexName: indexName, IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: storeTbl},
				{IndexName: indexName, IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: metaTbl},
			},
		},
	}
}

func TestFindFulltext2IndexTables(t *testing.T) {
	b := &QueryBuilder{}
	node := ft2ScanNode("ft2idx", "__store", "__meta")
	idxdef := &plan.IndexDef{IndexName: "ft2idx"}

	store, meta, ok := b.findFulltext2IndexTables(node, idxdef)
	require.True(t, ok)
	require.Equal(t, "__store", store)
	require.Equal(t, "__meta", meta)

	// nil guards.
	_, _, ok = b.findFulltext2IndexTables(nil, idxdef)
	require.False(t, ok)
	_, _, ok = b.findFulltext2IndexTables(node, nil)
	require.False(t, ok)

	// only the storage sibling present → incomplete → ok=false.
	partial := &plan.Node{TableDef: &plan.TableDef{Indexes: []*plan.IndexDef{
		{IndexName: "ft2idx", IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "__store"},
	}}}
	_, _, ok = b.findFulltext2IndexTables(partial, idxdef)
	require.False(t, ok)
}

func TestBuildFulltext2SearchCfg(t *testing.T) {
	b := newSelectBuilder(t)
	node := ft2ScanNode("ft2idx", "__store", "__meta")

	// positional index, NL mode → cfg JSON with parser.
	idxdef := &plan.IndexDef{IndexName: "ft2idx", IndexAlgoParams: `{"parser":"ngram"}`}
	cfg, err := b.buildFulltext2SearchCfg(node, idxdef, int64(tree.FULLTEXT_NL))
	require.NoError(t, err)
	var m map[string]string
	require.NoError(t, json.Unmarshal([]byte(cfg), &m))
	require.Equal(t, "db", m["db"])
	require.Equal(t, "__store", m["index"])
	require.Equal(t, "__meta", m["metadata"])
	require.Equal(t, "ngram", m["parser"])

	// tables not found → error.
	_, err = b.buildFulltext2SearchCfg(node, &plan.IndexDef{IndexName: "missing"}, int64(tree.FULLTEXT_NL))
	require.ErrorContains(t, err, "not found")

	// POSITION_FREE index + non-BM25 mode → rejected.
	pf := &plan.IndexDef{IndexName: "ft2idx", IndexAlgoParams: `{"position_free":"true"}`}
	_, err = b.buildFulltext2SearchCfg(node, pf, int64(tree.FULLTEXT_NL))
	require.ErrorContains(t, err, "POSITION_FREE")

	// POSITION_FREE index + BM25 mode → allowed.
	cfg, err = b.buildFulltext2SearchCfg(node, pf, int64(tree.FULLTEXT_BM25))
	require.NoError(t, err)
	require.Contains(t, cfg, "__store")

	// JSONProbeMode with a recorded self-completing probe (jsonProbeTail keyed by the scan node id)
	// flips probe_tail on and carries the source table + pk the operator needs to run its
	// table_changes tail.
	b.jsonProbeTail = map[int32]jsonProbeTailInfo{node.NodeId: {
		whereSQL:   "json_extract_string(`j`, '$.foo') = 'needle'",
		displaySQL: "SELECT `id` FROM table_changes(...)",
	}}
	cfg, err = b.buildFulltext2SearchCfg(node, idxdef, fulltext2engine.JSONProbeMode)
	require.NoError(t, err)
	var mm map[string]any
	require.NoError(t, json.Unmarshal([]byte(cfg), &mm))
	require.Equal(t, true, mm["probe_tail"])
	require.Equal(t, "json_extract_string(`j`, '$.foo') = 'needle'", mm["probe_tail_where"])

	// MATCH mode → no probe_tail even with a stash present (whole current index, no tail).
	cfg, err = b.buildFulltext2SearchCfg(node, idxdef, int64(tree.FULLTEXT_NL))
	require.NoError(t, err)
	var matchCfg map[string]any
	require.NoError(t, json.Unmarshal([]byte(cfg), &matchCfg))
	_, hasProbeTail := matchCfg["probe_tail"]
	require.False(t, hasProbeTail)
}

func TestFulltext2JSONSearchModes(t *testing.T) {
	b := newSelectBuilder(t)
	node := ft2ScanNode("ft", "__store", "__meta")
	tuple := &plan.IndexDef{IndexName: "ft", IndexAlgoParams: `{"parser":"json","include_keys":"true","session_vars":{"cfg":{}}}`}
	flat := &plan.IndexDef{IndexName: "ft", IndexAlgoParams: `{"parser":"json","include_keys":"false","session_vars":{"cfg":{}}}`}
	value := &plan.IndexDef{IndexName: "ft", IndexAlgoParams: `{"parser":"json_value"}`}
	require.True(t, jsonIndexIncludeKeys(tuple))
	require.False(t, jsonIndexIncludeKeys(flat))
	for _, mode := range []int64{int64(tree.FULLTEXT_NL), int64(tree.FULLTEXT_BOOLEAN), int64(tree.FULLTEXT_BM25)} {
		_, err := b.buildFulltext2SearchCfg(node, tuple, mode)
		require.ErrorContains(t, err, "cannot serve MATCH()")
		for _, idx := range []*plan.IndexDef{flat, value} {
			_, err = b.buildFulltext2SearchCfg(node, idx, mode)
			require.NoError(t, err)
		}
	}
	for _, params := range []string{`{"parser":"json"}`, `{"parser":" JSON "}`, `{"parser":"json","include_keys":"unknown","position_free":"true"}`} {
		legacy := &plan.IndexDef{IndexName: "ft", IndexAlgoParams: params}
		for _, mode := range []int64{int64(tree.FULLTEXT_NL), int64(tree.FULLTEXT_BOOLEAN), int64(tree.FULLTEXT_BM25), fulltext2engine.JSONProbeMode} {
			_, err := b.buildFulltext2SearchCfg(node, legacy, mode)
			require.ErrorContains(t, err, "REBUILD")
		}
	}
	_, err := b.buildFulltext2SearchCfg(node, flat, fulltext2engine.JSONProbeMode)
	require.ErrorContains(t, err, "does not contain JSON tuples")
	_, err = b.buildFulltext2SearchCfg(node, tuple, fulltext2engine.JSONProbeMode)
	require.NoError(t, err)
}

func TestFulltext2PlanRejectsExcessiveBooleanNesting(t *testing.T) {
	b := newSelectBuilder(t)
	node := ft2ScanNode("ft2idx", "__store", "__meta")
	idxdef := &plan.IndexDef{
		IndexName: "ft2idx",
		IndexAlgo: catalog.MoIndexFullText2Algo.ToString(),
	}
	deep := strings.Repeat("(", fulltext2engine.MaxBooleanNestingDepth+1) + "alpha" +
		strings.Repeat(")", fulltext2engine.MaxBooleanNestingDepth+1)
	deepLit := &plan.Expr{
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: deep}}},
	}

	// Planner candidate-limit eligibility check must fail safely without stack overflow.
	huge := strings.Repeat("(", 100_000)
	matchExpr := &plan.Expr{
		Expr: &plan.Expr_F{F: &plan.Function{
			Args: []*plan.Expr{
				{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: huge}}}},
				{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: int64(tree.FULLTEXT_BOOLEAN)}}}},
			},
		}},
	}
	require.False(t, fulltext2ConjunctiveCandidateLimitEligible(matchExpr, idxdef))

	// buildFulltext2SearchScan rejects over-deep BOOLEAN literals at plan time.
	_, err := b.buildFulltext2SearchScan(
		NewBindContext(b, nil),
		node,
		idxdef,
		ft2plan.ScanOptions{Config: `{"index":"__store"}`, Mode: int64(tree.FULLTEXT_BOOLEAN)},
		deepLit,
		nil,
		ft2SearchBaseColDefs(),
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), err)
}
