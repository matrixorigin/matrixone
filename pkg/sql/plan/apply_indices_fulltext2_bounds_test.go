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
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	ft2plan "github.com/matrixorigin/matrixone/pkg/fulltext2/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestBoundedFulltextCandidateLimitMaxInt32(t *testing.T) {
	max32 := makePlan2Uint64ConstExprWithType(math.MaxInt32)
	one := makePlan2Uint64ConstExprWithType(1)
	max32MinusOne := makePlan2Uint64ConstExprWithType(math.MaxInt32 - 1)
	max32PlusOne := makePlan2Uint64ConstExprWithType(math.MaxInt32 + 1)
	maxU64 := makePlan2Uint64ConstExprWithType(math.MaxUint64)

	// LIMIT 1 OFFSET MaxInt32-1 -> sum == MaxInt32 (admitted).
	bound, ok := boundedFulltextCandidateLimit(one, max32MinusOne)
	require.True(t, ok)
	v, lit := getLiteralUint64(bound)
	require.True(t, lit)
	require.Equal(t, uint64(math.MaxInt32), v)

	// LIMIT 1 OFFSET MaxInt32 -> sum == MaxInt32+1 (declined -> unbounded streaming).
	bound, ok = boundedFulltextCandidateLimit(one, max32)
	require.False(t, ok)
	require.Nil(t, bound)

	// LIMIT MaxInt32+1 without OFFSET -> declined.
	bound, ok = boundedFulltextCandidateLimit(max32PlusOne, nil)
	require.False(t, ok)
	require.Nil(t, bound)

	// uint64 overflow -> declined.
	bound, ok = boundedFulltextCandidateLimit(one, maxU64)
	require.False(t, ok)
	require.Nil(t, bound)

	// candidateLimitForRule enforces rule eligibility, literal-only mode, and >MaxInt32 fallback.
	param := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_uint64)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	require.Nil(t, candidateLimitForRule(false, false, one, nil))
	require.Nil(t, candidateLimitForRule(true, false, one, max32))
	got := candidateLimitForRule(true, true, one, max32MinusOne)
	require.NotNil(t, got)
	v, lit = getLiteralUint64(got)
	require.True(t, lit)
	require.Equal(t, uint64(math.MaxInt32), v)
	require.Nil(t, candidateLimitForRule(true, true, param, nil))
	dyn := candidateLimitForRule(true, false, param, nil)
	require.NotNil(t, dyn)
	require.NotNil(t, dyn.GetP())
	require.Nil(t, candidateLimitForRule(true, false, param, one))
}

func TestFt2CoveredColDefsBindBySlotAvoidsReservedNameCollision(t *testing.T) {
	builder := &QueryBuilder{}
	scanNode := &plan.Node{
		TableDef: &plan.TableDef{
			Name: "docs",
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "body", Typ: plan.Type{Id: int32(types.T_text)}},
				{Name: catalog.FullText2Search_OutCol_Score, Typ: plan.Type{Id: int32(types.T_int32)}},
				{Name: catalog.FullText2Search_OutCol_DocId, Typ: plan.Type{Id: int32(types.T_varchar), Width: 32}},
				{Name: "__mo_ft_\u017fcore", Typ: plan.Type{Id: int32(types.T_int64)}},
			},
		},
	}

	colDefs, err := builder.ft2CoveredColDefs(scanNode, []string{
		catalog.FullText2Search_OutCol_Score,
		catalog.FullText2Search_OutCol_DocId,
		"__mo_ft_\u017fcore",
	})
	require.NoError(t, err)
	require.Len(t, colDefs, 5)
	require.Equal(t, catalog.FullText2Search_OutCol_DocId, colDefs[0].Name)
	require.Equal(t, catalog.FullText2Search_OutCol_Score, colDefs[1].Name)
	require.Equal(t, ft2plan.IncludeOutputAttr(0), colDefs[2].Name)
	require.Equal(t, int32(types.T_int32), colDefs[2].Typ.Id)
	require.Equal(t, ft2plan.IncludeOutputAttr(1), colDefs[3].Name)
	require.Equal(t, int32(types.T_varchar), colDefs[3].Typ.Id)
	require.Equal(t, ft2plan.IncludeOutputAttr(2), colDefs[4].Name)
	require.Equal(t, int32(types.T_int64), colDefs[4].Typ.Id)
}

func TestBuildFullTextIndexTableRejectsDuplicateInSameCreateTable(t *testing.T) {
	ctx := NewEmptyCompilerContext(nil)
	colMap := map[string]*ColDef{
		"id":    {Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
		"body":  {Name: "body", Typ: plan.Type{Id: int32(types.T_text)}},
		"title": {Name: "title", Typ: plan.Type{Id: int32(types.T_text)}},
	}
	mkFT2 := func(name string, cols ...string) *tree.FullTextIndex {
		parts := make([]*tree.KeyPart, len(cols))
		for i, c := range cols {
			parts[i] = &tree.KeyPart{ColName: tree.NewUnresolvedName(tree.NewCStr(c, 0))}
		}
		return &tree.FullTextIndex{Name: name, KeyParts: parts, IsV2: true}
	}

	// Same column defined twice in one CREATE TABLE must fail.
	ct := &plan.CreateTable{TableDef: &plan.TableDef{Name: "dup_t"}}
	err := buildFullTextIndexTable(ct, []*tree.FullTextIndex{
		mkFT2("ft_a", "body"),
		mkFT2("ft_b", "body"),
	}, colMap, nil, "id", ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, "same column")

	// Reordered same multi-column set in one CREATE TABLE must also fail.
	ct2 := &plan.CreateTable{TableDef: &plan.TableDef{Name: "dup_multi"}}
	err = buildFullTextIndexTable(ct2, []*tree.FullTextIndex{
		mkFT2("ft_a", "body", "title"),
		mkFT2("ft_b", "title", "body"),
	}, colMap, nil, "id", ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, "same column")

	// Classic FULLTEXT duplicate in one CREATE TABLE is also rejected consistently.
	mkClassicFT := func(name string, cols ...string) *tree.FullTextIndex {
		parts := make([]*tree.KeyPart, len(cols))
		for i, c := range cols {
			parts[i] = &tree.KeyPart{ColName: tree.NewUnresolvedName(tree.NewCStr(c, 0))}
		}
		return &tree.FullTextIndex{Name: name, KeyParts: parts, IsV2: false}
	}
	ct3 := &plan.CreateTable{TableDef: &plan.TableDef{Name: "dup_classic"}}
	err = buildFullTextIndexTable(ct3, []*tree.FullTextIndex{
		mkClassicFT("ft_c1", "body"),
		mkClassicFT("ft_c2", "body"),
	}, colMap, nil, "id", ctx)
	require.Error(t, err)
	require.ErrorContains(t, err, "same column")
}

func TestTryApplyCoveredFulltext2ExplainDisplayNameLegacyParamsOnly(t *testing.T) {
	builder, nodeID, projNode, sortNode, scanNode, idxdef := coveredFulltext2Fixture(t, nil)
	// Legacy params-only metadata: IncludedColumns is empty while IndexAlgoParams carries included_columns.
	idxdef.IncludedColumns = nil
	idxdef.IndexAlgoParams = `{"included_columns":"tag"}`

	handled, err := builder.tryApplyCoveredFulltext2(nodeID, projNode, sortNode, scanNode,
		[]int32{0}, []*plan.IndexDef{idxdef}, nil, nil, map[int32]int32{}, nil, nil, false)
	require.NoError(t, err)
	require.True(t, handled)

	ftNode := findCoveredFulltext2Scan(t, builder)
	ftTag := ftNode.BindingTags[0]
	require.Equal(t, ft2plan.IncludeOutputAttr(0), ftNode.TableDef.Cols[2].Name)
	require.Equal(t, "mo_fulltext_alias_0.tag", builder.nameByColRef[[2]int32{ftTag, 2}])
}
