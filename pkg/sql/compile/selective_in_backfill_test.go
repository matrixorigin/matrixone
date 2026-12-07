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

package compile

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/indexbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_scan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type selectiveInTestRelation struct {
	engine.Relation
	limits   []int
	prefixes [][]string
}

func (r *selectiveInTestRelation) CachedIndexPrefixExceeds(_ context.Context, v *vector.Vector, limit int) bool {
	r.limits = append(r.limits, limit)
	keys := make([]string, v.Length())
	for i := range keys {
		keys[i] = string(v.GetBytesAt(i))
	}
	r.prefixes = append(r.prefixes, keys)
	return len(keys) != 0 && keys[0] == "hot"
}

func TestSelectiveInBackfillUsesExecutionPrefixes(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	payload := func(values ...string) []byte {
		v := vector.NewVec(types.T_varchar.ToType(), mp)
		defer v.Free(mp)
		for _, key := range values {
			require.NoError(t, vector.AppendBytes(v, []byte(key), false, mp))
		}
		data, err := v.MarshalBinary()
		require.NoError(t, err)
		return data
	}
	filter := func(rhs *plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: "prefix_in"},
			Args: []*plan.Expr{{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}, rhs},
		}}}
	}
	planRHS := &plan.Expr{Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Data: payload("plan", "only")}}}
	node := &plan.Node{
		NodeType:      plan.Node_TABLE_SCAN,
		ExtraOptions:  plan2.SelectiveInBackfillOption,
		IndexScanInfo: plan.IndexScanInfo{IsIndexScan: true},
		TableDef:      &plan.TableDef{Cols: []*plan.ColDef{{Name: catalog.IndexTableIndexColName}}},
		FilterList:    []*plan.Expr{filter(planRHS)},
	}
	spec := &plan.RuntimeFilterSpec{Tag: 17, UpperLimit: 31}
	build := indexbuild.NewArgument()
	defer build.Release()
	build.RuntimeFilterSpec = spec
	rel := &selectiveInTestRelation{}
	fold := &plan.FoldVal{Data: payload("cold", "another")}
	s := &Scope{
		DataSource: &Source{node: node, Rel: rel,
			FilterList: []*plan.Expr{filter(&plan.Expr{Expr: &plan.Expr_Fold{Fold: fold}})}},
		RootOp:   build,
		NodeInfo: engine.Node{CNCNT: 1, Mcpu: 1},
		Proc:     &process.Process{Ctx: context.Background()},
	}
	c := &Compile{}
	require.False(t, s.skipSelectiveInBackfill(c), "only a direct hidden-index scan may be skipped")
	build.AppendChild(&table_scan.TableScan{})
	require.False(t, s.skipSelectiveInBackfill(c))
	fold.Data = payload("hot", "another")
	fold.IsConst = true
	require.False(t, s.skipSelectiveInBackfill(c), "scalar folds cannot represent a prefix list")
	fold.IsConst = false
	spec.MustApply = true
	require.False(t, s.skipSelectiveInBackfill(c))
	spec.MustApply = false
	s.DataSource.FilterList = append(s.DataSource.FilterList, node.FilterList[0])
	require.False(t, s.skipSelectiveInBackfill(c), "additional index predicates invalidate the count proof")
	s.DataSource.FilterList = s.DataSource.FilterList[:1]
	readers, cutoff, err := s.buildReaders(c)
	require.NoError(t, err)
	require.False(t, cutoff)
	require.Len(t, readers, 1)
	require.IsType(t, &readutil.EmptyReader{}, readers[0])
	require.NoError(t, readers[0].Close())
	require.Equal(t, []int{31, 31}, rel.limits)
	require.Equal(t, [][]string{{"cold", "another"}, {"hot", "another"}}, rel.prefixes)

	var decoded vector.Vector
	require.True(t, decodeSelectiveInBackfillPrefixes(node, node.FilterList, &decoded))
	require.Equal(t, "plan", string(decoded.GetBytesAt(0)))
	require.Equal(t, "only", string(decoded.GetBytesAt(1)))
}

func TestSessionLimitSkipsSelectiveIn(t *testing.T) {
	const capRows int32 = 31
	const (
		baseID int32 = iota
		hiddenID
		joinID
		innerProjectID
		rootID
	)
	newFixture := func(t *testing.T) (*Compile, *plan.Node) {
		hidden := &plan.Node{NodeId: hiddenID, NodeType: plan.Node_TABLE_SCAN, ExtraOptions: plan2.SelectiveInBackfillOption}
		q := &plan.Query{
			StmtType: plan.Query_SELECT, ApplySqlSelectLimit: true, Steps: []int32{rootID},
			Nodes: []*plan.Node{
				{NodeId: baseID, NodeType: plan.Node_TABLE_SCAN},
				hidden,
				{NodeId: joinID, NodeType: plan.Node_JOIN, JoinType: plan.Node_INDEX, Children: []int32{baseID, hiddenID}},
				{NodeId: innerProjectID, NodeType: plan.Node_PROJECT, Children: []int32{joinID}},
				{NodeId: rootID, NodeType: plan.Node_PROJECT, Children: []int32{innerProjectID}},
			},
		}
		c := &Compile{
			pn:   &plan.Plan{Plan: &plan.Plan_Query{Query: q}},
			stmt: &tree.Select{Select: &tree.SelectClause{}},
			proc: &process.Process{Ctx: t.Context(), Base: &process.BaseProcess{
				SessionInfo: process.SessionInfo{ApplySQLSelectLimit: true},
			}},
		}
		return c, hidden
	}
	t.Run("resolves each execution", func(t *testing.T) {
		c, hidden := newFixture(t)
		var limit uint64
		calls := 0
		c.proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
			require.Equal(t, plan2.SQLSelectLimitVariable, name)
			require.True(t, system)
			require.False(t, global)
			calls++
			return limit, nil
		})
		for i, tc := range []struct {
			limit uint64
			skip  bool
		}{
			{2, true}, {math.MaxUint64, false}, {3, true},
			{uint64(capRows), false}, {uint64(capRows) + 1, false}, {0, true},
		} {
			limit = tc.limit
			require.Equal(t, tc.skip, c.sessionLimitSkipsSelectiveIn(hidden, capRows), "sql_select_limit=%d", limit)
			require.Equal(t, i+1, calls, "each call must read the current session value")
		}
	})

	for _, tc := range []struct {
		name string
		edit func(*Compile, *plan.Query)
	}{
		{"explicit LIMIT", func(_ *Compile, q *plan.Query) { q.ApplySqlSelectLimit = false }},
		{"explicit OFFSET", func(_ *Compile, q *plan.Query) { q.Nodes[rootID].Offset = plan2.MakePlan2Uint64ConstExprWithType(1) }},
		{"SQL_CALC_FOUND_ROWS", func(c *Compile, _ *plan.Query) { c.stmt = sqlCalcFoundRowsTestStatement() }},
		{"aggregate", func(_ *Compile, q *plan.Query) { q.Nodes[innerProjectID].NodeType = plan.Node_AGG }},
		{"correlated subquery", func(_ *Compile, q *plan.Query) { q.Correlation = &plan.CorrelationSpec{} }},
		{"other step", func(_ *Compile, q *plan.Query) { q.Steps = []int32{baseID, rootID} }},
		{"different build", func(_ *Compile, q *plan.Query) {
			other := *q.Nodes[hiddenID]
			q.Nodes[hiddenID] = &other
		}},
		{"hidden scan on the left", func(_ *Compile, q *plan.Query) { q.Nodes[joinID].Children = []int32{hiddenID, baseID} }},
		{"non-SELECT", func(_ *Compile, q *plan.Query) { q.StmtType = plan.Query_INSERT }},
		{"internal session", func(c *Compile, _ *plan.Query) { c.proc.Base.SessionInfo.ApplySQLSelectLimit = false }},
		{"no resolver", func(c *Compile, _ *plan.Query) { c.proc.SetResolveVariableFunc(nil) }},
		{"resolver error", func(c *Compile, _ *plan.Query) {
			c.proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return uint64(1), errors.New("not resolved") })
		}},
		{"resolver wrong type", func(c *Compile, _ *plan.Query) {
			c.proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return int64(1), nil })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, hidden := newFixture(t)
			c.proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return uint64(1), nil })
			tc.edit(c, c.pn.GetQuery())
			require.False(t, c.sessionLimitSkipsSelectiveIn(hidden, capRows))
		})
	}
}
