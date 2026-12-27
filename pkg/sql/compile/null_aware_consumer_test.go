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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dependent"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashjoin"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// naQuery builds parents (root first, each the only child of the one before)
// above a null-aware ANTI join; equality chooses NOT IN over <op> ALL.
func naQuery(equality bool, parents ...*plan.Node) (*plan.Query, *plan.Node) {
	fn := "="
	if !equality {
		fn = ">"
	}
	obj := function.EncodeOverloadID(function.GREAT_THAN, 0)
	if equality {
		obj = function.EncodeOverloadID(function.EQUAL, 0)
	}
	join := &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_ANTI, NullAwareOuter: true, NullAwareList: true,
		OnList: []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: fn, Obj: obj}}}}}}
	nodes := append(parents, join)
	for i := range parents {
		parents[i].Children = []int32{int32(i + 1)}
	}
	return &plan.Query{Nodes: nodes, Steps: []int32{0}}, join
}

func TestNullAwareUnprovenProbeNeedsFullConsumer(t *testing.T) {
	limit := &plan.Expr{}
	project := func(l *plan.Expr) *plan.Node { return &plan.Node{NodeType: plan.Node_PROJECT, Limit: l} }
	for _, tc := range []struct {
		name     string
		equality bool
		parents  []*plan.Node
		keeps    bool
	}{
		{"client without a limit", true, []*plan.Node{project(nil)}, true},
		{"client with a limit", true, []*plan.Node{project(limit)}, false},
		{"aggregate under a limit", true, []*plan.Node{project(limit), {NodeType: plan.Node_AGG}}, true},
		{"sort with a limit", true, []*plan.Node{{NodeType: plan.Node_SORT, Limit: limit}}, true},
		{"aggregate with a limit", true, []*plan.Node{{NodeType: plan.Node_AGG, Limit: limit}}, false},
		{"window", true, []*plan.Node{project(nil), {NodeType: plan.Node_WINDOW}}, false},
		{"sample", true, []*plan.Node{project(nil), {NodeType: plan.Node_SAMPLE}}, false},
		{"write", true, []*plan.Node{{NodeType: plan.Node_MULTI_UPDATE}, {NodeType: plan.Node_PRE_INSERT}, project(nil)}, true},
		{"write through lock", true, []*plan.Node{{NodeType: plan.Node_MULTI_UPDATE}, {NodeType: plan.Node_LOCK_OP}, {NodeType: plan.Node_PRE_INSERT}, project(nil)}, true},
		{"limited write keeps early-stop path through lock", true, []*plan.Node{{NodeType: plan.Node_MULTI_UPDATE}, {NodeType: plan.Node_LOCK_OP}, {NodeType: plan.Node_PRE_INSERT}, project(limit)}, false},
		{"all under a limit keeps #35958's facts", false, []*plan.Node{project(limit)}, true},
		{"all under a window keeps #35958's facts", false, []*plan.Node{project(nil), {NodeType: plan.Node_WINDOW}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qry, join := naQuery(tc.equality, tc.parents...)
			c := &Compile{}
			c.planNullAwareConsumers(qry)
			physical := c.physicalAntiJoin(join)
			require.Equal(t, tc.keeps, physical.NullAwareOuter)
			require.Equal(t, tc.keeps, physical.NullAwareList)
			require.True(t, join.NullAwareOuter && join.NullAwareList, "logical join was changed")
		})
	}
}

// The probe of a join that can stop early is not read completely; its build is.
func TestNullAwareUnderJoins(t *testing.T) {
	for _, tc := range []struct {
		name  string
		join  *plan.Node
		build bool
		keeps bool
	}{
		{"probe of an inner join", &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER}, false, true},
		{"probe of a right semi join", &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_SEMI, IsRightJoin: true}, false, false},
		{"build of a join under a limit", &plan.Node{NodeType: plan.Node_JOIN, JoinType: plan.Node_INNER, Limit: &plan.Expr{}}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qry, anti := naQuery(true, &plan.Node{NodeType: plan.Node_PROJECT})
			other := &plan.Node{NodeType: plan.Node_TABLE_SCAN}
			qry.Nodes = append(qry.Nodes, tc.join, other)
			// root -> join(children: probe, build); the ANTI is the probe or the build.
			qry.Nodes[0].Children = []int32{2}
			if tc.build {
				tc.join.Children = []int32{3, 1}
			} else {
				tc.join.Children = []int32{1, 3}
			}
			c := &Compile{}
			c.planNullAwareConsumers(qry)
			require.Equal(t, tc.keeps, c.physicalAntiJoin(anti).NullAwareOuter)
			require.True(t, anti.NullAwareOuter)
		})
	}
}

// A cached prepared compile is built for the session's sql_select_limit at
// compile time, and records it only when it decided a join.
func TestNullAwareSessionLimitOfPreparedCompile(t *testing.T) {
	for _, tc := range []struct {
		name             string
		limit            uint64
		root             *plan.Node
		keeps, sensitive bool
		limited          bool
	}{
		{"unlimited session, rows to the client", ^uint64(0), &plan.Node{NodeType: plan.Node_PROJECT}, true, true, false},
		{"finite limit, rows to the client", 1, &plan.Node{NodeType: plan.Node_PROJECT}, false, true, true},
		{"finite limit, a sort reads everything", 1, &plan.Node{NodeType: plan.Node_SORT}, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qry, join := naQuery(true, tc.root)
			qry.ApplySqlSelectLimit = true
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.ApplySQLSelectLimit = true
			proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return tc.limit, nil })
			c := &Compile{isPrepare: true, proc: proc}
			c.planNullAwareConsumers(qry)
			physical := c.physicalAntiJoin(join)
			require.Equal(t, tc.keeps, physical.NullAwareOuter)
			require.Equal(t, tc.keeps, physical.NullAwareList)
			require.True(t, join.NullAwareOuter && join.NullAwareList, "logical join was changed")
			sensitive, limited := c.NullAwareSessionLimit()
			require.Equal(t, tc.sensitive, sensitive)
			require.Equal(t, tc.limited, limited)
		})
	}
}

// The list may produce a NULL despite a declared NOT NULL type, as with
// MAX over zero rows. Its input is already drained by the hash build.
func scanAntiQuery() (*plan.Query, *plan.Node, *plan.Node) {
	q, join := naQuery(true, &plan.Node{NodeType: plan.Node_PROJECT})
	q.StmtType = plan.Query_SELECT
	join.OnList = newShuffleJoinTestNode(1).OnList
	join.Children = []int32{2, 3}
	key := join.OnList[0].GetF().Args[0]
	scan := &plan.Node{
		NodeType:    plan.Node_TABLE_SCAN,
		ProjectList: []*plan.Expr{key},
		TableDef:    &plan.TableDef{Cols: []*plan.ColDef{{Typ: key.Typ}}},
	}
	list := &plan.Node{NodeType: plan.Node_AGG, ProjectList: []*plan.Expr{key}}
	q.Nodes = append(q.Nodes, scan, list)
	return q, join, scan
}

func TestNullAwareLimitedProbe(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(q *plan.Query, join, scan *plan.Node)
		keep   bool
	}{
		{"direct scan", nil, true},
		{"commuted key", func(_ *plan.Query, j, _ *plan.Node) {
			args := j.OnList[0].GetF().Args
			args[0], args[1] = args[1], args[0]
		}, true},
		{"unary probe", func(q *plan.Query, j, s *plan.Node) {
			q.Nodes = append(q.Nodes, &plan.Node{NodeType: plan.Node_FILTER, Children: []int32{2}, ProjectList: s.ProjectList})
			j.Children[0] = 4
		}, true},
		{"right anti has its own distribution rules", func(_ *plan.Query, j, _ *plan.Node) {
			j.IsRightJoin = true
		}, true},
		{"recursive input", func(_ *plan.Query, _, s *plan.Node) { s.NodeType = plan.Node_RECURSIVE_SCAN }, false},
		{"multi step", func(q *plan.Query, _, _ *plan.Node) { q.Steps = []int32{3, 0} }, false},
		{"correlation", func(q *plan.Query, _, _ *plan.Node) { q.Correlation = &plan.CorrelationSpec{} }, false},
		{"limited lock", func(q *plan.Query, _, _ *plan.Node) { q.Nodes[0].NodeType = plan.Node_LOCK_OP }, false},
		{"write", func(q *plan.Query, _, _ *plan.Node) { q.StmtType = plan.Query_UPDATE }, false},
		{"scan barrier", func(_ *plan.Query, _, s *plan.Node) { s.FilterIsBarrier = true }, false},
		{"runtime filter", func(_ *plan.Query, _, s *plan.Node) { s.RuntimeFilterProbeList = []*plan.RuntimeFilterSpec{{Tag: 1}} }, false},
		{"unbound key", func(_ *plan.Query, j, _ *plan.Node) {
			j.OnList[0].GetF().Args[1].GetCol().ColPos = 1
		}, false},
		{"fallible key", func(_ *plan.Query, j, _ *plan.Node) {
			j.OnList[0].GetF().Args[0] = &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "*"}}}}
		}, false},
		{"variable predicate", func(_ *plan.Query, _, s *plan.Node) {
			s.FilterList = []*plan.Expr{{Expr: &plan.Expr_V{V: &plan.VarRef{Name: "x"}}}}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, join, scan := scanAntiQuery()
			q.Nodes[0].Limit = &plan.Expr{}
			if tc.change != nil {
				tc.change(q, join, scan)
			}
			c := &Compile{}
			c.planNullAwareConsumers(q)
			op := c.physicalAntiJoin(join)
			require.Equal(t, tc.keep, op.NullAwareOuter)
			require.Equal(t, tc.keep, op.NullAwareList)
			require.True(t, join.NullAwareOuter && join.NullAwareList)
		})
	}
}

func TestNullAwarePreparedConsumerIsolation(t *testing.T) {
	q, join, scan := scanAntiQuery()
	q.ApplySqlSelectLimit = true
	prepare := func(limit uint64, calls *int) *Compile {
		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.ApplySQLSelectLimit = true
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			*calls += 1
			return limit, nil
		})
		return &Compile{isPrepare: true, proc: proc}
	}
	var calls int
	finite := prepare(1, &calls)
	unlimited := prepare(^uint64(0), &calls)
	join.NullAwareOuter = false
	finite.planNullAwareConsumers(q)
	require.Same(t, join, finite.physicalAntiJoin(join))
	sensitive, _ := finite.NullAwareSessionLimit()
	require.False(t, sensitive)
	require.Zero(t, calls, "both session limits use the same operators")

	scan.FilterIsBarrier = true
	finite.planNullAwareConsumers(q)
	unlimited.planNullAwareConsumers(q)
	require.Equal(t, 2, calls)
	require.False(t, finite.physicalAntiJoin(join).NullAwareList)
	require.True(t, unlimited.physicalAntiJoin(join).NullAwareList)
	require.False(t, join.NullAwareOuter)
	require.True(t, join.NullAwareList)
	finite.planNullAwareConsumers(nil)
	require.Same(t, join, finite.physicalAntiJoin(join), "do not carry a fallback into the next compile")
	sensitive, _ = finite.NullAwareSessionLimit()
	require.False(t, sensitive)
}

func TestNullAwareShuffleChoiceIsLocalToLayout(t *testing.T) {
	c := newCompileForShuffleJoinTest(t, engine.Nodes{{Addr: "cn1:6001", Mcpu: 2}})
	node := newShuffleJoinTestNode(2)
	node.JoinType, node.IsRightJoin, node.NullAwareList = plan.Node_ANTI, true, true
	for _, reuse := range []bool{true, false} {
		var probes []*Scope
		if reuse {
			probes = []*Scope{newShuffleJoinTestScope(t, c.cnList[0], 1), newShuffleJoinTestScope(t, c.cnList[0], 1)}
		} else {
			probes = []*Scope{newShuffleJoinTestScope(t, c.cnList[0], 2)}
		}
		build := newShuffleJoinTestScope(t, c.cnList[0], 2)
		scopes, physical := c.newShuffleJoinScopeListAtSides(probes, []*Scope{build}, node, c.cnList, false, true)
		t.Cleanup(func() { ReleaseScopes(scopes) })
		require.Len(t, scopes, 2)
		require.Equal(t, !reuse, physical.NullAwareList)
		require.True(t, node.NullAwareList)
	}
}

func TestNullAwareDependentFactoryRetainsConsumerChoice(t *testing.T) {
	q, join, scan := scanAntiQuery()
	q.Correlation = &plan.CorrelationSpec{}
	q.Nodes[0].Limit = &plan.Expr{}
	c := NewMockCompile(t)
	c.planNullAwareConsumers(q)
	factory, _, err := c.compileDependentKernel(join, []*plan.Node{scan, q.Nodes[3]})
	require.NoError(t, err)
	c.planNullAwareConsumers(nil)
	op, err := factory(c.proc, []*dependent.DemandInput{{}, {}})
	require.NoError(t, err)
	root := op.(*dependent.JoinKernel)
	defer func() {
		root.Free(c.proc, false, nil)
		root.Join.Free(c.proc, false, nil)
		root.Build.Free(c.proc, false, nil)
		root.Join.Release()
		root.Build.Release()
	}()
	hash := root.Join.(*hashjoin.HashJoin)
	require.False(t, hash.NullAwareList)
	require.False(t, hash.NullAwareOuter)
	require.False(t, root.Build.TrackNullKeys)
	require.True(t, join.NullAwareList && join.NullAwareOuter)
}
