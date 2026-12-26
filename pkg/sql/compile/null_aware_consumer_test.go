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
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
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

func TestNullAwareKeptOnlyUnderFullConsumer(t *testing.T) {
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
			restore := c.clearNullAwareWithoutFullConsumer(qry)
			require.Equal(t, tc.keeps, join.NullAwareOuter && join.NullAwareList)
			require.NotNil(t, restore)
			restore()
			require.True(t, join.NullAwareOuter && join.NullAwareList, "the plan is restored")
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
			restore := c.clearNullAwareWithoutFullConsumer(qry)
			require.Equal(t, tc.keeps, anti.NullAwareOuter)
			restore()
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
			restore := c.clearNullAwareWithoutFullConsumer(qry)
			require.Equal(t, tc.keeps, join.NullAwareOuter && join.NullAwareList)
			sensitive, limited := c.NullAwareSessionLimit()
			require.Equal(t, tc.sensitive, sensitive)
			require.Equal(t, tc.limited, limited)
			restore()
		})
	}
}
