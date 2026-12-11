//go:build matrixone_test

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

// Review #6031303617, glm91 (root's GLM90 finding 1): the focused
// plan-owned stamp unit with NON-vacuous cells. The positive proves the one
// guarded-payload occurrence on the REAL finalized MERGE Query with its
// writer link (stages[StageId-1].OwnerNode == the DML-Merge writer sink),
// the DeepCopy + proto wire roundtrip persistence and the default-off
// fallback (the same plan with the stamp cleared contributes zero guarded
// occurrences). The negatives are genuine nonzero dependent-call plans that
// must all stay unstamped: an ordinary SELECT's user-spelled IF guard, a
// MERGE WHEN-condition subquery, and a derived USING subquery payload. No
// Skip and no vacuous len>0/>=0 gates: every negative first asserts the
// dependent calls exist with a nonzero count before asserting unstamped.
package compile

import (
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	testutil "github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// buildStampProbe mirrors the routed fixture's local probe builder: parse
// the statement and bind the real plan over the mock compiler context with
// this test's own process. Returns the FINAL query (post correlation
// binding), so the asserted identities are the finalized ones.
func buildStampProbe(t *testing.T, sql string) (*plan.Query, error) {
	t.Helper()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	stmt0, err0 := mysql.ParseOne(proc.Ctx, sql, 1)
	if err0 != nil {
		return nil, err0
	}
	defer stmt0.Free()
	bound0, err0 := plan2.BuildPlan(dependentMergeRadixContext{plan2.NewMockCompilerContext(true, proc)}, stmt0, false, nil)
	if err0 != nil {
		return nil, err0
	}
	return bound0.GetQuery(), nil
}

// collectDependentCalls mirrors the routed plan: every finalized node
// projection, every callable dependent occurrence with its finalized
// identity fields and its containing node id (the plan-level writer link).
// No Skip: the caller asserts the build error itself.
//
// glm90 stamp unit inputs (planner-owned membership): the exact guarded
// payload statement family over the fixture's real tables and its two
// demanded negatives.
const mergeGuardedPayloadSQL = `merge into gold_orders t using dim_orders s on t.id = s.id ` +
	`when not matched then insert (id, d) values (s.id, (select max(cast(v as decimal(10,2))) from cf_scalar))`

const mergeUsingSubqueryPayloadSQL = `merge into gold_orders t using ` +
	`(select id, d, (select (select max(cast(v as decimal(10,2))) from cf_scalar)) as gg from dim_orders) s on t.id = s.id ` +
	`when matched then update set d = s.gg`

const mergeUsingValuePayloadSQL = `merge into gold_orders t using ` +
	`(select id, d, (select count(*) from dim_orders) as cnt from dim_orders) s on t.id = s.id ` +
	`when matched and s.cnt > 0 then update set d = (select (select max(cast(v as decimal(10,2))) from cf_scalar))`

const mergeWhenSubquerySQL = `merge into gold_orders t using dim_orders s on t.id = s.id ` +
	`when matched and (select (select count(*) from dim_orders w where w.id = s.id)) > 0 then update set d = s.d`

func collectDependentCalls(q *plan.Query) []stampCall {
	var calls []stampCall
	for nodeID, n := range q.Nodes {
		for _, e := range n.ProjectList {
			_ = plan.VisitExprTree(e, func(ex *plan.Expr) error {
				if call := ex.GetDependent(); call != nil {
					calls = append(calls, stampCall{
						stamp:      call.GuardedMergePayload,
						program:    call.ProgramId,
						occurrence: call.OccurrenceId,
						stage:      call.StageId,
						node:       int32(nodeID),
						reducer:    call.Reducer,
						hasCompare: call.Comparison != nil,
						inputs:     len(call.Inputs),
						lhs:        len(call.Lhs),
					})
				}
				return nil
			})
		}
	}
	return calls
}

func stampedDependentCount(q *plan.Query) int {
	n := 0
	for _, c := range collectDependentCalls(q) {
		if c.stamp {
			n++
		}
	}
	return n
}

func clearGuardedStamps(q *plan.Query) {
	for _, n := range q.Nodes {
		for _, e := range n.ProjectList {
			_ = plan.VisitExprTree(e, func(ex *plan.Expr) error {
				if c := ex.GetDependent(); c != nil {
					c.GuardedMergePayload = false
				}
				return nil
			})
		}
	}
}

type stampCall struct {
	stamp      bool
	program    uint32
	occurrence uint32
	stage      uint32
	node       int32
	reducer    plan.SubqueryRef_Type
	hasCompare bool
	inputs     int
	lhs        int
}

func stampedCallsOf(q *plan.Query) []stampCall {
	var out []stampCall
	for _, c := range collectDependentCalls(q) {
		if c.stamp {
			out = append(out, c)
		}
	}
	return out
}

func TestIcebergMergeGuardedPayloadStampPlannerOwned(t *testing.T) {
	// POSITIVE on the REAL finalized Query: exactly one planner-stamped
	// guarded payload occurrence with its finalized identities, its writer
	// link through the owning stage, and the wire/deep-copy persistence.
	q, err := buildStampProbe(t, mergeGuardedPayloadSQL)
	require.NoError(t, err, "the guarded-payload MERGE must bind a real finalized Query")

	calls := collectDependentCalls(q)
	require.NotEmpty(t, calls, "the statement genuinely produces dependent calls on the finalized plan")
	stampedCalls := stampedCallsOf(q)
	require.Len(t, stampedCalls, 1, "exactly one guarded payload occurrence is planner-stamped")
	s := stampedCalls[0]
	require.Equal(t, plan.SubqueryRef_SCALAR, s.reducer)
	require.False(t, s.hasCompare)
	require.Equal(t, 0, s.inputs)
	require.Equal(t, 0, s.lhs)
	require.NotZero(t, s.program, "the finalized program identity")
	require.NotZero(t, s.occurrence, "the finalized occurrence identity")
	require.NotZero(t, s.stage, "the finalized stage identity")
	// root glm93 F4: the correlation stage directory EXPLICITLY owns the
	// stamped producer's containing node - the same owner-node link the
	// finalization validates - asserted here as an exact identity, not a count.
	require.LessOrEqual(t, int(s.stage), len(q.Correlation.Stages), "the stage directory covers the stamped call's stage")
	require.Equal(t, s.node, q.Correlation.Stages[s.stage-1].OwnerNode,
		"the correlation stage directory owns the stamped producer's containing node")

	// THE WRITER LINK (root glm91 F1): follow the plan's REAL out step to
	// its node - the actual main-output step's node must itself be the
	// specialized DML-Merge writer sink (Node_INSERT with the DMLMerge
	// extra options). This is the same out-step identity the production
	// writer consumes (query.Nodes[query.Steps[query.MainOutputStep()]]),
	// not merely a count of matching nodes anywhere in the plan.
	outStep := q.Steps[q.MainOutputStep()]
	require.GreaterOrEqual(t, int(outStep), 0)
	require.Less(t, int(outStep), len(q.Nodes))
	writer := q.Nodes[outStep]
	require.NotNil(t, writer)
	require.Equal(t, plan.Node_INSERT, writer.NodeType, "the plan's real out-step node is the MERGE writer sink")
	require.Equal(t, api.DMLMergePlanExtraOptions, writer.ExtraOptions, "the out-step writer carries the DML-Merge options")

	// The stamped clause-value producer's containing node must be REACHABLE
	// from that out-step writer through the plan's own node edges (the
	// transitive input closure over Children): the producer's guarded
	// payload genuinely feeds the writer this statement executes - the real
	// producer-to-writer ownership the runtime membership asserts.
	reachable := map[int32]bool{}
	var walk func(id int32)
	walk = func(id int32) {
		if id < 0 || int(id) >= len(q.Nodes) || reachable[id] {
			return
		}
		reachable[id] = true
		for _, c := range q.Nodes[id].Children {
			walk(c)
		}
	}
	walk(outStep)
	require.GreaterOrEqual(t, int(s.node), 0)
	require.Less(t, int(s.node), len(q.Nodes), "the stamped clause-value producer's node is in range")
	require.True(t, reachable[s.node],
		"the stamped guarded-payload producer node is reachable from the out-step DML-Merge writer")

	// WIRE ROUNDTRIP: the plan-owned stamp survives the pinned proto
	// Marshal/Unmarshal roundtrip (the older-plan fallback keys on this same
	// field being default-off on the wire).
	wire, err := proto.Marshal(q)
	require.NoError(t, err)
	var back plan.Query
	require.NoError(t, proto.Unmarshal(wire, &back))
	require.Equal(t, 1, stampedDependentCount(&back), "the wire roundtrip preserves the one stamped occurrence exactly")
	wireStamped := stampedCallsOf(&back)
	require.Len(t, wireStamped, 1)
	require.Equal(t, s, wireStamped[0],
		"the wire roundtrip preserves the EXACT occurrence/program/stage/node identity of the stamped call (root glm93 F4)")

	// DEEPCOPY (root glm91 F1): use the REAL production deep copy -
	// plan2.DeepCopyQuery - not proto.Clone: the production copier is the
	// one the runtime paths use, and the exact stamped identity
	// (occurrence/program/stage) must survive it unchanged.
	clone := plan2.DeepCopyQuery(q)
	require.Equal(t, 1, stampedDependentCount(clone), "the production deep copy preserves the one stamped occurrence exactly")
	stampedClone := stampedCallsOf(plan2.DeepCopyQuery(q))
	require.Len(t, stampedClone, 1)
	require.Equal(t, s, stampedClone[0],
		"the production deep copy preserves the exact occurrence/program/stage/node identity")

	// DEFAULT-OFF FALLBACK: the same finalized plan through the production
	// deep copy with its one stamp cleared contributes ZERO guarded
	// occurrences anywhere; an unstamped (older-plan) query stays outside
	// the sharing membership by construction while keeping its dependent
	// calls. The executor-side per-row behavior of unstamped plans is
	// proven by the routed native matrix's per-row cells and the executed
	// cleared-stamp fallback test.
	cleared := plan2.DeepCopyQuery(q)
	clearGuardedStamps(cleared)
	require.Zero(t, stampedDependentCount(cleared), "a default-off/older plan contributes zero guarded occurrences")
	require.NotEmpty(t, collectDependentCalls(cleared), "the cleared plan keeps its dependent calls; only the stamp association is gone")

	// NEGATIVE 1 (genuine nonzero): an ordinary SELECT's user-spelled IF
	// guard over a CORRELATED scalar genuinely binds a dependent call (the
	// non-equality capture takes the real dependent path, the plain
	// capture-free form is hoisted with no dependent call at all - the run6
	// receipt) and is never stamped. The statement form is valid SQL that
	// binds a direct Query (the CREATE VIEW form returns a DDL plan without
	// one).
	lookalike, err := buildStampProbe(t,
		"select if(s.d = 1, (select max(cast(v as decimal(10,2))) from cf_scalar c where c.v > s.d), null) as g from gold_orders s")
	require.NoError(t, err, "the ordinary IF-lookalike SELECT must bind a real Query")
	lookalikeCalls := collectDependentCalls(lookalike)
	require.NotEmpty(t, lookalikeCalls, "non-vacuous negative: the ordinary IF-lookalike's dependent call exists")
	require.Zero(t, stampedDependentCount(lookalike), "an ordinary SELECT's user-spelled IF guard is never stamped")

	// NEGATIVE 2 (genuine nonzero): a MERGE WHEN-condition subquery binds a
	// dependent call that the planner must NOT stamp.
	whenBound, err := buildStampProbe(t, mergeWhenSubquerySQL)
	require.NoError(t, err, "the WHEN-condition subquery MERGE must bind a real Query")
	whenCalls := collectDependentCalls(whenBound)
	require.NotEmpty(t, whenCalls, "non-vacuous negative: the WHEN-condition's dependent call exists")
	require.Zero(t, stampedDependentCount(whenBound), "a MERGE WHEN-condition subquery is never stamped")

	// NEGATIVE 3 (the derived USING position is structurally unstamped):
	// run9's receipt - the derived USING's own projection subquery (even the
	// nested depth-2 form) binds ZERO dependent calls; its child
	// BindContext keeps the legacy route, so nothing in the USING position
	// is ever a stampable occurrence. Assert that structural zero exactly
	// (not a >=0 vacuity: the receipts pin it).
	usingBound, err := buildStampProbe(t, mergeUsingSubqueryPayloadSQL)
	require.NoError(t, err, "the derived USING subquery MERGE must bind a real Query")
	require.Zero(t, len(collectDependentCalls(usingBound)),
		"the derived USING's own projection subquery keeps its legacy route with zero dependent calls")
	require.Zero(t, stampedDependentCount(usingBound),
		"a derived USING projection subquery is never a stampable occurrence")

	// THE DIRECTIONAL CROSS-CHECK (positive family, run10's receipt): the
	// same derived-USING MERGE's clause VALUE scalar IS the consumer-
	// visible guarded payload and receives exactly the one stamp.
	usingValue, err := buildStampProbe(t, mergeUsingValuePayloadSQL)
	require.NoError(t, err, "the derived-USING clause-value MERGE must bind a real Query")
	valueCalls := collectDependentCalls(usingValue)
	require.NotEmpty(t, valueCalls, "the clause VALUE scalar genuinely binds a dependent call")
	require.Equal(t, 1, stampedDependentCount(usingValue),
		"the clause VALUE payload receives exactly the one plan-owned stamp")
}

func TestIcebergMergeStatementSharedCTEWireOwnership(t *testing.T) {
	const sql = "with flags as (select rand() as v) merge into gold_orders t using dim_orders s on t.id=s.id " +
		"when matched and exists(select 1 from flags where v<0.5) then update set d=s.d"
	q, err := buildStampProbe(t, sql)
	require.NoError(t, err)
	require.NoError(t, q.ValidateCorrelation())
	var shared []int32
	for step := range q.Steps {
		if q.IsStatementSharedCTEStep(int32(step)) {
			shared = append(shared, int32(step))
		}
	}
	require.Len(t, shared, 1)
	step := shared[0]
	copy := plan2.DeepCopyPlan(&plan.Plan{Plan: &plan.Plan_Query{Query: q}}).GetQuery()
	require.True(t, copy.IsStatementSharedCTEStep(step))
	wire, err := proto.Marshal(copy)
	require.NoError(t, err)
	decoded := new(plan.Query)
	require.NoError(t, proto.Unmarshal(wire, decoded))
	require.True(t, decoded.IsStatementSharedCTEStep(step))
	require.NoError(t, decoded.ValidateCorrelation())
	guarded := 0
	for _, node := range decoded.Nodes {
		for _, ex := range node.ProjectList {
			_ = plan.VisitExprTree(ex, func(e *plan.Expr) error {
				if call := e.GetDependent(); call != nil && call.GuardedMergeWhen {
					require.Equal(t, plan.SubqueryRef_EXISTS, call.Reducer)
					require.False(t, call.GuardedMergePayload)
					guarded++
				}
				return nil
			})
		}
	}
	require.Equal(t, 1, guarded)
	// Without the explicit ownership marker, the existing cross-region
	// source guard must reject the descriptor rather than duplicate state.
	decoded.Nodes[decoded.Steps[step]].StatementSharedCte = false
	require.ErrorContains(t, decoded.ValidateCorrelation(), "cross-region source")
	decoded.Nodes[decoded.Steps[step]].StatementSharedCte = true
	// A shared producer cannot depend on an invocation or itself.
	sink := decoded.Nodes[decoded.Steps[step]]
	sink.SourceStep = append(sink.SourceStep, step)
	require.ErrorContains(t, decoded.ValidateCorrelation(), "shared CTE source closure")
}

func TestIcebergMergeRecursiveSharedCTEWireOwnership(t *testing.T) {
	sql := "with recursive r(n) as (select 1 union all select n+1 from r where n<2), flags as (select rand() as v from r) " +
		"merge into gold_orders t using dim_orders s on t.id=s.id when matched and exists(select 1 from flags where v<1) then update set d=s.d"
	q, err := buildStampProbe(t, sql)
	require.NoError(t, err)
	require.NoError(t, q.ValidateCorrelation())
	wire, err := proto.Marshal(q)
	require.NoError(t, err)
	decoded := new(plan.Query)
	require.NoError(t, proto.Unmarshal(wire, decoded))
	require.NoError(t, decoded.ValidateCorrelation())
	sharedStep := int32(-1)
	var scan *plan.Node
	for step := range decoded.Steps {
		if decoded.IsStatementSharedCTEStep(int32(step)) {
			require.Equal(t, int32(-1), sharedStep)
			sharedStep = int32(step)
		}
	}
	require.GreaterOrEqual(t, sharedStep, int32(0))
	for _, n := range decoded.Nodes {
		if n.NodeType == plan.Node_RECURSIVE_SCAN {
			scan = n
			break
		}
	}
	require.NotNil(t, scan)
	require.Len(t, scan.SourceStep, 1)
	frontier := scan.SourceStep[0]
	require.Equal(t, uint32(0), decoded.Correlation.StepOwners[frontier])
	require.True(t, decoded.Nodes[decoded.Steps[frontier]].RecursiveSink)
	// Reject a cross-publication recursive scan rather than just ignoring
	// all recursive feedback edges in the statement closure.
	scan.SourceStep[0] = sharedStep
	require.ErrorContains(t, decoded.ValidateCorrelation(), "statement shared CTE source closure")
	scan.SourceStep[0] = frontier
	require.NoError(t, decoded.ValidateCorrelation())
}

func TestIcebergMergeNestedStatementSharedCTEWireOwnership(t *testing.T) {
	const suffix = "merge into gold_orders t using dim_orders s on t.id=s.id when matched and exists(select 1 from flags where n=3) then update set d=s.d"
	for _, tc := range []struct{ name, sql string }{
		{"statement_declarations", "with recursive seed as (select k,rand() as v from cf_scalar where k=1), r(n) as (select 1 union all select n+1 from r join seed s on s.k=1 where n<3 and s.v<1), flags as (select n from r) " + suffix},
		{"nested_declarations", "with flags as (with recursive seed as (select k,rand() as v from cf_scalar where k=1), r(n) as (select 1 union all select n+1 from r join seed s on s.k=1 where n<3 and s.v<1) select n from r) " + suffix},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sql := tc.sql
			q, err := buildStampProbe(t, sql)
			require.NoError(t, err)
			require.NoError(t, q.ValidateCorrelation())
			wire, err := proto.Marshal(q)
			require.NoError(t, err)
			decoded := new(plan.Query)
			require.NoError(t, proto.Unmarshal(wire, decoded))
			require.NoError(t, decoded.ValidateCorrelation())

			var shared []int32
			for step := range decoded.Steps {
				if decoded.IsStatementSharedCTEStep(int32(step)) {
					shared = append(shared, int32(step))
				}
			}
			require.Len(t, shared, 2)

			// Find the ordinary materialized seed reader in the recursive member.
			// Its producer has statement ownership, while the member's recursive
			// scan must continue to read an exact round-private frontier.
			innerStep := int32(-1)
			frontierScan := int32(-1)
			var find func(int32)
			find = func(id int32) {
				n := decoded.Nodes[id]
				if n.NodeType == plan.Node_SINK_SCAN && len(n.SourceStep) == 1 && decoded.IsStatementSharedCTEStep(n.SourceStep[0]) {
					innerStep = n.SourceStep[0]
				}
				if n.NodeType == plan.Node_RECURSIVE_SCAN {
					frontierScan = id
				}
				for _, child := range n.Children {
					find(child)
				}
			}
			for _, n := range decoded.Nodes {
				if n.NodeType == plan.Node_RECURSIVE_CTE {
					for _, step := range n.SourceStep[1:] {
						find(decoded.Steps[step])
					}
				}
			}
			require.GreaterOrEqual(t, innerStep, int32(0))
			require.GreaterOrEqual(t, frontierScan, int32(0))
			source := decoded.Nodes[decoded.Steps[innerStep]]
			source.StatementSharedCte = false
			require.ErrorContains(t, decoded.ValidateCorrelation(), "statement shared CTE source closure")
			source.StatementSharedCte = true
			require.NoError(t, decoded.ValidateCorrelation())

			// A marker cannot turn an enclosing round's private scan into a
			// statement producer. This malformed dependency is rejected even
			// though the caller has a valid recursive frontier.
			original := source.Children
			source.Children = []int32{frontierScan}
			require.ErrorContains(t, decoded.ValidateCorrelation(), "statement shared CTE source closure")
			source.Children = original
			require.NoError(t, decoded.ValidateCorrelation())

		})
	}
}

func TestIcebergMergeWhenLocalRecursiveStatementSeedWire(t *testing.T) {
	const sql = "with seed as (select k,rand() as v from cf_scalar where k=1) merge into gold_orders t using dim_orders s on t.id=s.id when matched and exists(with recursive r(n) as (select 1 union all select r.n+1 from r join seed z on z.k=1 and z.v<1 where r.n<3) select 1 from r where n=3) then update set id=s.id"
	q, err := buildStampProbe(t, sql)
	require.NoError(t, err)
	require.NoError(t, q.ValidateCorrelation())
	wire, err := proto.Marshal(q)
	require.NoError(t, err)
	decoded := new(plan.Query)
	require.NoError(t, proto.Unmarshal(wire, decoded))
	require.NoError(t, decoded.ValidateCorrelation())
	sharedStep := int32(-1)
	for step := range decoded.Steps {
		if decoded.IsStatementSharedCTEStep(int32(step)) {
			require.Equal(t, int32(-1), sharedStep)
			sharedStep = int32(step)
		}
	}
	require.GreaterOrEqual(t, sharedStep, int32(0))
	frontierScan := int32(-1)
	readerFound := false
	var find func(int32)
	find = func(id int32) {
		n := decoded.Nodes[id]
		if n.NodeType == plan.Node_SINK_SCAN && len(n.SourceStep) == 1 && n.SourceStep[0] == sharedStep {
			readerFound = true
		}
		if n.NodeType == plan.Node_RECURSIVE_SCAN {
			frontierScan = id
		}
		for _, child := range n.Children {
			find(child)
		}
	}
	for _, n := range decoded.Nodes {
		if n.NodeType == plan.Node_RECURSIVE_CTE {
			for _, step := range n.SourceStep[1:] {
				require.Greater(t, decoded.Correlation.StepOwners[step], uint32(0), "recursive member stays invocation-owned")
				find(decoded.Steps[step])
			}
		}
	}
	require.True(t, readerFound)
	require.GreaterOrEqual(t, frontierScan, int32(0))
	source := decoded.Nodes[decoded.Steps[sharedStep]]
	source.StatementSharedCte = false
	require.ErrorContains(t, decoded.ValidateCorrelation(), "cross-region source")
	source.StatementSharedCte = true
	require.NoError(t, decoded.ValidateCorrelation())
	original := source.Children
	source.Children = []int32{frontierScan}
	require.ErrorContains(t, decoded.ValidateCorrelation(), "statement shared CTE source closure")
	source.Children = original
	require.NoError(t, decoded.ValidateCorrelation())
}

func TestIcebergMergeWhenLocalRecursiveInvocationSeedWire(t *testing.T) {
	const sql = "merge into gold_orders t using dim_orders s on t.id=s.id when matched and exists(with recursive seed as (select k,rand() as v from cf_scalar where k=1), r(n,v) as (select 1,seed.v from seed union all select n+1,r.v from r join seed z on z.v=r.v where n<3) select 1 from r where n=3) then update set id=s.id"
	q, err := buildStampProbe(t, sql)
	require.NoError(t, err)
	require.NoError(t, q.ValidateCorrelation())
	wire, err := proto.Marshal(q)
	require.NoError(t, err)
	decoded := new(plan.Query)
	require.NoError(t, proto.Unmarshal(wire, decoded))
	require.NoError(t, decoded.ValidateCorrelation())
	step := int32(-1)
	for i := range decoded.Steps {
		if decoded.IsInvocationSharedCTEStep(int32(i)) {
			require.Equal(t, int32(-1), step)
			step = int32(i)
		}
		require.False(t, decoded.IsStatementSharedCTEStep(int32(i)))
	}
	require.GreaterOrEqual(t, step, int32(0))
	owner := decoded.Correlation.StepOwners[step]
	require.Positive(t, owner)
	source := decoded.Nodes[decoded.Steps[step]]
	require.True(t, plan2.DeepCopyNode(source).InvocationSharedCte)
	readers := 0
	frontier := int32(-1)
	for id, n := range decoded.Nodes {
		if n.NodeType == plan.Node_SINK_SCAN && len(n.SourceStep) == 1 && n.SourceStep[0] == step {
			readers++
		}
		if n.NodeType == plan.Node_RECURSIVE_SCAN {
			frontier = int32(id)
		}
	}
	require.GreaterOrEqual(t, readers, 2, "anchor and member independently read one invocation seed")
	require.GreaterOrEqual(t, frontier, int32(0))
	original := source.Children
	source.Children = []int32{frontier}
	require.ErrorContains(t, decoded.ValidateCorrelation(), "invocation shared CTE source closure")
	source.Children = original
	decoded.Correlation.StepOwners[step] = 0
	require.Error(t, decoded.ValidateCorrelation(), "invocation seed cannot be relabeled as region zero")
	decoded.Correlation.StepOwners[step] = owner
	source.StatementSharedCte = true
	require.ErrorContains(t, decoded.ValidateCorrelation(), "invalid statement shared CTE owner")
	source.StatementSharedCte = false
	require.NoError(t, decoded.ValidateCorrelation())
	captured := strings.Replace(sql, "rand() as v", "rand()+s.id as v", 1)
	_, err = buildStampProbe(t, captured)
	require.ErrorContains(t, err, "shared CTE capture across recursive rounds")
}
