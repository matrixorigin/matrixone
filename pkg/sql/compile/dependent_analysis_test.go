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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dependent"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// A correlated query runs its plan nodes inside one dependent operator.
// EXPLAIN ANALYZE must still report each node; the recursive CTE counts its
// anchor and member rows but not its round markers.
func TestDependentAnalysisPublishesEachNode(t *testing.T) {
	for _, tc := range []struct {
		name                string
		sql                 string
		cteInput, cteOutput int64
	}{
		// n1 = 1, 2 and 3 produce 3, 2 and 1 rows.
		{"union all",
			`SELECT (WITH RECURSIVE x(k) AS (SELECT (SELECT n1.N_NATIONKEY) UNION ALL SELECT k+1 FROM x WHERE k<3) SELECT COUNT(*) FROM x) FROM NATION n1`,
			6, 6},
		// Each member repeats its anchor row, which UNION drops.
		{"union distinct",
			`SELECT (WITH RECURSIVE x(k) AS (SELECT (SELECT n1.N_NATIONKEY) UNION SELECT k FROM x) SELECT COUNT(*) FROM x) FROM NATION n1`,
			6, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			rt := moruntime.ServiceRuntime(proc.GetService())
			previous, _ := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
			defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion119)
			stmts, err := mysql.Parse(proc.Ctx, tc.sql, 1)
			require.NoError(t, err)
			defer stmts[0].Free()
			mock := plan2.NewMockOptimizer(true, proc)
			query, err := plan2.NewBaseOptimizer(mock.CurrentContext()).Optimize(stmts[0], false, nil)
			require.NoError(t, err)
			require.NotNil(t, query.Correlation)
			budget, err := proc.GetExecutionResourceBudget()
			require.NoError(t, err)
			registry, err := mpool.NewAllocationAccountRegistry(1, 8192)
			require.NoError(t, err)
			account, err := registry.OpenWithController(1<<28, budget)
			require.NoError(t, err)
			defer func() {
				account.Seal()
				_, err := registry.Finalize(account)
				require.NoError(t, err)
			}()
			c := &Compile{proc: proc, stmt: stmts[0]}
			template, err := dependent.Compile(proc.Ctx, query, nationFixtureSources, c.compileDependentKernel)
			require.NoError(t, err)

			op := &dependent.Operator{Template: template}
			defer op.Release()
			// As compileDependentQuery and compileSteps flag it.
			op.SetAnalyzeControl(int(query.Steps[query.MainOutputStep()]), true)
			op.SetIsLast(true)
			owner := &childCallCounter{Analyzer: process.NewAnalyzer(op.GetIdx(), true, true, "dependent")}
			op.OpAnalyzer = owner
			require.NoError(t, op.SetAllocationAccount(account))
			defer func() {
				op.Free(proc, false, nil)
				require.NoError(t, op.ClearAllocationAccount(account))
			}()

			var phy *models.PhyOperator
			// The second run is a prepared statement's next execution: it
			// starts from zero and refreshes the first run's tree.
			for run := range 2 {
				require.NoError(t, op.Prepare(proc))
				owner.calls = 0
				rows := 0
				for {
					result, err := vm.Exec(op, proc)
					require.NoError(t, err)
					if result.Batch == nil {
						break
					}
					rows += result.Batch.RowCount()
				}
				require.Equal(t, 3, rows)
				// Each node step is a child call of the operator, which keeps
				// the work between steps, such as materializing the CTE.
				steps := 0
				for _, n := range op.AnalyzedNodes() {
					steps += n.Analyzer.GetOpStats().CallNum
				}
				require.Equal(t, steps, owner.calls)
				if run == 0 {
					phy = ConvertOperatorToPhyOperator(op, nil)
				} else {
					require.True(t, UpdatePreparePhyOperator(op, phy))
				}
				for _, n := range query.Nodes {
					n.AnalyzeInfo = nil
				}
				applyOpStatsToNode(phy, nil, query.Nodes, NewParallelScopeInfo())
				// The statement's active time, which CU bills, is the time
				// EXPLAIN publishes: the operator's own and its nodes'.
				delta := collectScopeResourceDelta([]*Scope{{Magic: Merge, RootOp: op}}, "")
				require.Equal(t, uint64(publishedTime(phy)), delta.Usage.ExclusiveActiveNS)

				node := func(typ plan.Node_NodeType) *plan.AnalyzeInfo {
					for _, n := range query.Nodes {
						if n.NodeType == typ {
							require.NotNil(t, n.AnalyzeInfo, typ.String())
							return n.AnalyzeInfo
						}
					}
					require.FailNow(t, "no node", typ.String())
					return nil
				}
				cte := node(plan.Node_RECURSIVE_CTE)
				require.Equal(t, tc.cteInput, cte.InputRows)
				require.Equal(t, tc.cteOutput, cte.OutputRows)
				scan := node(plan.Node_TABLE_SCAN)
				require.Equal(t, int64(3), scan.InputRows)
				require.Equal(t, int64(3), scan.OutputRows)
				agg := node(plan.Node_AGG)
				require.Equal(t, tc.cteOutput, agg.InputRows)
				require.Equal(t, int64(3), agg.OutputRows)
				// The operator reports the root's output; the root's own
				// analyzer must not count it again.
				root := query.Nodes[query.Steps[query.MainOutputStep()]].AnalyzeInfo
				require.Equal(t, int64(3), root.InputRows)
				require.Equal(t, int64(3), root.OutputRows)
				op.Reset(proc, false, nil)
			}
		})
	}
}

// publishedTime sums the active time of every operator in a published tree.
func publishedTime(op *models.PhyOperator) int64 {
	sum := op.OpStats.TimeConsumed
	for _, child := range op.Children {
		sum += publishedTime(child)
	}
	return sum
}

// childCallCounter counts the child calls excluded from an analyzer's time.
type childCallCounter struct {
	process.Analyzer
	calls int
}

func (a *childCallCounter) ChildrenCallStop(start time.Time) {
	a.calls++
	a.Analyzer.ChildrenCallStop(start)
}

// nationFixtureSources serves each NATION scan as keys 1, 2 and 3 in every
// column, and each value scan as one row.
func nationFixtureSources(node *plan.Node) (dependent.SourceFactory, error) {
	if node.NodeType == plan.Node_VALUE_SCAN {
		return func(*process.Process, *mpool.MPool, *mpool.AllocationAccount) (dependent.Source, error) {
			return &dependentFixtureSource{batch: batch.EmptyForConstFoldBatch, rows: 1, close: func() {}}, nil
		}, nil
	}
	return func(p *process.Process, sourceAllocation *mpool.MPool, _ *mpool.AllocationAccount) (dependent.Source, error) {
		mp := dependentFixtureMP(p, sourceAllocation)
		b := batch.NewWithSize(len(node.TableDef.Cols))
		for i := range node.TableDef.Cols {
			b.Vecs[i] = vector.NewVec(types.T_int32.ToType(), mp)
			for key := int32(1); key <= 3; key++ {
				if err := vector.AppendFixed(b.Vecs[i], key, false, mp); err != nil {
					b.Clean(mp)
					return nil, err
				}
			}
		}
		b.SetRowCount(3)
		return &dependentFixtureSource{batch: b, rows: 1, close: func() { b.Clean(mp) }}, nil
	}, nil
}
