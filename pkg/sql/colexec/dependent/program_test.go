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

package dependent_test

import (
	"context"
	"math"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dependent"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type testSource struct {
	batch *batch.Batch
	read  bool
	close func()
}

func (s *testSource) Read(context.Context) (*batch.Batch, error) {
	if s.read {
		return nil, nil
	}
	s.read = true
	return s.batch, nil
}
func (s *testSource) Close() error { s.close(); return nil }

func TestPublicDependentStreamingExecution(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, _ := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion119)
	optimizer := plan2.NewMockOptimizer(true, proc)
	stmts, err := mysql.Parse(proc.Ctx, `SELECT n1.N_NATIONKEY, (SELECT (SELECT n1.N_NATIONKEY + n2.N_REGIONKEY FROM NATION n3 WHERE n3.N_NATIONKEY = n2.N_NATIONKEY) FROM NATION n2 WHERE n2.N_NATIONKEY = n1.N_NATIONKEY) FROM NATION n1 LIMIT 5`, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	p, err := plan2.BuildPlan(optimizer.CurrentContext(), stmts[0], false, nil)
	require.NoError(t, err)
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 1024)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<26, budget)
	require.NoError(t, err)
	defer func() {
		account.Seal()
		_, err := registry.Finalize(account)
		require.NoError(t, err)
	}()
	opened, closed := make(map[int32]int), make(map[int32]int)
	template, err := dependent.Compile(proc.Ctx, p.GetQuery(), func(node *plan.Node) (dependent.SourceFactory, error) {
		return func(child *process.Process, sourceAllocation *mpool.MPool, account *mpool.AllocationAccount) (dependent.Source, error) {
			opened[node.NodeId]++
			b := batch.NewWithSize(len(node.TableDef.Cols))
			keys := []int32{1, 2, 3}
			if node.NodeId == 0 {
				keys = []int32{1, 2, 2, 4}
			}
			for i, col := range node.TableDef.Cols {
				b.Vecs[i], err = vector.NewVec(types.T_int32.ToType(), sourceAllocation), nil
				if err != nil {
					b.Clean(sourceAllocation)
					return nil, err
				}
				for _, key := range keys {
					v := key
					if col.Name == "n_regionkey" {
						v = key * 10
					}
					if err = vector.AppendFixed(b.Vecs[i], v, false, sourceAllocation); err != nil {
						b.Clean(sourceAllocation)
						return nil, err
					}
				}
			}
			b.SetRowCount(len(keys))
			return &testSource{batch: b, close: func() { closed[node.NodeId]++; b.Clean(sourceAllocation) }}, nil
		}, nil
	})
	require.NoError(t, err)
	require.Empty(t, opened)
	// Demanding a limit or row expression for the first time is not an error.
	var reports atomic.Int64
	defer errutil.SetErrorReporter(errutil.GetReportErrorFunc())
	errutil.SetErrorReporter(func(context.Context, error, int) { reports.Add(1) })
	for range 2 {
		func() {
			op := &dependent.Operator{Template: template}
			defer op.Release()
			defer func() {
				op.Free(proc, false, nil)
				require.NoError(t, op.ClearAllocationAccount(account))
			}()
			require.NoError(t, op.SetAllocationAccount(account))
			require.NoError(t, op.Prepare(proc))
			var keys []int32
			var results []int64
			var nulls []bool
			for {
				result, err := vm.Exec(op, proc)
				require.NoError(t, err)
				b := result.Batch
				if b == nil {
					break
				}
				require.Equal(t, types.T_int32, b.Vecs[0].GetType().Oid)
				require.Equal(t, types.T_int64, b.Vecs[1].GetType().Oid)
				for row := 0; row < b.RowCount(); row++ {
					keys = append(keys, vector.GetFixedAtNoTypeCheck[int32](b.Vecs[0], row))
					null := b.Vecs[1].IsNull(uint64(row))
					nulls = append(nulls, null)
					if !null {
						results = append(results, vector.GetFixedAtNoTypeCheck[int64](b.Vecs[1], row))
					}
				}
			}
			require.Equal(t, []int32{1, 2, 2, 4}, keys)
			require.Equal(t, []int64{11, 22, 22}, results)
			require.Equal(t, []bool{false, false, false, true}, nulls)
			op.Reset(proc, false, nil)
			require.Equal(t, opened, closed)
			require.Zero(t, account.Snapshot().Used)
			require.Zero(t, budget.Used())
		}()
	}
	require.Equal(t, map[int32]int{0: 2, 1: 8, 3: 6}, opened)
	require.Zero(t, reports.Load())
}

func TestDependentPaginationBounds(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	nullableBound := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_uint64)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
	}
	one := plan2.MakePlan2Uint64ConstExprWithType(1)
	maxBound := plan2.MakePlan2Uint64ConstExprWithType(math.MaxUint64)
	valueType := plan.Type{Id: int32(types.T_int32)}
	for _, tc := range []struct {
		name          string
		limit, offset *plan.Expr
		want          []int32
	}{
		{"null limit", nullableBound, nil, nil},
		{"null limit with offset", nullableBound, one, nil},
		{"null offset", nil, nullableBound, []int32{10, 20}},
		{"null offset with limit", one, nullableBound, []int32{10}},
		{"both null", nullableBound, nullableBound, nil},
		{"non-null control", one, one, []int32{20}},
		{"maximum limit", maxBound, one, []int32{20}},
		{"maximum offset", one, maxBound, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := &plan.Query{
				StmtType: plan.Query_SELECT,
				Steps:    []int32{0},
				Nodes: []*plan.Node{{
					NodeType:    plan.Node_VALUE_SCAN,
					Limit:       tc.limit,
					Offset:      tc.offset,
					ProjectList: []*plan.Expr{plan2.GetColExpr(valueType, 0, 0)},
				}},
				Correlation: &plan.CorrelationSpec{Version: plan.CorrelationVersion, StepOwners: []uint32{0}},
			}
			template, err := dependent.Compile(proc.Ctx, q, func(*plan.Node) (dependent.SourceFactory, error) {
				return func(_ *process.Process, allocation *mpool.MPool, _ *mpool.AllocationAccount) (dependent.Source, error) {
					b := batch.NewWithSize(1)
					b.Vecs[0] = vector.NewVec(types.T_int32.ToType(), allocation)
					if err := vector.AppendFixedList(b.Vecs[0], []int32{10, 20}, nil, allocation); err != nil {
						b.Clean(allocation)
						return nil, err
					}
					b.SetRowCount(2)
					return &testSource{batch: b, close: func() { b.Clean(allocation) }}, nil
				}, nil
			})
			require.NoError(t, err)
			execution, err := template.NewExecution(proc, proc.Mp())
			require.NoError(t, err)
			defer func() { require.NoError(t, execution.Close()) }()
			var got []int32
			for {
				b, err := execution.Next(proc.Ctx)
				require.NoError(t, err)
				if b == nil {
					break
				}
				got = append(got, vector.MustFixedColWithTypeCheck[int32](b.Vecs[0])...)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestDependentScalarNullLimitScope(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 1024)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<26, budget)
	require.NoError(t, err)
	defer func() {
		account.Seal()
		_, err := registry.Finalize(account)
		require.NoError(t, err)
	}()

	valueType := plan.Type{Id: int32(types.T_int32)}
	for _, tc := range []struct {
		name      string
		limitNode int
	}{
		{"scalar result", 1},
		{"materialized source step", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			call := &plan.DependentExpr{ProgramId: 1, OccurrenceId: 1, StageId: 1, Reducer: plan.SubqueryRef_SCALAR}
			q := &plan.Query{
				StmtType: plan.Query_SELECT,
				Steps:    []int32{0, 1, 2},
				Nodes: []*plan.Node{
					{NodeType: plan.Node_VALUE_SCAN, NodeId: 0, ProjectList: []*plan.Expr{
						{Typ: valueType, Expr: &plan.Expr_Dependent{Dependent: call}},
					}},
					{NodeType: plan.Node_SINK_SCAN, NodeId: 1, SourceStep: []int32{2},
						ProjectList: []*plan.Expr{plan2.GetColExpr(valueType, 0, 0)}},
					{NodeType: plan.Node_VALUE_SCAN, NodeId: 2,
						ProjectList: []*plan.Expr{plan2.GetColExpr(valueType, 0, 0)}},
				},
				Correlation: &plan.CorrelationSpec{
					Version:    plan.CorrelationVersion,
					StepOwners: []uint32{0, 1, 1},
					Programs:   []*plan.CorrelationProgram{{RootNode: 1, OutputTypes: []plan.Type{valueType}}},
					Stages:     []*plan.CorrelationStage{{OwnerNode: 0, Kind: plan.CorrelationStage_INPUT}},
				},
			}
			q.Nodes[tc.limitNode].Limit = &plan.Expr{
				Typ:  plan.Type{Id: int32(types.T_uint64)},
				Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
			}
			template, err := dependent.Compile(proc.Ctx, q, func(node *plan.Node) (dependent.SourceFactory, error) {
				return func(_ *process.Process, allocation *mpool.MPool, _ *mpool.AllocationAccount) (dependent.Source, error) {
					require.Zero(t, node.NodeId, "a zero-row page must not open its input")
					b := batch.NewWithSize(0)
					b.SetRowCount(1)
					return &testSource{batch: b, close: func() { b.Clean(allocation) }}, nil
				}, nil
			})
			require.NoError(t, err)
			execution, err := template.NewExecution(proc, proc.Mp(), account)
			require.NoError(t, err)
			defer func() { require.NoError(t, execution.Close()) }()
			b, err := execution.Next(proc.Ctx)
			if tc.limitNode == 1 {
				require.EqualError(t, err, "internal error: invalid dependent limit bound")
				require.Nil(t, b)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, b)
			require.Equal(t, 1, b.RowCount())
			require.True(t, b.Vecs[0].IsNull(0))
			b, err = execution.Next(proc.Ctx)
			require.NoError(t, err)
			require.Nil(t, b)
		})
	}
}
