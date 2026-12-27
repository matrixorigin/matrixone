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

package hashjoin

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// repeatedProbe returns the same probe batch on every call.
type repeatedProbe struct {
	*colexec.MockOperator
	bat *batch.Batch
}

func (p *repeatedProbe) Call(*process.Process) (vm.CallResult, error) {
	result := vm.NewCallResult()
	result.Batch = p.bat
	return result, nil
}

// BenchmarkHashJoinLeftUniqueProbe is one call of a LEFT join on distinct
// build keys: a build of buildBatches full batches with four BIGINT result
// columns, and a probe batch of probeRows rows that all match or all miss.
// A probe thinned out by a filter upstream gives small batches against a
// build of many batches.
func BenchmarkHashJoinLeftUniqueProbe(b *testing.B) {
	for _, buildBatches := range []int{1, 512} {
		for _, probeRows := range []int{1, 4, 8, 12, 16, 256, 8192} {
			for _, match := range []bool{false, true} {
				for _, residual := range []bool{false, true} {
					if residual && (buildBatches == 1 || probeRows > 4) {
						continue
					}
					name := fmt.Sprintf("build%d/probe%d/match%v/residual%v", buildBatches, probeRows, match, residual)
					b.Run(name, func(b *testing.B) {
						benchmarkUniqueProbe(b, plan.Node_LEFT, buildBatches, probeRows, match, residual)
					})
				}
			}
		}
	}
}

// BenchmarkHashJoinInnerUniqueProbe is the same shape as an INNER join: a
// control, as the batch path of LEFT joins does not reach it.
func BenchmarkHashJoinInnerUniqueProbe(b *testing.B) {
	for _, buildBatches := range []int{1, 512} {
		for _, probeRows := range []int{4, 256, 8192} {
			b.Run(fmt.Sprintf("build%d/probe%d", buildBatches, probeRows), func(b *testing.B) {
				benchmarkUniqueProbe(b, plan.Node_INNER, buildBatches, probeRows, true, false)
			})
		}
	}
}

func benchmarkUniqueProbe(b *testing.B, join plan.Node_JoinType, buildBatches, probeRows int, match, residual bool) {
	typ := types.T_int64.ToType()
	tc := newTestCase(b, []types.Type{typ},
		[]colexec.ResultPos{
			colexec.NewResultPos(0, 0),
			colexec.NewResultPos(1, 1), colexec.NewResultPos(1, 2), colexec.NewResultPos(1, 3), colexec.NewResultPos(1, 4),
		},
		[][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
	tc.arg.JoinType = join
	if !residual {
		tc.arg.NonEqCond = nil
	}
	tc.arg.LeftTypes = []types.Type{typ}
	tc.arg.RightTypes = []types.Type{typ, typ, typ, typ, typ}
	tc.arg.HashOnPK, tc.barg.HashOnPK = true, true
	mp := tc.proc.Mp()
	total := buildBatches * colexec.DefaultBatchSize
	build := make([]*batch.Batch, buildBatches)
	for i := range build {
		bat := batch.NewWithSize(5)
		for c := range 5 {
			values := make([]int64, colexec.DefaultBatchSize)
			for r := range values {
				values[r] = int64(i*colexec.DefaultBatchSize+r) * int64(c+1)
			}
			bat.Vecs[c] = testutil.MakeInt64Vector(values, nil, mp)
		}
		bat.SetRowCount(colexec.DefaultBatchSize)
		build[i] = bat
	}
	rng := rand.New(rand.NewSource(7))
	keys := make([]int64, probeRows)
	for i := range keys {
		if match {
			keys[i] = int64(rng.Intn(total))
		} else {
			keys[i] = int64(total + rng.Intn(total))
		}
	}
	probe := batch.NewWithSize(1)
	probe.Vecs[0] = testutil.MakeInt64Vector(keys, nil, mp)
	probe.SetRowCount(probeRows)

	freeTestChildren(tc.barg)
	tc.barg.Children = nil
	tc.barg.AppendChild(colexec.NewMockOperator().WithBatchs(build))
	freeTestChildren(tc.arg)
	tc.arg.Children = nil
	tc.arg.AppendChild(&repeatedProbe{MockOperator: colexec.NewMockOperator(), bat: probe})
	defer func() {
		tc.arg.Reset(tc.proc, false, nil)
		tc.barg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		freeTestChildren(tc.arg)
		tc.barg.Free(tc.proc, false, nil)
		freeTestChildren(tc.barg)
		probe.Clean(mp)
		tc.proc.Free()
		tc.cancel()
	}()
	require.NoError(b, tc.arg.Prepare(tc.proc))
	require.NoError(b, tc.barg.Prepare(tc.proc))
	_, err := vm.Exec(tc.barg, tc.proc)
	require.NoError(b, err)
	r, err := vm.Exec(tc.arg, tc.proc)
	require.NoError(b, err)
	require.Equal(b, probeRows, r.Batch.RowCount())
	b.ResetTimer()
	for range b.N {
		if _, err := vm.Exec(tc.arg, tc.proc); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkHashJoinLeftUniqueWholeJoin is a whole LEFT join, build included,
// whose probe ends just after the batch path built its column index: as many
// probe rows as build batches are appended row by row, then one 8-row chunk
// gathers. That is the most the index can cost against the row path.
func BenchmarkHashJoinLeftUniqueWholeJoin(b *testing.B) {
	for _, c := range []struct{ buildBatches, payload int }{{512, 4}, {4096, 1}} {
		b.Run(fmt.Sprintf("build%d/payload%d", c.buildBatches, c.payload), func(b *testing.B) {
			for range b.N {
				benchmarkLeftUniqueWholeJoin(b, c.buildBatches, c.payload)
			}
		})
	}
}

func benchmarkLeftUniqueWholeJoin(b *testing.B, buildBatches, payload int) {
	b.StopTimer()
	typ := types.T_int64.ToType()
	rightTypes := make([]types.Type, payload+1)
	resultCols := []colexec.ResultPos{colexec.NewResultPos(0, 0)}
	for i := range rightTypes {
		rightTypes[i] = typ
		if i > 0 {
			resultCols = append(resultCols, colexec.NewResultPos(1, int32(i)))
		}
	}
	tc := newTestCase(b, []types.Type{typ}, resultCols, [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
	tc.arg.JoinType, tc.arg.NonEqCond = plan.Node_LEFT, nil
	tc.arg.LeftTypes, tc.arg.RightTypes = []types.Type{typ}, rightTypes
	tc.arg.HashOnPK, tc.barg.HashOnPK = true, true
	mp := tc.proc.Mp()
	total := buildBatches * colexec.DefaultBatchSize
	build := make([]*batch.Batch, buildBatches)
	for i := range build {
		bat := batch.NewWithSize(payload + 1)
		for c := range payload + 1 {
			values := make([]int64, colexec.DefaultBatchSize)
			for r := range values {
				values[r] = int64(i*colexec.DefaultBatchSize+r) * int64(c+1)
			}
			bat.Vecs[c] = testutil.MakeInt64Vector(values, nil, mp)
		}
		bat.SetRowCount(colexec.DefaultBatchSize)
		build[i] = bat
	}
	rng := rand.New(rand.NewSource(11))
	probeRows := buildBatches + 8
	keys := make([]int64, probeRows)
	for i := range keys {
		keys[i] = int64(rng.Intn(total))
	}
	probe := batch.NewWithSize(1)
	probe.Vecs[0] = testutil.MakeInt64Vector(keys, nil, mp)
	probe.SetRowCount(probeRows)
	freeTestChildren(tc.barg)
	tc.barg.Children = nil
	tc.barg.AppendChild(colexec.NewMockOperator().WithBatchs(build))
	freeTestChildren(tc.arg)
	tc.arg.Children = nil
	tc.arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probe}))

	b.StartTimer()
	require.NoError(b, tc.arg.Prepare(tc.proc))
	require.NoError(b, tc.barg.Prepare(tc.proc))
	_, err := vm.Exec(tc.barg, tc.proc)
	require.NoError(b, err)
	rows := 0
	for {
		r, err := vm.Exec(tc.arg, tc.proc)
		require.NoError(b, err)
		if r.Batch != nil {
			rows += r.Batch.RowCount()
		}
		if r.Status == vm.ExecStop || r.Batch == nil {
			break
		}
	}
	b.StopTimer()
	require.Equal(b, probeRows, rows)
	tc.arg.Reset(tc.proc, false, nil)
	tc.barg.Reset(tc.proc, false, nil)
	tc.arg.Free(tc.proc, false, nil)
	freeTestChildren(tc.arg)
	tc.barg.Free(tc.proc, false, nil)
	freeTestChildren(tc.barg)
	tc.proc.Free()
	tc.cancel()
	b.StartTimer()
}
