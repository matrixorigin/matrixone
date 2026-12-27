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

package spillutil

import (
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type scatterGrowCase struct {
	t          *testing.T
	proc       *process.Process
	budget     *process.ExecutionResourceBudget
	generation *process.ExecutionResourceGeneration
	state      testSpillAllocationAccount
	engine     *SpillEngine
	writers    []BucketWriter
}

// newScatterGrowCase scatters four rows, so that the hash-value and row-id
// scratch slices of the join spill hold four entries each. With rowIDs, the
// hash values are then grown to 64 entries, so that a later 64-row scatter
// can only be refused when it grows the row ids.
func newScatterGrowCase(t *testing.T, rowIDs bool) *scatterGrowCase {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNew(t.Name()))
	budget := process.MustNewExecutionResourceBudget(1<<30, 1<<30)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 256)
	require.NoError(t, err)
	account, err := registry.OpenWithController(1<<30, generation)
	require.NoError(t, err)
	allocation, err := NewSpillAllocationAccount(account, mpool.AllocationOwnerHashBuild)
	require.NoError(t, err)
	engine, err := newSpillEngine(SpillEngineConfig{Budget: generation}, allocation)
	require.NoError(t, err)
	c := &scatterGrowCase{
		t: t, proc: proc, budget: budget, generation: generation, engine: engine,
		state:   testSpillAllocationAccount{registry: registry, account: account, allocation: allocation, generation: generation},
		writers: engine.makeBucketWriters(strings.ReplaceAll(t.Name(), "/", "_")),
	}
	t.Cleanup(c.close)
	require.NoError(t, c.scatter(4, process.NewAnalyzer(0, false, false, "test")))
	require.Equal(t, 4, cap(engine.scatterHashValues))
	require.Equal(t, 4, cap(engine.scatterBucketRowIds))
	if rowIDs {
		engine.scatterHashValues, err = GrowAccountedSlice(engine.scatterHashValues, 64, proc.Mp(), allocation, SpillAllocationSiteHashValues)
		require.NoError(t, err)
	}
	return c
}

func (c *scatterGrowCase) scatter(rows int, analyzer process.Analyzer) error {
	values := make([]int64, rows)
	for i := range values {
		values[i] = int64(i)
	}
	source := testutil.NewBatchWithVectors([]*vector.Vector{testutil.MakeInt64Vector(values, nil, c.proc.Mp())}, nil)
	defer source.Clean(c.proc.Mp())
	return c.engine.scatterBatchWithPressure(c.proc, source, source.Vecs, c.writers, 0, false, analyzer)
}

// close releases the scratch and checks that no byte stays charged.
func (c *scatterGrowCase) close() {
	c.engine.releaseScatterScratch()
	for i := range c.writers {
		c.writers[i].Close()
	}
	c.engine.Cleanup(c.proc)
	require.Zero(c.t, c.state.account.Snapshot().Used)
	finalizeTestSpillAllocationAccount(c.t, c.state)
	c.proc.Free()
}

// A refused grow of a join spill scratch slice keeps the old slice with its
// owner, so the scratch release frees it and the allocation account ends
// empty. Before, the owner's field was set to nil and the old slice stayed
// charged when the account closed, which suspends admission on the CN.
func TestScatterGrowRefusalKeepsOwnedSlice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rowIDs bool
	}{
		{"hash-values", false},
		{"row-ids", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newScatterGrowCase(t, tc.rowIDs)
			require.NoError(t, c.budget.UpdateAggregateCap(1))
			require.Error(t, c.scatter(64, process.NewAnalyzer(0, false, false, "test")))
			require.NoError(t, c.budget.UpdateAggregateCap(1<<30))
			// The cleanup registered by newScatterGrowCase checks that no
			// byte stays charged.
		})
	}
}

// Refusing the 64-row scatter at every cut of the budget, so that each
// allocation of the scatter is refused in turn, leaves no byte charged, also
// where the halved retry succeeds and the query would go on. Where the
// scatter succeeds, every row reaches the bucket files.
func TestScatterGrowRefusalSweepLeavesNothingCharged(t *testing.T) {
	var margins []uint64
	for m := uint64(0); m < 4096; m += 64 {
		margins = append(margins, m)
	}
	for m := uint64(4096); m < 1<<20; m += 16 << 10 {
		margins = append(margins, m)
	}
	for _, rowIDs := range []bool{false, true} {
		t.Run(fmt.Sprintf("rowids=%t", rowIDs), func(t *testing.T) {
			retried, succeeded, ran := 0, 0, 0
			for _, margin := range margins {
				t.Run(fmt.Sprintf("margin=%d", margin), func(t *testing.T) {
					ran++
					c := newScatterGrowCase(t, rowIDs)
					require.NoError(t, c.budget.UpdateAggregateCap(c.generation.Used()+margin))
					analyzer := process.NewAnalyzer(0, false, false, "test")
					err := c.scatter(64, analyzer)
					reduced := analyzer.GetOpStats().ExtraStats["JoinSpillInputReductions"] > 0
					require.NoError(t, c.budget.UpdateAggregateCap(1<<30))
					if err == nil {
						require.NoError(t, c.engine.flushScatterBuffers(c.proc, c.writers, analyzer))
						var rows int64
						for i := range c.writers {
							rows += c.writers[i].Rows
						}
						require.Equal(t, int64(4+64), rows)
						succeeded++
						if reduced {
							retried++
						}
					}
				})
			}
			if ran == len(margins) {
				require.Positive(t, retried, "no cut succeeded after a refused grow")
				require.Positive(t, succeeded)
			}
		})
	}
}

// A grow that fails before it allocates (negative length, no pool, no valid
// allocation account) returns the slice it was given, so its owner keeps it
// and its release frees it (#35889).
func TestGrowAccountedSliceInvalidArgumentsKeepSlice(t *testing.T) {
	mp := mpool.MustNewZero()
	for _, tc := range []struct {
		name   string
		length int
		mp     *mpool.MPool
	}{
		{"negative-length", -1, mp},
		{"no-pool", 16, nil},
		{"no-account", 16, mp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([]uint64, 3, 8)
			got, err := GrowAccountedSlice(values, tc.length, tc.mp, nil, mpool.AllocationSite(64))
			require.ErrorIs(t, err, mpool.ErrAllocationAccountInvalid)
			require.Len(t, got, 3)
			require.Equal(t, 8, cap(got))
			require.Same(t, &values[0], &got[0])
		})
	}
	require.Zero(t, mp.CurrNB())
}
