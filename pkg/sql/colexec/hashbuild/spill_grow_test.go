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

package hashbuild

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// spillGrowCase spills four rows, so the hash-value and row-id scratch slices
// of the spill path hold four entries each. With rowIDs, the hash values are
// then grown to 64 entries, so that a later 64-row spill can only be refused
// when it grows the row ids (site 69) instead of the hash values (site 68).
func spillGrowCase(t *testing.T, rowIDs bool) (*spillTestHarness, func(rows int, analyzer process.Analyzer) error) {
	h := newSpillTestHarness(t, 1<<30)
	executors, err := h.op.ctr.initSpillExprExecs(h.proc, []*plan.Expr{newExpr(0, types.T_int64.ToType())})
	require.NoError(t, err)
	spill := func(rows int, analyzer process.Analyzer) error {
		values := make([]int64, rows)
		for i := range values {
			values[i] = int64(i)
		}
		input := batch.NewWithSize(1)
		input.Vecs[0] = testutil.MakeInt64Vector(values, nil, h.proc.Mp())
		input.SetRowCount(rows)
		defer input.Clean(h.proc.Mp())
		return h.op.ctr.spillBatchWithPressure(h.proc, input, h.files, executors, analyzer, false)
	}
	require.NoError(t, spill(4, process.NewAnalyzer(0, false, false, "test")))
	require.Equal(t, 4, cap(h.op.ctr.spillHashValues))
	require.Equal(t, 4, cap(h.op.ctr.spillBucketRowIds))
	if rowIDs {
		h.op.ctr.spillHashValues, err = growHashBuildSpillSlice(h.op.ctr.spillHashValues, 64, h.proc.Mp(),
			h.op.ctr.hashmapBuilder.mapAllocationAccount, HashBuildSpillAllocationSiteHashValues, h.op.ctr.recoveryCapacityClass)
		require.NoError(t, err)
	}
	return h, spill
}

// A refused grow of a spill scratch slice keeps the old slice with its owner,
// so the scratch release frees it and the allocation account ends empty
// (#35684). Before, the owner's field was set to nil and the old slice stayed
// charged until the account closed, which suspended admission on the CN.
func TestSpillGrowRefusalKeepsOwnedSlice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		rowIDs bool
	}{
		{"hash-values", false},
		{"row-ids", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, spill := spillGrowCase(t, tc.rowIDs)
			defer h.close(t)
			require.NoError(t, h.budget.UpdateAggregateCap(1))
			// Every grow is refused: the first refusal is at the row ids when
			// the hash values already fit, else at the hash values.
			err := spill(64, process.NewAnalyzer(0, false, false, "test"))
			var minimum *MinimumAllocationPressureError
			require.ErrorAs(t, err, &minimum)
			require.NoError(t, h.budget.UpdateAggregateCap(1<<30))
			h.op.ctr.releaseSpillComputeScratch()
			// close checks that no byte stays charged.
		})
	}
}

// Refusing the 64-row spill at every cut of the budget, so that each
// allocation of the spill path is refused in turn, leaves no byte charged,
// also where the halved retry succeeds and the query would go on. Where the
// spill succeeds, all 64 rows reach the spill files.
func TestSpillGrowRefusalSweepLeavesNothingCharged(t *testing.T) {
	var margins []uint64
	for m := uint64(0); m < 4096; m += 64 {
		margins = append(margins, m)
	}
	for m := uint64(4096); m < 1<<20; m += 16 << 10 {
		margins = append(margins, m)
	}
	for _, rowIDs := range []bool{false, true} {
		retried, succeeded := 0, 0
		for _, margin := range margins {
			t.Run(fmt.Sprintf("rowids=%t/margin=%d", rowIDs, margin), func(t *testing.T) {
				h, spill := spillGrowCase(t, rowIDs)
				require.NoError(t, h.budget.UpdateAggregateCap(h.generation.Used()+margin))
				analyzer := process.NewAnalyzer(0, false, false, "test")
				err := spill(64, analyzer)
				reduced := analyzer.GetOpStats().ExtraStats["HashBuildSpillInputReductions"] > 0
				require.NoError(t, h.budget.UpdateAggregateCap(1<<30))
				if err == nil {
					// The flush writes every coalesced record: the four rows of
					// spillGrowCase and the 64 of this spill.
					require.NoError(t, h.op.ctr.flushSpillBuffers(h.proc, h.files, analyzer))
					require.Equal(t, int64(4+64), analyzer.GetOpStats().SpillRows)
					succeeded++
					if reduced {
						retried++
					}
				}
				h.close(t)
			})
		}
		require.Positive(t, retried, "rowids=%t: no cut succeeded after a refused grow", rowIDs)
		require.Positive(t, succeeded, "rowids=%t", rowIDs)
	}
}

// An invalid grow (negative length or no allocation account) fails and returns
// the slice it was given, so its owner keeps it and the scratch release frees
// it (#35684).
func TestSpillGrowInvalidArgumentsKeepSlice(t *testing.T) {
	h := newSpillTestHarness(t, 1<<30)
	defer h.close(t)
	account := h.op.ctr.hashmapBuilder.mapAllocationAccount
	for _, tc := range []struct {
		name    string
		length  int
		account *mpool.AllocationAccount
	}{
		{"negative-length", -1, account},
		{"no-account", 16, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := make([]uint64, 3, 8)
			got, err := growHashBuildSpillSlice(values, tc.length, h.proc.Mp(), tc.account,
				HashBuildSpillAllocationSiteHashValues, h.op.ctr.recoveryCapacityClass)
			require.ErrorIs(t, err, mpool.ErrAllocationAccountInvalid)
			require.Len(t, got, 3)
			require.Equal(t, 8, cap(got))
			require.Same(t, &values[0], &got[0])
		})
	}
}
