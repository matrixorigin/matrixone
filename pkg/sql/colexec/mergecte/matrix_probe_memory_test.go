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

package mergecte

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newProbeOperator(t *testing.T, workers int, keys []int32) (*MergeCTE, *process.Process) {
	t.Helper()
	needExactHash(t)
	capBytes := int64(4 << 20)
	if keys == nil {
		capBytes = 64 << 20
	}
	mp, err := mpool.NewMPool("probe", capBytes, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mp)
	const limit = 96 << 20
	proc.Base.Lim.Size = limit
	budget, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 256)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, budget)
	require.NoError(t, err)
	t.Cleanup(func() {
		account.Seal()
		_, err := registry.Finalize(account)
		require.NoError(t, err)
		require.Zero(t, budget.Used())
		require.Zero(t, proc.Mp().CurrNB())
	})
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true).WithDedupKeys(keys).WithWorkers(workers)
	t.Cleanup(arg.Release)
	require.NoError(t, arg.SetAllocationAccount(account))
	t.Cleanup(func() {
		arg.Free(proc, false, nil)
		require.NoError(t, arg.ClearAllocationAccount(account))
	})
	require.NoError(t, arg.Prepare(proc))
	return arg, proc
}

// The uneven input gives the workers different ranges. The two non-NULL
// pairs are dense, and NULL has already been numbered on both axes.
func probeFixture(t *testing.T, workers int) (*MergeCTE, *process.Process, *batch.Batch) {
	t.Helper()
	arg, proc := newProbeOperator(t, workers, pathKeys)
	seed := makePathBatch(t, proc, pathRow{0, 0, null}, pathRow{0, null, 0}, pathRow{0, null, null})
	defer seed.Clean(proc.Mp())
	_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, seed)
	require.NoError(t, err)
	const n = parallelRows + 1
	bat := batch.NewWithTypes(seed.Types(), proc.Mp())
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	for c, v := range bat.Vecs {
		require.NoError(t, v.PreExtend(n, proc.Mp()))
		v.SetLength(n)
		values := vector.MustFixedColNoTypeCheck[int64](v)
		for i := range n {
			if c == 0 {
				values[i] = int64(i)
			} else {
				values[i] = int64(i % 2)
			}
		}
	}
	bat.SetRowCount(n)
	_, err = arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
	require.NoError(t, err)
	for seen := 0; seen < defaultSplitRows; seen += bat.RowCount() {
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
	}
	return arg, proc, bat
}

func leaveProbeSlots(t *testing.T, k *bitMatrix, slots int) {
	t.Helper()
	var held [][]byte
	t.Cleanup(func() {
		for _, buf := range held {
			k.mp.Free(buf)
		}
	})
	for range 257 {
		buf, err := k.mp.Alloc(64, true)
		if err != nil {
			require.ErrorIs(t, err, mpool.ErrAllocationMetadataSlots)
			break
		}
		held = append(held, buf)
	}
	for range slots {
		k.mp.Free(held[len(held)-1])
		held = held[:len(held)-1]
	}
}

// Each trial gets fresh operator state and the same deterministic input.
// Keep the output batches live through the ordered comparison.
type probeTrial struct {
	arg   *MergeCTE
	proc  *process.Process
	input *batch.Batch
}

func (r probeTrial) add() (bool, error) {
	return r.arg.ctr.addBatch(r.proc, r.arg.OpAnalyzer, r.input)
}

func (r probeTrial) warm(t *testing.T) {
	t.Helper()
	for seen := 0; seen < defaultSplitRows; seen += r.input.RowCount() {
		added, err := r.add()
		require.NoError(t, err)
		require.False(t, added)
	}
}

// seed zero fills the first block exactly. The two new keys are in one
// serial unit but on opposite sides of a naive midpoint partition.
func growthTrial(t *testing.T, workers, seed int) probeTrial {
	t.Helper()
	if seed < 0 {
		arg, proc, bat := probeFixture(t, workers)
		dst := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
		dst[0], dst[1], dst[2], dst[3] = 3, 4, 3, 4
		return probeTrial{arg, proc, bat}
	}
	arg, proc := newProbeOperator(t, workers, pathKeys)
	rnd := rand.New(rand.NewSource(int64(seed)))
	rows := make([]pathRow, parallelRows+2)
	for i := range rows {
		rows[i] = pathRow{int64(i), int64(i % 2), int64(i % firstBlockWords)}
		if seed > 0 {
			// One of four diagonals in a 32 by 32 matrix.
			x := rnd.Intn(32)
			rows[i] = pathRow{int64(i), int64((x + rnd.Intn(4)) % 32), int64(x)}
		}
	}
	bat := makePathBatch(t, proc, rows...)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	r := probeTrial{arg, proc, bat}
	added, err := r.add()
	require.NoError(t, err)
	require.True(t, added)
	r.warm(t)
	src, dst := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[2]), vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
	if seed == 0 {
		require.Empty(t, arg.ctr.keys.(*bitMatrix).spare)
		mid := len(rows) / 2
		src[mid-1], dst[mid] = firstBlockWords, 2
	} else {
		for range 96 {
			i := rnd.Intn(len(rows))
			dst[i] = int64(rnd.Intn(32))
		}
		if seed%2 == 0 {
			src[rnd.Intn(len(rows))] = 100
		}
	}
	return r
}

// The first 262144 pairs fit in a packed table of 16 MiB. The next 128
// need 32 MiB. Caching their two columns before moving would require an
// extra 2048 bytes at the peak.
func conversionTrial(t *testing.T, workers int) probeTrial {
	t.Helper()
	arg, proc := newProbeOperator(t, workers, nil)
	input := mpool.MustNewZero()
	bat := batch.NewWithTypes([]types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, input)
	t.Cleanup(func() { bat.Clean(input); mpool.DeleteMPool(input) })
	for _, v := range bat.Vecs {
		require.NoError(t, v.PreExtend(8192, input))
		v.SetLength(8192)
	}
	bat.SetRowCount(8192)
	r := probeTrial{arg, proc, bat}
	src, dst := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0]), vector.MustFixedColNoTypeCheck[int64](bat.Vecs[1])
	for base := 0; base < 512*512; base += 8192 {
		for i := range 8192 {
			src[i], dst[i] = int64((base+i)/512), int64(i%512)
			if src[i] < 128 && dst[i] == 0 {
				dst[i] = 512
			}
		}
		added, err := r.add()
		require.NoError(t, err)
		require.True(t, added)
	}
	r.warm(t)
	require.Nil(t, arg.ctr.keys.(*bitMatrix).packed)
	for i := range 4096 {
		src[i], dst[i] = 0, 1
	}
	for i := range 128 {
		src[3968+i] = int64(i)
		dst[3968+i] = 0
	}
	for _, v := range bat.Vecs {
		v.SetLength(4096)
	}
	bat.SetRowCount(4096)
	return r
}

func (r probeTrial) run(t *testing.T, room int, resource string, convert bool) error {
	t.Helper()
	switch resource {
	case "slots":
		leaveProbeSlots(t, r.arg.ctr.keys.(*bitMatrix), room)
	case "budget":
		budget, err := r.proc.GetExecutionResourceBudget()
		require.NoError(t, err)
		free, err := budget.AvailableMemory()
		require.NoError(t, err)
		held := free - uint64(room)
		require.NoError(t, budget.AcquireAllocationCapacity(held))
		defer budget.ReleaseAllocationCapacity(held)
	default:
		mp := r.proc.Mp()
		held, err := mp.Alloc(int(mp.Cap()-mp.CurrNB())-room, true)
		require.NoError(t, err)
		defer mp.Free(held)
	}
	added, err := r.add()
	if err != nil {
		return err
	}
	require.True(t, added)
	if convert {
		require.NotNil(t, r.arg.ctr.keys.(*bitMatrix).packed)
		require.Equal(t, 128, r.arg.ctr.bats[len(r.arg.ctr.bats)-1].RowCount())
		for _, v := range r.input.Vecs {
			v.SetLength(1)
		}
		r.input.SetRowCount(1)
	}
	added, err = r.add()
	if err == nil {
		require.False(t, added)
	}
	return err
}

func (r probeTrial) compare(t *testing.T, ref []*batch.Batch) {
	t.Helper()
	require.Len(t, r.arg.ctr.bats, len(ref))
	for i, b := range ref {
		got := r.arg.ctr.bats[i]
		require.Equal(t, b.RowCount(), got.RowCount())
		for c, v := range b.Vecs {
			require.True(t, slices.Equal(vector.MustFixedColNoTypeCheck[int64](v), vector.MustFixedColNoTypeCheck[int64](got.Vecs[c])))
			if v.HasNull() || got.Vecs[c].HasNull() {
				for row := range b.RowCount() {
					require.Equal(t, v.IsNull(uint64(row)), got.Vecs[c].IsNull(uint64(row)))
				}
			}
		}
	}
}

func TestMatrixProbeLimits(t *testing.T) {
	needExactHash(t)
	for _, tc := range []struct {
		name            string
		seed            int
		resource        string
		low, high, step int
	}{
		{"numbers", -1, "pool", 0, 8192, 16},
		{"numbersSlots", -1, "slots", 0, 4, 1},
		{"split", 0, "pool", 0, 32768, 32},
		{"numbersBudget", -1, "budget", 0, 512, 8},
		{"splitSlots", 0, "slots", 0, 4, 1},
		{"random1", 1, "pool", 0, 32768, 32},
		{"random2", 2, "pool", 0, 32768, 32},
		{"random3", 3, "pool", 0, 32768, 32},
		{"randomBudget", 2, "budget", 0, 4096, 16},
		{"conversion", -2, "pool", 33428480, 33434576, 256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			convert := tc.seed == -2
			// Search by bytes or registry slots. Run both versions at
			// every point, including one byte below the first success.
			trial := func(room int) bool {
				passed := false
				t.Run(fmt.Sprint(room), func(t *testing.T) {
					var ref []*batch.Batch
					for _, workers := range []int{1, 2} {
						var r probeTrial
						if convert {
							r = conversionTrial(t, workers)
						} else {
							r = growthTrial(t, workers, tc.seed)
						}
						err := r.run(t, room, tc.resource, convert)
						if workers == 1 {
							passed = err == nil
							if passed {
								ref = r.arg.ctr.bats
							}
							continue
						}
						if !passed {
							continue
						}
						require.NoError(t, err)
						r.compare(t, ref)
					}
				})
				return passed
			}
			lo, hi := tc.low, tc.high
			require.False(t, trial(lo))
			require.True(t, trial(hi))
			for hi-lo > 1 {
				mid := (lo + hi) / 2
				if trial(mid) {
					hi = mid
				} else {
					lo = mid
				}
			}
			t.Logf("first passing limit %d", hi)
			for off := -2; off <= 4; off++ {
				if room := hi + off*tc.step; room >= 0 {
					require.Equal(t, room >= hi, trial(room))
				}
			}
			if convert {
				require.True(t, trial(33432528))
				require.True(t, trial(33432528+2048))
			} else if tc.seed == -1 && tc.resource == "pool" {
				require.True(t, trial(4096))
				require.True(t, trial(4128))
			}
		})
	}
}
