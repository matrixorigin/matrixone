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

package runtimefilter

import (
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// hugeDomainKeys keys need a filter of 2 MiB.
const hugeDomainKeys = 1_500_000

func setHugePages(proc *process.Process, on bool) {
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		if name == process.EnableHugePagesVariable && on {
			return int8(1), nil
		}
		return int8(0), nil
	})
}

func mappedBytes() int64 {
	_, bytes := mpool.MappedRegions()
	return bytes
}

// wantMapped is what a filter of size bytes maps with huge pages on.
func wantMapped(size int64) int64 {
	if page := mpool.HugePageSize(); page > 0 && size%page == 0 {
		return size
	}
	return 0
}

// However a domain ends, its mapped filter is returned once. Where the filter
// lives changes neither the statement's reservation nor what its pool may
// still allocate.
func TestLocalDomainHugePagesReleasedOnEveryExit(t *testing.T) {
	for _, exit := range []string{
		"off", "small", "unused", "probed", "canceled", "abandoned", "unprofitable", "refused", "exact set",
	} {
		t.Run(exit, func(t *testing.T) {
			keys, ndv := int64(hugeDomainKeys), 1e9
			switch exit {
			case "small":
				keys = 1000
			case "unprofitable":
				ndv = 20
			}
			d, peak := NewLocalDomain(types.T_int64, keys, 2, 2, ndv)
			if exit == "exact set" {
				d, peak = NewLocalDomain(types.T_int64, keys, 1, 2, ndv)
				d.PlanBitmap()
				d.PlanExactKeySet()
			}
			require.NotNil(t, d)
			t.Cleanup(d.Close)
			proc, g := localDomainTestProcess(t, peak)
			setHugePages(proc, exit != "off")
			base, charged := mappedBytes(), proc.Mp().CurrNB()
			global := mpool.GlobalStats().NumCurrBytes.Load()

			require.NoError(t, d.PrepareProbe(proc))
			want := int64(0)
			if exit != "off" && exit != "small" {
				want = wantMapped(2 << 20)
			}
			require.Equal(t, base+want, mappedBytes())
			require.Equal(t, charged, proc.Mp().CurrNB())
			require.Equal(t, global, mpool.GlobalStats().NumCurrBytes.Load())
			require.Equal(t, peak, g.Snapshot().Used)

			bat := batch.NewWithSize(1)
			bat.Vecs[0] = testutil.MakeInt64Vector([]int64{3, 5, 8}, nil, proc.Mp())
			bat.SetRowCount(3)
			defer bat.Clean(proc.Mp())
			add := func(id, count int) *LocalDomainSource {
				source, err := d.Begin(proc, id, count)
				require.NoError(t, err)
				require.NoError(t, source.AddVector(proc.Ctx, bat.Vecs[0], 3))
				return source
			}
			switch exit {
			case "unused":
			case "canceled":
				source := add(0, 2)
				ctx, cancel := context.WithCancel(proc.Ctx)
				cancel()
				require.ErrorIs(t, source.AddVector(ctx, bat.Vecs[0], 3), context.Canceled)
				_, _, err := d.Wait(ctx)
				require.ErrorIs(t, err, context.Canceled)
			case "abandoned":
				add(0, 2).Complete(true)
				bloom, _, err := d.Wait(proc.Ctx)
				require.NoError(t, err)
				require.Nil(t, bloom)
			case "refused":
				d.refuse()
				require.Equal(t, base, mappedBytes())
				require.Zero(t, g.Snapshot().Used)
			case "exact set":
				source := add(0, 1)
				set, err := source.TryExactKeySet(proc.Ctx, []*batch.Batch{bat}, 0)
				require.NoError(t, err)
				require.NotNil(t, set)
				source.Complete(false)
				require.Equal(t, base+want, mappedBytes(), "the set lives in the filter's memory")
				// The join's reference outlives the domain.
				defer set.Free()
			default:
				add(0, 2).Complete(false)
				add(1, 2).Complete(false)
				bloom, _, err := d.Wait(proc.Ctx)
				require.NoError(t, err)
				if exit == "unprofitable" {
					require.Nil(t, bloom)
					break
				}
				mask := make([]uint8, 3)
				require.Equal(t, LocalDomainTested, d.NewProbe(bloom).Test(proc.Ctx, bat.Vecs[0], mask, 0, nil))
				require.Equal(t, []uint8{1, 1, 1}, mask)
			}
			d.Close()
			d.Close()
			require.Equal(t, base, mappedBytes())
			require.Zero(t, g.Snapshot().Used)
			bat.Clean(proc.Mp())
			require.Equal(t, charged, proc.Mp().CurrNB())
		})
	}
}

// The operators of a statement prepare a domain at the same time, and sources
// write its filter together. One filter is mapped, and it is complete.
func TestLocalDomainHugePagesConcurrentUse(t *testing.T) {
	const sources, batches = 8, 20
	d, peak := NewLocalDomain(types.T_int64, hugeDomainKeys, sources, sources, 1e9)
	require.NotNil(t, d)
	t.Cleanup(d.Close)
	proc, _ := localDomainTestProcess(t, peak)
	setHugePages(proc, true)
	base := mappedBytes()
	var wg sync.WaitGroup
	for id := range sources {
		wg.Go(func() {
			values := make([]int64, LocalDomainBatchRows)
			mask := make([]uint8, len(values))
			source, err := d.Begin(proc, id, sources)
			if err != nil {
				t.Error(err)
				return
			}
			for i := range batches * len(values) {
				values[i%len(values)] = int64(i*sources+id) * 7919
				if (i+1)%len(values) != 0 {
					continue
				}
				vec := testutil.MakeInt64Vector(values, nil, proc.Mp())
				if err := source.AddVector(proc.Ctx, vec, len(values)); err != nil {
					t.Error(err)
				}
				vec.Free(proc.Mp())
			}
			source.Complete(false)
			bloom, _, err := d.Wait(proc.Ctx)
			if err != nil || bloom == nil {
				t.Errorf("no filter: %v", err)
				return
			}
			vec := testutil.MakeInt64Vector(values, nil, proc.Mp())
			defer vec.Free(proc.Mp())
			if !bloom.TestFixedVectorInto(vec, mask) {
				t.Error("filter not applicable")
			}
			for row, member := range mask {
				if member == 0 {
					t.Errorf("source %d lost key %d", id, values[row])
					return
				}
			}
		})
	}
	wg.Wait()
	require.Equal(t, base+wantMapped(2<<20), mappedBytes())
	d.Close()
	require.Equal(t, base, mappedBytes())
}

// Withdrawn preferred domains return their mappings at once, and the domain
// they would have replaced keeps its filter.
func TestLocalDomainHugePagesAdmission(t *testing.T) {
	for _, replaced := range []bool{true, false} {
		shared, _ := NewLocalDomain(types.T_int64, hugeDomainKeys, 1, 1, 1e9)
		first, _ := NewLocalDomain(types.T_int64, hugeDomainKeys, 1, 1, 1e9)
		second, _ := NewLocalDomain(types.T_int64, hugeDomainKeys, 1, 1, 1e9)
		domains := []*LocalDomain{shared, first, second}
		capacity := shared.peak
		if replaced {
			capacity += second.peak
		}
		proc, g := localDomainTestProcess(t, capacity)
		setHugePages(proc, true)
		base := mappedBytes()
		NewLocalDomainAdmission(domains[:1], domains[1:]).Replace(shared, first, second)
		require.NoError(t, second.PrepareProbe(proc))
		require.Equal(t, replaced, first.Enabled())
		require.Equal(t, replaced, second.Enabled())
		require.Equal(t, !replaced, shared.Enabled())
		live := int64(1)
		if replaced {
			live = 2
		}
		require.Equal(t, base+live*wantMapped(2<<20), mappedBytes())
		require.Equal(t, capacity, g.Snapshot().Used)
		for _, d := range domains {
			d.Close()
		}
		require.Equal(t, base, mappedBytes())
		require.Zero(t, g.Snapshot().Used)
	}
}
