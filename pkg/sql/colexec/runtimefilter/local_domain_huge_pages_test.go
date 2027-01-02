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
	"fmt"
	"sync"
	"testing"
	"time"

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
			proc, g := localDomainTestProcess(t, peak)
			t.Cleanup(d.Close) // before the process and its budget go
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
	proc, _ := localDomainTestProcess(t, peak)
	t.Cleanup(d.Close)
	setHugePages(proc, true)
	base := mappedBytes()
	// A source that fails ends the wait of its peers, and no wait is endless.
	ctx, cancel := context.WithTimeout(proc.Ctx, time.Minute)
	defer cancel()
	fail := func(format string, args ...any) {
		t.Errorf(format, args...)
		cancel()
	}
	var wg sync.WaitGroup
	for id := range sources {
		wg.Go(func() {
			values := make([]int64, LocalDomainBatchRows)
			mask := make([]uint8, len(values))
			source, err := d.Begin(proc, id, sources)
			if err != nil {
				fail("source %d: %v", id, err)
				return
			}
			defer source.Complete(true) // no-op after the one below
			for i := range batches * len(values) {
				values[i%len(values)] = int64(i*sources+id) * 7919
				if (i+1)%len(values) != 0 {
					continue
				}
				vec := testutil.MakeInt64Vector(values, nil, proc.Mp())
				err := source.AddVector(ctx, vec, len(values))
				vec.Free(proc.Mp())
				if err != nil {
					fail("source %d: %v", id, err)
					return
				}
			}
			source.Complete(false)
			bloom, _, err := d.Wait(ctx)
			if err != nil || bloom == nil {
				fail("source %d has no filter: %v", id, err)
				return
			}
			vec := testutil.MakeInt64Vector(values, nil, proc.Mp())
			defer vec.Free(proc.Mp())
			if !bloom.TestFixedVectorInto(vec, mask) {
				fail("filter not applicable")
				return
			}
			for row, member := range mask {
				if member == 0 {
					fail("source %d lost key %d", id, values[row])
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

// liveFilterBytes is the memory of the filters the domains still hold.
func liveFilterBytes(domains ...*LocalDomain) uint64 {
	var bytes uint64
	for _, d := range domains {
		d.mu.Lock()
		if d.bloom != nil {
			bytes += uint64(len(d.bloom.Storage()))
		}
		d.mu.Unlock()
	}
	return bytes
}

// Withdrawn preferred domains return their mappings at once, and the domain
// they would have replaced keeps its filter. Domains that run on a replaced
// domain's reservation keep it alive: in whatever order the domains close, no
// filter outlives the memory that was reserved for it.
func TestLocalDomainHugePagesAdmission(t *testing.T) {
	for _, tc := range []struct {
		name string
		// The filters are of 2 MiB times these, for shared and the domains
		// that are preferred to it.
		shared    int64
		preferred []int64
		replaced  bool
	}{
		{"replaced", 1, []int64{1, 1}, true},
		{"replaced by a smaller domain", 2, []int64{1}, true},
		{"replaced by smaller domains", 4, []int64{1, 1}, true},
		{"replaced by a larger domain", 1, []int64{2}, true},
		{"withdrawn", 1, []int64{1, 1}, false},
	} {
		for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}, {1, 0, 2}, {2, 0, 1}} {
			t.Run(fmt.Sprintf("%s/close %v", tc.name, order), func(t *testing.T) {
				domains := make([]*LocalDomain, 0, 1+len(tc.preferred))
				var capacity uint64
				for _, size := range append([]int64{tc.shared}, tc.preferred...) {
					d, peak := NewLocalDomain(types.T_int64, size*hugeDomainKeys, 1, 1, 1e9)
					require.NotNil(t, d)
					domains = append(domains, d)
					capacity += peak
				}
				shared, preferred := domains[0], domains[1:]
				capacity = max(shared.peak, capacity-shared.peak)
				if !tc.replaced {
					capacity = shared.peak
				}
				proc, g := localDomainTestProcess(t, capacity)
				for _, d := range domains {
					t.Cleanup(d.Close)
				}
				setHugePages(proc, true)
				base := mappedBytes()
				NewLocalDomainAdmission(domains[:1], preferred).Replace(shared, preferred...)
				require.NoError(t, preferred[len(preferred)-1].PrepareProbe(proc))
				check := func(after string) {
					live := liveFilterBytes(domains...)
					require.Equal(t, base+wantMapped(int64(live)), mappedBytes(), after)
					require.LessOrEqual(t, live, g.Snapshot().Used, after)
				}
				require.Equal(t, !tc.replaced, shared.Enabled())
				want := tc.shared
				if tc.replaced {
					want = 0
					for _, size := range tc.preferred {
						want += size
					}
				}
				for _, d := range preferred {
					require.Equal(t, tc.replaced, d.Enabled())
				}
				require.EqualValues(t, want*2<<20, liveFilterBytes(domains...))
				require.Equal(t, capacity, g.Snapshot().Used)
				check("admission")
				for _, i := range order {
					if i < len(domains) {
						domains[i].Close()
						check(fmt.Sprintf("closing domain %d", i))
						domains[i].Close()
						check(fmt.Sprintf("closing domain %d again", i))
					}
				}
				require.Equal(t, base, mappedBytes())
				require.Zero(t, g.Snapshot().Used)
			})
		}
	}
}
