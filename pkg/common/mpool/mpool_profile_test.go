// Copyright 2021 Matrix Origin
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

package mpool

import (
	"bytes"
	"sync"
	"testing"
	"unsafe"

	"github.com/google/pprof/profile"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/stretchr/testify/require"
)

func TestProfileAllocFree(t *testing.T) {
	EnableProfiling()
	defer DisableProfiling()

	mp, err := NewMPool("test-profile", 0, NoFixed)
	require.NoError(t, err)
	defer DeleteMPool(mp)

	before := ProfileTrackedCount()

	// Off-heap allocation should increase tracked count
	bs, err := mp.Alloc(4096, true)
	require.NoError(t, err)
	require.Equal(t, before+1, ProfileTrackedCount())

	// Free should decrease tracked count
	mp.Free(bs)
	require.Equal(t, before, ProfileTrackedCount())
}

func TestProfileReallocAddressReuse(t *testing.T) {
	EnableProfiling()
	defer DisableProfiling()
	// These are profile keys, never dereferenced pointers. Model immediate
	// address reuse deterministically rather than relying on a libc schedule.
	const oldPtr, newPtr = uintptr(1), uintptr(2)
	t.Cleanup(func() {
		EnableProfiling()
		profileRecordFree(oldPtr, 128)
		profileRecordFree(newPtr, 256)
		DisableProfiling()
	})
	old := &malloc.HeapSampleValues{}
	old.Init()
	old.Bytes.Inuse.Add(64)
	old.Objects.Inuse.Add(1)
	profileRestore(oldPtr, old)
	claim := profileDetach(oldPtr)
	require.Same(t, old, claim)
	profileRestore(oldPtr, claim) // failed realloc restores the same sample
	require.Same(t, old, profileDetach(oldPtr))
	reused := &malloc.HeapSampleValues{}
	reused.Init()
	reused.Bytes.Inuse.Add(128)
	reused.Objects.Inuse.Add(1)
	profileRestore(oldPtr, reused)
	profileRecordRealloc(3, claim, newPtr, 64, 256)
	require.Zero(t, old.Bytes.Inuse.Load())
	require.Zero(t, old.Objects.Inuse.Load())
	require.Equal(t, int64(128), reused.Bytes.Inuse.Load())
	require.Same(t, reused, profileDetach(oldPtr))
	profileRestore(oldPtr, reused)
}

func TestProfileOnHeapNotTracked(t *testing.T) {
	EnableProfiling()
	defer DisableProfiling()

	mp, err := NewMPool("test-profile-onheap", 0, NoFixed)
	require.NoError(t, err)
	defer DeleteMPool(mp)

	before := ProfileTrackedCount()

	// On-heap allocation should NOT change tracked count
	bs, err := mp.Alloc(1024, false)
	require.NoError(t, err)
	require.Equal(t, before, ProfileTrackedCount())

	mp.Free(bs)
}

func TestProfileMultipleAllocs(t *testing.T) {
	EnableProfiling()
	defer DisableProfiling()

	mp, err := NewMPool("test-profile-multi", 0, NoFixed)
	require.NoError(t, err)
	defer DeleteMPool(mp)

	before := ProfileTrackedCount()

	// Multiple off-heap allocations
	allocs := make([][]byte, 10)
	for i := range allocs {
		allocs[i], err = mp.Alloc(1024, true)
		require.NoError(t, err)
	}
	require.Equal(t, before+10, ProfileTrackedCount())

	// Free all
	for _, bs := range allocs {
		mp.Free(bs)
	}
	require.Equal(t, before, ProfileTrackedCount())
}

func TestProfileWritable(t *testing.T) {
	EnableProfiling()
	defer DisableProfiling()

	mp, err := NewMPool("test-profile-write", 0, NoFixed)
	require.NoError(t, err)
	defer DeleteMPool(mp)

	bs, err := mp.Alloc(8192, true)
	require.NoError(t, err)

	var buf bytes.Buffer
	profiler := malloc.GlobalProfiler()
	require.NoError(t, profiler.Write(&buf))
	require.True(t, buf.Len() > 0, "profile output should be non-empty")

	mp.Free(bs)
}

func TestAccountedProfileUsesProvenanceAcrossProfilingToggle(t *testing.T) {
	DisableProfiling()
	defer DisableProfiling()
	registry, account := newTestAllocationAccount(t, 1024, 1)
	mp := MustNew("accounted-profile")
	defer DeleteMPool(mp)
	values := accountedProfileSample(testAllocationOwner, testAllocationSite)
	before := values.Values()
	trackedBefore := ProfileTrackedCount()

	EnableProfiling()
	buffer, err := mp.AllocAccounted(
		64,
		account,
		testAllocationOwner,
		testAllocationSite,
	)
	require.NoError(t, err)
	require.Equal(t, trackedBefore, ProfileTrackedCount(),
		"accounted provenance does not need a per-pointer stack entry")
	afterAlloc := values.Values()
	require.Equal(t, int64(1), afterAlloc[0]-before[0])
	require.Equal(t, int64(64), afterAlloc[1]-before[1])
	require.Equal(t, int64(1), afterAlloc[2]-before[2])
	require.Equal(t, int64(64), afterAlloc[3]-before[3])

	// The allocation lease remembers whether it was profiled, so disabling
	// collection cannot strand an existing in-use sample.
	DisableProfiling()
	mp.Free(buffer)
	afterFree := values.Values()
	require.Equal(t, before[2], afterFree[2])
	require.Equal(t, before[3], afterFree[3])
	finalizeTestAllocationAccount(t, registry, account)
}

func TestAccountedProfileNoLockPoolTeardown(t *testing.T) {
	DisableProfiling()
	defer DisableProfiling()
	registry, account := newTestAllocationAccount(t, 1024, 1)
	mp := MustNewNoLock("accounted-profile-no-lock-teardown")
	require.NoError(t, mp.BindAllocationAccount(account))
	values := accountedProfileSample(testAllocationOwner, testAllocationSite)
	before := values.Values()

	EnableProfiling()
	_, err := mp.AllocAccounted(
		64,
		account,
		testAllocationOwner,
		testAllocationSite,
	)
	require.NoError(t, err)
	afterAlloc := values.Values()
	require.Equal(t, int64(1), afterAlloc[2]-before[2])
	require.Equal(t, int64(64), afterAlloc[3]-before[3])

	// Pool teardown, like an ordinary Free, must retire the synthetic
	// owner/site in-use sample even when profiling is disabled meanwhile.
	DisableProfiling()
	DeleteMPool(mp)
	afterDelete := values.Values()
	require.Equal(t, before[2], afterDelete[2])
	require.Equal(t, before[3], afterDelete[3])
	finalizeTestAllocationAccount(t, registry, account)
}

func TestPointerMetadataRejectsDuplicateAcrossKinds(t *testing.T) {
	ptr := unsafe.Pointer(new(byte))
	hdr := memHdr{allocSz: 1}
	lease := allocationLease{}

	t.Run("no-lock", func(t *testing.T) {
		mp := &MPool{poolCore: &poolCore{
			noLock: true,
			ptrs:   make(map[unsafe.Pointer]memHdr),
			onHeap: new(onHeapOwnership),
		}}
		require.NoError(t, mp.recordPtrHdr(ptr, hdr))
		require.Error(t, mp.recordAccountedPtrMetadata(ptr, hdr, lease))

		var removedLease allocationLease
		_, removed := mp.removePtrMetadata(ptr, &removedLease)
		require.True(t, removed)
		require.NoError(t, mp.recordAccountedPtrMetadata(ptr, hdr, lease))
		require.Error(t, mp.recordAccountedPtrMetadata(ptr, hdr, lease))
		require.Error(t, mp.recordPtrHdr(ptr, hdr))
	})

	t.Run("global", func(t *testing.T) {
		shard := getPtrShard(ptr)
		shard.mu.Lock()
		delete(shard.m, ptr)
		delete(shard.accounted, ptr)
		shard.mu.Unlock()
		defer func() {
			shard.mu.Lock()
			delete(shard.m, ptr)
			delete(shard.accounted, ptr)
			shard.mu.Unlock()
		}()

		mp := &MPool{poolCore: &poolCore{onHeap: new(onHeapOwnership)}}
		require.NoError(t, mp.recordPtrHdr(ptr, hdr))
		require.Error(t, gRecordAccountedPtrMetadata(ptr, hdr, lease))
		var removedLease allocationLease
		_, removed := mp.removePtrMetadata(ptr, &removedLease)
		require.True(t, removed)
		require.NoError(t, gRecordAccountedPtrMetadata(ptr, hdr, lease))
		require.Error(t, gRecordAccountedPtrMetadata(ptr, hdr, lease))
		require.Error(t, mp.recordPtrHdr(ptr, hdr))
	})
}

func BenchmarkProfileAllocFree(b *testing.B) {
	EnableProfiling()
	defer DisableProfiling()
	for _, accounted := range []bool{false, true} {
		name := "stack"
		if accounted {
			name = "accounted-provenance"
		}
		b.Run(name, func(b *testing.B) {
			mp := MustNew("profile-benchmark")
			defer DeleteMPool(mp)
			var registry *AllocationAccountRegistry
			var account *AllocationAccount
			if accounted {
				registry, account = newTestAllocationAccount(b, 1<<60, 1)
				// Initialize the bounded owner/site sample outside the measured loop.
				accountedProfileSample(testAllocationOwner, testAllocationSite)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var buffer []byte
				var err error
				if accounted {
					buffer, err = mp.AllocAccounted(
						64,
						account,
						testAllocationOwner,
						testAllocationSite,
					)
				} else {
					buffer, err = mp.Alloc(64, true)
				}
				if err != nil {
					b.Fatal(err)
				}
				mp.Free(buffer)
			}
			b.StopTimer()
			if accounted {
				finalizeTestAllocationAccount(b, registry, account)
			}
		})
	}
}

// Observe the exported profile at quiescent points, including the shared
// omitted bucket. Sampling must not scale counters or lose frees after a toggle.
func TestProfileStackFractionExport(t *testing.T) {
	const objects = 512
	const bytesPerObject = 64
	const omittedStack = "| stack omitted |"
	type counters struct {
		allocated, bytes, live, liveBytes int64
	}
	read := func() (total, omitted counters) {
		var buf bytes.Buffer
		require.NoError(t, malloc.GlobalProfiler().Write(&buf))
		p, err := profile.Parse(&buf)
		require.NoError(t, err)
		for _, s := range p.Sample {
			total.allocated += s.Value[0]
			total.bytes += s.Value[1]
			total.live += s.Value[2]
			total.liveBytes += s.Value[3]
			if s.Location[0].Line[0].Function.Name == omittedStack {
				omitted = counters{s.Value[0], s.Value[1], s.Value[2], s.Value[3]}
			}
		}
		return
	}
	mp := MustNewZeroNoFixed()
	defer DeleteMPool(mp)
	enabled := true
	fraction := uint32(8)
	malloc.WithTempDefaultConfig(malloc.Config{MpoolProfiling: &enabled, MpoolFullStackFraction: &fraction}, func() {
		before, omittedBefore := read()
		var blocks [][]byte
		defer func() {
			for _, b := range blocks {
				mp.Free(b)
			}
		}()
		for i := 0; i < objects; i++ {
			b, err := mp.Alloc(bytesPerObject, true)
			require.NoError(t, err)
			blocks = append(blocks, b)
		}
		after, omittedAfter := read()
		require.Equal(t, counters{before.allocated + objects, before.bytes + objects*bytesPerObject,
			before.live + objects, before.liveBytes + objects*bytesPerObject}, after)
		n := omittedAfter.allocated - omittedBefore.allocated
		require.Positive(t, n)
		require.Less(t, n, int64(objects))
		require.Equal(t, omittedBefore.live+n, omittedAfter.live)
		require.Equal(t, omittedBefore.liveBytes+n*bytesPerObject, omittedAfter.liveBytes)
		DisableProfiling()
		require.Zero(t, malloc.MpoolProfileFraction())
		for _, b := range blocks {
			mp.Free(b)
		}
		blocks = nil
		retired, omittedRetired := read()
		require.Equal(t, counters{after.allocated, after.bytes, before.live, before.liveBytes}, retired)
		require.Equal(t, counters{omittedAfter.allocated, omittedAfter.bytes, omittedBefore.live, omittedBefore.liveBytes}, omittedRetired)
		EnableProfiling()
		require.Equal(t, fraction, malloc.MpoolProfileFraction())
	})
}

func TestProfileFractionConcurrentRetirement(t *testing.T) {
	mp := MustNewZeroNoFixed()
	defer DeleteMPool(mp)
	before := ProfileTrackedCount()
	malloc.WithTempDefaultConfig(malloc.Config{}, func() {
		var workers sync.WaitGroup
		start := make(chan struct{})
		workers.Go(func() {
			<-start
			for i := 0; i < 64; i++ {
				fraction := uint32(1 + i%10)
				enabled := i%4 != 0
				malloc.SetDefaultConfig(malloc.Config{MpoolFullStackFraction: &fraction, MpoolProfiling: &enabled})
			}
		})
		workers.Go(func() {
			<-start
			for i := 0; i < 4; i++ {
				var buf bytes.Buffer
				if err := malloc.GlobalProfiler().Write(&buf); err != nil {
					t.Error(err)
					return
				}
			}
		})
		for range 4 {
			workers.Go(func() {
				<-start
				for range 256 {
					block, err := mp.Alloc(64, true)
					if err != nil {
						t.Error(err)
						return
					}
					mp.Free(block)
				}
			})
		}
		close(start)
		workers.Wait()
	})
	require.Equal(t, before, ProfileTrackedCount())
	require.Zero(t, mp.CurrNB())
}
