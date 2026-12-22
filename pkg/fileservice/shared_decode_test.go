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

package fileservice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/require"
)

type decodedTestResult struct {
	data  fscache.Data
	lease *decodedReadLease
	err   error
}

func testDecode(r *decodedReadRegistry, ctx context.Context, key decodedReadKey, convert func() (fscache.Data, error)) decodedTestResult {
	d, l, e := r.decode(ctx, key, 16, convert)
	return decodedTestResult{d, l, e}
}

func releaseDecodedTestResult(result decodedTestResult) {
	if result.data != nil {
		result.data.Release()
	}
	result.lease.release()
}

func requireDecodeDrained(t *testing.T, r *decodedReadRegistry) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.Empty(t, r.entries)
	require.Empty(t, r.fills)
	require.Zero(t, r.count)
	require.Zero(t, r.bytes)
	require.Zero(t, r.fillCount)
}

func TestSharedDecodeConcurrentLifetime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := newDecodedReadRegistry(128)
	key := decodedReadKey{path: "column"}
	entered, unblock := make(chan struct{}), make(chan struct{})
	unblockLeader := sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(unblockLeader)
	var calls atomic.Int32
	convert := func() (fscache.Data, error) {
		calls.Add(1)
		close(entered)
		<-unblock
		return NewBytes([]byte("payload")), nil
	}
	results := make(chan decodedTestResult, 8)
	go func() { results <- testDecode(r, ctx, key, convert) }()
	<-entered
	for i := 0; i < 7; i++ {
		waitCtx := &waitStartedContext{Context: ctx, started: make(chan struct{})}
		go func() {
			results <- testDecode(r, waitCtx, key, func() (fscache.Data, error) { calls.Add(1); return NewBytes([]byte("unexpected")), nil })
		}()
		select {
		case <-waitCtx.started:
		case <-ctx.Done():
			unblockLeader()
			t.Fatal("follower did not join")
		}
	}
	unblockLeader()
	var held []decodedTestResult
	for i := 0; i < 8; i++ {
		v := <-results
		require.NoError(t, v.err)
		held = append(held, v)
	}
	require.Equal(t, int32(1), calls.Load())
	for _, v := range held {
		require.Same(t, held[0].data, v.data)
		require.Equal(t, []byte("payload"), v.data.Bytes())
	}
	// A late reader shares while a prior consumer still owns its ticket.
	late := testDecode(r, ctx, key, func() (fscache.Data, error) { t.Fatal("ready result decoded again"); return nil, nil })
	require.NoError(t, late.err)
	require.Same(t, held[0].data, late.data)
	for _, v := range held {
		releaseDecodedTestResult(v)
	}
	require.Equal(t, []byte("payload"), late.data.Bytes())
	owner := late.data.(*Bytes)
	releaseDecodedTestResult(late)
	require.Zero(t, owner.refs.Load())
	requireDecodeDrained(t, r)
}

func TestSharedDecodeCancellationAndTimeout(t *testing.T) {
	for _, kind := range []string{"follower", "leader", "timeout", "close", "error"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			r := newDecodedReadRegistry(128)
			key := decodedReadKey{path: "column"}
			wantError := errors.New("invalid compressed column")
			leaderCtx, cancelLeader := context.WithCancel(ctx)
			defer cancelLeader()
			entered, unblock := make(chan struct{}), make(chan struct{})
			unblockLeader := sync.OnceFunc(func() { close(unblock) })
			t.Cleanup(unblockLeader)
			leader := make(chan decodedTestResult, 1)
			require.True(t, r.beginRead())
			go func() {
				leader <- testDecode(r, leaderCtx, key, func() (fscache.Data, error) {
					close(entered)
					select {
					case <-unblock:
						if kind == "error" {
							return nil, wantError
						}
						return NewBytes([]byte("leader")), nil
					case <-leaderCtx.Done():
						return nil, leaderCtx.Err()
					}
				})
			}()
			<-entered
			followerCtx, cancelFollower := context.WithCancel(ctx)
			defer cancelFollower()
			waiting := &waitStartedContext{Context: followerCtx, started: make(chan struct{})}
			follower := make(chan decodedTestResult, 1)
			go func() {
				follower <- testDecode(r, waiting, key, func() (fscache.Data, error) { return NewBytes([]byte("fallback")), nil })
			}()
			<-waiting.started
			var retired atomic.Int32
			switch kind {
			case "follower":
				cancelFollower()
			case "leader":
				cancelLeader()
			case "close":
				r.close(func() { retired.Add(1) })
			case "error":
				unblockLeader()
			}
			var result decodedTestResult
			select {
			case result = <-follower:
			case <-ctx.Done():
				unblockLeader()
				t.Fatal("follower depended on blocked leader")
			}
			if kind == "follower" {
				require.ErrorIs(t, result.err, context.Canceled)
			} else if kind == "error" {
				require.ErrorIs(t, result.err, wantError)
			} else if kind == "close" {
				require.ErrorContains(t, result.err, "closed")
				require.Zero(t, retired.Load())
			} else {
				require.NoError(t, result.err)
				require.Nil(t, result.lease)
				require.Equal(t, []byte("fallback"), result.data.Bytes())
			}
			releaseDecodedTestResult(result)
			unblockLeader()
			result = <-leader
			if kind == "leader" {
				require.ErrorIs(t, result.err, context.Canceled)
			} else if kind == "error" {
				require.ErrorIs(t, result.err, wantError)
			} else if kind == "close" {
				require.ErrorContains(t, result.err, "closed")
			} else {
				require.NoError(t, result.err)
			}
			releaseDecodedTestResult(result)
			r.endRead()
			if kind == "close" {
				require.Equal(t, int32(1), retired.Load())
				r.close(func() { t.Fatal("retired twice") })
			}
			requireDecodeDrained(t, r)
		})
	}
}

func TestSharedDecodeAdmissionFailureAndGenerations(t *testing.T) {
	ctx := context.Background()
	key := decodedReadKey{path: "column"}
	convert := func() (fscache.Data, error) { return NewBytes([]byte("payload")), nil }
	t.Run("bytes and oversize", func(t *testing.T) {
		r := newDecodedReadRegistry(8)
		v := testDecode(r, ctx, key, convert)
		require.NoError(t, v.err)
		require.Nil(t, v.lease)
		releaseDecodedTestResult(v)
		requireDecodeDrained(t, r)
		r = newDecodedReadRegistry(128)
		v = testDecode(r, ctx, key, func() (fscache.Data, error) { return NewBytes(make([]byte, 17)), nil })
		require.NoError(t, v.err)
		require.Nil(t, v.lease)
		releaseDecodedTestResult(v)
		requireDecodeDrained(t, r)
	})
	t.Run("participants and entries", func(t *testing.T) {
		r := newDecodedReadRegistry(4096)
		var held []decodedTestResult
		for i := 0; i < sharedDecodeMaxParticipants; i++ {
			v := testDecode(r, ctx, key, convert)
			require.NotNil(t, v.lease)
			held = append(held, v)
		}
		v := testDecode(r, ctx, key, convert)
		require.Nil(t, v.lease)
		releaseDecodedTestResult(v)
		for _, v := range held {
			releaseDecodedTestResult(v)
		}
		requireDecodeDrained(t, r)
		held = nil
		for i := 0; i < sharedDecodeMaxEntries; i++ {
			k := key
			k.offset = int64(i)
			v := testDecode(r, ctx, k, convert)
			require.NotNil(t, v.lease)
			held = append(held, v)
		}
		k := key
		k.offset = 1000
		v = testDecode(r, ctx, k, convert)
		require.Nil(t, v.lease)
		releaseDecodedTestResult(v)
		for _, v := range held {
			releaseDecodedTestResult(v)
		}
		requireDecodeDrained(t, r)
	})
	t.Run("error and abandoned", func(t *testing.T) {
		r := newDecodedReadRegistry(128)
		want := errors.New("invalid compressed bytes")
		v := testDecode(r, ctx, key, func() (fscache.Data, error) { return nil, want })
		require.ErrorIs(t, v.err, want)
		require.Nil(t, v.lease)
		requireDecodeDrained(t, r)
		partial := NewBytes([]byte("partial"))
		v = testDecode(r, ctx, key, func() (fscache.Data, error) { return partial, want })
		require.ErrorIs(t, v.err, want)
		require.Nil(t, v.data)
		require.Zero(t, partial.refs.Load())
		requireDecodeDrained(t, r)
		require.Panics(t, func() { testDecode(r, ctx, key, func() (fscache.Data, error) { panic("abandoned") }) })
		requireDecodeDrained(t, r)
	})
	t.Run("old release cannot remove replacement", func(t *testing.T) {
		r := newDecodedReadRegistry(128)
		old, leader, err := r.acquire(key, 16)
		require.NoError(t, err)
		require.True(t, leader)
		r.finish(old.entry, nil, errors.New("old failure"))
		v := testDecode(r, ctx, key, convert)
		require.NotNil(t, v.lease)
		old.release()
		require.Same(t, v.lease.entry, r.entries[key])
		releaseDecodedTestResult(v)
		requireDecodeDrained(t, r)
	})
	t.Run("ready survives close and error cleanup", func(t *testing.T) {
		r := newDecodedReadRegistry(128)
		v := testDecode(r, ctx, key, convert)
		var retired bool
		r.close(func() { retired = true })
		require.True(t, retired)
		require.Equal(t, []byte("payload"), v.data.Bytes())
		vec := IOVector{Entries: []IOEntry{{CachedData: v.data, decodeLease: v.lease}}}
		vec.ReleaseReadResultOnError()
		vec.Release()
		requireDecodeDrained(t, r)
		_, _, err := r.acquire(key, 16)
		require.ErrorContains(t, err, "closed")
	})
}

func TestSharedDecodeKeyIsolation(t *testing.T) {
	r := newDecodedReadRegistry(1024)
	base := decodedReadKey{path: "a", offset: 1, size: 2, decoded: 16, codec: DecodeSharing{Codec: "x"}}
	keys := make([]decodedReadKey, 0, 8)
	keys = append(keys, base)
	for _, change := range []func(*decodedReadKey){func(k *decodedReadKey) { k.path = "b" }, func(k *decodedReadKey) { k.offset++ }, func(k *decodedReadKey) { k.size++ }, func(k *decodedReadKey) { k.decoded++ }, func(k *decodedReadKey) { k.policy = SkipFullFilePreloads }, func(k *decodedReadKey) { k.codec.Codec = "y" }, func(k *decodedReadKey) { k.codec.Parameters[0]++ }} {
		k := base
		change(&k)
		keys = append(keys, k)
	}
	held := make([]decodedTestResult, 0, len(keys))
	calls := 0
	for _, key := range keys {
		v := testDecode(r, context.Background(), key, func() (fscache.Data, error) { calls++; return NewBytes([]byte("data")), nil })
		require.NoError(t, v.err)
		held = append(held, v)
	}
	require.Equal(t, len(keys), calls)
	for _, v := range held {
		releaseDecodedTestResult(v)
	}
	requireDecodeDrained(t, r)
}

func TestSharedDecodeFillAdmissionAndKeyIsolation(t *testing.T) {
	base := decodedReadKey{path: "a", offset: 1, size: 2, decoded: 16, policy: SkipFullFilePreloads,
		codec: DecodeSharing{Codec: "x", Parameters: [2]uint64{1, 2}}}

	t.Run("start hint preserves existing joins", func(t *testing.T) {
		r := newDecodedReadRegistry(1024)
		leader, err := r.acquireFill(base, true)
		require.NoError(t, err)
		t.Cleanup(leader.finish)
		follower, err := r.acquireFill(base, false)
		require.NoError(t, err)
		t.Cleanup(follower.finish)
		require.NotNil(t, follower)
		require.False(t, follower.leader)
		require.Same(t, leader.generation, follower.generation)
		other := base
		other.offset++
		rejected, err := r.acquireFill(other, false)
		require.NoError(t, err)
		t.Cleanup(rejected.finish)
		require.Nil(t, rejected)
		leader.finish()
		follower.finish()
		requireDecodeDrained(t, r)
	})

	t.Run("participants", func(t *testing.T) {
		r := newDecodedReadRegistry(1024)
		leader, err := r.acquireFill(base, true)
		require.NoError(t, err)
		require.True(t, leader.leader)
		followers := make([]*decodedFillTicket, 0, sharedDecodeFillMaxParticipants-1)
		for i := 1; i < sharedDecodeFillMaxParticipants; i++ {
			follower, err := r.acquireFill(base, true)
			require.NoError(t, err)
			require.NotNil(t, follower)
			require.False(t, follower.leader)
			followers = append(followers, follower)
		}
		extra, err := r.acquireFill(base, true)
		require.NoError(t, err)
		require.Nil(t, extra)
		leader.finish()
		for _, follower := range followers {
			follower.finish()
		}
		requireDecodeDrained(t, r)
	})

	t.Run("generations", func(t *testing.T) {
		r := newDecodedReadRegistry(1024)
		leaders := make([]*decodedFillTicket, 0, sharedDecodeFillMaxGenerations)
		followers := make([]*decodedFillTicket, 0, sharedDecodeFillMaxGenerations)
		for i := 0; i < sharedDecodeFillMaxGenerations; i++ {
			key := base
			key.offset = int64(i)
			leader, err := r.acquireFill(key, true)
			require.NoError(t, err)
			require.NotNil(t, leader)
			require.True(t, leader.leader)
			leaders = append(leaders, leader)
			follower, err := r.acquireFill(key, true)
			require.NoError(t, err)
			require.NotNil(t, follower)
			require.False(t, follower.leader)
			followers = append(followers, follower)
		}
		for _, leader := range leaders {
			leader.finish()
		}
		r.mu.Lock()
		fillCount, fillMapLen, bytes := r.fillCount, len(r.fills), r.bytes
		r.mu.Unlock()
		require.Zero(t, fillMapLen, "completed generations must detach from lookup")
		require.Equal(t, sharedDecodeFillMaxGenerations, fillCount)
		require.Zero(t, bytes)
		extra, err := r.acquireFill(decodedReadKey{path: "full"}, true)
		require.NoError(t, err)
		require.Nil(t, extra)
		followers[0].finish()
		fresh, err := r.acquireFill(decodedReadKey{path: "fresh"}, true)
		require.NoError(t, err)
		require.NotNil(t, fresh)
		require.True(t, fresh.leader)
		fresh.finish()
		for _, follower := range followers[1:] {
			follower.finish()
		}
		requireDecodeDrained(t, r)
	})

	t.Run("key and properties", func(t *testing.T) {
		r := newDecodedReadRegistry(1024)
		keys := make([]decodedReadKey, 0, 8)
		keys = append(keys, base)
		for _, change := range []func(*decodedReadKey){
			func(k *decodedReadKey) { k.path = "b" },
			func(k *decodedReadKey) { k.offset++ },
			func(k *decodedReadKey) { k.size++ },
			func(k *decodedReadKey) { k.decoded++ },
			func(k *decodedReadKey) { k.policy = SkipMemoryCacheReads },
			func(k *decodedReadKey) { k.codec.Codec = "y" },
			func(k *decodedReadKey) { k.codec.Parameters[0]++ },
		} {
			key := base
			change(&key)
			keys = append(keys, key)
		}
		leaders := make([]*decodedFillTicket, 0, len(keys))
		for _, key := range keys {
			leader, err := r.acquireFill(key, true)
			require.NoError(t, err)
			require.NotNil(t, leader)
			require.True(t, leader.leader)
			leaders = append(leaders, leader)
		}
		require.Len(t, leaders, len(keys))
		for _, leader := range leaders {
			leader.finish()
		}
		requireDecodeDrained(t, r)
	})
}

func TestSharedDecodeFillWaitCancellationAndClose(t *testing.T) {
	t.Run("timeout and follower cancellation keep leader", func(t *testing.T) {
		r := newDecodedReadRegistry(128)
		key := decodedReadKey{path: "column"}
		leader, err := r.acquireFill(key, true)
		require.NoError(t, err)
		follower, err := r.acquireFill(key, true)
		require.NoError(t, err)
		require.NotNil(t, follower)
		require.NoError(t, follower.wait(context.Background(), time.Millisecond))
		r.mu.Lock()
		finished, current := leader.generation.finished, r.fills[key]
		r.mu.Unlock()
		require.False(t, finished)
		require.Same(t, leader.generation, current)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, follower.wait(ctx, time.Second), context.Canceled)
		follower.finish()
		leader.finish()
		requireDecodeDrained(t, r)
	})

	t.Run("leader outcome is notification only", func(t *testing.T) {
		r := newDecodedReadRegistry(128)
		key := decodedReadKey{path: "column"}
		leader, err := r.acquireFill(key, true)
		require.NoError(t, err)
		follower, err := r.acquireFill(key, true)
		require.NoError(t, err)
		leader.finish() // The caller's conversion may have errored or canceled.
		require.NoError(t, follower.wait(context.Background(), time.Second))
		follower.finish()
		requireDecodeDrained(t, r)
	})

	t.Run("close wakes waiters and defers retirement", func(t *testing.T) {
		r := newDecodedReadRegistry(128)
		require.True(t, r.beginRead())
		key := decodedReadKey{path: "column"}
		leader, err := r.acquireFill(key, true)
		require.NoError(t, err)
		follower, err := r.acquireFill(key, true)
		require.NoError(t, err)
		var retired atomic.Int32
		r.close(func() { retired.Add(1) })
		require.ErrorContains(t, follower.wait(context.Background(), time.Second), "closed")
		require.ErrorContains(t, follower.waitResult(context.Background()), "closed")
		_, err = r.acquireFill(key, true)
		require.ErrorContains(t, err, "closed")
		require.Zero(t, retired.Load())
		follower.finish()
		leader.finish()
		r.endRead()
		require.Equal(t, int32(1), retired.Load())
		r.close(func() { t.Fatal("retired twice") })
		requireDecodeDrained(t, r)
	})

	t.Run("completed generation detaches without stale deletion", func(t *testing.T) {
		r := newDecodedReadRegistry(128)
		key := decodedReadKey{path: "column"}
		oldLeader, err := r.acquireFill(key, true)
		require.NoError(t, err)
		oldFollower, err := r.acquireFill(key, true)
		require.NoError(t, err)
		oldLeader.finish()
		newLeader, err := r.acquireFill(key, true)
		require.NoError(t, err)
		require.NotNil(t, newLeader)
		require.True(t, newLeader.leader)
		require.NotSame(t, oldLeader.generation, newLeader.generation)
		oldFollower.finish()
		r.mu.Lock()
		current := r.fills[key]
		r.mu.Unlock()
		require.Same(t, newLeader.generation, current)
		newLeader.finish()
		requireDecodeDrained(t, r)
	})
}

func waitForSharedDecodeFillParticipants(t *testing.T, r *decodedReadRegistry, want int) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		r.mu.Lock()
		for _, generation := range r.fills {
			if int(generation.participants) >= want {
				r.mu.Unlock()
				return
			}
		}
		r.mu.Unlock()
		select {
		case <-deadline.C:
			t.Fatal("fill follower did not join")
		default:
			runtime.Gosched()
		}
	}
}

func TestS3FSSharedDecodeEligibility(t *testing.T) {
	r := newDecodedReadRegistry(1024)
	fs := &S3FS{name: "sharing", decodedReads: r}
	for _, tc := range []struct {
		name   string
		change func(*IOVector)
	}{
		{"no descriptor", func(v *IOVector) { v.Entries[0].DecodeSharing = DecodeSharing{} }},
		{"parameters without codec", func(v *IOVector) {
			v.Entries[0].DecodeSharing = DecodeSharing{Parameters: [2]uint64{1, 2}}
		}},
		{"large codec", func(v *IOVector) { v.Entries[0].DecodeSharing.Codec = string(make([]byte, 65)) }},
		{"unknown size", func(v *IOVector) { v.Entries[0].Size = -1 }},
		{"unknown decoded size", func(v *IOVector) { v.Entries[0].CachedDataSize = 0 }},
		{"negative offset", func(v *IOVector) { v.Entries[0].Offset = -1 }},
		{"caller data", func(v *IOVector) { v.Entries[0].Data = []byte{1} }},
		{"stream", func(v *IOVector) { var closer io.ReadCloser; v.Entries[0].ReadCloserForRead = &closer }},
		{"writer", func(v *IOVector) { v.Entries[0].WriterForRead = io.Discard }},
		{"no converter", func(v *IOVector) { v.Entries[0].ToCacheData = CacheDataConstructor{} }},
		{"multiple marked entries", func(v *IOVector) { v.Entries = append(v.Entries, v.Entries[0]) }},
		{"already done", func(v *IOVector) { v.Entries[0].done = true }},
		{"custom cache", func(v *IOVector) { v.Caches = []IOVectorCache{nil} }},
		{"skip memory writes", func(v *IOVector) { v.Policy = SkipMemoryCacheWrites }},
		{"skip memory reads", func(v *IOVector) { v.Policy = SkipMemoryCacheReads }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := IOVector{FilePath: "column", Entries: []IOEntry{{Size: 3, CachedDataSize: 3,
				DecodeSharing: DecodeSharing{Codec: "test"}, ToCacheData: CacheOriginalData}}}
			tc.change(&v)
			finish, err := fs.prepareSharedDecode(&v)
			require.NoError(t, err)
			require.Nil(t, finish)
			require.Zero(t, r.reads)
			requireDecodeDrained(t, r)
		})
	}
}

// The same three-column request exercises each helper that copies IOEntry
// values. Hold the first result to make overlap deterministic without sleeps.
func TestS3FSSelectedDecodeReadPaths(t *testing.T) {
	for _, path := range []string{"range", "stream", "individual"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			fs := newSelectedDecodeFS(t, path == "stream")
			pinned := fs.AllocateCacheData(ctx, 128<<10)
			defer pinned.Release()
			for selected := range 3 {
				t.Run(string(rune('0'+selected)), func(t *testing.T) {
					if path == "stream" {
						require.NoError(t, fs.diskCache.DeletePaths(ctx, []string{"columns"}))
						fs.FlushCache(ctx)
					}
					var calls [3]int
					makeVector := func() IOVector {
						v := selectedDecodeVector(selected)
						if path == "stream" {
							v.Policy = 0
						}
						for i := range v.Entries {
							v.Entries[i].ToCacheData.Decode = func(ctx context.Context, _ io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
								calls[i]++
								return a.CopyToCacheData(ctx, data), nil
							}
						}
						return v
					}
					read := func(v *IOVector) {
						original := reflect.ValueOf(v.Entries[selected].ToCacheData.Decode).Pointer()
						if path == "individual" {
							finish, err := fs.prepareSharedDecode(v)
							require.NoError(t, err)
							require.NotNil(t, finish)
							err = fs.readStorage(ctx, v, true, true, false)
							finish()
							require.NoError(t, err)
						} else {
							if path == "stream" {
								require.True(t, fs.shouldStreamFullObjectToDiskCache(v))
							}
							require.NoError(t, fs.Read(ctx, v))
						}
						require.Equal(t, original, reflect.ValueOf(v.Entries[selected].ToCacheData.Decode).Pointer())
					}
					first, second := makeVector(), makeVector()
					defer first.ReleaseReadResultOnError()
					defer second.ReleaseReadResultOnError()
					read(&first)
					read(&second)
					owner := first.Entries[selected].CachedData
					for i := range first.Entries {
						require.Equal(t, []byte("abcdefghi")[3*i:3*i+3], second.Entries[i].CachedData.Bytes())
						if i == selected {
							require.Equal(t, 1, calls[i])
							require.Same(t, owner, second.Entries[i].CachedData)
							require.NotNil(t, second.Entries[i].decodeLease)
						} else {
							require.Equal(t, 2, calls[i])
							require.NotSame(t, first.Entries[i].CachedData, second.Entries[i].CachedData)
							require.Nil(t, second.Entries[i].decodeLease)
						}
					}
					first.ReleaseReadResultOnError()
					require.Equal(t, []byte("abcdefghi")[3*selected:3*selected+3], owner.Bytes())
					second.ReleaseReadResultOnError()
					require.Zero(t, owner.(*Bytes).refs.Load())
					requireDecodeDrained(t, fs.decodedReads)
				})
			}
		})
	}
}

func newSelectedDecodeFS(t *testing.T, disk bool) *S3FS {
	t.Helper()
	config := CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](128 << 10)}
	if disk {
		config.DiskPath = ptrTo(t.TempDir())
		config.DiskCapacity = ptrTo[toml.ByteSize](1 << 20)
	}
	fs, err := NewS3FS(t.Context(), ObjectStorageArguments{Name: "selected-decode", Endpoint: "disk", Bucket: t.TempDir()}, config, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	if disk {
		// The disk cache indexes its directory in the background; a read that
		// overlaps the load can miss the shared decode on a loaded runner.
		<-fs.diskCache.load.done
	}
	require.NoError(t, fs.Write(t.Context(), IOVector{FilePath: "columns", Policy: SkipAllCache,
		Entries: []IOEntry{{Size: 9, Data: []byte("abcdefghi")}}}))
	return fs
}

func newSharedDecodeDiskFillFS(t *testing.T, callbacks CacheCallbacks, prefetch bool) (*S3FS, *perfcounter.CounterSet) {
	t.Helper()
	counters := new(perfcounter.CounterSet)
	config := CacheConfig{
		MemoryCapacity: ptrTo[toml.ByteSize](128 << 10),
		DiskPath:       ptrTo(t.TempDir()),
		DiskCapacity:   ptrTo[toml.ByteSize](1 << 20),
		CacheCallbacks: callbacks,
	}
	fs, err := NewS3FS(t.Context(), ObjectStorageArguments{Name: "shared-decode-fill", Endpoint: "disk", Bucket: t.TempDir()}, config, []*perfcounter.CounterSet{counters}, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	require.NoError(t, fs.Write(t.Context(), IOVector{FilePath: "columns", Policy: SkipAllCache,
		Entries: []IOEntry{{Size: 9, Data: []byte("abcdefghi")}}}))
	if prefetch {
		require.NoError(t, fs.PrefetchFile(t.Context(), "columns"))
		fs.FlushCache(t.Context())
	}
	return fs, counters
}

func holdSharedDecodeQuota(t *testing.T, fs *S3FS) []decodedTestResult {
	t.Helper()
	held := make([]decodedTestResult, 0, sharedDecodeMaxEntries)
	for i := 0; i < sharedDecodeMaxEntries; i++ {
		key := decodedReadKey{path: "quota", offset: int64(i)}
		result := testDecode(fs.decodedReads, context.Background(), key, func() (fscache.Data, error) {
			return NewBytes([]byte("held")), nil
		})
		require.NoError(t, result.err)
		require.NotNil(t, result.lease)
		held = append(held, result)
	}
	return held
}

func TestS3FSSharedDecodeDiskFillMemoryEligibility(t *testing.T) {
	for _, kind := range []string{"reserved", "used", "pressure"} {
		t.Run(kind, func(t *testing.T) {
			fs, _ := newSharedDecodeDiskFillFS(t, CacheCallbacks{}, true)
			t.Cleanup(func() { requireDecodeDrained(t, fs.decodedReads) })
			m := fs.memCache
			const capacity = 128 << 10
			switch kind {
			case "reserved", "used":
				v := IOVector{FilePath: "occupied", Entries: []IOEntry{{Size: capacity,
					CachedData: m.AllocateCacheData(t.Context(), capacity)}}}
				t.Cleanup(v.ReleaseReadResultOnError)
				if kind == "used" {
					require.NoError(t, m.Update(t.Context(), &v, false))
					v.ReleaseReadResultOnError()
				}
			case "pressure":
				owner := t.Name()
				t.Cleanup(func() { ClearMemoryCachePressureTargetByOwner(owner) })
				SetMemoryCachePressureTargetPercentByOwner(owner, 50, time.Now().Add(time.Minute))
			}
			reserved := m.reservedBytes.Load()
			used := m.cache.Used()
			if kind == "reserved" {
				require.Equal(t, int64(capacity), reserved)
				require.Equal(t, int64(capacity), used, "a reservation counts in Used")
			} else {
				require.Zero(t, reserved)
				if kind == "used" {
					require.Equal(t, int64(capacity), used)
				}
			}
			require.Equal(t, kind == "used", sharedDecodeFillMayStart(m, 3))
			v := selectedDecodeVector(1)
			var fill readDecodeFill
			finish, err := fs.prepareSharedDecodeInternal(&v, &fill)
			require.NoError(t, err)
			t.Cleanup(finish)
			t.Cleanup(fill.finish)
			require.NoError(t, fill.join(t.Context(), &v))
			if kind == "used" {
				require.NotNil(t, fill.ticket)
				require.True(t, fill.ticket.leader)
			} else {
				require.Nil(t, fill.ticket)
			}
			afterReserved := m.reservedBytes.Load()
			require.Equal(t, reserved, afterReserved, "the hint must not reserve capacity")
			require.Equal(t, used, m.cache.Used(), "the hint must not evict data")
		})
	}
}

func TestS3FSSharedDecodeDiskFill(t *testing.T) {
	for _, tc := range []struct {
		name     string
		saturate bool
	}{
		{name: "admitted", saturate: false},
		{name: "decode quota saturated", saturate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decodeEntered, releaseDecode := make(chan struct{}), make(chan struct{})
			publishEntered, releasePublish := make(chan struct{}), make(chan struct{})
			var decodeStarted, publishStarted sync.Once
			callbacks := CacheCallbacks{PostSet: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
				publishStarted.Do(func() { close(publishEntered) })
				<-releasePublish
			}}}
			fs, counters := newSharedDecodeDiskFillFS(t, callbacks, true)
			var releaseDecodeOnce, releasePublishOnce sync.Once
			var held []decodedTestResult
			var first, second IOVector
			var workers sync.WaitGroup
			vectorsReleased := false
			releaseVectors := func() {
				if vectorsReleased {
					return
				}
				vectorsReleased = true
				first.ReleaseReadResultOnError()
				second.ReleaseReadResultOnError()
			}
			heldReleased := false
			releaseHeld := func() {
				if heldReleased {
					return
				}
				heldReleased = true
				for _, result := range held {
					releaseDecodedTestResult(result)
				}
				held = nil
			}
			t.Cleanup(func() {
				releaseDecodeOnce.Do(func() { close(releaseDecode) })
				releasePublishOnce.Do(func() { close(releasePublish) })
				workers.Wait()
				releaseVectors()
				releaseHeld()
			})
			if tc.saturate {
				held = holdSharedDecodeQuota(t, fs)
			}
			var calls atomic.Int32
			decode := func(ctx context.Context, _ io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
				calls.Add(1)
				decodeStarted.Do(func() { close(decodeEntered) })
				<-releaseDecode
				return allocator.CopyToCacheData(ctx, data), nil
			}
			first, second = selectedDecodeVector(1), selectedDecodeVector(1)
			first.Entries[1].ToCacheData.Decode = decode
			second.Entries[1].ToCacheData.Decode = decode
			beforeS3 := counters.FileService.S3.Get.Load()
			beforeDisk := counters.FileService.Cache.Disk.Read.Load()
			firstDone := make(chan error, 1)
			secondDone := make(chan error, 1)
			workers.Add(1)
			go func() {
				defer workers.Done()
				firstDone <- fs.Read(t.Context(), &first)
			}()
			select {
			case <-decodeEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("disk-fill leader did not reach conversion")
			}
			workers.Add(1)
			go func() {
				defer workers.Done()
				secondDone <- fs.Read(t.Context(), &second)
			}()
			waitForSharedDecodeFillParticipants(t, fs.decodedReads, 2)
			releaseDecodeOnce.Do(func() { close(releaseDecode) })
			select {
			case <-publishEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("disk-fill leader did not reach memory publication")
			}
			diskAtPublish := counters.FileService.Cache.Disk.Read.Load()
			require.Greater(t, diskAtPublish, beforeDisk)
			select {
			case err := <-secondDone:
				t.Fatalf("follower completed before memory publication: %v", err)
			default:
			}
			require.Equal(t, int32(1), calls.Load())
			releasePublishOnce.Do(func() { close(releasePublish) })
			require.NoError(t, <-firstDone)
			require.NoError(t, <-secondDone)
			workers.Wait()
			require.Equal(t, diskAtPublish, counters.FileService.Cache.Disk.Read.Load(), "follower must not reread disk")
			require.Equal(t, beforeS3, counters.FileService.S3.Get.Load())
			require.Equal(t, int32(1), calls.Load())
			require.Equal(t, []byte("def"), first.Entries[1].CachedData.Bytes())
			require.Same(t, first.Entries[1].CachedData, second.Entries[1].CachedData)
			require.Nil(t, second.Entries[1].decodeLease)
			if tc.saturate {
				require.Nil(t, first.Entries[1].decodeLease)
			} else {
				require.NotNil(t, first.Entries[1].decodeLease)
			}
			releaseVectors()
			releaseHeld()
			requireDecodeDrained(t, fs.decodedReads)
		})
	}
}

func TestS3FSSharedDecodeDuringPrefetch(t *testing.T) {
	fs, counters := newSharedDecodeDiskFillFS(t, CacheCallbacks{}, false)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	storage := &blockingReadObjectStorage{ObjectStorage: fs.server.raw,
		readStarted: make(chan struct{}), releaseRead: make(chan struct{})}
	fs.server.raw = storage
	release := sync.OnceFunc(func() { close(storage.releaseRead) })
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	defer release()
	prefetched := make(chan error, 1)
	workers.Go(func() { prefetched <- fs.PrefetchFile(ctx, "columns") })
	select {
	case <-storage.readStarted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	const readers = 8
	var calls atomic.Int32
	results := make(chan error, readers)
	for i := range readers {
		workers.Go(func() {
			column := i % 2
			v := selectedDecodeVector(column)
			v.Entries = v.Entries[column : column+1]
			defer v.ReleaseReadResultOnError()
			v.Entries[0].ToCacheData.Decode = func(ctx context.Context, r io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
				calls.Add(1)
				return CacheOriginalData.Decode(ctx, r, data, a)
			}
			err := fs.Read(ctx, &v)
			if err == nil && string(v.Entries[0].CachedData.Bytes()) != []string{"abc", "def"}[column] {
				err = errors.New("unexpected cached data")
			}
			results <- err
		})
	}
	d := fs.diskCache
	require.Eventually(t, func() bool {
		o, _ := d.fileDownload(d.objectKey("columns"), 0, 3)
		if o == nil {
			return false
		}
		o.mu.Lock()
		defer o.mu.Unlock()
		return len(o.waiters) == readers
	}, 5*time.Second, time.Millisecond)
	release()
	require.NoError(t, <-prefetched)
	for range readers {
		require.NoError(t, <-results)
	}
	workers.Wait()
	require.EqualValues(t, 1, storage.readCount.Load())
	require.EqualValues(t, 2, counters.FileService.Cache.Disk.Hit.Load(), "one disk read per range")
	require.EqualValues(t, 2, calls.Load())
	requireDecodeDrained(t, fs.decodedReads)
}

func TestS3FSSharedDecodeLateFollowerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		fs, counters := newSharedDecodeDiskFillFS(t, CacheCallbacks{}, false)
		var routed bool
		fs.remoteCache = NewRemoteCache(&remoteCacheTestQueryClient{}, func() client.KeyRouter[fscache.CacheKey] {
			return remoteCacheTestRouter(func(fscache.CacheKey) string {
				routed = true
				return "remote"
			})
		})

		// Keep the bytes readable through the download, but not the warm index.
		publishing, resume := make(chan struct{}), make(chan struct{})
		defer close(resume)
		fs.diskCache.hooks.beforeFilePublication = func() { close(publishing); <-resume }
		require.NoError(t, fs.PrefetchFile(ctx, "columns"))
		<-publishing
		before := counters.FileService.S3.Get.Load()
		v := selectedDecodeVector(0)
		v.Entries = v.Entries[:1]
		defer v.ReleaseReadResultOnError()
		source := beginCacheRead(&v, fs.memCache)
		defer source.release()
		leader, err := fs.decodedReads.acquireFill(decodedReadKey{
			path: v.FilePath, size: 3, decoded: 3, policy: v.Policy,
			codec: v.Entries[0].DecodeSharing, format: v.Entries[0].ToCacheData.Format, source: source,
		}, true)
		require.NoError(t, err)
		defer leader.finish()
		follower, cancel := context.WithTimeout(ctx, sharedDecodeFillWait/2)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- fs.Read(follower, &v) }()
		synctest.Wait()
		fs.decodedReads.mu.Lock()
		participants := leader.generation.participants
		fs.decodedReads.mu.Unlock()
		err = <-done
		require.EqualValues(t, 2, participants)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.EqualValues(t, 1, leader.generation.participants)
		require.False(t, routed)
		require.Equal(t, before, counters.FileService.S3.Get.Load())
	})
}

func TestS3FSSharedDecodeDiskFillFailureIsolation(t *testing.T) {
	for _, tc := range []struct {
		name           string
		leaderError    bool
		leaderCancel   bool
		followerCancel bool
	}{
		{name: "leader_error", leaderError: true},
		{name: "leader_cancel", leaderCancel: true},
		{name: "follower_cancel", followerCancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, counters := newSharedDecodeDiskFillFS(t, CacheCallbacks{}, true)
			leaderCtx, cancelLeader := context.WithCancel(t.Context())
			followerCtx, cancelFollower := context.WithCancel(t.Context())
			defer cancelLeader()
			defer cancelFollower()
			leaderEntered, releaseLeader := make(chan struct{}), make(chan struct{})
			var leaderStarted, releaseLeaderOnce sync.Once
			wantLeaderError := errors.New("leader conversion failed")
			var leaderCalls, followerCalls atomic.Int32
			leaderDecode := func(ctx context.Context, _ io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
				leaderCalls.Add(1)
				leaderStarted.Do(func() { close(leaderEntered) })
				if tc.leaderCancel {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-releaseLeader:
					}
				} else {
					<-releaseLeader
				}
				if tc.leaderError {
					return nil, wantLeaderError
				}
				return allocator.CopyToCacheData(ctx, data), nil
			}
			followerDecode := func(ctx context.Context, _ io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
				followerCalls.Add(1)
				return allocator.CopyToCacheData(ctx, data), nil
			}
			first, second := selectedDecodeVector(1), selectedDecodeVector(1)
			first.Entries[1].ToCacheData.Decode = leaderDecode
			second.Entries[1].ToCacheData.Decode = followerDecode
			beforeDisk := counters.FileService.Cache.Disk.Read.Load()
			beforeS3 := counters.FileService.S3.Get.Load()
			leaderDone, followerDone := make(chan error, 1), make(chan error, 1)
			var workers sync.WaitGroup
			vectorsReleased := false
			releaseVectors := func() {
				if vectorsReleased {
					return
				}
				vectorsReleased = true
				first.ReleaseReadResultOnError()
				second.ReleaseReadResultOnError()
			}
			workers.Add(1)
			t.Cleanup(func() {
				cancelLeader()
				cancelFollower()
				releaseLeaderOnce.Do(func() { close(releaseLeader) })
				workers.Wait()
				releaseVectors()
			})
			go func() {
				defer workers.Done()
				leaderDone <- fs.Read(leaderCtx, &first)
			}()
			select {
			case <-leaderEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("disk-fill leader did not reach conversion")
			}
			workers.Add(1)
			go func() {
				defer workers.Done()
				followerDone <- fs.Read(followerCtx, &second)
			}()
			waitForSharedDecodeFillParticipants(t, fs.decodedReads, 2)

			waitResult := func(name string, done <-chan error) error {
				select {
				case err := <-done:
					return err
				case <-time.After(5 * time.Second):
					t.Fatalf("%s read did not finish", name)
					return nil
				}
			}
			var leaderErr, followerErr error
			switch {
			case tc.followerCancel:
				cancelFollower()
				followerErr = waitResult("follower", followerDone)
				releaseLeaderOnce.Do(func() { close(releaseLeader) })
				leaderErr = waitResult("leader", leaderDone)
				require.ErrorIs(t, followerErr, context.Canceled)
				require.NoError(t, leaderErr)
			case tc.leaderCancel:
				cancelLeader()
				leaderErr = waitResult("leader", leaderDone)
				followerErr = waitResult("follower", followerDone)
				require.ErrorIs(t, leaderErr, context.Canceled)
				require.NoError(t, followerErr)
			case tc.leaderError:
				releaseLeaderOnce.Do(func() { close(releaseLeader) })
				leaderErr = waitResult("leader", leaderDone)
				followerErr = waitResult("follower", followerDone)
				// Disk conversion errors are misses. The leader's fallback may
				// recover through the follower's successful same-key decode.
				if leaderErr == nil {
					require.Equal(t, []byte("def"), first.Entries[1].CachedData.Bytes())
				} else {
					require.ErrorIs(t, leaderErr, wantLeaderError)
				}
				require.NoError(t, followerErr)
			}
			workers.Wait()
			diskReads := counters.FileService.Cache.Disk.Read.Load()
			s3Reads := counters.FileService.S3.Get.Load()
			require.Greater(t, diskReads, beforeDisk)
			if !tc.leaderError {
				require.Equal(t, beforeS3, s3Reads)
			}
			require.Greater(t, leaderCalls.Load(), int32(0))
			if tc.followerCancel {
				require.Zero(t, followerCalls.Load())
				require.Equal(t, beforeDisk+3, diskReads)
				require.Equal(t, []byte("def"), first.Entries[1].CachedData.Bytes())
			} else {
				require.Equal(t, int32(1), followerCalls.Load())
				require.GreaterOrEqual(t, diskReads, beforeDisk+2)
				require.Equal(t, []byte("def"), second.Entries[1].CachedData.Bytes())
			}
			releaseLeaderOnce.Do(func() { close(releaseLeader) })
			releaseVectors()
			requireDecodeDrained(t, fs.decodedReads)
		})
	}
}

func TestS3FSSharedDecodeDiskFillClose(t *testing.T) {
	decodeEntered, releaseDecode := make(chan struct{}), make(chan struct{})
	var decodeStarted, releaseDecodeOnce sync.Once
	fs, counters := newSharedDecodeDiskFillFS(t, CacheCallbacks{}, true)
	decode := func(ctx context.Context, _ io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
		decodeStarted.Do(func() { close(decodeEntered) })
		<-releaseDecode
		return allocator.CopyToCacheData(ctx, data), nil
	}
	var first, second IOVector
	var workers sync.WaitGroup
	vectorsReleased := false
	releaseVectors := func() {
		if vectorsReleased {
			return
		}
		vectorsReleased = true
		first.ReleaseReadResultOnError()
		second.ReleaseReadResultOnError()
	}
	closeDone := make(chan struct{})
	closeStarted := false
	t.Cleanup(func() {
		releaseDecodeOnce.Do(func() { close(releaseDecode) })
		workers.Wait()
		if closeStarted {
			<-closeDone
		}
		releaseVectors()
	})
	first, second = selectedDecodeVector(1), selectedDecodeVector(1)
	first.Entries[1].ToCacheData.Decode = decode
	second.Entries[1].ToCacheData.Decode = decode
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		firstDone <- fs.Read(t.Context(), &first)
	}()
	select {
	case <-decodeEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("disk-fill leader did not reach conversion")
	}
	workers.Add(1)
	go func() {
		defer workers.Done()
		secondDone <- fs.Read(t.Context(), &second)
	}()
	waitForSharedDecodeFillParticipants(t, fs.decodedReads, 2)
	beforeDisk := counters.FileService.Cache.Disk.Read.Load()
	beforeS3 := counters.FileService.S3.Get.Load()
	closeStarted = true
	go func() { fs.Close(t.Context()); close(closeDone) }()
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("close waited for active disk-fill read")
	}
	require.False(t, fs.memCache.closed.Load())
	select {
	case err := <-secondDone:
		require.ErrorContains(t, err, "closed")
	case <-time.After(5 * time.Second):
		t.Fatal("closed fill follower did not return")
	}
	require.Equal(t, beforeDisk, counters.FileService.Cache.Disk.Read.Load())
	require.Equal(t, beforeS3, counters.FileService.S3.Get.Load())
	releaseDecodeOnce.Do(func() { close(releaseDecode) })
	require.ErrorContains(t, <-firstDone, "closed")
	workers.Wait()
	require.True(t, fs.memCache.closed.Load())
	releaseVectors()
	requireDecodeDrained(t, fs.decodedReads)
}

func TestS3FSSharedDecodeDiskFillSkipsColdPaths(t *testing.T) {
	for _, tc := range []struct {
		name     string
		disk     bool
		prefetch bool
		skipDisk bool
		partial  bool
	}{
		{name: "no disk cache", disk: false},
		{name: "disk miss", disk: true},
		{name: "selected range cached but siblings cold", disk: true, partial: true},
		{name: "skip disk reads", disk: true, prefetch: true, skipDisk: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fs *S3FS
			if tc.disk {
				fs, _ = newSharedDecodeDiskFillFS(t, CacheCallbacks{}, tc.prefetch)
			} else {
				fs = newSelectedDecodeFS(t, false)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			var started, releaseOnce sync.Once
			v := selectedDecodeVector(1)
			if tc.partial {
				require.NoError(t, fs.diskCache.Update(t.Context(), &IOVector{
					FilePath: v.FilePath,
					Entries:  []IOEntry{{Offset: 3, Size: 3, Data: []byte("def")}},
				}, false))
			}
			if tc.skipDisk {
				v.Policy |= SkipDiskCacheReads
			}
			v.Entries[1].ToCacheData.Decode = func(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
				started.Do(func() { close(entered) })
				<-release
				return CacheOriginalData.Decode(ctx, r, data, allocator)
			}
			var workers sync.WaitGroup
			released := false
			t.Cleanup(func() {
				releaseOnce.Do(func() { close(release) })
				workers.Wait()
				if !released {
					v.ReleaseReadResultOnError()
					released = true
				}
			})
			done := make(chan error, 1)
			workers.Add(1)
			go func() {
				defer workers.Done()
				done <- fs.Read(t.Context(), &v)
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("cold read did not reach conversion")
			}
			fs.decodedReads.mu.Lock()
			fillMapLen, fillCount := len(fs.decodedReads.fills), fs.decodedReads.fillCount
			fs.decodedReads.mu.Unlock()
			require.Zero(t, fillMapLen)
			require.Zero(t, fillCount)
			releaseOnce.Do(func() { close(release) })
			require.NoError(t, <-done)
			workers.Wait()
			if !released {
				v.ReleaseReadResultOnError()
				released = true
			}
			requireDecodeDrained(t, fs.decodedReads)
		})
	}
}

func selectedDecodeVector(selected int) IOVector {
	v := IOVector{FilePath: "columns", Policy: SkipFullFilePreloads, Entries: make([]IOEntry, 3)}
	for i := range v.Entries {
		v.Entries[i] = IOEntry{Offset: int64(3 * i), Size: 3, CachedDataSize: 3, ToCacheData: CacheOriginalData}
		if i == selected {
			v.Entries[i].DecodeSharing = DecodeSharing{Codec: "test-copy"}
		}
	}
	return v
}

func TestS3FSSelectedDecodeMemoryHits(t *testing.T) {
	fs := newSelectedDecodeFS(t, false)
	for _, hot := range [][]int{{0}, {1}, {0, 1, 2}} {
		fs.FlushCache(t.Context())
		prime := selectedDecodeVector(-1)
		entries := make([]IOEntry, 0, len(hot))
		for _, i := range hot {
			entries = append(entries, prime.Entries[i])
		}
		prime.Entries = entries
		t.Cleanup(prime.ReleaseReadResultOnError)
		require.NoError(t, fs.Read(t.Context(), &prime))
		v := selectedDecodeVector(1)
		t.Cleanup(v.ReleaseReadResultOnError)
		require.NoError(t, fs.Read(t.Context(), &v))
		for j, i := range hot {
			require.Same(t, prime.Entries[j].CachedData, v.Entries[i].CachedData)
			require.Nil(t, v.Entries[i].decodeLease, "memory hits never join a generation")
		}
		if len(hot) == 1 && hot[0] == 0 {
			require.NotNil(t, v.Entries[1].decodeLease, "a sibling hit must not disable the selected miss")
		}
		prime.ReleaseReadResultOnError()
		v.ReleaseReadResultOnError()
		requireDecodeDrained(t, fs.decodedReads)
	}
}

type failingDecodeCache struct {
	memoryCacheBacking
	calls int
}

func (f *failingDecodeCache) Set(context.Context, fscache.CacheKey, fscache.Data, ...fscache.ReadVersion) (bool, error) {
	f.calls++
	return false, errors.New("injected cache update failure")
}

func TestS3FSSelectedDecodeFailureIsolation(t *testing.T) {
	fs := newSelectedDecodeFS(t, false)
	pinned := fs.AllocateCacheData(t.Context(), 128<<10)
	defer pinned.Release()
	first := selectedDecodeVector(1)
	defer first.ReleaseReadResultOnError()
	require.NoError(t, fs.Read(t.Context(), &first))
	owner := first.Entries[1].CachedData
	for _, failed := range []int{0, 2} {
		v := selectedDecodeVector(1)
		t.Cleanup(v.ReleaseReadResultOnError)
		v.Entries[failed].ToCacheData.Decode = func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
			return nil, errors.New("injected sibling failure")
		}
		require.ErrorContains(t, fs.Read(t.Context(), &v), "sibling failure")
		if failed == 0 {
			require.Nil(t, v.Entries[1].decodeLease)
		} else {
			require.Same(t, owner, v.Entries[1].CachedData)
			require.NotNil(t, v.Entries[1].decodeLease)
		}
		v.ReleaseReadResultOnError()
		require.Zero(t, fs.decodedReads.reads)
		require.Equal(t, []byte("def"), owner.Bytes())
	}
	first.ReleaseReadResultOnError()
	requireDecodeDrained(t, fs.decodedReads)

	// Fail an admission-enabled deferred update after the target has decoded.
	// S3FS currently keeps memory-cache update errors local; they must not
	// invalidate the caller's data or detach its generation ticket.
	fs = newSelectedDecodeFS(t, false)
	failedCache := &failingDecodeCache{memoryCacheBacking: fs.memCache.cache}
	fs.memCache.cache = failedCache
	v := selectedDecodeVector(1)
	defer v.ReleaseReadResultOnError()
	require.NoError(t, fs.Read(t.Context(), &v))
	require.Equal(t, 1, failedCache.calls)
	require.NotNil(t, v.Entries[1].decodeLease)
	v.ReleaseReadResultOnError()
	require.Zero(t, fs.decodedReads.reads)
	requireDecodeDrained(t, fs.decodedReads)
}

func TestS3FSSelectedDecodeCloseDuringSibling(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fs := newSelectedDecodeFS(t, false)
	entered, unblock := make(chan struct{}), make(chan struct{})
	unblockSibling := sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(unblockSibling)
	v := selectedDecodeVector(1)
	v.Entries[2].ToCacheData.Decode = func(ctx context.Context, r io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
		close(entered)
		select {
		case <-unblock:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return CacheOriginalData.Decode(ctx, r, data, a)
	}
	var readErr error
	done := make(chan struct{})
	go func() { readErr = fs.Read(ctx, &v); close(done) }()
	t.Cleanup(func() {
		unblockSibling()
		<-done
		v.ReleaseReadResultOnError()
	})
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("sibling conversion did not start")
	}
	// Close must neither wait for the sibling nor retire the read's allocator.
	closed := make(chan struct{})
	go func() { fs.Close(ctx); close(closed) }()
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("close waited for sibling conversion")
	}
	require.False(t, fs.memCache.closed.Load())
	unblockSibling()
	<-done
	require.NoError(t, readErr)
	require.True(t, fs.memCache.closed.Load())
	require.Equal(t, []byte("def"), v.Entries[1].CachedData.Bytes())
	require.NotNil(t, v.Entries[1].decodeLease)
	v.ReleaseReadResultOnError()
	requireDecodeDrained(t, fs.decodedReads)
}

func TestS3FSSharedDecodeDiskHits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var counters perfcounter.CounterSet
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "shared-decode", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](128 << 10), DiskPath: ptrTo(t.TempDir()), DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}, []*perfcounter.CounterSet{&counters}, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	raw := bytes.Repeat([]byte("abcd"), 16<<10)
	compressed := make([]byte, lz4.CompressBlockBound(len(raw)))
	n, err := lz4.CompressBlock(raw, compressed, nil)
	require.NoError(t, err)
	require.Positive(t, n)
	compressed = compressed[:n]
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "column", Entries: []IOEntry{{Size: int64(n), Data: compressed}}, Policy: SkipAllCache}))
	require.NoError(t, fs.PrefetchFile(ctx, "column"))
	fs.FlushCache(ctx)
	pinned := fs.memCache.AllocateCacheData(ctx, 128<<10)
	t.Cleanup(func() {
		if pinned != nil {
			pinned.Release()
		}
	})
	var calls atomic.Int32
	decode := func(ctx context.Context, _ io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
		calls.Add(1)
		out := allocator.AllocateCacheData(ctx, len(raw))
		_, err := lz4.UncompressBlock(data, out.Bytes())
		if err != nil {
			out.Release()
			return nil, err
		}
		return out, nil
	}
	makeVector := func() IOVector {
		return IOVector{FilePath: "column", Entries: []IOEntry{{Size: int64(n), CachedDataSize: int64(len(raw)), ToCacheData: CacheDataConstructor{Format: "test/decoded", Decode: decode}, DecodeSharing: DecodeSharing{Codec: "test-lz4-v1"}}}}
	}
	before := counters.FileService.S3.Get.Load()
	beforeDisk := counters.FileService.Cache.Disk.Read.Load()
	vectors := make([]IOVector, 8)
	t.Cleanup(func() {
		for i := range vectors {
			vectors[i].ReleaseReadResultOnError()
		}
	})
	done := make(chan error, 8)
	for i := range vectors {
		vectors[i] = makeVector()
		go func(i int) { done <- fs.Read(ctx, &vectors[i]) }(i)
	}
	for range vectors {
		require.NoError(t, <-done)
	}
	require.Equal(t, int32(1), calls.Load())
	require.Equal(t, before, counters.FileService.S3.Get.Load())
	require.Equal(t, beforeDisk+8, counters.FileService.Cache.Disk.Read.Load())
	owner := vectors[0].Entries[0].CachedData
	for i := range vectors {
		require.Same(t, owner, vectors[i].Entries[0].CachedData)
		require.Equal(t, raw, owner.Bytes())
		vectors[i].ReleaseReadResultOnError()
	}
	require.Zero(t, owner.(*Bytes).refs.Load())
	requireDecodeDrained(t, fs.decodedReads)
	pinned.Release()
	pinned = nil
	// The cache can now admit the result. A later memory hit must not decode or
	// acquire a sharing lease, and uses the same original converter contract.
	v := makeVector()
	require.NoError(t, fs.Read(ctx, &v))
	v.Release()
	beforeCalls := calls.Load()
	v = makeVector()
	require.NoError(t, fs.Read(ctx, &v))
	require.Equal(t, beforeCalls, calls.Load())
	require.Nil(t, v.Entries[0].decodeLease)
	v.Release()
	requireDecodeDrained(t, fs.decodedReads)
}

type finalReleaseBarrier struct {
	fscache.Data
	base    *Bytes
	entered chan struct{}
	unblock chan struct{}
}

func (d *finalReleaseBarrier) Release() {
	if d.base.refs.Load() == 1 {
		close(d.entered)
		<-d.unblock
	}
	d.Data.Release()
}

func TestSharedDecodeQuotaWaitsForFinalRelease(t *testing.T) {
	r := newDecodedReadRegistry(16)
	base := NewBytes([]byte("data"))
	data := &finalReleaseBarrier{Data: base, base: base, entered: make(chan struct{}), unblock: make(chan struct{})}
	unblockRelease := sync.OnceFunc(func() { close(data.unblock) })
	t.Cleanup(unblockRelease)
	v := testDecode(r, context.Background(), decodedReadKey{path: "a"}, func() (fscache.Data, error) { return data, nil })
	require.NoError(t, v.err)
	v.data.Release()
	done := make(chan struct{})
	go func() { v.lease.release(); close(done) }()
	<-data.entered
	lease, _, err := r.acquire(decodedReadKey{path: "b"}, 16)
	require.NoError(t, err)
	require.Nil(t, lease, "quota must cover deferred physical release")
	unblockRelease()
	<-done
	requireDecodeDrained(t, r)
}

func TestS3FSSharedDecodeCloseDefersCacheRetirement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "decode-close", Endpoint: "disk", Bucket: t.TempDir()}, CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](128 << 10)}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "column", Entries: []IOEntry{{Size: 3, Data: []byte("abc")}}, Policy: SkipAllCache}))
	entered, unblock := make(chan struct{}), make(chan struct{})
	unblockLeader := sync.OnceFunc(func() { close(unblock) })
	t.Cleanup(unblockLeader)
	var original fscache.Data
	vec := IOVector{FilePath: "column", Entries: []IOEntry{{Size: 3, CachedDataSize: 3, DecodeSharing: DecodeSharing{Codec: "test-copy"}, ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, _ io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
		original = a.CopyToCacheData(ctx, data)
		close(entered)
		<-unblock
		return original, nil
	}}}}}
	done := make(chan error, 1)
	go func() { done <- fs.Read(ctx, &vec) }()
	<-entered
	closeDone := make(chan struct{})
	go func() { fs.Close(ctx); close(closeDone) }()
	select {
	case <-closeDone:
	case <-ctx.Done():
		t.Fatal("close waited for conversion")
	}
	require.False(t, fs.memCache.closed.Load(), "active read must keep its allocator/cache-update lifetime")
	unblockLeader()
	require.ErrorContains(t, <-done, "closed")
	vec.ReleaseReadResultOnError()
	require.True(t, fs.memCache.closed.Load())
	requireDecodeDrained(t, fs.decodedReads)
	require.Zero(t, original.(*Bytes).refs.Load())
}

func TestS3FSSharedDecodeCloseDuringCacheUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, unblock := make(chan struct{}), make(chan struct{})
	unblockUpdate := sync.OnceFunc(func() { close(unblock) })
	var once sync.Once
	fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "decode-update-close", Endpoint: "disk", Bucket: t.TempDir()},
		CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](128 << 10), CacheCallbacks: CacheCallbacks{
			PostSet: []CacheCallbackFunc{func(fscache.CacheKey, fscache.Data) {
				once.Do(func() { close(entered); <-unblock })
			}},
		}}, nil, false, false)
	require.NoError(t, err)
	t.Cleanup(func() { fs.Close(context.Background()) })
	t.Cleanup(unblockUpdate)
	require.NoError(t, fs.Write(ctx, IOVector{FilePath: "column", Entries: []IOEntry{{Size: 3, Data: []byte("abc")}}, Policy: SkipAllCache}))
	vec := IOVector{FilePath: "column", Entries: []IOEntry{{Size: 3, CachedDataSize: 3,
		DecodeSharing: DecodeSharing{Codec: "test-copy"}, ToCacheData: CacheOriginalData}}}
	done := make(chan error, 1)
	go func() { done <- fs.Read(ctx, &vec) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("cache update did not start")
	}
	closeDone := make(chan struct{})
	go func() { fs.Close(ctx); close(closeDone) }()
	select {
	case <-closeDone:
	case <-ctx.Done():
		t.Fatal("close waited for cache update")
	}
	require.False(t, fs.memCache.closed.Load(), "close must not wait behind or retire an active cache update")
	unblockUpdate()
	require.NoError(t, <-done)
	require.True(t, fs.memCache.closed.Load())
	require.Equal(t, []byte("abc"), vec.Entries[0].CachedData.Bytes(), "consumer owns its data after cache retirement")
	vec.Release()
	requireDecodeDrained(t, fs.decodedReads)
}

func TestSharedDecodeInFlightOnly(t *testing.T) {
	type ToCacheDataFunc = func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fs := newSelectedDecodeFS(t, false)
	// A transient read can exceed the cache budget, but the registry
	// must still charge the full allocation until all joiners return.
	fs.decodedReads = newDecodedReadRegistry(1)
	entered, resume := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	var calls atomic.Int32
	prepare := func(mode cacheAllocationMode, format string) ToCacheDataFunc {
		v := selectedDecodeVector(1)
		v.beginSourceRead(fs.memCache)
		t.Cleanup(v.releaseSourceRead)
		e := &v.Entries[1]
		e.DecodeSharing.InFlightOnly = true
		e.cacheAllocationMode = mode
		e.ToCacheData.Format = format
		e.ToCacheData.Decode = func(ctx context.Context, _ io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
			if calls.Add(1) == 1 {
				close(entered)
				<-resume
			}
			return a.CopyToCacheData(ctx, data), nil
		}
		finish, err := fs.prepareSharedDecode(&v)
		require.NoError(t, err)
		require.NotNil(t, finish)
		t.Cleanup(finish)
		return e.ToCacheData.Decode
	}
	leader, follower, late := prepare(cacheAllocationTransient, rawCacheFormat), prepare(cacheAllocationTransient, rawCacheFormat), prepare(cacheAllocationTransient, rawCacheFormat)
	run := func(c context.Context, f ToCacheDataFunc, a CacheDataAllocator) decodedTestResult {
		d, err := f(c, nil, []byte("abc"), a)
		return decodedTestResult{data: d, err: err}
	}
	alloc := &fs.memCache.transientDecoder
	out := make(chan decodedTestResult, 2)
	go func() { out <- run(ctx, leader, alloc) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("missing leader")
	}
	// Cacheable and transient misses must not inherit one another's
	// admission policy, even for the same object and extent.
	independent := func(mode cacheAllocationMode, format string, allocator CacheDataAllocator, reason string) {
		other := &waitStartedContext{Context: ctx, started: make(chan struct{})}
		result := run(other, prepare(mode, format), allocator)
		require.NoError(t, result.err)
		t.Cleanup(result.data.Release)
		select {
		case <-other.started:
			t.Fatal(reason)
		default:
		}
	}
	independent(cacheAllocationNormal, rawCacheFormat, fs.memCache, "normal conversion joined transient allocation")
	independent(cacheAllocationTransient, "test/other-format", alloc, "different representation joined in-flight conversion")
	wait := &waitStartedContext{Context: ctx, started: make(chan struct{})}
	go func() { out <- run(wait, follower, alloc) }()
	select {
	case <-wait.started:
	case <-ctx.Done():
		t.Fatal("missing follower")
	}
	// A mutation detaches the old source generation even if its conversion
	// still has a leader and follower.
	require.NoError(t, fs.memCache.DeletePaths(ctx, []string{"columns"}))
	independent(cacheAllocationTransient, rawCacheFormat, alloc, "new source generation joined old conversion")
	unblock()
	a, b := <-out, <-out
	require.NoError(t, a.err)
	require.NoError(t, b.err)
	require.Same(t, a.data, b.data)
	require.EqualValues(t, 4, calls.Load())
	requireDecodeDrained(t, fs.decodedReads)
	a.data.Release()
	defer b.data.Release()
	require.Equal(t, []byte("abc"), b.data.Bytes())
	c := run(ctx, late, alloc)
	require.NoError(t, c.err)
	defer c.data.Release()
	require.NotSame(t, b.data, c.data)
	require.EqualValues(t, 5, calls.Load())
	requireDecodeDrained(t, fs.decodedReads)
}

func TestSharedDecodeInFlightDetachedBudget(t *testing.T) {
	r := newDecodedReadRegistry(1)
	key := decodedReadKey{path: "a", codec: DecodeSharing{Codec: "test", InFlightOnly: true}}
	acquire := func(size int64) *decodedReadLease {
		lease, leader, err := r.acquire(key, size)
		require.NoError(t, err)
		require.Equal(t, lease != nil, leader)
		return lease
	}
	require.Nil(t, acquire(sharedDecodeMaxBytes+1))
	old := acquire(sharedDecodeMaxBytes - 1)
	require.NotNil(t, old)
	d := NewBytes([]byte("x"))
	defer d.Release()
	require.True(t, r.finish(old.entry, d, nil))
	// Detached, still charged, and no longer joinable.
	require.Nil(t, acquire(2))
	next := acquire(1)
	require.NotNil(t, next)
	old.release()
	require.Same(t, next.entry, r.entries[key])
	require.EqualValues(t, 1, r.bytes)
	r.finish(next.entry, nil, nil)
	next.release()
	requireDecodeDrained(t, r)
}
