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

package datalink

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func readTestProcess(ctx context.Context, fs fileservice.FileService) *process.Process {
	return &process.Process{
		Ctx: ctx,
		Base: &process.BaseProcess{
			FileService: fs,
			SessionInfo: process.SessionInfo{Account: "sys", Role: "moadmin"},
		},
	}
}

func TestStalledLocalReadsLeaveOtherFilesAvailable(t *testing.T) {
	file := filepath.Join(t.TempDir(), "healthy.txt")
	require.NoError(t, os.WriteFile(file, []byte("healthy"), 0600))
	document, err := filepath.Abs("docx/testfiles/test.docx")
	require.NoError(t, err)

	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		caller, cancel := context.WithCancel(ctx)
		defer cancel()
		proc := readTestProcess(caller, nil)
		p := perProviderReads
		blocked := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(blocked) })
		defer unblock()
		started := make(chan struct{}, 2*p)
		results := make(chan error, 2*p)
		source := filepath.Join(filepath.Dir(file), "stalled.docx")
		launch := func(withDocumentInput bool) {
			go func() {
				var input func()
				if withDocumentInput {
					var err error
					input, err = documentInputs.acquire(caller, fileservice.SQLReadLocal, source)
					if err != nil {
						results <- err
						return
					}
				}
				_, err := readClassifiedDatalink(proc, fileservice.SQLReadLocal, source, func(worker context.Context, _ fileservice.FileService) ([]byte, error) {
					started <- struct{}{}
					<-blocked
					return nil, worker.Err()
				}, input)
				results <- err
			}()
		}
		for range p {
			launch(true)
		}
		synctest.Wait()
		require.Len(t, started, p)
		for range p {
			launch(false)
		}
		synctest.Wait()
		require.Len(t, started, p)

		cancel()
		for range 2 * p {
			require.ErrorIs(t, <-results, context.Canceled)
		}
		release, err := localReads.acquire(ctx, source, false)
		require.NoError(t, err)
		if release != nil {
			release()
			t.Fatal("stalled readers released admission before I/O finished")
		}

		healthy := readTestProcess(ctx, nil)
		data, err := (Datalink{MoPath: file, Size: -1}).GetBytes(healthy)
		require.NoError(t, err)
		require.Equal(t, "healthy", string(data))
		healthy.Ctx = process.WithStatementTimeout(ctx, process.StatementTimeoutExecution)
		link, err := NewDatalink("file://"+document, healthy)
		require.NoError(t, err)
		text, err := link.GetPlainText(healthy)
		require.NoError(t, err)
		require.Contains(t, string(text), "This is a word file")

		unblock()
		synctest.Wait()
		require.True(t, localReads.slots.TryAcquire(int64(2*p)))
		localReads.slots.Release(int64(2 * p))
		release, _ = documentInputs.local.acquireOrWait(source)
		require.NotNil(t, release)
		release()
	})
}

func TestStalledServicesDoNotBlockLocalDatalink(t *testing.T) {
	n := 2 * perProviderReads
	started := make(chan struct{}, n)
	blocked := make(chan struct{})
	release := sync.OnceFunc(func() { close(blocked) })
	defer release()
	open := func(_ context.Context, v *fileservice.IOVector) error {
		started <- struct{}{}
		<-blocked
		*v.Entries[0].ReadCloserForRead = io.NopCloser(strings.NewReader("remote"))
		return nil
	}
	services, err := fileservice.NewFileServices("first", &blockedReadService{name: "first", open: open}, &blockedReadService{name: "second", open: open})
	require.NoError(t, err)
	ready, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	request, cancel := context.WithCancel(ready)
	defer cancel()
	proc := readTestProcess(request, services)
	results := make(chan error, n)
	paths := [...]string{"first:object", "second:object"}
	for i := range n {
		link := Datalink{MoPath: paths[i%len(paths)], Size: -1}
		go func() {
			_, err := link.GetBytes(proc)
			results <- err
		}()
	}
	for range n {
		select {
		case <-started:
		case <-ready.Done():
			t.Fatal("remote reader did not start")
		}
	}
	cancel()
	for range n {
		select {
		case err := <-results:
			require.ErrorIs(t, err, context.Canceled)
		case <-ready.Done():
			t.Fatal("request still waiting on the backend")
		}
	}

	path := filepath.Join(t.TempDir(), "data")
	require.NoError(t, os.WriteFile(path, []byte("local"), 0600))
	proc = readTestProcess(ready, services)
	data, err := (Datalink{MoPath: path, Size: -1}).GetBytes(proc)
	require.NoError(t, err)
	require.Equal(t, "local", string(data))
	if blockingReads.slots.TryAcquire(1) {
		blockingReads.slots.Release(1)
		t.Fatal("abandoned reads released their permits")
	}

	release()
	require.NoError(t, blockingReads.slots.Acquire(ready, int64(n)))
	blockingReads.slots.Release(int64(n))
}

func TestStalledProviderLeavesCapacityForAnotherProvider(t *testing.T) {
	n := 2 * perProviderReads
	started := make(chan struct{}, n)
	blocked := make(chan struct{})
	release := sync.OnceFunc(func() { close(blocked) })
	defer release()
	stalled := &blockedReadService{name: "stalled", open: func(_ context.Context, v *fileservice.IOVector) error {
		started <- struct{}{}
		<-blocked
		*v.Entries[0].ReadCloserForRead = io.NopCloser(strings.NewReader("late"))
		return nil
	}}
	healthy := &blockedReadService{name: "healthy", open: func(_ context.Context, v *fileservice.IOVector) error {
		*v.Entries[0].ReadCloserForRead = io.NopCloser(strings.NewReader("healthy"))
		return nil
	}}
	fs, err := fileservice.NewFileServices("stalled", stalled, healthy)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	proc := readTestProcess(ctx, fs)
	results := make(chan error, n)
	for i := range n {
		go func() {
			_, err := (Datalink{MoPath: fmt.Sprintf("stalled:object%d", i), Size: -1}).GetBytes(proc)
			results <- err
		}()
	}
	for range n {
		require.ErrorIs(t, <-results, context.DeadlineExceeded)
	}
	other, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	data, err := (Datalink{MoPath: "healthy:object", Size: -1}).GetBytes(readTestProcess(other, fs))
	require.NoError(t, err)
	require.Equal(t, "healthy", string(data))
	require.Len(t, started, n/2)
	release()
	require.NoError(t, blockingReads.slots.Acquire(other, int64(n)))
	blockingReads.slots.Release(int64(n))
}

func TestResponsiveDatalinkReadsOverlapAndKeepAccounting(t *testing.T) {
	var replaced atomic.Bool
	n := 2*perProviderReads + 1
	started := make(chan struct{}, n)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-release:
			value := "data"
			if replaced.Load() {
				value = "next"
			}
			http.ServeContent(w, r, "object", time.Time{}, strings.NewReader(value))
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	cachePath := t.TempDir()
	cacheSize := toml.ByteSize(8 << 20)
	fs, err := fileservice.NewS3FS(t.Context(), fileservice.ObjectStorageArguments{
		Name: "s3", Endpoint: srv.URL, Bucket: "bucket", Region: "us-east-1",
		KeyID: "test", KeySecret: "test", NoBucketValidation: true, Concurrency: int64(n), MaxConnsPerHost: n,
	}, fileservice.CacheConfig{DiskPath: &cachePath, DiskCapacity: &cacheSize}, nil, false, true)
	require.NoError(t, err)
	defer fs.Close(t.Context())

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	stats := statistic.NewStatsInfo()
	counters := new(perfcounter.CounterSet)
	proc := readTestProcess(statistic.ContextWithStatsInfo(perfcounter.WithCounterSet(ctx, counters), stats), fs)
	type outcome struct {
		value []byte
		err   error
	}
	results := make(chan outcome, n)
	for i := range n {
		link := Datalink{MoPath: "s3:object", Size: 4}
		if i == n-1 {
			link.Size = -1
		}
		go func() {
			value, err := link.GetBytes(proc)
			results <- outcome{value, err}
		}()
	}
	// Do not release any request until the backend has received all reads.
	for range n {
		select {
		case <-started:
		case out := <-results:
			t.Fatalf("read returned before the barrier: %v", out.err)
		case <-ctx.Done():
			t.Fatal("responsive read stalled before reaching the backend")
		}
	}
	// Every GET is still pending.
	localCtx, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	path := filepath.Join(t.TempDir(), "data")
	require.NoError(t, os.WriteFile(path, []byte("local"), 0600))
	local, err := (Datalink{MoPath: path, Size: -1}).GetBytes(readTestProcess(localCtx, fs))
	require.NoError(t, err)
	require.Equal(t, "local", string(local))
	unblock()
	for range n {
		select {
		case out := <-results:
			require.NoError(t, out.err)
			require.Equal(t, "data", string(out.value))
		case <-ctx.Done():
			t.Fatal("read did not return")
		}
	}
	require.EqualValues(t, n, counters.FileService.S3.Get.Load())
	require.Positive(t, stats.IOAccessTimeConsumption)
	fs.SetAsyncUpdate(false)
	require.NoError(t, fs.PrefetchFile(ctx, "s3:object"))
	// Prove an ordinary reader hits the prefetched file, then replace it
	// behind the same name. A bounded DATALINK must fetch the new bytes.
	vec := fileservice.IOVector{FilePath: "s3:object", Entries: []fileservice.IOEntry{{Offset: 1, Size: 2}}}
	defer vec.Release()
	require.NoError(t, fs.Read(proc.Ctx, &vec))
	require.True(t, vec.Entries[0].WasFromCache())
	require.Equal(t, "at", string(vec.Entries[0].Data))
	reads := counters.FileService.S3.Get.Load()
	hits := counters.FileService.Cache.Disk.Hit.Load()
	require.Positive(t, hits)
	replaced.Store(true)
	link := Datalink{MoPath: "s3:object", Offset: 1, Size: 2}
	data, err := link.GetBytes(proc)
	require.NoError(t, err)
	require.Equal(t, "ex", string(data))
	require.EqualValues(t, reads+1, counters.FileService.S3.Get.Load())
	require.Equal(t, hits, counters.FileService.Cache.Disk.Hit.Load())
}

func TestDetachedReadMergesAccountingBeforeCallerReturns(t *testing.T) {
	for _, abandoned := range []bool{false, true} {
		t.Run(fmt.Sprintf("abandoned=%t", abandoned), func(t *testing.T) {
			counters := new(perfcounter.CounterSet)
			stats := statistic.NewStatsInfo()
			ctx, cancel := context.WithTimeout(
				statistic.ContextWithStatsInfo(perfcounter.WithCounterSet(t.Context(), counters), stats),
				5*time.Second)
			defer cancel()
			started, blocked := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(blocked) })
			defer release()
			fs := &blockedReadService{open: func(worker context.Context, v *fileservice.IOVector) error {
				perfcounter.Update(worker, func(c *perfcounter.CounterSet) { c.FileService.S3.Get.Add(1) })
				statistic.StatsInfoFromContext(worker).AddIOAccessTimeConsumption(time.Millisecond)
				close(started)
				if abandoned {
					<-blocked
					perfcounter.Update(worker, func(c *perfcounter.CounterSet) { c.FileService.S3.Get.Add(1) })
					statistic.StatsInfoFromContext(worker).AddIOAccessTimeConsumption(time.Millisecond)
				}
				*v.Entries[0].ReadCloserForRead = io.NopCloser(strings.NewReader("object"))
				return nil
			}}
			proc := readTestProcess(ctx, fs)
			results := make(chan error, 1)
			go func() {
				_, err := (Datalink{MoPath: "shared:object", Size: -1}).GetBytes(proc)
				results <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("read did not start")
			}
			if abandoned {
				cancel()
			}
			select {
			case err := <-results:
				if abandoned {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.NoError(t, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("read did not return")
			}
			require.EqualValues(t, 1, counters.FileService.S3.Get.Load())
			require.GreaterOrEqual(t, stats.IOAccessTimeConsumption, int64(time.Millisecond))
			if abandoned {
				counters.Reset()
				stats.Reset()
				release()
				drain, stop := context.WithTimeout(t.Context(), 5*time.Second)
				defer stop()
				n := int64(2 * perProviderReads)
				require.NoError(t, blockingReads.slots.Acquire(drain, n))
				blockingReads.slots.Release(n)
				require.Zero(t, counters.FileService.S3.Get.Load())
				require.Zero(t, stats.IOAccessTimeConsumption)
			}
		})
	}
}
