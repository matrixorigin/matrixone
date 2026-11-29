// Copyright 2023 Matrix Origin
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

package fileservice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

type waitStartedContext struct {
	context.Context
	once    sync.Once
	started chan struct{}
}

func (c *waitStartedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.started) })
	return c.Context.Done()
}

func TestIOMerger(t *testing.T) {
	merger := NewIOMerger()
	n := 1024
	key := IOMergeKey{
		Path: "foo",
	}

	wg := new(sync.WaitGroup)
	wg.Add(n)
	var c int
	var cs []int
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			for {
				done, wait := merger.Merge(key, time.Second)
				if done != nil {
					cs = append(cs, c)
					c++
					done()
					return
				} else {
					wait()
				}
			}
		}()
	}
	wg.Wait()

	if c != 1024 {
		t.Fatal()
	}

	// should be no race and sequential
	for i, c := range cs {
		if c != i {
			t.Fatalf("got %v", cs)
		}
	}
}

func BenchmarkIOMergerNoContention(b *testing.B) {
	merger := NewIOMerger()
	key := IOMergeKey{
		Path: "foo",
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		done, wait := merger.Merge(key, time.Second)
		if done != nil {
			done()
		} else {
			wait()
		}
	}
}

func BenchmarkIOMergerParallel(b *testing.B) {
	merger := NewIOMerger()
	key := IOMergeKey{
		Path: "foo",
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			done, wait := merger.Merge(key, time.Second)
			if done != nil {
				done()
			} else {
				wait()
			}
		}
	})
}

func TestIOMergerMaxWait(t *testing.T) {
	merger := NewIOMerger()
	key := IOMergeKey{
		Path: "foo",
	}
	// initiate
	_, _ = merger.Merge(key, time.Second)
	// wait
	_, wait := merger.Merge(key, time.Second)
	// will return
	wait()
}

func TestIOMergerShortMaxWait(t *testing.T) {
	merger := NewIOMerger()
	key := IOMergeKey{
		Path: "foo",
	}

	done, wait := merger.Merge(key, time.Second)
	if done == nil || wait != nil {
		t.Fatal("expected first merge to initiate")
	}
	defer done()

	_, wait = merger.Merge(key, time.Millisecond*20)
	if wait == nil {
		t.Fatal("expected second merge to wait")
	}

	t0 := time.Now()
	wait()
	if elapsed := time.Since(t0); elapsed > time.Second {
		t.Fatalf("short max wait was delayed by slow wait duration: %v", elapsed)
	}
}

func TestIOMergerIsMerging(t *testing.T) {
	merger := NewIOMerger()
	key := IOMergeKey{
		Path: "foo",
	}

	done, wait := merger.Merge(key, time.Second)

	if done == nil || wait != nil {
		t.Fatal("expected first merge to initiate")
	}
	if !merger.IsMerging(key) {
		t.Fatal("expected key to be merging")
	}
	done()
	if merger.IsMerging(key) {
		t.Fatal("expected key to stop merging")
	}
}

func TestIOMergerWaitContext(t *testing.T) {
	merger := NewIOMerger()
	key := IOMergeKey{Path: "foo"}
	done, waiter := merger.merge(key)
	if done == nil || waiter != nil {
		t.Fatal("expected first merge to initiate")
	}
	defer func() {
		if merger.IsMerging(key) {
			done()
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, waiter = merger.merge(key)
	if waiter == nil {
		t.Fatal("expected second merge to wait")
	}
	completed, err := waitForIOGeneration(ctx, key, waiter, time.Second)
	if completed || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled wait, got %v", err)
	}
	completed, err = waitForIOGeneration(context.Background(), key, waiter, time.Millisecond)
	if completed || err != nil {
		t.Fatalf("expected bounded wait to expire, got completed=%v, err=%v", completed, err)
	}

	waitCtx := &waitStartedContext{
		Context: context.Background(),
		started: make(chan struct{}),
	}
	type waitResult struct {
		completed bool
		err       error
	}
	waitDone := make(chan waitResult, 1)
	go func() {
		completed, err := waitForIOGeneration(waitCtx, key, waiter, time.Second)
		waitDone <- waitResult{completed: completed, err: err}
	}()
	<-waitCtx.started
	done()
	result := <-waitDone
	if !result.completed || result.err != nil {
		t.Fatalf("merge completion wait failed: completed=%v, err=%v", result.completed, result.err)
	}
	completed, err = waitForIOGeneration(context.Background(), key, waiter, time.Second)
	if !completed || err != nil {
		t.Fatalf("completed merge wait failed: completed=%v, err=%v", completed, err)
	}
}

func TestIOMergerWaiterRemainsBoundToGeneration(t *testing.T) {
	merger := NewIOMerger()
	key := IOMergeKey{Path: "foo"}

	finishFirst, waiter := merger.merge(key)
	if finishFirst == nil || waiter != nil {
		t.Fatal("expected first merge to initiate")
	}
	_, firstWaiter := merger.merge(key)
	if firstWaiter == nil {
		t.Fatal("expected waiter for first generation")
	}
	finishFirst()

	finishSecond, waiter := merger.merge(key)
	if finishSecond == nil || waiter != nil {
		t.Fatal("expected second generation to initiate")
	}
	defer finishSecond()

	completed, err := waitForIOGeneration(context.Background(), key, firstWaiter, time.Second)
	if !completed || err != nil {
		t.Fatalf("first-generation waiter followed a later generation: completed=%v, err=%v", completed, err)
	}
}

func TestDecoderReadsTheRangeItDecodes(t *testing.T) {
	for _, tc := range []struct {
		name       string
		nestedPath string
	}{
		{name: "baseline_decoder_reads_other_object", nestedPath: "other"},
		{name: "decoder_reads_same_range", nestedPath: "object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := context.Background()
				fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "s3", Endpoint: "disk", Bucket: t.TempDir()},
					DisabledCacheConfig, nil, true, false)
				require.NoError(t, err)
				defer fs.Close(ctx)
				for _, path := range []string{"object", "other"} {
					require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Policy: SkipAllCache,
						Entries: []IOEntry{{Size: 1, Data: []byte("x")}},
					}))
				}
				var nestedData []byte
				outer := &IOVector{FilePath: "object", Policy: SkipFullFilePreloads, Entries: []IOEntry{{
					Size: 1,
					ToCacheData: func(ctx context.Context, src io.Reader, data []byte, a CacheDataAllocator) (fscache.Data, error) {
						nestedCtx, cancel := context.WithTimeout(context.Background(), time.Second)
						defer cancel()
						nested := &IOVector{FilePath: tc.nestedPath, Policy: SkipFullFilePreloads, Entries: []IOEntry{{Size: 1}}}
						defer nested.Release()
						if err := fs.Read(nestedCtx, nested); err != nil {
							return nil, err
						}
						nestedData = bytes.Clone(nested.Entries[0].Data)
						return CacheOriginalData(ctx, src, data, a)
					},
				}}}
				defer outer.Release()
				require.NoError(t, fs.Read(ctx, outer), "a decoder's nested read must not wait on its own outer read")
				require.Equal(t, "x", string(nestedData))
			})
		})
	}
}
