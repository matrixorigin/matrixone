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
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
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

func TestIOMergerHedgeOwnership(t *testing.T) {
	m := NewIOMerger()
	k := IOMergeKey{Path: "range"}
	primary, _ := m.merge(k)
	_, g := m.merge(k)
	backup, _ := m.tryHedge(k, g)
	other, released := m.tryHedge(k, g)
	if backup == nil || other != nil || released == nil {
		t.Fatal("expected exactly one backup")
	}
	backup(false)
	select {
	case <-released:
	default:
		t.Fatal("failed backup did not notify queued callers")
	}
	select {
	case <-g:
		t.Fatal("failed backup retired an active primary")
	default:
	}
	backup, _ = m.tryHedge(k, g)
	if backup == nil {
		t.Fatal("failed backup did not release its slot")
	}
	backup(true)
	select {
	case <-g:
	default:
		t.Fatal("successful backup did not wake waiters")
	}
	next, _ := m.merge(k)
	if next == nil {
		t.Fatal("expected a new generation")
	}
	defer next()
	primary()
	stale, _ := m.tryHedge(k, g)
	if !m.IsMerging(k) || stale != nil {
		t.Fatal("stale completion or hedge affected the next generation")
	}
}

func TestQueuedHedgeHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewIOMerger()
		key := IOMergeKey{Path: "range"}
		primary, _ := m.merge(key)
		defer primary()
		_, generation := m.merge(key)
		deadline := time.Now().Add(time.Minute)
		type result struct {
			finish    func(bool)
			completed bool
			err       error
		}
		queue := func(ctx context.Context, out chan<- result) {
			go func() {
				f, done, err := m.waitForHedge(ctx, key, generation, deadline)
				out <- result{f, done, err}
			}()
		}
		backup, _ := m.tryHedge(key, generation)
		queued := make(chan result, 2)
		queue(t.Context(), queued)
		queue(t.Context(), queued)
		cancelled := make(chan result, 1)
		ctx, cancel := context.WithCancel(t.Context())
		queue(ctx, cancelled)
		synctest.Wait()
		cancel()
		if r := <-cancelled; !errors.Is(r.err, context.Canceled) || r.finish != nil || r.completed {
			t.Fatal("cancelled waiter claimed a backup or completed its generation")
		}
		// A shorter local merge budget can expire without stealing the
		// occupied slot, retiring the primary, or expiring other readers.
		if f, done, err := m.waitForHedge(t.Context(), key, generation, time.Now().Add(time.Second)); f != nil || done || err != nil {
			t.Fatal("stalled reads did not preserve the local timeout fallback")
		}

		// Neither a new reader nor completion of the primary is required.
		for range 2 {
			backup(false)
			r := <-queued
			if r.finish == nil || r.err != nil || r.completed {
				t.Fatal("queued reader did not take the released slot")
			}
			backup = r.finish
			synctest.Wait()
			if len(queued) != 0 {
				t.Fatal("more than one backup acquired the slot")
			}
		}
		queue(t.Context(), queued)
		synctest.Wait()
		backup(true)
		if r := <-queued; !r.completed || r.finish != nil || r.err != nil {
			t.Fatal("successful backup did not complete queued reader")
		}
	})
}
