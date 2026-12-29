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
	"context"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/stretchr/testify/require"
)

func (q *fillQueue) count() int {
	n := 0
	for _, g := range q.groups {
		n += len(g.fills)
	}
	return n
}

func TestReadStartupAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		raw := openerStorage{open: func(context.Context, int64, int64) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("x")), nil
		}}
		g := newObjectStorageServer(raw, 2*minRequestRoom)
		g.setName(defines.SharedFileServiceName)
		defer g.close()
		s := new(ReadStartup)
		ctx := WithReadStartup(t.Context(), s)
		s.Add()
		s.Add()
		var last *requestRoom
		for range minRequestRoom {
			r, err := g.acquire(ctx)
			require.NoError(t, err)
			defer r.end()
			last = r
		}
		read := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() {
				_, err := g.Do(ctx, rangeRead{key: "object", end: 1})
				done <- err
			}()
			synctest.Wait()
			return done
		}
		bg := read(withBackgroundRequests(ctx))
		require.Empty(t, bg)
		require.Equal(t, minRequestRoom, heldRoom(g))
		require.NoError(t, <-read(t.Context()), "another query must still run")
		canceled, cancel := context.WithCancel(ctx)
		defer cancel()
		blocked := read(canceled)
		require.Empty(t, blocked)
		cancel()
		require.ErrorIs(t, <-blocked, context.Canceled)

		// Pausing a request returns both permits; resuming takes both.
		last.end()
		require.NoError(t, <-bg)
		require.NoError(t, last.resume(ctx))
		fg := read(ctx)
		s.Done()
		synctest.Wait()
		require.Empty(t, fg, "one registration is still outstanding")
		s.Done()
		synctest.Wait()
		require.Len(t, fg, 1, "release must not depend on a completed read")
		require.NoError(t, <-fg)
	})
}

func TestReadStartupDeadlineAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newObjectStorageServer(nil, 2*minRequestRoom)
		g.setName(defines.SharedFileServiceName)
		defer g.close()
		s := new(ReadStartup)
		ctx := WithReadStartup(t.Context(), s)
		s.Add()
		// Virtual time only: a new wave must not renew the initial deadline.
		<-time.After(4 * time.Second)
		s.Done()
		s.Add()
		defer s.Done()
		for range minRequestRoom {
			r, err := g.acquire(ctx)
			require.NoError(t, err)
			defer r.end()
		}
		wait := func(server *objectStorageServer) <-chan error {
			done := make(chan error, 1)
			go func() {
				r, err := server.acquire(ctx)
				r.end()
				done <- err
			}()
			synctest.Wait()
			require.Empty(t, done)
			return done
		}
		done := wait(g)
		other := newObjectStorageServer(nil, 2*minRequestRoom)
		other.setName(defines.SharedFileServiceName)
		closed := wait(other)
		other.close()
		require.ErrorIs(t, <-closed, errServerClosed)
		start := time.Now()
		require.NoError(t, <-done)
		require.Equal(t, time.Second, time.Since(start))
	})
}

func occupyStartup(t *testing.T, fs *S3FS) (context.Context, *requestRoom) {
	t.Helper()
	s := new(ReadStartup)
	s.Add()
	t.Cleanup(s.Done)
	ctx := WithReadStartup(t.Context(), s)
	var last *requestRoom
	for range minRequestRoom {
		r, err := fs.server.acquire(ctx)
		require.NoError(t, err)
		t.Cleanup(r.end)
		last = r
	}
	return ctx, last
}

func queueStartupRead(ctx context.Context, fs *S3FS, start int64) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := fs.server.Do(ctx, rangeRead{key: fs.pathToKey("object"), start: start, end: start + 4})
		done <- err
	}()
	synctest.Wait()
	return done
}

func TestReadStartupRequestOrder(t *testing.T) {
	stagedFile(t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		fs, storage, _ := newPrefetchRangeFS(t, 0, 128)
		fs.server.setName(defines.SharedFileServiceName)
		ctx, last := occupyStartup(t, fs)
		background := queueStartupRead(withBackgroundRequests(ctx), fs, 0)
		promoted := make(chan struct{})
		foreground := queueStartupRead(withPromotion(ctx, promoted), fs, 32)
		close(promoted)
		last.end()
		require.NoError(t, <-foreground)
		require.NoError(t, <-background)
		require.Equal(t, []int64{32, 0}, storage.starts)
	})
}

func TestReadStartupDetachedPrefetch(t *testing.T) {
	// Initialize the process-wide page advice worker outside the bubble.
	stagedFile(t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		fs, storage, data := newPrefetchRangeFS(t, 0, 4096)
		fs.server.setName(defines.SharedFileServiceName)
		s := new(ReadStartup)
		ctx, cancel := context.WithCancel(WithReadStartup(t.Context(), s))
		defer cancel()
		s.Add()
		for range minRequestRoom {
			r, err := fs.server.acquire(ctx)
			require.NoError(t, err)
			defer r.end()
		}
		before := storage.reads.Load()
		req := ObjectPrefetch{FilePath: "object", Size: int64(len(data)), Ranges: []PrefetchRange{{Offset: 0, Size: 4}}}
		require.NoError(t, fs.PrefetchObject(ctx, req))
		cancel()
		synctest.Wait()
		require.True(t, fs.diskCache.isQueued("object"), "the detached fill must survive without starting a worker")
		require.Equal(t, before, storage.reads.Load())
		s.Done()
		synctest.Wait()
		require.Equal(t, before+1, storage.reads.Load())
		require.True(t, fs.haveObject(req))
	})
}

func TestReadStartupParkedFills(t *testing.T) {
	stagedFile(t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		fs, storage, _ := newPrefetchRangeFS(t, 0, 128)
		fs.server.setName(defines.SharedFileServiceName)
		fs.diskCache.setFillsMax(1)
		a, releaseA := occupyStartup(t, fs)
		b, releaseB := occupyStartup(t, fs)
		enqueue := func(ctx context.Context, off, due int64) {
			require.NoError(t, fs.PrefetchObject(ctx, ObjectPrefetch{FilePath: "object", Size: 4,
				Due: due, Ranges: []PrefetchRange{{Offset: off, Size: 4}}}))
		}
		enqueue(a, 0, 2)
		enqueue(b, 32, 1)
		enqueue(a, 64, 3)
		enqueue(a, 64, 1) // update priority while the group is parked
		synctest.Wait()
		f := &fs.diskCache.prefetchObjects
		require.Empty(t, f.waitingFills.ready, "new fills must not reschedule a saturated budget")
		require.Equal(t, int64(12), f.queuedBytes)
		releaseA.end()
		synctest.Wait()
		require.Equal(t, []int64{64, 0}, storage.starts)
		require.Equal(t, int64(4), f.queuedBytes)
		fs.diskCache.dropFills("object")
		releaseB.end()
		synctest.Wait()
		require.Equal(t, int64(2), storage.reads.Load(), "a late wake must not resurrect a deleted fill")
		require.Empty(t, f.waitingFills.groups)
		require.Zero(t, f.queuedBytes)
	})
}

func TestReadStartupPrefetchScheduling(t *testing.T) {
	stagedFile(t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		fs, storage, data := newPrefetchRangeFS(t, 0, 128)
		fs.server.setName(defines.SharedFileServiceName)
		fs.diskCache.setFillsMax(1)
		a, last := occupyStartup(t, fs)
		b, other := occupyStartup(t, fs)
		// One queued scan must not take the only global fill or hold
		// another query's demand read behind its own startup window.
		ranges := columnRanges(4, 32, 4)
		req := ObjectPrefetch{FilePath: "object", Size: 12, Ranges: ranges[:3]}
		require.NoError(t, fs.PrefetchObject(a, req))
		synctest.Wait()
		require.Zero(t, storage.reads.Load())
		req.Size, req.Ranges = 4, ranges[3:]
		require.NoError(t, fs.PrefetchObject(t.Context(), req))
		synctest.Wait()
		require.True(t, fs.haveObject(req))
		joined := make(chan error, 1)
		go func() {
			_, err := readColumnRange(a, fs, ranges[2])
			joined <- err
		}()
		synctest.Wait()
		require.Empty(t, joined)
		before := time.Now()
		got, err := readColumnRange(t.Context(), fs, ranges[2])
		require.NoError(t, err)
		require.Equal(t, before, time.Now(), "another query need not wait for the startup deadline")
		require.NoError(t, <-joined)
		require.Equal(t, data[64:68], got)

		// A saturated joiner cannot fund this fill or stop its original
		// owner from serving it ahead of both kinds of background work.
		background := queueStartupRead(withBackgroundRequests(a), fs, 112)
		done := make(chan error, 1)
		go func() {
			_, err := readColumnRange(b, fs, ranges[1])
			done <- err
		}()
		synctest.Wait()
		require.Empty(t, done)
		require.Equal(t, int64(2), storage.reads.Load())
		last.end()
		synctest.Wait()
		require.Len(t, done, 1)
		require.NoError(t, <-done)
		require.NoError(t, <-background)
		require.Len(t, storage.starts, 5)
		require.Equal(t, []int64{96, 64, 32}, storage.starts[:3])
		require.ElementsMatch(t, []int64{112, 0}, storage.starts[3:])

		// Only the first reader gets room. A later read joining and
		// canceling must not displace it or start a second GET.
		require.NoError(t, last.resume(a))
		next := PrefetchRange{Offset: 80, Size: 4}
		req.Ranges = []PrefetchRange{next}
		require.NoError(t, fs.PrefetchObject(a, req))
		go func() {
			_, err := readColumnRange(b, fs, next)
			done <- err
		}()
		synctest.Wait()
		require.Empty(t, done)
		c, _ := occupyStartup(t, fs)
		c, cancel := context.WithCancel(c)
		defer cancel()
		go func() {
			_, err := readColumnRange(c, fs, next)
			joined <- err
		}()
		synctest.Wait()
		require.Empty(t, joined)
		cancel()
		require.ErrorIs(t, <-joined, context.Canceled)
		other.end()
		synctest.Wait()
		require.Len(t, done, 1)
		require.NoError(t, <-done)
		require.Equal(t, int64(6), storage.reads.Load())
		require.Equal(t, minRequestRoom-1, ReadStartupFromContext(b).inUse)
		require.Equal(t, minRequestRoom, ReadStartupFromContext(c).inUse)
	})
}
