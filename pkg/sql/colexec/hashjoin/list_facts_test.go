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

package hashjoin

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// woken reports whether the readers of f are released.
func woken(f *ListFacts) bool {
	select {
	case <-f.wake:
		return true
	default:
		return false
	}
}

// bounded runs HasRows with a deadline, so a missing wake fails the test
// instead of hanging it.
func bounded(t *testing.T, f *ListFacts) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rows := f.HasRows(ctx)
	require.NoError(t, ctx.Err(), "HasRows returned only at the deadline")
	return rows
}

// A reader learns "the list has a row" as soon as one bucket reports a row,
// and otherwise only when every bucket is done: one empty bucket of several
// must not release it.
func TestListFactsWakesOnlyWhenEveryBucketIsDone(t *testing.T) {
	f := NewListFacts(2)
	require.False(t, woken(f))
	f.Done()
	require.False(t, woken(f), "one of two empty buckets must not release the readers")
	f.Done()
	require.True(t, woken(f))
	require.False(t, bounded(t, f))

	// A reader that waits before the buckets finish.
	f = NewListFacts(2)
	started := make(chan struct{})
	got := make(chan bool, 1)
	go func() {
		close(started)
		got <- f.HasRows(context.Background())
	}()
	<-started
	f.Done()
	require.False(t, woken(f))
	f.Done()
	select {
	case rows := <-got:
		require.False(t, rows)
	case <-time.After(5 * time.Second):
		t.Fatal("the reader was not released when every bucket was done")
	}
}

// A row releases the readers before any bucket is done.
func TestListFactsWakesOnARow(t *testing.T) {
	f := NewListFacts(3)
	f.Done()
	require.False(t, woken(f))
	f.SawRow()
	require.True(t, woken(f), "a row must release the readers at once")
	require.True(t, bounded(t, f))
	f.Done()
	f.SawRow()
	f.Done() // the last completion after the row: no second close
	require.True(t, bounded(t, f))
}

// A cancelled query does not block, and the reporting methods are safe on a
// nil ListFacts.
func TestListFactsCancelAndNil(t *testing.T) {
	f := NewListFacts(2)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, f.HasRows(cancelled))
	require.False(t, woken(f))

	var none *ListFacts
	none.SawRow()
	none.Done()
}
