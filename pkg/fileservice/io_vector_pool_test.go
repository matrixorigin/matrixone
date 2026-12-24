// Copyright 2022 Matrix Origin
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
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// A pooled entry slice goes back once: not a second time through the same
// vector, and not through a copy of the vector made before it went back, also
// when another read is using the slice by then.
func TestIOVectorPooledEntries(t *testing.T) {
	var v IOVector
	v.UsePooledEntries(3)
	require.Zero(t, len(v.Entries))
	require.GreaterOrEqual(t, cap(v.Entries), 3)
	v.Entries = append(v.Entries, IOEntry{Offset: 1, Size: 2})
	stale := v

	v.Release()
	v.RecycleEntries()
	require.Nil(t, v.Entries)
	v.RecycleEntries()

	// Whichever slice the next read gets, the stale copy must leave it alone.
	var w IOVector
	w.UsePooledEntries(3)
	w.Entries = append(w.Entries, IOEntry{Offset: 7, Size: 8})
	stale.RecycleEntries()
	require.Equal(t, int64(7), w.Entries[0].Offset)
	require.Equal(t, int64(8), w.Entries[0].Size)

	// A copy made before the slice went back releases nothing either: what the
	// slice holds now is not its own.
	stale2 := IOVector{}
	stale2.UsePooledEntries(2)
	copied := stale2
	stale2.RecycleEntries()
	copied.Release()
	require.Nil(t, copied.Entries)

	// A vector without pooled entries is left as it is.
	plain := IOVector{Entries: []IOEntry{{Offset: 3}}}
	plain.RecycleEntries()
	require.Len(t, plain.Entries, 1)

	w.RecycleEntries()
}

// A copy may be released while another goroutine already reads with the same slice. It
// must see that the slice is not its own, without a race, and leave it alone.
func TestIOVectorStaleCopyWhileNextReaderUsesSlice(t *testing.T) {
	for range 100 {
		var v IOVector
		v.UsePooledEntries(3)
		v.Entries = append(v.Entries, IOEntry{Offset: 1, Size: 2})
		stale, box := v, v.entryBox
		v.Release()
		v.RecycleEntries()
		// Take the slice out of the pool, so that only the next reader below has it.
		for ioEntryPool.Get() != nil {
		}

		released := 0
		var next IOVector
		done := make(chan struct{})
		go func() {
			defer close(done)
			next.takeEntries(box, 3)
			next.Entries = append(next.Entries, IOEntry{Offset: 7, Size: 8, releaseData: func() { released++ }})
		}()
		// Nothing orders this with the goroutine above.
		stale.Release()
		stale.RecycleEntries()
		<-done
		require.Nil(t, stale.Entries)
		require.Zero(t, released)
		require.Len(t, next.Entries, 1)
		require.Equal(t, int64(7), next.Entries[0].Offset)
		require.True(t, next.ownsEntries())
		next.Release()
		next.RecycleEntries()
		require.Equal(t, 1, released)
	}
}

// A slice goes back without anything of the read that used it, and an owner that
// has copied its entries may replace them.
func TestIOVectorRecycledEntriesAreCleared(t *testing.T) {
	var v IOVector
	v.UsePooledEntries(3)
	v.Entries = append(v.Entries, IOEntry{Offset: 5}, IOEntry{Offset: 6}, IOEntry{Offset: 7})
	old, copied := v.Entries, slices.Clone(v.Entries)
	v.RecycleEntries()
	v.Entries = copied
	for i := range old {
		if poisonRecycledEntries {
			require.Equal(t, int64(-1), old[i].Offset)
		} else {
			require.Zero(t, old[i])
		}
	}
	v.Release()
	v.RecycleEntries()
	require.Equal(t, int64(5), v.Entries[0].Offset)
}

// A wide read must not make later narrow reads pay for its width: its slice
// stays out of the pool, and a narrow read can neither reach nor has to clear
// more entries than it asked for.
func TestIOVectorNarrowReadAfterWideRead(t *testing.T) {
	var wide IOVector
	wide.UsePooledEntries(1000)
	require.Equal(t, 1000, cap(wide.Entries))
	require.Nil(t, wide.entryBox)

	// The slice of a read at the limit serves a narrow one.
	box := &ioEntryBox{entries: make([]IOEntry, 0, maxPooledEntries)}
	ioEntryPool.Put(box)
	var narrow IOVector
	narrow.UsePooledEntries(2)
	require.Equal(t, 2, cap(narrow.Entries))
	require.LessOrEqual(t, cap(narrow.entryBox.entries), maxPooledEntries)

	// One entry more than asked for moves to a slice of its own.
	room := narrow.entryBox.entries
	narrow.Entries = append(narrow.Entries, IOEntry{Offset: 1}, IOEntry{Offset: 2}, IOEntry{Offset: 3})
	if cap(room) > 2 {
		require.Zero(t, room[:3][2])
	}
	narrow.RecycleEntries()
}

func BenchmarkIOVectorEntries(b *testing.B) {
	for _, before := range []int{0, maxPooledEntries, 1000} {
		b.Run(fmt.Sprintf("narrow-after-%d", before), func(b *testing.B) {
			var v IOVector
			if before > 0 {
				v.UsePooledEntries(before)
				v.RecycleEntries()
			}
			b.ReportAllocs()
			for b.Loop() {
				v.UsePooledEntries(5)
				v.Entries = append(v.Entries, IOEntry{}, IOEntry{}, IOEntry{}, IOEntry{}, IOEntry{})
				v.RecycleEntries()
			}
		})
	}
	b.Run("allocated", func(b *testing.B) {
		var v IOVector
		b.ReportAllocs()
		for b.Loop() {
			v.Entries = make([]IOEntry, 0, 5)
			v.Entries = append(v.Entries, IOEntry{}, IOEntry{}, IOEntry{}, IOEntry{}, IOEntry{})
			entrySink = v.Entries
		}
	})
}

var entrySink []IOEntry
