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

	// An owner that replaces the entries gives the old slice back cleared.
	var f IOVector
	f.UsePooledEntries(2)
	f.Entries = append(f.Entries, IOEntry{Offset: 5})
	old := f.Entries
	f.ForgetPooledEntries()
	f.Entries = []IOEntry{{Offset: 9}}
	if poisonRecycledEntries {
		require.Equal(t, int64(-1), old[0].Offset)
	} else {
		require.Zero(t, old[0].Offset)
	}
	f.RecycleEntries()
	require.Len(t, f.Entries, 1)
	w.RecycleEntries()
}
