// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package membershipcollect

import (
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

type reviewAdmission struct{ used int64 }

func (a *reviewAdmission) Acquire(n int64) (int64, bool) { a.used += n; return a.used, true }
func (a *reviewAdmission) Release(n int64) int64         { a.used -= n; return a.used }

func TestGroupFreeConcurrentPublish(t *testing.T) {
	mp := mpool.MustNewZero()
	v := testutil.MakeVarcharVector([]string{"key"}, nil, mp)
	defer v.Free(mp)
	newKeys := func(t *testing.T) (*KeyCollector, *reviewAdmission) {
		a := &reviewAdmission{}
		keys, err := NewKeyCollector(types.T_varchar, BloomSize{Keys: 1, Seed: 1}, a)
		require.NoError(t, err)
		require.NoError(t, keys.Add(v))
		require.Positive(t, a.used)
		return keys, a
	}
	t.Run("publish_before_free_control", func(t *testing.T) {
		g := NewGroup(0, false)
		keys, admission := newKeys(t)
		g.Publish(keys, nil)
		g.Free()
		require.Empty(t, g.parts)
		require.Nil(t, keys.bloom)
		require.Zero(t, admission.used)
	})
	t.Run("concurrent", func(t *testing.T) {
		for i := 0; i < 50000; i++ {
			g := NewGroup(0, false)
			keys, admission := newKeys(t)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); <-start; g.Free() }()
			go func() { defer wg.Done(); <-start; g.Publish(keys, nil) }()
			close(start)
			wg.Wait()
			if len(g.parts) != 0 {
				remaining := admission.used
				g.Free()
				t.Fatalf("iteration %d: Free returned with a published key collector and %d admitted bytes retained", i, remaining)
			}
			require.Zero(t, admission.used)
		}
	})
}

func TestParallelCollectorPublication(t *testing.T) {
	mp := mpool.MustNewZero()
	g := NewGroup(0, false)
	parts := make([]*KeyCollector, 8)
	want := make([]int64, len(parts))
	for i := range parts {
		want[i] = int64(i) << 20
		parts[i] = collect(t, mp, []int64{want[i]})
		require.NoError(t, parts[i].Finish())
		g.Register()
	}
	var wg sync.WaitGroup
	for _, p := range parts {
		wg.Add(1)
		go func(p *KeyCollector) { defer wg.Done(); g.Publish(p, nil) }(p)
	}
	wg.Wait()
	got, err := g.Take()
	require.NoError(t, err)
	require.Len(t, got, len(parts))
	require.NoError(t, got[0].Merge(got[1:]))
	require.EqualValues(t, len(parts), got[0].Rows())
	requireMembers(t, got[0], want)
	got[0].Free()
	g.Free()
	require.Zero(t, mp.CurrNB())
}
