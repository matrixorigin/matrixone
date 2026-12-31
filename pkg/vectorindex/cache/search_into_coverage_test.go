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

package cache

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type searchIntoError struct {
	MockSearchSearchError
}

func (*searchIntoError) SearchInto(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig, *vectorindex.SearchOutput) error {
	return errors.New("search into error")
}

func TestVectorIndexSearchIntoStatusAndDelegation(t *testing.T) {
	mock := &MockSearch{}
	s := &VectorIndexSearch{Algo: mock}
	s.Cond = sync.NewCond(s.Mutex.RLocker())
	require.NoError(t, s.Load(nil))
	require.NoError(t, s.SearchInto(nil, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}))

	s.Status.Store(STATUS_DESTROYED)
	require.ErrorContains(t, s.SearchInto(nil, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}), "Index destroyed")
	s.Status.Store(STATUS_ERROR)
	require.ErrorContains(t, s.SearchInto(nil, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}), "Load index error")
	s.Destroy()
}

func TestVectorIndexCacheSearchIntoSuccessAndError(t *testing.T) {
	c := NewVectorIndexCache()
	require.NoError(t, c.SearchInto(nil, "ok", &MockSearch{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}))
	require.NoError(t, c.SearchInto(nil, "ok", &MockSearch{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}))
	require.Error(t, c.SearchInto(nil, "bad", &searchIntoError{}, nil, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{}))
	c.Destroy()
}

func TestHotSearchIntoAllocations(t *testing.T) {
	c := NewVectorIndexCache()
	defer c.Destroy()
	m := &MockSearch{}
	out := &vectorindex.SearchOutput{}
	search := func() {
		if err := c.SearchInto(nil, "hot", m, nil, vectorindex.RuntimeConfig{}, out); err != nil {
			t.Fatal(err)
		}
	}
	search()
	a := testing.AllocsPerRun(100, search)
	require.LessOrEqual(t, a, 1.0)
}

func BenchmarkHotSearchInto(b *testing.B) {
	c := NewVectorIndexCache()
	defer c.Destroy()
	m := &MockSearch{}
	out := &vectorindex.SearchOutput{}
	require.NoError(b, c.SearchInto(nil, "hot", m, nil, vectorindex.RuntimeConfig{}, out))
	b.ReportAllocs()
	for b.Loop() {
		if err := c.SearchInto(nil, "hot", m, nil, vectorindex.RuntimeConfig{}, out); err != nil {
			b.Fatal(err)
		}
	}
}

type countedGeneration struct {
	MockSearch
	loads, frees     atomic.Int32
	entered, release chan struct{}
}

func (g *countedGeneration) Load(*sqlexec.SqlProcess) error {
	g.loads.Add(1)
	return nil
}

func (g *countedGeneration) Destroy() {
	g.frees.Add(1)
}

func (g *countedGeneration) SearchInto(_ *sqlexec.SqlProcess, query any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	if query != nil && g.entered != nil {
		close(g.entered)
		<-g.release
	}
	return nil
}

func TestHotSearchIntoEvictReload(t *testing.T) {
	c := NewVectorIndexCache()
	defer c.Destroy()
	old := &countedGeneration{entered: make(chan struct{}), release: make(chan struct{})}
	next := &countedGeneration{}
	search := func(g *countedGeneration, query any) error {
		return c.SearchInto(nil, "hot", g, query, vectorindex.RuntimeConfig{}, &vectorindex.SearchOutput{})
	}
	require.NoError(t, search(old, nil))
	done := make(chan error, 1)
	go func() { done <- search(next, true) }()
	select {
	case <-old.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("hot search did not use cached generation")
	}
	removed := make(chan struct{})
	go func() {
		c.Remove("hot")
		close(removed)
	}()
	detached := assert.Eventually(t, func() bool {
		_, ok := c.IndexMap.Load("hot")
		return !ok
	}, 5*time.Second, time.Millisecond)
	assert.Zero(t, old.frees.Load())
	close(old.release)
	require.NoError(t, <-done)
	<-removed
	require.True(t, detached)
	require.NoError(t, search(next, nil))
	c.Remove("hot")
	for _, g := range []*countedGeneration{old, next} {
		require.Equal(t, int32(1), g.loads.Load())
		require.Equal(t, int32(1), g.frees.Load())
	}
}
