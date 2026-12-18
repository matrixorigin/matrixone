// Copyright 2022 Matrix Origin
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
package cache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"

	usearch "github.com/unum-cloud/usearch/golang"
)

type MockSearch struct {
	Idxcfg vectorindex.IndexConfig
	Tblcfg vectorindex.IndexTableConfig
}

type emptyGenerationSearch struct {
	recoveryAlgo
	loadErr, searchErr           error
	searchEntered, searchRelease chan struct{}
}

func (*emptyGenerationSearch) EmptyGeneration() bool { return true }

func (m *emptyGenerationSearch) Load(proc *sqlexec.SqlProcess) error {
	if err := m.recoveryAlgo.Load(proc); err != nil {
		return err
	}
	return m.loadErr
}

func (m *emptyGenerationSearch) Search(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig) (any, []float64, error) {
	return nil, nil, m.search()
}

func (m *emptyGenerationSearch) SearchInto(*sqlexec.SqlProcess, any, vectorindex.RuntimeConfig, *vectorindex.SearchOutput) error {
	return m.search()
}

func (m *emptyGenerationSearch) search() error {
	if m.searchEntered != nil {
		close(m.searchEntered)
		<-m.searchRelease
	}
	return m.searchErr
}

func TestEmptyGenerationRetiresOnLoadCancellationOrSearchError(t *testing.T) {
	searchErr := errors.New("search failed after load")
	for _, into := range []bool{false, true} {
		for _, tc := range []struct {
			name   string
			cancel bool
			load   error
			search error
			want   error
		}{
			{name: "loaded", cancel: true, want: context.Canceled},
			{name: "load failed", cancel: true, load: context.Canceled, want: context.Canceled},
			{name: "search failed", search: searchErr, want: searchErr},
		} {
			t.Run(map[bool]string{false: "Search", true: "SearchInto"}[into]+"/"+tc.name, func(t *testing.T) {
				c := NewVectorIndexCache()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				proc := &sqlexec.SqlProcess{SqlCtx: &sqlexec.SqlContext{Ctx: ctx}}
				algo := &emptyGenerationSearch{loadErr: tc.load, searchErr: tc.search}
				if tc.cancel {
					algo.started, algo.release = make(chan struct{}), make(chan struct{})
				}
				var once sync.Once
				release := func() {
					if algo.release != nil {
						once.Do(func() { close(algo.release) })
					}
				}
				t.Cleanup(func() { release(); waitForCacheShutdown(t, c) })
				owner := startCacheSearch(c, proc, algo, into)
				if tc.cancel {
					select {
					case <-algo.started:
					case <-time.After(5 * time.Second):
						t.Fatal("load did not start")
					}
					cancel()
					release()
				}
				select {
				case err := <-owner:
					require.ErrorIs(t, err, tc.want)
				case <-time.After(5 * time.Second):
					t.Fatal("load owner did not finish")
				}
				_, cached := c.IndexMap.Load("key")
				require.False(t, cached)
				require.EqualValues(t, 1, algo.destroys.Load())
				fresh := &recoveryAlgo{}
				require.NoError(t, searchForInvalidationTest(c, nil, "key", fresh, into))
				require.EqualValues(t, 1, fresh.loads.Load())
			})
		}
	}
}

func TestEmptyGenerationRetirementKeepsReplacement(t *testing.T) {
	for _, into := range []bool{false, true} {
		t.Run(map[bool]string{false: "Search", true: "SearchInto"}[into], func(t *testing.T) {
			c := NewVectorIndexCache()
			old := &emptyGenerationSearch{searchEntered: make(chan struct{}), searchRelease: make(chan struct{})}
			var once sync.Once
			release := func() { once.Do(func() { close(old.searchRelease) }) }
			t.Cleanup(func() { release(); waitForCacheShutdown(t, c) })
			owner := startCacheSearch(c, nil, old, into)
			select {
			case <-old.searchEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("old search did not start")
			}
			v, ok := c.IndexMap.Load("key")
			require.True(t, ok)
			removed := make(chan struct{})
			go func() { c.Remove("key"); close(removed) }()
			select {
			case <-v.(*VectorIndexSearch).evictionResultReady:
			case <-time.After(5 * time.Second):
				t.Fatal("old entry was not detached")
			}

			fresh := &recoveryAlgo{}
			require.NoError(t, searchForInvalidationTest(c, nil, "key", fresh, into))
			replacement, ok := c.IndexMap.Load("key")
			require.True(t, ok)
			require.Same(t, fresh, replacement.(*VectorIndexSearch).Algo)
			release()
			select {
			case err := <-owner:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("old search did not finish")
			}
			select {
			case <-removed:
			case <-time.After(5 * time.Second):
				t.Fatal("old entry was not destroyed")
			}
			current, ok := c.IndexMap.Load("key")
			require.True(t, ok)
			require.Same(t, replacement, current)
			require.EqualValues(t, 1, old.destroys.Load())
			require.Zero(t, fresh.destroys.Load())
		})
	}
}

type pausedLoadWaitContext struct {
	context.Context
	waiting, resume chan struct{}
	once            sync.Once
}

func (ctx *pausedLoadWaitContext) Done() <-chan struct{} {
	ctx.once.Do(func() {
		close(ctx.waiting)
		<-ctx.resume
	})
	return ctx.Context.Done()
}

func TestConcurrentEmptyRetirementServesJoinedSearches(t *testing.T) {
	for _, into := range []bool{false, true} {
		t.Run(map[bool]string{false: "Search", true: "SearchInto"}[into], func(t *testing.T) {
			c := NewVectorIndexCache()
			t.Cleanup(func() { waitForCacheShutdown(t, c) })
			wait := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(5 * time.Second):
					t.Fatal("search did not reach its barrier")
				}
			}
			await := func(result <-chan error) {
				t.Helper()
				select {
				case err := <-result:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("search did not finish")
				}
			}

			type follower struct {
				algo   *emptyGenerationSearch
				resume func()
				result <-chan error
			}
			var generations [2]*emptyGenerationSearch
			var followers [2][2]follower
			for round := range generations {
				owner := &emptyGenerationSearch{recoveryAlgo: recoveryAlgo{
					started: make(chan struct{}), release: make(chan struct{}),
				}}
				generations[round] = owner
				release := sync.OnceFunc(func() { close(owner.release) })
				t.Cleanup(release)
				result := startCacheSearch(c, nil, owner, into)
				wait(owner.started)
				for i := range followers[round] {
					ctx := &pausedLoadWaitContext{Context: context.Background(), waiting: make(chan struct{}), resume: make(chan struct{})}
					resume := sync.OnceFunc(func() { close(ctx.resume) })
					t.Cleanup(resume)
					algo := &emptyGenerationSearch{}
					proc := &sqlexec.SqlProcess{SqlCtx: &sqlexec.SqlContext{Ctx: ctx}}
					followers[round][i] = follower{algo, resume, startCacheSearch(c, proc, algo, into)}
					wait(ctx.waiting) // this follower holds the old entry but has yet to take its search lock
				}
				release()
				await(result)
				_, cached := c.IndexMap.Load("key")
				require.False(t, cached, "fresh callers must reload while the old followers are parked")
				require.EqualValues(t, 1, owner.loads.Load())
			}

			fresh := &recoveryAlgo{}
			require.NoError(t, searchForInvalidationTest(c, nil, "key", fresh, into))
			require.EqualValues(t, 1, fresh.loads.Load())
			for round, owner := range generations {
				for i, reader := range followers[round] {
					require.Zero(t, owner.destroys.Load(), "generation must survive until follower %d finishes", i)
					reader.resume()
					await(reader.result)
					require.Zero(t, reader.algo.loads.Load(), "joined search must serve its own generation without a retry")
				}
				require.EqualValues(t, 1, owner.destroys.Load())
			}
			current, ok := c.IndexMap.Load("key")
			require.True(t, ok)
			require.Same(t, fresh, current.(*VectorIndexSearch).Algo)
		})
	}
}

func (m *MockSearch) Search(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	//time.Sleep(2 * time.Millisecond)
	return []int64{1}, []float64{2.0}, nil
}

func (m *MockSearch) Destroy() {
}

func (m *MockSearch) Load(*sqlexec.SqlProcess) error {
	//time.Sleep(6 * time.Second)
	return nil
}

func (m *MockSearch) SearchFloat32(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	return nil
}

type blockingCacheSearch struct {
	MockSearch
	entered chan struct{}
	release chan struct{}
}

func (m *blockingCacheSearch) Search(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (any, []float64, error) {
	close(m.entered)
	<-m.release
	return m.MockSearch.Search(sqlproc, query, rt)
}

type MockAnySearch struct {
	Idxcfg vectorindex.IndexConfig
	Tblcfg vectorindex.IndexTableConfig
}

func (m *MockAnySearch) Search(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	//time.Sleep(2 * time.Millisecond)
	return []any{any(1)}, []float64{2.0}, nil
}

func (m *MockAnySearch) Destroy() {
}

func (m *MockAnySearch) Load(*sqlexec.SqlProcess) error {
	//time.Sleep(6 * time.Second)
	return nil
}

func (m *MockAnySearch) SearchFloat32(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	return nil
}

// Load Error
type MockSearchLoadError struct {
	Idxcfg vectorindex.IndexConfig
	Tblcfg vectorindex.IndexTableConfig
}

func (m *MockSearchLoadError) Search(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	return []int64{1}, []float64{2.0}, nil
}

func (m *MockSearchLoadError) Destroy() {

}

func (m *MockSearchLoadError) Load(*sqlexec.SqlProcess) error {
	return moerr.NewInternalErrorNoCtx("Load from database error")
}

func (m *MockSearchLoadError) SearchFloat32(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	return nil
}

// Search Error
type MockSearchSearchError struct {
	Idxcfg vectorindex.IndexConfig
	Tblcfg vectorindex.IndexTableConfig
}

func (m *MockSearchSearchError) Search(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	return nil, nil, moerr.NewInternalErrorNoCtx("Search error")
}

func (m *MockSearchSearchError) Destroy() {

}

func (m *MockSearchSearchError) Load(*sqlexec.SqlProcess) error {
	return nil
}

func (m *MockSearchSearchError) SearchFloat32(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	return nil
}

func (m *MockSearchSearchError) UpdateConfig(newalgo VectorIndexSearchIf) error {
	return nil
}

type runtimeSearchCall struct {
	RequestedIncludeColumns []string
	PushdownFilterSQL       string
	SearchCursor            *vectorindex.IvfSearchCursor
}

type MockRuntimeSearch struct {
	loads       int
	searchCalls []runtimeSearchCall
}

func (m *MockRuntimeSearch) Search(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	m.searchCalls = append(m.searchCalls, runtimeSearchCall{
		RequestedIncludeColumns: append([]string(nil), rt.RequestedIncludeColumns...),
		PushdownFilterSQL:       rt.PushdownFilterSQL,
		SearchCursor:            rt.SearchCursor,
	})
	if rt.SearchCursor != nil {
		rt.SearchCursor.Round = uint(len(m.searchCalls))
	}
	return []int64{1}, []float64{2.0}, nil
}

func (m *MockRuntimeSearch) SearchFloat32(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	keys, distances, err := m.Search(proc, query, rt)
	if err != nil {
		return err
	}
	if typedKeys, ok := keys.([]int64); ok {
		for i, key := range typedKeys {
			outKeys[i] = key
		}
	}
	for i, dist := range distances {
		outDists[i] = float32(dist)
	}
	return nil
}

func (m *MockRuntimeSearch) Destroy() {}

func (m *MockRuntimeSearch) Load(*sqlexec.SqlProcess) error {
	m.loads++
	return nil
}

func (m *MockRuntimeSearch) UpdateConfig(newalgo VectorIndexSearchIf) error {
	return nil
}

func TestCacheServe(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)
	Cache = NewVectorIndexCache()
	Cache.serve()
	Cache.serve()
	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(8)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
	m := &MockSearch{Idxcfg: idxcfg, Tblcfg: tblcfg}
	fp32a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	anykeys, distances, err := Cache.Search(sqlproc, tblcfg.IndexTable, m, fp32a, vectorindex.RuntimeConfig{Limit: 4})
	require.Nil(t, err)
	if keys, ok := anykeys.([]int64); ok {
		require.Equal(t, len(keys), 1)
		require.Equal(t, keys[0], int64(1))
	}
	require.Equal(t, distances[0], float64(2.0))

	Cache.Remove(tblcfg.IndexTable)

	Cache.Destroy()
}

// IVF-FLAT keys its cache entries "<indexTable>:<version>" (plus a
// "/cnIdx/cnCnt" suffix when the read is split across CNs), so DROP INDEX /
// DROP TABLE cannot name the live key — it evicts by prefix. Every generation
// of the dropped index must go, and no other index table may be touched.
func TestCacheRemovePrefix(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)
	Cache = NewVectorIndexCache()
	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(8)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
	fp32a := []float32{1, 2, 3, 4, 5, 6, 7, 8}

	// two generations of the dropped index + one split-read entry, and one
	// entry of a different index table that shares no prefix.
	keys := []string{
		"__secondary_index:0",
		"__secondary_index:7",
		"__secondary_index:7/1/2",
		"__other_index:0",
	}
	for _, k := range keys {
		m := &MockSearch{Idxcfg: idxcfg, Tblcfg: tblcfg}
		_, _, err := Cache.Search(sqlproc, k, m, fp32a, vectorindex.RuntimeConfig{Limit: 4})
		require.Nil(t, err)
	}

	Cache.RemovePrefix("__secondary_index:")

	for _, k := range keys[:3] {
		_, ok := Cache.IndexMap.Load(k)
		require.False(t, ok, "key %s should have been evicted", k)
	}
	_, ok := Cache.IndexMap.Load("__other_index:0")
	require.True(t, ok, "unrelated index table must not be evicted")

	// removing a prefix with no match is a no-op, not a panic
	Cache.RemovePrefix("__no_such_index:")

	Cache.Destroy()
}

func TestCacheAny(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)
	Cache = NewVectorIndexCache()
	Cache.serve()
	Cache.serve()
	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(8)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
	m := &MockAnySearch{Idxcfg: idxcfg, Tblcfg: tblcfg}
	fp32a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	anykeys, distances, err := Cache.Search(sqlproc, tblcfg.IndexTable, m, fp32a, vectorindex.RuntimeConfig{Limit: 4})
	require.Nil(t, err)
	keys, ok := anykeys.([]any)
	require.True(t, ok)
	require.Equal(t, len(keys), 1)
	require.Equal(t, keys[0], any(1))
	require.Equal(t, distances[0], float64(2.0))

	Cache.Remove(tblcfg.IndexTable)

	Cache.Destroy()
}

func TestCache(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)

	VectorIndexCacheTTL = 5 * time.Second
	VectorIndexCacheTTL = 5 * time.Second
	Cache = NewVectorIndexCache()
	Cache.TickerInterval = 5 * time.Second

	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(8)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
	os.Stderr.WriteString("cache getindex\n")
	m := &MockSearch{Idxcfg: idxcfg, Tblcfg: tblcfg}
	os.Stderr.WriteString("cache search\n")
	fp32a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	anykeys1, distances, err := Cache.Search(sqlproc, tblcfg.IndexTable, m, fp32a, vectorindex.RuntimeConfig{Limit: 4})
	require.Nil(t, err)
	if keys1, ok := anykeys1.([]int64); ok {
		require.Equal(t, len(keys1), 1)
		require.Equal(t, keys1[0], int64(1))
	}
	require.Equal(t, distances[0], float64(2.0))

	os.Stderr.WriteString("cache sleep\n")
	time.Sleep(8 * time.Second)

	// cache expired

	// new search
	m3 := &MockSearch{Idxcfg: idxcfg, Tblcfg: tblcfg}
	anykeys2, distances, err := Cache.Search(sqlproc, tblcfg.IndexTable, m3, fp32a, vectorindex.RuntimeConfig{Limit: 4})
	require.Nil(t, err)
	if keys2, ok := anykeys2.([]int64); ok {
		require.Equal(t, len(keys2), 1)
		require.Equal(t, keys2[0], int64(1))
	}
	require.Equal(t, distances[0], float64(2.0))

	os.Stderr.WriteString("cache.Destroy\n")
	Cache.Destroy()
	os.Stderr.WriteString("cache.Destroy end\n")
	Cache = nil
}

func TestCacheConcurrent(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)

	VectorIndexCacheTTL = 2 * time.Second
	VectorIndexCacheTTL = 2 * time.Second
	Cache = NewVectorIndexCache()
	Cache.TickerInterval = 1 * time.Second

	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()

	time.Sleep(1999 * time.Millisecond)
	var wg sync.WaitGroup
	nthread := 8
	for i := 0; i < nthread; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 2000; j++ {
				idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(8)}
				idxcfg.Usearch.Metric = usearch.L2sq
				tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
				//os.Stderr.WriteString("cache getindex\n")
				m := &MockSearch{Idxcfg: idxcfg, Tblcfg: tblcfg}
				//os.Stderr.WriteString("cache search\n")
				fp32a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
				anykeys, distances, err := Cache.Search(sqlproc, tblcfg.IndexTable, m, fp32a, vectorindex.RuntimeConfig{Limit: 4})
				require.Nil(t, err)
				if keys, ok := anykeys.([]int64); ok {
					require.Equal(t, len(keys), 1)
					require.Equal(t, keys[0], int64(1))
				}
				require.Equal(t, distances[0], float64(2.0))
			}
		}()
	}

	wg.Wait()
	time.Sleep(4 * time.Second)

	os.Stderr.WriteString("cache.Destroy\n")
	Cache.Destroy()
	os.Stderr.WriteString("cache.Destroy end\n")
	Cache = nil
}

func TestCacheConcurrentNewSearchAndDelete(t *testing.T) {
	const key = "__secondary_index"
	c := NewVectorIndexCache()
	reader := &blockingCacheSearch{entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(reader.release) })
	t.Cleanup(func() { release(); c.Destroy() })
	validate := func(keys any, distances []float64) error {
		ids, ok := keys.([]int64)
		if !ok || len(ids) != 1 || ids[0] != 1 || len(distances) != 1 || distances[0] != 2 {
			return fmt.Errorf("unexpected search result: keys=%v distances=%v", keys, distances)
		}
		return nil
	}

	readerDone := make(chan error, 1)
	go func() {
		keys, distances, err := c.Search(nil, key, reader, nil, vectorindex.RuntimeConfig{})
		if err == nil {
			err = validate(keys, distances)
		}
		readerDone <- err
	}()
	waitCacheSignal(t, reader.entered, "active search")
	value, ok := c.IndexMap.Load(key)
	require.True(t, ok)
	entry := value.(*VectorIndexSearch)
	removed := make(chan struct{})
	go func() { c.Remove(key); close(removed) }()
	waitCacheSignal(t, entry.evictionResultReady, "eviction claim")
	select {
	case <-removed:
		t.Fatal("removal returned while the search was still active")
	default:
	}
	release()
	select {
	case err := <-readerDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("active search did not finish")
	}
	waitCacheSignal(t, removed, "removal to finish")

	_, _, err := c.Search(nil, key, &MockSearch{}, nil, vectorindex.RuntimeConfig{})
	require.NoError(t, err)
	start := make(chan struct{})
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 512; j++ {
				keys, distances, err := c.Search(nil, key, &MockSearch{}, nil, vectorindex.RuntimeConfig{})
				if err != nil {
					if moerr.IsMoErrCode(err, moerr.ErrInvalidState) && strings.Contains(err.Error(), "index changed while loading; retry the query") {
						continue
					}
					errs <- fmt.Errorf("unexpected search error: %w", err)
					return
				}
				if err := validate(keys, distances); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for j := 0; j < 1024; j++ {
			c.Remove(key)
		}
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	keys, distances, err := c.Search(nil, key, &MockSearch{}, nil, vectorindex.RuntimeConfig{})
	require.NoError(t, err)
	require.NoError(t, validate(keys, distances))
}

func TestCacheLoadError(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)

	VectorIndexCacheTTL = 5 * time.Second
	Cache = NewVectorIndexCache()
	Cache.TickerInterval = 5 * time.Second

	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(8)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
	os.Stderr.WriteString("cache getindex\n")
	m1 := &MockSearchLoadError{Idxcfg: idxcfg, Tblcfg: tblcfg}
	fp32a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	_, _, err := Cache.Search(sqlproc, tblcfg.IndexTable, m1, fp32a, vectorindex.RuntimeConfig{Limit: 4})
	require.NotNil(t, err)

	os.Stderr.WriteString(fmt.Sprintf("error : %v\n", err))
	os.Stderr.WriteString("cache.Destroy\n")
	Cache.Destroy()
	os.Stderr.WriteString("cache.Destroy end\n")
	Cache = nil
}

func TestCacheSearchError(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)

	VectorIndexCacheTTL = 5 * time.Second
	Cache = NewVectorIndexCache()
	Cache.TickerInterval = 5 * time.Second

	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()
	Cache.Once()

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(8)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}
	os.Stderr.WriteString("cache getindex\n")
	m1 := &MockSearchSearchError{Idxcfg: idxcfg, Tblcfg: tblcfg}
	fp32a := []float32{1, 2, 3, 4, 5, 6, 7, 8}
	_, _, err := Cache.Search(sqlproc, tblcfg.IndexTable, m1, fp32a, vectorindex.RuntimeConfig{Limit: 4})
	require.NotNil(t, err)

	os.Stderr.WriteString(fmt.Sprintf("error : %v\n", err))
	os.Stderr.WriteString("cache.Destroy\n")
	Cache.Destroy()
	os.Stderr.WriteString("cache.Destroy end\n")
	Cache = nil
}

func TestCacheReuseKeepsRuntimeConfigQueryScoped(t *testing.T) {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	sqlproc := sqlexec.NewSqlProcess(proc)

	Cache = NewVectorIndexCache()
	Cache.Once()
	defer func() {
		Cache.Destroy()
		Cache = nil
	}()

	cachedAlgo := &MockRuntimeSearch{}
	_, _, err := Cache.Search(sqlproc, "__ivf_entries", cachedAlgo, []float32{1, 2, 3}, vectorindex.RuntimeConfig{
		Limit:                   4,
		RequestedIncludeColumns: []string{"title"},
		PushdownFilterSQL:       "`__mo_index_include_title` = 'alpha'",
		SearchCursor:            &vectorindex.IvfSearchCursor{},
	})
	require.NoError(t, err)

	freshAlgo := &MockRuntimeSearch{}
	_, _, err = Cache.Search(sqlproc, "__ivf_entries", freshAlgo, []float32{1, 2, 3}, vectorindex.RuntimeConfig{
		Limit:                   4,
		RequestedIncludeColumns: []string{"category"},
		PushdownFilterSQL:       "",
		SearchCursor:            &vectorindex.IvfSearchCursor{},
	})
	require.NoError(t, err)

	require.Equal(t, 1, cachedAlgo.loads)
	require.Zero(t, freshAlgo.loads)
	require.Len(t, cachedAlgo.searchCalls, 2)
	require.Equal(t, []string{"title"}, cachedAlgo.searchCalls[0].RequestedIncludeColumns)
	require.Equal(t, "`__mo_index_include_title` = 'alpha'", cachedAlgo.searchCalls[0].PushdownFilterSQL)
	require.Equal(t, uint(1), cachedAlgo.searchCalls[0].SearchCursor.Round)
	require.Equal(t, []string{"category"}, cachedAlgo.searchCalls[1].RequestedIncludeColumns)
	require.Empty(t, cachedAlgo.searchCalls[1].PushdownFilterSQL)
	require.Equal(t, uint(2), cachedAlgo.searchCalls[1].SearchCursor.Round)
}

func (m *MockSearch) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return nil
}

func (m *MockAnySearch) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return nil
}

func (m *MockSearchLoadError) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return nil
}

func (m *MockSearchSearchError) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return nil
}

func (m *MockRuntimeSearch) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return nil
}

type generationSearch struct {
	MockSearch
	checks, loads int
	stale         bool
	onLoad        func()
}

func (s *generationSearch) Load(*sqlexec.SqlProcess) error {
	s.loads++
	if s.onLoad != nil {
		s.onLoad()
	}
	return nil
}

func (*generationSearch) InvalidateOnStorageChange() {}

func (s *generationSearch) IsStale() (bool, error) {
	return s.SnapshotStaleCheck()()
}

func (s *generationSearch) SnapshotStaleCheck() func() (bool, error) {
	s.checks++
	stale := s.stale
	return func() (bool, error) { return stale, nil }
}

func TestActiveGenerationRefresh(t *testing.T) {
	c := NewVectorIndexCache()
	defer c.Destroy()
	const key = "idx"
	old := &generationSearch{}
	old.onLoad = func() { c.InvalidateOnLogtail(key) }
	search := func(algo *generationSearch) {
		_, _, err := c.Search(nil, key, algo, nil, vectorindex.RuntimeConfig{})
		require.NoError(t, err)
	}
	search(old)
	require.Equal(t, 1, old.loads, "a logtail notification must not restart a load on the same snapshot")
	c.checkStale(true)
	c.checkStale(true)
	require.Equal(t, 1, old.checks, "an idle index should not be polled every ten seconds")
	old.stale = true
	search(old)
	c.checkStale(true)
	fresh := &generationSearch{}
	search(fresh)
	require.Equal(t, 1, fresh.loads, "reload without waiting for the TTL sweep")
}

func TestLogtailRetiresOnlyWarmOptedInEntry(t *testing.T) {
	c := NewVectorIndexCache()
	defer c.Destroy()
	for key, algo := range map[string]VectorIndexSearchIf{"live": &generationSearch{}, "other": &MockSearch{}} {
		_, _, err := c.Search(nil, key, algo, nil, vectorindex.RuntimeConfig{})
		require.NoError(t, err)
		value, ok := c.IndexMap.Load(key)
		require.True(t, ok)
		entry := value.(*VectorIndexSearch)
		entry.Mutex.RLock()
		c.InvalidateOnLogtail(key)
		entry.Mutex.RUnlock()
		require.Equal(t, key == "live", entry.stale.Load())
	}
	fresh := &generationSearch{}
	_, _, err := c.Search(nil, "live", fresh, nil, vectorindex.RuntimeConfig{})
	require.NoError(t, err)
	require.Equal(t, 1, fresh.loads)
}
