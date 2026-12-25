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

package hnsw

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/rand"

	usearch "github.com/unum-cloud/usearch/golang"
)

const (
	MaxIndexCapacity      = 100000
	shortMaxIndexCapacity = 1000
)

// PR CI runs with -short -race. Two indexes at the smaller capacity still
// exercise rollover, persistence, concurrent Add, and recall; non-short runs
// retain the original production-scale capacity.
func indexCapacityForBuildTest() int {
	if testing.Short() {
		return shortMaxIndexCapacity
	}
	return MaxIndexCapacity
}

func TestBuildMulti(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	ndim := 32
	nthread := 8
	indexCapacity := indexCapacityForBuildTest()
	total := 2 * indexCapacity
	nitem := total / nthread

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(ndim))}
	idxcfg.Usearch.Metric = usearch.L2sq
	//idxcfg.Usearch.Quantization = usearch.F32
	idxcfg.Usearch.Connectivity = 48 // default 16
	//idxcfg.Usearch.ExpansionAdd = 128   // default 128
	//idxcfg.Usearch.ExpansionSearch = 30 // default 64
	idxcfg.IndexCapacity = int64(indexCapacity)
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index",
		ThreadsSearch: int64(nthread),
		ThreadsBuild:  int64(nthread)}

	uid := fmt.Sprintf("%s:%d:%d", "localhost", 1, 0)
	build, err := NewHnswBuild[float32](sqlproc, uid, 1, idxcfg, tblcfg)

	require.Nil(t, err)
	defer build.Destroy()

	// fix the seek
	r := rand.New(rand.NewSource(99))

	// create sample date
	sample := make([][]float32, nitem*nthread)
	for i := 0; i < nthread*nitem; i++ {
		sample[i] = make([]float32, ndim)
		for j := 0; j < ndim; j++ {
			sample[i][j] = r.Float32()
		}
	}

	fmt.Printf("sample created\n")

	start := time.Now()

	var wg sync.WaitGroup
	for j := 0; j < nthread; j++ {
		wg.Add(1)
		go func(tid int) {
			defer wg.Done()

			for i := 0; i < nitem; i++ {
				key := tid*nitem + i
				err := build.Add(int64(key), sample[key])
				require.Nil(t, err)
			}
		}(j)
	}
	wg.Wait()

	end := time.Now()

	fmt.Printf("Build Time %f sec\n", end.Sub(start).Seconds())

	fmt.Printf("model built\n")
	_, err = build.PreparePersistence(time.Now().UnixMicro(), 0, true)
	require.Nil(t, err)
	indexes := build.GetIndexes()
	require.Len(t, indexes, 2)
	var indexed int64
	for _, idx := range indexes {
		indexed += idx.Len.Load()
	}
	require.Equal(t, int64(total), indexed)

	fmt.Printf("model search\n")
	// load index file and search
	search := NewHnswSearch[float32](idxcfg, tblcfg)
	defer search.Destroy()

	// test Contains with no indexes
	found, err := search.Contains(int64(nthread*nitem + 1))
	require.Nil(t, err)
	require.False(t, found)

	fmt.Printf("load model from files\n")
	// load index
	search.Indexes = make([]*HnswModel[float32], len(indexes))
	for i, idx := range indexes {
		sidx := &HnswModel[float32]{}
		sidx.Index, err = usearch.NewIndex(idxcfg.Usearch)
		require.Nil(t, err)

		err = sidx.Index.ChangeThreadsSearch(uint(search.ThreadsSearch))
		require.Nil(t, err)

		err = sidx.Index.Load(idx.Path)
		require.Nil(t, err)
		search.Indexes[i] = sidx
	}

	fmt.Println("start recall")
	start = time.Now()

	// check recall
	var failed atomic.Int64
	var wg2 sync.WaitGroup
	for j := 0; j < nthread; j++ {
		wg2.Add(1)
		go func(tid int) {
			defer wg2.Done()
			for i := 0; i < nitem; i++ {
				key := int64(tid*nitem + i)
				anykeys, distances, err := search.Search(sqlproc, sample[key], vectorindex.RuntimeConfig{Limit: 10})
				require.Nil(t, err)
				keys, ok := anykeys.([]int64)
				require.True(t, ok)
				_ = distances
				if keys[0] != key {
					failed.Add(1)
					found, err := search.Contains(key)
					require.Nil(t, err)
					require.True(t, found)
				}
			}
		}(j)
	}

	wg2.Wait()

	end = time.Now()
	elapsed := end.Sub(start).Seconds()
	fmt.Printf("Search Time %f sec, size = %d, rate = %f msec/row\n", elapsed, nthread*nitem, 1000*elapsed/float64(nthread*nitem))

	// test Contains false
	found, err = search.Contains(int64(nthread*nitem + 1))
	require.Nil(t, err)
	require.False(t, found)

	failedCnt := int(failed.Load())
	recall := float32(nthread*nitem-failedCnt) / float32(nthread*nitem)
	fmt.Printf("Recall %f\n", float32(nthread*nitem-failedCnt)/float32(nthread*nitem))
	require.True(t, (recall > 0.96))

}

func TestBuildIndex(t *testing.T) {
	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = 100
	//tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	idx, err := NewHnswModelForBuild[float32]("abc-0", idxcfg, 1, MaxIndexCapacity, 0, "")
	require.Nil(t, err)

	empty, err := idx.Empty()
	require.Nil(t, err)
	require.Equal(t, empty, true)

	full, err := idx.Full()
	require.Nil(t, err)
	require.Equal(t, full, false)

	err = idx.Destroy()
	require.Nil(t, err)
}

func TestBuildSingleThreadF32(t *testing.T) {
	runBuildSingleThread[float32](t)
}

func TestBuildSingleThreadF64(t *testing.T) {
	runBuildSingleThread[float64](t)
}

func runBuildSingleThread[T types.RealNumbers](t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	ndim := 32
	nthread := 2
	nitem := indexCapacityForBuildTest()

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(ndim))}
	idxcfg.Usearch.Metric = usearch.L2sq

	var f T
	switch any(f).(type) {
	case float32:
		idxcfg.Usearch.Quantization = usearch.F32
	case float64:
		idxcfg.Usearch.Quantization = usearch.F64
	}

	idxcfg.Usearch.Connectivity = 48    // default 16
	idxcfg.Usearch.ExpansionAdd = 128   // default 128
	idxcfg.Usearch.ExpansionSearch = 30 // default 64
	idxcfg.IndexCapacity = int64(nitem)
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index",
		ThreadsSearch: 0,
		ThreadsBuild:  1}

	uid := fmt.Sprintf("%s:%d:%d", "localhost", 1, 0)
	build, err := NewHnswBuild[T](sqlproc, uid, 1, idxcfg, tblcfg)
	require.Nil(t, err)
	defer build.Destroy()

	// fix the seek
	r := rand.New(rand.NewSource(99))

	// create sample date
	sample := make([][]T, nitem*nthread)
	for i := 0; i < nthread*nitem; i++ {
		sample[i] = make([]T, ndim)
		for j := 0; j < ndim; j++ {
			sample[i][j] = T(r.Float32())
		}
	}

	fmt.Printf("sample created\n")
	var wg sync.WaitGroup
	for j := 0; j < nthread; j++ {
		wg.Add(1)
		go func(tid int) {
			defer wg.Done()

			for i := 0; i < nitem; i++ {
				key := tid*nitem + i
				err := build.Add(int64(key), sample[key])
				require.Nil(t, err)
			}
		}(j)
	}
	wg.Wait()

	fmt.Printf("model built\n")
	sqls, err := build.PreparePersistence(time.Now().UnixMicro(), 0, true)
	require.Nil(t, err)
	require.Len(t, sqls, 1)
	//fmt.Println(sqls[0])
	//fmt.Println(sqls[2])

	indexes := build.GetIndexes()
	require.Equal(t, 2, len(indexes))

	/*
		for _, idx := range indexes {
			fi, err := os.Stat(idx.Path)
			require.Nil(t, err)
			filesz := fi.Size()
			fmt.Printf("file %s size = %d\n", idx.Path, filesz)
		}
	*/

	fmt.Printf("model search\n")
	// load index file and search
	search := NewHnswSearch[T](idxcfg, tblcfg)
	defer search.Destroy()

	fmt.Printf("threads search %d\n", search.ThreadsSearch)
	// test Contains with no indexes
	found, err := search.Contains(int64(nthread*nitem + 1))
	require.Nil(t, err)
	require.False(t, found)

	fmt.Printf("load model from files\n")
	// load index
	search.Indexes = make([]*HnswModel[T], len(indexes))
	for i, idx := range indexes {
		sidx := &HnswModel[T]{}
		sidx.Index, err = usearch.NewIndex(idxcfg.Usearch)
		require.Nil(t, err)

		err = sidx.Index.ChangeThreadsSearch(uint(search.ThreadsSearch))
		require.Nil(t, err)

		err = sidx.Index.Load(idx.Path)
		require.Nil(t, err)
		search.Indexes[i] = sidx

		slen, err := sidx.Index.Len()
		require.Nil(t, err)
		require.Equal(t, nitem, int(slen))
	}

	fmt.Println("start recall")
	// check recall
	var failed atomic.Int64
	var wg2 sync.WaitGroup
	for j := 0; j < nthread; j++ {
		wg2.Add(1)
		go func(tid int) {
			defer wg2.Done()
			for i := 0; i < nitem; i++ {
				key := int64(tid*nitem + i)
				anykeys, distances, err := search.Search(sqlproc, sample[key], vectorindex.RuntimeConfig{Limit: 10})
				require.Nil(t, err)
				keys, ok := anykeys.([]int64)
				require.True(t, ok)
				_ = distances
				if keys[0] != key {
					failed.Add(1)
					found, err := search.Contains(key)
					require.Nil(t, err)
					require.True(t, found)
				}
			}
		}(j)
	}

	wg2.Wait()

	// test Contains false
	found, err = search.Contains(int64(nthread*nitem + 1))
	require.Nil(t, err)
	require.False(t, found)

	recall := float32(nthread*nitem-int(failed.Load())) / float32(nthread*nitem)
	fmt.Printf("Recall %f\n", float32(nthread*nitem-int(failed.Load()))/float32(nthread*nitem))
	require.True(t, (recall > 0.96))

}

// TestBuildMultiWorker exercises NewHnswBuild with nworker > 1, where the
// per-build thread count is derived from GetConcurrencyForBuild / nworker
// (the multi-database-worker branch) rather than the single-worker path.
func TestBuildMultiWorker(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	ndim := 8
	nitem := 100

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(ndim))}
	idxcfg.Usearch.Metric = usearch.L2sq
	idxcfg.IndexCapacity = MaxIndexCapacity
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index",
		ThreadsSearch: 4,
		ThreadsBuild:  4}

	uid := fmt.Sprintf("%s:%d:%d", "localhost", 1, 0)
	// nworker = 2 selects the GetConcurrencyForBuild / nworker branch
	build, err := NewHnswBuild[float32](sqlproc, uid, 2, idxcfg, tblcfg)
	require.Nil(t, err)
	defer build.Destroy()

	r := rand.New(rand.NewSource(99))
	for i := 0; i < nitem; i++ {
		vec := make([]float32, ndim)
		for j := 0; j < ndim; j++ {
			vec[j] = r.Float32()
		}
		err := build.Add(int64(i), vec)
		require.Nil(t, err)
	}

	sqls, err := build.PreparePersistence(time.Now().UnixMicro(), 0, true)
	require.Nil(t, err)
	require.True(t, len(sqls) > 0)
}

// TestBuildMultiWorkerLastItemError is a regression for the worker-error-loss bug
// that multi-threaded build re-enables. Add() only polls for an earlier worker error
// before enqueueing, so when a worker fails on the LAST queued vector that Add() has
// already returned nil. Finalization (CloseAndWait/ToInsertSql) must drain and return
// that error instead of finalizing the build as if it had succeeded.
func TestBuildMultiWorkerLastItemError(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	ndim := 8
	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(ndim))}
	idxcfg.Usearch.Metric = usearch.L2sq
	idxcfg.IndexCapacity = MaxIndexCapacity
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index",
		ThreadsSearch: 4, ThreadsBuild: 4}

	uid := fmt.Sprintf("%s:%d:%d", "localhost", 1, 0)
	// nworker = 1 with ThreadsBuild = 4 selects the multi-threaded build path.
	build, err := NewHnswBuild[float32](sqlproc, uid, 1, idxcfg, tblcfg)
	require.Nil(t, err)
	require.Greater(t, build.nthread, 1, "test needs the multi-threaded build path")
	defer build.Destroy()

	r := rand.New(rand.NewSource(7))
	for i := 0; i < 64; i++ {
		vec := make([]float32, ndim)
		for j := range vec {
			vec[j] = r.Float32()
		}
		require.Nil(t, build.Add(int64(i), vec))
	}

	// The last vector has the wrong dimension; the worker fails on it. Add() may well
	// return nil here (the item is enqueued before any worker touches it) — that is
	// exactly the scenario where the error would otherwise be lost.
	bad := make([]float32, ndim+1)
	_ = build.Add(int64(64), bad)

	_, err = build.PreparePersistence(time.Now().UnixMicro(), 0, true)
	require.NotNil(t, err, "worker error on the last queued vector must surface at finalization")
	require.Contains(t, err.Error(), "dimension not match")
}

// A rollover must drain every assigned Add before saving and destroying
// the model, even when many workers hit the boundary together.
func TestBuildMultiWorkerRollover(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	ndim := 8
	nitem := 1000
	capacity := int64(20) // small -> force many concurrent rollovers

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(uint(ndim))}
	idxcfg.Usearch.Metric = usearch.L2sq
	idxcfg.IndexCapacity = capacity
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index",
		ThreadsSearch: 8, ThreadsBuild: 8}

	uid := fmt.Sprintf("%s:%d:%d", "localhost", 1, 0)
	build, err := NewHnswBuild[float32](sqlproc, uid, 1, idxcfg, tblcfg)
	require.Nil(t, err)
	require.Greater(t, build.nthread, 1, "test needs the multi-threaded build path")
	defer build.Destroy()

	r := rand.New(rand.NewSource(11))
	for i := 0; i < nitem; i++ {
		vec := make([]float32, ndim)
		for j := range vec {
			vec[j] = r.Float32()
		}
		require.Nil(t, build.Add(int64(i), vec))
	}

	sqls, err := build.PreparePersistence(time.Now().UnixMicro(), 0, true)
	require.Nil(t, err)
	require.True(t, len(sqls) > 0)

	// All adds survived: the per-index add counters sum to nitem, and rollover created
	// exactly ceil(nitem/capacity) indexes (none was destroyed mid-flight).
	var total int64
	for _, idx := range build.indexes {
		total += idx.Len.Load()
	}
	require.Equal(t, int64(nitem), total)
	require.Equal(t, (nitem+int(capacity)-1)/int(capacity), len(build.indexes))
}

// A failed save must leave only the original model for Destroy. In particular,
// no worker may allocate the next native index while its predecessor is live.
func TestBuildRolloverSaveFailure(t *testing.T) {
	for _, threads := range []int64{1, 8} {
		t.Run(fmt.Sprint(threads), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			cfg := vectorindex.IndexConfig{Usearch: usearch.DefaultConfig(4), IndexCapacity: 4}
			build, err := NewHnswBuild[float32](sqlexec.NewSqlProcess(proc), "test", 1, cfg, vectorindex.IndexTableConfig{ThreadsBuild: threads})
			require.NoError(t, err)
			build.tmpDir = t.TempDir()
			defer build.Destroy()

			fail := errors.New("rollover checksum failed")
			old := saveToFileCheckSum
			defer func() { saveToFileCheckSum = old }()
			saveToFileCheckSum = func(string) (string, error) { return "", fail }

			for i := range 12 {
				err = build.Add(int64(i), []float32{1, 2, 3, float32(i)})
				if err != nil {
					break
				}
			}
			waitErr := build.CloseAndWait()
			require.ErrorIs(t, errors.Join(err, waitErr), fail)
			require.Len(t, build.indexes, 1)
			first := build.indexes[0]
			require.NotNil(t, first.Index)
			require.EqualValues(t, 4, first.Len.Load())
			_ = build.Destroy()
			require.Nil(t, first.Index)
			files, err := os.ReadDir(build.tmpDir)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

// Cancellation during serialization must not start a new reservation or
// leave workers waiting on the rollover.
func TestBuildRolloverCancellation(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	ctx, cancel := context.WithCancelCause(proc.Ctx)
	defer cancel(nil)
	proc.Ctx = ctx
	cfg := vectorindex.IndexConfig{Usearch: usearch.DefaultConfig(4), IndexCapacity: 4}
	build, err := NewHnswBuild[float32](sqlexec.NewSqlProcess(proc), "test", 1, cfg, vectorindex.IndexTableConfig{ThreadsBuild: 8})
	require.NoError(t, err)
	fail := errors.New("cancel rollover")
	old := saveToFileCheckSum
	defer func() { saveToFileCheckSum = old }()
	defer build.Destroy()
	saveToFileCheckSum = func(path string) (string, error) {
		cancel(fail)
		return old(path)
	}
	for i := range 32 {
		if err := build.Add(int64(i), []float32{1, 2, 3, float32(i)}); err != nil {
			break
		}
	}
	require.ErrorIs(t, build.CloseAndWait(), fail)
	require.Len(t, build.indexes, 1)
	require.Nil(t, build.indexes[0].Index)
	path := build.indexes[0].Path
	require.FileExists(t, path)
	require.ErrorIs(t, build.Destroy(), fail)
	require.NoFileExists(t, path)
}
