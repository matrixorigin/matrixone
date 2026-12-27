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
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"testing"
	"time"

	"github.com/golang/mock/gomock"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/indexfile"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"

	usearch "github.com/unum-cloud/usearch/golang"
)

// TestSaveToFileNoFDLeak covers #25630: SaveToFile creates a temp file via os.CreateTemp but
// must not leak the returned file descriptor. GC is disabled so a leaked *os.File is not closed
// by its finalizer, making the leak observable as a growing open-fd count.
func TestSaveToFileNoFDLeak(t *testing.T) {
	// /dev/fd lists the current process's open descriptors on both Linux (symlink to
	// /proc/self/fd) and macOS; skip anywhere it is unavailable. Use Readdirnames (not
	// os.ReadDir) so we don't fstat each fd entry — stat-ing the directory's own transient
	// fd fails on macOS. The open /dev/fd handle itself is counted, but cancels out of the
	// before/after delta.
	countFDs := func() (int, error) {
		f, err := os.Open("/dev/fd")
		if err != nil {
			return 0, err
		}
		defer f.Close()
		names, err := f.Readdirnames(-1)
		if err != nil {
			return 0, err
		}
		return len(names), nil
	}
	if _, err := countFDs(); err != nil {
		t.Skipf("/dev/fd unavailable on this platform: %v", err)
	}

	// Disable GC so leaked file descriptors are NOT reclaimed by *os.File finalizers.
	oldGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(oldGC)

	saveOnce := func() {
		idxcfg := usearch.DefaultConfig(3)
		idxcfg.Metric = usearch.L2sq
		uidx, err := usearch.NewIndex(idxcfg)
		require.NoError(t, err)
		require.NoError(t, uidx.Reserve(1))
		require.NoError(t, uidx.Add(usearch.Key(0), []float32{1, 2, 3}))

		model := &HnswModel[float32]{Index: uidx}
		model.Dirty.Store(true)
		require.NoError(t, model.SaveToFile())
		// SaveToFile destroyed the in-memory index and wrote model.Path; drop the temp file
		// so disk/inode churn doesn't confound the fd measurement.
		if model.Path != "" {
			require.NoError(t, os.Remove(model.Path))
		}
	}

	// Warm up once so first-time allocations don't skew the baseline.
	saveOnce()

	before, err := countFDs()
	require.NoError(t, err)

	const n = 20
	for i := 0; i < n; i++ {
		saveOnce()
	}

	after, err := countFDs()
	require.NoError(t, err)

	// Before the fix each SaveToFile leaked exactly one fd (the CreateTemp handle), so the
	// delta would be ~20. Allow a small slack for unrelated runtime fd churn.
	require.LessOrEqualf(t, after-before, 2,
		"SaveToFile leaked file descriptors: before=%d after=%d (expected ~0, pre-fix ~%d)", before, after, n)
}

// TestSaveToFileCleanupOnError covers #25630's failure path: when a step after the temp file is
// created fails (CheckSum here, forced via the injectable saveToFileCheckSum hook), SaveToFile
// must remove the temp file (no orphan) via the deferred cleanup and leave idx.Path unset.
func TestSaveToFileCleanupOnError(t *testing.T) {
	orig := saveToFileCheckSum
	defer func() { saveToFileCheckSum = orig }()
	saveToFileCheckSum = func(string) (string, error) {
		return "", moerr.NewInternalErrorNoCtx("mock checksum failure")
	}

	before := len(hnswTempFiles())

	idxcfg := usearch.DefaultConfig(3)
	idxcfg.Metric = usearch.L2sq
	uidx, err := usearch.NewIndex(idxcfg)
	require.NoError(t, err)
	require.NoError(t, uidx.Reserve(1))
	require.NoError(t, uidx.Add(usearch.Key(0), []float32{1, 2, 3}))

	model := &HnswModel[float32]{Index: uidx}
	model.Dirty.Store(true)

	err = model.SaveToFile()
	require.Error(t, err, "SaveToFile must propagate the checksum failure")
	require.Empty(t, model.Path, "Path must stay unset on failure")
	require.Equal(t, before, len(hnswTempFiles()), "SaveToFile orphaned a temp file on the error path")

	// the save failed before Destroy, so the index is still live — clean it up.
	if model.Index != nil {
		require.NoError(t, model.Index.Destroy())
	}
}

// give blob
func mock_runSql_streaming_error(
	ctx context.Context,
	sqlproc *sqlexec.SqlProcess,
	sql string,
	ch chan executor.Result,
	err_chan chan error,
) (executor.Result, error) {

	defer func() {
		err_chan <- moerr.NewInternalErrorNoCtx("mock_runSql_streaming_error")
		time.Sleep(10 * time.Millisecond)
	}()
	return executor.Result{}, moerr.NewInternalErrorNoCtx("mock_runSql_streaming_error")
}

func TestModelStreamError(t *testing.T) {
	var err error

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	// stub runSql function
	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming_error

	models, _, err := LoadMetadata[float32](sqlproc, "db", "meta")
	require.Nil(t, err)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	require.Equal(t, len(models), 1)
	idx := models[0]
	defer idx.Destroy()

	before := hnswTempFiles()

	// load from file
	err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, false)
	fmt.Printf("err %v\n", err)
	require.NotNil(t, err)

	after := hnswTempFiles()
	require.Equal(t, len(before), len(after),
		"temp file leaked after LoadIndex streaming error (view=false)")

	// load from memory
	// view == false
	err = idx.LoadIndexFromBuffer(sqlproc, idxcfg, tblcfg, 0, false)
	fmt.Printf("err %v\n", err)
	require.NotNil(t, err)

	// error from mock_runSql_streaming_error
	before = hnswTempFiles()
	err = idx.LoadIndexFromBuffer(sqlproc, idxcfg, tblcfg, 0, true)
	fmt.Printf("err %v\n", err)
	require.NotNil(t, err)

	after = hnswTempFiles()
	require.Equal(t, len(before), len(after),
		"temp file leaked after LoadIndexFromBuffer streaming error")
}

func TestHnswWaitsPreserveCancellationCause(t *testing.T) {
	newSQLProcess := func(t *testing.T) *sqlexec.SqlProcess {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		proc.BuildPipelineContext(context.Background())
		t.Cleanup(func() {
			proc.Cancel(nil)
		})
		return sqlexec.NewSqlProcess(proc)
	}

	t.Run("load chunk observes pipeline cancellation", func(t *testing.T) {
		sqlproc := newSQLProcess(t)
		sqlproc.Proc.Cancel(context.Canceled)

		model := new(HnswModel[float32])
		_, err := model.loadChunk(
			context.Background(),
			sqlproc,
			make(chan executor.Result),
			make(chan error),
			nil,
		)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("load chunk preserves nested stream cause", func(t *testing.T) {
		sqlproc := newSQLProcess(t)
		streamCause := errors.New("stream stopped")
		streamCtx, cancel := context.WithCancelCause(context.Background())
		cancel(streamCause)

		model := new(HnswModel[float32])
		_, err := model.loadChunk(
			streamCtx,
			sqlproc,
			make(chan executor.Result),
			make(chan error),
			nil,
		)
		require.ErrorIs(t, err, streamCause)
	})

	t.Run("build worker observes pipeline cancellation", func(t *testing.T) {
		sqlproc := newSQLProcess(t)
		sqlproc.Proc.Cancel(context.Canceled)

		build := &HnswBuild[float32]{add_chan: make(chan AddItem[float32])}
		_, err := build.addFromChannel(sqlproc)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func doModelSearchTest[T types.RealNumbers](t *testing.T, idx *HnswModel[T], key uint64, v []T) {
	keys, distances, err := idx.Search(v, 4)
	require.Nil(t, err)
	require.Equal(t, len(keys), 4)
	require.Equal(t, keys[0], key)
	require.Equal(t, distances[0], T(0))
	fmt.Printf("%v %v\n", keys, distances)

}

func TestModelFromBuffer(t *testing.T) {
	var err error
	view := true
	fp32a := []float32{0, 1, 2}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	// stub runSql function
	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming

	models, _, err := LoadMetadata[float32](sqlproc, "db", "meta")
	require.Nil(t, err)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	require.Equal(t, len(models), 1)
	idx := models[0]
	defer idx.Destroy()

	err = idx.LoadIndexFromBuffer(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	// double LoadIndex
	err = idx.LoadIndexFromBuffer(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	doModelSearchTest[float32](t, idx, 0, fp32a)

	err = idx.Unload()
	require.NotNil(t, err)

	err = idx.Add(int64(0), fp32a)
	require.NotNil(t, err)

	err = idx.AddWithoutIncr(int64(0), fp32a)
	require.NotNil(t, err)

	err = idx.Remove(int64(0))
	require.NotNil(t, err)
}

func TestModelFromFileViewTrue(t *testing.T) {
	var err error
	view := true
	fp32a := []float32{0, 1, 2}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	// stub runSql function
	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming

	models, _, err := LoadMetadata[float32](sqlproc, "db", "meta")
	require.Nil(t, err)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	require.Equal(t, len(models), 1)
	idx := models[0]
	defer idx.Destroy()

	err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	// double LoadIndex
	err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	doModelSearchTest[float32](t, idx, 0, fp32a)

	err = idx.Unload()
	require.NotNil(t, err)

	err = idx.Add(int64(0), fp32a)
	require.NotNil(t, err)

	err = idx.AddWithoutIncr(int64(0), fp32a)
	require.NotNil(t, err)

	err = idx.Remove(int64(0))
	require.NotNil(t, err)
}

func TestModel(t *testing.T) {
	var err error
	view := false
	fp32a := []float32{0, 1, 2}
	v1000 := []float32{1000, 2000, 3000}

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	// stub runSql function
	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming

	models, _, err := LoadMetadata[float32](sqlproc, "db", "meta")
	require.Nil(t, err)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3), IndexCapacity: 1024}
	idxcfg.Usearch.Metric = usearch.L2sq
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src", MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	require.Equal(t, len(models), 1)
	idx := models[0]
	defer idx.Destroy()

	err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	// double LoadIndex
	err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	doModelSearchTest[float32](t, idx, 0, fp32a)

	require.Equal(t, idx.Dirty.Load(), false)

	err = idx.Unload()
	require.Nil(t, err)

	idx.Headroom = 10
	err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	doModelSearchTest[float32](t, idx, 0, fp32a)

	var found bool
	found, err = idx.Contains(0)
	require.Nil(t, err)
	require.Equal(t, found, true)

	found, err = idx.Contains(1000)
	require.Nil(t, err)
	require.Equal(t, found, false)

	key := int64(1000)
	v := v1000
	full := false
	empty := false

	for i := 0; i < 10; i++ {
		full, err = idx.Full()
		require.Nil(t, err)
		require.Equal(t, full, false)

		empty, err = idx.Empty()
		require.Nil(t, err)
		require.Equal(t, empty, false)

		err = idx.Add(int64(key), v)
		require.Nil(t, err)

		require.Equal(t, idx.Dirty.Load(), true)

		err = idx.Unload()
		require.Nil(t, err)

		err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, view)
		require.Nil(t, err)

		doModelSearchTest[float32](t, idx, uint64(key), v)

		key += 1
		v[0] += 1
	}

	// reset vector to [1000, 2000, 3000]
	key = int64(1000)
	v[0] = 1000

	for i := 0; i < 10; i++ {
		err = idx.Remove(key)
		require.Nil(t, err)
		key += 1
	}

	deletesqls, err := idx.ToDeleteSql(tblcfg)
	require.Nil(t, err)

	fmt.Printf("%v\n", deletesqls)

	// ToSql will release the index so index is nil
	err = idx.PreparePersistence()
	require.NoError(t, err)

	// unload with nil index will output error
	err = idx.Unload()
	require.NotNil(t, err)

	// load again
	err = idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, view)
	require.Nil(t, err)

	key = int64(1000)
	for i := 0; i < 10; i++ {
		found, err = idx.Contains(key)
		require.Nil(t, err)
		require.Equal(t, found, false)
		key += 1
	}

}

// A model file is written through the index-file layer under the model id, with the MD5 its
// metadata row records, byte for byte.
func TestModelWriteIndexFile(t *testing.T) {
	old := writeIndexFile
	t.Cleanup(func() { writeIndexFile = old })
	for _, tc := range []struct{ name, id, file string }{
		{"plain", "model-id", "model.bin"},
		{"quoted ID", "model'\\id", "model.bin"},
		{"quoted path", "model-id", "model'\\file.bin"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tc.file)
			data := []byte{0, 255, '\'', '\\', 0}
			require.NoError(t, os.WriteFile(path, data, 0600))
			model := HnswModel[float32]{Id: tc.id, Path: path}
			require.NoError(t, model.PreparePersistence())
			tblcfg := vectorindex.IndexTableConfig{DbName: "db", IndexTable: "store"}
			ran := 0
			writeIndexFile = func(_ *sqlexec.SqlProcess, _ *indexfile.Files, _ client.TxnOperator, ref indexfile.Ref,
				src io.Reader, _ string, run func(sql string) error) (int64, error) {
				require.Equal(t, indexfile.Ref{DB: "db", Table: "store", IndexID: tc.id, Tag: int64(vectorindex.Tag_ModelChunk),
					Size: int64(len(data)), Checksum: vectorindex.CheckSumFromBuffer(data)}, ref)
				got, err := io.ReadAll(src)
				require.NoError(t, err)
				require.Equal(t, data, got)
				require.NoError(t, run("x"))
				return int64(len(got)), nil
			}
			run := func(string) error { ran++; return nil }
			require.NoError(t, model.WriteIndexFile(sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), "", nil, 0, nil)), nil, tblcfg, nil, run))
			require.Equal(t, 1, ran)

			writeIndexFile = func(*sqlexec.SqlProcess, *indexfile.Files, client.TxnOperator, indexfile.Ref, io.Reader, string, func(string) error) (int64, error) {
				return 1, nil
			}
			require.ErrorContains(t, model.WriteIndexFile(sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), "", nil, 0, nil)), nil, tblcfg, nil, run), "wrote 1 bytes")
		})
	}

	empty := HnswModel[float32]{Id: "empty"}
	require.NoError(t, empty.WriteIndexFile(nil, nil, vectorindex.IndexTableConfig{}, nil, nil), "a model with no file writes nothing")

	// The layer inserts the chunk rows from the file in the caller's transaction.
	writeIndexFile = old
	path := filepath.Join(t.TempDir(), "model.bin")
	require.NoError(t, os.WriteFile(path, []byte("model bytes"), 0600))
	model := HnswModel[float32]{Id: "m", Path: path, TmpDir: t.TempDir()}
	require.NoError(t, model.PreparePersistence())
	var sqls []string
	sqlproc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()))
	require.NoError(t, model.WriteIndexFile(sqlproc, nil, vectorindex.IndexTableConfig{DbName: "db", IndexTable: "store"}, mockTxnOperator{},
		func(sql string) error { sqls = append(sqls, sql); return nil }))
	require.Len(t, sqls, 1)
	require.Contains(t, sqls[0], "INSERT INTO `db`.`store`")
	require.Contains(t, sqls[0], indexfile.FuncName+"(")
}

// Without a storage engine, or without a cache when one is required, a model is not read
// through the layer.
func TestOpenIndexFileWithoutEngine(t *testing.T) {
	bg := sqlexec.NewSqlProcessWithContext(sqlexec.NewSqlContext(t.Context(), "", nil, 0, nil))
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()))
	eng := mock_frontend.NewMockEngine(gomock.NewController(t))
	for _, tc := range []struct {
		sqlproc *sqlexec.SqlProcess
		files   *indexfile.Files
		cached  bool
	}{
		{bg, nil, false},
		{proc, nil, false},
		{bg, &indexfile.Files{Engine: eng}, true},
	} {
		f, err := openIndexFile(tc.sqlproc, tc.files, indexfile.Ref{}, "", tc.cached)
		require.NoError(t, err)
		require.Nil(t, f)
	}
}

type fakeIndexFile struct {
	f                           *os.File
	keeps, releases, superseded int
	closed                      bool
}

func (f *fakeIndexFile) FDPath() string { return fmt.Sprintf("/dev/fd/%d", f.f.Fd()) }
func (f *fakeIndexFile) Keep() *fileservice.IndexFileHold {
	f.keeps++
	return fileservice.NewIndexFileHold(func(used bool) {
		if used {
			f.releases++
		} else {
			f.superseded++
		}
	})
}
func (f *fakeIndexFile) Close() error {
	f.closed = true
	return f.f.Close()
}

// A model read through the index-file layer is loaded from the open file with the layer's
// verification only. A mapped model keeps the hold on the cache entry until Destroy.
func TestModelLoadThroughIndexFile(t *testing.T) {
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	cfg.Usearch.Metric = usearch.L2sq
	built, err := NewHnswModelForBuild[float32]("model", cfg, 1, 16, 0, t.TempDir())
	require.NoError(t, err)
	defer built.Destroy()
	require.NoError(t, built.Add(7, []float32{1, 2, 3}))
	require.NoError(t, built.PreparePersistence())
	require.NotZero(t, built.FileSize)

	sqlproc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()))
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", IndexTable: "store"}
	old := openIndexFile
	t.Cleanup(func() { openIndexFile = old })
	var fake *fakeIndexFile
	var opened indexfile.Ref
	var openedFiles *indexfile.Files
	var cachedOnly bool
	openIndexFile = func(_ *sqlexec.SqlProcess, files *indexfile.Files, ref indexfile.Ref, _ string, cached bool) (indexFile, error) {
		f, err := os.Open(built.Path)
		require.NoError(t, err)
		opened, openedFiles, cachedOnly, fake = ref, files, cached, &fakeIndexFile{f: f}
		return fake, nil
	}

	idx := &HnswModel[float32]{Id: "model", FileSize: built.FileSize, Checksum: "not the md5"}
	require.NoError(t, idx.LoadIndexFromBuffer(sqlproc, cfg, tblcfg, 1, true))
	require.Equal(t, idx.indexFileRef(tblcfg), opened)
	require.True(t, fake.closed)
	require.Empty(t, idx.Path)
	keys, _, err := idx.Search([]float32{1, 2, 3}, 1)
	require.NoError(t, err)
	require.Equal(t, []usearch.Key{7}, keys)
	require.Equal(t, 1, fake.keeps)
	require.Zero(t, fake.releases, "the mapped model holds its file")
	require.NoError(t, idx.Destroy())
	require.Equal(t, 1, fake.releases)
	require.False(t, cachedOnly, "a search reads without a cache too")

	// A model loaded to be updated, as a sync loads it, reads through the files it was given,
	// only with a cache, copies the file and holds nothing.
	files := &indexfile.Files{}
	idx = &HnswModel[float32]{Id: "model", FileSize: built.FileSize, Checksum: "not the md5", files: files}
	require.NoError(t, idx.LoadIndex(sqlproc, cfg, tblcfg, 1, false))
	require.Same(t, files, openedFiles)
	require.True(t, cachedOnly)
	require.True(t, fake.closed)
	require.Zero(t, fake.keeps)
	require.Empty(t, idx.Path)
	keys, _, err = idx.Search([]float32{1, 2, 3}, 1)
	require.NoError(t, err)
	require.Equal(t, []usearch.Key{7}, keys)
	require.NoError(t, idx.Destroy())

	// A load that fails after the file opened keeps no hold, so a retry does not leak one.
	junk := filepath.Join(t.TempDir(), "junk")
	require.NoError(t, os.WriteFile(junk, []byte("not a model"), 0600))
	openIndexFile = func(*sqlexec.SqlProcess, *indexfile.Files, indexfile.Ref, string, bool) (indexFile, error) {
		f, err := os.Open(junk)
		require.NoError(t, err)
		fake = &fakeIndexFile{f: f}
		return fake, nil
	}
	bad := &HnswModel[float32]{Id: "model", FileSize: 11}
	require.Error(t, bad.LoadIndexFromBuffer(sqlproc, cfg, tblcfg, 1, true))
	require.Zero(t, fake.keeps)
	require.True(t, fake.closed)
	require.NoError(t, bad.Destroy())

	fail := errors.New("open failed")
	openIndexFile = func(*sqlexec.SqlProcess, *indexfile.Files, indexfile.Ref, string, bool) (indexFile, error) {
		return nil, fail
	}
	idx = &HnswModel[float32]{Id: "model", FileSize: built.FileSize, Checksum: built.Checksum}
	require.ErrorIs(t, idx.LoadIndexFromBuffer(sqlproc, cfg, tblcfg, 1, true), fail)
	require.ErrorIs(t, idx.LoadIndex(sqlproc, cfg, tblcfg, 1, false), fail)
	require.Nil(t, idx.Index)
}

// A search the cache evicts because a newer generation replaced it releases its models' holds
// as superseded; any other eviction releases them as a use.
func TestSearchReleasesSupersededModels(t *testing.T) {
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	cfg.Usearch.Metric = usearch.L2sq
	built, err := NewHnswModelForBuild[float32]("model", cfg, 1, 16, 0, t.TempDir())
	require.NoError(t, err)
	defer built.Destroy()
	require.NoError(t, built.Add(7, []float32{1, 2, 3}))
	require.NoError(t, built.PreparePersistence())

	sqlproc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()))
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", IndexTable: "store"}
	old := openIndexFile
	t.Cleanup(func() { openIndexFile = old })
	var fake *fakeIndexFile
	openIndexFile = func(*sqlexec.SqlProcess, *indexfile.Files, indexfile.Ref, string, bool) (indexFile, error) {
		f, err := os.Open(built.Path)
		require.NoError(t, err)
		fake = &fakeIndexFile{f: f}
		return fake, nil
	}
	for _, reason := range []string{veccache.ReasonGenerationChanged, "ttl_expired", ""} {
		s := NewHnswSearch[float32](cfg, tblcfg)
		s.Indexes = []*HnswModel[float32]{{Id: "model", FileSize: built.FileSize, Checksum: built.Checksum}}
		_, err := s.LoadIndex(sqlproc, s.Indexes)
		require.NoError(t, err)
		if reason != "" {
			s.OnCacheInvalidated(reason)
		}
		s.Destroy()
		if reason == veccache.ReasonGenerationChanged {
			require.Equal(t, 1, fake.superseded, reason)
			require.Zero(t, fake.releases, reason)
		} else {
			require.Equal(t, 1, fake.releases, reason)
			require.Zero(t, fake.superseded, reason)
		}
	}

	// A cache retry reuses the search for the next generation: once that generation is
	// destroyed for another reason, its holds are released as a use.
	s := NewHnswSearch[float32](cfg, tblcfg)
	s.Indexes = []*HnswModel[float32]{{Id: "model", FileSize: built.FileSize, Checksum: built.Checksum}}
	_, err = s.LoadIndex(sqlproc, s.Indexes)
	require.NoError(t, err)
	s.OnCacheInvalidated(veccache.ReasonGenerationChanged)
	s.Destroy()
	require.Equal(t, 1, fake.superseded)
	s.Indexes = []*HnswModel[float32]{{Id: "model", FileSize: built.FileSize, Checksum: built.Checksum}}
	_, err = s.LoadIndex(sqlproc, s.Indexes)
	require.NoError(t, err)
	s.OnCacheInvalidated("ttl_expired")
	s.Destroy()
	require.Equal(t, 1, fake.releases)
	require.Zero(t, fake.superseded)
}

func TestModelNil(t *testing.T) {

	var err error

	idx := HnswModel[float32]{}
	err = idx.SaveToFile()
	require.Nil(t, err)

	err = idx.PreparePersistence()
	require.NoError(t, err)
	require.Zero(t, idx.FileSize)

	_, err = idx.Empty()
	require.NotNil(t, err)

	_, err = idx.Full()
	require.NotNil(t, err)

	err = idx.Add(0, nil)
	require.NotNil(t, err)

	err = idx.Remove(0)
	require.NotNil(t, err)

	_, err = idx.Contains(0)
	require.NotNil(t, err)

	err = idx.Unload()
	require.NotNil(t, err)

	_, _, err = idx.Search(nil, 0)
	require.NotNil(t, err)

}

// mock that sends error to error_chan first, then sends data to stream_chan
// after context cancellation, so the drain loop has data to drain.
func mock_runSql_streaming_drain(
	ctx context.Context,
	sqlproc *sqlexec.SqlProcess,
	sql string,
	ch chan executor.Result,
	err_chan chan error,
) (executor.Result, error) {
	proc := sqlproc.Proc
	// Send error immediately — loadChunk will pick it up.
	err_chan <- moerr.NewInternalErrorNoCtx("drain test error")
	// Wait for context cancellation (main loop calls cancel(err)).
	<-ctx.Done()
	// Send data that must be drained by the caller.
	ch <- executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{makeIndexBatch(proc)}}
	return executor.Result{}, nil
}

// hnswTempFiles returns paths matching the temp file pattern used by
// LoadIndex/LoadIndexFromBuffer (os.CreateTemp("", "hnsw")).
func hnswTempFiles() []string {
	matches, _ := filepath.Glob(filepath.Join(os.TempDir(), "hnsw*"))
	return matches
}

// TestNewHnswModelForBuild covers NewHnswModelForBuild + initIndex (lines 66-112).
func TestNewHnswModelForBuild(t *testing.T) {
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	cfg.Usearch.Metric = usearch.L2sq

	idx, err := NewHnswModelForBuild[float32]("build-test", cfg, 1, 64, 0, "")
	require.NoError(t, err)
	require.NotNil(t, idx.Index)
	defer idx.Destroy()

	require.Equal(t, "build-test", idx.Id)
	require.Equal(t, uint(1), idx.NThread)
	require.Equal(t, uint(64), idx.MaxCapacity)

	empty, err := idx.Empty()
	require.NoError(t, err)
	require.True(t, empty)

	// Add a vector and verify it's there.
	err = idx.Add(42, []float32{1, 2, 3})
	require.NoError(t, err)

	found, err := idx.Contains(42)
	require.NoError(t, err)
	require.True(t, found)
}

// SearchWithMembership keeps only the keys of a native membership: a sorted64 of keys
// one in 100 apart (too sparse for a cbitmap) and one of keys one in 2^32 apart.
func TestSearchWithCMembership(t *testing.T) {
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	cfg.Usearch.Metric = usearch.L2sq
	idx, err := NewHnswModelForBuild[float32]("membership-test", cfg, 1, 4096, 0, "")
	require.NoError(t, err)
	defer idx.Destroy()
	for i := int64(0); i < 2000; i++ {
		require.NoError(t, idx.Add(i*100, []float32{float32(i), 0, 0}))
	}
	mp := mpool.MustNewZero()
	build := func(keys []int64) docfilter.MembershipFilter {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		defer v.Free(mp)
		for _, k := range keys {
			require.NoError(t, vector.AppendFixed(v, k, false, mp))
		}
		f, err := docfilter.NewForC(v, nil)
		require.NoError(t, err)
		return f
	}

	var sparseKeys []int64
	for i := int64(500); i < 2000; i += 1 {
		sparseKeys = append(sparseKeys, i*100)
	}
	roaring := build(sparseKeys)
	defer roaring.Free()
	require.Equal(t, docfilter.TagSorted64, roaring.(docfilter.CFilter).CKind())
	keys, _, err := idx.SearchWithMembership([]float32{0, 0, 0}, 5, roaring, false)
	require.NoError(t, err)
	require.Len(t, keys, 5)
	for _, k := range keys {
		require.GreaterOrEqual(t, int64(k), int64(500*100), "key %d is not a member", k)
	}
	require.Equal(t, usearch.Key(500*100), keys[0])

	sorted := build([]int64{700 * 100, 1 << 40, 1 << 50})
	defer sorted.Free()
	require.Equal(t, docfilter.TagSorted64, sorted.(docfilter.CFilter).CKind())
	keys, _, err = idx.SearchWithMembership([]float32{0, 0, 0}, 5, sorted, false)
	require.NoError(t, err)
	require.Equal(t, []usearch.Key{700 * 100}, keys)
}

// An exact SearchWithMembership returns the nearest live members by distance, each the
// usearch distance between the stored query and the stored member rescaled to the base
// units, bit for bit, for float32 and int8 storage and every exact membership kind.
func TestSearchWithCMembershipExact(t *testing.T) {
	const dims = 16
	const count = 400
	mp := mpool.MustNewZero()
	build := func(keys []int64) docfilter.MembershipFilter {
		v := vector.NewVec(types.T_int64.ToType(), mp)
		defer v.Free(mp)
		for _, k := range keys {
			require.NoError(t, vector.AppendFixed(v, k, false, mp))
		}
		f, err := docfilter.NewForC(v, nil)
		require.NoError(t, err)
		return f
	}
	state := uint32(11)
	random := func() []float32 {
		v := make([]float32, dims)
		for d := range v {
			state = state*1664525 + 1013904223
			v[d] = float32(state>>8)/float32(1<<24)*2 - 1
		}
		return v
	}
	vectors := make(map[int64][]float32, count)
	sample := make([][]float32, 0, count)
	for i := int64(0); i < count; i++ {
		vectors[i*5] = random()
		sample = append(sample, vectors[i*5])
	}
	var sparseKeys []int64
	for i := int64(0); i < count; i += 3 {
		sparseKeys = append(sparseKeys, i*5)
	}
	for j := int64(0); j < 3000; j++ {
		sparseKeys = append(sparseKeys, 1<<20+j*100)
	}
	memberships := []struct {
		keys []int64
		kind byte
	}{
		{stride64(0, count*5, 2), docfilter.TagCbitmap},
		{sparseKeys, docfilter.TagSorted64},
		{[]int64{0, 5, 50, 55, 1995, 1 << 40}, docfilter.TagSorted64},
	}

	for _, q := range []usearch.Quantization{usearch.F32, usearch.I8} {
		for _, m := range []usearch.Metric{usearch.L2sq, usearch.Cosine} {
			t.Run(q.String()+"/"+m.String(), func(t *testing.T) {
				cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(dims)}
				cfg.Usearch.Metric = m
				cfg.Usearch.Quantization = q
				idx, err := NewHnswModelForBuild[float32]("exact-test", cfg, 1, count, 0, "")
				require.NoError(t, err)
				defer idx.Destroy()
				if NeedsQuantizeBounds(q) {
					idx.Bounds = TrainQuantizeBounds(sample)
				}
				for i := int64(0); i < count; i++ {
					require.NoError(t, idx.Add(i*5, vectors[i*5]))
				}
				removed := map[int64]bool{}
				for i := int64(0); i < count; i += 9 {
					require.NoError(t, idx.Remove(i*5))
					removed[i*5] = true
				}

				for _, ms := range memberships {
					f := build(ms.keys)
					require.Equal(t, ms.kind, f.(docfilter.CFilter).CKind())
					for _, limit := range []uint{1, 10, 1000} {
						query := random()
						keys, distances, err := idx.SearchWithMembership(query, limit, f, true)
						require.NoError(t, err)

						qptr, qstored, err := ToStorage(query, q, idx.Bounds)
						require.NoError(t, err)
						type hit struct {
							key  usearch.Key
							dist float32
						}
						var want []hit
						for _, k := range ms.keys {
							vec, ok := vectors[k]
							if !ok || removed[k] {
								continue
							}
							vptr, vstored, err := ToStorage(vec, q, idx.Bounds)
							require.NoError(t, err)
							d, err := usearch.DistanceUnsafe(qptr, vptr, dims, m, q)
							require.NoError(t, err)
							runtime.KeepAlive(vstored)
							want = append(want, hit{usearch.Key(k), d})
						}
						runtime.KeepAlive(qstored)
						dists := make([]float32, len(want))
						for i := range want {
							dists[i] = want[i].dist
						}
						RescaleDistances(dists, q, idx.Bounds)
						for i := range want {
							want[i].dist = dists[i]
						}
						sort.Slice(want, func(a, b int) bool {
							if want[a].dist != want[b].dist {
								return want[a].dist < want[b].dist
							}
							return want[a].key < want[b].key
						})
						want = want[:min(len(want), int(limit))]
						require.Len(t, keys, len(want))
						for i := range want {
							require.Equal(t, want[i].key, keys[i])
							require.Equal(t, math.Float32bits(want[i].dist), math.Float32bits(distances[i]))
						}
					}
					f.Free()
				}
			})
		}
	}
}

func stride64(from, to, step int64) []int64 {
	var keys []int64
	for k := from; k < to; k += step {
		keys = append(keys, k)
	}
	return keys
}

// TestLoadIndex_EmptyChecksum covers the "checksum is empty" guard (lines 657-660).
func TestLoadIndex_EmptyChecksum(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	idx := &HnswModel[float32]{FileSize: 1024, Checksum: ""}
	defer idx.Destroy()

	err := idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "checksum is empty")
}

// TestLoadIndex_NewlyCreated covers the FileSize==0 + Path=="" → initIndex path (lines 652-655).
func TestLoadIndex_NewlyCreated(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	idxcfg.IndexCapacity = 64
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	// FileSize=0, Path="" triggers the initIndex path.
	idx := &HnswModel[float32]{MaxCapacity: 64, NThread: 1}
	defer idx.Destroy()

	err := idx.LoadIndex(sqlproc, idxcfg, tblcfg, 0, false)
	require.NoError(t, err)
	require.NotNil(t, idx.Index)

	empty, err := idx.Empty()
	require.NoError(t, err)
	require.True(t, empty)
}

// TestSearch_WrongDimension covers the dimension mismatch guard (lines 878-880).
func TestSearch_WrongDimension(t *testing.T) {
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	cfg.Usearch.Metric = usearch.L2sq

	idx, err := NewHnswModelForBuild[float32]("dim-test", cfg, 1, 16, 0, "")
	require.NoError(t, err)
	defer idx.Destroy()

	// Search with a 2-element vector on a 3-dim index.
	_, _, err = idx.Search([]float32{1, 2}, 4)
	require.Error(t, err)
	require.Contains(t, err.Error(), "dimension not match")
}

// TestStreamingDrain covers the stream_chan drain loop (lines 499-501 in
// LoadIndexFromBuffer, lines 729-731 in LoadIndex) where pending Results
// must be drained and closed after an error cancels the producer.
func TestStreamingDrain(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming_drain

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	// Test LoadIndex drain path.
	models, _, err := LoadMetadata[float32](sqlproc, "db", "meta")
	require.NoError(t, err)
	idx0 := models[0]
	defer idx0.Destroy()

	before := hnswTempFiles()
	err = idx0.LoadIndex(sqlproc, idxcfg, tblcfg, 0, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "drain test error")
	after := hnswTempFiles()
	require.Equal(t, len(before), len(after),
		"temp file leaked after LoadIndex drain")

	// Test LoadIndexFromBuffer drain path.
	models, _, err = LoadMetadata[float32](sqlproc, "db", "meta")
	require.NoError(t, err)
	idx1 := models[0]
	defer idx1.Destroy()

	before = hnswTempFiles()
	err = idx1.LoadIndexFromBuffer(sqlproc, idxcfg, tblcfg, 0, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "drain test error")
	after = hnswTempFiles()
	require.Equal(t, len(before), len(after),
		"temp file leaked after LoadIndexFromBuffer drain")
}

func TestTempFileCleanup_ChecksumMismatch(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	// Good streaming so the file is written, but we corrupt the checksum.
	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	// Test LoadIndexFromBuffer with bad checksum
	models, _, err := LoadMetadata[float32](sqlproc, "db", "meta")
	require.NoError(t, err)
	idx0 := models[0]
	defer idx0.Destroy()
	idx0.Checksum = "bad-checksum"

	before := hnswTempFiles()
	err = idx0.LoadIndexFromBuffer(sqlproc, idxcfg, tblcfg, 0, true)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Checksum mismatch")
	after := hnswTempFiles()
	require.Equal(t, len(before), len(after),
		"temp file leaked after LoadIndexFromBuffer checksum mismatch")

	// Test LoadIndex with bad checksum (view=false)
	models, _, err = LoadMetadata[float32](sqlproc, "db", "meta")
	require.NoError(t, err)
	idx1 := models[0]
	defer idx1.Destroy()
	idx1.Checksum = "bad-checksum"

	before = hnswTempFiles()
	err = idx1.LoadIndex(sqlproc, idxcfg, tblcfg, 0, false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Checksum mismatch")
	after = hnswTempFiles()
	require.Equal(t, len(before), len(after),
		"temp file leaked after LoadIndex checksum mismatch (view=false)")
}

// TestCorruptedIndexFile covers the usearchidx cleanup defer and
// View/Load error paths when a file has valid checksum but is not a
// valid usearch index (e.g. disk corruption, truncated write).
func TestCorruptedIndexFile(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	idxcfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(3)}
	idxcfg.Usearch.Metric = usearch.L2sq
	idxcfg.IndexCapacity = 64
	tblcfg := vectorindex.IndexTableConfig{DbName: "db", SrcTable: "src",
		MetadataTable: "__secondary_meta", IndexTable: "__secondary_index"}

	garbage := []byte{}

	// Helper: create an empty file with matching checksum.
	makeEmptyFile := func(t *testing.T) (string, string) {
		t.Helper()
		p := filepath.Join(t.TempDir(), "empty.hnsw")
		require.NoError(t, os.WriteFile(p, garbage, 0644))
		cs, err := vectorindex.CheckSum(p)
		require.NoError(t, err)
		return p, cs
	}

	// LoadIndexFromBuffer: checksum passes, View() fails → usearchidx cleanup.
	p0, cs0 := makeEmptyFile(t)
	idx0 := &HnswModel[float32]{Path: p0, FileSize: int64(len(garbage)), Checksum: cs0}
	err := idx0.LoadIndexFromBuffer(sqlproc, idxcfg, tblcfg, 0, true)
	require.Error(t, err, "View() should fail on empty file")
	require.Nil(t, idx0.Index)

	// LoadIndex (view=true): Load() fails → usearchidx cleanup.
	p1, cs1 := makeEmptyFile(t)
	idx1 := &HnswModel[float32]{Path: p1, FileSize: int64(len(garbage)), Checksum: cs1}
	err = idx1.LoadIndex(sqlproc, idxcfg, tblcfg, 0, true)
	require.Error(t, err, "Load() should fail on empty file (view=true)")
	require.Nil(t, idx1.Index)

	// LoadIndex (view=false): Load() fails → usearchidx cleanup.
	p2, cs2 := makeEmptyFile(t)
	idx2 := &HnswModel[float32]{Path: p2, FileSize: int64(len(garbage)), Checksum: cs2}
	err = idx2.LoadIndex(sqlproc, idxcfg, tblcfg, 0, false)
	require.Error(t, err, "Load() should fail on empty file (view=false)")
	require.Nil(t, idx2.Index)
}

// A native free slot has the same bit pattern as BIGINT -1. Exercise the
// persisted model, including a real zero key and both membership search paths.
func TestHnswSignedKeys(t *testing.T) {
	mp := mpool.MustNewZero()
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mp))
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(2), IndexCapacity: 2}
	cfg.Usearch.Metric = usearch.L2sq
	for _, threads := range []int64{1, 3} {
		t.Run(fmt.Sprint(threads), func(t *testing.T) {
			tbl := vectorindex.IndexTableConfig{ThreadsBuild: threads, ThreadsSearch: 1}
			build, err := NewHnswBuild[float32](proc, "build:1:0", 1, cfg, tbl)
			require.NoError(t, err)
			defer build.Destroy()
			want := []int64{-1, 0, -2, 1, math.MinInt64, math.MaxInt64}
			build.SetRowCount(int64(len(want)))
			for i, key := range want {
				require.NoError(t, build.Add(key, []float32{float32(i), 0}))
			}
			_, err = build.PreparePersistence(1, 1, true)
			require.NoError(t, err)
			search := NewHnswSearch[float32](cfg, tbl)
			defer search.Destroy()
			for _, m := range build.GetIndexes() {
				idx := &HnswModel[float32]{Id: m.Id, Path: m.Path, Checksum: m.Checksum, FileSize: m.FileSize}
				require.NoError(t, idx.LoadIndex(proc, cfg, tbl, 1, false))
				idx.Path = "" // The build owns the file.
				search.Indexes = append(search.Indexes, idx)
			}
			query := []float32{0, 0}
			keys, _, err := search.Search(proc, query, vectorindex.RuntimeConfig{Limit: 6})
			require.NoError(t, err)
			require.Equal(t, want, keys)
			for _, key := range []int64{-1, 0} {
				found, err := search.Contains(key)
				require.NoError(t, err)
				require.True(t, found)
				v := vector.NewVec(types.T_int64.ToType(), mp)
				defer v.Free(mp)
				require.NoError(t, vector.AppendFixed(v, key, false, mp))
				f, err := docfilter.NewForC(v, nil)
				require.NoError(t, err)
				defer f.Free()
				for _, threshold := range []uint64{0, 10} {
					keys, _, err := search.Search(proc, query, vectorindex.RuntimeConfig{
						Limit: 6, Membership: f, MembershipCount: 1, ExactThreshold: threshold,
					})
					require.NoError(t, err)
					require.Equal(t, []int64{key}, keys)
				}
			}
		})
	}
}

func TestHnswSignedKeySync(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()))
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(2), IndexCapacity: 8}
	cfg.Usearch.Metric = usearch.L2sq
	tbl := vectorindex.IndexTableConfig{ThreadsBuild: 2, ThreadsSearch: 1}
	s := &HnswSync[float32]{idxcfg: cfg, tblcfg: tbl, tmpDir: t.TempDir(), uid: "cdc:1:0"}
	defer s.Destroy()
	type entry = vectorindex.VectorIndexCdcEntry[float32]
	update := func(rows ...entry) {
		t.Helper()
		require.NoError(t, s.Update(proc, &vectorindex.VectorIndexCdc[float32]{Data: rows}))
	}
	check := func(want ...int64) {
		t.Helper()
		search := NewHnswSearch[float32](cfg, tbl)
		for _, m := range s.indexes {
			require.NoError(t, m.PreparePersistence())
			if m.FileSize != 0 {
				require.NoError(t, m.LoadIndex(proc, cfg, tbl, 1, false))
				search.Indexes = append(search.Indexes, m)
			}
		}
		keys, _, err := search.Search(proc, []float32{0, 0}, vectorindex.RuntimeConfig{Limit: 8})
		require.NoError(t, err)
		require.Equal(t, want, keys)
	}
	minusOne := entry{Type: vectorindex.CDC_INSERT, PKey: -1, Vec: []float32{1, 0}}
	update(minusOne, entry{Type: vectorindex.CDC_INSERT, PKey: 0, Vec: []float32{2, 0}})
	check(-1, 0)
	update(entry{Type: vectorindex.CDC_UPSERT, PKey: -1, Vec: []float32{3, 0}},
		entry{Type: vectorindex.CDC_INSERT, PKey: 1, Vec: []float32{4, 0}})
	check(0, -1, 1)
	update(entry{Type: vectorindex.CDC_DELETE, PKey: -1})
	check(0, 1)
	update(minusOne, entry{Type: vectorindex.CDC_DELETE, PKey: 0})
	check(-1, 1)
	require.Error(t, s.Update(proc, &vectorindex.VectorIndexCdc[float32]{Data: []entry{minusOne}}))
}

// ISCP can send multiple batches before SaveInTxn. Until then the old
// committed files remain readable, even for a model emptied by a prior batch.
func TestHnswSignedKeySyncBatches(t *testing.T) {
	proc := sqlexec.NewSqlProcess(testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()))
	cfg := vectorindex.IndexConfig{Type: "hnsw", Usearch: usearch.DefaultConfig(2), IndexCapacity: 8}
	cfg.Usearch.Metric = usearch.L2sq
	tbl := vectorindex.IndexTableConfig{DbName: "db", MetadataTable: "meta_signed", IndexTable: "store", ThreadsBuild: 2, ThreadsSearch: 1}
	build, err := NewHnswBuild[float32](proc, "build:1:0", 1, cfg, tbl)
	require.NoError(t, err)
	defer build.Destroy()
	build.SetRowCount(4)
	for _, key := range []int64{-1, 0, 1, 2} {
		require.NoError(t, build.Add(key, []float32{float32(key + 1), 0}))
	}
	_, err = build.PreparePersistence(1, 1, true)
	require.NoError(t, err)
	files := make(map[string]string)
	for _, m := range build.GetIndexes() {
		files[m.Id] = m.Path
	}
	oldOpen, oldTxn := openIndexFile, runTxn
	sqlexec.MarkProvenanceColumns(tbl.DbName, tbl.MetadataTable)
	t.Cleanup(func() {
		openIndexFile, runTxn = oldOpen, oldTxn
		sqlexec.ForgetProvenanceShape(tbl.DbName, tbl.MetadataTable)
	})
	runTxn = mock_runTxn
	openIndexFile = func(_ *sqlexec.SqlProcess, _ *indexfile.Files, ref indexfile.Ref, _ string, _ bool) (indexFile, error) {
		f, err := os.Open(files[ref.IndexID])
		require.NoError(t, err)
		return &fakeIndexFile{f: f}, nil
	}

	for _, reinsert := range []bool{false, true} {
		t.Run(fmt.Sprintf("reinsert=%t", reinsert), func(t *testing.T) {
			s := &HnswSync[float32]{idxcfg: cfg, tblcfg: tbl, tmpDir: t.TempDir(), uid: "cdc:1:0"}
			defer s.Destroy()
			var singleton *HnswModel[float32]
			for _, m := range build.GetIndexes() {
				idx := &HnswModel[float32]{Id: m.Id, FileSize: m.FileSize, Checksum: m.Checksum}
				s.indexes = append(s.indexes, idx)
				if idx.minusOneModel() {
					singleton = idx
				}
			}
			require.NotNil(t, singleton)
			require.NoError(t, s.DownloadAll(proc))
			type entry = vectorindex.VectorIndexCdcEntry[float32]
			update := func(rows ...entry) {
				t.Helper()
				require.NoError(t, s.Update(proc, &vectorindex.VectorIndexCdc[float32]{Data: rows}))
			}
			update(entry{Type: vectorindex.CDC_DELETE, PKey: -1}, entry{Type: vectorindex.CDC_DELETE, PKey: 1})
			update(entry{Type: vectorindex.CDC_DELETE, PKey: 2})
			want := []int64{0}
			if reinsert {
				update(entry{Type: vectorindex.CDC_INSERT, PKey: -1, Vec: []float32{4, 0}})
				want = append(want, -1)
			}
			_, err := s.SaveInTxn(proc)
			require.NoError(t, err)
			require.True(t, singleton.Dirty.Load())
			require.Zero(t, singleton.FileSize)
			require.Empty(t, singleton.Checksum)

			search := NewHnswSearch[float32](cfg, tbl)
			defer search.Destroy()
			for _, m := range s.indexes {
				if m.FileSize == 0 {
					continue
				}
				idx := &HnswModel[float32]{Id: m.Id, Path: m.Path, Checksum: m.Checksum, FileSize: m.FileSize}
				require.NoError(t, idx.LoadIndex(proc, cfg, tbl, 1, false))
				idx.Path = "" // The sync owns the file.
				search.Indexes = append(search.Indexes, idx)
			}
			keys, _, err := search.Search(proc, []float32{0, 0}, vectorindex.RuntimeConfig{Limit: 8})
			require.NoError(t, err)
			require.Equal(t, want, keys)
		})
	}
}
