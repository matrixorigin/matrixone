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
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/indexfile"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/rand"
)

/*
// give metadata [index_id, checksum, timestamp]
func mock_runSql(proc *process.Process, sql string) (executor.Result, error) {
	return executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{makeMetaBatch(proc)}}, nil
}

// give blob
func mock_runSql_streaming(proc *process.Process, sql string, ch chan executor.Result, err_chan chan error) (executor.Result, error) {
	defer close(ch)
	res := executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{makeIndexBatch(proc)}}
	ch <- res
	return executor.Result{}, nil
}
*/

func mockEmptyMoIndexes() []*plan.IndexDef {
	return []*plan.IndexDef{}
}

func mockMoIndexes() []*plan.IndexDef {
	return []*plan.IndexDef{
		{
			IndexName:          "idx",
			Parts:              []string{"embed"},
			Unique:             false,
			IndexTableName:     "__meta",
			TableExist:         true,
			IndexAlgo:          "hnsw",
			IndexAlgoTableType: catalog.Hnsw_TblType_Metadata,
			IndexAlgoParams:    "{\"op_type\": \"vector_l2_ops\", \"m\":\"128\",\"ef_construction\":\"256\", \"ef_search\":\"100\"}",
		},
		{
			IndexName:          "idx",
			Parts:              []string{"embed"},
			Unique:             false,
			IndexTableName:     "__storage",
			TableExist:         true,
			IndexAlgo:          "hnsw",
			IndexAlgoTableType: catalog.Hnsw_TblType_Storage,
			IndexAlgoParams:    "{\"op_type\": \"vector_l2_ops\", \"m\":\"128\",\"ef_construction\":\"256\", \"ef_search\":\"100\"}",
		},
	}

}

type MockTxnExecutor struct {
}

func (e *MockTxnExecutor) Use(db string) {
}
func (e *MockTxnExecutor) LockTable(table string) error {
	return nil
}

// NOTE: If you specify `AccoundId` in `StatementOption`, sql will be executed under that tenant.
// If not specified, it will be executed under the system tenant by default.
func (e *MockTxnExecutor) Exec(sql string, options executor.StatementOption) (executor.Result, error) {
	if sql == "fake" {
		return executor.Result{}, moerr.NewInternalErrorNoCtx("MockTxnExecutor error")
	}
	return executor.Result{}, nil
}

func (e *MockTxnExecutor) Txn() client.TxnOperator {
	return mockTxnOperator{}
}

// mockTxnOperator is a transaction with an ID, all a model file write reads of it.
type mockTxnOperator struct{ client.TxnOperator }

func (mockTxnOperator) Txn() txn.TxnMeta { return txn.TxnMeta{ID: []byte("mock-txn")} }

// give metadata [index_id, checksum, timestamp]
func mock_runSql_empty(sqlproc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
	proc := sqlproc.Proc
	return executor.Result{Mp: proc.Mp(), Batches: []*batch.Batch{}}, nil
}

func mock_runTxn(sqlproc *sqlexec.SqlProcess, fn func(exec executor.TxnExecutor) error) error {
	exec := &MockTxnExecutor{}
	err := fn(exec)
	return err
}

func TestSyncSaveTransactionFailure(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	sp := sqlexec.NewSqlProcess(proc)
	path := filepath.Join(t.TempDir(), "model")
	require.NoError(t, os.WriteFile(path, []byte("owned model"), 0600))
	idx := &HnswModel[float32]{Id: "idx", Path: path}
	idx.Dirty.Store(true)
	cfg := vectorindex.IndexTableConfig{DbName: "db", IndexTable: "store", MetadataTable: "meta_save_failure"}
	sqlexec.MarkProvenanceColumns(cfg.DbName, cfg.MetadataTable)
	t.Cleanup(func() { sqlexec.ForgetProvenanceShape(cfg.DbName, cfg.MetadataTable) })
	syncer := &HnswSync[float32]{indexes: []*HnswModel[float32]{idx}, tblcfg: cfg}
	old := runTxn
	t.Cleanup(func() { runTxn = old })
	fail := errors.New("transaction failed")
	runTxn = func(*sqlexec.SqlProcess, func(executor.TxnExecutor) error) error { return fail }
	invalidate, err := syncer.SaveInTxn(sp)
	require.ErrorIs(t, err, fail)
	require.Nil(t, invalidate)
	require.True(t, idx.Dirty.Load(), "failed persistence remains retryable")
	runTxn = mock_runTxn
	require.NoError(t, syncer.Save(sp))
}

// Save writes each dirty model file through the index files the sync was given.
func TestSyncSaveWritesThroughIndexFiles(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	sp := sqlexec.NewSqlProcess(proc)
	path := filepath.Join(t.TempDir(), "model")
	require.NoError(t, os.WriteFile(path, []byte("owned model"), 0600))
	idx := &HnswModel[float32]{Id: "idx", Path: path}
	idx.Dirty.Store(true)
	cfg := vectorindex.IndexTableConfig{DbName: "db", IndexTable: "store", MetadataTable: "meta_save_files"}
	sqlexec.MarkProvenanceColumns(cfg.DbName, cfg.MetadataTable)
	t.Cleanup(func() { sqlexec.ForgetProvenanceShape(cfg.DbName, cfg.MetadataTable) })
	files := &indexfile.Files{}
	syncer := &HnswSync[float32]{indexes: []*HnswModel[float32]{idx}, tblcfg: cfg, files: files}

	oldTxn, oldWrite := runTxn, writeIndexFile
	t.Cleanup(func() { runTxn, writeIndexFile = oldTxn, oldWrite })
	runTxn = mock_runTxn
	var refs []indexfile.Ref
	writeIndexFile = func(_ *sqlexec.SqlProcess, got *indexfile.Files, _ client.TxnOperator, ref indexfile.Ref,
		src io.Reader, _ string, _ func(string) error) (int64, error) {
		require.Same(t, files, got)
		refs = append(refs, ref)
		return io.Copy(io.Discard, src)
	}
	require.NoError(t, syncer.Save(sp))
	require.Len(t, refs, 1)
	require.Equal(t, "idx", refs[0].IndexID)
	require.Equal(t, vectorindex.CheckSumFromBuffer([]byte("owned model")), refs[0].Checksum)
}

func TestSyncEmptyCatalogError(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql_empty
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn

	indexes := mockEmptyMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 1000)}

	key := int64(1000)
	v := []float32{0.1, 0.2, 0.3}

	for i := 0; i < 1000; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
		for i := range len(v) {
			v[i] += 0.01
		}
	}

	_, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.NotNil(t, err)
}

func TestSyncUpsertWithEmpty(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	oldRunSQL := runSql
	oldRunSQLStreaming := runSql_streaming
	oldRunTxn := runTxn
	t.Cleanup(func() {
		runSql = oldRunSQL
		runSql_streaming = oldRunSQLStreaming
		runTxn = oldRunTxn
	})
	runSql = mock_runSql_empty
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn

	indexes := mockMoIndexes()
	entryCount := 1000
	if testing.Short() {
		// The test covers the all-UPSERT-to-insert path and parallel dispatch,
		// not index scale. 128 entries still exercise multi-worker dispatch
		// while avoiding 1,000 native index inserts under -race.
		entryCount = 128
	}
	cdc := vectorindex.VectorIndexCdc[float32]{
		Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, entryCount),
	}

	key := int64(1000)
	v := []float32{0.1, 0.2, 0.3}

	for i := 0; i < entryCount; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
		for i := range len(v) {
			v[i] += 0.01
		}
	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
	require.Equal(t, int32(len(cdc.Data)), sync.ninsert.Load())
	require.Zero(t, sync.nupdate.Load())
}

func TestSyncVariableError(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql_2files
	runSql_streaming = mock_runSql_streaming_2files
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 100)}

	key := int64(0)
	v := []float32{0.1, 0.2, 0.3}

	// 0 - 199 key exists, 200 - 399 new insert
	for i := 0; i < 400; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	proc.SetResolveVariableFunc(func(key string, b1 bool, b2 bool) (any, error) {
		switch key {
		case "hnsw_max_index_capacity":
			return int64(10), moerr.NewInternalErrorNoCtx("hnsw_max_index_capacity error")
		case "hnsw_threads_build":
			return int64(8), moerr.NewInternalErrorNoCtx("hnsw_threads_build error")
		default:
			return int64(0), nil
		}
	})

	_, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.NotNil(t, err)

	//err = sync.RunOnce(sqlproc, &cdc)
	// require.Nil(t, err)

	proc.SetResolveVariableFunc(func(key string, b1 bool, b2 bool) (any, error) {
		switch key {
		case "hnsw_max_index_capacity":
			return int64(10), moerr.NewInternalErrorNoCtx("hnsw_max_index_capacity error")
		case "hnsw_threads_build":
			//return int64(8), moerr.NewInternalErrorNoCtx("hnsw_threads_build error")
			return int64(10), nil
		default:
			return int64(0), nil
		}
	})

	_, err = NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.NotNil(t, err)
}

func TestSyncUpsert(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 1000)}

	key := int64(1000)
	v := []float32{0.1, 0.2, 0.3}

	for i := 0; i < 1000; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
		for i := range len(v) {
			v[i] += 0.01
		}
	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// should delete all items
func TestSyncDelete(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 1000)}

	key := int64(0)

	for i := 0; i < 100; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_DELETE, PKey: key}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// should delete items and add the same keys back to the model
func TestSyncDeleteAndInsert(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 200)}

	key := int64(0)

	for i := 0; i < 100; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_DELETE, PKey: key}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	key = 0
	v := []float32{0.1, 0.2, 0.3}
	for i := 0; i < 100; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_INSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1

	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// should delete items and add the same keys back to the model
func TestSyncUpdate(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 100)}

	key := int64(0)
	v := []float32{0.1, 0.2, 0.3}

	for i := 0; i < 100; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// should delete items and add the same keys back to the model
func TestSyncDeleteAndUpsert(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 200)}

	key := int64(0)

	for i := 0; i < 100; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_DELETE, PKey: key}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	key = 0
	v := []float32{0.1, 0.2, 0.3}
	for i := 0; i < 100; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1

	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// hnsw0.bin has 100 rows. Add 11 more rows with capacity 110 so the sync path
// fills the existing model and creates one more model without building 1M rows.
func TestSyncAddOneModel(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	proc.SetResolveVariableFunc(func(key string, b1 bool, b2 bool) (any, error) {
		switch key {
		case "hnsw_max_index_capacity":
			return int64(110), nil
		case "hnsw_threads_build":
			return int64(1), nil
		default:
			return int64(0), nil
		}
	})

	runSql = mock_runSql
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 11)}

	key := int64(1000)
	v := []float32{0.1, 0.2, 0.3}

	for i := 0; i < 11; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
		for i := range len(v) {
			v[i] += 0.001
		}
	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	defer sync.Destroy()

	err = sync.Update(sqlproc, &cdc)
	require.Nil(t, err)
	require.Len(t, sync.indexes, 2)

	err = sync.Save(sqlproc)
	require.Nil(t, err)
}

// should delete all items
func TestSyncDelete2Files(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql_2files
	runSql_streaming = mock_runSql_streaming_2files
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 1000)}

	key := int64(0)

	for i := 0; i < 200; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_DELETE, PKey: key}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// should delete all items
func TestSyncDeleteShuffle2Files(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql_2files
	runSql_streaming = mock_runSql_streaming_2files
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 1000)}

	key := int64(0)

	for i := 0; i < 200; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_DELETE, PKey: key}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	seed := uint64(time.Now().UnixNano())
	t.Logf("CDC shuffle seed: %d", seed)
	r := rand.New(rand.NewSource(seed))
	r.Shuffle(len(cdc.Data), func(i, j int) { cdc.Data[i], cdc.Data[j] = cdc.Data[j], cdc.Data[i] })

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// should delete items and add the same keys back to the model
func TestSyncUpdateShuffle2Files(t *testing.T) {

	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql_2files
	runSql_streaming = mock_runSql_streaming_2files
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[float32]{Data: make([]vectorindex.VectorIndexCdcEntry[float32], 0, 100)}

	key := int64(0)
	v := []float32{0.1, 0.2, 0.3}

	for i := 0; i < 200; i++ {
		e := vectorindex.VectorIndexCdcEntry[float32]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	rand.Seed(uint64(time.Now().UnixNano()))
	rand.Shuffle(len(cdc.Data), func(i, j int) { cdc.Data[i], cdc.Data[j] = cdc.Data[j], cdc.Data[i] })

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	err = sync.RunOnce(sqlproc, &cdc)
	require.Nil(t, err)
}

// should update and insert items

func runSyncUpdateInsertShuffle2Files[T types.RealNumbers](t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	runSql = mock_runSql_2files
	runSql_streaming = mock_runSql_streaming_2files
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[T]{Data: make([]vectorindex.VectorIndexCdcEntry[T], 0, 100)}

	key := int64(0)
	v := []T{0.1, 0.2, 0.3}

	// 0 - 199 key exists, 200 - 399 new insert
	for i := 0; i < 400; i++ {
		e := vectorindex.VectorIndexCdcEntry[T]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	rand.Seed(uint64(time.Now().UnixNano()))
	rand.Shuffle(len(cdc.Data), func(i, j int) { cdc.Data[i], cdc.Data[j] = cdc.Data[j], cdc.Data[i] })

	var ff T
	switch any(ff).(type) {
	case float32:
		sync, err := NewHnswSync[T](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
		require.Nil(t, err)
		err = sync.RunOnce(sqlproc, &cdc)
		require.Nil(t, err)
	case float64:
		sync, err := NewHnswSync[T](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float64), 3, "", nil)
		require.Nil(t, err)
		err = sync.RunOnce(sqlproc, &cdc)
		require.Nil(t, err)
	}
}

func TestSyncUpdateInsertShuffle2FilesF32(t *testing.T) {
	runSyncUpdateInsertShuffle2Files[float32](t)
}

func TestSyncUpdateInsertShuffle2FilesF64(t *testing.T) {
	runSyncUpdateInsertShuffle2Files[float64](t)
}

func runSyncUpdateInsertShuffle2FilesWithSmallCap[T types.RealNumbers](t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	proc.SetResolveVariableFunc(func(key string, b1 bool, b2 bool) (any, error) {
		switch key {
		case "hnsw_max_index_capacity":
			return int64(10), nil
		case "hnsw_threads_build":
			return int64(8), nil
		default:
			return int64(0), nil
		}
	})

	runSql = mock_runSql_2files
	runSql_streaming = mock_runSql_streaming_2files
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	cdc := vectorindex.VectorIndexCdc[T]{Data: make([]vectorindex.VectorIndexCdcEntry[T], 0, 100)}

	key := int64(0)
	v := []T{0.1, 0.2, 0.3}

	// 0 - 199 key exists, 200 - 399 new insert
	for i := 0; i < 400; i++ {
		e := vectorindex.VectorIndexCdcEntry[T]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
		key += 1
	}

	rand.Seed(uint64(time.Now().UnixNano()))
	rand.Shuffle(len(cdc.Data), func(i, j int) { cdc.Data[i], cdc.Data[j] = cdc.Data[j], cdc.Data[i] })

	var ff T
	switch any(ff).(type) {
	case float32:
		sync, err := NewHnswSync[T](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
		require.Nil(t, err)
		err = sync.RunOnce(sqlproc, &cdc)
		require.Nil(t, err)
	case float64:
		sync, err := NewHnswSync[T](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float64), 3, "", nil)
		require.Nil(t, err)
		err = sync.RunOnce(sqlproc, &cdc)
		require.Nil(t, err)

	}
}

func TestSyncUpdateInsertShuffle2FilesF32WithSmallCap(t *testing.T) {
	runSyncUpdateInsertShuffle2FilesWithSmallCap[float32](t)
}

func runSyncContinuousUpdateInsertShuffle2FilesWithSmallCap[T types.RealNumbers](t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	proc.SetResolveVariableFunc(func(key string, b1 bool, b2 bool) (any, error) {
		switch key {
		case "hnsw_max_index_capacity":
			return int64(10), nil
		case "hnsw_threads_build":
			return int64(8), nil
		default:
			return int64(0), nil
		}
	})

	oldRunSQL := runSql
	oldRunSQLStreaming := runSql_streaming
	oldRunTxn := runTxn
	t.Cleanup(func() {
		runSql = oldRunSQL
		runSql_streaming = oldRunSQLStreaming
		runTxn = oldRunTxn
	})
	runSql = mock_runSql_2files
	runSql_streaming = mock_runSql_streaming_2files
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	// The preceding one-shot SmallCap test retains the full 400-row mixed batch.
	// This test owns the orthogonal repeated-lifecycle target: one update from
	// each existing file plus eleven inserts cross the capacity-10 boundary into
	// two models. Thirteen rows also distribute work to all eight build workers.
	keys := []int64{0, 100}
	for key := int64(200); key < 211; key++ {
		keys = append(keys, key)
	}
	cdc := vectorindex.VectorIndexCdc[T]{
		Data: make([]vectorindex.VectorIndexCdcEntry[T], 0, len(keys)),
	}
	v := []T{0.1, 0.2, 0.3}

	for _, key := range keys {
		e := vectorindex.VectorIndexCdcEntry[T]{Type: vectorindex.CDC_UPSERT, PKey: key, Vec: v}
		cdc.Data = append(cdc.Data, e)
	}

	// Keep this lifecycle regression reproducible; the adjacent full-batch test
	// retains time-seeded shuffle diversity.
	r := rand.New(rand.NewSource(99))
	r.Shuffle(len(cdc.Data), func(i, j int) { cdc.Data[i], cdc.Data[j] = cdc.Data[j], cdc.Data[i] })

	var err error
	var sync *HnswSync[T]

	var ff T
	switch any(ff).(type) {
	case float32:
		sync, err = NewHnswSync[T](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
		require.Nil(t, err)

	case float64:
		sync, err = NewHnswSync[T](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float64), 3, "", nil)
		require.Nil(t, err)
	}

	defer sync.Destroy()
	err = sync.Update(sqlproc, &cdc)
	require.NoError(t, err)
	require.Equal(t, int32(11), sync.ninsert.Load())
	require.Equal(t, int32(2), sync.nupdate.Load())
	require.Len(t, sync.indexes, 4)
	require.Equal(t, int64(10), sync.indexes[2].Len.Load())
	require.Equal(t, int64(1), sync.indexes[3].Len.Load())

	for cycle := 1; cycle < 10; cycle++ {
		err = sync.Update(sqlproc, &cdc)
		require.NoError(t, err, "update cycle %d", cycle+1)
		require.Zero(t, sync.ninsert.Load(), "update cycle %d", cycle+1)
		require.Equal(t, int32(len(cdc.Data)), sync.nupdate.Load(), "update cycle %d", cycle+1)
	}

	err = sync.Save(sqlproc)
	require.NoError(t, err)
}

func TestSyncContinuousUpdateInsertShuffle2FilesF32WithSmallCap(t *testing.T) {
	runSyncContinuousUpdateInsertShuffle2FilesWithSmallCap[float32](t)
}

// TestSyncInsertDuplicateKeyFailsCleanly covers #25629: the parallel CDC insert path
// (insertAllInParallel) must not drop AddWithoutIncr errors. Two INSERT entries with the same
// primary key go into an empty model; usearch rejects the duplicate physical add. The sync must
// then fail EXPLICITLY (not report success), and the pre-reserved Len slot must be rolled back
// so the logical Len does not diverge from the physical index size.
func TestSyncInsertDuplicateKeyFailsCleanly(t *testing.T) {
	m := mpool.MustNewZero()
	proc := testutil.NewProcessWithOwnedMPool(t, "", m)
	sqlproc := sqlexec.NewSqlProcess(proc)

	proc.SetResolveVariableFunc(func(key string, b1 bool, b2 bool) (any, error) {
		switch key {
		case "hnsw_max_index_capacity":
			return int64(110), nil
		case "hnsw_threads_build":
			return int64(1), nil // single build thread -> deterministic ordering
		default:
			return int64(0), nil
		}
	})

	runSql = mock_runSql_empty
	runSql_streaming = mock_runSql_streaming
	runTxn = mock_runTxn
	indexes := mockMoIndexes()

	// two INSERT entries with an identical primary key into an empty model.
	v := []float32{0.1, 0.2, 0.3}
	cdc := vectorindex.VectorIndexCdc[float32]{Data: []vectorindex.VectorIndexCdcEntry[float32]{
		{Type: vectorindex.CDC_INSERT, PKey: 1000, Vec: v},
		{Type: vectorindex.CDC_INSERT, PKey: 1000, Vec: v},
	}}

	sync, err := NewHnswSync[float32](sqlproc, "db", "src", "idx", indexes, int32(types.T_array_float32), 3, "", nil)
	require.Nil(t, err)
	defer sync.Destroy()

	// The duplicate physical add is rejected by usearch; the error must propagate rather than
	// being silently dropped (pre-fix this returned nil).
	err = sync.Update(sqlproc, &cdc)
	require.NotNil(t, err, "duplicate-key insert must fail explicitly, not report success")

	// Logical Len must equal the physical index size (the reserved slot was rolled back).
	require.Len(t, sync.indexes, 1)
	physical, perr := sync.indexes[0].Index.Len()
	require.Nil(t, perr)
	require.Equal(t, int64(physical), sync.indexes[0].Len.Load(),
		"logical Len diverged from physical index size after the failed add")
}
