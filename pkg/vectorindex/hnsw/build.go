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

package hnsw

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

type HnswBuild[T types.ArrayElement] struct {
	uid      string
	cfg      vectorindex.IndexConfig
	tblcfg   vectorindex.IndexTableConfig
	indexes  []*HnswModel[T]
	minusOne *HnswModel[T]
	nthread  int
	add_chan chan AddItem[T]
	wg       sync.WaitGroup
	once     sync.Once
	mutex    sync.Mutex
	count    atomic.Int64

	// Worker-error propagation for the multi-threaded build. `stopped` is closed
	// once the first worker fails (or the context is cancelled); producers select on
	// it so an enqueue never blocks forever after the workers are gone, and finalizers
	// surface the recorded error instead of finishing a build as if it succeeded.
	stopOnce  sync.Once
	stopped   chan struct{}
	errMu     sync.Mutex
	workerErr error

	// tmpDir is the LOCAL fileservice scratch volume, resolved once here because
	// getIndexForAdd creates models with no SqlProcess in scope.
	tmpDir string

	// bounds is the range an int8/uint8 build maps every vector with, set before any Add.
	bounds QuantizeBounds

	// rows is the number of vectors the build will add; 0 when unknown.
	rows int64
}

// recordWorkerErr stores the first worker error and wakes any blocked producer /
// finalizer. First-error-wins: the root failure is the most useful to report.
func (h *HnswBuild[T]) recordWorkerErr(err error) {
	h.stopOnce.Do(func() {
		h.errMu.Lock()
		h.workerErr = err
		h.errMu.Unlock()
		close(h.stopped)
	})
}

// WorkerErr returns the recorded worker error (nil if none). Safe to call any time.
func (h *HnswBuild[T]) WorkerErr() error {
	h.errMu.Lock()
	defer h.errMu.Unlock()
	return h.workerErr
}

type AddItem[T types.ArrayElement] struct {
	key int64
	vec []T
}

// create HsnwBuild struct
func NewHnswBuild[T types.ArrayElement](sqlproc *sqlexec.SqlProcess, uid string, nworker int32,
	cfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) (info *HnswBuild[T], err error) {

	// estimate the number of worker threads
	//
	// MatrixOne #24849 / USearch #735: concurrent add() used to orphan nodes (a
	// vector stored but never linked into the HNSW graph, so search() could not
	// reach it — flaky recall@1). That race is fixed in our usearch build (the
	// two-pass add: all forward links before any reverse link), so concurrent
	// builds now match single-threaded reachability. Multi-threaded build restored.
	nthread := 0
	if nworker <= 1 {
		// single database thread and set nthread to ThreadsBuild
		nthread = int(vectorindex.GetConcurrency(tblcfg.ThreadsBuild))
	} else {
		// multiple database worker threads
		threadsbuild := vectorindex.GetConcurrencyForBuild(tblcfg.ThreadsBuild)
		nthread = int(float64(threadsbuild) / float64(nworker))
	}
	if nthread < 1 {
		nthread = 1
	}

	info = &HnswBuild[T]{
		tmpDir:  hnswSpillDir(sqlproc),
		uid:     uid,
		cfg:     cfg,
		tblcfg:  tblcfg,
		indexes: make([]*HnswModel[T], 0, 16),
		nthread: int(nthread),
	}

	if nthread > 1 {
		info.add_chan = make(chan AddItem[T], nthread*4)
		info.stopped = make(chan struct{})

		// create multi-threads worker for add
		for i := 0; i < info.nthread; i++ {

			info.wg.Add(1)
			go func() {
				defer info.wg.Done()
				for {
					closed, err0 := info.addFromChannel(sqlproc)
					if err0 != nil {
						info.recordWorkerErr(err0)
						return
					}
					if closed {
						return
					}
				}
			}()
		}

	}
	return info, nil
}

func (h *HnswBuild[T]) addFromChannel(sqlproc *sqlexec.SqlProcess) (stream_closed bool, err error) {
	var res AddItem[T]
	var ok bool

	procCtx := sqlproc.GetContext()
	select {
	case res, ok = <-h.add_chan:
		if !ok {
			return true, nil
		}
	case <-procCtx.Done():
		return false, context.Cause(procCtx)
	}

	// add
	err = h.addVectorSync(res.key, res.vec)
	if err != nil {
		return false, err
	}

	return false, nil
}

// CloseAndWait closes the work queue, waits for all workers to drain it, and
// returns the first worker error (nil on success). It is idempotent; later calls
// return the same recorded error.
func (h *HnswBuild[T]) CloseAndWait() error {
	h.once.Do(func() {
		if h.nthread > 1 {
			close(h.add_chan)
			h.wg.Wait()
		}
		// Keep the singleton out of capacity accounting and rollover.
		if h.minusOne != nil {
			h.indexes = append(h.indexes, h.minusOne)
		}
	})
	return h.WorkerErr()
}

// destroy
func (h *HnswBuild[T]) Destroy() error {

	var errs error

	if err := h.CloseAndWait(); err != nil {
		errs = errors.Join(errs, err)
	}

	for _, idx := range h.indexes {
		err := idx.Destroy()
		if err != nil {
			errs = errors.Join(errs, err)
		}
	}
	h.indexes = nil
	return errs
}

func (h *HnswBuild[T]) Add(key int64, vec []T) error {
	if NeedsQuantizeBounds(h.cfg.Usearch.Quantization) && !h.bounds.Set {
		return moerr.NewInternalErrorNoCtx("hnsw int8/uint8 build has no quantization range")
	}
	if key == -1 {
		m, err := NewHnswModelForBuild[T](h.uid+minusOneSuffix, h.cfg, h.nthread, 1, 1, h.tmpDir)
		if err != nil {
			return err
		}
		m.Bounds = h.bounds
		if err := m.Add(key, vec); err != nil {
			m.Destroy()
			return err
		}
		h.mutex.Lock()
		if h.minusOne != nil {
			h.mutex.Unlock()
			m.Destroy()
			return moerr.NewInternalErrorNoCtx("duplicate hnsw primary key -1")
		}
		h.minusOne = m
		h.mutex.Unlock()
		return nil
	}
	return h.add(key, vec)
}

// SetRowCount tells the build how many vectors it will add, so its last model reserves room
// for only the rows left.
func (h *HnswBuild[T]) SetRowCount(rows int64) {
	h.rows = rows
}

// modelCapacity is the capacity of the nidx-th model: IndexCapacity, or the rows left when
// fewer.
func (h *HnswBuild[T]) modelCapacity(nidx int64) uint {
	capacity := h.cfg.IndexCapacity
	if left := h.rows - nidx*capacity; left > 0 && left < capacity {
		return uint(left)
	}
	return uint(capacity)
}

// SetQuantizeBounds gives an int8/uint8 build the range it maps every vector with, before any Add.
func (h *HnswBuild[T]) SetQuantizeBounds(bounds QuantizeBounds) {
	h.bounds = bounds
}

func (h *HnswBuild[T]) add(key int64, vec []T) error {
	if h.nthread > 1 {
		// copy the []T slice.
		item := AddItem[T]{key, append(make([]T, 0, len(vec)), vec...)}
		select {
		case h.add_chan <- item:
			return nil
		case <-h.stopped:
			// A worker failed or the context was cancelled. Stop feeding the queue
			// (the send would otherwise block forever once workers are gone) and
			// surface the recorded error. recordWorkerErr stores the error before
			// closing `stopped`, so WorkerErr() is non-nil here.
			return h.WorkerErr()
		}
	}
	return h.addVector(key, vec)
}

func (h *HnswBuild[T]) createIndexUniqueKey(id int64) string {
	return fmt.Sprintf("%s:%d", h.uid, id)
}

func (h *HnswBuild[T]) getIndexForAddSync() (idx *HnswModel[T], save_idx *HnswModel[T], err error) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return h.getIndexForAdd()
}

func (h *HnswBuild[T]) getIndexForAdd() (idx *HnswModel[T], save_idx *HnswModel[T], err error) {

	save_idx = nil
	nidx := int64(len(h.indexes))
	if nidx == 0 {
		idx, err = NewHnswModelForBuild[T](h.createIndexUniqueKey(nidx), h.cfg, h.nthread, h.modelCapacity(nidx), 0, h.tmpDir)
		if err != nil {
			return nil, nil, err
		}
		idx.Bounds = h.bounds
		h.indexes = append(h.indexes, idx)
	} else {
		// get last index
		idx = h.indexes[nidx-1]

		cnt := h.count.Load()
		if uint(cnt) >= idx.MaxCapacity {
			// assign save_idx to save out of mutex
			save_idx = idx

			// create new index
			idx, err = NewHnswModelForBuild[T](h.createIndexUniqueKey(nidx), h.cfg, h.nthread, h.modelCapacity(nidx), 0, h.tmpDir)
			if err != nil {
				return nil, nil, err
			}
			idx.Bounds = h.bounds
			h.indexes = append(h.indexes, idx)
			// reset count for next index
			h.count.Store(0)
		}
	}
	h.count.Add(1)

	// Reserve an in-flight slot on the index this add will go to, under the same lock
	// that decides rollover. A later rollover that hands this index back as save_idx
	// will wait for these to drain before SaveToFile() saves+destroys it.
	idx.inflight.Add(1)

	return idx, save_idx, nil
}

// add vector to the build
// it will check the current index is full and add the vector to available index
// sync version for multi-thread
func (h *HnswBuild[T]) addVectorSync(key int64, vec []T) error {
	idx, save_idx, err := h.getIndexForAddSync()
	if err != nil {
		return err
	}
	defer idx.inflight.Done()

	if save_idx != nil {
		// Wait for every add already assigned to the rolled-over index to finish before
		// saving+destroying it. Otherwise SaveToFile() could persist a partial index or
		// free the usearch index while a peer worker is still calling idx.Add() on it.
		// This index receives no new adds (rollover already swapped in the next index
		// under the lock), so the wait converges.
		save_idx.inflight.Wait()
		if err = save_idx.SaveToFile(); err != nil {
			return err
		}
	}

	return idx.Add(key, vec)
}

// add vector to the build
// it will check the current index is full and add the vector to available index
// single-threaded version.
func (h *HnswBuild[T]) addVector(key int64, vec []T) error {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	idx, save_idx, err := h.getIndexForAdd()
	if err != nil {
		return err
	}
	defer idx.inflight.Done()

	if save_idx != nil {
		// Single-threaded: the rolled-over index has no in-flight adds (each add
		// completes before the next), so this is a no-op barrier kept for symmetry.
		save_idx.inflight.Wait()
		if err = save_idx.SaveToFile(); err != nil {
			return err
		}
	}

	return idx.Add(key, vec)
}

// generate SQL to update the secondary index tables
// 1. sync the metadata table
// 2. sync the index file to index table
// ToInsertSql emits the index-chunk and metadata inserts. ts is the CN wall clock that orders
// generations; buildTS is the transaction SnapshotTS (physical) the content was built from, i.e.
// the base-table version this generation reflects. provenance says whether the metadata table
// carries the nrow/build_ts columns yet -- see sqlexec.HasProvenanceColumns.
func (h *HnswBuild[T]) PreparePersistence(ts int64, buildTS int64, provenance bool) ([]string, error) {

	// Surface any worker error from the multi-threaded build. Without this a worker
	// that failed on the last queued vector (after Add already returned nil) would be
	// silently dropped and the build finalized as if it succeeded.
	if err := h.CloseAndWait(); err != nil {
		return nil, err
	}

	if len(h.indexes) == 0 {
		return []string{}, nil
	}

	sqls := make([]string, 0, len(h.indexes)+1)

	metas := make([]string, 0, len(h.indexes))
	for _, idx := range h.indexes {
		if err := idx.PreparePersistence(); err != nil {
			return nil, err
		}

		//os.Stderr.WriteString(fmt.Sprintf("Sql: %s\n", sql))
		if idx.FileSize == 0 {
			continue
		}
		chksum, fs := idx.Checksum, idx.FileSize

		metas = append(metas, catalog.IndexMetadataRow(provenance, idx.Id, chksum, ts, fs, idx.Len.Load(), buildTS))
	}

	if len(metas) == 0 {
		return nil, nil
	}
	metasql := catalog.IndexMetadataInsertSql(h.tblcfg.DbName, h.tblcfg.MetadataTable, provenance, metas)

	sqls = append(sqls, metasql)
	return sqls, nil
}

// WriteIndexFiles writes every model file in txn (see HnswModel.WriteIndexFile). It runs only
// after preparation and any device admission succeeds.
func (h *HnswBuild[T]) WriteIndexFiles(sqlproc *sqlexec.SqlProcess, txn client.TxnOperator, run func(sql string) error) error {
	for _, idx := range h.indexes {
		if err := idx.WriteIndexFile(sqlproc, nil, h.tblcfg, txn, run); err != nil {
			return err
		}
	}
	return nil
}

func (h *HnswBuild[T]) GetIndexes() []*HnswModel[T] {
	return h.indexes
}
