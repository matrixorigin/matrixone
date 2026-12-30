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
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/detailyang/go-fallocate"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/indexfile"
	vimemory "github.com/matrixorigin/matrixone/pkg/vectorindex/memory"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/usearchex"
	usearch "github.com/unum-cloud/usearch/golang"
)

// HnswModel struct - This structure shares with Search, Build and Sync
type HnswModel[T types.ArrayElement] struct {
	Id       string
	Index    *usearch.Index
	Path     string
	FileSize int64

	// TmpDir is where this model's local file is created: the LOCAL fileservice scratch
	// volume, resolved once by whoever built the model (see hnswSpillDir). Empty means
	// $TMPDIR, which os.CreateTemp reads from "" -- the behaviour for callers with no
	// fileservice to reach, such as unit tests. Mirrors CagraModel/IvfpqModel.TmpDir.
	TmpDir string

	// info required for build
	MaxCapacity uint
	NThread     uint
	// Headroom is the number of rows a writable load reserves room for beyond the
	// model's current size.
	Headroom uint

	// inflight counts adds that have been ASSIGNED to this index (a slot reserved
	// under HnswBuild.mutex) but not yet completed. A concurrent capacity rollover
	// must wait for this to drain before SaveToFile() saves+destroys the index, so an
	// in-flight worker never adds to a destroyed usearch index or persists a partial
	// one. Build-only; unused for Search/Sync.
	inflight sync.WaitGroup

	// from metadata.  info required for search
	Timestamp int64
	Checksum  string

	// Nrow is the source rows this generation indexes and BuildTS is the transaction
	// SnapshotTS its content was built from. Both 0 when the metadata row predates the
	// columns -- read as unknown, never as "empty" or "built at the epoch".
	Nrow    int64
	BuildTS int64

	// Bounds is the trained range an int8/uint8 model maps its vectors with.
	Bounds QuantizeBounds

	// for cdc update
	Dirty atomic.Bool
	View  bool
	Len   atomic.Int64

	// view memory byffer for search
	buffer []byte

	// hold keeps the index-file cache entry a viewed model maps; set only once the model is
	// loaded.
	hold *fileservice.IndexFileHold

	// files is the storage engine and index-file cache the model file is read through when
	// the caller's sqlproc has no process, as for the sync that owns the model; nil takes them
	// from the process.
	files *indexfile.Files
}

// indexFile is an open model file, as indexfile.File.
type indexFile interface {
	FDPath() string
	Keep() *fileservice.IndexFileHold
	Close() error
}

// openIndexFile reads a model file through the index-file layer, from files or else from
// sqlproc's process. It returns nil when there is no storage engine, or no index-file cache
// and cached is set; the model is then read through SQL. Tests replace it.
var openIndexFile = func(sqlproc *sqlexec.SqlProcess, files *indexfile.Files, ref indexfile.Ref, tempDir string, cached bool) (indexFile, error) {
	if env := indexfile.NewEnv(sqlproc, files, nil, ""); env.Engine == nil || cached && env.Cache == nil {
		return nil, nil
	}
	f, err := indexfile.OpenWithProcess(sqlproc, files, ref, tempDir)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// writeIndexFile stores a model file through the index-file layer; tests replace it.
var writeIndexFile = func(sqlproc *sqlexec.SqlProcess, files *indexfile.Files, txn client.TxnOperator, ref indexfile.Ref,
	src io.Reader, tempDir string, run func(sql string) error) (int64, error) {
	size, _, err := indexfile.Write(sqlproc.GetContext(), indexfile.NewEnv(sqlproc, files, txn, tempDir), ref, src, run)
	return size, err
}

// indexFileRef names the model file in tblcfg's storage table by the MD5 its metadata row
// records: a sync rewrites the model under the same id, so the 32-bit CRC is not used.
func (idx *HnswModel[T]) indexFileRef(tblcfg vectorindex.IndexTableConfig) indexfile.Ref {
	return indexfile.Ref{
		DB:       tblcfg.DbName,
		Table:    tblcfg.IndexTable,
		IndexID:  idx.Id,
		Tag:      int64(vectorindex.Tag_ModelChunk),
		Size:     idx.FileSize,
		Checksum: idx.Checksum,
	}
}

// New HnswModel struct
// NewHnswModelForBuild creates an empty model holding up to max_capacity rows, with room
// reserved for the first reserve of them (max_capacity when reserve is 0).
func NewHnswModelForBuild[T types.ArrayElement](id string, cfg vectorindex.IndexConfig, nthread int, max_capacity uint, reserve uint, tmpdir string) (*HnswModel[T], error) {
	var err error
	idx := &HnswModel[T]{TmpDir: tmpdir}

	idx.Id = id
	idx.NThread = uint(nthread)
	idx.MaxCapacity = max_capacity
	if reserve == 0 || reserve > max_capacity {
		reserve = max_capacity
	}

	err = idx.initIndex(cfg, reserve)
	if err != nil {
		return nil, err
	}

	return idx, nil
}

func (idx *HnswModel[T]) initIndex(cfg vectorindex.IndexConfig, reserve uint) (err error) {
	idx.Index, err = usearch.NewIndex(cfg.Usearch)
	if err != nil {
		return err
	}

	defer func() {
		if err != nil {
			if idx.Index != nil {
				idx.Index.Destroy()
				idx.Index = nil
			}
		}
	}()

	err = idx.Index.Reserve(reserve)
	if err != nil {
		return err
	}

	err = idx.Index.ChangeThreadsAdd(idx.NThread)
	if err != nil {
		return err
	}

	err = idx.Index.ChangeThreadsSearch(idx.NThread)
	if err != nil {
		return err
	}

	return nil
}

// Destroy the struct
func (idx *HnswModel[T]) Destroy() error {
	return idx.destroy(false)
}

// destroy is Destroy of a model a newer version has replaced when superseded: its
// index-file hold is then released without counting as a use.
func (idx *HnswModel[T]) destroy(superseded bool) error {
	// Release the index handle, the on-disk file and the buffer independently: they do
	// not depend on each other, so returning early on the first error used to leak the
	// remaining two for the lifetime of the process. Collect the outcomes instead.
	var errs error
	if idx.Index != nil {
		if err := idx.Index.Destroy(); err != nil {
			errs = errors.Join(errs, err)
		} else {
			idx.Index = nil
		}
	}

	if len(idx.Path) > 0 {
		// remove the file
		if _, err := os.Stat(idx.Path); err == nil || os.IsExist(err) {
			if err := os.Remove(idx.Path); err != nil {
				errs = errors.Join(errs, err)
			}
		}
		idx.Path = ""
	}

	if idx.buffer != nil {
		idx.buffer = nil
	}

	// The hold outlives the mapping: it is released only once the index is destroyed.
	if idx.hold != nil && idx.Index == nil {
		if superseded {
			idx.hold.ReleaseSuperseded()
		} else {
			idx.hold.Release()
		}
		idx.hold = nil
	}

	return errs
}

// Save the index to file
// saveToFileCheckSum computes the on-disk checksum in SaveToFile. Indirected as a var so tests
// can stub it to exercise the failure/cleanup path (#25630).
var saveToFileCheckSum = vectorindex.CheckSum

func (idx *HnswModel[T]) SaveToFile() error {

	if idx.Index == nil {
		// index is nil. ignore
		return nil
	}

	if idx.buffer != nil {
		// model is in memory buffer. ignore
		return nil
	}

	if !idx.Dirty.Load() {
		// nothing change. ignore
		return nil
	}

	// delete old file
	oldpath := idx.Path
	if len(oldpath) > 0 {
		// remove the file
		if _, err := os.Stat(oldpath); err == nil || os.IsExist(err) {
			err := os.Remove(oldpath)
			if err != nil {
				return err
			}
		}
	}
	idx.Path = ""

	// Capture the vector count while the index is still alive: SaveToFile destroys the handle
	// below, and ToInsertSql needs the count for the metadata row.
	if n, lerr := idx.Index.Len(); lerr == nil {
		idx.Len.Store(int64(n))
	}

	empty, err := idx.Empty()
	if err != nil {
		return err
	}
	if empty {
		// A later CDC batch may reload this model before SaveInTxn deletes
		// the old file. Forget its contents but keep Id and Dirty for the delete.
		idx.FileSize = 0
		idx.Checksum = ""
		logutil.Infof("HnswModel.SaveToFile: empty index idx=%s, destroy only", idx.Id)
		err = idx.Index.Destroy()
		if err != nil {
			return err
		}
		idx.Index = nil
		return nil
	}

	// save to file, on the LOCAL fileservice volume when the builder resolved one
	f, err := os.CreateTemp(idx.TmpDir, "hnsw")
	if err != nil {
		return err
	}
	// os.CreateTemp opens the file; we only need its (now reserved) name — usearch's
	// Index.Save and CheckSum reopen the path themselves. Close our handle immediately,
	// otherwise every save leaks a file descriptor (#25630). The deferred cleanup removes the
	// temp file on any failure below (idx.Path is set to fpath only on success), so a partial
	// file is never orphaned on disk.
	fpath := f.Name()
	_ = f.Close()
	// destroyed indicates whether GPU/native memory has been freed; used by the
	// deferred cleanup to distinguish "save/checksum failed, tar is bogus, drop it"
	// from "save+checksum succeeded but Destroy failed, tar is VALID, keep it".
	destroyed := false
	defer func() {
		if idx.Path != fpath && !destroyed {
			os.Remove(fpath)
		}
	}()

	logutil.Infof("HnswModel.SaveToFile: idx=%s calling Save -> %s", idx.Id, fpath)
	t0 := time.Now()
	if err = idx.Index.Save(fpath); err != nil {
		logutil.Errorf("HnswModel.SaveToFile: Save FAILED idx=%s after %v: %v", idx.Id, time.Since(t0), err)
		return err
	}
	saveDur := time.Since(t0)
	fi, _ := os.Stat(fpath)
	savedBytes := int64(0)
	if fi != nil {
		savedBytes = fi.Size()
	}
	logutil.Infof("HnswModel.SaveToFile: Save done idx=%s in %v (%d bytes)", idx.Id, saveDur, savedBytes)

	// get new checksum
	chksum, err := saveToFileCheckSum(fpath)
	if err != nil {
		logutil.Errorf("HnswModel.SaveToFile: CheckSum FAILED idx=%s: %v", idx.Id, err)
		return err
	}
	idx.Checksum = chksum

	// Record the successfully-saved artifact BEFORE attempting Destroy. A Destroy
	// failure does not invalidate the on-disk file, and letting the deferred cleanup
	// remove it here would lose committed data.
	idx.Path = fpath

	// free memory
	if err = idx.Index.Destroy(); err != nil {
		logutil.Errorf("HnswModel.SaveToFile: Destroy FAILED idx=%s (file RETAINED at %s): %v", idx.Id, fpath, err)
		return err
	}
	destroyed = true
	idx.Index = nil

	return nil
}

// PreparePersistence finishes the model artifact before SQL or admission checks.
func (idx *HnswModel[T]) PreparePersistence() error {
	if err := idx.SaveToFile(); err != nil {
		return err
	}
	if idx.Path == "" {
		idx.FileSize = 0
		return nil
	}
	fi, err := os.Stat(idx.Path)
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return moerr.NewInvalidInputNoCtx("index artifact must be a regular file")
	}
	idx.FileSize = fi.Size()
	if idx.Checksum == "" {
		idx.Checksum, err = vectorindex.CheckSum(idx.Path)
	}
	return err
}

// WriteIndexFile writes the artifact prepared by this model's native owner as its chunk rows in
// txn through the index-file layer, which caches it on this CN; run executes one statement in
// txn. files is nil when sqlproc's process has the storage engine and the cache.
func (idx *HnswModel[T]) WriteIndexFile(sqlproc *sqlexec.SqlProcess, files *indexfile.Files, tblcfg vectorindex.IndexTableConfig,
	txn client.TxnOperator, run func(sql string) error) error {
	if idx.Path == "" || idx.FileSize == 0 {
		return nil
	}
	fp, err := os.Open(idx.Path)
	if err != nil {
		return err
	}
	defer fp.Close()
	size, err := writeIndexFile(sqlproc, files, txn, idx.indexFileRef(tblcfg), io.NewSectionReader(fp, 0, idx.FileSize), idx.spillDir(sqlproc), run)
	if err != nil {
		return err
	}
	if size != idx.FileSize {
		return moerr.NewInternalErrorNoCtxf("hnsw index %s: wrote %d bytes, want %d", idx.Id, size, idx.FileSize)
	}
	return nil
}

func (idx *HnswModel[T]) ToDeleteSql(cfg vectorindex.IndexTableConfig) ([]string, error) {
	sqls := make([]string, 0, 2)

	sql := fmt.Sprintf("DELETE FROM %s WHERE %s = %s", sqlquote.QualifiedIdent(cfg.DbName, cfg.IndexTable), catalog.Hnsw_TblCol_Storage_Index_Id, sqlquote.String(idx.Id))
	sqls = append(sqls, sql)
	sql = fmt.Sprintf("DELETE FROM %s WHERE %s = %s", sqlquote.QualifiedIdent(cfg.DbName, cfg.MetadataTable), catalog.Hnsw_TblCol_Metadata_Index_Id, sqlquote.String(idx.Id))
	sqls = append(sqls, sql)

	return sqls, nil
}

// is the index empty
func (idx *HnswModel[T]) Empty() (bool, error) {
	if idx.Index == nil {
		return false, moerr.NewInternalErrorNoCtx("usearch index is nil")
	}

	sz, err := idx.Index.Len()
	if err != nil {
		return false, err
	}
	return (sz == 0), nil
}

// check the index is full, i.e. 10K vectors
func (idx *HnswModel[T]) Full() (bool, error) {
	if idx.Index == nil {
		return false, moerr.NewInternalErrorNoCtx("usearch index is nil")
	}
	sz, err := idx.Index.Len()
	if err != nil {
		return false, err
	}
	return (sz == idx.MaxCapacity), nil
}

// EnsureRoom grows the reservation of a loaded writable model to hold n more rows, up to its
// capacity.
func (idx *HnswModel[T]) EnsureRoom(n uint) error {
	if idx.Index == nil || idx.View {
		return nil
	}
	size, err := idx.Index.Len()
	if err != nil {
		return err
	}
	reserved, err := idx.Index.Capacity()
	if err != nil {
		return err
	}
	want := min(size+n, max(idx.MaxCapacity, size))
	if want <= reserved {
		return nil
	}
	return idx.Index.Reserve(want)
}

// USearch reserves uint64(-1) for deleted slots. There is no spare BIGINT
// value, so keep -1 alone in a one-row model, under native key 0. Ordinary
// model IDs end in a numeric sequence; the suffix survives reloads through
// the existing index_id column and distinguishes this model from a real 0.
const minusOneSuffix = ":pk-1"

func (idx *HnswModel[T]) minusOneModel() bool {
	return strings.HasSuffix(idx.Id, minusOneSuffix)
}

func (idx *HnswModel[T]) nativeKey(key int64) (uint64, bool) {
	if idx.minusOneModel() {
		return 0, key == -1
	}
	return uint64(key), key != -1
}

// add vector to the index
func (idx *HnswModel[T]) Add(key int64, vec []T) error {
	if idx.View {
		return moerr.NewInternalErrorNoCtx("usearch Add not support when readonly view = true")
	}

	if idx.Index == nil {
		return moerr.NewInternalErrorNoCtx("usearch index is nil")
	}
	native, ok := idx.nativeKey(key)
	if !ok {
		return moerr.NewInternalErrorNoCtx("hnsw key does not belong to model")
	}
	idx.Dirty.Store(true)
	idx.Len.Add(1)

	if vec == nil {
		return moerr.NewInternalErrorNoCtx("usearch query is nil")
	}

	dim, err := idx.Index.Dimensions()
	if err != nil {
		return err
	}

	if uint(len(vec)) != dim {
		return moerr.NewInternalErrorNoCtx(fmt.Sprintf("usearch dimension not match (expected %d but got %d)", dim, len(vec)))
	}

	ptr, stored, err := ToStorage(vec, idx.Index.GetConfig().Quantization, idx.Bounds)
	if err != nil {
		return err
	}
	defer runtime.KeepAlive(stored)
	return idx.Index.AddUnsafe(native, ptr)
}

// add vector without increment the counter.  concurrency add will increment the counter before Add
func (idx *HnswModel[T]) AddWithoutIncr(key int64, vec []T) error {
	if idx.View {
		return moerr.NewInternalErrorNoCtx("usearch Add not support when readonly view = true")
	}

	if idx.Index == nil {
		return moerr.NewInternalErrorNoCtx("usearch index is nil")
	}
	native, ok := idx.nativeKey(key)
	if !ok {
		return moerr.NewInternalErrorNoCtx("hnsw key does not belong to model")
	}
	idx.Dirty.Store(true)
	//idx.Len.Add(1)

	if vec == nil {
		return moerr.NewInternalErrorNoCtx("usearch query is nil")
	}

	dim, err := idx.Index.Dimensions()
	if err != nil {
		return err
	}

	if uint(len(vec)) != dim {
		return moerr.NewInternalErrorNoCtx("usearch dimension not match")
	}

	ptr, stored, err := ToStorage(vec, idx.Index.GetConfig().Quantization, idx.Bounds)
	if err != nil {
		return err
	}
	defer runtime.KeepAlive(stored)
	return idx.Index.AddUnsafe(native, ptr)
}

// remove key
func (idx *HnswModel[T]) Remove(key int64) error {
	if idx.View {
		return moerr.NewInternalErrorNoCtx("usearch Remove not support when readonly view = true")
	}

	if idx.Index == nil {
		return moerr.NewInternalErrorNoCtx("usearch index is nil")
	}
	native, ok := idx.nativeKey(key)
	if !ok {
		return moerr.NewInternalErrorNoCtx("hnsw key does not belong to model")
	}
	idx.Dirty.Store(true)
	idx.Len.Add(-1)
	return idx.Index.Remove(native)
}

// contains key
func (idx *HnswModel[T]) Contains(key int64) (found bool, err error) {
	if idx.Index == nil {
		return false, moerr.NewInternalErrorNoCtx("usearch index is nil")
	}
	native, ok := idx.nativeKey(key)
	if !ok {
		return false, nil
	}
	return idx.Index.Contains(native)
}

// hnswSpillDir returns where a model's local file belongs: the LOCAL fileservice volume, not
// $TMPDIR. A model is multi-GB and the load path MMAPS it for the entry's whole cache lifetime,
// so on a host where $TMPDIR is a tmpfs the "off-heap" index is really sitting in RAM -- the
// memory the index cache governor budgets. The LOCAL volume is also the one provisioned for
// exactly this, while /tmp is frequently small or slow.
//
// Mirrors what ivfpq/cagra FetchArtifact already does. HostSpillDir returns "" when there is no
// LOCAL fileservice, and os.CreateTemp reads "" as $TMPDIR, so unit tests and one-shot tools keep
// today's behaviour with no branch at the call sites.
// spillDir is this model's scratch directory: whatever the builder already resolved, else
// resolved now from the request. Mirrors ivfpq/cagra FetchArtifact's TmpDir-then-HostSpillDir.
func (idx *HnswModel[T]) spillDir(sqlproc *sqlexec.SqlProcess) string {
	if idx.TmpDir != "" {
		return idx.TmpDir
	}
	return hnswSpillDir(sqlproc)
}

func hnswSpillDir(sqlproc *sqlexec.SqlProcess) string {
	if sqlproc == nil {
		return ""
	}
	if sqlproc.Proc == nil {
		// A background / ISCP job runs on a SqlContext with no process.Process, so there is
		// no FileService to reach from here. Those callers resolve the directory themselves
		// and hand it to NewHnswSync -- see pkg/iscp, which does the same for fulltext2.
		return ""
	}
	return vimemory.HostSpillDir(sqlproc.GetTopContext(), sqlproc.Proc.Base.FileService, sqlproc.GetService())
}

func (idx *HnswModel[T]) LoadIndexFromBuffer(
	sqlproc *sqlexec.SqlProcess,
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	nthread int64,
	view bool) (err error) {

	var (
		fp          *os.File
		stream_chan = make(chan executor.Result, 2)
		error_chan  = make(chan error, 2)
		wg          sync.WaitGroup
	)

	if idx.Index != nil {
		// index already loaded. ignore
		return nil
	}

	if !view {
		return moerr.NewInternalError(sqlproc.GetContext(), "LoadIndexFromBuffer only enable when view = true")
	}
	idx.View = true

	// file is the model file read through the index-file layer: the model maps it through
	// its descriptor and keeps the hold on its cache entry until Destroy.
	var file indexFile
	if len(idx.Path) == 0 {
		if file, err = openIndexFile(sqlproc, idx.files, idx.indexFileRef(tblcfg), idx.spillDir(sqlproc), false); err != nil {
			return err
		}
	}
	if file != nil {
		defer file.Close()
	}

	// ownsTempFile records that THIS call created the spill file, so only a file we
	// created is unlinked after the mapping is established. A caller-supplied Path is
	// left alone.
	ownsTempFile := false
	if len(idx.Path) == 0 && file == nil {
		// Stream index chunks from DB into a temp file, then let usearch
		// mmap it via View(). This keeps the index data entirely off the
		// Go heap, eliminating GC pressure for multi-GB indexes.

		ownsTempFile = true
		fp, err = os.CreateTemp(idx.spillDir(sqlproc), "hnsw")
		if err != nil {
			return err
		}
		// Assign Path immediately so the deferred cleanup can always
		// find and remove the temp file, even if errors occur before
		// the streaming phase completes.
		idx.Path = fp.Name()
		defer func() {
			if fp != nil {
				fp.Close()
			}
			if err != nil {
				// clean up on error
				idx.Destroy()
			}
		}()

		err = fallocate.Fallocate(fp, 0, idx.FileSize)
		if err != nil {
			return err
		}

		// run streaming sql
		sql := fmt.Sprintf("SELECT chunk_id, data from %s WHERE index_id = %s", sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.IndexTable), sqlquote.String(idx.Id))

		ctx, cancel := context.WithCancelCause(sqlproc.GetTopContext())
		defer cancel(nil)

		wg.Add(1)
		go func() {
			defer func() {
				close(stream_chan)
				wg.Done()
			}()
			_, err2 := runSql_streaming(ctx, sqlproc, sql, stream_chan, error_chan)
			if err2 != nil {
				error_chan <- err2
				return
			}
		}()

		// incremental load from database
		sql_closed := false
		for !sql_closed {
			sql_closed, err = idx.loadChunk(ctx, sqlproc, stream_chan, error_chan, fp)
			if err != nil {
				// notify the producer to stop the sql streaming
				cancel(err)
				break
			}
		}

		// wait for the sql streaming to be closed. make sure all the remaining
		// results in stream_chan are closed.
		if !sql_closed {
			for res := range stream_chan {
				res.Close()
			}
		}

		wg.Wait()

		if err == nil {
			// fetch potential remaining errors from error_chan
			select {
			case err = <-error_chan:
			default:
			}
		}

		if err != nil {
			return
		}

		fp.Close()
		fp = nil
	}

	path := idx.Path
	if file != nil {
		path = file.FDPath()
	} else {
		// verify checksum from file
		chksum, err := vectorindex.CheckSum(idx.Path)
		if err != nil {
			return err
		}
		if chksum != idx.Checksum {
			return moerr.NewInternalError(sqlproc.GetContext(), "Checksum mismatch with index file")
		}
	}

	usearchidx, err := usearch.NewIndex(idxcfg.Usearch)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			usearchidx.Destroy()
			if idx.Index == usearchidx {
				idx.Index = nil
			}
		}
	}()

	err = usearchidx.ChangeThreadsSearch(uint(nthread))
	if err != nil {
		return err
	}

	err = usearchidx.ChangeThreadsAdd(uint(nthread))
	if err != nil {
		return err
	}

	// View() mmaps the file — data stays off Go heap, OS can page out
	// under memory pressure.
	err = usearchidx.View(path)
	if err != nil {
		return err
	}

	// Unlink the spill file now that it is mapped. unlink() drops the directory entry,
	// not the inode: usearch holds the mapping (mmap MAP_SHARED, PROT_READ) and its own
	// descriptor open until Destroy(), so reads keep faulting in from the still-live
	// inode and the blocks are released only when that mapping goes away -- including on
	// a crash, via process teardown. Without this a killed CN leaves a full-size model
	// behind in the LOCAL fileservice volume with nothing to ever collect it.
	//
	// Only a file this call created is unlinked; Path is cleared so Destroy skips the
	// remove and a later reload recreates its own temp file.
	if ownsTempFile {
		if rerr := os.Remove(idx.Path); rerr != nil && !os.IsNotExist(rerr) {
			logutil.Warnf("HnswModel.LoadIndexFromBuffer: unlink spill file %s: %v", idx.Path, rerr)
		} else {
			idx.Path = ""
		}
	}

	// always get the number of item and capacity when model loaded.
	idx.Index = usearchidx
	idxLen, err := idx.Index.Len()
	if err != nil {
		return err
	}
	idx.Len.Store(int64(idxLen))

	logutil.Debugf("HnswModel.LoadIndex idx %s, len = %d\n", idx.Id, idxLen)

	idx.MaxCapacity, err = idx.Index.Capacity()
	if err != nil {
		return err
	}

	if file != nil {
		idx.hold = file.Keep()
	}
	return nil
}

// load chunk from database
func (idx *HnswModel[T]) loadChunk(ctx context.Context,
	sqlproc *sqlexec.SqlProcess,
	stream_chan chan executor.Result,
	error_chan chan error,
	fp *os.File) (stream_closed bool, err error) {
	var res executor.Result
	var ok bool

	procCtx := sqlproc.GetContext()

	select {
	case res, ok = <-stream_chan:
		if !ok {
			return true, nil
		}
	case err = <-error_chan:
		return false, err
	case <-procCtx.Done():
		return false, context.Cause(procCtx)
	case <-ctx.Done():
		return false, context.Cause(ctx)
	}

	bat := res.Batches[0]
	defer res.Close()

	chunkIds := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
	for i, chunkId := range chunkIds {
		data := bat.Vecs[1].GetRawBytesAt(i)

		offset := chunkId * vectorindex.MaxChunkSize
		_, err = fp.Seek(offset, io.SeekStart)
		if err != nil {
			return false, err
		}

		_, err = fp.Write(data)
		if err != nil {
			return false, err
		}
	}
	return false, nil
}

// load index from database
// TODO: loading file is tricky.
// 1. we need to know the size of the file.
// 2. Write Zero to file to have a pre-allocated size
// 3. SELECT chunk_id, data from index_table WHERE index_id = id.  Result will be out of order
// 4. according to the chunk_id, seek to the offset and write the chunk
// 5. check the checksum to verify the correctness of the file
func (idx *HnswModel[T]) LoadIndex(
	sqlproc *sqlexec.SqlProcess,
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	nthread int64,
	view bool) (err error) {

	var (
		fp          *os.File
		stream_chan = make(chan executor.Result, 2)
		error_chan  = make(chan error, 2)
		wg          sync.WaitGroup
	)

	if idx.Index != nil {
		// index already loaded. ignore
		return nil
	}

	if idx.FileSize == 0 && len(idx.Path) == 0 {
		// indx is newly created and not save to file yet so simply create a usearch index here
		reserve := idx.MaxCapacity
		if idx.Headroom > 0 && idx.Headroom < reserve {
			reserve = idx.Headroom
		}
		return idx.initIndex(idxcfg, reserve)
	}

	if len(idx.Checksum) == 0 {
		// Checksum is empty.  We shouldn't get the file from database
		return moerr.NewInternalErrorNoCtx("checksum is empty.  Cannot read index file from database")
	}

	// file is the model file read through the index-file layer. Load copies it, so it is
	// closed once loaded and the model holds nothing; a reload after Unload opens it again,
	// so it is used only with a cache to open it from.
	var file indexFile
	if len(idx.Path) == 0 {
		if file, err = openIndexFile(sqlproc, idx.files, idx.indexFileRef(tblcfg), idx.spillDir(sqlproc), true); err != nil {
			return err
		}
	}
	if file != nil {
		defer file.Close()
	}

	if len(idx.Path) == 0 && file == nil {

		// create tempfile for writing
		fp, err = os.CreateTemp(idx.spillDir(sqlproc), "hnsw")
		if err != nil {
			return err
		}

		// Assign Path immediately so cleanup can find the file on error.
		idx.Path = fp.Name()

		defer func() {
			if fp != nil {
				fp.Close()
				fp = nil
			}

			if err != nil || view {
				// On error: always remove the temp file.
				// On success with view: Load() copies data to C heap,
				// file is no longer needed.
				if len(idx.Path) > 0 {
					os.Remove(idx.Path)
					idx.Path = ""
				}
			}
		}()

		err = fallocate.Fallocate(fp, 0, idx.FileSize)
		if err != nil {
			return err
		}

		// run streaming sql
		sql := fmt.Sprintf("SELECT chunk_id, data from %s WHERE index_id = %s", sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.IndexTable), sqlquote.String(idx.Id))

		ctx, cancel := context.WithCancelCause(sqlproc.GetTopContext())
		defer cancel(nil)

		wg.Add(1)
		go func() {

			defer func() {
				close(stream_chan)
				wg.Done()
			}()
			_, err2 := runSql_streaming(ctx, sqlproc, sql, stream_chan, error_chan)
			if err2 != nil {
				error_chan <- err2
				return
			}
		}()

		// incremental load from database
		sql_closed := false
		for !sql_closed {
			sql_closed, err = idx.loadChunk(ctx, sqlproc, stream_chan, error_chan, fp)
			if err != nil {
				// notify the producer to stop the sql streaming
				cancel(err)
				break
			}
		}

		// wait for the sql streaming to be closed. make sure all the remaining
		// results in stream_chan are closed.
		if !sql_closed {
			for res := range stream_chan {
				res.Close()
			}
		}

		wg.Wait()

		if err == nil {
			// fetch potential remaining errors from error_chan
			select {
			case err = <-error_chan:
			default:
			}
		}

		if err != nil {
			return
		}

		fp.Close()
		fp = nil

	}

	path := idx.Path
	if file != nil {
		path = file.FDPath()
	} else {
		// check checksum
		chksum, err := vectorindex.CheckSum(idx.Path)
		if err != nil {
			return err
		}
		if chksum != idx.Checksum {
			return moerr.NewInternalError(sqlproc.GetContext(), "Checksum mismatch with the index file")
		}
	}

	usearchidx, err := usearch.NewIndex(idxcfg.Usearch)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			usearchidx.Destroy()
			if idx.Index == usearchidx {
				idx.Index = nil
			}
		}
	}()

	err = usearchidx.ChangeThreadsSearch(uint(nthread))
	if err != nil {
		return err
	}

	err = usearchidx.ChangeThreadsAdd(uint(nthread))
	if err != nil {
		return err
	}

	if view {
		err = usearchidx.Load(path)
		if err != nil {
			return err
		}
		idx.View = true
	} else {
		err = usearchidx.Load(path)
		if err != nil {
			return err
		}
		var size uint
		if size, err = usearchidx.Len(); err != nil {
			return err
		}
		idx.MaxCapacity = uint(idxcfg.IndexCapacity)
		if idx.minusOneModel() {
			idx.MaxCapacity = 1
		}
		err = usearchidx.Reserve(max(size, min(idx.MaxCapacity, size+idx.Headroom)))
		if err != nil {
			return err
		}
	}

	// always get the number of item and capacity when model loaded.
	idx.Index = usearchidx
	idxLen, err := idx.Index.Len()
	if err != nil {
		return err
	}
	idx.Len.Store(int64(idxLen))

	logutil.Debugf("HnswModel.LoadIndex idx %s, len = %d\n", idx.Id, idxLen)

	if view {
		idx.MaxCapacity, err = idx.Index.Capacity()
		if err != nil {
			return err
		}
	}

	return nil
}

// unload
func (idx *HnswModel[T]) Unload() error {
	if idx.View {
		return moerr.NewInternalErrorNoCtx("Unload not support when View = true")
	}

	if idx.Index == nil {
		return moerr.NewInternalErrorNoCtx("usearch index is nil")
	}

	idxLen, err := idx.Index.Len()
	if err != nil {
		return err
	}
	logutil.Debugf("HnswModel.Unload idx %s, len = %d\n", idx.Id, idxLen)

	// SaveToFile will check Dirty bit. If dirty is true, save to file before unload
	err = idx.SaveToFile()
	if err != nil {
		return err
	}

	// SaveToFile will release the usearch index when dirty is true so always check nil index
	if idx.Index != nil {
		err := idx.Index.Destroy()
		if err != nil {
			return err
		}
		// reset variable
		idx.Index = nil
	}
	return nil
}

// Call usearch.Search
func (idx *HnswModel[T]) Search(query []T, limit uint) (keys []usearch.Key, distances []float32, err error) {
	return idx.SearchWithMembership(query, limit, nil, false)
}

// SearchWithMembership searches for the nearest limit keys that membership holds; a nil
// membership searches every key. With exact, it measures the distance of each key both
// membership and the index hold instead of traversing the graph: it reads the keys of a
// cbitmap, sorted64 or paged bitmap membership, and tests every indexed key against a bloom.
func (idx *HnswModel[T]) SearchWithMembership(query []T, limit uint, membership docfilter.MembershipFilter, exact bool) (keys []usearch.Key, distances []float32, err error) {
	keys, scores, err := idx.searchShard(context.Background(), query, limit, membership, exact, false)
	return keys, scores.native, err
}

// A shard fills just one result buffer. The public model API still exposes
// USearch's float32 slots. SQL merges wide scores before any cast.
type shardScores struct {
	native []float32
	wide   []float64
}

func (s shardScores) at(i int) float64 {
	if s.wide != nil {
		return s.wide[i]
	}
	return float64(s.native[i])
}

func (idx *HnswModel[T]) searchShard(ctx context.Context, query []T, limit uint, membership docfilter.MembershipFilter, exact, wide bool) (keys []usearch.Key, scores shardScores, err error) {
	if idx.Index == nil {
		return nil, shardScores{}, moerr.NewInternalErrorNoCtx("usearch index is nil")
	}

	if query == nil {
		return nil, shardScores{}, moerr.NewInternalErrorNoCtx("usearch query is nil")
	}

	dim, err := idx.Index.Dimensions()
	if err != nil {
		return nil, shardScores{}, err
	}

	if uint(len(query)) != dim {
		return nil, shardScores{}, moerr.NewInternalErrorNoCtx("usearch dimension not match")
	}

	kind := idx.Index.GetConfig().Quantization
	ptr, stored, err := ToStorage(query, kind, idx.Bounds)
	if err != nil {
		return nil, shardScores{}, err
	}
	defer runtime.KeepAlive(stored)
	// A native filter would test 0, including in the exact by-keys path.
	// Test the singleton's logical key once before measuring its distance.
	singleton := idx.minusOneModel()
	if singleton && membership != nil {
		if _, err := docfilter.CMembershipOf(membership); err != nil {
			return nil, shardScores{}, err
		}
		if !membership.Test(types.EncodeFixed(int64(-1))) {
			return nil, shardScores{}, nil
		}
		membership = nil
	}
	switch {
	case wide:
		// Indexes over native bytes have the identity mapping. A trained
		// quantizer would require different score units.
		if (kind == usearch.I8 || kind == usearch.U8) && !storedAsIs(query, kind, idx.Bounds) {
			return nil, shardScores{}, moerr.NewInternalErrorNoCtx("wide hnsw scores require native byte storage")
		}
		keys, scores.wide, err = usearchex.FilteredSearch64(idx.Index, ptr, limit, membership, exact)
	case membership == nil:
		keys, scores.native, err = idx.Index.SearchUnsafe(ptr, limit)
	default:
		keys, scores.native, err = usearchex.FilteredSearchUnsafeWithMembership(idx.Index, ptr, limit, membership, exact)
	}
	if err != nil {
		return nil, shardScores{}, err
	}
	if singleton && len(keys) > 0 {
		if len(keys) != 1 || keys[0] != 0 {
			return nil, shardScores{}, moerr.NewInternalErrorNoCtx("invalid hnsw singleton model")
		}
		keys[0] = ^usearch.Key(0)
	}
	if wide {
		// Native ranking protects candidates before the shard limit. Recompute
		// just the survivors with the scalar SQL kernel on this CPU, using
		// the same stored operands that were used for the search.
		if len(keys) != 0 && kind != usearch.I8 && kind != usearch.U8 {
			op := metric.Metric_InnerProduct
			if idx.Index.GetConfig().Metric == usearch.L2sq {
				op = metric.Metric_L2sqDistance
			}
			switch q := stored.(type) {
			case []float64:
				err = rescore(ctx, idx, q, op, keys, scores.wide)
			case []float32:
				err = rescore(ctx, idx, q, op, keys, scores.wide)
			case []types.Float16:
				err = rescore(ctx, idx, q, op, keys, scores.wide)
			case []types.BF16:
				err = rescore(ctx, idx, q, op, keys, scores.wide)
			default:
				err = moerr.NewInternalErrorNoCtx("unsupported hnsw score storage")
			}
			if err != nil {
				return nil, shardScores{}, err
			}
		}
		// Preserve the index overflow error before sqrt or global truncation.
		// The range check must never replace the double score used for ranking.
		for _, d := range scores.wide {
			if _, err := metric.CheckFiniteDist(float32(d), "vector index search"); err != nil {
				return nil, shardScores{}, err
			}
		}
	} else {
		RescaleDistances(scores.native, kind, idx.Bounds)
		if err := metric.CheckFiniteDists(scores.native, "vector index search"); err != nil {
			return nil, shardScores{}, err
		}
	}
	return keys, scores, nil
}

// rescore reuses one vector per shard and preserves full precision until
// global top-k selection. The singleton model exposes key -1 as native 0.
func rescore[T types.ArrayElement, E float64 | float32 | types.Float16 | types.BF16](ctx context.Context, idx *HnswModel[T], q []E, op metric.MetricType, keys []usearch.Key, scores []float64) error {
	distance, err := metric.ResolveDistanceFn[E, float64](op)
	if err != nil {
		return err
	}
	v := make([]E, len(q))
	for i, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		native, ok := idx.nativeKey(int64(key))
		if !ok {
			return moerr.NewInternalErrorNoCtx("invalid hnsw candidate key")
		}
		if err := usearchex.GetVector(idx.Index, native, v); err != nil {
			return err
		}
		scores[i], err = distance(v, q)
		if err != nil {
			return err
		}
	}
	return nil
}
