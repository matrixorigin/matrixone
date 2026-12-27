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
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	hnswrt "github.com/matrixorigin/matrixone/pkg/vectorindex/hnsw/plugin/runtime"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/indexfile"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// CdcSync is the main function to update hnsw index via CDC.  SQL function hnsw_cdc_update() will call this function.

var runTxn = sqlexec.RunTxn

type HnswSync[T types.ArrayElement] struct {
	indexes []*HnswModel[T]
	idxcfg  vectorindex.IndexConfig
	tblcfg  vectorindex.IndexTableConfig
	uid     string
	ts      int64
	ninsert atomic.Int32
	ndelete atomic.Int32
	nupdate atomic.Int32
	current *HnswModel[T]
	last    *HnswModel[T]
	idxname string

	// tmpDir is the LOCAL fileservice scratch volume, resolved once at construction: the
	// model-creating helpers below have no SqlProcess in scope, and this type is what
	// pkg/iscp drives the CDC sync through.
	tmpDir string

	// files is the storage engine and index-file cache the model files are read and written
	// through, as an ISCP sync supplies them; nil takes them from sqlproc's process.
	files *indexfile.Files

	// buildTS is the data version the synced generations reflect, supplied by the ISCP
	// consumer from the iteration it is applying. 0 means unknown.
	buildTS int64

	// bounds is the range an int8/uint8 index maps its vectors with: the type range of a
	// vecint8/vecuint8 column (baseBounds), the range in the dict table, or, for an index
	// whose dict table holds none, trained from the first rows it syncs and written there
	// on Save (newBounds).
	bounds     QuantizeBounds
	baseBounds QuantizeBounds
	newBounds  bool

	// headroom is the number of rows the change being applied can add to a model.
	headroom uint
}

// newModel creates a model for rows that do not fit the existing ones.
func (s *HnswSync[T]) newModel(maxcap uint) (*HnswModel[T], error) {
	m, err := NewHnswModelForBuild[T](s.getModelId(), s.idxcfg, int(s.tblcfg.ThreadsBuild), maxcap, s.headroom, s.tmpDir)
	if err != nil {
		return nil, err
	}
	m.Bounds = s.bounds
	m.Headroom = s.headroom
	return m, nil
}

// setupBounds gives an int8/uint8 sync the bounds its models map their vectors with. A model
// created while no bounds were known holds no vectors and takes the bounds once they are.
func (s *HnswSync[T]) setupBounds(cdc *vectorindex.VectorIndexCdc[T]) {
	if !NeedsQuantizeBounds(s.idxcfg.Usearch.Quantization) {
		return
	}
	if !s.bounds.Set {
		s.findBounds(cdc)
	}
	if !s.bounds.Set {
		return
	}
	for _, m := range s.indexes {
		if !m.Bounds.Set {
			m.Bounds = s.bounds
		}
	}
}

func (s *HnswSync[T]) findBounds(cdc *vectorindex.VectorIndexCdc[T]) {
	if s.tblcfg.DictTable != "" {
		defer func() { s.newBounds = s.bounds.Set }()
	}
	if s.baseBounds.Set {
		s.bounds = s.baseBounds
		return
	}
	sample := make([][]T, 0, len(cdc.Data))
	for _, e := range cdc.Data {
		if len(e.Vec) > 0 {
			sample = append(sample, e.Vec)
		}
	}
	if len(sample) > 0 {
		s.bounds = TrainQuantizeBounds(sample)
	}
}

// SetBuildTS records the data version this sync's generations will reflect: the upper bound of
// the change range being applied. The ISCP consumer takes it from DataRetriever.GetToTS.
func (s *HnswSync[T]) SetBuildTS(ts int64) { s.buildTS = ts }

func (s *HnswSync[T]) RunOnce(sqlproc *sqlexec.SqlProcess, cdc *vectorindex.VectorIndexCdc[T]) (err error) {

	defer s.Destroy()
	err = s.Update(sqlproc, cdc)
	if err != nil {
		return err
	}

	err = s.Save(sqlproc)
	if err != nil {
		return err
	}

	return nil
}

// syncSpillDir prefers the directory the caller resolved. A CDC sync is driven from pkg/iscp on
// a SqlContext with no process.Process, so hnswSpillDir cannot find a FileService from the
// SqlProcess alone; the ISCP writer resolves it from the executor's root FileService and passes
// it in, exactly as the fulltext2 consumer does for its tail spills. The sqlproc fallback covers
// any caller that does have a Process.
func syncSpillDir(sqlproc *sqlexec.SqlProcess, spillDir string) string {
	if spillDir != "" {
		return spillDir
	}
	return hnswSpillDir(sqlproc)
}

func NewHnswSync[T types.ArrayElement](sqlproc *sqlexec.SqlProcess,
	db string,
	tbl string,
	idxname string,
	idxdefs []*plan.IndexDef,
	vectype int32,
	dimension int32,
	spillDir string,
	files *indexfile.Files) (*HnswSync[T], error) {
	var err error

	var idxtblcfg vectorindex.IndexTableConfig
	var param vectorindex.HnswParam
	var sessionCapacity int64

	idxtblcfg.DbName = db
	idxtblcfg.SrcTable = tbl
	idxtblcfg.KeyPartType = vectype

	// GetResolveVariableFunc() is nil because of internal SQL proc don't have ResolveVariableFunc().
	if sqlproc.GetResolveVariableFunc() != nil {
		val, err := sqlproc.GetResolveVariableFunc()("hnsw_threads_build", true, false)
		if err != nil {
			return nil, err
		}
		idxtblcfg.ThreadsBuild = vectorindex.GetConcurrencyForBuild(val.(int64))

		idxcap, err := sqlproc.GetResolveVariableFunc()("hnsw_max_index_capacity", true, false)
		if err != nil {
			return nil, err
		}
		sessionCapacity = idxcap.(int64)
	} else {
		idxtblcfg.ThreadsBuild = vectorindex.GetConcurrencyForBuild(0)
	}

	for i, idxdef := range idxdefs {
		idxtbl := idxdef.IndexTableName
		algotyp := idxdef.IndexAlgoTableType
		if len(idxdef.Parts) != 1 {
			return nil, moerr.NewInternalError(sqlproc.GetContext(), "HnswSync: number of index parts != 1")
		}

		if i == 0 {
			idxtblcfg.KeyPart = idxdef.Parts[0]
			paramstr := idxdef.IndexAlgoParams
			if len(paramstr) > 0 {
				err := json.Unmarshal([]byte(paramstr), &param)
				if err != nil {
					return nil, err
				}
			}
		}

		if algotyp == catalog.Hnsw_TblType_Metadata {
			idxtblcfg.MetadataTable = idxtbl
		} else if algotyp == catalog.Hnsw_TblType_Storage {
			idxtblcfg.IndexTable = idxtbl
		} else if algotyp == catalog.Hnsw_TblType_Dict {
			idxtblcfg.DictTable = idxtbl
		}
	}

	var idxcfg vectorindex.IndexConfig
	idxcfg.Type = "hnsw"

	idxcfg.Usearch.Dimensions = uint(dimension)

	idxcfg.Usearch.Quantization, err = StorageQuantization(param.Quantization, vectype)
	if err != nil {
		return nil, err
	}

	connectivity, err := hnswrt.ParseConnectivity(param.M)
	if err != nil {
		return nil, err
	}
	idxcfg.Usearch.Connectivity = connectivity

	// default L2Sq
	metrictype, ok := metric.OpTypeToUsearchMetric[param.OpType]
	if !ok {
		return nil, moerr.NewInternalError(sqlproc.GetContext(), "Invalid op_type")
	}
	idxcfg.Usearch.Metric = metrictype

	if len(param.EfConstruction) > 0 {
		val, err := strconv.Atoi(param.EfConstruction)
		if err != nil {
			return nil, err
		}
		idxcfg.Usearch.ExpansionAdd = uint(val)
	}
	// ef_search
	if len(param.EfSearch) > 0 {
		val, err := strconv.Atoi(param.EfSearch)
		if err != nil {
			return nil, err
		}
		idxcfg.Usearch.ExpansionSearch = uint(val)
	}

	//os.Stderr.WriteString(fmt.Sprintf("idxtblcfg: %v\n", idxtblcfg))
	//os.Stderr.WriteString(fmt.Sprintf("idxcfg: %v\n", idxcfg))

	// max_index_capacity: the index's own option, else the session variable; 0 sizes each
	// model from the host memory budget.
	explicitCapacity := sessionCapacity
	if len(param.MaxIndexCapacity) > 0 {
		if explicitCapacity, err = strconv.ParseInt(param.MaxIndexCapacity, 10, 64); err != nil {
			return nil, err
		}
	}
	if idxcfg.IndexCapacity, err = PlanCapacity(explicitCapacity, idxcfg.Usearch); err != nil {
		return nil, err
	}

	// load metadata
	indexes, _, err := LoadModels[T](sqlproc, idxtblcfg)
	if err != nil {
		return nil, err
	}
	var bounds QuantizeBounds
	if len(indexes) > 0 {
		bounds = indexes[0].Bounds
	} else if bounds, err = LoadQuantizeBounds(sqlproc, idxtblcfg.DbName, idxtblcfg.DictTable); err != nil {
		return nil, err
	}

	// assume CDC run in single thread
	// model id for CDC is cdc:1:0:timestamp
	uid := fmt.Sprintf("%s:%d:%d", "cdc", 1, 0)
	sync := &HnswSync[T]{indexes: indexes, idxcfg: idxcfg, tblcfg: idxtblcfg, uid: uid, idxname: idxname,
		tmpDir: syncSpillDir(sqlproc, spillDir), files: files, baseBounds: BaseBounds(vectype), bounds: bounds}
	// Monotonic metadata timestamp (the cross-CN cache-freshness generation) — strictly greater
	// than every existing model row, not a bare wall-clock value. See nextTimestamp. (Save
	// recomputes it just before writing; this initial value keeps the uid:ts model id unique.)
	sync.ts = sync.nextTimestamp()

	// save all model to local by LoadIndex and Unload
	err = sync.DownloadAll(sqlproc)
	if err != nil {
		// DownloadAll may have committed earlier models' local files (view=false keeps them) before a
		// later model failed. runHnsw only Destroys a non-nil sync, so those files would orphan; free
		// them here before abandoning the sync.
		sync.Destroy()
		return nil, err
	}

	return sync, nil
}

func (s *HnswSync[T]) Destroy() {
	for _, m := range s.indexes {
		m.Destroy()
	}
	s.indexes = nil
}

func (s *HnswSync[T]) DownloadAll(sqlproc *sqlexec.SqlProcess) (err error) {

	for _, m := range s.indexes {
		// LoadMetadata builds models with an empty TmpDir. Point each at the directory the ISCP
		// writer already resolved (syncSpillDir) before LoadIndex creates its local file, so
		// view=false spills land there -- reclaimable by HostSpillDir.sweepOnce -- instead of
		// os.TempDir(), which hnswSpillDir falls back to when the SqlContext has no Process.
		m.TmpDir = s.tmpDir
		m.files = s.files
		err = m.LoadIndex(sqlproc, s.idxcfg, s.tblcfg, s.tblcfg.ThreadsBuild, false)
		if err != nil {
			return
		}
		err = m.Unload()
		if err != nil {
			return
		}
	}

	return
}

func (s *HnswSync[T]) checkContains(sqlproc *sqlexec.SqlProcess, cdc *vectorindex.VectorIndexCdc[T]) (maxcap uint, midx []int, err error) {
	err_chan := make(chan error, s.tblcfg.ThreadsBuild)

	// try to find index cap
	cdclen := len(cdc.Data)

	midx = make([]int, cdclen)
	// reset idx to -1
	for i := range midx {
		midx[i] = -1
	}

	ninsert := int32(0)
	nupdate := int32(0)
	ndelete := int32(0)
	for _, row := range cdc.Data {
		switch row.Type {
		case vectorindex.CDC_INSERT:
			ninsert++
		case vectorindex.CDC_UPSERT:
			nupdate++
		case vectorindex.CDC_DELETE:
			ndelete++
		}
	}

	s.ninsert.Store(ninsert)
	s.nupdate.Store(nupdate)
	s.ndelete.Store(ndelete)

	logutil.Infof("hnsw_cdc_update[%p]: INPUT db=%s, table=%s, index=%s, cdc: len=%d, ninsert = %d, ndelete = %d, nupdate = %d\n",
		s,
		s.tblcfg.DbName, s.tblcfg.SrcTable, s.idxname,
		len(cdc.Data), s.ninsert.Load(), s.ndelete.Load(), s.nupdate.Load())

	// update max capacity from indexes
	maxcap = uint(s.idxcfg.IndexCapacity)
	for _, m := range s.indexes {
		if maxcap < m.MaxCapacity {
			maxcap = m.MaxCapacity
		}
	}

	// skip check when all cdc are inserts
	if ninsert == int32(len(cdc.Data)) {
		// all insert
		return maxcap, midx, nil
	}

	// find corresponding indexes
	for i, m := range s.indexes {
		err = m.LoadIndex(sqlproc, s.idxcfg, s.tblcfg, s.tblcfg.ThreadsBuild, false)
		if err != nil {
			return 0, nil, err
		}

		var wg sync.WaitGroup

		nthread := int(s.tblcfg.ThreadsBuild)
		for k := 0; k < nthread; k++ {
			wg.Add(1)
			go func(tid int) {
				defer wg.Done()
				for j, row := range cdc.Data {

					if j%nthread != tid {
						continue
					}

					if row.Type == vectorindex.CDC_INSERT {
						continue
					}

					// IMPORTANT: always check key exists even with INSERT.  Even it is INSERT, key may exist in model
					if midx[j] == -1 {
						found, err := m.Contains(row.PKey)
						if err != nil {
							err_chan <- err
							return
						}
						if found {
							//os.Stderr.WriteString(fmt.Sprintf("searching... found model %d row %d\n", i, j))
							midx[j] = i
						}
					}

				}
			}(k)
		}

		wg.Wait()
		if len(err_chan) > 0 {
			return 0, nil, <-err_chan
		}

		err = m.Unload()
		if err != nil {
			return 0, nil, err
		}
	}

	// check UPSERT is actual INSERT or UPDATE
	if nupdate > 0 {
		nupdate_insert := int32(0)
		nupdate_update := int32(0)
		for i, row := range cdc.Data {
			if row.Type == vectorindex.CDC_UPSERT {
				if midx[i] == -1 {
					// this is INSERT
					nupdate_insert += 1

				} else {
					// this is UPDATE
					nupdate_update += 1
				}
			}
		}
		s.ninsert.Add(nupdate_insert)
		s.nupdate.Store(nupdate_update)
	}

	return maxcap, midx, nil
}

func (s *HnswSync[T]) insertAllInParallel(sqlproc *sqlexec.SqlProcess, maxcap uint, midx []int, cdc *vectorindex.VectorIndexCdc[T]) error {
	// Reserve the exceptional row before starting workers. Its native index
	// allocation and add need no lock and never change the regular cursor.
	for j, row := range cdc.Data {
		if row.PKey == -1 && midx[j] == -1 && row.Type != vectorindex.CDC_DELETE {
			m, err := s.newMinusOneModel()
			if err != nil {
				return err
			}
			if err := m.Add(row.PKey, row.Vec); err != nil {
				return err
			}
			midx[j] = len(s.indexes) - 1
		}
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	err_chan := make(chan error, s.tblcfg.ThreadsBuild)

	nthread := int(s.tblcfg.ThreadsBuild)
	for i := 0; i < nthread; i++ {
		wg.Add(1)
		go func(tid int) {
			defer wg.Done()

			for j, row := range cdc.Data {

				if j%nthread != tid {
					continue
				}

				// skip delete with key not found in model
				if row.Type == vectorindex.CDC_DELETE {
					continue
				}

				// Only INSERT or UPSERT with midx[j] == -1 need to add to model
				if midx[j] != -1 {
					// key exists and ignore
					continue
				}

				// make sure last model won't unload when full and return full
				// don't unload any model here. Quite dangerous and There is no harm not to unload because
				// cdc size max is 8192.  Model will eventually unload when save.
				last, _, err := s.getLastModelAndIncrForSync(sqlproc, maxcap, &mu)
				if err != nil {
					err_chan <- err
					return
				}

				// Len counter already incremented in getLastModelAndIncrForSync. Do the
				// physical add. If it fails (e.g. usearch rejects a duplicate key), roll back
				// the reserved Len slot so the logical Len does not diverge from the physical
				// index size, and propagate the error instead of dropping it — otherwise the
				// sync reports success on a partially-applied batch (#25629).
				if err := last.AddWithoutIncr(row.PKey, row.Vec); err != nil {
					last.Len.Add(-1)
					err_chan <- err
					return
				}
			}
		}(i)
	}

	wg.Wait()

	if len(err_chan) > 0 {
		return <-err_chan
	}

	return nil
}

func (s *HnswSync[T]) setupModel(sqlproc *sqlexec.SqlProcess, maxcap uint) error {

	s.current = (*HnswModel[T])(nil)
	// A singleton can be the newest model after build or sync. Never
	// admit ordinary inserts into it, even after its row is deleted.
	s.last = nil
	for i := len(s.indexes) - 1; i >= 0; i-- {
		if !s.indexes[i].minusOneModel() {
			s.last = s.indexes[i]
			break
		}
	}
	if s.last == nil || uint(s.last.Len.Load()) >= s.last.MaxCapacity {
		newmodel, err := s.newModel(maxcap)
		if err != nil {
			return err
		}
		s.indexes = append(s.indexes, newmodel)
		s.last = newmodel
		return nil
	}
	if err := s.last.LoadIndex(sqlproc, s.idxcfg, s.tblcfg, s.tblcfg.ThreadsBuild, false); err != nil {
		return err
	}
	return s.last.EnsureRoom(s.headroom)
}

func (s *HnswSync[T]) sequentialUpdate(sqlproc *sqlexec.SqlProcess, maxcap uint, midx []int, cdc *vectorindex.VectorIndexCdc[T]) error {

	for i, row := range cdc.Data {

		switch row.Type {
		case vectorindex.CDC_UPSERT:
			if midx[i] == -1 {
				// cannot find key from existing model. simple insert
				last, err := s.getLastModel(sqlproc, maxcap, row.PKey)
				if err != nil {
					return err
				}
				// insert
				err = last.Add(row.PKey, row.Vec)
				if err != nil {
					return err
				}

				break

			}
			current, err := s.getCurrentModel(sqlproc, midx[i])
			if err != nil {
				return err
			}

			// update
			err = current.Remove(row.PKey)
			if err != nil {
				return err
			}

			err = current.Add(row.PKey, row.Vec)
			if err != nil {
				return err
			}

		case vectorindex.CDC_DELETE:
			if midx[i] == -1 {
				// cannot find key from existing models. ignore it
				//os.Stderr.WriteString("DELETE NOT FOUND\n")
				continue
			}

			current, err := s.getCurrentModel(sqlproc, midx[i])
			if err != nil {
				return err
			}

			// delete
			err = current.Remove(row.PKey)
			if err != nil {
				return err
			}

		case vectorindex.CDC_INSERT:
			last, err := s.getLastModel(sqlproc, maxcap, row.PKey)
			if err != nil {
				return err
			}

			// insert
			err = last.Add(row.PKey, row.Vec)
			if err != nil {
				return err
			}
		}

	}
	return nil
}

func (s *HnswSync[T]) Update(sqlproc *sqlexec.SqlProcess, cdc *vectorindex.VectorIndexCdc[T]) error {
	var err error

	start := time.Now()

	s.headroom = uint(len(cdc.Data))
	for _, m := range s.indexes {
		m.Headroom = s.headroom
	}

	// check contains and find the correspoding index id
	maxcap, midx, err := s.checkContains(sqlproc, cdc)
	if err != nil {
		return err
	}

	t := time.Now()

	checkidxElapsed := t.Sub(start)

	s.setupBounds(cdc)

	// setup s.last and s.current model. s.late will point to the last model in metadata and s.current is nil
	err = s.setupModel(sqlproc, maxcap)
	if err != nil {
		return err
	}

	logutil.Infof("hnsw_cdc_update[%p]: ACTUAL db=%s, table=%s, index=%s, cdc: len=%d, ninsert = %d, ndelete = %d, nupdate = %d\n",
		s,
		s.tblcfg.DbName, s.tblcfg.SrcTable, s.idxname,
		len(cdc.Data), s.ninsert.Load(), s.ndelete.Load(), s.nupdate.Load())

	if len(cdc.Data) == int(s.ninsert.Load()) {
		// pure insert and insert into parallel
		err = s.insertAllInParallel(sqlproc, maxcap, midx, cdc)
		if err != nil {
			return err
		}

	} else {
		// perform sequential update in single thread
		err = s.sequentialUpdate(sqlproc, maxcap, midx, cdc)
		if err != nil {
			return err
		}
	}

	// Unload models which are full
	for _, m := range s.indexes {
		if m.Index != nil {
			full, err := m.Full()
			if err != nil {
				return err
			}
			if full {
				err = m.Unload()
				if err != nil {
					return err
				}
			}
		}
	}

	t2 := time.Now()
	updateElapsed := t2.Sub(t)
	logutil.Infof("hnsw_cdc_update[%p]: time elapsed: checkidx %d ms, update %d ms",
		s, checkidxElapsed.Milliseconds(), updateElapsed.Milliseconds())
	return nil
}

// nextTimestamp allocates a metadata timestamp strictly greater than every existing model row.
// The metadata timestamp is the cross-CN cache-freshness generation (MAX(timestamp), see
// cachegen), so it must be MONOTONIC — not merely microsecond-resolution wall-clock. time.Now()
// alone is not enough: CREATE and CDC may run on different CNs with clock skew, or a local clock
// may step backward, in which case a fresh wall-clock value could be <= an unchanged model row's
// timestamp; since CDC only replaces the dirty model, MAX(timestamp) would then stay == the
// value a warm remote CN loaded, and IsStale would miss the update. Allocating above the current
// max enforces the ordering regardless of the clock. Correct because CDC is single-writer per
// index (ISCP job ownership): s.indexes (loaded at NewHnswSync) reflects the current persisted
// max and no concurrent writer can insert between this read and the write.
func (s *HnswSync[T]) nextTimestamp() int64 {
	var maxTs int64
	for _, m := range s.indexes {
		if m != nil && m.Timestamp > maxTs {
			maxTs = m.Timestamp
		}
	}
	if now := time.Now().UnixMicro(); now > maxTs {
		return now
	}
	return maxTs + 1
}

func (s *HnswSync[T]) Save(sqlproc *sqlexec.SqlProcess) error {
	invalidate, err := s.SaveInTxn(sqlproc)
	if err == nil && invalidate != nil {
		invalidate()
	}
	return err
}

// SaveInTxn writes dirty models into the caller's transaction. Run the returned
// invalidation only after commit, so readers cannot refill the cache from the
// previous generation while the new files and watermark are still uncommitted.
// A no-op save returns no invalidation.
func (s *HnswSync[T]) SaveInTxn(sqlproc *sqlexec.SqlProcess) (func(), error) {
	s.ts = s.nextTimestamp()
	provenance := sqlexec.HasProvenanceColumns(sqlproc, s.tblcfg.DbName, s.tblcfg.MetadataTable, catalog.Hnsw_TblCol_Metadata_Build_Ts)
	dirty := make([]*HnswModel[T], 0, len(s.indexes))
	for _, idx := range s.indexes {
		if !idx.Dirty.Load() {
			continue
		}
		if err := idx.PreparePersistence(); err != nil {
			return nil, err
		}
		dirty = append(dirty, idx)
	}
	if len(dirty) == 0 {
		return nil, nil
	}
	err := runTxn(sqlproc, func(exec executor.TxnExecutor) error {
		stmt := sqlproc.StatementOption()
		run := func(sql string) error {
			res, err := exec.Exec(sql, stmt)
			res.Close()
			return err
		}
		metas := make([]string, 0, len(dirty))
		ts := s.ts
		for _, idx := range dirty {
			deletes, err := idx.ToDeleteSql(s.tblcfg)
			if err != nil {
				return err
			}
			for _, sql := range deletes {
				if err := run(sql); err != nil {
					return err
				}
			}
			if err := idx.WriteIndexFile(sqlproc, s.files, s.tblcfg, exec.Txn(), run); err != nil {
				return err
			}
			if idx.FileSize == 0 {
				continue
			}
			metas = append(metas, catalog.IndexMetadataRow(provenance, idx.Id, idx.Checksum, ts, idx.FileSize, idx.Len.Load(), s.buildTS))
			ts++
		}
		if s.newBounds {
			if err := run(DictBoundsSql(s.tblcfg.DbName, s.tblcfg.DictTable, s.bounds)); err != nil {
				return err
			}
		}
		if len(metas) > 0 {
			return run(catalog.IndexMetadataInsertSql(s.tblcfg.DbName, s.tblcfg.MetadataTable, provenance, metas))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	key := s.tblcfg.IndexTable
	return func() {
		if sqlproc != nil && sqlproc.SqlCtx != nil {
			if txnOp := sqlproc.SqlCtx.Txn(); txnOp != nil {
				veccache.Cache.InvalidateCommitted(key, txnOp.Txn().CommitTS)
				return
			}
		}
		veccache.Cache.RemoveWithReason(key, veccache.ReasonGenerationChanged)
	}, nil
}

func (s *HnswSync[T]) getModelId() string {
	id := fmt.Sprintf("%s:%d", s.uid, s.ts)
	s.ts++
	return id
}

func (s *HnswSync[T]) getCurrentModel(sqlproc *sqlexec.SqlProcess, idx int) (*HnswModel[T], error) {
	m := s.indexes[idx]
	if s.current != m {
		// check current == last, if not, safe to unload
		if s.current != nil && s.current != s.last {
			s.current.Unload()
		}
		m.LoadIndex(sqlproc, s.idxcfg, s.tblcfg, s.tblcfg.ThreadsBuild, false)
		if err := m.EnsureRoom(s.headroom); err != nil {
			return nil, err
		}
		s.current = m
	}
	return s.current, nil
}

// newMinusOneModel reserves a singleton for an insert. Updates and
// deletes find the existing model through checkContains like any other key.
func (s *HnswSync[T]) newMinusOneModel() (*HnswModel[T], error) {
	for _, m := range s.indexes {
		if m.minusOneModel() && m.Len.Load() != 0 {
			return nil, moerr.NewInternalErrorNoCtx("duplicate hnsw primary key -1")
		}
	}
	m, err := s.newModel(1)
	if err != nil {
		return nil, err
	}
	m.Id += minusOneSuffix
	s.indexes = append(s.indexes, m)
	return m, nil
}

func (s *HnswSync[T]) getLastModel(sqlproc *sqlexec.SqlProcess, maxcap uint, key int64) (*HnswModel[T], error) {
	if key == -1 {
		return s.newMinusOneModel()
	}

	full, err := s.last.Full()
	if err != nil {
		return nil, err
	}

	if full {
		// check current == last, if not, safe to unload
		if s.current != s.last {
			s.last.Unload()
		}

		// model is already full, create a new model for insert
		newmodel, err := s.newModel(maxcap)
		if err != nil {
			return nil, err
		}
		s.indexes = append(s.indexes, newmodel)
		s.last = newmodel

	}
	//os.Stderr.WriteString(fmt.Sprintf("getlast model full %v id = %s\n", full, last.Id))
	return s.last, nil
}

func (s *HnswSync[T]) getLastModelAndIncrForSync(sqlproc *sqlexec.SqlProcess, maxcap uint, mu *sync.Mutex) (*HnswModel[T], bool, error) {

	mu.Lock()
	defer mu.Unlock()

	full := (s.last.Len.Load() >= int64(s.last.MaxCapacity))
	if full {
		// model is already full, create a new model for insert
		newmodel, err := s.newModel(maxcap)
		if err != nil {
			return nil, false, err
		}
		s.indexes = append(s.indexes, newmodel)
		s.last = newmodel

	}
	//os.Stderr.WriteString(fmt.Sprintf("getlast model full %v id = %s\n", full, last.Id))

	// pre-occupy this model by increment a Len counter and do Add() outside the mutex
	// make sure only one call can get full = true
	idxlen := s.last.Len.Add(1)
	full = (idxlen >= int64(s.last.MaxCapacity))
	return s.last, full, nil
}
