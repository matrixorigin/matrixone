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
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/concurrent"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	veccache "github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/usearchex"
	usearch "github.com/unum-cloud/usearch/golang"
)

var runSql = sqlexec.RunSql
var runSql_streaming = sqlexec.RunStreamingSql

// This is the HNSW search implementation that implement VectorIndexSearchIf interface
type HnswSearch[T types.ArrayElement] struct {
	Idxcfg        vectorindex.IndexConfig
	Tblcfg        vectorindex.IndexTableConfig
	Indexes       []*HnswModel[T]
	Concurrency   atomic.Int64
	Mutex         sync.Mutex
	Cond          *sync.Cond
	ThreadsSearch int64

	// Generation captured at Load for the cross-CN cache freshness check (IsStale): a CONTENT
	// fingerprint over the per-model file checksums (MD5s) plus the model-row count — see
	// hnswGenerationSql. loadedFp moves on ANY content change (CDC append/delete rewrites a model
	// file, REBUILD/MERGE, or a model emptied) and is clock-independent, so it survives an
	// intermediate empty state that a timestamp-based generation could not. cnUUID/accountID re-query
	// in the background. genValid=false (capture failed) ⇒ IsStale reports stale so the entry is
	// evicted and reloaded.
	cnUUID      string
	accountID   uint32
	loadedFp    uint64
	loadedCount int64
	genValid    bool

	// buildTS is MAX(metadata.build_ts) over the whole metadata read (base generations +
	// cdc_tail frames), captured at metadata read so it reflects the generation searched.
	// 0 = unknown. See BuildTS.
	buildTS int64

	// superseded is set when a newer generation replaced this one: Destroy then releases the
	// models' index-file holds without counting them as a use.
	superseded bool
}

func NewHnswSearch[T types.ArrayElement](idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) *HnswSearch[T] {
	nthread := vectorindex.GetConcurrency(tblcfg.ThreadsSearch)
	s := &HnswSearch[T]{Idxcfg: idxcfg, Tblcfg: tblcfg, ThreadsSearch: nthread}
	s.Cond = sync.NewCond(&s.Mutex)
	return s
}

// acquire lock from a usearch threads
func (s *HnswSearch[T]) lock() {
	// check max threads
	s.Cond.L.Lock()
	defer s.Cond.L.Unlock()
	for s.Concurrency.Load() >= s.ThreadsSearch {
		s.Cond.Wait()
	}
	s.Concurrency.Add(1)
}

// release a lock from a usearch threads
func (s *HnswSearch[T]) unlock() {
	s.Cond.L.Lock()
	defer s.Cond.L.Unlock()
	s.Concurrency.Add(-1)
	s.Cond.Signal()
}

// Search the hnsw index (implement VectorIndexSearch.Search)
func (s *HnswSearch[T]) Search(sqlproc *sqlexec.SqlProcess, anyquery any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {

	query, ok := anyquery.([]T)
	if !ok {
		return nil, nil, moerr.NewInternalErrorNoCtx("query is not []float32")
	}
	if s.Idxcfg.Usearch.Metric == metric.MetricTypeToUsearchMetric[metric.Metric_CosineDistance] {
		// HNSW cosine assumes caller-normalized query vectors. A zero/subnormal query makes usearch's
		// float32 cosine norm underflow, so it cannot be scored to MO's cosine_distance and the search
		// heap discards candidates before any transform. Reject it fail-fast -- do NOT modify the
		// vector (rewriting it would silently disagree with the stored index). A normalized query uses
		// native cosine ANN (#29082).
		if norm, ok := metric.CosineVectorL2Norm(storedFloat32(query, s.Idxcfg.Usearch.Quantization)); !ok {
			return nil, nil, moerr.NewInternalErrorNoCtx(fmt.Sprintf(
				"hnsw cosine search requires a normalized (non-zero, non-subnormal) query vector; its L2 norm %g underflows the float32 domain the index computes in", norm))
		}
	}

	limit := rt.Limit

	if len(s.Indexes) == 0 {
		return []int64{}, []float64{}, nil
	}
	if limit == 0 {
		return []int64{}, []float64{}, nil
	}

	s.lock()
	defer s.unlock()

	indexCounts := make([]uint, len(s.Indexes))
	for i, idx := range s.Indexes {
		if idx.Index == nil {
			return nil, nil, moerr.NewInternalErrorNoCtx("usearch index is nil")
		}
		// Use the index's authoritative cardinality. The atomic Len is updated
		// before some add/remove operations complete, so using it to cap K can
		// transiently undercount after a failed remove and lose valid results.
		indexCounts[i], err = idx.Index.Len()
		if err != nil {
			return nil, nil, err
		}
	}
	exact := rt.Membership != nil && rt.ExactThreshold > 0 && rt.MembershipCount <= rt.ExactThreshold
	if rt.Membership != nil && rt.Iterative && !exact {
		return s.searchIterative(sqlproc, query, indexCounts, rt)
	}
	return s.searchOnce(sqlproc, query, indexCounts, limit, rt.Membership, exact, rt.OrigFuncName)
}

// searchOnce searches every sub-index for its nearest limit keys that membership holds
// (every key when membership is nil) and returns the global best limit, nearest first.
func (s *HnswSearch[T]) searchOnce(
	sqlproc *sqlexec.SqlProcess,
	query []T,
	indexCounts []uint,
	limit uint,
	membership docfilter.MembershipFilter,
	exact bool,
	origFuncName string,
) (keys []int64, distances []float64, err error) {
	indexLimits, limit := boundedHnswSearchLimits(indexCounts, limit)
	if limit == 0 {
		return []int64{}, []float64{}, nil
	}

	// search. The merge heap retains only the global best `limit` candidates, so peak
	// memory is O(limit) rather than O(shard_count * limit) (#25637). Clamp for the int
	// conversion; a KNN LIMIT beyond MaxInt is absurd and would exhaust memory regardless.
	hlimit := limit
	if hlimit > uint(math.MaxInt) {
		hlimit = uint(math.MaxInt)
	}
	heap := vectorindex.NewSearchResultSafeHeap(int(hlimit))

	nthread := int(vectorindex.GetConcurrency(0))
	if nthread > len(s.Indexes) {
		nthread = len(s.Indexes)
	}

	exec := concurrent.NewThreadPoolExecutor(nthread)
	err = exec.Execute(sqlproc.GetContext(),
		len(s.Indexes),
		func(ctx context.Context, thread_id int, start, end int) (err2 error) {
			subindex := s.Indexes[start:end]
			for j := range subindex {
				if ctx.Err() != nil {
					return ctx.Err()
				}

				keys, distances, err2 := subindex[j].SearchWithMembership(query, indexLimits[start+j], membership, exact)
				if err2 != nil {
					return err2
				}

				if err := subindex[j].mergeCandidates(ctx, heap, query, keys, distances); err != nil {
					return err
				}
			}
			return
		})
	if err != nil {
		return nil, nil, err
	}

	// The heap is already bounded to `limit`, so it holds at most `limit` (the global best)
	// results. It is a max-heap: Pop returns the worst (largest distance) first, so fill the
	// buffers back-to-front to produce ascending (nearest-first) order.
	n := heap.Len()
	reskeys := make([]int64, n)
	resdistances := make([]float64, n)
	origMetric := metric.DistFuncNameToMetricType[origFuncName]
	for i := n - 1; i >= 0; i-- {
		srif := heap.Pop()
		sr, ok := srif.(*vectorindex.SearchResult)
		if !ok {
			return nil, nil, moerr.NewInternalError(sqlproc.GetContext(), "heap return key is not int64")
		}
		reskeys[i] = sr.Id
		switch {
		case s.Idxcfg.Usearch.Metric == usearch.InnerProduct:
			// Already in negative-dot units for the merge.
			resdistances[i] = metric.RoundDistanceToElemDomain(sr.Distance)
		case s.Idxcfg.Usearch.Metric == usearch.L2sq && origMetric == metric.Metric_L2sqDistance:
			// Like scalar l2_distance_sq, preserve a recovered float64 square.
			resdistances[i] = sr.Distance
		default:
			resdistances[i] = metric.DistanceTransformHnsw(sr.Distance, origMetric, s.Idxcfg.Usearch.Metric)
		}
	}

	// usearch returns the distance as float32 (usearch_distance_t), so a float64 base whose distance
	// overflows float32 saturates to +/-Inf while the exact scalar stays finite -- silently
	// corrupting the value, Top-K order, and any outer predicate (the derived-table row-loss,
	// #29040 / #29050). Vector distances are a float32 domain, so fail fast rather than serve it.
	if _, f64 := any(query).([]float64); f64 && metric.HasFloat64DistanceOverflow[float64](resdistances) {
		return nil, nil, moerr.NewInternalError(sqlproc.GetContext(),
			"vector distance exceeds the float32 range the vector index computes in; a float64 vector of this magnitude is unsupported -- use a smaller-magnitude/normalized column or the exact scalar path")
	}

	return reskeys, resdistances, nil
}

// mergeCandidates repairs scores before the bounded heap can discard a better
// candidate from another shard. Read the indexed vector, never the potentially
// newer source row (#30987). Scratch belongs to this search of this model.
func (idx *HnswModel[T]) mergeCandidates(ctx context.Context, heap *vectorindex.SearchResultSafeHeap, query []T, keys []usearch.Key, distances []float32) error {
	cfg := idx.Index.GetConfig()
	// Integer dot products cannot lose a fractional part at the offset.
	// Reading I8 back as float32 scales by 1/127 and can turn zero into noise.
	floatIP := cfg.Metric == usearch.InnerProduct && (cfg.Quantization == usearch.F16 ||
		cfg.Quantization == usearch.BF16 || cfg.Quantization == usearch.F32 || cfg.Quantization == usearch.F64)
	var q32, v32 []float32
	var v64 []float64
	for i, key := range keys {
		d := float64(distances[i])
		if cfg.Metric == usearch.InnerProduct {
			// Move the entire shard to -dot units. Adding 1 back to a
			// recovered dot could cancel it again, even in float64.
			d -= 1
		}
		// A float32 1-dot can round to 1 (#36287). A float64 L2 square
		// can become subnormal or zero before the square root (#36288).
		if (floatIP && d == 0) ||
			(cfg.Metric == usearch.L2sq && cfg.Quantization == usearch.F64 && d < 0x1p-126) {
			if err := ctx.Err(); err != nil {
				return err
			}
			var err error
			if cfg.Quantization == usearch.F64 {
				q64, ok := any(query).([]float64)
				if !ok {
					return moerr.NewInternalErrorNoCtx("hnsw float64 index requires a float64 query")
				}
				if v64 == nil {
					v64 = make([]float64, len(query))
				}
				if err := usearchex.GetVector(idx.Index, key, v64); err != nil {
					return err
				}
				if cfg.Metric == usearch.InnerProduct {
					d, err = metric.InnerProduct(q64, v64)
				} else {
					d, err = metric.L2DistanceSq(q64, v64)
				}
			} else {
				if v32 == nil {
					q32 = storedFloat32(query, cfg.Quantization)
					v32 = make([]float32, len(query))
				}
				if err := usearchex.GetVector(idx.Index, key, v32); err != nil {
					return err
				}
				var ip float32
				ip, err = metric.InnerProduct(q32, v32)
				d = float64(ip)
			}
			if err != nil {
				return err
			}
			if _, err := metric.CheckFiniteDist(d, "vector index search"); err != nil {
				return err
			}
		}
		heap.Push(&vectorindex.SearchResult{Id: int64(key), Distance: d})
	}
	return nil
}

// boundedHnswSearchLimits prevents a very large LIMIT from being multiplied by
// the number of index files. Each file can return at most its own cardinality,
// and the final result cannot contain more rows than all files combined. The returned
// limit is also the bound on the merge heap (it retains only the global best `limit`).
func boundedHnswSearchLimits(indexCounts []uint, requested uint) ([]uint, uint) {
	perIndex := make([]uint, len(indexCounts))
	var total uint
	for i, count := range indexCounts {
		perIndex[i] = min(requested, count)
		if total > ^uint(0)-count {
			total = ^uint(0)
		} else {
			total += count
		}
	}
	return perIndex, min(requested, total)
}

func (s *HnswSearch[T]) Contains(key int64) (bool, error) {
	if len(s.Indexes) == 0 {
		return false, nil
	}
	s.lock()
	defer s.unlock()

	for _, idx := range s.Indexes {
		found, err := idx.Index.Contains(uint64(key))
		if err != nil {
			return false, err
		}
		if found {
			return true, nil
		}
	}
	return false, nil
}

// Destroy HnswSearch (implement VectorIndexSearch.Destroy)
func (s *HnswSearch[T]) Destroy() {
	// Through the model's own Destroy, not idx.Index.Destroy(): after Preload a model carries
	// metadata with a nil Index (and possibly a fetched Path), and a load abandoned between
	// Preload and Load reaches here. HnswModel.Destroy nil-checks the handle and also releases
	// the on-disk file and buffer, matching what LoadIndex's error path already does.
	// The cache delivers OnCacheInvalidated before Destroy or not at all for this generation;
	// a retry reuses this object for the next generation, so Destroy clears it.
	superseded := s.superseded
	s.superseded = false
	for _, idx := range s.Indexes {
		idx.destroy(superseded)
	}
	s.Indexes = nil
}

// OnCacheInvalidated records that a newer generation replaced this one.
func (s *HnswSearch[T]) OnCacheInvalidated(reason string) {
	if reason == veccache.ReasonGenerationChanged {
		s.superseded = true
	}
}

// load metadata from database
// LoadMetadata returns the index's model rows and maxBuildTS, the greatest source-table
// commit reflected across ALL metadata rows -- base generations AND cdc_tail frames (which
// LoadIndex later drops from the resident set). It is the coverage point the async-index
// freshness gate reports via BuildTS. 0 = unknown (pre-migration index).
func LoadMetadata[T types.ArrayElement](sqlproc *sqlexec.SqlProcess, dbname string, metatbl string) ([]*HnswModel[T], int64, error) {

	sql := fmt.Sprintf("SELECT * FROM %s ORDER BY timestamp ASC", sqlquote.QualifiedIdent(dbname, metatbl))
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return nil, 0, err
	}
	defer res.Close()

	total := 0
	for _, bat := range res.Batches {
		total += bat.RowCount()
	}

	indexes := make([]*HnswModel[T], 0, total)
	for _, bat := range res.Batches {
		idVec := bat.Vecs[0]
		chksumVec := bat.Vecs[1]
		tsVec := bat.Vecs[2]
		fsVec := bat.Vecs[3]
		for i := 0; i < bat.RowCount(); i++ {
			id := idVec.GetStringAt(i)
			chksum := chksumVec.GetStringAt(i)
			ts := vector.GetFixedAtWithTypeCheck[int64](tsVec, i)
			fs := vector.GetFixedAtWithTypeCheck[int64](fsVec, i)

			idx := &HnswModel[T]{Id: id, Checksum: chksum, Timestamp: ts, FileSize: fs}
			// nrow and build_ts were appended after the original four columns, and the
			// metadata table is created per index at CREATE INDEX -- REINDEX rewrites its rows,
			// not the table -- so an index created before they existed still has four. Read
			// them only when the batch actually carries them; absent means unknown.
			if len(bat.Vecs) > 4 {
				idx.Nrow = vector.GetFixedAtWithTypeCheck[int64](bat.Vecs[4], i)
			}
			if len(bat.Vecs) > 5 {
				idx.BuildTS = vector.GetFixedAtWithTypeCheck[int64](bat.Vecs[5], i)
			}
			indexes = append(indexes, idx)
		}
	}

	var rows, newest int64
	for _, idx := range indexes {
		rows += idx.Nrow
		if idx.BuildTS > newest {
			newest = idx.BuildTS
		}
	}
	logMetadataProvenance(metatbl, len(indexes), rows, newest)

	return indexes, newest, nil
}

// LoadModels is LoadMetadata with every model given the range its index maps vectors with: the
// range in its dict table, else the range of a vecint8/vecuint8 column (tblcfg.KeyPartType).
func LoadModels[T types.ArrayElement](sqlproc *sqlexec.SqlProcess, tblcfg vectorindex.IndexTableConfig) ([]*HnswModel[T], int64, error) {
	indexes, buildTS, err := LoadMetadata[T](sqlproc, tblcfg.DbName, tblcfg.MetadataTable)
	if err != nil {
		return nil, 0, err
	}
	bounds, err := LoadQuantizeBounds(sqlproc, tblcfg.DbName, tblcfg.DictTable)
	if err != nil {
		return nil, 0, err
	}
	if !bounds.Set {
		bounds = BaseBounds(tblcfg.KeyPartType)
	}
	for _, idx := range indexes {
		idx.Bounds = bounds
	}
	return indexes, buildTS, nil
}

// load index from database
func (s *HnswSearch[T]) LoadIndex(sqlproc *sqlexec.SqlProcess, indexes []*HnswModel[T]) ([]*HnswModel[T], error) {
	var err error

	for _, idx := range indexes {
		err = idx.LoadIndexFromBuffer(sqlproc, s.Idxcfg, s.Tblcfg, s.ThreadsSearch, true)
		if err != nil {
			break
		}
	}

	if err != nil {
		for _, idx := range indexes {
			idx.Destroy()
		}
		return nil, err
	}

	return indexes, nil
}

// Preload reads the metadata rows, which carry each model's FileSize -- the cost the following
// Load will claim in host memory. The models are parked on s.Indexes unloaded, so GetIndexSize
// answers before a single model file is read.
func (s *HnswSearch[T]) Preload(sqlproc *sqlexec.SqlProcess) error {
	indexes, buildTS, err := LoadModels[T](sqlproc, s.Tblcfg)
	if err != nil {
		return err
	}
	s.Indexes = indexes
	s.buildTS = buildTS
	return nil
}

// load index from database (implement VectorIndexSearch.LoadFromDatabase)
func (s *HnswSearch[T]) Load(sqlproc *sqlexec.SqlProcess) error {
	// Metadata was read by Preload; a caller that skipped it still gets a correct load.
	indexes := s.Indexes
	if indexes == nil {
		var err error
		if indexes, s.buildTS, err = LoadModels[T](sqlproc, s.Tblcfg); err != nil {
			return err
		}
	}

	if len(indexes) > 0 {
		// load index model
		var err error
		indexes, err = s.LoadIndex(sqlproc, indexes)
		if err != nil {
			s.Indexes = nil
			return err
		}
	}

	s.Indexes = indexes

	// Capture the generation + durable handles for IsStale. Same txn as the load, so the captured
	// generation matches the loaded snapshot. If capture fails here, genValid stays false and
	// IsStale reports the entry as uncheckable-hence-stale (evict + reload to retry capture)
	// rather than pinning it forever — see IsStale.
	s.cnUUID = sqlproc.GetService()
	if acc, e := sqlproc.GetAccountID(); e == nil {
		if fp, count, e2 := loadHnswGeneration(sqlproc, s.Tblcfg); e2 == nil {
			s.accountID, s.loadedFp, s.loadedCount, s.genValid = acc, fp, count, true
		}
	}
	return nil
}

// EmptyGeneration reports a loaded generation with no vectors: no model rows (a freshly created
// index, or the async-build window before the first model is written) or every loaded model empty.
// The cache declines to retain such a generation, so the next query reloads and picks up the
// models once the build writes them -- instead of pinning a vector-less generation until the
// IsStale sweep evicts it. A generation with any populated model is cached normally.
//
// Fails CLOSED: a model whose size cannot be read (Empty errors on a nil usearch handle, or
// usearch Len fails) counts as populated. Reading such a model as vector-less would evict a
// full generation and re-stream every model file on the next query, where the opposite mistake
// only keeps a vector-less generation until the IsStale sweep -- which hnsw has.
func (s *HnswSearch[T]) EmptyGeneration() bool {
	for _, m := range s.Indexes {
		if m == nil {
			continue
		}
		empty, err := m.Empty()
		if err != nil || !empty {
			return false
		}
	}
	return true
}

// hnswViewedBytesPerRow is the HOST cost of one row in a VIEWED (mmap'd) usearch index: the
// per-node bookkeeping usearch keeps outside the mapping (limits_.members * sizeof(node_t)).
//
// Measured against usearch's own memory_usage(), which is what GetIndexSize charges once the
// index is loaded. It is exactly linear in the row count and completely independent of
// dimension -- at 20k rows, dim 32 and dim 512 report the identical 161,536 bytes while the
// model file grows 8x:
//
//	n=5000  dim=32   file=1.4MB   viewed=41536
//	n=5000  dim=512  file=11.0MB  viewed=41536
//	n=20000 dim=32   file=5.5MB   viewed=161536
//	n=20000 dim=512  file=43.9MB  viewed=161536
//	n=50000 dim=128  file=33.0MB  viewed=401536
//
// The deltas are 120000/15000 and 240000/30000 -- 8.000 bytes per row, over a fixed ~1536-byte
// per-thread-context term that is not worth modelling.
const hnswViewedBytesPerRow = 8

// logMetadataProvenance reports what the metadata rows say a loaded index is: how many source
// rows its generations cover, and the newest data version they were built from. build_ts is 0
// for a generation written before the column existed, and for a fulltext2 MERGE, whose content
// has no single source version -- both print as "unknown" rather than as an epoch timestamp.
//
// This is the read side of the provenance columns: without it nrow/build_ts are written and
// never surfaced, and an operator asking "how far behind is this resident index?" has to query
// the hidden metadata table by hand.
func logMetadataProvenance(metatbl string, count int, rows, buildTS int64) {
	if buildTS <= 0 {
		logutil.Infof("%s: loaded %d generation(s), rows=%d, build_ts=unknown", metatbl, count, rows)
		return
	}
	logutil.Infof("%s: loaded %d generation(s), rows=%d, build_ts=%d", metatbl, count, rows, buildTS)
}

// UsesCommitFloor opts live HNSW reads into the local ISCP commit fence.
func (*HnswSearch[T]) UsesCommitFloor() {}

// GetIndexSize charges usearch's native bookkeeping PLUS the mapped model file.
//
// The mmap is reclaimable page cache rather than allocation, so usearch's own figure omits it:
// memory_usage() skips the node and vector bytes whenever viewed_file_ is set (index.hpp:
// `if (!viewed_file_)`), reporting ~1.2% of the file. But it is not free, and it is not only
// page cache. The mapped file stays on disk until Destroy: the index-file cache entry the model
// holds, or the spill file LoadIndexFromBuffer unlinks once View() has mapped it -- and since
// residency is bounded by BYTES alone, the omission is what bounds admission. Charging only the
// bookkeeping lets one client hold N whole models for N distinct named-snapshot timestamps
// while the governor sees a hundredth of them, filling the CN's disk under a cap that looks
// satisfied.
//
// So the file is charged too. It over-states heap, which is the honest trade: the number the
// governor acts on is "bytes this entry keeps the CN from reusing", and for a viewed hnsw model
// that is dominated by the mapping, not by the allocator.
//
// Existing four-column metadata cannot estimate this before Load, so the charge lands after
// materialization. No catalog migration is introduced just to estimate a cache entry.
// BuildTS reports the greatest source-table commit this loaded generation reflects
// (MAX(metadata.build_ts) over base + cdc_tail), for the async-index freshness gate.
func (s *HnswSearch[T]) BuildTS() int64 {
	return s.buildTS
}

func (s *HnswSearch[T]) GetIndexSize() (hostBytes, deviceBytes int64) {
	for _, idx := range s.Indexes {
		if idx == nil {
			continue
		}
		// nrow*8 + FileSize: the allocation, plus the mapping that dominates it.
		//
		// Measured on a viewed index (100k rows, dim 128, 63 MB file): usearch MemoryUsage
		// reports 0.76 MB, while the process's VmRSS grows 67.25 MB -- 107% of the file. The
		// mapping is nominally reclaimable page cache, but reclaiming it makes the next search
		// fault the graph back off disk, so it is resident for as long as the entry is useful.
		// Charging the allocation alone under-states the entry by ~88x. Page tables are a
		// third, far smaller cost (VmPTE grew 0.14 MB, 0.22% of the file, per ADDRESS SPACE not
		// per thread), which FileSize covers by a wide margin.
		//
		// The same formula before and after load. Both terms come from the metadata row, so the
		// pre-load reservation and the post-load charge are the SAME number -- the property the
		// admission decision needs, since a reservation that under-states the charge lets a load
		// blow a budget the pass just declared satisfied. usearch's MemoryUsage() is
		// deliberately not consulted: at 100k and 200k rows it agrees with nrow*8 to within
		// 0.4%, so asking it buys nothing and would make the two paths disagree.
		//
		// A generation written before the nrow column existed contributes 0 for the allocation
		// term; its mapping is still charged.
		hostBytes += idx.Nrow*hnswViewedBytesPerRow + max(idx.FileSize, 0)
	}
	return hostBytes, 0
}

// IsStale reports whether the loaded model has fallen behind persisted data.
// Runs on the housekeeping goroutine via a background auto-commit txn (cnUUID/accountID captured
// at load). A query error ⇒ (true, err): the index was likely dropped/rebuilt, so reclaim the
// dead entry. No captured generation (capture failed at load, or no service to re-query) ⇒
// (true, nil): the entry cannot self-check freshness, so evict it to force a reload that retries
// capture. Returning (false, nil) here would pin a hot entry — whose TTL keeps sliding on every
// search — in cache indefinitely, serving pre-CDC/rebuild data forever; the bounded reload (one
// per freshness sweep) self-heals the moment capture succeeds.
func (s *HnswSearch[T]) IsStale() (bool, error) {
	if !s.genValid || s.cnUUID == "" {
		return true, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	fp, count, err := queryHnswGeneration(ctx, s.cnUUID, s.accountID, s.Tblcfg)
	if err != nil {
		return true, err
	}
	return fp != s.loadedFp || count != s.loadedCount, nil
}

// check config and update some parameters such as ef_search
func (s *HnswSearch[T]) SearchFloat32(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
	keys, dists, err := s.Search(proc, query, rt)
	if err != nil {
		return err
	}
	if keys == nil {
		return nil
	}
	switch ks := keys.(type) {
	case []int64:
		copy(outKeys, ks)
	case []any:
		for i, k := range ks {
			outKeys[i] = k.(int64)
		}
	default:
		return moerr.NewInternalErrorNoCtx("HnswSearch: unknown keys type")
	}
	for i, d := range dists {
		outDists[i] = float32(d)
	}
	return nil
}

// SearchInto is not yet implemented for this algo (box-free LIMIT path); it will migrate
// from the []any Search per the SearchOutput plan. Mirrors fulltext2's SearchFloat32 stub.
func (s *HnswSearch[T]) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return moerr.NewInternalErrorNoCtx("SearchInto not supported")
}
