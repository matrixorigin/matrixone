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
	"sort"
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
	// fingerprint over the per-model file checksums and key encodings plus the model-row count — see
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

// hnswSearchResult keeps the model that produced each candidate. The heap still compares only
// the embedded raw Distance; the owner is used only after the final top-k order is fixed.
type hnswSearchResult[T types.ArrayElement] struct {
	vectorindex.SearchResult
	model *HnswModel[T]
}

func NewHnswSearch[T types.ArrayElement](idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig) *HnswSearch[T] {
	nthread := vectorindex.GetConcurrency(tblcfg.ThreadsSearch)
	s := &HnswSearch[T]{Idxcfg: idxcfg, Tblcfg: tblcfg, ThreadsSearch: nthread}
	s.Cond = sync.NewCond(&s.Mutex)
	return s
}

// hasExactFloat32CosineIdentity proves input identity only when both sides are float32 values
// stored without narrowing. Equality of quantized or narrowed values cannot prove that the
// original inputs were identical, and usearch Get exposes float32 rather than lossless float64.
func (s *HnswSearch[T]) hasExactFloat32CosineIdentity(query []T, model *HnswModel[T], key int64) (bool, error) {
	if s.Idxcfg.Usearch.Metric != usearch.Cosine {
		return false, nil
	}
	q, ok := any(query).([]float32)
	if !ok || model.Index.GetConfig().Quantization != usearch.F32 {
		return false, nil
	}
	native, belongs := model.nativeKey(key)
	if !belongs {
		return false, nil
	}
	stored, err := model.Index.Get(usearch.Key(native), 1)
	if err != nil {
		return false, err
	}
	if len(stored) != len(q) {
		return false, nil
	}
	for i := range q {
		if math.Float32bits(stored[i]) != math.Float32bits(q[i]) {
			return false, nil
		}
	}
	return true, nil
}

// transformHnswResults applies the selected float32 or wide-score metric transform and
// exact-identity repair after the raw heap has fixed the selected candidates and their raw
// order. Keeping this boundary separate also makes raw-score edge cases deterministic without
// depending on a host kernel.
func (s *HnswSearch[T]) transformHnswResults(
	ctx context.Context,
	query []T,
	results []*hnswSearchResult[T],
	origFuncName string,
	transform func(float64, metric.MetricType, usearch.Metric) float64,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	origMetric := metric.DistFuncNameToMetricType[origFuncName]
	reordered := false
	for _, sr := range results {
		if err := ctx.Err(); err != nil {
			return err
		}
		identical := false
		// Nonfinite scores must reach the metric transform unchanged; an identity
		// probe could otherwise rewrite them to a false exact zero.
		if sr.Distance != 0 && !math.IsNaN(sr.Distance) && !math.IsInf(sr.Distance, 0) && s.Idxcfg.Usearch.Metric == usearch.Cosine {
			var err error
			identical, err = s.hasExactFloat32CosineIdentity(query, sr.model, sr.Id)
			if err != nil {
				return err
			}
			// The executor's child context is canceled on normal return, so use the
			// request context here and stop before another identity read.
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		sr.Distance = transform(sr.Distance, origMetric, s.Idxcfg.Usearch.Metric)
		if identical && sr.Distance != 0 {
			sr.Distance = 0
			reordered = true
		}
	}
	if reordered {
		// Correcting an exact identity can move it across a raw-score near tie. Preserve the
		// selected entries and stable raw order among ties, but publish nearest-first distances.
		sort.SliceStable(results, func(i, j int) bool { return results[i].Distance < results[j].Distance })
	}
	return ctx.Err()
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

type scorePrecision uint8

const (
	floatScores scorePrecision = iota
	byteScores
	wideByteScores
)

// Native byte ranking uses integral keys. Up to 2^24 float32 slots are
// exact, but SQL still needs a double square root. Above that bound even
// the raw score must cross the shard boundary in a wide slot.
func searchPrecision[T types.ArrayElement](q []T, cfg usearch.IndexConfig, bounds QuantizeBounds) scorePrecision {
	if !NeedsQuantizeBounds(cfg.Quantization) || !storedAsIs(q, cfg.Quantization, bounds) {
		return floatScores
	}
	// Both signed and unsigned L2 differences can span the full byte.
	maxTerm := 255 * 255
	switch cfg.Metric {
	case usearch.InnerProduct:
		// Both dot and 1-dot must fit. The most negative signed product
		// has magnitude 128*127, leaving room for the extra one.
		if cfg.Quantization == usearch.I8 {
			maxTerm = 128 * 128
		}
	case usearch.L2sq:
	default:
		return floatScores
	}
	if len(q) > (1<<24)/maxTerm {
		return wideByteScores
	}
	return byteScores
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
	cfg := s.Idxcfg.Usearch
	precision := searchPrecision(query, cfg, s.Indexes[0].Bounds)
	floatIP := cfg.Metric == usearch.InnerProduct && (cfg.Quantization == usearch.F64 ||
		cfg.Quantization == usearch.F32 || cfg.Quantization == usearch.F16 || cfg.Quantization == usearch.BF16)
	wideL2 := cfg.Metric == usearch.L2sq && cfg.Quantization == usearch.F64
	wide := precision == wideByteScores || floatIP || wideL2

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

				keys, scores, err2 := subindex[j].searchShard(ctx, query, indexLimits[start+j], membership, exact, wide)
				if err2 != nil {
					return err2
				}

				for k := range keys {
					heap.Push(&hnswSearchResult[T]{
						SearchResult: vectorindex.SearchResult{Id: int64(keys[k]), Distance: scores.at(k)},
						model:        subindex[j],
					})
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
	results := make([]*hnswSearchResult[T], n)
	transform := metric.DistanceTransformHnsw
	if precision != floatScores {
		transform = metric.DistanceTransformHnsw64
	}
	for i := n - 1; i >= 0; i-- {
		srif := heap.Pop()
		sr, ok := srif.(*hnswSearchResult[T])
		if !ok {
			return nil, nil, moerr.NewInternalError(sqlproc.GetContext(), "heap return key is not int64")
		}
		results[i] = sr
	}
	if cfg.Metric == usearch.Cosine {
		if err := s.transformHnswResults(sqlproc.GetContext(), query, results, origFuncName, transform); err != nil {
			return nil, nil, err
		}
	}
	origMetric := metric.DistFuncNameToMetricType[origFuncName]
	reskeys := make([]int64, n)
	resdistances := make([]float64, n)
	for i, sr := range results {
		reskeys[i] = sr.Id
		switch {
		case cfg.Metric == usearch.Cosine:
			// Cosine was projected once, with exact-identity repair, above.
			resdistances[i] = sr.Distance
		case floatIP:
			// Keep -dot wide through the global top-k, then match scalar inner_product.
			resdistances[i] = metric.RoundDistanceToElemDomain(sr.Distance)
		case wideL2 && origMetric == metric.Metric_L2sqDistance:
			resdistances[i] = sr.Distance
		default:
			resdistances[i] = transform(sr.Distance, origMetric, cfg.Metric)
		}
	}

	// Narrow metrics and the final L2 projection can still overflow float32.
	if _, f64 := any(query).([]float64); f64 && metric.HasFloat64DistanceOverflow[float64](resdistances) {
		return nil, nil, moerr.NewInternalError(sqlproc.GetContext(),
			"vector distance exceeds the float32 range the vector index computes in; a float64 vector of this magnitude is unsupported -- use a smaller-magnitude/normalized column or the exact scalar path")
	}
	if cfg.Metric == usearch.Cosine {
		if err := sqlproc.GetContext().Err(); err != nil {
			return nil, nil, err
		}
	}

	return reskeys, resdistances, nil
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
		found, err := idx.Contains(key)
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
