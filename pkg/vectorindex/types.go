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

package vectorindex

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	usearch "github.com/unum-cloud/usearch/golang"
)

// QUANTIZATION lives in pkg/vectorindex/quantizer: ToVectorType, Int8Params,
// SQLTypeName, TrainInt8, ApplyInt8, and the SQL entry-projection builders.

/*
  HNSW vector index using usearch

  Multiple mini-indexes with max size 10K vectors will be build and search will run usearch.Search concurrently with all mini-indexes.
  Single model file will be splited into chunks and each chunk size is 64K maximum.
*/

const (
	MaxChunkSize = 65536
)

const (
	HNSW    = "HNSW"
	IVFFLAT = "IVFFLAT"
	IVFPQ   = "IVFPQ"
	CAGRA   = "CAGRA"
)

const (
	CDC_INSERT = "I"
	CDC_UPSERT = "U"
	CDC_DELETE = "D"
)

type ChunkTag int64

const (
	Tag_ModelChunk ChunkTag = 0
	// Tag_CdcEvents stores an ordered event log of CDC mutations. Each chunk
	// is a sequence of op-tagged records; replay in chunk_id order produces
	// the (deleted, overflow) state used by the load path. Replaces the
	// earlier two-stream design (separate deleted-pkid list + insert
	// overflow), which lost temporal ordering between DELETE/INSERT events
	// for the same pkid. See cuvs_cdc.md for the full record format.
	Tag_CdcEvents ChunkTag = 1
)

// CdcTailId is the literal index_id under which CDC writes tag=1 event-log
// rows in the storage table for cagra/ivfpq indexes. CDC is single-threaded
// and re-index quiesces it, so this fixed sentinel removes the per-sub-index
// "active id" coordination problem entirely — search reads it once at Load
// time alongside the real sub-index models.
const CdcTailId = "cdc_tail"

// MaxMetadataInsertTuples bounds the metadata rows per INSERT statement. A tail flush writes one
// row per chunk, so a large flush would otherwise build one statement out of hundreds of tuples.
const MaxMetadataInsertTuples = 500

// TailFrameMetaId names the metadata row describing ONE tail frame, keyed by the chunk id the
// frame starts at. That key is what lets the row be referred back to its bytes: chunk ids are
// assigned contiguously in frame order, so a frame owns
// [startChunkId, startChunkId+ceil(filesize/MaxChunkSize)) and any chunk belongs to the row with
// the greatest start id at or below it.
func TailFrameMetaId(startChunkId int64) string {
	return fmt.Sprintf("%s:%d", CdcTailId, startChunkId)
}

// TailFrameMetaPrefix matches every tail frame row and nothing else: base/sub-index ids are
// "<index table>:<ts>:<n>" or ":<n>:<n>:<n>", so they cannot begin with this.
const TailFrameMetaPrefix = CdcTailId + ":"

// TailFrameSQL and NotTailFrameSQL are the two predicates a metadata query needs: the tail
// frames, and their complement, the bases.
//
// The metadata table holds two kinds of row: one per base/sub-index, and one per CDC tail frame.
// A reader that forgets this loads a tail frame AS a base, or folds the tail's bytes into the
// base totals.
//
// The test is prefix_eq, NOT `LIKE 'cdc_tail:%'`. `_` is LIKE's single-character wildcard, so
// that pattern also matches `cdcXtail:...` for any X -- and this predicate is the load-bearing
// boundary between "base generation" and "tail frame": a row on the wrong side is excluded from
// LoadMetadata (a sub-index that never loads), kept by DeleteAllBasesSqls, and deleted by
// DeleteTailSqls. Today's generated ids cannot collide, but the classification must not rest on
// that, and escaping the wildcard would put the answer at the mercy of how one more layer
// handles a backslash.
//
// prefix_eq is bytes.HasPrefix (pkg/sql/plan/function/func_prefix.go): no pattern to interpret,
// and the planner recognizes it as a range predicate, so unlike a substring() comparison it can
// still be served by a prefix scan on index_id.
func TailFrameSQL(indexIdCol string) string {
	return fmt.Sprintf("prefix_eq(%s, %s)", indexIdCol, sqlquote.String(TailFrameMetaPrefix))
}

func NotTailFrameSQL(indexIdCol string) string {
	return fmt.Sprintf("NOT prefix_eq(%s, %s)", indexIdCol, sqlquote.String(TailFrameMetaPrefix))
}

type DistributionMode uint16

const (
	DistributionMode_SINGLE_GPU DistributionMode = iota
	DistributionMode_SHARDED
	DistributionMode_REPLICATED
)

const (
	DistributionMode_SINGLE_GPU_Str = "single"
	DistributionMode_SHARDED_Str    = "sharded"
	DistributionMode_REPLICATED_Str = "replicated"
)

func ValidDistributionMode(val string) bool {
	lists := []string{DistributionMode_SINGLE_GPU_Str,
		DistributionMode_SHARDED_Str,
		DistributionMode_REPLICATED_Str}

	for _, mode := range lists {
		if mode == val {
			return true
		}
	}
	return false
}

// HNSW have two secondary index tables, metadata and index storage.  For new vector index algorithm that share the same secondary tables,
// can use the same IndexTableConfig struct
type IndexTableConfig struct {
	SourceTableID uint64 `json:"source_table_id,omitempty"`
	DbName        string `json:"db"`
	SrcTable      string `json:"src"`
	MetadataTable string `json:"metadata"`
	IndexTable    string `json:"index"`
	DictTable     string `json:"dict,omitempty"`
	IgnoredTable  string `json:"ignored,omitempty"`
	// MaxBadRecords is the number of rows the build may leave out because the index cannot
	// store them; one more fails the build.
	MaxBadRecords int64  `json:"max_bad_records,omitempty"`
	PKey          string `json:"pkey"`
	KeyPart       string `json:"part"`
	OrigFuncName  string `json:"orig_func_name"`
	ThreadsBuild  int64  `json:"threads_build"`
	ThreadsSearch int64  `json:"threads_search"`

	// IVF related
	EntriesTable       string   `json:"entries"`
	CountFromBuildTxn  bool     `json:"count_from_build_txn,omitempty"`
	DataSize           int64    `json:"datasize"`
	Nprobe             uint     `json:"nprobe"`
	PKeyType           int32    `json:"pktype"`
	PKeyEnum           []string `json:"pkenum,omitempty"`
	KeyPartType        int32    `json:"parttype"`
	KeyPartWidth       int32    `json:"partwidth,omitempty"`
	KmeansTrainPercent float64  `json:"kmeans_train_percent"`
	KmeansMaxIteration int64    `json:"kmeans_max_iteration"`
	Limit              uint64   `json:"limit"`
	LowerBoundType     int8     `json:"lower_bound_type"`
	LowerBound         float64  `json:"lower_bound"`
	UpperBoundType     int8     `json:"upper_bound_type"`
	UpperBound         float64  `json:"upper_bound"`
	IncludeColumns     []string `json:"include_columns,omitempty"`
	IncludeColumnTypes []int32  `json:"include_column_types,omitempty"`

	// GPU related
	BatchWindow int64 `json:"batch_window"`
	// GpuMultiSimulation is a test-only knob: when >= 2, the device list is
	// replaced with physical device 0 repeated N times so SHARDED / REPLICATED
	// distribution modes can be exercised on a single-GPU host. 0/1 = real devices.
	GpuMultiSimulation int64 `json:"gpu_multi_simulation"`
}

// HNSW specified parameters
type HnswParam struct {
	M                string `json:"m"`
	EfConstruction   string `json:"ef_construction"`
	OpType           string `json:"op_type"`
	EfSearch         string `json:"ef_search"`
	Async            string `json:"async"`
	MaxIndexCapacity string `json:"max_index_capacity"`
	Quantization     string `json:"quantization"`
}

// IVF specified parameters
type IvfParam struct {
	Lists              string `json:"lists"`
	OpType             string `json:"op_type"`
	Async              string `json:"async"`
	Quantization       string `json:"quantization"`
	Distribution       string `json:"distribution_mode"`
	KmeansTrainPercent string `json:"kmeans_train_percent"`
	KmeansMaxIteration string `json:"kmeans_max_iteration"`
}

// IVF-PQ specified parameters
type IvfpqParam struct {
	Lists               string `json:"lists"`
	M                   string `json:"m"`
	BitsPerCode         string `json:"bits_per_code"`
	OpType              string `json:"op_type"`
	Quantization        string `json:"quantization"`
	Distribution        string `json:"distribution_mode"`
	IncludedColumns     string `json:"included_columns"`
	KmeansTrainPercent  string `json:"kmeans_train_percent"`
	KmeansMaxIteration  string `json:"kmeans_max_iteration"`
	MaxIndexCapacity    string `json:"max_index_capacity"`
	QuantizerTrainLimit string `json:"quantizer_train_limit"`
}

// CAGRA specified parameters
type CagraParam struct {
	M                      string `json:"m"`
	EfConstruction         string `json:"ef_construction"`
	OpType                 string `json:"op_type"`
	EfSearch               string `json:"ef_search"`
	Async                  string `json:"async"`
	Quantization           string `json:"quantization"`
	Distribution           string `json:"distribution_mode"`
	IntermediateGraphDegee string `json:"intermediate_graph_degree"`
	GraphDegee             string `json:"graph_degree"`
	ITopkSize              string `json:"itopk_size"`
	IncludedColumns        string `json:"included_columns"`
	MaxIndexCapacity       string `json:"max_index_capacity"`
	QuantizerTrainLimit    string `json:"quantizer_train_limit"`
}

type IvfflatIndexConfig struct {
	Lists      uint
	Metric     uint16
	InitType   uint16
	Dimensions uint
	Spherical  bool
	Version    int64
	VectorType int32
	// CentroidType is the element type the centroid hidden table is stored in.
	// Entries always keep VectorType (the input/quantization type); centroids may
	// be f32 (decoupled — best recall, fast f32 SIMD search, negligible RAM for
	// few centroids) or follow VectorType (least RAM, narrow-native search). 0 ==
	// unset is treated as T_array_float32. (cuVS allows the same choice.)
	CentroidType       int32
	KmeansTrainPercent float64
	KmeansMaxIteration int64
}

type CuvsIvfIndexConfig struct {
	Lists            uint
	Metric           uint16
	InitType         uint16
	Dimensions       uint
	Spherical        bool
	Version          int64
	VectorType       int32
	Quantization     uint16
	DistributionMode uint16
}

type CuvsCagraIndexConfig struct {
	IntermediateGraphDegree uint64
	GraphDegree             uint64
	ITopkSize               uint64
	Metric                  uint16
	Dimensions              uint
	Version                 int64
	VectorType              int32
	Quantization            uint16
	DistributionMode        uint16
	IncludedColumns         []string
	QuantizerTrainLimit     uint64
}

type CuvsIvfpqIndexConfig struct {
	Lists                  uint
	M                      uint
	BitsPerCode            uint
	Metric                 uint16
	Dimensions             uint
	Quantization           uint16
	DistributionMode       uint16
	Version                int64
	KmeansTrainsetFraction float64
	IncludedColumns        []string
	QuantizerTrainLimit    uint64
}

// This is generalized index config and able to share between various algorithm types.  Simply add your new configuration such as usearch.IndexConfig
type IndexConfig struct {
	Type          string
	OpType        string
	IndexCapacity int64
	Usearch       usearch.IndexConfig
	Ivfflat       IvfflatIndexConfig
	CuvsIvf       CuvsIvfIndexConfig
	CuvsCagra     CuvsCagraIndexConfig
	CuvsIvfpq     CuvsIvfpqIndexConfig
}

// IvfFilterSelection asks an IVF-Flat search to select the entries that pass its
// pushed-down filters once, before the first round, and to search that selection in every
// round. With ExtendLists, each round's lists are extended until they hold
// CandidateFactor × the round's row limit passing entries. With DecideExact, the first
// round searches every list exactly when that reads no more blocks than its lists, or
// than ExactBlocks.
type IvfFilterSelection struct {
	ExtendLists     bool
	CandidateFactor uint64
	DecideExact     bool
	ExactBlocks     int64
	// MaxLists bounds the lists the rounds probe in total; 0 for no bound.
	MaxLists uint64
	// Decided is set once the first round counted; Counted is false when the filters
	// could not be counted, and the search runs its rounds.
	Decided bool
	Counted bool
	Count   uint64
	Exact   bool
	// Selection is the entries that pass the filters, which every round searches.
	Selection interface{ Close() }
}

// Release closes the selection.
func (a *IvfFilterSelection) Release() {
	if a != nil && a.Selection != nil {
		a.Selection.Close()
		a.Selection = nil
	}
}

type RuntimeConfig struct {
	Limit             uint
	Probe             uint
	OrigFuncName      string
	BackgroundQueries []*plan.Query

	// Membership, when non-nil, restricts an HNSW, CAGRA or IVF-PQ search to the
	// primary keys it holds; MembershipCount is the number of keys. With Iterative
	// an HNSW membership search, or a CAGRA / IVF-PQ search, widens in rounds: ResultLimit is the
	// number of rows the query returns, MaxLimit caps Limit (0 = the algorithm's
	// default) and MaxProbe caps Probe (0 = every list).
	Membership      docfilter.MembershipFilter
	MembershipCount uint64
	// ExactThreshold, when non-zero, is the largest MembershipCount an HNSW search scans
	// instead of traversing the graph.
	ExactThreshold uint64
	// ExactFallbackOnShortPage lets filtered HNSW auto retry an underfilled
	// final graph round with an exact membership search in the same index.
	ExactFallbackOnShortPage bool
	// ExactAllLists, on an IVF-Flat search that reads its entries through a relation
	// scanner, reads every list of the index version in one round with the pushed-down
	// filters: an exact search over the entries that pass them.
	ExactAllLists bool
	// FilterSelection, when non-nil on an IVF-Flat search, makes the first round select
	// the entries that pass the pushed-down filters and decide between an exact search over
	// them and the rounds of the index search. The search records the count and the
	// decision in it, so later rounds of the same search see them.
	FilterSelection *IvfFilterSelection
	Iterative       bool
	ResultLimit     uint
	MaxLimit        uint
	MaxProbe        uint

	// FilterJSON is a JSON predicate array forwarded verbatim to CGo
	// (gpu_<idx>_search_with_filter). Empty → unfiltered search path.
	// Go never parses this payload; it's produced by the SQL layer and
	// consumed by the C++ eval_filter_bitmap_cpu.
	FilterJSON string

	// Emit, when non-nil, requests a STREAMING search: instead of returning all
	// results at once, the index yields them in bounded batches by calling Emit once
	// per batch with a *SearchOutput (Search then returns empty keys/distances). Only
	// the fulltext2 index honors it, and only for the no-LIMIT case (return every
	// matching doc, ranked by an upstream ORDER BY) — so it walks and streams without a
	// top-K heap. Other algorithms ignore this field.
	//
	// Emit hands the consumer the SAME box-free container SearchInto fills (see
	// SearchOutput), so the two result paths share one consumer. Ownership differs by
	// path: SearchInto's out is caller-OWNED and reused across queries; an Emit batch is
	// PRODUCER-owned per flush — its out.Keys is a pooled ColumnBuffer the consumer must
	// recycle (PutColumnBuffer) once it has copied the batch out, and out.Include/out.Dists
	// are per-batch and dropped. out.Dists is float32 (matching the T_float32 score column),
	// out.Include is column-major (one nullable ColumnBuffer per FULL index INCLUDE column,
	// segment order) or empty when the caller requested no include columns — so a
	// million-row stream boxes nothing.
	Emit func(out *SearchOutput) error
	// EmitDone, when non-nil with Emit, is closed once the Emit consumer stops: the stream
	// then stops without waiting for its next batch.
	EmitDone <-chan struct{}

	NThreads uint // worker threads: brute-force index; fulltext2 per-query fulltext2_threads_search (0 = GOMAXPROCS)

	// Query-scoped IVF search state. These fields must not be cached on the
	// shared index object because every query can ask for different output
	// columns, push down different predicates, and advance through different
	// search rounds.
	//
	// RuntimeConfig is passed to Search by value. Pointer fields such as
	// IncludeResult and SearchCursor can be mutated by Search and observed by
	// the caller. Value fields such as SearchRoundLimit are
	// copied into Search and do not propagate caller-visible mutations back out.
	RequestedIncludeColumns []string
	PushdownFilterSQL       string
	// PushdownFilters is the typed INDEX_SEARCH_SCAN equivalent of
	// PushdownFilterSQL. Expressions are already rebound to entries-table
	// columns and are applied before the physical round top-k.
	PushdownFilters  []*plan.Expr
	IncludeResult    *IvfIncludeResult
	TargetRows       uint
	SearchRoundLimit uint
	SearchCursor     *IvfSearchCursor
	// IvfPrepareRouteOnly seals centroid routing without opening entry readers.
	IvfPrepareRouteOnly bool
	// IvfRoutePrepared distinguishes an empty prepared route from an uninitialized cursor.
	IvfRoutePrepared bool

	// SearchedBuildTS, when non-nil, receives the build_ts of the generation this search ACTUALLY
	// ran on, captured UNDER the cache entry's read lock (atomic with the search) and observed by
	// the caller after Search returns. A caller that must bound follow-up work to the SAME
	// generation -- the fulltext2 json-probe table_changes tail -- MUST use this, never a
	// post-search GetBuildTS: the entry lock is released when Search returns, so a concurrent
	// evict+reload can publish a NEWER generation before that later read, binding the follow-up
	// above what was searched and silently dropping the rows in the gap between.
	SearchedBuildTS *int64

	// EmptyGeneration, when non-nil, receives the searched index's empty-generation flag
	// captured under the cache entry's read lock during Search/SearchInto. The cache reads
	// it back to decide eviction without touching the underlying algo unsynchronized.
	EmptyGeneration *bool

	// SearchDFCutoff is the fulltext2 high-df term cutoff for this query: a ranked
	// bag-of-words term whose global df/N reaches this fraction is dropped from the BM25
	// search (0 = off). It is query-scoped and MUST travel here, not be cached on the shared
	// index object, because different sessions/queries can set different cutoffs against the
	// same warm cache entry. Other algorithms ignore it.
	SearchDFCutoff float64
}

type IvfIncludeResult struct {
	ColNames []string
	Data     map[string][]any
	Nulls    map[string][]bool
}

// SearchOutput is the box-free result container shared by BOTH fulltext2 result paths:
// the pull path (LIMIT) fills a caller-owned one via VectorIndexSearchIf.SearchInto, and
// the push path (no-LIMIT streaming) hands one per batch through RuntimeConfig.Emit. One
// shape, one consumer. Fields (len(Dists) == Keys.N on both paths):
//   - Keys: the pk column, box-free for EVERY pk type (unlike SearchFloat32's []int64).
//   - Dists: scores aligned to Keys (float32 matches the T_float32 score column).
//   - Include: one nullable ColumnBuffer per FULL index INCLUDE column (segment order), or
//     empty when rt.RequestedIncludeColumns is empty; the TVF maps its projected columns to
//     segment positions the same way on both paths.
//
// Two ownership modes:
//   - SearchInto (pull): the caller pools the SearchOutput and its buffers and Resets them
//     per query, so a warm LIMIT query allocates nothing for its results. SearchInto Resets
//     before filling.
//   - Emit (push): each batch's SearchOutput is producer-owned; its Keys is a pooled
//     ColumnBuffer the consumer must recycle after copying, and Dists/Include are per-batch.
type SearchOutput struct {
	Keys    *ColumnBuffer
	Dists   []float32
	Include []*ColumnBuffer
}

type IvfSearchCursor struct {
	RankedCentroidIDs  []int64
	NextBucketOffset   uint
	CurrentBucketCount uint
	Round              uint
	Exhausted          bool
}

// ColumnBuffer (the typed, box-free streaming key batch used by Emit) lives in
// columnbuffer.go.

type VectorIndexCdc[T types.ArrayElement] struct {
	Data []VectorIndexCdcEntry[T] `json:"cdc"`
}

func NewVectorIndexCdc[T types.ArrayElement](capacity int) *VectorIndexCdc[T] {
	return &VectorIndexCdc[T]{
		Data: make([]VectorIndexCdcEntry[T], 0, capacity),
	}
}

func (h *VectorIndexCdc[T]) Reset() {
	h.Data = h.Data[:0]
}

func (h *VectorIndexCdc[T]) Empty() bool {
	return len(h.Data) == 0
}

func (h *VectorIndexCdc[T]) Full() bool {
	return len(h.Data) >= cap(h.Data)
}

// Insert appends a CDC INSERT event. includeBytes carries the row's INCLUDE
// column values for cuvs CAGRA / IVF-PQ in row-major + trailing null-mask
// layout (see EncodeEventRecord in cuvs_cdc.go for the format). Pass nil for
// HNSW or for indexes without INCLUDE columns.
func (h *VectorIndexCdc[T]) Insert(key int64, v []T, includeBytes []byte) {
	e := VectorIndexCdcEntry[T]{
		Type:         CDC_INSERT,
		PKey:         key,
		Vec:          v,
		IncludeBytes: includeBytes,
	}

	h.Data = append(h.Data, e)
}

// Upsert appends a CDC UPSERT event. See Insert for includeBytes semantics.
func (h *VectorIndexCdc[T]) Upsert(key int64, v []T, includeBytes []byte) {
	e := VectorIndexCdcEntry[T]{
		Type:         CDC_UPSERT,
		PKey:         key,
		Vec:          v,
		IncludeBytes: includeBytes,
	}

	h.Data = append(h.Data, e)
}

func (h *VectorIndexCdc[T]) Delete(key int64) {
	e := VectorIndexCdcEntry[T]{
		Type: CDC_DELETE,
		PKey: key,
	}

	h.Data = append(h.Data, e)
}

// vectorIndexCdcFields is VectorIndexCdc without its methods, decoded by UnmarshalJSON.
type vectorIndexCdcFields[T types.ArrayElement] VectorIndexCdc[T]

// UnmarshalJSON decodes a batch from ToJson. A float32 element must be rounded once from
// its text (7.038531e-26 must not read as the next float32), and -0 must stay -0, so a
// synced vector equals the stored one.
func (h *VectorIndexCdc[T]) UnmarshalJSON(data []byte) error {
	return json.Unmarshal(data, (*vectorIndexCdcFields[T])(h))
}

// ToJson encodes the batch.
func (h *VectorIndexCdc[T]) ToJson() (string, error) {
	b, err := json.Marshal((*vectorIndexCdcFields[T])(h))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

type VectorIndexCdcEntry[T types.ArrayElement] struct {
	Type string `json:"t"` // I - INSERT, D - DELETE, U - UPSERT
	PKey int64  `json:"pk"`
	Vec  []T    `json:"v,omitempty"`
	// IncludeBytes carries this row's INCLUDE column values (row-major
	// in column-meta order + trailing null mask). Empty/omitted for HNSW
	// and for cuvs indexes with no INCLUDE columns.
	IncludeBytes []byte `json:"i,omitempty"`
}

type HnswCdcParam struct {
	DbName    string    `json:"db"`
	Table     string    `json:"table"`
	MetaTbl   string    `json:"meta"`
	IndexTbl  string    `json:"index"`
	Params    HnswParam `json:"params"`
	Dimension int32     `json:"dimension"`
	VecType   int32     `json:"type"`
}

// nthread == 0 uses the effective Go scheduler parallelism. runtime.NumCPU
// reports the host CPU count in quota-limited containers and can therefore
// oversubscribe every concurrent vector query by a large factor.
func GetConcurrency(nthread int64) int64 {
	return resolveConcurrency(nthread, system.GoMaxProcs())
}

// nthread == 0 uses the effective Go scheduler parallelism.
func GetConcurrencyForBuild(nthread int64) int64 {
	return resolveConcurrency(nthread, system.GoMaxProcs())
}

func resolveConcurrency(nthread int64, maxProcs int) int64 {
	if nthread > 0 {
		return nthread
	}
	if maxProcs < 1 {
		return 1
	}
	return int64(maxProcs)
}

// SimulateDevices is a test-only seam for exercising SHARDED / REPLICATED
// distribution modes on a single-GPU host. When n >= 2 it returns a device list
// of physical device 0 repeated n times ([0,0,...]), so the cuVS worker pool
// spins up n logical ranks (each with its own stream/handle) all on device 0.
// When n < 2 the real device list is returned unchanged.
func SimulateDevices(devices []int, n int64) []int {
	if n < 2 {
		return devices
	}
	sim := make([]int, n)
	// all zeros -> every logical rank maps to physical device 0
	return sim
}

// CdcChunkSetChecksum renders the checksum recorded on a CDC tail frame's metadata row.
//
// A flush spans as many chunks as its records need and the row describes all of them, so:
//
//	one chunk  -- that chunk's own CRC32, the value in its footer
//	several    -- the CRC32 over their CRC32s in chunk order, which changes if any chunk's
//	              content changes, if one goes missing, or if they come back reordered
//	none       -- empty
//
// Plain hex, no algorithm tag. A reader reaches this column through the row's index_id -- the
// tail rows are keyed cdc_tail:<n> and readMetadata selects by exact id -- so it already knows
// which kind of row it holds, and how many chunks the frame has, which is what selects between
// the two rules above. (The base sub-index rows carry an MD5 here; at 32 hex against 8 there is
// nothing to confuse even by eye.)
func CdcChunkSetChecksum(sums []uint32) string {
	switch len(sums) {
	case 0:
		return ""
	case 1:
		return fmt.Sprintf("%08x", sums[0])
	}
	buf := make([]byte, 4*len(sums))
	for i, s := range sums {
		binary.LittleEndian.PutUint32(buf[i*4:], s)
	}
	return fmt.Sprintf("%08x", crc32.ChecksumIEEE(buf))
}
