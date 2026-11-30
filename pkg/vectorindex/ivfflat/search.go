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

package ivfflat

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/brute_force"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// exactPkFilterThreshold controls when WaitUniqueJoinKeys converts the received
// unique join keys into an exact "pk IN (...)" filter instead of building a
// membership filter. For very small PK sets, approximate membership false
// positives interact poorly with centroid pruning in IVF pre mode. Keeping
// this threshold small avoids overly large IN lists for optional filters while
// preserving the membership-filter performance path for larger sets.
const exactPkFilterThreshold = 100

// maxExactPkFilterBytes bounds the SQL predicate used when an IVF membership
// filter is required for correctness. A required non-integer-PK membership
// filter cannot use the approximate Bloom fallback: a false positive can occupy
// the pre-filter Top-K and be removed only after the limit. The bound prevents
// any one statement from growing without bound. The exact path merges Top-K
// across disjoint batches instead of treating a statement budget as a query limit.
const maxExactPkFilterBytes = 8 << 20

var runSql = sqlexec.RunSql

// Ivf search index struct to hold the usearch index
type IvfflatSearchIndex[T types.RealNumbers] struct {
	Version   int64
	Centroids cache.VectorIndexSearchIf
	// QuantMul/QuantAdd are the int8 scalar-quantizer params (q(x)=round(x*mul+add))
	// derived from the trained [min,max] in metadata; the query uses the same
	// transform as the entries. Defaults (1,0) = identity when not int8-quantized.
	QuantMul float64
	QuantAdd float64
}

// This is the Ivf search implementation that implement VectorIndexSearchIf interface
type IvfflatSearch[T types.RealNumbers] struct {
	Idxcfg        vectorindex.IndexConfig
	Tblcfg        vectorindex.IndexTableConfig
	Index         *IvfflatSearchIndex[T]
	ThreadsSearch int64
}

type centroidIndexFactory[T types.RealNumbers] func([][]T, uint, metric.MetricType, uint, uint, bool) (cache.VectorIndexSearchIf, error)

func (idx *IvfflatSearchIndex[T]) LoadCentroids(proc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig, nthread int64) error {
	return idx.loadCentroids(proc, idxcfg, tblcfg, nthread, brute_force.NewBruteForceIndex[T])
}

func (idx *IvfflatSearchIndex[T]) loadCentroids(proc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig, nthread int64, newIndex centroidIndexFactory[T]) error {

	logutil.Infof("IVFFLAT START: Load Centroids")
	defer logutil.Infof("IVFFLAT END: Load Centroids")
	// load centroids
	sql := fmt.Sprintf(
		"SELECT %s, %s FROM %s WHERE %s = %d",
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_id),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_centroid),
		sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.IndexTable),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Centroids_version),
		idxcfg.Ivfflat.Version,
	)

	//os.Stderr.WriteString(fmt.Sprintf("Load Index SQL = %s\n", sql))
	res, err := runSql(proc, sql)
	if err != nil {
		return err
	}
	defer res.Close()

	if len(res.Batches) == 0 {
		return nil
	}

	ncenters := 0
	centroids := make([][]T, idxcfg.Ivfflat.Lists)
	elemsz := res.Batches[0].Vecs[1].GetType().GetArrayElementSize()
	for _, bat := range res.Batches {
		faVec := bat.Vecs[1]
		idVec := bat.Vecs[0]
		ids := vector.MustFixedColNoTypeCheck[int64](idVec)
		hasNull := faVec.HasNull()
		for i, id := range ids {
			if hasNull && faVec.IsNull(uint64(i)) {
				continue
			}
			val := faVec.GetStringAt(i)
			vec := types.BytesToArray[T](util.UnsafeStringToBytes(val))
			centroids[id] = vec
			ncenters += 1
		}
	}

	if ncenters == 0 {
		return nil
	}

	if uint(ncenters) != idxcfg.Ivfflat.Lists {
		return moerr.NewInternalErrorNoCtx("number of centroids in db != Nlist")
	}

	gpuMode := gpumode.EffectiveGpuMode(proc.GetResolveVariableFunc())
	bfidx, err := newIndex(centroids, idxcfg.Ivfflat.Dimensions, metric.MetricType(idxcfg.Ivfflat.Metric), uint(elemsz), uint(nthread), gpuMode)
	if err != nil {
		return err
	}
	owned := true
	defer func() {
		if owned {
			vectorindex.CleanupFailedLoad("IVF centroid", bfidx.Destroy)
		}
	}()
	err = bfidx.Load(proc)
	if err != nil {
		return err
	}

	idx.Centroids = bfidx
	owned = false

	return nil
}

func (idx *IvfflatSearchIndex[T]) LoadIndex(proc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig, nthread int64) (err error) {
	return idx.loadIndex(proc, idxcfg, tblcfg, nthread, brute_force.NewBruteForceIndex[T])
}

func (idx *IvfflatSearchIndex[T]) loadIndex(proc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig, nthread int64, newIndex centroidIndexFactory[T]) (err error) {

	idx.Version = idxcfg.Ivfflat.Version
	idx.QuantMul = 1.0
	idx.QuantAdd = 0.0

	err = idx.loadCentroids(proc, idxcfg, tblcfg, nthread, newIndex)
	if err != nil {
		return err
	}

	// int8/uint8 QUANTIZATION: load the trained [min,max] and derive the same
	// transform the entries were quantized with, so the query maps identically.
	if vt := types.T(idxcfg.Ivfflat.VectorType); vt == types.T_array_int8 || vt == types.T_array_uint8 {
		if err = idx.loadQuantizeBounds(proc, tblcfg, vt); err != nil {
			return err
		}
	}

	return nil
}

func (idx *IvfflatSearchIndex[T]) loadQuantizeBounds(proc *sqlexec.SqlProcess, tblcfg vectorindex.IndexTableConfig, vt types.T) error {
	// Fetch both trained bounds in one round-trip; the metadata table is
	// small and this runs once per index load.
	sql := fmt.Sprintf("SELECT `%s`, CAST(`%s` AS DOUBLE) FROM `%s`.`%s` WHERE `%s` IN ('%s', '%s')",
		catalog.SystemSI_IVFFLAT_TblCol_Metadata_key, catalog.SystemSI_IVFFLAT_TblCol_Metadata_val,
		tblcfg.DbName, tblcfg.MetadataTable, catalog.SystemSI_IVFFLAT_TblCol_Metadata_key,
		catalog.SystemSI_IVFFLAT_Metadata_QuantizeMin, catalog.SystemSI_IVFFLAT_Metadata_QuantizeMax)
	res, err := runSql(proc, sql)
	if err != nil {
		return err
	}
	defer res.Close()

	var qmin, qmax float64
	var ok1, ok2 bool
	for _, bat := range res.Batches {
		keyVec, valVec := bat.Vecs[0], bat.Vecs[1]
		for i := 0; i < bat.RowCount(); i++ {
			val := vector.GetFixedAtNoTypeCheck[float64](valVec, i)
			switch keyVec.GetStringAt(i) {
			case catalog.SystemSI_IVFFLAT_Metadata_QuantizeMin:
				qmin, ok1 = val, true
			case catalog.SystemSI_IVFFLAT_Metadata_QuantizeMax:
				qmax, ok2 = val, true
			}
		}
	}
	if ok1 && ok2 {
		if vt == types.T_array_uint8 {
			idx.QuantMul, idx.QuantAdd = quantizer.Uint8Params(qmin, qmax)
		} else {
			idx.QuantMul, idx.QuantAdd = quantizer.Int8Params(qmin, qmax)
		}
	}
	return nil
}

func (idx *IvfflatSearchIndex[T]) rankCentroids(sqlproc *sqlexec.SqlProcess, query []T, idxcfg vectorindex.IndexConfig) ([]int64, error) {
	if idx.Centroids == nil {
		// empty index has id = 1
		return []int64{1}, nil
	}

	limit := idxcfg.Ivfflat.Lists
	if limit == 0 {
		limit = 1
	}
	queries := [][]T{query}
	rt := vectorindex.RuntimeConfig{Limit: limit, NThreads: 1}
	keys, _, err := idx.Centroids.Search(sqlproc, queries, rt)
	if err != nil {
		return nil, err
	}

	ranked, ok := keys.([]int64)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("ivfflat: ranked centroid ids are not []int64")
	}
	return ranked, nil
}

func (idx *IvfflatSearchIndex[T]) findCentroids(sqlproc *sqlexec.SqlProcess, query []T, idxcfg vectorindex.IndexConfig, probe uint, _ int64) ([]int64, error) {

	if idx.Centroids == nil {
		// empty index has id = 1
		return []int64{1}, nil
	}

	if probe > idxcfg.Ivfflat.Lists {
		probe = idxcfg.Ivfflat.Lists
	}

	rtprobe := probe
	queries := [][]T{query}
	rt := vectorindex.RuntimeConfig{Limit: rtprobe, NThreads: 1}
	keys, _, err := idx.Centroids.Search(sqlproc, queries, rt)
	if err != nil {
		return nil, err
	}
	return keys.([]int64), nil
}

/*
prepare the runtime doc_id pushdown filter for pre-filtering.

1. get the unique join keys from hashbuild
2. for a very small key set, emit an exact "pk IN (...)" SQL filter and return
3. otherwise build a doc_id membership filter directly from the keys

There is no need to first intersect the keys with the selected centroids'
entries. The reader only scans entries within the selected centroids, and an
entry passes iff its PK is in the key set — so an exact filter built over the
full key set yields the identical result as the (former) centroid-narrowed set.
The old centroid-bloom narrowing only mattered to keep an approximate bloom
filter small; with docfilter's exact integer set (cbitmap / Sorted64) it is a no-op,
so the per-centroid bloom build/merge (and its preload path) has been removed.
Required non-integer keys use the bounded exact predicate below so that
approximation cannot alter pre-filter Top-K semantics.
*/
func (idx *IvfflatSearchIndex[T]) getBloomFilter(sqlproc *sqlexec.SqlProcess, visitExact func(string) error) (err error) {

	if sqlproc == nil || sqlproc.Proc == nil {
		return
	}

	if sqlproc.IvfRuntimeFilterData == nil {
		if len(sqlproc.RuntimeFilterSpecs) == 0 {
			return
		}
		spec := sqlproc.RuntimeFilterSpecs[0]
		if !spec.UseMembershipFilter {
			return
		}
	}

	sqlproc.ExactPkFilter = ""
	sqlproc.IvfMembershipFilter = nil

	keys := sqlproc.IvfRuntimeFilterData
	if keys == nil {
		keys, err = sqlexec.WaitUniqueJoinKeys(sqlproc)
		if err != nil || keys == nil {
			return err
		}
		defer keys.Release()
	}

	membershipMustApply := false
	if len(sqlproc.RuntimeFilterSpecs) > 0 && sqlproc.RuntimeFilterSpecs[0] != nil {
		membershipMustApply = sqlproc.RuntimeFilterSpecs[0].MustApply
	}

	// Small PK set: build an exact "pk IN (...)" SQL filter instead of a
	// pushdown doc_id filter. For very small sets the IN-list is cheaper and
	// more selective at the scan than a runtime membership filter. A required
	// membership filter also takes this exact path for every non-integer PK
	// cardinality: docfilter's non-integer representation is an approximate
	// Bloom filter, whose false positives can change IVF pre-filter Top-K
	// results. The bounded builder makes this correctness requirement explicit
	// instead of allowing an unbounded SQL statement.
	requiresExactNonInteger := membershipMustApply && !docfilter.SupportsBitset(keys.Type())
	if requiresExactNonInteger {
		return sqlexec.VisitExactPkFilters(sqlproc.GetContext(), keys, maxExactPkFilterBytes, visitExact)
	}
	if exactPkFilterThreshold > 0 && keys.Rows() <= uint64(exactPkFilterThreshold) {
		exactPk, buildErr := sqlexec.BuildExactPkFilterKeys(sqlproc.GetContext(), keys, 0)
		if buildErr != nil {
			err = buildErr
			return
		}
		if exactPk != "" {
			sqlproc.ExactPkFilter = exactPk
		}
		return
	}

	// Build the doc_id pushdown filter directly from the unique join keys.
	// docfilter picks the structure: an exact set (cbitmap / Sorted64) for
	// integer PKs — no false positives — or a CBloomFilter otherwise. The
	// reader's docfilter.New reconstructs it from the tag.
	payload, err := docfilter.BuildKeysWithMemoryAdmission(
		sqlproc.GetContext(), keys,
		docfilter.AdmissionForService(sqlproc.Proc.GetService()),
	)
	if err != nil {
		return err
	}
	sqlproc.IvfMembershipFilter = payload
	return nil
}

func filterRequestedIncludeColumns(requested []string, configured []string) []string {
	if len(requested) == 0 || len(configured) == 0 {
		return nil
	}

	allowed := make(map[string]struct{}, len(configured))
	for _, col := range configured {
		allowed[col] = struct{}{}
	}

	filtered := make([]string, 0, len(requested))
	for _, col := range requested {
		if _, ok := allowed[col]; ok {
			filtered = append(filtered, col)
		}
	}
	return filtered
}

func buildActiveCentroidIDs(cursor *vectorindex.IvfSearchCursor, probe uint) []int64 {
	if cursor == nil {
		return nil
	}

	total := uint(len(cursor.RankedCentroidIDs))
	if total == 0 {
		cursor.Exhausted = true
		return nil
	}

	if cursor.Round == 0 && cursor.CurrentBucketCount == 0 {
		cursor.NextBucketOffset = 0
		cursor.CurrentBucketCount = probe
		if cursor.CurrentBucketCount == 0 {
			cursor.CurrentBucketCount = 1
		}
	}

	start := cursor.NextBucketOffset
	if start >= total || cursor.CurrentBucketCount == 0 {
		cursor.Exhausted = true
		return nil
	}

	end := start + cursor.CurrentBucketCount
	if end > total {
		end = total
	}
	cursor.CurrentBucketCount = end - start
	cursor.Exhausted = end >= total

	return cursor.RankedCentroidIDs[start:end]
}

// entryQueryExpression encodes the centroid-search query as a constant vector
// with the exact type stored in the entries table. Narrow and quantized indexes
// search f32 centroids, but their SQL re-rank must still use the narrow entry
// type. int8/uint8 entries also require the trained affine transform.
func (idx *IvfflatSearchIndex[T]) entryQueryExpression(
	idxcfg vectorindex.IndexConfig,
	query []T,
) (string, error) {
	vectorType := types.T(idxcfg.Ivfflat.VectorType)
	if vectorType == 0 {
		switch any(query).(type) {
		case []float32:
			vectorType = types.T_array_float32
		case []float64:
			vectorType = types.T_array_float64
		}
	}

	switch vectorType {
	case types.T_array_float32:
		q, ok := any(query).([]float32)
		if !ok {
			break
		}
		return fmt.Sprintf("vecf32_from_base64('%s')", types.ArrayToBase64(q)), nil
	case types.T_array_float64:
		q, ok := any(query).([]float64)
		if !ok {
			break
		}
		return fmt.Sprintf("vecf64_from_base64('%s')", types.ArrayToBase64(q)), nil
	case types.T_array_bf16:
		q, ok := any(query).([]float32)
		if !ok {
			break
		}
		return fmt.Sprintf("vecbf16_from_base64('%s')", types.ArrayToBase64(types.Float32ToBF16Slice(q))), nil
	case types.T_array_float16:
		q, ok := any(query).([]float32)
		if !ok {
			break
		}
		return fmt.Sprintf("vecf16_from_base64('%s')", types.ArrayToBase64(types.Float32ToFloat16Slice(q))), nil
	case types.T_array_int8:
		q, ok := any(query).([]float32)
		if !ok {
			break
		}
		encoded := quantizer.ApplyInt8(q, idx.QuantMul, idx.QuantAdd)
		return fmt.Sprintf("vecint8_from_base64('%s')", types.ArrayToBase64(encoded)), nil
	case types.T_array_uint8:
		q, ok := any(query).([]float32)
		if !ok {
			break
		}
		encoded := quantizer.ApplyUint8(q, idx.QuantMul, idx.QuantAdd)
		return fmt.Sprintf("vecuint8_from_base64('%s')", types.ArrayToBase64(encoded)), nil
	}

	return "", moerr.NewInternalErrorNoCtx(fmt.Sprintf(
		"ivfflat: cannot encode %T query for entries vector type %s", query, vectorType.String()))
}

func (idx *IvfflatSearchIndex[T]) buildSearchRoundSQL(
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	query []T,
	activeCentroidIDs []int64,
	version int64,
	includeCols []string,
	pushdownFilterSQL string,
	roundLimit uint,
) (string, error) {
	inValues := make([]string, 0, len(activeCentroidIDs))
	for _, c := range activeCentroidIDs {
		inValues = append(inValues, strconv.FormatInt(c, 10))
	}

	queryExpr, err := idx.entryQueryExpression(idxcfg, query)
	if err != nil {
		return "", err
	}
	distExpr := fmt.Sprintf("%s(%s, %s) as vec_dist",
		metric.MetricTypeToDistFuncName[metric.MetricType(idxcfg.Ivfflat.Metric)],
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_entry),
		queryExpr,
	)

	selectCols := []string{
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_pk),
		distExpr,
	}
	for _, col := range includeCols {
		selectCols = append(selectCols, sqlquote.Ident(catalog.SystemSI_IVFFLAT_IncludeColPrefix+col))
	}

	sql := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s = %d AND %s IN (%s)",
		strings.Join(selectCols, ", "),
		sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.EntriesTable),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_version),
		version,
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_id),
		strings.Join(inValues, ","),
	)
	if pushdownFilterSQL != "" {
		// pushdownFilterSQL is produced by the optimizer's AST deparse path after
		// column remap and validation, so this concatenation only stitches in
		// controlled SQL emitted from bound plan expressions.
		sql += " AND " + pushdownFilterSQL
	}
	sql += fmt.Sprintf(" ORDER BY vec_dist LIMIT %d", roundLimit)

	return sql, nil
}

func (idx *IvfflatSearchIndex[T]) buildExactSearchSQL(
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	query []T,
	version int64,
	exactPkFilter string,
	includeCols []string,
	pushdownFilterSQL string,
) (string, error) {
	queryExpr, err := idx.entryQueryExpression(idxcfg, query)
	if err != nil {
		return "", err
	}
	distExpr := fmt.Sprintf("%s(%s, %s) as vec_dist",
		metric.MetricTypeToDistFuncName[metric.MetricType(idxcfg.Ivfflat.Metric)],
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_entry),
		queryExpr,
	)

	selectCols := []string{
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_pk),
		distExpr,
	}
	for _, col := range includeCols {
		selectCols = append(selectCols, sqlquote.Ident(catalog.SystemSI_IVFFLAT_IncludeColPrefix+col))
	}

	sql := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s = %d AND %s IN (%s)",
		strings.Join(selectCols, ", "),
		sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.EntriesTable),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_version),
		version,
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_pk),
		exactPkFilter,
	)
	if pushdownFilterSQL != "" {
		sql += " AND " + pushdownFilterSQL
	}
	return sql, nil
}

func sortAndLimitExactResults(
	keys []any,
	distances []float64,
	includeCols []string,
	includeData map[string][]any,
	includeNulls map[string][]bool,
	limit uint,
) ([]any, []float64, map[string][]any, map[string][]bool) {
	if len(keys) <= 1 {
		if limit > 0 && len(keys) > int(limit) {
			keys = keys[:limit]
			distances = distances[:limit]
			if includeData != nil {
				for _, col := range includeCols {
					includeData[col] = includeData[col][:limit]
				}
			}
			if includeNulls != nil {
				for _, col := range includeCols {
					includeNulls[col] = includeNulls[col][:limit]
				}
			}
		}
		return keys, distances, includeData, includeNulls
	}

	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		return distances[order[i]] < distances[order[j]]
	})

	if limit == 0 || int(limit) > len(order) {
		limit = uint(len(order))
	}

	sortedKeys := make([]any, 0, limit)
	sortedDistances := make([]float64, 0, limit)
	var sortedInclude map[string][]any
	if includeData != nil {
		sortedInclude = make(map[string][]any, len(includeCols))
		for _, col := range includeCols {
			sortedInclude[col] = make([]any, 0, limit)
		}
	}
	var sortedNulls map[string][]bool
	if includeNulls != nil {
		sortedNulls = make(map[string][]bool, len(includeCols))
		for _, col := range includeCols {
			sortedNulls[col] = make([]bool, 0, limit)
		}
	}

	for _, idx := range order[:limit] {
		sortedKeys = append(sortedKeys, keys[idx])
		sortedDistances = append(sortedDistances, distances[idx])
		if sortedInclude != nil {
			for _, col := range includeCols {
				sortedInclude[col] = append(sortedInclude[col], includeData[col][idx])
			}
		}
		if sortedNulls != nil {
			for _, col := range includeCols {
				sortedNulls[col] = append(sortedNulls[col], includeNulls[col][idx])
			}
		}
	}

	return sortedKeys, sortedDistances, sortedInclude, sortedNulls
}

func exactResultLimit(sqlproc *sqlexec.SqlProcess, fallback uint) uint {
	limit := fallback
	if sqlproc == nil || sqlproc.IndexReaderParam == nil || sqlproc.IndexReaderParam.GetLimit() == nil {
		return limit
	}
	lit := sqlproc.IndexReaderParam.GetLimit().GetLit()
	if lit == nil {
		return limit
	}
	readerLimit := uint(lit.GetU64Val())
	if readerLimit > limit {
		limit = readerLimit
	}
	return limit
}

// Call usearch.Search
func (idx *IvfflatSearchIndex[T]) Search(
	sqlproc *sqlexec.SqlProcess,
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	query []T,
	rt vectorindex.RuntimeConfig,
	_ int64,
) (keys any, distances []float64, err error) {

	if sqlproc != nil {
		prevRuntimeFilterData := sqlproc.IvfRuntimeFilterData
		prevMembershipFilter := sqlproc.IvfMembershipFilter
		prevExactPkFilter := sqlproc.ExactPkFilter
		sqlproc.IvfRuntimeFilterData = rt.RuntimeFilterData
		defer func() {
			sqlproc.IvfRuntimeFilterData = prevRuntimeFilterData
			sqlproc.IvfMembershipFilter = prevMembershipFilter
			sqlproc.ExactPkFilter = prevExactPkFilter
		}()
	}

	includeMode := rt.SearchCursor != nil || rt.IncludeResult != nil || len(rt.RequestedIncludeColumns) > 0 ||
		rt.PushdownFilterSQL != "" || rt.SearchRoundLimit > 0
	var includeCols []string
	var centroidIDs []int64
	cursor := rt.SearchCursor
	limit := rt.Limit
	if includeMode {
		if cursor == nil {
			cursor = &vectorindex.IvfSearchCursor{}
		}
		if len(cursor.RankedCentroidIDs) == 0 {
			cursor.RankedCentroidIDs, err = idx.rankCentroids(sqlproc, query, idxcfg)
			if err != nil {
				return nil, nil, err
			}
		}
		centroidIDs = buildActiveCentroidIDs(cursor, rt.Probe)
		if len(centroidIDs) == 0 {
			return []any{}, []float64{}, nil
		}
		cursor.Round++
		if rt.SearchRoundLimit > 0 {
			limit = rt.SearchRoundLimit
		}
		limit = max(1, limit)
		includeCols = filterRequestedIncludeColumns(rt.RequestedIncludeColumns, tblcfg.IncludeColumns)
		if r := rt.IncludeResult; r != nil {
			r.ColNames = append(r.ColNames[:0], includeCols...)
			r.Data = make(map[string][]any, len(includeCols))
			r.Nulls = make(map[string][]bool, len(includeCols))
		}
	} else {
		centroidIDs, err = idx.findCentroids(sqlproc, query, idxcfg, rt.Probe, 0)
		if err != nil {
			return nil, nil, err
		}
	}

	var ids []any
	exact := false
	visit := func(predicate string) error {
		exact = true
		if predicate == "" {
			return nil
		}
		// No inner ORDER BY/LIMIT: the scan's distance Top-K could otherwise
		// displace eligible rows before IN has been applied.
		sql, err := idx.buildExactSearchSQL(idxcfg, tblcfg, query, idx.Version, predicate, includeCols, rt.PushdownFilterSQL)
		if err != nil {
			return err
		}
		ids, distances, err = idx.readSearchRows(sqlproc, sql, idxcfg, rt, includeCols, ids, distances)
		if err != nil {
			return err
		}
		// TopK(A ∪ B) = TopK(TopK(A) ∪ B) for disjoint unique-key batches.
		// Limit includes OFFSET. Keep INCLUDE values and NULLs in the same permutation.
		var data map[string][]any
		var nulls map[string][]bool
		if r := rt.IncludeResult; r != nil {
			data, nulls = r.Data, r.Nulls
		}
		ids, distances, data, nulls = sortAndLimitExactResults(ids, distances, includeCols, data, nulls, exactResultLimit(sqlproc, limit))
		if r := rt.IncludeResult; r != nil {
			r.Data, r.Nulls = data, nulls
		}
		return nil
	}
	if err = idx.getBloomFilter(sqlproc, visit); err != nil {
		return nil, nil, err
	}
	if !exact && sqlproc != nil && sqlproc.ExactPkFilter != "" {
		if err = visit(sqlproc.ExactPkFilter); err != nil {
			return nil, nil, err
		}
	}
	if exact {
		if cursor != nil {
			cursor.Exhausted = true
		}
		return ids, distances, nil
	}

	sql, err := idx.buildSearchRoundSQL(idxcfg, tblcfg, query, centroidIDs, idx.Version, includeCols, rt.PushdownFilterSQL, limit)
	if err != nil {
		return nil, nil, err
	}
	return idx.readSearchRows(sqlproc, sql, idxcfg, rt, includeCols, nil, nil)
}

// readSearchRows releases each SQL result before starting the next key batch.
func (idx *IvfflatSearchIndex[T]) readSearchRows(sqlproc *sqlexec.SqlProcess, sql string, idxcfg vectorindex.IndexConfig,
	rt vectorindex.RuntimeConfig, includeCols []string, ids []any, distances []float64) ([]any, []float64, error) {
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return nil, nil, err
	}
	defer res.Close()
	if len(rt.BackgroundQueries) > 0 && res.LogicalPlan != nil {
		if steps := res.LogicalPlan.Steps; len(steps) > 0 && steps[0] >= 0 && int(steps[0]) < len(res.LogicalPlan.Nodes) {
			if root := res.LogicalPlan.Nodes[steps[0]]; root != nil {
				if root.Stats == nil {
					root.Stats = &plan.Stats{}
				}
				root.Stats.Sql = sql
			}
		}
		rt.BackgroundQueries[0] = res.LogicalPlan
	}
	for _, bat := range res.Batches {
		ids = slices.Grow(ids, bat.RowCount())
		distances = slices.Grow(distances, bat.RowCount())
		for i := 0; i < bat.RowCount(); i++ {
			if bat.Vecs[1].IsNull(uint64(i)) {
				continue
			}
			ids = append(ids, vector.GetAny(bat.Vecs[0], i, true))
			dist := vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[1], i)
			distances = append(distances, idx.scoreFromQuantized(dist, rt.OrigFuncName, metric.MetricType(idxcfg.Ivfflat.Metric)))
			if r := rt.IncludeResult; r != nil {
				for j, col := range includeCols {
					v := bat.Vecs[2+j]
					isNull := v.IsNull(uint64(i))
					r.Nulls[col] = append(r.Nulls[col], isNull)
					var val any
					if !isNull {
						val = vector.GetAny(v, i, true)
					}
					r.Data[col] = append(r.Data[col], val)
				}
			}
		}
	}
	return ids, distances, nil
}

// scoreFromQuantized converts a raw distance the SQL entries query measured in
// the QUANTIZED domain back to the source scale, then applies the index's
// squared-L2 -> L2 conversion (DistanceTransformIvfflat).
//
// For int8/uint8 QUANTIZATION the entries and query are both mapped by the same
// affine transform q(x)=mul*x+add, so the squared L2 in the quantized domain is
// mul^2 times the source squared L2 (||q(a)-q(b)||^2 = mul^2*||a-b||^2 — the add
// offset cancels). We divide it out here, in the index's squared-L2 metric space
// and BEFORE the squared->L2 conversion, so returned distances (and range
// predicates expressed in source units) read on the source scale. QuantMul==1
// for f32/f64/bf16/f16 (identity quantizer), so this is a no-op there.
func (idx *IvfflatSearchIndex[T]) scoreFromQuantized(raw float64, origFuncName string, metricType metric.MetricType) float64 {
	if idx.QuantMul != 0 && idx.QuantMul != 1 {
		raw /= idx.QuantMul * idx.QuantMul
	}
	return metric.DistanceTransformIvfflat(raw, metric.DistFuncNameToMetricType[origFuncName], metricType)
}

func (idx *IvfflatSearchIndex[T]) Destroy() {
	if idx.Centroids != nil {
		idx.Centroids.Destroy()
		idx.Centroids = nil
	}
}

func NewIvfflatSearch[T types.RealNumbers](
	idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig,
) *IvfflatSearch[T] {
	nthread := vectorindex.GetConcurrency(tblcfg.ThreadsSearch)
	s := &IvfflatSearch[T]{Idxcfg: idxcfg, Tblcfg: tblcfg, ThreadsSearch: nthread}
	return s
}

// Search the hnsw index (implement VectorIndexSearch.Search)
func (s *IvfflatSearch[T]) Search(
	sqlproc *sqlexec.SqlProcess, anyquery any, rt vectorindex.RuntimeConfig,
) (keys any, distances []float64, err error) {
	query, ok := anyquery.([]T)
	if !ok {
		return nil, nil, moerr.NewInternalErrorNoCtx("IvfSearch: query not match with index type")
	}

	return s.Index.Search(sqlproc, s.Idxcfg, s.Tblcfg, query, rt, s.ThreadsSearch)
}

func (s *IvfflatSearch[T]) Contains(key int64) (bool, error) {
	return true, nil
}

// Destroy IvfflatSearch (implement VectorIndexSearch.Destroy)
func (s *IvfflatSearch[T]) Destroy() {
	// destroy index
	if s.Index != nil {
		s.Index.Destroy()
	}
	s.Index = nil
}

// load index from database (implement VectorIndexSearch.LoadFromDatabase)
func (s *IvfflatSearch[T]) Load(sqlproc *sqlexec.SqlProcess) error {
	return s.load(sqlproc, brute_force.NewBruteForceIndex[T])
}

func (s *IvfflatSearch[T]) load(sqlproc *sqlexec.SqlProcess, newIndex centroidIndexFactory[T]) error {

	idx := &IvfflatSearchIndex[T]{}
	owned := true
	defer func() {
		if owned {
			vectorindex.CleanupFailedLoad("IVF index", idx.Destroy)
		}
	}()
	// load index model
	err := idx.loadIndex(sqlproc, s.Idxcfg, s.Tblcfg, s.ThreadsSearch, newIndex)
	if err != nil {
		return err
	}
	s.Index = idx
	owned = false
	return nil
}

// check config and update some parameters such as ef_search
func (s *IvfflatSearch[T]) SearchFloat32(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error {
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
		return moerr.NewInternalErrorNoCtx("IvfSearch: unknown keys type")
	}
	for i, d := range dists {
		outDists[i] = float32(d)
	}
	return nil
}

// SearchInto is not yet implemented for this algo (box-free LIMIT path); it will migrate
// from the []any Search per the SearchOutput plan. Mirrors fulltext2's SearchFloat32 stub.
func (s *IvfflatSearch[T]) SearchInto(_ *sqlexec.SqlProcess, _ any, _ vectorindex.RuntimeConfig, _ *vectorindex.SearchOutput) error {
	return moerr.NewInternalErrorNoCtx("SearchInto not supported")
}
