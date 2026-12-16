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
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/brute_force"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/cache"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

var runSql = sqlexec.RunSql
var runIvfExactSearch = sqlexec.RunIvfExactSearch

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
	return idx.findCentroids(sqlproc, query, idxcfg, idxcfg.Ivfflat.Lists, 1)
}

func (idx *IvfflatSearchIndex[T]) findCentroids(sqlproc *sqlexec.SqlProcess, query []T, idxcfg vectorindex.IndexConfig, probe uint, _ int64) ([]int64, error) {
	if idx.Centroids == nil {
		// Empty index has id = 1.
		return []int64{1}, nil
	}
	rt := vectorindex.RuntimeConfig{Limit: min(probe, idxcfg.Ivfflat.Lists), NThreads: 1, CentroidOrder: true}
	keys, _, err := idx.Centroids.Search(sqlproc, [][]T{query}, rt)
	if err != nil {
		return nil, err
	}
	ranked, ok := keys.([]int64)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("ivfflat: ranked centroid ids are not []int64")
	}
	return slices.DeleteFunc(ranked, func(id int64) bool { return id < 0 }), nil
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

func centroidPredicate(ids []int64) string {
	inValues := make([]string, 0, len(ids))
	for _, c := range ids {
		inValues = append(inValues, strconv.FormatInt(c, 10))
	}
	return fmt.Sprintf("%s IN (%s)",
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_id), strings.Join(inValues, ","))
}

func (idx *IvfflatSearchIndex[T]) buildSearchRoundSQL(
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	query []T,
	activeCentroidIDs []int64,
	version int64,
	includeCols []string,
	pushdownFilterSQL string,
	readerParam *plan.IndexReaderParam,
	roundLimit uint,
) (string, error) {
	predicate := centroidPredicate(activeCentroidIDs)
	sql, err := idx.buildEntriesSearchSQL(idxcfg, tblcfg, query, version, includeCols, predicate, pushdownFilterSQL, readerParam, false)
	if err != nil {
		return "", err
	}
	if len(readerParam.GetOrderBy()) == 2 {
		// The private planner context supplies the physical comparison for
		// this bare column, including when reader pushdown is unavailable.
		sql += ", " + sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_pk)
	}
	return sql + fmt.Sprintf(" LIMIT %d", roundLimit), nil
}

func (idx *IvfflatSearchIndex[T]) buildEntriesSearchSQL(
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	query []T,
	version int64,
	includeCols []string,
	predicate string,
	pushdownFilterSQL string,
	readerParam *plan.IndexReaderParam,
	deferVectorFilter bool,
) (string, error) {
	queryExpr, err := idx.entryQueryExpression(idxcfg, query)
	if err != nil {
		return "", err
	}
	entry := sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_entry)
	score := fmt.Sprintf("%s(%s, %s)", metric.MetricTypeToDistFuncName[metric.MetricType(idxcfg.Ivfflat.Metric)], entry, queryExpr)
	if !deferVectorFilter {
		predicate += " AND " + entry + " IS NOT NULL"
	}
	if pushdownFilterSQL != "" {
		predicate += " AND " + pushdownFilterSQL
	}
	var rangeTerms []string
	if distRange := readerParam.GetDistRange(); distRange != nil {
		// Qualify in the original distance units and precision before each chunk LIMIT.
		metricType, ok := metric.DistFuncNameToMetricType[readerParam.OrigFuncName]
		if !ok {
			return "", moerr.NewInternalErrorNoCtx("ivfflat: unknown distance function for range predicate")
		}
		distance := fmt.Sprintf("%s(%s, %s)", metric.MetricTypeToDistFuncName[metricType],
			entry, queryExpr)
		for _, side := range []struct {
			kind  plan.BoundType
			value *plan.Expr
			op    string
		}{
			{distRange.LowerBoundType, distRange.LowerBound, ">"},
			{distRange.UpperBoundType, distRange.UpperBound, "<"},
		} {
			if side.kind == plan.BoundType_UNBOUNDED {
				continue
			}
			bound, ok := plan.GetLiteralFloat64(side.value)
			if !ok || (side.kind != plan.BoundType_EXCLUSIVE && side.kind != plan.BoundType_INCLUSIVE) {
				return "", moerr.NewInternalErrorNoCtx("ivfflat: invalid distance range")
			}
			if side.kind == plan.BoundType_INCLUSIVE {
				side.op += "="
			}
			rangeTerms = append(rangeTerms, distance+" "+side.op+" "+strconv.FormatFloat(bound, 'e', -1, 64))
		}
	}
	orderBy := "vec_dist"
	rangePredicate := strings.Join(rangeTerms, " AND ")
	if deferVectorFilter {
		// Reading a wide entry in WHERE materializes it for every scanned key.
		// Score only PK matches. NULL scores sort last and readSearchRows drops
		// them, including padding on a page with fewer than LIMIT valid rows.
		if rangePredicate == "" {
			orderBy = entry + " IS NULL, vec_dist"
		} else {
			score = "CASE WHEN " + rangePredicate + " THEN " + score + " END"
			orderBy = "vec_dist IS NULL, vec_dist"
		}
	} else if rangePredicate != "" {
		predicate += " AND " + rangePredicate
	}
	pk := sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_pk)
	selectCols := []string{pk, score + " as vec_dist"}
	for _, col := range includeCols {
		selectCols = append(selectCols, sqlquote.Ident(catalog.SystemSI_IVFFLAT_IncludeColPrefix+col))
	}
	return fmt.Sprintf("SELECT %s FROM %s WHERE %s = %d AND %s ORDER BY %s",
		strings.Join(selectCols, ", "), sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.EntriesTable),
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_version), version, predicate, orderBy), nil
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
		return keys, distances, includeData, includeNulls
	}

	order := make([]int, len(keys))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		return distances[order[i]] < distances[order[j]]
	})

	if limit == 0 || limit > uint(len(order)) {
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

	var required bool
	if sqlproc != nil && len(sqlproc.RuntimeFilterSpecs) > 0 {
		spec := sqlproc.RuntimeFilterSpecs[0]
		required = spec != nil && spec.UseMembershipFilter && spec.MustApply
	}

	var includeCols []string
	if rt.IncludeResult != nil || len(rt.RequestedIncludeColumns) > 0 {
		includeCols = filterRequestedIncludeColumns(rt.RequestedIncludeColumns, tblcfg.IncludeColumns)
	}
	cursor := rt.SearchCursor
	limit := rt.Limit
	if rt.SearchRoundLimit > 0 {
		limit = rt.SearchRoundLimit
	}

	// The table function has already received the complete domain. A required
	// DROP is an empty search; PASS and missing messages are errors at receipt.
	keyPayload := rt.RuntimeFilterData
	if required && keyPayload.Rows() == 0 {
		if cursor != nil {
			cursor.Exhausted = true
		}
		if r := rt.IncludeResult; r != nil {
			*r = newIncludeResult(includeCols)
		}
		return []any{}, nil, nil
	}
	if rt.CoveredL2Table != nil {
		return idx.searchCoveredL2(sqlproc, idxcfg, *rt.CoveredL2Table, query, rt, required)
	}
	if keyPayload.Rows() > 0 && (keyPayload.Rows() <= keycodec.SmallMembershipKeyRows ||
		(required && !docfilter.SupportsBitset(keyPayload.Type()))) {
		return idx.searchExact(sqlproc, idxcfg, tblcfg, query, rt, includeCols, exactResultLimit(sqlproc, limit))
	}

	if r := rt.IncludeResult; r != nil {
		*r = newIncludeResult(includeCols)
	}
	includeMode := cursor != nil || rt.IncludeResult != nil || len(rt.RequestedIncludeColumns) > 0 ||
		rt.PushdownFilterSQL != "" || rt.SearchRoundLimit > 0
	var centroidIDs []int64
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
		if len(centroidIDs) != 0 {
			cursor.Round++
		}
		limit = max(1, limit)
	} else {
		centroidIDs, err = idx.findCentroids(sqlproc, query, idxcfg, rt.Probe, 0)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(centroidIDs) == 0 {
		if cursor != nil {
			cursor.Exhausted = true
		}
		return []any{}, []float64{}, nil
	}
	if keyPayload.Rows() > 0 {
		payload, err := docfilter.BuildKeysWithMemoryAdmission(
			sqlproc.GetContext(), keyPayload,
			docfilter.AdmissionForService(sqlproc.GetService()),
		)
		if err != nil {
			return nil, nil, err
		}
		scoped := *sqlproc
		scoped.IvfMembershipFilter = payload
		sqlproc = &scoped
	}

	sql, err := idx.buildSearchRoundSQL(idxcfg, tblcfg, query, centroidIDs, idx.Version, includeCols, rt.PushdownFilterSQL, sqlproc.IndexReaderParam, limit)
	if err != nil {
		return nil, nil, err
	}
	res, err := runSql(sqlproc, sql)
	if err != nil {
		return nil, nil, err
	}
	ids, distances := idx.readSearchRows(res, sql, idxcfg, rt, includeCols, nil, nil)
	return ids, distances, nil
}

func newIncludeResult(cols []string) vectorindex.IvfIncludeResult {
	return vectorindex.IvfIncludeResult{
		ColNames: cols,
		Data:     make(map[string][]any, len(cols)),
		Nulls:    make(map[string][]bool, len(cols)),
	}
}

func (idx *IvfflatSearchIndex[T]) searchExact(
	sqlproc *sqlexec.SqlProcess,
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	query []T,
	rt vectorindex.RuntimeConfig,
	includeCols []string,
	limit uint,
) ([]any, []float64, error) {
	if rt.RawRankScores != nil {
		return nil, nil, moerr.NewInternalErrorNoCtx("ivfflat: exact search does not support raw rank scores")
	}
	predicate := fmt.Sprintf("%s(%s, ?)", defines.IvfExactPkInName,
		sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_pk))
	// For large non-bitset domains exact refers to PK qualification, not
	// exhaustive vector search. Apply the same probe set to every chunk
	// before ordering and limiting. Keep the small-domain fast path exact.
	if rt.FixedPreProbe && rt.RuntimeFilterData.Rows() > keycodec.SmallMembershipKeyRows && rt.Probe < idxcfg.Ivfflat.Lists {
		ids, err := idx.findCentroids(sqlproc, query, idxcfg, rt.Probe, 0)
		if err != nil {
			return nil, nil, err
		}
		if len(ids) == 0 {
			if rt.SearchCursor != nil {
				rt.SearchCursor.Exhausted = true
			}
			if rt.IncludeResult != nil {
				*rt.IncludeResult = newIncludeResult(includeCols)
			}
			return []any{}, nil, nil
		}
		predicate += " AND " + centroidPredicate(ids)
	}
	// A NULL can switch scoring kernels. Only CPU float32 L2 has the same
	// precision on both paths; in particular, preserve the VECF64 kernel.
	_, float32Query := any(query).([]float32)
	entryType := types.T(idxcfg.Ivfflat.VectorType)
	distanceMetric := metric.MetricType(idxcfg.Ivfflat.Metric)
	deferVectorFilter := !gpumode.GpuMode && float32Query && (entryType == 0 || entryType == types.T_array_float32) &&
		(distanceMetric == metric.Metric_L2sqDistance || distanceMetric == metric.Metric_L2Distance)
	sql, err := idx.buildEntriesSearchSQL(idxcfg, tblcfg, query, idx.Version, includeCols, predicate, rt.PushdownFilterSQL, sqlproc.IndexReaderParam, deferVectorFilter)
	if err != nil {
		return nil, nil, err
	}
	if limit > 0 {
		sql += fmt.Sprintf(" LIMIT %d", limit)
	}

	include := rt.IncludeResult
	if include != nil {
		local := newIncludeResult(includeCols)
		rt.IncludeResult = &local
	}
	background := rt.BackgroundQueries
	if len(background) != 0 {
		rt.BackgroundQueries = make([]*plan.Query, 1)
	}
	var ids []any
	var distances []float64
	err = rt.RuntimeFilterData.VisitEncoded(sqlproc.GetContext(), func(encoded []byte) error {
		if len(encoded) > keycodec.MembershipKeyChunkBytes {
			return moerr.NewInvalidInputNoCtx("IVF membership key vector exceeds chunk size")
		}
		res, err := runIvfExactSearch(sqlproc, sql, encoded)
		if err != nil {
			return err
		}
		merging := len(ids) != 0
		ids, distances = idx.readSearchRows(res, sql, idxcfg, rt, includeCols, ids, distances)
		if merging {
			// Each chunk contributes at most LIMIT + OFFSET rows. The Top-K
			// of their union contains the Top-K of the full key domain.
			var data map[string][]any
			var nulls map[string][]bool
			if r := rt.IncludeResult; r != nil {
				data, nulls = r.Data, r.Nulls
			}
			ids, distances, data, nulls = sortAndLimitExactResults(ids, distances, includeCols, data, nulls, limit)
			if r := rt.IncludeResult; r != nil {
				r.Data, r.Nulls = data, nulls
			}
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if rt.SearchCursor != nil {
		rt.SearchCursor.Exhausted = true
	}
	if include != nil {
		*include = *rt.IncludeResult
	}
	copy(background, rt.BackgroundQueries)
	return ids, distances, nil
}

// readSearchRows releases each SQL result before starting the next key batch.
func (idx *IvfflatSearchIndex[T]) readSearchRows(res executor.Result, sql string, idxcfg vectorindex.IndexConfig,
	rt vectorindex.RuntimeConfig, includeCols []string, ids []any, distances []float64) ([]any, []float64) {
	return idx.readSearchRowsPrefix(res, sql, idxcfg, rt, includeCols, ids, distances, -1)
}

// A negative remaining count reads all rows. A certified prefix counts physical
// rows across batches. The decoder owns the entire result in both cases.
func (idx *IvfflatSearchIndex[T]) readSearchRowsPrefix(res executor.Result, sql string, idxcfg vectorindex.IndexConfig,
	rt vectorindex.RuntimeConfig, includeCols []string, ids []any, distances []float64, remaining int) ([]any, []float64) {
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
		if remaining == 0 {
			break
		}
		rows := bat.RowCount()
		if remaining > 0 {
			rows = min(rows, remaining)
			remaining -= rows
		}
		ids = slices.Grow(ids, rows)
		distances = slices.Grow(distances, rows)
		if raw := rt.RawRankScores; raw != nil {
			*raw = slices.Grow(*raw, rows)
		}
		for i := 0; i < rows; i++ {
			if bat.Vecs[1].IsNull(uint64(i)) {
				continue
			}
			ids = append(ids, vector.GetAny(bat.Vecs[0], i, true))
			dist := vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[1], i)
			if raw := rt.RawRankScores; raw != nil {
				*raw = append(*raw, dist)
			}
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
	return ids, distances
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
