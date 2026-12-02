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
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

var runIvfCandidateSearch = sqlexec.RunIvfCandidateSearch
var runIvfScalarSearch = sqlexec.RunIvfScalarSearch

// searchCoveredL2 receives the complete scalar PK domain from a covering
// index. The legacy PRE crossover counts keys after the distance predicate:
// up to 100 qualifying keys are searched globally, otherwise only nprobe
// lists are searched. If probing finds at most 100 matches, the global
// witness query returns at most 101 rows but may scan all visible entries.
func (idx *IvfflatSearchIndex[T]) searchCoveredL2(
	sqlproc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig,
	query []T, rt vectorindex.RuntimeConfig, required bool,
) ([]any, []float64, error) {
	keys := rt.RuntimeFilterData
	_, f32 := any(query).([]float32)
	if !required || !docfilter.SupportsBitset(keys.Type()) || int32(keys.Type().Oid) != tblcfg.PKeyType ||
		!f32 || (idxcfg.Ivfflat.VectorType != 0 && types.T(idxcfg.Ivfflat.VectorType) != types.T_array_float32) ||
		(metric.MetricType(idxcfg.Ivfflat.Metric) != metric.Metric_L2sqDistance && metric.MetricType(idxcfg.Ivfflat.Metric) != metric.Metric_L2Distance) ||
		rt.OrigFuncName != metric.DistFn_L2Distance || rt.Limit == 0 || rt.SearchCursor != nil ||
		rt.IncludeResult != nil || len(rt.RequestedIncludeColumns) != 0 || rt.PushdownFilterSQL != "" || rt.SearchRoundLimit != 0 ||
		math.IsNaN(tblcfg.UpperBound) || math.IsInf(tblcfg.UpperBound, 0) {
		return nil, nil, moerr.NewInvalidInputNoCtx("IVF covered L2 search requires a complete integer domain and an unquantized L2 query")
	}
	op := "<="
	switch plan.BoundType(tblcfg.UpperBoundType) {
	case plan.BoundType_INCLUSIVE:
	case plan.BoundType_EXCLUSIVE:
		op = "<"
	default:
		return nil, nil, moerr.NewInvalidInputNoCtx("IVF covered L2 search has an invalid bound type")
	}
	probeExpr, err := idx.entryQueryExpression(idxcfg, query)
	if err != nil {
		return nil, nil, err
	}
	scalar := tblcfg.CoveredScalar
	if scalar == nil || scalar.Column == "" || tblcfg.SrcTable == "" || tblcfg.PKey == "" {
		return nil, nil, moerr.NewInvalidInputNoCtx("IVF covered L2 search requires a bound source equality")
	}
	param := "?"
	switch types.T(scalar.Type) {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64:
		param = "CAST(? AS SIGNED)"
	case types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64:
		param = "CAST(? AS UNSIGNED)"
	case types.T_char, types.T_varchar:
	default:
		return nil, nil, moerr.NewInvalidInputNoCtx("unsupported IVF covered scalar type")
	}
	pk := sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_pk)
	entry := sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_entry)
	distance := fmt.Sprintf("%s(%s, %s)", metric.DistFn_L2Distance, entry, probeExpr)
	score := fmt.Sprintf("%s(%s, %s)", metric.MetricTypeToDistFuncName[metric.MetricType(idxcfg.Ivfflat.Metric)], entry, probeExpr)
	// The scalar-only subquery can use its regular index in the same statement
	// snapshot, including transaction-local inserts/deletes. Semi-join before
	// LIMIT keeps membership exact even if an entries reader bypasses its hint.
	from := fmt.Sprintf("%s WHERE %s = %d AND %s IN (SELECT %s FROM %s WHERE %s = %s)",
		sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.EntriesTable), sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_version), idx.Version, pk,
		sqlquote.Ident(tblcfg.PKey), sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.SrcTable), sqlquote.Ident(scalar.Column), param)
	// SQL must evaluate the same source L2 function as the original WHERE.
	// Squaring the upper bound changes membership at float32 rounding edges.
	bound := strconv.FormatFloat(tblcfg.UpperBound, 'g', -1, 64)
	limit := exactResultLimit(sqlproc, rt.Limit)
	readStrict := func(condition string, fetch uint, ordered bool) ([]any, []float64, error) {
		if err := sqlproc.GetContext().Err(); err != nil {
			return nil, nil, err
		}
		orderBy := ""
		if ordered {
			orderBy = " ORDER BY vec_dist"
		}
		sql := fmt.Sprintf("SELECT %s, %s AS vec_dist FROM %s%s AND %s %s CAST('%s' AS DOUBLE)%s LIMIT %d",
			pk, score, from, condition, distance, op, bound, orderBy, fetch)
		res, err := runIvfScalarSearch(sqlproc, sql, scalar.Value)
		if err != nil {
			return nil, nil, err
		}
		// The historical ranking and output use the index score, whose square
		// root can differ from the source predicate's float32-rounded L2.
		ids, distances := idx.readSearchRows(res, sql, idxcfg, rt, nil, nil, nil)
		return ids, distances, nil
	}
	read := func(centroids []int64, fetch uint, ordered bool) ([]any, []float64, error) {
		condition := ""
		if centroids != nil {
			values := make([]string, len(centroids))
			for i, id := range centroids {
				values[i] = strconv.FormatInt(id, 10)
			}
			condition = fmt.Sprintf(" AND %s IN (%s)", sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_id), strings.Join(values, ","))
		}
		if ordered && fetch <= keycodec.KeyChunkRows && sqlproc.IndexReaderParam.GetDistRange() == nil &&
			sqlproc.IndexReaderParam.GetPartitionCnCnt() <= 1 && metric.MetricType(idxcfg.Ivfflat.Metric) == metric.Metric_L2sqDistance &&
			!gpumode.EffectiveGpuMode(sqlproc.GetResolveVariableFunc()) && boundedCandidateSet(keys.Rows()) {
			// The reader hint is optional. The source semijoin can still prove
			// eligibility when this CN cannot reserve the hint or its certificate.
			var denied *docfilter.MemoryAdmissionError
			set, err := docfilter.BuildKeysWithMemoryAdmission(sqlproc.GetContext(), keys, docfilter.AdmissionForService(sqlproc.GetService()))
			if err != nil {
				if errors.As(err, &denied) {
					return readStrict(condition, fetch, ordered)
				}
				return nil, nil, err
			}
			version := sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_version)
			list := sqlquote.Ident(catalog.SystemSI_IVFFLAT_TblCol_Entries_id)
			sql := fmt.Sprintf("SELECT %s, %s AS vec_dist, %s, %s, %s FROM %s WHERE %s = %d%s ORDER BY vec_dist LIMIT %d",
				pk, score, version, list, sqlquote.Ident(catalog.CPrimaryKeyColName), sqlquote.QualifiedIdent(tblcfg.DbName, tblcfg.EntriesTable), version, idx.Version, condition, fetch)
			res, err := runIvfCandidateSearch(sqlproc, sql, set)
			if err != nil {
				return nil, nil, err
			}
			count, ok, err := certifyCoveredL2(res.Batches, set, sqlproc, keys.Type().Oid, idx.Version, centroids, plan.BoundType(tblcfg.UpperBoundType), tblcfg.UpperBound)
			if err != nil || !ok {
				res.Close()
				if err != nil && !errors.As(err, &denied) {
					return nil, nil, err
				}
			} else {
				ids, distances := idx.readSearchRows(res, sql, idxcfg, rt, nil, nil, nil)
				return ids[:count], distances[:count], nil
			}
		}
		return readStrict(condition, fetch, ordered)
	}
	if keys.Rows() <= keycodec.SmallMembershipKeyRows {
		return read(nil, limit, true)
	}
	centroids, err := idx.findCentroids(sqlproc, query, idxcfg, rt.Probe, 0)
	if err != nil {
		return nil, nil, err
	}
	if uint(len(centroids)) >= max(1, idxcfg.Ivfflat.Lists) {
		return read(nil, limit, true)
	}
	witness := max(limit, keycodec.SmallMembershipKeyRows+1)
	var ids []any
	var distances []float64
	if len(centroids) != 0 {
		ids, distances, err = read(centroids, witness, true)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(ids) <= keycodec.SmallMembershipKeyRows {
		// The 101st qualifying row proves the domain is large. No global
		// order is needed to find this witness, and the scan can stop early.
		globalIDs, globalDistances, err := read(nil, keycodec.SmallMembershipKeyRows+1, false)
		if err != nil {
			return nil, nil, err
		}
		if len(globalIDs) <= keycodec.SmallMembershipKeyRows {
			ids, distances, _, _ = sortAndLimitExactResults(globalIDs, globalDistances, nil, nil, nil, limit)
		}
	}
	count := min(limit, uint(len(ids)))
	return ids[:count], distances[:count], nil
}

// A tagged Sorted64 set has one tag byte, one uint64 count and at most one
// uint64 per input row. The bitmap builder selects dense only if it is no
// larger. Bound the original construction and each distributed reader hint
// by one existing membership frame, regardless of actual key distribution.
func boundedCandidateSet(rows uint64) bool {
	return rows > keycodec.SmallMembershipKeyRows && rows <= vectorindex.MaxCoveredL2CandidateKeys
}

// certifyCoveredL2 accepts a prefix only when the native Top-K is also a
// Top-K of the requested domain. Nonnegative squared scores are monotone in
// source L2, so the first score outside the bound ends the qualifying prefix.
// The float32 CPU L2 kernel rounds the square root back to float32; ranking
// and displayed distance still use the original squared score and sqrt64.
func certifyCoveredL2(batches []*batch.Batch, set []byte, proc *sqlexec.SqlProcess, pkType types.T,
	version int64, centroids []int64, boundType plan.BoundType, bound float64) (int, bool, error) {
	filter, err := docfilter.NewWithMemoryAdmission(set, docfilter.AdmissionForService(proc.GetService()))
	if err != nil {
		return 0, false, err
	}
	defer filter.Free()
	allowed := make(map[int64]bool, len(centroids))
	for _, id := range centroids {
		allowed[id] = true
	}
	count := 0
	for _, bat := range batches {
		if len(bat.Vecs) != 5 || bat.Vecs[0].GetType().Oid != pkType || bat.Vecs[1].GetType().Oid != types.T_float64 ||
			bat.Vecs[2].GetType().Oid != types.T_int64 || bat.Vecs[3].GetType().Oid != types.T_int64 {
			return 0, false, nil
		}
		hits := filter.TestVector(bat.Vecs[0], nil)
		if len(hits) != bat.RowCount() {
			return 0, false, nil
		}
		for i, hit := range hits {
			row := uint64(i)
			squared := vector.GetFixedAtNoTypeCheck[float64](bat.Vecs[1], i)
			if bat.Vecs[1].IsNull(row) || math.IsNaN(squared) || squared < 0 {
				return 0, false, nil
			}
			source := float64(float32(math.Sqrt(squared)))
			if source > bound || source == bound && boundType == plan.BoundType_EXCLUSIVE {
				return count, true, nil
			}
			if hit == 0 || bat.Vecs[0].IsNull(row) || bat.Vecs[2].IsNull(row) || bat.Vecs[3].IsNull(row) ||
				vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[2], i) != version ||
				(centroids != nil && !allowed[vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[3], i)]) {
				return 0, false, nil
			}
			count++
		}
	}
	return count, true, nil
}
