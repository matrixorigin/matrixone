// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ivfflat

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/quantizer"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func (idx *IvfflatSearchIndex[T]) entryQueryBytes(idxcfg vectorindex.IndexConfig, query []T) ([]byte, plan.Type, error) {
	vectorType := types.T(idxcfg.Ivfflat.VectorType)
	if vectorType == 0 {
		switch any(query).(type) {
		case []float32:
			vectorType = types.T_array_float32
		case []float64:
			vectorType = types.T_array_float64
		}
	}
	dimension := int32(len(query))
	typ := plan.Type{Id: int32(vectorType), Width: dimension}
	switch vectorType {
	case types.T_array_float32:
		if q, ok := any(query).([]float32); ok {
			return types.ArrayToBytes(q), typ, nil
		}
	case types.T_array_float64:
		if q, ok := any(query).([]float64); ok {
			return types.ArrayToBytes(q), typ, nil
		}
	case types.T_array_bf16:
		if q, ok := any(query).([]float32); ok {
			return types.ArrayToBytes(types.Float32ToBF16Slice(q)), typ, nil
		}
	case types.T_array_float16:
		if q, ok := any(query).([]float32); ok {
			return types.ArrayToBytes(types.Float32ToFloat16Slice(q)), typ, nil
		}
	case types.T_array_int8:
		if q, ok := any(query).([]float32); ok {
			return types.ArrayToBytes(quantizer.ApplyInt8(q, idx.QuantMul, idx.QuantAdd)), typ, nil
		}
	case types.T_array_uint8:
		if q, ok := any(query).([]float32); ok {
			return types.ArrayToBytes(quantizer.ApplyUint8(q, idx.QuantMul, idx.QuantAdd)), typ, nil
		}
	}
	return nil, plan.Type{}, moerr.NewInternalErrorNoCtxf(
		"ivfflat: cannot encode %T query for entries vector type %s", query, vectorType.String())
}

func (idx *IvfflatSearchIndex[T]) scanEntries(
	sqlproc *sqlexec.SqlProcess,
	idxcfg vectorindex.IndexConfig,
	tblcfg vectorindex.IndexTableConfig,
	query []T,
	version int64,
	centroidIDs []int64,
	includeCols []string,
	filters []*plan.Expr,
	limit uint,
) (executor.Result, error) {
	return idx.scanEntriesInDomain(sqlproc, idxcfg, tblcfg, query, version, centroidIDs, includeCols, filters, limit, false)
}

func (idx *IvfflatSearchIndex[T]) scanEntriesInDomain(
	sqlproc *sqlexec.SqlProcess, idxcfg vectorindex.IndexConfig, tblcfg vectorindex.IndexTableConfig,
	query []T, version int64, centroidIDs []int64, includeCols []string, filters []*plan.Expr, limit uint, allCentroids bool,
) (executor.Result, error) {
	queryBytes, queryType, err := idx.entryQueryBytes(idxcfg, query)
	if err != nil {
		return executor.Result{}, err
	}
	columns := entryScanColumns(tblcfg.IncludeColumns)
	orderFlag := ivfOrderFlag(sqlproc.IndexReaderParam)
	metricType := metric.MetricType(idxcfg.Ivfflat.Metric)
	storageRange, rangeEmpty, rangeSupported, err := idx.storageDistanceRange(
		sqlproc.IndexReaderParam.GetDistRange())
	if err != nil {
		return executor.Result{}, err
	}
	if rangeEmpty {
		return executor.Result{Mp: sqlproc.Proc.Mp()}, nil
	}
	storageTopK := canUseStorageTopK(sqlproc, centroidIDs, filters, limit, rangeSupported)
	filteredStorageTopK := canUseFilteredStorageTopK(sqlproc, centroidIDs, filters, limit, rangeSupported)
	if allCentroids {
		storageTopK = storageTopKPredicates(sqlproc, filters, limit, rangeSupported)
		filteredStorageTopK = filteredStorageTopKPredicates(sqlproc, filters, limit, rangeSupported)
	}
	filteredStorageTopK = filteredStorageTopK && !storageTopK
	var (
		filter       *plan.Expr
		prefixFilter *plan.Expr
	)
	indexParam := &plan.IndexReaderParam{
		Limit:   ivfTopKLimitExpr(uint64(limit)),
		OrderBy: []*plan.OrderBySpec{{Flag: orderFlag}},
	}
	if len(centroidIDs) > 0 || allCentroids {
		// The entries table is ordered by (version, centroid, source PK). Keep
		// this physical prefix predicate even when an INCLUDE predicate needs an
		// exact residual filter; otherwise the scan reads every centroid before
		// filtering rows in the selected nprobe lists.
		cpkeyPos := int32(len(columns))
		columns = append(columns, catalog.CPrimaryKeyColName)
		if allCentroids {
			prefixFilter, err = ivfVersionPrefixFilter(sqlproc.GetContext(), sqlproc.Proc.Mp(), version, cpkeyPos)
		} else {
			prefixFilter, err = ivfCentroidPrefixFilter(sqlproc.GetContext(), sqlproc.Proc.Mp(), version, centroidIDs, cpkeyPos)
		}
		if err != nil {
			return executor.Result{}, err
		}
	}
	if storageTopK || filteredStorageTopK {
		entryExpr := ivfColExpr(3, queryType)
		queryExpr := &plan.Expr{
			Typ: queryType,
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_VecVal{VecVal: string(queryBytes)},
			}},
		}
		indexParam.OrderBy[0].Expr, err = ivfFuncExpr(
			sqlproc.GetContext(),
			metric.MetricTypeToDistFuncName[metric.MetricType(idxcfg.Ivfflat.Metric)],
			entryExpr,
			queryExpr,
		)
		if err != nil {
			return executor.Result{}, err
		}
		indexParam.OrigFuncName = tblcfg.OrigFuncName
		indexParam.DistRange = storageRange
	}
	if storageTopK {
		filter = prefixFilter
	} else {
		allFilters := make([]*plan.Expr, 0, 2+len(filters))
		if prefixFilter != nil {
			allFilters = append(allFilters, prefixFilter)
		} else {
			versionFilter, filterErr := ivfFuncExpr(sqlproc.GetContext(), "=",
				ivfColExpr(0, plan.Type{Id: int32(types.T_int64)}), ivfInt64Expr(version))
			if filterErr != nil {
				return executor.Result{}, filterErr
			}
			allFilters = append(allFilters, versionFilter)
		}
		if sqlproc.IvfHasMembershipFilter && !exactStorageMembership(sqlproc) {
			membershipFilter, membershipErr := ivfRuntimeMembershipExpr(
				sqlproc.GetContext(), sqlproc.IvfRuntimeFilterData,
				ivfColExpr(2, plan.Type{Id: tblcfg.PKeyType}))
			if membershipErr != nil {
				return executor.Result{}, membershipErr
			}
			allFilters = append(allFilters, membershipFilter)
		}
		allFilters = append(allFilters, filters...)
		filter, err = ivfAndExpr(sqlproc.GetContext(), allFilters...)
		if err != nil {
			return executor.Result{}, err
		}
	}
	var blockFilters []*plan.Expr
	if prefixFilter != nil {
		blockFilters = []*plan.Expr{prefixFilter}
	}
	filterHint := engine.FilterHint{}
	if exactStorageMembership(sqlproc) {
		filterHint.BF = sqlproc.IvfMembershipFilterObject.Share()
	} else if storageTopK && sqlproc.IvfHasMembershipFilter {
		// Optional domains retain their existing transported-filter contract.
		filterHint.MembershipFilterBytes = sqlproc.IvfMembershipFilter
	}
	// A search reads the probed lists, a small share of each entries object.
	readPolicy := fileservice.Policy(fileservice.NarrowRead)
	if sqlproc.IvfHasMembershipFilter || len(filters) > 0 {
		readPolicy = fileservice.SkipFullFilePreloads
	}
	res, err := sqlproc.RelationScanner.ScanRelation(sqlexec.RelationScanRequest{
		ReadPolicy:        readPolicy,
		Schema:            tblcfg.DbName,
		Table:             tblcfg.EntriesTable,
		Columns:           columns,
		Filter:            filter,
		BlockFilters:      blockFilters,
		IndexParam:        indexParam,
		PostFilterTopOnly: !storageTopK && !filteredStorageTopK,
		FilterBeforeTopK:  filteredStorageTopK,
		FilterHint:        filterHint,
		BatchTransform: func(bat *batch.Batch) error {
			batchResult := executor.Result{Batches: []*batch.Batch{bat}, Mp: sqlproc.Proc.Mp()}
			storageDistance := len(bat.Vecs) == len(columns)+1
			if storageTopK && !storageDistance {
				return moerr.NewInternalErrorNoCtxf(
					"ivfflat storage Top-K returned %d vectors, expected %d", len(bat.Vecs), len(columns)+1)
			}
			var loadedColumns []int
			if storageDistance && bat.RowCount() != 0 {
				// Storage Top-K may omit the embedding after scoring. Only that
				// slot may be empty; scalar and distance columns must stay aligned.
				if bat.Vecs[3].Length() == 0 {
					loadedColumns = make([]int, 0, len(bat.Vecs)-1)
				}
				for pos, vec := range bat.Vecs {
					if pos == 3 && loadedColumns != nil {
						continue
					}
					if vec.Length() != bat.RowCount() {
						return moerr.NewInternalErrorNoCtxf("ivfflat storage Top-K column %d has %d rows, expected %d", pos, vec.Length(), bat.RowCount())
					}
					if loadedColumns != nil {
						loadedColumns = append(loadedColumns, pos)
					}
				}
			}
			if !storageDistance {
				if transformErr := appendEntryDistances(sqlproc, &batchResult, queryBytes, queryType,
					metric.MetricTypeToDistFuncName[metricType]); transformErr != nil {
					return transformErr
				}
			}
			if transformErr := idx.filterEntryDistanceRange(&batchResult, sqlproc.IndexReaderParam.GetDistRange(),
				tblcfg.OrigFuncName, metricType, loadedColumns, sqlproc.Proc.Mp()); transformErr != nil {
				return transformErr
			}
			// Distance and exact filters have consumed the high-width entry vector.
			// Keep a typed empty slot for batch alignment, but do not retain/copy
			// embeddings in the bounded Top-K accumulator.
			entryType := *bat.Vecs[3].GetType()
			bat.Vecs[3].Free(sqlproc.Proc.Mp())
			bat.Vecs[3] = vector.NewVec(entryType, batchResult.Mp)
			return nil
		},
	})
	if err != nil {
		return res, err
	}
	for _, bat := range res.Batches {
		if len(bat.Vecs) != len(columns)+1 {
			res.Close()
			return executor.Result{}, moerr.NewInternalErrorNoCtxf(
				"ivfflat entries reader returned %d vectors, expected %d", len(bat.Vecs), len(columns)+1)
		}
		entryVec := bat.Vecs[3]
		distVec := bat.Vecs[len(columns)]
		out := make([]*vector.Vector, 2+len(includeCols))
		out[0], out[1] = bat.Vecs[2], distVec
		for i, include := range includeCols {
			for configuredPos, configured := range tblcfg.IncludeColumns {
				if include == configured {
					out[2+i] = bat.Vecs[4+configuredPos]
					break
				}
			}
			if out[2+i] == nil {
				res.Close()
				return executor.Result{}, moerr.NewInternalErrorNoCtxf("ivfflat include column %q not found in entries result", include)
			}
		}
		entryVec.Free(res.Mp)
		// Version, centroid id, and unrequested INCLUDE vectors are no longer
		// reachable from the returned candidate batch.
		for i, vec := range bat.Vecs[:len(columns)] {
			if i == 2 || i == 3 {
				continue
			}
			keep := false
			for _, kept := range out[2:] {
				if vec == kept {
					keep = true
					break
				}
			}
			if !keep {
				vec.Free(res.Mp)
			}
		}
		bat.Vecs = out
	}
	return res, nil
}

func canUseStorageTopK(
	sqlproc *sqlexec.SqlProcess,
	centroidIDs []int64,
	filters []*plan.Expr,
	limit uint,
	rangeSupported bool,
) bool {
	return len(centroidIDs) > 0 && storageTopKPredicates(sqlproc, filters, limit, rangeSupported)
}

func exactStorageMembership(sqlproc *sqlexec.SqlProcess) bool {
	return sqlproc != nil && sqlproc.IvfMembershipFilterObject != nil &&
		sqlproc.IvfMembershipFilterObject.Valid() && sqlproc.IvfMembershipFilterObject.Exact()
}

func storageTopKPredicates(sqlproc *sqlexec.SqlProcess, filters []*plan.Expr, limit uint, rangeSupported bool) bool {
	if sqlproc == nil || !rangeSupported || len(filters) != 0 || limit == 0 ||
		ivfOrderFlag(sqlproc.IndexReaderParam)&plan.OrderBySpec_DESC != 0 {
		return false
	}
	if sqlproc.IvfMembershipFilterRequired && !exactStorageMembership(sqlproc) {
		return false
	}
	if sqlproc.IvfHasMembershipFilter && !exactStorageMembership(sqlproc) && len(sqlproc.IvfMembershipFilter) == 0 {
		return false
	}
	return true
}

func canUseFilteredStorageTopK(
	sqlproc *sqlexec.SqlProcess,
	centroidIDs []int64,
	filters []*plan.Expr,
	limit uint,
	rangeSupported bool,
) bool {
	return len(centroidIDs) > 0 && filteredStorageTopKPredicates(sqlproc, filters, limit, rangeSupported)
}

func filteredStorageTopKPredicates(sqlproc *sqlexec.SqlProcess, filters []*plan.Expr, limit uint, rangeSupported bool) bool {
	return sqlproc != nil && rangeSupported && limit > 0 &&
		(len(filters) > 0 && !sqlproc.IvfHasMembershipFilter || sqlproc.IvfMembershipFilterRequired) &&
		ivfOrderFlag(sqlproc.IndexReaderParam)&plan.OrderBySpec_DESC == 0
}

func ivfVersionPrefixFilter(ctx context.Context, mp *mpool.MPool, version int64, cpkeyPos int32) (*plan.Expr, error) {
	versions, err := vector.NewConstFixed(types.T_int64.ToType(), version, 1, mp)
	if err != nil {
		return nil, err
	}
	defer versions.Free(mp)
	encode, err := function.NewSerialValueEncoder(versions)
	if err != nil {
		return nil, err
	}
	packer := types.NewPacker()
	defer packer.Close()
	encode(versions, 0, packer)
	typ := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen, Charset: uint32(types.CharsetBinary)}
	left := &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: catalog.CPrimaryKeyColName, ColPos: cpkeyPos}}}
	right := ivfStringExpr(string(packer.Bytes()))
	right.Typ = typ
	return ivfFuncExpr(ctx, function.PrefixEqualFunctionName, left, right)
}

// storageDistanceRange admits only ranges that cannot change the ascending
// Top-K result before the exact source-domain post-filter runs. An upper-only
// identity-scaled gate may add farther false positives through outward rounding,
// but they cannot displace a nearer matching row. A lower gate can add nearer
// false positives that fill the heap, and affine quantization adds another
// rounding step, so both cases retain the local filter-before-Top-K path.
// The returned range never aliases the prepared plan.
func (idx *IvfflatSearchIndex[T]) storageDistanceRange(
	distRange *plan.DistRange,
) (converted *plan.DistRange, empty bool, supported bool, err error) {
	if distRange == nil {
		return nil, false, true, nil
	}

	lower, hasLower, lowerNull, err := vectorDistanceBound(
		distRange.LowerBoundType, distRange.LowerBound)
	if err != nil {
		return nil, false, false, err
	}
	upper, hasUpper, upperNull, err := vectorDistanceBound(
		distRange.UpperBoundType, distRange.UpperBound)
	if err != nil {
		return nil, false, false, err
	}
	if lowerNull || upperNull || hasLower && math.IsNaN(lower) || hasUpper && math.IsNaN(upper) {
		return nil, true, true, nil
	}

	if hasLower || (hasUpper && idx.QuantMul != 0 && idx.QuantMul != 1) {
		return nil, false, false, nil
	}

	converted = &plan.DistRange{
		LowerBoundType: distRange.LowerBoundType,
		UpperBoundType: distRange.UpperBoundType,
	}
	if hasUpper {
		converted.UpperBound = ivfFloat64Expr(upper)
	}
	return converted, false, true, nil
}

func ivfOrderFlag(param *plan.IndexReaderParam) plan.OrderBySpec_OrderByFlag {
	if param != nil && len(param.OrderBy) > 0 && param.OrderBy[0] != nil {
		return param.OrderBy[0].Flag
	}
	return plan.OrderBySpec_ASC
}

func ivfCentroidPrefixFilter(
	ctx context.Context,
	mp *mpool.MPool,
	version int64,
	centroidIDs []int64,
	cpkeyPos int32,
) (*plan.Expr, error) {
	if len(centroidIDs) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("IVF storage Top-K requires at least one centroid")
	}
	if len(centroidIDs) > int(^uint32(0)>>1) {
		return nil, moerr.NewInvalidInputNoCtx("IVF centroid prefix set is too large")
	}

	versionVec, err := vector.NewConstFixed(types.T_int64.ToType(), version, len(centroidIDs), mp)
	if err != nil {
		return nil, err
	}
	defer versionVec.Free(mp)
	centroidVec := vector.NewVec(types.T_int64.ToType(), mp)
	defer centroidVec.Free(mp)
	if err = vector.AppendFixedList(centroidVec, centroidIDs, nil, mp); err != nil {
		return nil, err
	}
	versionEncoder, err := function.NewSerialValueEncoder(versionVec)
	if err != nil {
		return nil, err
	}
	centroidEncoder, err := function.NewSerialValueEncoder(centroidVec)
	if err != nil {
		return nil, err
	}

	cpkeyType := types.T_varchar.ToType()
	cpkeyType.Width = types.MaxVarcharLen
	cpkeyType.Charset = types.CharsetBinary
	prefixVec := vector.NewVec(cpkeyType, mp)
	defer prefixVec.Free(mp)
	packer := types.NewPacker()
	defer packer.Close()
	for row := range centroidIDs {
		packer.Reset()
		versionEncoder(versionVec, row, packer)
		centroidEncoder(centroidVec, row, packer)
		if err = vector.AppendBytes(prefixVec, packer.Bytes(), false, mp); err != nil {
			return nil, err
		}
	}
	// prefix_in values must be sorted before they leave this function.
	// centroidIDs arrives ranked by distance to the query, never by value, and
	// zone-map pruning binary-searches this list (ZM.PrefixIn, reached through
	// colexec.EvaluateFilterByZoneMap), so an unsorted list makes the search
	// probe the wrong element and skip blocks holding matching entries.
	// InplaceSortAndCompact marks the vector sorted itself; setting the flag here
	// as well would claim sortedness even for an element type its switch does not
	// handle, which is the assumption this fix exists to remove. Compaction is why
	// Len below is taken from the vector, not from centroidIDs.
	if err := prefixVec.InplaceSortAndCompact(mp); err != nil {
		return nil, err
	}
	data, err := prefixVec.MarshalBinary()
	if err != nil {
		return nil, err
	}
	cpkeyPlanType := plan.Type{
		Id:      int32(types.T_varchar),
		Width:   types.MaxVarcharLen,
		Charset: uint32(types.CharsetBinary),
	}
	left := &plan.Expr{
		Typ: cpkeyPlanType,
		Expr: &plan.Expr_Col{Col: &plan.ColRef{
			Name:   catalog.CPrimaryKeyColName,
			ColPos: cpkeyPos,
		}},
	}
	right := &plan.Expr{
		Typ: cpkeyPlanType,
		Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{
			Len:  int32(prefixVec.Length()),
			Data: data,
		}},
	}
	return ivfFuncExpr(ctx, function.PrefixInFunctionName, left, right)
}

// countEntriesInDomain returns the number of entries of the index version that pass
// filters, which address the columns of entryScanColumns. It reads the entries' key and
// INCLUDE columns, not their vectors, and keeps no rows. counted is false when a filter
// reads the vector column.
func (idx *IvfflatSearchIndex[T]) countEntriesInDomain(
	sqlproc *sqlexec.SqlProcess, tblcfg vectorindex.IndexTableConfig, version int64, filters []*plan.Expr,
) (count uint64, counted bool, err error) {
	full := entryScanColumns(tblcfg.IncludeColumns)
	columns := make([]string, 0, len(full))
	columns = append(columns, full[:3]...)
	columns = append(columns, full[4:]...)
	countFilters := make([]*plan.Expr, 0, len(filters)+1)
	for _, f := range filters {
		remapped, ok, copyErr := withoutEntryColumn(f)
		if copyErr != nil {
			return 0, false, copyErr
		}
		if !ok {
			return 0, false, nil
		}
		countFilters = append(countFilters, remapped)
	}
	cpkeyPos := int32(len(columns))
	columns = append(columns, catalog.CPrimaryKeyColName)
	prefixFilter, err := ivfVersionPrefixFilter(sqlproc.GetContext(), sqlproc.Proc.Mp(), version, cpkeyPos)
	if err != nil {
		return 0, false, err
	}
	filter, err := ivfAndExpr(sqlproc.GetContext(), append([]*plan.Expr{prefixFilter}, countFilters...)...)
	if err != nil {
		return 0, false, err
	}
	res, err := sqlproc.RelationScanner.ScanRelation(sqlexec.RelationScanRequest{
		ReadPolicy:   fileservice.SkipFullFilePreloads,
		Schema:       tblcfg.DbName,
		Table:        tblcfg.EntriesTable,
		Columns:      columns,
		Filter:       filter,
		BlockFilters: []*plan.Expr{prefixFilter},
		BatchTransform: func(bat *batch.Batch) error {
			count += uint64(bat.RowCount())
			bat.SetRowCount(0)
			return nil
		},
	})
	if err != nil {
		return 0, false, err
	}
	res.Close()
	return count, true, nil
}

// withoutEntryColumn returns a copy of expr whose columns address entryScanColumns without
// the vector column; ok is false when expr reads the vector column or a column it cannot
// remap.
func withoutEntryColumn(expr *plan.Expr) (*plan.Expr, bool, error) {
	data, err := expr.Marshal()
	if err != nil {
		return nil, false, err
	}
	out := &plan.Expr{}
	if err = out.Unmarshal(data); err != nil {
		return nil, false, err
	}
	ok := true
	var walk func(*plan.Expr)
	walk = func(e *plan.Expr) {
		if e == nil || !ok {
			return
		}
		switch impl := e.Expr.(type) {
		case *plan.Expr_Col:
			switch {
			case impl.Col.ColPos == 3:
				ok = false
			case impl.Col.ColPos > 3:
				impl.Col.ColPos--
			}
		case *plan.Expr_F:
			for _, arg := range impl.F.Args {
				walk(arg)
			}
		case *plan.Expr_List:
			for _, item := range impl.List.List {
				walk(item)
			}
		case *plan.Expr_Lit, *plan.Expr_P, *plan.Expr_V, *plan.Expr_T, *plan.Expr_Vec, *plan.Expr_Fold:
		default:
			ok = false
		}
	}
	walk(out)
	return out, ok, nil
}

func entryScanColumns(includeColumns []string) []string {
	columns := make([]string, 0, 4+len(includeColumns))
	columns = append(columns,
		catalog.SystemSI_IVFFLAT_TblCol_Entries_version,
		catalog.SystemSI_IVFFLAT_TblCol_Entries_id,
		catalog.SystemSI_IVFFLAT_TblCol_Entries_pk,
		catalog.SystemSI_IVFFLAT_TblCol_Entries_entry,
	)
	for _, col := range includeColumns {
		columns = append(columns, catalog.SystemSI_IVFFLAT_IncludeColPrefix+col)
	}
	return columns
}

func ivfRuntimeMembershipExpr(ctx context.Context, keys *keycodec.KeyPayload, left *plan.Expr) (*plan.Expr, error) {
	if keys.Rows() == 0 || left == nil {
		return nil, moerr.NewInvalidInputNoCtx("IVF runtime membership filter is empty")
	}
	if keys.ChunkCount() != 1 {
		return nil, moerr.NewInvalidStateNoCtx("chunked IVF membership requires the exact reader filter")
	}
	var data []byte
	if err := keys.VisitEncoded(ctx, func(chunk []byte) error { data = append([]byte(nil), chunk...); return nil }); err != nil {
		return nil, err
	}
	right := &plan.Expr{Typ: left.Typ, Expr: &plan.Expr_Vec{Vec: &plan.LiteralVec{Len: int32(keys.Rows()), Data: data}}}
	return ivfFuncExpr(ctx, function.InFunctionName, left, right)
}

func (idx *IvfflatSearchIndex[T]) filterEntryDistanceRange(
	res *executor.Result,
	distRange *plan.DistRange,
	origFuncName string,
	metricType metric.MetricType,
	loadedColumns []int,
	mp *mpool.MPool,
) error {
	if distRange == nil || res == nil {
		return nil
	}
	lower, hasLower, lowerNull, err := vectorDistanceBound(distRange.LowerBoundType, distRange.LowerBound)
	if err != nil {
		return err
	}
	upper, hasUpper, upperNull, err := vectorDistanceBound(distRange.UpperBoundType, distRange.UpperBound)
	if err != nil {
		return err
	}
	if lowerNull || upperNull {
		// `distance < NULL` is UNKNOWN for every row, so the predicate selects nothing.
		// The range is the sole consumer of the peeled predicate, so the empty set has
		// to be produced here; before the bound was pushed, the residual filter did it.
		for _, bat := range res.Batches {
			if bat != nil {
				bat.CleanOnlyData()
			}
		}
		return nil
	}
	if !hasLower && !hasUpper {
		return nil
	}
	// This is the EXACT source-domain post-filter: the planner peeled the original distance predicate,
	// so there is no later correction. scoreFromQuantized already returns the distance in the float32
	// domain the scalar l2_distance exposes, so compare it against the RAW float64 bound -- exactly the
	// SQL predicate `float32(distance) <op> bound`. Rounding the bound instead would change the
	// predicate: for a returned distance of 1, `1 < 1.00000001` is true, but rounding the bound to 1
	// makes `1 < 1` false and drops the row (#29040). Conservative float32 widening belongs only in the
	// storage/candidate gate (squareL2BoundOutward), never here.

	var keep bitmap.Bitmap
	keep.Init(mp)
	defer keep.Free()
	for _, bat := range res.Batches {
		if bat == nil || bat.RowCount() == 0 || len(bat.Vecs) == 0 {
			continue
		}
		distVec := bat.Vecs[len(bat.Vecs)-1]
		if err := keep.InitWithSize(int64(bat.RowCount()), mp); err != nil {
			return err
		}
		for row := 0; row < bat.RowCount(); row++ {
			if distVec.IsNull(uint64(row)) {
				continue
			}
			distance := vector.GetFixedAtNoTypeCheck[float64](distVec, row)
			distance = idx.scoreFromQuantized(distance, origFuncName, metricType)
			if vectorDistanceInRange(distance, distRange, lower, hasLower, upper, hasUpper) {
				keep.Add(uint64(row))
			}
		}
		if _, err := selectRelationBatchRows(bat, &keep, loadedColumns, mp); err != nil {
			return err
		}
	}
	return nil
}

// vectorDistanceBound reads one folded bound. isNull separates "the bound evaluated to
// NULL" from "the bound is not a number at all": a prepared parameter may legally bind
// NULL, which makes the comparison UNKNOWN for every row and selects nothing -- an
// empty result, not an error. It mirrors how a NULL query vector is handled one layer
// up, where vectorscan's RequestAt returns no request rather than failing.
func vectorDistanceBound(boundType plan.BoundType, expr *plan.Expr) (value float64, has bool, isNull bool, err error) {
	switch boundType {
	case plan.BoundType_UNBOUNDED:
		return 0, false, false, nil
	case plan.BoundType_INCLUSIVE, plan.BoundType_EXCLUSIVE:
		if lit := expr.GetLit(); lit != nil && lit.Isnull {
			return 0, false, true, nil
		}
		v, ok := plan.GetLiteralFloat64(expr)
		if !ok {
			return 0, false, false, moerr.NewInvalidInputNoCtx("IVF distance bound did not fold to a numeric literal")
		}
		return v, true, false, nil
	default:
		return 0, false, false, moerr.NewInvalidInputNoCtxf("invalid IVF distance bound type %d", boundType)
	}
}

func vectorDistanceInRange(
	distance float64,
	distRange *plan.DistRange,
	lower float64,
	hasLower bool,
	upper float64,
	hasUpper bool,
) bool {
	if math.IsNaN(distance) || hasLower && math.IsNaN(lower) || hasUpper && math.IsNaN(upper) {
		return false
	}
	if hasLower {
		if distRange.LowerBoundType == plan.BoundType_INCLUSIVE {
			if distance < lower {
				return false
			}
		} else if distance <= lower {
			return false
		}
	}
	if hasUpper {
		if distRange.UpperBoundType == plan.BoundType_INCLUSIVE {
			if distance > upper {
				return false
			}
		} else if distance >= upper {
			return false
		}
	}
	return true
}

func appendEntryDistances(
	sqlproc *sqlexec.SqlProcess,
	res *executor.Result,
	queryBytes []byte,
	queryType plan.Type,
	distanceFunction string,
) error {
	queryPhysicalType := types.New(types.T(queryType.Id), queryType.Width, queryType.Scale)
	for _, bat := range res.Batches {
		if len(bat.Vecs) < 4 || bat.RowCount() == 0 {
			continue
		}
		queryVec, err := vector.NewConstBytes(queryPhysicalType, queryBytes, bat.RowCount(), res.Mp)
		if err != nil {
			return err
		}
		fn, err := function.GetFunctionByName(sqlproc.GetContext(), distanceFunction,
			[]types.Type{*bat.Vecs[3].GetType(), queryPhysicalType})
		if err != nil {
			queryVec.Free(res.Mp)
			return err
		}
		distVec, err := function.RunFunctionDirectly(
			sqlproc.Proc,
			fn.GetEncodedOverloadID(),
			[]*vector.Vector{bat.Vecs[3], queryVec},
			bat.RowCount(),
		)
		queryVec.Free(res.Mp)
		if err != nil {
			return err
		}
		bat.Vecs = append(bat.Vecs, distVec)
	}
	return nil
}
