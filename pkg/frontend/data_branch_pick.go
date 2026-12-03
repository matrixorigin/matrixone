// Copyright 2025 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var resolveSnapshotForBetween = resolveSnapshot

// resolveBetweenSnapshots resolves two snapshot names to types.TS values.
// Used by BETWEEN SNAPSHOT sp1 AND sp2 to produce timestamps for the
// collect range intersection in constructChangeHandle.
func resolveBetweenSnapshots(ses *Session, fromName, toName string) (from, to *types.TS, err error) {
	fromAtTs := &tree.AtTimeStamp{
		Type:         tree.ATTIMESTAMPSNAPSHOT,
		SnapshotName: fromName,
		Expr:         tree.NewNumVal(fromName, fromName, false, tree.P_char),
	}
	toAtTs := &tree.AtTimeStamp{
		Type:         tree.ATTIMESTAMPSNAPSHOT,
		SnapshotName: toName,
		Expr:         tree.NewNumVal(toName, toName, false, tree.P_char),
	}

	fromSnap, err := resolveSnapshotForBetween(ses, fromAtTs)
	if err != nil {
		if plan2.IsSnapshotNotFound(err) {
			return nil, nil, moerr.NewInvalidInputNoCtxf("snapshot '%s' not found", fromName)
		}
		return nil, nil, moerr.NewInvalidInputNoCtxf("cannot resolve snapshot '%s': %v", fromName, err)
	}
	toSnap, err := resolveSnapshotForBetween(ses, toAtTs)
	if err != nil {
		if plan2.IsSnapshotNotFound(err) {
			return nil, nil, moerr.NewInvalidInputNoCtxf("snapshot '%s' not found", toName)
		}
		return nil, nil, moerr.NewInvalidInputNoCtxf("cannot resolve snapshot '%s': %v", toName, err)
	}
	if fromSnap == nil || fromSnap.TS == nil {
		return nil, nil, moerr.NewInvalidInputNoCtxf("snapshot '%s' not found", fromName)
	}
	if toSnap == nil || toSnap.TS == nil {
		return nil, nil, moerr.NewInvalidInputNoCtxf("snapshot '%s' not found", toName)
	}

	fromTS := types.TimestampToTS(*fromSnap.TS)
	toTS := types.TimestampToTS(*toSnap.TS)
	if err = validateBetweenSnapshotRange(fromName, toName, &fromTS, &toTS); err != nil {
		return nil, nil, err
	}
	return &fromTS, &toTS, nil
}

func validateBetweenSnapshotRange(fromName, toName string, fromTS, toTS *types.TS) error {
	if !fromTS.GT(toTS) {
		return nil
	}
	return moerr.NewInvalidInputNoCtxf(
		"invalid BETWEEN SNAPSHOT range: start snapshot '%s' is later than end snapshot '%s'",
		fromName,
		toName,
	)
}

func handleBranchPick(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.DataBranchPick,
) (err error) {
	if err = validateDataBranchPickOptions(execCtx.reqCtx, ses, stmt); err != nil {
		return err
	}
	if stmt.ConflictOpt == nil {
		stmt.ConflictOpt = &tree.ConflictOpt{
			Opt: tree.CONFLICT_FAIL,
		}
	}

	return diffMergeAgency(ses, execCtx, stmt)
}

func validateDataBranchPickOptions(
	ctx context.Context,
	ses *Session,
	stmt *tree.DataBranchPick,
) error {
	if dataBranchPickTxnNotAllowed(ses) {
		return moerr.NewInternalError(ctx, dataBranchMergePickTxnErrorInfo())
	}

	hasBetween := stmt.BetweenFrom != "" && stmt.BetweenTo != ""
	hasKeys := stmt.Keys != nil
	if !hasBetween && !hasKeys {
		return moerr.NewInvalidInputNoCtx("DATA BRANCH PICK requires a KEYS or BETWEEN SNAPSHOT clause")
	}
	if hasBetween && stmt.SrcTable.AtTsExpr != nil {
		return moerr.NewInvalidInputNoCtx(
			"BETWEEN SNAPSHOT and source table snapshot option cannot be used together")
	}
	if stmt.DstTable.AtTsExpr != nil {
		return moerr.NewInvalidInputNoCtx(
			"destination snapshot option is not supported for DATA BRANCH PICK")
	}

	return nil
}

// pickApplySetup binds the writer to the historical source layout before the
// producer opens change handles. Nil columns mean the current source layout.
type pickApplySetup func([]*pbplan.ColDef) error

// pickMergeDiffs is the inline consumer for PICK. It receives diff batches
// from the hashDiff producer (which uses ACCEPT internally), filters rows whose
// PK is in the KEYS set, and applies INSERT/DELETE SQL to the destination table.
//
// The user's conflict option is enforced here:
//   - ACCEPT: base DELETE + target INSERT are both applied (source value wins).
//   - SKIP:   base DELETE rows mark keys to skip; corresponding target INSERTs are ignored.
//   - FAIL:   base DELETE for a picked key means conflict → return error.
//
// Within each hashDiff shard, base DELETE batches are emitted before target INSERT
// batches, so the skipSet is populated before the corresponding INSERTs arrive.
func pickMergeDiffs(
	ctx context.Context,
	cancel context.CancelFunc,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.DataBranchPick,
	tblStuff tableStuff,
	produce func(emitFunc, pickApplySetup) error,
) (err error) {

	var (
		insertCnt int
		deleteCnt int

		insertIntoVals = acquireBuffer(tblStuff.bufPool)
		deleteFromVals = acquireBuffer(tblStuff.bufPool)
		tmpValsBuffer  = acquireBuffer(tblStuff.bufPool)
	)

	defer func() {
		releaseBuffer(tblStuff.bufPool, insertIntoVals)
		releaseBuffer(tblStuff.bufPool, deleteFromVals)
		releaseBuffer(tblStuff.bufPool, tmpValsBuffer)
	}()

	defer func() {
		cancel()
	}()

	// PK membership filtering is now handled upstream in buildHashmapForTable
	// via pickKeyHashmap.  All rows arriving through retCh are guaranteed to
	// be in the KEYS set.  The consumer only needs to handle conflict semantics.

	// skipSet tracks picked keys that should be skipped (SKIP conflict mode).
	var skipSet map[string]struct{}
	if stmt.ConflictOpt != nil && stmt.ConflictOpt.Opt == tree.CONFLICT_SKIP {
		skipSet = make(map[string]struct{})
	}

	var appender sqlValuesAppender
	prepared := false
	prepare := func(upperColumns []*pbplan.ColDef) error {
		if upperColumns != nil {
			for _, idx := range tblStuff.def.pkColIdxes {
				if upperColumns[idx] == nil {
					return moerr.NewNotSupportedNoCtx("DATA BRANCH PICK cannot resolve the destination key at the upper snapshot")
				}
			}
			// Inserts use destination defaults for absent columns. Updates
			// leave those columns untouched, rather than writing padding NULLs.
			present := func(idxes []int) []int {
				out := make([]int, 0, len(idxes))
				for _, idx := range idxes {
					if upperColumns[idx] != nil {
						out = append(out, idx)
					}
				}
				return out
			}
			tblStuff.def.writableIdxes = present(tblStuff.def.writableIdxes)
			tblStuff.def.commonWritableIdxes = present(tblStuff.def.commonWritableIdxes)
		}
		if stmt.BetweenFrom != "" && stmt.BetweenTo != "" {
			for _, col := range tblStuff.baseRel.GetTableDef(ctx).Cols {
				if col.OnUpdate != nil && col.OnUpdate.Expr != nil {
					tblStuff.pickOnUpdateNames = append(tblStuff.pickOnUpdateNames, col.Name)
				}
			}
		}
		appender = newSQLValuesAppender(ctx, ses, bh, tblStuff, dataBranchApplyModeOnlinePKOnly,
			&deleteCnt, deleteFromVals, &insertCnt, insertIntoVals, nil)
		if err := initApplyTables(ctx, ses, bh, appender.batchInfo, appender.writeFile); err != nil {
			return err
		}
		prepared = true
		return nil
	}
	var acceptedDirectUpdateKeys map[string]struct{}
	if tblStuff.def.pkKind != fakeKind && stmt.ConflictOpt != nil && stmt.ConflictOpt.Opt == tree.CONFLICT_ACCEPT {
		acceptedDirectUpdateKeys = make(map[string]struct{})
	}
	defer func() {
		if prepared {
			if err2 := dropApplyTables(ctx, ses, bh, appender.batchInfo, appender.writeFile); err2 != nil && err == nil {
				err = err2
			}
		}
	}()

	if err = produce(func(wrapped batchWithKind) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := appendPickedBatchRows(ctx, ses, tblStuff, wrapped, tmpValsBuffer, appender,
			stmt.ConflictOpt, skipSet, acceptedDirectUpdateKeys); err != nil {
			return false, err
		}
		tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
		return false, nil
	}, prepare); err != nil {
		return err
	}
	if len(acceptedDirectUpdateKeys) != 0 {
		return moerr.NewInternalErrorNoCtx("Data Branch PICK accepted conflict is missing its source row")
	}
	return appender.flushAll()
}

// appendPickedBatchRows applies the user's conflict semantics to each row
// in a diff batch and appends surviving rows to the SQL appender.
//
// PK membership filtering is already done upstream in buildHashmapForTable
// via pickKeyHashmap — every row arriving here is guaranteed to belong to
// the KEYS set.  This function only needs to handle conflict logic.
//
// hashDiff uses ACCEPT internally, so:
//   - base DELETE batches (side=base, kind=DELETE) represent conflict victims
//     (old base rows being replaced by source values).
//   - target INSERT batches (side=target, kind=INSERT) contain both new rows
//     and conflict-winning source rows.
//
// The consumer enforces the user's actual conflict choice:
//   - ACCEPT: apply both DELETE and INSERT (source wins). Same as hashDiff output.
//   - SKIP:   record conflicting keys in skipSet; skip both DELETE and INSERT.
//   - FAIL:   return error when a base DELETE exists for a picked key.
func appendPickedBatchRows(
	ctx context.Context,
	ses *Session,
	tblStuff tableStuff,
	wrapped batchWithKind,
	tmpValsBuffer *bytes.Buffer,
	appender sqlValuesAppender,
	userConflictOpt *tree.ConflictOpt,
	skipSet map[string]struct{},
	acceptedDirectUpdateKeys map[string]struct{},
) (err error) {
	// PICK only cares about two kinds of batches from hashDiff:
	//   1. target INSERT (side=target, kind=INSERT) — source rows to add/replace
	//   2. base DELETE  (side=base, kind=DELETE)   — conflict victims in destination
	//
	// base INSERT batches represent destination-only new rows that hashDiff
	// would keep in a MERGE result.  For PICK these are irrelevant — the
	// rows already exist in the destination.  Applying them would cause a
	// duplicate-key error.
	if wrapped.side == diffSideBase && wrapped.kind != diffDelete {
		return nil
	}
	directUpdate, err := dataBranchDirectUpdateBatch(tblStuff, wrapped, appender.batchInfo)
	if err != nil {
		return err
	}

	row := make([]any, len(tblStuff.def.colNames))

	for rowIdx := range wrapped.batch.RowCount() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rowDirectUpdate := directUpdate

		// Extract PK for conflict handling (FAIL error message, SKIP set).
		pkKey, err2 := extractPKAsString(ses, tblStuff, wrapped.batch, rowIdx)
		if err2 != nil {
			return err2
		}

		// Handle conflict semantics for picked keys.
		if wrapped.side == diffSideBase && wrapped.kind == diffDelete {
			// A base DELETE for a picked key means the key exists in both
			// source and destination with different values (a conflict).
			if userConflictOpt != nil {
				switch userConflictOpt.Opt {
				case tree.CONFLICT_FAIL:
					return moerr.NewDataBranchConflictNoCtxf(
						"%s %s and %s %s on pk(%v) with different values",
						tblStuff.tarRel.GetTableName(), diffInsert,
						tblStuff.baseRel.GetTableName(), diffInsert,
						pkKey,
					)
				case tree.CONFLICT_SKIP:
					skipSet[pkKey] = struct{}{}
					continue // do not apply the DELETE
				case tree.CONFLICT_ACCEPT:
					if acceptedDirectUpdateKeys != nil && wrapped.hasReplacement {
						// The matching source row is applied by a direct key update.
						// Deferring the resolution avoids deleting a referenced row.
						acceptedDirectUpdateKeys[pkKey] = struct{}{}
						continue
					}
					// A source DELETE has no replacement row, so preserve the
					// destination deletion.
				}
			}
		}

		// For SKIP mode: skip target INSERTs for conflicting keys.
		if skipSet != nil {
			if _, skipped := skipSet[pkKey]; skipped {
				continue
			}
		}
		if acceptedDirectUpdateKeys != nil && wrapped.side == diffSideTarget && wrapped.kind == diffInsert {
			if _, accepted := acceptedDirectUpdateKeys[pkKey]; accepted {
				rowDirectUpdate = true
				delete(acceptedDirectUpdateKeys, pkKey)
			}
		}
		if rowDirectUpdate && wrapped.kind == diffDelete {
			continue
		}
		stageUpdate := dataBranchStagesUpdate(
			appender, rowDirectUpdate, wrapped.requiresNativeUpdate, wrapped.restoreMissing,
		)
		extraColIdxes := appender.extraColIdxesForRow(wrapped.kind)
		if stageUpdate {
			extraColIdxes = append(extraColIdxes, appender.deleteKeyColIdxes...)
		}

		if err = extractDataBranchApplyRow(
			ctx, ses, tblStuff, wrapped.batch, rowIdx, extraColIdxes, row,
			"data branch pick batch shape mismatch",
		); err != nil {
			return
		}
		if err = appendOrStageDataBranchApplyRow(
			ctx, ses, tblStuff, wrapped.kind, row, tmpValsBuffer, appender,
			rowDirectUpdate, stageUpdate, wrapped.restoreMissing,
		); err != nil {
			return
		}
	}

	return nil
}

// extractPKAsString serializes the PK column(s) of a batch row into a
// canonical string for map-based key matching.
func extractPKAsString(
	ses *Session,
	tblStuff tableStuff,
	bat *batch.Batch,
	rowIdx int,
) (string, error) {
	var buf bytes.Buffer

	for i, colIdx := range tblStuff.def.pkColIdxes {
		vec := bat.Vecs[colIdx]
		if vec.GetNulls().Contains(uint64(rowIdx)) {
			buf.WriteString("NULL")
		} else {
			val := extractPKVal(vec, rowIdx)
			if err := formatValIntoString(ses, val, tblStuff.def.colTypes[colIdx], &buf); err != nil {
				return "", err
			}
		}
		if i < len(tblStuff.def.pkColIdxes)-1 {
			buf.WriteByte(',')
		}
	}

	return buf.String(), nil
}

// extractPKVal extracts the Go value from a vector at the given row index.
func extractPKVal(vec *vector.Vector, rowIdx int) any {
	// typeswitch:partial vecf8/vecf4 cannot be primary key columns (rejected at DDL)
	switch vec.GetType().Oid {
	case types.T_json:
		return types.DecodeJson(vec.GetBytesAt(rowIdx))
	case types.T_datetime, types.T_timestamp, types.T_year, types.T_decimal64,
		types.T_decimal128, types.T_decimal256, types.T_time:
		return types.DecodeValue(vec.GetRawBytesAt(rowIdx), vec.GetType().Oid)
	case types.T_bool:
		return vector.GetFixedAtNoTypeCheck[bool](vec, rowIdx)
	case types.T_bit:
		return vector.GetFixedAtNoTypeCheck[uint64](vec, rowIdx)
	case types.T_int8:
		return vector.GetFixedAtNoTypeCheck[int8](vec, rowIdx)
	case types.T_int16:
		return vector.GetFixedAtNoTypeCheck[int16](vec, rowIdx)
	case types.T_int32:
		return vector.GetFixedAtNoTypeCheck[int32](vec, rowIdx)
	case types.T_int64:
		return vector.GetFixedAtNoTypeCheck[int64](vec, rowIdx)
	case types.T_uint8:
		return vector.GetFixedAtNoTypeCheck[uint8](vec, rowIdx)
	case types.T_uint16:
		return vector.GetFixedAtNoTypeCheck[uint16](vec, rowIdx)
	case types.T_uint32:
		return vector.GetFixedAtNoTypeCheck[uint32](vec, rowIdx)
	case types.T_uint64:
		return vector.GetFixedAtNoTypeCheck[uint64](vec, rowIdx)
	case types.T_float32:
		return vector.GetFixedAtNoTypeCheck[float32](vec, rowIdx)
	case types.T_float64:
		return vector.GetFixedAtNoTypeCheck[float64](vec, rowIdx)
	case types.T_date:
		return vector.GetFixedAtNoTypeCheck[types.Date](vec, rowIdx)
	case types.T_uuid:
		return vector.GetFixedAtNoTypeCheck[types.Uuid](vec, rowIdx)
	case types.T_enum:
		return vector.GetFixedAtNoTypeCheck[types.Enum](vec, rowIdx)
	case types.T_array_float32:
		return vector.GetArrayAt[float32](vec, rowIdx)
	case types.T_array_float64:
		return vector.GetArrayAt[float64](vec, rowIdx)
	case types.T_array_bf16:
		return vector.GetArrayAt[types.BF16](vec, rowIdx)
	case types.T_array_float16:
		return vector.GetArrayAt[types.Float16](vec, rowIdx)
	case types.T_array_int8:
		return vector.GetArrayAt[int8](vec, rowIdx)
	case types.T_array_uint8:
		return vector.GetArrayAt[uint8](vec, rowIdx)
	default:
		return vec.GetBytesAt(rowIdx)
	}
}

// materializePickKeysAndFilter is the unified entry point for PICK key
// materialization.  It produces two outputs:
//
//   - pickKeyHashmap: BranchHashmap storing all PK values for O(1) batch-level
//     filtering inside buildHashmapForTable.  Memory-controlled via the
//     allocator + spill-to-disk mechanism of BranchHashmap.
//   - pkFilter: engine.PKFilter containing multi-segment ZoneMap ranges for
//     object/block pruning inside logtailreplay/change_handle.go.  Nil when
//     segments cannot be built (composite PK, exotic types, etc).
//
// Both literal KEYS and subquery KEYS converge on the same pipeline:
//
//  1. Build a sorted typed Vec of PK values
//  2. PutByVectors into pickKeyHashmap
//  3. Iterate sorted Vec through segmentBuilder → ZoneMap segments
//
// For subquery KEYS, the subquery is stored in a temp table and read back
// via ORDER BY for globally sorted streaming.
//
// For composite PK (__mo_cpkey_col), literal tuples are encoded via the
// serial() function and segment construction IS enabled — the encoded bytes
// are lexicographically sortable by design.
func materializePickKeysAndFilter(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.DataBranchPick,
	tblStuff tableStuff,
) (pickKeyHashmap databranchutils.BranchHashmap, pkFilter *engine.PKFilter, err error) {
	if stmt.Keys == nil {
		return nil, nil, moerr.NewInvalidInputNoCtx("DATA BRANCH PICK requires a KEYS clause")
	}

	// Create the pick key hashmap with the shared allocator.
	pickKeyHashmap, err = databranchutils.NewBranchHashmap(
		databranchutils.WithBranchHashmapAllocator(tblStuff.hashmapAllocator),
	)
	if err != nil {
		return nil, nil, err
	}

	// Segment construction works for single-column PK and composite PK
	// (__mo_cpkey_col is lexicographically sortable). Only fake PK is excluded.
	canBuildSegments := tblStuff.def.pkKind != fakeKind

	switch stmt.Keys.Type {
	case tree.PickKeysValues:
		pkFilter, err = materializeValuesUnified(ses, stmt, tblStuff, canBuildSegments, pickKeyHashmap)
	case tree.PickKeysSubquery:
		pkFilter, err = materializeSubqueryUnified(ctx, ses, bh, stmt, tblStuff, canBuildSegments, pickKeyHashmap)
	default:
		err = moerr.NewInvalidInputNoCtxf("unsupported KEYS type: %d", stmt.Keys.Type)
	}
	if err != nil {
		pickKeyHashmap.Close()
		return nil, nil, err
	}
	return pickKeyHashmap, pkFilter, nil
}

// materializeValuesUnified processes literal KEYS (e.g. KEYS (1, 2, 3)):
//
//  1. Parse AST expressions → typed Vec (via appendExprToVec)
//  2. Sort Vec
//  3. PutByVectors into pickKeyHashmap
//  4. Iterate sorted Vec → segmentBuilder → ZoneMap segments
//
// If any expression cannot be converted to a typed value, segment
// construction is abandoned (graceful degradation — hashmap still works).
func materializeValuesUnified(
	ses *Session,
	stmt *tree.DataBranchPick,
	tblStuff tableStuff,
	canBuildSegments bool,
	pickKeyHashmap databranchutils.BranchHashmap,
) (pkFilter *engine.PKFilter, err error) {
	mp := ses.proc.Mp()
	pkType := tblStuff.def.colTypes[tblStuff.def.pkColIdx]

	if tblStuff.def.pkKind == compositeKind {
		return materializeCompositeValuesUnified(ses, stmt, tblStuff, canBuildSegments, pickKeyHashmap)
	}

	// Single-column PK: validate that KEYS expressions are scalar, not tuples.
	for _, expr := range stmt.Keys.KeyExprs {
		if _, isTuple := expr.(*tree.Tuple); isTuple {
			return nil, moerr.NewInvalidInputNoCtx(
				"KEYS contains tuples but table has a single-column primary key; use scalar values")
		}
	}

	// Build a typed Vec from AST expressions.
	vec := vector.NewVec(pkType, mp)
	for _, expr := range stmt.Keys.KeyExprs {
		if appendErr := appendPickKeyExpr(
			vec, expr, pkType, pickEnumDefinition(tblStuff, tblStuff.def.pkColIdx), ses.GetTimeZone(), mp, ses.proc.GetPrepareParams(), ses.proc); appendErr != nil {
			vec.Free(mp)
			return nil, appendErr
		}
	}

	if vec.Length() == 0 {
		vec.Free(mp)
		return nil, nil
	}

	// Sort for segment construction (and deterministic hashmap ordering).
	if err := vec.InplaceSort(mp); err != nil {
		vec.Free(mp)
		return nil, err
	}

	// Put all PK values into the hashmap.  keyCols=[0] because the Vec has
	// exactly one column (the PK).
	if err = pickKeyHashmap.PutByVectors([]*vector.Vector{vec}, []int{0}); err != nil {
		vec.Free(mp)
		return nil, err
	}

	// Build ZoneMap segments from the sorted Vec.
	if canBuildSegments {
		pkFilter = buildPKFilterFromVec(vec, pkType, tblStuff.def.pkSeqnum)
		if pkFilter != nil {
			pkFilter.ObjectZMIsPK = tblStuff.def.pkIsSortKey
		}
	}
	vec.Free(mp)
	return pkFilter, nil
}

// materializeCompositeValuesUnified handles literal KEYS for composite PKs.
// Each key expression must be a tuple matching the PK column count.
// Tuples are encoded into __mo_cpkey_col format via the serial() function.
func materializeCompositeValuesUnified(
	ses *Session,
	stmt *tree.DataBranchPick,
	tblStuff tableStuff,
	canBuildSegments bool,
	pickKeyHashmap databranchutils.BranchHashmap,
) (pkFilter *engine.PKFilter, err error) {
	mp := ses.proc.Mp()
	pkColIdxes := tblStuff.def.pkColIdxes
	nPKCols := len(pkColIdxes)

	// Build one component vector per PK column.
	compVecs := make([]*vector.Vector, nPKCols)
	for i, colIdx := range pkColIdxes {
		compVecs[i] = vector.NewVec(tblStuff.def.colTypes[colIdx], mp)
	}
	defer func() {
		for _, v := range compVecs {
			v.Free(mp)
		}
	}()

	for _, expr := range stmt.Keys.KeyExprs {
		tup, ok := expr.(*tree.Tuple)
		if !ok {
			return nil, moerr.NewInvalidInputNoCtxf(
				"KEYS expression must be a tuple for composite primary key (expected %d columns)", nPKCols)
		}
		if len(tup.Exprs) != nPKCols {
			return nil, moerr.NewInvalidInputNoCtxf(
				"KEYS tuple has %d elements but composite primary key has %d columns",
				len(tup.Exprs), nPKCols)
		}
		for i, elem := range tup.Exprs {
			colType := tblStuff.def.colTypes[pkColIdxes[i]]
			if appendErr := appendPickKeyExpr(
				compVecs[i], elem, colType, pickEnumDefinition(tblStuff, pkColIdxes[i]), ses.GetTimeZone(), mp, ses.proc.GetPrepareParams(), ses.proc); appendErr != nil {
				return nil, appendErr
			}
		}
	}

	if compVecs[0].Length() == 0 {
		return nil, nil
	}

	// Encode component vectors into __mo_cpkey_col via serial().
	encodedVec, encErr := function.RunFunctionDirectly(
		ses.proc, function.SerialFunctionEncodeID, compVecs, compVecs[0].Length())
	if encErr != nil {
		return nil, moerr.NewInternalErrorNoCtxf("failed to encode composite keys: %v", encErr)
	}
	defer encodedVec.Free(mp)
	pkType := tblStuff.def.colTypes[tblStuff.def.pkColIdx]
	// serial() is an opaque-binary expression, while an upgraded table may
	// still expose the legacy zero identity on its persisted composite-key
	// column. Match the table's physical key type before initializing/probing
	// the hashmap; the encoded bytes themselves are identical.
	*encodedVec.GetType() = pkType

	// Sort the encoded vector (lexicographic order preserves composite key ordering).
	if err := encodedVec.InplaceSort(mp); err != nil {
		return nil, err
	}

	// Put into hashmap.
	if err = pickKeyHashmap.PutByVectors([]*vector.Vector{encodedVec}, []int{0}); err != nil {
		return nil, err
	}

	// Build ZoneMap segments.
	if canBuildSegments {
		pkFilter = buildPKFilterFromVec(encodedVec, pkType, tblStuff.def.pkSeqnum)
		if pkFilter != nil {
			pkFilter.ObjectZMIsPK = tblStuff.def.pkIsSortKey
		}
	}
	return pkFilter, nil
}

func formatPickKeyVectorValueAsString(ses *Session, vec *vector.Vector, rowIdx int) (string, error) {
	switch vec.GetType().Oid {
	case types.T_bool:
		if vector.GetFixedAtNoTypeCheck[bool](vec, rowIdx) {
			return "1", nil
		}
		return "0", nil
	case types.T_bit:
		return strconv.FormatUint(vector.GetFixedAtNoTypeCheck[uint64](vec, rowIdx), 10), nil
	case types.T_int8:
		return strconv.FormatInt(int64(vector.GetFixedAtNoTypeCheck[int8](vec, rowIdx)), 10), nil
	case types.T_int16:
		return strconv.FormatInt(int64(vector.GetFixedAtNoTypeCheck[int16](vec, rowIdx)), 10), nil
	case types.T_int32:
		return strconv.FormatInt(int64(vector.GetFixedAtNoTypeCheck[int32](vec, rowIdx)), 10), nil
	case types.T_int64:
		return strconv.FormatInt(vector.GetFixedAtNoTypeCheck[int64](vec, rowIdx), 10), nil
	case types.T_uint8:
		return strconv.FormatUint(uint64(vector.GetFixedAtNoTypeCheck[uint8](vec, rowIdx)), 10), nil
	case types.T_uint16:
		return strconv.FormatUint(uint64(vector.GetFixedAtNoTypeCheck[uint16](vec, rowIdx)), 10), nil
	case types.T_uint32:
		return strconv.FormatUint(uint64(vector.GetFixedAtNoTypeCheck[uint32](vec, rowIdx)), 10), nil
	case types.T_uint64:
		return strconv.FormatUint(vector.GetFixedAtNoTypeCheck[uint64](vec, rowIdx), 10), nil
	case types.T_float32:
		return strconv.FormatFloat(float64(vector.GetFixedAtNoTypeCheck[float32](vec, rowIdx)), 'g', -1, 32), nil
	case types.T_float64:
		return strconv.FormatFloat(vector.GetFixedAtNoTypeCheck[float64](vec, rowIdx), 'g', -1, 64), nil
	case types.T_char, types.T_varchar, types.T_text, types.T_blob, types.T_binary, types.T_varbinary:
		return string(vec.GetBytesAt(rowIdx)), nil
	case types.T_decimal64:
		return vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, rowIdx).Format(vec.GetType().Scale), nil
	case types.T_decimal128:
		return vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, rowIdx).Format(vec.GetType().Scale), nil
	case types.T_decimal256:
		return vector.GetFixedAtNoTypeCheck[types.Decimal256](vec, rowIdx).Format(vec.GetType().Scale), nil
	case types.T_year:
		return vector.GetFixedAtNoTypeCheck[types.MoYear](vec, rowIdx).String(), nil
	case types.T_date:
		return vector.GetFixedAtNoTypeCheck[types.Date](vec, rowIdx).String(), nil
	case types.T_datetime:
		return vector.GetFixedAtNoTypeCheck[types.Datetime](vec, rowIdx).String(), nil
	case types.T_timestamp:
		return vector.GetFixedAtNoTypeCheck[types.Timestamp](vec, rowIdx).String2(ses.GetTimeZone(), vec.GetType().Scale), nil
	case types.T_time:
		return vector.GetFixedAtNoTypeCheck[types.Time](vec, rowIdx).String(), nil
	case types.T_uuid:
		return vector.GetFixedAtNoTypeCheck[types.Uuid](vec, rowIdx).String(), nil
	case types.T_enum:
		return strconv.FormatUint(uint64(vector.GetFixedAtNoTypeCheck[types.Enum](vec, rowIdx)), 10), nil
	default:
		return "", moerr.NewInvalidInputNoCtxf(
			"KEYS subquery column type %s is not supported for primary-key coercion",
			vec.GetType().Oid.String(),
		)
	}
}

func coercePickKeyVectorToType(
	ses *Session,
	srcVec *vector.Vector,
	dstType types.Type,
	mp *mpool.MPool,
) (*vector.Vector, bool, error) {
	if srcVec == nil {
		return nil, false, moerr.NewInvalidInputNoCtx("KEYS subquery returned a nil vector")
	}
	if srcVec.GetNulls() != nil && !srcVec.GetNulls().IsEmpty() {
		for rowIdx := 0; rowIdx < srcVec.Length(); rowIdx++ {
			if srcVec.GetNulls().Contains(uint64(rowIdx)) {
				return nil, false, moerr.NewInvalidInputNoCtx(
					"KEYS subquery returned NULL, but DATA BRANCH PICK primary keys cannot be NULL",
				)
			}
		}
	}
	if *srcVec.GetType() == dstType {
		return srcVec, false, nil
	}

	dstVec := vector.NewVec(dstType, mp)
	for rowIdx := 0; rowIdx < srcVec.Length(); rowIdx++ {
		s, err := formatPickKeyVectorValueAsString(ses, srcVec, rowIdx)
		if err != nil {
			dstVec.Free(mp)
			return nil, false, err
		}
		if err = appendNumericStringToVec(dstVec, s, dstType, ses.GetTimeZone(), mp); err != nil {
			dstVec.Free(mp)
			return nil, false, moerr.NewInvalidInputNoCtxf(
				"KEYS subquery column type %s cannot be converted to primary key type %s: %v",
				srcVec.GetType().String(), dstType.String(), err,
			)
		}
	}
	return dstVec, true, nil
}

// A physical ENUM type does not contain its member list. In particular, equal
// vector types do not prove that their ordinals name the same values.
func coercePickEnumKeyVector(ctx context.Context, ses *Session, src *vector.Vector, dst types.Type, definition string, source *pbplan.Type, mp *mpool.MPool) (*vector.Vector, bool, error) {
	if src == nil {
		return nil, false, moerr.NewInvalidInputNoCtx("KEYS subquery returned a nil vector")
	}
	if src.GetNulls() != nil && !src.GetNulls().IsEmpty() {
		return nil, false, moerr.NewInvalidInputNoCtx("KEYS subquery returned NULL, but DATA BRANCH PICK primary keys cannot be NULL")
	}
	target, err := types.DecodeEnumMembers(definition, dst.GetEnumEncoding())
	if err != nil {
		return nil, false, err
	}
	var members types.EnumMembers
	if src.GetType().Oid == types.T_enum {
		// Empty Enumvalues is ambiguous: it can describe ENUM('') or an
		// enum-valued function with no declared domain. Require an explicit cast
		// until the source expression carries authoritative domain provenance.
		if source == nil || types.T(source.Id) != types.T_enum || source.Enumvalues == "" || source.EnumCollation != src.GetType().GetEnumCollation() {
			return nil, false, moerr.NewInvalidInputNoCtx("KEYS subquery ENUM domain is unavailable; cast the key to CHAR or an ordinal explicitly")
		}
		if source.Enumvalues == definition && source.EnumCollation == dst.GetEnumCollation() && *src.GetType() == dst {
			return src, false, nil
		}
		members, err = types.EnumMembersFromPlan(*source)
		if err != nil {
			return nil, false, err
		}
	}
	result := vector.NewVec(dst, mp)
	for i := 0; i < src.Length(); i++ {
		var value types.Enum
		var err error
		switch src.GetType().Oid {
		case types.T_enum:
			ordinal := vector.GetFixedAtNoTypeCheck[types.Enum](src, i)
			if ordinal != 0 {
				if int(ordinal) > len(members) {
					result.Free(mp)
					return nil, false, moerr.NewInvalidInputNoCtx("KEYS subquery contains an invalid ENUM ordinal")
				}
				value, err = target.ParseStrict(ctx, members[int(ordinal)-1], dst.GetEnumCollation())
			}
		case types.T_char, types.T_varchar, types.T_text, types.T_blob, types.T_binary, types.T_varbinary:
			value, err = target.ParseStrict(ctx, string(src.GetBytesAt(i)), dst.GetEnumCollation())
		default:
			var text string
			text, err = formatPickKeyVectorValueAsString(ses, src, i)
			if err == nil {
				var ordinal uint64
				ordinal, err = strconv.ParseUint(text, 10, 16)
				value = types.Enum(ordinal)
			}
		}
		if err == nil {
			err = vector.AppendFixed(result, value, false, mp)
		}
		if err != nil {
			result.Free(mp)
			return nil, false, moerr.NewInvalidInputNoCtxf("KEYS subquery cannot be converted to ENUM primary key: %v", err)
		}
	}
	return result, true, nil
}

// A bare ENUM projection is presented as text by the query executor. That
// presentation maps both error ordinal 0 and the legal empty member to the
// same bytes. If those bytes are a valid destination member, accepting the
// projection could pick a different physical primary key. Require an explicit
// conversion, which also records whether the caller wants ordinals or text.
func validatePickEnumSubquery(query *pbplan.Query, tbl tableStuff) error {
	if query == nil {
		return nil
	}
	step := int(query.MainOutputStep())
	if step < 0 || step >= len(query.Steps) {
		return nil
	}
	rootID := query.Steps[step]
	if rootID < 0 || int(rootID) >= len(query.Nodes) || query.Nodes[rootID] == nil {
		return nil
	}
	output := query.Nodes[rootID].ProjectList
	pkColIdxes := tbl.def.pkColIdxes
	if len(pkColIdxes) == 0 && tbl.def.pkColIdx >= 0 {
		pkColIdxes = []int{tbl.def.pkColIdx}
	}
	for outputPos, idx := range pkColIdxes {
		if outputPos >= len(output) || idx < 0 || idx >= len(tbl.def.colTypes) || tbl.def.colTypes[idx].Oid != types.T_enum {
			continue
		}
		members, err := types.DecodeEnumMembers(pickEnumDefinition(tbl, idx), tbl.def.colTypes[idx].GetEnumEncoding())
		if err != nil {
			return err
		}
		ordinal, truncated, err := members.Assign("", tbl.def.colTypes[idx].GetEnumCollation())
		if err != nil {
			return err
		}
		if truncated || ordinal == 0 || !pickEnumOutputHasAmbiguousDisplay(query, rootID, outputPos) {
			continue
		}
		if output[outputPos] != nil && types.T(output[outputPos].Typ.Id) == types.T_enum {
			return moerr.NewInvalidInputNoCtx("KEYS subquery ENUM domain is unavailable; CAST the original key AS UNSIGNED or CHAR before projecting it")
		}
		return moerr.NewInvalidInputNoCtx("KEYS subquery presents ENUM values as text and cannot distinguish ordinal 0 from an empty member; CAST the original key AS UNSIGNED or CHAR before projecting it")
	}
	return nil
}

type pickEnumOutputSlot struct {
	nodeID int32
	colPos int
}

// Each dependent invocation has its own captured inputs, evaluated in the caller's node.
type pickEnumLineage struct {
	query    *pbplan.Query
	visited  map[pickEnumOutputSlot]bool
	caller   *pickEnumLineage
	callNode int32
	call     *pbplan.DependentExpr
}

func pickEnumOutputHasAmbiguousDisplay(query *pbplan.Query, nodeID int32, colPos int) bool {
	walk := pickEnumLineage{query: query, visited: make(map[pickEnumOutputSlot]bool)}
	return walk.output(nodeID, colPos)
}

func (w *pickEnumLineage) output(nodeID int32, colPos int) bool {
	query, visited := w.query, w.visited
	slot := pickEnumOutputSlot{nodeID: nodeID, colPos: colPos}
	if visited[slot] || query == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || query.Nodes[nodeID] == nil {
		return false
	}
	visited[slot] = true
	node := query.Nodes[nodeID]
	switch node.NodeType {
	case pbplan.Node_UNION, pbplan.Node_UNION_ALL:
		// Set-operation output slots are aligned across both row-producing arms.
		for _, childID := range node.Children {
			if w.output(childID, colPos) {
				return true
			}
		}
		return false
	case pbplan.Node_INTERSECT, pbplan.Node_INTERSECT_ALL, pbplan.Node_MINUS, pbplan.Node_MINUS_ALL:
		// These operators return the left row image. The right side decides
		// membership but cannot change the returned ENUM representation.
		return len(node.Children) != 0 && w.output(node.Children[0], colPos)
	case pbplan.Node_SINK_SCAN:
		if colPos < 0 || colPos >= len(node.ProjectList) || node.ProjectList[colPos] == nil {
			return false
		}
		expr := node.ProjectList[colPos]
		if types.T(expr.Typ.Id) == types.T_enum {
			return true
		}
		if fn := expr.GetF(); fn != nil && fn.Func != nil && !fn.SyntaxExplicitCast &&
			int32(fn.Func.Obj>>32) == function.CAST_INDEX_TO_VALUE && len(fn.Args) >= 2 &&
			fn.Args[1] != nil && types.T(fn.Args[1].Typ.Id) == types.T_enum {
			return true
		}
		col := expr.GetCol()
		if col == nil || col.RelPos != 0 || col.ColPos < 0 {
			return false
		}
		for _, sourceStep := range node.SourceStep {
			if sourceStep >= 0 && int(sourceStep) < len(query.Steps) &&
				w.output(query.Steps[sourceStep], int(col.ColPos)) {
				return true
			}
		}
		return false
	case pbplan.Node_RECURSIVE_SCAN, pbplan.Node_RECURSIVE_CTE:
		// Recursive operators publish columns in the declared CTE order. Their
		// recursive seed/member layouts are aligned by output ordinal, unlike a
		// pruned materialized SINK_SCAN reader.
		if colPos >= 0 && colPos < len(node.ProjectList) {
			expr := node.ProjectList[colPos]
			if expr == nil {
				return false
			}
			if types.T(expr.Typ.Id) == types.T_enum {
				return true
			}
			if fn := expr.GetF(); fn != nil && fn.Func != nil && !fn.SyntaxExplicitCast &&
				int32(fn.Func.Obj>>32) == function.CAST_INDEX_TO_VALUE && len(fn.Args) >= 2 &&
				fn.Args[1] != nil && types.T(fn.Args[1].Typ.Id) == types.T_enum {
				return true
			}
		}
		for _, sourceStep := range node.SourceStep {
			if sourceStep >= 0 && int(sourceStep) < len(query.Steps) &&
				w.output(query.Steps[sourceStep], colPos) {
				return true
			}
		}
		return false
	}
	if len(node.ProjectList) == 0 &&
		(node.NodeType == pbplan.Node_TABLE_SCAN || node.NodeType == pbplan.Node_INDEX_SEARCH_SCAN || node.NodeType == pbplan.Node_MATERIAL_SCAN) &&
		node.TableDef != nil && colPos >= 0 && colPos < len(node.TableDef.Cols) &&
		node.TableDef.Cols[colPos] != nil && types.T(node.TableDef.Cols[colPos].Typ.Id) == types.T_enum {
		return true
	}
	if colPos < 0 || colPos >= len(node.ProjectList) {
		return false
	}
	return w.expression(nodeID, node.ProjectList[colPos])
}

func (w *pickEnumLineage) expression(nodeID int32, expr *pbplan.Expr) bool {
	query := w.query
	if query == nil || expr == nil || nodeID < 0 || int(nodeID) >= len(query.Nodes) || query.Nodes[nodeID] == nil {
		return false
	}
	if types.T(expr.Typ.Id) == types.T_enum {
		return true
	}
	if capture := expr.GetSlot(); capture != nil {
		if w.caller == nil || w.call == nil || capture.ProgramId != w.call.ProgramId || int(capture.Ordinal) >= len(w.call.Inputs) {
			return true
		}
		return w.caller.expression(w.callNode, w.call.Inputs[capture.Ordinal])
	}
	if fn := expr.GetF(); fn != nil && fn.Func != nil {
		if fn.SyntaxExplicitCast {
			return false
		}
		if int32(fn.Func.Obj>>32) == function.CAST_INDEX_TO_VALUE && len(fn.Args) >= 2 &&
			fn.Args[1] != nil && types.T(fn.Args[1].Typ.Id) == types.T_enum {
			return true
		}
		// Text functions preserve the source label as user-visible data. Follow
		// only their value arguments so predicates and join keys cannot taint an
		// unrelated numeric key output.
		if !types.T(expr.Typ.Id).IsMySQLString() {
			return false
		}
		args := fn.Args
		if id := int32(fn.Func.Obj >> 32); (id == function.MAX_BY || id == function.MAX_BY_NON_NULL) && len(args) > 0 {
			args = args[:1]
		}
		for _, arg := range args {
			if w.expression(nodeID, arg) {
				return true
			}
		}
		return false
	}
	if dependent := expr.GetDependent(); dependent != nil {
		if dependent.Reducer != pbplan.SubqueryRef_SCALAR || dependent.Comparison != nil ||
			query.Correlation == nil || dependent.ProgramId == 0 ||
			int(dependent.ProgramId) > len(query.Correlation.Programs) {
			return false
		}
		program := query.Correlation.Programs[dependent.ProgramId-1]
		if program == nil || len(program.OutputTypes) == 0 {
			return false
		}
		// A scalar dependent call publishes output slot 0 from its registered
		// program. Follow that executable projection so ENUM's implicit display
		// cast cannot hide the ordinal-0/empty-member ambiguity.
		for parent := w; parent != nil; parent = parent.caller {
			if parent.call != nil && parent.call.ProgramId == dependent.ProgramId {
				return true
			}
		}
		nested := pickEnumLineage{query: query, visited: make(map[pickEnumOutputSlot]bool), caller: w, callNode: nodeID, call: dependent}
		return nested.output(program.RootNode, 0)
	}
	col := expr.GetCol()
	if col == nil {
		return false
	}
	node := query.Nodes[nodeID]
	if node.NodeType == pbplan.Node_AGG || node.NodeType == pbplan.Node_SAMPLE {
		switch col.RelPos {
		case 0:
			if node.NodeType == pbplan.Node_SAMPLE {
				pos := int(col.ColPos) - len(node.GroupBy) - len(node.AggList)
				return pos >= 0 && len(node.Children) == 1 && w.output(node.Children[0], pos)
			}
		case -2:
			aggPos := int(col.ColPos) - len(node.GroupBy)
			if aggPos >= 0 && aggPos < len(node.AggList) {
				return w.expression(nodeID, node.AggList[aggPos])
			}
			return false
		case -1:
			if col.ColPos >= 0 && int(col.ColPos) < len(node.GroupBy) {
				return w.expression(nodeID, node.GroupBy[col.ColPos])
			}
			return false
		}
	}
	if col.RelPos < 0 || int(col.RelPos) >= len(node.Children) || col.ColPos < 0 {
		return false
	}
	return w.output(node.Children[col.RelPos], int(col.ColPos))
}

// materializeSubqueryUnified handles KEYS (SELECT ...):
//
//  1. Execute the user's subquery via runSql streaming
//  2. For single PK: stream results directly into hashmap + segmentBuilder
//  3. For composite PK: validate column count, encode via serial() → __mo_cpkey_col
//  4. Finalize segments
//
// The ORDER BY ensures globally sorted streaming, which the segmentBuilder
// requires.  Streaming avoids buffering the entire result set in memory.
func materializeSubqueryUnified(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.DataBranchPick,
	tblStuff tableStuff,
	canBuildSegments bool,
	pickKeyHashmap databranchutils.BranchHashmap,
) (pkFilter *engine.PKFilter, err error) {
	if stmt.Keys.Select == nil {
		return nil, moerr.NewInvalidInputNoCtx("KEYS subquery is nil")
	}
	isComposite := tblStuff.def.pkKind == compositeKind
	nPKCols := len(tblStuff.def.pkColIdxes)

	// Compose the subquery SQL: wrap the user's SELECT with ORDER BY for
	// streaming sorted results.  For composite PKs we ORDER BY all component
	// columns so that serial()-encoded keys arrive in ascending byte order.
	fmtCtx := tree.NewFmtCtx(dialect.MYSQL, tree.WithSingleQuoteString())
	stmt.Keys.Select.Format(fmtCtx)
	subquerySQL := fmtCtx.String()

	var orderCols string
	if isComposite {
		parts := make([]string, nPKCols)
		for i := range parts {
			parts[i] = strconv.Itoa(i + 1)
		}
		orderCols = strings.Join(parts, ", ")
	} else {
		orderCols = "1"
	}
	orderSQL := fmt.Sprintf("SELECT * FROM (%s) AS __mo_pick_sub ORDER BY %s", subquerySQL, orderCols)
	// The execution wrapper may insert additional ENUM-to-text projections,
	// including around an enum-valued scalar expression. Inspect the very SQL
	// that runSql will execute, not only the user's unwrapped subquery.
	orderedStmt, err := parsers.ParseOne(ctx, dialect.MYSQL, orderSQL, 1)
	if err != nil {
		return nil, err
	}
	orderedPlan, err := buildPlanWithAuthorization(ctx, ses, ses.GetTxnCompileCtx(), orderedStmt, nil)
	if err != nil {
		return nil, err
	}
	if tblStuff.def.pkColIdx < 0 || tblStuff.def.pkColIdx >= len(tblStuff.def.colTypes) {
		return nil, moerr.NewInternalErrorNoCtx("DATA BRANCH PICK primary key type is unavailable")
	}
	pkType := tblStuff.def.colTypes[tblStuff.def.pkColIdx]
	orderedQuery := orderedPlan.GetQuery()
	subqueryCols := 0
	if orderedQuery != nil {
		subqueryCols = len(orderedQuery.GetHeadings())
	}
	if isComposite {
		if subqueryCols != nPKCols {
			return nil, moerr.NewInvalidInputNoCtxf("KEYS subquery returns %d columns but composite primary key has %d columns", subqueryCols, nPKCols)
		}
	} else if subqueryCols != 1 {
		return nil, moerr.NewInvalidInputNoCtxf("KEYS subquery returns %d columns but table has a single-column primary key", subqueryCols)
	}
	if err := validatePickEnumSubquery(orderedQuery, tblStuff); err != nil {
		return nil, err
	}
	var projectList []*pbplan.Expr
	if orderedQuery != nil {
		step := int(orderedQuery.MainOutputStep())
		if step >= 0 && step < len(orderedQuery.Steps) {
			node := int(orderedQuery.Steps[step])
			if node >= 0 && node < len(orderedQuery.Nodes) && orderedQuery.Nodes[node] != nil {
				projectList = orderedQuery.Nodes[node].ProjectList
			}
		}
	}
	sourceType := func(index int) *pbplan.Type {
		if index < 0 || index >= len(projectList) || projectList[index] == nil {
			return nil
		}
		return &projectList[index].Typ
	}

	var sb *segmentBuilder
	if canBuildSegments {
		sb = newSegmentBuilder(pkType)
	}

	streamChan := make(chan executor.Result, runtime.NumCPU())
	errChan := make(chan error, 1)
	subqueryCtx := compile.AttachInternalExecutorSession(ctx, ses)
	subqueryCtx = compile.AttachInternalExecutorPrivilegeCheck(subqueryCtx)
	subqueryCtx, cancelSubquery := context.WithCancel(subqueryCtx)

	// Launch the streaming SQL in a goroutine.
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(streamChan)
		defer close(errChan)
		if _, err2 := runSql(subqueryCtx, ses, bh, orderSQL, streamChan, errChan); err2 != nil {
			select {
			case errChan <- err2:
			default:
			}
		}
	}()

	// Ensure the goroutine finishes before we return so that
	// callers can safely close bh without a data race on the
	// underlying session.
	defer func() {
		cancelSubquery()
		// Drain errChan to unblock the executor's double-send on
		// context cancellation (sql_executor.go sends to err_chan
		// in the callback AND after c.Run, with buffer=1).
		go func() {
			for range errChan {
			}
		}()
		for res := range streamChan {
			res.Close()
		}
		<-done
	}()

	mp := ses.proc.Mp()

	// Consume streamed batches.
	streamOpen, errOpen := true, true
	for streamOpen || errOpen {
		select {
		case <-ctx.Done():
			err = ctx.Err()
			return nil, err

		case e, ok := <-errChan:
			if !ok {
				errOpen = false
				continue
			}
			return nil, moerr.NewInternalErrorNoCtxf("KEYS subquery streaming error: %v", e)

		case sqlRet, ok := <-streamChan:
			if !ok {
				streamOpen = false
				continue
			}
			for _, bat := range sqlRet.Batches {
				if bat == nil || bat.VectorCount() == 0 || bat.RowCount() == 0 {
					continue
				}

				// Validate column count for composite PK.
				if isComposite {
					if bat.VectorCount() != nPKCols {
						sqlRet.Close()
						return nil, moerr.NewInvalidInputNoCtxf(
							"KEYS subquery returns %d columns but composite primary key has %d columns",
							bat.VectorCount(), nPKCols)
					}
				} else if bat.VectorCount() != 1 {
					sqlRet.Close()
					return nil, moerr.NewInvalidInputNoCtxf(
						"KEYS subquery returns %d columns but table has a single-column primary key",
						bat.VectorCount())
				}

				var (
					pkVec   *vector.Vector
					ownedPK bool
				)
				if isComposite {
					// Coerce component columns to the exact PK types before
					// serial() so BranchHashmap probing uses the same key types
					// as the source table batches.
					compVecs := make([]*vector.Vector, nPKCols)
					ownedCompVecs := make([]bool, nPKCols)
					for i := 0; i < nPKCols; i++ {
						idx := tblStuff.def.pkColIdxes[i]
						colType := tblStuff.def.colTypes[idx]
						if colType.Oid == types.T_enum {
							compVecs[i], ownedCompVecs[i], err = coercePickEnumKeyVector(ctx, ses, bat.Vecs[i], colType, pickEnumDefinition(tblStuff, idx), sourceType(i), mp)
						} else {
							compVecs[i], ownedCompVecs[i], err = coercePickKeyVectorToType(ses, bat.Vecs[i], colType, mp)
						}
						if ownedCompVecs[i] {
							// ORDER BY the source values need not order the converted keys.
							sb = nil
						}
						if err != nil {
							sqlRet.Close()
							for j, owned := range ownedCompVecs {
								if owned && compVecs[j] != nil {
									compVecs[j].Free(mp)
								}
							}
							return nil, err
						}
					}
					pkVec, err = function.RunFunctionDirectly(
						ses.proc, function.SerialFunctionEncodeID, compVecs, bat.RowCount())
					for i, owned := range ownedCompVecs {
						if owned && compVecs[i] != nil {
							compVecs[i].Free(mp)
						}
					}
					if err != nil {
						sqlRet.Close()
						return nil, moerr.NewInternalErrorNoCtxf("failed to encode composite keys: %v", err)
					}
					*pkVec.GetType() = pkType
					ownedPK = true
				} else {
					if pkType.Oid == types.T_enum {
						pkVec, ownedPK, err = coercePickEnumKeyVector(ctx, ses, bat.Vecs[0], pkType, pickEnumDefinition(tblStuff, tblStuff.def.pkColIdx), sourceType(0), mp)
					} else {
						pkVec, ownedPK, err = coercePickKeyVectorToType(ses, bat.Vecs[0], pkType, mp)
					}
					if ownedPK {
						sb = nil
					}
					if err != nil {
						sqlRet.Close()
						return nil, err
					}
				}

				// Put into hashmap.
				if putErr := pickKeyHashmap.PutByVectors(
					[]*vector.Vector{pkVec}, []int{0},
				); putErr != nil {
					if ownedPK {
						pkVec.Free(mp)
					}
					sqlRet.Close()
					return nil, putErr
				}

				// Feed segmentBuilder (data arrives sorted from ORDER BY).
				if sb != nil {
					for i := 0; i < pkVec.Length(); i++ {
						sb.observe(pkVec.GetRawBytesAt(i))
					}
				}
				if ownedPK {
					pkVec.Free(mp)
				}
			}
			sqlRet.Close()
		}
	}

	// Finalize ZoneMap segments.
	if sb != nil {
		segments := sb.finalize()
		if len(segments) > 0 {
			pkFilter = &engine.PKFilter{
				Segments:      segments,
				PrimarySeqnum: tblStuff.def.pkSeqnum,
				ObjectZMIsPK:  tblStuff.def.pkIsSortKey,
			}
		}
	}

	return pkFilter, nil
}

// buildPKFilterFromVec iterates a pre-sorted vector through the segmentBuilder
// and returns a PKFilter.  Returns nil if the vector produces no segments.
// Does NOT free the vector — the caller is responsible.
func buildPKFilterFromVec(vec *vector.Vector, pkType types.Type, pkSeqnum int) *engine.PKFilter {
	if vec == nil || vec.Length() == 0 {
		return nil
	}
	segments := buildSegmentsFromSortedVec(vec, pkType)
	if len(segments) == 0 {
		return nil
	}
	return &engine.PKFilter{
		Segments:      segments,
		PrimarySeqnum: pkSeqnum,
	}
}

func unescapeMySQLString(s string) string {
	if strings.IndexByte(s, '\\') < 0 && !strings.Contains(s, "''") {
		return s
	}
	buf := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			i++
			switch s[i] {
			case '0':
				buf = append(buf, 0)
			case 'b':
				buf = append(buf, '\b')
			case 'n':
				buf = append(buf, '\n')
			case 'r':
				buf = append(buf, '\r')
			case 't':
				buf = append(buf, '\t')
			case 'Z':
				buf = append(buf, 0x1a)
			default:
				buf = append(buf, s[i])
			}
			continue
		}
		if s[i] == '\'' && i+1 < len(s) && s[i+1] == '\'' {
			buf = append(buf, '\'')
			i++
			continue
		}
		buf = append(buf, s[i])
	}
	return string(buf)
}

// ---------------------------------------------------------------------------
// Segment builder: adaptive gap-based streaming segmentation
// ---------------------------------------------------------------------------
//
// The segment builder groups a stream of SORTED PK raw bytes into non-
// overlapping ZoneMap segments.  It is fed one PK at a time (via observe)
// and produces a compact [][]byte of 64-byte ZoneMap ranges (via finalize).
//
// Algorithm:
//
//  1. For numeric PKs — adaptive gap-based splitting.
//     Track a running segment [curMin, curMax] and a running gap average.
//     When the distance from curMax to the next PK exceeds
//     GAP_RATIO × (average gap so far), start a new segment.
//     This naturally clusters nearby values while splitting on
//     sparse regions.
//
//  2. For string PKs — count-based splitting.
//     Distance metrics for variable-length strings are unreliable, so
//     we simply cap each segment at MAX_SEGMENT_SIZE values.
//
//  3. Hard cap: every segment is capped at MAX_SEGMENT_SIZE values
//     regardless of PK type, preventing a single enormous ZoneMap that
//     spans the entire key space and provides no pruning benefit.
//
// Constants:
//   - maxSegmentSize (8192): hard cap on values per segment.
//   - minGapSample   (4):    minimum gap observations before adaptive
//     splitting activates (avoids splitting on noise).
//   - gapRatio       (5.0):  gap > gapRatio × avgGap triggers a split.

const (
	maxSegmentSize = 8192
	minGapSample   = 4
	gapRatio       = 5.0
)

type segmentBuilder struct {
	pkType types.Type

	// Current segment state.
	curMin   []byte // min PK raw bytes (owned copy)
	curMax   []byte // max PK raw bytes (owned copy)
	curCount int    // values in current segment

	// Gap statistics (numeric PKs only).
	gapSum    float64
	gapCount  int
	isNumeric bool

	// Completed segments.
	segments [][]byte
}

func newSegmentBuilder(pkType types.Type) *segmentBuilder {
	return &segmentBuilder{
		pkType:    pkType,
		isNumeric: isNumericType(pkType.Oid),
	}
}

// observe ingests one sorted PK value (raw bytes from vec.GetRawBytesAt).
// MUST be called in ascending sort order.
func (sb *segmentBuilder) observe(pkBytes []byte) {
	// Copy — the source vector's memory is not guaranteed stable after sort.
	pk := make([]byte, len(pkBytes))
	copy(pk, pkBytes)

	if sb.curMin == nil {
		// First value: start a new segment.
		sb.curMin = pk
		sb.curMax = pk
		sb.curCount = 1
		return
	}

	shouldSplit := false

	if sb.curCount >= maxSegmentSize {
		// Hard cap — prevents one segment spanning the entire key space.
		shouldSplit = true
	} else if sb.isNumeric && sb.gapCount >= minGapSample {
		// Adaptive gap-based split: the distance from curMax to this PK
		// is compared against GAP_RATIO × the running average gap.
		// A large gap indicates a sparse region between clusters.
		gap := numericGap(sb.curMax, pk, sb.pkType)
		avgGap := sb.gapSum / float64(sb.gapCount)
		if gap > gapRatio*avgGap {
			shouldSplit = true
		}
	}

	if shouldSplit {
		sb.flushSegment()
		sb.curMin = pk
		sb.curMax = pk
		sb.curCount = 1
		sb.gapSum = 0
		sb.gapCount = 0
		return
	}

	// Extend the current segment.
	if sb.isNumeric {
		gap := numericGap(sb.curMax, pk, sb.pkType)
		sb.gapSum += gap
		sb.gapCount++
	}
	sb.curMax = pk
	sb.curCount++
}

// flushSegment writes the current [curMin, curMax] range as a 64-byte ZM
// and appends it to the segments list.
func (sb *segmentBuilder) flushSegment() {
	if sb.curMin == nil {
		return
	}
	zm := index.NewZM(sb.pkType.Oid, sb.pkType.Scale)
	index.UpdateZM(zm, sb.curMin)
	index.UpdateZM(zm, sb.curMax)
	sb.segments = append(sb.segments, []byte(zm))
}

// finalize flushes any pending segment and returns the complete list.
func (sb *segmentBuilder) finalize() [][]byte {
	sb.flushSegment()
	return sb.segments
}

// buildSegmentsFromSortedVec iterates a pre-sorted vector of PK values and
// produces ZoneMap segments via the segmentBuilder.
func buildSegmentsFromSortedVec(vec *vector.Vector, pkType types.Type) [][]byte {
	n := vec.Length()
	if n == 0 {
		return nil
	}
	sb := newSegmentBuilder(pkType)
	for i := 0; i < n; i++ {
		sb.observe(vec.GetRawBytesAt(i))
	}
	return sb.finalize()
}

// numericGap computes |b − a| for two PK values encoded as raw bytes,
// returned as float64 for averaging in the gap heuristic.
func numericGap(a, b []byte, pkType types.Type) float64 {
	switch pkType.Oid {
	case types.T_int8:
		return math.Abs(float64(types.DecodeInt8(b)) - float64(types.DecodeInt8(a)))
	case types.T_int16:
		return math.Abs(float64(types.DecodeInt16(b)) - float64(types.DecodeInt16(a)))
	case types.T_int32:
		return math.Abs(float64(types.DecodeInt32(b)) - float64(types.DecodeInt32(a)))
	case types.T_int64:
		return math.Abs(float64(types.DecodeInt64(b)) - float64(types.DecodeInt64(a)))
	case types.T_uint8:
		va, vb := types.DecodeUint8(a), types.DecodeUint8(b)
		if vb >= va {
			return float64(vb - va)
		}
		return float64(va - vb)
	case types.T_uint16:
		va, vb := types.DecodeUint16(a), types.DecodeUint16(b)
		if vb >= va {
			return float64(vb - va)
		}
		return float64(va - vb)
	case types.T_uint32:
		va, vb := types.DecodeUint32(a), types.DecodeUint32(b)
		if vb >= va {
			return float64(vb - va)
		}
		return float64(va - vb)
	case types.T_uint64:
		va, vb := types.DecodeUint64(a), types.DecodeUint64(b)
		if vb >= va {
			return float64(vb - va)
		}
		return float64(va - vb)
	case types.T_float32:
		return math.Abs(float64(types.DecodeFloat32(b)) - float64(types.DecodeFloat32(a)))
	case types.T_float64:
		return math.Abs(types.DecodeFloat64(b) - types.DecodeFloat64(a))
	case types.T_decimal64:
		va := types.Decimal64ToFloat64(types.DecodeDecimal64(a), pkType.Scale)
		vb := types.Decimal64ToFloat64(types.DecodeDecimal64(b), pkType.Scale)
		return math.Abs(vb - va)
	case types.T_decimal128:
		va := types.Decimal128ToFloat64(types.DecodeDecimal128(a), pkType.Scale)
		vb := types.Decimal128ToFloat64(types.DecodeDecimal128(b), pkType.Scale)
		return math.Abs(vb - va)
	case types.T_decimal256:
		return decimal256AbsGap(
			types.DecodeDecimal256(a),
			types.DecodeDecimal256(b),
			pkType.Scale,
		)
	default:
		return 0
	}
}

func decimal256AbsGap(a, b types.Decimal256, scale int32) float64 {
	ai := decimal256ToBigInt(a)
	bi := decimal256ToBigInt(b)
	diff := new(big.Int).Sub(bi, ai)
	diff.Abs(diff)

	f := new(big.Float).SetPrec(256).SetInt(diff)
	if scale > 0 {
		divisor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
		f.Quo(f, new(big.Float).SetPrec(256).SetInt(divisor))
	}
	v, _ := f.Float64()
	return v
}

func decimal256ToBigInt(x types.Decimal256) *big.Int {
	negative := x.Sign()
	if negative {
		x = x.Minus()
	}

	n := new(big.Int).SetUint64(x.B192_255)
	n.Lsh(n, 64)
	n.Add(n, new(big.Int).SetUint64(x.B128_191))
	n.Lsh(n, 64)
	n.Add(n, new(big.Int).SetUint64(x.B64_127))
	n.Lsh(n, 64)
	n.Add(n, new(big.Int).SetUint64(x.B0_63))
	if negative {
		n.Neg(n)
	}
	return n
}

func isNumericType(oid types.T) bool {
	switch oid {
	case types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return true
	default:
		return false
	}
}

func normalizePickTimeZone(loc *time.Location) *time.Location {
	if loc == nil {
		return time.UTC
	}
	return loc
}

func pickEnumDefinition(tbl tableStuff, index int) string {
	if index < 0 || index >= len(tbl.def.enumValues) {
		return ""
	}
	return tbl.def.enumValues[index]
}

// ENUM key strings identify members in the declared domain; numeric literals
// identify stored ordinals. Mixing the two can silently pick a different row.
func appendPickKeyExpr(vec *vector.Vector, expr tree.Expr, pkType types.Type, definition string, tz *time.Location, mp *mpool.MPool, params *vector.Vector, proc *process.Process) error {
	if pkType.Oid == types.T_enum {
		var value string
		isString := false
		switch e := unwrapPickKeyParens(expr).(type) {
		case *tree.NumVal:
			if e.ValType == tree.P_char || e.ValType == tree.P_ScoreBinary {
				value, isString = e.String(), true
			}
		case *tree.StrVal:
			value, isString = unescapeMySQLString(e.String()), true
		case *tree.ParamExpr:
			if params == nil || e.Offset <= 0 || e.Offset > params.Length() || params.IsNull(uint64(e.Offset-1)) {
				return moerr.NewInvalidInputNoCtx("DATA BRANCH PICK parameter is missing or NULL")
			}
			if proc == nil {
				return moerr.NewInvalidInputNoCtx("DATA BRANCH PICK parameter type is unavailable")
			}
			index := e.Offset - 1
			value = params.GetStringAt(index)
			if param := proc.GetTypedPrepareParam(index); param != nil {
				typ := param.GetType()
				if typ.IsNumeric() || typ.Oid == types.T_bool {
					return appendNumericStringToVec(vec, value, pkType, tz, mp)
				}
				if !typ.Oid.IsMySQLString() {
					return moerr.NewInvalidInputNoCtx("unsupported ENUM key parameter type")
				}
			} else if source := proc.GetPrepareParamsStringSource(); source != types.StringSourceSQLPrepare && source != types.StringSourceCOMStmt {
				return moerr.NewInvalidInputNoCtx("DATA BRANCH PICK parameter type is unavailable for ENUM")
			}
			isString = true
		}
		if isString {
			members, err := types.DecodeEnumMembers(definition, pkType.GetEnumEncoding())
			if err != nil {
				return err
			}
			ordinal, err := members.ParseStrict(context.Background(), value, pkType.GetEnumCollation())
			if err != nil {
				return err
			}
			return vector.AppendFixed(vec, ordinal, false, mp)
		}
	}
	return appendExprToVecWithPrepareParams(vec, expr, pkType, tz, mp, params)
}

// appendExprToVec appends a literal AST expression value to a typed vector.
func appendExprToVec(vec *vector.Vector, expr tree.Expr, pkType types.Type, tz *time.Location, mp *mpool.MPool) error {
	return appendExprToVecWithPrepareParams(vec, expr, pkType, tz, mp, nil)
}

// appendExprToVecWithPrepareParams appends a literal or prepared parameter
// value to a typed vector.
func appendExprToVecWithPrepareParams(
	vec *vector.Vector,
	expr tree.Expr,
	pkType types.Type,
	tz *time.Location,
	mp *mpool.MPool,
	prepareParams *vector.Vector,
) error {
	expr = unwrapPickKeyParens(expr)
	switch e := expr.(type) {
	case *tree.NumVal:
		return appendNumValToVec(vec, e, pkType, tz, mp)
	case *tree.UnaryExpr:
		if pkType.Oid == types.T_binary || pkType.Oid == types.T_varbinary {
			// Signed numeric spellings have no byte-preserving key semantics for
			// BINARY/VARBINARY; explicitly reject instead of appending their
			// ASCII text as if it were a real stored key.
			return moerr.NewInvalidInputNoCtxf(
				"unary expression not supported for %s primary key", pkType.Oid.String())
		}
		operand := unwrapPickKeyParens(e.Expr)
		num, ok := operand.(*tree.NumVal)
		if !ok {
			return moerr.NewInvalidInputNoCtxf("unsupported unary expression type for PK filter: %T", operand)
		}
		negative := false
		s := num.String()
		switch e.Op {
		case tree.UNARY_MINUS:
			negative = true
			s = "-" + s
		case tree.UNARY_PLUS:
			s = "+" + s
		default:
			return moerr.NewInvalidInputNoCtxf("unsupported unary operator for PK filter: %v", e.Op)
		}
		if shouldNormalizeIntegerNumVal(num, pkType) {
			return appendIntegerNumValToVec(vec, num, negative, pkType, tz, mp)
		}
		return appendNumericStringToVec(vec, s, pkType, tz, mp)
	case *tree.StrVal:
		return appendStrValToVec(vec, unescapeMySQLString(e.String()), pkType, tz, mp)
	case *tree.ParamExpr:
		if prepareParams == nil {
			return moerr.NewInvalidInputNoCtx("DATA BRANCH PICK parameter has no execution value")
		}
		paramIndex := e.Offset - 1
		if paramIndex < 0 || paramIndex >= prepareParams.Length() {
			return moerr.NewInvalidInputNoCtxf("DATA BRANCH PICK parameter %d is out of range", e.Offset)
		}
		if prepareParams.IsNull(uint64(paramIndex)) {
			return moerr.NewInvalidInputNoCtxf("DATA BRANCH PICK parameter %d must not be NULL", e.Offset)
		}
		return appendStrValToVec(vec, prepareParams.GetStringAt(paramIndex), pkType, tz, mp)
	default:
		// For complex expressions, skip ZoneMap pruning in CollectChanges.
		return moerr.NewInvalidInputNoCtxf("unsupported expression type for PK filter: %T", expr)
	}
}

func unwrapPickKeyParens(expr tree.Expr) tree.Expr {
	for {
		paren, ok := expr.(*tree.ParenExpr)
		if !ok {
			return expr
		}
		expr = paren.Expr
	}
}

// appendNumValToVec converts a numeric literal to the correct typed value
// and appends it to the vector.
func appendNumValToVec(vec *vector.Vector, val *tree.NumVal, pkType types.Type, tz *time.Location, mp *mpool.MPool) error {
	if pkType.Oid == types.T_binary || pkType.Oid == types.T_varbinary {
		return appendBinaryNumValToVec(vec, val, pkType, mp)
	}
	if shouldNormalizeIntegerNumVal(val, pkType) {
		return appendIntegerNumValToVec(vec, val, false, pkType, tz, mp)
	}
	return appendNumericStringToVec(vec, val.String(), pkType, tz, mp)
}

func shouldNormalizeIntegerNumVal(val *tree.NumVal, pkType types.Type) bool {
	switch val.ValType {
	case tree.P_bit:
		return pkType.Oid == types.T_bit
	case tree.P_hexnum, tree.P_float64:
		return pkType.Oid.IsInteger()
	default:
		return false
	}
}

func appendIntegerNumValToVec(
	vec *vector.Vector,
	val *tree.NumVal,
	negative bool,
	pkType types.Type,
	tz *time.Location,
	mp *mpool.MPool,
) error {
	var n *big.Int
	switch val.ValType {
	case tree.P_hexnum:
		s := val.String()
		if len(s) < 3 || (s[:2] != "0x" && s[:2] != "0X") {
			return moerr.NewInvalidInputNoCtxf("invalid hexadecimal literal %q", s)
		}
		var ok bool
		n, ok = new(big.Int).SetString(s[2:], 16)
		if !ok {
			return moerr.NewInvalidInputNoCtxf("invalid hexadecimal literal %q", s)
		}
	case tree.P_bit:
		s := val.String()
		if len(s) < 2 || (s[:2] != "0b" && s[:2] != "0B") {
			return moerr.NewInvalidInputNoCtxf("invalid bit literal %q", s)
		}
		n = new(big.Int)
		if len(s) > 2 {
			var ok bool
			n, ok = n.SetString(s[2:], 2)
			if !ok {
				return moerr.NewInvalidInputNoCtxf("invalid bit literal %q", s)
			}
		}
	case tree.P_float64:
		r, ok := new(big.Rat).SetString(val.String())
		if !ok {
			return moerr.NewInvalidInputNoCtxf("invalid numeric literal %q", val.String())
		}
		if !r.IsInt() {
			return moerr.NewInvalidInputNoCtxf(
				"numeric literal %q is not an integer for primary key type %s",
				val.String(), pkType.String(),
			)
		}
		n = new(big.Int).Set(r.Num())
	default:
		return moerr.NewInvalidInputNoCtxf("unsupported numeric literal %q", val.String())
	}
	if negative {
		n.Neg(n)
	}
	return appendNumericStringToVec(vec, n.String(), pkType, tz, mp)
}

// appendBinaryNumValToVec converts a KEYS literal for a BINARY/VARBINARY
// primary key by routing on the AST literal category. Only the hexadecimal
// literal forms decode hex; ordinary string literals contribute their
// verbatim parsed bytes, and every other literal category is rejected so no
// numeric or bit marker silently becomes its ASCII spelling.
func appendBinaryNumValToVec(vec *vector.Vector, val *tree.NumVal, pkType types.Type, mp *mpool.MPool) error {
	switch val.ValType {
	case tree.P_char, tree.P_ScoreBinary:
		// Plain and _binary-introduced string literals: parser-decoded bytes,
		// no second unescape. '0x61' stays four ASCII bytes.
		return appendBinaryKeyBytesToVec(vec, []byte(val.String()), pkType, mp)
	case tree.P_hexnum, tree.P_ScoreBinaryHexnum:
		// x'NN' and 0xNN (with or without a _binary introducer).
		raw, err := decodePickBinaryHexLiteral(val.String())
		if err != nil {
			return err
		}
		return appendBinaryKeyBytesToVec(vec, raw, pkType, mp)
	default:
		return moerr.NewInvalidInputNoCtxf(
			"literal %q is not a string or hexadecimal value for %s primary key",
			val.String(), pkType.Oid.String())
	}
}

// decodePickBinaryHexLiteral decodes the scanner-normalized hexadecimal
// literal text (both x'NN' and 0xNN spellings produce 0xNN) to raw bytes.
// The x'NN' spelling guarantees an even digit count at scan time; the plain
// 0xNN spelling permits odd digits, which are compensated with a high zero
// nibble.
func decodePickBinaryHexLiteral(s string) ([]byte, error) {
	if len(s) < 2 || (s[:2] != "0x" && s[:2] != "0X") {
		return nil, moerr.NewInvalidInputNoCtxf("invalid hexadecimal literal %q", s)
	}
	digits := s[2:]
	if len(digits)%2 != 0 {
		digits = "0" + digits
	}
	raw, err := hex.DecodeString(digits)
	if err != nil {
		return nil, moerr.NewInvalidInputNoCtxf("invalid hexadecimal literal %q", s)
	}
	return raw, nil
}

// appendBinaryKeyBytesToVec appends raw key bytes to a BINARY/VARBINARY
// vector following the ordinary string-to-binary assignment contract
// (func_cast.strToStr): lengths count bytes, BINARY zero-pads to the declared
// width, VARBINARY keeps the original bytes, and over-capacity input fails
// with a controlled error instead of truncating into a different real key.
// Padding is bounded by the DDL-validated column width — the same per-row
// allocation the stored value already pays — and illegal declared widths
// (negative or beyond the DDL limit) are rejected before any allocation.
func appendBinaryKeyBytesToVec(vec *vector.Vector, raw []byte, pkType types.Type, mp *mpool.MPool) error {
	if pkType.Oid != types.T_binary && pkType.Oid != types.T_varbinary {
		return moerr.NewInvalidInputNoCtxf(
			"%s primary key is not BINARY or VARBINARY", pkType.Oid.String())
	}
	// The declared width comes from table metadata; reject corrupt values up
	// front instead of letting them drive an unbounded make. These are the
	// same limits getTypeFromAst enforces at CREATE TABLE; legitimate width 0
	// and empty keys keep the assignment contract.
	maxDeclared := int32(types.MaxVarBinaryLen)
	if pkType.Oid == types.T_binary {
		maxDeclared = types.MaxBinaryLen
	}
	if pkType.Width < 0 || pkType.Width > maxDeclared {
		return moerr.NewInvalidInputNoCtxf(
			"invalid declared length %d for %s primary key",
			pkType.Width, pkType.Oid.String())
	}
	if len(raw) > int(pkType.Width) {
		return moerr.NewOutOfRangeNoCtxf(
			fmt.Sprintf("%s(%d)", pkType.Oid.String(), pkType.Width),
			"value 0x%x", raw)
	}
	if pkType.Oid == types.T_binary && len(raw) < int(pkType.Width) {
		raw = append(raw, make([]byte, int(pkType.Width)-len(raw))...)
	}
	return vector.AppendBytes(vec, raw, false, mp)
}

func appendNumericStringToVec(vec *vector.Vector, s string, pkType types.Type, tz *time.Location, mp *mpool.MPool) error {
	switch pkType.Oid {
	case types.T_bool:
		v, err := types.ParseBool(s)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_bit:
		v, err := strconv.ParseUint(s, 10, int(pkType.Width))
		if err != nil {
			return moerr.NewOutOfRangeNoCtxf(fmt.Sprintf("bit(%d)", pkType.Width), "value '%s'", s)
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_int8:
		v, err := strconv.ParseInt(s, 10, 8)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, int8(v), false, mp)
	case types.T_int16:
		v, err := strconv.ParseInt(s, 10, 16)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, int16(v), false, mp)
	case types.T_int32:
		v, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, int32(v), false, mp)
	case types.T_int64:
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_uint8:
		v, err := strconv.ParseUint(s, 10, 8)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, uint8(v), false, mp)
	case types.T_uint16:
		v, err := strconv.ParseUint(s, 10, 16)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, uint16(v), false, mp)
	case types.T_uint32:
		v, err := strconv.ParseUint(s, 10, 32)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, uint32(v), false, mp)
	case types.T_uint64:
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_float32:
		v, err := strconv.ParseFloat(s, 32)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, float32(v), false, mp)
	case types.T_float64:
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_varchar, types.T_char, types.T_text, types.T_blob:
		return vector.AppendBytes(vec, []byte(s), false, mp)
	case types.T_binary, types.T_varbinary:
		// Raw byte content from string constants and prepare parameters: no
		// UNHEX and no charset conversion. BINARY zero-pads to the declared
		// byte width; VARBINARY keeps the original byte length.
		return appendBinaryKeyBytesToVec(vec, []byte(s), pkType, mp)
	case types.T_decimal64:
		v, err := types.ParseDecimal64(s, pkType.Width, pkType.Scale)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_decimal128:
		v, err := types.ParseDecimal128(s, pkType.Width, pkType.Scale)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_decimal256:
		v, err := types.ParseDecimal256(s, pkType.Width, pkType.Scale)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_date:
		v, err := types.ParseDateCast(s)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_year:
		v, err := types.ParseMoYear(s)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_datetime:
		v, err := types.ParseDatetime(s, pkType.Scale)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_timestamp:
		v, err := types.ParseTimestamp(normalizePickTimeZone(tz), s, pkType.Scale)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_time:
		v, err := types.ParseTime(s, pkType.Scale)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_uuid:
		v, err := types.ParseUuid(s)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, v, false, mp)
	case types.T_enum:
		v, err := strconv.ParseUint(s, 10, 16)
		if err != nil {
			return err
		}
		return vector.AppendFixed(vec, types.Enum(v), false, mp)
	default:
		// For other types (decimal, date, etc.), skip ZoneMap pruning in CollectChanges.
		return moerr.NewInvalidInputNoCtxf("unsupported PK type for engine filter: %s", pkType.Oid.String())
	}
}

// appendStrValToVec handles string literal values for typed PK columns.
func appendStrValToVec(vec *vector.Vector, s string, pkType types.Type, tz *time.Location, mp *mpool.MPool) error {
	return appendNumericStringToVec(vec, s, pkType, tz, mp)
}

// freePKFilter is a no-op retained for call-site compatibility.
// The new PKFilter.Segments are plain [][]byte slices that require no
// explicit deallocation — they are garbage-collected normally.
func freePKFilter(_ *engine.PKFilter, _ *mpool.MPool) {}
