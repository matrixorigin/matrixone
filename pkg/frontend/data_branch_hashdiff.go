// Copyright 2025 Matrix Origin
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

package frontend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/mergeutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"go.uber.org/zap"
)

type lcaProbeLayout struct {
	attrs       []string
	types       []types.Type
	targetIdxes []int
	enumValues  []string
}

func sortDataBranchBatchByPrimaryKey(bat *batch.Batch, pkColIdx int, mp *mpool.MPool) error {
	pkVec := bat.Vecs[pkColIdx]
	if !isDataBranchFloatType(*pkVec.GetType()) {
		return mergeutil.SortColumnsByIndex(bat.Vecs, pkColIdx, mp)
	}

	identityVec := vector.NewVec(types.T_uint64.ToType())
	defer identityVec.Free(mp)
	for row := range pkVec.Length() {
		identity, isNull, err := dataBranchFloatPKIdentityAt(pkVec, row)
		if err != nil {
			return err
		}
		if err = vector.AppendFixed(identityVec, identity, isNull, mp); err != nil {
			return err
		}
	}

	cols := make([]*vector.Vector, 0, len(bat.Vecs)+1)
	cols = append(cols, bat.Vecs...)
	cols = append(cols, identityVec)
	return mergeutil.SortColumnsByIndex(cols, len(cols)-1, mp)
}

func (layout lcaProbeLayout) columnNameForTargetIndex(targetIdx int) (string, bool) {
	for i, candidateIdx := range layout.targetIdxes {
		if candidateIdx == targetIdx {
			return layout.attrs[i], true
		}
	}
	return "", false
}

func (layout lcaProbeLayout) columnNamesForTargetIndexes(targetIdxes []int) ([]string, error) {
	names := make([]string, len(targetIdxes))
	for i, targetIdx := range targetIdxes {
		name, ok := layout.columnNameForTargetIndex(targetIdx)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtxf(
				"data branch: target column index %d is absent from LCA probe layout",
				targetIdx,
			)
		}
		names[i] = name
	}
	return names, nil
}

func lcaProbeResultTargetIndexes(
	layout lcaProbeLayout,
	targetColumnCount int,
	resultColumnCount int,
	fullTargetLayout bool,
) ([]int, error) {
	if fullTargetLayout {
		if resultColumnCount != targetColumnCount {
			return nil, moerr.NewInternalErrorNoCtxf(
				"unexpected LCA probe result width %d for full target layout with %d columns",
				resultColumnCount, targetColumnCount,
			)
		}
		idxes := make([]int, targetColumnCount)
		for i := range idxes {
			idxes[i] = i
		}
		return idxes, nil
	}
	if resultColumnCount != len(layout.targetIdxes) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"unexpected LCA probe result width %d for projected layout with %d columns",
			resultColumnCount, len(layout.targetIdxes),
		)
	}
	return append([]int(nil), layout.targetIdxes...), nil
}

// lcaProbeColumnLayout selects compatible common columns from the LCA and
// target layouts. The caller reconstructs target-only columns as NULL because
// they are excluded from endpoint comparison and MERGE apply even when an
// ancestor generation still contains an older representation of the column.
func lcaProbeColumnLayout(
	lcaDef *plan2.TableDef,
	targetDef *plan2.TableDef,
	targetColNames []string,
	targetColTypes []types.Type,
	targetOnlyIdxes []int,
	lcaColNames []string,
	resolvedSnapshot bool,
) (lcaProbeLayout, error) {
	if lcaDef == nil {
		return lcaProbeLayout{}, moerr.NewInternalErrorNoCtx("DATA BRANCH LCA table definition is unavailable")
	}
	targetOnly := make(map[int]struct{}, len(targetOnlyIdxes))
	for _, idx := range targetOnlyIdxes {
		targetOnly[idx] = struct{}{}
	}
	if len(lcaDef.Cols) == 0 {
		layout := lcaProbeLayout{}
		for i, name := range targetColNames {
			if _, ok := targetOnly[i]; ok {
				continue
			}
			layout.attrs = append(layout.attrs, name)
			layout.types = append(layout.types, targetColTypes[i])
			layout.targetIdxes = append(layout.targetIdxes, i)
			layout.enumValues = append(layout.enumValues, "")
		}
		return layout, nil
	}
	if targetDef == nil {
		return lcaProbeLayout{}, moerr.NewInternalErrorNoCtx("DATA BRANCH target table definition is unavailable")
	}

	layout := lcaProbeLayout{}
	for targetIdx, name := range targetColNames {
		if _, ok := targetOnly[targetIdx]; ok {
			continue
		}
		targetCol := catalog.FindColumnByName(targetDef, name)
		if targetCol == nil {
			return lcaProbeLayout{}, moerr.NewInternalErrorNoCtxf(
				"DATA BRANCH target column %q is unavailable", name,
			)
		}
		var (
			lcaCol      *plan2.ColDef
			lcaAttrName string
		)
		if targetIdx < len(lcaColNames) && lcaColNames[targetIdx] != "" {
			lcaAttrName = lcaColNames[targetIdx]
			lcaCol = catalog.FindColumnByName(lcaDef, lcaAttrName)
			if lcaCol == nil {
				// The LCA relation may also be a current endpoint whose visible
				// name changed after the LCA snapshot. Keep the validated
				// historical name for time-travel SQL while taking compatible
				// type metadata from the same stable endpoint identity.
				lcaCol = dataBranchEndpointColumnDef(lcaDef, targetCol)
			}
			if lcaCol == nil {
				return lcaProbeLayout{}, moerr.NewInternalErrorNoCtxf(
					"LCA data branch column %q cannot be resolved at the current endpoint",
					lcaAttrName,
				)
			}
		}
		if lcaCol == nil {
			lcaCol = catalog.FindLineageColumnByName(lcaDef, targetCol)
		}
		candidate := catalog.FindColumnByName(lcaDef, targetCol.Name)
		if candidate != nil &&
			isDataBranchDerivedCompositePKColumn(lcaDef, targetDef, candidate, targetCol) {
			// A rebuilt composite-key column can reuse the former RowID's
			// numeric ColId/Seqnum pair. Prefer its canonical derived identity
			// over that accidental positional collision.
			lcaCol = candidate
		}
		if lcaCol == nil {
			continue
		}
		// A definition read at the probe snapshot carries the column name the
		// time-travel SQL must use at that snapshot.
		if resolvedSnapshot || lcaAttrName == "" {
			lcaAttrName = lcaCol.Name
		}
		derivedCompositePK := isDataBranchDerivedCompositePKColumn(
			lcaDef, targetDef, lcaCol, targetCol,
		)
		if lcaCol.Name == catalog.Row_ID ||
			(!isDataBranchStorageTypeEquivalent(lcaCol.Typ, targetCol.Typ) &&
				!(derivedCompositePK && lcaCol.Typ.Id == targetCol.Typ.Id)) {
			return lcaProbeLayout{}, moerr.NewNotSupportedNoCtxf(
				"LCA data branch column %s has a different type from the endpoint schema",
				targetCol.Name,
			)
		}
		layout.attrs = append(layout.attrs, lcaAttrName)
		layout.types = append(layout.types, plan2.MakeTypeByPlan2Type(lcaCol.Typ))
		layout.targetIdxes = append(layout.targetIdxes, targetIdx)
		layout.enumValues = append(layout.enumValues, lcaCol.Typ.Enumvalues)
	}
	return layout, nil
}

// lcaProbeRelationAtSnapshot opens the probed LCA generation at the probe
// snapshot. It returns nil when that generation cannot be read there (the
// caller then keeps the current definition, as before).
func lcaProbeRelationAtSnapshot(
	ctx context.Context, ses *Session, tblStuff tableStuff, snapshotTS types.TS,
) (engine.Relation, *plan2.TableDef) {
	if ses == nil || tblStuff.lcaRel == nil || snapshotTS.IsEmpty() {
		return nil, nil
	}
	handler := ses.GetTxnHandler()
	if handler == nil {
		return nil, nil
	}
	storage, txnOp := handler.GetStorage(), handler.GetTxn()
	if storage == nil || txnOp == nil {
		return nil, nil
	}
	_, _, rel, err := storage.GetRelationById(
		ctx, txnOp.CloneSnapshotOp(snapshotTS.ToTimestamp()), tblStuff.lcaProbeTableID(ctx),
	)
	if err != nil || rel == nil {
		return nil, nil
	}
	def := rel.GetTableDef(ctx)
	if def == nil {
		return nil, nil
	}
	return rel, def
}

// should read the LCA table to get all column values.
func handleDelsOnLCA(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tBat *batch.Batch,
	tblStuff tableStuff,
	snapshot timestamp.Timestamp,
) (dBat *batch.Batch, err error) {

	if snapshot.PhysicalTime == 0 {
		return nil, moerr.NewInternalErrorNoCtxf("invalid branch ts: %s", snapshot.DebugString())
	}

	var (
		sqlRet           executor.Result
		fullTargetLayout bool

		lcaTblDef    = tblStuff.lcaRel.GetTableDef(ctx)
		targetTblDef = tblStuff.tarRel.GetTableDef(ctx)

		colTypes           = tblStuff.def.colTypes
		expandedPKColIdxes = tblStuff.def.pkColIdxes
		snapshotTS         = types.TimestampToTS(snapshot)
	)
	forceReaderProbe := tblStuff.lcaReaderProbeMode != nil && tblStuff.lcaReaderProbeMode.Load()
	// The probe snapshot can precede a rename of the LCA table or of its
	// columns. The SQL probe resolves both by name at that snapshot, so take
	// the names from the definition visible there.
	resolvedSnapshot := false
	var lcaSnapshotRel engine.Relation
	var lcaLayout lcaProbeLayout
	if !forceReaderProbe {
		if snapshotRel, snapshotDef := lcaProbeRelationAtSnapshot(ctx, ses, tblStuff, snapshotTS); snapshotDef != nil {
			lcaSnapshotRel, lcaTblDef, resolvedSnapshot = snapshotRel, snapshotDef, true
		}
		if !resolvedSnapshot && tblStuff.lcaProbeTableId != 0 {
			// lcaRel is another generation; neither its definition nor its reader
			// can stand in for the probed fork parent.
			return nil, moerr.NewInternalErrorNoCtxf(
				"DATA BRANCH LCA table %d definition is unavailable at snapshot %s",
				tblStuff.lcaProbeTableId, snapshotTS.ToString(),
			)
		}
		// Reader mode builds its own layout from the generation it opens.
		if lcaLayout, err = lcaProbeColumnLayout(
			lcaTblDef, targetTblDef, tblStuff.def.colNames, tblStuff.def.colTypes,
			tblStuff.def.tarOnlyIdxes, tblStuff.def.lcaColNames, resolvedSnapshot,
		); err != nil {
			return nil, err
		}
	}

	if forceReaderProbe {
		sqlRet, err = runLCAProbeWithReaderFallback(ctx, ses, tBat, tblStuff, snapshotTS)
		if err != nil {
			return nil, err
		}
		fullTargetLayout = true
	} else {
		sqlBuf := acquireBuffer(tblStuff.bufPool)
		valsBuf := acquireBuffer(tblStuff.bufPool)
		defer func() {
			releaseBuffer(tblStuff.bufPool, sqlBuf)
			releaseBuffer(tblStuff.bufPool, valsBuf)
		}()

		// Keep SQL as the fast path because it is much cheaper than reader-based
		// probing. However, this path still relies on name-based time travelling
		// like db.table{MO_TS=...}. After GC, if no snapshot or PITR history was
		// created for the corresponding account/db/table, catalog lookup at that
		// timestamp may fail with unknown db/table even though the caller already
		// knows the stable table ID.
		mots := fmt.Sprintf("{MO_TS='%s'} ", snapshotTS.ToString())
		var pkNames []string
		if tblStuff.def.pkKind == fakeKind {
			// The synthetic hash column is internal and cannot be renamed.
			pkNames = []string{catalog.FakePrimaryKeyColName}
		} else {
			pkNames, err = lcaLayout.columnNamesForTargetIndexes(expandedPKColIdxes)
			if err != nil {
				return nil, err
			}
		}
		quotedPKNames := make([]string, len(pkNames))
		quotedPKValueAliases := make([]string, len(pkNames))
		for i, name := range pkNames {
			quotedPKNames[i] = quoteIdentifierForSQL(name)
			quotedPKValueAliases[i] = quoteIdentifierForSQL(fmt.Sprintf("__mo_data_branch_pk_%d", i))
		}
		quotedOrdinalAlias := quoteIdentifierForSQL("__mo_data_branch_ordinal")

		// composite pk
		if tblStuff.def.pkKind == compositeKind {
			var tuple types.Tuple
			cols, area := vector.MustVarlenaRawData(tBat.Vecs[0])
			for i := range cols {
				b := cols[i].GetByteSlice(area)
				if tuple, err = types.Unpack(b); err != nil {
					return nil, err
				}

				valsBuf.WriteString(fmt.Sprintf("row(%d,", i))
				for j := range tuple {
					if err = formatValIntoStringWithFloatCast(
						ses, tuple[j], colTypes[expandedPKColIdxes[j]], valsBuf, true,
					); err != nil {
						return nil, err
					}
					if j != len(tuple)-1 {
						valsBuf.WriteString(", ")
					}
				}
				valsBuf.WriteString(")")
				if i != len(cols)-1 {
					valsBuf.WriteString(", ")
				}
			}
		} else if tblStuff.def.pkKind == fakeKind {
			// fake pk
			pks := vector.MustFixedColNoTypeCheck[uint64](tBat.Vecs[0])
			for i := range pks {
				valsBuf.WriteString(fmt.Sprintf("row(%d,%d)", i, pks[i]))
				if i != len(pks)-1 {
					valsBuf.WriteString(", ")
				}
			}
		} else {
			// real pk
			valsBuf.Reset()
			pkType := colTypes[expandedPKColIdxes[0]]
			for i := range tBat.Vecs[0].Length() {
				valsBuf.WriteString(fmt.Sprintf("row(%d,", i))
				b := tBat.Vecs[0].GetRawBytesAt(i)
				val := types.DecodeValue(b, tBat.Vecs[0].GetType().Oid)
				if err = formatValIntoStringWithFloatCast(ses, val, pkType, valsBuf, true); err != nil {
					return nil, err
				}
				valsBuf.WriteString(")")
				if i != tBat.Vecs[0].Length()-1 {
					valsBuf.WriteString(",")
				}
			}
		}

		selectCols := make([]string, len(lcaLayout.attrs)+1)
		selectCols[0] = fmt.Sprintf("pks.%s", quotedOrdinalAlias)
		for i, colName := range lcaLayout.attrs {
			colExpr := fmt.Sprintf("lca.%s", quoteIdentifierForSQL(colName))
			if lcaLayout.types[i].Oid == types.T_enum || (lcaLayout.types[i].Oid == types.T_uint64 && lcaLayout.enumValues[i] != "") {
				// ENUM/SET ordinary SQL projection exposes its
				// display label. Request the physical ordinal/bitmap so the
				// probe remains lossless even for empty or duplicate display labels.
				colExpr = fmt.Sprintf("cast(%s as unsigned)", colExpr)
			}
			selectCols[i+1] = colExpr
		}

		sqlBuf.Reset()
		sqlBuf.WriteString(fmt.Sprintf(
			"select %s from %s.%s%s as lca ",
			strings.Join(selectCols, ", "),
			quoteIdentifierForSQL(lcaTblDef.DbName),
			quoteIdentifierForSQL(lcaTblDef.Name),
			mots),
		)
		sqlBuf.WriteString(fmt.Sprintf(
			"right join (values %s) as pks(%s,%s) on ",
			valsBuf.String(), quotedOrdinalAlias, strings.Join(quotedPKValueAliases, ",")),
		)

		for i := range quotedPKNames {
			left := fmt.Sprintf("lca.%s", quotedPKNames[i])
			right := fmt.Sprintf("pks.%s", quotedPKValueAliases[i])
			if castType, ok := lcaProbeJoinCastType(colTypes[expandedPKColIdxes[i]]); ok {
				right = fmt.Sprintf("cast(%s as %s)", right, castType)
			}
			sqlBuf.WriteString(dataBranchSQLKeyEqual(
				left, right, colTypes[expandedPKColIdxes[i]],
			))
			if i != len(quotedPKNames)-1 {
				sqlBuf.WriteString(" AND ")
			}
		}
		sqlBuf.WriteString(fmt.Sprintf(" order by pks.%s", quotedOrdinalAlias))

		sqlPreview := sqlBuf.String()
		if len(sqlPreview) > 512 {
			sqlPreview = sqlPreview[:512]
		}
		logutil.Debug(
			"DataBranch-LCA-SQL-Start",
			zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
			zap.String("db-name", lcaTblDef.DbName),
			zap.String("table-name", lcaTblDef.Name),
			zap.Int("input-pk-rows", tBat.RowCount()),
			zap.String("snapshot-ts", snapshotTS.ToString()),
			zap.Int("sql-len", sqlBuf.Len()),
			zap.String("sql-preview", sqlPreview),
		)

		if sqlRet, err = runSql(ctx, ses, bh, sqlBuf.String(), nil, nil); err != nil {
			logutil.Error(
				"DataBranch-LCA-SQL-Error",
				zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
				zap.String("db-name", lcaTblDef.DbName),
				zap.String("table-name", lcaTblDef.Name),
				zap.Int("input-pk-rows", tBat.RowCount()),
				zap.String("snapshot-ts", snapshotTS.ToString()),
				zap.Error(err),
			)
			if shouldUseLCAReaderFallback(err) {
				if tblStuff.lcaReaderProbeMode != nil {
					tblStuff.lcaReaderProbeMode.Store(true)
				}
				logutil.Info(
					"DataBranch-LCA-SQL-Fallback-Start",
					zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
					zap.String("table-name", lcaTblDef.Name),
					zap.Int("input-pk-rows", tBat.RowCount()),
					zap.String("snapshot-ts", snapshotTS.ToString()),
					zap.Error(err),
				)
				sqlRet, err = runLCAProbeWithReaderFallbackWithPreopened(
					ctx, ses, tBat, tblStuff, snapshotTS, lcaSnapshotRel, lcaTblDef,
				)
				if err != nil {
					logutil.Error(
						"DataBranch-LCA-SQL-Fallback-Error",
						zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
						zap.String("table-name", lcaTblDef.Name),
						zap.Int("input-pk-rows", tBat.RowCount()),
						zap.String("snapshot-ts", snapshotTS.ToString()),
						zap.Error(err),
					)
					return nil, err
				}
				fullTargetLayout = true
				logutil.Info(
					"DataBranch-LCA-SQL-Fallback-Done",
					zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
					zap.String("table-name", lcaTblDef.Name),
					zap.Int("input-pk-rows", tBat.RowCount()),
					zap.Int("fallback-batches", len(sqlRet.Batches)),
				)
			} else {
				return nil, err
			}
		}
	}
	defer sqlRet.Close()

	if forceReaderProbe {
		logutil.Debug(
			"DataBranch-LCA-ReaderProbe-Direct",
			zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
			zap.String("table-name", lcaTblDef.Name),
			zap.Int("input-pk-rows", tBat.RowCount()),
			zap.String("snapshot-ts", snapshotTS.ToString()),
		)
	}

	notExist := func(cols []*vector.Vector, r int) bool {
		exist := false
		for _, col := range cols {
			if !col.GetNulls().Contains(uint64(r)) {
				exist = true
				break
			}
		}
		return !exist
	}

	dBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
	defer func() {
		if err != nil && dBat != nil {
			tblStuff.retPool.releaseRetBatch(dBat, false)
			dBat = nil
		}
	}()

	sels := make([]int64, 0, 100)
	joinedRows := 0
	lcaHitRows := 0
	lcaMissRows := 0
	sqlRet.ReadRows(func(rowCnt int, cols []*vector.Vector) bool {
		if len(cols) == 0 {
			err = moerr.NewInternalErrorNoCtx("LCA probe returned a batch without index column")
			return false
		}
		var resultTargetIdxes []int
		if resultTargetIdxes, err = lcaProbeResultTargetIndexes(
			lcaLayout, len(tblStuff.def.colNames), len(cols)-1, fullTargetLayout,
		); err != nil {
			return false
		}
		joinedRows += rowCnt
		for i := range rowCnt {
			if notExist(cols[1:], i) {
				idx := vector.GetFixedAtNoTypeCheck[int64](cols[0], i)
				sels = append(sels, int64(idx))
				lcaMissRows++
				continue
			}

			for j := 1; j < len(cols); j++ {
				targetIdx := resultTargetIdxes[j-1]

				if err = appendLCAProbeValue(
					dBat.Vecs[targetIdx], cols[j], i,
					ses.proc.Mp(),
				); err != nil {
					return false
				}
			}
			lcaHitRows++

		}

		return true
	})
	if err != nil {
		return nil, err
	}
	selectedTargetIdxes := make(map[int]struct{}, len(tblStuff.def.colNames))
	if fullTargetLayout {
		for targetIdx := range tblStuff.def.colNames {
			selectedTargetIdxes[targetIdx] = struct{}{}
		}
	} else {
		for _, targetIdx := range lcaLayout.targetIdxes {
			selectedTargetIdxes[targetIdx] = struct{}{}
		}
	}
	for targetIdx, typ := range tblStuff.def.colTypes {
		if _, selected := selectedTargetIdxes[targetIdx]; selected {
			continue
		}
		nullVec := vector.NewConstNull(typ, lcaHitRows, ses.proc.Mp())
		if err = dBat.Vecs[targetIdx].UnionBatch(nullVec, 0, lcaHitRows, nil, ses.proc.Mp()); err != nil {
			nullVec.Free(ses.proc.Mp())
			return nil, err
		}
		nullVec.Free(ses.proc.Mp())
	}
	dBat.SetRowCount(lcaHitRows)
	logutil.Debug(
		"DataBranch-LCA-Join-Result",
		zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
		zap.String("table-name", lcaTblDef.Name),
		zap.Int("joined-rows", joinedRows),
		zap.Int("lca-hit-rows", lcaHitRows),
		zap.Int("lca-miss-rows", lcaMissRows),
		zap.Int("delete-candidate-rows", len(sels)),
		zap.Int("output-dbat-rows", dBat.RowCount()),
	)

	if len(sels) == 0 {
		for i := range tBat.Vecs {
			tBat.Vecs[i].CleanOnlyData()
		}
		tBat.SetRowCount(0)
	} else {
		for i := range tBat.Vecs {
			tBat.Vecs[i].Shrink(sels, false)
		}
		tBat.SetRowCount(tBat.Vecs[0].Length())
	}
	logutil.Debug(
		"DataBranch-LCA-PostProcess-Done",
		zap.Uint64("table-id", tblStuff.lcaRel.GetTableID(ctx)),
		zap.String("table-name", lcaTblDef.Name),
		zap.Int("remaining-tbat-rows", tBat.RowCount()),
		zap.Int("remaining-dbat-rows", dBat.RowCount()),
	)

	return
}

// appendLCAProbeValue copies the SQL probe's physical values. ENUM projection
// uses an explicit unsigned cast, preserving every ordinal without a lossy
// display-to-label reverse lookup.
func appendLCAProbeValue(dst, src *vector.Vector, row int, mp *mpool.MPool) error {
	if dst.GetType().Oid == src.GetType().Oid {
		return dst.UnionOne(src, int64(row), mp)
	}
	if dst.GetType().Oid != types.T_enum || src.GetType().Oid != types.T_uint64 {
		return moerr.NewInternalErrorNoCtxf("unexpected LCA probe type conversion: source=%s target=%s", src.GetType().String(), dst.GetType().String())
	}
	if src.IsConstNull() || src.GetNulls().Contains(uint64(row)) {
		return vector.AppendNull(dst, mp)
	}
	if src.IsConst() {
		row = 0
	}
	ordinal := vector.GetFixedAtNoTypeCheck[uint64](src, row)
	if ordinal > uint64(types.MaxEnumLen) {
		return moerr.NewInvalidInputNoCtxf("LCA probe ENUM ordinal %d overflows storage", ordinal)
	}
	return vector.AppendFixed(dst, types.Enum(ordinal), false, mp)
}

func lcaProbeJoinCastType(typ types.Type) (string, bool) {
	switch typ.Oid {
	case types.T_bit:
		return typ.DescString(), true
	case types.T_int8, types.T_int16, types.T_int32:
		return "INT", true
	case types.T_int64:
		return "BIGINT", true
	case types.T_uint8, types.T_uint16, types.T_uint32:
		return "INT UNSIGNED", true
	case types.T_uint64:
		return "BIGINT UNSIGNED", true
	case types.T_float32:
		return "FLOAT", true
	case types.T_float64:
		return "DOUBLE", true
	case types.T_char, types.T_varchar, types.T_text:
		return "VARCHAR", true
	case types.T_binary, types.T_varbinary:
		return "VARBINARY", true
	case types.T_decimal64, types.T_decimal128, types.T_decimal256:
		return typ.DescString(), true
	case types.T_datetime, types.T_time, types.T_timestamp:
		// A bare temporal cast drops fractional seconds and can match a
		// different row in the same second of the ancestor snapshot.
		return fmt.Sprintf("%s(%d)", typ.String(), typ.Scale), true
	case types.T_date, types.T_year:
		return typ.String(), true
	default:
		return "", false
	}
}

// runLCAProbeWithReaderFallback reconstructs the same row shape as
// "select pks.__idx_, lca.* ... right join(values ...)" using snapshot readers.
// It returns an executor.Result so handleDelsOnLCA can reuse the same post-SQL
// processing logic regardless of whether SQL or reader fallback produced rows.
func runLCAProbeWithReaderFallback(
	ctx context.Context,
	ses *Session,
	tBat *batch.Batch,
	tblStuff tableStuff,
	snapshotTS types.TS,
) (executor.Result, error) {
	return runLCAProbeWithReaderFallbackWithPreopened(ctx, ses, tBat, tblStuff, snapshotTS, nil, nil)
}

// runLCAProbeWithReaderFallbackWithPreopened accepts the probed generation
// when the caller already opened it at snapshotTS.
func runLCAProbeWithReaderFallbackWithPreopened(
	ctx context.Context,
	ses *Session,
	tBat *batch.Batch,
	tblStuff tableStuff,
	snapshotTS types.TS,
	preopenedRel engine.Relation,
	preopenedDef *plan2.TableDef,
) (executor.Result, error) {
	return runLCAProbeWithSnapshotScan(ctx, ses, tBat, tblStuff, snapshotTS, preopenedRel, preopenedDef, scanSnapshotRelationByIDWithFallback)
}

type lcaSnapshotScan func(
	ctx context.Context,
	caller string,
	ses *Session,
	tableID uint64,
	snapshotTS types.TS,
	fallbackRangeRel engine.Relation,
	attrs []string,
	colTypes []types.Type,
	filterExpr *plan2.Expr,
	scanParallelism int,
	onBatch func(*batch.Batch) error,
) error

func runLCAProbeWithSnapshotScan(
	ctx context.Context,
	ses *Session,
	tBat *batch.Batch,
	tblStuff tableStuff,
	snapshotTS types.TS,
	preopenedRel engine.Relation,
	preopenedDef *plan2.TableDef,
	scan lcaSnapshotScan,
) (sqlRet executor.Result, err error) {
	start := time.Now()
	sqlRet.Mp = ses.proc.Mp()
	if tBat == nil {
		return sqlRet, nil
	}
	rowCount := tBat.RowCount()
	if rowCount == 0 {
		bat := batch.NewWithSize(len(tblStuff.def.colNames) + 1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
		for i, typ := range tblStuff.def.colTypes {
			bat.Vecs[i+1] = vector.NewVec(typ)
		}
		bat.SetRowCount(0)
		sqlRet.Batches = []*batch.Batch{bat}
		return sqlRet, nil
	}

	mp := ses.proc.Mp()
	pkVec := tBat.Vecs[0]
	var (
		prepareCost        time.Duration
		scanCost           time.Duration
		outputCost         time.Duration
		callbackCost       time.Duration
		callbackFilterCost time.Duration
		callbackUnionCost  time.Duration
	)
	inputKeys := make(map[string]struct{}, rowCount)
	for i := 0; i < rowCount; i++ {
		inputKeys[string(pkVec.GetRawBytesAt(i))] = struct{}{}
	}
	lcaTblDef := tblStuff.lcaRel.GetTableDef(ctx)
	lcaScanRel := tblStuff.lcaRel
	resolvedSnapshot := false
	if tblStuff.lcaProbeTableId != 0 {
		// Sibling PICK across COPY ALTER probes a fork-parent generation other
		// than lcaRel. Read that generation and its layout at the snapshot.
		lcaScanRel, lcaTblDef = preopenedRel, preopenedDef
		if lcaTblDef == nil || lcaScanRel == nil {
			lcaScanRel, lcaTblDef = lcaProbeRelationAtSnapshot(ctx, ses, tblStuff, snapshotTS)
		}
		if lcaTblDef == nil || lcaScanRel == nil {
			return executor.Result{}, moerr.NewInternalErrorNoCtxf(
				"DATA BRANCH LCA table %d definition is unavailable at snapshot %s",
				tblStuff.lcaProbeTableId, snapshotTS.ToString(),
			)
		}
		resolvedSnapshot = true
	}
	targetTblDef := tblStuff.tarRel.GetTableDef(ctx)
	lcaLayout, err := lcaProbeColumnLayout(
		lcaTblDef, targetTblDef, tblStuff.def.colNames, tblStuff.def.colTypes,
		tblStuff.def.tarOnlyIdxes, tblStuff.def.lcaColNames,
		resolvedSnapshot,
	)
	if err != nil {
		return executor.Result{}, err
	}
	lcaPKName, ok := lcaLayout.columnNameForTargetIndex(tblStuff.def.pkColIdx)
	if !ok {
		return executor.Result{}, moerr.NewInternalErrorNoCtxf(
			"data branch: target primary key column index %d is absent from LCA probe layout",
			tblStuff.def.pkColIdx,
		)
	}
	lcaPKIdx := slices.Index(lcaLayout.attrs, lcaPKName)
	// Build a sorted IN vector for reader-side PK filtering.
	// The sorted-search path uses binary search over the IN value array and
	// assumes the array is ordered; an unsorted IN vector can drop valid hits.
	filterVec := vector.NewVec(*pkVec.GetType())
	defer filterVec.Free(mp)
	if err = filterVec.UnionBatch(pkVec, 0, rowCount, nil, mp); err != nil {
		return executor.Result{}, err
	}
	filterVec.InplaceSort()
	pkFilterExpr := readutil.ConstructInExpr(ctx, lcaPKName, filterVec)
	prepareCost = time.Since(start)

	tmp := batch.NewWithSize(len(lcaLayout.attrs))
	for i, typ := range lcaLayout.types {
		tmp.Vecs[i] = vector.NewVec(typ)
	}
	defer tmp.Clean(mp)
	tmpRowByKey := make(map[string]int, rowCount)
	var callbackMu sync.Mutex
	var (
		scannedBatchCnt int
		scannedRowCnt   int
		acceptedRowCnt  int
		duplicateRows   int
	)
	logutil.Info(
		"DataBranch-LCA-ReaderFallback-ScanStart",
		zap.Uint64("table-id", tblStuff.lcaProbeTableID(ctx)),
		zap.String("table-name", lcaTblDef.Name),
		zap.Int("input-pk-rows", rowCount),
		zap.Int("input-unique-keys", len(inputKeys)),
		zap.String("snapshot-ts", snapshotTS.ToString()),
	)

	defer func() {
		fields := []zap.Field{
			zap.Uint64("table-id", tblStuff.lcaProbeTableID(ctx)),
			zap.String("table-name", lcaTblDef.Name),
			zap.Int("input-pk-rows", rowCount),
			zap.Int("input-unique-keys", len(inputKeys)),
			zap.Int("scan-batch-cnt", scannedBatchCnt),
			zap.Int("scan-row-cnt", scannedRowCnt),
			zap.Int("accepted-row-cnt", acceptedRowCnt),
			zap.Int("dedup-row-cnt", duplicateRows),
			zap.Int("accepted-key-cnt", len(tmpRowByKey)),
			zap.Duration("prepare-cost", prepareCost),
			zap.Duration("scan-cost", scanCost),
			zap.Duration("callback-cost", callbackCost),
			zap.Duration("callback-filter-cost", callbackFilterCost),
			zap.Duration("callback-union-cost", callbackUnionCost),
			zap.Duration("output-cost", outputCost),
			zap.Duration("total-cost", time.Since(start)),
		}
		if err != nil {
			fields = append(fields, zap.Error(err))
			logutil.Warn("DataBranch-LCA-ReaderFallback-Error", fields...)
			return
		}
		logutil.Info("DataBranch-LCA-ReaderFallback-Done", fields...)
	}()

	scanStart := time.Now()
	err = scan(
		ctx,
		"lca-reader-fallback",
		ses,
		tblStuff.lcaProbeTableID(ctx),
		snapshotTS,
		lcaScanRel,
		lcaLayout.attrs,
		lcaLayout.types,
		pkFilterExpr,
		0,
		func(readBatch *batch.Batch) error {
			callbackStart := time.Now()
			callbackMu.Lock()
			defer func() {
				callbackCost += time.Since(callbackStart)
				callbackMu.Unlock()
			}()
			scannedBatchCnt++
			scannedRowCnt += readBatch.RowCount()
			readPK := readBatch.Vecs[lcaPKIdx]
			sels := make([]int64, 0, readBatch.RowCount())
			keys := make([]string, 0, readBatch.RowCount())
			filterStart := time.Now()
			for row := 0; row < readBatch.RowCount(); row++ {
				key := string(readPK.GetRawBytesAt(row))
				if _, ok := inputKeys[key]; !ok {
					continue
				}
				if _, exists := tmpRowByKey[key]; exists {
					duplicateRows++
					continue
				}
				sels = append(sels, int64(row))
				keys = append(keys, key)
			}
			callbackFilterCost += time.Since(filterStart)
			if len(sels) == 0 {
				return nil
			}
			base := tmp.Vecs[0].Length()
			unionStart := time.Now()
			for colIdx := range lcaLayout.attrs {
				if err = tmp.Vecs[colIdx].Union(readBatch.Vecs[colIdx], sels, mp); err != nil {
					return err
				}
			}
			for i, key := range keys {
				tmpRowByKey[key] = base + i
			}
			acceptedRowCnt += len(sels)
			callbackUnionCost += time.Since(unionStart)
			return nil
		},
	)
	scanCost = time.Since(scanStart)
	if err != nil {
		return executor.Result{}, err
	}
	logutil.Info(
		"DataBranch-LCA-ReaderFallback-ScanDone",
		zap.Uint64("table-id", tblStuff.lcaProbeTableID(ctx)),
		zap.String("table-name", lcaTblDef.Name),
		zap.Int("scan-batch-cnt", scannedBatchCnt),
		zap.Int("scan-row-cnt", scannedRowCnt),
		zap.Int("accepted-row-cnt", acceptedRowCnt),
		zap.Int("dedup-row-cnt", duplicateRows),
		zap.Int("accepted-key-cnt", len(tmpRowByKey)),
	)

	out := batch.NewWithSize(len(tblStuff.def.colNames) + 1)
	out.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	for i, typ := range tblStuff.def.colTypes {
		out.Vecs[i+1] = vector.NewVec(typ)
	}
	defer func() {
		if err != nil {
			out.Clean(mp)
		}
	}()

	outputStart := time.Now()
	orderedIdx := make([]int64, rowCount)
	sels := make([]int64, rowCount)
	missedRows := make([]uint64, 0)
	hasAnyHit := false
	for i := 0; i < rowCount; i++ {
		orderedIdx[i] = int64(i)
		if rowIdx, ok := tmpRowByKey[string(pkVec.GetRawBytesAt(i))]; ok {
			sels[i] = int64(rowIdx)
			hasAnyHit = true
		} else {
			missedRows = append(missedRows, uint64(i))
		}
	}

	if err = vector.AppendFixedList(out.Vecs[0], orderedIdx, nil, mp); err != nil {
		return executor.Result{}, err
	}

	sourceIdxByTarget := make([]int, len(tblStuff.def.colNames))
	for i := range sourceIdxByTarget {
		sourceIdxByTarget[i] = -1
	}
	for sourceIdx, targetIdx := range lcaLayout.targetIdxes {
		sourceIdxByTarget[targetIdx] = sourceIdx
	}
	if !hasAnyHit {
		for colIdx := range tblStuff.def.colNames {
			nullConst := vector.NewConstNull(tblStuff.def.colTypes[colIdx], rowCount, mp)
			err = out.Vecs[colIdx+1].UnionBatch(nullConst, 0, rowCount, nil, mp)
			nullConst.Free(mp)
			if err != nil {
				return executor.Result{}, err
			}
		}
	} else {
		for targetIdx, sourceIdx := range sourceIdxByTarget {
			if sourceIdx < 0 {
				nullConst := vector.NewConstNull(tblStuff.def.colTypes[targetIdx], rowCount, mp)
				err = out.Vecs[targetIdx+1].UnionBatch(nullConst, 0, rowCount, nil, mp)
				nullConst.Free(mp)
				if err != nil {
					return executor.Result{}, err
				}
				continue
			}
			if err = out.Vecs[targetIdx+1].Union(tmp.Vecs[sourceIdx], sels, mp); err != nil {
				return executor.Result{}, err
			}
			for _, rowIdx := range missedRows {
				nulls.Add(out.Vecs[targetIdx+1].GetNulls(), rowIdx)
			}
		}
	}
	out.SetRowCount(rowCount)
	sqlRet.Batches = []*batch.Batch{out}
	outputCost = time.Since(outputStart)
	logutil.Info(
		"DataBranch-LCA-ReaderFallback-Output",
		zap.Uint64("table-id", tblStuff.lcaProbeTableID(ctx)),
		zap.String("table-name", lcaTblDef.Name),
		zap.Int("output-rows", rowCount),
		zap.Bool("has-any-hit", hasAnyHit),
		zap.Int("missed-rows", len(missedRows)),
		zap.Int("matched-keys", len(tmpRowByKey)),
	)
	return sqlRet, nil
}

func hashDiff(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tblStuff tableStuff,
	dagInfo branchMetaInfo,
	copt compositeOption,
	emit emitFunc,
	tarHandle []engine.ChangesHandle,
	openBase dataBranchChangeOpener,
	pickKeyHashmap databranchutils.BranchHashmap,
) (
	err error,
) {
	start := time.Now()
	var (
		buildBaseCost   time.Duration
		buildTargetCost time.Duration
		diffCost        time.Duration
	)

	var (
		baseHandle           []engine.ChangesHandle
		baseDataHashmap      databranchutils.BranchHashmap
		baseTombstoneHashmap databranchutils.BranchHashmap

		tarDataHashmap      databranchutils.BranchHashmap
		tarTombstoneHashmap databranchutils.BranchHashmap
	)

	defer func() {
		closeDataBranchChangeHandles(baseHandle)
		if baseDataHashmap != nil {
			baseDataHashmap.Close()
		}
		if baseTombstoneHashmap != nil {
			baseTombstoneHashmap.Close()
		}
		if tarDataHashmap != nil {
			tarDataHashmap.Close()
		}
		if tarTombstoneHashmap != nil {
			tarTombstoneHashmap.Close()
		}

		fields := []zap.Field{
			zap.Int("base-handle-cnt", len(baseHandle)),
			zap.Int("target-handle-cnt", len(tarHandle)),
			zap.Bool("has-lca", dagInfo.hasLCA()),
			zap.Duration("build-base-cost", buildBaseCost),
			zap.Duration("build-target-cost", buildTargetCost),
			zap.Duration("diff-cost", diffCost),
			zap.Duration("total-cost", time.Since(start)),
		}
		if err != nil {
			fields = append(fields, zap.Error(err))
			logutil.Warn("DataBranch-HashDiff-Error", fields...)
			return
		}
		logutil.Info("DataBranch-HashDiff-Done", fields...)
	}()

	var sourceKeys, destinationKeys, recoveryKeys dataBranchKeySet
	var sourceKeysInMemory bool
	if pickKeyHashmap != nil {
		sourceKeys = dataBranchKeySet{pickKeyHashmap}
		destinationKeys = sourceKeys
	}
	// MERGE and restored ACCEPT write only keys affected on the source.
	// Reuse that key scope so restored ACCEPT does not index every
	// materialized destination row when the bounded source window is small.
	restoredDelta := dagInfo.restoredPick != nil && dagInfo.restoredPick.applySourceDelta
	mergeDelta := copt.merge && dagInfo.hasLCA() && !tblStuff.lcaHasZeroHistory
	buildSourceFirst := (mergeDelta || restoredDelta) && tblStuff.def.pkKind != fakeKind
	var mergeHashmapOptions []databranchutils.BranchHashmapOption
	if copt.merge && dagInfo.hasLCA() {
		// Reconciliation and insert matching probe keys in batches. Use the
		// same spill buckets on both sides to keep those probes local.
		mergeHashmapOptions = append(mergeHashmapOptions, databranchutils.WithBranchHashmapSpillBucketCount(dataBranchMergeSpillBuckets))
	}
	buildSource := func(stuff *tableStuff) error {
		start := time.Now()
		var buildErr error
		tarDataHashmap, tarTombstoneHashmap, buildErr = buildHashmapForTable(
			ctx, ses.proc.Mp(), stuff, tarHandle, "target", sourceKeys, mergeHashmapOptions...,
		)
		buildTargetCost = time.Since(start)
		return buildErr
	}

	sourceBatchLimit := 0
	if buildSourceFirst {
		sourceStuff := tblStuff
		if err = buildSource(&sourceStuff); err != nil {
			return
		}
		sourceBatchLimit = sourceStuff.maxTombstoneBatchCnt
		// Include both live-row and tombstone keys when checking destination
		// conflicts with source deletes and primary-key changes.
		var changedKeys dataBranchKeySet
		if tarDataHashmap.ItemCount() > 0 {
			changedKeys = append(changedKeys, tarDataHashmap)
		}
		if tarTombstoneHashmap.ItemCount() > 0 {
			changedKeys = append(changedKeys, tarTombstoneHashmap)
		}
		if len(changedKeys) == 0 {
			return nil
		}
		// Batch probes into a spilled hashmap repeatedly scan its disk buckets.
		// Filter destination changes only when those probes stay in memory.
		recoveryKeys = changedKeys
		sourceKeysInMemory = tarDataHashmap.CanProbeInMemory() && tarTombstoneHashmap.CanProbeInMemory()
		if sourceKeysInMemory {
			destinationKeys = changedKeys
		}
	}

	buildBaseStart := time.Now()
	baseCtx := ctx
	if len(recoveryKeys) != 0 {
		pkType := tblStuff.def.colTypes[tblStuff.def.pkColIdx]
		scope := engine.VisibleStateKeyScope{ProbeType: pkType}
		if sourceKeysInMemory {
			scope.LoadKeys = func(ctx context.Context, mp *mpool.MPool) (*vector.Vector, error) {
				return recoveryKeys.visibleStateKeys(ctx, mp, pkType)
			}
			scope.LoadSelector = func(ctx context.Context) (engine.VisibleStateRowSelector, error) {
				return func(pk *vector.Vector) ([]int64, error) {
					return recoveryKeys.selectRows(ctx, pk)
				}, nil
			}
		} else {
			resources := &dataBranchVisibleStateRecoveryResources{allocator: tblStuff.hashmapAllocator}
			var once sync.Once
			var keyFilter *dataBranchSpilledKeyFilter
			var keyFilterErr error
			defer func() { keyFilter.close() }()
			scope.LoadSelector = func(ctx context.Context) (engine.VisibleStateRowSelector, error) {
				once.Do(func() {
					keyFilter, keyFilterErr = recoveryKeys.buildSpilledKeyFilter(ctx, resources)
				})
				if keyFilter == nil {
					return nil, keyFilterErr
				}
				return keyFilter.selectRows, nil
			}
		}
		baseCtx = engine.WithVisibleStateKeyScope(ctx, scope)
	}
	if baseHandle, err = openBase(baseCtx); err != nil {
		return
	}
	if baseDataHashmap, baseTombstoneHashmap, err = buildHashmapForTable(
		baseCtx, ses.proc.Mp(), &tblStuff, baseHandle, "base", destinationKeys, mergeHashmapOptions...,
	); err != nil {
		return
	}
	buildBaseCost = time.Since(buildBaseStart)

	if !buildSourceFirst {
		if err = buildSource(&tblStuff); err != nil {
			return
		}
	} else if sourceBatchLimit > 0 &&
		(tblStuff.maxTombstoneBatchCnt == 0 || sourceBatchLimit < tblStuff.maxTombstoneBatchCnt) {
		tblStuff.maxTombstoneBatchCnt = sourceBatchLimit
	}

	diffStart := time.Now()
	if !dagInfo.hasSharedCollectionHistory() || tblStuff.lcaHasZeroHistory {
		if tblStuff.pickSourceBefore.relation != nil && tarTombstoneHashmap.ItemCount() > 0 {
			if err = resolveRestoredPickSourceDelta(ctx, ses, bh, tblStuff, emit, tarDataHashmap, tarTombstoneHashmap); err != nil {
				return
			}
		}
		if err = hashDiffIfNoLCA(
			ctx, ses, tblStuff, copt, emit,
			tarDataHashmap, tarTombstoneHashmap,
			baseDataHashmap, baseTombstoneHashmap,
		); err != nil {
			return
		}
	} else {
		if err = hashDiffIfHasLCA(
			ctx, ses, bh, dagInfo, tblStuff, copt, emit,
			tarDataHashmap, tarTombstoneHashmap,
			baseDataHashmap, baseTombstoneHashmap,
		); err != nil {
			return
		}
	}
	diffCost = time.Since(diffStart)

	return
}

// discardSkippedUpdates drops conflicts before the source probes the shared
// ancestor. Each matching key was resolved against that same snapshot while
// collecting the destination changes. Consume its replacement row too so it
// cannot later be emitted as a standalone insert.
func (keys dataBranchKeySet) discardSkippedUpdates(
	ctx context.Context, tombstones *batch.Batch, data databranchutils.BranchHashmap, mp *mpool.MPool,
) error {
	pk := tombstones.Vecs[0]
	skipped, err := keys.selectRows(ctx, pk)
	if err != nil || len(skipped) == 0 {
		return err
	}
	probe := pk
	if len(skipped) < tombstones.RowCount() {
		probe = vector.NewVec(*pk.GetType())
		defer probe.Free(mp)
		if err := probe.Union(pk, skipped, mp); err != nil {
			return err
		}
	}
	if _, err := data.PopByVectorsStream(ctx, []*vector.Vector{probe}, false, nil); err != nil {
		return err
	}
	tombstones.Shrink(skipped, true)
	return nil
}

// sideTableStuffForLCAProbe makes sibling PICK probe each side's own fork
// parent generation with that side's column names, so the conflict baseline
// is the state each side inherited.
func sideTableStuffForLCAProbe(
	tblStuff tableStuff, copt compositeOption, dagInfo branchMetaInfo, tarSP, baseSP types.TS, forBase bool,
) tableStuff {
	if copt.preservePickConflicts {
		_, _, bothForked := dagInfo.lcaProbeAnchors(tarSP, baseSP)
		if bothForked {
			tarTableID, baseTableID := dagInfo.lcaProbeTableIDs(true)
			probeTableID := tarTableID
			names := tblStuff.def.tarLCAColNames
			if forBase {
				probeTableID = baseTableID
				names = tblStuff.def.baseLCAColNames
			}
			if probeTableID != 0 && probeTableID != dagInfo.lcaTableId {
				tblStuff.lcaProbeTableId = probeTableID
			}
			if len(names) > 0 {
				tblStuff.def.lcaColNames = names
			}
		}
	}
	return tblStuff
}

func hashDiffIfHasLCA(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	dagInfo branchMetaInfo,
	tblStuff tableStuff,
	copt compositeOption,
	emit emitFunc,
	tarDataHashmap databranchutils.BranchHashmap,
	tarTombstoneHashmap databranchutils.BranchHashmap,
	baseDataHashmap databranchutils.BranchHashmap,
	baseTombstoneHashmap databranchutils.BranchHashmap,
) (err error) {

	// Resolve the LCA probe snapshots once; see lcaProbeSnapshots.
	tarSP, baseSP := tblStuff.resolvedSnapshots(ses)
	tarLCAProbe, baseLCAProbe := dagInfo.lcaProbeSnapshots(tarSP, baseSP, copt.preservePickConflicts)
	// A parent created earlier in the same explicit transaction has no
	// catalog state at the pre-commit CloneTS recorded by its child.  Both
	// tables become visible together, so the parent's creation commit is the
	// earliest valid (and equivalent) LCA probe for that zero-history edge.
	if !tblStuff.lcaStart.IsEmpty() {
		if tarLCAProbe.LT(&tblStuff.lcaStart) {
			tarLCAProbe = tblStuff.lcaStart
		}
		if baseLCAProbe.LT(&tblStuff.lcaStart) {
			baseLCAProbe = tblStuff.lcaStart
		}
	}
	if canCompareFakePKDeltas(ctx, tblStuff, dagInfo, copt, tarLCAProbe, baseLCAProbe) {
		equal, err := equalFakePKDeltas(ctx, ses, bh, tblStuff, tarLCAProbe,
			tarDataHashmap, tarTombstoneHashmap, baseDataHashmap, baseTombstoneHashmap)
		if err != nil {
			return err
		}
		if equal {
			return nil
		}
	}

	var (
		wg        sync.WaitGroup
		atomicErr atomic.Value

		baseDeleteBatches  []batchWithKind
		baseUpdateBatches  []batchWithKind
		restoreMissingKeys = make(map[string]struct{})
		mergeDeletes       databranchutils.BranchHashmap
		mergeUpdates       databranchutils.BranchHashmap
		mergeConflictKeys  dataBranchKeySet
		mergeNativeUpdates databranchutils.BranchHashmap
		// A source update reaches this matcher as a delete of its LCA row followed
		// by an insert of its replacement row. Record destination updates that
		// changed an indexed special column so their source replacement can use a
		// full-row native UPDATE even after the destination batch is consumed.
		destinationChangedIndexedSpecialKeys = make(map[string]struct{})
		sourceNativeUpdateKeys               = make(map[string]struct{})
	)
	defer func() {
		if mergeNativeUpdates != nil {
			if closeErr := mergeNativeUpdates.Close(); err == nil && closeErr != nil {
				err = closeErr
			}
		}
		for _, keys := range mergeConflictKeys {
			if closeErr := keys.Close(); err == nil && closeErr != nil {
				err = closeErr
			}
		}
	}()

	indexMergeConflicts := copt.merge && copt.expandUpdate && copt.conflictOpt != nil &&
		!copt.preservePickConflicts && tblStuff.def.pkKind != fakeKind

	rememberDestinationChangedIndexedSpecialKeys := func(wrapped batchWithKind) error {
		if copt.conflictOpt == nil || copt.conflictOpt.Opt != tree.CONFLICT_ACCEPT ||
			!copt.expandUpdate || !wrapped.fromUpdate || !wrapped.requiresNativeUpdate ||
			wrapped.kind != diffInsert {
			return nil
		}
		for rowIdx := range wrapped.batch.RowCount() {
			key, keyErr := extractPKAsString(ses, tblStuff, wrapped.batch, rowIdx)
			if keyErr != nil {
				return keyErr
			}
			destinationChangedIndexedSpecialKeys[key] = struct{}{}
		}
		return nil
	}

	handleBaseDeleteAndUpdates := func(wrapped batchWithKind) error {
		wrapped.side = diffSideBase
		if indexMergeConflicts {
			defer tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
			// With a real primary key, the old image of every destination
			// update is already a delete. Retain only the needed keys, with
			// the statement allocator and the existing spill path.
			if wrapped.batch.RowCount() == 0 {
				return nil
			}
			// A destination update that changed a special indexed value needs a
			// native source replacement under ACCEPT. Keep its keys in a separate
			// spillable store so they are not treated as delete/conflict keys.
			if wrapped.kind == diffInsert && wrapped.fromUpdate && wrapped.requiresNativeUpdate && copt.conflictOpt.Opt == tree.CONFLICT_ACCEPT {
				if mergeNativeUpdates == nil {
					store, err := databranchutils.NewBranchHashmap(
						databranchutils.WithBranchHashmapAllocator(tblStuff.hashmapAllocator),
						databranchutils.WithBranchHashmapMetadataBudget(tblStuff.hashmapAllocator.metadataBudget()),
						databranchutils.WithBranchHashmapSpillBucketCount(dataBranchMergeSpillBuckets),
						databranchutils.WithBranchHashmapStrictCapacity(),
					)
					if err != nil {
						return err
					}
					mergeNativeUpdates = store
				}
				pk := wrapped.batch.Vecs[tblStuff.def.pkColIdx]
				return mergeNativeUpdates.PutByVectorsWithContext(ctx, []*vector.Vector{pk}, []int{0})
			}
			if wrapped.kind != diffDelete {
				return nil
			}
			keys := &mergeDeletes
			if wrapped.fromUpdate {
				if copt.conflictOpt.Opt == tree.CONFLICT_ACCEPT {
					return nil
				}
				keys = &mergeUpdates
			}
			if *keys == nil {
				store, err := databranchutils.NewBranchHashmap(
					databranchutils.WithBranchHashmapAllocator(tblStuff.hashmapAllocator),
					databranchutils.WithBranchHashmapMetadataBudget(tblStuff.hashmapAllocator.metadataBudget()),
					databranchutils.WithBranchHashmapSpillBucketCount(dataBranchMergeSpillBuckets),
					databranchutils.WithBranchHashmapStrictCapacity(),
				)
				if err != nil {
					return err
				}
				*keys = store
				mergeConflictKeys = append(mergeConflictKeys, store)
			}
			pk := wrapped.batch.Vecs[tblStuff.def.pkColIdx]
			return (*keys).PutByVectorsWithContext(ctx, []*vector.Vector{pk}, []int{0})
		}
		if err2 := sortDataBranchBatchByPrimaryKey(
			wrapped.batch, tblStuff.def.pkColIdx, ses.proc.Mp(),
		); err2 != nil {
			return err2
		}
		if wrapped.kind == diffDelete {
			baseDeleteBatches = append(baseDeleteBatches, wrapped)
		} else {
			if err := rememberDestinationChangedIndexedSpecialKeys(wrapped); err != nil {
				return err
			}
			baseUpdateBatches = append(baseUpdateBatches, wrapped)
		}

		return nil
	}

	conflictError := func(wrapped batchWithKind, baseName, baseKind string, row int) error {
		tarRow := make([]any, 1)
		tarVec := wrapped.batch.Vecs[tblStuff.def.pkColIdx]
		if err := extractDataBranchSQLRowValue(ctx, ses, tarVec, 0, tarRow, row); err != nil {
			return err
		}
		buf := acquireBuffer(tblStuff.bufPool)
		defer releaseBuffer(tblStuff.bufPool, buf)
		if err := formatValIntoString(ses, tarRow[0], tblStuff.def.colTypes[tblStuff.def.pkColIdx], buf); err != nil {
			return err
		}
		return moerr.NewInternalErrorNoCtxf(
			"conflict: %s %s and %s %s on pk(%v) with different values",
			wrapped.name, wrapped.kind, baseName, baseKind, buf.String(),
		)
	}

	handleTarDeleteAndUpdates := func(wrapped batchWithKind) (err2 error) {
		wrapped.side = diffSideTarget
		var pickConflictBat *batch.Batch
		var restoreRows []int64
		pk := wrapped.batch.Vecs[tblStuff.def.pkColIdx]
		if wrapped.kind == diffInsert && wrapped.fromUpdate {
			if indexMergeConflicts && mergeDeletes != nil && copt.conflictOpt.Opt == tree.CONFLICT_ACCEPT {
				restoreRows, err2 = dataBranchKeySet{mergeDeletes}.selectRows(ctx, pk)
				if err2 != nil {
					tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
					return err2
				}
			} else if len(restoreMissingKeys) != 0 {
				for rowIdx := range wrapped.batch.RowCount() {
					key, err := extractPKAsString(ses, tblStuff, wrapped.batch, rowIdx)
					if err != nil {
						tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
						return err
					}
					if _, restore := restoreMissingKeys[key]; restore {
						restoreRows = append(restoreRows, int64(rowIdx))
						delete(restoreMissingKeys, key)
					}
				}
			}
		}
		if len(restoreRows) > 0 {
			restoreBat := tblStuff.retPool.acquireRetBatch(tblStuff, false)
			if err2 = restoreBat.Union(wrapped.batch, restoreRows, ses.proc.Mp()); err2 != nil {
				tblStuff.retPool.releaseRetBatch(restoreBat, false)
				tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
				return err2
			}
			restored := wrapped
			restored.batch = restoreBat
			restored.restoreMissing = true
			stop, err := emitBatch(emit, restored, false, tblStuff.retPool)
			if err != nil || stop || len(restoreRows) == wrapped.batch.RowCount() {
				tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
				return err
			}
			wrapped.batch.Shrink(restoreRows, true)
		}
		if indexMergeConflicts {
			keys := mergeConflictKeys
			if copt.conflictOpt.Opt == tree.CONFLICT_ACCEPT &&
				(wrapped.kind != diffDelete || wrapped.fromUpdate) {
				keys = nil
			}
			if len(keys) > 0 {
				matched, err := keys.selectRows(ctx, pk)
				if err != nil {
					tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
					return err
				}
				if len(matched) > 0 && copt.conflictOpt.Opt == tree.CONFLICT_FAIL {
					err = conflictError(wrapped, tblStuff.baseRel.GetTableName(), diffDelete, int(matched[0]))
					tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
					return err
				}
				if len(matched) > 0 {
					wrapped.batch.Shrink(matched, true)
				}
			}
			if wrapped.batch.RowCount() > 0 && mergeNativeUpdates != nil &&
				wrapped.kind == diffInsert && wrapped.fromUpdate && !wrapped.requiresNativeUpdate &&
				copt.conflictOpt.Opt == tree.CONFLICT_ACCEPT {
				matched, err := dataBranchKeySet{mergeNativeUpdates}.selectRows(ctx, wrapped.batch.Vecs[tblStuff.def.pkColIdx])
				if err != nil {
					tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
					return err
				}
				if len(matched) > 0 {
					nativeBat := tblStuff.retPool.acquireRetBatch(tblStuff, false)
					if err := nativeBat.Union(wrapped.batch, matched, ses.proc.Mp()); err != nil {
						tblStuff.retPool.releaseRetBatch(nativeBat, false)
						tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
						return err
					}
					nativeWrapped := wrapped
					nativeWrapped.batch = nativeBat
					nativeWrapped.requiresNativeUpdate = true
					stop, err := emitBatch(emit, nativeWrapped, false, tblStuff.retPool)
					if err != nil || stop || len(matched) == wrapped.batch.RowCount() {
						tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
						return err
					}
					wrapped.batch.Shrink(matched, true)
				}
			}
			if wrapped.batch.RowCount() == 0 {
				tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
				return nil
			}
			_, err := emitBatch(emit, wrapped, false, tblStuff.retPool)
			return err
		}
		if copt.conflictOpt != nil && copt.conflictOpt.Opt == tree.CONFLICT_ACCEPT &&
			copt.expandUpdate && wrapped.kind == diffInsert && wrapped.fromUpdate &&
			!wrapped.requiresNativeUpdate {
			for rowIdx := range wrapped.batch.RowCount() {
				key, keyErr := extractPKAsString(ses, tblStuff, wrapped.batch, rowIdx)
				if keyErr != nil {
					return keyErr
				}
				if _, changed := destinationChangedIndexedSpecialKeys[key]; changed {
					sourceNativeUpdateKeys[key] = struct{}{}
				}
			}
		}
		if len(baseUpdateBatches) == 0 && len(baseDeleteBatches) == 0 && len(sourceNativeUpdateKeys) == 0 {
			// no need to check conflict
			if stop, e := emitBatch(emit, wrapped, false, tblStuff.retPool); e != nil {
				return e
			} else if stop {
				return nil
			}
			return nil
		}

		if err2 = sortDataBranchBatchByPrimaryKey(
			wrapped.batch, tblStuff.def.pkColIdx, ses.proc.Mp(),
		); err2 != nil {
			return err2
		}

		appendPickConflict := func(baseWrapped batchWithKind, rowIdx int) error {
			if !copt.preservePickConflicts || copt.conflictOpt == nil ||
				copt.conflictOpt.Opt != tree.CONFLICT_ACCEPT {
				return nil
			}
			if pickConflictBat == nil {
				pickConflictBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
			}
			return pickConflictBat.UnionOne(baseWrapped.batch, int64(rowIdx), ses.proc.Mp())
		}

		resolveConflict := func(
			tarWrapped, baseWrapped batchWithKind, i, j int,
		) (dropSource, dropDestination bool, err error) {
			if copt.conflictOpt == nil {
				if tarWrapped.kind != baseWrapped.kind {
					return false, false, nil
				}
				cmp, err := compareRowInWrappedBatches(ctx, ses, tblStuff, i, j, true, tarWrapped, baseWrapped)
				return cmp == 0, cmp == 0, err
			}
			switch copt.conflictOpt.Opt {
			case tree.CONFLICT_ACCEPT:
				if tarWrapped.kind == diffDelete && tarWrapped.fromUpdate &&
					baseWrapped.kind == diffDelete && !baseWrapped.fromUpdate {
					key, err := extractPKAsString(ses, tblStuff, tarWrapped.batch, i)
					if err != nil {
						return false, false, err
					}
					restoreMissingKeys[key] = struct{}{}
				}
				if tarWrapped.kind == diffDelete && baseWrapped.kind == diffDelete &&
					!tarWrapped.fromUpdate && !baseWrapped.fromUpdate {
					cmp, err := compareRowInWrappedBatches(ctx, ses, tblStuff, i, j, true, tarWrapped, baseWrapped)
					if err != nil || cmp == 0 {
						return cmp == 0, cmp == 0, err
					}
				}
				return false, true, appendPickConflict(baseWrapped, j)
			case tree.CONFLICT_SKIP:
				// Both halves of an update must see the destination conflict.
				return true, tarWrapped.kind != diffDelete || !tarWrapped.fromUpdate, nil
			default:
				return false, false, conflictError(tarWrapped, baseWrapped.name, baseWrapped.kind, i)
			}
		}

		checkConflict := func(tarWrapped, baseWrapped batchWithKind) (sels1, sels2 []int64, err3 error) {
			var (
				cmp     int
				tarVec  = tarWrapped.batch.Vecs[tblStuff.def.pkColIdx]
				baseVec = baseWrapped.batch.Vecs[tblStuff.def.pkColIdx]
			)

			i, j := 0, 0
			for i < tarVec.Length() && j < baseVec.Length() {
				if cmp, err3 = compareDataBranchPrimaryKeyInVectors(
					ctx, ses, i, j, tarVec, baseVec,
				); err3 != nil {
					return
				}

				if cmp == 0 {
					dropSource, dropDestination, err := resolveConflict(tarWrapped, baseWrapped, i, j)
					if err != nil {
						return nil, nil, err
					}
					if dropSource {
						sels1 = append(sels1, int64(i))
					}
					if dropDestination {
						sels2 = append(sels2, int64(j))
					}
					i++
					j++
				} else if cmp < 0 {
					// tarVal < baseVal
					i++
				} else {
					// tarVal > baseVal
					j++
				}
			}

			return
		}

		compareWithBaseBatches := func(baseWrappedList []batchWithKind) (err3 error) {
			for _, baseWrapped := range baseWrappedList {
				var (
					sels1 []int64
					sels2 []int64
				)
				if sels1, sels2, err3 = checkConflict(wrapped, baseWrapped); err3 != nil {
					return
				} else {
					if len(sels1) != 0 {
						wrapped.batch.Shrink(sels1, true)
					}

					if len(sels2) != 0 {
						baseWrapped.batch.Shrink(sels2, true)
					}
				}

				if wrapped.batch.RowCount() == 0 {
					break
				}
			}

			return
		}

		if err2 = compareWithBaseBatches(baseDeleteBatches); err2 != nil {
			return
		}
		removeEmpty := func(t batchWithKind) bool {
			if t.batch.RowCount() > 0 {
				return false
			}
			tblStuff.retPool.releaseRetBatch(t.batch, false)
			return true
		}
		baseDeleteBatches = plan2.RemoveIf(baseDeleteBatches, removeEmpty)
		if err2 = compareWithBaseBatches(baseUpdateBatches); err2 != nil {
			return
		}
		baseUpdateBatches = plan2.RemoveIf(baseUpdateBatches, removeEmpty)

		if pickConflictBat != nil {
			if stop, e := emitBatch(emit, batchWithKind{
				batch:          pickConflictBat,
				kind:           diffDelete,
				name:           tblStuff.baseRel.GetTableName(),
				side:           diffSideBase,
				hasReplacement: wrapped.kind == diffInsert || wrapped.fromUpdate,
			}, false, tblStuff.retPool); e != nil {
				return e
			} else if stop {
				return nil
			}
		}
		if len(sourceNativeUpdateKeys) != 0 {
			var nativeUpdateBat *batch.Batch
			nativeUpdateBat, err2 = splitDataBranchBatchForNativeUpdate(
				ses, tblStuff, wrapped.batch, sourceNativeUpdateKeys,
			)
			if err2 != nil {
				return
			}
			if nativeUpdateBat != nil {
				nativeWrapped := wrapped
				nativeWrapped.batch = nativeUpdateBat
				nativeWrapped.requiresNativeUpdate = true
				if stop, e := emitBatch(emit, nativeWrapped, false, tblStuff.retPool); e != nil {
					tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
					return e
				} else if stop {
					tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
					return nil
				}
			}
		}
		if wrapped.batch.RowCount() == 0 {
			tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
			return nil
		}

		stop, e := emitBatch(emit, wrapped, false, tblStuff.retPool)
		if e != nil {
			return e
		}
		if stop {
			return nil
		}

		return
	}

	newCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	asyncDelsAndUpdatesHandler := func(forBase bool, tmpCh chan batchWithKind) (err2 error) {
		var (
			branchTS         = baseLCAProbe
			hashmap1         = baseDataHashmap
			hashmap2         = baseTombstoneHashmap
			name             = tblStuff.baseRel.GetTableName()
			skippedConflicts dataBranchKeySet
		)

		if !forBase {
			branchTS = tarLCAProbe
			hashmap1 = tarDataHashmap
			hashmap2 = tarTombstoneHashmap
			name = tblStuff.tarRel.GetTableName()
			// Splitting a tombstone batch must not make spilled source
			// data buckets get scanned twice.
			if indexMergeConflicts && copt.conflictOpt.Opt == tree.CONFLICT_SKIP &&
				len(mergeConflictKeys) > 0 && tarLCAProbe.Equal(&baseLCAProbe) &&
				hashmap1.CanProbeInMemory() {
				for _, keys := range mergeConflictKeys {
					if !keys.CanProbeInMemory() {
						skippedConflicts = nil
						break
					}
					skippedConflicts = append(skippedConflicts, keys)
				}
			}
		}

		wg.Add(1)
		sideStuff := sideTableStuffForLCAProbe(tblStuff, copt, dagInfo, tarSP, baseSP, forBase)
		if err2 = tblStuff.worker.Submit(func() {
			defer func() {
				close(tmpCh)
				tmpCh = nil
				wg.Done()
			}()

			if err3 := findDeleteAndUpdateBat(
				newCtx, ses, bh, sideStuff, name,
				func() int {
					if forBase {
						return diffSideBase
					}
					return diffSideTarget
				}(),
				func(wrapped batchWithKind) error {
					select {
					case <-newCtx.Done():
						tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
						return newCtx.Err()
					case tmpCh <- wrapped:
						return nil
					}
				},
				branchTS, copt.expandUpdate, false, hashmap1, hashmap2, skippedConflicts,
			); err3 != nil {
				atomicErr.Store(err3)
			}
		}); err2 != nil {
			wg.Done()
			return
		}
		return nil
	}

	stepHandler := func(forBase bool) (err2 error) {
		var (
			tmpCh = make(chan batchWithKind, 1)
			first error
		)

		if err2 = asyncDelsAndUpdatesHandler(forBase, tmpCh); err2 != nil {
			return err2
		}

		for wrapped := range tmpCh {
			if first != nil {
				tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
				continue
			}

			select {
			case <-ctx.Done():
				first = ctx.Err()
				cancel()
				tblStuff.retPool.releaseRetBatch(wrapped.batch, false)
				continue
			default:
				if forBase {
					err2 = handleBaseDeleteAndUpdates(wrapped)
				} else {
					err2 = handleTarDeleteAndUpdates(wrapped)
				}

				if errors.Is(err2, context.Canceled) && ctx.Err() == nil {
					err2 = nil
					cancel()
				}
			}

			if err2 != nil {
				first = err2
				cancel()
			}
		}

		wg.Wait()
		if first != nil {
			return first
		}

		if atomicErr.Load() != nil {
			return atomicErr.Load().(error)
		}

		return first
	}

	// phase 1: handle base dels and updates on lca
	if err = stepHandler(true); err != nil {
		return
	}
	// phase2: handle tar dels and updates on lca
	if err = stepHandler(false); err != nil {
		return
	}
	if len(restoreMissingKeys) != 0 {
		return moerr.NewInternalErrorNoCtxf(
			"data branch source update is missing %d replacement row(s)",
			len(restoreMissingKeys),
		)
	}

	// what can I do with these left base updates/inserts ?
	if copt.conflictOpt == nil {
		stopped := false
		for i, w := range baseUpdateBatches {
			var stop bool
			if stop, err = emitBatch(emit, w, false, tblStuff.retPool); err != nil {
				return err
			}
			if stop {
				stopped = true
				for j := i + 1; j < len(baseUpdateBatches); j++ {
					tblStuff.retPool.releaseRetBatch(baseUpdateBatches[j].batch, false)
				}
				for _, bw := range baseDeleteBatches {
					tblStuff.retPool.releaseRetBatch(bw.batch, false)
				}
				break
			}
		}

		if !stopped {
			for i, w := range baseDeleteBatches {
				var stop bool
				if stop, err = emitBatch(emit, w, false, tblStuff.retPool); err != nil {
					return err
				}
				if stop {
					for j := i + 1; j < len(baseDeleteBatches); j++ {
						tblStuff.retPool.releaseRetBatch(baseDeleteBatches[j].batch, false)
					}
					break
				}
			}
		}
	}

	return diffDataHelper(ctx, ses, copt, tblStuff, emit, tarDataHashmap, baseDataHashmap)
}

func hashDiffIfNoLCA(
	ctx context.Context,
	ses *Session,
	tblStuff tableStuff,
	copt compositeOption,
	emit emitFunc,
	tarDataHashmap databranchutils.BranchHashmap,
	_ databranchutils.BranchHashmap,
	baseDataHashmap databranchutils.BranchHashmap,
	_ databranchutils.BranchHashmap,
) (err error) {
	// buildHashmapForTable already reconciles data versions with tombstones by
	// commit timestamp. Any data row left for a key is the latest live version.
	// In particular, a bounded UPDATE produces a same-commit data+tombstone
	// pair; removing the data merely because the marker remains would erase the
	// update before the two independent tables are compared.
	return diffDataHelper(ctx, ses, copt, tblStuff, emit, tarDataHashmap, baseDataHashmap)
}

func compareRowInWrappedBatches(
	ctx context.Context,
	ses *Session,
	tblStuff tableStuff,
	rowIdx1 int,
	rowIdx2 int,
	skipPKCols bool,
	wrapped1 batchWithKind,
	wrapped2 batchWithKind,
) (int, error) {
	if wrapped1.kind == wrapped2.kind && wrapped1.kind == diffDelete && skipPKCols {
		return 0, nil
	}

	compareIdxes := tblStuff.def.commonIdxes
	if len(compareIdxes) == 0 {
		compareIdxes = tblStuff.def.visibleIdxes // backward compat when commonIdxes not set
	}
	for _, colIdx := range compareIdxes {
		if skipPKCols {
			if slices.Index(tblStuff.def.pkColIdxes, colIdx) != -1 {
				continue
			}
		}

		var (
			vec1 = wrapped1.batch.Vecs[colIdx]
			vec2 = wrapped2.batch.Vecs[colIdx]
		)

		if cmp, err := compareSingleValInVector(
			ctx, ses, rowIdx1, rowIdx2, vec1, vec2,
		); err != nil {
			return 0, err
		} else if cmp != 0 {
			return cmp, nil
		}

	}

	return 0, nil
}

func compareTupleWithBatchRow(
	tblStuff tableStuff,
	tuple types.Tuple,
	bat *batch.Batch,
	rowIdx int,
	skipPKCols bool,
) (int, error) {
	compareIdxes := tblStuff.def.commonIdxes
	if len(compareIdxes) == 0 {
		compareIdxes = tblStuff.def.visibleIdxes // backward compat when commonIdxes not set
	}
	for _, colIdx := range compareIdxes {
		if skipPKCols && slices.Index(tblStuff.def.pkColIdxes, colIdx) != -1 {
			continue
		}
		if colIdx < 0 || colIdx >= bat.VectorCount() {
			return 0, moerr.NewInternalErrorNoCtxf(
				"column index %d out of range for batch width %d",
				colIdx, bat.VectorCount(),
			)
		}
		val, err := getTupleColumnValue(tuple, tblStuff, colIdx)
		if err != nil {
			return 0, err
		}
		cmp, err := compareTupleValueWithVector(val, bat.Vecs[colIdx], rowIdx)
		if err != nil {
			return 0, err
		}
		if cmp != 0 {
			return cmp, nil
		}
	}
	return 0, nil
}

// ACCEPT can apply a source patch when no common data baseline can be
// replayed. Probe the source before the first collected change, then match
// surviving inserts and updates against the destination's current rows.
func resolveRestoredPickSourceDelta(
	ctx context.Context, ses *Session, bh BackgroundExec,
	tables tableStuff, emit emitFunc,
	data, tombstones databranchutils.BranchHashmap,
) error {
	before := tables.pickSourceBefore
	id := before.relation.GetTableID(ctx)
	ts := before.at.ToTimestamp()
	rel, err := getRelationById(ctx, ses, bh, id, &plan.Snapshot{
		Tenant: &plan.SnapshotTenant{TenantID: ses.GetAccountId()},
		TS:     &ts,
	})
	if isMissingDataBranchRelationByID(err) {
		// A root created after the lower bound has no old rows. Require
		// creation evidence before treating a missing catalog row as empty.
		creation, creationErr := getTablesCreationCommitTS(ctx, ses, before.relation, before.relation, []types.TS{before.end, before.end})
		if creationErr == nil && len(creation) != 0 && creation[0].GT(&before.at) {
			return nil
		}
	}
	if err != nil {
		return err
	}
	probe, err := restoredPickBeforeProbe(ctx, ses, bh, tables, rel)
	if err != nil {
		return err
	}
	return findDeleteAndUpdateBat(
		ctx, ses, bh, probe, tables.tarRel.GetTableName(), diffSideTarget,
		func(wrapped batchWithKind) error {
			_, err := emitBatch(emit, wrapped, false, tables.retPool)
			return err
		},
		before.at, false, true, data, tombstones, nil,
	)
}

// Follow the source's schema lineage to the exact generation and snapshot
// being probed. A COPY rename can change both recorded names while keeping
// the column identity across the edge.
func restoredPickBeforeProbe(
	ctx context.Context, ses *Session, bh BackgroundExec, tables tableStuff, before engine.Relation,
) (tableStuff, error) {
	path := tables.pickSourceBefore.path
	start := slices.Index(path.ids, before.GetTableID(ctx))
	if start < 0 {
		return tableStuff{}, moerr.NewInternalError(ctx, "data branch: before-state relation is absent from the source lineage")
	}
	path = path.from(start)
	tarSP, _ := tables.resolvedSnapshots(ses)
	targetDef := tables.tarRel.GetTableDef(ctx)
	defs, _, err := dataBranchPathTableDefs(ctx, ses, bh, tables.tarRel, targetDef, tarSP, path.ids, path.times)
	if err != nil {
		return tableStuff{}, err
	}
	// The lower bound can also precede an in-place rename in the first
	// physical generation. Include both observations of that generation.
	defs = append([]*plan2.TableDef{before.GetTableDef(ctx)}, defs...)
	lineageOnly := append([]bool{false, false}, path.lineageOnly[1:]...)
	probe := tables
	probe.lcaRel = before
	probe.def.lcaColNames = make([]string, len(tables.def.colNames))
	probe.def.tarOnlyIdxes = slices.Clone(tables.def.tarOnlyIdxes)
	for idx, name := range tables.def.colNames {
		if slices.Contains(tables.def.tarOnlyIdxes, idx) {
			continue
		}
		col := catalog.FindColumnByName(targetDef, name)
		reaches, old, _ := dataBranchColumnReachesLCA(defs, lineageOnly, col)
		if !reaches {
			// An unproven historical column must not fall back to a name
			// match, which may pick an older DROP/ADD generation.
			probe.def.tarOnlyIdxes = append(probe.def.tarOnlyIdxes, idx)
			continue
		}
		probe.def.lcaColNames[idx] = old.Name
	}
	return probe, nil
}

func classifyRestoredPickSourceRows(
	ctx context.Context, ses *Session, tables tableStuff, name string,
	send func(batchWithKind) error, data databranchutils.BranchHashmap, before *batch.Batch,
) error {
	defer func() {
		if before != nil {
			tables.retPool.releaseRetBatch(before, false)
		}
	}()
	if before.RowCount() == 0 {
		return nil
	}
	pk := before.Vecs[tables.def.pkColIdx]
	current, err := data.GetByVectorsWithContext(ctx, []*vector.Vector{pk})
	if err != nil {
		return err
	}
	var deletes, unchanged []int64
	for i, match := range current {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !match.Exists {
			deletes = append(deletes, int64(i))
			continue
		}
		if len(match.Rows) == 1 {
			row, _, err := data.DecodeRow(match.Rows[0])
			if err != nil {
				return err
			}
			cmp, err := compareTupleWithBatchRow(tables, row, before, i, tables.def.pkKind != fakeKind)
			if err != nil {
				return err
			}
			if cmp == 0 {
				unchanged = append(unchanged, int64(i))
			}
		}
	}
	if len(unchanged) > 0 {
		keys := vector.NewVec(*pk.GetType())
		defer keys.Free(ses.proc.Mp())
		if err = keys.Union(pk, unchanged, ses.proc.Mp()); err != nil {
			return err
		}
		if _, err = data.PopByVectorsStream(ctx, []*vector.Vector{keys}, false, nil); err != nil {
			return err
		}
	}
	if len(deletes) == 0 {
		return nil
	}
	before.Shrink(deletes, false)
	wrapped := batchWithKind{batch: before, name: name, kind: diffDelete, side: diffSideTarget}
	before = nil
	return send(wrapped)
}

func dataBranchUpdateRequiresNativeUpdateFromBatch(
	tblStuff tableStuff,
	tuple types.Tuple,
	bat *batch.Batch,
	rowIdx int,
) (bool, error) {
	for _, colIdx := range tblStuff.def.indexedSpecialUpdateIdxes {
		if colIdx < 0 || colIdx >= bat.VectorCount() {
			return false, moerr.NewInternalErrorNoCtxf(
				"column index %d out of range for batch width %d",
				colIdx, bat.VectorCount(),
			)
		}
		value, err := getTupleColumnValue(tuple, tblStuff, colIdx)
		if err != nil {
			return false, err
		}
		cmp, err := compareTupleValueWithVector(value, bat.Vecs[colIdx], rowIdx)
		if err != nil {
			return false, err
		}
		if cmp != 0 {
			return true, nil
		}
	}
	return false, nil
}

// splitDataBranchBatchForNativeUpdate moves only the accepted conflict rows
// that need a full-row native UPDATE out of a staged source-update batch. The
// remaining rows retain the bounded staged apply path.
func splitDataBranchBatchForNativeUpdate(
	ses *Session,
	tblStuff tableStuff,
	bat *batch.Batch,
	nativeUpdateKeys map[string]struct{},
) (*batch.Batch, error) {
	if len(nativeUpdateKeys) == 0 {
		return nil, nil
	}

	nativeBat := tblStuff.retPool.acquireRetBatch(tblStuff, false)
	nativeRowIdxes := make([]int64, 0, len(nativeUpdateKeys))
	for rowIdx := range bat.RowCount() {
		key, err := extractPKAsString(ses, tblStuff, bat, rowIdx)
		if err != nil {
			tblStuff.retPool.releaseRetBatch(nativeBat, false)
			return nil, err
		}
		if _, ok := nativeUpdateKeys[key]; !ok {
			continue
		}
		if err := nativeBat.UnionOne(bat, int64(rowIdx), ses.proc.Mp()); err != nil {
			tblStuff.retPool.releaseRetBatch(nativeBat, false)
			return nil, err
		}
		nativeRowIdxes = append(nativeRowIdxes, int64(rowIdx))
		delete(nativeUpdateKeys, key)
	}
	if len(nativeRowIdxes) == 0 {
		tblStuff.retPool.releaseRetBatch(nativeBat, false)
		return nil, nil
	}

	nativeBat.SetRowCount(nativeBat.Vecs[0].Length())
	bat.Shrink(nativeRowIdxes, true)
	return nativeBat, nil
}

func dataBranchUpdateRequiresNativeUpdateFromTuples(
	tblStuff tableStuff,
	left, right types.Tuple,
) (bool, error) {
	for _, colIdx := range tblStuff.def.indexedSpecialUpdateIdxes {
		leftValue, err := getTupleColumnValue(left, tblStuff, colIdx)
		if err != nil {
			return false, err
		}
		rightValue, err := getTupleColumnValue(right, tblStuff, colIdx)
		if err != nil {
			return false, err
		}
		if types.CompareValue(leftValue, rightValue) != 0 {
			return true, nil
		}
	}
	return false, nil
}

func findDeleteAndUpdateBat(
	ctx context.Context, ses *Session, bh BackgroundExec,
	tblStuff tableStuff, tblName string, side int, send func(batchWithKind) error, branchTS types.TS,
	expandUpdate, retainChangedRows bool,
	dataHashmap, tombstoneHashmap databranchutils.BranchHashmap,
	skippedConflicts dataBranchKeySet,
) (err error) {

	maxTombstoneBatchCnt := tblStuff.maxTombstoneBatchCnt
	if maxTombstoneBatchCnt <= 0 {
		maxTombstoneBatchCnt = maxSqlBatchCnt
	}

	if err = tombstoneHashmap.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
		var (
			err2  error
			tuple types.Tuple
			tBat1 = tblStuff.retPool.acquireRetBatch(tblStuff, true)
		)

		processBatch := func(tombBat *batch.Batch) error {
			defer tblStuff.retPool.releaseRetBatch(tombBat, true)
			if len(skippedConflicts) != 0 {
				if err := skippedConflicts.discardSkippedUpdates(ctx, tombBat, dataHashmap, ses.proc.Mp()); err != nil {
					return err
				}
			}
			if tombBat.RowCount() == 0 {
				return nil
			}

			dBat, err2 := handleDelsOnLCA(
				ctx, ses, bh, tombBat, tblStuff, branchTS.ToTimestamp(),
			)
			if err2 != nil {
				return err2
			}

			// merge inserts and deletes on the tar
			// this deletes is not on the lca
			if tombBat.RowCount() > 0 {
				removedLiveRows := 0
				tombRowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](tombBat.Vecs[1])
				for i := 0; i < tombBat.RowCount(); i++ {
					keyBytes := tombBat.Vecs[2].GetBytesAt(i)
					var dataRet databranchutils.GetResult
					if dataRet, err2 = dataHashmap.GetByEncodedKey(ctx, keyBytes); err2 != nil {
						tblStuff.retPool.releaseRetBatch(dBat, false)
						return err2
					}
					if !dataRet.Exists {
						continue
					}
					var matchedRow []byte
					for _, row := range dataRet.Rows {
						var liveTuple types.Tuple
						if liveTuple, _, err2 = dataHashmap.DecodeRow(row); err2 != nil {
							tblStuff.retPool.releaseRetBatch(dBat, false)
							return err2
						}
						liveRowIDBytes, ok := liveTuple[0].([]uint8)
						if !ok {
							continue
						}
						liveRowID := types.DecodeFixed[types.Rowid](liveRowIDBytes)
						if !liveRowID.EQ(&tombRowIDs[i]) {
							continue
						}
						matchedRow = row
						break
					}
					if matchedRow == nil {
						continue
					}
					var removed int
					if removed, err2 = dataHashmap.PopByEncodedKeyValue(ctx, keyBytes, matchedRow, false); err2 != nil {
						tblStuff.retPool.releaseRetBatch(dBat, false)
						return err2
					}
					removedLiveRows += removed
				}
			}

			if retainChangedRows {
				return classifyRestoredPickSourceRows(ctx, ses, tblStuff, tblName, send, dataHashmap, dBat)
			}

			// find update
			if dBat.RowCount() > 0 {
				pkVecLen := dBat.Vecs[tblStuff.def.pkColIdx].Length()
				if pkVecLen != dBat.RowCount() {
					logutil.Error(
						"DataBranch-findDeleteAndUpdateBat-VecLenMismatch",
						zap.String("table-name", tblName),
						zap.Int("dBat-row-count", dBat.RowCount()),
						zap.Int("pkVec-length", pkVecLen),
						zap.Int("pkColIdx", tblStuff.def.pkColIdx),
						zap.Int("vec-count", dBat.VectorCount()),
					)
				}
				tBat2 := tblStuff.retPool.acquireRetBatch(tblStuff, false)
				seen := make([]bool, dBat.RowCount())
				var stagedUpdateBat *batch.Batch
				var nativeUpdateBat *batch.Batch
				var updateDeleteBat *batch.Batch
				if _, err2 = dataHashmap.PopByVectorsStream(
					ctx, []*vector.Vector{dBat.Vecs[tblStuff.def.pkColIdx]}, false,
					func(idx int, _ []byte, row []byte) error {
						seen[idx] = true

						if tuple, _, err2 = dataHashmap.DecodeRow(row); err2 != nil {
							return err2
						}

						var cmp int
						skipPKCols := tblStuff.def.pkKind != fakeKind
						if cmp, err2 = compareTupleWithBatchRow(
							tblStuff, tuple, dBat, idx, skipPKCols,
						); err2 != nil {
							return err2
						}
						if cmp == 0 {
							return nil
						}

						// delete on lca and insert into tar ==> update
						requiresNativeUpdate := false
						if expandUpdate {
							var updateErr error
							requiresNativeUpdate, updateErr = dataBranchUpdateRequiresNativeUpdateFromBatch(
								tblStuff, tuple, dBat, idx,
							)
							if updateErr != nil {
								return updateErr
							}
						}
						updateBat := stagedUpdateBat
						if requiresNativeUpdate {
							updateBat = nativeUpdateBat
						}
						if updateBat == nil {
							updateBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
							if requiresNativeUpdate {
								nativeUpdateBat = updateBat
							} else {
								stagedUpdateBat = updateBat
							}
						}
						if expandUpdate && updateDeleteBat == nil {
							updateDeleteBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
						}
						if expandUpdate {
							if err2 = updateDeleteBat.UnionOne(dBat, int64(idx), ses.proc.Mp()); err2 != nil {
								return err2
							}
						}
						if err2 = appendTupleToBat(ses, updateBat, tuple, tblStuff); err2 != nil {
							return err2
						}
						return nil
					},
				); err2 != nil {
					tblStuff.retPool.releaseRetBatch(dBat, false)
					tblStuff.retPool.releaseRetBatch(tBat2, false)
					if stagedUpdateBat != nil {
						tblStuff.retPool.releaseRetBatch(stagedUpdateBat, false)
					}
					if nativeUpdateBat != nil {
						tblStuff.retPool.releaseRetBatch(nativeUpdateBat, false)
					}
					if updateDeleteBat != nil {
						tblStuff.retPool.releaseRetBatch(updateDeleteBat, false)
					}
					return err2
				}

				for i := 0; i < dBat.RowCount(); i++ {
					if seen[i] {
						continue
					}
					// delete on lca
					if err2 = tBat2.UnionOne(dBat, int64(i), ses.proc.Mp()); err2 != nil {
						tblStuff.retPool.releaseRetBatch(dBat, false)
						tblStuff.retPool.releaseRetBatch(tBat2, false)
						if stagedUpdateBat != nil {
							tblStuff.retPool.releaseRetBatch(stagedUpdateBat, false)
						}
						if nativeUpdateBat != nil {
							tblStuff.retPool.releaseRetBatch(nativeUpdateBat, false)
						}
						if updateDeleteBat != nil {
							tblStuff.retPool.releaseRetBatch(updateDeleteBat, false)
						}
						return err2
					}
				}

				tblStuff.retPool.releaseRetBatch(dBat, false)
				tBat2.SetRowCount(tBat2.Vecs[0].Length())

				if stagedUpdateBat != nil || nativeUpdateBat != nil {
					if expandUpdate {
						updateDeleteBat.SetRowCount(updateDeleteBat.Vecs[0].Length())
						if err2 = send(batchWithKind{
							name:       tblName,
							side:       side,
							fromUpdate: true,
							batch:      updateDeleteBat,
							kind:       diffDelete,
						}); err2 != nil {
							return err2
						}
						for _, update := range []struct {
							bat                  *batch.Batch
							requiresNativeUpdate bool
						}{
							{bat: stagedUpdateBat},
							{bat: nativeUpdateBat, requiresNativeUpdate: true},
						} {
							if update.bat == nil {
								continue
							}
							update.bat.SetRowCount(update.bat.Vecs[0].Length())
							if err2 = send(batchWithKind{
								name:                 tblName,
								side:                 side,
								batch:                update.bat,
								kind:                 diffInsert,
								fromUpdate:           tblStuff.def.pkKind != fakeKind,
								requiresNativeUpdate: update.requiresNativeUpdate,
							}); err2 != nil {
								return err2
							}
						}
					} else {
						if stagedUpdateBat == nil {
							stagedUpdateBat = nativeUpdateBat
						}
						stagedUpdateBat.SetRowCount(stagedUpdateBat.Vecs[0].Length())
						if err2 = send(batchWithKind{
							name:  tblName,
							side:  side,
							batch: stagedUpdateBat,
							kind:  diffUpdate,
						}); err2 != nil {
							return err2
						}
					}
				}

				if err2 = send(batchWithKind{
					name:  tblName,
					side:  side,
					batch: tBat2,
					kind:  diffDelete,
				}); err2 != nil {
					return err2
				}
				return nil
			}

			tblStuff.retPool.releaseRetBatch(dBat, false)
			return nil
		}

		if err2 = cursor.ForEachBySpillBucket(ctx, func(key []byte, row []byte) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			if tuple, _, err2 = tombstoneHashmap.DecodeRow(key); err2 != nil {
				return err2
			}
			if err2 = vector.AppendAny(tBat1.Vecs[0], tuple[0], false, ses.proc.Mp()); err2 != nil {
				return err2
			}
			var tombTuple types.Tuple
			if tombTuple, _, err2 = tombstoneHashmap.DecodeRow(row); err2 != nil {
				return err2
			}
			rowIDBytes, ok := tombTuple[0].([]uint8)
			if !ok {
				return moerr.NewInternalErrorNoCtx("tombstone row missing rowid in hashmap payload")
			}
			rowID := types.DecodeFixed[types.Rowid](rowIDBytes)
			if err2 = vector.AppendFixed(tBat1.Vecs[1], rowID, false, ses.proc.Mp()); err2 != nil {
				return err2
			}
			if err2 = vector.AppendBytes(tBat1.Vecs[2], append([]byte(nil), key...), false, ses.proc.Mp()); err2 != nil {
				return err2
			}

			tBat1.SetRowCount(tBat1.Vecs[0].Length())
			if tBat1.RowCount() >= maxTombstoneBatchCnt {
				tombBat := tBat1
				tBat1 = nil
				if err2 = processBatch(tombBat); err2 != nil {
					return err2
				}
				tBat1 = tblStuff.retPool.acquireRetBatch(tblStuff, true)
			}
			return nil
		}); err2 != nil {
			if tBat1 != nil {
				tblStuff.retPool.releaseRetBatch(tBat1, true)
			}
			return err2
		}

		if tBat1 != nil {
			return processBatch(tBat1)
		}
		return nil

	}, -1); err != nil {
		return
	}

	return nil
}

func appendTupleToBat(ses *Session, bat *batch.Batch, tuple types.Tuple, tblStuff tableStuff) error {
	if bat.VectorCount() != len(tblStuff.def.colNames) {
		return moerr.NewInternalErrorNoCtxf(
			"unexpected batch width %d for table %s with %d physical columns",
			bat.VectorCount(), tblStuff.tarRel.GetTableName(), len(tblStuff.def.colNames),
		)
	}
	for colIdx := range tblStuff.def.colNames {
		val, err := getTupleColumnValue(tuple, tblStuff, colIdx)
		if err != nil {
			return err
		}
		vec := bat.Vecs[colIdx]
		if err := appendTupleValueToVector(vec, val, ses.proc.Mp()); err != nil {
			return err
		}
	}

	bat.SetRowCount(bat.Vecs[0].Length())

	return nil
}

func getTupleColumnValue(tuple types.Tuple, tblStuff tableStuff, colIdx int) (any, error) {
	totalColCnt := len(tblStuff.def.colTypes)
	if colIdx < 0 || colIdx >= totalColCnt {
		return nil, moerr.NewInternalErrorNoCtxf(
			"column index %d out of range for table %s with %d columns",
			colIdx, tblStuff.tarRel.GetTableName(), totalColCnt,
		)
	}
	switch len(tuple) {
	case totalColCnt:
		return normalizeTupleColumnValue(tuple[colIdx], tblStuff.def.colTypes[colIdx])
	case totalColCnt + 1, totalColCnt + 2:
		return normalizeTupleColumnValue(tuple[colIdx+1], tblStuff.def.colTypes[colIdx])
	default:
		return nil, moerr.NewInternalErrorNoCtxf(
			"unexpected tuple width %d for table %s with %d visible columns",
			len(tuple), tblStuff.tarRel.GetTableName(), len(tblStuff.def.visibleIdxes),
		)
	}
}

func fakePKTupleKeyIdxes(tblStuff tableStuff) []int {
	keyColIdxes := tblStuff.def.commonVisibleIdxes
	if len(keyColIdxes) == 0 {
		keyColIdxes = tblStuff.def.visibleIdxes
	}

	idxes := make([]int, len(keyColIdxes))
	for i, colIdx := range keyColIdxes {
		idxes[i] = colIdx + 1
	}
	return idxes
}

func batchSampleRowsForLog(bat *batch.Batch, limit int) []string {
	if bat == nil || bat.RowCount() == 0 || limit <= 0 {
		return nil
	}
	if limit > bat.RowCount() {
		limit = bat.RowCount()
	}
	rows := make([]string, 0, limit)
	for rowIdx := 0; rowIdx < limit; rowIdx++ {
		cols := make([]string, 0, bat.VectorCount())
		for _, vec := range bat.Vecs {
			if vec == nil {
				cols = append(cols, "<nil>")
				continue
			}
			if rowIdx >= vec.Length() {
				cols = append(cols, "<oob>")
				continue
			}
			if vec.GetNulls().Contains(uint64(rowIdx)) {
				cols = append(cols, "NULL")
				continue
			}
			cols = append(cols, fmt.Sprintf("%v", types.DecodeValue(vec.GetRawBytesAt(rowIdx), vec.GetType().Oid)))
		}
		rows = append(rows, strings.Join(cols, ", "))
	}
	return rows
}

func validateLeadingRowID(side, tableName string, isTombstone bool, bat *batch.Batch) error {
	if bat == nil || bat.RowCount() == 0 {
		return nil
	}
	buildFields := func() []zap.Field {
		return []zap.Field{
			zap.String("side", side),
			zap.String("table-name", tableName),
			zap.Bool("tombstone", isTombstone),
			zap.Int("row-cnt", bat.RowCount()),
			zap.Int("vec-cnt", bat.VectorCount()),
			zap.Strings("attrs", append([]string(nil), bat.Attrs...)),
			zap.Strings("samples", batchSampleRowsForLog(bat, 4)),
		}
	}
	fail := func(msg string, extra ...zap.Field) error {
		logutil.Error(msg, append(buildFields(), extra...)...)
		return moerr.NewInternalErrorNoCtx(msg)
	}
	if bat.VectorCount() == 0 || bat.Vecs[0] == nil {
		return fail("DataBranch-CollectChanges-MissingRowID")
	}
	rowIDVec := bat.Vecs[0]
	if rowIDVec.GetType().Oid != types.T_Rowid {
		return fail("DataBranch-CollectChanges-InvalidRowIDVector",
			zap.String("rowid-vec-type", rowIDVec.GetType().String()),
		)
	}
	if rowIDVec.Length() != bat.RowCount() {
		return fail("DataBranch-CollectChanges-RowIDLenMismatch",
			zap.Int("rowid-vec-len", rowIDVec.Length()),
		)
	}
	rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](rowIDVec)
	for i := range rowIDs {
		if rowIDVec.GetNulls().Contains(uint64(i)) {
			return fail("DataBranch-CollectChanges-NullRowID", zap.Int("row-idx", i))
		}
		if rowIDs[i].EQ(&types.EmptyRowid) || rowIDs[i].BorrowBlockID().IsEmpty() {
			return fail("DataBranch-CollectChanges-InvalidRowID",
				zap.Int("row-idx", i),
				zap.String("rowid", rowIDs[i].String()),
			)
		}
	}
	return nil
}

func appendTupleValueToVector(vec *vector.Vector, val any, mp *mpool.MPool) error {
	val, err := normalizeTupleColumnValue(val, *vec.GetType())
	if err != nil {
		return err
	}
	if val == nil {
		return vector.AppendNull(vec, mp)
	}
	if raw, ok := val.([]byte); ok {
		return vector.AppendBytes(vec, raw, false, mp)
	}
	return vector.AppendAny(vec, val, false, mp)
}

func normalizeTupleColumnValue(val any, typ types.Type) (any, error) {
	if val == nil {
		return nil, nil
	}
	raw, ok := val.([]byte)
	if !ok {
		return val, nil
	}
	if typ.IsVarlen() {
		return raw, nil
	}
	fixedLen := typ.Oid.FixedLength()
	if fixedLen < 0 || len(raw) != fixedLen {
		return nil, moerr.NewInternalErrorNoCtxf(
			"unexpected byte slice for fixed-width column type %s",
			typ.String(),
		)
	}
	switch typ.Oid {
	case types.T_bool, types.T_bit,
		types.T_int8, types.T_int16, types.T_int32, types.T_int64,
		types.T_uint8, types.T_uint16, types.T_uint32, types.T_uint64,
		types.T_float32, types.T_float64,
		types.T_date, types.T_time, types.T_datetime, types.T_timestamp, types.T_year,
		types.T_decimal64, types.T_decimal128, types.T_decimal256,
		types.T_uuid, types.T_TS, types.T_Rowid, types.T_Blockid,
		types.T_enum:
		return types.DecodeValue(raw, typ.Oid), nil
	default:
		return nil, moerr.NewInternalErrorNoCtxf(
			"unexpected byte slice for fixed-width column type %s",
			typ.String(),
		)
	}
}

func checkConflictAndAppendToBat(
	ses *Session, copt compositeOption, tblStuff tableStuff,
	tarBat, baseBat *batch.Batch, tarTuple, baseTuple types.Tuple,
) (err2 error) {
	if copt.conflictOpt != nil {
		switch copt.conflictOpt.Opt {
		case tree.CONFLICT_FAIL:
			buf := acquireBuffer(tblStuff.bufPool)
			for i, idx := range tblStuff.def.pkColIdxes {
				var val any
				if val, err2 = getTupleColumnValue(tarTuple, tblStuff, idx); err2 != nil {
					releaseBuffer(tblStuff.bufPool, buf)
					return err2
				}
				if err2 = formatValIntoString(ses, val, tblStuff.def.colTypes[idx], buf); err2 != nil {
					releaseBuffer(tblStuff.bufPool, buf)
					return err2
				}
				if i < len(tblStuff.def.pkColIdxes)-1 {
					buf.WriteString(",")
				}
			}

			msg := buf.String()
			releaseBuffer(tblStuff.bufPool, buf)
			return moerr.NewInternalErrorNoCtxf(
				"conflict: %s %s and %s %s on pk(%v) with different values",
				tblStuff.tarRel.GetTableName(), diffInsert,
				tblStuff.baseRel.GetTableName(), diffInsert,
				msg,
			)
		case tree.CONFLICT_SKIP:
			return
		case tree.CONFLICT_ACCEPT:
			// accept the tar's insert
			return appendTupleToBat(ses, tarBat, tarTuple, tblStuff)
		}
	} else {
		if err2 = appendTupleToBat(ses, tarBat, tarTuple, tblStuff); err2 != nil {
			return err2
		}
		if err2 = appendTupleToBat(ses, baseBat, baseTuple, tblStuff); err2 != nil {
			return err2
		}
	}
	return
}

func diffDataHelper(
	ctx context.Context,
	ses *Session,
	copt compositeOption,
	tblStuff tableStuff,
	emit emitFunc,
	tarDataHashmap databranchutils.BranchHashmap,
	baseDataHashmap databranchutils.BranchHashmap,
) (err error) {

	// if no pk, we cannot use the fake pk to probe.
	// must probe with full columns
	var migratedHashmaps []databranchutils.BranchHashmap
	defer func() {
		for _, h := range migratedHashmaps {
			if closeErr := h.Close(); err == nil && closeErr != nil {
				err = closeErr
			}
		}
	}()

	if tblStuff.def.pkKind == fakeKind {
		var (
			keyIdxes   = fakePKTupleKeyIdxes(tblStuff)
			newHashmap databranchutils.BranchHashmap
		)

		if newHashmap, err = migrateAndCloseSourceHashmap(ctx, baseDataHashmap, keyIdxes, -1); err != nil {
			return err
		}
		baseDataHashmap = newHashmap
		migratedHashmaps = append(migratedHashmaps, baseDataHashmap)

		if newHashmap, err = migrateAndCloseSourceHashmap(ctx, tarDataHashmap, keyIdxes, -1); err != nil {
			return err
		}
		tarDataHashmap = newHashmap
		migratedHashmaps = append(migratedHashmaps, tarDataHashmap)
	}

	lookupSpilled := !baseDataHashmap.CanProbeInMemory()
	probeBytes := maxSqlBatchSize / max(1, tarDataHashmap.ShardCount())
	probeBudget := tblStuff.hashmapAllocator.metadataBudget()
	if err = tarDataHashmap.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
		var (
			err2               error
			tarBat             *batch.Batch
			baseBat            *batch.Batch
			baseDeleteBat      *batch.Batch
			tarUpdateBat       *batch.Batch
			tarNativeUpdateBat *batch.Batch
		)

		tarBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
		baseBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
		defer func() {
			if tarUpdateBat != nil {
				tblStuff.retPool.releaseRetBatch(tarUpdateBat, false)
			}
			if tarNativeUpdateBat != nil {
				tblStuff.retPool.releaseRetBatch(tarNativeUpdateBat, false)
			}
		}()

		if err2 = forEachDataBranchInsertMatch(ctx, cursor, baseDataHashmap, lookupSpilled, probeBytes, probeBudget, func(row, baseRow []byte) error {
			if baseRow != nil && tblStuff.def.pkKind == fakeKind {
				return nil
			}
			tarTuple, _, err := tarDataHashmap.DecodeRow(row)
			if err != nil {
				return err
			}
			if baseRow == nil {
				return appendTupleToBat(ses, tarBat, tarTuple, tblStuff)
			}
			baseTuple, _, err := baseDataHashmap.DecodeRow(baseRow)
			if err != nil {
				return err
			}

			compareIdxes := tblStuff.def.commonIdxes
			if len(compareIdxes) == 0 {
				compareIdxes = tblStuff.def.visibleIdxes
			}
			for _, idx := range compareIdxes {
				if slices.Contains(tblStuff.def.pkColIdxes, idx) {
					continue
				}
				tarValue, err := getTupleColumnValue(tarTuple, tblStuff, idx)
				if err != nil {
					return err
				}
				baseValue, err := getTupleColumnValue(baseTuple, tblStuff, idx)
				if err != nil {
					return err
				}
				if types.CompareValue(tarValue, baseValue) == 0 {
					continue
				}

				if copt.conflictOpt == nil || copt.conflictOpt.Opt != tree.CONFLICT_ACCEPT || !copt.expandUpdate {
					return checkConflictAndAppendToBat(ses, copt, tblStuff, tarBat, baseBat, tarTuple, baseTuple)
				}
				if baseDeleteBat == nil {
					baseDeleteBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
				}
				requiresNativeUpdate, err := dataBranchUpdateRequiresNativeUpdateFromTuples(tblStuff, tarTuple, baseTuple)
				if err != nil {
					return err
				}
				updateBat := &tarUpdateBat
				if requiresNativeUpdate {
					updateBat = &tarNativeUpdateBat
				}
				if *updateBat == nil {
					*updateBat = tblStuff.retPool.acquireRetBatch(tblStuff, false)
				}
				if err := appendTupleToBat(ses, baseDeleteBat, baseTuple, tblStuff); err != nil {
					return err
				}
				return appendTupleToBat(ses, *updateBat, tarTuple, tblStuff)
			}
			return nil
		}); err2 != nil {
			return err2
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if baseDeleteBat != nil {
			if stop, err3 := emitBatch(emit, batchWithKind{
				batch:      baseDeleteBat,
				kind:       diffDelete,
				name:       tblStuff.baseRel.GetTableName(),
				side:       diffSideBase,
				fromUpdate: true,
			}, false, tblStuff.retPool); err3 != nil {
				return err3
			} else if stop {
				return nil
			}
		}

		if tarUpdateBat != nil {
			stop, err3 := emitBatch(emit, batchWithKind{
				batch:      tarUpdateBat,
				kind:       diffInsert,
				name:       tblStuff.tarRel.GetTableName(),
				side:       diffSideTarget,
				fromUpdate: true,
			}, false, tblStuff.retPool)
			tarUpdateBat = nil
			if err3 != nil {
				return err3
			} else if stop {
				return nil
			}
		}

		if tarNativeUpdateBat != nil {
			stop, err3 := emitBatch(emit, batchWithKind{
				batch:                tarNativeUpdateBat,
				kind:                 diffInsert,
				name:                 tblStuff.tarRel.GetTableName(),
				side:                 diffSideTarget,
				fromUpdate:           true,
				requiresNativeUpdate: true,
			}, false, tblStuff.retPool)
			tarNativeUpdateBat = nil
			if err3 != nil {
				return err3
			} else if stop {
				return nil
			}
		}

		if stop, err3 := emitBatch(emit, batchWithKind{
			batch: tarBat,
			kind:  diffInsert,
			name:  tblStuff.tarRel.GetTableName(),
			side:  diffSideTarget,
		}, false, tblStuff.retPool); err3 != nil {
			return err3
		} else if stop {
			return nil
		}

		if stop, err3 := emitBatch(emit, batchWithKind{
			batch: baseBat,
			kind:  diffInsert,
			name:  tblStuff.baseRel.GetTableName(),
			side:  diffSideBase,
		}, false, tblStuff.retPool); err3 != nil {
			return err3
		} else if stop {
			return nil
		}

		return nil
	}, -1); err != nil {
		return
	}

	if copt.conflictOpt != nil {
		if !copt.outputSQL {
			// merge doesnt need the base data
			return nil
		}
	}

	if err = baseDataHashmap.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
		var (
			err2  error
			tuple types.Tuple
			bat   *batch.Batch
		)

		bat = tblStuff.retPool.acquireRetBatch(tblStuff, false)

		if err2 = cursor.ForEach(ctx, func(_ []byte, row []byte) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}

			if tuple, _, err2 = baseDataHashmap.DecodeRow(row); err2 != nil {
				return err2
			}

			if err2 = appendTupleToBat(ses, bat, tuple, tblStuff); err2 != nil {
				return err2
			}
			return nil
		}); err2 != nil {
			return err2
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if stop, err3 := emitBatch(emit, batchWithKind{
			batch: bat,
			kind:  diffInsert,
			name:  tblStuff.baseRel.GetTableName(),
			side:  diffSideBase,
		}, false, tblStuff.retPool); err3 != nil {
			return err3
		} else if stop {
			return nil
		}
		return nil
	}, -1); err != nil {
		return
	}

	return nil
}

// A window owns both the encoded copies and their slice backing arrays.
type dataBranchInsertProbeWindow struct {
	budget     databranchutils.BranchHashmapMetadataBudget
	limit      int64
	used       int64
	reserved   int64
	keys, rows [][]byte
	matched    []bool
}

var dataBranchInsertProbeSlotBytes = int64(2*reflect.TypeFor[[]byte]().Size() + reflect.TypeFor[bool]().Size())

func (w *dataBranchInsertProbeWindow) append(key, row []byte) bool {
	if w.budget == nil || len(w.keys) == objectio.BlockMaxRows {
		return false
	}
	oldCap := cap(w.keys)
	newCap := oldCap
	if len(w.keys) == oldCap {
		newCap = max(1, 2*oldCap)
	}
	rowBytes := len(key) + len(row)
	used := w.used + int64(rowBytes) + int64(newCap-oldCap)*dataBranchInsertProbeSlotBytes
	if used > w.limit {
		return false
	}
	peak := used
	if newCap > oldCap {
		// Growing the slice briefly retains both arrays.
		peak += int64(oldCap) * dataBranchInsertProbeSlotBytes
	}
	if missing := peak - w.reserved; missing > 0 {
		// Reserve in chunks to keep small comparisons off the throttler's hot path.
		grant := max(missing, min(16*mpool.KB, w.limit-w.reserved))
		if _, ok := w.budget.Acquire(grant); !ok {
			if grant == missing {
				return false
			}
			grant = missing
			if _, ok := w.budget.Acquire(grant); !ok {
				return false
			}
		}
		w.reserved += grant
	}
	if newCap > oldCap {
		w.keys = append(make([][]byte, 0, newCap), w.keys...)
		w.rows = append(make([][]byte, 0, newCap), w.rows...)
		w.matched = append(make([]bool, 0, newCap), w.matched...)
	}

	encoded := make([]byte, rowBytes)
	copy(encoded, key)
	copy(encoded[len(key):], row)
	w.keys = append(w.keys, encoded[:len(key):len(key)])
	w.rows = append(w.rows, encoded[len(key):])
	w.matched = append(w.matched, false)
	w.used = used
	return true
}

func (w *dataBranchInsertProbeWindow) reset() {
	w.keys, w.rows, w.matched = nil, nil, nil
	w.used = 0
	if w.reserved > 0 {
		w.budget.Release(w.reserved)
		w.reserved = 0
	}
}

// Batch probes keep comparisons of spilled rows local to the requested buckets.
func forEachDataBranchInsertMatch(
	ctx context.Context, cursor databranchutils.ShardCursor, base databranchutils.BranchHashmap,
	spilled bool, probeBytes int, budget databranchutils.BranchHashmapMetadataBudget, compare func(row, baseRow []byte) error,
) error {
	if !spilled {
		return cursor.ForEach(ctx, func(key, row []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			result, err := base.PopByEncodedKey(ctx, key, false)
			if err != nil {
				return err
			}
			if !result.Exists {
				return compare(row, nil)
			}
			return compare(row, result.Rows[0])
		})
	}

	window := dataBranchInsertProbeWindow{budget: budget, limit: int64(probeBytes)}
	defer window.reset()
	compareWindow := func(keys, rows [][]byte, matched []bool) error {
		if err := base.PopByEncodedKeysStream(ctx, keys, false, func(index int, row []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			matched[index] = true
			return compare(rows[index], row)
		}); err != nil {
			return err
		}
		for index, row := range rows {
			if matched[index] {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := compare(row, nil); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	flush := func() error {
		if len(window.keys) == 0 {
			return ctx.Err()
		}
		defer window.reset()
		return compareWindow(window.keys, window.rows, window.matched)
	}
	err := cursor.ForEachBySpillBucket(ctx, func(key, row []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if window.append(key, row) {
			return nil
		}
		if len(window.keys) > 0 {
			if err := flush(); err != nil {
				return err
			}
			if window.append(key, row) {
				return nil
			}
		}
		// Compare the borrowed row before the cursor advances. A full budget
		// must not require another retained key or row to make progress.
		var matched [1]bool
		return compareWindow([][]byte{key}, [][]byte{row}, matched[:])
	})
	if err != nil {
		return err
	}
	return flush()
}

func migrateAndCloseSourceHashmap(
	ctx context.Context, source databranchutils.BranchHashmap,
	keyIdxes []int,
	parallelism int,
) (databranchutils.BranchHashmap, error) {
	newHashmap, err := source.Migrate(ctx, keyIdxes, parallelism)
	if err != nil {
		return nil, err
	}
	if err = source.Close(); err != nil {
		_ = newHashmap.Close()
		return nil, err
	}
	return newHashmap, nil
}

// dataBranchKeySet is the union of one or more sets that remain read-only
// while changes are collected. PICK supplies its selected keys. MERGE supplies
// the keys of the source changes when collecting destination changes.
type dataBranchKeySet []databranchutils.BranchHashmap

// The filter preselects snapshot rows that may conflict with a spilled source.
// False positives can add recovery work. MERGE still resolves conflicts using
// the original source keys.
type dataBranchSpilledKeyFilter struct {
	filter    *bloomfilter.CBloomFilter
	resources *dataBranchVisibleStateRecoveryResources
	reserved  int64
}

const (
	dataBranchSpilledKeyFilterMaxBytes = 32 * mpool.MB
	dataBranchSpilledKeyFilterFPR      = 0.001
)

func (keys dataBranchKeySet) buildSpilledKeyFilter(
	ctx context.Context, resources *dataBranchVisibleStateRecoveryResources,
) (result *dataBranchSpilledKeyFilter, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	var keyCount int64
	for _, set := range keys {
		keyCount += set.ItemCount()
	}
	if keyCount == 0 {
		return nil, nil
	}
	reserved, ok := bloomfilter.EstimateCBloomFilterMemoryBytes(keyCount, dataBranchSpilledKeyFilterFPR)
	if !ok || reserved > dataBranchSpilledKeyFilterMaxBytes {
		return nil, nil
	}
	if err = resources.ReserveBuffer(reserved); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity) {
			return nil, nil
		}
		return nil, err
	}
	filter := &dataBranchSpilledKeyFilter{
		filter:    bloomfilter.NewCBloomFilterWithProbability(keyCount, dataBranchSpilledKeyFilterFPR),
		resources: resources,
		reserved:  reserved,
	}
	defer func() {
		if result == nil {
			filter.close()
		}
	}()
	for _, set := range keys {
		err = set.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
			return cursor.ForEach(ctx, func(key, _ []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				filter.filter.Add(key)
				return nil
			})
		}, 1)
		if err != nil {
			return nil, err
		}
	}
	return filter, nil
}

func (p *dataBranchSpilledKeyFilter) selectRows(pk *vector.Vector) ([]int64, error) {
	return databranchutils.SelectRowsByEncodedPrimaryKey(pk, p.filter.Test)
}

func (p *dataBranchSpilledKeyFilter) close() {
	if p != nil && p.filter != nil {
		p.filter.Free()
		p.resources.ReleaseBuffer(p.reserved)
		p.filter = nil
		p.reserved = 0
	}
}

// visibleStateKeys materializes a small, typed predicate only when a snapshot
// rebuild needs it. Keep large deltas on the streaming comparison path.
func (keys dataBranchKeySet) visibleStateKeys(
	ctx context.Context, mp *mpool.MPool, typ types.Type,
) (*vector.Vector, error) {
	var count int64
	for _, set := range keys {
		count += set.ItemCount()
	}
	if count == 0 || count > objectio.BlockMaxRows {
		return nil, nil
	}
	vec := vector.NewVec(typ)
	seen := make(map[string]struct{}, int(count))
	var size int
	for _, set := range keys {
		err := set.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
			return cursor.ForEach(ctx, func(key, _ []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if size > maxSqlBatchSize {
					return nil
				}
				if _, found := seen[string(key)]; found {
					return nil
				}
				size += len(key)
				if size > maxSqlBatchSize {
					return nil
				}
				tuple, err := types.Unpack(key)
				if err != nil {
					return err
				}
				if len(tuple) != 1 || tuple[0] == nil {
					return moerr.NewInternalErrorNoCtx("invalid data branch primary key for snapshot recovery")
				}
				seen[string(key)] = struct{}{}
				return appendTupleValueToVector(vec, tuple[0], mp)
			})
		}, 1)
		if err != nil || size > maxSqlBatchSize {
			vec.Free(mp)
			return nil, err
		}
	}
	return vec, nil
}

func (keys dataBranchKeySet) selectRows(ctx context.Context, pk *vector.Vector) ([]int64, error) {
	keyVecs := []*vector.Vector{pk}
	matches, err := keys[0].GetByVectorsWithContext(ctx, keyVecs)
	if err != nil {
		return nil, err
	}
	for _, set := range keys[1:] {
		if !slices.ContainsFunc(matches, func(match databranchutils.GetResult) bool {
			return !match.Exists
		}) {
			break
		}
		alsoMatches, err := set.GetByVectorsWithContext(ctx, keyVecs)
		if err != nil {
			return nil, err
		}
		for i, match := range alsoMatches {
			matches[i].Exists = matches[i].Exists || match.Exists
		}
	}
	var selected []int64
	for i, match := range matches {
		if match.Exists {
			selected = append(selected, int64(i))
		}
	}
	return selected, nil
}

func buildHashmapForTable(
	ctx context.Context,
	mp *mpool.MPool,
	tblStuff *tableStuff,
	handles []engine.ChangesHandle,
	side string,
	keySet dataBranchKeySet,
	hashmapOptions ...databranchutils.BranchHashmapOption,
) (
	dataHashmap databranchutils.BranchHashmap,
	tombstoneHashmap databranchutils.BranchHashmap,
	err error,
) {
	var (
		atomicErr          atomic.Value
		dataBat            *batch.Batch
		tombstoneBat       *batch.Batch
		wg                 sync.WaitGroup
		totalRows          int64
		totalBytes         int64
		totalTombstoneRows int64
		start              = time.Now()
	)

	defer func() {
		wg.Wait()

		if dataBat != nil {
			dataBat.Clean(mp)
		}

		if tombstoneBat != nil {
			tombstoneBat.Clean(mp)
		}

		fields := []zap.Field{
			zap.String("side", side),
			zap.Int("handle-cnt", len(handles)),
			zap.Int64("data-row-cnt", totalRows),
			zap.Int64("data-bytes", totalBytes),
			zap.Int64("tombstone-row-cnt", totalTombstoneRows),
			zap.Duration("duration", time.Since(start)),
		}
		if dataHashmap != nil {
			fields = append(fields,
				zap.Int64("data-item-cnt", dataHashmap.ItemCount()),
				zap.Int("data-shard-cnt", dataHashmap.ShardCount()),
			)
		}
		if tombstoneHashmap != nil {
			fields = append(fields,
				zap.Int64("tombstone-item-cnt", tombstoneHashmap.ItemCount()),
				zap.Int("tombstone-shard-cnt", tombstoneHashmap.ShardCount()),
			)
		}
		if err != nil {
			fields = append(fields, zap.Error(err))
			logutil.Warn("DataBranch-Hashmap-Build-Error", fields...)
			return
		}
		logutil.Info("DataBranch-Hashmap-Build-Done", fields...)
	}()

	hashmapOptions = append([]databranchutils.BranchHashmapOption{
		databranchutils.WithBranchHashmapAllocator(tblStuff.hashmapAllocator),
		databranchutils.WithBranchHashmapMetadataBudget(tblStuff.hashmapAllocator.metadataBudget()),
	}, hashmapOptions...)
	if dataHashmap, err = databranchutils.NewBranchHashmap(hashmapOptions...); err != nil {
		return
	}

	if tombstoneHashmap, err = databranchutils.NewBranchHashmap(hashmapOptions...); err != nil {
		return
	}

	putVectors := func(bat *batch.Batch, isTombstone bool) error {
		if bat == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			bat.Clean(mp)
			return ctx.Err()
		default:
		}

		wg.Add(1)

		if err = tblStuff.worker.Submit(func() {
			defer wg.Done()
			defer bat.Clean(mp)

			ll := bat.VectorCount()
			var taskErr error
			select {
			case <-ctx.Done():
				taskErr = ctx.Err()
			default:
				if len(keySet) > 0 {
					// Data batches keep the row ID in Vec[0]. Tombstone batches
					// store their PK in Vec[1] independently of the data layout.
					pkIdx := tblStuff.def.pkColIdx + 1
					if isTombstone {
						pkIdx = 1
					}
					var selected []int64
					selected, taskErr = keySet.selectRows(ctx, bat.Vecs[pkIdx])
					if taskErr != nil {
						atomicErr.Store(taskErr)
						return
					}
					if len(selected) == 0 {
						return
					}
					if len(selected) < bat.RowCount() {
						bat.Shrink(selected, false)
						ll = bat.VectorCount()
					}
				}

				if isTombstone {
					taskErr = tombstoneHashmap.PutByVectorsWithContext(ctx, bat.Vecs[:ll], []int{1})
				} else {
					taskErr = dataHashmap.PutByVectorsWithContext(ctx, bat.Vecs[:ll], []int{tblStuff.def.pkColIdx + 1})
				}
			}
			if taskErr != nil {
				atomicErr.Store(taskErr)
			}
		}); err != nil {
			wg.Done()
			bat.Clean(mp)
		}

		return err
	}

	for _, handle := range handles {
		for {
			select {
			case <-ctx.Done():
				err = ctx.Err()
				return
			default:
			}
			if dataBat, tombstoneBat, _, err = handle.Next(
				ctx, mp,
			); err != nil {
				return
			} else if dataBat == nil && tombstoneBat == nil {
				// out of data
				break
			}

			tableName := ""
			if side == "base" && tblStuff.baseRel != nil {
				tableName = tblStuff.baseRel.GetTableName()
			} else if side == "target" && tblStuff.tarRel != nil {
				tableName = tblStuff.tarRel.GetTableName()
			}
			if err = validateLeadingRowID(side, tableName, false, dataBat); err != nil {
				return
			}
			if err = validateLeadingRowID(side, tableName, true, tombstoneBat); err != nil {
				return
			}

			dataBat = projectBaseBatchToTargetIfNeeded(side, dataBat, tblStuff, mp)

			if dataBat != nil && dataBat.RowCount() > 0 {
				totalRows += int64(dataBat.RowCount())
				totalBytes += int64(dataBat.Size())
			}
			if tombstoneBat != nil && tombstoneBat.RowCount() > 0 {
				totalTombstoneRows += int64(tombstoneBat.RowCount())
			}

			if atomicErr.Load() != nil {
				err = atomicErr.Load().(error)
				return
			}

			if err = putVectors(dataBat, false); err != nil {
				return
			}

			if err = putVectors(tombstoneBat, true); err != nil {
				return
			}
		}
	}

	wg.Wait()

	if atomicErr.Load() != nil {
		err = atomicErr.Load().(error)
	} else {
		select {
		case <-ctx.Done():
			err = ctx.Err()
		default:
		}
	}

	if err != nil {
		return
	}

	if tombstoneHashmap.ItemCount() == 0 && dataHashmap.ItemCount() == 0 {
		return
	}

	if tblStuff.maxTombstoneBatchCnt == 0 {
		rowBytes := defaultRowBytes
		if totalRows > 0 {
			rowBytes = totalBytes / totalRows
			if rowBytes <= 0 {
				rowBytes = defaultRowBytes
			}
		}
		rowBytes = rowBytes * tombstoneRowMult / tombstoneRowDiv

		available := tblStuff.hashmapAllocator.Available() / 3

		shardCount := 0
		if tombstoneHashmap != nil {
			shardCount = tombstoneHashmap.ShardCount()
		} else if dataHashmap != nil {
			shardCount = dataHashmap.ShardCount()
		}

		maxByMem := int(available / int64(shardCount) / rowBytes)
		if maxByMem < 1 {
			maxByMem = 1
		} else if maxByMem > maxSqlBatchCnt {
			maxByMem = maxSqlBatchCnt
		}

		tblStuff.maxTombstoneBatchCnt = maxByMem

	}

	// For fake PK tables, each row version has a unique fake PK, so there are
	// no same-key duplicates. However, the dedup phase also pairs tombstones
	// with their corresponding data entries. For example, INSERT(1,1) with
	// FK_old then UPDATE→(1,11) produces tombstone FK_old + stale data FK_old
	// + live data FK_new. Without cleanup, the stale data (1,1) would survive
	// and appear in the diff output with the wrong value.

	/*
		case 1:
			     insert    update    update     update
				   pk1		 pk1       pk1        pk1   ....
				|------|-------------------------------------|
		               |           collect range             |
			1.1. the last one is an update: only keep the last update op
			1.2. the last one is a deletion: only keep the last deletion op

		case 2:
			           insert    update     update
				   		 pk1       pk1        pk1   ....
				|------|-------------------------------------|
		               |           collect range             |
		     2.1. the last one is an update: only keep the last update op
		     2.2. the last one is a deletion: only keep the last deletion op

		case 3:
				 insert    delete    update     update
		           pk1		 pk1       pk1        pk1   ....
				|------|-------------------------------------|
		               |           collect range             |
				3.1. the last one is an update: only keep the last update op
				3.2. the last one is a deletion: only keep the last deletion op
	*/

	err = reconcileDataBranchTombstones(ctx, dataHashmap, tombstoneHashmap, tblStuff.maxTombstoneBatchCnt)
	return
}

func reconcileDataBranchTombstones(
	ctx context.Context,
	dataHashmap, tombstoneHashmap databranchutils.BranchHashmap,
	batchLimit int,
) error {
	inMemory := dataHashmap.CanProbeInMemory() && tombstoneHashmap.CanProbeInMemory()
	return tombstoneHashmap.ForEachShardParallel(func(cursor databranchutils.ShardCursor) error {
		if inMemory {
			return cursor.ForEach(ctx, func(key, _ []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				cutoff, count, err := collapseBranchTombstones(ctx, cursor, tombstoneHashmap, key)
				if err != nil || count == 0 {
					return err
				}
				rows, err := dataHashmap.GetByEncodedKey(ctx, key)
				if err != nil {
					return err
				}
				var removed int
				for _, row := range rows.Rows {
					ts, err := branchChangeRowTime(dataHashmap, row)
					if err != nil {
						return err
					}
					if ts.LT(&cutoff) {
						n, err := dataHashmap.PopByEncodedKeyValue(ctx, key, row, false)
						if err != nil {
							return err
						}
						removed += n
					}
				}
				if removed >= count {
					_, err = cursor.PopByEncodedKey(ctx, key, true)
				}
				return err
			})
		}
		return reconcileBranchVersionsInBatches(ctx, cursor, dataHashmap, tombstoneHashmap, max(1, batchLimit))
	}, -1)
}

// Keep the latest tombstone and report the original version count. A stale
// insert consumes one tombstone, so that count is needed to distinguish a
// change to an ancestor row from an intermediate update to a new row.
func collapseBranchTombstones(
	ctx context.Context, cursor databranchutils.ShardCursor, tombstoneHashmap databranchutils.BranchHashmap, key []byte,
) (types.TS, int, error) {
	versions, err := cursor.GetByEncodedKey(ctx, key)
	if err != nil {
		return types.TS{}, 0, err
	}
	var latest int
	cutoff := types.MinTs()
	for idx, row := range versions.Rows {
		ts, err := branchChangeRowTime(tombstoneHashmap, row)
		if err != nil {
			return types.TS{}, 0, err
		}
		if ts.GT(&cutoff) {
			cutoff, latest = ts, idx
		}
	}
	for idx, row := range versions.Rows {
		if idx != latest {
			if _, err = cursor.PopByEncodedKeyValue(ctx, key, row, false); err != nil {
				return types.TS{}, 0, err
			}
		}
	}
	return cutoff, len(versions.Rows), nil
}

func branchChangeRowTime(hashmap databranchutils.BranchHashmap, row []byte) (types.TS, error) {
	tuple, _, err := hashmap.DecodeRow(row)
	if err != nil {
		return types.TS{}, err
	}
	return types.TS(tuple[len(tuple)-1].([]byte)), nil
}

func reconcileBranchVersionsInBatches(
	ctx context.Context,
	cursor databranchutils.ShardCursor,
	dataHashmap, tombstoneHashmap databranchutils.BranchHashmap,
	batchLimit int,
) error {
	type tombstoneVersions struct {
		cutoff types.TS
		count  int
		kept   bool
	}
	var keys [][]byte
	seen := make(map[string]struct{})
	keyBytes := 0
	flush := func() error {
		if len(keys) == 0 {
			return nil
		}
		versions := make([]tombstoneVersions, len(keys))
		err := cursor.VisitEncodedRows(ctx, keys, func(idx int, row []byte) error {
			ts, err := branchChangeRowTime(tombstoneHashmap, row)
			if err != nil {
				return err
			}
			version := &versions[idx]
			if version.count == 0 || ts.GT(&version.cutoff) {
				version.cutoff = ts
			}
			version.count++
			return nil
		})
		if err != nil {
			return err
		}
		removed, err := dataHashmap.RemoveEncodedKeysMatching(ctx, keys, func(idx int, row []byte) (bool, error) {
			version := &versions[idx]
			if version.count == 0 {
				return false, nil
			}
			ts, err := branchChangeRowTime(dataHashmap, row)
			return err == nil && ts.LT(&version.cutoff), err
		})
		if err != nil {
			return err
		}
		// The cursor reads and removes each key's rows in the same order.
		// Retain the first latest version, including when timestamps tie.
		_, err = cursor.RemoveEncodedKeysMatching(ctx, keys, func(idx int, row []byte) (bool, error) {
			version := &versions[idx]
			if removed[idx] >= version.count || version.kept {
				return true, nil
			}
			ts, err := branchChangeRowTime(tombstoneHashmap, row)
			if err != nil {
				return false, err
			}
			if ts.EQ(&version.cutoff) {
				version.kept = true
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return err
		}
		clear(keys)
		keys = keys[:0]
		clear(seen)
		keyBytes = 0
		return nil
	}
	if err := cursor.ForEachBySpillBucket(ctx, func(key, _ []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, exists := seen[string(key)]; exists {
			return nil
		}
		if len(keys) >= batchLimit || keyBytes+len(key) > maxSqlBatchSize {
			if err := flush(); err != nil {
				return err
			}
		}
		seen[string(key)] = struct{}{}
		keys = append(keys, bytes.Clone(key))
		keyBytes += len(key)
		return nil
	}); err != nil {
		return err
	}
	return flush()
}

// projectBaseBatchToTarget projects a base-side data batch to match the target
// column layout. Ownership of moved vectors is transferred to the returned
// batch; any vectors left behind on baseBat are cleaned before returning.
func projectBaseBatchToTarget(
	baseBat *batch.Batch,
	tblStuff *tableStuff,
	mp *mpool.MPool,
) *batch.Batch {
	return projectDataBranchBatchToTarget(
		baseBat, tblStuff, tblStuff.def.baseColToTarIdx, mp,
	)
}

func projectBaseBatchToTargetIfNeeded(
	side string,
	dataBat *batch.Batch,
	tblStuff *tableStuff,
	mp *mpool.MPool,
) *batch.Batch {
	if side != "base" || dataBat == nil || dataBat.RowCount() == 0 ||
		dataBranchBatchHasTargetLayout(dataBat, tblStuff) {
		return dataBat
	}
	// Legacy table metadata without a source-to-target mapping has no evidence
	// of a physical layout difference. Preserve the prior path.
	if len(tblStuff.def.baseColToTarIdx) == 0 {
		return dataBat
	}
	if !dataBranchNeedsHistoricalProjection(
		tblStuff.def.baseColToTarIdx,
		len(tblStuff.def.colNames),
	) {
		return dataBat
	}
	return projectBaseBatchToTarget(dataBat, tblStuff, mp)
}

func dataBranchSourceColToTargetIdx(
	sourceDef, targetDef *plan2.TableDef,
	targetColNames []string,
	targetOnlyIdxes []int,
) ([]int, error) {
	if sourceDef == nil || targetDef == nil {
		return nil, moerr.NewInternalErrorNoCtx("missing schema for historical data branch projection")
	}
	if err := checkDataBranchPrimaryKeyCompatibilityWithResolver(
		targetDef,
		sourceDef,
		func(targetCol *plan2.ColDef) *plan2.ColDef {
			return dataBranchEndpointColumnDef(sourceDef, targetCol)
		},
	); err != nil {
		return nil, moerr.NewNotSupportedNoCtxf(
			"historical data branch primary key is incompatible with the endpoint schema: %s",
			err.Error(),
		)
	}
	if sourceDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		sourceNames := make([]string, 0, len(sourceDef.Cols))
		targetNames := make([]string, 0, len(targetDef.Cols))
		for _, col := range sourceDef.Cols {
			if col.Name != catalog.Row_ID {
				sourceNames = append(sourceNames, col.Name)
			}
		}
		for _, col := range targetDef.Cols {
			if col.Name != catalog.Row_ID {
				targetNames = append(targetNames, col.Name)
			}
		}
		if len(sourceNames) != len(targetNames) {
			return nil, moerr.NewNotSupportedNoCtx(
				"historical data branch fake primary key schema differs from the endpoint schema",
			)
		}
		for i := range sourceNames {
			if !sqlcompat.EqualFold(sourceNames[i], targetNames[i]) {
				return nil, moerr.NewNotSupportedNoCtx(
					"historical data branch fake primary key schema differs from the endpoint schema",
				)
			}
		}
	}
	targetOnly := make(map[int]struct{}, len(targetOnlyIdxes))
	for _, idx := range targetOnlyIdxes {
		targetOnly[idx] = struct{}{}
	}
	mapping := make([]int, 0, len(sourceDef.Cols))
	for _, col := range sourceDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		targetCol := dataBranchEndpointColumnDef(targetDef, col)
		targetIdx := -1
		if targetCol != nil {
			targetIdx = dataBranchColumnIndexByName(targetColNames, targetCol.Name)
		}
		mapping = append(mapping, targetIdx)
		if targetIdx < 0 {
			continue
		}
		derivedCompositePK :=
			isDataBranchDerivedCompositePKColumn(sourceDef, targetDef, col, targetCol)
		sameType := col.Typ.Id == targetCol.Typ.Id &&
			(dataBranchColumnTypeAttributesEqual(col.Typ, targetCol.Typ) || derivedCompositePK)
		if !sameType {
			if _, isTargetOnly := targetOnly[targetIdx]; isTargetOnly {
				// This column does not exist on the base endpoint and is excluded
				// from comparison and MERGE apply. Its old physical representation
				// cannot be moved into the endpoint-typed batch; project it as NULL
				// and let endpoint hydration restore a current value when needed.
				mapping[len(mapping)-1] = -1
				continue
			}
			return nil, moerr.NewNotSupportedNoCtxf(
				"historical data branch column %s has a different type from the endpoint schema",
				col.Name,
			)
		}
	}
	return mapping, nil
}

// isDataBranchDerivedCompositePKColumn reports whether the two columns are the
// hidden serialization of the same logical composite primary key. COPY ALTER
// rebuilds this derived column and may assign it a new Seqnum even though the
// component-column identities, which schema reconciliation has already
// validated, remain unchanged.
func isDataBranchDerivedCompositePKColumn(
	sourceDef, targetDef *plan2.TableDef,
	sourceCol, targetCol *plan2.ColDef,
) bool {
	if sourceDef == nil || targetDef == nil || sourceCol == nil || targetCol == nil ||
		sourceDef.Pkey == nil || targetDef.Pkey == nil ||
		!sqlcompat.EqualFold(sourceDef.Pkey.PkeyColName, catalog.CPrimaryKeyColName) ||
		!sqlcompat.EqualFold(targetDef.Pkey.PkeyColName, catalog.CPrimaryKeyColName) ||
		!sqlcompat.EqualFold(sourceCol.Name, catalog.CPrimaryKeyColName) ||
		!sqlcompat.EqualFold(targetCol.Name, catalog.CPrimaryKeyColName) ||
		len(sourceDef.Pkey.Names) != len(targetDef.Pkey.Names) {
		return false
	}
	for i, sourceName := range sourceDef.Pkey.Names {
		targetName := targetDef.Pkey.Names[i]
		if !sqlcompat.EqualFold(sourceName, targetName) {
			return false
		}
		sourcePart := catalog.FindColumnByName(sourceDef, sourceName)
		targetPart := catalog.FindColumnByName(targetDef, targetName)
		if sourcePart == nil || targetPart == nil ||
			sourcePart.Typ.Id != targetPart.Typ.Id ||
			!dataBranchColumnTypeAttributesEqual(sourcePart.Typ, targetPart.Typ) ||
			sourcePart.NotNull != targetPart.NotNull {
			return false
		}
	}
	return true
}

// dataBranchNeedsHistoricalProjection reports whether change rows from an
// older physical table generation have a different data-column layout from
// the endpoint. A different table ID alone can also mean an ordinary branch
// ancestor with an identical schema; projecting and hydrating those rows would
// collapse intermediate UPDATE versions to endpoint values.
func dataBranchNeedsHistoricalProjection(sourceToTarget []int, targetColCount int) bool {
	if len(sourceToTarget) != targetColCount {
		return true
	}
	for sourceIdx, targetIdx := range sourceToTarget {
		if sourceIdx != targetIdx {
			return true
		}
	}
	return false
}

func dataBranchTargetLayoutAttrs(tblStuff *tableStuff, hasCommitTS bool) []string {
	attrs := make([]string, 0, len(tblStuff.def.colNames)+2)
	attrs = append(attrs, catalog.Row_ID)
	attrs = append(attrs, tblStuff.def.colNames...)
	if hasCommitTS {
		attrs = append(attrs, objectio.DefaultCommitTS_Attr)
	}
	return attrs
}

func dataBranchBatchHasTargetLayout(bat *batch.Batch, tblStuff *tableStuff) bool {
	if bat == nil || len(bat.Attrs) != bat.VectorCount() {
		return false
	}
	hasCommitTS := bat.VectorCount() == len(tblStuff.def.colNames)+2
	if !hasCommitTS && bat.VectorCount() != len(tblStuff.def.colNames)+1 {
		return false
	}
	want := dataBranchTargetLayoutAttrs(tblStuff, hasCommitTS)
	for i := range want {
		if !sqlcompat.EqualFold(bat.Attrs[i], want[i]) {
			return false
		}
	}
	return true
}

func overlayDataBranchProbeResult(
	projected *batch.Batch,
	probe executor.Result,
	pkTargetIdx int,
	mp *mpool.MPool,
) (err error) {
	if projected == nil || projected.RowCount() == 0 {
		return nil
	}
	prepared := false
	probe.ReadRows(func(rowCount int, cols []*vector.Vector) bool {
		if len(cols) < 2 || pkTargetIdx < 0 || pkTargetIdx+1 >= len(cols) {
			err = moerr.NewInternalErrorNoCtx("invalid endpoint probe layout for historical data branch batch")
			return false
		}
		targetColCount := len(cols) - 1
		if projected.VectorCount() < targetColCount+1 {
			err = moerr.NewInternalErrorNoCtxf(
				"historical data branch batch has %d vectors for %d target columns",
				projected.VectorCount(), targetColCount,
			)
			return false
		}
		if !prepared {
			// Projection represents columns absent from the historical schema as
			// constant-NULL vectors. Vector.Copy requires a writable flat
			// destination, so materialize only those constant data columns before
			// overlaying endpoint values. RowID and commit_ts stay untouched.
			for targetIdx := 0; targetIdx < targetColCount; targetIdx++ {
				dst := projected.Vecs[targetIdx+1]
				if !dst.IsConst() {
					continue
				}
				flat := vector.NewVec(*dst.GetType())
				if err = flat.UnionBatch(dst, 0, projected.RowCount(), nil, mp); err != nil {
					flat.Free(mp)
					return false
				}
				dst.Free(mp)
				projected.Vecs[targetIdx+1] = flat
			}
			prepared = true
		}
		for row := 0; row < rowCount; row++ {
			projectedRow := vector.GetFixedAtNoTypeCheck[int64](cols[0], row)
			if projectedRow < 0 || projectedRow >= int64(projected.RowCount()) {
				err = moerr.NewInternalErrorNoCtxf(
					"endpoint probe row index %d out of range %d",
					projectedRow, projected.RowCount(),
				)
				return false
			}
			if cols[pkTargetIdx+1].IsNull(uint64(row)) {
				continue
			}
			for targetIdx := 0; targetIdx < targetColCount; targetIdx++ {
				if err = projected.Vecs[targetIdx+1].Copy(
					cols[targetIdx+1], projectedRow, int64(row), mp,
				); err != nil {
					return false
				}
			}
		}
		return true
	})
	return err
}

func dataBranchHistoricalProbeStuff(
	ctx context.Context,
	tblStuff tableStuff,
	endpointRel engine.Relation,
) tableStuff {
	probeStuff := tblStuff
	probeStuff.lcaRel = endpointRel
	// Hydration reads endpointRel itself, not a sibling fork-parent generation.
	probeStuff.lcaProbeTableId = 0
	endpointTableID := endpointRel.GetTableID(ctx)
	if endpointTableID == tblStuff.tarRel.GetTableID(ctx) {
		// Target-side hydration restores the current values of columns that
		// were absent or incompatible in an older physical generation.
		probeStuff.tarRel = endpointRel
		probeStuff.def.tarOnlyIdxes = nil
		probeStuff.def.lcaColNames = nil
	} else if endpointTableID == tblStuff.baseRel.GetTableID(ctx) {
		// Base-side hydration emits SQL against the base endpoint, so map the
		// target batch layout to the base endpoint's visible column names.
		probeStuff.def.lcaColNames = probeStuff.def.baseColNames
	} else {
		// A bounded target-side PICK can hydrate from an older physical target
		// generation. Its relation definition already carries that generation's
		// exact names; base endpoint names are neither valid nor needed here.
		probeStuff.def.lcaColNames = nil
	}
	return probeStuff
}

func hydrateHistoricalDataBranchBatch(
	ctx context.Context,
	ses *Session,
	projected *batch.Batch,
	tblStuff tableStuff,
	endpointRel engine.Relation,
	endpointSnapshot types.TS,
) (err error) {
	if projected == nil || projected.RowCount() == 0 {
		return nil
	}
	pkVecIdx := tblStuff.def.pkColIdx + 1 // projected data keeps RowID at Vec[0]
	if pkVecIdx <= 0 || pkVecIdx >= projected.VectorCount() {
		return moerr.NewInternalErrorNoCtxf(
			"historical data branch PK index %d out of range", pkVecIdx,
		)
	}
	tBat := batch.NewWithSize(1)
	tBat.Vecs[0] = vector.NewVec(*projected.Vecs[pkVecIdx].GetType())
	defer tBat.Clean(ses.proc.Mp())
	if err = tBat.Vecs[0].UnionBatch(
		projected.Vecs[pkVecIdx], 0, projected.RowCount(), nil, ses.proc.Mp(),
	); err != nil {
		return err
	}
	tBat.SetRowCount(projected.RowCount())

	probeStuff := dataBranchHistoricalProbeStuff(ctx, tblStuff, endpointRel)
	probe, err := runLCAProbeWithReaderFallback(
		ctx, ses, tBat, probeStuff, endpointSnapshot,
	)
	if err != nil {
		return err
	}
	defer probe.Close()
	return overlayDataBranchProbeResult(
		projected, probe, tblStuff.def.pkColIdx, ses.proc.Mp(),
	)
}

type historicalDataBranchChangesHandle struct {
	inner            engine.ChangesHandle
	sourceMapping    []int
	tblStuff         tableStuff
	ses              *Session
	endpointRel      engine.Relation
	endpointSnapshot types.TS
	hydrate          bool
}

func (h *historicalDataBranchChangesHandle) Next(
	ctx context.Context,
	mp *mpool.MPool,
) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
	data, tombstone, hint, err := h.inner.Next(ctx, mp)
	if err != nil || data == nil || data.RowCount() == 0 {
		return data, tombstone, hint, err
	}
	data = projectDataBranchBatchToTarget(data, &h.tblStuff, h.sourceMapping, mp)
	if !h.hydrate {
		return data, tombstone, hint, nil
	}
	if err = hydrateHistoricalDataBranchBatch(
		ctx, h.ses, data, h.tblStuff, h.endpointRel, h.endpointSnapshot,
	); err != nil {
		data.Clean(mp)
		if tombstone != nil {
			tombstone.Clean(mp)
		}
		return nil, nil, hint, err
	}
	return data, tombstone, hint, nil
}

func (h *historicalDataBranchChangesHandle) Close() error {
	return h.inner.Close()
}

func projectDataBranchBatchToTarget(
	sourceBat *batch.Batch,
	tblStuff *tableStuff,
	sourceColToTargetIdx []int,
	mp *mpool.MPool,
) *batch.Batch {
	// CollectChanges data batches are laid out as [RowID, data..., commit_ts].
	// Identify the optional trailing vector from the schema-derived data-column
	// count so that it cannot be mistaken for a column that needs projection.
	hasCommitTS := sourceBat.VectorCount() == len(sourceColToTargetIdx)+2
	outColCount := len(tblStuff.def.colNames) + 1
	if hasCommitTS {
		outColCount++
	}
	out := batch.NewWithSize(outColCount)
	out.Vecs[0] = sourceBat.Vecs[0] // RowID
	sourceBat.Vecs[0] = nil
	sourceColCount := sourceBat.VectorCount() - 1 // subtract RowID
	if hasCommitTS {
		sourceColCount--
		commitTSIdx := sourceBat.VectorCount() - 1
		out.Vecs[out.VectorCount()-1] = sourceBat.Vecs[commitTSIdx]
		sourceBat.Vecs[commitTSIdx] = nil
	}
	if sourceColCount > len(sourceColToTargetIdx) {
		sourceColCount = len(sourceColToTargetIdx)
	}
	for sourceColIdx := 0; sourceColIdx < sourceColCount; sourceColIdx++ {
		tarColIdx := sourceColToTargetIdx[sourceColIdx]
		if tarColIdx >= 0 && tarColIdx < len(tblStuff.def.colNames) {
			out.Vecs[tarColIdx+1] = sourceBat.Vecs[sourceColIdx+1]
			sourceBat.Vecs[sourceColIdx+1] = nil
		}
	}
	for i := range tblStuff.def.colNames {
		if out.Vecs[i+1] == nil {
			out.Vecs[i+1] = vector.NewConstNull(tblStuff.def.colTypes[i], sourceBat.RowCount(), mp)
		}
	}
	out.SetRowCount(sourceBat.RowCount())
	out.SetAttributes(dataBranchTargetLayoutAttrs(tblStuff, hasCommitTS))
	sourceBat.Clean(mp)
	return out
}
