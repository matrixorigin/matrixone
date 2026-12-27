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

package preinsert

import (
	"bytes"
	"slices"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/partitionprune"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
	"golang.org/x/exp/constraints"
)

const opName = "preinsert"

func (preInsert *PreInsert) String(buf *bytes.Buffer) {
	buf.WriteString(opName)
	buf.WriteString(": pre processing insert")
}

func (preInsert *PreInsert) OpType() vm.OpType {
	return vm.PreInsert
}

func (preInsert *PreInsert) Prepare(proc *process.Process) (err error) {
	if preInsert.OpAnalyzer == nil {
		preInsert.OpAnalyzer = process.NewAnalyzer(preInsert.GetIdx(), preInsert.IsFirst, preInsert.IsLast, "preinsert")
	} else {
		preInsert.OpAnalyzer.Reset()
	}

	if preInsert.ctr.canFreeVecIdx == nil {
		preInsert.ctr.canFreeVecIdx = make(map[int]bool)
	}
	if preInsert.ValidatePartition {
		// ADD/DROP PARTITION can change membership after the plan was bound.
		// Read the same transaction-scoped predicates as the partition writer.
		meta, err := proc.GetPartitionService().GetPartitionMetadata(proc.Ctx, preInsert.TableDef.TblId, proc.GetTxnOperator())
		if err != nil {
			return err
		}
		if len(meta.Partitions) == 0 {
			return moerr.NewInternalErrorf(proc.Ctx, "missing partition metadata for table %d", preInsert.TableDef.TblId)
		}
		preInsert.ctr.partitions = meta.Partitions
	}
	if preInsert.CompPkeyExpr != nil && preInsert.ctr.compPkExecutor == nil {
		preInsert.ctr.compPkExecutor, err = colexec.NewExpressionExecutor(proc, preInsert.CompPkeyExpr)
		if err != nil {
			return
		}
	}
	if preInsert.ClusterByExpr != nil && preInsert.ctr.clusterByExecutor == nil {
		preInsert.ctr.clusterByExecutor, err = colexec.NewExpressionExecutor(proc, preInsert.ClusterByExpr)
		if err != nil {
			return
		}
	}
	if preInsert.HasAutoCol {
		preInsert.ctr.zeroToNullCols = preInsert.ctr.zeroToNullCols[:0]
		if !preInsert.IsOldUpdate && !preInsert.IsNewUpdate && shouldTreatZeroAsAutoIncr(proc) {
			for i, col := range preInsert.TableDef.Cols {
				if !col.Typ.AutoIncr {
					continue
				}
				if _, inherited := slices.BinarySearch(preInsert.PreservedAutoCols, col.Name); !inherited {
					preInsert.ctr.zeroToNullCols = append(preInsert.ctr.zeroToNullCols, preInsert.ColOffset+int32(i))
				}
			}
		}
		preInsert.ctr.tblId = preInsert.TableDef.TblId
		if err = preInsert.refreshAutoIncrementTableID(proc); err != nil {
			return
		}
	}
	return
}

func (preInsert *PreInsert) refreshAutoIncrementTableID(proc *proc) error {
	if preInsert.TableDef == nil || preInsert.TableDef.Name == "" || preInsert.SchemaName == "" {
		return nil
	}
	if preInsert.TableDef.IsTemporary {
		return nil
	}
	if proc.Base.SessionInfo.StorageEngine == nil || proc.Base.TxnOperator == nil {
		return nil
	}

	db, err := proc.Base.SessionInfo.StorageEngine.Database(proc.Ctx, preInsert.SchemaName, proc.Base.TxnOperator)
	if err != nil {
		return err
	}
	rel, err := db.Relation(proc.Ctx, preInsert.TableDef.Name, nil)
	if err != nil {
		return err
	}
	preInsert.ctr.tblId = rel.GetTableID(proc.Ctx)
	return nil
}

func (preInsert *PreInsert) retryWithDefChanged() error {
	return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
}

func (preInsert *PreInsert) constructColBuf(proc *proc, bat *batch.Batch, first bool) (err error) {
	if first {
		for idx := range preInsert.Attrs {
			if preInsert.TableDef.Cols[idx].Typ.AutoIncr {
				preInsert.ctr.canFreeVecIdx[int(preInsert.ColOffset)+idx] = true
			}
		}
		if preInsert.IsNewUpdate {
			preInsert.ctr.buf = batch.NewOffHeapWithSize(len(bat.Vecs))
		} else {
			preInsert.ctr.buf = batch.NewOffHeapWithSize(len(preInsert.Attrs))
			preInsert.ctr.buf.Attrs = slices.Clone(preInsert.Attrs)
		}
	} else {
		preInsert.ctr.buf.SetRowCount(0)
	}
	// if col is AutoIncr, genAutoIncrCol function may change the vector of this col, we should copy the vec from children vec, so it in canFreeVecIdx
	// and the other cols of preInsert.Attrs is stable, we just use the vecs of children's vecs
	vecCnt := len(preInsert.Attrs)
	if preInsert.IsNewUpdate {
		vecCnt = len(bat.Vecs)
	}
	for idx := 0; idx < vecCnt; idx++ {
		if preInsert.ctr.canFreeVecIdx[idx] {
			typ := bat.Vecs[idx].GetType()
			if preInsert.ctr.buf.Vecs[idx] != nil {
				preInsert.ctr.buf.Vecs[idx].CleanOnlyData()
			} else {
				preInsert.ctr.buf.Vecs[idx] = vector.NewOffHeapVecWithType(*typ)
			}
			cnt := bat.Vecs[idx].Length()
			if bat.Vecs[idx].IsConst() {
				cnt = bat.RowCount()
			}
			if err = preInsert.ctr.buf.Vecs[idx].UnionBatch(bat.Vecs[idx], 0, cnt, nil, proc.Mp()); err != nil {
				return err
			}
		} else {
			if bat.Vecs[idx].IsConst() {
				preInsert.ctr.canFreeVecIdx[idx] = true
				//expland const vector
				typ := bat.Vecs[idx].GetType()
				tmpVec := vector.NewOffHeapVecWithType(*typ)
				if err = tmpVec.UnionBatch(bat.Vecs[idx], 0, bat.RowCount(), nil, proc.Mp()); err != nil {
					tmpVec.Free(proc.Mp())
					return err
				}
				preInsert.ctr.buf.Vecs[idx] = tmpVec
			} else {
				preInsert.ctr.buf.SetVector(int32(idx), bat.Vecs[idx])
			}
		}
	}
	return
}

func (preInsert *PreInsert) constructHiddenColBuf(proc *proc, bat *batch.Batch, first bool) (err error) {
	if first {
		if preInsert.ctr.compPkExecutor != nil {
			vec, err := preInsert.ctr.compPkExecutor.Eval(proc, []*batch.Batch{preInsert.ctr.buf}, nil)
			if err != nil {
				return err
			}
			preInsert.ctr.canFreeVecIdx[len(preInsert.ctr.buf.Vecs)] = true
			preInsert.ctr.buf.Vecs = append(preInsert.ctr.buf.Vecs, vec)
			preInsert.ctr.buf.Attrs = append(preInsert.ctr.buf.Attrs, catalog.CPrimaryKeyColName)
		}
		if preInsert.ctr.clusterByExecutor != nil {
			vec, err := preInsert.ctr.clusterByExecutor.Eval(proc, []*batch.Batch{preInsert.ctr.buf}, nil)
			if err != nil {
				return err
			}
			preInsert.ctr.canFreeVecIdx[len(preInsert.ctr.buf.Vecs)] = true
			preInsert.ctr.buf.Vecs = append(preInsert.ctr.buf.Vecs, vec)
			preInsert.ctr.buf.Attrs = append(preInsert.ctr.buf.Attrs, preInsert.TableDef.ClusterBy.Name)
		}
		if preInsert.IsOldUpdate {
			rowIdIdx := len(bat.Vecs) - 1
			preInsert.ctr.buf.Attrs = append(preInsert.ctr.buf.Attrs, catalog.Row_ID)
			rowIdVec := vector.NewOffHeapVecWithType(*bat.GetVector(int32(rowIdIdx)).GetType())
			err = rowIdVec.UnionBatch(bat.Vecs[rowIdIdx], 0, bat.Vecs[rowIdIdx].Length(), nil, proc.Mp())
			if err != nil {
				rowIdVec.Free(proc.Mp())
				return err
			}
			preInsert.ctr.canFreeVecIdx[len(preInsert.ctr.buf.Vecs)] = true
			preInsert.ctr.buf.Vecs = append(preInsert.ctr.buf.Vecs, rowIdVec)
		}
	} else {
		colIdx := len(preInsert.Attrs)
		if preInsert.ctr.compPkExecutor != nil {
			vec, err := preInsert.ctr.compPkExecutor.Eval(proc, []*batch.Batch{preInsert.ctr.buf}, nil)
			if err != nil {
				return err
			}
			preInsert.ctr.buf.Vecs[colIdx] = vec
			colIdx += 1
		}
		if preInsert.ctr.clusterByExecutor != nil {
			vec, err := preInsert.ctr.clusterByExecutor.Eval(proc, []*batch.Batch{preInsert.ctr.buf}, nil)
			if err != nil {
				return err
			}
			preInsert.ctr.buf.Vecs[colIdx] = vec
			colIdx += 1
		}
		if preInsert.IsOldUpdate {
			rowIdIdx := len(bat.Vecs) - 1
			rowIdVec := preInsert.ctr.buf.Vecs[colIdx]
			rowIdVec.CleanOnlyData()
			err = rowIdVec.UnionBatch(bat.Vecs[rowIdIdx], 0, bat.Vecs[rowIdIdx].Length(), nil, proc.Mp())
			if err != nil {
				return err
			}
		}
	}

	return err
}

func (preInsert *PreInsert) Call(proc *proc) (vm.CallResult, error) {
	analyzer := preInsert.OpAnalyzer

	result, err := vm.ChildrenCall(preInsert.GetChildren(0), proc, analyzer)
	if err != nil {
		return result, err
	}

	if result.Batch == nil || result.Batch.IsEmpty() {
		return result, nil
	}
	bat := result.Batch

	first := preInsert.ctr.buf == nil
	err = preInsert.constructColBuf(proc, bat, first)
	if err != nil {
		return result, err
	}
	if err = checkZeroTemporalInStrictMode(preInsert, preInsert.ctr.buf, proc); err != nil {
		return result, err
	}
	// keep shuffleIDX unchanged
	preInsert.ctr.buf.ShuffleIDX = bat.ShuffleIDX
	preInsert.ctr.buf.AddRowCount(bat.RowCount())

	if preInsert.HasAutoCol {
		convertZeroToNull(preInsert.ctr.buf, preInsert.ctr.zeroToNullCols)
		start := time.Now()
		err = genAutoIncrCol(preInsert.ctr.buf, proc, preInsert)
		if err != nil {
			return result, err
		}
		analyzer.AddIncrementTime(start)
	}
	// check new rows not null
	tempVecs := preInsert.ctr.buf.Vecs[preInsert.ColOffset : int(preInsert.ColOffset)+len(preInsert.Attrs)]
	err = colexec.BatchDataNotNullCheck(tempVecs, preInsert.Attrs, preInsert.TableDef, proc.Ctx)
	if err != nil {
		return result, err
	}

	if err = preInsert.constructHiddenColBuf(proc, bat, first); err != nil {
		return result, err
	}
	if preInsert.ValidatePartition {
		if err = partitionprune.Validate(proc, preInsert.ctr.buf, preInsert.ctr.partitions); err != nil {
			return result, err
		}
	}

	result.Batch = preInsert.ctr.buf
	return result, nil
}

func shouldTreatZeroAsAutoIncr(proc *proc) bool {
	if proc == nil {
		return false
	}
	if ses := proc.GetSession(); ses != nil {
		if noAutoOnZero, ok := ses.GetSqlModeNoAutoValueOnZero(); ok {
			return !noAutoOnZero
		}
	}
	mode := process.ResolveSQLMode(proc)
	return mode != "" && !strings.Contains(strings.ToUpper(mode), "NO_AUTO_VALUE_ON_ZERO")
}

// checkZeroTemporalInStrictMode covers expression-produced values that bypass
// literal conversion. It also enforces the unconditional TIMESTAMP lower bound.
func checkZeroTemporalInStrictMode(preInsert *PreInsert, bat *batch.Batch, proc *proc) error {
	if preInsert == nil || bat == nil || proc == nil {
		return nil
	}
	for idx := range preInsert.Attrs {
		vecIdx := int(preInsert.ColOffset) + idx
		if vecIdx >= len(bat.Vecs) {
			continue
		}
		if err := colexec.CheckZeroTemporal(proc.Ctx, bat.Vecs[vecIdx], nil, 0, preInsert.RejectZeroTemporal); err != nil {
			return err
		}
	}
	return nil
}

func convertZeroToNull(bat *batch.Batch, cols []int32) {
	for _, idx := range cols {
		vec := bat.GetVector(idx)
		if vec == nil || vec.Length() == 0 {
			continue
		}
		switch vec.GetType().Oid {
		case types.T_int8:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[int8](vec), vec.GetNulls())
		case types.T_int16:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[int16](vec), vec.GetNulls())
		case types.T_int32:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[int32](vec), vec.GetNulls())
		case types.T_int64:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[int64](vec), vec.GetNulls())
		case types.T_uint8:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[uint8](vec), vec.GetNulls())
		case types.T_uint16:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[uint16](vec), vec.GetNulls())
		case types.T_uint32:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[uint32](vec), vec.GetNulls())
		case types.T_uint64:
			convertZeroToNullFixed(vector.MustFixedColWithTypeCheck[uint64](vec), vec.GetNulls())
		}
	}
}

func convertZeroToNullFixed[T constraints.Integer](vals []T, nsp *nulls.Nulls) {
	for i, v := range vals {
		if v == 0 {
			nulls.Add(nsp, uint64(i))
		}
	}
}

// Need to checks if the value generated by incrservice has been manually inserted by the user before, if not sure, it needs to be regenerated
// Otherwise, the SQL executed by the user may have an unexplained Duplicate error
// when the unique detection is optimized away, there may even be a correctness problem
// Therefore, checking with PrimaryKeysMayBeModified is normally required, except for the following three scenarios
func checkIfNeedReGenAutoIncrCol(bat *batch.Batch, preInsert *PreInsert) map[string]int {
	needCheck := make(map[string]int)

	var pkSet map[string]bool
	if preInsert.TableDef.IsTemporary || preInsert.TableDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		// Temporary tables and internal fake primary keys skip the persistent duplicate probe.
		// Users cannot provide values for __mo_fake_pk_col.
	} else {
		pkSet = make(map[string]bool)
		for _, n := range preInsert.TableDef.Pkey.Names {
			pkSet[n] = true
		}
		for i, col := range preInsert.TableDef.Cols {
			if pkSet[col.Name] && col.Typ.AutoIncr {
				vec := bat.GetVector(preInsert.ColOffset + int32(i))
				if vec.AllNull() {
					needCheck[col.Name] = i
				}
			}
		}
	}
	return needCheck
}

// Limit positive history probes per attempt so a conservative result can
// periodically fall back to the statement retry path and refresh the snapshot.
const maxAutoPKProbes = 256

func canRegenerateAutoPK(bat *batch.Batch, preInsert *PreInsert, idx int) bool {
	if bat.RowCount() != 1 || len(preInsert.TableDef.Pkey.Names) != 1 {
		return false
	}
	// InsertValues touches every auto column. Regenerate only when the
	// rejected key is the sole auto column in the input.
	for i, col := range preInsert.TableDef.Cols {
		if i != idx && col.Typ.AutoIncr {
			return false
		}
	}
	return true
}

func genAutoIncrCol(bat *batch.Batch, proc *proc, preInsert *PreInsert) error {
	eng := proc.Base.SessionInfo.StorageEngine
	currentTxn := proc.Base.TxnOperator
	retriedWithFreshTableID := false
	conflicts := 0

retryInsertValues:
	tableID := preInsert.ctr.tblId
	needReCheck := checkIfNeedReGenAutoIncrCol(bat, preInsert)

	// InsertValues clears nulls in place. Preserve the generated positions
	// only for mixed input on conflict-aware statements.
	var candidates *vector.Vector
	var positions *nulls.Nulls
	if !preInsert.IsOldUpdate && !preInsert.IsNewUpdate {
		for i, col := range preInsert.TableDef.Cols {
			if col.Typ.AutoIncr && !col.Hidden && i < len(preInsert.Attrs) {
				candidates = bat.Vecs[int(preInsert.ColOffset)+i]
				if n := candidates.GetNulls().Count(); proc.TracksConflictIDs() && n > 0 && n < bat.RowCount() {
					positions = candidates.GetNulls().Clone()
				}
				break
			}
		}
	}
	generated, err := proc.GetIncrService().InsertValues(
		proc.Ctx,
		tableID,
		preInsert.TableDef.AutoIncrEpoch,
		currentTxn,
		bat.Vecs[preInsert.ColOffset:int(preInsert.ColOffset)+len(preInsert.Attrs)],
		bat.RowCount(),
		preInsert.EstimatedRowCount,
	)
	if err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			if preInsert.TableDef.IsTemporary {
				logutil.Error("insert auto increment column failed", zap.Error(err))
				return moerr.NewNoSuchTableNoCtx(preInsert.SchemaName, preInsert.TableDef.Name)
			}
			if !retriedWithFreshTableID {
				retriedWithFreshTableID = true
				if refreshErr := preInsert.refreshAutoIncrementTableID(proc); refreshErr != nil {
					if moerr.IsMoErrCode(refreshErr, moerr.ErrNoSuchTable) {
						return preInsert.retryWithDefChanged()
					}
					return refreshErr
				}
				if preInsert.ctr.tblId != tableID {
					goto retryInsertValues
				}
			}
			logutil.Error("insert auto increment column failed", zap.Error(err))
			return preInsert.retryWithDefChanged()
		}
		return err
	}

	if len(needReCheck) > 0 {
		if currentTxn.GetWorkspace() == nil {
			// currently, workspace does not support remote access,
			// so a new workspace is needed for remote CN to check if the value generated by incrservice has been manually inserted by the user before
			ws := disttae.NewTxnWorkSpace(eng.(*disttae.Engine), proc)
			currentTxn.AddWorkspace(ws)
			ws.BindTxnOp(currentTxn)
		}
		db, err := eng.Database(proc.Ctx, preInsert.SchemaName, currentTxn)
		if err != nil {
			return err
		}
		rel, err := db.Relation(proc.Ctx, preInsert.TableDef.Name, nil)
		if err != nil {
			return err
		}

		// Probe from the oldest reservation actually consumed by this batch.
		for _, idx := range needReCheck {
			fromTs := types.TimestampToTS(generated.AllocationTimestamps[idx])
			toTs := types.TimestampToTS(proc.Base.TxnOperator.SnapshotTS())
			keyIndex := preInsert.ColOffset + int32(idx)
			mayChanged, err := rel.PrimaryKeysMayBeUpserted(proc.Ctx, fromTs, toTs, bat, keyIndex)
			if err != nil {
				return err
			}
			if !mayChanged {
				continue
			}
			if !canRegenerateAutoPK(bat, preInsert, idx) {
				return moerr.NewTxnNeedRetry(proc.Ctx)
			}
			if err := proc.Ctx.Err(); err != nil {
				return err
			}
			conflicts++
			if conflicts >= maxAutoPKProbes {
				return moerr.NewTxnNeedRetry(proc.Ctx)
			}
			// Restore the generated input and capture the allocation timestamp
			// again. The next candidate may come from a newer reservation.
			bat.GetVector(keyIndex).GetNulls().Add(0)
			goto retryInsertValues
		}
	}

	if candidates != nil && (proc.TracksConflictIDs() || generated.First == 0) {
		proc.RecordInsertCandidates(candidates, positions, generated)
	}
	proc.PublishStatementGeneratedIDs(generated)
	return nil
}
