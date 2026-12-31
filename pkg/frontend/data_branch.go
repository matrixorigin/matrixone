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
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

const dataBranchMetadataIDBatchSize = 512

func isDataBranchUserVisibleColumn(col *plan.ColDef) bool {
	if col == nil {
		return false
	}
	if col.Hidden {
		return false
	}
	switch col.Name {
	case catalog.Row_ID, catalog.FakePrimaryKeyColName, catalog.CPrimaryKeyColName:
		return false
	default:
		return true
	}
}

func isDataBranchWritableColumn(col *plan.ColDef) bool {
	return isDataBranchUserVisibleColumn(col) && col.GeneratedCol == nil
}

func dataBranchGeneratedColumnsLogicallyEqual(
	tarCol, baseCol *plan.ColDef,
	tarDef, baseDef *plan.TableDef,
	resolveBaseColumn dataBranchEndpointColumnResolver,
) bool {
	left, right := tarCol.GeneratedCol, baseCol.GeneratedCol
	if left == nil || right == nil {
		return left == right
	}
	if left.IsStored != right.IsStored {
		return false
	}
	if left.Expr == nil || right.Expr == nil {
		return left.Expr == nil && right.Expr == nil &&
			left.OriginString != "" && left.OriginString == right.OriginString
	}

	leftExpr := proto.Clone(left.Expr).(*plan.Expr)
	rightExpr := proto.Clone(right.Expr).(*plan.Expr)
	leftOK := canonicalizeDataBranchGeneratedExpr(leftExpr, func(pos int32) (string, bool) {
		col := dataBranchGeneratedExprColumn(tarDef, pos)
		if col == nil {
			return "", false
		}
		resolved := resolveBaseColumn(col)
		if resolved == nil {
			return "", false
		}
		return strings.ToLower(resolved.Name), true
	})
	rightOK := canonicalizeDataBranchGeneratedExpr(rightExpr, func(pos int32) (string, bool) {
		col := dataBranchGeneratedExprColumn(baseDef, pos)
		if col == nil {
			return "", false
		}
		return strings.ToLower(col.Name), true
	})
	return leftOK && rightOK &&
		leftExpr.NormalizeTextLiteralFormsForCompatibility() == nil &&
		rightExpr.NormalizeTextLiteralFormsForCompatibility() == nil &&
		proto.Equal(leftExpr, rightExpr)
}

func dataBranchGeneratedExprColumn(tblDef *plan.TableDef, pos int32) *plan.ColDef {
	if tblDef == nil || pos < 0 {
		return nil
	}
	// GeneratedColBinder assigns ColPos over user DDL columns. Runtime table
	// definitions may prefix rowid or contain other internal hidden columns.
	var generatedExprPos int32
	for _, col := range tblDef.Cols {
		if !isDataBranchUserVisibleColumn(col) {
			continue
		}
		if generatedExprPos == pos {
			return col
		}
		generatedExprPos++
	}
	return nil
}

func canonicalizeDataBranchGeneratedExpr(
	expr *plan.Expr,
	resolveColumn func(int32) (string, bool),
) bool {
	if expr == nil {
		return true
	}
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		name, ok := resolveColumn(item.Col.ColPos)
		if !ok {
			return false
		}
		item.Col = &plan.ColRef{Name: name}
	case *plan.Expr_Lit:
		return canonicalizeDataBranchGeneratedExpr(item.Lit.Src, resolveColumn)
	case *plan.Expr_F:
		for _, arg := range item.F.Args {
			if !canonicalizeDataBranchGeneratedExpr(arg, resolveColumn) {
				return false
			}
		}
	case *plan.Expr_List:
		for _, listExpr := range item.List.List {
			if !canonicalizeDataBranchGeneratedExpr(listExpr, resolveColumn) {
				return false
			}
		}
	case *plan.Expr_T, *plan.Expr_Max, *plan.Expr_Vec, *plan.Expr_Fold:
		// These leaf expressions contain no column references.
	case *plan.Expr_Raw, *plan.Expr_Corr, *plan.Expr_W, *plan.Expr_Sub,
		*plan.Expr_P, *plan.Expr_V:
		// GeneratedColBinder rejects these endpoint-dependent expression kinds.
		// Fail closed if malformed or legacy catalog metadata contains one.
		return false
	}
	return true
}

func dataBranchFakePKColIdxes(tblDef *plan.TableDef) []int {
	idxes := make([]int, 0, len(tblDef.Cols))
	dataIdx := 0
	for _, col := range tblDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		if isDataBranchUserVisibleColumn(col) {
			idxes = append(idxes, dataIdx)
		}
		dataIdx++
	}
	return idxes
}

func newBranchHashmapAllocator(limitRate float64) *branchHashmapAllocator {
	throttler := rscthrottler.NewMemThrottler(
		"DataBranchHashmap",
		limitRate,
		rscthrottler.WithAcquirePolicy(rscthrottler.AcquirePolicyForDataBranch),
	)
	return &branchHashmapAllocator{
		upstream:  malloc.GetDefault(nil),
		throttler: throttler,
	}
}

type dataBranchVisibleStateRecoveryResources struct {
	allocator *branchHashmapAllocator
}

func (r *dataBranchVisibleStateRecoveryResources) NewVisibleStateStore() (engine.VisibleStateStore, error) {
	if r == nil || r.allocator == nil {
		return nil, moerr.NewInternalErrorNoCtx("data branch visible-state recovery requires an allocator")
	}
	return databranchutils.NewVisibleStateStore(r.allocator, r.allocator.throttler)
}

func (r *dataBranchVisibleStateRecoveryResources) ReserveBuffer(bytes int64) error {
	if bytes <= 0 {
		return nil
	}
	if r == nil || r.allocator == nil || r.allocator.throttler == nil {
		return moerr.NewInternalErrorNoCtx("data branch visible-state recovery requires a memory throttler")
	}
	if _, ok := r.allocator.throttler.Acquire(bytes); !ok {
		return moerr.NewMPoolCapacityNoCtxf(
			"data branch visible-state recovery cannot reserve %d buffered bytes",
			bytes,
		)
	}
	return nil
}

func (r *dataBranchVisibleStateRecoveryResources) ReleaseBuffer(bytes int64) {
	if bytes > 0 && r != nil && r.allocator != nil && r.allocator.throttler != nil {
		r.allocator.throttler.Release(bytes)
	}
}

func (a *branchHashmapAllocator) Available() int64 {
	if a == nil || a.throttler == nil {
		return 0
	}
	return a.throttler.Available()
}

func (a *branchHashmapAllocator) Allocate(
	size uint64,
	hints malloc.Hints,
) ([]byte, malloc.Deallocator, error) {

	if size == 0 {
		return nil, nil, nil
	}
	if a.throttler != nil {
		if _, ok := a.throttler.Acquire(int64(size)); !ok {
			return nil, nil, nil
		}
	}
	buf, dec, err := a.upstream.Allocate(size, hints)
	if err != nil {
		if a.throttler != nil {
			a.throttler.Release(int64(size))
		}
		return nil, nil, err
	}
	if buf == nil {
		if a.throttler != nil {
			a.throttler.Release(int64(size))
		}
		return nil, nil, nil
	}
	return buf, &branchHashmapDeallocator{
		upstream:  dec,
		throttler: a.throttler,
		size:      size,
	}, nil
}

func (d *branchHashmapDeallocator) Deallocate() {
	if d.upstream != nil {
		d.upstream.Deallocate()
	}
	if d.throttler != nil && d.size > 0 {
		d.throttler.Release(int64(d.size))
	}
}

func typeMatched(vec *vector.Vector, typ types.Type) bool {
	if vec == nil {
		return false
	}

	t := vec.GetType()
	return t.Oid == typ.Oid && t.Width == typ.Width && t.Scale == typ.Scale
}

func (retBatchPool *retBatchList) acquireRetBatch(tblStuff tableStuff, forTombstone bool, mp *mpool.MPool) *batch.Batch {
	retBatchPool.mu.Lock()
	defer retBatchPool.mu.Unlock()

	var (
		bat *batch.Batch
	)

	if retBatchPool.pinned == nil {
		retBatchPool.pinned = make(map[*batch.Batch]struct{})
	}

	if retBatchPool.dataVecCnt == 0 {
		retBatchPool.dataVecCnt = len(tblStuff.def.colNames)
		retBatchPool.tombVecCnt = 3
		retBatchPool.dataTypes = tblStuff.def.colTypes
		retBatchPool.tombstoneType = tblStuff.def.colTypes[tblStuff.def.pkColIdx]
		retBatchPool.tombRowIDType = types.T_Rowid.ToType()
		retBatchPool.tombKeyType = types.T_varbinary.ToType()
	}

	if forTombstone {
		if len(retBatchPool.tList) == 0 {
			bat = batch.NewWithSize(retBatchPool.tombVecCnt)
			bat.Vecs[0] = vector.NewVec(retBatchPool.tombstoneType, mp)
			bat.Vecs[1] = vector.NewVec(retBatchPool.tombRowIDType, mp)
			bat.Vecs[2] = vector.NewVec(retBatchPool.tombKeyType, mp)
			goto done
		}

		bat = retBatchPool.tList[0]
		retBatchPool.tList = retBatchPool.tList[1:]

		if bat.VectorCount() != retBatchPool.tombVecCnt {
			panic(moerr.NewInternalErrorNoCtxf("retBatchPool: unexpected tombstone vec count %d, expect %d", bat.VectorCount(), retBatchPool.tombVecCnt))
		}
		if !typeMatched(bat.Vecs[0], retBatchPool.tombstoneType) {
			panic(moerr.NewInternalErrorNoCtxf("retBatchPool: tombstone vec type mismatch, got %v expect %v", bat.Vecs[0].GetType(), retBatchPool.tombstoneType))
		}
		if !typeMatched(bat.Vecs[1], retBatchPool.tombRowIDType) {
			panic(moerr.NewInternalErrorNoCtxf("retBatchPool: tombstone rowid vec type mismatch, got %v expect %v", bat.Vecs[1].GetType(), retBatchPool.tombRowIDType))
		}
		if !typeMatched(bat.Vecs[2], retBatchPool.tombKeyType) {
			panic(moerr.NewInternalErrorNoCtxf("retBatchPool: tombstone key vec type mismatch, got %v expect %v", bat.Vecs[2].GetType(), retBatchPool.tombKeyType))
		}

		bat.CleanOnlyData()
		goto done

	} else {
		if len(retBatchPool.dList) == 0 {
			bat = batch.NewWithSize(retBatchPool.dataVecCnt)
			for i := range tblStuff.def.colNames {
				bat.Vecs[i] = vector.NewVec(retBatchPool.dataTypes[i], mp)
			}
			goto done
		}

		bat = retBatchPool.dList[0]
		retBatchPool.dList = retBatchPool.dList[1:]

		if bat.VectorCount() != retBatchPool.dataVecCnt {
			panic(moerr.NewInternalErrorNoCtxf("retBatchPool: unexpected data vec count %d, expect %d", bat.VectorCount(), retBatchPool.dataVecCnt))
		}

		for i := 0; i < retBatchPool.dataVecCnt; i++ {
			if !typeMatched(bat.Vecs[i], retBatchPool.dataTypes[i]) {
				panic(moerr.NewInternalErrorNoCtxf("retBatchPool: data vec[%d] type mismatch, got %v expect %v", i, bat.Vecs[i].GetType(), retBatchPool.dataTypes[i]))
			}
			bat.Vecs[i].CleanOnlyData()
		}

		goto done
	}

done:
	retBatchPool.pinned[bat] = struct{}{}
	return bat
}

func (retBatchPool *retBatchList) releaseRetBatch(bat *batch.Batch, forTombstone bool) {
	if retBatchPool == nil {
		panic(moerr.NewInternalErrorNoCtx("retBatchPool is nil"))
	}

	retBatchPool.mu.Lock()
	defer retBatchPool.mu.Unlock()

	if _, ok := retBatchPool.pinned[bat]; !ok {
		msg := "retBatchPool: release unknown or already released batch"
		panic(moerr.NewInternalErrorNoCtx(msg))
	}

	expectCnt := retBatchPool.dataVecCnt
	if forTombstone {
		expectCnt = retBatchPool.tombVecCnt
	}
	if bat.VectorCount() != expectCnt {
		panic(moerr.NewInternalErrorNoCtxf("retBatchPool: release vec count %d, expect %d", bat.VectorCount(), expectCnt))
	}

	bat.CleanOnlyData()

	if forTombstone {
		retBatchPool.tList = append(retBatchPool.tList, bat)
	} else {
		retBatchPool.dList = append(retBatchPool.dList, bat)
	}

	delete(retBatchPool.pinned, bat)
}

func (retBatchPool *retBatchList) freeAllRetBatches(mp *mpool.MPool) {
	if retBatchPool == nil {
		return
	}

	retBatchPool.mu.Lock()
	defer func() {
		retBatchPool.mu.Unlock()
	}()

	for _, bat := range retBatchPool.dList {
		bat.Clean(mp)
	}
	for _, bat := range retBatchPool.tList {
		bat.Clean(mp)
	}
	for bat := range retBatchPool.pinned {
		bat.Clean(mp)
	}

	retBatchPool.dList = nil
	retBatchPool.tList = nil
	retBatchPool.pinned = nil

}

func handleDataBranch(
	execCtx *ExecCtx,
	ses *Session,
	stmt tree.Statement,
) (statistic.StatsArray, error) {
	var stats statistic.StatsArray
	stats.Reset()

	switch st := stmt.(type) {
	case *tree.DataBranchCreateTable:
		return stats, dataBranchCreateTable(execCtx, ses, st)
	case *tree.DataBranchCreateDatabase:
		return dataBranchCreateDatabase(execCtx, ses, st)
	case *tree.DataBranchDeleteTable:
		return stats, dataBranchDeleteTable(execCtx, ses, st)
	case *tree.DataBranchDeleteDatabase:
		return stats, dataBranchDeleteDatabase(execCtx, ses, st)
	case *tree.DataBranchDiff:
		return stats, handleBranchDiff(execCtx, ses, st)
	case *tree.DataBranchMerge:
		return stats, handleBranchMerge(execCtx, ses, st)
	case *tree.DataBranchPick:
		return stats, handleBranchPick(execCtx, ses, st)
	default:
		return stats, moerr.NewNotSupportedNoCtxf("data branch not supported: %v", st)
	}
}

func getDataBranchMutationExecutor(
	ctx context.Context,
	ses *Session,
	featureLimited bool,
	opts ...*BackgroundExecOption,
) (BackgroundExec, func(error) error, error) {
	explicitTxn := ses.GetTxnHandler().InMultiStmtTransactionMode()
	return getLineageOwnerMutationExecutor(
		ctx, ses, featureLimited, explicitTxn, true, getBackExecutor, opts...,
	)
}

type backgroundExecutorFactory func(
	context.Context,
	*Session,
	...*BackgroundExecOption,
) (BackgroundExec, func(error) error, error)

func getCloneMutationExecutor(
	ctx context.Context,
	ses *Session,
	opts ...*BackgroundExecOption,
) (BackgroundExec, func(error) error, error) {
	return getLineageOwnerMutationExecutor(
		ctx, ses, false,
		ses.GetTxnHandler().InMultiStmtTransactionMode(), true,
		getBackExecutor, opts...,
	)
}

func getLineageOwnerMutationExecutor(
	ctx context.Context,
	ses *Session,
	featureLimited bool,
	explicitTxn bool,
	validateExplicitTxn bool,
	factory backgroundExecutorFactory,
	opts ...*BackgroundExecOption,
) (BackgroundExec, func(error) error, error) {
	bh, deferred, err := factory(ctx, ses, opts...)
	if err != nil {
		return nil, nil, err
	}
	if explicitTxn {
		if !validateExplicitTxn {
			return bh, deferred, nil
		}
		// Preserve DATA BRANCH's transactional SQL contract without letting a
		// client-controlled transaction own the global row after this statement.
		// Successful owner-catalog work is validated with fast-fail admission at
		// COMMIT; a competing restore makes this transaction abort and release its
		// earlier catalog locks.
		return bh, func(err error) error {
			err = deferred(err)
			if err == nil {
				ses.GetTxnHandler().requireLineageOwnerLifecycleValidation()
			}
			return err
		}, nil
	}
	if featureLimited {
		err = admitFeatureLimitedLineageOwnerMutation(ctx, ses, bh)
	} else if op := backgroundExecTxnOperator(bh); op != nil && op.Txn().IsPessimistic() && op.Txn().IsRCIsolation() {
		// Private writers acquire C then G/X without a shared-to-exclusive upgrade.
		var admission *lifecycleRCAdmission
		admission, err = beginLifecycleRCAdmission(ctx, ses, bh, lock.LockMode_Exclusive)
		if err == nil {
			admission.proc.Free()
			// Keep the existing lineage publication write after acquiring identity.
			err = lockDataBranchLineageOwnerLifecycle(ctx, bh)
		}
	} else {
		err = lockDataBranchLineageOwnerLifecycle(ctx, bh)
	}
	if err != nil {
		// The lifecycle boundary is transaction admission for every data-branch
		// create/delete path. A failure must end the owned transaction here so no
		// target-account, table, metadata, snapshot, or PITR lock can follow it.
		return nil, nil, deferred(err)
	}
	return bh, deferred, nil
}

func dataBranchCreateTable(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.DataBranchCreateTable,
) (err error) {
	var (
		bh        BackgroundExec
		deferred  func(error) error
		receipt   cloneReceipt
		cloneStmt *tree.CloneTable
	)

	var admission *lifecycleRCAdmission
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses); err != nil {
		return
	}
	restoreReqCtx := installDataBranchCloneContext(
		execCtx, tree.NormalCloneLevelTable, "",
	)
	defer restoreReqCtx()

	defer finishDataBranchComponent(execCtx.reqCtx, deferred, &err)
	cloneStmt = &tree.CloneTable{
		SrcTable:     stmt.SrcTable,
		CreateTable:  stmt.CreateTable,
		ToAccountOpt: stmt.ToAccountOpt,
	}
	if err = lockDataBranchTargetAccount(execCtx.reqCtx, bh, stmt.ToAccountOpt); err != nil {
		return err
	}
	opAccountID, targetAccountID, snapshot, err := getOpAndToAccountId(
		execCtx.reqCtx, ses, bh, stmt.ToAccountOpt, stmt.SrcTable.AtTsExpr,
	)
	if err != nil {
		return err
	}
	targetAccountName := ses.GetTenantInfo().Tenant
	if stmt.ToAccountOpt != nil {
		targetAccountName = stmt.ToAccountOpt.AccountName.String()
	}
	if opAccountID != sysAccountID && opAccountID != targetAccountID {
		return moerr.NewInternalErrorNoCtx("only sys can clone table to another account")
	}
	// Normalize the same names the nested clone will consume before taking D.
	if cloneStmt.SrcTable.SchemaName == "" {
		cloneStmt.SrcTable.SchemaName = tree.Identifier(ses.GetTxnCompileCtx().DefaultDatabase())
	}
	if cloneStmt.CreateTable.Table.SchemaName == "" {
		cloneStmt.CreateTable.Table.SchemaName = tree.Identifier(ses.GetTxnCompileCtx().DefaultDatabase())
	}
	if cloneStmt.SrcTable.SchemaName == "" || cloneStmt.CreateTable.Table.SchemaName == "" {
		return moerr.NewNoDB(execCtx.reqCtx)
	}
	if stmt.ToAccountOpt != nil {
		if err = checkCloneDestinationAtAccount(execCtx, ses, &cloneStmt.CreateTable.Table, opAccountID, targetAccountID); err != nil {
			return err
		}
	}
	fromAccount := opAccountID
	if snapshot != nil && snapshot.Tenant != nil {
		fromAccount = snapshot.Tenant.TenantID
	}
	dag, admitErr := admission.admitBranchCloneRC(execCtx.reqCtx, ses, bh,
		[]branchCloneSource{{fromAccount, cloneStmt.SrcTable.SchemaName.String(), cloneStmt.SrcTable.ObjectName.String(), snapshot}},
		branchCloneDatabase{targetAccountID, cloneStmt.CreateTable.Table.SchemaName.String()}, cloneStmt.CreateTable.Table.ObjectName.String(), false, nil)
	if admitErr != nil {
		return admitErr
	}
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, branchCloneComponentKey{}, &dag)
	if err = checkBranchQuotaForAccount(
		execCtx.reqCtx, ses, bh, targetAccountName, targetAccountID, 1,
	); err != nil {
		return err
	}

	oldDefault := ses.GetTxnCompileCtx().DefaultDatabase()
	defer func() {
		ses.GetTxnCompileCtx().SetDatabase(oldDefault)
	}()

	if receipt, err = handleCloneTable(execCtx, ses, cloneStmt, bh, &cloneAccountResolution{
		opAccountId: opAccountID,
		toAccountId: targetAccountID,
		snapshot:    snapshot,
	}); err != nil {
		return
	}

	if err = updateBranchMetaTable(execCtx.reqCtx, ses, bh, &receipt); err != nil {
		return
	}

	if err = admission.lockBranchSnapshotName(execCtx.reqCtx, receipt.dstTableID); err != nil {
		return err
	}
	if err = createBranchProtectSnapshot(execCtx.reqCtx, ses, bh, &receipt); err != nil {
		return
	}

	return nil
}

func dataBranchCreateDatabase(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.DataBranchCreateDatabase,
) (stats statistic.StatsArray, err error) {
	var (
		bh        BackgroundExec
		deferred  func(error) error
		receipts  []cloneReceipt
		source    cloneDatabaseSource
		authStats statistic.StatsArray
	)
	stats.Reset()
	if err = requireDataBranchDatabaseIdentity(
		execCtx.reqCtx, currentProtocolVersion(ses.proc),
	); err != nil {
		return
	}
	var admission *lifecycleRCAdmission
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses); err != nil {
		return
	}
	restoreReqCtx := installDataBranchCloneContext(
		execCtx, tree.NormalCloneLevelDatabase, catalog.SystemDBTypeDataBranch,
	)
	defer restoreReqCtx()

	defer finishDataBranchComponent(execCtx.reqCtx, deferred, &err)

	if !skipDataBranchPrivilegeCheck(ses) {
		if authStats, err = authenticateDataBranchCreateDatabase(execCtx.reqCtx, ses, stmt); err != nil {
			stats.Add(&authStats)
			return
		}
		stats.Add(&authStats)
	}
	if err = lockDataBranchTargetAccount(execCtx.reqCtx, bh, stmt.ToAccountOpt); err != nil {
		return
	}

	if source, err = collectCloneDatabaseSource(execCtx.reqCtx, ses, bh, &stmt.CloneDatabase, nil); err != nil {
		return
	}

	if authStats, err = authenticateDataBranchCreateDatabaseSourceTables(execCtx.reqCtx, ses, stmt, source); err != nil {
		stats.Add(&authStats)
		return
	}
	stats.Add(&authStats)

	requests := cloneDatabaseAdmissionRequests(source, &stmt.CloneDatabase)
	dag, admitErr := admission.admitBranchCloneRC(execCtx.reqCtx, ses, bh, requests, branchCloneDatabase{source.toAccountId, stmt.DstDatabase.String()}, "", true, nil)
	if admitErr != nil {
		err = admitErr
		return
	}
	current, readErr := collectCloneDatabaseSource(execCtx.reqCtx, ses, bh, &stmt.CloneDatabase, &cloneDatabaseAccountResolution{opAccountId: source.opAccountId, toAccountId: source.toAccountId, snapshot: source.requestSnapshot})
	if readErr != nil {
		err = readErr
		return
	}
	if !sameBranchCloneDatabaseSource(source, current) {
		err = moerr.NewTxnNeedRetryWithDefChanged(execCtx.reqCtx)
		return
	}
	execCtx.reqCtx = context.WithValue(execCtx.reqCtx, branchCloneComponentKey{}, &dag)

	targetAccountName := ses.GetTenantInfo().Tenant
	if stmt.ToAccountOpt != nil {
		targetAccountName = stmt.ToAccountOpt.AccountName.String()
	}
	if err = checkBranchQuotaForAccount(
		execCtx.reqCtx, ses, bh, targetAccountName, source.toAccountId, source.branchTableCount(),
	); err != nil {
		return
	}

	if receipts, err = handleCloneDatabaseWithSource(execCtx, ses, bh, &stmt.CloneDatabase, &source, admission); err != nil {
		return
	}

	metadata := make([]*cloneReceipt, len(receipts))
	for i := range receipts {
		metadata[i] = &receipts[i]
	}
	if err = updateBranchMetaTable(execCtx.reqCtx, ses, bh, metadata...); err != nil {
		return
	}
	for i := range receipts {
		if err = admission.lockBranchSnapshotName(execCtx.reqCtx, receipts[i].dstTableID); err != nil {
			return
		}
	}
	if err = createBranchProtectSnapshot(execCtx.reqCtx, ses, bh, metadata...); err != nil {
		return
	}

	return
}

// installDataBranchCloneContext keeps clone-only values within one frontend
// statement. ExecCtx spans every statement in a multi-statement COM_QUERY, so
// mutating its request context without restoration can make an ordinary DDL
// inherit DATA BRANCH identity or clone-lock ownership.
func installDataBranchCloneContext(
	execCtx *ExecCtx,
	level tree.CloneLevelType,
	databaseType string,
) func() {
	previous := execCtx.reqCtx
	derived := context.WithValue(previous, tree.CloneLevelCtxKey{}, level)
	derived = context.WithValue(derived, dataBranchCloneLockCtxKey{}, true)
	if databaseType != "" {
		derived = context.WithValue(derived, defines.DatTypKey{}, databaseType)
	}
	execCtx.reqCtx = derived
	return func() {
		execCtx.reqCtx = previous
	}
}

func validateDataBranchCreateTxn(pessimistic bool) error {
	if !pessimistic {
		return moerr.NewNotSupportedNoCtx(
			"CREATE DATA BRANCH is not supported with optimistic transactions",
		)
	}
	return nil
}

func lockDataBranchTargetAccount(
	ctx context.Context,
	bh BackgroundExec,
	toAccountOpt *tree.ToAccountOpt,
) error {
	if toAccountOpt == nil {
		return nil
	}
	sql, err := getSqlForLockMoAccountNameFormat(ctx, toAccountOpt.AccountName.String())
	if err != nil {
		return err
	}
	bh.ClearExecResultSet()
	return bh.Exec(defines.AttachAccountId(ctx, sysAccountID), sql)
}

func dataBranchDeleteTable(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.DataBranchDeleteTable,
) (err error) {
	var (
		bh       BackgroundExec
		deferred func(error) error
	)

	var admission *lifecycleRCAdmission
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses); err != nil {
		return
	}

	defer finishDataBranchComponent(execCtx.reqCtx, deferred, &err)
	var (
		dbName  string
		tblName string
		accId   uint32
		tblID   uint64
	)

	if dbName, tblName, err = branchTableName(execCtx.reqCtx, ses, stmt.TableName); err != nil {
		return
	}

	if accId, err = defines.GetAccountId(execCtx.reqCtx); err != nil {
		return
	}

	keys, err := cloneCatalogLockBatch(admission.proc, accId, dbName)
	if err != nil {
		return err
	}
	if err = admission.lockKey(catalog.MO_DATABASE, execCtx.reqCtx, keys, lock.LockMode_Shared, accId); err != nil {
		return err
	}
	if err = admission.finish(execCtx.reqCtx, ses, bh); err != nil {
		return err
	}

	if tblID, err = validateDataBranchDeleteTableTarget(execCtx.reqCtx, ses, bh, dbName, tblName); err != nil {
		return
	}

	dropCtx, release := databranchutils.WithBranchDeleteTarget(execCtx.reqCtx, backgroundExecTxnOperator(bh),
		databranchutils.BranchDeleteTarget{AccountID: accId, Database: dbName, Table: tblName, TableIDs: []uint64{tblID}})
	defer release()

	{
		dropSQL := fmt.Sprintf(
			"drop table %s.%s",
			quoteIdentifierForSQL(dbName),
			quoteIdentifierForSQL(tblName),
		)
		// Execute the nested DDL as a real background statement. The internal
		// SQL fast path deliberately disables statement retry, but a concurrent
		// branch reclaim can require an RC retry after waiting for the metadata
		// coordination lock.
		bh.ClearExecResultSet()
		if err = bh.Exec(dropCtx, dropSQL); err != nil {
			return
		}
		bh.ClearExecResultSet()
	}

	// Nested DROP performs synchronous mark/reclaim under the same K locks.

	return nil
}

func dataBranchDeleteDatabase(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.DataBranchDeleteDatabase,
) (err error) {
	var (
		bh       BackgroundExec
		deferred func(error) error
	)

	var admission *lifecycleRCAdmission
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses); err != nil {
		return
	}

	defer finishDataBranchComponent(execCtx.reqCtx, deferred, &err)
	var (
		dbName   = stmt.DatabaseName
		accId    uint32
		tableIDs []uint64
	)

	if accId, err = defines.GetAccountId(execCtx.reqCtx); err != nil {
		return
	}

	keys, err := cloneCatalogLockBatch(admission.proc, accId, dbName.String())
	if err != nil {
		return err
	}
	if err = admission.lockKey(catalog.MO_DATABASE, execCtx.reqCtx, keys, lock.LockMode_Exclusive, accId); err != nil {
		return err
	}
	if err = admission.finish(execCtx.reqCtx, ses, bh); err != nil {
		return err
	}

	db, err := ses.proc.GetSessionInfo().StorageEngine.Database(execCtx.reqCtx, dbName.String(), backgroundExecTxnOperator(bh))
	if err != nil {
		return err
	}
	dbID, err := strconv.ParseUint(db.GetDatabaseId(execCtx.reqCtx), 10, 64)
	if err != nil || dbID == 0 {
		return moerr.NewInternalError(execCtx.reqCtx, "invalid DATA BRANCH DELETE database identity")
	}
	if tableIDs, err = validateDataBranchDeleteDatabaseTarget(
		execCtx.reqCtx, ses, bh, dbName.String(), currentProtocolVersion(ses.proc),
	); err != nil {
		return
	}

	dropCtx, release := databranchutils.WithBranchDeleteTarget(execCtx.reqCtx, backgroundExecTxnOperator(bh),
		databranchutils.BranchDeleteTarget{AccountID: accId, Database: dbName.String(), DatabaseID: dbID, TableIDs: tableIDs, MembershipSQL: branchDeleteDatabaseTableIDsSQL(accId, dbName.String())})
	defer release()

	{
		var dropRet executor.Result
		defer func() {
			dropRet.Close()
		}()

		dropSQL := fmt.Sprintf("drop database %s", quoteIdentifierForSQL(dbName.String()))
		if dropRet, err = runSql(dropCtx, ses, bh, dropSQL, nil, nil); err != nil {
			return
		}
	}

	// Nested DROP performs synchronous mark/reclaim under the same K locks.

	return nil
}

func diffMergeAgency(
	ses *Session,
	execCtx *ExecCtx,
	stmt tree.Statement,
) (err error) {

	var (
		bh       BackgroundExec
		deferred func(error) error
	)

	if err = validate(execCtx.reqCtx, ses, stmt); err != nil {
		return err
	}

	var (
		dagInfo   branchMetaInfo
		tblStuff  tableStuff
		copt      compositeOption
		ok        bool
		diffStmt  *tree.DataBranchDiff
		mergeStmt *tree.DataBranchMerge
		pickStmt  *tree.DataBranchPick
	)

	if diffStmt, ok = stmt.(*tree.DataBranchDiff); !ok {
		if mergeStmt, ok = stmt.(*tree.DataBranchMerge); !ok {
			if pickStmt, ok = stmt.(*tree.DataBranchPick); !ok {
				return moerr.NewNotSupportedNoCtxf("data branch not supported: %v", stmt)
			}
		}
	}

	// DIFF, PICK, and MERGE all create and drop apply tables. Enter the
	// lineage-owner lifecycle before resolving either endpoint, so their nested
	// DDL follows the same lineage -> view-metadata -> object lock order as
	// ordinary DROP, clone, and restore paths.
	bh, deferred, err = getDataBranchMutationExecutor(
		execCtx.reqCtx,
		ses,
		false,
		&BackgroundExecOption{forcePessimisticRC: true},
	)
	if err != nil {
		return
	}
	if deferred != nil {
		defer finishDataBranchComponent(execCtx.reqCtx, deferred, &err)
	}

	ctx, cancel := context.WithCancel(execCtx.reqCtx)
	defer cancel()
	ctx = logtailreplay.WithCheckpointObjectReuse(ctx)
	catalogHistory := &branchCatalogHistory{
		dbLowerBounds: make(map[dbCreatedTimeLowerBoundKey]types.TS),
		tableCTS:      make(map[tableCreationCommitTSKey]types.TS),
	}
	ctx = context.WithValue(ctx, branchCatalogHistoryKey{}, catalogHistory)

	// DATA BRANCH write destinations are never subscription tables (design
	// §4.3, I3): classify the destination before any write. DIFF ... OUTPUT
	// AS keeps relying on the existing create-side rejection (C5).
	if mergeStmt != nil {
		if err = rejectSubscriptionBranchWriteDestination(
			ctx, ses, bh, "MERGE", mergeStmt.DstTable,
		); err != nil {
			return
		}
	} else if pickStmt != nil {
		if err = rejectSubscriptionBranchWriteDestination(
			ctx, ses, bh, "PICK", pickStmt.DstTable,
		); err != nil {
			return
		}
	}

	if diffStmt != nil {
		if diffStmt.OutputOpt != nil && len(diffStmt.OutputOpt.DirPath) != 0 {
			copt.conflictOpt = &tree.ConflictOpt{
				Opt: tree.CONFLICT_ACCEPT,
			}
			copt.outputSQL = true
			copt.expandUpdate = true
		}
		if tblStuff, err = getTableStuff(
			ctx, ses, bh, diffStmt.TargetTable, diffStmt.BaseTable,
		); err != nil {
			return
		}
	} else if mergeStmt != nil {
		copt.merge = true
		copt.conflictOpt = mergeStmt.ConflictOpt
		copt.expandUpdate = true
		if tblStuff, err = getTableStuff(
			ctx, ses, bh, mergeStmt.SrcTable, mergeStmt.DstTable,
		); err != nil {
			return
		}
	} else {
		// Always use ACCEPT at hashDiff level for PICK so that conflicts on
		// non-picked keys do not abort the operation. The user's actual
		// conflict choice (FAIL/SKIP/ACCEPT) is enforced in the PICK pipeline
		// via synthetic base-delete conflict markers plus the consumer logic.
		copt.conflictOpt = &tree.ConflictOpt{Opt: tree.CONFLICT_ACCEPT}
		copt.expandUpdate = true
		copt.preservePickConflicts = true
		copt.acceptPick = pickStmt.ConflictOpt != nil && pickStmt.ConflictOpt.Opt == tree.CONFLICT_ACCEPT
		if tblStuff, err = getTableStuff(
			ctx, ses, bh, pickStmt.SrcTable, pickStmt.DstTable,
		); err != nil {
			return
		}
	}

	if err = rejectDataBranchUncommittedOperandWrites(ctx, ses, tblStuff); err != nil {
		return err
	}

	if err = prepareDataBranchWorker(diffStmt, pickStmt, &tblStuff); err != nil {
		return
	}
	defer tblStuff.worker.Release()

	rows, err := readBranchDAGRows(ctx, ses, bh, false)
	if err != nil {
		return err
	}
	dag := databranchutils.NewDAG(rows)
	boundedPick := pickStmt != nil && pickStmt.BetweenFrom != ""
	protectConflictMode := pickStmt != nil && (pickStmt.ConflictOpt == nil || pickStmt.ConflictOpt.Opt != tree.CONFLICT_ACCEPT)
	dagInfo, err = decideLCABranchTSFromBranchDAG(ctx, ses, bh, tblStuff, dag, rows, boundedPick, protectConflictMode)
	if err != nil {
		return
	}
	catalogHistory.setLineageTables(dag, dagInfo)
	if err = reconcileDataBranchEndpointSchema(ctx, ses, bh, &tblStuff, &dagInfo); err != nil {
		return
	}
	var (
		done        bool
		wg          = new(sync.WaitGroup)
		outputErr   atomic.Value
		retBatCh    chan batchWithKind
		stopCh      chan struct{}
		stopOnce    sync.Once
		emit        emitFunc
		stop        func()
		waited      bool
		outputPhase *dataBranchOutputAsTablePhase
	)

	defer func() {
		if retBatCh != nil {
			close(retBatCh)
		}
		if !waited {
			wg.Wait()
		}
		if tblStuff.retPool != nil {
			tblStuff.retPool.freeAllRetBatches(ses.proc.Mp())
		}
	}()

	if diffStmt != nil {
		if err = buildOutputSchema(ctx, ses, diffStmt, tblStuff); err != nil {
			return
		}

		if done, err = tryDiffAsCSV(ctx, ses, bh, diffStmt, tblStuff); err != nil {
			return
		}

		if done {
			return
		}

		if diffStmt.OutputOpt != nil && diffStmt.OutputOpt.As.ObjectName != "" {
			if outputPhase, err = newDataBranchOutputAsTablePhase(ctx, ses.proc); err != nil {
				return
			}
			defer func() {
				if closeErr := outputPhase.close(); closeErr != nil {
					err = errors.Join(err, closeErr)
				}
			}()
		}
	}

	// Materialize PICK keys and build PK filter in one unified pass.
	// Both pickKeyHashmap (for producer-side precise batch filtering in
	// buildHashmapForTable) and pkFilter (for object/block ZoneMap pruning
	// inside CollectChanges) are produced here, BEFORE the goroutines are
	// launched.
	var pkFilter *engine.PKFilter
	var pickKeyHashmap databranchutils.BranchHashmap
	if pickStmt != nil && pickStmt.Keys != nil {
		var err2 error
		pickKeyHashmap, pkFilter, err2 = materializePickKeysAndFilter(ctx, ses, bh, pickStmt, tblStuff)
		if err2 != nil {
			err = err2
			return
		}
	}
	defer freePKFilter(pkFilter, ses.proc.Mp())
	defer func() {
		if pickKeyHashmap != nil {
			pickKeyHashmap.Close()
		}
	}()

	// Resolve BETWEEN SNAPSHOT timestamps for PICK.
	// These are passed to constructChangeHandle which intersects them with the
	// target collect range computed by decideCollectRange.
	var betweenFrom, betweenTo *types.TS
	if pickStmt != nil && pickStmt.BetweenFrom != "" && pickStmt.BetweenTo != "" {
		betweenFrom, betweenTo, err = resolveBetweenSnapshots(ses, pickStmt.BetweenFrom, pickStmt.BetweenTo)
		if err != nil {
			return
		}
	}

	if diffStmt == nil {
		// The apply owner prepares stages before opening change handles and
		// consumes each batch inline. A retry must never cancel a concurrent probe.
		copt.onlineApply = true
		produce := func(emit emitFunc, preparePick pickApplySetup) error {
			wg.Add(1)
			return diffOnBase(ctx, ses, bh, wg, dagInfo, tblStuff, copt, emit,
				pkFilter, pickKeyHashmap, betweenFrom, betweenTo, preparePick)
		}
		if pickStmt != nil {
			return pickMergeDiffs(ctx, cancel, ses, bh, pickStmt, tblStuff, produce)
		}
		return mergeDiffs(ctx, cancel, ses, bh, tblStuff, func(emit emitFunc) error {
			return produce(emit, nil)
		})
	}

	retBatCh = make(chan batchWithKind, 10)
	stopCh = make(chan struct{})
	emit = newEmitter(ctx, stopCh, retBatCh)
	stop = func() {
		stopOnce.Do(func() {
			close(stopCh)
		})
	}
	wg.Add(2)
	outputCh := retBatCh

	go func() {
		defer wg.Done()
		// 1. all rows
		// 2. limit rows
		// 3. count
		// 4. as table
		// 5. as file

		var err2 error
		if outputPhase != nil {
			err2 = outputPhase.drain(ctx, cancel, tblStuff.retPool, outputCh)
		} else {
			err2 = satisfyDiffOutputOpt(
				ctx, cancel, stop, ses, bh, diffStmt, dagInfo, tblStuff, outputCh,
			)
		}
		if err2 != nil {
			outputErr.Store(err2)
		}
	}()

	if err = diffOnBase(
		ctx, ses, bh, wg, dagInfo, tblStuff, copt, emit, pkFilter, pickKeyHashmap,
		betweenFrom, betweenTo, nil,
	); err != nil {
		// If the DIFF consumer cancelled the context (e.g., an output failure),
		// wait for it to finish and prefer its real error over context.Canceled.
		if retBatCh != nil {
			close(retBatCh)
			retBatCh = nil
		}
		waited = true
		wg.Wait()
		if outputErr.Load() != nil {
			err = outputErr.Load().(error)
		}
		return
	}

	close(retBatCh)
	retBatCh = nil
	waited = true

	wg.Wait()

	if outputErr.Load() != nil {
		return outputErr.Load().(error)
	}

	if outputPhase != nil {
		outputPhase.markProducerDone()
		return outputPhase.materialize(ctx, cancel, ses, bh, diffStmt, tblStuff)
	}

	return err
}

func prepareDataBranchWorker(
	diffStmt *tree.DataBranchDiff,
	pickStmt *tree.DataBranchPick,
	tblStuff *tableStuff,
) error {
	if diffStmt != nil {
		if err := validateProjectedColumns(diffStmt, *tblStuff); err != nil {
			return err
		}
	}
	if pickStmt != nil && tblStuff.def.pkKind == fakeKind {
		return moerr.NewNotSupportedNoCtxf(
			"DATA BRANCH PICK requires a table with a primary key; table %s has no primary key",
			pickStmt.SrcTable.ObjectName)
	}

	worker, err := ants.NewPool(runtime.NumCPU())
	if err != nil {
		return err
	}
	tblStuff.worker = worker
	return nil
}

func handleBranchDiff(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.DataBranchDiff,
) (err error) {
	return diffMergeAgency(ses, execCtx, stmt)
}

func handleBranchMerge(
	execCtx *ExecCtx,
	ses *Session,
	stmt *tree.DataBranchMerge,
) (err error) {
	if stmt.DstTable.AtTsExpr != nil {
		return moerr.NewInvalidInputNoCtx("destination snapshot option is not supported for DATA BRANCH MERGE")
	}
	if dataBranchMergeTxnNotAllowed(ses) {
		return moerr.NewInternalError(execCtx.reqCtx, dataBranchMergePickTxnErrorInfo())
	}

	if stmt.ConflictOpt == nil {
		stmt.ConflictOpt = &tree.ConflictOpt{
			Opt: tree.CONFLICT_FAIL,
		}
	}

	return diffMergeAgency(ses, execCtx, stmt)
}

func validate(
	ctx context.Context,
	ses *Session,
	stmt tree.Statement,
) error {
	if stmt == nil {
		return nil
	}

	var (
		ok       bool
		diffStmt *tree.DataBranchDiff
	)

	if diffStmt, ok = stmt.(*tree.DataBranchDiff); !ok {
		return nil
	}

	if diffStmt.OutputOpt != nil && diffStmt.OutputOpt.As.ObjectName != "" &&
		diffStmt.OutputOpt.As.AtTsExpr != nil {
		return moerr.NewInvalidInputNoCtx(
			"destination snapshot option is not supported for DATA BRANCH DIFF OUTPUT AS",
		)
	}

	if diffStmt.OutputOpt != nil && len(diffStmt.OutputOpt.DirPath) > 0 {
		if err := validateOutputDirPath(ctx, ses, diffStmt.OutputOpt.DirPath); err != nil {
			return err
		}
	}

	return nil
}

func getTableStuff(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	srcTable tree.TableName,
	dstTable tree.TableName,
) (tblStuff tableStuff, err error) {

	var tarTblDef *plan.TableDef

	if tblStuff.tarRel, tblStuff.baseRel, tblStuff.tarSnap, tblStuff.baseSnap,
		tblStuff.tarRelSnapshot, tblStuff.baseRelSnapshot,
		tblStuff.tarOperand, tblStuff.baseOperand, err = getRelations(
		ctx, ses, bh, srcTable, dstTable,
	); err != nil {
		return
	}

	tarTblDef = tblStuff.tarRel.GetTableDef(ctx)

	for _, col := range tarTblDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}

		t := types.MustTypeFromPlan(col.Typ)

		tblStuff.def.colNames = append(tblStuff.def.colNames, col.Name)
		tblStuff.def.colTypes = append(tblStuff.def.colTypes, t)

		if isDataBranchUserVisibleColumn(col) {
			tblStuff.def.visibleIdxes = append(tblStuff.def.visibleIdxes, len(tblStuff.def.colNames)-1)
		}
		if isDataBranchWritableColumn(col) {
			tblStuff.def.writableIdxes = append(tblStuff.def.writableIdxes, len(tblStuff.def.colNames)-1)
		}
	}

	if tarTblDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		tblStuff.def.pkKind = fakeKind
	} else if tarTblDef.Pkey.CompPkeyCol != nil {
		// case 2: composite pk, combined all pks columns as the PK
		tblStuff.def.pkKind = compositeKind
		pkNames := tarTblDef.Pkey.Names
		for _, name := range pkNames {
			idx := dataBranchColumnIndexByName(tblStuff.def.colNames, name)
			if idx < 0 {
				err = moerr.NewInternalErrorNoCtxf("primary key column %q is not present in target data columns", name)
				return
			}
			tblStuff.def.pkColIdxes = append(tblStuff.def.pkColIdxes, idx)
		}
	} else {
		// normal pk
		tblStuff.def.pkKind = normalKind
		pkName := tarTblDef.Pkey.PkeyColName
		idx := dataBranchColumnIndexByName(tblStuff.def.colNames, pkName)
		if idx < 0 {
			err = moerr.NewInternalErrorNoCtxf("primary key column %q is not present in target data columns", pkName)
			return
		}
		tblStuff.def.pkColIdxes = append(tblStuff.def.pkColIdxes, idx)
	}

	tblStuff.def.pkColIdx = dataBranchColumnIndexByName(tblStuff.def.colNames, tarTblDef.Pkey.PkeyColName)
	if tblStuff.def.pkColIdx < 0 {
		err = moerr.NewInternalErrorNoCtxf("primary key column %q is not present in target data columns", tarTblDef.Pkey.PkeyColName)
		return
	}
	tblStuff.def.pkSeqnum = int(tarTblDef.Cols[tarTblDef.Name2ColIndex[tarTblDef.Pkey.PkeyColName]].Seqnum)
	tblStuff.def.pkIsSortKey = tblStuff.def.pkKind != fakeKind && tarTblDef.ClusterBy == nil
	if tblStuff.def.pkKind == fakeKind {
		tblStuff.def.pkColIdxes = dataBranchFakePKColIdxes(tarTblDef)
	}

	tblStuff.retPool = &retBatchList{}
	tblStuff.bufPool = &sync.Pool{
		New: func() any {
			return &bytes.Buffer{}
		},
	}
	tblStuff.hashmapAllocator = newBranchHashmapAllocator(dataBranchHashmapLimitRate)
	tblStuff.lcaReaderProbeMode = &atomic.Bool{}

	return

}

func reconcileDataBranchEndpointSchema(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tables *tableStuff,
	dagInfo *branchMetaInfo,
) error {
	tarDef := tables.tarRel.GetTableDef(ctx)
	baseDef := tables.baseRel.GetTableDef(ctx)
	resolveBaseColumn := dataBranchEndpointColumnResolver(func(tarCol *plan.ColDef) *plan.ColDef {
		return dataBranchColumnDefByLogicalName(baseDef, tarCol)
	})

	if tables.tarRel.GetTableID(ctx) == tables.baseRel.GetTableID(ctx) {
		resolveBaseColumn = func(tarCol *plan.ColDef) *plan.ColDef {
			return dataBranchEndpointColumnDef(baseDef, tarCol)
		}
		tarSP, baseSP := tables.resolvedSnapshots(ses)
		baseAnchorsProbe := baseSP.LT(&tarSP)
		tables.def.lcaColNames = make([]string, len(tables.def.colNames))
		idx := -1
		for _, tarCol := range tarDef.Cols {
			if tarCol.Name == catalog.Row_ID {
				continue
			}
			idx++
			baseCol := resolveBaseColumn(tarCol)
			if baseCol == nil {
				continue
			}
			tables.def.lcaColNames[idx] = tarCol.Name
			if baseAnchorsProbe {
				tables.def.lcaColNames[idx] = baseCol.Name
			}
		}
	} else if dagInfo.hasLCA() {
		tarSP, baseSP := tables.resolvedSnapshots(ses)
		tarIdent, baseIdent := tables.endpointIdentities(ctx, ses)
		tarDefs, tarLCAVisibleAt, err := dataBranchPathTableDefs(
			ctx, ses, bh, dedupeBranchIdentities(tarIdent, baseIdent),
			tables.tarRel, tarSP,
			dagInfo.pathFromLCAToTar, dagInfo.pathFromLCAToTarTS,
		)
		if err != nil {
			return err
		}
		baseDefs, baseLCAVisibleAt, err := dataBranchPathTableDefs(
			ctx, ses, bh, dedupeBranchIdentities(baseIdent, tarIdent),
			tables.baseRel, baseSP,
			dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS,
		)
		if err != nil {
			return err
		}
		tables.tarPathDefs, tables.basePathDefs = tarDefs, baseDefs
		// An explicit endpoint snapshot can prove visibility of the LCA's
		// physical generation. An ordinary background handle may be newer.
		if tables.tarSnap != nil && tables.tarSnap.TS != nil && tables.tarRel.GetTableID(ctx) == dagInfo.lcaTableId {
			tarLCAVisibleAt = tarSP
		}
		if tables.baseSnap != nil && tables.baseSnap.TS != nil && tables.baseRel.GetTableID(ctx) == dagInfo.lcaTableId {
			baseLCAVisibleAt = baseSP
		}
		tables.lcaStart = dagInfo.lcaStartFromVisibility(tarSP, baseSP, tarLCAVisibleAt, baseLCAVisibleAt)
		if !tables.lcaStart.IsEmpty() {
			logutil.Info("DataBranch-LCA-VisibleStart",
				zap.Uint64("table-id", dagInfo.lcaTableId),
				zap.String("snapshot-ts", tables.lcaStart.ToString()),
			)
		}
		endpointColumns, err := dataBranchLineageEndpointColumns(
			tarDefs, dagInfo.pathFromLCAToTarLineageOnly,
			baseDefs, dagInfo.pathFromLCAToBaseLineageOnly,
		)
		if err != nil {
			return err
		}
		resolveBaseColumn = func(tarCol *plan.ColDef) *plan.ColDef {
			if baseCol := endpointColumns[strings.ToLower(tarCol.Name)]; baseCol != nil {
				return baseCol
			}
			if !isDataBranchUserVisibleColumn(tarCol) {
				return dataBranchColumnDefByLogicalName(baseDef, tarCol)
			}
			return nil
		}
		tables.def.tarLCAColNames = make([]string, len(tables.def.colNames))
		tables.def.baseLCAColNames = make([]string, len(tables.def.colNames))
		idx := -1
		for _, tarCol := range tarDef.Cols {
			if tarCol.Name == catalog.Row_ID {
				continue
			}
			idx++
			reaches, tarLCACol, tarForkCol, redefined := dataBranchColumnAtFork(
				tarDefs, dagInfo.pathFromLCAToTarLineageOnly, tarCol,
			)
			if !reaches || redefined || tarLCACol == nil {
				continue
			}
			tables.def.tarLCAColNames[idx] = tarLCACol.Name
			if tarForkCol != nil {
				tables.def.tarLCAColNames[idx] = tarForkCol.Name
			}
			// Keep the target's lineage name as a default when the base has no
			// lineage match, as in the shared probe layout.
			tables.def.baseLCAColNames[idx] = tables.def.tarLCAColNames[idx]
			if reaches, _, baseForkCol, redefined := dataBranchColumnAtFork(
				baseDefs, dagInfo.pathFromLCAToBaseLineageOnly, resolveBaseColumn(tarCol),
			); reaches && !redefined && baseForkCol != nil {
				tables.def.baseLCAColNames[idx] = baseForkCol.Name
			}
		}
		// The earlier anchor observes the shared LCA generation. Sibling PICK
		// selects each side's fork names separately.
		tarAnchor, baseAnchor, _ := dagInfo.lcaProbeAnchors(tarSP, baseSP)
		tables.def.lcaColNames = tables.def.tarLCAColNames
		if baseAnchor.LT(&tarAnchor) {
			tables.def.lcaColNames = tables.def.baseLCAColNames
		}
	}

	commonIdxes, commonVisibleIdxes, tarOnlyIdxes, err :=
		checkSchemaCompatibilityWithResolver(tarDef, baseDef, resolveBaseColumn)
	if err != nil {
		return err
	}
	tables.def.commonIdxes = commonIdxes
	tables.def.commonVisibleIdxes = commonVisibleIdxes
	commonVisibleSet := make(map[int]struct{}, len(commonVisibleIdxes))
	for _, idx := range commonVisibleIdxes {
		commonVisibleSet[idx] = struct{}{}
	}
	for _, idx := range tables.def.writableIdxes {
		if _, ok := commonVisibleSet[idx]; ok {
			tables.def.commonWritableIdxes = append(tables.def.commonWritableIdxes, idx)
		}
	}
	tables.def.tarOnlyIdxes = tarOnlyIdxes

	baseDataCols := make([]*plan.ColDef, 0, len(baseDef.Cols))
	for _, baseCol := range baseDef.Cols {
		if baseCol.Name != catalog.Row_ID {
			baseDataCols = append(baseDataCols, baseCol)
		}
	}
	tables.def.baseColToTarIdx = make([]int, len(baseDataCols))
	for i := range tables.def.baseColToTarIdx {
		tables.def.baseColToTarIdx[i] = -1
	}
	tables.def.baseColNames = make([]string, len(tables.def.colNames))
	tarDataIdx := -1
	for _, tarCol := range tarDef.Cols {
		if tarCol.Name == catalog.Row_ID {
			continue
		}
		tarDataIdx++
		baseCol := resolveBaseColumn(tarCol)
		if baseCol == nil {
			continue
		}
		tables.def.baseColNames[tarDataIdx] = baseCol.Name
		for i, candidate := range baseDataCols {
			if candidate == baseCol || strings.EqualFold(candidate.Name, baseCol.Name) {
				tables.def.baseColToTarIdx[i] = tarDataIdx
				break
			}
		}
	}
	writableIdxes := tables.def.writableIdxes
	if len(tables.def.tarOnlyIdxes) > 0 {
		writableIdxes = tables.def.commonWritableIdxes
	}
	tables.def.indexedSpecialUpdateIdxes = dataBranchIndexedSpecialUpdateColIdxes(
		*tables, baseDef, writableIdxes,
	)
	return nil
}

func dataBranchColumnIndexByName(colNames []string, name string) int {
	for i, colName := range colNames {
		if strings.EqualFold(colName, name) {
			return i
		}
	}
	return -1
}

func diffOnBase(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	wg *sync.WaitGroup,
	dagInfo branchMetaInfo,
	tblStuff tableStuff,
	copt compositeOption,
	emit emitFunc,
	pkFilter *engine.PKFilter,
	pickKeyHashmap databranchutils.BranchHashmap,
	betweenFrom, betweenTo *types.TS,
	preparePick pickApplySetup,
) (err error) {

	defer func() {
		wg.Done()
	}()

	var tarHandle []engine.ChangesHandle
	defer func() { closeDataBranchChangeHandles(tarHandle) }()

	if dagInfo.hasLCA() {
		tarSp, baseSp := tblStuff.resolvedSnapshots(ses)
		tarRelSp, baseRelSp := tblStuff.resolvedRelSnapshots(ses)
		lcaProbe := dagInfo.lcaProbeSnapshot(tarSp, baseSp)
		tarIdent, baseIdent := tblStuff.endpointIdentities(ctx, ses)
		lcaCandidates := dedupeBranchIdentities(tarIdent, baseIdent)
		tarID := tblStuff.tarRel.GetTableID(ctx)
		baseID := tblStuff.baseRel.GetTableID(ctx)
		var lcaWinner branchIdentity
		// When both operands are the LCA table, use the handle at the
		// earlier observation so the fallback sees that snapshot's schema.
		switch {
		case dagInfo.lcaTableId == tarID && (tarID != baseID || !baseSp.LT(&tarSp)):
			tblStuff.lcaRel = tblStuff.tarRel
			tblStuff.lcaRelSnapshot = tarRelSp
			lcaWinner = tarIdent
		case dagInfo.lcaTableId == baseID:
			tblStuff.lcaRel = tblStuff.baseRel
			tblStuff.lcaRelSnapshot = baseRelSp
			lcaWinner = baseIdent
		default:
			if tblStuff.lcaRel, lcaWinner, err = reopenDataBranchNodeByID(
				ctx, ses, bh, lcaCandidates, dagInfo.lcaTableId, lcaProbe,
			); err != nil {
				historicalErr := err
				endpointCTS, ctsErr := getTablesCreationCommitTS(
					ctx, ses, tarIdent, tblStuff.tarRel, baseIdent, tblStuff.baseRel,
					[]types.TS{tarSp, baseSp},
				)
				if ctsErr != nil {
					return ctsErr
				}
				if len(endpointCTS) != 2 {
					return moerr.NewInternalErrorNoCtxf(
						"data branch: failed to resolve creation TS for LCA endpoints",
					)
				}
				for _, endpointCreationTS := range endpointCTS {
					var binding dataBranchSnapshotRelation
					var zeroHistory bool
					binding, tblStuff.lcaStart, zeroHistory, err =
						resolveSameTransactionDataBranchRelation(
							ctx, ses, bh, lcaCandidates, dagInfo.lcaTableId, lcaProbe,
							endpointCreationTS, historicalErr,
						)
					if err != nil {
						return
					}
					if !zeroHistory {
						tblStuff.lcaRel, lcaWinner = binding.rel, binding.ident
						tblStuff.lcaRelSnapshot = binding.at
						tblStuff.lcaHasZeroHistory = false
						break
					}
					tblStuff.lcaHasZeroHistory = true
				}
			} else {
				tblStuff.lcaRelSnapshot = lcaProbe
			}
		}
		if !tblStuff.lcaHasZeroHistory && tblStuff.lcaIdent == nil {
			winner := lcaWinner
			tblStuff.lcaIdent = &winner
		}
		if !tblStuff.lcaHasZeroHistory && tarID != baseID {
			if tblStuff.lcaStart.IsEmpty() {
				lcaIdent := tblStuff.resolvedLCAIdentity(ctx, ses)
				lcaCTS, ctsErr := getTablesCreationCommitTS(
					ctx, ses, lcaIdent, tblStuff.lcaRel, lcaIdent, tblStuff.lcaRel,
					[]types.TS{lcaProbe, lcaProbe},
				)
				if ctsErr != nil {
					return ctsErr
				}
				if len(lcaCTS) == 0 {
					return moerr.NewInternalErrorNoCtxf(
						"data branch: failed to resolve creation TS for LCA table %d",
						dagInfo.lcaTableId,
					)
				}
				tblStuff.lcaStart = lcaCTS[0]
			}
			if tblStuff.lcaStart.GT(&tarSp) || tblStuff.lcaStart.GT(&baseSp) {
				return moerr.NewInternalErrorNoCtxf(
					"data branch: LCA table %d was created after an endpoint snapshot",
					dagInfo.lcaTableId,
				)
			}
		} else if tblStuff.lcaHasZeroHistory {
			logutil.Info("DataBranch-LCA-ZeroHistory",
				zap.Uint64("table-id", dagInfo.lcaTableId),
			)
		}
	}

	var openBase dataBranchChangeOpener
	if tarHandle, openBase, err = constructChangeHandle(
		ctx, ses, bh, &tblStuff, &dagInfo, pkFilter, betweenFrom, betweenTo, preparePick,
	); err != nil {
		return
	}

	return hashDiff(ctx, ses, bh, tblStuff, dagInfo, copt, emit, tarHandle, openBase, pickKeyHashmap)
}

type dataBranchChangeOpener func(context.Context) ([]engine.ChangesHandle, error)

func closeDataBranchChangeHandles(handles []engine.ChangesHandle) {
	for _, h := range handles {
		if h != nil {
			_ = h.Close()
		}
	}
}

func dataBranchPrimaryKeyColumns(tblDef *plan.TableDef) (kind int, names []string) {
	if tblDef == nil || tblDef.Pkey == nil {
		return -1, nil
	}
	if tblDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		return fakeKind, []string{catalog.FakePrimaryKeyColName}
	}
	if tblDef.Pkey.CompPkeyCol != nil {
		return compositeKind, tblDef.Pkey.Names
	}
	return normalKind, []string{tblDef.Pkey.PkeyColName}
}

func checkDataBranchPrimaryKeyCompatibilityWithResolver(
	tarDef, baseDef *plan.TableDef,
	resolveBaseColumn dataBranchEndpointColumnResolver,
) error {
	tarKind, tarNames := dataBranchPrimaryKeyColumns(tarDef)
	baseKind, baseNames := dataBranchPrimaryKeyColumns(baseDef)
	compatible := tarKind == baseKind && len(tarNames) == len(baseNames)
	if compatible && tarKind != fakeKind {
		for i := range tarNames {
			tarCol := dataBranchColumnDefByName(tarDef, tarNames[i])
			if tarCol == nil {
				compatible = false
				break
			}
			baseCol := resolveBaseColumn(tarCol)
			if baseCol == nil || !strings.EqualFold(baseCol.Name, baseNames[i]) {
				compatible = false
				break
			}
		}
	}
	if compatible {
		return nil
	}
	return moerr.NewInternalErrorNoCtxf(
		"schema compatibility check: target primary key columns (%s) do not match base primary key columns (%s)",
		strings.Join(tarNames, ","), strings.Join(baseNames, ","),
	)
}

func dataBranchColumnTypeAttributesEqual(left, right plan.Type) bool {
	return left.Width == right.Width &&
		left.Scale == right.Scale &&
		left.NumericAttributes == right.NumericAttributes &&
		left.Enumvalues == right.Enumvalues &&
		(left.Id != int32(types.T_enum) || left.GetEnumEncoding() == right.GetEnumEncoding() && left.EnumCollation == right.EnumCollation) &&
		left.AutoIncr == right.AutoIncr &&
		left.NotNullable == right.NotNullable
}

type dataBranchEndpointColumnResolver func(*plan.ColDef) *plan.ColDef

func checkSchemaCompatibilityWithResolver(
	tarDef, baseDef *plan.TableDef,
	resolveBaseColumn dataBranchEndpointColumnResolver,
) (commonIdxes, commonVisibleIdxes, tarOnlyIdxes []int, err error) {
	if err = checkDataBranchPrimaryKeyCompatibilityWithResolver(
		tarDef, baseDef, resolveBaseColumn,
	); err != nil {
		return
	}

	baseVisibleColMap := make(map[string]*plan.ColDef, len(baseDef.Cols))
	for _, col := range baseDef.Cols {
		if isDataBranchUserVisibleColumn(col) {
			nameKey := commonutil.EqualFoldKey(col.Name)
			if prev := baseVisibleColMap[nameKey]; prev != nil {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: base columns '%s' and '%s' have equivalent names",
					prev.Name, col.Name,
				)
				return
			}
			baseVisibleColMap[nameKey] = col
		}
	}

	commonColNameSet := make(map[string]bool)
	matchedBaseCols := make(map[*plan.ColDef]string)
	tarVisibleColMap := make(map[string]*plan.ColDef, len(tarDef.Cols))
	dataIdx := 0
	for _, tarCol := range tarDef.Cols {
		if tarCol.Name == catalog.Row_ID {
			continue
		}
		if tarCol.Name == catalog.FakePrimaryKeyColName ||
			tarCol.Name == catalog.CPrimaryKeyColName {
			dataIdx++
			continue
		}

		baseCol := resolveBaseColumn(tarCol)
		if baseCol != nil {
			if prevTarName, matched := matchedBaseCols[baseCol]; matched {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: base column '%s' matches multiple target columns ('%s' and '%s')",
					baseCol.Name, prevTarName, tarCol.Name,
				)
				return
			}
			matchedBaseCols[baseCol] = tarCol.Name
		}
		if isDataBranchUserVisibleColumn(tarCol) {
			tarNameKey := commonutil.EqualFoldKey(tarCol.Name)
			if prev := tarVisibleColMap[tarNameKey]; prev != nil {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: target columns '%s' and '%s' have equivalent names",
					prev.Name, tarCol.Name,
				)
				return
			}
			tarVisibleColMap[tarNameKey] = tarCol
		}
		if baseCol != nil {
			if !dataBranchGeneratedColumnsLogicallyEqual(
				tarCol, baseCol, tarDef, baseDef, resolveBaseColumn,
			) {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: column '%s' has different generated definitions",
					tarCol.Name,
				)
				return
			}
			if baseCol.Typ.Id == tarCol.Typ.Id {
				if !dataBranchColumnTypeAttributesEqual(baseCol.Typ, tarCol.Typ) {
					err = moerr.NewInternalErrorNoCtxf(
						"schema compatibility check: column '%s' has different type attributes",
						tarCol.Name,
					)
					return
				}
				if baseCol.NotNull != tarCol.NotNull {
					err = moerr.NewInternalErrorNoCtxf(
						"schema compatibility check: column '%s' has different nullability",
						tarCol.Name,
					)
					return
				}
				commonIdxes = append(commonIdxes, dataIdx)
				baseNameKey := commonutil.EqualFoldKey(baseCol.Name)
				commonColNameSet[commonutil.EqualFoldKey(tarCol.Name)] = true
				commonColNameSet[baseNameKey] = true
				if isDataBranchUserVisibleColumn(tarCol) {
					commonVisibleIdxes = append(commonVisibleIdxes, dataIdx)
				}
				delete(baseVisibleColMap, baseNameKey)
			} else {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: column '%s' exists in both schemas but has different types (target: %d, base: %d)",
					tarCol.Name, tarCol.Typ.Id, baseCol.Typ.Id,
				)
				return
			}
		} else {
			if isDataBranchUserVisibleColumn(tarCol) {
				tarOnlyIdxes = append(tarOnlyIdxes, dataIdx)
			}
		}
		dataIdx++
	}
	if baseDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName && len(tarOnlyIdxes) > 0 {
		err = moerr.NewInternalErrorNoCtx(
			"schema compatibility check: target-only columns require an explicit primary key",
		)
		return
	}
	if baseDef.Pkey.PkeyColName == catalog.FakePrimaryKeyColName {
		// For fake PK tables, the PK column is generated from all columns.
		// No specific PK name to verify.
	} else if baseDef.Pkey.CompPkeyCol != nil {
		for _, pkName := range baseDef.Pkey.Names {
			if !commonColNameSet[commonutil.EqualFoldKey(pkName)] {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: composite primary key column '%s' is not present in common columns",
					pkName,
				)
				return
			}
		}
	} else {
		pkName := baseDef.Pkey.PkeyColName
		if !commonColNameSet[commonutil.EqualFoldKey(pkName)] {
			err = moerr.NewInternalErrorNoCtxf(
				"schema compatibility check: primary key column '%s' is not present in common columns",
				pkName,
			)
			return
		}
	}

	for _, baseCol := range baseVisibleColMap {
		err = moerr.NewInternalErrorNoCtxf(
			"schema compatibility check: base column '%s' is not present in target schema",
			baseCol.Name,
		)
		return
	}

	return
}

// isDataBranchLogicalTypeEquivalent compares the type metadata that controls
// both DIFF value interpretation and OUTPUT AS table DDL. A relation ID can be
// preserved by an inplace ALTER, so matching column IDs and OIDs alone do not
// guarantee that values valid on one side can be materialized into the other.
func isDataBranchLogicalTypeEquivalent(left, right plan.Type) bool {
	return left.Id == right.Id &&
		left.SameCollation(right) &&
		dataBranchColumnTypeAttributesEqual(left, right)
}

func getRelationById(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tableId uint64,
	snapshot *plan.Snapshot,
) (rel engine.Relation, err error) {

	txnOp := bh.(*backExec).backSes.GetTxnHandler().txnOp
	snapshotStr := "current"

	if snapshot != nil && snapshot.TS != nil {
		txnOp = txnOp.CloneSnapshotOp(*snapshot.TS)
		snapshotStr = types.TimestampToTS(*snapshot.TS).ToString()
	}

	logutil.Info(
		"DataBranch-GetRelationByID-Start",
		zap.Uint64("table-id", tableId),
		zap.String("snapshot-ts", snapshotStr),
	)
	_, _, rel, err = ses.GetTxnHandler().GetStorage().GetRelationById(ctx, txnOp, tableId)
	if err != nil {
		logutil.Error(
			"DataBranch-GetRelationByID-Error",
			zap.Uint64("table-id", tableId),
			zap.String("snapshot-ts", snapshotStr),
			zap.String("txn", txnOp.Txn().DebugString()),
			zap.Error(err),
		)
		return nil, err
	}
	if rel != nil {
		logutil.Info(
			"DataBranch-GetRelationByID-Done",
			zap.Uint64("table-id", tableId),
			zap.String("table-name", rel.GetTableName()),
			zap.String("db-name", rel.GetTableDef(ctx).DbName),
			zap.String("snapshot-ts", snapshotStr),
		)
	}
	return rel, err
}

func isMissingDataBranchRelationByID(err error) bool {
	return moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) ||
		(moerr.IsMoErrCode(err, moerr.ErrInternal) &&
			strings.Contains(err.Error(), "can not find table by id"))
}

func getRelations(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tarName tree.TableName,
	baseName tree.TableName,
) (
	tarRel engine.Relation,
	baseRel engine.Relation,
	tarSnap *plan.Snapshot,
	baseSnap *plan.Snapshot,
	tarRelSnapshot types.TS,
	baseRelSnapshot types.TS,
	tarOperand *branchOperand,
	baseOperand *branchOperand,
	err error,
) {

	var (
		tarDB  engine.Database
		baseDB engine.Database

		tarDBName   string
		baseDBName  string
		tarTblName  string
		baseTblName string

		tarRouteDBName  string
		baseRouteDBName string
		tarRelCtx       = ctx
		baseRelCtx      = ctx
	)

	if tarSnap, err = resolveSnapshot(ses, tarName.AtTsExpr); err != nil {
		return
	}

	if baseSnap, err = resolveSnapshot(ses, baseName.AtTsExpr); err != nil {
		return
	}

	txnOpA := bh.(*backExec).backSes.GetTxnHandler().txnOp
	txnOpB := bh.(*backExec).backSes.GetTxnHandler().txnOp

	if tarSnap != nil && tarSnap.TS != nil {
		txnOpA = txnOpA.CloneSnapshotOp(*tarSnap.TS)
	}

	if baseSnap != nil && baseSnap.TS != nil {
		txnOpB = txnOpB.CloneSnapshotOp(*baseSnap.TS)
	}

	tarDBName = tarName.SchemaName.String()
	tarTblName = tarName.ObjectName.String()
	if len(tarDBName) == 0 {
		tarDBName = ses.GetTxnCompileCtx().DefaultDatabase()
	}

	baseDBName = baseName.SchemaName.String()
	baseTblName = baseName.ObjectName.String()
	if len(baseDBName) == 0 {
		baseDBName = ses.GetTxnCompileCtx().DefaultDatabase()
	}

	if len(tarDBName) == 0 || len(baseDBName) == 0 {
		err = moerr.NewInternalErrorNoCtxf("the base or target database cannot be empty.")
		return
	}

	// Re-classify both operands at execution time under the statement
	// transaction (design §4.1 consumer 2, I1): metadata that drifted
	// between the privilege probe and execution surfaces here with its
	// visibility cause. Visible operands route through the canonical
	// SubscriptionMeta.AccountId identity — attach P_src and rebind the
	// database name to D (design §4.2) — so a publisher-side decoy can
	// never answer for the physical source.
	tarRouteDBName = tarDBName
	if tarOperand, err = buildBranchOperand(
		ctx, ses, bh, txnOpA, tarDBName, tarTblName,
	); err != nil {
		return
	} else if tarOperand.isSubscription {
		tarRouteDBName = tarOperand.physDb
		tarRelCtx = tarOperand.ctx
	}
	baseRouteDBName = baseDBName
	if baseOperand, err = buildBranchOperand(
		ctx, ses, bh, txnOpB, baseDBName, baseTblName,
	); err != nil {
		return
	} else if baseOperand.isSubscription {
		baseRouteDBName = baseOperand.physDb
		baseRelCtx = baseOperand.ctx
	}

	tarSnapStr := "current"
	if tarSnap != nil && tarSnap.TS != nil {
		tarSnapStr = types.TimestampToTS(*tarSnap.TS).ToString()
	}
	baseSnapStr := "current"
	if baseSnap != nil && baseSnap.TS != nil {
		baseSnapStr = types.TimestampToTS(*baseSnap.TS).ToString()
	}
	logutil.Info(
		"DataBranch-GetRelations-Start",
		zap.String("target-db", tarDBName),
		zap.String("target-table", tarTblName),
		zap.String("target-snapshot-ts", tarSnapStr),
		zap.String("base-db", baseDBName),
		zap.String("base-table", baseTblName),
		zap.String("base-snapshot-ts", baseSnapStr),
		zap.Bool("target-subscription-routed", tarOperand.isSubscription),
		zap.Bool("base-subscription-routed", baseOperand.isSubscription),
	)

	eng := ses.proc.GetSessionInfo().StorageEngine
	if txnOpA != nil {
		tarRelSnapshot = types.TimestampToTS(txnOpA.SnapshotTS())
	}
	if tarDB, err = eng.Database(tarRelCtx, tarRouteDBName, txnOpA); err != nil {
		logutil.Error(
			"DataBranch-GetRelations-TargetDB-Error",
			zap.String("target-db", tarDBName),
			zap.String("target-route-db", tarRouteDBName),
			zap.String("target-table", tarTblName),
			zap.String("target-snapshot-ts", tarSnapStr),
			zap.String("target-txn", txnOpA.Txn().DebugString()),
			zap.Error(err),
		)
		return
	}

	if tarRel, err = tarDB.Relation(tarRelCtx, tarTblName, nil); err != nil {
		logutil.Error(
			"DataBranch-GetRelations-TargetTable-Error",
			zap.String("target-db", tarDBName),
			zap.String("target-route-db", tarRouteDBName),
			zap.String("target-table", tarTblName),
			zap.String("target-snapshot-ts", tarSnapStr),
			zap.Error(err),
		)
		return
	}
	if err = validateDataBranchNamedSnapshotScope(
		ctx, tarName.AtTsExpr, tarSnap, tarDBName, tarTblName, tarRel,
	); err != nil {
		return
	}

	if txnOpB != nil {
		baseRelSnapshot = types.TimestampToTS(txnOpB.SnapshotTS())
	}
	if baseDB, err = eng.Database(baseRelCtx, baseRouteDBName, txnOpB); err != nil {
		logutil.Error(
			"DataBranch-GetRelations-BaseDB-Error",
			zap.String("base-db", baseDBName),
			zap.String("base-table", baseTblName),
			zap.String("base-snapshot-ts", baseSnapStr),
			zap.String("base-txn", txnOpB.Txn().DebugString()),
			zap.Error(err),
		)
		return
	}

	if baseRel, err = baseDB.Relation(baseRelCtx, baseTblName, nil); err != nil {
		logutil.Error(
			"DataBranch-GetRelations-BaseTable-Error",
			zap.String("base-db", baseDBName),
			zap.String("base-table", baseTblName),
			zap.String("base-snapshot-ts", baseSnapStr),
			zap.Error(err),
		)
		return
	}
	if err = validateDataBranchNamedSnapshotScope(
		ctx, baseName.AtTsExpr, baseSnap, baseDBName, baseTblName, baseRel,
	); err != nil {
		return
	}

	logutil.Info(
		"DataBranch-GetRelations-Done",
		zap.Uint64("target-table-id", tarRel.GetTableID(ctx)),
		zap.Uint64("base-table-id", baseRel.GetTableID(ctx)),
		zap.String("target-db", tarRel.GetTableDef(ctx).DbName),
		zap.String("base-db", baseRel.GetTableDef(ctx).DbName),
	)

	return
}

// buildBranchOperand re-classifies one operand at execution time (design
// §4.1/§6.1) under the operand's own operator: a ts-pinned operand is
// classified in its snapshot namespace, so a table that was local at the
// pinned timestamp keeps its historical local identity when the database
// name was later dropped and recreated as a subscription (database
// replacement never reroutes historical reads). Publication authorization
// (liveness, scope) stays a live check on whatever the pinned namespace
// resolves to. A visible subscription operand carries the physical source
// identity P_src and the rebound database D; a local operand keeps the
// statement identity unchanged.
func buildBranchOperand(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	txnOp TxnOperator,
	dbName string,
	tblName string,
) (operand *branchOperand, err error) {
	classified, outOfScope, err := classifySubscriptionOperand(
		ctx, ses, txnOp, bh, dbName, tblName,
	)
	if err != nil {
		return nil, err
	}
	if outOfScope {
		return nil, newBranchOperandOutsidePublicationScopeError(ctx, dbName, tblName)
	}
	operand = &branchOperand{
		ctx: ctx,
	}
	if classified.local {
		operand.physAccount = ses.GetAccountId()
		operand.physDb = dbName
		return operand, nil
	}
	operand.isSubscription = true
	operand.physAccount = classified.physAccount
	operand.physDb = classified.physDb
	operand.ctx = defines.AttachAccountId(ctx, classified.physAccount)
	return operand, nil
}

func validateDataBranchNamedSnapshotScope(
	ctx context.Context,
	atTsExpr *tree.AtTimeStamp,
	snapshot *plan2.Snapshot,
	databaseName string,
	tableName string,
	relation engine.Relation,
) error {
	if atTsExpr == nil || atTsExpr.Type != tree.ATTIMESTAMPSNAPSHOT {
		return nil
	}
	tableDef := relation.GetTableDef(ctx)
	return plan2.ValidateSnapshotScope(
		snapshot, databaseName, tableName, tableDef.DbId, plan2.SnapshotTableID(tableDef),
	)
}

func constructChangeHandle(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tables *tableStuff,
	branchInfo *branchMetaInfo,
	pkFilter *engine.PKFilter,
	betweenFrom, betweenTo *types.TS,
	preparePick pickApplySetup,
) (
	tarHandle []engine.ChangesHandle,
	openBase dataBranchChangeOpener,
	err error,
) {
	var (
		handle    engine.ChangesHandle
		tarRange  collectRange
		baseRange collectRange
		start     = time.Now()
	)

	defer func() {
		fields := []zap.Field{
			zap.Int("target-handle-cnt", len(tarHandle)),
			zap.Int("base-range-cnt", len(baseRange.rel)),
			zap.Duration("duration", time.Since(start)),
		}
		if err != nil {
			fields = append(fields, zap.Error(err))
			logutil.Warn("DataBranch-ConstructChangeHandle-Error", fields...)
			return
		}
		logutil.Info("DataBranch-ConstructChangeHandle-Done", fields...)
	}()

	if tarRange, baseRange, err = decideCollectRange(
		ctx, ses, bh, *tables, branchInfo, betweenFrom != nil && betweenTo != nil,
	); err != nil {
		return
	}
	tarSnapshot, baseSnapshot := tables.resolvedSnapshots(ses)
	tarRelSp, baseRelSp := tables.resolvedRelSnapshots(ses)
	tarIdent, baseIdent := tables.endpointIdentities(ctx, ses)

	var candidates []branchIdentity
	if betweenFrom != nil && betweenTo != nil {
		tables.boundedPick = true
		tarRange.restrict(*betweenFrom, *betweenTo)
		candidates = dedupeBranchIdentities(tarIdent, baseIdent)
	}
	tarHydrationRel := tables.tarRel
	tarHydrationSnapshot := tarSnapshot
	tarHydrationRelSnapshot := tarRelSp
	tarHydrationIdent := tarIdent
	var boundedUpperColumns *dataBranchClearColumns
	tables.tarVisibleState, tables.baseVisibleState = tarRange.crossesClear(), baseRange.crossesClear()
	if tables.tarVisibleState {
		if betweenFrom != nil && betweenTo != nil {
			// The surviving segments may start after lo because the destination
			// already inherited the source prefix at its fork.
			last := tarRange.rel[len(tarRange.rel)-1]
			baselineAt := *betweenFrom
			if first := tarRange.from[0].Prev(); first.GT(&baselineAt) {
				baselineAt = first
			}
			if tables.tarClearBaseline, err = dataBranchSourceAt(
				ctx, ses, bh, candidates, branchInfo, last, baselineAt,
			); err != nil {
				return
			}
			if tables.tarClearBaseline.rel != nil {
				if tables.tarClearBaseline.columns, err = boundedDataBranchClearColumns(
					ctx, ses, bh, candidates, *tables, branchInfo, *tables.tarClearBaseline, tarSnapshot,
				); err != nil {
					return
				}
			}
			if betweenTo.LT(&tarSnapshot) {
				var endpoint *dataBranchSnapshotRelation
				if endpoint, err = dataBranchSourceAt(ctx, ses, bh, candidates, branchInfo, last, *betweenTo); err != nil {
					return
				}
				if endpoint.rel == nil {
					err = moerr.NewInternalErrorNoCtx("data branch source is missing at the upper snapshot")
					return
				}
				tarHydrationRel, tarHydrationSnapshot, tarHydrationIdent = endpoint.rel, endpoint.at, endpoint.ident
				tarHydrationRelSnapshot = endpoint.at
				if boundedUpperColumns, err = boundedDataBranchClearColumns(
					ctx, ses, bh, candidates, *tables, branchInfo, *endpoint, tarSnapshot,
				); err != nil {
					return
				}
				tables.tarClearBaseline.upperColumns = boundedUpperColumns.present
			}
		}
		// The endpoint image contains only surviving rows from the last clear
		// and its successors, including rows materialized by later COPY ALTERs.
		tarRange = dataBranchVisibleRange(tarHydrationRel, tarHydrationSnapshot, tarHydrationIdent)
	} else if betweenTo != nil && betweenTo.LT(&tarHydrationSnapshot) && len(tarRange.rel) > 0 {
		// The collection relation can have been opened after the upper
		// snapshot, even for ordinary DML on the same table ID.
		var endpoint *dataBranchSnapshotRelation
		last := tarRange.rel[len(tarRange.rel)-1]
		if endpoint, err = dataBranchSourceAt(ctx, ses, bh, candidates, branchInfo, last, *betweenTo); err != nil {
			return
		}
		if endpoint.rel == nil {
			err = moerr.NewInternalErrorNoCtx("data branch source is missing at the upper snapshot")
			return
		}
		tarHydrationRel, tarHydrationSnapshot, tarHydrationIdent = endpoint.rel, endpoint.at, endpoint.ident
		tarHydrationRelSnapshot = endpoint.at
		if boundedUpperColumns, err = boundedDataBranchClearColumns(
			ctx, ses, bh, candidates, *tables, branchInfo, *endpoint, tarSnapshot,
		); err != nil {
			return
		}
	}
	if tables.tarClearBaseline != nil && (!branchInfo.hasLCA() || tables.lcaHasZeroHistory) {
		// An unrelated destination has no fork baseline. Compare its visible
		// rows to the source's lower snapshot when matching picked changes.
		tables.baseVisibleState = true
	}
	if tables.tarVisibleState && branchInfo.hasLCA() && tables.def.pkKind == fakeKind {
		// Once a clear invalidates the source's hidden row identities, both
		// sides must match duplicates by value and retain live destination
		// identities for any excess source deletions.
		tables.baseVisibleState = true
	}
	if tables.baseVisibleState {
		baseRange = dataBranchVisibleRange(tables.baseRel, baseSnapshot, baseIdent)
	}
	if preparePick != nil {
		var upperColumns []*plan.ColDef
		if boundedUpperColumns != nil {
			upperColumns = boundedUpperColumns.present
		}
		if err = preparePick(upperColumns); err != nil {
			return
		}
	}
	targetDef := tables.tarRel.GetTableDef(ctx)
	resources := &dataBranchVisibleStateRecoveryResources{allocator: tables.hashmapAllocator}
	ctx = engine.WithVisibleStateRecoveryResources(ctx, resources)

	// collectFn dispatches to the PK-filtered or plain CollectChanges variant.
	collectFn := func(
		ctx context.Context,
		rel engine.Relation,
		from, end types.TS,
		mp *mpool.MPool,
	) (engine.ChangesHandle, error) {
		if pkFilter != nil && pkFilter.Valid() {
			return databranchutils.CollectChangesWithPKFilter(
				ctx, rel, from, end, mp, pkFilter,
			)
		}
		return databranchutils.CollectChanges(ctx, rel, from, end, mp)
	}

	for i := range tarRange.rel {
		collectStart := time.Now()
		segRel := tarRange.rel[i]
		tarSegIdent := tarRange.segmentIdentity(i, tarIdent)
		var historicalColumns []*plan.ColDef
		if boundedUpperColumns != nil {
			if segRel.GetTableID(ctx) == tarHydrationRel.GetTableID(ctx) {
				segRel, tarSegIdent = tarHydrationRel, tarHydrationIdent
				historicalColumns = boundedUpperColumns.present
			} else {
				segment := dataBranchSnapshotRelation{rel: segRel, ident: tarSegIdent, at: tarRange.segmentSnapshot(i, tarRelSp)}
				var columns *dataBranchClearColumns
				if columns, err = boundedDataBranchClearColumns(
					ctx, ses, bh, candidates, *tables, branchInfo, segment, tarSnapshot,
				); err != nil {
					return
				}
				historicalColumns = columns.present
			}
		}
		var (
			sourceMapping   []int
			needsProjection bool
		)
		if historicalColumns != nil || segRel.GetTableID(ctx) != tables.tarRel.GetTableID(ctx) {
			if sourceMapping, err = dataBranchHistoricalColToTargetIdx(
				segRel.GetTableDef(identityCtx(ctx, tarSegIdent)), targetDef, tables.def.colNames,
				tables.def.tarOnlyIdxes, historicalColumns, false,
			); err != nil {
				return
			}
			needsProjection = dataBranchNeedsHistoricalProjection(
				sourceMapping, len(tables.def.colNames),
			)
		}
		collectCtx := identityCtx(ctx, tarSegIdent)
		if startBoundary := tarRange.startBoundary(i); startBoundary != nil {
			collectCtx = engine.WithVisibleStateStartRelation(
				collectCtx, startBoundary,
			)
		}
		if handle, err = collectFn(
			collectCtx,
			segRel,
			tarRange.from[i],
			tarRange.end[i],
			ses.proc.Mp(),
		); err != nil {
			return
		}
		logutil.Info("DataBranch-CollectChanges-Open",
			zap.String("side", "target"),
			zap.Uint64("table-id", segRel.GetTableID(ctx)),
			zap.String("from", tarRange.from[i].ToString()),
			zap.String("to", tarRange.end[i].ToString()),
			zap.Bool("has-handle", handle != nil),
			zap.Duration("duration", time.Since(collectStart)),
		)

		if handle != nil {
			handle = scopeChangesHandleToSegmentOwner(handle, tarSegIdent)
			if needsProjection {
				historical := &historicalDataBranchChangesHandle{
					inner:               handle,
					sourceMapping:       sourceMapping,
					tblStuff:            *tables,
					ses:                 ses,
					endpointRel:         tarHydrationRel,
					endpointSnapshot:    tarHydrationSnapshot,
					endpointRelSnapshot: tarHydrationRelSnapshot,
					endpointIdent:       tarHydrationIdent,
					hydrate: segRel.GetTableID(ctx) !=
						tarHydrationRel.GetTableID(ctx),
				}
				if boundedUpperColumns != nil {
					historical.endpointColumns = boundedUpperColumns.present
				}
				handle = historical
			}
			tarHandle = append(tarHandle, handle)
		}
	}

	// Let MERGE determine the relevant keys before opening the destination.
	openBase = func(ctx context.Context) (handles []engine.ChangesHandle, err error) {
		ctx = engine.WithVisibleStateRecoveryResources(ctx, resources)
		var handle engine.ChangesHandle
		for i := range baseRange.rel {
			collectStart := time.Now()
			var (
				sourceMapping   []int
				needsProjection bool
			)
			if baseRange.rel[i].GetTableID(ctx) != tables.baseRel.GetTableID(ctx) {
				if sourceMapping, err = dataBranchSourceColToTargetIdx(
					baseRange.rel[i].GetTableDef(ctx), targetDef, tables.def.colNames,
					tables.def.tarOnlyIdxes, true,
				); err != nil {
					return
				}
				needsProjection = dataBranchNeedsHistoricalProjection(
					sourceMapping, len(tables.def.colNames),
				)
			}
			baseSegIdent := baseRange.segmentIdentity(i, baseIdent)
			collectCtx := identityCtx(ctx, baseSegIdent)
			if startBoundary := baseRange.startBoundary(i); startBoundary != nil {
				collectCtx = engine.WithVisibleStateStartRelation(
					collectCtx, startBoundary,
				)
			}
			if handle, err = collectFn(
				collectCtx,
				baseRange.rel[i],
				baseRange.from[i],
				baseRange.end[i],
				ses.proc.Mp(),
			); err != nil {
				return
			}
			logutil.Info("DataBranch-CollectChanges-Open",
				zap.String("side", "base"),
				zap.Uint64("table-id", baseRange.rel[i].GetTableID(ctx)),
				zap.String("from", baseRange.from[i].ToString()),
				zap.String("to", baseRange.end[i].ToString()),
				zap.Bool("has-handle", handle != nil),
				zap.Duration("duration", time.Since(collectStart)),
			)

			if handle != nil {
				handle = scopeChangesHandleToSegmentOwner(handle, baseSegIdent)
				if needsProjection {
					handle = &historicalDataBranchChangesHandle{
						inner:               handle,
						sourceMapping:       sourceMapping,
						tblStuff:            *tables,
						ses:                 ses,
						endpointRel:         tables.baseRel,
						endpointSnapshot:    baseSnapshot,
						endpointRelSnapshot: baseRelSp,
						endpointIdent:       baseIdent,
						hydrate: baseRange.rel[i].GetTableID(ctx) !=
							tables.baseRel.GetTableID(ctx),
					}
				} else if baseRange.rel[i].GetTableID(ctx) == tables.baseRel.GetTableID(ctx) {
					handle = &currentBaseChangesHandle{inner: handle, tblStuff: *tables}
				}
				handles = append(handles, handle)
			}
		}
		return
	}

	return
}

func dataBranchVisibleRange(rel engine.Relation, at types.TS, ident branchIdentity) collectRange {
	return collectRange{
		from: []types.TS{types.MinTs()}, end: []types.TS{at},
		rel: []engine.Relation{rel}, idents: []branchIdentity{ident},
	}
}

// dataBranchSourceAt resolves the source's physical generations first.
// Before the source fork, only the retained segment and the path it inherited
// can contribute a window image. Clamp each ancestor to its captured horizon.
func dataBranchSourceAt(
	ctx context.Context, ses *Session, bh BackgroundExec, candidates []branchIdentity,
	info *branchMetaInfo, lastRetained engine.Relation, at types.TS,
) (*dataBranchSnapshotRelation, error) {
	for _, id := range info.tarRebuildChain {
		rel, ident, err := reopenDataBranchNodeByID(ctx, ses, bh, candidates, id, at)
		if err == nil {
			return &dataBranchSnapshotRelation{rel: rel, ident: ident, at: at}, nil
		}
		if !isMissingDataBranchRelationByID(err) {
			return nil, err
		}
	}
	path, snapshots := info.pathFromLCAToTar, info.pathFromLCAToTarTS
	for i := slices.Index(path, lastRetained.GetTableID(ctx)); i >= 0; i-- {
		segmentAt := at
		if i+1 < len(path) && snapshots[i+1].LT(&segmentAt) {
			segmentAt = snapshots[i+1]
		}
		rel, ident, err := reopenDataBranchNodeByID(ctx, ses, bh, candidates, path[i], segmentAt)
		if err == nil {
			return &dataBranchSnapshotRelation{rel: rel, ident: ident, at: segmentAt}, nil
		}
		if !isMissingDataBranchRelationByID(err) {
			return nil, err
		}
	}
	return &dataBranchSnapshotRelation{at: at}, nil
}

// Resolve the schema along the source path from a bounded snapshot to the
// endpoint. Within a generation the snapshot can predate an in-place
// rename or DROP/ADD, so include both definitions and compare their stable IDs.
func boundedDataBranchClearColumns(
	ctx context.Context, ses *Session, bh BackgroundExec, candidates []branchIdentity, tables tableStuff,
	info *branchMetaInfo, historical dataBranchSnapshotRelation, endpointSP types.TS,
) (*dataBranchClearColumns, error) {
	id := historical.rel.GetTableID(ctx)
	endpointID := tables.tarRel.GetTableID(ctx)
	var defs []*plan.TableDef
	var pathTS []types.TS
	var lineageOnly []bool
	if id == endpointID {
		defs = []*plan.TableDef{tables.tarRel.GetTableDef(ctx)}
	} else {
		var path []uint64
		if i := slices.Index(info.pathFromLCAToTar, id); i >= 0 {
			path, pathTS = info.pathFromLCAToTar[i:], info.pathFromLCAToTarTS[i:]
			lineageOnly = info.pathFromLCAToTarLineageOnly[i:]
			if len(tables.tarPathDefs) == len(info.pathFromLCAToTar) {
				defs = tables.tarPathDefs[i:]
			}
		} else if i := slices.Index(info.tarRebuildChain, id); i >= 0 && i < len(info.tarRebuildChainTS) {
			path, pathTS = slices.Clone(info.tarRebuildChain[:i+1]), slices.Clone(info.tarRebuildChainTS[:i+1])
			slices.Reverse(path)
			slices.Reverse(pathTS)
		}
		if defs == nil {
			var err error
			defs, _, err = dataBranchPathTableDefs(ctx, ses, bh, candidates, tables.tarRel, endpointSP, path, pathTS)
			if err != nil {
				return nil, err
			}
		}
	}
	if lineageOnly == nil {
		lineageOnly = make([]bool, len(defs))
		for i := 1; i < len(lineageOnly); i++ {
			lineageOnly[i] = true
		}
	}
	if len(defs) > 1 {
		var err error
		defs, lineageOnly, err = dataBranchClearCreationSchemas(ctx, ses, bh, candidates,
			tables.tarRel, endpointSP, defs, pathTS, lineageOnly, true)
		if err != nil {
			return nil, err
		}
	}
	older := historical.rel.GetTableDef(identityCtx(ctx, historical.ident))
	return resolveDataBranchClearColumns(tables.def.colNames, append([]*plan.TableDef{older}, defs...),
		append([]bool{false}, lineageOnly...)), nil
}

// Use a versioned generation's creation schema before its final schema. An
// in-place ALTER may have changed the name or default without rewriting rows.
// Bounded PICK can also consume a logical parent's historical segment.
func dataBranchClearCreationSchemas(
	ctx context.Context, ses *Session, bh BackgroundExec, owners []branchIdentity,
	endpoint engine.Relation, endpointSP types.TS, defs []*plan.TableDef, pathTS []types.TS, edges []bool,
	includeForks bool,
) ([]*plan.TableDef, []bool, error) {
	out := make([]*plan.TableDef, 0, len(defs))
	outEdges := make([]bool, 0, len(defs))
	for i, def := range defs {
		if i != 0 && (edges[i] || includeForks) && def.Version != 0 && defs[i-1].TblId != def.TblId {
			rel, owner, at := endpoint, owners[0], endpointSP
			if i+1 < len(defs) {
				var err error
				at = pathTS[i+1]
				rel, owner, err = reopenDataBranchNodeByID(ctx, ses, bh, owners, def.TblId, at)
				if err != nil {
					return nil, nil, err
				}
			}
			createdAt, err := getTablesCreationCommitTS(ctx, ses, owner, rel, owner, rel, []types.TS{at, at})
			if err != nil {
				return nil, nil, err
			}
			created, owner, err := reopenDataBranchNodeByID(ctx, ses, bh, []branchIdentity{owner}, def.TblId, createdAt[0])
			if err != nil {
				return nil, nil, err
			}
			creationDef := created.GetTableDef(identityCtx(ctx, owner))
			if creationDef.Version != 0 {
				// The catalog lookup can fall back to a rewritten row when
				// history is unavailable. Its default is not the introduction value.
				return nil, nil, moerr.NewNotSupportedNoCtxf(
					"DATA BRANCH cannot establish the creation schema for table %d across a clear", def.TblId,
				)
			}
			out = append(out, creationDef)
			outEdges = append(outEdges, edges[i])
			out, outEdges = append(out, def), append(outEdges, true)
			continue
		}
		out, outEdges = append(out, def), append(outEdges, edges[i])
	}
	return out, outEdges, nil
}

func dataBranchPathTableDefs(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	candidates []branchIdentity,
	endpointRel engine.Relation,
	endpointSP types.TS,
	path []uint64,
	pathTS []types.TS,
) (defs []*plan.TableDef, ancestorVisibleAt types.TS, err error) {
	if len(path) == 0 || len(path) != len(pathTS) || len(candidates) == 0 {
		return nil, types.TS{}, moerr.NewInternalErrorNoCtx("data branch: invalid schema lineage path")
	}
	defs = make([]*plan.TableDef, len(path))
	childRel, childSnapshot, childOwner := endpointRel, endpointSP, candidates[0]
	var childCreation types.TS
	for i := len(path) - 1; i >= 0; i-- {
		nodeID := path[i]
		if i == len(path)-1 {
			defs[i] = endpointRel.GetTableDef(ctx)
			continue
		}
		snapshot := dataBranchCollectRelationSnapshot(endpointSP, pathTS[i+1], false)
		rel, winner, err := reopenDataBranchNodeByID(
			ctx, ses, bh, candidates, nodeID, snapshot,
		)
		var nodeCreation types.TS
		if err != nil {
			historicalErr := err
			if childCreation.IsEmpty() {
				cts, ctsErr := getTablesCreationCommitTS(
					ctx, ses, childOwner, childRel, childOwner, childRel,
					[]types.TS{childSnapshot, childSnapshot},
				)
				if ctsErr != nil || len(cts) == 0 {
					return nil, types.TS{}, historicalErr
				}
				childCreation = cts[0]
			}
			var binding dataBranchSnapshotRelation
			var zeroHistory bool
			binding, nodeCreation, zeroHistory, err = resolveSameTransactionDataBranchRelation(
				ctx, ses, bh, candidates, nodeID, pathTS[i+1], childCreation, historicalErr,
			)
			if err != nil {
				return nil, types.TS{}, err
			}
			if zeroHistory {
				// The child clone materializes the source schema. A parent with no
				// committed catalog generation therefore has the same schema as the
				// already-resolved child at this lineage edge.
				defs[i] = defs[i+1]
				continue
			}
			rel, winner, snapshot = binding.rel, binding.ident, binding.at
		} else if i == 0 && rel.GetTableID(identityCtx(ctx, winner)) == nodeID {
			ancestorVisibleAt = snapshot
		}
		childRel, childSnapshot, childOwner, childCreation = rel, snapshot, winner, nodeCreation
		defs[i] = rel.GetTableDef(identityCtx(ctx, winner))
	}
	return defs, ancestorVisibleAt, nil
}

func resolveSameTransactionDataBranchRelation(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	candidates []branchIdentity,
	nodeID uint64,
	nodeSnapshot types.TS,
	endpointCTS types.TS,
	historicalErr error,
) (binding dataBranchSnapshotRelation, nodeCTS types.TS, zeroHistory bool, err error) {
	history, _ := ctx.Value(branchCatalogHistoryKey{}).(*branchCatalogHistory)
	binding.at = endpointCTS
	if history != nil {
		if proven := history.creationFromVisibility[nodeID]; proven.GT(&nodeSnapshot) && proven.LE(&endpointCTS) {
			binding.at, nodeCTS = proven, proven
		}
	}
	binding.rel, binding.ident, err = reopenDataBranchNodeByID(ctx, ses, bh, candidates, nodeID, binding.at)
	if err != nil {
		if nodeCTS.IsEmpty() && isMissingDataBranchRelationByID(historicalErr) &&
			isMissingDataBranchRelationByID(err) &&
			nodeSnapshot.LT(&endpointCTS) {
			logutil.Info("DataBranch-CollectRange-ZeroHistory",
				zap.Uint64("table-id", nodeID),
				zap.String("clone-ts", nodeSnapshot.ToString()),
				zap.String("endpoint-creation-ts", endpointCTS.ToString()),
			)
			err = nil
			zeroHistory = true
			return
		}
		err = historicalErr
		return
	}
	if !nodeCTS.IsEmpty() {
		return
	}
	if isMissingDataBranchRelationByID(historicalErr) && nodeSnapshot.LT(&endpointCTS) {
		// A physical generation absent immediately before the commit and
		// visible at it establishes the creation boundary.
		beforeCommit := endpointCTS.Prev()
		beforeErr := historicalErr
		if beforeCommit != nodeSnapshot {
			_, _, beforeErr = reopenDataBranchNodeByID(ctx, ses, bh, []branchIdentity{binding.ident}, nodeID, beforeCommit)
		}
		if isMissingDataBranchRelationByID(beforeErr) {
			if history != nil {
				if history.creationFromVisibility == nil {
					history.creationFromVisibility = make(map[uint64]types.TS)
				}
				history.creationFromVisibility[nodeID] = endpointCTS
			}
			logutil.Info("DataBranch-TableCTS-Resolve-Done",
				zap.Uint64("table-id", nodeID),
				zap.String("path", "SnapshotVisibility"),
				zap.String("commit-ts", endpointCTS.ToString()),
			)
			return binding, endpointCTS, false, nil
		}
	}

	ctsList, ctsErr := getTablesCreationCommitTS(
		ctx, ses, binding.ident, binding.rel, binding.ident, binding.rel, []types.TS{endpointCTS, endpointCTS},
	)
	if ctsErr != nil || len(ctsList) == 0 ||
		!ctsList[0].GT(&nodeSnapshot) || ctsList[0].GT(&endpointCTS) {
		err = historicalErr
		return
	}
	nodeCTS = ctsList[0]
	return
}

func dataBranchColumnReachesLCA(
	pathDefs []*plan.TableDef,
	lineageOnly []bool,
	endpointCol *plan.ColDef,
) (reachesLCA bool, lcaCol *plan.ColDef, redefined bool) {
	reachesLCA, lcaCol, _, redefined = dataBranchColumnAtFork(pathDefs, lineageOnly, endpointCol)
	return
}

func dataBranchColumnAtFork(
	pathDefs []*plan.TableDef,
	lineageOnly []bool,
	endpointCol *plan.ColDef,
) (reachesLCA bool, lcaCol, forkCol *plan.ColDef, redefined bool) {
	if len(pathDefs) == 0 || len(pathDefs) != len(lineageOnly) || endpointCol == nil {
		return false, nil, nil, false
	}
	forkParentIdx := 0
	if forkIdx, ok := firstDataBranchForkIndex(lineageOnly, len(pathDefs)); ok {
		forkParentIdx = forkIdx - 1
	}
	if forkParentIdx == len(pathDefs)-1 {
		forkCol = endpointCol
	}
	current := endpointCol
	for i := len(pathDefs) - 2; i >= 0; i-- {
		previous := dataBranchPreviousLineageColumn(pathDefs[i], pathDefs[i+1], current, lineageOnly[i+1])
		if previous == nil {
			for j := i - 1; j >= 0; j-- {
				if dataBranchColumnDefByLogicalName(pathDefs[j], endpointCol) != nil {
					return false, nil, forkCol, true
				}
			}
			return false, nil, forkCol, false
		}
		current = previous
		if i == forkParentIdx {
			forkCol = current
		}
	}
	return true, current, forkCol, false
}

func dataBranchPreviousLineageColumn(previousDef, currentDef *plan.TableDef, current *plan.ColDef, lineageOnly bool) *plan.ColDef {
	if previousDef.TblId != 0 && previousDef.TblId == currentDef.TblId {
		return dataBranchColumnDefByIdentity(previousDef, current)
	}
	if previous := dataBranchColumnDefByName(previousDef, current.Name); previous != nil {
		return previous
	}
	if !lineageOnly {
		if previous := dataBranchColumnDefByLogicalName(previousDef, current); previous != nil {
			return previous
		}
	}
	// COPY ALTER identifiers are table-local. A rename can use them only
	// when the schema on this edge proves the correspondence.
	return dataBranchColumnDefByRenameIdentity(previousDef, currentDef, current)
}

func dataBranchColumnDefByRenameIdentity(
	previousDef *plan.TableDef,
	currentDef *plan.TableDef,
	currentCol *plan.ColDef,
) *plan.ColDef {
	previousCol := dataBranchColumnDefByIdentity(previousDef, currentCol)
	if previousCol == nil || strings.EqualFold(previousCol.Name, currentCol.Name) ||
		dataBranchColumnDefByName(currentDef, previousCol.Name) != nil {
		return nil
	}

	previousVisible := 0
	currentVisible := 0
	matchedPrevious := make(map[*plan.ColDef]struct{})
	for _, col := range previousDef.Cols {
		if isDataBranchUserVisibleColumn(col) {
			previousVisible++
		}
	}
	for _, col := range currentDef.Cols {
		if !isDataBranchUserVisibleColumn(col) {
			continue
		}
		currentVisible++
		matched := dataBranchColumnDefByIdentity(previousDef, col)
		if matched == nil || !isDataBranchUserVisibleColumn(matched) {
			return nil
		}
		if _, duplicate := matchedPrevious[matched]; duplicate {
			return nil
		}
		matchedPrevious[matched] = struct{}{}
		if sameName := dataBranchColumnDefByName(previousDef, col.Name); sameName != nil {
			if sameName != matched {
				return nil
			}
		} else if dataBranchColumnDefByName(currentDef, matched.Name) != nil {
			return nil
		}
	}
	if previousVisible != currentVisible {
		return nil
	}
	return previousCol
}

func dataBranchLCASchemaContainsColumn(lcaDef *plan.TableDef, col *plan.ColDef) bool {
	if lcaDef == nil || col == nil {
		return false
	}
	if dataBranchColumnDefByName(lcaDef, col.Name) != nil {
		return true
	}
	originName := col.GetOriginCaseName()
	return !strings.EqualFold(originName, col.Name) &&
		dataBranchColumnDefByName(lcaDef, originName) != nil
}

func validateDataBranchColumnLineage(
	tarDefs []*plan.TableDef,
	tarLineageOnly []bool,
	baseDefs []*plan.TableDef,
	baseLineageOnly []bool,
) error {
	_, err := dataBranchLineageEndpointColumns(
		tarDefs, tarLineageOnly, baseDefs, baseLineageOnly,
	)
	return err
}

func dataBranchLineageEndpointColumns(
	tarDefs []*plan.TableDef,
	tarLineageOnly []bool,
	baseDefs []*plan.TableDef,
	baseLineageOnly []bool,
) (map[string]*plan.ColDef, error) {
	if len(tarDefs) == 0 || len(baseDefs) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("data branch: missing schema lineage")
	}
	tarEndpoint := tarDefs[len(tarDefs)-1]
	baseEndpoint := baseDefs[len(baseDefs)-1]
	endpointColumns := make(map[string]*plan.ColDef, len(tarEndpoint.Cols))
	seenTargetKeys := make(map[string]string, len(tarEndpoint.Cols))
	for _, tarCol := range tarEndpoint.Cols {
		if !isDataBranchUserVisibleColumn(tarCol) {
			continue
		}
		key := commonutil.EqualFoldKey(tarCol.Name)
		if prevName, exists := seenTargetKeys[key]; exists {
			return nil, moerr.NewInternalErrorNoCtxf(
				"schema compatibility check: target columns '%s' and '%s' have equivalent names",
				prevName, tarCol.Name,
			)
		}
		seenTargetKeys[key] = tarCol.Name
		tarReachesLCA, tarLCACol, tarRedefined := dataBranchColumnReachesLCA(
			tarDefs, tarLineageOnly, tarCol,
		)
		baseCol := dataBranchColumnDefByLogicalName(baseEndpoint, tarCol)
		if baseCol == nil && tarReachesLCA && !tarRedefined {
			// A rename without OriginName can only be proved by both endpoint
			// columns reaching the same logical LCA column. Endpoint-local
			// ColId/Seqnum values alone are insufficient because sibling ALTERs
			// and hidden columns can independently reuse them.
			for _, candidate := range baseEndpoint.Cols {
				if !isDataBranchUserVisibleColumn(candidate) {
					continue
				}
				candidateReachesLCA, candidateLCACol, candidateRedefined :=
					dataBranchColumnReachesLCA(baseDefs, baseLineageOnly, candidate)
				if candidateRedefined || !candidateReachesLCA ||
					dataBranchEndpointColumnDef(baseDefs[0], tarLCACol) != candidateLCACol {
					continue
				}
				if baseCol != nil {
					return nil, moerr.NewInternalErrorNoCtxf(
						"schema compatibility check: column '%s' has ambiguous lineage",
						tarCol.Name,
					)
				}
				baseCol = candidate
			}
		}
		if baseCol == nil || !isDataBranchUserVisibleColumn(baseCol) {
			continue
		}
		baseReachesLCA, baseLCACol, baseRedefined := dataBranchColumnReachesLCA(
			baseDefs, baseLineageOnly, baseCol,
		)
		identityMismatch := tarRedefined || baseRedefined || tarReachesLCA != baseReachesLCA
		if tarReachesLCA && baseReachesLCA {
			identityMismatch = dataBranchEndpointColumnDef(baseDefs[0], tarLCACol) != baseLCACol
		}
		if !tarReachesLCA && !baseReachesLCA {
			// Independently added same-name columns are compatible when the
			// LCA did not contain that logical column. If it did, both sides
			// dropped and recreated the name, so old values are not lineage-
			// compatible with either endpoint column.
			identityMismatch = identityMismatch ||
				dataBranchLCASchemaContainsColumn(tarDefs[0], tarCol) ||
				dataBranchLCASchemaContainsColumn(baseDefs[0], baseCol)
		}
		if identityMismatch {
			return nil, moerr.NewInternalErrorNoCtxf(
				"schema compatibility check: column '%s' has different identity",
				tarCol.Name,
			)
		}
		endpointColumns[strings.ToLower(tarCol.Name)] = baseCol
	}
	return endpointColumns, nil
}

func decideCollectRange(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tables tableStuff,
	dagInfo *branchMetaInfo, boundedPick bool,
) (
	tarCollectRange collectRange,
	baseCollectRange collectRange,
	err error,
) {

	tarTableID := tables.tarRel.GetTableID(ctx)
	baseTableID := tables.baseRel.GetTableID(ctx)
	tarSp, baseSp := tables.resolvedSnapshots(ses)
	tarRelSp, baseRelSp := tables.resolvedRelSnapshots(ses)
	tarIdent, baseIdent := tables.endpointIdentities(ctx, ses)

	// ============================================================
	// Running example used throughout the comments below.
	//
	// A multi-fork branch tree (depth 4, 19 nodes, 10 leaves):
	//
	//                          t0  (root)
	//                       /   |   \
	//                     t1   t2   t3
	//                    /  \   |   /  \
	//                  t4   t5 t6  t7   t8
	//                 / \   /\ /\  /\   /\
	//                t9 t10 ... t15 t16 ... t18
	//
	// Every non-root node was cloned from its parent at some
	// CloneTS, then performed its own insert/update/delete writes.
	// The root t0 also performed extra writes after the whole tree
	// was built. The `data branch diff` query we need to answer:
	//
	//     data branch diff t9 against t0
	//
	// `t9 against t0` exercises a 3-edge skip: the LCA of (t9, t0)
	// is t0 itself; the path from LCA down to the target endpoint
	// is path[LCA → tar] = [t0, t1, t4, t9]; the path on the base
	// side is path[LCA → base] = [t0]. With this geometry, the
	// invariants below let us derive the correct collect ranges
	// for any pair of nodes in any tree shape.
	//
	// Boundary semantics:
	// 1. childCreateCommitTS (child.CTS) marks when the child table
	//    itself becomes visible. The cloned rows are materialized
	//    by that DDL, so child-owned change collection must start
	//    from child.CTS.Next() to avoid re-reading inherited rows.
	// 2. CloneTS marks the source snapshot on the parent side used
	//    by the clone. Parent-side incremental comparison ending at
	//    the next child's CloneTS captures every parent write that
	//    is still observable on this side (later parent writes are
	//    invisible — the fork already happened).
	// ============================================================

	// case 0: tar and base resolve to the same table id.
	// Diff degenerates into a snapshot-vs-snapshot comparison on
	// that single relation; the DAG model does not apply.
	//   -|-----------|------------|----
	//   cts          sp1          sp2
	//   diff t(sp1) against t(sp2) → diff empty against (sp1, sp2]
	//   diff t(sp2) against t(sp1) → diff (sp1, sp2] against empty
	if tarTableID == baseTableID {
		if tarSp.LE(&baseSp) {
			// tar collect nothing
			baseCollectRange = collectRange{
				from:        []types.TS{tarSp.Next()},
				end:         []types.TS{baseSp},
				rel:         []engine.Relation{tables.baseRel},
				relSnapshot: []types.TS{baseRelSp},
				idents:      []branchIdentity{baseIdent},
			}
		} else {
			tarCollectRange = collectRange{
				from:        []types.TS{baseSp.Next()},
				end:         []types.TS{tarSp},
				rel:         []engine.Relation{tables.tarRel},
				relSnapshot: []types.TS{tarRelSp},
				idents:      []branchIdentity{tarIdent},
			}
			// base collect nothing
		}
		return
	}

	lcaIdent := tables.resolvedLCAIdentity(ctx, ses)
	explicitTxn := ses.GetTxnHandler().InMultiStmtTransactionMode()
	resolveEndpoint := func(ident branchIdentity, rel engine.Relation, tableID uint64, snap types.TS, path []uint64) (types.TS, error) {
		// An explicit transaction can resolve its own uncommitted catalog
		// writes. Preserve the committed-endpoint check before collecting
		// changes, which only sees committed rows.
		if !explicitTxn && !dagInfo.hasLCA() && len(path) == 1 {
			return types.TS{}, nil
		}
		// At an endpoint snapshot a checkpoint may only retain an ALTER's
		// rewritten catalog row. Reuse the bound already proven at the LCA
		// for the same physical generation so earlier writes remain visible.
		if tableID == dagInfo.lcaTableId && ident.account == lcaIdent.account &&
			!tables.lcaStart.IsEmpty() && tables.lcaStart.LE(&snap) {
			return tables.lcaStart, nil
		}
		timestamps, err := getTablesCreationCommitTS(ctx, ses, ident, rel, ident, rel, []types.TS{snap, snap})
		if err != nil {
			return types.TS{}, err
		}
		return timestamps[0], nil
	}

	tarCTS, err := resolveEndpoint(tarIdent, tables.tarRel, tarTableID, tarSp, dagInfo.pathFromLCAToTar)
	if err != nil {
		return
	}
	baseCTS, err := resolveEndpoint(baseIdent, tables.baseRel, baseTableID, baseSp, dagInfo.pathFromLCAToBase)
	if err != nil {
		return
	}

	if boundedPick && tables.def.pkKind != fakeKind && dagInfo.directPickCloneCommit(tarTableID, baseTableID, baseCTS) {
		dagInfo.directPickCommit = baseCTS
	}

	// case 1: tar and base have no LCA (two unrelated tables).
	// Whole-history diff: each side reads everything it has from
	// the start of time up to its snapshot. There is no shared
	// ancestor to anchor the comparison, so the DAG model does
	// not apply either.
	if dagInfo.lcaTableId == 0 {
		if tarCollectRange, _, err = buildSideCollectRange(
			ctx, ses, bh, tables, dedupeBranchIdentities(tarIdent, baseIdent), tarSp, tarCTS,
			dagInfo.pathFromLCAToTar, dagInfo.pathFromLCAToTarTS, dagInfo.pathFromLCAToTarClearsRows,
			nil, nil, types.TS{}, true,
		); err != nil {
			return
		}
		if baseCollectRange, _, err = buildSideCollectRange(
			ctx, ses, bh, tables, dedupeBranchIdentities(baseIdent, tarIdent), baseSp, baseCTS,
			dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS, dagInfo.pathFromLCAToBaseClearsRows,
			nil, nil, types.TS{}, true,
		); err != nil {
			return
		}
		return
	}

	// ============================================================
	// case 2: tar and base share an LCA in the DAG. This is the
	// general path that must work uniformly for any tree shape and
	// any depth. We unify what used to be three separate sub-cases
	// (LCA == base, LCA == tar, LCA == third node) into one model
	// driven by the LCA→endpoint paths captured in dagInfo.
	//
	// Logical state of an endpoint X at some snapshot tX:
	//
	//     state(X, tX) = ⋃ over each ancestor A on path[root, X] of
	//                       writes_on(A) within window_for(A, X, tX)
	//
	// Two sides of the diff therefore differ only in writes that
	// happen on path[LCA, endpoint] of each side — every ancestor
	// strictly above LCA is shared and contributes the same rows
	// (folded into both sides' clone-materialization), so it
	// cancels out and never needs to be read.
	//
	// For each ancestor A on path[LCA, endpoint] this side's own
	// "mutation window" is:
	//
	//     windowFrom_A = A.CTS + 1                        (A's own
	//                                                      writes,
	//                                                      excluding
	//                                                      clone)
	//     windowEnd_A  = nextChildOnPath.CloneTS          (A is on
	//                                                      the path
	//                                                      but is not
	//                                                      the
	//                                                      endpoint)
	//                  | endpointSP                       (A is the
	//                                                      endpoint)
	//
	// Walked through on the running example for `diff t9 against t0`:
	//
	//   path[LCA → tar]  = [t0, t1, t4, t9]
	//   path[LCA → base] = [t0]
	//
	//   For tar (t9):
	//     A = t0 (LCA): own writes that *t9* sees =
	//         (t0.CTS, t1.CloneTS]  ← t0 writes BEFORE t1 was
	//                                  forked are the ones t9
	//                                  inherits via the t0→t1→t4→t9
	//                                  clone chain. After t1 was
	//                                  forked, t0 mutations are
	//                                  invisible to t9.
	//     A = t1 (intermediate): (t1.CTS, t4.CloneTS]
	//     A = t4 (intermediate): (t4.CTS, t9.CloneTS]
	//     A = t9 (endpoint):     (t9.CTS, tarSP]
	//
	//   For base (t0): A = t0 (endpoint = LCA): (t0.CTS, baseSP]
	//
	// Symmetric prefix on the LCA. Both endpoints inherit the LCA's
	// state cloned at *their* fork moment. The prefix
	// (LCA.CTS, min(thisFirstChildCloneTS, otherFirstChildCloneTS)]
	// is therefore identical on both sides and would simply cancel
	// inside the hash-diff. We clamp this side's LCA window lower
	// bound up to otherFork.Next() so the IO is skipped entirely.
	//
	// Concretely for `diff t9 against t0`: tar's LCA window is
	// (t0.CTS, t1.CloneTS]. Base IS the LCA, so otherFork = baseSP
	// (= "now"); since baseSP > t1.CloneTS, the clamp does not move
	// windowFrom and the full window is collected. Conversely for
	// base (which is the LCA), tar's first child is t1, so
	// otherFork = t1.CloneTS and base collects only
	// (t1.CloneTS, baseSP] — t0's pre-fork writes that t9 already
	// inherits are not collected on either side.
	//
	// The two sides' segment lists feed the hash-diff algorithm,
	// which still reconciles whatever remaining symmetric writes
	// reach both sides (e.g. the LCA's own post-fork writes that
	// some descendants share). The unified model thus generalizes
	// the historical case-2/3/4 logic into a single walk regardless
	// of depth or which side hosts the LCA.
	// ============================================================
	tarPath := dagInfo.pathFromLCAToTar
	tarPathTS := dagInfo.pathFromLCAToTarTS
	basePath := dagInfo.pathFromLCAToBase
	basePathTS := dagInfo.pathFromLCAToBaseTS
	if len(tarPath) == 0 || len(basePath) == 0 {
		err = moerr.NewInternalErrorNoCtxf(
			"data branch diff: missing DAG path (tar=%d base=%d lca=%d)",
			tarTableID, baseTableID, dagInfo.lcaTableId,
		)
		return
	}
	tarDefs, _, err := dataBranchPathTableDefs(
		ctx, ses, bh, dedupeBranchIdentities(tarIdent, baseIdent),
		tables.tarRel, tarSp, tarPath, tarPathTS,
	)
	if err != nil {
		return tarCollectRange, baseCollectRange, err
	}
	baseDefs, _, err := dataBranchPathTableDefs(
		ctx, ses, bh, dedupeBranchIdentities(baseIdent, tarIdent),
		tables.baseRel, baseSp, basePath, basePathTS,
	)
	if err != nil {
		return tarCollectRange, baseCollectRange, err
	}
	if err = validateDataBranchColumnLineage(
		tarDefs, dagInfo.pathFromLCAToTarLineageOnly,
		baseDefs, dagInfo.pathFromLCAToBaseLineageOnly,
	); err != nil {
		return tarCollectRange, baseCollectRange, err
	}

	var tarHasZeroHistory, baseHasZeroHistory bool
	if tarCollectRange, tarHasZeroHistory, err = buildSideCollectRange(
		ctx, ses, bh, tables, dedupeBranchIdentities(tarIdent, baseIdent), tarSp, tarCTS,
		tarPath, tarPathTS, dagInfo.pathFromLCAToTarClearsRows, basePathTS, dagInfo.pathFromLCAToBaseLineageOnly, baseSp, false,
	); err != nil {
		return
	}
	if baseCollectRange, baseHasZeroHistory, err = buildSideCollectRange(
		ctx, ses, bh, tables, dedupeBranchIdentities(baseIdent, tarIdent), baseSp, baseCTS,
		basePath, basePathTS, dagInfo.pathFromLCAToBaseClearsRows, tarPathTS, dagInfo.pathFromLCAToTarLineageOnly, tarSp, false,
	); err != nil {
		return
	}
	if tarHasZeroHistory || baseHasZeroHistory {
		// An intermediate created and dropped in one transaction has no
		// committed relation history to walk. The child creation commit still
		// materializes that intermediate's complete state, including writes made
		// before the clone. Compare both endpoint histories directly so inherited
		// rows cancel while those writes remain visible in the diff.
		// If a committed clear separates two generations, keep its
		// segment and timestamp for window clipping and state recovery.
		if !tarCollectRange.crossesClear() {
			tarCollectRange = dataBranchVisibleRange(tables.tarRel, tarSp, tarIdent)
			tarCollectRange.relSnapshot = []types.TS{tarRelSp}
		}
		if !baseCollectRange.crossesClear() {
			baseCollectRange = dataBranchVisibleRange(tables.baseRel, baseSp, baseIdent)
			baseCollectRange.relSnapshot = []types.TS{baseRelSp}
		}
		logutil.Info("DataBranch-CollectRange-Fallback-WholeHistory",
			zap.Bool("target-zero-history", tarHasZeroHistory),
			zap.Bool("base-zero-history", baseHasZeroHistory),
		)
	}
	return
}

// buildSideCollectRange materializes one side of `data branch diff`
// using the unified ancestor-walk described above. It walks selfPath
// (LCA → endpoint, top-down) and emits one collect segment per
// ancestor.
//
// Per-ancestor window (A is the i-th node on selfPath):
//
//	windowFrom_A = A.CTS.Next()
//	windowEnd_A  = selfPath[i+1].CloneTS  if A is intermediate
//	             | endpointSP             if A is endpoint
//
// LCA prune (i == 0):
//
//	windowFrom_A = max(windowFrom_A, otherFork.Next())
//	where otherFork = otherPath[1].CloneTS if otherEndpoint != LCA
//	                | otherSP              if otherEndpoint == LCA
//
// Walked through on the running example `diff t9 against t0` for the
// tar side (selfPath = [t0, t1, t4, t9], otherPath = [t0]):
//
//	i=0  A = t0 (LCA)
//	     windowFrom = t0.CTS + 1
//	     windowEnd  = t1.CloneTS                       (selfPath[1])
//	     LCA prune:  otherEndpoint == LCA, so otherFork = otherSP
//	                 (= baseSP). baseSP > t1.CloneTS makes the window empty.
//	     emit no segment
//
//	i=1  A = t1 (intermediate)
//	     windowFrom = t1.CTS + 1
//	     windowEnd  = t4.CloneTS                       (selfPath[2])
//	     emit (t1_rel, t1.CTS+1, t4.CloneTS]
//
//	i=2  A = t4 (intermediate)
//	     windowFrom = t4.CTS + 1
//	     windowEnd  = t9.CloneTS                       (selfPath[3])
//	     emit (t4_rel, t4.CTS+1, t9.CloneTS]
//
//	i=3  A = t9 (endpoint)
//	     windowFrom = t9.CTS + 1
//	     windowEnd  = tarSP
//	     emit (t9_rel, t9.CTS+1, tarSP]
//
// Empty windows (windowFrom > windowEnd) are dropped silently.
//
// Relations are looked up once per node (cache-hit on tar/base/lca,
// one fresh fetch per intermediate). CTSes are resolved lazily and
// reuse the already-known endpointCTS for the endpoint.
func buildSideCollectRange(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tables tableStuff,
	candidates []branchIdentity,
	endpointSP types.TS,
	endpointCTS types.TS,
	selfPath []uint64,
	selfPathTS []types.TS,
	selfPathClearsRows []bool,
	otherPathTS []types.TS,
	otherPathLineageOnly []bool,
	otherSP types.TS,
	wholeHistory bool,
) (cr collectRange, hasZeroHistory bool, err error) {

	endpointID := selfPath[len(selfPath)-1]
	tarIdent, baseIdent := tables.endpointIdentities(ctx, ses)
	tarRelSp, baseRelSp := tables.resolvedRelSnapshots(ses)
	var previousRel engine.Relation
	restartWholeHistory := false
	for i, nodeID := range selfPath {
		var (
			rel             engine.Relation
			segIdent        branchIdentity
			windowFrom      types.TS
			windowEnd       types.TS
			nodeCTS         types.TS
			nodeCTSResolved bool
		)
		// Resolve the segment boundary before opening the relation. ALTER
		// generations are dropped after their replacement is materialized, so
		// an intermediate physical table must be opened at the transition/fork
		// snapshot where it was still visible, not at the endpoint snapshot.
		if i == len(selfPath)-1 {
			windowEnd = endpointSP
		} else {
			windowEnd = selfPathTS[i+1]
		}
		relationSnapshot := dataBranchCollectRelationSnapshot(
			endpointSP, windowEnd, i == len(selfPath)-1,
		)

		// Reuse an endpoint handle only for the endpoint segment. A physical
		// generation that is the opposite side's endpoint can still be an
		// intermediate segment on this side, whose window extends to a later
		// ALTER transition and therefore requires a relation opened there.
		if i == len(selfPath)-1 && nodeID == tables.tarRel.GetTableID(ctx) {
			rel = tables.tarRel
			relationSnapshot = tarRelSp
			segIdent = tarIdent
		} else if i == len(selfPath)-1 && nodeID == tables.baseRel.GetTableID(ctx) {
			rel = tables.baseRel
			relationSnapshot = baseRelSp
			segIdent = baseIdent
		} else {
			var winner branchIdentity
			if rel, winner, err = reopenDataBranchNodeByID(
				ctx, ses, bh, candidates, nodeID, relationSnapshot,
			); err != nil {
				historicalErr := err
				var binding dataBranchSnapshotRelation
				var zeroHistory bool
				binding, nodeCTS, zeroHistory, err = resolveSameTransactionDataBranchRelation(
					ctx, ses, bh, candidates, nodeID, relationSnapshot, endpointCTS, historicalErr,
				)
				if err != nil {
					return
				}
				if zeroHistory {
					hasZeroHistory = true
					if !slices.Contains(selfPathClearsRows, true) {
						return
					}
					// The next committed table materializes all inherited
					// rows. Skip the ephemeral relation, but continue resolving
					// later transitions, including the actual clear commit.
					previousRel = nil
					restartWholeHistory = true
					continue
				}
				rel, winner, relationSnapshot = binding.rel, binding.ident, binding.at
				nodeCTSResolved = true
			}
			segIdent = winner
		}

		if wholeHistory && i == 0 {
			windowFrom = types.MinTs()
		} else {
			// Resolve creation commit TS so the window starts after the
			// clone-materialization commit. Reuse the boundary already
			// resolved for the LCA or the endpoint.
			if i == 0 && !wholeHistory && segIdent.account == tables.resolvedLCAIdentity(ctx, ses).account &&
				!tables.lcaStart.IsEmpty() && tables.lcaStart.LE(&windowEnd) {
				nodeCTS = tables.lcaStart
			} else if nodeID == endpointID {
				nodeCTS = endpointCTS
			} else if !nodeCTSResolved {
				ctsList, err2 := getTablesCreationCommitTS(
					ctx, ses, segIdent, rel, segIdent, rel,
					[]types.TS{relationSnapshot, relationSnapshot},
				)
				if err2 != nil {
					err = err2
					return
				}
				if len(ctsList) == 0 {
					err = moerr.NewInternalErrorNoCtxf(
						"data branch: failed to resolve creation TS for table %d", nodeID)
					return
				}
				nodeCTS = ctsList[0]
			}
			windowFrom = nodeCTS.Next()
			if restartWholeHistory {
				windowFrom = types.MinTs()
			}
		}

		// LCA prune (i == 0): clamp to skip the prefix that the
		// other side inherits identically via clone.
		if i == 0 && !wholeHistory {
			otherFork, hasFork := firstDataBranchForkTS(otherPathTS, otherPathLineageOnly)
			if !hasFork {
				// Other endpoint IS the LCA; observation goes up to
				// otherSP.
				otherFork = otherSP
			}
			otherForkNext := otherFork.Next()
			if otherForkNext.GT(&windowFrom) {
				windowFrom = otherForkNext
			}
		}

		var clearAt types.TS
		if i > 0 && i < len(selfPathClearsRows) && selfPathClearsRows[i] {
			// clone_ts is the protected parent snapshot. The clear becomes
			// visible at the replacement commit, even with no subsequent DML.
			clearAt = nodeCTS
			windowFrom = nodeCTS
		}
		if windowFrom.GT(&windowEnd) {
			previousRel = rel
			continue
		}
		restartWholeHistory = false
		cr.rel = append(cr.rel, rel)
		cr.relSnapshot = append(cr.relSnapshot, relationSnapshot)
		cr.from = append(cr.from, windowFrom)
		cr.end = append(cr.end, windowEnd)
		cr.idents = append(cr.idents, segIdent)
		cr.startBoundaryRel = append(cr.startBoundaryRel, previousRel)
		if len(selfPathClearsRows) > 0 {
			cr.clearAt = append(cr.clearAt, clearAt)
		}
		previousRel = rel
	}
	return
}

func dataBranchCollectRelationSnapshot(endpointSP, windowEnd types.TS, endpoint bool) types.TS {
	if endpoint {
		return endpointSP
	}
	return windowEnd
}

// getTablesCreationCommitTS resolves the creation commit timestamp for
// both tar and base tables, preferring the original catalog row at the
// requested snapshot and replaying catalog changes when that row is unavailable.
func getTablesCreationCommitTS(
	ctx context.Context,
	ses *Session,
	tarIdent branchIdentity,
	tar engine.Relation,
	baseIdent branchIdentity,
	base engine.Relation,
	snapshot []types.TS,
) ([]types.TS, error) {
	txnSnap := types.TimestampToTS(ses.GetTxnHandler().GetTxn().SnapshotTS())
	history, _ := ctx.Value(branchCatalogHistoryKey{}).(*branchCatalogHistory)
	dbLowerBounds := make(map[dbCreatedTimeLowerBoundKey]types.TS)
	tableCTS := make(map[tableCreationCommitTSKey]types.TS)
	if history != nil {
		dbLowerBounds = history.dbLowerBounds
		tableCTS = history.tableCTS
	}

	snapFor := func(idx int) types.TS {
		if idx < len(snapshot) && !snapshot[idx].IsEmpty() {
			return snapshot[idx]
		}
		return txnSnap
	}

	resolve := func(ident branchIdentity, targetRel engine.Relation, snap types.TS) (types.TS, error) {
		totalStart := time.Now()
		// Attach the resolved owner to the *current* caller context: catalog
		// reads below resolve in the context's account, so the descriptor's
		// captured resolution context must not substitute for the live one
		// (same identityCtx derivation the scans use).
		rctx := identityCtx(ctx, ident)
		tableID := targetRel.GetTableID(rctx)
		if history != nil {
			// The physical creation can follow a co-committed child's
			// fork snapshot. Callers use that boundary for the empty window.
			if ts, ok := history.creationFromVisibility[tableID]; ok {
				return ts, nil
			}
		}
		lowerBound, err := getDatabaseCreatedTimeLowerBound(
			rctx, ses, ident, targetRel, snap, dbLowerBounds,
		)
		if err != nil {
			return types.TS{}, err
		}

		key := tableCreationCommitTSKey{
			accountID:  ident.account,
			tableID:    tableID,
			database:   targetRel.GetTableDef(rctx).DbName,
			table:      targetRel.GetTableName(),
			snapshot:   snap,
			lowerBound: lowerBound,
		}
		if ts, ok := tableCTS[key]; ok {
			return ts, nil
		}

		readerStart := time.Now()
		catalogKey := packMoTablesCPKey(key.accountID, key.database, key.table)
		ts, original, readerErr := readTableCatalogCommitTS(rctx, ses, tableID, snap, catalogKey)
		readerCost := time.Since(readerStart)
		var collectCost time.Duration
		finish := func(ts types.TS, path string) (types.TS, error) {
			tableCTS[key] = ts
			logutil.Info("DataBranch-TableCTS-Resolve-Done",
				zap.Uint64("table-id", tableID),
				zap.String("snapshot", snap.ToString()),
				zap.String("lower-bound", lowerBound.ToString()),
				zap.String("path", path),
				zap.String("commit-ts", ts.ToString()),
				zap.Duration("reader-cost", readerCost),
				zap.Duration("collectchanges-cost", collectCost),
				zap.Duration("total-cost", time.Since(totalStart)),
			)
			return ts, nil
		}
		if readerErr == nil && original && !ts.IsEmpty() && ts.GE(&lowerBound) && ts.LE(&snap) {
			return finish(ts, "Reader")
		}
		if err := ctx.Err(); err != nil {
			return types.TS{}, err
		}

		if history != nil {
			creation, err := history.lineageCreationCommit(rctx, ses, tableID, snap, txnSnap)
			if err != nil {
				return types.TS{}, err
			}
			if !creation.ts.IsEmpty() {
				return finish(creation.ts, creation.source)
			}
		}

		collectStart := time.Now()
		replayed, collectErr := getTableCreationCommitTSByCollectChanges(
			rctx, ses, tableID, snap, lowerBound, packMoDatabaseCPKey(key.accountID, key.database), history != nil, false,
		)
		collectCost = time.Since(collectStart)
		if collectErr == nil {
			return finish(replayed, "CollectChanges")
		}
		if err := ctx.Err(); err != nil {
			return types.TS{}, err
		}

		logutil.Warn("getTablesCreationCommitTS: CollectChanges failed, trying Reader fallback",
			zap.Uint64("table-id", tableID),
			zap.String("snapshot", snap.ToString()),
			zap.String("lower-bound", lowerBound.ToString()),
			zap.Duration("collectchanges-cost", collectCost),
			zap.Error(collectErr),
		)
		readerStart = time.Now()
		// Keep the ID-based recovery for historical names and catalog formats
		// where the compound key lookup cannot resolve the row.
		ts, _, readerErr = readTableCatalogCommitTS(rctx, ses, tableID, snap, nil)
		readerCost += time.Since(readerStart)
		if readerErr == nil && !ts.IsEmpty() {
			return finish(ts, "ReaderFallback")
		}

		// A parent created in the same transaction as its branch has no row
		// at the pre-commit fork timestamp. Its later creation timestamp
		// makes the inherited parent window empty.
		if snap.LT(&txnSnap) {
			readerStart = time.Now()
			currentTS, _, currentErr := readTableCatalogCommitTS(rctx, ses, tableID, txnSnap, nil)
			readerCost += time.Since(readerStart)
			if currentErr == nil && currentTS.GT(&snap) {
				return finish(currentTS, "PostCreationSnapshotFallback")
			}
		}
		if readerErr == nil {
			readerErr = moerr.NewInternalErrorNoCtxf("cannot find table %d commit ts at snapshot %s",
				tableID, snap.ToString())
		}
		logutil.Warn("DataBranch-TableCTS-Resolve-Error",
			zap.Uint64("table-id", tableID),
			zap.String("snapshot", snap.ToString()),
			zap.String("lower-bound", lowerBound.ToString()),
			zap.Duration("collectchanges-cost", collectCost),
			zap.Duration("reader-cost", readerCost),
			zap.Duration("total-cost", time.Since(totalStart)),
			zap.Error(readerErr),
		)
		return types.TS{}, readerErr
	}

	tarCTS, err := resolve(tarIdent, tar, snapFor(0))
	if err != nil {
		return nil, err
	}
	baseCTS, err := resolve(baseIdent, base, snapFor(1))
	if err != nil {
		return nil, err
	}
	return []types.TS{tarCTS, baseCTS}, nil
}

type dbCreatedTimeLowerBoundKey struct {
	accountID  uint32
	databaseID uint64
	database   string
	snapshot   types.TS
}

type tableCreationCommitTSKey struct {
	accountID  uint32
	tableID    uint64
	database   string
	table      string
	snapshot   types.TS
	lowerBound types.TS
}

type branchCatalogHistoryKey struct{}

type branchCreationCommit struct {
	ts     types.TS
	source string
}

// Branch reconciliation and the diff producer resolve catalog history sequentially.
// Their results are scoped to this statement's transaction.
type branchCatalogHistory struct {
	dbLowerBounds          map[dbCreatedTimeLowerBoundKey]types.TS
	tableCTS               map[tableCreationCommitTSKey]types.TS
	lineageTables          map[uint64]struct{}
	lineageCTS             map[uint64]branchCreationCommit
	creationFromVisibility map[uint64]types.TS
}

func (h *branchCatalogHistory) setLineageTables(dag *databranchutils.DataBranchDAG, branch branchMetaInfo) {
	h.lineageTables = make(map[uint64]struct{})
	for _, path := range [][]uint64{branch.pathFromLCAToTar, branch.pathFromLCAToBase} {
		for _, id := range path {
			if dag.HasParent(id) {
				h.lineageTables[id] = struct{}{}
			}
		}
	}
}

// Branch creation, copy-and-swap ALTER and table restore insert a live lineage
// row in the creation transaction. An account restore can replace the catalog
// containing that row while leaving its companion protection snapshot intact.
func (h *branchCatalogHistory) lineageCreationCommit(
	ctx context.Context, ses *Session, tableID uint64, snap, txnSnap types.TS,
) (branchCreationCommit, error) {
	if _, ok := h.lineageTables[tableID]; !ok {
		return branchCreationCommit{}, nil
	}
	if h.lineageCTS == nil {
		ids := make([]uint64, 0, len(h.lineageTables))
		for id := range h.lineageTables {
			ids = append(ids, id)
		}
		h.lineageCTS = make(map[uint64]branchCreationCommit, len(ids))
		if err := h.readLineageCommits(ctx, ses, txnSnap, ids); err != nil {
			return branchCreationCommit{}, err
		}
	}

	creation := h.lineageCTS[tableID]
	// Protection snapshots pin the branch's data, while the auxiliary
	// catalogs can be compacted and collected independently.
	if creation.ts.GT(&snap) {
		return branchCreationCommit{}, nil
	}
	return creation, nil
}

func branchCatalogGenerationAt(
	ctx context.Context, ses *Session, name string, snap types.TS,
) (id uint64, since types.TS, err error) {
	handler := ses.GetTxnHandler()
	op := handler.GetTxn().CloneSnapshotOp(snap.ToTimestamp())
	db, err := handler.GetStorage().Database(ctx, catalog.MO_CATALOG, op)
	if err != nil {
		return 0, types.TS{}, err
	}
	rel, err := db.Relation(ctx, name, nil)
	if err != nil {
		return 0, types.TS{}, err
	}
	id = rel.GetTableID(ctx)
	key := packMoTablesCPKey(catalog.System_Account, catalog.MO_CATALOG, name)
	since, _, err = readTableCatalogCommitTS(ctx, ses, id, snap, key)
	return
}

type branchCreationProtection struct {
	edge   databranchutils.DataBranchMetadata
	before types.TS
}

func (h *branchCatalogHistory) readLineageCommits(
	ctx context.Context, ses *Session, snap types.TS, ids []uint64,
) error {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	catalogID, catalogSince, err := branchCatalogGenerationAt(sysCtx, ses, catalog.MO_BRANCH_METADATA, snap)
	if err != nil {
		return err
	}
	if catalogSince.IsEmpty() || catalogSince.GT(&snap) {
		return nil
	}

	mp := ses.proc.Mp()
	idVec := vector.NewVec(types.T_uint64.ToType(), mp)
	defer idVec.Free(mp)
	if err := vector.AppendFixedList(idVec, ids, nil, mp); err != nil {
		return err
	}
	filter, err := readutil.ConstructInExpr(sysCtx, "table_id", idVec)
	if err != nil {
		return err
	}
	var protections []branchCreationProtection
	err = scanSnapshotRelationByID(
		sysCtx, "branch-creation-commit-ts", ses, catalogID, snap,
		[]string{"table_id", "table_deleted", objectio.DefaultCommitTS_Attr, "p_table_id", "clone_ts"},
		[]types.Type{types.T_uint64.ToType(), types.T_bool.ToType(), types.T_TS.ToType(), types.T_uint64.ToType(), types.T_int64.ToType()},
		filter, 1, func(bat *batch.Batch) error {
			tableIDs := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])
			deleted := vector.MustFixedColWithTypeCheck[bool](bat.Vecs[1])
			commits := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[2])
			parentIDs := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[3])
			forks := vector.MustFixedColWithTypeCheck[int64](bat.Vecs[4])
			for i, id := range tableIDs {
				if _, ok := h.lineageTables[id]; !ok {
					continue
				}
				ts := commits[i]
				if ts.GT(&snap) {
					continue
				}
				hasOriginalCommit := !bat.Vecs[2].IsNull(uint64(i)) && ts.GT(&catalogSince)
				if hasOriginalCommit && !deleted[i] {
					h.lineageCTS[id] = branchCreationCommit{ts: ts, source: "BranchMetadata"}
					continue
				}
				// The original protection was written with the child table.
				// Its commit must precede a drop marker or a catalog copy.
				before := catalogSince
				if hasOriginalCommit {
					before = ts
				}
				protections = append(protections, branchCreationProtection{
					edge:   databranchutils.DataBranchMetadata{TableID: id, PTableID: parentIDs[i], CloneTS: forks[i]},
					before: before,
				})
			}
			return nil
		},
	)
	if err != nil || len(protections) == 0 {
		return err
	}
	return h.readBranchProtectionCommits(sysCtx, ses, snap, protections)
}

func (h *branchCatalogHistory) readBranchProtectionCommits(
	ctx context.Context,
	ses *Session,
	snap types.TS,
	protections []branchCreationProtection,
) error {
	catalogID, catalogSince, err := branchCatalogGenerationAt(ctx, ses, catalog.MO_SNAPSHOTS, snap)
	if err != nil {
		return err
	}
	if catalogSince.IsEmpty() {
		return nil
	}

	mp := ses.proc.Mp()
	names := vector.NewVec(types.T_varchar.ToType(), mp)
	defer names.Free(mp)
	byName := make(map[string]branchCreationProtection, len(protections))
	for _, protection := range protections {
		if catalogSince.GE(&protection.before) {
			continue
		}
		name := branchSnapshotName(protection.edge.TableID)
		byName[name] = protection
		if err := vector.AppendBytes(names, []byte(name), false, mp); err != nil {
			return err
		}
	}
	if len(byName) == 0 {
		return nil
	}
	filter, err := readutil.ConstructInExpr(ctx, "sname", names)
	if err != nil {
		return err
	}

	// The target snapshot also bounds the result in lineageCreationCommit.
	// A protection republished after a dropped ancestor was live cannot
	// establish the creation commit of that generation.
	return scanSnapshotRelationByID(
		ctx, "branch-protection-creation-commit-ts", ses, catalogID, snap,
		[]string{"sname", "kind", "obj_id", "ts", objectio.DefaultCommitTS_Attr},
		[]types.Type{types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_int64.ToType(), types.T_TS.ToType()},
		filter, 1, func(bat *batch.Batch) error {
			parentIDs := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[2])
			forks := vector.MustFixedColWithTypeCheck[int64](bat.Vecs[3])
			commits := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[4])
			for i, ts := range commits {
				protection, ok := byName[bat.Vecs[0].UnsafeGetStringAt(i)]
				edge := protection.edge
				row := uint64(i)
				if !ok || bat.Vecs[1].UnsafeGetStringAt(i) != branchSnapshotKind ||
					bat.Vecs[2].IsNull(row) || parentIDs[i] != edge.PTableID ||
					bat.Vecs[3].IsNull(row) || forks[i] != edge.CloneTS ||
					bat.Vecs[4].IsNull(row) || ts.Physical() < edge.CloneTS ||
					ts.LE(&catalogSince) || ts.GE(&protection.before) || ts.GT(&snap) {
					continue
				}
				h.lineageCTS[edge.TableID] = branchCreationCommit{ts: ts, source: "BranchProtectionSnapshot"}
			}
			return nil
		},
	)
}

func getDatabaseCreatedTimeLowerBound(
	ctx context.Context,
	ses *Session,
	ident branchIdentity,
	targetRel engine.Relation,
	snapshotTS types.TS,
	cache map[dbCreatedTimeLowerBoundKey]types.TS,
) (types.TS, error) {
	if targetRel == nil {
		return types.TS{}, moerr.NewInternalErrorNoCtx(
			"getDatabaseCreatedTimeLowerBound: missing target relation",
		)
	}
	rctx := identityCtx(ctx, ident)
	targetDef := targetRel.GetTableDef(rctx)
	if targetDef == nil || targetDef.DbName == "" {
		return types.TS{}, moerr.NewInternalErrorNoCtx(
			"getDatabaseCreatedTimeLowerBound: missing target database name",
		)
	}
	accountID := ident.account
	databaseID := targetRel.GetDBID(rctx)
	key := dbCreatedTimeLowerBoundKey{
		accountID:  accountID,
		databaseID: databaseID,
		database:   targetDef.DbName,
		snapshot:   snapshotTS,
	}
	if cache != nil {
		if lowerBound, ok := cache[key]; ok {
			return lowerBound, nil
		}
	}

	lowerBound, err := getDatabaseCreatedTimeLowerBoundByPK(
		rctx, ses, accountID, databaseID, targetDef.DbName, snapshotTS,
	)
	if err != nil {
		return types.TS{}, err
	}
	if cache != nil {
		cache[key] = lowerBound
	}
	return lowerBound, nil
}

func getDatabaseCreatedTimeLowerBoundByPK(
	ctx context.Context,
	ses *Session,
	accountID uint32,
	databaseID uint64,
	databaseName string,
	snapshotTS types.TS,
) (types.TS, error) {
	mp := ses.proc.Mp()

	cpKey := packMoDatabaseCPKey(accountID, databaseName)
	filterVec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer filterVec.Free(mp)
	if err := vector.AppendBytes(filterVec, cpKey, false, mp); err != nil {
		return types.TS{}, err
	}

	attrs := []string{catalog.SystemDBAttr_ID, catalog.SystemDBAttr_CreateAt}
	colTypes := []types.Type{types.T_uint64.ToType(), types.T_timestamp.ToType()}
	filterExpr, cerr := readutil.ConstructInExpr(ctx, catalog.SystemDBAttr_CPKey, filterVec)
	if cerr != nil {
		return types.TS{}, cerr
	}

	found := false
	result := types.TS{}

	err := scanSnapshotRelationByID(
		ctx, "database-created-time-lower-bound", ses,
		catalog.MO_DATABASE_ID, snapshotTS,
		attrs, colTypes, filterExpr, 1,
		func(bat *batch.Batch) error {
			dbIDs := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])
			createdTimes := vector.MustFixedColWithTypeCheck[types.Timestamp](bat.Vecs[1])
			for i, dbID := range dbIDs {
				if dbID != databaseID || bat.Vecs[1].IsNull(uint64(i)) {
					continue
				}
				lowerBound, err := databaseCreatedTimeToCollectLowerBound(createdTimes[i])
				if err != nil {
					return err
				}
				if !found || lowerBound.LT(&result) {
					result = lowerBound
				}
				found = true
			}
			return nil
		},
	)
	if err != nil {
		return types.TS{}, err
	}
	if !found {
		return types.TS{}, moerr.NewInternalErrorNoCtxf(
			"cannot find database %d (%s) created_time at snapshot %s",
			databaseID, databaseName, snapshotTS.ToString(),
		)
	}
	logutil.Info("DataBranch-DBCreatedTime-LowerBound-Done",
		zap.Uint32("account-id", accountID),
		zap.Uint64("database-id", databaseID),
		zap.String("database-name", databaseName),
		zap.String("snapshot", snapshotTS.ToString()),
		zap.String("lower-bound", result.ToString()),
	)
	return result, nil
}

func databaseCreatedTimeToCollectLowerBound(createdTime types.Timestamp) (types.TS, error) {
	unixMicros := int64(createdTime) - types.GetUnixEpochSecs()
	if unixMicros <= 0 {
		return types.TS{}, moerr.NewInternalErrorNoCtxf(
			"invalid database created_time %s", createdTime.String(),
		)
	}
	return types.BuildTS(unixMicros*int64(time.Microsecond), 0).Prev(), nil
}

// readTableCatalogCommitTS returns the earliest matching catalog commit, or
// zero if no row with a commit timestamp is visible. The compound key gives a
// fast lookup for the current name. The original row
// has version zero: a committed ALTER that reuses the physical ID increments
// rel_version before replacing its catalog row.
func readTableCatalogCommitTS(
	ctx context.Context,
	ses *Session,
	tableID uint64,
	snapshotTS types.TS,
	catalogKey []byte,
) (ts types.TS, original bool, err error) {
	mp := ses.proc.Mp()

	var filterExpr *plan.Expr
	if len(catalogKey) != 0 {
		filterVec := vector.NewVec(types.T_varchar.ToType(), mp)
		defer filterVec.Free(mp)
		if err := vector.AppendBytes(filterVec, catalogKey, false, mp); err != nil {
			return types.TS{}, false, err
		}
		filterExpr, err = readutil.ConstructInExpr(ctx, catalog.SystemRelAttr_CPKey, filterVec)
	} else {
		filterVec := vector.NewVec(types.T_uint64.ToType(), mp)
		defer filterVec.Free(mp)
		if err := vector.AppendFixed(filterVec, tableID, false, mp); err != nil {
			return types.TS{}, false, err
		}
		filterExpr, err = readutil.ConstructInExpr(ctx, catalog.SystemRelAttr_ID, filterVec)
	}

	if err != nil {
		return types.TS{}, false, err
	}

	attrs := []string{catalog.SystemRelAttr_ID, objectio.DefaultCommitTS_Attr}
	colTypes := []types.Type{types.T_uint64.ToType(), types.T_TS.ToType()}
	checkVersion := len(catalogKey) != 0
	if checkVersion {
		attrs = append(attrs, catalog.SystemRelAttr_Version)
		colTypes = append(colTypes, types.T_uint32.ToType())
	}

	found := false
	err = scanSnapshotRelationByID(
		ctx, "table-creation-commit-ts", ses,
		catalog.MO_TABLES_ID, snapshotTS,
		attrs, colTypes, filterExpr, 1,
		func(bat *batch.Batch) error {
			ids := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])
			cts := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[1])
			var versions []uint32
			if checkVersion {
				versions = vector.MustFixedColWithTypeCheck[uint32](bat.Vecs[2])
			}
			for i, id := range ids {
				if id != tableID || bat.Vecs[1].IsNull(uint64(i)) {
					continue
				}
				if !found || cts[i].LT(&ts) {
					ts = cts[i]
					original = checkVersion && !bat.Vecs[2].IsNull(uint64(i)) && versions[i] == 0
				}
				found = true
			}
			return nil
		},
	)
	if err != nil {
		return types.TS{}, false, err
	}
	if found {
		return ts, original, nil
	}
	return types.TS{}, false, nil
}

// getTableCreationCommitTSByCollectChanges finds the earliest catalog insert
// for the physical table, including inserts under old names. The owning
// database's creation time bounds the replay window.
func getTableCreationCommitTSByCollectChanges(
	ctx context.Context,
	ses FeSession,
	tableID uint64,
	snapshotTS types.TS,
	lowerBound types.TS,
	databaseKey []byte,
	prefetchObjectMeta bool,
	requireOriginal bool,
) (types.TS, error) {
	storage := ses.GetTxnHandler().GetStorage()
	txnOp := ses.GetTxnHandler().GetTxn()
	mp := ses.GetMemPool()
	start := time.Now()
	var (
		found    bool
		result   types.TS
		pkFilter *engine.PKFilter
		stats    catalogCreationScanStats
	)

	defer func() {
		fields := []zap.Field{
			zap.Uint64("table-id", tableID),
			zap.String("snapshot", snapshotTS.ToString()),
			zap.String("lower-bound", lowerBound.ToString()),
			zap.Bool("found", found),
			zap.Bool("has-pk-filter", pkFilter != nil),
			zap.Int("data-batch-cnt", stats.dataBatches),
			zap.Int("data-row-cnt", stats.dataRows),
			zap.Int("tombstone-batch-cnt", stats.tombstoneBatches),
			zap.Int("tombstone-row-cnt", stats.tombstoneRows),
			zap.Duration("duration", time.Since(start)),
		}
		if found {
			fields = append(fields, zap.String("commit-ts", result.ToString()))
		}
		logutil.Info("DataBranch-TableCTS-CollectChanges-Done", fields...)
	}()

	_, _, rel, err := storage.GetRelationById(ctx, txnOp, catalog.MO_TABLES_ID)
	if err != nil {
		return types.TS{}, err
	}

	pkFilter = &engine.PKFilter{
		ObjectZMIsPK:       true,
		PrefetchObjectMeta: prefetchObjectMeta,
		CatalogCreation: &engine.CatalogCreationLookup{
			TableID:        tableID,
			DatabasePrefix: databaseKey,
		},
	}
	ctx = engine.WithPKFilter(ctx, pkFilter)
	ctx = engine.WithCollectChangesDebugLabel(ctx, "data-branch-table-cts")
	// Keep catalog inserts from before in-place ALTERs and renames.
	ctx = engine.WithCollectChangesPreserveAllVersions(ctx)

	handle, err := rel.CollectChanges(ctx, lowerBound, snapshotTS, true, mp)
	if err != nil {
		return types.TS{}, err
	}
	defer handle.Close()

	times, scanStats, err := scanCatalogCreationTimes(ctx, handle, mp, map[uint64]types.TS{tableID: {}}, requireOriginal)
	stats = scanStats
	if id, _, inject := fault.TriggerFaultWithContext(ctx, "pick-creation-history-gap"); requireOriginal && err == nil && inject && uint64(id) == tableID && len(times) != 0 {
		err = moerr.NewFileNotFound(ctx, "catalog creation history")
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return types.TS{}, ctxErr
	}
	result, found = times[tableID]
	// A version-zero row proves creation even if a later object has expired.
	if err != nil && !(requireOriginal && found && restoreBranchHistoryUnavailable(err)) {
		return types.TS{}, err
	}
	if found || requireOriginal {
		return result, nil
	}
	return types.TS{}, moerr.NewInternalErrorNoCtxf(
		"cannot find table %d commit ts at snapshot %s (via CollectChanges)",
		tableID, snapshotTS.ToString(),
	)
}

// collectRestoreForkCreationTimes replays the shared catalog history for forks
// absent in both point-in-time views. A missing range leaves the forks it
// could not prove eligible for evidence from later ranges.
func collectRestoreForkCreationTimes(ctx context.Context, ses FeSession, snapshot types.TS,
	after map[uint64]types.TS,
) (map[uint64]types.TS, error) {
	if len(after) == 0 {
		return nil, nil
	}
	var earliest types.TS
	for _, fork := range after {
		if earliest.IsEmpty() || fork.LT(&earliest) {
			earliest = fork
		}
	}
	txn := ses.GetTxnHandler()
	_, _, rel, err := txn.GetStorage().GetRelationById(ctx, txn.GetTxn(), catalog.MO_TABLES_ID)
	if err != nil {
		return nil, err
	}
	ctx = engine.WithCollectChangesDebugLabel(ctx, "restore-branch-creation")
	ctx = engine.WithCollectChangesPreserveAllVersions(ctx)
	mp := ses.GetMemPool()
	replay := func(fork, end types.TS, wanted map[uint64]types.TS) (map[uint64]types.TS, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		from := fork.Next()
		// Let the SQL regression set a retention boundary without waiting for GC.
		if cutoff, _, enabled := fault.TriggerFaultWithContext(ctx, "restore-branch-creation-cutoff"); enabled {
			min := types.BuildTS(cutoff, 0)
			if from.LT(&min) {
				return nil, moerr.NewErrStaleReadNoCtx(min.ToString(), from.ToString())
			}
		}
		handle, err := rel.CollectChanges(ctx, from, end, true, mp)
		if handle != nil {
			defer handle.Close()
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			return nil, err
		}
		// Inject after construction, as when opening an old object is
		// deferred until the handle is drained.
		cutoff, mode, inject := fault.TriggerFaultWithContext(ctx, "restore-branch-creation-read-cutoff")
		if inject {
			min := types.BuildTS(cutoff, 0)
			if from.LT(&min) {
				return nil, moerr.NewFileNotFound(ctx, "restore catalog history")
			}
		}
		times, _, err := scanCatalogCreationTimes(ctx, handle, mp, wanted, true)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err == nil && inject && mode == "after-creation" && len(times) > 0 {
			return times, moerr.NewFileNotFound(ctx, "restore catalog history")
		}
		return times, err
	}
	times, err := replay(earliest, snapshot, after)
	if err == nil {
		return times, nil
	}
	if !restoreBranchHistoryUnavailable(err) {
		return nil, err
	}
	if len(times) == len(after) {
		return times, nil
	}

	// Partition the fallback reads by fork time, but retain every unresolved
	// ID across the ranges. Its creation commit may follow later forks,
	// even when the range containing its own fork cannot be read.
	byFork := make(map[types.TS][]uint64)
	for id, fork := range after {
		if _, found := times[id]; !found {
			byFork[fork] = append(byFork[fork], id)
		}
	}
	forks := make([]types.TS, 0, len(after))
	for _, fork := range after {
		forks = append(forks, fork)
	}
	slices.SortFunc(forks, func(a, b types.TS) int { return a.Compare(&b) })
	forks = slices.Compact(forks)
	if len(forks) == 1 {
		return times, nil
	}
	if times == nil {
		times = make(map[uint64]types.TS)
	}
	pending := make(map[uint64]types.TS)
	for i, fork := range forks {
		for _, id := range byFork[fork] {
			pending[id] = fork
		}
		if len(pending) == 0 {
			continue
		}
		end := snapshot
		if i+1 < len(forks) {
			end = forks[i+1]
		}
		found, err := replay(fork, end, pending)
		if err != nil && !restoreBranchHistoryUnavailable(err) {
			return nil, err
		}
		for id, ts := range found {
			times[id] = ts
			delete(pending, id)
		}
	}
	return times, nil
}

type catalogCreationScanStats struct {
	dataBatches, dataRows, tombstoneBatches, tombstoneRows int
}

func scanCatalogCreationTimes(ctx context.Context, handle engine.ChangesHandle, mp *mpool.MPool,
	after map[uint64]types.TS, requireOriginal bool,
) (map[uint64]types.TS, catalogCreationScanStats, error) {
	times := make(map[uint64]types.TS, len(after))
	var stats catalogCreationScanStats
	for {
		data, tombstone, _, err := handle.Next(ctx, mp)
		if tombstone != nil {
			stats.tombstoneBatches++
			stats.tombstoneRows += tombstone.RowCount()
			tombstone.Clean(mp)
		}
		if err != nil {
			if data != nil {
				data.Clean(mp)
			}
			return times, stats, err
		}
		if data == nil {
			if tombstone == nil {
				return times, stats, nil
			}
			continue
		}
		stats.dataBatches++
		stats.dataRows += data.RowCount()

		relIDIdx, commitTSIdx := locateColumnsInChangeBatch(data)
		if relIDIdx >= len(data.Vecs) || commitTSIdx < 0 ||
			(requireOriginal && catalog.MO_TABLES_VERSION_IDX >= commitTSIdx) {
			data.Clean(mp)
			continue
		}
		ids := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[relIDIdx])
		cts := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[commitTSIdx])
		for i, id := range ids {
			fork, wanted := after[id]
			if !wanted || data.Vecs[commitTSIdx].IsNull(uint64(i)) || (!fork.IsEmpty() && !cts[i].GT(&fork)) {
				continue
			}
			if requireOriginal {
				version := data.Vecs[catalog.MO_TABLES_VERSION_IDX]
				if version == nil || version.IsNull(uint64(i)) ||
					vector.GetFixedAtWithTypeCheck[uint32](version, i) != 0 || cts[i].IsEmpty() {
					continue
				}
			}
			if previous, found := times[id]; !found || cts[i].LT(&previous) {
				times[id] = cts[i]
			}
		}
		data.Clean(mp)
	}
}

func packMoDatabaseCPKey(accountID uint32, databaseName string) []byte {
	return packCatalogCPKey(accountID, databaseName)
}

func packMoTablesCPKey(accountID uint32, databaseName, tableName string) []byte {
	return packCatalogCPKey(accountID, databaseName, tableName)
}

func packCatalogCPKey(accountID uint32, values ...string) []byte {
	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(accountID)
	for _, value := range values {
		packer.EncodeStringType([]byte(value))
	}
	return append([]byte(nil), packer.Bytes()...)
}

// locateColumnsInChangeBatch finds rel_id and commit_ts column indices
// in a CollectChanges data batch of mo_tables: rel_id at
// MO_TABLES_REL_ID_IDX, commit_ts at the last vector.
func locateColumnsInChangeBatch(data *batch.Batch) (relIDIdx, commitTSIdx int) {
	return catalog.MO_TABLES_REL_ID_IDX, len(data.Vecs) - 1
}

// decideLCABranchTSFromBranchDAG resolves the lineage relationship
// between tar and base by consulting the branch DAG. It populates
// branchMetaInfo.lcaTableId and the pathFromLCAToTar /
// pathFromLCAToBase chains. All downstream consumers (collect-range
// builder, hash-diff, tombstone resolver) derive whatever per-side
// snapshot or LCA classification they need from these paths via the
// helper methods on branchMetaInfo.
//
// The DAG only answers lineage questions: the CloneTS attached to an
// outgoing edge is the *source* snapshot used by the clone operation
// on the parent, not the creation commit timestamp of the child.
//
// Special case: when tar and base resolve to the same table id (so
// the diff is purely snapshot-vs-snapshot on a single relation), no
// DAG-derived chain is needed but tombstone resolution still wants
// to probe the table at the earlier of the two snapshots. We model
// that with synthetic single-node paths so the LCA-snapshot helpers
// uniformly fall back to the other side's SP, matching the historic
// case-0 semantics.
func decideLCABranchTSFromBranchDAG(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tblStuff tableStuff,
	dag *databranchutils.DataBranchDAG,
	rows []databranchutils.DataBranchMetadata,
	boundedPick, protectConflictMode bool,
) (
	branchInfo branchMetaInfo,
	err error,
) {

	tarTableID := tblStuff.tarRel.GetTableID(ctx)
	baseTableID := tblStuff.baseRel.GetTableID(ctx)

	tarLineageID, tarLegacyAlias := dataBranchLineageTableID(ctx, dag, tblStuff.tarRel)
	baseLineageID, baseLegacyAlias := dataBranchLineageTableID(ctx, dag, tblStuff.baseRel)
	if tarLegacyAlias || baseLegacyAlias {
		tarSP, baseSP := tblStuff.resolvedSnapshots(ses)
		tarEndpoint := dataBranchLineageEndpoint{
			physID:     tarTableID,
			logicalID:  plan2.SnapshotTableID(tblStuff.tarRel.GetTableDef(ctx)),
			snapshot:   tblStuff.tarSnap,
			snapshotTS: tarSP,
		}
		baseEndpoint := dataBranchLineageEndpoint{
			physID:     baseTableID,
			logicalID:  plan2.SnapshotTableID(tblStuff.baseRel.GetTableDef(ctx)),
			snapshot:   tblStuff.baseSnap,
			snapshotTS: baseSP,
		}
		var allowed bool
		var proofErr error
		tarLineageID, baseLineageID, allowed, proofErr = allowReclaimedLineage(
			ctx, ses, bh, dag, rows,
			tarEndpoint, baseEndpoint, tarLegacyAlias, baseLegacyAlias,
			reclaimedLineageHistoryLookup(),
		)
		if proofErr != nil {
			err = proofErr
			return
		}
		if !allowed {
			err = dataBranchLegacyLineageError()
			return
		}
	}

	if boundedPick {
		branchInfo.tarRebuildChain = dag.RebuildChain(tarLineageID)
		if _, cloneTSs, ok := dag.PathFromRoot(tarLineageID); ok {
			pathTS := buildTSs(cloneTSs)
			branchInfo.tarRebuildChainTS = pathTS[len(pathTS)-len(branchInfo.tarRebuildChain):]
			slices.Reverse(branchInfo.tarRebuildChainTS)
		}
		if len(branchInfo.tarRebuildChain) == 0 {
			branchInfo.tarRebuildChain = []uint64{tarTableID}
		}
	}

	if lcaTableID, _, _, hasLca := dag.FindLCA(tarLineageID, baseLineageID); hasLca {
		tarIDs, tarTSs, ok := dag.PathFromAncestor(tarLineageID, lcaTableID)
		if !ok {
			err = moerr.NewInternalErrorNoCtxf(
				"data branch: DAG path broken from LCA %d to tar %d",
				lcaTableID, tarLineageID)
			return
		}
		baseIDs, baseTSs, ok := dag.PathFromAncestor(baseLineageID, lcaTableID)
		if !ok {
			err = moerr.NewInternalErrorNoCtxf(
				"data branch: DAG path broken from LCA %d to base %d",
				lcaTableID, baseLineageID)
			return
		}
		branchInfo.lcaTableId = lcaTableID
		branchInfo.pathFromLCAToTar = tarIDs
		branchInfo.pathFromLCAToTarTS = buildTSs(tarTSs)
		branchInfo.pathFromLCAToTarLineageOnly, branchInfo.pathFromLCAToTarClearsRows = dataBranchPathEdges(dag, tarIDs)
		branchInfo.pathFromLCAToBase = baseIDs
		branchInfo.pathFromLCAToBaseTS = buildTSs(baseTSs)
		branchInfo.pathFromLCAToBaseLineageOnly, branchInfo.pathFromLCAToBaseClearsRows = dataBranchPathEdges(dag, baseIDs)
		return
	}

	var sourceOrigin, targetOrigin pickRestoreOrigin
	if boundedPick && protectConflictMode && tarTableID != baseTableID {
		origins, readErr := readBranchRestoreOrigins(ctx, bh, types.TS{},
			plan2.SnapshotTableID(tblStuff.tarRel.GetTableDef(ctx)),
			plan2.SnapshotTableID(tblStuff.baseRel.GetTableDef(ctx)))
		if readErr != nil {
			return branchInfo, readErr
		}
		sourceOrigin, targetOrigin = origins[0], origins[1]
	}
	protectRestoredPick := sourceOrigin.present || targetOrigin.present
	wholePath := func(lineageID, endpointID uint64) ([]uint64, []types.TS, []bool, []bool, error) {
		ids, cloneTSs, ok := dag.PathFromRoot(lineageID)
		if !ok {
			if protectRestoredPick && dag.Exists(lineageID) {
				return nil, nil, nil, nil, moerr.NewInternalErrorNoCtxf(
					"data branch: incomplete lineage path for table %d", endpointID)
			}
			return []uint64{endpointID}, []types.TS{{}}, []bool{false}, nil, nil
		}
		if len(ids) == 0 || ids[len(ids)-1] != endpointID {
			return nil, nil, nil, nil, moerr.NewInternalErrorNoCtxf(
				"data branch: lineage endpoint %d does not match table %d", lineageID, endpointID,
			)
		}
		lineageOnly, clearsRows := dataBranchPathEdges(dag, ids)
		return ids, buildTSs(cloneTSs), lineageOnly, clearsRows, nil
	}
	if tarTableID != baseTableID {
		if branchInfo.pathFromLCAToTar,
			branchInfo.pathFromLCAToTarTS,
			branchInfo.pathFromLCAToTarLineageOnly,
			branchInfo.pathFromLCAToTarClearsRows,
			err = wholePath(tarLineageID, tarTableID); err != nil {
			return
		}
		if branchInfo.pathFromLCAToBase,
			branchInfo.pathFromLCAToBaseTS,
			branchInfo.pathFromLCAToBaseLineageOnly,
			branchInfo.pathFromLCAToBaseClearsRows,
			err = wholePath(baseLineageID, baseTableID); err != nil {
			return
		}
	}

	// No DAG-derived LCA, but if tar and base resolve to the same
	// table id we still need to feed downstream tombstone resolution
	// with a probe snapshot. Synthetic single-node paths give the
	// branchMetaInfo helpers exactly that.
	if tarTableID == baseTableID {
		branchInfo.lcaTableId = tarTableID
		branchInfo.pathFromLCAToTar = []uint64{tarTableID}
		branchInfo.pathFromLCAToTarTS = []types.TS{{}}
		branchInfo.pathFromLCAToTarLineageOnly = []bool{false}
		branchInfo.pathFromLCAToBase = []uint64{baseTableID}
		branchInfo.pathFromLCAToBaseTS = []types.TS{{}}
		branchInfo.pathFromLCAToBaseLineageOnly = []bool{false}
	}
	if protectRestoredPick {
		source, target := tblStuff.endpointIdentities(ctx, ses)
		src := pickRestoreSide{source, tblStuff.tarRel, branchInfo.pathFromLCAToTar, branchInfo.pathFromLCAToTarTS}
		dst := pickRestoreSide{target, tblStuff.baseRel, branchInfo.pathFromLCAToBase, branchInfo.pathFromLCAToBaseTS}
		err = checkRestoredPickHistory(ctx, ses, bh, dag, src, dst, sourceOrigin, targetOrigin)
	}
	return
}

const dataBranchLegacyLineageErrorMessage = "data branch: schema-evolution lineage metadata is missing for a legacy ALTER; recreate the branch before DIFF/MERGE"

func dataBranchLegacyLineageError() error {
	return moerr.NewInternalErrorNoCtx(dataBranchLegacyLineageErrorMessage)
}

type dataBranchLineageEndpoint struct {
	physID     uint64
	logicalID  uint64
	snapshot   *plan.Snapshot
	snapshotTS types.TS
}

type reclaimedLineageHistory struct {
	readForkParents func(context.Context, BackgroundExec, types.TS, []uint64) (map[uint64]uint64, error)
	creationTS      func(context.Context, FeSession, uint64, types.TS, types.TS, []byte, bool, bool) (types.TS, error)
}

func defaultReclaimedLineageHistory() reclaimedLineageHistory {
	return reclaimedLineageHistory{
		readForkParents: readRestoredForkParents,
		creationTS:      getTableCreationCommitTSByCollectChanges,
	}
}

var reclaimedLineageHistoryLookup = defaultReclaimedLineageHistory

// allowReclaimedLineage admits a legacy logical fallback only when its
// metadata component is fully retired and the other endpoint is proven to be
// from a disjoint logical root. The proof is deliberately independent of the
// operation so DIFF, MERGE, and PICK share the same rejection boundary.
func allowReclaimedLineage(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	dag *databranchutils.DataBranchDAG,
	rows []databranchutils.DataBranchMetadata,
	tar, base dataBranchLineageEndpoint,
	tarLegacyAlias, baseLegacyAlias bool,
	history reclaimedLineageHistory,
) (tarLineageID, baseLineageID uint64, allowed bool, err error) {
	tarLineageID = tar.physID
	baseLineageID = base.physID
	if !tarLegacyAlias && !baseLegacyAlias {
		return tarLineageID, baseLineageID, true, nil
	}

	reclaimDag := databranchutils.NewBranchReclaimDag(rows)
	var tarComponent, baseComponent map[uint64]struct{}
	if tarLegacyAlias {
		var ok bool
		tarComponent, ok = reclaimedRootComponent(reclaimDag, tar, base, tar.physID == base.physID)
		if !ok {
			return tarLineageID, baseLineageID, false, nil
		}
	}
	if baseLegacyAlias {
		var ok bool
		baseComponent, ok = reclaimedRootComponent(reclaimDag, base, tar, tar.physID == base.physID)
		if !ok {
			return tarLineageID, baseLineageID, false, nil
		}
	}

	if tar.physID != base.physID {
		if tarLegacyAlias && baseLegacyAlias {
			if tar.logicalID == base.logicalID || componentContains(tarComponent, base.logicalID) || componentContains(baseComponent, tar.logicalID) {
				return tarLineageID, baseLineageID, false, nil
			}
			if componentsOverlap(tarComponent, baseComponent) {
				return tarLineageID, baseLineageID, false, nil
			}
		} else if tarLegacyAlias {
			if allowed, err = proveReclaimedEndpointDisjoint(
				ctx, ses, bh, dag, reclaimDag,
				tar, base, tarComponent, history,
			); err != nil || !allowed {
				return tarLineageID, baseLineageID, allowed, err
			}
		} else {
			if allowed, err = proveReclaimedEndpointDisjoint(
				ctx, ses, bh, dag, reclaimDag,
				base, tar, baseComponent, history,
			); err != nil || !allowed {
				return tarLineageID, baseLineageID, allowed, err
			}
		}
	}

	if tarLegacyAlias {
		tarLineageID = tar.physID
	}
	if baseLegacyAlias {
		baseLineageID = base.physID
	}
	return tarLineageID, baseLineageID, true, nil
}

func reclaimedRootComponent(
	reclaimDag databranchutils.BranchReclaimDag,
	candidate, other dataBranchLineageEndpoint,
	samePhysical bool,
) (map[uint64]struct{}, bool) {
	if !samePhysical && candidate.snapshot != nil {
		return nil, false
	}
	if _, hasOwnRow := reclaimDag.Info[candidate.logicalID]; hasOwnRow {
		return nil, false
	}

	ids := reclaimDag.ComponentIDs(candidate.logicalID)
	component := make(map[uint64]struct{}, len(ids))
	retiredRows := 0
	for _, id := range ids {
		component[id] = struct{}{}
		row, ok := reclaimDag.Info[id]
		if !ok {
			continue
		}
		if !row.Deleted || databranchutils.IsRebuildLineageLevel(row.Level) ||
			(row.Level != dataBranchLevel_Table && row.Level != dataBranchLevel_Database && row.Level != dataBranchLevel_Account) {
			return nil, false
		}
		retiredRows++
	}
	if retiredRows == 0 {
		return nil, false
	}

	if !samePhysical && (candidate.logicalID == other.logicalID || componentContains(component, other.physID)) {
		return nil, false
	}
	return component, true
}

func componentsOverlap(left, right map[uint64]struct{}) bool {
	if len(left) > len(right) {
		left, right = right, left
	}
	for id := range left {
		if _, ok := right[id]; ok {
			return true
		}
	}
	return false
}

func componentContains(component map[uint64]struct{}, id uint64) bool {
	_, ok := component[id]
	return ok
}

func proveReclaimedEndpointDisjoint(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	dag *databranchutils.DataBranchDAG,
	reclaimDag databranchutils.BranchReclaimDag,
	candidate, other dataBranchLineageEndpoint,
	component map[uint64]struct{},
	history reclaimedLineageHistory,
) (bool, error) {
	if other.logicalID == 0 {
		return false, nil
	}
	if !dag.Exists(other.physID) {
		return true, nil
	}

	seen := make(map[uint64]struct{})
	for curID := other.physID; ; {
		if curID == candidate.logicalID || componentContains(component, curID) {
			return false, nil
		}
		if !dag.Exists(curID) {
			return true, nil
		}

		path, cloneTSs, ok := dag.PathFromRoot(curID)
		if !ok || len(path) == 0 {
			return false, nil
		}
		root := path[0]
		if root == candidate.logicalID || componentContains(component, root) {
			return false, nil
		}
		if _, seenRoot := seen[root]; seenRoot {
			return false, nil
		}
		seen[root] = struct{}{}
		if meta, ok := reclaimDag.Info[root]; ok && meta.ParentTableID != 0 {
			return false, nil
		}

		var rootLogicalID uint64
		var err error
		if len(path) == 1 {
			if curID == other.physID {
				rootLogicalID = other.logicalID
			} else {
				return true, nil
			}
		} else {
			rootLogicalID, ok, err = lookupReclaimedRootLogicalID(
				ctx, ses, bh, other, root, path, cloneTSs, history,
			)
			if err != nil || !ok {
				return false, err
			}
		}
		if rootLogicalID == 0 || rootLogicalID == candidate.logicalID || componentContains(component, rootLogicalID) {
			return false, nil
		}
		if rootLogicalID == root {
			return true, nil
		}
		curID = rootLogicalID
	}
}

func lookupReclaimedRootLogicalID(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	other dataBranchLineageEndpoint,
	root uint64,
	path []uint64,
	cloneTSs []int64,
	history reclaimedLineageHistory,
) (uint64, bool, error) {
	if history.readForkParents == nil || history.creationTS == nil || len(path) < 2 || len(cloneTSs) < 2 {
		return 0, false, nil
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	if bh != nil {
		defer bh.ClearExecResultSet()
	}
	lookup := func(at types.TS) (uint64, bool, error) {
		parents, err := history.readForkParents(
			sysCtx, bh, at, []uint64{root},
		)
		if err != nil {
			if ctxErr := reclaimedHistoryContextError(ctx, err); ctxErr != nil {
				return 0, false, ctxErr
			}
			if restoreBranchHistoryUnavailable(err) || moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				return 0, false, nil
			}
			return 0, false, err
		}
		return parents[root], parents[root] != 0, nil
	}

	if !other.snapshotTS.IsEmpty() {
		if logicalID, found, err := lookup(other.snapshotTS); err != nil || found {
			return logicalID, found, err
		}
	}
	if cloneTSs[1] > 0 {
		forkTS := types.BuildTS(cloneTSs[1], 0)
		if !forkTS.EQ(&other.snapshotTS) {
			if logicalID, found, err := lookup(forkTS); err != nil || found {
				return logicalID, found, err
			}
		}
	}

	for k := 1; k < len(path); k++ {
		if cloneTSs[k] <= 0 {
			continue
		}
		forkTS := types.BuildTS(cloneTSs[k], 0)
		if other.snapshotTS.IsEmpty() || !other.snapshotTS.GT(&forkTS) {
			continue
		}
		created, err := history.creationTS(
			sysCtx, ses, path[k], other.snapshotTS, forkTS.Next(), nil, false, true,
		)
		if err != nil {
			if ctxErr := reclaimedHistoryContextError(ctx, err); ctxErr != nil {
				return 0, false, ctxErr
			}
			if restoreBranchHistoryUnavailable(err) || moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				continue
			}
			return 0, false, err
		}
		if created.IsEmpty() || !created.GT(&forkTS) {
			continue
		}
		if logicalID, found, err := lookup(created); err != nil || found {
			return logicalID, found, err
		}
	}
	return 0, false, nil
}

func reclaimedHistoryContextError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

func dataBranchPathEdges(dag *databranchutils.DataBranchDAG, path []uint64) (lineageOnly, clearsRows []bool) {
	lineageOnly = make([]bool, len(path))
	for i := 1; i < len(path); i++ {
		lineageOnly[i] = dag.IsLineageOnly(path[i])
		if dag.ClearsRows(path[i]) {
			if clearsRows == nil {
				clearsRows = make([]bool, len(path))
			}
			clearsRows[i] = true
		}
	}
	return
}

func dataBranchLineageTableID(
	ctx context.Context,
	dag *databranchutils.DataBranchDAG,
	rel engine.Relation,
) (tableID uint64, legacyLogicalFallback bool) {
	tableID = rel.GetTableID(ctx)
	if dag.Exists(tableID) {
		return tableID, false
	}
	if tblDef := rel.GetTableDef(ctx); tblDef != nil && tblDef.LogicalId != 0 && dag.Exists(tblDef.LogicalId) {
		return tblDef.LogicalId, true
	}
	return tableID, false
}

// buildTSs lifts a slice of int64 physical timestamps into the
// types.TS form expected by branchMetaInfo.
func buildTSs(in []int64) []types.TS {
	out := make([]types.TS, len(in))
	for i, ts := range in {
		out[i] = types.BuildTS(ts, 0)
	}
	return out
}

func constructBranchDAGForUpdate(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) (dag *databranchutils.DataBranchDAG, err error) {
	return constructBranchDAGWithLock(ctx, ses, bh, true)
}

func branchDAGSelectSQL(forUpdate bool) string {
	lockClause := ""
	if forUpdate {
		lockClause = " for update"
	}
	return fmt.Sprintf(
		"select table_id, clone_ts, p_table_id, level, table_deleted from %s.%s%s",
		catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA, lockClause,
	)
}

func constructBranchDAGWithLock(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	forUpdate bool,
) (dag *databranchutils.DataBranchDAG, err error) {
	rows, err := readBranchDAGRows(ctx, ses, bh, forUpdate)
	if err != nil {
		return
	}
	return databranchutils.NewDAG(rows), nil
}

func readBranchDAGRows(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	forUpdate bool,
) (rows []databranchutils.DataBranchMetadata, err error) {
	var (
		sqlRet executor.Result
		oldCtx context.Context
		sysCtx context.Context
	)

	oldCtx = ses.proc.Ctx
	sysCtx = defines.AttachAccountId(ctx, catalog.System_Account)
	ses.proc.Ctx = sysCtx
	defer func() {
		ses.proc.Ctx = oldCtx
		sqlRet.Close()
	}()

	if sqlRet, err = runSql(
		sysCtx, ses, bh,
		branchDAGSelectSQL(forUpdate),
		nil, nil,
	); err != nil {
		return
	}

	rows = make([]databranchutils.DataBranchMetadata, 0, sqlRet.AffectedRows)
	sqlRet.ReadRows(func(_ int, cols []*vector.Vector) bool {
		tblIds := vector.MustFixedColNoTypeCheck[uint64](cols[0])
		cloneTS := vector.MustFixedColNoTypeCheck[int64](cols[1])
		pTblIds := vector.MustFixedColNoTypeCheck[uint64](cols[2])
		levels := executor.GetStringRows(cols[3])
		tableDeleted := vector.MustFixedColNoTypeCheck[bool](cols[4])
		for i := range tblIds {
			rows = append(rows, databranchutils.DataBranchMetadata{
				TableID:      tblIds[i],
				CloneTS:      cloneTS[i],
				PTableID:     pTblIds[i],
				Level:        levels[i],
				TableDeleted: tableDeleted[i],
				LineageOnly:  databranchutils.IsRebuildLineageLevel(levels[i]),
				ClearsRows:   databranchutils.IsTruncateLineageLevel(levels[i]),
			})
		}
		return true
	})

	return rows, nil
}
