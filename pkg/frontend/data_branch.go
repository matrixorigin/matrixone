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
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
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
	return databranchutils.NewVisibleStateStore(r.allocator)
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

func (d *branchHashmapDeallocator) As(target malloc.Trait) bool {
	if d.upstream != nil {
		return d.upstream.As(target)
	}
	return false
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
	explicitTxn := ses.proc.GetTxnOperator().TxnOptions().ByBegin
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
	useTxnHandler bool,
	opts ...*BackgroundExecOption,
) (BackgroundExec, func(error) error, error) {
	if useTxnHandler {
		return getLineageOwnerMutationExecutor(
			ctx, ses, false,
			ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), true,
			getBackExecutorWithTxnHandler, opts...,
		)
	}
	return getLineageOwnerMutationExecutor(
		ctx, ses, false,
		ses.proc.GetTxnOperator().TxnOptions().ByBegin, true,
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
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses, false); err != nil {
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
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses, false); err != nil {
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
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses, false); err != nil {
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
	if bh, admission, deferred, err = getDataBranchComponentExecutor(execCtx.reqCtx, ses, false); err != nil {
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
	ctx = context.WithValue(ctx, branchCatalogHistoryKey{}, &branchCatalogHistory{
		dbLowerBounds: make(map[dbCreatedTimeLowerBoundKey]types.TS),
		tableCTS:      make(map[tableCreationCommitTSKey]types.TS),
	})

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
		copt.protectMissingPickHistory = pickStmt.ConflictOpt != nil && pickStmt.ConflictOpt.Opt != tree.CONFLICT_ACCEPT
		if tblStuff, err = getTableStuff(
			ctx, ses, bh, pickStmt.SrcTable, pickStmt.DstTable,
		); err != nil {
			return
		}
	}

	if pickStmt != nil {
		cache := &forkImageCache{allocator: tblStuff.hashmapAllocator}
		ctx = context.WithValue(ctx, forkImageCacheKey{}, cache)
		defer cache.close()
	}

	if err = prepareDataBranchWorker(diffStmt, pickStmt, &tblStuff); err != nil {
		return
	}
	defer tblStuff.worker.Release()

	tblStuff.boundedPick = pickStmt != nil && pickStmt.BetweenFrom != "" && pickStmt.BetweenTo != ""
	if dagInfo, err = decideLCABranchTSFromBranchDAG(
		ctx, ses, bh, tblStuff, pickStmt != nil && pickStmt.BetweenFrom != "", copt.protectMissingPickHistory,
	); err != nil {
		return
	}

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
		tarDefs, tarUnobservable, err := dataBranchPathTableDefs(
			ctx, ses, bh, dedupeBranchIdentities(tarIdent, baseIdent),
			tables.tarRel, tarSP,
			dagInfo.pathFromLCAToTar, dagInfo.pathFromLCAToTarTS,
		)
		if err != nil {
			return err
		}
		baseDefs, baseUnobservable, err := dataBranchPathTableDefs(
			ctx, ses, bh, dedupeBranchIdentities(baseIdent, tarIdent),
			tables.baseRel, baseSP,
			dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS,
		)
		if err != nil {
			return err
		}
		tables.tarPathDefs, tables.basePathDefs = tarDefs, baseDefs
		tarEdges, baseEdges := dagInfo.pathFromLCAToTarLineageOnly, dagInfo.pathFromLCAToBaseLineageOnly
		if tables.boundedPick {
			tables.pickForkColumns = make(dataBranchForkColumns)
			tarDefs, tarEdges, err = pickForkSchemaPath(ctx, ses, bh, tarDefs, tarEdges, tarUnobservable, tables.pickForkColumns,
				dagInfo.pathFromLCAToTar, dagInfo.pathFromLCAToTarTS, tables.tarRel, tarSP,
				dedupeBranchIdentities(tarIdent, baseIdent))
			if err != nil {
				return err
			}
			baseDefs, baseEdges, err = pickForkSchemaPath(ctx, ses, bh, baseDefs, baseEdges, baseUnobservable, tables.pickForkColumns,
				dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS, tables.baseRel, baseSP,
				dedupeBranchIdentities(baseIdent, tarIdent))
			if err != nil {
				return err
			}
			if tarDefs[0].TblId != baseDefs[0].TblId && tarUnobservable[0] && baseUnobservable[0] {
				// A common ancestor dropped in its creation transaction has
				// no committed catalog image. Both sides have reached the
				// first observable clone through logical forks of that root.
				cols, err := dataBranchSameCommitForkColumns(baseDefs[0], tarDefs[0])
				if err != nil {
					return err
				}
				tables.pickForkColumns[[2]*plan.TableDef{baseDefs[0], tarDefs[0]}] = cols
			}
			tables.pickSourceDefs, tables.pickSourceEdges = tarDefs, tarEdges
			tables.pickBaseDefs, tables.pickBaseEdges = baseDefs, baseEdges
			tables.pickBasePath, tables.pickBasePathTS = dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS
		} else if slices.Contains(dagInfo.pathFromLCAToTarClearsRows, true) ||
			slices.Contains(dagInfo.pathFromLCAToBaseClearsRows, true) {
			// A child can rename columns in place after its fork. Walk through
			// its creation schema before matching the two endpoint layouts.
			tarDefs, tarEdges, err = dataBranchClearCreationSchemas(ctx, ses, bh,
				dedupeBranchIdentities(tarIdent, baseIdent), tables.tarRel, tarSP, tarDefs,
				dagInfo.pathFromLCAToTarTS, tarEdges, true)
			if err != nil {
				return err
			}
			baseDefs, baseEdges, err = dataBranchClearCreationSchemas(ctx, ses, bh,
				dedupeBranchIdentities(baseIdent, tarIdent), tables.baseRel, baseSP, baseDefs,
				dagInfo.pathFromLCAToBaseTS, baseEdges, true)
			if err != nil {
				return err
			}
		}
		renameProof := newDataBranchRenameProof(tables.pickForkColumns)
		endpointColumns, err := dataBranchLineageEndpointColumns(tarDefs, tarEdges, baseDefs, baseEdges, renameProof)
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
				tarDefs, tarEdges, tarCol, renameProof,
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
				baseDefs, baseEdges, resolveBaseColumn(tarCol), renameProof,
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

// Insert the creation schema before later in-place changes. The logical
// fork or COPY edge must be matched using the child's names on that edge.
func pickForkSchemaPath(
	ctx context.Context, ses *Session, bh BackgroundExec, defs []*plan.TableDef, edges, unobservable []bool,
	forks dataBranchForkColumns, path []uint64, snapshots []types.TS, endpoint engine.Relation, endpointSP types.TS,
	owners []branchIdentity,
) ([]*plan.TableDef, []bool, error) {
	out := make([]*plan.TableDef, 0, len(defs))
	outEdges := make([]bool, 0, len(defs))
	var crossedUnobservable bool
	for i, def := range defs {
		// A transaction-local intermediate's committed definition may
		// include DDL after the next clone, or it may never have existed
		// at a committed snapshot. Omit it between observable fork images.
		if unobservable[i] && (i != 0 || def.TblId != path[0]) {
			if edges[i] || edges[i+1] {
				return nil, nil, moerr.NewNotSupportedNoCtx(
					"DATA BRANCH PICK cannot establish COPY ALTER column lineage within a fork transaction")
			}
			crossedUnobservable = true
			continue
		}
		sameGeneration := false
		if i != 0 && def.Version != 0 && path[i] == def.TblId {
			rel, ident, at := endpoint, owners[0], endpointSP
			if i+1 < len(defs) {
				var err error
				at = snapshots[i+1]
				rel, ident, err = reopenDataBranchNodeByID(ctx, ses, bh, owners, path[i], at)
				if err != nil {
					return nil, nil, err
				}
			}
			created, err := dataBranchPickWindowCreation(ctx, ses, bh, rel, ident, at)
			if err != nil {
				return nil, nil, err
			}
			if created.Version != 0 {
				if edges[i] {
					return nil, nil, moerr.NewNotSupportedNoCtxf(
						"DATA BRANCH PICK cannot establish the creation schema for table %d", path[i])
				}
				// An in-place change in the clone transaction is already
				// present in the creation image. Follow column order across
				// the logical fork, even when the names on both sides exist.
				crossedUnobservable = true
			}
			// An ephemeral ancestor can use its first committed child's
			// definition as a stand-in. Anchor those entries at creation.
			for j := len(out) - 1; j >= 0 && out[j] == def; j-- {
				out[j] = created
			}
			out, outEdges = append(out, created), append(outEdges, edges[i])
			sameGeneration = true
		}
		out, outEdges = append(out, def), append(outEdges, sameGeneration || edges[i])
		if crossedUnobservable || i > 0 && !edges[i] {
			child := len(out) - 1
			if sameGeneration {
				child--
			}
			if child > 0 {
				previous, current := out[child-1], out[child]
				cols, err := dataBranchSameCommitForkColumns(previous, current)
				if err != nil {
					return nil, nil, err
				}
				// The creation image can already contain a rename even
				// when its schema version is zero.
				needsMapping := crossedUnobservable
				for name, parent := range cols {
					needsMapping = needsMapping || name != parent.Name
				}
				if needsMapping {
					forks[[2]*plan.TableDef{previous, current}] = cols
				}
			}
			crossedUnobservable = false
		}
		if i == 0 && unobservable[i] {
			// The root survived its creation transaction. Its first
			// committed schema is still newer than the outgoing fork.
			crossedUnobservable = true
		}
	}
	return out, outEdges, nil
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

	var (
		tarHandle  []engine.ChangesHandle
		baseHandle []engine.ChangesHandle
	)

	closeHandle := func() {
		for _, h := range tarHandle {
			if h != nil {
				_ = h.Close()
			}
		}
		for _, h := range baseHandle {
			if h != nil {
				_ = h.Close()
			}
		}
		tarHandle = nil
		baseHandle = nil
	}

	defer func() {
		closeHandle()
	}()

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
					var zeroHistory bool
					tblStuff.lcaRel, lcaWinner, tblStuff.lcaCTS, zeroHistory, err =
						resolveSameTransactionDataBranchRelation(
							ctx, ses, bh, lcaCandidates, dagInfo.lcaTableId, lcaProbe,
							endpointCreationTS, historicalErr,
						)
					if err != nil {
						return
					}
					if !zeroHistory {
						tblStuff.lcaRelSnapshot = endpointCreationTS
						tarFork, baseFork, siblings := dagInfo.lcaProbeAnchors(tarSp, baseSp)
						// The ancestor's commit image can include writes after
						// both clones. It is not either fork's before-image.
						tblStuff.lcaHasZeroHistory = tblStuff.boundedPick && siblings &&
							tarFork.LT(&tblStuff.lcaCTS) && baseFork.LT(&tblStuff.lcaCTS)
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
		if !tblStuff.lcaHasZeroHistory {
			if tblStuff.lcaCTS.IsEmpty() {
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
				tblStuff.lcaCTS = lcaCTS[0]
			}
			if tblStuff.lcaCTS.GT(&tarSp) || tblStuff.lcaCTS.GT(&baseSp) {
				return moerr.NewInternalErrorNoCtxf(
					"data branch: LCA table %d was created after an endpoint snapshot",
					dagInfo.lcaTableId,
				)
			}
		} else {
			logutil.Info("DataBranch-LCA-ZeroHistory",
				zap.Uint64("table-id", dagInfo.lcaTableId),
			)
		}
	}

	if tarHandle, baseHandle, err = constructChangeHandle(
		ctx, ses, bh, &tblStuff, &dagInfo, pkFilter, pickKeyHashmap, betweenFrom, betweenTo, preparePick,
	); err != nil {
		return
	}

	if err = hashDiff(
		ctx, ses, bh, tblStuff, dagInfo,
		copt, emit, tarHandle, baseHandle, pickKeyHashmap,
	); err != nil {
		return
	}

	closeHandle()
	return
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

// An intermediate child may have been dropped before commit. Its durable
// fork image still has to prove that the row passed through each branch.
func pickForksThrough(path []uint64, lineageOnly []bool, child uint64) []uint64 {
	var forks []uint64
	for i := 1; i < len(path); i++ {
		if i >= len(lineageOnly) || !lineageOnly[i] {
			forks = append(forks, path[i])
		}
		if path[i] == child {
			return forks
		}
	}
	return nil
}

func constructChangeHandle(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tables *tableStuff,
	branchInfo *branchMetaInfo,
	pkFilter *engine.PKFilter,
	pickKeyHashmap databranchutils.BranchHashmap,
	betweenFrom, betweenTo *types.TS,
	preparePick pickApplySetup,
) (
	tarHandle []engine.ChangesHandle,
	baseHandle []engine.ChangesHandle,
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
			zap.Int("base-handle-cnt", len(baseHandle)),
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
		ctx, ses, bh, *tables, branchInfo,
	); err != nil {
		return
	}
	tables.zeroHistoryBaseStarts = baseRange.zeroHistoryStarts
	if branchInfo.hasLCA() && tarRange.firstCommitted.tableID != 0 &&
		tarRange.firstCommitted.snapshot.EQ(&baseRange.firstCommitted.snapshot) {
		sourceForks := pickForksThrough(branchInfo.pathFromLCAToTar, branchInfo.pathFromLCAToTarLineageOnly, tarRange.firstCommitted.tableID)
		destinationForks := pickForksThrough(branchInfo.pathFromLCAToBase, branchInfo.pathFromLCAToBaseLineageOnly, baseRange.firstCommitted.tableID)
		if len(sourceForks) != 0 && len(destinationForks) != 0 {
			tables.pickOrigin = &dataBranchPickOrigin{
				source: tarRange.firstCommitted, destination: baseRange.firstCommitted,
				sourceForks: sourceForks, destinationForks: destinationForks,
			}
		}
	}
	tarSnapshot, baseSnapshot := tables.resolvedSnapshots(ses)
	tarRelSp, baseRelSp := tables.resolvedRelSnapshots(ses)
	tarIdent, baseIdent := tables.endpointIdentities(ctx, ses)

	var candidates []branchIdentity
	if betweenFrom != nil && betweenTo != nil {
		tables.boundedPick = true
		candidates = dedupeBranchIdentities(tarIdent, baseIdent)
		bFrom := betweenFrom.Next()
		bTo := *betweenTo
		// The shared prefix before the first divergence is still handled
		// against the fork. After it, lo can belong to any contributing
		// source generation, including the parent of a later logical fork.
		tarForkTS, _ := branchInfo.lcaProbeSnapshots(tarSnapshot, baseSnapshot, true)
		hasLCA := branchInfo.hasLCA()
		j := 0
		lastDropped := -1
		boundaries := make([]engine.Relation, 0, len(tarRange.rel))
		var forkBefore []*dataBranchPickWindowStart
		for i := range tarRange.rel {
			if tarRange.end[i].LT(&bFrom) {
				lastDropped = i
				continue
			}
			startBoundary := tarRange.startBoundary(i)
			// Intersect: from = max(original, bFrom), end = min(original, bTo)
			f := tarRange.from[i]
			e := tarRange.end[i]
			if bFrom.GT(&f) {
				f = bFrom
				// The lineage boundary represents the state immediately before
				// the original range, not an arbitrary BETWEEN lower bound.
				startBoundary = nil
			}
			if bTo.LT(&e) {
				e = bTo
			}
			if f.LE(&e) {
				if j == 0 {
					seg, snapshot := i, *betweenFrom
					coversLowerBound := !bFrom.LT(&tarRange.from[i])
					if !coversLowerBound {
						// The next generation is not visible yet. Its
						// captured parent image supplies the baseline.
						seg = lastDropped
						if seg >= 0 {
							snapshot = tarRange.end[seg]
						}
					}
					// Even before the first source fork, a contributing
					// ancestor segment can contain lo and define the real
					// before-image (the shared prefix was already pruned).
					if seg >= 0 && (coversLowerBound || !hasLCA || snapshot.GT(&tarForkTS)) {
						ident := tarRange.segmentIdentity(seg, tarIdent)
						tables.pickWindowStart = &dataBranchPickWindowStart{
							tableID:  tarRange.rel[seg].GetTableID(identityCtx(ctx, ident)),
							snapshot: snapshot,
							identity: ident,
						}
					}
					if i < len(tarRange.forkBefore) && tarRange.forkBefore[i] != nil {
						tables.pickWindowStart = tarRange.forkBefore[i]
					}
				}
				tarRange.from[j] = f
				tarRange.end[j] = e
				tarRange.rel[j] = tarRange.rel[i]
				if tarRange.relSnapshot != nil {
					tarRange.relSnapshot[j] = tarRange.relSnapshot[i]
				}
				if tarRange.idents != nil {
					tarRange.idents[j] = tarRange.idents[i]
				}
				boundaries = append(boundaries, startBoundary)
				if tarRange.forkBefore != nil {
					forkBefore = append(forkBefore, tarRange.forkBefore[i])
				}
				if tarRange.clearAt != nil {
					at := tarRange.clearAt[i]
					if at.LT(&bFrom) || at.GT(&bTo) {
						at = types.TS{}
					}
					tarRange.clearAt[j] = at
				}
				j++
			}
		}
		if tarRange.clearAt != nil {
			tarRange.clearAt = tarRange.clearAt[:j]
		}
		tarRange.from = tarRange.from[:j]
		tarRange.end = tarRange.end[:j]
		tarRange.rel = tarRange.rel[:j]
		if tarRange.relSnapshot != nil {
			tarRange.relSnapshot = tarRange.relSnapshot[:j]
		}
		if tarRange.idents != nil {
			tarRange.idents = tarRange.idents[:j]
		}
		tarRange.startBoundaryRel = boundaries
		tarRange.forkBefore = forkBefore
	}
	for _, side := range []struct {
		ranges *collectRange
		owner  branchIdentity
	}{{&tarRange, tarIdent}, {&baseRange, baseIdent}} {
		ranges := side.ranges
		for i, before := range ranges.forkBefore {
			if before == nil {
				continue
			}
			ident := ranges.segmentIdentity(i, side.owner)
			ranges.rel[i], ranges.idents[i], err = reopenDataBranchNodeByID(
				ctx, ses, bh, []branchIdentity{ident}, ranges.rel[i].GetTableID(ctx), ranges.from[i],
			)
			if err != nil {
				return
			}
		}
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
	if start := tables.pickWindowStart; start != nil && boundedUpperColumns != nil &&
		len(tables.pickForkColumns) == 0 && start.tableID == tarHydrationRel.GetTableID(ctx) {
		start.upperColumns = boundedUpperColumns.present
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
	resolveForkColumns := tables.boundedPick && (tables.lcaHasZeroHistory || len(tables.pickForkColumns) > 0)
	renameProof := newDataBranchRenameProof(tables.pickForkColumns)
	ctx = engine.WithVisibleStateRecoveryResources(
		ctx,
		&dataBranchVisibleStateRecoveryResources{allocator: tables.hashmapAllocator},
	)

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

	var selectKeys engine.VisibleStateKeySelector
	if pickKeyHashmap != nil {
		selectKeys = func(keys *vector.Vector) ([]int64, error) {
			return dataBranchPickedKeyRows(pickKeyHashmap, keys)
		}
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
		segDef := segRel.GetTableDef(identityCtx(ctx, tarSegIdent))
		var (
			sourceMapping   []int
			needsProjection bool
		)
		if historicalColumns != nil || segDef.TblId != targetDef.TblId || resolveForkColumns && segDef.Version != targetDef.Version {
			if historicalColumns != nil && (!resolveForkColumns || tables.tarVisibleState) {
				sourceMapping, err = dataBranchHistoricalColToTargetIdx(segDef, targetDef, tables.def.colNames, tables.def.tarOnlyIdxes, historicalColumns, false)
			} else if resolveForkColumns {
				var cols []*plan.ColDef
				cols, err = pickSegmentColumns(segDef, targetDef, tables.pickSourceDefs, tables.pickSourceEdges,
					tables.def.colNames, renameProof)
				if err != nil {
					return
				}
				sourceMapping, err = dataBranchSourceColToTargetIdx(segDef, targetDef,
					tables.def.colNames, tables.def.tarOnlyIdxes, false, cols)
			} else {
				sourceMapping, err = dataBranchSourceColToTargetIdx(segDef, targetDef,
					tables.def.colNames, tables.def.tarOnlyIdxes, false)
			}
			if err != nil {
				return
			}
			needsProjection = dataBranchNeedsHistoricalProjection(
				sourceMapping, len(tables.def.colNames),
			)
		}
		collectCtx, collectErr := dataBranchSegmentCollectContext(ctx, tarRange, i, tarSegIdent, segDef, selectKeys)
		if collectErr != nil {
			return tarHandle, baseHandle, collectErr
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

	baseDef := tables.baseRel.GetTableDef(identityCtx(ctx, baseIdent))
	for i := range baseRange.rel {
		collectStart := time.Now()
		baseSegIdent := baseRange.segmentIdentity(i, baseIdent)
		segDef := baseRange.rel[i].GetTableDef(identityCtx(ctx, baseSegIdent))
		var sourceMapping []int
		if segDef.TblId != baseDef.TblId || resolveForkColumns && segDef.Version != baseDef.Version {
			if resolveForkColumns {
				cols, mapErr := pickSegmentColumns(segDef, baseDef, tables.pickBaseDefs, tables.pickBaseEdges,
					tables.def.baseColNames, renameProof)
				if mapErr != nil {
					return tarHandle, baseHandle, mapErr
				}
				sourceMapping, err = dataBranchSourceColToTargetIdx(segDef, targetDef, tables.def.colNames,
					tables.def.tarOnlyIdxes, true, cols)
			} else {
				sourceMapping, err = dataBranchSourceColToTargetIdx(segDef, targetDef, tables.def.colNames,
					tables.def.tarOnlyIdxes, true)
			}
			if err != nil {
				return
			}
		}
		collectCtx, collectErr := dataBranchSegmentCollectContext(ctx, baseRange, i, baseSegIdent, segDef, selectKeys)
		if collectErr != nil {
			return tarHandle, baseHandle, collectErr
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
			needsProjection := dataBranchNeedsHistoricalProjection(sourceMapping, len(tables.def.colNames))
			if sourceMapping != nil && (resolveForkColumns || needsProjection) {
				handle = &historicalDataBranchChangesHandle{
					inner:               handle,
					sourceMapping:       sourceMapping,
					tblStuff:            *tables,
					ses:                 ses,
					endpointRel:         tables.baseRel,
					endpointSnapshot:    baseSnapshot,
					endpointRelSnapshot: baseRelSp,
					endpointIdent:       baseIdent,
					hydrate: needsProjection && baseRange.rel[i].GetTableID(ctx) !=
						tables.baseRel.GetTableID(ctx),
				}
			} else if baseRange.rel[i].GetTableID(ctx) == tables.baseRel.GetTableID(ctx) {
				handle = &currentBaseChangesHandle{inner: handle, tblStuff: *tables}
			}
			if i < len(baseRange.forkBefore) && baseRange.forkBefore[i] != nil {
				for _, fork := range branchInfo.baseForks {
					if fork.parent == baseRange.forkBefore[i].tableID && segDef.Pkey != nil &&
						segDef.Pkey.PkeyColName != catalog.FakePrimaryKeyColName {
						handle = &forkEvidenceTombstones{ChangesHandle: handle, ses: ses, bh: bh,
							childID: fork.child, composite: segDef.Pkey.CompPkeyCol != nil}
						break
					}
				}
			}
			baseHandle = append(baseHandle, handle)
		}
	}

	return
}

func dataBranchSegmentCollectContext(
	ctx context.Context, ranges collectRange, i int, owner branchIdentity, segDef *plan.TableDef,
	selectKeys engine.VisibleStateKeySelector,
) (context.Context, error) {
	collectCtx := identityCtx(ctx, owner)
	start := ranges.startBoundary(i)
	if start != nil {
		collectCtx = engine.WithVisibleStateStartRelation(collectCtx, start)
	}
	if i >= len(ranges.forkBefore) || ranges.forkBefore[i] == nil {
		return collectCtx, nil
	}
	before := ranges.forkBefore[i]
	parentDef := start.GetTableDef(identityCtx(ctx, before.identity))
	cols, err := dataBranchSameCommitForkColumns(parentDef, segDef)
	if err != nil {
		return nil, err
	}
	diff := engine.VisibleStateDiff{SelectKeys: selectKeys, CompareColumns: make(map[string]string, len(cols))}
	if before.identity.ctx != nil && before.identity.account != owner.account {
		diff.StartAccount = &before.identity.account
	}
	for child, parent := range cols {
		diff.CompareColumns[parent.Name] = child
	}
	return engine.WithCollectChangesVisibleDiff(collectCtx, diff), nil
}

// Align a retained segment using the same fork schemas that established the
// endpoint identities. Names are in output order for the given endpoint.
func pickSegmentColumns(
	segment, endpoint *plan.TableDef, path []*plan.TableDef, pathEdges []bool,
	names []string, proof dataBranchRenameProof,
) ([]*plan.ColDef, error) {
	defs, edges := dataBranchSchemaPathFrom(segment, path, pathEdges)
	if defs == nil {
		return nil, moerr.NewInternalErrorNoCtxf("DATA BRANCH PICK has no schema path for table %d", segment.TblId)
	}
	cols := make([]*plan.ColDef, len(names))
	for idx, name := range names {
		col := dataBranchColumnDefByName(endpoint, name)
		if col != nil && col.Name == catalog.CPrimaryKeyColName {
			cols[idx] = dataBranchColumnDefByName(segment, col.Name)
			continue
		}
		if ok, ancestor, redefined := dataBranchColumnReachesLCA(defs, edges, col, proof); ok && !redefined {
			cols[idx] = ancestor
		}
	}
	return cols, nil
}

// Use the definition actually visible at the starting snapshot before
// following the remaining schema and fork edges to the current endpoint.
func dataBranchSchemaPathFrom(
	segment *plan.TableDef, defs []*plan.TableDef, edges []bool,
) ([]*plan.TableDef, []bool) {
	first := slices.IndexFunc(defs, func(def *plan.TableDef) bool {
		return def.TblId == segment.TblId && def.Version >= segment.Version
	})
	if first < 0 {
		return nil, nil
	}
	return append([]*plan.TableDef{segment}, defs[first:]...), append([]bool{false}, edges[first:]...)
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
) ([]*plan.TableDef, []bool, error) {
	if len(path) == 0 || len(path) != len(pathTS) || len(candidates) == 0 {
		return nil, nil, moerr.NewInternalErrorNoCtx("data branch: invalid schema lineage path")
	}
	defs := make([]*plan.TableDef, len(path))
	unobservable := make([]bool, len(path))
	var endpointCTS types.TS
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
		if err != nil {
			historicalErr := err
			unobservable[i] = true
			if endpointCTS.IsEmpty() {
				walkIdent := candidates[0]
				cts, ctsErr := getTablesCreationCommitTS(
					ctx, ses, walkIdent, endpointRel, walkIdent, endpointRel,
					[]types.TS{endpointSP, endpointSP},
				)
				if ctsErr != nil || len(cts) == 0 {
					return nil, nil, historicalErr
				}
				endpointCTS = cts[0]
			}
			var zeroHistory bool
			rel, winner, _, zeroHistory, err = resolveSameTransactionDataBranchRelation(
				ctx, ses, bh, candidates, nodeID, pathTS[i+1], endpointCTS, historicalErr,
			)
			if err != nil {
				return nil, nil, err
			}
			if zeroHistory {
				// The child clone materializes the source schema. A parent with no
				// committed catalog generation therefore has the same schema as the
				// already-resolved child at this lineage edge.
				defs[i] = defs[i+1]
				continue
			}
		}
		defs[i] = rel.GetTableDef(identityCtx(ctx, winner))
	}
	return defs, unobservable, nil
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
) (rel engine.Relation, winner branchIdentity, nodeCTS types.TS, zeroHistory bool, err error) {
	rel, winner, err = reopenDataBranchNodeByID(ctx, ses, bh, candidates, nodeID, endpointCTS)
	if err != nil {
		if isMissingDataBranchRelationByID(historicalErr) &&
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
	ctsList, ctsErr := getTablesCreationCommitTS(
		ctx, ses, winner, rel, winner, rel, []types.TS{endpointCTS, endpointCTS},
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
	renameProof ...dataBranchRenameProof,
) (reachesLCA bool, lcaCol *plan.ColDef, redefined bool) {
	reachesLCA, lcaCol, _, redefined = dataBranchColumnAtFork(pathDefs, lineageOnly, endpointCol, renameProof...)
	return
}

func dataBranchColumnAtFork(
	pathDefs []*plan.TableDef,
	lineageOnly []bool,
	endpointCol *plan.ColDef,
	renameProof ...dataBranchRenameProof,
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
		if len(renameProof) != 0 {
			if columns := renameProof[0].forks[[2]*plan.TableDef{pathDefs[i], pathDefs[i+1]}]; columns != nil &&
				isDataBranchUserVisibleColumn(current) {
				current = columns[current.Name]
				if current == nil {
					return false, nil, forkCol, true
				}
				if i == forkParentIdx {
					forkCol = current
				}
				continue
			}
		}
		if pathDefs[i].TblId != 0 && pathDefs[i].TblId == pathDefs[i+1].TblId {
			current = dataBranchColumnDefByIdentity(pathDefs[i], current)
			if current == nil {
				return false, nil, forkCol, dataBranchLCASchemaContainsColumn(pathDefs[i], endpointCol)
			}
			if i == forkParentIdx {
				forkCol = current
			}
			continue
		}
		previous := dataBranchColumnDefByName(pathDefs[i], current.Name)
		if previous == nil && !lineageOnly[i+1] {
			// An in-place rename on an ordinary clone edge can keep OriginName,
			// which links the descendant name back to its ancestor column.
			previous = dataBranchColumnDefByLogicalName(pathDefs[i], current)
		}
		if previous == nil {
			// COPY ALTER may not retain OriginName, but a pure rename preserves
			// the stable physical identity for the whole visible schema. COPY
			// ALTER coordinates are table-local, so a partial identity match is
			// not sufficient: ADD/reorder can reuse another column's old pair.
			previous = dataBranchColumnDefByRenameIdentity(
				pathDefs[i], pathDefs[i+1], current, renameProof...,
			)
		}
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

// A schema edge's full-table proof is independent of the column being mapped.
type dataBranchForkColumns map[[2]*plan.TableDef]map[string]*plan.ColDef

type dataBranchRenameProof struct {
	renames map[[2]*plan.TableDef]bool
	forks   dataBranchForkColumns
}

func newDataBranchRenameProof(forks dataBranchForkColumns) dataBranchRenameProof {
	return dataBranchRenameProof{renames: make(map[[2]*plan.TableDef]bool), forks: forks}
}

// Logical clones copy the visible column order, and without a physical
// lineage edge INPLACE can rename columns or add columns but cannot remove
// or reorder existing columns. Equal widths across the entire collapsed
// chain therefore establish a positional correspondence.
func dataBranchSameCommitForkColumns(previous, current *plan.TableDef) (map[string]*plan.ColDef, error) {
	oldCols := make([]*plan.ColDef, 0, len(previous.Cols))
	for _, col := range previous.Cols {
		if isDataBranchUserVisibleColumn(col) {
			oldCols = append(oldCols, col)
		}
	}
	ambiguous := func() error {
		return moerr.NewNotSupportedNoCtx(
			"DATA BRANCH PICK cannot establish column lineage across a fork transaction with a schema change")
	}
	columns := make(map[string]*plan.ColDef, len(oldCols))
	for _, col := range current.Cols {
		if !isDataBranchUserVisibleColumn(col) {
			continue
		}
		i := len(columns)
		if i >= len(oldCols) || !isDataBranchLogicalTypeEquivalent(oldCols[i].Typ, col.Typ) {
			return nil, ambiguous()
		}
		columns[col.Name] = oldCols[i]
	}
	if len(columns) != len(oldCols) {
		return nil, ambiguous()
	}
	if err := checkDataBranchPrimaryKeyCompatibilityWithResolver(current, previous, func(col *plan.ColDef) *plan.ColDef {
		return columns[col.Name]
	}); err != nil {
		return nil, err
	}
	return columns, nil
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
	renameProof ...dataBranchRenameProof,
) *plan.ColDef {
	previousCol := dataBranchColumnDefByIdentity(previousDef, currentCol)
	if previousCol == nil || strings.EqualFold(previousCol.Name, currentCol.Name) ||
		dataBranchColumnDefByName(currentDef, previousCol.Name) != nil {
		return nil
	}

	edge := [2]*plan.TableDef{previousDef, currentDef}
	var cache map[[2]*plan.TableDef]bool
	if len(renameProof) != 0 {
		cache = renameProof[0].renames
	}
	preservesIdentity, checked := cache[edge]
	if !checked {
		preservesIdentity = dataBranchCopyPreservesRenameIdentity(previousDef, currentDef)
		if cache != nil {
			cache[edge] = preservesIdentity
		}
	}
	if !preservesIdentity {
		return nil
	}
	return previousCol
}

func dataBranchCopyPreservesRenameIdentity(previousDef, currentDef *plan.TableDef) bool {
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
			return false
		}
		if _, duplicate := matchedPrevious[matched]; duplicate {
			return false
		}
		matchedPrevious[matched] = struct{}{}
		if sameName := dataBranchColumnDefByName(previousDef, col.Name); sameName != nil {
			if sameName != matched {
				return false
			}
		} else if dataBranchColumnDefByName(currentDef, matched.Name) != nil {
			return false
		}
	}
	return previousVisible == currentVisible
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
	renameProof ...dataBranchRenameProof,
) (map[string]*plan.ColDef, error) {
	if len(tarDefs) == 0 || len(baseDefs) == 0 {
		return nil, moerr.NewInternalErrorNoCtx("data branch: missing schema lineage")
	}
	if len(renameProof) == 0 {
		renameProof = []dataBranchRenameProof{newDataBranchRenameProof(nil)}
	}
	tarEndpoint := tarDefs[len(tarDefs)-1]
	baseEndpoint := baseDefs[len(baseDefs)-1]
	type ancestry struct {
		column    *plan.ColDef
		reaches   bool
		redefined bool
	}
	baseAncestry := make(map[*plan.ColDef]ancestry, len(baseEndpoint.Cols))
	baseByAncestor := make(map[*plan.ColDef]*plan.ColDef, len(baseEndpoint.Cols))
	var ambiguousAncestors map[*plan.ColDef]bool
	for _, col := range baseEndpoint.Cols {
		if !isDataBranchUserVisibleColumn(col) {
			continue
		}
		reaches, ancestor, redefined := dataBranchColumnReachesLCA(baseDefs, baseLineageOnly, col, renameProof...)
		baseAncestry[col] = ancestry{column: ancestor, reaches: reaches, redefined: redefined}
		if reaches && !redefined {
			if _, exists := baseByAncestor[ancestor]; exists {
				if ambiguousAncestors == nil {
					ambiguousAncestors = make(map[*plan.ColDef]bool)
				}
				ambiguousAncestors[ancestor] = true
			} else {
				baseByAncestor[ancestor] = col
			}
		}
	}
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
			tarDefs, tarLineageOnly, tarCol, renameProof...,
		)
		var baseCol *plan.ColDef
		var baseAncestor *plan.ColDef
		if tarReachesLCA && !tarRedefined {
			// The two fork snapshots can have different names for the
			// same physical ancestor column.
			if cols := renameProof[0].forks[[2]*plan.TableDef{baseDefs[0], tarDefs[0]}]; cols != nil {
				baseAncestor = cols[tarLCACol.Name]
			} else if tarDefs[0] == baseDefs[0] {
				baseAncestor = tarLCACol
			} else if tarDefs[0].TblId != 0 && tarDefs[0].TblId == baseDefs[0].TblId {
				baseAncestor = dataBranchColumnDefByIdentity(baseDefs[0], tarLCACol)
			} else {
				baseAncestor = dataBranchEndpointColumnDef(baseDefs[0], tarLCACol)
			}
			if ambiguousAncestors[baseAncestor] {
				return nil, moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: column '%s' has ambiguous lineage", tarCol.Name)
			}
			baseCol = baseByAncestor[baseAncestor]
		}
		if baseCol == nil {
			baseCol = dataBranchColumnDefByLogicalName(baseEndpoint, tarCol)
		}
		if baseCol == nil || !isDataBranchUserVisibleColumn(baseCol) {
			continue
		}
		baseLineage := baseAncestry[baseCol]
		identityMismatch := tarRedefined || baseLineage.redefined || tarReachesLCA != baseLineage.reaches
		if tarReachesLCA && baseLineage.reaches {
			identityMismatch = baseAncestor != baseLineage.column
		}
		if !tarReachesLCA && !baseLineage.reaches {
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
	dagInfo *branchMetaInfo,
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

	lcaIdent := tables.resolvedLCAIdentity(ctx, ses)
	resolveEndpoint := func(ident branchIdentity, rel engine.Relation, tableID uint64, snap types.TS) (types.TS, error) {
		// At an endpoint snapshot a checkpoint may only retain an ALTER's
		// rewritten catalog row. Reuse the bound already proven at the LCA
		// for the same physical generation so earlier writes remain visible.
		if tableID == dagInfo.lcaTableId && ident.account == lcaIdent.account &&
			!tables.lcaCTS.IsEmpty() && tables.lcaCTS.LE(&snap) {
			return tables.lcaCTS, nil
		}
		timestamps, err := getTablesCreationCommitTS(ctx, ses, ident, rel, ident, rel, []types.TS{snap, snap})
		if err != nil {
			return types.TS{}, err
		}
		return timestamps[0], nil
	}

	tarCTS, err := resolveEndpoint(tarIdent, tables.tarRel, tarTableID, tarSp)
	if err != nil {
		return
	}
	baseCTS, err := resolveEndpoint(baseIdent, tables.baseRel, baseTableID, baseSp)
	if err != nil {
		return
	}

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

	// case 1: tar and base have no LCA (two unrelated tables).
	// Whole-history diff: each side reads everything it has from
	// the start of time up to its snapshot. There is no shared
	// ancestor to anchor the comparison, so the DAG model does
	// not apply either.
	if dagInfo.lcaTableId == 0 {
		if tarCollectRange, _, err = buildSideCollectRange(
			ctx, ses, bh, tables, dedupeBranchIdentities(tarIdent, baseIdent), tarSp, tarCTS,
			dagInfo.pathFromLCAToTar, dagInfo.pathFromLCAToTarTS, dagInfo.pathFromLCAToTarLineageOnly, dagInfo.pathFromLCAToTarClearsRows,
			nil, nil, types.TS{}, true,
		); err != nil {
			return
		}
		if baseCollectRange, _, err = buildSideCollectRange(
			ctx, ses, bh, tables, dedupeBranchIdentities(baseIdent, tarIdent), baseSp, baseCTS,
			dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS, dagInfo.pathFromLCAToBaseLineageOnly, dagInfo.pathFromLCAToBaseClearsRows,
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
	if len(tables.pickSourceDefs) == 0 {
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
	}

	var tarHasZeroHistory, baseHasZeroHistory bool
	if tarCollectRange, tarHasZeroHistory, err = buildSideCollectRange(
		ctx, ses, bh, tables, dedupeBranchIdentities(tarIdent, baseIdent), tarSp, tarCTS,
		tarPath, tarPathTS, dagInfo.pathFromLCAToTarLineageOnly, dagInfo.pathFromLCAToTarClearsRows, basePathTS, dagInfo.pathFromLCAToBaseLineageOnly, baseSp, false,
	); err != nil {
		return
	}
	if baseCollectRange, baseHasZeroHistory, err = buildSideCollectRange(
		ctx, ses, bh, tables, dedupeBranchIdentities(baseIdent, tarIdent), baseSp, baseCTS,
		basePath, basePathTS, dagInfo.pathFromLCAToBaseLineageOnly, dagInfo.pathFromLCAToBaseClearsRows, tarPathTS, dagInfo.pathFromLCAToTarLineageOnly, tarSp, false,
	); err != nil {
		return
	}
	if tarHasZeroHistory || baseHasZeroHistory {
		// An intermediate created and dropped in one transaction has no
		// committed relation history to walk. The child creation commit still
		// materializes that intermediate's complete state, including writes made
		// before the clone. Compare both endpoint histories directly so inherited
		// rows cancel while those writes remain visible in the diff.
		if !tarCollectRange.crossesClear() && (!tables.boundedPick || tarHasZeroHistory && !tables.lcaHasZeroHistory && !tarCollectRange.hasCollapsedFork()) {
			tarCollectRange = collectRange{
				from:           []types.TS{types.MinTs()},
				end:            []types.TS{tarSp},
				rel:            []engine.Relation{tables.tarRel},
				relSnapshot:    []types.TS{tarRelSp},
				idents:         []branchIdentity{tarIdent},
				firstCommitted: tarCollectRange.firstCommitted,
			}
		}
		if !baseCollectRange.crossesClear() && (!tables.boundedPick || tables.lcaHasZeroHistory || baseHasZeroHistory && !baseCollectRange.hasCollapsedFork()) {
			baseCollectRange = collectRange{
				from:              []types.TS{types.MinTs()},
				end:               []types.TS{baseSp},
				rel:               []engine.Relation{tables.baseRel},
				relSnapshot:       []types.TS{baseRelSp},
				idents:            []branchIdentity{baseIdent},
				zeroHistoryStarts: baseCollectRange.zeroHistoryStarts,
				firstCommitted:    baseCollectRange.firstCommitted,
			}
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
//	                 (= baseSP). baseSP > t1.CloneTS so no clamp.
//	     emit (t0_rel, t0.CTS+1, t1.CloneTS]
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
// Bounded PICK also compares each retained logical fork's creation commit
// against its parent at the fork snapshot. The child commit includes both
// clone materialization and user writes made within that transaction.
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
	selfPathLineageOnly []bool,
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
	var previousPoint dataBranchPickWindowStart
	var pendingFork bool
	var pendingForkCommit types.TS
	sourceSide := endpointID == tables.tarRel.GetTableID(ctx)
	collectForkWrites := tables.boundedPick && (sourceSide || !tables.lcaHasZeroHistory)
	logicalFork := func(i int) bool {
		return i > 0 && i < len(selfPathLineageOnly) && !selfPathLineageOnly[i]
	}
	appendSegment := func(rel engine.Relation, openedAt, from, to types.TS, ident branchIdentity, before *dataBranchPickWindowStart) {
		cr.rel = append(cr.rel, rel)
		cr.relSnapshot = append(cr.relSnapshot, openedAt)
		cr.from = append(cr.from, from)
		cr.end = append(cr.end, to)
		cr.idents = append(cr.idents, ident)
		cr.startBoundaryRel = append(cr.startBoundaryRel, previousRel)
		if len(selfPathClearsRows) > 0 {
			cr.clearAt = append(cr.clearAt, types.TS{})
		}
		if before != nil && cr.forkBefore == nil {
			cr.forkBefore = make([]*dataBranchPickWindowStart, len(cr.rel)-1, len(selfPath)+1)
		}
		if cr.forkBefore != nil {
			cr.forkBefore = append(cr.forkBefore, before)
		}
	}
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
				var zeroHistory bool
				rel, winner, nodeCTS, zeroHistory, err = resolveSameTransactionDataBranchRelation(
					ctx, ses, bh, candidates, nodeID, relationSnapshot, endpointCTS, historicalErr,
				)
				if err != nil {
					return
				}
				if zeroHistory {
					hasZeroHistory = true
					// A fork from a table with no committed generation read
					// its transaction-local state. Keep the last committed
					// parent image until the first observable child.
					if collectForkWrites && previousRel != nil && logicalFork(i) && logicalFork(i+1) &&
						(pendingFork || previousPoint.snapshot.EQ(&selfPathTS[i])) {
						pendingFork = true
					} else {
						restartWholeHistory = slices.Contains(selfPathClearsRows, true)
						if !restartWholeHistory && (!tables.boundedPick || !tables.lcaHasZeroHistory) {
							return
						}
						previousRel = nil
						pendingFork = false
						pendingForkCommit = types.TS{}
					}
					continue
				}
				relationSnapshot = endpointCTS
				nodeCTSResolved = true
			}
			segIdent = winner
		}

		// Resolve creation commit TS so the window starts after the
		// clone-materialization commit. Reuse the boundary already
		// resolved for the LCA or the endpoint.
		if i == 0 && !wholeHistory && segIdent.account == tables.resolvedLCAIdentity(ctx, ses).account &&
			!tables.lcaCTS.IsEmpty() && tables.lcaCTS.LE(&windowEnd) {
			nodeCTS = tables.lcaCTS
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

		if i == 0 && tables.boundedPick && tables.lcaHasZeroHistory && nodeCTS.GT(&windowEnd) {
			// A retained ancestor that committed after the fork has no
			// observable history for this path, just like a dropped root.
			hasZeroHistory = true
			continue
		}

		// Window lower bound.
		if tables.boundedPick && nodeCTS.LE(&windowEnd) &&
			(logicalFork(i) || tables.lcaHasZeroHistory && hasZeroHistory) {
			image := dataBranchPickWindowStart{tableID: nodeID, snapshot: nodeCTS, identity: segIdent}
			if cr.firstCommitted.tableID == 0 {
				cr.firstCommitted = image
			}
			if tables.lcaHasZeroHistory && hasZeroHistory && nodeID != endpointID {
				cr.zeroHistoryStarts = append(cr.zeroHistoryStarts, image)
			}
		}
		if (wholeHistory && i == 0) || restartWholeHistory {
			windowFrom = types.MinTs()
		} else if hasZeroHistory && len(cr.rel) == 0 {
			windowFrom = nodeCTS
		} else {
			windowFrom = nodeCTS.Next()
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
		continuesFork := pendingFork && (pendingForkCommit.IsEmpty() || nodeCTS.EQ(&pendingForkCommit))
		if collectForkWrites && previousRel != nil && logicalFork(i) &&
			(continuesFork || previousPoint.snapshot.EQ(&selfPathTS[i])) {
			if nodeCTSResolved && nodeCTS.GT(&windowEnd) && logicalFork(i+1) {
				// The next fork read this table within its creation transaction.
				// The final child contains the writes inherited from intermediate
				// nodes at their fork points.
				pendingFork = true
				pendingForkCommit = nodeCTS
				continue
			}
			if nodeCTS.LE(&windowEnd) {
				before := previousPoint
				before.collapsedFork = continuesFork
				appendSegment(rel, nodeCTS, nodeCTS, nodeCTS, segIdent, &before)
			}
		}
		if pendingFork && !continuesFork {
			previousRel = nil
		}
		pendingFork = false
		pendingForkCommit = types.TS{}
		if windowFrom.LE(&windowEnd) {
			appendSegment(rel, relationSnapshot, windowFrom, windowEnd, segIdent, nil)
			if !clearAt.IsEmpty() {
				cr.clearAt[len(cr.clearAt)-1] = clearAt
			}
			restartWholeHistory = false
		}
		previousRel = rel
		previousPoint = dataBranchPickWindowStart{tableID: nodeID, snapshot: relationSnapshot, identity: segIdent}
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

		collectStart := time.Now()
		replayed, collectErr := getTableCreationCommitTSByCollectChanges(
			rctx, ses, ident.account, targetRel, tableID, snap, lowerBound, history != nil, false,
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
		if readerErr == nil {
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

// Branch reconciliation and the diff producer resolve catalog history sequentially.
// Their results are scoped to this statement's transaction.
type branchCatalogHistory struct {
	dbLowerBounds map[dbCreatedTimeLowerBoundKey]types.TS
	tableCTS      map[tableCreationCommitTSKey]types.TS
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

// readTableCatalogCommitTS returns the earliest visible commit of the matching
// catalog row. A compound key is used for the fast lookup. The original row
// has version zero: a committed ALTER that reuses the physical ID increments
// rel_version before replacing its catalog row.
func readTableCatalogCommitTS(
	ctx context.Context,
	ses *Session,
	tableID uint64,
	snapshotTS types.TS,
	catalogKey []byte,
	predecessors ...uint64,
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
		for _, id := range predecessors {
			if err := vector.AppendFixed(filterVec, id, false, mp); err != nil {
				return types.TS{}, false, err
			}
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
				if (id != tableID && !slices.Contains(predecessors, id)) || bat.Vecs[1].IsNull(uint64(i)) {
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
	return types.TS{}, false, moerr.NewInternalErrorNoCtxf(
		"cannot find table %d commit ts at snapshot %s",
		tableID, snapshotTS.ToString(),
	)
}

// readOriginalTableCatalogCommitTS proves the creation of a physical table.
func readOriginalTableCatalogCommitTS(
	ctx context.Context, ses *Session, ident branchIdentity, rel engine.Relation, tableID uint64, snapshot types.TS,
) (types.TS, error) {
	key := packMoTablesCPKey(ident.account, rel.GetTableDef(ctx).GetDbName(), rel.GetTableName())
	created, original, err := readTableCatalogCommitTS(ctx, ses, tableID, snapshot, key)
	if err == nil && original && !created.IsEmpty() {
		return created, nil
	}

	lower, err := getDatabaseCreatedTimeLowerBound(ctx, ses, ident, rel, snapshot, nil)
	if err != nil {
		return types.TS{}, err
	}
	created, err = getTableCreationCommitTSByCollectChanges(ctx, ses, ident.account, rel, tableID, snapshot, lower, false, true)
	if err == nil || ctx.Err() != nil {
		return created, err
	}
	// A table rename changes the compound catalog key. If the original row
	// did not match the current name, look for it by physical ID alone.
	return getTableCreationCommitTSByCollectChanges(ctx, ses, ident.account, nil, tableID, snapshot, lower, false, true)
}

// getTableCreationCommitTSByCollectChanges uses CollectChanges on mo_tables
// to find the creation commit_ts.  The caller supplies a lower bound derived
// from the owning database's created_time to avoid scanning the whole catalog
// history from BuildTS(0,1).
func getTableCreationCommitTSByCollectChanges(
	ctx context.Context,
	ses *Session,
	accountID uint32,
	targetRel engine.Relation,
	tableID uint64,
	snapshotTS types.TS,
	lowerBound types.TS,
	prefetchObjectMeta bool,
	requireOriginal bool,
) (types.TS, error) {
	storage := ses.GetTxnHandler().GetStorage()
	txnOp := ses.GetTxnHandler().GetTxn()
	mp := ses.proc.Mp()
	start := time.Now()
	var (
		found             bool
		result            types.TS
		pkFilter          *engine.PKFilter
		pkFilterFallback  string
		dataBatchCnt      int
		dataRowCnt        int
		tombstoneBatchCnt int
		tombstoneRowCnt   int
	)

	defer func() {
		fields := []zap.Field{
			zap.Uint64("table-id", tableID),
			zap.String("snapshot", snapshotTS.ToString()),
			zap.String("lower-bound", lowerBound.ToString()),
			zap.Bool("found", found),
			zap.Bool("has-pk-filter", pkFilter != nil),
			zap.Int("data-batch-cnt", dataBatchCnt),
			zap.Int("data-row-cnt", dataRowCnt),
			zap.Int("tombstone-batch-cnt", tombstoneBatchCnt),
			zap.Int("tombstone-row-cnt", tombstoneRowCnt),
			zap.Duration("duration", time.Since(start)),
		}
		if pkFilterFallback != "" {
			fields = append(fields, zap.String("pk-filter-fallback", pkFilterFallback))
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

	pkFilter, pkFilterFallback, err = tryBuildCurrentMoTablesCPKeyFilter(
		ctx, accountID, targetRel, rel, mp,
	)
	if err != nil {
		return types.TS{}, err
	}
	if pkFilter != nil {
		pkFilter.PrefetchObjectMeta = prefetchObjectMeta
		ctx = engine.WithPKFilter(ctx, pkFilter)
	}
	ctx = engine.WithCollectChangesDebugLabel(ctx, "data-branch-table-cts")
	ctx = engine.WithCollectChangesPreserveAllVersions(ctx)

	handle, err := rel.CollectChanges(ctx, lowerBound, snapshotTS, true, mp)
	if err != nil {
		return types.TS{}, err
	}
	defer handle.Close()

	for {
		data, tombstone, _, err := handle.Next(ctx, mp)
		if err != nil {
			return types.TS{}, err
		}
		if data == nil && tombstone == nil {
			break
		}
		if tombstone != nil {
			tombstoneBatchCnt++
			tombstoneRowCnt += tombstone.RowCount()
			tombstone.Clean(mp)
		}
		if data == nil {
			continue
		}
		dataBatchCnt++
		dataRowCnt += data.RowCount()

		relIDIdx, commitTSIdx := locateColumnsInChangeBatch(data)
		if relIDIdx >= len(data.Vecs) || commitTSIdx >= len(data.Vecs) {
			data.Clean(mp)
			continue
		}

		var versionVec *vector.Vector
		if requireOriginal {
			if catalog.MO_TABLES_VERSION_IDX >= commitTSIdx {
				data.Clean(mp)
				continue
			}
			versionVec = data.Vecs[catalog.MO_TABLES_VERSION_IDX]
		}
		ids := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[relIDIdx])
		cts := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[commitTSIdx])
		for i, id := range ids {
			if id != tableID || data.Vecs[commitTSIdx].IsNull(uint64(i)) {
				continue
			}
			if requireOriginal &&
				(versionVec == nil || versionVec.IsNull(uint64(i)) || vector.GetFixedAtWithTypeCheck[uint32](versionVec, i) != 0 || cts[i].IsEmpty()) {
				continue
			}
			if !found || cts[i].LT(&result) {
				result = cts[i]
			}
			found = true
		}
		data.Clean(mp)
	}

	if found {
		return result, nil
	}
	return types.TS{}, moerr.NewInternalErrorNoCtxf(
		"cannot find table %d commit ts at snapshot %s (via CollectChanges)",
		tableID, snapshotTS.ToString(),
	)
}

func tryBuildCurrentMoTablesCPKeyFilter(
	ctx context.Context,
	accountID uint32,
	targetRel engine.Relation,
	moTablesRel engine.Relation,
	mp *mpool.MPool,
) (*engine.PKFilter, string, error) {
	switch {
	case targetRel == nil:
		return nil, "missing-target-rel", nil
	case moTablesRel == nil:
		return nil, "missing-mo-tables-rel", nil
	}

	targetDef := targetRel.GetTableDef(ctx)
	if targetDef == nil {
		return nil, "missing-target-table-def", nil
	}
	if targetDef.DbName == "" {
		return nil, "missing-target-db-name", nil
	}
	tableName := targetRel.GetTableName()
	if tableName == "" {
		return nil, "missing-target-table-name", nil
	}

	moTablesDef := moTablesRel.GetTableDef(ctx)
	if moTablesDef == nil {
		return nil, "missing-mo-tables-table-def", nil
	}

	cpkeyIdx, ok := moTablesDef.Name2ColIndex[strings.ToLower(catalog.SystemRelAttr_CPKey)]
	if !ok {
		cpkeyIdx, ok = moTablesDef.Name2ColIndex[catalog.SystemRelAttr_CPKey]
	}
	if !ok || cpkeyIdx < 0 || int(cpkeyIdx) >= len(moTablesDef.Cols) {
		return nil, "missing-mo-tables-cpkey-col", nil
	}

	packedKey := packMoTablesCPKey(accountID, targetDef.DbName, tableName)
	replayPacker := types.NewPacker()
	defer replayPacker.Close()
	replayKey := append([]byte(nil), readutil.EncodePrimaryKey(packedKey, replayPacker)...)

	filterVec := vector.NewVec(types.T_varchar.ToType(), mp)
	defer filterVec.Free(mp)
	if err := vector.AppendBytes(filterVec, packedKey, false, mp); err != nil {
		return nil, "", err
	}

	pkFilter := buildPKFilterFromVec(filterVec, types.T_varchar.ToType(), int(moTablesDef.Cols[cpkeyIdx].Seqnum))
	if pkFilter == nil {
		return nil, "empty-mo-tables-cpkey-filter", nil
	}
	// mo_tables is sorted by this composite PK, unlike cluster-by data tables
	// and rowid-sorted tombstone objects.
	pkFilter.ObjectZMIsPK = true
	pkFilter.ReplaySpec = &engine.PKReplaySpec{
		Op:   function.EQUAL,
		Keys: [][]byte{replayKey},
	}
	return pkFilter, "", nil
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
	boundedPick bool,
	protectMissingPickHistory bool,
) (
	branchInfo branchMetaInfo,
	err error,
) {

	tarTableID := tblStuff.tarRel.GetTableID(ctx)
	baseTableID := tblStuff.baseRel.GetTableID(ctx)

	dag, err := constructBranchDAG(ctx, ses, bh)
	if err != nil {
		return
	}

	tarLineageID, tarLegacyAlias := dataBranchLineageTableID(ctx, dag, tblStuff.tarRel)
	baseLineageID, baseLegacyAlias := dataBranchLineageTableID(ctx, dag, tblStuff.baseRel)
	if tarLegacyAlias || baseLegacyAlias {
		err = moerr.NewInternalErrorNoCtx(
			"data branch: schema-evolution lineage metadata is missing for a legacy ALTER; recreate the branch before DIFF/MERGE",
		)
		return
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
		if tblStuff.boundedPick {
			for i := 1; i < len(baseIDs); i++ {
				if branchInfo.pathFromLCAToBaseLineageOnly[i] {
					continue
				}
				var childUntil types.TS
				if i+1 < len(baseIDs) {
					childUntil = branchInfo.pathFromLCAToBaseTS[i+1]
				}
				branchInfo.baseForks = append(branchInfo.baseForks, dataBranchFork{
					child: baseIDs[i], parent: baseIDs[i-1], snapshot: branchInfo.pathFromLCAToBaseTS[i], childUntil: childUntil,
					parentOwner: dag.Creator(baseIDs[i-1]), childOwner: dag.Creator(baseIDs[i]),
				})
			}
		}
		return
	}

	var sourceFlags, targetFlags uint64
	if tarTableID != baseTableID && tblStuff.boundedPick && protectMissingPickHistory {
		source, target := tblStuff.endpointIdentities(ctx, ses)
		sourceFlags = tblStuff.tarRel.GetTableDef(identityCtx(ctx, source)).FeatureFlag
		targetFlags = tblStuff.baseRel.GetTableDef(identityCtx(ctx, target)).FeatureFlag
	}
	restoredPick := (sourceFlags|targetFlags)&features.BranchRestoreFlags != 0
	if tarTableID != baseTableID {
		if branchInfo.pathFromLCAToTar,
			branchInfo.pathFromLCAToTarTS,
			branchInfo.pathFromLCAToTarLineageOnly,
			branchInfo.pathFromLCAToTarClearsRows,
			err = dataBranchWholePath(dag, tarLineageID, tarTableID, restoredPick); err != nil {
			return
		}
		if branchInfo.pathFromLCAToBase,
			branchInfo.pathFromLCAToBaseTS,
			branchInfo.pathFromLCAToBaseLineageOnly,
			branchInfo.pathFromLCAToBaseClearsRows,
			err = dataBranchWholePath(dag, baseLineageID, baseTableID, restoredPick); err != nil {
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
	if restoredPick {
		err = checkRestoredPickHistory(ctx, ses, bh, dag, &branchInfo, &tblStuff, sourceFlags, targetFlags)
	}
	return
}

func dataBranchWholePath(dag *databranchutils.DataBranchDAG, lineageID, endpointID uint64, requireComplete bool) ([]uint64, []types.TS, []bool, []bool, error) {
	ids, cloneTSs, ok := dag.PathFromRoot(lineageID)
	if !ok {
		if requireComplete && dag.Exists(lineageID) {
			// The walk can fail for a known lineage that exceeds its depth
			// limit. Such a lineage cannot prove a restored fork independent.
			return nil, nil, nil, nil, moerr.NewInternalErrorNoCtxf(
				"data branch: incomplete lineage path for table %d", endpointID,
			)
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

func constructBranchDAG(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) (dag *databranchutils.DataBranchDAG, err error) {
	return constructBranchDAGWithLock(ctx, ses, bh, false)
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
		"select table_id, clone_ts, p_table_id, level, table_deleted, creator from %s.%s%s",
		catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA, lockClause,
	)
}

func constructBranchDAGWithLock(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	forUpdate bool,
) (dag *databranchutils.DataBranchDAG, err error) {

	var (
		rowData []databranchutils.DataBranchMetadata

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

	// The FOR UPDATE variant keeps the lineage rows used for validation locked
	// through branch metadata and protect-snapshot publication in this
	// transaction, serializing timestamp branch creation with compaction.
	if sqlRet, err = runSql(
		sysCtx, ses, bh,
		branchDAGSelectSQL(forUpdate),
		nil, nil,
	); err != nil {
		return
	}

	rowData = make([]databranchutils.DataBranchMetadata, 0, sqlRet.AffectedRows)
	sqlRet.ReadRows(func(rows int, cols []*vector.Vector) bool {
		tblIds := vector.MustFixedColNoTypeCheck[uint64](cols[0])
		cloneTS := vector.MustFixedColNoTypeCheck[int64](cols[1])
		pTblIds := vector.MustFixedColNoTypeCheck[uint64](cols[2])
		levels := executor.GetStringRows(cols[3])
		tableDeleted := vector.MustFixedColNoTypeCheck[bool](cols[4])
		creators := vector.MustFixedColNoTypeCheck[uint64](cols[5])
		for i := range tblIds {
			rowData = append(rowData, databranchutils.DataBranchMetadata{
				TableID:      tblIds[i],
				CloneTS:      cloneTS[i],
				PTableID:     pTblIds[i],
				TableDeleted: tableDeleted[i],
				Creator:      creators[i],
				LineageOnly:  databranchutils.IsRebuildLineageLevel(levels[i]),
				ClearsRows:   databranchutils.IsTruncateLineageLevel(levels[i]),
			})
		}
		return true
	})

	return databranchutils.NewDAG(rowData), nil
}
