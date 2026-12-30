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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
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

func isDataBranchWritableColumn(col *plan.ColDef) bool {
	return catalog.IsUserVisibleColumn(col) && col.GeneratedCol == nil
}

func dataBranchGeneratedColumnsEqual(left, right *plan.GeneratedCol) bool {
	if left == nil || right == nil {
		return left == right
	}
	if left.IsStored != right.IsStored {
		return false
	}
	if left.Expr != nil || right.Expr != nil {
		return proto.Equal(left.Expr, right.Expr)
	}
	return left.OriginString != "" && left.OriginString == right.OriginString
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
		return sqlcompat.ToLower(resolved.Name), true
	})
	rightOK := canonicalizeDataBranchGeneratedExpr(rightExpr, func(pos int32) (string, bool) {
		col := dataBranchGeneratedExprColumn(baseDef, pos)
		if col == nil {
			return "", false
		}
		return sqlcompat.ToLower(col.Name), true
	})
	if !leftOK || !rightOK {
		return false
	}
	if proto.Equal(leftExpr, rightExpr) {
		return true
	}
	canonicalizeDataBranchLiteralMembership(leftExpr)
	canonicalizeDataBranchLiteralMembership(rightExpr)
	return proto.Equal(leftExpr, rightExpr)
}

func dataBranchGeneratedExprColumn(tblDef *plan.TableDef, pos int32) *plan.ColDef {
	if tblDef == nil || pos < 0 {
		return nil
	}
	// GeneratedColBinder assigns ColPos over user DDL columns. Runtime table
	// definitions may prefix rowid or contain other internal hidden columns.
	var generatedExprPos int32
	for _, col := range tblDef.Cols {
		if !catalog.IsUserVisibleColumn(col) {
			continue
		}
		if generatedExprPos == pos {
			return col
		}
		generatedExprPos++
	}
	return nil
}

// generatedTextCastSource recognizes an implicit cast added solely because
// the source and target carried different text charset selectors.
func generatedTextCastSource(expr *plan.Expr) *plan.Expr {
	cast := expr.GetF()
	if cast == nil || cast.Func == nil || len(cast.Args) != 2 || cast.Args[1].GetT() == nil {
		return nil
	}
	functionID, overload := function.DecodeOverloadID(cast.Func.Obj)
	if overload != 0 || (functionID != function.CAST && functionID != function.CAST_STRICT) {
		return nil
	}
	source := cast.Args[0]
	if source == nil || source.Typ.Width != expr.Typ.Width || source.Typ.Scale == expr.Typ.Scale ||
		!plan2.ColumnStorageScalesEqual(&source.Typ, &expr.Typ) {
		return nil
	}
	return source
}

func canonicalizeDataBranchGeneratedExpr(
	expr *plan.Expr,
	resolveColumn func(int32) (string, bool),
) bool {
	if expr == nil {
		return true
	}
	if source := generatedTextCastSource(expr); source != nil {
		*expr = *source
		return canonicalizeDataBranchGeneratedExpr(expr, resolveColumn)
	}
	expr.Typ.Scale = types.TextStorageScale(types.T(expr.Typ.Id), expr.Typ.Scale)
	switch item := expr.Expr.(type) {
	case *plan.Expr_Col:
		name, ok := resolveColumn(item.Col.ColPos)
		if !ok {
			return false
		}
		item.Col = &plan.ColRef{Name: name}
		// ALTER COPY can inherit the input's catalog table name in the
		// bound type. The resolved column above supplies its logical identity.
		expr.Typ.Table = ""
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

// A decimal IN of literals may be stored as one typed list plus comparisons,
// or as a different partition of the same comparisons. Compare the typed
// predicates as a multiset only for these generated-column definitions.
func canonicalizeDataBranchLiteralMembership(expr *plan.Expr) {
	fn := expr.GetF()
	if fn == nil || fn.Func == nil {
		return
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	switch id {
	case function.OR, function.IN:
		if canonicalizeDataBranchMembershipTerms(expr, function.OR, function.IN, function.EQUAL, "=") {
			return
		}
	case function.AND, function.NOT_IN:
		if canonicalizeDataBranchMembershipTerms(expr, function.AND, function.NOT_IN, function.NOT_EQUAL, "<>") {
			return
		}
	}
	for _, arg := range fn.Args {
		canonicalizeDataBranchLiteralMembership(arg)
	}
}

func canonicalizeDataBranchMembershipTerms(expr *plan.Expr, connective, membership, comparison int32, op string) bool {
	type term struct {
		expr *plan.Expr
		key  []byte
	}
	var terms []term
	var operand *plan.Expr
	add := func(left, right, predicate *plan.Expr) bool {
		source := dataBranchMembershipOperand(left)
		if source == nil || !dataBranchMembershipLiteral(right) {
			return false
		}
		if operand == nil {
			operand = source
		} else if !proto.Equal(operand, source) {
			return false
		}
		if predicate == nil {
			var err error
			predicate, err = plan2.BindFuncExprImplByPlanExpr(context.Background(), op,
				[]*plan.Expr{plan2.DeepCopyExpr(left), plan2.DeepCopyExpr(right)})
			if err != nil {
				return false
			}
		}
		fn := *predicate.GetF()
		ref := *fn.Func
		ref.ObjName = op
		fn.Func = &ref
		typed := &plan.Expr{Typ: predicate.Typ, Expr: &plan.Expr_F{F: &fn}}
		key, err := typed.Marshal()
		if err != nil {
			return false
		}
		terms = append(terms, term{expr: typed, key: key})
		return true
	}
	var collect func(*plan.Expr) bool
	collect = func(part *plan.Expr) bool {
		fn := part.GetF()
		if fn == nil || fn.Func == nil || len(fn.Args) != 2 {
			return false
		}
		id, _ := function.DecodeOverloadID(fn.Func.Obj)
		switch id {
		case connective:
			return collect(fn.Args[0]) && collect(fn.Args[1])
		case comparison:
			return add(fn.Args[0], fn.Args[1], part)
		case membership:
			list := fn.Args[1].GetList()
			if list == nil || len(list.List) == 0 {
				return false
			}
			for _, item := range list.List {
				if !add(fn.Args[0], item, nil) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !collect(expr) || len(terms) < 2 {
		return false
	}
	slices.SortFunc(terms, func(a, b term) int { return bytes.Compare(a.key, b.key) })
	args := make([]*plan.Expr, len(terms))
	for i, term := range terms {
		args[i] = term.expr
	}
	// This expression is used only for schema equality.
	expr.Expr = &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: op}, Args: args,
	}}
	return true
}

func dataBranchMembershipOperand(expr *plan.Expr) *plan.Expr {
	for expr != nil && types.T(expr.Typ.Id).IsDecimal() {
		fn := expr.GetF()
		if fn != nil && fn.Func != nil && len(fn.Args) == 2 && fn.Args[1].GetT() != nil {
			id, overload := function.DecodeOverloadID(fn.Func.Obj)
			source := fn.Args[0]
			if id == function.CAST && overload == 0 && types.T(source.Typ.Id).IsDecimal() &&
				source.Typ.Width > 0 && source.Typ.Scale <= expr.Typ.Scale &&
				source.Typ.Width-source.Typ.Scale <= expr.Typ.Width-expr.Typ.Scale {
				expr = source
				continue
			}
		}
		if dataBranchDeterministicOperand(expr) {
			return expr
		}
		break
	}
	return nil
}

func dataBranchDeterministicOperand(expr *plan.Expr) bool {
	switch e := expr.GetExpr().(type) {
	case *plan.Expr_Col, *plan.Expr_T:
		return true
	case *plan.Expr_Lit:
		return e.Lit != nil && (e.Lit.Src == nil || dataBranchDeterministicOperand(e.Lit.Src))
	case *plan.Expr_F:
		if e.F == nil || e.F.Func == nil {
			return false
		}
		overload, ok := function.GetFunctionByIdWithoutError(e.F.Func.Obj)
		if !ok || overload.IsAgg() || overload.CannotFold() || overload.IsRealTimeRelated() ||
			function.EvaluationCountMatters(e.F.Func.Obj) {
			return false
		}
		for _, arg := range e.F.Args {
			if !dataBranchDeterministicOperand(arg) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func dataBranchMembershipLiteral(expr *plan.Expr) bool {
	if expr.GetLit() != nil {
		return true
	}
	fn := expr.GetF()
	if fn == nil || fn.Func == nil || len(fn.Args) != 2 || fn.Args[1].GetT() == nil {
		return false
	}
	id, _ := function.DecodeOverloadID(fn.Func.Obj)
	return id == function.CAST && dataBranchMembershipLiteral(fn.Args[0])
}

func dataBranchFakePKColIdxes(tblDef *plan.TableDef) []int {
	idxes := make([]int, 0, len(tblDef.Cols))
	dataIdx := 0
	for _, col := range tblDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}
		if catalog.IsUserVisibleColumn(col) {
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

func (a *branchHashmapAllocator) metadataBudget() databranchutils.BranchHashmapMetadataBudget {
	if a == nil {
		return nil
	}
	return a.throttler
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

func (retBatchPool *retBatchList) acquireRetBatch(tblStuff tableStuff, forTombstone bool) *batch.Batch {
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
			bat.Vecs[0] = vector.NewVec(retBatchPool.tombstoneType)
			bat.Vecs[1] = vector.NewVec(retBatchPool.tombRowIDType)
			bat.Vecs[2] = vector.NewVec(retBatchPool.tombKeyType)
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
				bat.Vecs[i] = vector.NewVec(retBatchPool.dataTypes[i])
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

	if bh, deferred, err = getBackExecutor(
		execCtx.reqCtx, ses, &BackgroundExecOption{forcePessimisticRC: true},
	); err != nil {
		return
	}

	defer func() {
		if deferred != nil {
			err = deferred(err)
		}
	}()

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
	if err = checkBranchQuotaForAccount(
		execCtx.reqCtx, ses, bh, targetAccountName, targetAccountID, 1,
	); err != nil {
		return err
	}

	oldDefault := ses.GetTxnCompileCtx().DefaultDatabase()
	defer func() {
		ses.GetTxnCompileCtx().SetDatabase(oldDefault)
	}()

	restoreReqCtx := installDataBranchCloneContext(execCtx, tree.NormalCloneLevelTable, "")
	defer restoreReqCtx()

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

	if bh, deferred, err = getBackExecutor(
		execCtx.reqCtx, ses, &BackgroundExecOption{forcePessimisticRC: true},
	); err != nil {
		return
	}

	defer func() {
		if deferred != nil {
			if failure := recover(); failure != nil {
				err = moerr.ConvertPanicError(execCtx.reqCtx, failure)
			}
			err = deferred(err)
		}
	}()

	restoreReqCtx := installDataBranchCloneContext(execCtx, tree.NormalCloneLevelDatabase, catalog.SystemDBTypeDataBranch)
	defer restoreReqCtx()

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

	privateWorkspace := deferred != nil && !ses.GetTxnHandler().InMultiStmtTransactionMode()
	if source, err = collectCloneDatabaseSource(execCtx.reqCtx, ses, bh, &stmt.CloneDatabase, privateWorkspace); err != nil {
		return
	}

	if authStats, err = authenticateDataBranchCreateDatabaseSourceTables(execCtx.reqCtx, ses, stmt, source); err != nil {
		stats.Add(&authStats)
		return
	}
	stats.Add(&authStats)

	targetAccountName := ses.GetTenantInfo().Tenant
	if stmt.ToAccountOpt != nil {
		targetAccountName = stmt.ToAccountOpt.AccountName.String()
	}
	if err = checkBranchQuotaForAccount(
		execCtx.reqCtx, ses, bh, targetAccountName, source.toAccountId, source.branchTableCount(),
	); err != nil {
		return
	}

	if receipts, err = handleCloneDatabaseWithSource(execCtx, ses, bh, &stmt.CloneDatabase, &source, privateWorkspace); err != nil {
		return
	}

	metadata := make([]*cloneReceipt, len(receipts))
	for i := range receipts {
		metadata[i] = &receipts[i]
	}
	if err = updateBranchMetaTable(execCtx.reqCtx, ses, bh, metadata...); err != nil {
		return
	}
	if err = createBranchProtectSnapshot(execCtx.reqCtx, ses, bh, metadata...); err != nil {
		return
	}

	return
}

// ExecCtx is reused across statements in one COM_QUERY. Clone-only context
// must not mark a following ordinary CREATE or retain clone-lock ownership.
func installDataBranchCloneContext(execCtx *ExecCtx, level tree.CloneLevelType, databaseType string) func() {
	previous := execCtx.reqCtx
	derived := context.WithValue(previous, tree.CloneLevelCtxKey{}, level)
	derived = context.WithValue(derived, dataBranchCloneLockCtxKey{}, true)
	derived = context.WithValue(derived, defines.DatTypKey{}, databaseType)
	execCtx.reqCtx = derived
	return func() { execCtx.reqCtx = previous }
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

func markBranchTablesDeleted(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	accId uint32,
	tableIDs []uint64,
) error {
	updateCtx := ctx
	if accId != sysAccountID {
		updateCtx = defines.AttachAccountId(updateCtx, sysAccountID)
	}

	for start := 0; start < len(tableIDs); start += dataBranchMetadataIDBatchSize {
		end := start + dataBranchMetadataIDBatchSize
		if end > len(tableIDs) {
			end = len(tableIDs)
		}

		var sqlBuilder strings.Builder
		sqlBuilder.Grow(128 + (end-start)*20)
		sqlBuilder.WriteString("update ")
		sqlBuilder.WriteString(catalog.MO_CATALOG)
		sqlBuilder.WriteByte('.')
		sqlBuilder.WriteString(catalog.MO_BRANCH_METADATA)
		sqlBuilder.WriteString(" set table_deleted = true where table_id in (")

		for i, id := range tableIDs[start:end] {
			if i > 0 {
				sqlBuilder.WriteByte(',')
			}
			sqlBuilder.WriteString(strconv.FormatUint(id, 10))
		}
		sqlBuilder.WriteString(")")

		updateRet, err := runSql(updateCtx, ses, bh, sqlBuilder.String(), nil, nil)
		if err != nil {
			return err
		}
		updateRet.Close()
	}

	return nil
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

	if bh, deferred, err = getBackExecutor(execCtx.reqCtx, ses); err != nil {
		return
	}

	defer func() {
		if deferred != nil {
			err = deferred(err)
		}
	}()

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

	if tblID, err = validateDataBranchDeleteTableTarget(execCtx.reqCtx, ses, bh, dbName, tblName); err != nil {
		return
	}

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
		if err = bh.Exec(execCtx.reqCtx, dropSQL); err != nil {
			return
		}
		bh.ClearExecResultSet()
	}

	if err = reclaimBranchSnapshotsWithBH(execCtx.reqCtx, ses, bh, accId, []uint64{tblID}); err != nil {
		return
	}
	if err = compactHistoricalAlterLineageWithBH(execCtx.reqCtx, bh, time.Now().UTC()); err != nil {
		return
	}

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

	if bh, deferred, err = getBackExecutor(execCtx.reqCtx, ses, &BackgroundExecOption{forcePessimisticRC: true}); err != nil {
		return
	}

	defer func() {
		if deferred != nil {
			err = deferred(err)
		}
	}()

	var (
		dbName   = stmt.DatabaseName
		accId    uint32
		tableIDs []uint64
	)

	if accId, err = defines.GetAccountId(execCtx.reqCtx); err != nil {
		return
	}

	ctx, err := lockDataBranchDeleteDatabaseTarget(execCtx.reqCtx, ses, bh, accId, dbName.String())
	if err != nil {
		return err
	}
	if tableIDs, err = validateDataBranchDeleteDatabaseTarget(ctx, ses, bh, dbName.String()); err != nil {
		return
	}

	{
		var dropRet executor.Result
		defer func() {
			dropRet.Close()
		}()

		dropSQL := fmt.Sprintf("drop database %s", quoteIdentifierForSQL(dbName.String()))
		if dropRet, err = runSql(ctx, ses, bh, dropSQL, nil, nil); err != nil {
			return
		}
	}

	if err = reclaimBranchSnapshotsWithBH(execCtx.reqCtx, ses, bh, accId, tableIDs); err != nil {
		return
	}
	if err = compactHistoricalAlterLineageWithBH(execCtx.reqCtx, bh, time.Now().UTC()); err != nil {
		return
	}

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

	// do not open another transaction,
	// if this already executed within a transaction.
	if bh, deferred, err = getBackExecutor(execCtx.reqCtx, ses); err != nil {
		return
	}

	defer func() {
		if deferred != nil {
			err = deferred(err)
		}
	}()

	var (
		ctx    context.Context
		cancel context.CancelFunc
	)

	ctx, cancel = context.WithCancel(execCtx.reqCtx)

	var (
		dagInfo   branchMetaInfo
		tblStuff  tableStuff
		copt      compositeOption
		ok        bool
		diffStmt  *tree.DataBranchDiff
		mergeStmt *tree.DataBranchMerge
		pickStmt  *tree.DataBranchPick
	)

	defer func() {
		cancel()
	}()

	if diffStmt, ok = stmt.(*tree.DataBranchDiff); !ok {
		if mergeStmt, ok = stmt.(*tree.DataBranchMerge); !ok {
			if pickStmt, ok = stmt.(*tree.DataBranchPick); !ok {
				return moerr.NewNotSupportedNoCtxf("data branch not supported: %v", stmt)
			}
		}
	}
	ctx = logtailreplay.WithCheckpointObjectReuse(ctx)
	catalogHistory := &branchCatalogHistory{
		dbLowerBounds: make(map[dbCreatedTimeLowerBoundKey]types.TS),
		tableCTS:      make(map[tableCreationCommitTSKey]types.TS),
	}
	ctx = context.WithValue(ctx, branchCatalogHistoryKey{}, catalogHistory)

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
	dag, err := constructBranchDAG(ctx, ses, bh)
	if err != nil {
		return err
	}
	protectRestoredPick := pickStmt != nil && (pickStmt.ConflictOpt == nil || pickStmt.ConflictOpt.Opt != tree.CONFLICT_ACCEPT)
	if dagInfo, err = decideLCABranchTSFromBranchDAG(
		ctx, ses, bh, tblStuff, dag, betweenFrom, protectRestoredPick,
	); err != nil {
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
		retBatCh    = make(chan batchWithKind, 10)
		stopCh      = make(chan struct{})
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

	emit = newEmitter(ctx, stopCh, retBatCh)
	stop = func() {
		stopOnce.Do(func() {
			close(stopCh)
		})
	}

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

	wg.Add(2)
	outputCh := retBatCh

	go func() {
		defer wg.Done()
		if diffStmt != nil {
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
		} else if pickStmt != nil {
			if err2 := pickMergeDiffs(
				ctx, cancel, ses, bh, pickStmt, dagInfo, tblStuff, outputCh,
			); err2 != nil {
				outputErr.Store(err2)
			}
		} else {
			if err2 := mergeDiffs(
				ctx, cancel, ses, bh, mergeStmt, dagInfo, tblStuff, outputCh,
			); err2 != nil {
				outputErr.Store(err2)
			}
		}
	}()

	if err = diffOnBase(
		ctx, ses, bh, wg, dagInfo, tblStuff, copt, emit, pkFilter, pickKeyHashmap,
		betweenFrom, betweenTo,
	); err != nil {
		// If the consumer cancelled the context (e.g., PICK conflict FAIL),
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

	if tblStuff.tarRel, tblStuff.baseRel, tblStuff.tarSnap, tblStuff.baseSnap, err = getRelations(
		ctx, ses, bh, srcTable, dstTable,
	); err != nil {
		return
	}

	tarTblDef = tblStuff.tarRel.GetTableDef(ctx)

	for _, col := range tarTblDef.Cols {
		if col.Name == catalog.Row_ID {
			continue
		}

		t := vector.ProtoTypeToType(col.Typ)

		tblStuff.def.colNames = append(tblStuff.def.colNames, col.Name)
		tblStuff.def.colTypes = append(tblStuff.def.colTypes, t)

		if catalog.IsUserVisibleColumn(col) {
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

// dataBranchPlannerTableDef returns a planner-owned copy of an endpoint's
// TableDef with legacy DECIMAL coercions repaired the way the resolvers and
// ALTER ... COPY repair them. The engine's TableDef is shared and is not
// modified.
func dataBranchPlannerTableDef(ctx context.Context, def *plan.TableDef) (*plan.TableDef, error) {
	owned := plan2.CloneTableDefForPlan(def, true)
	if err := plan2.MigrateLegacyCatalogTableDef(ctx, owned); err != nil {
		return nil, err
	}
	return owned, nil
}

func reconcileDataBranchEndpointSchema(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tables *tableStuff,
	dagInfo *branchMetaInfo,
) error {
	// Compare the definitions the planner uses. ALTER ... COPY persists the
	// migrated form of legacy DECIMAL coercions (#34559), while an endpoint
	// that was not rewritten still stores the original form. Both sides are
	// normalized on planner-owned copies, leaving engine metadata untouched.
	tarDef, err := dataBranchPlannerTableDef(ctx, tables.tarRel.GetTableDef(ctx))
	if err != nil {
		return err
	}
	baseDef, err := dataBranchPlannerTableDef(ctx, tables.baseRel.GetTableDef(ctx))
	if err != nil {
		return err
	}
	resolveBaseColumn := dataBranchEndpointColumnResolver(func(tarCol *plan.ColDef) *plan.ColDef {
		return catalog.FindLineageColumnByName(baseDef, tarCol)
	})

	if tables.tarRel.GetTableID(ctx) == tables.baseRel.GetTableID(ctx) {
		resolveBaseColumn = func(tarCol *plan.ColDef) *plan.ColDef {
			return dataBranchEndpointColumnDef(baseDef, tarCol)
		}
		// The LCA probe reads the table at the earlier of the two snapshots,
		// so it must use the column names visible there.
		tarSP, baseSP := tables.resolvedSnapshots(ses)
		baseAnchorsProbe := baseSP.LT(&tarSP)
		tables.def.lcaColNames = make([]string, len(tables.def.colNames))
		for _, tarCol := range tarDef.Cols {
			if tarCol.Name == catalog.Row_ID {
				continue
			}
			idx := dataBranchColumnIndexByName(tables.def.colNames, tarCol.Name)
			baseCol := resolveBaseColumn(tarCol)
			if idx < 0 || baseCol == nil {
				continue
			}
			tables.def.lcaColNames[idx] = tarCol.Name
			if baseAnchorsProbe {
				tables.def.lcaColNames[idx] = baseCol.Name
			}
		}
	} else if dagInfo.hasLCA() {
		tarSP, baseSP := tables.resolvedSnapshots(ses)
		tarDefs, tarLCAVisibleAt, err := dataBranchPathTableDefs(
			ctx, ses, bh, tables.tarRel, tarDef, tarSP,
			dagInfo.pathFromLCAToTar, dagInfo.pathFromLCAToTarTS,
		)
		if err != nil {
			return err
		}
		baseDefs, baseLCAVisibleAt, err := dataBranchPathTableDefs(
			ctx, ses, bh, tables.baseRel, baseDef, baseSP,
			dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS,
		)
		if err != nil {
			return err
		}
		// An endpoint opened at a named snapshot already proves that its
		// physical table was committed at that snapshot.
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
			if baseCol := endpointColumns[sqlcompat.ToLower(tarCol.Name)]; baseCol != nil {
				return baseCol
			}
			if !catalog.IsUserVisibleColumn(tarCol) {
				return catalog.FindLineageColumnByName(baseDef, tarCol)
			}
			return nil
		}
		// Each side names a column as its fork parent did. The probe reads
		// the LCA at the earlier anchor (lcaProbeSnapshots), so it uses that
		// side's names.
		tarLCAColNames := make([]string, len(tables.def.colNames))
		baseLCAColNames := make([]string, len(tables.def.colNames))
		for _, tarCol := range tarDef.Cols {
			if tarCol.Name == catalog.Row_ID {
				continue
			}
			idx := dataBranchColumnIndexByName(tables.def.colNames, tarCol.Name)
			if idx < 0 {
				continue
			}
			reaches, tarLCACol, tarForkCol, redefined := dataBranchColumnAtFork(
				tarDefs, dagInfo.pathFromLCAToTarLineageOnly, tarCol,
			)
			if !reaches || redefined || tarLCACol == nil {
				continue
			}
			tarLCAColNames[idx] = tarLCACol.Name
			if tarForkCol != nil {
				tarLCAColNames[idx] = tarForkCol.Name
			}
			// Keep the target's lineage name as a default when the base has no
			// lineage match.
			baseLCAColNames[idx] = tarLCAColNames[idx]
			if reaches, _, baseForkCol, redefined := dataBranchColumnAtFork(
				baseDefs, dagInfo.pathFromLCAToBaseLineageOnly, resolveBaseColumn(tarCol),
			); reaches && !redefined && baseForkCol != nil {
				baseLCAColNames[idx] = baseForkCol.Name
			}
		}
		tables.def.tarLCAColNames, tables.def.baseLCAColNames = tarLCAColNames, baseLCAColNames
		tarAnchor, baseAnchor, _ := dagInfo.lcaProbeAnchors(tarSP, baseSP)
		tables.def.lcaColNames = tarLCAColNames
		if baseAnchor.LT(&tarAnchor) {
			tables.def.lcaColNames = baseLCAColNames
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
	for _, tarCol := range tarDef.Cols {
		if tarCol.Name == catalog.Row_ID {
			continue
		}
		baseCol := resolveBaseColumn(tarCol)
		if baseCol == nil {
			continue
		}
		tarIdx := dataBranchColumnIndexByName(tables.def.colNames, tarCol.Name)
		if tarIdx >= 0 {
			tables.def.baseColNames[tarIdx] = baseCol.Name
		}
		for i, candidate := range baseDataCols {
			if sqlcompat.EqualFold(candidate.Name, baseCol.Name) {
				tables.def.baseColToTarIdx[i] = tarIdx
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
		if sqlcompat.EqualFold(colName, name) {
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
) (err error) {

	defer func() {
		wg.Done()
	}()

	var tarHandle []engine.ChangesHandle
	defer func() {
		closeDataBranchChangeHandles(tarHandle)
	}()

	if dagInfo.hasSharedCollectionHistory() {
		tarSp, baseSp := tblStuff.resolvedSnapshots(ses)
		lcaProbe := dagInfo.lcaProbeSnapshot(tarSp, baseSp)
		switch dagInfo.lcaTableId {
		case tblStuff.tarRel.GetTableID(ctx):
			tblStuff.lcaRel = tblStuff.tarRel
		case tblStuff.baseRel.GetTableID(ctx):
			tblStuff.lcaRel = tblStuff.baseRel
		default:
			lcaSnapshot := &plan2.Snapshot{
				Tenant: &plan.SnapshotTenant{TenantID: ses.GetAccountId()},
				TS:     &timestamp.Timestamp{PhysicalTime: lcaProbe.Physical()},
			}
			if tblStuff.lcaRel, err = getRelationById(
				ctx, ses, bh, dagInfo.lcaTableId, lcaSnapshot); err != nil {
				historicalErr := err
				endpointCTS, ctsErr := getTablesCreationCommitTS(
					ctx, ses, tblStuff.tarRel, tblStuff.baseRel,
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
					tblStuff.lcaRel, tblStuff.lcaStart, zeroHistory, err =
						resolveSameTransactionDataBranchRelation(
							ctx, ses, bh, dagInfo.lcaTableId, lcaProbe,
							endpointCreationTS, historicalErr,
						)
					if err != nil {
						return
					}
					if !zeroHistory {
						tblStuff.lcaHasZeroHistory = false
						break
					}
					tblStuff.lcaHasZeroHistory = true
				}
			}
		}
		if !tblStuff.lcaHasZeroHistory && tblStuff.tarRel.GetTableID(ctx) != tblStuff.baseRel.GetTableID(ctx) {
			if tblStuff.lcaStart.IsEmpty() {
				lcaCTS, ctsErr := getTablesCreationCommitTS(
					ctx, ses, tblStuff.lcaRel, tblStuff.lcaRel,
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
		ctx, ses, bh, &tblStuff, &dagInfo, pkFilter, betweenFrom, betweenTo,
	); err != nil {
		return
	}

	return hashDiff(
		ctx, ses, bh, tblStuff, dagInfo,
		copt, emit, tarHandle, openBase, pickKeyHashmap,
	)
}

type dataBranchChangeOpener func(context.Context) ([]engine.ChangesHandle, error)

func closeDataBranchChangeHandles(handles []engine.ChangesHandle) {
	for _, h := range handles {
		if h != nil {
			_ = h.Close()
		}
	}
}

func isSchemaEquivalent(leftDef, rightDef *plan.TableDef) bool {
	if len(leftDef.Cols) != len(rightDef.Cols) {
		return false
	}
	for i := range leftDef.Cols {
		if leftDef.Cols[i].ColId != rightDef.Cols[i].ColId ||
			!isDataBranchLogicalTypeEquivalent(leftDef.Cols[i].Typ, rightDef.Cols[i].Typ) ||
			leftDef.Cols[i].ClusterBy != rightDef.Cols[i].ClusterBy ||
			leftDef.Cols[i].Primary != rightDef.Cols[i].Primary ||
			leftDef.Cols[i].Seqnum != rightDef.Cols[i].Seqnum ||
			leftDef.Cols[i].NotNull != rightDef.Cols[i].NotNull ||
			!dataBranchGeneratedColumnsEqual(
				leftDef.Cols[i].GeneratedCol, rightDef.Cols[i].GeneratedCol,
			) {
			return false
		}
	}
	return true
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
			tarCol := catalog.FindColumnByName(tarDef, tarNames[i])
			if tarCol == nil {
				compatible = false
				break
			}
			baseCol := resolveBaseColumn(tarCol)
			if baseCol == nil || !sqlcompat.EqualFold(baseCol.Name, baseNames[i]) {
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
		plan2.ColumnStorageScalesEqual(&left, &right) &&
		left.EnumCollation == right.EnumCollation &&
		types.EnumMembersEqual(left.Enumvalues, left.EnumEncoding, right.Enumvalues, right.EnumEncoding) &&
		left.AutoIncr == right.AutoIncr &&
		left.NotNullable == right.NotNullable
}

type dataBranchEndpointColumnResolver func(*plan.ColDef) *plan.ColDef

func checkSchemaCompatibility(tarDef, baseDef *plan.TableDef) (commonIdxes, commonVisibleIdxes, tarOnlyIdxes []int, err error) {
	return checkSchemaCompatibilityWithResolver(
		tarDef, baseDef,
		func(tarCol *plan.ColDef) *plan.ColDef {
			return catalog.FindLineageColumnByName(baseDef, tarCol)
		},
	)
}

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
		if col.Name == catalog.Row_ID {
			continue
		}
		name := sqlcompat.ToLower(col.Name)
		if catalog.IsUserVisibleColumn(col) {
			baseVisibleColMap[name] = col
		}
	}

	commonColNameSet := make(map[string]bool)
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

		name := sqlcompat.ToLower(tarCol.Name)
		baseCol := resolveBaseColumn(tarCol)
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
				commonColNameSet[name] = true
				commonColNameSet[sqlcompat.ToLower(baseCol.Name)] = true
				if catalog.IsUserVisibleColumn(tarCol) {
					commonVisibleIdxes = append(commonVisibleIdxes, dataIdx)
				}
				delete(baseVisibleColMap, sqlcompat.ToLower(baseCol.Name))
			} else {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: column '%s' exists in both schemas but has different types (target: %d, base: %d)",
					tarCol.Name, tarCol.Typ.Id, baseCol.Typ.Id,
				)
				return
			}
		} else {
			if catalog.IsUserVisibleColumn(tarCol) {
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
			if !commonColNameSet[sqlcompat.ToLower(pkName)] {
				err = moerr.NewInternalErrorNoCtxf(
					"schema compatibility check: composite primary key column '%s' is not present in common columns",
					pkName,
				)
				return
			}
		}
	} else {
		pkName := baseDef.Pkey.PkeyColName
		if !commonColNameSet[sqlcompat.ToLower(pkName)] {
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
	return left.Scale == right.Scale && isDataBranchStorageTypeEquivalent(left, right)
}

func isDataBranchStorageTypeEquivalent(left, right plan.Type) bool {
	return left.Width == right.Width &&
		plan2.ColumnStorageScalesEqual(&left, &right) &&
		left.EnumCollation == right.EnumCollation &&
		types.EnumMembersEqual(left.Enumvalues, left.EnumEncoding, right.Enumvalues, right.EnumEncoding) &&
		left.NotNullable == right.NotNullable &&
		left.AutoIncr == right.AutoIncr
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
	err error,
) {

	var (
		tarDB  engine.Database
		baseDB engine.Database

		tarDBName   string
		baseDBName  string
		tarTblName  string
		baseTblName string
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
	)

	eng := ses.proc.GetSessionInfo().StorageEngine
	if tarDB, err = eng.Database(ctx, tarDBName, txnOpA); err != nil {
		logutil.Error(
			"DataBranch-GetRelations-TargetDB-Error",
			zap.String("target-db", tarDBName),
			zap.String("target-table", tarTblName),
			zap.String("target-snapshot-ts", tarSnapStr),
			zap.String("target-txn", txnOpA.Txn().DebugString()),
			zap.Error(err),
		)
		return
	}

	if tarRel, err = tarDB.Relation(ctx, tarTblName, nil); err != nil {
		logutil.Error(
			"DataBranch-GetRelations-TargetTable-Error",
			zap.String("target-db", tarDBName),
			zap.String("target-table", tarTblName),
			zap.String("target-snapshot-ts", tarSnapStr),
			zap.Error(err),
		)
		return
	}

	if baseDB, err = eng.Database(ctx, baseDBName, txnOpB); err != nil {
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

	if baseRel, err = baseDB.Relation(ctx, baseTblName, nil); err != nil {
		logutil.Error(
			"DataBranch-GetRelations-BaseTable-Error",
			zap.String("base-db", baseDBName),
			zap.String("base-table", baseTblName),
			zap.String("base-snapshot-ts", baseSnapStr),
			zap.Error(err),
		)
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

func constructChangeHandle(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	tables *tableStuff,
	branchInfo *branchMetaInfo,
	pkFilter *engine.PKFilter,
	betweenFrom, betweenTo *types.TS,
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
		ctx, ses, bh, *tables, branchInfo,
	); err != nil {
		return
	}
	tarSnapshot, baseSnapshot := tables.resolvedSnapshots(ses)

	// BETWEEN SNAPSHOT: intersect the target collect range with [betweenFrom.Next(), betweenTo].
	// This narrows the time window on the source side so only changes within the
	// snapshot range are collected.  The base (destination) side is not narrowed.
	if betweenFrom != nil && betweenTo != nil {
		bFrom := betweenFrom.Next()
		bTo := *betweenTo
		j := 0
		boundaries := make([]engine.Relation, 0, len(tarRange.rel))
		for i := range tarRange.rel {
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
				tarRange.from[j] = f
				tarRange.end[j] = e
				tarRange.rel[j] = tarRange.rel[i]
				boundaries = append(boundaries, startBoundary)
				j++
			}
		}
		tarRange.from = tarRange.from[:j]
		tarRange.end = tarRange.end[:j]
		tarRange.rel = tarRange.rel[:j]
		tarRange.startBoundaryRel = boundaries
	}
	if branchInfo.restoredPick != nil && branchInfo.restoredPick.applySourceDelta && len(tarRange.rel) > 0 {
		tables.pickSourceBefore = pickSourceBefore{
			relation: tarRange.rel[0],
			at:       tarRange.from[0].Prev(),
			end:      tarRange.end[0],
			path:     branchInfo.restoredPick.source,
		}
	}
	tarHydrationRel := tables.tarRel
	tarHydrationSnapshot := tarSnapshot
	if betweenTo != nil && betweenTo.LT(&tarHydrationSnapshot) && len(tarRange.rel) > 0 {
		// PICK BETWEEN observes the target as of betweenTo, not as of the
		// statement's later endpoint snapshot. The last surviving range is the
		// physical generation that was active at that boundary.
		tarHydrationRel = tarRange.rel[len(tarRange.rel)-1]
		tarHydrationSnapshot = *betweenTo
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
		var (
			sourceMapping   []int
			needsProjection bool
		)
		if tarRange.rel[i].GetTableID(ctx) != tables.tarRel.GetTableID(ctx) {
			if sourceMapping, err = dataBranchSourceColToTargetIdx(
				tarRange.rel[i].GetTableDef(ctx), targetDef, tables.def.colNames,
				tables.def.tarOnlyIdxes,
			); err != nil {
				return
			}
			needsProjection = dataBranchNeedsHistoricalProjection(
				sourceMapping, len(tables.def.colNames),
			)
		}
		collectCtx := ctx
		if startBoundary := tarRange.startBoundary(i); startBoundary != nil {
			collectCtx = engine.WithVisibleStateStartRelation(
				collectCtx, startBoundary,
			)
		}
		if handle, err = collectFn(
			collectCtx,
			tarRange.rel[i],
			tarRange.from[i],
			tarRange.end[i],
			ses.proc.Mp(),
		); err != nil {
			return
		}
		logutil.Info("DataBranch-CollectChanges-Open",
			zap.String("side", "target"),
			zap.Uint64("table-id", tarRange.rel[i].GetTableID(ctx)),
			zap.String("from", tarRange.from[i].ToString()),
			zap.String("to", tarRange.end[i].ToString()),
			zap.Bool("has-handle", handle != nil),
			zap.Duration("duration", time.Since(collectStart)),
		)

		if handle != nil {
			if needsProjection {
				handle = &historicalDataBranchChangesHandle{
					inner:            handle,
					sourceMapping:    sourceMapping,
					tblStuff:         *tables,
					ses:              ses,
					endpointRel:      tarHydrationRel,
					endpointSnapshot: tarHydrationSnapshot,
					hydrate: tarRange.rel[i].GetTableID(ctx) !=
						tarHydrationRel.GetTableID(ctx),
				}
			}
			tarHandle = append(tarHandle, handle)
		}
	}

	// A MERGE can derive its destination scope from the source delta before
	// opening the destination, which may reconstruct historical snapshots.
	openBase = func(ctx context.Context) (handles []engine.ChangesHandle, err error) {
		ctx = engine.WithVisibleStateRecoveryResources(ctx, resources)
		for i := range baseRange.rel {
			collectStart := time.Now()
			var (
				sourceMapping   []int
				needsProjection bool
			)
			if baseRange.rel[i].GetTableID(ctx) != tables.baseRel.GetTableID(ctx) {
				if sourceMapping, err = dataBranchSourceColToTargetIdx(
					baseRange.rel[i].GetTableDef(ctx), targetDef, tables.def.colNames,
					tables.def.tarOnlyIdxes,
				); err != nil {
					return
				}
				needsProjection = dataBranchNeedsHistoricalProjection(
					sourceMapping, len(tables.def.colNames),
				)
			}
			collectCtx := ctx
			if startBoundary := baseRange.startBoundary(i); startBoundary != nil {
				collectCtx = engine.WithVisibleStateStartRelation(collectCtx, startBoundary)
			}
			handle, err := collectFn(
				collectCtx, baseRange.rel[i], baseRange.from[i], baseRange.end[i], ses.proc.Mp(),
			)
			if err != nil {
				return handles, err
			}
			logutil.Info("DataBranch-CollectChanges-Open",
				zap.String("side", "base"),
				zap.Uint64("table-id", baseRange.rel[i].GetTableID(ctx)),
				zap.String("from", baseRange.from[i].ToString()),
				zap.String("to", baseRange.end[i].ToString()),
				zap.Bool("has-handle", handle != nil),
				zap.Duration("duration", time.Since(collectStart)),
			)
			if handle == nil {
				continue
			}
			if needsProjection {
				handle = &historicalDataBranchChangesHandle{
					inner:            handle,
					sourceMapping:    sourceMapping,
					tblStuff:         *tables,
					ses:              ses,
					endpointRel:      tables.baseRel,
					endpointSnapshot: baseSnapshot,
					hydrate:          baseRange.rel[i].GetTableID(ctx) != tables.baseRel.GetTableID(ctx),
				}
			}
			handles = append(handles, handle)
		}
		return
	}

	return
}

// dataBranchPathTableDefs returns the schema at each lineage edge and the
// snapshot where the first ancestor was opened with its physical ID.
func dataBranchPathTableDefs(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	endpointRel engine.Relation,
	endpointDef *plan.TableDef,
	endpointSP types.TS,
	path []uint64,
	pathTS []types.TS,
) (defs []*plan.TableDef, ancestorVisibleAt types.TS, err error) {
	if len(path) == 0 || len(path) != len(pathTS) {
		return nil, types.TS{}, moerr.NewInternalErrorNoCtx("data branch: invalid schema lineage path")
	}
	defs = make([]*plan.TableDef, len(path))
	childRel, childSnapshot := endpointRel, endpointSP
	var childCreation types.TS
	for i := len(path) - 1; i >= 0; i-- {
		nodeID := path[i]
		if i == len(path)-1 {
			defs[i] = endpointDef
			continue
		}
		snapshotTS := dataBranchCollectRelationSnapshot(endpointSP, pathTS[i+1], false)
		snapshot := snapshotTS.ToTimestamp()
		rel, err := getRelationById(
			ctx, ses, bh, nodeID, &plan.Snapshot{
				Tenant: &plan.SnapshotTenant{TenantID: ses.GetAccountId()},
				TS:     &snapshot,
			},
		)
		var nodeCreation types.TS
		if err != nil {
			historicalErr := err
			if childCreation.IsEmpty() {
				cts, ctsErr := getTablesCreationCommitTS(
					ctx, ses, childRel, childRel,
					[]types.TS{childSnapshot, childSnapshot},
				)
				if ctsErr != nil || len(cts) == 0 {
					return nil, types.TS{}, historicalErr
				}
				childCreation = cts[0]
			}
			var zeroHistory bool
			rel, nodeCreation, zeroHistory, err = resolveSameTransactionDataBranchRelation(
				ctx, ses, bh, nodeID, pathTS[i+1], childCreation, historicalErr,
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
			if nodeCreation.GT(&snapshotTS) {
				snapshotTS = nodeCreation
			}
		} else if i == 0 && rel.GetTableID(ctx) == nodeID {
			// getRelationById opens an independent snapshot workspace.
			// A same-transaction recovery above cannot prove visibility here.
			ancestorVisibleAt = snapshotTS
		}
		childRel, childSnapshot, childCreation = rel, snapshotTS, nodeCreation
		defs[i] = rel.GetTableDef(ctx)
	}
	return defs, ancestorVisibleAt, nil
}

func resolveSameTransactionDataBranchRelation(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	nodeID uint64,
	nodeSnapshot types.TS,
	endpointCTS types.TS,
	historicalErr error,
) (rel engine.Relation, nodeCTS types.TS, zeroHistory bool, err error) {
	history, _ := ctx.Value(branchCatalogHistoryKey{}).(*branchCatalogHistory)
	var provenCreation types.TS
	if history != nil {
		provenCreation = history.creationFromVisibility[nodeID]
	}

	openAt := func(snap types.TS) (engine.Relation, error) {
		ts := snap.ToTimestamp()
		return getRelationById(ctx, ses, bh, nodeID, &plan2.Snapshot{
			Tenant: &plan.SnapshotTenant{TenantID: ses.GetAccountId()},
			TS:     &ts,
		})
	}
	if provenCreation.GT(&nodeSnapshot) && provenCreation.LE(&endpointCTS) {
		rel, err = openAt(provenCreation)
		if err != nil {
			return nil, types.TS{}, false, err
		}
		return rel, provenCreation, false, nil
	}

	rel, err = openAt(endpointCTS)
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
	if isMissingDataBranchRelationByID(historicalErr) && nodeSnapshot.LT(&endpointCTS) {
		// If the same physical table becomes visible exactly at this commit,
		// the commit is its creation boundary even if the original catalog
		// row is no longer available to a snapshot reader.
		beforeCommit := endpointCTS.Prev()
		beforeErr := historicalErr
		if beforeCommit != nodeSnapshot {
			_, beforeErr = openAt(beforeCommit)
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
			return rel, endpointCTS, false, nil
		}
	}

	ctsList, ctsErr := getTablesCreationCommitTS(
		ctx, ses, rel, rel, []types.TS{endpointCTS, endpointCTS},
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

// dataBranchColumnAtFork follows endpointCol back to the LCA and also returns
// the column as named in the parent the endpoint first forked from.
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
		previous := catalog.FindColumnByName(pathDefs[i], current.Name)
		if previous == nil && !lineageOnly[i+1] {
			// An in-place rename on an ordinary clone edge can keep OriginName,
			// which links the descendant name back to its ancestor column.
			previous = catalog.FindLineageColumnByName(pathDefs[i], current)
		}
		if previous == nil {
			// COPY ALTER may not retain OriginName, but a pure rename preserves
			// the stable physical identity for the whole visible schema. COPY
			// ALTER coordinates are table-local, so a partial identity match is
			// not sufficient: ADD/reorder can reuse another column's old pair.
			previous = catalog.FindRenamedLineageColumn(
				pathDefs[i], pathDefs[i+1], current,
			)
		}
		if previous == nil {
			for j := i - 1; j >= 0; j-- {
				if catalog.FindLineageColumnByName(pathDefs[j], endpointCol) != nil {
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

func dataBranchLCASchemaContainsColumn(lcaDef *plan.TableDef, col *plan.ColDef) bool {
	if lcaDef == nil || col == nil {
		return false
	}
	if catalog.FindColumnByName(lcaDef, col.Name) != nil {
		return true
	}
	originName := col.GetOriginCaseName()
	return !sqlcompat.EqualFold(originName, col.Name) &&
		catalog.FindColumnByName(lcaDef, originName) != nil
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
	for _, tarCol := range tarEndpoint.Cols {
		if !catalog.IsUserVisibleColumn(tarCol) {
			continue
		}
		tarReachesLCA, tarLCACol, tarRedefined := dataBranchColumnReachesLCA(
			tarDefs, tarLineageOnly, tarCol,
		)
		baseCol := catalog.FindLineageColumnByName(baseEndpoint, tarCol)
		if baseCol == nil && tarReachesLCA && !tarRedefined {
			// A rename without OriginName can only be proved by both endpoint
			// columns reaching the same logical LCA column. Endpoint-local
			// ColId/Seqnum values alone are insufficient because sibling ALTERs
			// and hidden columns can independently reuse them.
			for _, candidate := range baseEndpoint.Cols {
				if !catalog.IsUserVisibleColumn(candidate) {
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
		if baseCol == nil || !catalog.IsUserVisibleColumn(baseCol) {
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
		endpointColumns[sqlcompat.ToLower(tarCol.Name)] = baseCol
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
				from: []types.TS{tarSp.Next()},
				end:  []types.TS{baseSp},
				rel:  []engine.Relation{tables.baseRel},
			}
		} else {
			tarCollectRange = collectRange{
				from: []types.TS{baseSp.Next()},
				end:  []types.TS{tarSp},
				rel:  []engine.Relation{tables.tarRel},
			}
			// base collect nothing
		}
		return
	}

	sharedHistory := dagInfo.hasSharedCollectionHistory()
	source := branchCollectPath{dagInfo.pathFromLCAToTar, dagInfo.pathFromLCAToTarTS,
		dagInfo.pathFromLCAToTarLineageOnly, dagInfo.tarPathStartsAtFork}
	destination := branchCollectPath{dagInfo.pathFromLCAToBase, dagInfo.pathFromLCAToBaseTS,
		dagInfo.pathFromLCAToBaseLineageOnly, false}
	if restored := dagInfo.restoredPick; restored != nil {
		source, destination = restored.source, restored.destination
		tables.lcaStart = types.TS{}
	}

	explicitTxn := ses.GetTxnHandler().InMultiStmtTransactionMode()
	resolveEndpoint := func(rel engine.Relation, tableID uint64, snap types.TS, path []uint64, startsAtFork bool) (types.TS, error) {
		// An explicit transaction can see uncommitted catalog writes. Check its
		// endpoints before CollectChanges reads their committed history.
		if !explicitTxn && !sharedHistory && len(path) == 1 && !startsAtFork {
			// An unpruned root reads from the beginning of its physical history.
			return types.TS{}, nil
		}
		// The resolved LCA boundary also bounds changes for the endpoint
		// that is the same physical table.
		if tableID == dagInfo.lcaTableId && !tables.lcaStart.IsEmpty() && tables.lcaStart.LE(&snap) {
			return tables.lcaStart, nil
		}
		timestamps, err := getTablesCreationCommitTS(ctx, ses, rel, rel, []types.TS{snap, snap})
		if err != nil {
			return types.TS{}, err
		}
		return timestamps[0], nil
	}

	tarCTS, err := resolveEndpoint(tables.tarRel, tarTableID, tarSp, source.ids, source.startAtFork)
	if err != nil {
		return
	}
	baseCTS, err := resolveEndpoint(tables.baseRel, baseTableID, baseSp, destination.ids, destination.startAtFork)
	if err != nil {
		return
	}

	// Start at each side's retained history when their LCA cannot anchor
	// data collection. Whole-history roots include their initial rows.
	if !sharedHistory {
		if tarCollectRange, _, err = buildSideCollectRange(
			ctx, ses, bh, tables, tarSp, tarCTS,
			source.ids, source.times, nil, nil, types.TS{}, true, source.startAtFork,
		); err != nil {
			return
		}
		if baseCollectRange, _, err = buildSideCollectRange(
			ctx, ses, bh, tables, baseSp, baseCTS,
			destination.ids, destination.times, nil, nil, types.TS{}, true, destination.startAtFork,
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
	// (= "now"); since baseSP > t1.CloneTS, the clamp makes the
	// target's LCA window empty. Conversely for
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
		ctx, ses, bh, tables.tarRel, tables.tarRel.GetTableDef(ctx), tarSp, tarPath, tarPathTS,
	)
	if err != nil {
		return tarCollectRange, baseCollectRange, err
	}
	baseDefs, _, err := dataBranchPathTableDefs(
		ctx, ses, bh, tables.baseRel, tables.baseRel.GetTableDef(ctx), baseSp, basePath, basePathTS,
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
		ctx, ses, bh, tables, tarSp, tarCTS,
		tarPath, tarPathTS, basePathTS, dagInfo.pathFromLCAToBaseLineageOnly, baseSp, false, false,
	); err != nil {
		return
	}
	if baseCollectRange, baseHasZeroHistory, err = buildSideCollectRange(
		ctx, ses, bh, tables, baseSp, baseCTS,
		basePath, basePathTS, tarPathTS, dagInfo.pathFromLCAToTarLineageOnly, tarSp, false, false,
	); err != nil {
		return
	}
	if tarHasZeroHistory || baseHasZeroHistory {
		// An intermediate created and dropped in one transaction has no
		// committed relation history to walk. The child creation commit still
		// materializes that intermediate's complete state, including writes made
		// before the clone. Compare both endpoint histories directly so inherited
		// rows cancel while those writes remain visible in the diff.
		tarCollectRange = collectRange{
			from: []types.TS{types.MinTs()},
			end:  []types.TS{tarSp},
			rel:  []engine.Relation{tables.tarRel},
		}
		baseCollectRange = collectRange{
			from: []types.TS{types.MinTs()},
			end:  []types.TS{baseSp},
			rel:  []engine.Relation{tables.baseRel},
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
	endpointSP types.TS,
	endpointCTS types.TS,
	selfPath []uint64,
	selfPathTS []types.TS,
	otherPathTS []types.TS,
	otherPathLineageOnly []bool,
	otherSP types.TS,
	wholeHistory bool,
	firstIsFork bool,
) (cr collectRange, hasZeroHistory bool, err error) {

	endpointID := selfPath[len(selfPath)-1]
	var previousRel engine.Relation
	for i, nodeID := range selfPath {
		var (
			rel             engine.Relation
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
		} else if i == len(selfPath)-1 && nodeID == tables.baseRel.GetTableID(ctx) {
			rel = tables.baseRel
		} else {
			snapshot := relationSnapshot.ToTimestamp()
			if rel, err = getRelationById(
				ctx, ses, bh, nodeID, &plan2.Snapshot{
					Tenant: &plan.SnapshotTenant{TenantID: ses.GetAccountId()},
					TS:     &snapshot,
				},
			); err != nil {
				historicalErr := err
				rel, nodeCTS, hasZeroHistory, err = resolveSameTransactionDataBranchRelation(
					ctx, ses, bh, nodeID, relationSnapshot, endpointCTS, historicalErr,
				)
				if err != nil || hasZeroHistory {
					return
				}
				nodeCTSResolved = true
			}
		}

		// Start at creation only when the prefix materialized by a clone
		// must be excluded. A whole-history root has no such prefix.
		switch {
		case wholeHistory && i == 0 && !firstIsFork:
			windowFrom = types.MinTs()
		case i == 0 && !tables.lcaStart.IsEmpty():
			windowFrom = tables.lcaStart.Next()
		case nodeID == endpointID:
			windowFrom = endpointCTS.Next()
		case nodeCTSResolved:
			windowFrom = nodeCTS.Next()
		default:
			ctsList, err2 := getTablesCreationCommitTS(
				ctx, ses, rel, rel,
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
			windowFrom = ctsList[0].Next()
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

		if windowFrom.GT(&windowEnd) {
			previousRel = rel
			continue
		}
		cr.rel = append(cr.rel, rel)
		cr.from = append(cr.from, windowFrom)
		cr.end = append(cr.end, windowEnd)
		cr.startBoundaryRel = append(cr.startBoundaryRel, previousRel)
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
	tar engine.Relation,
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

	resolve := func(targetRel engine.Relation, snap types.TS) (types.TS, error) {
		totalStart := time.Now()
		tableID := targetRel.GetTableID(ctx)
		if history != nil {
			if ts, ok := history.creationFromVisibility[tableID]; ok {
				return ts, nil
			}
			creation, err := history.lineageCreationCommit(ctx, ses, tableID, snap, txnSnap)
			if err != nil {
				return types.TS{}, err
			}
			if !creation.ts.IsEmpty() {
				logutil.Info("DataBranch-TableCTS-Resolve-Done",
					zap.Uint64("table-id", tableID),
					zap.String("snapshot", snap.ToString()),
					zap.String("path", creation.source),
					zap.String("commit-ts", creation.ts.ToString()),
					zap.Duration("total-cost", time.Since(totalStart)),
				)
				return creation.ts, nil
			}
		}
		lowerBound, err := getDatabaseCreatedTimeLowerBound(
			ctx, ses, targetRel, snap, dbLowerBounds,
		)
		if err != nil {
			return types.TS{}, err
		}

		key := tableCreationCommitTSKey{
			accountID:  ses.GetAccountId(),
			tableID:    tableID,
			database:   targetRel.GetTableDef(ctx).DbName,
			table:      targetRel.GetTableName(),
			snapshot:   snap,
			lowerBound: lowerBound,
		}
		if ts, ok := tableCTS[key]; ok {
			return ts, nil
		}

		readerStart := time.Now()
		catalogKey := packMoTablesCPKey(key.accountID, key.database, key.table)
		ts, original, readerErr := readTableCatalogCommitTS(ctx, ses, tableID, snap, catalogKey)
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
			ctx, ses, tableID, snap, lowerBound, packMoDatabaseCPKey(key.accountID, key.database), history != nil, false,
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
		ts, _, readerErr = readTableCatalogCommitTS(ctx, ses, tableID, snap, nil)
		readerCost += time.Since(readerStart)
		if readerErr == nil && !ts.IsEmpty() {
			return finish(ts, "ReaderFallback")
		}

		// A parent created in the same transaction as its branch has no row
		// at the pre-commit fork timestamp. Its later creation timestamp
		// makes the inherited parent window empty.
		if snap.LT(&txnSnap) {
			readerStart = time.Now()
			currentTS, _, currentErr := readTableCatalogCommitTS(ctx, ses, tableID, txnSnap, nil)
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

	tarSnap, baseSnap := snapFor(0), snapFor(1)
	tarCTS, err := resolve(tar, tarSnap)
	if err != nil {
		return nil, err
	}
	if tarSnap == baseSnap && tar.GetTableID(ctx) == base.GetTableID(ctx) {
		return []types.TS{tarCTS, tarCTS}, nil
	}
	baseCTS, err := resolve(base, baseSnap)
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
	paths := [][]uint64{branch.pathFromLCAToTar, branch.pathFromLCAToBase}
	if restored := branch.restoredPick; restored != nil {
		paths = append(paths, restored.source.ids, restored.destination.ids)
	}
	for _, path := range paths {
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
	idVec := vector.NewVec(types.T_uint64.ToType())
	defer idVec.Free(mp)
	if err := vector.AppendFixedList(idVec, ids, nil, mp); err != nil {
		return err
	}
	filter := readutil.ConstructInExpr(sysCtx, "table_id", idVec)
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
	names := vector.NewVec(types.T_varchar.ToType())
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
	filter := readutil.ConstructInExpr(ctx, "sname", names)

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
	targetRel engine.Relation,
	snapshotTS types.TS,
	cache map[dbCreatedTimeLowerBoundKey]types.TS,
) (types.TS, error) {
	if targetRel == nil {
		return types.TS{}, moerr.NewInternalErrorNoCtx(
			"getDatabaseCreatedTimeLowerBound: missing target relation",
		)
	}
	targetDef := targetRel.GetTableDef(ctx)
	if targetDef == nil || targetDef.DbName == "" {
		return types.TS{}, moerr.NewInternalErrorNoCtx(
			"getDatabaseCreatedTimeLowerBound: missing target database name",
		)
	}
	accountID := ses.GetAccountId()
	databaseID := targetRel.GetDBID(ctx)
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
		ctx, ses, accountID, databaseID, targetDef.DbName, snapshotTS,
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
	filterVec := vector.NewVec(types.T_varchar.ToType())
	defer filterVec.Free(mp)
	if err := vector.AppendBytes(filterVec, cpKey, false, mp); err != nil {
		return types.TS{}, err
	}

	attrs := []string{catalog.SystemDBAttr_ID, catalog.SystemDBAttr_CreateAt}
	colTypes := []types.Type{types.T_uint64.ToType(), types.T_timestamp.ToType()}
	filterExpr := readutil.ConstructInExpr(ctx, catalog.SystemDBAttr_CPKey, filterVec)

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
		filterVec := vector.NewVec(types.T_varchar.ToType())
		defer filterVec.Free(mp)
		if err := vector.AppendBytes(filterVec, catalogKey, false, mp); err != nil {
			return types.TS{}, false, err
		}
		filterExpr = readutil.ConstructInExpr(ctx, catalog.SystemRelAttr_CPKey, filterVec)
	} else {
		filterVec := vector.NewVec(types.T_uint64.ToType())
		defer filterVec.Free(mp)
		if err := vector.AppendFixed(filterVec, tableID, false, mp); err != nil {
			return types.TS{}, false, err
		}
		filterExpr = readutil.ConstructInExpr(ctx, catalog.SystemRelAttr_ID, filterVec)
	}

	attrs := []string{catalog.SystemRelAttr_ID, objectio.DefaultCommitTS_Attr, catalog.SystemRelAttr_Version}
	colTypes := []types.Type{types.T_uint64.ToType(), types.T_TS.ToType(), types.T_uint32.ToType()}

	found := false
	err = scanSnapshotRelationByID(
		ctx, "table-creation-commit-ts", ses,
		catalog.MO_TABLES_ID, snapshotTS,
		attrs, colTypes, filterExpr, 1,
		func(bat *batch.Batch) error {
			ids := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[0])
			cts := vector.MustFixedColWithTypeCheck[types.TS](bat.Vecs[1])
			versions := vector.MustFixedColWithTypeCheck[uint32](bat.Vecs[2])

			for i, id := range ids {
				if id != tableID || bat.Vecs[1].IsNull(uint64(i)) {
					continue
				}
				if !found || cts[i].LT(&ts) {
					ts = cts[i]
					original = !bat.Vecs[2].IsNull(uint64(i)) && versions[i] == 0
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
	ses *Session,
	tableID uint64,
	snapshotTS types.TS,
	lowerBound types.TS,
	databaseKey []byte,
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

		ids := vector.MustFixedColWithTypeCheck[uint64](data.Vecs[relIDIdx])
		cts := vector.MustFixedColWithTypeCheck[types.TS](data.Vecs[commitTSIdx])
		for i, id := range ids {
			if id != tableID || data.Vecs[commitTSIdx].IsNull(uint64(i)) {
				continue
			}
			if requireOriginal {
				const versionIndex = catalog.MO_TABLES_VERSION_IDX
				if versionIndex >= len(data.Vecs) || data.Vecs[versionIndex].IsNull(uint64(i)) ||
					vector.GetFixedAtWithTypeCheck[uint32](data.Vecs[versionIndex], i) != 0 {
					continue
				}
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
// in a CollectChanges data batch.  Named attrs are tried first; when
// absent (aobj path), positional access is used.
func locateColumnsInChangeBatch(data *batch.Batch) (relIDIdx, commitTSIdx int) {
	relIDIdx, commitTSIdx = -1, -1
	for i, attr := range data.Attrs {
		switch attr {
		case catalog.SystemRelAttr_ID:
			relIDIdx = i
		case objectio.DefaultCommitTS_Attr:
			commitTSIdx = i
		}
	}
	if relIDIdx < 0 || commitTSIdx < 0 {
		// aobj batches lack Attrs; use positional access:
		// rel_id at MO_TABLES_REL_ID_IDX, commit_ts at last vector.
		relIDIdx = catalog.MO_TABLES_REL_ID_IDX
		commitTSIdx = len(data.Vecs) - 1
	}
	return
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
	betweenFrom *types.TS,
	protectRestoredPick bool,
) (
	branchInfo branchMetaInfo,
	err error,
) {

	tarTableID := tblStuff.tarRel.GetTableID(ctx)
	baseTableID := tblStuff.baseRel.GetTableID(ctx)

	lcaTableID, _, _, hasLCA := dag.FindLCA(tarTableID, baseTableID)
	var sourceBoundary, targetBoundary uint64
	if betweenFrom != nil && tarTableID != baseTableID {
		sourceBoundary, targetBoundary, err = checkRestoredPickHistory(
			ctx, ses, bh, dag, tblStuff.tarRel, tblStuff.baseRel, lcaTableID, *betweenFrom, protectRestoredPick,
		)
		if err != nil {
			return
		}
	}

	tarLineageID, tarLegacyAlias := dataBranchLineageTableID(ctx, dag, tblStuff.tarRel)
	baseLineageID, baseLegacyAlias := dataBranchLineageTableID(ctx, dag, tblStuff.baseRel)
	if tarLegacyAlias || baseLegacyAlias {
		err = moerr.NewInternalErrorNoCtx(
			"data branch: schema-evolution lineage metadata is missing for a legacy ALTER; recreate the branch before DIFF/MERGE",
		)
		return
	}

	if hasLCA {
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
		branchInfo.pathFromLCAToTarLineageOnly = dataBranchPathLineageOnly(dag, tarIDs)
		branchInfo.pathFromLCAToBase = baseIDs
		branchInfo.pathFromLCAToBaseTS = buildTSs(baseTSs)
		branchInfo.pathFromLCAToBaseLineageOnly = dataBranchPathLineageOnly(dag, baseIDs)
		if sourceBoundary == 0 && targetBoundary == 0 {
			return
		}
	}

	wholePath := func(lineageID, endpointID uint64) (branchCollectPath, error) {
		ids, cloneTSs, ok := dag.PathFromRoot(lineageID)
		if !ok {
			return branchCollectPath{ids: []uint64{endpointID}, times: []types.TS{{}}, lineageOnly: []bool{false}}, nil
		}
		if len(ids) == 0 || ids[len(ids)-1] != endpointID {
			return branchCollectPath{}, moerr.NewInternalErrorNoCtxf(
				"data branch: lineage endpoint %d does not match table %d", lineageID, endpointID,
			)
		}
		return branchCollectPath{ids: ids, times: buildTSs(cloneTSs), lineageOnly: dataBranchPathLineageOnly(dag, ids)}, nil
	}
	if tarTableID != baseTableID {
		source, err := wholePath(tarLineageID, tarTableID)
		if err != nil {
			return branchInfo, err
		}
		destination, err := wholePath(baseLineageID, baseTableID)
		if err != nil {
			return branchInfo, err
		}
		restored := sourceBoundary != 0 || targetBoundary != 0
		if restored {
			source = trimPickRestoreBoundary(source, sourceBoundary)
			destination = trimPickRestoreBoundary(destination, targetBoundary)
			// Only source DML contributes to the bounded delta. Destination
			// collection needs the rows materialized at its restore boundary.
			source.startAtFork = sourceBoundary != 0
		}
		if betweenFrom != nil && len(source.ids) > 1 {
			// Find the last actual fork, leaving any later COPY generations
			// in the range. Its materialized rows predate the bounded delta.
			start := len(source.ids) - 1
			for start > 0 && source.lineageOnly[start] {
				start--
			}
			if start > 0 && source.times[start].LE(betweenFrom) {
				source = source.from(start)
				source.startAtFork = true
			}
		}
		if restored {
			branchInfo.restoredPick = &restoredPickCollection{source, destination, !protectRestoredPick}
		}
		if hasLCA {
			// These collection paths have no bearing on schema identity.
			return branchInfo, nil
		}
		branchInfo.tarPathStartsAtFork = source.startAtFork
		branchInfo.pathFromLCAToTar, branchInfo.pathFromLCAToTarTS, branchInfo.pathFromLCAToTarLineageOnly =
			source.ids, source.times, source.lineageOnly
		branchInfo.pathFromLCAToBase, branchInfo.pathFromLCAToBaseTS, branchInfo.pathFromLCAToBaseLineageOnly =
			destination.ids, destination.times, destination.lineageOnly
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
	return
}

func dataBranchPathLineageOnly(dag *databranchutils.DataBranchDAG, path []uint64) []bool {
	ret := make([]bool, len(path))
	for i := 1; i < len(path); i++ {
		ret[i] = dag.IsLineageOnly(path[i])
	}
	return ret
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
		for i := range tblIds {
			rowData = append(rowData, databranchutils.DataBranchMetadata{
				TableID:      tblIds[i],
				CloneTS:      cloneTS[i],
				PTableID:     pTblIds[i],
				TableDeleted: tableDeleted[i],
				LineageOnly:  databranchutils.IsAlterLineageLevel(levels[i]),
			})
		}
		return true
	})

	return databranchutils.NewDAG(rowData), nil
}
