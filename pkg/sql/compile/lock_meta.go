// Copyright 2023 Matrix Origin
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

package compile

import (
	"sort"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Quoted identifiers can contain spaces, so keep both components distinct.
type metaTableKey struct {
	database string
	table    string
}

type LockMeta struct {
	database_table_id uint64          //table id of mo_database
	database_rel      engine.Relation //relation id of mo_database
	table_rel         engine.Relation // relation of mo_tables
	table_table_id    uint64          //table id of mo_tables

	metaTables   map[metaTableKey]struct{}
	lockDbExe    colexec.ExpressionExecutor //executor to serial function to lock mo_database
	lockTableExe colexec.ExpressionExecutor //executor to serial function to lock mo_tables
	lockDbVec    *vector.Vector
	lockTableVec *vector.Vector
	lockMetaVecs []*vector.Vector //paramters for serial function
}

func NewLockMeta() *LockMeta {
	return &LockMeta{}
}

func (l *LockMeta) reset(_ *process.Process) {
}

func (l *LockMeta) clear(proc *process.Process) {
	for k := range l.metaTables {
		delete(l.metaTables, k)
	}
	l.clearInitializedState()
	for _, vec := range l.lockMetaVecs {
		vec.Free(proc.Mp())
	}
	l.lockMetaVecs = nil
	l.lockDbVec = nil
	l.lockTableVec = nil
}

func (l *LockMeta) appendMetaTables(objRes *plan.ObjectRef) {
	if l.metaTables == nil {
		l.metaTables = make(map[metaTableKey]struct{})
	}

	if objRes.SchemaName == catalog.MO_CATALOG && (objRes.ObjName == catalog.MO_DATABASE || objRes.ObjName == catalog.MO_TABLES || objRes.ObjName == catalog.MO_COLUMNS) {
		// do not lock meta table for meta table
	} else {
		key := metaTableKey{database: objRes.SchemaName, table: objRes.ObjName}
		if _, exists := l.metaTables[key]; !exists {
			l.metaTables[key] = struct{}{}
			l.lockTableVec, l.lockDbVec = nil, nil
		}
	}
}

func (l *LockMeta) doLock(e engine.Engine, proc *process.Process) error {
	lockLen := len(l.metaTables)
	if lockLen == 0 {
		return nil
	}
	var err error
	accountId, err := defines.GetAccountId(proc.Ctx)
	if err != nil {
		return err
	}

	if err := l.initLockExe(e, proc); err != nil {
		return err
	}
	if err := l.buildLockVectors(proc, accountId); err != nil {
		return err
	}

	txnOp := proc.GetTxnOperator()
	if !txnOp.Txn().IsPessimistic() {
		return nil
	}
	// Maintenance retains metadata points across statements. Exact requests
	// keep them as points even when the lock ledger needs multiple segments.
	exactRows := txnOp.TxnOptions().CatalogMaintenance()

	// A borrowed view, reused only after each synchronous lock call returns.
	b := &batch.Batch{Vecs: make([]*vector.Vector, 1)}
	b.SetVector(0, l.lockTableVec)
	// Shared table-name locks must reach the owner individually. Otherwise
	// a steady stream of proxy followers can keep a single remote holder
	// alive indefinitely. Exact readers also queue behind waiting DDL at
	// the owner, while a transaction revisiting its own key can proceed.
	if err = l.lockMetaRows(e, proc, l.table_rel, b, accountId, l.table_table_id, true); err != nil {
		return err
	}
	b.SetVector(0, l.lockDbVec)
	return l.lockMetaRows(e, proc, l.database_rel, b, accountId, l.database_table_id, exactRows)
}

func (l *LockMeta) buildLockVectors(proc *process.Process, accountId uint32) error {
	if l.lockTableVec != nil && l.lockDbVec != nil {
		return nil
	}
	l.lockTableVec, l.lockDbVec = nil, nil

	tables := make([]metaTableKey, 0, len(l.metaTables))
	for table := range l.metaTables {
		tables = append(tables, table)
	}
	sort.Slice(tables, func(i, j int) bool {
		if tables[i].database != tables[j].database {
			return tables[i].database < tables[j].database
		}
		return tables[i].table < tables[j].table
	})
	if len(l.lockMetaVecs) == 0 {
		l.lockMetaVecs = []*vector.Vector{
			vector.NewVec(types.T_uint32.ToType()),
			vector.NewVec(types.T_varchar.ToType()),
			vector.NewVec(types.T_varchar.ToType()),
		}
	} else {
		for _, vec := range l.lockMetaVecs {
			vec.CleanOnlyData()
		}
	}

	var lockDbs []string
	for _, key := range tables {
		if err := vector.AppendFixed(l.lockMetaVecs[0], accountId, false, proc.GetMPool()); err != nil {
			return err
		}
		if err := vector.AppendBytes(l.lockMetaVecs[1], []byte(key.database), false, proc.GetMPool()); err != nil {
			return err
		}
		if err := vector.AppendBytes(l.lockMetaVecs[2], []byte(key.table), false, proc.GetMPool()); err != nil {
			return err
		}
		if len(lockDbs) == 0 || lockDbs[len(lockDbs)-1] != key.database {
			lockDbs = append(lockDbs, key.database)
		}
	}
	bat := &batch.Batch{Vecs: l.lockMetaVecs}
	bat.SetRowCount(l.lockMetaVecs[0].Length())
	tableVec, err := l.lockTableExe.Eval(proc, []*batch.Batch{bat}, nil)
	if err != nil {
		return err
	}

	l.lockMetaVecs[0].CleanOnlyData()
	l.lockMetaVecs[1].CleanOnlyData()
	// Preserve the existing single-database admission policy.
	if len(lockDbs) > 1 {
		for _, dbName := range lockDbs {
			if err = vector.AppendFixed(l.lockMetaVecs[0], accountId, false, proc.GetMPool()); err != nil {
				return err
			}
			if err = vector.AppendBytes(l.lockMetaVecs[1], []byte(dbName), false, proc.GetMPool()); err != nil {
				return err
			}
		}
	}
	bat.Vecs = l.lockMetaVecs[:2]
	bat.SetRowCount(l.lockMetaVecs[0].Length())
	dbVec, err := l.lockDbExe.Eval(proc, []*batch.Batch{bat}, nil)
	if err != nil {
		return err
	}
	// Eval results belong to their executors. Publish only the complete pair:
	// a failed table lock must not leave the next execution without database keys.
	l.lockTableVec, l.lockDbVec = tableVec, dbVec
	return nil
}

func (l *LockMeta) lockMetaRows(e engine.Engine, proc *process.Process, rel engine.Relation, b *batch.Batch, accountId uint32, tableId uint64, exactRows bool) error {
	keys := b.GetVector(0)
	lockKeys := func(vec *vector.Vector) error {
		b.SetVector(0, vec)
		err := lockop.LockRows(e, proc, rel, tableId, b, 0, *vec.GetType(), lock.LockMode_Shared, lock.Sharding_None, accountId, exactRows)
		if moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry) || moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged) {
			return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
		}
		return err
	}
	service := proc.GetLockService()
	if exactRows || keys.Length() < 2 || service == nil || !service.GetConfig().EnableRemoteLocalProxy ||
		lockop.BypassLocalProxy(proc.GetTxnOperator(), false) {
		return lockKeys(keys)
	}
	// The shared-lock proxy accepts one row per request. These metadata
	// keys are already ordered by database and table name.
	defer b.SetVector(0, keys)
	return lockMetaKeyBatches(keys, 1, proc.Mp(), lockKeys)
}

// A transaction retains shared metadata keys across statements. Covering ranges
// from successive catalog operations cannot always be merged.
func lockMetaKeyBatches(keys *vector.Vector, limit int, mp *mpool.MPool, lockKeys func(*vector.Vector) error) error {
	for start := 0; start < keys.Length(); start += limit {
		window, err := keys.Window(start, min(start+limit, keys.Length()))
		if err != nil {
			return err
		}
		err = lockKeys(window)
		window.Free(mp)
		if err != nil {
			return err
		}
	}
	return nil
}

func (l *LockMeta) initLockExe(e engine.Engine, proc *process.Process) error {
	if l.lockDbExe != nil && l.lockTableExe != nil &&
		l.database_rel != nil && l.table_rel != nil {
		if err := l.table_rel.Reset(proc.GetTxnOperator()); err != nil {
			return err
		}
		return l.database_rel.Reset(proc.GetTxnOperator())
	}
	// Publish the executors and relation handles only after the whole
	// initialization succeeds. A retry after a partial engine/catalog failure
	// must rebuild missing state instead of resetting nil relations.
	l.clearInitializedState()

	accountTyp := types.T_uint32.ToType()
	accountIdExpr := &plan.Expr{
		Typ: plan2.MakePlan2Type(&accountTyp),
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: 0,
			},
		},
	}

	dbNameTyp := types.T_varchar.ToType()
	dbNameExpr := &plan.Expr{
		Typ: plan2.MakePlan2Type(&dbNameTyp),
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: 1,
			},
		},
	}

	tblNameTyp := types.T_varchar.ToType()
	tblNameExpr := &plan.Expr{
		Typ: plan2.MakePlan2Type(&tblNameTyp),
		Expr: &plan.Expr_Col{
			Col: &plan.ColRef{
				ColPos: 2,
			},
		},
	}

	lockDbExpr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, function.SerialFunctionName, []*plan.Expr{accountIdExpr, dbNameExpr})
	if err != nil {
		return err
	}
	lockDbExe, err := colexec.NewExpressionExecutor(proc, lockDbExpr)
	if err != nil {
		return err
	}
	var lockTableExe colexec.ExpressionExecutor
	initialized := false
	defer func() {
		if initialized {
			return
		}
		lockDbExe.Free()
		if lockTableExe != nil {
			lockTableExe.Free()
		}
	}()

	lockTblxpr, err := plan2.BindFuncExprImplByPlanExpr(proc.Ctx, function.SerialFunctionName, []*plan.Expr{accountIdExpr, dbNameExpr, tblNameExpr})
	if err != nil {
		return err
	}
	lockTableExe, err = colexec.NewExpressionExecutor(proc, lockTblxpr)
	if err != nil {
		return err
	}

	dbSource, err := e.Database(proc.Ctx, catalog.MO_CATALOG, proc.GetTxnOperator())
	if err != nil {
		return err
	}
	rel, err := dbSource.Relation(proc.Ctx, catalog.MO_DATABASE, nil)
	if err != nil {
		return err
	}
	if rel == nil {
		return moerr.NewNoSuchTable(proc.Ctx, catalog.MO_CATALOG, catalog.MO_DATABASE)
	}
	databaseRel := engine.NewRelationHandle(rel)

	rel, err = dbSource.Relation(proc.Ctx, catalog.MO_TABLES, nil)
	if err != nil {
		return err
	}
	if rel == nil {
		return moerr.NewNoSuchTable(proc.Ctx, catalog.MO_CATALOG, catalog.MO_TABLES)
	}
	tableRel := engine.NewRelationHandle(rel)
	databaseTableID := databaseRel.GetTableID(proc.Ctx)
	tableTableID := tableRel.GetTableID(proc.Ctx)

	l.lockDbExe = lockDbExe
	l.lockTableExe = lockTableExe
	l.database_table_id = databaseTableID
	l.database_rel = databaseRel
	l.table_table_id = tableTableID
	l.table_rel = tableRel
	initialized = true

	return nil
}

func (l *LockMeta) clearInitializedState() {
	l.lockTableVec, l.lockDbVec = nil, nil
	if l.lockDbExe != nil {
		l.lockDbExe.Free()
		l.lockDbExe = nil
	}
	if l.lockTableExe != nil {
		l.lockTableExe.Free()
		l.lockTableExe = nil
	}
	l.database_rel = nil
	l.table_rel = nil
}
