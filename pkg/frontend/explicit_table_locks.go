// Copyright 2021 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type tableLockTarget struct {
	id   uint64
	pk   types.Type
	mode lock.LockMode
}

// A session owns one lock-only operator, never a user workspace. The
// lock set is published only after acquisition and the lookup statement succeed.
// Data transactions inherit the bindings for TN validation, but not ownership.
type explicitTableLocks struct {
	owner    client.TxnOperator
	timeout  time.Duration
	tables   map[[2]string]bool // true for WRITE
	readOnly map[uint64]string
	bindings []lock.LockTable
	ids      []uint64
	modes    []lock.LockMode
}

// An ordinary INSERT into a table with a generated primary key can omit
// the data-table lock. Never acknowledge a session lock it can bypass.
func checkExplicitTableKey(ctx context.Context, keys []*engine.Attribute) error {
	if len(keys) != 1 || keys[0] == nil || catalog.IsFakePkName(keys[0].Name) {
		return moerr.NewNotSupported(ctx, "LOCK TABLES requires an explicit primary key")
	}
	return nil
}

func acquireExplicitTableLocks(ses *Session, execCtx *ExecCtx, stmt *tree.LockTableStmt) (_ *explicitTableLocks, err error) {
	ctx, proc := execCtx.reqCtx, execCtx.proc
	if proc == nil || proc.GetTxnOperator() == nil || !proc.GetTxnOperator().Txn().IsPessimistic() {
		return nil, moerr.NewNotSupported(ctx, "LOCK TABLES requires a pessimistic transaction")
	}
	targets := make([]tableLockTarget, 0, len(stmt.TableLocks))
	eng := ses.GetTxnHandler().GetStorage()
	held := &explicitTableLocks{
		timeout:  eng.Hints().CommitOrRollbackTimeout,
		tables:   make(map[[2]string]bool, len(stmt.TableLocks)),
		readOnly: make(map[uint64]string),
	}
	for i := range stmt.TableLocks {
		t := &stmt.TableLocks[i]
		db, name, err := resolveTableName(ses, &t.Table)
		if err != nil {
			return nil, err
		}
		write := t.LockType == tree.TableLockWrite || t.LockType == tree.TableLockLowPriorityWrite
		if _, tmp := ses.GetTempTable(db, name); tmp {
			return nil, moerr.NewNotSupported(ctx, "LOCK TABLES on a temporary table")
		}
		if err = authorizeTableMaintenance(ctx, ses, &tree.Select{}, []tableMaintenanceTarget{{table: &t.Table, dbName: db, tblName: name, displayName: name}}, write, false); err != nil {
			return nil, err
		}
		_, _, rel, err := getTableForDump(ctx, ses, &t.Table)
		if err != nil {
			return nil, err
		}
		pk, err := rel.GetPrimaryKeys(ctx)
		if err != nil {
			return nil, err
		}
		if err = checkExplicitTableKey(ctx, pk); err != nil {
			return nil, err
		}
		id := rel.GetTableID(ctx)
		held.tables[[2]string{db, name}] = write
		mode := lock.LockMode_Exclusive
		if !write {
			mode = lock.LockMode_Shared
			held.readOnly[id] = name
		}
		targets = append(targets, tableLockTarget{id, pk[0].Type, mode})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].id < targets[j].id })
	for i, t := range targets {
		if i > 0 && t.id == targets[i-1].id {
			return nil, moerr.NewInvalidInput(ctx, "duplicate LOCK TABLES target")
		}
	}

	tc := proc.Base.TxnClient
	tenant := ses.GetTenantInfo()
	if tenant == nil {
		return nil, moerr.NewInternalError(ctx, "LOCK TABLES requires a tenant")
	}
	held.owner, err = tc.New(ctx, ses.getLastCommitTS(),
		client.WithTxnCreateBy(tenant.TenantID, tenant.User, ses.GetUUIDString(), ses.GetConnectionID()),
		client.WithTxnLockWaitTimeout(time.Duration(proc.GetTxnOperator().TxnOptions().LockWaitTimeout)),
		client.WithTxnMode(pbtxn.TxnMode_Pessimistic))
	if err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			err = errors.Join(err, held.release(ctx, timestamp.Timestamp{}))
		}
	}()
	if err = held.acquire(ctx, proc, eng, targets); err != nil {
		return nil, err
	}
	transferred = true
	return held, nil
}

func (held *explicitTableLocks) acquire(ctx context.Context, proc *process.Process, eng engine.Engine, targets []tableLockTarget) error {
	locks := process.NewTopProcess(ctx, proc.GetMPool(), proc.Base.TxnClient, held.owner, nil, proc.GetLockService(), nil, nil, nil, nil, nil)
	defer locks.Free()
	locks.Base.WaitPolicy = proc.GetWaitPolicy()
	for _, t := range targets {
		if err := lockop.LockTableForSnapshotRefreshWithContext(ctx, eng, locks, t.id, t.pk, t.mode, t.mode == lock.LockMode_Exclusive); err != nil {
			return err
		}
		// A WRITE lock also covers locking reads in the owning session.
		held.ids = append(held.ids, t.id)
		held.modes = append(held.modes, lock.LockMode_Shared)
		if t.mode == lock.LockMode_Exclusive {
			held.ids = append(held.ids, t.id)
			held.modes = append(held.modes, lock.LockMode_Exclusive)
		}
	}
	snapshot, err := held.owner.Snapshot()
	if err != nil {
		return err
	}
	held.bindings = snapshot.LockTables
	return nil
}

func (ses *Session) releaseTableLocks(ctx context.Context) error {
	if held := ses.tableLocks.Swap(nil); held != nil {
		return held.release(ctx, ses.getLastCommitTS())
	}
	return nil
}

func (held *explicitTableLocks) release(ctx context.Context, committed timestamp.Timestamp) error {
	ctx, cancel := context.WithTimeoutCause(context.WithoutCancel(ctx), held.timeout, moerr.CauseDoUnlock)
	defer cancel()
	return moerr.AttachCause(ctx, client.ReleaseTableLocks(ctx, held.owner, committed))
}

func tableReadLockError(name string) error {
	return &mysql.MySQLError{Number: moerr.ER_TABLE_NOT_LOCKED_FOR_WRITE, SQLState: [5]byte{'H', 'Y', '0', '0', '0'}, Message: fmt.Sprintf("Table '%s' was locked with a READ lock and can't be updated", name)}
}

func (held *explicitTableLocks) check(db, name string, write bool) error {
	writable, ok := held.tables[[2]string{db, name}]
	if !ok {
		return &mysql.MySQLError{Number: moerr.ER_TABLE_NOT_LOCKED, SQLState: [5]byte{'H', 'Y', '0', '0', '0'}, Message: fmt.Sprintf("Table '%s' was not locked with LOCK TABLES", name)}
	}
	if write && !writable {
		return tableReadLockError(name)
	}
	return nil
}

// Definition-changing DDL can replace a table ID. Never bypass the lock on
// the old ID or wait on our own lock while trying to replace it.
func (held *explicitTableLocks) checkDDL(ses *Session, stmt tree.Statement) error {
	var table *tree.TableName
	switch st := stmt.(type) {
	case *tree.TruncateTable:
		table = st.Name
	case *tree.AlterTable:
		table = st.Table
	case *tree.DropTable:
		if len(st.Names) == 0 {
			return nil
		}
		table = st.Names[0]
	case *tree.CreateIndex:
		table = st.Table
	case *tree.DropIndex:
		table = st.TableName
	case *tree.RenameTable:
		if len(st.AlterTables) == 0 {
			return nil
		}
		table = st.AlterTables[0].Table
	default:
		return nil
	}
	db, name, err := resolveTableName(ses, table)
	if err != nil {
		return err
	}
	if err = held.check(db, name, true); err != nil {
		return err
	}
	switch stmt.(type) {
	case *tree.DropTable, *tree.RenameTable:
		return moerr.NewNotSupportedNoCtx("dropping or renaming a locked table requires UNLOCK TABLES")
	}
	return nil
}

// LockTableReplacement extends a session WRITE lock to the still-private
// physical target before COPY backfill or TRUNCATE publishes the new ID.
// The previous ID stays protected until UNLOCK, including on DDL rollback.
func (ses *Session) LockTableReplacement(ctx context.Context, proc *process.Process, oldID uint64, rel engine.Relation) (bool, error) {
	held := ses.tableLocks.Load()
	if held == nil || !held.owner.HasLockTable(oldID) {
		return false, nil
	}
	if name, read := held.readOnly[oldID]; read {
		return false, tableReadLockError(name)
	}
	id := rel.GetTableID(ctx)
	if !held.owner.HasLockTable(id) {
		pk, err := rel.GetPrimaryKeys(ctx)
		if err != nil {
			return false, err
		}
		if err = checkExplicitTableKey(ctx, pk); err != nil {
			return false, err
		}
		if err = held.acquire(ctx, proc, ses.GetTxnHandler().GetStorage(), []tableLockTarget{{id, pk[0].Type, lock.LockMode_Exclusive}}); err != nil {
			return false, err
		}
	}
	for _, binding := range held.bindings {
		if binding.Table == id {
			return true, proc.GetTxnOperator().AddLockTable(binding)
		}
	}
	return false, moerr.NewLockTableBindChangedNoCtx()
}

func (cwft *TxnComputationWrapper) checkExplicitTableLocks() error {
	ses, ok := cwft.ses.(*Session)
	if !ok || cwft.plan == nil {
		return nil
	}
	held := ses.tableLocks.Load()
	if held == nil {
		return nil
	}
	if tr := cwft.plan.GetDdl().GetTruncateTable(); tr != nil {
		return held.check(tr.GetDatabase(), tr.GetTable(), true)
	}
	for _, tip := range extractPrivilegeTipsFromPlan(cwft.plan) {
		if tip.objType != objectTypeTable || tip.tableName == "" {
			continue
		}
		write := tip.typ == PrivilegeTypeInsert || tip.typ == PrivilegeTypeDelete || tip.typ == PrivilegeTypeUpdate
		if err := held.check(tip.databaseName, tip.tableName, write); err != nil {
			return err
		}
	}
	for _, node := range cwft.plan.GetQuery().GetNodes() {
		for _, target := range node.GetLockTargets() {
			if name, ok := held.readOnly[target.TableId]; ok && target.Mode == lock.LockMode_Exclusive {
				return tableReadLockError(name)
			}
		}
	}
	return nil
}
