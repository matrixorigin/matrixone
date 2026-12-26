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
	"fmt"
	"sort"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func acquireExplicitTableLocks(ses *Session, execCtx *ExecCtx, stmt *tree.LockTableStmt) error {
	ctx := execCtx.reqCtx
	th := ses.GetTxnHandler()
	proc := execCtx.proc
	if proc == nil || proc.GetTxnOperator() == nil || !proc.GetTxnOperator().Txn().IsPessimistic() {
		return moerr.NewNotSupported(ctx, "LOCK TABLES requires a pessimistic transaction")
	}
	type target struct {
		id   uint64
		pk   types.Type
		mode lock.LockMode
	}
	targets := make([]target, 0, len(stmt.TableLocks))
	reads := make(map[[2]string]bool)
	for i := range stmt.TableLocks {
		t := &stmt.TableLocks[i]
		db, name, err := resolveTableName(ses, &t.Table)
		if err != nil {
			return err
		}
		write := t.LockType == tree.TableLockWrite || t.LockType == tree.TableLockLowPriorityWrite
		if _, tmp := ses.GetTempTable(db, name); tmp {
			return moerr.NewNotSupported(ctx, "LOCK TABLES on a temporary table")
		}
		if err = authorizeTableMaintenance(ctx, ses, &tree.Select{}, []tableMaintenanceTarget{{table: &t.Table, dbName: db, tblName: name, displayName: name}}, write, false); err != nil {
			return err
		}
		_, _, rel, err := getTableForDump(ctx, ses, &t.Table)
		if err != nil {
			return err
		}
		pk, err := rel.GetPrimaryKeys(ctx)
		if err != nil {
			return err
		}
		if len(pk) != 1 {
			return moerr.NewNotSupported(ctx, "LOCK TABLES without a storage key")
		}
		mode := lock.LockMode_Exclusive
		if !write {
			mode = lock.LockMode_Shared
			reads[[2]string{db, name}] = true
		}
		targets = append(targets, target{rel.GetTableID(ctx), pk[0].Type, mode})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].id < targets[j].id })
	for i, t := range targets {
		if i > 0 && t.id == targets[i-1].id {
			return moerr.NewInvalidInput(ctx, "duplicate LOCK TABLES target")
		}
		if err := lockop.LockTableWithModeAndContext(ctx, th.GetStorage(), proc, t.id, t.pk, t.mode, false); err != nil {
			return err
		}
	}
	th.mu.Lock()
	th.explicitLocks = true
	th.readLocked = reads
	th.mu.Unlock()
	return nil
}

func (th *TxnHandler) hasExplicitLocks() bool {
	th.mu.Lock()
	defer th.mu.Unlock()
	return th.explicitLocks
}

func (cwft *TxnComputationWrapper) checkReadLockedTables() error {
	ses, ok := cwft.ses.(*Session)
	if !ok || !ses.hasLockedTables.Load() || cwft.plan == nil {
		return nil
	}
	th := ses.GetTxnHandler()
	th.mu.Lock()
	reads := th.readLocked
	th.mu.Unlock()
	if len(reads) == 0 {
		return nil
	}
	for _, tip := range extractPrivilegeTipsFromPlan(cwft.plan) {
		switch tip.typ {
		case PrivilegeTypeInsert, PrivilegeTypeDelete, PrivilegeTypeUpdate:
			if reads[[2]string{tip.databaseName, tip.tableName}] {
				return &mysql.MySQLError{Number: moerr.ER_TABLE_NOT_LOCKED_FOR_WRITE, SQLState: [5]byte{'H', 'Y', '0', '0', '0'}, Message: fmt.Sprintf("Table '%s' was locked with a READ lock and can't be updated", tip.tableName)}
			}
		}
	}
	return nil
}
