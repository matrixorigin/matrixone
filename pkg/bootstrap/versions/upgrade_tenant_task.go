// Copyright 2024 Matrix Origin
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

package versions

import (
	"errors"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

func AddUpgradeTenantTask(
	upgradeID uint64,
	version string,
	fromAccountID int32,
	toAccountID int32,
	txn executor.TxnExecutor) error {
	return AddUpgradeTenantTasks(upgradeID, version, [][2]int32{{fromAccountID, toAccountID}}, txn)
}

// AddUpgradeTenantTasks adds a task for each range of accounts, first and last
// one included.
func AddUpgradeTenantTasks(
	upgradeID uint64,
	version string,
	ranges [][2]int32,
	txn executor.TxnExecutor) error {
	var values strings.Builder
	for i, r := range ranges {
		if i > 0 {
			values.WriteString(", ")
		}
		fmt.Fprintf(&values, "(%d, '%s', %d, %d, %d, current_timestamp(), current_timestamp())",
			upgradeID, version, r[0], r[1], No)
	}
	sql := fmt.Sprintf(`insert into %s (
			upgrade_id,
			target_version,
			from_account_id,
			to_account_id,
			ready,
			create_at,
			update_at) values %s`,
		catalog.MOUpgradeTenantTable,
		values.String())
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return err
	}
	res.Close()
	return nil
}

// LastUpgradeTenantTaskAccountID returns the end of the committed task prefix.
// The caller must hold the upgrade-step lock while reading and extending it.
func LastUpgradeTenantTaskAccountID(upgradeID uint64, txn executor.TxnExecutor) (int32, error) {
	sql := fmt.Sprintf("select to_account_id from %s where upgrade_id = %d order by to_account_id desc limit 1",
		catalog.MOUpgradeTenantTable, upgradeID)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return 0, err
	}
	defer res.Close()
	last := int32(-1)
	_, rows := readSingleRow(res, func(cols []*vector.Vector) {
		last = vector.GetFixedAtWithTypeCheck[int32](cols[0], 0)
	})
	if rows > 1 {
		return 0, moerr.NewInvalidStateNoCtx("multiple last upgrade tenant ranges")
	}
	return last, nil
}

func UpdateUpgradeTenantTaskState(
	taskID uint64,
	state int32,
	txn executor.TxnExecutor) error {
	sql := fmt.Sprintf("update %s set ready = %d, update_at = current_timestamp() where id = %d",
		catalog.MOUpgradeTenantTable,
		state,
		taskID)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return err
	}
	res.Close()
	return nil
}

// GetUpgradeTenantTask reads the persisted range before acquiring account
// locks. Task identity and range do not change while an upgrade is active.
func GetUpgradeTenantTask(taskID uint64, txn executor.TxnExecutor) (int32, int32, uint64, int32, error) {
	sql := fmt.Sprintf("select from_account_id, to_account_id, upgrade_id, ready from %s where id = %d", catalog.MOUpgradeTenantTable, taskID)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return 0, 0, 0, 0, err
	}
	defer res.Close()
	var from, to, ready int32
	var upgradeID uint64
	loaded, count := readSingleRow(res, func(cols []*vector.Vector) {
		from = vector.GetFixedAtWithTypeCheck[int32](cols[0], 0)
		to = vector.GetFixedAtWithTypeCheck[int32](cols[1], 0)
		upgradeID = vector.GetFixedAtWithTypeCheck[uint64](cols[2], 0)
		ready = vector.GetFixedAtWithTypeCheck[int32](cols[3], 0)
	})
	if !loaded || count != 1 || from > to {
		return 0, 0, 0, 0, moerr.NewInvalidStateNoCtxf("invalid upgrade tenant task %d", taskID)
	}
	return from, to, upgradeID, ready, nil
}

func ReconcileDeletedUpgradeTenantTasks(
	upgradeID uint64,
	txn executor.TxnExecutor) (int64, error) {
	sql := fmt.Sprintf(`update %s set ready = %d, update_at = current_timestamp()
		where upgrade_id = %d and ready != %d
		and not exists (
			select 1 from mo_account
			where account_id >= %s.from_account_id
			  and account_id <= %s.to_account_id
		)`,
		catalog.MOUpgradeTenantTable,
		Yes,
		upgradeID,
		Yes,
		catalog.MOUpgradeTenantTable,
		catalog.MOUpgradeTenantTable)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return 0, err
	}
	res.Close()
	return int64(res.AffectedRows), nil
}

func HasUnreadyUpgradeTenantTasks(
	upgradeID uint64,
	txn executor.TxnExecutor) (bool, error) {
	sql := fmt.Sprintf("select 1 from %s where upgrade_id = %d and ready = %d limit 1",
		catalog.MOUpgradeTenantTable,
		upgradeID,
		No)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return false, err
	}
	defer res.Close()

	hasUnready := false
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		hasUnready = true
		return false
	})
	return hasUnready, nil
}

// TenantTaskConflict means the transaction could not acquire an account range.
// A lock conflict aborts the transaction, so callers must retry the next range
// in a new transaction instead of issuing more SQL on this one.
type TenantTaskConflict struct {
	NextAccountID int32
	Err           error
}

func (e *TenantTaskConflict) Error() string { return e.Err.Error() }
func (e *TenantTaskConflict) Unwrap() error { return e.Err }

func GetUpgradeTenantTasks(
	upgradeID uint64,
	after int32,
	txn executor.TxnExecutor) (uint64, []int32, []string, bool, error) {
	taskID := uint64(0)
	tenants := make([]int32, 0)
	versions := make([]string, 0)
	hasDeletedTenantTasks := false
	for {
		sql := fmt.Sprintf("select id, from_account_id, to_account_id from %s where from_account_id >= %d and upgrade_id = %d and ready = %d order by id limit 1",
			catalog.MOUpgradeTenantTable,
			after,
			upgradeID,
			No)
		res, err := txn.Exec(sql, executor.StatementOption{})
		if err != nil {
			return 0, nil, nil, hasDeletedTenantTasks, err
		}
		from := int32(-1)
		to := int32(-1)
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			taskID = vector.GetFixedAtWithTypeCheck[uint64](cols[0], 0)
			from = vector.GetFixedAtWithTypeCheck[int32](cols[1], 0)
			to = vector.GetFixedAtWithTypeCheck[int32](cols[2], 0)
			return true
		})
		res.Close()
		if from == -1 {
			return 0, nil, nil, hasDeletedTenantTasks, nil
		}

		tenants = tenants[:0]
		versions = versions[:0]
		sql = fmt.Sprintf("select account_id, create_version from mo_account where account_id >= %d and account_id <= %d for update",
			from, to)
		res, err = txn.Exec(sql, executor.StatementOption{}.WithWaitPolicy(lock.WaitPolicy_FastFail))
		if err != nil {
			if IsConflictError(err) {
				// Zero wraps a conflict at MaxInt32 back to the first range.
				next, _ := nextUpgradeTenantTaskAfter(to)
				return 0, nil, nil, hasDeletedTenantTasks, &TenantTaskConflict{NextAccountID: next, Err: err}
			}
			return 0, nil, nil, hasDeletedTenantTasks, err
		}
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			for i := 0; i < rows; i++ {
				tenants = append(tenants, vector.GetFixedAtWithTypeCheck[int32](cols[0], i))
				versions = append(versions, cols[1].GetStringAt(i))
			}
			return true
		})
		res.Close()
		if len(tenants) == 0 {
			hasDeletedTenantTasks = true
			next, ok := nextUpgradeTenantTaskAfter(to)
			if !ok {
				return 0, nil, nil, hasDeletedTenantTasks, nil
			}
			after = next
			continue
		}
		return taskID, tenants, versions, hasDeletedTenantTasks, nil
	}
}

func nextUpgradeTenantTaskAfter(accountID int32) (int32, bool) {
	const maxInt32 = int32(^uint32(0) >> 1)
	if accountID == maxInt32 {
		return 0, false
	}
	return accountID + 1, true
}

func GetTenantCreateVersionForUpdate(
	tenantID int32,
	txn executor.TxnExecutor) (string, error) {
	return getTenantVersion(tenantID, txn, true)
}

func GetTenantVersion(
	tenantID int32,
	txn executor.TxnExecutor) (string, error) {
	return getTenantVersion(tenantID, txn, false)
}

// An account can be dropped after authentication or before the locking recheck.
// Missing rows are a normal lookup failure, not a CN-fatal invariant violation.
func getTenantVersion(tenantID int32, txn executor.TxnExecutor, forUpdate bool) (string, error) {
	sql := fmt.Sprintf("select create_version from mo_account where account_id = %d", tenantID)
	if forUpdate {
		sql += " for update"
	}
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return "", err
	}
	defer res.Close()
	version := ""
	loaded, rows := readSingleRow(res, func(cols []*vector.Vector) {
		version = cols[0].GetStringAt(0)
	})
	if rows > 1 {
		return "", moerr.NewInternalErrorNoCtx(fmt.Sprintf("unexpected rows count: %d", rows))
	}
	if !loaded {
		return "", moerr.NewNotFoundNoCtx()
	}
	if version == "" {
		return "", moerr.NewInvalidStateNoCtxf("tenant %d has an empty create_version", tenantID)
	}
	return version, nil
}

func UpgradeTenantVersion(
	tenantID int32,
	version string,
	txn executor.TxnExecutor) error {
	sql := fmt.Sprintf("update mo_account set create_version = '%s' where account_id = %d",
		version,
		tenantID)
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return err
	}
	defer res.Close()
	if res.AffectedRows != 1 {
		getLogger(txn.Txn().TxnOptions().CN).Fatal(fmt.Sprintf("BUG: update tenant: %d failed with AffectedRows %d",
			tenantID, res.AffectedRows))
	}
	return nil
}

func IsConflictError(err error) bool {
	return hasErrorCode(err, moerr.ErrLockConflict)
}

func IsLockWaitTimeout(err error) bool {
	return hasErrorCode(err, moerr.ErrLockWaitTimeout)
}

func hasErrorCode(err error, code uint16) bool {
	// The error of the rollback can be joined to that of the lock.
	var e *moerr.Error
	return errors.As(err, &e) && moerr.IsMoErrCode(e, code)
}

// HasUnreadyTaskOfTenant returns true if the task of the account's range is not
// complete. An account that is newer than the upgrade is in no range.
func HasUnreadyTaskOfTenant(upgradeID uint64, tenantID int32, txn executor.TxnExecutor) (bool, error) {
	ids, err := readTaskIDs(fmt.Sprintf(
		"select id from %s where upgrade_id = %d and ready = %d and from_account_id <= %d and to_account_id >= %d limit 1",
		catalog.MOUpgradeTenantTable, upgradeID, No, tenantID, tenantID), txn)
	return len(ids) != 0, err
}

// GetUnreadyUpgradeTenantTasks returns the IDs of all tasks that are not complete.
func GetUnreadyUpgradeTenantTasks(upgradeID uint64, txn executor.TxnExecutor) ([]uint64, error) {
	return readTaskIDs(fmt.Sprintf("select id from %s where upgrade_id = %d and ready = %d",
		catalog.MOUpgradeTenantTable, upgradeID, No), txn)
}

func readTaskIDs(sql string, txn executor.TxnExecutor) ([]uint64, error) {
	res, err := txn.Exec(sql, executor.StatementOption{})
	if err != nil {
		return nil, err
	}
	defer res.Close()
	var ids []uint64
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		ids = append(ids, vector.MustFixedColWithTypeCheck[uint64](cols[0])[:rows]...)
		return true
	})
	return ids, nil
}

// ClaimUpgradeTenantTask locks the row of a task until the end of the transaction
// and returns the accounts of its range, without a lock of theirs. The result is
// nil if the task is complete. If another worker has it, the claim waits up to the
// lock wait timeout of the transaction, or without wait fails with a conflict.
func ClaimUpgradeTenantTask(taskID uint64, wait bool, txn executor.TxnExecutor) ([]int32, error) {
	options := executor.StatementOption{}
	if !wait {
		options = options.WithWaitPolicy(lock.WaitPolicy_FastFail)
	}
	res, err := txn.Exec(fmt.Sprintf("select from_account_id, to_account_id, ready from %s where id = %d for update",
		catalog.MOUpgradeTenantTable, taskID), options)
	if err != nil {
		return nil, err
	}
	var from, to, ready int32
	loaded, _ := readSingleRow(res, func(cols []*vector.Vector) {
		from = vector.GetFixedAtWithTypeCheck[int32](cols[0], 0)
		to = vector.GetFixedAtWithTypeCheck[int32](cols[1], 0)
		ready = vector.GetFixedAtWithTypeCheck[int32](cols[2], 0)
	})
	res.Close()
	if !loaded || ready == Yes {
		return nil, nil
	}
	res, err = txn.Exec(fmt.Sprintf("select account_id from mo_account where account_id >= %d and account_id <= %d",
		from, to), executor.StatementOption{})
	if err != nil {
		return nil, err
	}
	defer res.Close()
	tenants := []int32{}
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		tenants = append(tenants, vector.MustFixedColWithTypeCheck[int32](cols[0])[:rows]...)
		return true
	})
	return tenants, nil
}

// UpdateReadyTenants adds the accounts of a completed task to the ready accounts
// of the upgrade. The tasks decide when it is complete: accounts can be dropped
// or restored while it runs.
func UpdateReadyTenants(upgradeID uint64, count int32, txn executor.TxnExecutor) error {
	upgrade, err := GetUpgradeVersionForUpdateByID(upgradeID, txn)
	if err != nil || upgrade.State != StateUpgradingTenant {
		return err
	}
	unready, err := HasUnreadyUpgradeTenantTasks(upgradeID, txn)
	if err != nil {
		return err
	}
	ready := upgrade.TotalTenant
	if unready {
		ready = max(min(upgrade.ReadyTenant+count, upgrade.TotalTenant-1), 0)
	}
	if ready == upgrade.ReadyTenant {
		return nil
	}
	upgrade.ReadyTenant = ready
	return UpdateVersionUpgradeTasks(upgrade, txn)
}
