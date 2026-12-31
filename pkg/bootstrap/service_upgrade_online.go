// Copyright 2026 Matrix Origin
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

package bootstrap

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

// An online tenant upgrade runs while the cluster answers SQL. The last step of
// the route must declare it, see versions.Version.TenantUpgradeOnline. An account
// is upgraded by the first of
//   - its first login or other use on any CN, in MaybeUpgradeTenant;
//   - a background worker, which claims a range of accounts by the lock of its
//     task row and upgrades each account in a transaction of its own. So a login
//     waits for one account at most.
//
// Both hold the lock of the account's row, and the upgrade of an account that is
// already upgraded changes nothing.

// upgradeTaskWait is how long a worker without work waits for a task of another
// worker. While it waits, the lock service looks for a crashed holder every few
// seconds.
const upgradeTaskWait = time.Minute

func onlineUpgradeOptions(s *service) executor.Options {
	return executor.Options{}.
		WithAccountID(catalog.System_Account).
		WithDatabase(catalog.MO_CATALOG).
		WithTxnMode(txn.TxnMode_Pessimistic).
		WithTxnIsolation(txn.TxnIsolation_RC).
		WithMinCommittedTS(s.now()).
		WithWaitCommittedLogApplied().
		WithTimeZone(time.Local)
}

// openOnlineUpgrade lets this CN accept SQL when only the accounts of an online
// step remain. Internal jobs use the system account without a login, so that
// account is upgraded before.
func (s *service) openOnlineUpgrade(ctx context.Context) error {
	final := s.getFinalVersionHandle().Metadata()
	if s.upgrade.sqlReady.Load() || !final.TenantUpgradeOnline {
		return nil
	}
	ctx, cancel := context.WithTimeoutCause(ctx, upgradeTransactionTimeout, moerr.CauseAsyncUpgradeTask)
	defer cancel()
	ready := false
	err := s.exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		latest, err := versions.GetLatestVersion(txn)
		if err != nil || latest.Version != final.Version || latest.VersionOffset != final.VersionOffset {
			return err
		}
		steps, err := versions.GetUpgradeVersions(final.Version, final.VersionOffset, txn, false, false)
		if err != nil || len(steps) == 0 {
			return err
		}
		ready = steps[len(steps)-1].State == versions.StateUpgradingTenant
		return nil
	}, onlineUpgradeOptions(s))
	if err != nil || !ready {
		return err
	}
	if _, err = s.MaybeUpgradeTenant(ctx, func() (int32, string, error) {
		return int32(catalog.System_Account), "", nil
	}, nil); err != nil {
		return err
	}
	s.upgrade.sqlReady.Store(true)
	s.logger.Info("accounts are upgraded in the background, SQL can be opened",
		zap.String("final", final.Version),
		zap.Uint32("versionOffset", final.VersionOffset))
	return nil
}

// offsetUpgradePending returns true if an account that has the final version
// still needs the upgrade to a new offset of that version. mo_account has no
// offset, but the task of the account's range tells it.
func (s *service) offsetUpgradePending(tenantID int32, txn executor.TxnExecutor) (bool, error) {
	final := s.getFinalVersionHandle().Metadata()
	if !final.TenantUpgradeOnline || s.upgrade.finalVersionCompleted.Load() {
		return false, nil
	}
	latest, err := versions.GetLatestVersion(txn)
	if err != nil {
		return false, err
	}
	if latest.IsReady() || latest.Version != final.Version || latest.VersionOffset != final.VersionOffset {
		return false, nil
	}
	steps, err := versions.GetUpgradeVersions(final.Version, final.VersionOffset, txn, false, false)
	if err != nil || len(steps) == 0 {
		return false, err
	}
	last := steps[len(steps)-1]
	if last.FromVersion != last.ToVersion || last.State == versions.StateReady {
		return false, nil
	}
	if last.State != versions.StateUpgradingTenant {
		return false, moerr.NewInvalidStateNoCtx("the cluster upgrade is not complete")
	}
	return versions.HasUnreadyTaskOfTenant(last.ID, tenantID, txn)
}

// upgradeTenantsOnline runs all tasks that no other worker has. A task or an
// account that fails does not stop the others. It returns true if it completed
// a task.
//
// If other workers have all tasks, it waits for one of them. A worker can be on a
// CN that crashed, and the lock service releases the locks of that CN sooner if a
// transaction waits for them: at once if the CN was started again.
func (s *service) upgradeTenantsOnline(ctx context.Context, upgrade versions.VersionUpgrade) (bool, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, upgradeTransactionTimeout, moerr.CauseAsyncUpgradeTenantTask)
	defer cancel()
	var tasks []uint64
	err := s.exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		var err error
		if tasks, err = versions.GetUnreadyUpgradeTenantTasks(upgrade.ID, txn); err != nil || len(tasks) != 0 {
			return err
		}
		return versions.UpdateReadyTenants(upgrade.ID, 0, txn)
	}, onlineUpgradeOptions(s))
	if err != nil {
		return false, err
	}
	// Workers that start at the same time should not all try the same task.
	rand.Shuffle(len(tasks), func(i, j int) { tasks[i], tasks[j] = tasks[j], tasks[i] })
	worked, taken := false, uint64(0)
	var errs error
	for _, id := range tasks {
		if err := ctx.Err(); err != nil {
			return worked, err
		}
		done, conflict, err := s.upgradeTaskOnline(ctx, upgrade, id, false)
		if conflict {
			taken = id
		}
		if err != nil {
			s.logger.Error("tenant upgrade task failed", zap.Uint64("task", id), zap.Error(err))
			errs = errors.Join(errs, err)
		}
		worked = worked || done
	}
	if !worked && errs == nil && taken != 0 {
		worked, _, errs = s.upgradeTaskOnline(ctx, upgrade, taken, true)
	}
	return worked, errs
}

// upgradeTaskOnline upgrades the accounts of a task, unless the task is complete.
// taken is true if another worker has it.
func (s *service) upgradeTaskOnline(
	ctx context.Context, upgrade versions.VersionUpgrade, taskID uint64, wait bool,
) (done, taken bool, err error) {
	claimed := false
	options := onlineUpgradeOptions(s)
	if wait {
		options = options.WithLockWaitTimeout(upgradeTaskWait)
	}
	err = s.exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		tenants, err := versions.ClaimUpgradeTenantTask(taskID, wait, txn)
		if err != nil || tenants == nil {
			return err
		}
		claimed = true
		var errs error
		for _, id := range tenants {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err := s.upgradeTenantOnline(ctx, upgrade, id); err != nil {
				errs = errors.Join(errs, wrapUpgradeError(err, "upgrade of account %d", id))
			}
		}
		if errs != nil {
			return errs
		}
		if err := versions.UpdateUpgradeTenantTaskState(taskID, versions.Yes, txn); err != nil {
			return err
		}
		done = true
		return versions.UpdateReadyTenants(upgrade.ID, int32(len(tenants)), txn)
	}, options)
	if err != nil && !claimed && (versions.IsConflictError(err) || versions.IsLockWaitTimeout(err)) {
		return false, true, nil
	}
	return done && err == nil, false, err
}

func (s *service) upgradeTenantOnline(ctx context.Context, upgrade versions.VersionUpgrade, tenantID int32) error {
	s.mu.RLock()
	checked := s.mu.tenants[tenantID]
	s.mu.RUnlock()
	if checked {
		return nil
	}
	h := s.getVersionHandle(upgrade.ToVersion)
	err := s.exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		version, err := versions.GetTenantCreateVersionForUpdate(tenantID, txn)
		if moerr.IsMoErrCode(err, moerr.ErrNotFound) {
			return nil // dropped
		}
		if err != nil || !shouldRunTenantUpgrade(version, upgrade) {
			return err
		}
		start := time.Now()
		err = h.HandleTenantUpgrade(ctx, tenantID, txn)
		logTenantUpgradeVersion(txn, tenantID, upgrade.ToVersion, start, err)
		if err != nil || version == upgrade.ToVersion {
			return err
		}
		return versions.UpgradeTenantVersion(tenantID, upgrade.ToVersion, txn)
	}, onlineUpgradeOptions(s))
	if err == nil && upgrade.ToVersion == s.getFinalVersionHandle().Metadata().Version {
		s.mu.Lock()
		s.mu.tenants[tenantID] = true
		s.mu.Unlock()
	}
	return err
}
