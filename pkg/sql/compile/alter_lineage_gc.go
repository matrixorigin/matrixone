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

package compile

import (
	"context"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

const dataBranchLineageGCTimeout = 4 * time.Minute

func DataBranchLineageGCExecutor(
	sqlExecutor executor.SQLExecutor,
) taskservice.TaskExecutor {
	return func(ctx context.Context, _ task.Task) error {
		ctx, cancel := context.WithTimeoutCause(
			ctx, dataBranchLineageGCTimeout, context.DeadlineExceeded,
		)
		defer cancel()
		err := compactExpiredAlterDataBranchLineageWithExecutor(
			ctx, sqlExecutor, time.Now().UTC(),
		)
		// Only defer a direct lock conflict after ExecTxn has rolled back both
		// deletes. A joined rollback error must remain visible to the runner.
		if moerr.IsMoErrCode(err, moerr.ErrLockConflict) {
			return context.Cause(ctx)
		}
		return moerr.AttachCause(ctx, err)
	}
}

func compactExpiredAlterDataBranchLineageWithExecutor(
	ctx context.Context,
	sqlExecutor executor.SQLExecutor,
	now time.Time,
) error {
	return sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		// Restore can already own catalog locks that GC needs while waiting for
		// GC's branch metadata locks. Never queue behind it, even on later
		// tenant reads or deletes. Keep FOR UPDATE to protect the plan.
		statementOpts := executor.StatementOption{}.
			WithAccountID(catalog.System_Account).
			WithWaitPolicy(lock.WaitPolicy_FastFail)
		query := func(sql string) (executor.Result, error) {
			return txn.Exec(sql, statementOpts)
		}

		dag, err := loadAlterDataBranchDAGWithQuery(query, true)
		if err != nil || len(dag.Info) == 0 {
			return err
		}
		edges, err := loadAlterDataBranchLineageEdgesWithQuery(query)
		if err != nil {
			return err
		}
		plan, err := completeAlterLineageCompactionPlan(dag, edges, now, func(accountID uint32, sql string) (executor.Result, error) {
			return txn.Exec(sql, statementOpts.WithAccountID(accountID))
		})
		if err != nil || len(plan.TableIDs) == 0 {
			return err
		}
		for _, sql := range []string{
			databranchutils.BuildAlterLineageSnapshotDeleteSQL(plan.SnapshotNames),
			databranchutils.BuildAlterLineageMetadataDeleteSQL(plan.TableIDs),
		} {
			res, execErr := txn.Exec(sql, statementOpts)
			res.Close()
			if execErr != nil {
				return execErr
			}
		}
		return nil
	}, executor.Options{}.WithAccountID(catalog.System_Account))
}
