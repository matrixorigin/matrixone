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
	"fmt"
	"maps"
	"math/bits"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

const (
	dataBranchLineageGCTimeout = 4 * time.Minute
	lineageGCBatchSize         = 512
)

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
		if isLineageGCLockConflict(err) {
			return context.Cause(ctx)
		}
		return moerr.AttachCause(ctx, err)
	}
}

// In 4.2.9 txnExecutor.rollback joins the statement and rollback errors
// even when rollback succeeded. Only defer a lone lock conflict. A failed
// rollback must still reach the task runner.
func isLineageGCLockConflict(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		if len(causes) != 1 {
			return false
		}
		err = causes[0]
	}
	return moerr.IsMoErrCode(err, moerr.ErrLockConflict)
}

func compactExpiredAlterDataBranchLineageWithExecutor(
	ctx context.Context,
	sqlExecutor executor.SQLExecutor,
	now time.Time,
) error {
	// Filter protected histories once across tenants before taking any
	// locks. Discovery may exclude work, but never authorizes deletion.
	var dag databranchutils.BranchReclaimDag
	var batches []databranchutils.LineageBatch
	opts := executor.Options{}.WithAccountID(catalog.System_Account)
	// Restore can hold catalog locks while waiting for branch metadata.
	// Never queue behind it, including on tenant reads and paired deletes.
	stmt := executor.StatementOption{}.WithAccountID(catalog.System_Account).WithWaitPolicy(lock.WaitPolicy_FastFail)
	catalogs := func(txn executor.TxnExecutor) lineageCatalogQuery {
		return func(accountID uint32, sql string) (executor.Result, error) {
			return txn.Exec(sql, stmt.WithAccountID(accountID))
		}
	}
	err := sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		query := catalogs(txn)
		var err error
		dag, err = loadAlterDataBranchDAGWithQuery(query.system, false)
		if err != nil || len(dag.Info) == 0 {
			return err
		}
		edges, err := loadAlterDataBranchLineageEdgesWithQuery(query.system, alterDataBranchLineageEdgeSQL())
		if err != nil {
			return err
		}
		sources, err := loadAlterDataBranchHistoricalSourcesWithQuery(query.system, now)
		if err != nil {
			return err
		}
		batches, err = dag.DiscoverLineageBatches(edges, sources, query.tenantSnapshots, lineageGCBatchSize)
		return err
	}, opts)
	if err != nil {
		return err
	}
	reclaim := func(ids []uint64) error {
		return sqlExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
			return reclaimAlterLineageBatch(dag, ids, now, catalogs(txn))
		}, opts)
	}
	for _, batch := range batches {
		if err := reclaimIndependentLineages(ctx, batch, reclaim); err != nil {
			return err
		}
	}
	return nil
}

// Split only after rollback, in fresh transactions. A logarithmic split
// budget isolates any one busy component without degenerating into one
// transaction per component when a restore locks the entire catalog.
func reclaimIndependentLineages(ctx context.Context, batch databranchutils.LineageBatch, reclaim func([]uint64) error) error {
	splits := bits.Len(uint(len(batch) - 1))
	pending := []databranchutils.LineageBatch{batch}
	for len(pending) > 0 {
		current := pending[0]
		pending = pending[1:]
		err := reclaim(current.IDs())
		if err == nil {
			continue
		}
		if !isLineageGCLockConflict(err) || ctx.Err() != nil {
			return err
		}
		if len(current) > 1 && splits > 0 {
			mid := len(current) / 2
			pending = append(pending, current[:mid], current[mid:])
			splits--
		}
	}
	return nil
}

func reclaimAlterLineageBatch(
	discovered databranchutils.BranchReclaimDag, ids []uint64, now time.Time,
	query lineageCatalogQuery,
) error {
	// Include roots without a row and look in both directions. A new child
	// outside the original component must invalidate the discovery result.
	list := alterCopyCatalogIDList(ids)
	// One excess row is enough to reject a component that grew since discovery.
	locked, err := loadAlterDataBranchDAGRows(query.system, fmt.Sprintf(
		" where table_id in (%s) or p_table_id in (%s) limit %d for update", list, list, len(ids)+1))
	if err != nil {
		return err
	}
	expected := make(map[uint64]databranchutils.BranchReclaimNode, len(ids))
	names := make([]string, 0, len(ids))
	for _, id := range ids {
		if node, ok := discovered.Info[id]; ok {
			expected[id] = node
		}
		names = append(names, sqlquote.String(databranchutils.BranchSnapshotName(id)))
	}
	if !maps.Equal(locked.Info, expected) {
		return nil // Topology or ownership changed. Rediscover on the next pass.
	}

	// Re-evaluate snapshot identity, PITR, tenant and retired branch owners
	// inside the transaction that deletes both sides of the pair.
	edges, err := loadAlterDataBranchLineageEdgesWithQuery(query.system,
		alterDataBranchLineageEdgeSQL()+" and sname in ("+strings.Join(names, ",")+")")
	if err != nil {
		return err
	}
	plan, err := completeAlterLineageCompactionPlan(locked, edges, now, query)
	if err != nil || len(plan.TableIDs) == 0 {
		return err
	}
	for _, sql := range []string{
		databranchutils.BuildAlterLineageSnapshotDeleteSQL(plan.SnapshotNames),
		databranchutils.BuildAlterLineageMetadataDeleteSQL(plan.TableIDs),
	} {
		res, err := query.system(sql)
		res.Close()
		if err != nil {
			return err
		}
	}
	return nil
}
