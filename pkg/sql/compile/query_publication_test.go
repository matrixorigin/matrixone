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

package compile

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executor_test "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/stretchr/testify/require"
)

func TestRemapQueryPublicationCopyUsesColumnMapping(t *testing.T) {
	tp := plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1}
	originalColumn := &plan.ColDef{Name: "used", ColId: 10, Seqnum: 1, Typ: tp}
	newColumn := &plan.ColDef{Name: "used", ColId: 20, Seqnum: 0, Typ: tp}
	old := &plan.TableDef{TblId: 2, LogicalId: 1, Cols: []*plan.ColDef{originalColumn}}
	newTable := &plan.TableDef{TblId: 3, LogicalId: 1, Cols: []*plan.ColDef{newColumn}}
	definition := func() *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{{
			Name: "source", LogicalID: 1, PhysicalID: 2, Columns: []pubsub.QueryPublicationColumn{{Name: "used", Type: tp, Sequence: 1}},
		}}}
	}

	preserved := definition()
	require.True(t, remapQueryPublicationSource(preserved, "source", old, newTable, map[uint64]*plan.ColDef{10: newColumn}, false))
	require.Equal(t, uint32(0), preserved.Sources[0].Columns[0].Sequence)
	require.Equal(t, uint64(3), preserved.Sources[0].PhysicalID)

	replaced := definition()
	samePosition := *newColumn
	samePosition.Seqnum = 1
	newTable.Cols[0] = &samePosition
	require.True(t, remapQueryPublicationSource(replaced, "source", old, newTable, nil, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, replaced.Sources[0].Columns[0].Sequence)

	later := &plan.TableDef{TblId: 4, LogicalId: 1, Cols: []*plan.ColDef{originalColumn}}
	require.True(t, remapQueryPublicationSource(replaced, "source", newTable, later, map[uint64]*plan.ColDef{20: originalColumn}, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, replaced.Sources[0].Columns[0].Sequence)

	inPlace := definition()
	changed := *originalColumn
	changed.Typ.NotNullable = true
	require.True(t, remapQueryPublicationSource(inPlace, "source", old, &plan.TableDef{TblId: 2, LogicalId: 1, Cols: []*plan.ColDef{&changed}}, nil, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, inPlace.Sources[0].Columns[0].Sequence)

	constant := definition()
	constant.Sources[0].Columns = nil
	require.True(t, remapQueryPublicationSource(constant, "source", old, nil, nil, true))
	require.Equal(t, pubsub.InvalidQueryPublicationTable, constant.Sources[0].LogicalID)
}

func TestQueryPublicationDependencyUpdateSkipsSystemUpgradeTables(t *testing.T) {
	def := &plan.TableDef{TblId: 40000, DbId: 30000, TableType: catalog.SystemOrdinaryRel}
	for _, table := range []struct{ db, name string }{
		{"system", "statement_info"},
		{"system_metrics", "metric"},
		{"mo_task", "sys_async_task"},
		{"mo_catalog", "mo_pubs"},
		{"information_schema", "table_constraints"},
		{"mysql", "user"},
	} {
		t.Run(table.db, func(t *testing.T) {
			// No process or catalog exists. A lookup here would require the
			// new columns before these historical upgrades install them.
			var c Compile
			require.False(t, queryPublicationDependencySource(table.db, table.name, def))
			require.NoError(t, c.updateQueryPublicationDependencies(table.db, table.name, def, nil, nil, true))
		})
	}
}

func TestDropDatabaseChecksCurrentQueryPublicationIdentity(t *testing.T) {
	const probe = "select 1 from mo_catalog.mo_pubs where account_id=4 and database_id=18 and scope_kind=1 limit 1"
	t.Run("registration became visible", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{}}
		c := newAlterCopyPrecheckCompile(t, ctrl, backend)
		backend.results[probe] = newAlterCopyFixedResult(t, c.proc.Mp(), types.T_int64.ToType(), []int64{1})
		require.ErrorContains(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"),
			"can not drop database 'source' which is publishing")
		require.Equal(t, []string{probe}, backend.executedSQLs)
	})
	t.Run("empty set or probe error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := &alterCopyInsertSpyExecutor{errs: map[string]error{}}
		c := newAlterCopyPrecheckCompile(t, ctrl, backend)
		require.NoError(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"))
		failure := errors.New("catalog read failed")
		backend.errs[probe] = failure
		require.ErrorIs(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"), failure)
	})
}

func TestQueryPublicationDDLPublisherLockUsesOneExactRow(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := executor_test.NewMockSQLExecutor(ctrl)
	c := newAlterCopyPrecheckCompile(t, ctrl, backend)
	original := c.proc.Ctx
	for _, tc := range []struct {
		account uint32
		query   string
		rows    uint64
		mode    txn.TxnMode
	}{
		{30, "update mo_catalog.mo_account set comments=comments where account_id=30", 1, txn.TxnMode_Optimistic},
		{31, "update mo_catalog.mo_account set comments=comments where account_id=31", 1, txn.TxnMode_Pessimistic},
		{32, "update mo_catalog.mo_account set comments=comments where account_id=32", 0, txn.TxnMode_Optimistic},
	} {
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: tc.mode, Isolation: txn.TxnIsolation_SI})
		c.proc.Base.TxnOperator = txnOp
		backend.EXPECT().Exec(gomock.Any(), tc.query, gomock.Any()).
			DoAndReturn(func(ctx context.Context, _ string, options executor.Options) (executor.Result, error) {
				require.True(t, defines.ExactCatalogRows(ctx))
				require.Equal(t, uint32(catalog.System_Account), options.AccountID())
				require.Equal(t, c.proc.GetTxnOperator(), options.Txn())
				return executor.Result{AffectedRows: tc.rows}, nil
			})
		err := c.lockQueryPublicationPublisher(tc.account)
		if tc.rows == 0 {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry))
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, original, c.proc.Ctx)
	}
}

func TestQueryPublicationDDLPublisherSharesExactRowInPessimisticRC(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := executor_test.NewMockSQLExecutor(ctrl)
	c := newAlterCopyPrecheckCompile(t, ctrl, backend)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC}).AnyTimes()
	c.proc.Base.TxnOperator = txnOp
	const sql = "select account_id from mo_catalog.mo_account where account_id=30 for share"
	original := c.proc.Ctx
	for _, tc := range []struct {
		name  string
		batch [][]int32
		want  bool
	}{
		{name: "publisher", batch: [][]int32{{30}}, want: true},
		{name: "missing publisher"},
		{name: "different publisher", batch: [][]int32{{31}}},
		{name: "more than one result", batch: [][]int32{{30}, {30}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend.EXPECT().Exec(gomock.Any(), sql, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ string, options executor.Options) (executor.Result, error) {
					require.True(t, defines.ExactCatalogRows(ctx))
					require.Equal(t, uint32(catalog.System_Account), options.AccountID())
					require.Same(t, txnOp, options.Txn())
					rows := executor.NewMemResult([]types.Type{types.T_int32.ToType()}, c.proc.Mp())
					for _, values := range tc.batch {
						rows.NewBatchWithRowCount(len(values))
						require.NoError(t, executor.AppendFixedRows(rows, 0, values))
					}
					return rows.GetResult(), nil
				})
			err := c.lockQueryPublicationPublisher(30)
			if tc.want {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "%v", err)
			}
			require.Equal(t, original, c.proc.Ctx)
		})
	}
}

func TestQueryPublicationDependencyUpdateLocksOnlyMatchingPublication(t *testing.T) {
	const candidates = "select pub_name,query_definition from mo_catalog.mo_pubs where account_id=0 and database_id=18 and scope_kind=1 order by pub_name"
	const point = "account_id=0 and database_id=18 and scope_kind=1 and pub_name='matching'"
	const lock = "select query_definition from mo_catalog.mo_pubs where " + point + " for update"
	old := &plan.TableDef{TblId: 40000, LogicalId: 10, DbId: 18, TableType: catalog.SystemOrdinaryRel}
	replacement := &plan.TableDef{TblId: 40010, LogicalId: 10}
	source := pubsub.QueryPublicationSource{Name: "source", LogicalID: 10, PhysicalID: 40000}
	other := pubsub.QueryPublicationSource{Name: "other", LogicalID: 20, PhysicalID: 40001}
	definition := func(sources ...pubsub.QueryPublicationSource) string {
		result, err := json.Marshal(&pubsub.QueryPublicationDefinition{
			Version: pubsub.QueryPublicationVersion, ID: "01234567-89ab-cdef-0123-456789abcdef", SQL: "select 1",
			Sources: sources,
			Columns: []pubsub.QueryPublicationColumn{{Name: "constant", Type: plan.Type{Id: int32(types.T_int32)}}},
		})
		require.NoError(t, err)
		return string(result)
	}
	before := definition(source, other)
	other.PhysicalID = 40011
	current := definition(source, other)
	source.PhysicalID = 40010
	updated := "update mo_catalog.mo_pubs set query_definition=unhex('" + hex.EncodeToString([]byte(definition(source, other))) + "') where " + point
	for _, tc := range []struct {
		name    string
		current string
		lockErr error
	}{
		{name: "merge with the other source update", current: current},
		{name: "dropped publication"},
		{name: "retry after lock wait", lockErr: moerr.NewTxnNeedRetry(t.Context())},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := executor_test.NewMockSQLExecutor(ctrl)
			c := newAlterCopyPrecheckCompile(t, ctrl, backend)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC})
			c.proc.Base.TxnOperator = txnOp
			textType := types.T_varchar.ToType()
			readCandidates := backend.EXPECT().Exec(gomock.Any(), candidates, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
					require.False(t, defines.ExactCatalogRows(ctx))
					rows := executor.NewMemResult([]types.Type{textType, textType}, c.proc.Mp())
					rows.NewBatchWithRowCount(2)
					require.NoError(t, executor.AppendStringRows(rows, 0, []string{"matching", "unrelated"}))
					require.NoError(t, executor.AppendStringRows(rows, 1, []string{before, definition(other)}))
					return rows.GetResult(), nil
				})
			lockCurrent := backend.EXPECT().Exec(gomock.Any(), lock, gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
					require.True(t, defines.ExactCatalogRows(ctx))
					if tc.current == "" {
						return executor.Result{}, tc.lockErr
					}
					rows := executor.NewMemResult([]types.Type{textType}, c.proc.Mp())
					rows.NewBatchWithRowCount(1)
					require.NoError(t, executor.AppendStringRows(rows, 0, []string{tc.current}))
					return rows.GetResult(), nil
				}).After(readCandidates)
			if tc.current != "" {
				backend.EXPECT().Exec(gomock.Any(), updated, gomock.Any()).
					DoAndReturn(func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
						require.True(t, defines.ExactCatalogRows(ctx))
						return executor.Result{AffectedRows: 1}, nil
					}).After(lockCurrent)
			}
			err := c.updateQueryPublicationDependencies("source_db", "source", old, replacement, nil, false)
			require.ErrorIs(t, err, tc.lockErr)
		})
	}
}

func TestQueryPublicationRestoreDDLReusesPublisherWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := executor_test.NewMockSQLExecutor(ctrl)
	c := newAlterCopyPrecheckCompile(t, ctrl, backend)
	c.proc.Ctx = defines.WithQueryPublicationPublisherLocks(c.proc.Ctx, map[uint32]struct{}{10: {}})
	require.NoError(t, c.lockQueryPublicationPublisher(10))
	query := pubsub.QueryPublicationPublisherLockSQL(11)
	backend.EXPECT().Exec(gomock.Any(), query, gomock.Any()).Return(executor.Result{AffectedRows: 1}, nil)
	require.NoError(t, c.lockQueryPublicationPublisher(11))
}

func TestQueryPublicationInplaceIdentityIgnoresEmptyActions(t *testing.T) {
	empty := []*plan.AlterTable_Action{nil, {}}
	require.False(t, changesQueryPublicationSourceIdentity(empty))
	require.False(t, changesQueryPublicationSourceIdentity(append(empty,
		&plan.AlterTable_Action{Action: &plan.AlterTable_Action_AlterComment{AlterComment: &plan.AlterTableComment{}}})))
	for _, identityChange := range []*plan.AlterTable_Action{
		{Action: &plan.AlterTable_Action_AlterReplaceDef{AlterReplaceDef: &plan.AlterReplaceDef{}}},
		{Action: &plan.AlterTable_Action_AlterRenameColumn{AlterRenameColumn: &plan.AlterRenameColumn{}}},
		{Action: &plan.AlterTable_Action_AlterName{AlterName: &plan.AlterTableName{}}},
	} {
		require.True(t, changesQueryPublicationSourceIdentity(append(empty, identityChange)))
	}
}
