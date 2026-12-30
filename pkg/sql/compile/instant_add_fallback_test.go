// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compile

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestCompileDoesNotRetryInstantAddCopyFallback(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	var rollbackLastStmtCalls atomic.Int32
	ws := &Ws{
		rollbackLastStatement: func(context.Context) error {
			rollbackLastStmtCalls.Add(1)
			return nil
		},
	}

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{
		ID:        []byte{1, 2, 3, 4},
		Mode:      txn.TxnMode_Pessimistic,
		Isolation: txn.TxnIsolation_RC,
	}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()
	txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	fallbackErr := plan2.NewInstantAddCopyFallback("concurrent publication")
	eng.EXPECT().Database(gomock.Any(), "db1", txnOp).Return(nil, fallbackErr).Times(1)

	proc := testutil.NewProcess(t)
	proc.Base.TxnOperator = txnOp
	proc.ReplaceTopCtx(context.Background())

	c := NewCompile("test-addr", "db1", "alter table t1 add column c2 int", "sys", "root", eng, proc, &tree.AlterTable{}, false, nil, time.Now())
	defer c.Release()
	c.execType = plan2.ExecTypeTP
	c.pn = &plan.Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_ALTER_TABLE,
				Definition: &plan.DataDefinition_AlterTable{
					AlterTable: &plan.AlterTable{
						Database: "db1",
						TableDef: &plan.TableDef{Name: "t1"},
					},
				},
			},
		},
	}
	var buildPlanCalls atomic.Int32
	c.SetBuildPlanFunc(func(context.Context) (*plan.Plan, error) {
		buildPlanCalls.Add(1)
		return c.pn, nil
	})
	c.scopes = []*Scope{
		{
			Magic: AlterTable,
			Plan:  c.pn,
			Proc:  proc,
		},
	}

	// Verify canRetry/isRetryErr explicitly reject ErrInstantAddCopyFallback even
	// in RC mode and even when joined with ErrTxnNeedRetry.
	require.False(t, c.isRetryErr(plan2.ErrInstantAddCopyFallback))
	require.False(t, c.canRetry(fallbackErr))
	require.False(t, c.canRetry(errors.Join(moerr.NewTxnNeedRetryNoCtx(), fallbackErr)))
	// Sanity-check that ordinary RC ErrTxnNeedRetry IS still retryable.
	require.True(t, c.canRetry(moerr.NewTxnNeedRetryNoCtx()))

	// Execute through the full Compile.Run loop and verify the sentinel
	// propagates directly out without invoking RollbackLastStatement or rebuild.
	res, err := c.Run(0)
	require.Nil(t, res)
	require.Error(t, err)
	require.True(t, plan2.IsInstantAddCopyFallback(err), "expected ErrInstantAddCopyFallback to propagate untouched, got %v", err)
	require.ErrorIs(t, err, plan2.ErrInstantAddCopyFallback)
	require.Zero(t, rollbackLastStmtCalls.Load(), "Compile.Run must NOT intercept ErrInstantAddCopyFallback into RollbackLastStatement retry")
	require.Zero(t, buildPlanCalls.Load(), "Compile.Run must NOT rebuild plan inside statement retry for ErrInstantAddCopyFallback")
	require.Zero(t, c.retryTimes)
}

func TestInstantAddRejectAndPostAdmissionRetryGuard(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.ReplaceTopCtx(t.Context())
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{
		Mode:      txn.TxnMode_Pessimistic,
		Isolation: txn.TxnIsolation_RC,
	}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	for _, tc := range []struct {
		sql      string
		explicit bool
	}{
		{sql: "ALTER TABLE t ADD COLUMN c INT", explicit: false},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=DEFAULT", explicit: false},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT, ALGORITHM=DEFAULT", explicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=INSTANT", explicit: true},
		{sql: "ALTER TABLE t ADD COLUMN c INT, ALGORITHM=DEFAULT, ALGORITHM=INSTANT", explicit: true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			c := &Compile{proc: proc, stmt: stmt}
			require.Equal(t, tc.explicit, c.isExplicitInstantAlgorithm())
			rej := c.rejectInstantAdd("test reason")
			if tc.explicit {
				require.False(t, plan2.IsInstantAddCopyFallback(rej))
				require.ErrorContains(t, rej, "ALGORITHM=INSTANT is not supported. Reason: test reason.")
			} else {
				require.True(t, plan2.IsInstantAddCopyFallback(rej))
				require.ErrorContains(t, rej, "test reason")
			}
		})
	}

	// Once A-X is held (c.disableRetry = true), Compile.canRetry must refuse
	// both ErrTxnNeedRetry and ErrTxnNeedRetryWithDefChanged so Compile.Run
	// never retries or rebuilds COPY while holding A-X (I2 & I4).
	c := &Compile{proc: proc, disableRetry: true}
	require.False(t, c.canRetry(moerr.NewTxnNeedRetryNoCtx()))
	require.False(t, c.canRetry(moerr.NewTxnNeedRetryWithDefChangedNoCtx()))
}

func TestCompileRunStopsRetryWhenRetryCompileDisablesRetryAfterAdmission(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	var rollbackLastStmtCalls atomic.Int32
	ws := &Ws{
		rollbackLastStatement: func(context.Context) error {
			rollbackLastStmtCalls.Add(1)
			return nil
		},
	}

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{
		ID:        []byte{5, 6, 7, 8},
		Mode:      txn.TxnMode_Pessimistic,
		Isolation: txn.TxnIsolation_RC,
	}).AnyTimes()
	txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{
		Autocommit: true,
		ByBegin:    false,
	}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()
	txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
	txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()

	stmt, err := mysql.ParseOne(t.Context(), "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INSTANT", 1)
	require.NoError(t, err)

	makePlan := func(ver uint32) *plan.Plan {
		return &plan.Plan{
			Plan: &plan.Plan_Ddl{
				Ddl: &plan.DataDefinition{
					DdlType: plan.DataDefinition_ALTER_TABLE,
					Definition: &plan.DataDefinition_AlterTable{
						AlterTable: &plan.AlterTable{
							Database:      "db1",
							AlgorithmType: plan.AlterTable_INSTANT,
							TableDef: &plan.TableDef{
								TblId:   100,
								Name:    "t1",
								Version: ver,
							},
							Actions: []*plan.AlterTable_Action{
								{
									Action: &plan.AlterTable_Action_AddColumn{
										AddColumn: &plan.AlterAddColumn{
											Name: "c2",
											Pos:  1,
										},
									},
								},
							},
						},
					},
				},
			},
		}
	}

	// Attempt 1 sees version drift (plan=1 vs live=2) BEFORE acquiring A-X, so
	// explicit ALGORITHM=INSTANT returns ErrTxnNeedRetryWithDefChanged and
	// Compile.Run retries via buildRetryCompile into a distinct retry compile
	// instance (runC != c).
	// Attempt 2 matches version=2 on runC, sets runC.disableRetry = true BEFORE
	// calling lockSchemaEvolutionAdmission, and simulates a retryable error
	// inside lockSchemaEvolutionAdmission (e.g., TN read barrier / snapshot
	// advance after acquiring A-X). Compile.Run MUST check !runC.disableRetry
	// and stop immediately without issuing a second retry (H1).
	var attemptCompile []*Compile
	var admissionCalls atomic.Int32
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(comp *Compile, _ string, _ lock.LockMode) error {
		attemptCompile = append(attemptCompile, comp)
		return nil
	})
	stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
	stubs.Stub(&lockTableForSnapshotRefresh, func(context.Context, engine.Engine, *process.Process, engine.Relation, string, bool) error {
		return nil
	})

	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		TblId:   100,
		Name:    "t1",
		Version: 2,
	}).AnyTimes()
	rel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{
		NextColSeqnum: 2,
	}).AnyTimes()

	db := mock_frontend.NewMockDatabase(ctrl)
	db.EXPECT().Relation(gomock.Any(), "t1", nil).Return(rel, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db1", txnOp).Return(db, nil).AnyTimes()

	proc := testutil.NewProcess(t)
	proc.Base.TxnOperator = txnOp
	proc.ReplaceTopCtx(t.Context())

	c := NewCompile("test-addr", "db1", "ALTER TABLE t1 ADD COLUMN c2 INT, ALGORITHM=INSTANT", "sys", "root", eng, proc, stmt, false, nil, time.Now())
	defer c.Release()
	c.execType = plan2.ExecTypeTP
	c.pn = makePlan(1)
	c.scopes = []*Scope{
		{
			Magic: AlterTable,
			Plan:  c.pn,
			Proc:  proc,
		},
	}

	var buildPlanCalls atomic.Int32
	c.SetBuildPlanFunc(func(context.Context) (*plan.Plan, error) {
		buildPlanCalls.Add(1)
		return makePlan(2), nil
	})

	stubs.Stub(&lockSchemaEvolutionAdmission, func(ctx context.Context, _ engine.Engine, _ *process.Process, _ lock.LockMode) error {
		admissionCalls.Add(1)
		require.Len(t, attemptCompile, 2, "expected attempt 2 to be the first to reach global A-X")
		runC := attemptCompile[1]
		require.NotSame(t, c, runC, "buildRetryCompile must execute attempt 2 on a distinct Compile instance")
		require.False(t, c.disableRetry, "original Compile c did not acquire A-X and still has disableRetry=false")
		require.True(t, runC.disableRetry, "alterTableInstantAdd must set disableRetry=true BEFORE calling lockSchemaEvolutionAdmission")
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	})

	res, err := c.Run(0)
	require.Nil(t, res)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "got %v", err)
	require.EqualValues(t, 1, admissionCalls.Load(), "attempt 2 must stop after lockSchemaEvolutionAdmission fails")
	require.EqualValues(t, 1, rollbackLastStmtCalls.Load(), "only attempt 1 (pre-A-X) may roll back and retry")
	require.EqualValues(t, 1, buildPlanCalls.Load(), "must not rebuild plan a second time after runC disables retry")
	require.Equal(t, 1, c.retryTimes)
}
