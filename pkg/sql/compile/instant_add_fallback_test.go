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
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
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
