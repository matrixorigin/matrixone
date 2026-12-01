// Copyright 2022 Matrix Origin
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

package table_function

import (
	"bytes"
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestString(t *testing.T) {
	arg := TableFunction{FuncName: "unnest"}
	arg.String(bytes.NewBuffer(nil))
}

func TestPrepare(t *testing.T) {
	arg := TableFunction{FuncName: "unnest",
		OperatorBase: vm.OperatorBase{
			OperatorInfo: vm.OperatorInfo{
				Idx:     0,
				IsFirst: false,
				IsLast:  false,
			},
		},
	}
	err := arg.Prepare(testutil.NewProc(t))
	require.Error(t, err)
	arg.FuncName = "generate_series"
	err = arg.Prepare(testutil.NewProc(t))
	require.NoError(t, err)
	arg.FuncName = "metadata_scan"
	err = arg.Prepare(testutil.NewProc(t))
	require.NoError(t, err)
	arg.FuncName = "not_exist"
	err = arg.Prepare(testutil.NewProc(t))
	require.Error(t, err)
}

// A pipeline from an older coordinator that carries a removed search table
// function fails to prepare.
func TestPrepareRemovedSearchTableFunction(t *testing.T) {
	for _, name := range []string{"hnsw_search", "cagra_search", "ivfpq_search", "fulltext2_search", "fulltext_index_scan"} {
		arg := TableFunction{FuncName: name}
		err := arg.Prepare(testutil.NewProc(t))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), name)
		require.ErrorContains(t, err, "table function "+name+" is not supported")
		arg.Free(testutil.NewProc(t), false, nil)
	}
}

func TestEvalLimitExpression(t *testing.T) {
	proc := testutil.NewProc(t)
	params := testutil.NewVector(1, types.T_text.ToType(), proc.Mp(), false, []string{"17"})
	proc.SetPrepareParams(params)
	t.Cleanup(func() { params.Free(proc.Mp()) })

	param := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	targetType := plan.Type{Id: int32(types.T_uint64), NotNullable: true}
	limitExpr, err := plan2.BindFuncExprImplByPlanExpr(context.Background(), "cast", []*plan.Expr{
		param,
		{Typ: targetType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
	})
	require.NoError(t, err)

	value, err := evalLimitExpression(proc, limitExpr, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(17), value)

	value, err = evalLimitExpression(proc, nil, 3)
	require.NoError(t, err)
	require.Equal(t, uint64(3), value)

	_, err = evalLimitExpression(proc, plan2.MakePlan2Int64ConstExprWithType(1), 0)
	require.ErrorContains(t, err, "LIMIT must evaluate to uint64")

	nullLimit := &plan.Expr{
		Typ:  targetType,
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
	}
	_, err = evalLimitExpression(proc, nullLimit, 0)
	require.ErrorContains(t, err, "LIMIT cannot be NULL")
}

func TestParseTablePathWithAccount(t *testing.T) {
	tests := []struct {
		name              string
		path              string
		currentDatabase   string
		currentAccountId  uint32
		expectedDb        string
		expectedTable     string
		expectedAccountId uint32
		expectError       bool
		errorContains     string
	}{
		{
			name:              "single part - table only",
			path:              "mytable",
			currentDatabase:   "mydb",
			currentAccountId:  1,
			expectedDb:        "mydb",
			expectedTable:     "mytable",
			expectedAccountId: 1,
			expectError:       false,
		},
		{
			name:             "single part - no database selected",
			path:             "mytable",
			currentDatabase:  "",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "no database selected",
		},
		{
			name:              "two parts - db.table",
			path:              "mydb.mytable",
			currentDatabase:   "otherdb",
			currentAccountId:  1,
			expectedDb:        "mydb",
			expectedTable:     "mytable",
			expectedAccountId: 1,
			expectError:       false,
		},
		{
			name:              "three parts - db.table.account_id (same account)",
			path:              "mydb.mytable.1",
			currentDatabase:   "otherdb",
			currentAccountId:  1,
			expectedDb:        "mydb",
			expectedTable:     "mytable",
			expectedAccountId: 1,
			expectError:       false,
		},
		{
			name:              "three parts - db.table.account_id (sys account queries other)",
			path:              "mydb.mytable.5",
			currentDatabase:   "otherdb",
			currentAccountId:  0, // sys account
			expectedDb:        "mydb",
			expectedTable:     "mytable",
			expectedAccountId: 5,
			expectError:       false,
		},
		{
			name:             "three parts - non-sys account queries other (should fail)",
			path:             "mydb.mytable.2",
			currentDatabase:  "otherdb",
			currentAccountId: 1, // non-sys account
			expectError:      true,
			errorContains:    "only sys account can query stats for other accounts",
		},
		{
			name:             "three parts - invalid account_id format",
			path:             "mydb.mytable.abc",
			currentDatabase:  "otherdb",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "invalid account_id",
		},
		{
			name:             "three parts - account_id trailing junk",
			path:             "mydb.mytable.1junk",
			currentDatabase:  "otherdb",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "invalid account_id",
		},
		{
			name:             "three parts - account_id empty",
			path:             "mydb.mytable.",
			currentDatabase:  "otherdb",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "invalid account_id",
		},
		{
			name:             "three parts - account_id whitespace",
			path:             "mydb.mytable. 1",
			currentDatabase:  "otherdb",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "invalid account_id",
		},
		{
			name:             "three parts - account_id negative",
			path:             "mydb.mytable.-1",
			currentDatabase:  "otherdb",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "invalid account_id",
		},
		{
			name:             "three parts - account_id overflow",
			path:             "mydb.mytable.4294967296",
			currentDatabase:  "otherdb",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "invalid account_id",
		},
		{
			name:             "four parts - too many",
			path:             "mydb.mytable.1.extra",
			currentDatabase:  "otherdb",
			currentAccountId: 1,
			expectError:      true,
			errorContains:    "invalid table path",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			proc.GetSessionInfo().Database = tt.currentDatabase
			proc.Ctx = defines.AttachAccountId(proc.Ctx, tt.currentAccountId)

			db, table, accountId, err := parseTablePathWithAccount(tt.path, proc)

			if tt.expectError {
				require.Error(t, err)
				if tt.errorContains != "" {
					require.Contains(t, err.Error(), tt.errorContains)
				}
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expectedDb, db)
				require.Equal(t, tt.expectedTable, table)
				require.Equal(t, tt.expectedAccountId, accountId)
			}
		})
	}
}

type tableStatsCatalogEngine struct {
	*mock_frontend.MockEngine
	activate func(context.Context, uint32) error
}

func (e *tableStatsCatalogEngine) ActivateTenantCatalog(ctx context.Context, id uint32) error {
	return e.activate(ctx, id)
}

func TestResolveTableStatsKeyUsesRequestedAccountContext(t *testing.T) {
	tests := []struct {
		name           string
		currentAccount uint32
		path           string
		targetAccount  uint32
		expectError    bool
	}{
		{
			name:           "sys queries tenant",
			currentAccount: 0,
			path:           "tenant_db.tenant_table.42",
			targetAccount:  42,
		},
		{
			name:           "tenant queries own account",
			currentAccount: 42,
			path:           "tenant_db.tenant_table.42",
			targetAccount:  42,
		},
		{
			name:           "tenant cannot query another account",
			currentAccount: 42,
			path:           "tenant_db.tenant_table.7",
			expectError:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			proc := testutil.NewProc(t)
			proc.Ctx = defines.AttachAccountId(proc.Ctx, tt.currentAccount)
			originalCtx := proc.Ctx

			var activated []uint32
			eng := &tableStatsCatalogEngine{mock_frontend.NewMockEngine(ctrl), func(ctx context.Context, id uint32) error {
				accountID, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, id, accountID)
				activated = append(activated, id)
				return nil
			}}
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			if tt.expectError {
				// A non-system cross-account request must fail before any engine lookup.
				key, targetCtx, err := resolveTableStatsKey(eng, proc, tt.path)
				require.Error(t, err)
				require.Contains(t, err.Error(), "only sys account can query stats for other accounts")
				require.Empty(t, activated)
				require.Equal(t, pb.StatsInfoKey{}, key)
				require.Nil(t, targetCtx)
				return
			}

			eng.EXPECT().Database(gomock.Any(), "tenant_db", proc.GetTxnOperator()).
				DoAndReturn(func(ctx context.Context, _ string, _ client.TxnOperator) (engine.Database, error) {
					if tt.currentAccount == tt.targetAccount {
						require.Empty(t, activated)
					} else {
						require.Equal(t, []uint32{tt.targetAccount}, activated)
					}
					accountID, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Equal(t, tt.targetAccount, accountID)
					return db, nil
				})
			db.EXPECT().Relation(gomock.Any(), "tenant_table", nil).
				DoAndReturn(func(ctx context.Context, _ string, _ any) (engine.Relation, error) {
					accountID, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Equal(t, tt.targetAccount, accountID)
					return rel, nil
				})
			rel.EXPECT().GetTableName().Return("tenant_table")
			rel.EXPECT().GetTableDef(gomock.Any()).DoAndReturn(func(ctx context.Context) *plan.TableDef {
				accountID, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, tt.targetAccount, accountID)
				return &plan.TableDef{Name: "tenant_table", TableType: catalog.SystemOrdinaryRel}
			})
			rel.EXPECT().GetDBID(gomock.Any()).
				DoAndReturn(func(ctx context.Context) uint64 {
					accountID, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Equal(t, tt.targetAccount, accountID)
					return 1001
				})
			rel.EXPECT().GetTableID(gomock.Any()).
				DoAndReturn(func(ctx context.Context) uint64 {
					accountID, err := defines.GetAccountId(ctx)
					require.NoError(t, err)
					require.Equal(t, tt.targetAccount, accountID)
					return 2002
				})

			key, targetCtx, err := resolveTableStatsKey(eng, proc, tt.path)
			require.NoError(t, err)
			require.Equal(t, pb.StatsInfoKey{
				AccId:      tt.targetAccount,
				DatabaseID: 1001,
				TableID:    2002,
				TableName:  "tenant_table",
				DbName:     "tenant_db",
			}, key)
			accountID, err := defines.GetAccountId(targetCtx)
			require.NoError(t, err)
			require.Equal(t, tt.targetAccount, accountID)
			procAccountID, err := defines.GetAccountId(proc.Ctx)
			require.NoError(t, err)
			require.Equal(t, tt.currentAccount, procAccountID)
			require.Same(t, originalCtx, proc.Ctx)
		})
	}
}

func TestResetAndFreeWithPartiallyInitializedExecutors(t *testing.T) {
	proc := testutil.NewProc(t)
	executor := &stubExpressionExecutor{}
	arg := &TableFunction{}
	arg.ctr.executorsForArgs = []colexec.ExpressionExecutor{executor}

	require.NotPanics(t, func() {
		arg.Reset(proc, false, nil)
	})
	require.Equal(t, 1, executor.resetCount)

	require.NotPanics(t, func() {
		arg.Free(proc, false, nil)
	})
	require.Equal(t, 1, executor.freeCount)
	require.Nil(t, arg.ctr.argVecs)
	require.Nil(t, arg.ctr.executorsForArgs)
}

func TestPrepareReleasesPreviousExecutorsAndState(t *testing.T) {
	proc := testutil.NewProc(t)
	executor := &stubExpressionExecutor{}
	state := &stubTableFunctionState{}
	arg := &TableFunction{FuncName: "unsupported"}
	arg.ctr.executorsForArgs = []colexec.ExpressionExecutor{executor}
	arg.ctr.state = state

	require.Error(t, arg.Prepare(proc))
	require.Equal(t, 1, executor.freeCount)
	require.Equal(t, 1, state.freeCount)
	require.Nil(t, arg.ctr.executorsForArgs)
	require.Nil(t, arg.ctr.state)
}

func TestPreparePreservesOptimizedGenerateSeriesState(t *testing.T) {
	proc := testutil.NewProc(t)
	arg := &TableFunction{
		FuncName: "generate_series",
		CanOpt:   true,
		Attrs:    []string{"result"},
		Rets: []*plan.ColDef{{
			Name: "result",
			Typ:  plan.Type{Id: int32(types.T_int64)},
		}},
	}
	arg.GenerateSeriesCtrNumState(1, 3, 1, 1)

	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 3, result.Batch.RowCount())
	arg.Free(proc, false, nil)
}

func TestSourceTableFunctionResetAfterStartError(t *testing.T) {
	proc := testutil.NewProc(t)
	state := &startErrorState{startErr: moerr.NewInvalidInputNoCtx("invalid argument")}
	arg := &TableFunction{}
	arg.ctr.state = state

	_, err := arg.Call(proc)
	require.ErrorContains(t, err, "invalid argument")
	require.True(t, arg.ctr.isDone)

	arg.Reset(proc, true, err)
	state.startErr = nil

	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.NotNil(t, result.Batch)
	require.Equal(t, 1, result.Batch.RowCount())
	require.Equal(t, 2, state.startCount)
}

func TestGenerateSeriesPrepareFaultLeavesPartialInitSafeToFree(t *testing.T) {
	proc := testutil.NewProc(t)
	fault.Enable()
	defer fault.Disable()

	require.NoError(t, fault.AddFaultPoint(proc.Ctx, "fj/cn/generate_series_partial_prepare", ":::", "echo", 0, "apply teardown repro", false))
	defer func() {
		_, err := fault.RemoveFaultPoint(proc.Ctx, "fj/cn/generate_series_partial_prepare")
		require.NoError(t, err)
	}()

	arg := &TableFunction{
		Args: []*plan.Expr{
			plan2.MakePlan2Int64ConstExprWithType(1),
			plan2.MakePlan2Int64ConstExprWithType(3),
		},
	}

	state, err := generateSeriesPrepare(proc, arg)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
	require.NotNil(t, state)
	require.NotNil(t, arg.ctr.executorsForArgs)
	require.Nil(t, arg.ctr.argVecs)

	require.NotPanics(t, func() {
		arg.Free(proc, false, nil)
	})
}

type stubExpressionExecutor struct {
	resetCount int
	freeCount  int
}

type startErrorState struct {
	startErr   error
	startCount int
	called     bool
}

func (s *startErrorState) start(*TableFunction, *process.Process, int, process.Analyzer) error {
	s.startCount++
	return s.startErr
}

func (s *startErrorState) call(*TableFunction, *process.Process) (vm.CallResult, error) {
	if s.called {
		return vm.CancelResult, nil
	}
	s.called = true
	bat := batch.NewWithSize(0)
	bat.SetRowCount(1)
	return vm.CallResult{Status: vm.ExecNext, Batch: bat}, nil
}

func (s *startErrorState) end(*TableFunction, *process.Process) error { return nil }

func (s *startErrorState) reset(*TableFunction, *process.Process) { s.called = false }

func (s *startErrorState) free(*TableFunction, *process.Process, bool, error) {}

type stubTableFunctionState struct {
	freeCount int
}

func (*stubTableFunctionState) start(*TableFunction, *process.Process, int, process.Analyzer) error {
	return nil
}

func (*stubTableFunctionState) call(*TableFunction, *process.Process) (vm.CallResult, error) {
	return vm.CancelResult, nil
}

func (*stubTableFunctionState) end(*TableFunction, *process.Process) error { return nil }

func (*stubTableFunctionState) reset(*TableFunction, *process.Process) {}

func (s *stubTableFunctionState) free(*TableFunction, *process.Process, bool, error) {
	s.freeCount++
}

func (s *stubExpressionExecutor) Eval(*process.Process, []*batch.Batch, *bitmap.Bitmap) (*vector.Vector, error) {
	return nil, nil
}

func (s *stubExpressionExecutor) EvalWithoutResultReusing(*process.Process, []*batch.Batch, *bitmap.Bitmap) (*vector.Vector, error) {
	return nil, nil
}

func (s *stubExpressionExecutor) ResetForNextQuery() {
	s.resetCount++
}

func (s *stubExpressionExecutor) Free() {
	s.freeCount++
}

func (s *stubExpressionExecutor) IsColumnExpr() bool {
	return false
}

func (s *stubExpressionExecutor) TypeName() string {
	return "stub"
}
