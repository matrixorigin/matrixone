// Copyright 2024 Matrix Origin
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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type partitionRedefinitionService struct {
	partitionservice.PartitionService
	redefine func(context.Context, uint64, *tree.PartitionOption, client.TxnOperator) error
}

func (s partitionRedefinitionService) Enabled() bool { return true }

func (s partitionRedefinitionService) Redefine(
	ctx context.Context, tableID uint64, option *tree.PartitionOption, txn client.TxnOperator, _ partitionservice.RedefinitionOptions,
) error {
	return s.redefine(ctx, tableID, option, txn)
}

func TestAlterPartitionRedefinitionLocks(t *testing.T) {
	redefineError := errors.New("redefine stopped")
	for _, tc := range []struct {
		name      string
		failAt    string
		lockError error
		want      []string
	}{
		{name: "success", lockError: redefineError, want: []string{"database", "catalog table", "resolve source", "source", "redefine"}},
		{name: "database retry", failAt: "database", lockError: moerr.NewTxnNeedRetryNoCtx(), want: []string{"database"}},
		{name: "catalog table retry", failAt: "catalog table", lockError: moerr.NewTxnNeedRetryNoCtx(), want: []string{"database", "catalog table"}},
		{name: "source retry", failAt: "source", lockError: moerr.NewTxnNeedRetryNoCtx(), want: []string{"database", "catalog table", "resolve source", "source"}},
		{name: "other lock error", failAt: "catalog table", lockError: errors.New("catalog lock failed"), want: []string{"database", "catalog table"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			proc.Ctx = defines.AttachAccountId(proc.Ctx, 0)
			proc.ReplaceTopCtx(proc.Ctx)
			_, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
			proc.Base.TxnOperator = txnOp
			eng := mock_frontend.NewMockEngine(ctrl)
			source := mock_frontend.NewMockRelation(ctrl)
			const dbName, tableName, tableID = "db", "h", uint64(42)
			// The existing lock-order test stops at redefine. Supply the empty
			// lineage catalog and its lifecycle barrier to reach that boundary.
			rt := moruntime.ServiceRuntime(proc.GetService())
			sqlExec := executor.NewMemExecutor(func(string) (executor.Result, error) {
				return executor.Result{}, nil
			})
			previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
			t.Cleanup(func() {
				if hadPrevious {
					rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
				} else {
					rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
				}
			})
			if tc.failAt == "" {
				txnOp.(*mock_frontend.MockTxnOperator).EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
				mockDB := mock_frontend.NewMockDatabase(ctrl)
				eng.EXPECT().Database(gomock.Any(), dbName, txnOp).Return(mockDB, nil)
				mockDB.EXPECT().Relation(gomock.Any(), tableName, nil).Return(source, nil)
				source.EXPECT().GetTableID(gomock.Any()).Return(tableID)
				source.EXPECT().GetTableIdentity().Return(defines.TableIdentity{LogicalID: tableID})
				source.EXPECT().GetDBID(gomock.Any()).Return(uint64(1))
			}
			var steps []string
			takeLock := func(step string) error {
				steps = append(steps, step)
				if tc.failAt == step {
					return tc.lockError
				}
				return nil
			}
			if tc.failAt != "database" && tc.failAt != "catalog table" {
				eng.EXPECT().GetRelationById(gomock.Any(), txnOp, tableID).
					DoAndReturn(func(context.Context, client.TxnOperator, uint64) (string, string, engine.Relation, error) {
						steps = append(steps, "resolve source")
						return dbName, tableName, source, nil
					})
			}
			proc.Base.PartitionService = partitionRedefinitionService{
				redefine: func(_ context.Context, id uint64, option *tree.PartitionOption, op client.TxnOperator) error {
					steps = append(steps, "redefine")
					require.Equal(t, tableID, id)
					require.Equal(t, uint64(4), option.PartBy.Num)
					require.Same(t, txnOp, op)
					return redefineError
				},
			}
			stubs := gostub.New()
			defer stubs.Reset()
			stubs.Stub(&lockMoDatabase, func(_ *Compile, db string, mode lock.LockMode) error {
				require.Equal(t, dbName, db)
				require.Equal(t, lock.LockMode_Shared, mode)
				return takeLock("database")
			})
			stubs.Stub(&lockMoTable, func(_ *Compile, db, table string, mode lock.LockMode) error {
				require.Equal(t, dbName, db)
				require.Equal(t, tableName, table)
				require.Equal(t, lock.LockMode_Exclusive, mode)
				return takeLock("catalog table")
			})
			stubs.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, rel engine.Relation, db string, defChanged bool) error {
				require.Equal(t, dbName, db)
				require.Same(t, source, rel)
				require.True(t, defChanged)
				return takeLock("source")
			})
			qry := &plan2.AlterTable{
				Database:       dbName,
				TableDef:       &plan2.TableDef{Name: tableName, TblId: tableID, FeatureFlag: features.Partitioned},
				RawSQL:         "alter table h partition by hash(id) partitions 4",
				AlterPartition: &plan2.AlterPartitionOption{AlterType: plan2.AlterPartitionType_RedefinePartitionTables},
			}
			scope := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType:    plan2.DataDefinition_ALTER_TABLE,
				Definition: &plan2.DataDefinition_AlterTable{AlterTable: qry},
			}}}}
			err := scope.AlterTable(&Compile{proc: proc, e: eng})
			require.Equal(t, tc.want, steps)
			if moerr.IsMoErrCode(tc.lockError, moerr.ErrTxnNeedRetry) {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
			} else {
				require.ErrorIs(t, err, tc.lockError)
			}
		})
	}
}
