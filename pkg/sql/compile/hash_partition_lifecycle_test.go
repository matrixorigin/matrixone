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
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestAlterPartitionRedefinitionLifecycleAdmission(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(proc.Ctx, catalog.System_Account)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.TxnOperator = op
	op.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC}).AnyTimes()
	op.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
	op.EXPECT().CreateTS().Return(timestamp.Timestamp{}).AnyTimes()
	op.EXPECT().AddWaitLock(gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(1)).AnyTimes()
	op.EXPECT().RemoveWaitLock(uint64(1)).AnyTimes()
	op.EXPECT().AddLockTable(gomock.Any()).Return(nil).AnyTimes()
	op.EXPECT().Snapshot().Return(txn.CNTxnSnapshot{}, nil).AnyTimes()
	eng := newStubEngine()
	eng.dbs[catalog.MO_CATALOG].rels[catalog.MO_TABLES].tableID = catalog.MO_TABLES_ID
	const registryID = 99
	registry := newStubRelation(catalog.MO_FEATURE_REGISTRY)
	registry.tableID = registryID
	eng.dbs[catalog.MO_CATALOG].rels[catalog.MO_FEATURE_REGISTRY] = registry
	stop := errors.New("stop at snapshot lifecycle gate")
	var tables []uint64
	proc.Base.LockService = lifecycleAdmissionLockService{lockFn: func(table uint64, opts lock.LockOptions) (lock.Result, error) {
		tables = append(tables, table)
		if table == registryID {
			require.Equal(t, lock.WaitPolicy_Wait, opts.Policy)
			require.Equal(t, lock.LockMode_Exclusive, opts.Mode)
			return lock.Result{}, stop
		}
		require.Equal(t, uint64(catalog.MO_TABLES_ID), table)
		require.Equal(t, lock.LockMode_Shared, opts.Mode)
		return lock.Result{LockedOn: lock.LockTable{Table: table, Valid: true, Version: 1}}, nil
	}}
	proc.Base.PartitionService = partitionRedefinitionService{}
	stubs := gostub.New()
	defer stubs.Reset()
	stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error {
		return errors.New("database lock attempted before lifecycle gate")
	})
	qry := &plan.AlterTable{
		Database:       "db",
		TableDef:       &plan.TableDef{Name: "h", TblId: 42, FeatureFlag: features.Partitioned},
		RawSQL:         "alter table h partition by hash(id) partitions 4",
		AlterPartition: &plan.AlterPartitionOption{AlterType: plan.AlterPartitionType_RedefinePartitionTables},
	}
	scope := &Scope{Plan: &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
		DdlType:    plan.DataDefinition_ALTER_TABLE,
		Definition: &plan.DataDefinition_AlterTable{AlterTable: qry},
	}}}}
	require.ErrorIs(t, scope.AlterTable(&Compile{proc: proc, e: eng}), stop)
	require.Equal(t, []uint64{catalog.MO_TABLES_ID, registryID}, tables)
}
