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
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestComposeAdjustTableExtraFuncs(t *testing.T) {
	require.Nil(t, composeAdjustTableExtraFuncs())
	require.Nil(t, composeAdjustTableExtraFuncs(nil, nil))

	single := composeAdjustTableExtraFuncs(nil, func(extra *api.SchemaExtra) error {
		extra.FeatureFlag |= features.Partition
		return nil
	}, nil)
	require.NotNil(t, single)
	ex := &api.SchemaExtra{}
	require.NoError(t, single(ex))
	require.True(t, features.IsPartition(ex.FeatureFlag))

	var order []string
	composed := composeAdjustTableExtraFuncs(
		func(extra *api.SchemaExtra) error {
			order = append(order, "first")
			extra.FeatureFlag |= features.Partition
			extra.ParentTableID = 100
			return nil
		},
		func(extra *api.SchemaExtra) error {
			order = append(order, "second")
			extra.ParentTableID = 200
			extra.TruncateOriginTableId = 300
			return nil
		},
	)
	ex = &api.SchemaExtra{}
	require.NoError(t, composed(ex))
	require.Equal(t, []string{"first", "second"}, order)
	require.True(t, features.IsPartition(ex.FeatureFlag))
	require.Equal(t, uint64(200), ex.ParentTableID)
	require.Equal(t, uint64(300), ex.TruncateOriginTableId)

	wantErr := errors.New("adjust failed")
	secondCalled := false
	failing := composeAdjustTableExtraFuncs(
		func(*api.SchemaExtra) error { return wantErr },
		func(*api.SchemaExtra) error {
			secondCalled = true
			return nil
		},
	)
	require.ErrorIs(t, failing(&api.SchemaExtra{}), wantErr)
	require.False(t, secondCalled)
}

func TestBuildTruncateTableExtraAdjuster(t *testing.T) {
	t.Run("ordinary_without_publication_or_inherited_is_nil", func(t *testing.T) {
		fn := buildTruncateTableExtraAdjuster(&api.SchemaExtra{}, nil, false, 0, 10, 0)
		require.Nil(t, fn)
	})

	t.Run("preserves_partition_from_source_without_inherited", func(t *testing.T) {
		source := &api.SchemaExtra{
			FeatureFlag:   features.Partition,
			ParentTableID: 777,
		}
		fn := buildTruncateTableExtraAdjuster(source, nil, false, 888, 10, 0)
		require.NotNil(t, fn)
		dst := &api.SchemaExtra{}
		require.NoError(t, fn(dst))
		require.True(t, features.IsPartition(dst.FeatureFlag))
		require.Equal(t, uint64(777), dst.ParentTableID)
		require.Zero(t, dst.TruncateOriginTableId)
	})

	t.Run("propagates_inherited_adjuster_even_when_source_missing_flag", func(t *testing.T) {
		fn := buildTruncateTableExtraAdjuster(
			&api.SchemaExtra{},
			func(extra *api.SchemaExtra) error {
				extra.ParentTableID = 999
				extra.FeatureFlag |= features.Partition
				return nil
			},
			false,
			888,
			10,
			0,
		)
		require.NotNil(t, fn)
		dst := &api.SchemaExtra{}
		require.NoError(t, fn(dst))
		require.True(t, features.IsPartition(dst.FeatureFlag))
		require.Equal(t, uint64(999), dst.ParentTableID)
	})

	t.Run("composes_inherited_adjuster_with_query_publication_origin", func(t *testing.T) {
		source := &api.SchemaExtra{
			TruncateOriginTableId:       501,
			TruncateOriginSchemaVersion: 2,
			TruncateOriginLogicalId:     500,
		}
		fn := buildTruncateTableExtraAdjuster(
			source,
			func(extra *api.SchemaExtra) error {
				extra.ParentTableID = 1234
				extra.FeatureFlag |= features.Partition
				return nil
			},
			true,
			500,
			502,
			0,
		)
		require.NotNil(t, fn)
		dst := &api.SchemaExtra{}
		require.NoError(t, fn(dst))
		require.True(t, features.IsPartition(dst.FeatureFlag))
		require.Equal(t, uint64(1234), dst.ParentTableID)
		require.Equal(t, uint64(501), dst.TruncateOriginTableId)
		require.Equal(t, uint32(2), dst.TruncateOriginSchemaVersion)
		require.Equal(t, uint64(500), dst.TruncateOriginLogicalId)
	})
}

func TestTruncateTablePropagatesAdjustTableExtraFuncAndPartitionMetadata(t *testing.T) {
	newTableDef := func(dbName, tblName, relKind string, tblID, logicalID uint64, flag uint64) *plan.TableDef {
		return &plan.TableDef{
			TblId:       tblID,
			Name:        tblName,
			DbName:      dbName,
			TableType:   relKind,
			LogicalId:   logicalID,
			FeatureFlag: flag,
			Cols: []*plan.ColDef{
				{
					ColId:      1,
					Name:       "id",
					OriginName: "id",
					Typ:        plan.Type{Id: int32(types.T_int32), Width: 32},
					Default:    &plan.Default{NullAbility: true},
				},
			},
		}
	}

	cases := []struct {
		name             string
		tableName        string
		relKind          string
		sourceExtra      *api.SchemaExtra
		inheritedAdjust  func(*api.SchemaExtra) error
		wantPartition    bool
		wantParentID     uint64
		wantTruncOrigin  uint64
		wantTruncLogical uint64
	}{
		{
			name:        "partition_service_inherited_adjuster",
			tableName:   "%!%p0%!%p1",
			relKind:     catalog.SystemPartitionRel,
			sourceExtra: &api.SchemaExtra{FeatureFlag: features.Partition, ParentTableID: 4200},
			inheritedAdjust: func(extra *api.SchemaExtra) error {
				extra.ParentTableID = 4200
				extra.FeatureFlag |= features.Partition
				return nil
			},
			wantPartition: true,
			wantParentID:  4200,
		},
		{
			name:          "partition_source_without_inherited_adjuster",
			tableName:     "%!%p0%!%p1",
			relKind:       catalog.SystemPartitionRel,
			sourceExtra:   &api.SchemaExtra{FeatureFlag: features.Partition, ParentTableID: 4300},
			wantPartition: true,
			wantParentID:  4300,
		},
		{
			name:        "ordinary_table_with_inherited_adjuster_and_query_publication",
			tableName:   "ordinary_tbl",
			relKind:     catalog.SystemOrdinaryRel,
			sourceExtra: &api.SchemaExtra{},
			inheritedAdjust: func(extra *api.SchemaExtra) error {
				extra.ParentTableID = 4400
				extra.FeatureFlag |= features.Partition
				return nil
			},
			wantPartition:    true,
			wantParentID:     4400,
			wantTruncOrigin:  101,
			wantTruncLogical: 1001,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.Buf = buffer.New()
			ctx := defines.AttachAccountId(context.Background(), sysAccountId)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			rt := moruntime.ServiceRuntime(proc.GetService())

			txnMeta := txn.TxnMeta{}
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
			txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
			proc.Base.TxnOperator = txnOp

			const dbName = "test_trunc_db"
			oldDef := newTableDef(dbName, tc.tableName, tc.relKind, 101, 1001, tc.sourceExtra.GetFeatureFlag())
			newDef := newTableDef(dbName, tc.tableName, tc.relKind, 202, 1001, tc.sourceExtra.GetFeatureFlag())

			oldRel := mock_frontend.NewMockRelation(ctrl)
			oldRel.EXPECT().GetTableDef(gomock.Any()).Return(oldDef).AnyTimes()
			oldRel.EXPECT().GetTableIdentity().Return(defines.TableIdentity{LogicalID: 1001}).AnyTimes()
			oldRel.EXPECT().GetExtraInfo().Return(tc.sourceExtra).AnyTimes()
			oldRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(101)).AnyTimes()

			newRel := mock_frontend.NewMockRelation(ctrl)
			newRel.EXPECT().GetTableDef(gomock.Any()).Return(newDef).AnyTimes()
			newRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(202)).AnyTimes()

			mockDb := mock_frontend.NewMockDatabase(ctrl)
			mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("55").AnyTimes()
			gomock.InOrder(
				mockDb.EXPECT().Relation(gomock.Any(), tc.tableName, nil).Return(oldRel, nil).Times(1),
				mockDb.EXPECT().Relation(gomock.Any(), tc.tableName, nil).Return(newRel, nil).Times(1),
			)

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Database(gomock.Any(), dbName, txnOp).Return(mockDb, nil).Times(1)

			var createOptsCaptured executor.Options
			var sawDrop, sawCreate bool
			sqlExec := executortest.NewMockSQLExecutor(ctrl)
			sqlExec.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, sql string, opts executor.Options) (executor.Result, error) {
					lower := strings.ToLower(strings.TrimSpace(sql))
					switch {
					case strings.HasPrefix(lower, "update"):
						return executor.Result{AffectedRows: 1}, nil
					case strings.HasPrefix(lower, "drop table"):
						sawDrop = true
					case strings.HasPrefix(lower, "create table"):
						sawCreate = true
						createOptsCaptured = opts
					}
					return executor.Result{}, nil
				},
			).AnyTimes()
			previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
			t.Cleanup(func() {
				if hadPrevious {
					rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
				} else {
					rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
				}
			})

			cplan := &plan.Plan{
				Plan: &plan.Plan_Ddl{
					Ddl: &plan.DataDefinition{
						DdlType: plan.DataDefinition_TRUNCATE_TABLE,
						Definition: &plan.DataDefinition_TruncateTable{
							TruncateTable: &plan.TruncateTable{
								Database: dbName,
								Table:    tc.tableName,
								TableId:  101,
							},
						},
					},
				},
			}
			s := &Scope{Magic: TruncateTable, Plan: cplan}
			c := NewCompile("test", dbName, "truncate table", "", "", eng, proc, nil, false, nil, time.Now())
			c.pn = cplan
			c.adjustTableExtraFunc = tc.inheritedAdjust

			require.NoError(t, s.TruncateTable(c))
			require.True(t, sawDrop, "TruncateTable must issue internal DROP TABLE")
			require.True(t, sawCreate, "TruncateTable must issue internal CREATE TABLE")

			adjustFn := createOptsCaptured.AdjustTableExtraFunc()
			require.NotNil(t, adjustFn, "internal CREATE TABLE must receive AdjustTableExtraFunc")
			recreatedExtra := &api.SchemaExtra{}
			require.NoError(t, adjustFn(recreatedExtra))
			require.Equal(t, tc.wantPartition, features.IsPartition(recreatedExtra.FeatureFlag))
			require.Equal(t, tc.wantParentID, recreatedExtra.ParentTableID)
			require.Equal(t, tc.wantTruncOrigin, recreatedExtra.TruncateOriginTableId)
			require.Equal(t, tc.wantTruncLogical, recreatedExtra.TruncateOriginLogicalId)
		})
	}
}

func TestDropDatabaseIgnoresPartitionAndIndexRelations(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	ctx := defines.AttachAccountId(context.Background(), sysAccountId)
	ctx = context.WithValue(ctx, defines.IgnoreForeignKey{}, true)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)
	rt := moruntime.ServiceRuntime(proc.GetService())

	txnMeta := txn.TxnMeta{}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
	txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
	txnOp.EXPECT().SetSnapshotTS(gomock.Any()).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(&Ws{}).AnyTimes()
	proc.Base.TxnOperator = txnOp

	partRel := mock_frontend.NewMockRelation(ctrl)
	partRel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{FeatureFlag: features.Partition, ParentTableID: 10}).AnyTimes()

	idxRel := mock_frontend.NewMockRelation(ctrl)
	idxRel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{FeatureFlag: features.IndexTable, ParentTableID: 10}).AnyTimes()

	nilExtraRel := mock_frontend.NewMockRelation(ctrl)
	nilExtraRel.EXPECT().GetExtraInfo().Return(nil).AnyTimes()
	nilExtraRel.EXPECT().TableDefs(gomock.Any()).Return(nil, nil).AnyTimes()

	parentRel := mock_frontend.NewMockRelation(ctrl)
	parentRel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{FeatureFlag: features.Partitioned}).AnyTimes()
	parentRel.EXPECT().TableDefs(gomock.Any()).Return(nil, nil).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
	mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("invalid").AnyTimes()
	mockDb.EXPECT().Relations(gomock.Any()).Return(
		[]string{"%!%p0%!%p1", "__mo_index_secondary_1", "nil_extra_tbl", "p1"},
		nil,
	).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "%!%p0%!%p1", nil).Return(partRel, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "__mo_index_secondary_1", nil).Return(idxRel, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "nil_extra_tbl", nil).Return(nilExtraRel, nil).Times(1)
	mockDb.EXPECT().Relation(gomock.Any(), "p1", nil).Return(parentRel, nil).Times(1)

	stopErr := moerr.NewInternalError(ctx, "stop at database delete")
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db_part", txnOp).Return(mockDb, nil).Times(2)
	eng.EXPECT().Delete(gomock.Any(), "db_part", txnOp).Return(stopErr).Times(1)

	var droppedSQL []string
	sqlExec := executortest.NewMockSQLExecutor(ctrl)
	sqlExec.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, sql string, _ executor.Options) (executor.Result, error) {
			droppedSQL = append(droppedSQL, sql)
			return executor.Result{}, nil
		},
	).Times(2)
	previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
	t.Cleanup(func() {
		if hadPrevious {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
		}
	})

	lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
		return nil
	})
	defer lockMoDb.Reset()

	cplan := &plan.Plan{
		Plan: &plan.Plan_Ddl{
			Ddl: &plan.DataDefinition{
				DdlType: plan.DataDefinition_DROP_DATABASE,
				Definition: &plan.DataDefinition_DropDatabase{
					DropDatabase: &plan.DropDatabase{Database: "db_part"},
				},
			},
		},
	}
	s := &Scope{Magic: DropDatabase, Plan: cplan}
	c := NewCompile("test", "db_part", "drop database db_part", "", "", eng, proc, nil, false, nil, time.Now())
	c.pn = cplan

	require.ErrorIs(t, s.DropDatabase(c), stopErr)
	require.Equal(t, []string{
		"drop table if exists `db_part`.`nil_extra_tbl`;",
		"drop table if exists `db_part`.`p1`;",
	}, droppedSQL)
}
