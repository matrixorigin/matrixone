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
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	plan2 "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type partitionRedefinitionService struct {
	partitionservice.PartitionService
	redefine func(context.Context, uint64, *tree.PartitionOption, client.TxnOperator) error
}

func (s partitionRedefinitionService) Enabled() bool { return true }

func (s partitionRedefinitionService) Redefine(
	ctx context.Context, tableID uint64, option *tree.PartitionOption, txn client.TxnOperator,
) error {
	return s.redefine(ctx, tableID, option, txn)
}

type changedPartitionLayout struct {
	partitionRedefinitionService
}

func (changedPartitionLayout) GetPartitionMetadata(context.Context, uint64, client.TxnOperator) (partition.PartitionMetadata, error) {
	return partition.PartitionMetadata{Partitions: []partition.Partition{{PartitionID: 12}, {PartitionID: 14}}}, nil
}

func TestPartitionDDLR5AlterScope(t *testing.T) {
	proc := testutil.NewProcess(t)
	op, closeTxn := client.NewTestTxnOperator(t.Context())
	defer closeTxn()
	proc.Base.TxnOperator = op
	proc.Base.PartitionService = changedPartitionLayout{}
	eng := mock_frontend.NewMockEngine(gomock.NewController(t))
	qry := &plan2.AlterTable{
		Database: "db", TableDef: &plan2.TableDef{Name: "t", TblId: 42, FeatureFlag: features.Partitioned},
		AlgorithmType: plan2.AlterTable_INPLACE,
	}
	scope := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
		DdlType:    plan2.DataDefinition_ALTER_TABLE,
		Definition: &plan2.DataDefinition_AlterTable{AlterTable: qry},
	}}}}
	// Fail during the parent ALTER. Cleanup must restore the enclosing
	// scope, including on error, without affecting a different table.
	const key = "partitionservice.altering.42"
	stop := errors.New("stop at parent")
	eng.EXPECT().Database(gomock.Any(), "db", op).Times(2).
		DoAndReturn(func(context.Context, string, client.TxnOperator) (engine.Database, error) {
			_, active := op.Get(key)
			assert.True(t, active)
			_, other := op.Get("partitionservice.altering.43")
			assert.False(t, other)
			return nil, stop
		})
	for _, nested := range []bool{false, true} {
		if nested {
			op.Set(key, true)
		}
		require.ErrorIs(t, scope.AlterTable(&Compile{proc: proc, e: eng, disableLock: true}), stop)
		_, active := op.Get(key)
		require.Equal(t, nested, active)
	}
}

func TestAlterPartitionStaleLayout(t *testing.T) {
	proc := testutil.NewProcess(t)
	_, txnOp := newTestTxnClientAndOpWithPessimistic(gomock.NewController(t))
	proc.Base.TxnOperator = txnOp
	txnOp.(*mock_frontend.MockTxnOperator).EXPECT().Delete("partitionservice.metadata.42").Times(6)
	proc.Base.PartitionService = changedPartitionLayout{}
	for _, ids := range [][]uint64{{12}, {12, 13}, {14, 12}} {
		qry := &plan2.AlterTable{
			Database: "db", TableDef: &plan2.TableDef{Name: "t", TblId: 42, FeatureFlag: features.Partitioned},
			RawSQL:         "alter table t drop partition p1",
			AlterPartition: &plan2.AlterPartitionOption{AlterType: plan2.AlterPartitionType_DropPartitionTables, SourcePartitionIds: ids},
		}
		scope := &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
			DdlType:    plan2.DataDefinition_ALTER_TABLE,
			Definition: &plan2.DataDefinition_AlterTable{AlterTable: qry},
		}}}}
		err := scope.AlterTable(&Compile{proc: proc, disableLock: true})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "%v", err)
	}
}

func TestAlterPartitionRedefinitionLocks(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failAt    string
		lockError error
		want      []string
	}{
		{name: "success", want: []string{"database", "catalog table", "resolve source", "source", "partition metadata", "redefine"}},
		{name: "metadata retry", failAt: "partition metadata", lockError: moerr.NewTxnNeedRetryNoCtx(), want: []string{"database", "catalog table", "resolve source", "source", "partition metadata"}},
		{name: "database retry", failAt: "database", lockError: moerr.NewTxnNeedRetryNoCtx(), want: []string{"database"}},
		{name: "catalog table retry", failAt: "catalog table", lockError: moerr.NewTxnNeedRetryNoCtx(), want: []string{"database", "catalog table"}},
		{name: "source retry", failAt: "source", lockError: moerr.NewTxnNeedRetryNoCtx(), want: []string{"database", "catalog table", "resolve source", "source"}},
		{name: "other lock error", failAt: "catalog table", lockError: errors.New("catalog lock failed"), want: []string{"database", "catalog table"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			_, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
			proc.Base.TxnOperator = txnOp
			eng := mock_frontend.NewMockEngine(ctrl)
			source := mock_frontend.NewMockRelation(ctrl)
			const dbName, tableName, tableID = "db", "h", uint64(42)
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
					return nil
				},
			}
			stubs := gostub.New()
			defer stubs.Reset()
			calls := 1
			if tc.failAt == "" {
				calls++
			}
			txnOp.(*mock_frontend.MockTxnOperator).EXPECT().Delete("partitionservice.metadata.42").Times(calls)
			stubs.Stub(&lockPartitionMetadata, func(_ *Compile, id uint64) error {
				require.Equal(t, tableID, id)
				return takeLock("partition metadata")
			})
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

func TestShouldEnableAlterCopyPipelineFlush(t *testing.T) {
	assert.False(t, shouldEnableAlterCopyPipelineFlush(nil))
	assert.False(t, shouldEnableAlterCopyPipelineFlush(&plan2.AlterCopyOpt{SkipPkDedup: false}))
	assert.True(t, shouldEnableAlterCopyPipelineFlush(&plan2.AlterCopyOpt{SkipPkDedup: true}))
}

func TestAlterCopyTargetTableName(t *testing.T) {
	query := &plan2.AlterTable{
		TableDef: &plan2.TableDef{Name: "source"},
		Actions: []*plan2.AlterTable_Action{
			{Action: &plan2.AlterTable_Action_AlterName{
				AlterName: &plan2.AlterTableName{OldName: "source", NewName: "first"},
			}},
			{Action: &plan2.AlterTable_Action_AlterName{
				AlterName: &plan2.AlterTableName{OldName: "source", NewName: "final"},
			}},
		},
	}
	require.Equal(t, "final", alterCopyTargetTableName(query))
	query.Actions = nil
	require.Equal(t, "source", alterCopyTargetTableName(query))
}

func TestStripPartitionAlterInplaceRenames(t *testing.T) {
	renameOpt := tree.NewAlterOptionTableName(tree.NewUnresolvedObjectName("", "p2"))
	checkOpt := &tree.AlterOptionAlterCheck{Name: tree.Identifier("c"), Enforce: true}
	algOpt := &tree.AlterOptionAlgorithm{Type: "INPLACE"}
	lockOpt := &tree.AlterOptionLock{Type: "DEFAULT"}

	rem, exec := stripPartitionAlterInplaceRenames([]tree.AlterTableOption{renameOpt})
	require.Empty(t, rem)
	require.False(t, exec)

	rem, exec = stripPartitionAlterInplaceRenames([]tree.AlterTableOption{algOpt, renameOpt, lockOpt})
	require.Len(t, rem, 2)
	require.False(t, exec)

	rem, exec = stripPartitionAlterInplaceRenames([]tree.AlterTableOption{checkOpt, renameOpt, algOpt})
	require.Equal(t, []tree.AlterTableOption{checkOpt, algOpt}, rem)
	require.True(t, exec)
}

func TestShouldUseFixedAlterCopySnapshot(t *testing.T) {
	require.True(t, isExplicitAlterTxn(true, true))
	require.True(t, isExplicitAlterTxn(false, false))
	require.False(t, isExplicitAlterTxn(false, true))

	require.True(t, shouldUseFixedAlterCopySnapshot(true, false))
	require.False(t, shouldUseFixedAlterCopySnapshot(true, true))
	require.False(t, shouldUseFixedAlterCopySnapshot(false, false))
	require.False(t, shouldUseFixedAlterCopySnapshot(false, true))
}

func TestAlterCopySQLAtLineageSnapshot(t *testing.T) {
	const sql = "insert into copy select * from source"
	require.Equal(t, sql, alterCopySQLAtLineageSnapshot(sql, alterDataBranchLineagePlan{}))
	require.Equal(t, sql, alterCopySQLAtLineageSnapshot(sql, alterDataBranchLineagePlan{
		enabled: true,
		cloneTS: 123,
	}))
	require.Equal(t, sql+" {MO_TS = 123}", alterCopySQLAtLineageSnapshot(sql, alterDataBranchLineagePlan{
		enabled:     true,
		fixedCopyTS: true,
		cloneTS:     123,
	}))
}

func TestAlterCopyMasterOptions(t *testing.T) {
	source := &plan.TableDef{
		TblId: 8, Version: 2,
		Cols:          []*plan.ColDef{{Name: "a", Seqnum: 0}, {Name: "b", Seqnum: 5}},
		Name2ColIndex: map[string]int32{"a": 0, "b": 1},
		Indexes: []*plan.IndexDef{
			{IndexName: "plain"}, {IndexName: "ma", IndexAlgo: "master", Parts: []string{"a"}},
			{IndexName: "mb", IndexAlgo: "master", Parts: []string{"b"}},
		},
	}
	replica := &plan.TableDef{
		Cols:          []*plan.ColDef{{Name: "a", Seqnum: 0}, {Name: "b", Seqnum: 1}},
		Name2ColIndex: source.Name2ColIndex,
	}
	opt := &plan2.AlterCopyOpt{SkipIndexesCopy: map[string]bool{"plain": true}}
	effective, err := alterCopyMasterOptions(t.Context(), opt, source, replica, nil)
	require.NoError(t, err)
	require.Same(t, opt, effective)

	opt.SkipIndexesCopy["ma"], opt.SkipIndexesCopy["mb"] = true, true
	read := func(context.Context) *plan.TableDef { return source }
	effective, err = alterCopyMasterOptions(t.Context(), opt, source, replica, read)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{"plain": true, "ma": true}, effective.SkipIndexesCopy)
	require.True(t, opt.SkipIndexesCopy["mb"], "a prepared plan must survive the execution")

	_, err = alterCopyMasterOptions(t.Context(), opt, source, replica, func(context.Context) *plan.TableDef {
		return &plan.TableDef{TblId: source.TblId, Version: source.Version + 1}
	})
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
}

func TestRenameIndexSnapshotColumnIdentity(t *testing.T) {
	qry := &plan2.AlterTable{
		TableDef:          &plan2.TableDef{Cols: []*plan2.ColDef{{Name: "s", ColId: 1}, {Name: "v", ColId: 2}}},
		ChangeTblColIdMap: map[uint64]*plan2.ColDef{1: {Name: "S"}},
		CopyTableDef:      &plan2.TableDef{Cols: []*plan2.ColDef{{Name: "s", ColId: 1}, {Name: "ſ", ColId: plan.UnKnownColId}}},
	}
	name, replaced := alterCopySameStatementColumnReplacement(qry)
	require.True(t, replaced)
	require.Equal(t, "ſ", name)
	lineage := alterDataBranchLineagePlan{enabled: true}
	require.ErrorContains(t, validateAlterCopyLineageColumns(qry, lineage), "cannot drop and add column 'ſ'")
	// Keeping v makes this a pure addition, which is safe under a snapshot.
	qry.ChangeTblColIdMap[2] = qry.TableDef.Cols[1]
	qry.CopyTableDef.Cols = append(qry.CopyTableDef.Cols, qry.TableDef.Cols[1])
	require.NoError(t, validateAlterCopyLineageColumns(qry, lineage))
}

func TestAlterCopySameStatementColumnReplacement(t *testing.T) {
	tableDef := &plan2.TableDef{Cols: []*plan2.ColDef{
		{Name: "a", ColId: 1, Seqnum: 0},
		{Name: "b", ColId: 2, Seqnum: 1},
	}}
	replacement := &plan2.AlterTable{
		TableDef: tableDef,
		ChangeTblColIdMap: map[uint64]*plan2.ColDef{
			1: {Name: "a"},
		},
		CopyTableDef: &plan2.TableDef{Cols: []*plan2.ColDef{
			{Name: "a", ColId: 1, Seqnum: 0},
			{Name: "B", ColId: ^uint64(0), Seqnum: 0},
		}},
	}
	name, ok := alterCopySameStatementColumnReplacement(replacement)
	require.True(t, ok)
	require.Equal(t, "B", name)

	t.Run("same identity survives rename and reorder", func(t *testing.T) {
		unchanged := &plan2.AlterTable{
			TableDef: tableDef,
			ChangeTblColIdMap: map[uint64]*plan2.ColDef{
				1: {Name: "a"},
				2: {Name: "B"},
			},
			CopyTableDef: &plan2.TableDef{Cols: []*plan2.ColDef{
				{Name: "B", ColId: 2, Seqnum: 1},
				{Name: "a", ColId: 1, Seqnum: 0},
			}},
		}
		_, replaced := alterCopySameStatementColumnReplacement(unchanged)
		require.False(t, replaced)
	})

	t.Run("different-name drop and add is rejected", func(t *testing.T) {
		dropped := &plan2.AlterTable{
			TableDef: tableDef,
			ChangeTblColIdMap: map[uint64]*plan2.ColDef{
				1: {Name: "a"},
			},
			CopyTableDef: &plan2.TableDef{Cols: []*plan2.ColDef{
				{Name: "a", ColId: 1, Seqnum: 0},
				{Name: "c", ColId: ^uint64(0), Seqnum: 0},
			}},
		}
		name, replaced := alterCopySameStatementColumnReplacement(dropped)
		require.True(t, replaced)
		require.Equal(t, "c", name)
	})

	t.Run("target-only add without a drop remains supported", func(t *testing.T) {
		added := &plan2.AlterTable{
			TableDef: tableDef,
			ChangeTblColIdMap: map[uint64]*plan2.ColDef{
				1: {Name: "a"},
				2: {Name: "b"},
			},
			CopyTableDef: &plan2.TableDef{Cols: []*plan2.ColDef{
				{Name: "a", ColId: 1, Seqnum: 0},
				{Name: "b", ColId: 2, Seqnum: 1},
				{Name: "c", ColId: ^uint64(0), Seqnum: 0},
			}},
		}
		_, replaced := alterCopySameStatementColumnReplacement(added)
		require.False(t, replaced)
	})

	t.Run("drop without an add remains supported", func(t *testing.T) {
		dropped := &plan2.AlterTable{
			TableDef: tableDef,
			ChangeTblColIdMap: map[uint64]*plan2.ColDef{
				1: {Name: "a"},
			},
			CopyTableDef: &plan2.TableDef{Cols: []*plan2.ColDef{
				{Name: "a", ColId: 1, Seqnum: 0},
			}},
		}
		_, replaced := alterCopySameStatementColumnReplacement(dropped)
		require.False(t, replaced)
	})
}

func TestBuildAlterDataBranchLineageSQL(t *testing.T) {
	metadataSQL, snapshotSQL := buildAlterDataBranchLineageSQL(
		11, 22, 123456, 7,
		"alter:table", "tenant'o", "db'x", "tbl'y", "snapshot-id",
	)

	require.Equal(t,
		"insert into mo_catalog.mo_branch_metadata values(22, 123456, 11, 7, 'alter:table', false)",
		metadataSQL,
	)
	require.Contains(t, snapshotSQL, "insert into mo_catalog.mo_snapshots")
	require.Contains(t, snapshotSQL, "'snapshot-id', '__mo_branch_22', 123456")
	require.Contains(t, snapshotSQL, "'tenant''o', 'db''x', 'tbl''y', 11, 'branch'")
}

func TestAlterDataBranchHistoricalSourceSQL(t *testing.T) {
	for _, sql := range []string{
		alterDataBranchHistoricalSnapshotSourceProbeSQL("tenant'o", 19, 42, 31, true),
		alterDataBranchHistoricalPitrSourceProbeSQL("tenant'o", 19, 42, 31, true),
	} {
		require.Contains(t, sql, "account_name = 'tenant''o'")
		require.Contains(t, sql, "level = 'database' and obj_id = 19")
		require.Contains(t, sql, "obj_id in (42,31)")
		require.Contains(t, sql, " for update")
	}
}

func TestAlterTableHasLatestHistoricalBranchSourceUsesFreshUnlockedProbe(t *testing.T) {
	const (
		oldTableID = uint64(42)
		table      = "dept"
	)
	ctrl := gomock.NewController(t)
	spyExec := &alterCopyInsertSpyExecutor{results: make(map[string]executor.Result)}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	snapshotSQL := alterDataBranchHistoricalSnapshotSourceProbeSQL(
		"", 1, oldTableID, 0, false,
	)
	spyExec.results[snapshotSQL] = newAlterCopyNamedTableSnapshot(t, c.proc.Mp())

	hasHistory, err := c.alterTableHasLatestHistoricalBranchSource(oldTableID, 0, 1)
	require.NoError(t, err)
	require.True(t, hasHistory)
	require.NotContains(t, snapshotSQL, "for update")
	require.Equal(t, []string{snapshotSQL}, spyExec.executedSQLs)
}

func TestAlterDataBranchLineageMetadata(t *testing.T) {
	dag := databranchutils.NewBranchReclaimDag([]databranchutils.DataBranchMetadata{
		{TableID: 2, PTableID: 1, Creator: 9, Level: "table", TableDeleted: false},
	})

	creator, level := alterDataBranchLineageMetadata(dag, 2)
	require.Equal(t, uint32(9), creator)
	require.Equal(t, "alter:table", level)

	creator, level = alterDataBranchLineageMetadata(dag, 1)
	require.Equal(t, uint32(catalog.System_Account), creator)
	require.Equal(t, "alter", level)
}

func TestValidateAlterDataBranchLineageTxn(t *testing.T) {
	require.NoError(t, validateAlterDataBranchLineageTxn(false, true, true))
	require.NoError(t, validateAlterDataBranchLineageTxn(false, true, false))

	for _, tc := range []struct {
		name        string
		byBegin     bool
		autocommit  bool
		pessimistic bool
		want        string
	}{
		{
			name:        "explicit begin",
			byBegin:     true,
			autocommit:  true,
			pessimistic: true,
			want:        "not supported inside an explicit transaction",
		},
		{
			name:        "autocommit disabled",
			autocommit:  false,
			pessimistic: true,
			want:        "not supported inside an explicit transaction",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateAlterDataBranchLineageTxn(tc.byBegin, tc.autocommit, tc.pessimistic)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestPrepareAlterDataBranchLineageAllowsHistoricalSourceTxn(t *testing.T) {
	const (
		oldTableID = uint64(42)
		table      = "dept"
	)
	participationSQL := alterDataBranchParticipationSQL(oldTableID)
	snapshotSQL := alterDataBranchHistoricalSnapshotSourceProbeSQL("", 1, oldTableID, 0, true)
	pitrSQL := alterDataBranchHistoricalPitrSourceProbeSQL("", 1, oldTableID, 0, true)

	for _, tc := range []struct {
		name     string
		history  string
		wantSQLs []string
	}{
		{
			name:     "snapshot",
			history:  snapshotSQL,
			wantSQLs: []string{participationSQL, snapshotSQL},
		},
		{
			name:     "pitr",
			history:  pitrSQL,
			wantSQLs: []string{participationSQL, snapshotSQL, pitrSQL},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			spyExec := &alterCopyInsertSpyExecutor{results: make(map[string]executor.Result)}
			c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
			if tc.history == snapshotSQL {
				spyExec.results[tc.history] = newAlterCopyNamedTableSnapshot(t, c.proc.Mp())
			} else {
				spyExec.results[tc.history] = newAlterCopyFixedResult(
					t, c.proc.Mp(), types.T_int32.ToType(), []int32{1},
				)
			}

			lineagePlan, err := c.prepareAlterDataBranchLineage(oldTableID, 0, 1)
			require.NoError(t, err)
			require.True(t, lineagePlan.enabled)
			require.True(t, lineagePlan.preserveHistoricalSource)
			require.Equal(t, tc.wantSQLs, spyExec.executedSQLs)
		})
	}
}

func TestPrepareAlterDataBranchLineageAllowsHistoricalOnlyGenerationInExplicitTxn(t *testing.T) {
	const (
		oldTableID    = uint64(42)
		parentTableID = uint64(41)
		database      = "test"
		table         = "dept"
		cloneTS       = int64(100)
	)
	ctrl := gomock.NewController(t)
	spyExec := &alterCopyInsertSpyExecutor{
		results:         make(map[string]executor.Result),
		resultSequences: make(map[string][]executor.Result),
	}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{ByBegin: true, Autocommit: true}).AnyTimes()
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: cloneTS + 1}).AnyTimes()
	c.proc.Base.TxnOperator = txnOp

	participationSQL := alterDataBranchParticipationSQL(oldTableID)
	metadataSQL := "select table_id, p_table_id, clone_ts, creator, level, table_deleted from mo_catalog.mo_branch_metadata"
	lockedMetadataSQL := metadataSQL + " for update"
	edgeSQL := alterDataBranchLineageEdgeSQL()
	snapshotSourceSQL := alterDataBranchSnapshotSourceSQL()
	pitrSourceSQL := alterDataBranchPitrSourceSQL()
	spyExec.results[participationSQL] = newAlterCopyFixedResult(
		t, c.proc.Mp(), types.T_int32.ToType(), []int32{1},
	)
	newMetadataResult := func() executor.Result {
		return newAlterLineageMetadataResult(
			t, c.proc.Mp(), []uint64{oldTableID}, []uint64{parentTableID}, []int64{cloneTS},
			[]uint64{uint64(catalog.System_Account)}, []string{databranchutils.AlterLineageLevel}, []bool{false},
		)
	}
	spyExec.resultSequences[metadataSQL] = []executor.Result{newMetadataResult(), newMetadataResult()}
	spyExec.results[lockedMetadataSQL] = newMetadataResult()
	spyExec.results[edgeSQL] = newAlterLineageEdgeResult(
		t, c.proc.Mp(), []string{databranchutils.BranchSnapshotName(oldTableID)}, []int64{cloneTS},
		[]string{""}, []string{database}, []string{table}, []uint64{parentTableID},
	)
	spyExec.results[snapshotSourceSQL] = newAlterLineageSnapshotSourceResult(
		t, c.proc.Mp(), []int64{cloneTS - 1}, []string{"table"}, []string{""},
		[]string{database}, []string{table}, []uint64{parentTableID},
	)
	spyExec.results[pitrSourceSQL] = newAlterLineagePitrSourceResult(
		t, c.proc.Mp(), nil, nil, nil, nil, nil, nil, nil,
	)

	lineagePlan, err := c.prepareAlterDataBranchLineage(oldTableID, 0, 1)
	require.NoError(t, err)
	require.True(t, lineagePlan.enabled)
	require.False(t, lineagePlan.preserveHistoricalSource)
	require.Equal(t, []string{
		participationSQL,
		metadataSQL,
		lockedMetadataSQL,
		edgeSQL,
		snapshotSourceSQL,
		pitrSourceSQL,
		metadataSQL,
	}, spyExec.executedSQLs)
}

func TestShouldAdvanceAlterDataBranchLineageSnapshot(t *testing.T) {
	require.True(t, shouldAdvanceAlterDataBranchLineageSnapshot(true, true))
	require.False(t, shouldAdvanceAlterDataBranchLineageSnapshot(true, false))
	require.False(t, shouldAdvanceAlterDataBranchLineageSnapshot(false, true))
	require.False(t, shouldAdvanceAlterDataBranchLineageSnapshot(false, false))
}

func TestAdvanceAlterDataBranchLineageSnapshotUsesWorkspace(t *testing.T) {
	ctrl := gomock.NewController(t)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	ws := mock_frontend.NewMockWorkspace(ctrl)
	proc := testutil.NewProcess(t)
	proc.Base.TxnOperator = op
	gomock.InOrder(
		op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 1000}),
		op.EXPECT().GetWorkspace().Return(ws),
		ws.EXPECT().AdvanceSnapshot(proc.Ctx, timestamp.Timestamp{PhysicalTime: 2000}).Return(nil),
		op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 2001}),
	)
	cloneTS, err := (&Compile{proc: proc}).advanceAlterDataBranchLineageSnapshot()
	require.NoError(t, err)
	require.Equal(t, int64(2000), cloneTS)
}

func TestReplaceRefChildTableID(t *testing.T) {
	t.Run("replace altered child and preserve siblings", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{Cts: []engine.Constraint{
			&engine.RefChildTableDef{Tables: []uint64{10, 20, 30}},
		}}
		replaceRefChildTableID(constraintDef, 20, 21)
		require.Equal(t, []uint64{10, 21, 30}, canonicalRefChildTableIDs(constraintDef))
	})

	t.Run("do not invent a missing child reference", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{Cts: []engine.Constraint{
			&engine.RefChildTableDef{Tables: []uint64{10, 30}},
		}}
		replaceRefChildTableID(constraintDef, 20, 21)
		require.Equal(t, []uint64{10, 30}, canonicalRefChildTableIDs(constraintDef))
	})

	t.Run("canonicalize duplicate definitions and table ids", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{Cts: []engine.Constraint{
			&engine.RefChildTableDef{Tables: []uint64{10, 20, 21}},
			&engine.RefChildTableDef{Tables: []uint64{20, 30, 0}},
			&engine.RefChildTableDef{Tables: []uint64{0}},
		}}
		replaceRefChildTableID(constraintDef, 20, 21)

		require.Len(t, constraintDef.Cts, 1)
		require.Equal(
			t,
			[]uint64{10, 21, 30, 0},
			constraintDef.Cts[0].(*engine.RefChildTableDef).Tables,
		)
	})

	t.Run("keep an empty reference list empty", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{}
		replaceRefChildTableID(constraintDef, 20, 21)
		require.Len(t, constraintDef.Cts, 1)
		require.Empty(t, canonicalRefChildTableIDs(constraintDef))
	})
}

func TestTruncateRefChildTableIDReplacementCanonicalizesLegacyState(t *testing.T) {
	constraintDef := &engine.ConstraintDef{Cts: []engine.Constraint{
		&engine.RefChildTableDef{Tables: []uint64{0, 10, 20}},
		&engine.RefChildTableDef{Tables: []uint64{10, 20, 30}},
		&engine.RefChildTableDef{Tables: []uint64{0}},
	}}

	replaceRefChildTableID(constraintDef, 20, 21)

	require.Len(t, constraintDef.Cts, 1)
	require.Equal(
		t,
		[]uint64{0, 10, 21, 30},
		constraintDef.Cts[0].(*engine.RefChildTableDef).Tables,
	)
}

func TestCanonicalRefChildTableIDMutations(t *testing.T) {
	t.Run("add merges definitions and deduplicates sentinel", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{Cts: []engine.Constraint{
			&engine.RefChildTableDef{Tables: []uint64{0, 10}},
			&engine.RefChildTableDef{Tables: []uint64{10, 20}},
		}}

		addRefChildTableIDs(constraintDef, []uint64{0, 20, 30})

		require.Len(t, constraintDef.Cts, 1)
		require.Equal(
			t,
			[]uint64{0, 10, 20, 30},
			constraintDef.Cts[0].(*engine.RefChildTableDef).Tables,
		)
	})

	t.Run("remove deletes every duplicate and keeps other ids", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{Cts: []engine.Constraint{
			&engine.RefChildTableDef{Tables: []uint64{0, 10, 20}},
			&engine.RefChildTableDef{Tables: []uint64{10, 30}},
		}}

		removeRefChildTableID(constraintDef, 10)

		require.Len(t, constraintDef.Cts, 1)
		require.Equal(
			t,
			[]uint64{0, 20, 30},
			constraintDef.Cts[0].(*engine.RefChildTableDef).Tables,
		)
	})
}

func TestReconcileParentRefChildTableID(t *testing.T) {
	t.Run("replace child in existing reverse reference", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{Cts: []engine.Constraint{
			&engine.RefChildTableDef{Tables: []uint64{10, 20, 30}},
		}}
		reconcileParentRefChildTableID(constraintDef, 20, 21)

		require.Len(t, constraintDef.Cts, 1)
		require.Equal(
			t,
			[]uint64{10, 21, 30},
			constraintDef.Cts[0].(*engine.RefChildTableDef).Tables,
		)
	})

	t.Run("restore reverse reference removed while dropping old child", func(t *testing.T) {
		constraintDef := &engine.ConstraintDef{}
		reconcileParentRefChildTableID(constraintDef, 20, 21)

		require.Len(t, constraintDef.Cts, 1)
		require.Equal(
			t,
			[]uint64{21},
			constraintDef.Cts[0].(*engine.RefChildTableDef).Tables,
		)
	})
}

func setTestAutoIncrementService(t *testing.T, sid string, service incrservice.AutoIncrementService) {
	t.Helper()
	rt := moruntime.ServiceRuntime(sid)
	previous, exists := rt.GetGlobalVariables(moruntime.AutoIncrementService)
	incrservice.SetAutoIncrementServiceByID(sid, service)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(moruntime.AutoIncrementService, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.AutoIncrementService, service)
		}
	})
}

func TestAlterCopyAutoIncrementCleanupDiscardsTrackedReset(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	proc.Ctx = context.Background()
	_, txnOp := newTestTxnClientAndOp(ctrl)
	proc.Base.TxnOperator = txnOp

	cleanupErr := errors.New("discard failed")
	autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	autoSvc.EXPECT().DiscardOffsetReset(gomock.Any(), uint64(11), txnOp).Return(cleanupErr)
	autoSvc.EXPECT().DiscardOffsetReset(gomock.Any(), uint64(12), txnOp).Return(nil)
	setTestAutoIncrementService(t, proc.GetService(), autoSvc)

	cleanup := newAlterCopyAutoIncrementCleanup(&Compile{proc: proc})
	cleanup.track(11)
	cleanup.track(11)
	cleanup.track(12)
	originalErr := errors.New("statement failed")
	statementErr := originalErr
	cleanup.finish(&statementErr)

	require.ErrorIs(t, statementErr, originalErr)
	require.ErrorIs(t, statementErr, cleanupErr)
}

type tempRenameOffsetResetService struct {
	incrservice.AutoIncrementService
	commit func() error
}

func (s *tempRenameOffsetResetService) CommitOffsetReset(context.Context, uint64, client.TxnOperator) error {
	return s.commit()
}

func TestAlterTemporaryTableRenamePublishesBeforeResetCommit(t *testing.T) {
	for _, publishFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("publish_fails=%v", publishFails), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			proc.Ctx = context.Background()
			_, txnOp := newTestTxnClientAndOp(ctrl)
			proc.Base.TxnOperator = txnOp
			autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
			published := false
			commits := 0
			svc := &tempRenameOffsetResetService{
				AutoIncrementService: autoSvc,
				commit: func() error {
					require.True(t, published)
					commits++
					return nil
				},
			}
			setTestAutoIncrementService(t, proc.GetService(), svc)
			publishErr := errors.New("rename publication failed")
			if publishFails {
				autoSvc.EXPECT().DiscardOffsetReset(gomock.Any(), uint64(11), txnOp).
					DoAndReturn(func(context.Context, uint64, client.TxnOperator) error {
						require.True(t, published)
						return nil
					})
			}
			cleanup := newAlterCopyAutoIncrementCleanup(&Compile{proc: proc})
			cleanup.track(11)
			cleanup.publishTempRename = func() error {
				published = true
				if publishFails {
					return publishErr
				}
				return nil
			}
			var statementErr error
			cleanup.finish(&statementErr)
			if publishFails {
				require.ErrorIs(t, statementErr, publishErr)
				require.Zero(t, commits)
			} else {
				require.NoError(t, statementErr)
				require.Equal(t, 1, commits)
			}
		})
	}
}

type alterCopyInsertSpyExecutor struct {
	insertSQL       string
	insertErr       error
	insertCtx       context.Context
	insertOption    executor.StatementOption
	results         map[string]executor.Result
	resultSequences map[string][]executor.Result
	errs            map[string]error
	executedSQLs    []string
}

type alterCopyAutoIncrEpochWorkspace struct {
	client.Workspace
	supported bool
}

func (w alterCopyAutoIncrEpochWorkspace) SupportsAutoIncrEpochFence() bool {
	return w.supported
}

func TestDeleteAutoIncrementCompileReuse(t *testing.T) {
	c := allocateNewCompile(newIssue27261Process(t))
	opt := executor.StatementOption{}.WithKeepAutoIncrement(42, 7)
	c.keepAutoIncrement, c.keepAutoIncrementEpoch = opt.KeepAutoIncrement()
	require.Equal(t, uint64(42), c.keepAutoIncrement)
	require.Equal(t, uint32(7), c.keepAutoIncrementEpoch)
	pool := &singleCompilePool{}
	c.releaseToPool(pool)
	next := allocateNewCompileFromPool(newIssue27261Process(t), pool)
	defer next.Release()
	require.Same(t, c, next)
	require.Zero(t, next.keepAutoIncrement)
	require.Zero(t, next.keepAutoIncrementEpoch)
}

func TestAppendAlterAutoIncrementReqsRespectsMax(t *testing.T) {
	ctrl := gomock.NewController(t)
	resultMP := mpool.MustNewZero()
	maxSQL := "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from `resolved_db`.`dept`"
	spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
		maxSQL: newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{140}),
	}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	tableDef := &plan.TableDef{
		TblId: 7,
		Name:  "dept",
		Cols: []*plan.ColDef{{
			Name: "id",
			Typ:  plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
		}},
	}
	autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	autoSvc.EXPECT().SetOffset(
		incrservice.WithAutoIncrementEpoch(c.proc.Ctx, 1, c.proc.GetTxnOperator()),
		tableDef.TblId,
		"id",
		uint64(140),
		c.proc.GetTxnOperator(),
	).Return(nil)
	autoSvc.EXPECT().DiscardOffsetReset(
		gomock.Any(),
		tableDef.TblId,
		c.proc.GetTxnOperator(),
	).Return(nil)
	setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

	cleanup := newAlterCopyAutoIncrementCleanup(c)
	var reqs []*api.AlterTableReq
	require.NoError(t, c.appendAlterAutoIncrementReqs(
		"resolved_db", tableDef, tableDef, 6, tableDef.TblId, 99, cleanup, &reqs,
	))
	require.Equal(t, []string{maxSQL}, spyExec.executedSQLs)
	require.Len(t, reqs, 1)
	require.Equal(t, uint64(6), reqs[0].GetDbId())
	require.Equal(t, tableDef.TblId, reqs[0].GetTableId())
	require.Equal(t, uint64(140), reqs[0].GetUpdateAutoIncrement().GetOffset())
	require.Zero(t, reqs[0].GetUpdateAutoIncrement().GetEpoch(),
		"disttae must assign the actual next catalog epoch when applying the request")
	require.Zero(t, resultMP.CurrNB(), "the internal MAX result must be closed")

	statementErr := errors.New("later ALTER step failed")
	cleanup.finish(&statementErr)
	require.ErrorContains(t, statementErr, "later ALTER step failed")
}

func TestAppendAlterAutoIncrementReqsRejectsLegacyTNBeforeQuery(t *testing.T) {
	ctrl := gomock.NewController(t)
	spyExec := &alterCopyInsertSpyExecutor{}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	legacyTxn := mock_frontend.NewMockTxnOperator(ctrl)
	legacyTxn.EXPECT().GetWorkspace().Return(alterCopyAutoIncrEpochWorkspace{})
	c.proc.Base.TxnOperator = legacyTxn
	tableDef := &plan.TableDef{Name: "dept", Cols: []*plan.ColDef{{
		Name: "id",
		Typ:  plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
	}}}

	var reqs []*api.AlterTableReq
	err := c.appendAlterAutoIncrementReqs(
		"test", tableDef, tableDef, 6, 7, 99, newAlterCopyAutoIncrementCleanup(c), &reqs,
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
	require.Empty(t, spyExec.executedSQLs)
	require.Empty(t, reqs)
}

func TestAppendAlterAutoIncrementReqsDiscardsResetAfterCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	resultMP := mpool.MustNewZero()
	maxSQL := "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from `test`.`dept`"
	spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
		maxSQL: newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{40}),
	}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	ctx, cancel := context.WithCancel(c.proc.Ctx)
	defer cancel()
	c.proc.Ctx = ctx
	c.proc.ReplaceTopCtx(ctx)
	tableDef := &plan.TableDef{TblId: 7, Name: "dept", Cols: []*plan.ColDef{{
		Name: "id",
		Typ:  plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
	}}}
	autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	autoSvc.EXPECT().SetOffset(
		incrservice.WithAutoIncrementEpoch(ctx, 1, c.proc.GetTxnOperator()), tableDef.TblId, "id", uint64(99), c.proc.GetTxnOperator(),
	).DoAndReturn(func(context.Context, uint64, string, uint64, client.TxnOperator) error {
		cancel()
		return nil
	})
	autoSvc.EXPECT().DiscardOffsetReset(
		gomock.Any(), tableDef.TblId, c.proc.GetTxnOperator(),
	).Return(nil)
	setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

	cleanup := newAlterCopyAutoIncrementCleanup(c)
	var reqs []*api.AlterTableReq
	err := c.appendAlterAutoIncrementReqs(
		"test", tableDef, tableDef, 6, tableDef.TblId, 99, cleanup, &reqs,
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, reqs)
	cleanup.finish(&err)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, resultMP.CurrNB())
}

func TestAppendAlterAutoIncrementReqsRejectsNarrowedOverflow(t *testing.T) {
	ctrl := gomock.NewController(t)
	resultMP := mpool.MustNewZero()
	maxSQL := "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from `test`.`dept`"
	spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
		maxSQL: newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{0}),
	}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	tableDef := &plan.TableDef{TblId: 7, Name: "dept", Cols: []*plan.ColDef{{
		Name: "id",
		Typ:  plan.Type{Id: int32(types.T_uint8), AutoIncr: true},
	}}}
	autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	autoSvc.EXPECT().SetOffset(
		gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(),
	).Times(0)
	setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

	var reqs []*api.AlterTableReq
	err := c.appendAlterAutoIncrementReqs(
		"test", tableDef, tableDef, 6, tableDef.TblId, 300,
		newAlterCopyAutoIncrementCleanup(c), &reqs,
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), err)
	require.Empty(t, reqs)
	require.Zero(t, resultMP.CurrNB())
}

func TestReconcileAlterCopyAutoIncrementUsesStableIdentityAndSafeBounds(t *testing.T) {
	ctrl := gomock.NewController(t)
	resultMP := mpool.MustNewZero()
	sourceOffsetSQL := "select col_index, offset from mo_catalog.mo_increment_columns where table_id = 1"
	renamedMaxSQL := "select cast(coalesce(max(case when `renamed_id` > 0 then `renamed_id` else 0 end), 0) as unsigned) from `test`.`dept_copy`"
	reusedMaxSQL := "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from `test`.`dept_copy`"
	spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
		sourceOffsetSQL: newTableCloneOffsetResult(t, resultMP, 0, 500),
		renamedMaxSQL:   newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{40}),
		reusedMaxSQL:    newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{0}),
	}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)

	autoType := plan.Type{Id: int32(types.T_uint64), AutoIncr: true}
	srcDef := &plan.TableDef{
		TblId: 1,
		Cols: []*plan.ColDef{
			{ColId: 10, Name: "id", Typ: autoType},
			{ColId: 11, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	copyDef := &plan.TableDef{
		TblId:          2,
		Name:           "dept_copy",
		AutoIncrOffset: 99,
		Cols: []*plan.ColDef{
			{ColId: 12, Name: "id", Typ: autoType},
			{ColId: 10, Name: "renamed_id", Typ: autoType},
			{ColId: 11, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	copyRel := mock_frontend.NewMockRelation(ctrl)
	copyRel.EXPECT().GetTableID(gomock.Any()).Return(copyDef.TblId).AnyTimes()
	autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	gomock.InOrder(
		autoSvc.EXPECT().SetOffset(c.proc.Ctx, copyDef.TblId, "id", uint64(99), c.proc.GetTxnOperator()),
		autoSvc.EXPECT().SetOffset(c.proc.Ctx, copyDef.TblId, "renamed_id", uint64(500), c.proc.GetTxnOperator()),
		autoSvc.EXPECT().DiscardOffsetReset(gomock.Any(), copyDef.TblId, c.proc.GetTxnOperator()).Return(nil),
	)
	setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

	cleanup := newAlterCopyAutoIncrementCleanup(c)
	require.NoError(t, c.reconcileAlterCopyAutoIncrement(
		"test", srcDef, mapCloneAutoIncrColumns(srcDef, copyDef, true), copyDef, copyRel, cleanup,
	))
	require.Equal(t, []string{sourceOffsetSQL, reusedMaxSQL, renamedMaxSQL}, spyExec.executedSQLs)
	require.Zero(t, resultMP.CurrNB(), "all internal SQL results must be closed")
	laterErr := errors.New("later ALTER COPY step failed")
	cleanup.finish(&laterErr)
	require.ErrorContains(t, laterErr, "later ALTER COPY step failed")
}

func TestReconcileAlterCopyAutoIncrementRejectsLegacyTN(t *testing.T) {
	ctrl := gomock.NewController(t)
	spyExec := &alterCopyInsertSpyExecutor{}
	c := newAlterCopyPrecheckCompile(
		t,
		ctrl,
		spyExec,
	)
	legacyTxn := mock_frontend.NewMockTxnOperator(ctrl)
	legacyTxn.EXPECT().GetWorkspace().Return(alterCopyAutoIncrEpochWorkspace{})
	c.proc.Base.TxnOperator = legacyTxn
	copyDef := &plan.TableDef{Cols: []*plan.ColDef{{
		Name: "id",
		Typ:  plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
	}}}

	err := c.reconcileAlterCopyAutoIncrement(
		"test", nil, nil, copyDef,
		mock_frontend.NewMockRelation(ctrl),
		newAlterCopyAutoIncrementCleanup(c),
	)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), err)
	require.Empty(t, spyExec.executedSQLs)
}

func TestReconcileAlterCopyAutoIncrementSkipsHiddenAndHandlesNarrowedReservation(t *testing.T) {
	t.Run("hidden only", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		spyExec := &alterCopyInsertSpyExecutor{}
		c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
		copyDef := &plan.TableDef{
			TblId: 2,
			Name:  "dept_copy",
			Cols: []*plan.ColDef{{
				ColId: 1, Name: catalog.FakePrimaryKeyColName, Hidden: true,
				Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
			}},
		}
		copyRel := mock_frontend.NewMockRelation(ctrl)
		autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
		autoSvc.EXPECT().SetOffset(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
		setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

		require.NoError(t, c.reconcileAlterCopyAutoIncrement(
			"test", nil, nil, copyDef, copyRel, newAlterCopyAutoIncrementCleanup(c),
		))
		require.Empty(t, spyExec.executedSQLs)
	})

	t.Run("source offset exceeds narrowed type", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		resultMP := mpool.MustNewZero()
		sourceOffsetSQL := "select col_index, offset from mo_catalog.mo_increment_columns where table_id = 1"
		maxSQL := "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from `test`.`dept_copy`"
		spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
			sourceOffsetSQL: newTableCloneOffsetResult(t, resultMP, 0, 300),
			maxSQL:          newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{40}),
		}}
		c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
		srcDef := &plan.TableDef{TblId: 1, Cols: []*plan.ColDef{{
			ColId: 10, Name: "id", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
		}}}
		copyDef := &plan.TableDef{TblId: 2, Name: "dept_copy", Cols: []*plan.ColDef{{
			ColId: 10, Name: "id", Typ: plan.Type{Id: int32(types.T_uint8), AutoIncr: true},
		}}}
		copyRel := mock_frontend.NewMockRelation(ctrl)
		copyRel.EXPECT().GetTableID(gomock.Any()).Return(copyDef.TblId).AnyTimes()
		autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
		setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

		err := c.reconcileAlterCopyAutoIncrement(
			"test", srcDef, mapCloneAutoIncrColumns(srcDef, copyDef, true), copyDef, copyRel, newAlterCopyAutoIncrementCleanup(c),
		)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrOutOfRange), err)
		require.Zero(t, resultMP.CurrNB(), "all internal SQL results must be closed")
	})

	t.Run("empty narrow source retains requested offset", func(t *testing.T) {
		for _, typ := range []types.T{types.T_int8, types.T_uint8} {
			t.Run(typ.String(), func(t *testing.T) {
				ctrl := gomock.NewController(t)
				resultMP := mpool.MustNewZero()
				sourceOffsetSQL := "select col_index, offset from mo_catalog.mo_increment_columns where table_id = 1"
				maxSQL := "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from `test`.`dept_copy`"
				spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
					sourceOffsetSQL: newTableCloneOffsetResult(t, resultMP, 0, 0),
					maxSQL:          newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{0}),
				}}
				c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
				srcDef := &plan.TableDef{TblId: 1, Cols: []*plan.ColDef{{
					ColId: 10, Name: "id", Typ: plan.Type{Id: int32(typ), AutoIncr: true},
				}}}
				copyDef := &plan.TableDef{TblId: 2, Name: "dept_copy", AutoIncrOffset: 19, Cols: []*plan.ColDef{{
					ColId: 10, Name: "id", Typ: plan.Type{Id: int32(typ), AutoIncr: true},
				}}}
				copyRel := mock_frontend.NewMockRelation(ctrl)
				copyRel.EXPECT().GetTableID(gomock.Any()).Return(copyDef.TblId).AnyTimes()
				autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
				autoSvc.EXPECT().SetOffset(c.proc.Ctx, copyDef.TblId, "id", uint64(19), c.proc.GetTxnOperator())
				setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

				require.NoError(t, c.reconcileAlterCopyAutoIncrement(
					"test", srcDef, mapCloneAutoIncrColumns(srcDef, copyDef, true), copyDef, copyRel,
					newAlterCopyAutoIncrementCleanup(c),
				))
				require.Zero(t, resultMP.CurrNB(), "all internal SQL results must be closed")
			})
		}
	})
}

func TestReconcileAlterCopyAutoIncrementStopsAfterCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	resultMP := mpool.MustNewZero()
	firstMaxSQL := "select cast(coalesce(max(case when `first` > 0 then `first` else 0 end), 0) as unsigned) from `test`.`dept_copy`"
	spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
		firstMaxSQL: newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{40}),
	}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	ctx, cancel := context.WithCancel(c.proc.Ctx)
	c.proc.Ctx = ctx
	c.proc.ReplaceTopCtx(ctx)

	copyDef := &plan.TableDef{
		TblId:          2,
		Name:           "dept_copy",
		AutoIncrOffset: 99,
		Cols: []*plan.ColDef{
			{ColId: 20, Name: "first", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}},
			{ColId: 21, Name: "second", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}},
		},
	}
	copyRel := mock_frontend.NewMockRelation(ctrl)
	copyRel.EXPECT().GetTableID(gomock.Any()).Return(copyDef.TblId).AnyTimes()
	autoSvc := mock_frontend.NewMockAutoIncrementService(ctrl)
	autoSvc.EXPECT().SetOffset(ctx, copyDef.TblId, "first", uint64(99), c.proc.GetTxnOperator()).DoAndReturn(
		func(context.Context, uint64, string, uint64, client.TxnOperator) error {
			cancel()
			return nil
		},
	)
	setTestAutoIncrementService(t, c.proc.GetService(), autoSvc)

	err := c.reconcileAlterCopyAutoIncrement(
		"test", nil, nil, copyDef, copyRel, newAlterCopyAutoIncrementCleanup(c),
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []string{firstMaxSQL}, spyExec.executedSQLs)
	require.Zero(t, resultMP.CurrNB())
}

const (
	alterCopyTestPkNullCheckSQL      = "SELECT `col4` FROM `test`.`dept` WHERE `col4` IS NULL LIMIT 1"
	alterCopyTestPkDuplicateCheckSQL = "SELECT `col4` FROM `test`.`dept` GROUP BY `col4` HAVING count(*) > 1 LIMIT 1"
)

func (e *alterCopyInsertSpyExecutor) Exec(
	ctx context.Context,
	sql string,
	opts executor.Options,
) (executor.Result, error) {
	e.executedSQLs = append(e.executedSQLs, sql)
	if sql == e.insertSQL {
		e.insertCtx = ctx
		e.insertOption = opts.StatementOption()
		return executor.Result{}, e.insertErr
	}
	if e.errs != nil {
		if err, ok := e.errs[sql]; ok {
			return executor.Result{}, err
		}
	}
	if results := e.resultSequences[sql]; len(results) > 0 {
		e.resultSequences[sql] = results[1:]
		return results[0], nil
	}
	if e.results != nil {
		if res, ok := e.results[sql]; ok {
			return res, nil
		}
	}
	return executor.Result{}, nil
}

func (e *alterCopyInsertSpyExecutor) ExecTxn(
	ctx context.Context,
	execFunc func(executor.TxnExecutor) error,
	opts executor.Options,
) error {
	return execFunc(executor.NewMemTxnExecutor(func(sql string) (executor.Result, error) {
		return e.Exec(ctx, sql, opts)
	}, opts.Txn()))
}

func TestCloneRepairUsesSnapshotIndexVisibility(t *testing.T) {
	ctrl := gomock.NewController(t)
	resultMP := mpool.MustNewZero()
	result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, resultMP)
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(result, 0, []string{"hidden_key"}))
	snapshot := &plan2.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: 51, LogicalTime: 2},
		Tenant: &plan2.SnapshotTenant{TenantID: 4},
	}
	wantRead := "select distinct name from mo_catalog.mo_indexes {MO_TS = '51-2'} where table_id = 17 and is_visible = 0"
	wantWrite := "update mo_catalog.mo_indexes set is_visible = 0 where table_id = 31 and name = 'hidden_key'"
	spy := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{wantRead: result.GetResult()}}
	c := newAlterCopyPrecheckCompile(t, ctrl, spy)
	names, err := c.invisibleIndexNames(17, snapshot, int32(snapshot.Tenant.TenantID))
	require.NoError(t, err)
	require.Equal(t, []string{"hidden_key"}, names)
	require.NoError(t, c.setInvisibleIndexes(31, names))
	require.Equal(t, []string{wantRead, wantWrite}, spy.executedSQLs)
	require.Zero(t, resultMP.CurrNB())
}

type generatedRetryWorkspace struct {
	Ws
	snapshot timestamp.Timestamp
}

func (w *generatedRetryWorkspace) AdvanceSnapshot(_ context.Context, ts timestamp.Timestamp) error {
	w.snapshot.PhysicalTime = ts.PhysicalTime + 1
	return nil
}

func TestGeneratedDecimalSourceLockRetry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		repair bool
		count  int64
	}{
		{"equal repair", true, 0},
		{"drifting repair", true, 1},
		{"drifting manual copy", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.Buf = buffer.New()
			proc.Base.SessionInfo.TimeZone = time.Local
			ctx := defines.AttachAccountId(t.Context(), 0)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			lockSvc := mock_lock.NewMockLockService(ctrl)
			lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: "generated-retry-" + tc.name}).AnyTimes()
			proc.Base.LockService = lockSvc
			ws := &generatedRetryWorkspace{}
			op := mock_frontend.NewMockTxnOperator(ctrl)
			op.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic, Isolation: txn.TxnIsolation_RC}).AnyTimes()
			op.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			op.EXPECT().GetWorkspace().Return(ws).AnyTimes()
			op.EXPECT().NextSequence().Return(uint64(1)).AnyTimes()
			op.EXPECT().SnapshotTS().DoAndReturn(func() timestamp.Timestamp { return ws.snapshot }).AnyTimes()
			proc.Base.TxnOperator = op

			stubs := gostub.New()
			t.Cleanup(stubs.Reset)
			stubs.Stub(&lockMoDatabase, func(*Compile, string, lock.LockMode) error { return nil })
			stubs.Stub(&lockMoTable, func(*Compile, string, string, lock.LockMode) error { return nil })
			locks := 0
			stubs.Stub(&lockTable, func(ctx context.Context, _ engine.Engine, _ *process.Process, _ engine.Relation, _ string, _ bool) error {
				locks++
				if locks == 1 {
					return moerr.NewTxnNeedRetryWithDefChanged(ctx)
				}
				return nil
			})

			expr, err := plan.BindFuncExprImplByPlanExpr(ctx, "cast", []*plan2.Expr{
				{Typ: plan2.Type{Id: int32(types.T_varbinary), Width: 1}, Expr: &plan2.Expr_Lit{Lit: &plan2.Literal{IsBin: true, Value: &plan2.Literal_Sval{Sval: "\x01"}}}},
				{Typ: plan2.Type{Id: int32(types.T_decimal64), Width: 4, Scale: 2}, Expr: &plan2.Expr_T{T: &plan2.TargetType{}}},
			})
			require.NoError(t, err)
			col := &plan2.ColDef{ColId: 1, Name: "g", Typ: expr.Typ, GeneratedCol: &plan2.GeneratedCol{Expr: expr, IsStored: true}}
			src := &plan2.TableDef{TblId: 41, Name: "source", Cols: []*plan2.ColDef{col}}
			dst := plan.DeepCopyTableDef(src, true)
			dst.Name = "replacement"
			qry := &plan2.AlterTable{Database: "MiXeD", TableDef: src, CopyTableDef: dst,
				ChangeTblColIdMap: map[uint64]*plan2.ColDef{1: {Name: "g"}}}
			p := &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_ALTER_TABLE, Definition: &plan2.DataDefinition_AlterTable{AlterTable: qry},
			}}}
			rel := mock_frontend.NewMockRelation(ctrl)
			rel.EXPECT().GetTableID(gomock.Any()).Return(src.TblId).AnyTimes()
			rel.EXPECT().GetTableDef(gomock.Any()).Return(src).AnyTimes()
			db := mock_frontend.NewMockDatabase(ctrl)
			db.EXPECT().Relation(gomock.Any(), "source", gomock.Any()).Return(rel, nil).AnyTimes()
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Database(gomock.Any(), "MiXeD", gomock.Any()).Return(db, nil).AnyTimes()
			const scan = "SELECT COUNT(CASE WHEN FALSE THEN 1 END) FROM `MiXeD`.`source`"
			resultMP := mpool.MustNewZero()
			spy := &alterCopyInsertSpyExecutor{resultSequences: map[string][]executor.Result{}}
			scans := 1
			if tc.repair && tc.count != 0 {
				scans++
			}
			for range scans {
				spy.resultSequences[scan] = append(spy.resultSequences[scan],
					newAlterCopyFixedResult(t, resultMP, types.T_int64.ToType(), []int64{tc.count}))
			}
			rt := moruntime.DefaultRuntime()
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, spy)
			moruntime.SetupServiceBasedRuntime(proc.GetService(), rt)

			c := NewCompile("test", "MiXeD", "ALTER TABLE source ALGORITHM=COPY", "", "", eng, proc, nil, false, nil, time.Now())
			t.Cleanup(c.Release)
			c.pn = p
			lower := int64(0)
			c.lowerCaseTableNames = &lower
			if tc.repair {
				c.generatedDecimalReconcile = []string{"g"}
			}
			c.SetBuildPlanFunc(func(context.Context) (*plan2.Plan, error) { return p, nil })
			stop := errors.New("stop after checking generated repair plan")
			var replannedBy *Compile
			c.SetAlterCopyReplanner(func(attempt *Compile, diff map[string]bool) (*plan2.Plan, error) {
				replannedBy = attempt
				require.Equal(t, map[string]bool{"g": true}, diff)
				require.Same(t, op, attempt.proc.GetTxnOperator())
				return nil, stop
			})
			first := &Scope{Plan: p}
			err = first.AlterTableCopy(c)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
			require.Empty(t, spy.executedSQLs)
			next, err := c.buildRetryCompile(true)
			require.NoError(t, err)
			t.Cleanup(next.Release)
			require.Same(t, &lower, next.lowerCaseTableNames)
			second := &Scope{Plan: next.pn}
			err = second.AlterTableCopy(next)
			if tc.count == 0 {
				require.NoError(t, err)
				require.Nil(t, replannedBy)
				require.Equal(t, uint64(41), rel.GetTableID(ctx))
			} else {
				require.ErrorIs(t, err, stop)
				require.Same(t, next, replannedBy)
			}
			require.Equal(t, 2, locks)
			require.Empty(t, spy.resultSequences[scan])
			require.Zero(t, resultMP.CurrNB())
		})
	}
}

func TestScopeAlterTableCopyInsertTmpDataPipelineFlush(t *testing.T) {
	insertErr := errors.New("stop after insert-copy")

	for _, tc := range []struct {
		name               string
		skipPkDedup        bool
		nilCtxBeforeInsert bool
		wantPipelineFlush  bool
		insertErr          error
		wantReplan         bool
		convertedGenerated string
	}{
		{
			name:               "skip pk dedup false",
			skipPkDedup:        false,
			nilCtxBeforeInsert: false,
			wantPipelineFlush:  false,
		},
		{
			name:               "skip pk dedup true",
			skipPkDedup:        true,
			nilCtxBeforeInsert: false,
			wantPipelineFlush:  true,
		},
		{
			name:               "skip pk dedup true with nil proc ctx",
			skipPkDedup:        true,
			nilCtxBeforeInsert: true,
			wantPipelineFlush:  true,
		},
		{
			name:       "copy retry rebuilds the plan",
			insertErr:  moerr.NewTxnNeedRetryNoCtx(),
			wantReplan: true,
		},
		{
			name:      "definition retry is preserved",
			insertErr: moerr.NewTxnNeedRetryWithDefChangedNoCtx(),
		},
		{
			name:      "cancellation is preserved",
			insertErr: context.Canceled,
		},
		{
			name:               "generated decimal conversion skips legacy expression",
			convertedGenerated: "legacy",
		},
		{
			name:               "generated decimal conversion skips stored-only scan",
			convertedGenerated: "normalized",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.Buf = buffer.New()
			proc.Base.SessionInfo.TimeZone = time.Local

			serviceID := "alter-copy-pipeline-flush-" + tc.name
			lockSvc := mock_lock.NewMockLockService(ctrl)
			lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: serviceID}).AnyTimes()
			proc.Base.LockService = lockSvc
			require.Equal(t, serviceID, proc.GetService())

			const accountID = catalog.System_Account
			ctx := defines.AttachAccountId(context.Background(), accountID)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)

			txnCli, txnOp := newTestTxnClientAndOp(ctrl)
			proc.Base.TxnClient = txnCli
			proc.Base.TxnOperator = txnOp

			tableDef := &plan.TableDef{
				TblId: 1,
				Name:  "dept",
			}
			copyTableDef := &plan.TableDef{
				TblId: 2,
				Name:  "dept_copy",
			}
			alterTable := &plan2.AlterTable{
				Database:          "test",
				TableDef:          tableDef,
				CopyTableDef:      copyTableDef,
				CreateTmpTableSql: "create table dept_copy",
				InsertTmpDataSql:  "insert into dept_copy select * from dept",
				Options:           &plan2.AlterCopyOpt{SkipPkDedup: tc.skipPkDedup, TargetTableName: "dept_copy"},
			}
			const generatedScan = "SELECT COUNT(CASE WHEN FALSE THEN 1 END) FROM `test`.`dept`"
			if tc.convertedGenerated != "" {
				typ := plan2.Type{Id: int32(types.T_decimal64), Width: 4, Scale: 2}
				expr := &plan2.Expr{
					Typ: typ,
					Expr: &plan2.Expr_Lit{Lit: &plan2.Literal{
						Value: &plan2.Literal_Decimal64Val{Decimal64Val: &plan2.Decimal64{A: 50}},
					}},
				}
				if tc.convertedGenerated == "legacy" {
					var err error
					expr, err = plan.BindFuncExprImplByPlanExpr(ctx, "cast", []*plan2.Expr{
						{
							Typ: plan2.Type{Id: int32(types.T_varbinary), Width: 1},
							Expr: &plan2.Expr_Lit{Lit: &plan2.Literal{
								IsBin: true,
								Value: &plan2.Literal_Sval{Sval: "\x01"},
							}},
						},
						{Typ: typ, Expr: &plan2.Expr_T{T: &plan2.TargetType{}}},
					})
					require.NoError(t, err)
				}
				tableDef.Cols = []*plan2.ColDef{{
					ColId: 1, Name: "g", Typ: typ,
					GeneratedCol: &plan2.GeneratedCol{Expr: expr, IsStored: true},
				}}
				copyTableDef.Cols = []*plan2.ColDef{{ColId: 1, Name: "g", Typ: typ}}
				alterTable.ChangeTblColIdMap = map[uint64]*plan2.ColDef{1: copyTableDef.Cols[0]}
				alterTable.InsertTmpDataSql = "insert into dept_copy(g) select g from dept"
				candidates, err := plan.GeneratedDecimalCandidates(ctx, tableDef, nil)
				require.NoError(t, err)
				if tc.convertedGenerated == "legacy" {
					require.Equal(t, []string{"g"}, candidates)
				} else {
					require.Empty(t, candidates)
				}
			}
			s := &Scope{
				Magic: AlterTable,
				Plan: &plan.Plan{
					Plan: &plan2.Plan_Ddl{
						Ddl: &plan2.DataDefinition{
							DdlType: plan2.DataDefinition_ALTER_TABLE,
							Definition: &plan2.DataDefinition_AlterTable{
								AlterTable: alterTable,
							},
						},
					},
				},
			}

			originRel := mock_frontend.NewMockRelation(ctrl)
			originRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
			originRel.EXPECT().GetTableIdentity().Return(defines.TableIdentity{LogicalID: 1}).AnyTimes()
			getTableDefCalls := 1
			if tc.convertedGenerated != "" {
				getTableDefCalls++
			}
			originRel.EXPECT().GetTableDef(ctx).Return(tableDef).Times(getTableDefCalls)

			copyRel := mock_frontend.NewMockRelation(ctrl)
			if tc.nilCtxBeforeInsert {
				copyRel.EXPECT().CopyTableDef(gomock.Any()).DoAndReturn(func(context.Context) *plan.TableDef {
					proc.Ctx = nil
					return &plan.TableDef{
						TblId: 2,
						Name:  "dept_copy",
					}
				})
			} else {
				copyRel.EXPECT().CopyTableDef(gomock.Any()).Return(&plan.TableDef{
					TblId: 2,
					Name:  "dept_copy",
				}).AnyTimes()
			}

			mockDb := mock_frontend.NewMockDatabase(ctrl)
			mockDb.EXPECT().Relation(gomock.Any(), "dept", gomock.Any()).Return(originRel, nil).AnyTimes()
			mockDb.EXPECT().Relation(gomock.Any(), "dept_copy", gomock.Any()).Return(copyRel, nil).AnyTimes()

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Database(gomock.Any(), "test", gomock.Any()).Return(mockDb, nil).AnyTimes()

			caseErr := insertErr
			if tc.insertErr != nil {
				caseErr = tc.insertErr
			}
			spyExec := &alterCopyInsertSpyExecutor{
				insertSQL: alterTable.InsertTmpDataSql,
				insertErr: caseErr,
			}
			if tc.convertedGenerated != "" {
				spyExec.errs = map[string]error{generatedScan: errors.New("obsolete generated expression was checked")}
			}
			rt := moruntime.DefaultRuntime()
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, spyExec)
			moruntime.SetupServiceBasedRuntime(proc.GetService(), rt)

			c := NewCompile("test", "test", "alter table dept", "", "", eng, proc, nil, false, nil, time.Now())
			c.pn = s.Plan
			origCtx := proc.Ctx

			err := s.AlterTableCopy(c)
			if tc.wantReplan {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), err)
			} else {
				require.ErrorIs(t, err, caseErr)
			}
			require.NotContains(t, spyExec.executedSQLs, generatedScan)
			require.NotNil(t, spyExec.insertCtx)
			assert.Equal(t, tc.wantPipelineFlush, spyExec.insertCtx.Value(ioutil.PipelineFlushKey) == true)

			insertAccountID, err := defines.GetAccountId(spyExec.insertCtx)
			require.NoError(t, err)
			assert.Equal(t, accountID, insertAccountID)

			if tc.nilCtxBeforeInsert {
				require.NotNil(t, proc.Ctx)
				require.NotSame(t, spyExec.insertCtx, proc.Ctx)
				require.Same(t, proc.GetTopContext(), proc.Ctx)

				restoredAccountID, err := defines.GetAccountId(proc.Ctx)
				require.NoError(t, err)
				assert.Equal(t, accountID, restoredAccountID)
			} else {
				require.Same(t, origCtx, proc.Ctx)
			}
			assert.NotEqual(t, true, proc.Ctx.Value(ioutil.PipelineFlushKey))

			require.Equal(t, "dept_copy", spyExec.insertOption.InternalInsertOptions().Dedup.TargetTableName)
			require.Same(t, alterTable.Options, spyExec.insertOption.InternalInsertOptions().Dedup)
		})
	}
}

func TestGetAlterCopyPkPrecheck(t *testing.T) {
	for _, tc := range []struct {
		name             string
		tableDef         *plan.TableDef
		copyTableDef     *plan.TableDef
		skipPkDedup      bool
		wantCols         []string
		wantCheckNotNull bool
	}{
		{
			name: "add pk on nullable original column",
			tableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			},
			copyTableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", NotNull: true, Primary: true, Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
			},
			wantCols:         []string{"col4"},
			wantCheckNotNull: true,
		},
		{
			name: "add pk on not null original column",
			tableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", NotNull: true, Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			},
			copyTableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", NotNull: true, Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
			},
			wantCols: []string{"col4"},
		},
		{
			name: "static skip pk dedup needs no precheck",
			tableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
			},
			copyTableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
			},
			skipPkDedup: true,
		},
		{
			name: "pk column is not copied from original table",
			tableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			},
			copyTableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "new_col", Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "new_col", Names: []string{"new_col"}},
			},
		},
		{
			name: "pk column type change can change dedup key value",
			tableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", Typ: plan.Type{Id: int32(types.T_varchar), Width: 16}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			},
			copyTableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", NotNull: true, Primary: true, Typ: plan.Type{Id: int32(types.T_int32)}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
			},
		},
		{
			name: "pk column width change can change dedup key value",
			tableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", Typ: plan.Type{Id: int32(types.T_varchar), Width: 32}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
			},
			copyTableDef: &plan.TableDef{
				Cols: []*plan.ColDef{{Name: "col4", NotNull: true, Primary: true, Typ: plan.Type{Id: int32(types.T_varchar), Width: 8}}},
				Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			qry := &plan2.AlterTable{
				TableDef:          tc.tableDef,
				CopyTableDef:      tc.copyTableDef,
				ChangeTblColIdMap: map[uint64]*plan2.ColDef{0: {Name: "col4"}},
				Options: &plan2.AlterCopyOpt{
					SkipPkDedup:     tc.skipPkDedup,
					TargetTableName: "dept_copy",
				},
			}
			pkCols, checkNotNull := getAlterCopyPkPrecheck(qry)
			assert.Equal(t, tc.wantCols, pkCols)
			assert.Equal(t, tc.wantCheckNotNull, checkNotNull)
		})
	}
}

func TestAlterCopyPkPrecheckRequiresOriginalColumnIdentity(t *testing.T) {
	testCases := []struct {
		name   string
		change func(*plan2.AlterTable)
		want   bool
	}{
		{name: "same source", want: true},
		{name: "case insensitive final name", change: func(a *plan2.AlterTable) { a.ChangeTblColIdMap[1].Name = "A" }, want: true},
		{name: "missing map", change: func(a *plan2.AlterTable) { a.ChangeTblColIdMap = nil }},
		{name: "missing second key", change: func(a *plan2.AlterTable) { delete(a.ChangeTblColIdMap, 2) }},
		{name: "nil mapping", change: func(a *plan2.AlterTable) { a.ChangeTblColIdMap[1] = nil }},
		{name: "different final name", change: func(a *plan2.AlterTable) { a.ChangeTblColIdMap[1].Name = "other" }},
		{name: "replacement with same name", change: func(a *plan2.AlterTable) { a.CopyTableDef.Cols[0].ColId = 3 }},
		{name: "different sequence", change: func(a *plan2.AlterTable) { a.CopyTableDef.Cols[0].Seqnum++ }},
		{name: "generated source", change: func(a *plan2.AlterTable) { a.TableDef.Cols[0].GeneratedCol = &plan2.GeneratedCol{} }},
		{name: "generated target", change: func(a *plan2.AlterTable) { a.CopyTableDef.Cols[0].GeneratedCol = &plan2.GeneratedCol{} }},
		{name: "hidden source", change: func(a *plan2.AlterTable) { a.TableDef.Cols[0].Hidden = true }},
		{name: "unknown identity", change: func(a *plan2.AlterTable) {
			a.TableDef.Cols[0].ColId, a.CopyTableDef.Cols[0].ColId = plan.UnKnownColId, plan.UnKnownColId
			a.ChangeTblColIdMap[plan.UnKnownColId] = &plan2.ColDef{Name: "a"}
		}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			typ := plan2.Type{Id: int32(types.T_decimal64), Width: 10, Table: "t"}
			old := &plan2.TableDef{Cols: []*plan2.ColDef{
				{Name: "a", ColId: 1, Seqnum: 0, Typ: typ},
				{Name: "b", ColId: 2, Seqnum: 1, Typ: typ, NotNull: true},
			}}
			copyDef := &plan2.TableDef{Cols: []*plan2.ColDef{
				{Name: "a", ColId: 1, Seqnum: 0, Typ: typ},
				{Name: "b", ColId: 2, Seqnum: 1, Typ: typ, NotNull: true},
			}, Pkey: &plan2.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"a", "b"}}}
			query := &plan2.AlterTable{TableDef: old, CopyTableDef: copyDef, Options: &plan2.AlterCopyOpt{},
				ChangeTblColIdMap: map[uint64]*plan2.ColDef{1: {Name: "a"}, 2: {Name: "b"}}}
			if tc.change != nil {
				tc.change(query)
			}
			cols, checkNotNull := getAlterCopyPkPrecheck(query)
			if tc.want {
				require.Equal(t, []string{"a", "b"}, cols)
				require.True(t, checkNotNull)
			} else {
				require.Empty(t, cols)
				require.False(t, checkNotNull)
			}
		})
	}
}

func TestScopeAlterTableCopyPrecheckPrimaryKeyThenSkipDedup(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	proc.Base.SessionInfo.TimeZone = time.Local

	serviceID := "alter-copy-pk-precheck"
	lockSvc := mock_lock.NewMockLockService(ctrl)
	lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: serviceID}).AnyTimes()
	proc.Base.LockService = lockSvc
	require.Equal(t, serviceID, proc.GetService())

	const accountID = catalog.System_Account
	ctx := defines.AttachAccountId(context.Background(), accountID)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnCli, txnOp := newTestTxnClientAndOp(ctrl)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp

	tableDef := &plan.TableDef{
		TblId: 1,
		Name:  "dept",
		Cols: []*plan.ColDef{
			{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
	}
	copyTableDef := &plan.TableDef{
		TblId: 2,
		Name:  "dept_copy",
		Cols: []*plan.ColDef{
			{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
	}
	alterTable := &plan2.AlterTable{
		Database:          "test",
		TableDef:          tableDef,
		CopyTableDef:      copyTableDef,
		ChangeTblColIdMap: map[uint64]*plan2.ColDef{0: {Name: "col4"}},
		CreateTmpTableSql: "create table dept_copy",
		InsertTmpDataSql:  "insert into dept_copy select * from dept",
		Options: &plan2.AlterCopyOpt{
			SkipPkDedup:     false,
			TargetTableName: "dept_copy",
		},
	}
	s := &Scope{
		Magic: AlterTable,
		Plan: &plan.Plan{
			Plan: &plan2.Plan_Ddl{
				Ddl: &plan2.DataDefinition{
					DdlType: plan2.DataDefinition_ALTER_TABLE,
					Definition: &plan2.DataDefinition_AlterTable{
						AlterTable: alterTable,
					},
				},
			},
		},
	}

	originRel := mock_frontend.NewMockRelation(ctrl)
	originRel.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
	originRel.EXPECT().GetTableIdentity().Return(defines.TableIdentity{LogicalID: 1}).AnyTimes()
	originRel.EXPECT().GetTableDef(ctx).Return(tableDef)

	copyRel := mock_frontend.NewMockRelation(ctrl)
	copyRel.EXPECT().CopyTableDef(gomock.Any()).Return(copyTableDef).AnyTimes()

	mockDb := mock_frontend.NewMockDatabase(ctrl)
	mockDb.EXPECT().Relation(gomock.Any(), "dept", gomock.Any()).Return(originRel, nil).AnyTimes()
	mockDb.EXPECT().Relation(gomock.Any(), "dept_copy", gomock.Any()).Return(copyRel, nil).AnyTimes()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "test", gomock.Any()).Return(mockDb, nil).AnyTimes()

	insertErr := errors.New("stop after insert-copy")
	spyExec := &alterCopyInsertSpyExecutor{
		insertSQL: alterTable.InsertTmpDataSql,
		insertErr: insertErr,
	}
	rt := moruntime.DefaultRuntime()
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, spyExec)
	moruntime.SetupServiceBasedRuntime(proc.GetService(), rt)

	c := NewCompile("test", "test", "alter table dept", "", "", eng, proc, nil, false, nil, time.Now())
	c.pn = s.Plan

	err := s.AlterTableCopy(c)
	require.ErrorIs(t, err, insertErr)
	assert.False(t, alterTable.Options.SkipPkDedup)
	require.NotNil(t, spyExec.insertCtx)
	assert.Equal(t, true, spyExec.insertCtx.Value(ioutil.PipelineFlushKey) == true)
	require.NotSame(t, alterTable.Options, spyExec.insertOption.InternalInsertOptions().Dedup)
	require.True(t, spyExec.insertOption.InternalInsertOptions().Dedup.SkipPkDedup)
	require.Equal(t, alterTable.Options.TargetTableName, spyExec.insertOption.InternalInsertOptions().Dedup.TargetTableName)
	assert.Equal(t, []string{
		databranchutils.LineageOwnerPublicationLockSQL(),
		alterDataBranchParticipationSQL(1),
		alterDataBranchHistoricalSnapshotSourceProbeSQL("", 0, 1, 0, true),
		alterDataBranchHistoricalPitrSourceProbeSQL("", 0, 1, 0, true),
		alterDataBranchHistoricalSnapshotSourceProbeSQL("", 0, 1, 0, false),
		alterDataBranchHistoricalPitrSourceProbeSQL("", 0, 1, 0, false),
		alterTable.CreateTmpTableSql,
		alterCopyTestPkNullCheckSQL,
		alterCopyTestPkDuplicateCheckSQL,
		alterTable.InsertTmpDataSql,
	}, spyExec.executedSQLs)
}

func TestPrecheckAlterCopyPkDedupRejectsNull(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	alterTable := testAlterCopyAddPrimaryKeyPlan()
	spyExec := &alterCopyInsertSpyExecutor{}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	spyExec.results = map[string]executor.Result{
		alterCopyTestPkNullCheckSQL: newAlterCopyConstNullResult(c.proc.Mp(), types.T_int32.ToType()),
	}

	opt, err := c.precheckAlterCopyPkDedup("test", "dept", alterTable)
	require.Error(t, err)
	require.Nil(t, opt)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrBadNullError))
	assert.False(t, alterTable.Options.SkipPkDedup)
	assert.Equal(t, []string{alterCopyTestPkNullCheckSQL}, spyExec.executedSQLs)
}

func TestPrecheckAlterCopyPkDedupRejectsDuplicate(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	alterTable := testAlterCopyAddPrimaryKeyPlan()
	spyExec := &alterCopyInsertSpyExecutor{}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
	spyExec.results = map[string]executor.Result{
		alterCopyTestPkDuplicateCheckSQL: newAlterCopyFixedResult(t, c.proc.Mp(), types.T_int32.ToType(), []int32{7}),
	}

	opt, err := c.precheckAlterCopyPkDedup("test", "dept", alterTable)
	require.Error(t, err)
	require.Nil(t, opt)
	assert.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry))
	assert.False(t, alterTable.Options.SkipPkDedup)
	assert.Equal(t, []string{alterCopyTestPkNullCheckSQL, alterCopyTestPkDuplicateCheckSQL}, spyExec.executedSQLs)
}

func TestPrecheckAlterCopyPkDedupDoesNotCheckDifferentSource(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	alterTable := testAlterCopyAddPrimaryKeyPlan()
	alterTable.ChangeTblColIdMap[0].Name = "other"
	spyExec := &alterCopyInsertSpyExecutor{}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)

	opt, err := c.precheckAlterCopyPkDedup("test", "dept", alterTable)
	require.NoError(t, err)
	require.Same(t, alterTable.Options, opt)
	require.False(t, opt.SkipPkDedup)
	require.False(t, shouldEnableAlterCopyPipelineFlush(opt))
	require.Empty(t, spyExec.executedSQLs)
}

func TestPrecheckAlterCopyPkDedupCanSkipNullCheck(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	alterTable := testAlterCopyAddPrimaryKeyPlan()
	alterTable.TableDef.Cols[0].NotNull = true
	spyExec := &alterCopyInsertSpyExecutor{}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)

	opt, err := c.precheckAlterCopyPkDedup("test", "dept", alterTable)
	require.NoError(t, err)
	require.NotNil(t, opt)
	assert.True(t, opt.SkipPkDedup)
	assert.False(t, alterTable.Options.SkipPkDedup)
	require.NotSame(t, alterTable.Options, opt)
	assert.Equal(t, []string{alterCopyTestPkDuplicateCheckSQL}, spyExec.executedSQLs)
}

func TestPrecheckAlterCopyPkDedupDoesNotMutatePlanOption(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	alterTable := testAlterCopyAddPrimaryKeyPlan()
	spyExec := &alterCopyInsertSpyExecutor{}
	c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)

	firstOpt, err := c.precheckAlterCopyPkDedup("test", "dept", alterTable)
	require.NoError(t, err)
	require.NotNil(t, firstOpt)
	require.True(t, firstOpt.SkipPkDedup)
	require.False(t, alterTable.Options.SkipPkDedup)

	secondOpt, err := c.precheckAlterCopyPkDedup("test", "dept", alterTable)
	require.NoError(t, err)
	require.NotNil(t, secondOpt)
	require.True(t, secondOpt.SkipPkDedup)
	require.False(t, alterTable.Options.SkipPkDedup)
	require.NotSame(t, firstOpt, secondOpt)

	assert.Equal(t, []string{
		alterCopyTestPkNullCheckSQL,
		alterCopyTestPkDuplicateCheckSQL,
		alterCopyTestPkNullCheckSQL,
		alterCopyTestPkDuplicateCheckSQL,
	}, spyExec.executedSQLs)
}

func testAlterCopyAddPrimaryKeyPlan() *plan2.AlterTable {
	return &plan2.AlterTable{
		Database:          "test",
		ChangeTblColIdMap: map[uint64]*plan2.ColDef{0: {Name: "col4"}},
		TableDef: &plan.TableDef{
			Name: "dept",
			Cols: []*plan.ColDef{
				{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
		},
		CopyTableDef: &plan.TableDef{
			Name: "dept_copy",
			Cols: []*plan.ColDef{
				{Name: "col4", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "col4", Names: []string{"col4"}},
		},
		Options: &plan2.AlterCopyOpt{
			SkipPkDedup:     false,
			TargetTableName: "dept_copy",
		},
	}
}

func newAlterCopyPrecheckCompile(
	t *testing.T,
	ctrl *gomock.Controller,
	exec executor.SQLExecutor,
) *Compile {
	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()
	proc.Base.SessionInfo.TimeZone = time.Local

	serviceID := "alter-copy-precheck-" + t.Name()
	lockSvc := mock_lock.NewMockLockService(ctrl)
	lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: serviceID}).AnyTimes()
	proc.Base.LockService = lockSvc

	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc.Ctx = ctx
	proc.ReplaceTopCtx(ctx)

	txnCli, txnOp := newTestTxnClientAndOp(
		ctrl,
		alterCopyAutoIncrEpochWorkspace{
			Workspace: &Ws{},
			supported: true,
		},
	)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp

	rt := moruntime.DefaultRuntime()
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	moruntime.SetupServiceBasedRuntime(proc.GetService(), rt)

	eng := mock_frontend.NewMockEngine(ctrl)
	c := NewCompile("test", "test", "alter table dept", "", "", eng, proc, nil, false, nil, time.Now())
	c.pn = &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_ALTER_TABLE,
			},
		},
	}
	return c
}

func newAlterCopyConstNullResult(mp *mpool.MPool, typ types.Type) executor.Result {
	bat := batch.NewWithSize(1)
	bat.SetRowCount(1)
	bat.Vecs[0] = vector.NewConstNull(typ, 1, mp)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
}

func newAlterCopyFixedResult[T any](t *testing.T, mp *mpool.MPool, typ types.Type, values []T) executor.Result {
	memRes := executor.NewMemResult([]types.Type{typ}, mp)
	memRes.NewBatchWithRowCount(len(values))
	require.NoError(t, executor.AppendFixedRows(memRes, 0, values))
	return memRes.GetResult()
}

func TestLoadAlterDataBranchHistoricalSourcesUsesPitrCatalogType(t *testing.T) {
	now := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.UTC)
	ctrl := gomock.NewController(t)
	c := newAlterCopyPrecheckCompile(t, ctrl, &alterCopyInsertSpyExecutor{})
	mp := c.proc.Mp()
	results := map[string]executor.Result{
		alterDataBranchSnapshotSourceSQL(): newAlterLineageSnapshotSourceResult(
			t, mp, nil, nil, nil, nil, nil, nil,
		),
		alterDataBranchPitrSourceSQL(): newAlterLineagePitrSourceResult(
			t, mp,
			[]string{"database", "table"},
			[]string{"tenant", "tenant"},
			[]string{"db_hour", "db_day"},
			[]string{"", "tbl"},
			[]uint64{101, 102},
			[]uint8{1, 100},
			[]string{"h", "d"},
		),
	}

	sources, err := loadAlterDataBranchHistoricalSourcesWithQuery(
		func(sql string) (executor.Result, error) {
			res, ok := results[sql]
			require.True(t, ok, "unexpected lineage source query: %s", sql)
			return res, nil
		},
		now,
	)
	require.NoError(t, err)
	require.Equal(t, []databranchutils.HistoricalSource{
		{
			Level:        "database",
			AccountName:  "tenant",
			DatabaseName: "db_hour",
			ObjectID:     101,
			OldestTS:     now.Add(-time.Hour).UnixNano(),
		},
		{
			Level:        "table",
			AccountName:  "tenant",
			DatabaseName: "db_day",
			TableName:    "tbl",
			ObjectID:     102,
			OldestTS:     now.AddDate(0, 0, -100).UnixNano(),
		},
	}, sources)
}

func TestCompactExpiredAlterDataBranchLineage(t *testing.T) {
	now := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.UTC)
	cloneTS := now.Add(-48 * time.Hour).UnixNano()
	const (
		metadataSQL = "select table_id, p_table_id, clone_ts, creator, level, table_deleted from mo_catalog.mo_branch_metadata for update"
		edgeSQL     = "select sname, ts, account_name, database_name, table_name, obj_id from mo_catalog.mo_snapshots where kind = 'branch'"
		snapshotSQL = "select ts, level, account_name, database_name, table_name, obj_id from mo_catalog.mo_snapshots where kind = 'user'"
		pitrSQL     = "select level, account_name, database_name, table_name, obj_id, pitr_length, pitr_unit from mo_catalog.mo_pitr where pitr_status = 1"
	)

	for _, tc := range []struct {
		name          string
		pitrLength    uint8
		wantDeletes   bool
		wantSQLSuffix []string
	}{
		{
			name:        "expired PITR releases ALTER edge",
			pitrLength:  24,
			wantDeletes: true,
			wantSQLSuffix: []string{
				"delete from mo_catalog.mo_snapshots where kind = 'branch' and sname in ('__mo_branch_2')",
				"delete from mo_catalog.mo_branch_metadata where table_id in (2) and (level = 'alter' or level like 'alter:%')",
			},
		},
		{
			name:        "active PITR retains ALTER edge",
			pitrLength:  72,
			wantDeletes: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			spyExec := &alterCopyInsertSpyExecutor{results: make(map[string]executor.Result)}
			c := newAlterCopyPrecheckCompile(t, ctrl, spyExec)
			mp := c.proc.Mp()

			spyExec.results[metadataSQL] = newAlterLineageMetadataResult(
				t, mp, []uint64{2}, []uint64{1}, []int64{cloneTS},
				[]uint64{uint64(catalog.System_Account)}, []string{databranchutils.AlterLineageLevel}, []bool{false},
			)
			spyExec.results[edgeSQL] = newAlterLineageEdgeResult(
				t, mp, []string{databranchutils.BranchSnapshotName(2)}, []int64{cloneTS},
				[]string{"tenant"}, []string{"db"}, []string{"tbl"}, []uint64{1},
			)
			spyExec.results[snapshotSQL] = newAlterLineageSnapshotSourceResult(t, mp, nil, nil, nil, nil, nil, nil)
			spyExec.results[pitrSQL] = newAlterLineagePitrSourceResult(
				t, mp, []string{"table"}, []string{"tenant"}, []string{"db"}, []string{"tbl"},
				[]uint64{1}, []uint8{tc.pitrLength}, []string{"h"},
			)

			require.NoError(t, c.compactExpiredAlterDataBranchLineage(now))
			want := []string{metadataSQL, edgeSQL, snapshotSQL, pitrSQL}
			if tc.wantDeletes {
				want = append(want, databranchutils.LineageSnapshotAccountsSQL([]string{"tenant"}))
				want = append(want, tc.wantSQLSuffix...)
			}
			require.Equal(t, want, spyExec.executedSQLs)
		})
	}
}

func expiredAlterLineageGCResults(t *testing.T, now time.Time) (string, map[string]executor.Result) {
	t.Helper()
	cloneTS := now.Add(-48 * time.Hour).UnixNano()
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		defer mpool.DeleteMPool(mp)
		require.Zero(t, mp.CurrNB())
	})

	metadataSQL := fmt.Sprintf(
		"select table_id, p_table_id, clone_ts, creator, level, table_deleted from %s.%s for update",
		catalog.MO_CATALOG, catalog.MO_BRANCH_METADATA,
	)
	return metadataSQL, map[string]executor.Result{
		metadataSQL: newAlterLineageMetadataResult(
			t, mp, []uint64{2}, []uint64{1}, []int64{cloneTS},
			[]uint64{uint64(catalog.System_Account)}, []string{databranchutils.AlterLineageLevel}, []bool{false},
		),
		alterDataBranchLineageEdgeSQL(): newAlterLineageEdgeResult(
			t, mp, []string{databranchutils.BranchSnapshotName(2)}, []int64{cloneTS},
			[]string{"tenant"}, []string{"db"}, []string{"tbl"}, []uint64{1},
		),
		alterDataBranchSnapshotSourceSQL(): newAlterLineageSnapshotSourceResult(t, mp, nil, nil, nil, nil, nil, nil),
		alterDataBranchPitrSourceSQL(): newAlterLineagePitrSourceResult(
			t, mp, []string{"table"}, []string{"tenant"}, []string{"db"}, []string{"tbl"},
			[]uint64{1}, []uint8{24}, []string{"h"},
		),
	}
}

func TestCompactExpiredAlterDataBranchLineageWithExecutor(t *testing.T) {
	now := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.UTC)
	metadataSQL, results := expiredAlterLineageGCResults(t, now)
	var executed []string
	sqlExecutor := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		executed = append(executed, sql)
		return results[sql], nil
	})

	require.NoError(t, compactExpiredAlterDataBranchLineageWithExecutor(context.Background(), sqlExecutor, now))
	require.Equal(t, []string{
		metadataSQL,
		alterDataBranchLineageEdgeSQL(),
		alterDataBranchSnapshotSourceSQL(),
		alterDataBranchPitrSourceSQL(),
		databranchutils.LineageSnapshotAccountsSQL([]string{"tenant"}),
		"delete from mo_catalog.mo_snapshots where kind = 'branch' and sname in ('__mo_branch_2')",
		"delete from mo_catalog.mo_branch_metadata where table_id in (2) and (level = 'alter' or level like 'alter:%')",
	}, executed)
}

type lineageGCDeadlineExecutor struct {
	deadline time.Time
}

func (e *lineageGCDeadlineExecutor) Exec(
	context.Context, string, executor.Options,
) (executor.Result, error) {
	return executor.Result{}, nil
}

func (e *lineageGCDeadlineExecutor) ExecTxn(
	ctx context.Context,
	_ func(executor.TxnExecutor) error,
	_ executor.Options,
) error {
	e.deadline, _ = ctx.Deadline()
	return nil
}

func TestDataBranchLineageGCExecutorSetsDeadline(t *testing.T) {
	spyExec := &lineageGCDeadlineExecutor{}
	started := time.Now()
	require.NoError(t, DataBranchLineageGCExecutor(spyExec)(context.Background(), nil))
	require.False(t, spyExec.deadline.IsZero())
	require.WithinDuration(t, started.Add(dataBranchLineageGCTimeout), spyExec.deadline, time.Second)

	parentDeadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(context.Background(), parentDeadline)
	defer cancel()
	require.NoError(t, DataBranchLineageGCExecutor(spyExec)(ctx, nil))
	require.WithinDuration(t, parentDeadline, spyExec.deadline, time.Second)
}

func TestCompactExpiredAlterDataBranchLineageWithExecutorPropagatesDeleteError(t *testing.T) {
	now := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.UTC)
	_, results := expiredAlterLineageGCResults(t, now)
	wantErr := errors.New("delete failed")
	snapshotDeleteSQL := "delete from mo_catalog.mo_snapshots where kind = 'branch' and sname in ('__mo_branch_2')"
	sqlExecutor := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		if sql == snapshotDeleteSQL {
			return executor.Result{}, wantErr
		}
		return results[sql], nil
	})

	require.ErrorIs(t,
		compactExpiredAlterDataBranchLineageWithExecutor(context.Background(), sqlExecutor, now),
		wantErr,
	)
}

func TestDataBranchLineageGCExecutorDefersLockConflict(t *testing.T) {
	rollbackErr := errors.New("rollback failed")
	for _, tc := range []struct {
		name                 string
		cancel               bool
		rollbackErr, wantErr error
	}{
		{name: "next scheduled run"},
		{name: "parent canceled", cancel: true, wantErr: context.Canceled},
		{name: "rollback failed", rollbackErr: rollbackErr, wantErr: rollbackErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctrl := gomock.NewController(t)
			sqlExec := mock_executor.NewMockSQLExecutor(ctrl)
			tx := mock_executor.NewMockTxnExecutor(ctrl)
			metadataSQL, results := expiredAlterLineageGCResults(t, time.Now())
			sys := executor.StatementOption{}.WithAccountID(catalog.System_Account).WithWaitPolicy(lock.WaitPolicy_FastFail)
			for sql, result := range results {
				tx.EXPECT().Exec(sql, sys).Return(result, nil)
			}
			accounts := executor.NewMemResult([]types.Type{types.T_int32.ToType()}, results[metadataSQL].Mp)
			accounts.NewBatchWithRowCount(1)
			require.NoError(t, executor.AppendFixedRows(accounts, 0, []int32{42}))
			conflict := moerr.NewLockConflictNoCtx()
			gomock.InOrder(
				tx.EXPECT().Exec(databranchutils.LineageSnapshotAccountsSQL([]string{"tenant"}), sys).Return(accounts.GetResult(), nil),
				tx.EXPECT().Exec(alterDataBranchSnapshotSourceSQL(), sys.WithAccountID(42)).Return(executor.Result{}, nil),
				tx.EXPECT().Exec(databranchutils.BuildAlterLineageSnapshotDeleteSQL([]string{"__mo_branch_2"}), sys).Return(executor.Result{}, nil),
				tx.EXPECT().Exec(databranchutils.BuildAlterLineageMetadataDeleteSQL([]uint64{2}), sys).Return(executor.Result{}, conflict),
			)
			sqlExec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, fn func(executor.TxnExecutor) error, _ executor.Options) error {
					// A conflict after deleting snapshots must reach ExecTxn to
					// roll back the pair, even if the task itself can defer.
					err := fn(tx)
					require.Same(t, conflict, err)
					if tc.cancel {
						cancel()
					}
					if tc.rollbackErr != nil {
						return errors.Join(err, tc.rollbackErr)
					}
					return err
				})
			require.ErrorIs(t, DataBranchLineageGCExecutor(sqlExec)(ctx, nil), tc.wantErr)
		})
	}
}

func newAlterLineageMetadataResult(
	t *testing.T,
	mp *mpool.MPool,
	tableIDs, parentIDs []uint64,
	cloneTSs []int64,
	creators []uint64,
	levels []string,
	deleted []bool,
) executor.Result {
	memRes := executor.NewMemResult([]types.Type{
		types.T_uint64.ToType(), types.T_uint64.ToType(), types.T_int64.ToType(),
		types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_bool.ToType(),
	}, mp)
	memRes.NewBatchWithRowCount(len(tableIDs))
	require.NoError(t, executor.AppendFixedRows(memRes, 0, tableIDs))
	require.NoError(t, executor.AppendFixedRows(memRes, 1, parentIDs))
	require.NoError(t, executor.AppendFixedRows(memRes, 2, cloneTSs))
	require.NoError(t, executor.AppendFixedRows(memRes, 3, creators))
	require.NoError(t, executor.AppendStringRows(memRes, 4, levels))
	require.NoError(t, executor.AppendFixedRows(memRes, 5, deleted))
	return memRes.GetResult()
}

func newAlterLineageEdgeResult(
	t *testing.T,
	mp *mpool.MPool,
	names []string,
	cloneTSs []int64,
	accounts, databases, tables []string,
	objectIDs []uint64,
) executor.Result {
	memRes := executor.NewMemResult([]types.Type{
		types.T_varchar.ToType(), types.T_int64.ToType(), types.T_varchar.ToType(),
		types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType(),
	}, mp)
	memRes.NewBatchWithRowCount(len(names))
	require.NoError(t, executor.AppendStringRows(memRes, 0, names))
	require.NoError(t, executor.AppendFixedRows(memRes, 1, cloneTSs))
	require.NoError(t, executor.AppendStringRows(memRes, 2, accounts))
	require.NoError(t, executor.AppendStringRows(memRes, 3, databases))
	require.NoError(t, executor.AppendStringRows(memRes, 4, tables))
	require.NoError(t, executor.AppendFixedRows(memRes, 5, objectIDs))
	return memRes.GetResult()
}

func newAlterCopyNamedTableSnapshot(t *testing.T, mp *mpool.MPool) executor.Result {
	return newAlterLineageSnapshotSourceResult(t, mp, []int64{100}, []string{"table"},
		[]string{""}, []string{"test"}, []string{"dept"}, []uint64{1})
}

func newAlterLineageSnapshotSourceResult(
	t *testing.T,
	mp *mpool.MPool,
	cloneTSs []int64,
	levels, accounts, databases, tables []string,
	objectIDs []uint64,
) executor.Result {
	memRes := executor.NewMemResult([]types.Type{
		types.T_int64.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
		types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType(),
	}, mp)
	memRes.NewBatchWithRowCount(len(cloneTSs))
	require.NoError(t, executor.AppendFixedRows(memRes, 0, cloneTSs))
	require.NoError(t, executor.AppendStringRows(memRes, 1, levels))
	require.NoError(t, executor.AppendStringRows(memRes, 2, accounts))
	require.NoError(t, executor.AppendStringRows(memRes, 3, databases))
	require.NoError(t, executor.AppendStringRows(memRes, 4, tables))
	require.NoError(t, executor.AppendFixedRows(memRes, 5, objectIDs))
	return memRes.GetResult()
}

func newAlterLineagePitrSourceResult(
	t *testing.T,
	mp *mpool.MPool,
	levels, accounts, databases, tables []string,
	objectIDs []uint64,
	lengths []uint8,
	units []string,
) executor.Result {
	memRes := executor.NewMemResult([]types.Type{
		types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
		types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_uint8.ToType(),
		types.T_varchar.ToType(),
	}, mp)
	memRes.NewBatchWithRowCount(len(levels))
	require.NoError(t, executor.AppendStringRows(memRes, 0, levels))
	require.NoError(t, executor.AppendStringRows(memRes, 1, accounts))
	require.NoError(t, executor.AppendStringRows(memRes, 2, databases))
	require.NoError(t, executor.AppendStringRows(memRes, 3, tables))
	require.NoError(t, executor.AppendFixedRows(memRes, 4, objectIDs))
	require.NoError(t, executor.AppendFixedRows(memRes, 5, lengths))
	require.NoError(t, executor.AppendStringRows(memRes, 6, units))
	return memRes.GetResult()
}

func TestScope_AlterTableInplace(t *testing.T) {
	tableDef := &plan.TableDef{
		TblId: 282826,
		Name:  "dept",
		Cols: []*plan.ColDef{
			{
				ColId: 0,
				Name:  "deptno",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          27,
					NotNullable: false,
					AutoIncr:    true,
					Width:       32,
					Scale:       -1,
				},
				Default: &plan2.Default{},
				NotNull: true,
				Primary: true,
				Pkidx:   0,
			},
			{
				ColId: 1,
				Name:  "dname",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       15,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
			{
				ColId: 2,
				Name:  "loc",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       50,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
		},
		Pkey: &plan.PrimaryKeyDef{
			Cols:        nil,
			PkeyColId:   0,
			PkeyColName: "deptno",
			Names:       []string{"deptno"},
		},
		Indexes: []*plan.IndexDef{
			{
				IndexName:      "idxloc",
				Parts:          []string{"loc", "__mo_alias_deptno"},
				Unique:         false,
				IndexTableName: "__mo_index_secondary_0193dc98-4148-74f4-808a",
				TableExist:     true,
			},
		},
		Defs: []*plan2.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{
								Key:   "relkind",
								Value: "r",
							},
						},
					},
				},
			},
		},
	}

	alterTable := &plan2.AlterTable{
		Database: "test",
		TableDef: tableDef,
		Actions: []*plan2.AlterTable_Action{
			{
				Action: &plan2.AlterTable_Action_AddIndex{
					AddIndex: &plan2.AlterTableAddIndex{
						DbName:                "test",
						TableName:             "dept",
						OriginTablePrimaryKey: "deptno",
						IndexTableExist:       true,
						IndexInfo: &plan2.CreateTable{
							TableDef: &plan.TableDef{
								Indexes: []*plan.IndexDef{
									{
										IndexName:      "idx",
										Parts:          []string{"dname", "__mo_alias_deptno"},
										Unique:         false,
										IndexTableName: "__mo_index_secondary_0193d918",
										TableExist:     true,
									},
								},
							},
							IndexTables: []*plan.TableDef{
								{
									Name: "__mo_index_secondary_0193d918-3e7b",
									Cols: []*plan.ColDef{
										{
											Name: "__mo_index_idx_col",
											Alg:  plan2.CompressType_Lz4,
											Typ: plan.Type{
												Id:          61,
												NotNullable: false,
												AutoIncr:    false,
												Width:       65535,
												Scale:       0,
											},
											NotNull: false,
											Default: &plan2.Default{
												NullAbility: false,
											},
											Pkidx: 0,
										},
										{
											Name: "__mo_index_pri_col",
											Alg:  plan2.CompressType_Lz4,
											Typ: plan.Type{
												Id:          27,
												NotNullable: false,
												AutoIncr:    false,
												Width:       32,
												Scale:       -1,
											},
											NotNull: false,
											Default: &plan2.Default{
												NullAbility: false,
											},
											Pkidx: 0,
										},
									},
									Pkey: &plan2.PrimaryKeyDef{
										PkeyColName: "__mo_index_idx_col",
										Names:       []string{"__mo_index_idx_col"},
									},
								},
							},
						},
					},
				},
			},
		},
	}

	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_ALTER_TABLE,
				Definition: &plan2.DataDefinition_AlterTable{
					AlterTable: alterTable,
				},
			},
		},
	}

	s := &Scope{
		Magic:     AlterTable,
		Plan:      cplan,
		TxnOffset: 0,
	}

	sql := `alter table dept add index idx(dname)`

	convey.Convey("create table lock mo_database", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
		relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12").AnyTimes()
		mockDb.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDb, nil).AnyTimes()

		getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, _ engine.Relation) (*engine.ConstraintDef, error) {
			cstrDef := &engine.ConstraintDef{}
			cstrDef.Cts = make([]engine.Constraint, 0)
			return cstrDef, nil
		})
		defer getConstraintDef.Reset()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
		})
		defer lockMoDb.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.AlterTableInplace(c))
	})

	convey.Convey("create table lock mo_tables", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
		relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12").AnyTimes()
		mockDb.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDb, nil).AnyTimes()

		getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, _ engine.Relation) (*engine.ConstraintDef, error) {
			cstrDef := &engine.ConstraintDef{}
			cstrDef.Cts = make([]engine.Constraint, 0)
			return cstrDef, nil
		})
		defer getConstraintDef.Reset()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockMoTbl.Reset()

		lockTbl := gostub.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, _ engine.Relation, _ string, _ bool) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockTbl.Reset()

		lockIdxTbl := gostub.Stub(&lockIndexTable, func(_ context.Context, _ engine.Database, _ engine.Engine, _ *process.Process, _ string, _ bool) error {
			return moerr.NewParseErrorNoCtx("table \"__mo_index_unique_0192748f-6868-7182-a6de-2e457c2975c6\" does not exist")
		})
		defer lockIdxTbl.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.AlterTableInplace(c))
	})

	convey.Convey("create table lock index table1", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
		relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12").AnyTimes()
		mockDb.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDb, nil).AnyTimes()

		getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, _ engine.Relation) (*engine.ConstraintDef, error) {
			cstrDef := &engine.ConstraintDef{}
			cstrDef.Cts = make([]engine.Constraint, 0)
			return cstrDef, nil
		})
		defer getConstraintDef.Reset()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockMoTbl.Reset()

		lockTbl := gostub.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, _ engine.Relation, _ string, _ bool) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockTbl.Reset()

		lockIdxTbl := gostub.Stub(&lockIndexTable, func(_ context.Context, _ engine.Database, _ engine.Engine, _ *process.Process, _ string, _ bool) error {
			return moerr.NewParseErrorNoCtx("table \"__mo_index_unique_0192748f-6868-7182-a6de-2e457c2975c6\" does not exist")
		})
		defer lockIdxTbl.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.AlterTableCopy(c))
	})

	convey.Convey("create table lock index table2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
		relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12").AnyTimes()
		mockDb.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDb, nil).AnyTimes()

		getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, _ engine.Relation) (*engine.ConstraintDef, error) {
			cstrDef := &engine.ConstraintDef{}
			cstrDef.Cts = make([]engine.Constraint, 0)
			return cstrDef, nil
		})
		defer getConstraintDef.Reset()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockMoTbl.Reset()

		lockTbl := gostub.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, _ engine.Relation, _ string, _ bool) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockTbl.Reset()

		lockIdxTbl := gostub.Stub(&lockIndexTable, func(_ context.Context, _ engine.Database, _ engine.Engine, _ *process.Process, _ string, _ bool) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockIdxTbl.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.AlterTableInplace(c))
	})
}

func TestScope_AlterTableCopy(t *testing.T) {
	tableDef := &plan.TableDef{
		TblId: 282826,
		Name:  "dept",
		Cols: []*plan.ColDef{
			{
				ColId: 0,
				Name:  "deptno",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          27,
					NotNullable: false,
					AutoIncr:    true,
					Width:       32,
					Scale:       -1,
				},
				Default: &plan2.Default{},
				NotNull: true,
				Primary: true,
				Pkidx:   0,
			},
			{
				ColId: 1,
				Name:  "dname",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       15,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
			{
				ColId: 2,
				Name:  "loc",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       50,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
		},
		Pkey: &plan.PrimaryKeyDef{
			Cols:        nil,
			PkeyColId:   0,
			PkeyColName: "deptno",
			Names:       []string{"deptno"},
		},
		Indexes: []*plan.IndexDef{
			{
				IndexName:      "idxloc",
				Parts:          []string{"loc", "__mo_alias_deptno"},
				Unique:         false,
				IndexTableName: "__mo_index_secondary_0193dc98-4148-74f4-808a",
				TableExist:     true,
			},
		},
		Defs: []*plan2.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{
								Key:   "relkind",
								Value: "r",
							},
						},
					},
				},
			},
		},
	}

	copyTableDef := &plan.TableDef{
		TblId: 282826,
		Name:  "dept_copy_0193dcb4-4c07-77d8",
		Cols: []*plan.ColDef{
			{
				ColId: 1,
				Name:  "deptno",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          27,
					NotNullable: false,
					AutoIncr:    true,
					Width:       32,
					Scale:       -1,
				},
				Default: &plan2.Default{},
				NotNull: true,
				Primary: true,
				Pkidx:   0,
			},
			{
				ColId: 2,
				Name:  "dname",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       20,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
			{
				ColId: 3,
				Name:  "loc",
				Alg:   plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          61,
					NotNullable: false,
					AutoIncr:    false,
					Width:       50,
					Scale:       0,
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
			{
				ColId:  4,
				Name:   "__mo_rowid",
				Hidden: true,
				Alg:    plan2.CompressType_Lz4,
				Typ: plan.Type{
					Id:          101,
					NotNullable: true,
					AutoIncr:    false,
					Width:       0,
					Scale:       0,
					Table:       "dept",
				},
				Default: &plan2.Default{},
				NotNull: false,
				Primary: false,
				Pkidx:   0,
			},
		},
		TableType: "r",
		Createsql: `create table dept (deptno int unsigned auto_increment comment "部门编号", dname varchar(15) comment "部门名称", loc varchar(50) comment "部门所在位置", index idxloc (loc), primary key (deptno)) comment = '部门表'`,
		Pkey: &plan.PrimaryKeyDef{
			Cols:        nil,
			PkeyColId:   0,
			PkeyColName: "deptno",
			Names:       []string{"deptno"},
		},
		Indexes: []*plan.IndexDef{
			{
				IndexName:      "idxloc",
				Parts:          []string{"loc", "__mo_alias_deptno"},
				Unique:         false,
				IndexTableName: "__mo_index_secondary_0193dc98-4148-74f4-808a",
				TableExist:     true,
			},
		},
		Defs: []*plan2.TableDef_DefType{
			{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{
								Key:   "relkind",
								Value: "r",
							},
						},
					},
				},
			},
		},
	}

	alterTable := &plan2.AlterTable{
		Database:     "test",
		TableDef:     tableDef,
		CopyTableDef: copyTableDef,
	}

	cplan := &plan.Plan{
		Plan: &plan2.Plan_Ddl{
			Ddl: &plan2.DataDefinition{
				DdlType: plan2.DataDefinition_ALTER_TABLE,
				Definition: &plan2.DataDefinition_AlterTable{
					AlterTable: alterTable,
				},
			},
		},
	}

	s := &Scope{
		Magic:     AlterTable,
		Plan:      cplan,
		TxnOffset: 0,
	}

	sql := `alter table dept add index idx(dname)`

	convey.Convey("create table lock mo_database", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
		relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12").AnyTimes()
		mockDb.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDb, nil).AnyTimes()

		getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, _ engine.Relation) (*engine.ConstraintDef, error) {
			return nil, nil
		})
		defer getConstraintDef.Reset()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryWithDefChangedNoCtx()
		})
		defer lockMoDb.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.AlterTableCopy(c))
	})

	convey.Convey("create table lock index table1", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
		relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12").AnyTimes()
		mockDb.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDb, nil).AnyTimes()

		getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, _ engine.Relation) (*engine.ConstraintDef, error) {
			return nil, nil
		})
		defer getConstraintDef.Reset()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockMoTbl.Reset()

		lockTbl := gostub.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, _ engine.Relation, _ string, _ bool) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockTbl.Reset()

		lockIdxTbl := gostub.Stub(&lockIndexTable, func(_ context.Context, _ engine.Database, _ engine.Engine, _ *process.Process, _ string, _ bool) error {
			return moerr.NewParseErrorNoCtx("table \"__mo_index_unique_0192748f-6868-7182-a6de-2e457c2975c6\" does not exist")
		})
		defer lockIdxTbl.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.AlterTableCopy(c))
	})

	convey.Convey("create table lock index table2", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		proc := testutil.NewProcess(t)
		proc.Base.SessionInfo.Buf = buffer.New()

		ctx := context.Background()
		proc.Ctx = context.Background()
		txnCli, txnOp := newTestTxnClientAndOpWithPessimistic(ctrl)
		proc.Base.TxnClient = txnCli
		proc.Base.TxnOperator = txnOp
		proc.ReplaceTopCtx(ctx)

		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(1)).AnyTimes()
		relation.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		mockDb := mock_frontend.NewMockDatabase(ctrl)
		mockDb.EXPECT().GetDatabaseId(gomock.Any()).Return("12").AnyTimes()
		mockDb.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(relation, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(mockDb, nil).AnyTimes()

		getConstraintDef := gostub.Stub(&GetConstraintDef, func(_ context.Context, _ engine.Relation) (*engine.ConstraintDef, error) {
			return nil, nil
		})
		defer getConstraintDef.Reset()

		lockMoDb := gostub.Stub(&lockMoDatabase, func(_ *Compile, _ string, _ lock.LockMode) error {
			return nil
		})
		defer lockMoDb.Reset()

		lockMoTbl := gostub.Stub(&lockMoTable, func(_ *Compile, _ string, _ string, _ lock.LockMode) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockMoTbl.Reset()

		lockTbl := gostub.Stub(&lockTable, func(_ context.Context, _ engine.Engine, _ *process.Process, _ engine.Relation, _ string, _ bool) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockTbl.Reset()

		lockIdxTbl := gostub.Stub(&lockIndexTable, func(_ context.Context, _ engine.Database, _ engine.Engine, _ *process.Process, _ string, _ bool) error {
			return moerr.NewTxnNeedRetryNoCtx()
		})
		defer lockIdxTbl.Reset()

		c := NewCompile("test", "test", sql, "", "", eng, proc, nil, false, nil, time.Now())
		assert.Error(t, s.AlterTableCopy(c))
	})
}

func TestPluginCdcCopyReplacementScope(t *testing.T) {
	alter := &plan2.AlterTable{AlgorithmType: plan2.AlterTable_COPY, TableDef: &plan2.TableDef{TblId: 10}, CopyTableDef: &plan2.TableDef{TblId: 10}}
	ctx := &pluginCompileCtx{scope: &Scope{Plan: &plan2.Plan{Plan: &plan2.Plan_Ddl{Ddl: &plan2.DataDefinition{Definition: &plan2.DataDefinition_AlterTable{AlterTable: alter}}}}}, qryDatabase: "db", mainTableID: 20, originalTableDef: &plan2.TableDef{Name: "t", TblId: 20}}
	require.True(t, ctx.isCopyReplacement("db", "t", 20), "the copied plan still carries the old table ID")
	require.False(t, ctx.isCopyReplacement("other", "t", 20))
	require.False(t, ctx.isCopyReplacement("db", "other", 20))
	require.False(t, ctx.isCopyReplacement("db", "t", 10))
	alter.AlgorithmType = plan2.AlterTable_INPLACE
	require.False(t, ctx.isCopyReplacement("db", "t", 20), "nested REINDEX has its own scope")
	ctx.scope = nil
	require.False(t, ctx.isCopyReplacement("db", "t", 20))
}

func TestAttachInheritedCopyExpressions(t *testing.T) {
	source := &plan2.TableDef{
		Cols: []*plan2.ColDef{
			{Name: "s"},
			{Name: "g", GeneratedCol: &plan2.GeneratedCol{Expr: &plan2.Expr{}, OriginString: "compress(s)"}},
		},
		Checks: []*plan2.CheckDef{{Name: "legacy_ck", Check: &plan2.Expr{}, OriginSql: "compress(s) is not null"}},
	}
	opts := executor.StatementOption{}.
		WithInheritedChecks(tree.InheritedChecks(source)).
		WithInheritedGenerated(tree.InheritedGenerated(source))
	stmt := &tree.CreateTable{}
	require.NoError(t, attachInheritedSchema(t.Context(), []tree.Statement{stmt}, opts))
	require.Same(t, source.Checks[0].Check, stmt.InheritedChecks["legacy_ck"].Expr)
	require.Same(t, source.Cols[1].GeneratedCol.Expr, stmt.InheritedGenerated["g"].Expr)
	require.Error(t, attachInheritedSchema(t.Context(), []tree.Statement{&tree.Select{}}, opts))
	require.Error(t, attachInheritedSchema(t.Context(), []tree.Statement{stmt, stmt}, opts))
}

func TestAttachInheritedRawUniqueIndexes(t *testing.T) {
	opts := executor.StatementOption{}.WithInheritedRawUniqueIndexes(map[string]bool{"uk": true})
	stmt := &tree.CreateTable{}
	require.NoError(t, attachInheritedSchema(t.Context(), []tree.Statement{stmt}, opts))
	require.True(t, stmt.InheritedRawUniqueIndexes["uk"])
	require.Error(t, attachInheritedSchema(t.Context(), []tree.Statement{&tree.Select{}}, opts))
}

func TestAttachInheritedTableDefaultWithoutEnumSetColumns(t *testing.T) {
	persisted := &tree.InheritedTableDefault{
		EnumUnsupportedDefault: &plan2.EnumUnsupportedDefault{Collation: "utf8mb4_0900_ai_ci"},
	}
	opts := executor.StatementOption{}.WithInheritedTableDefault(persisted)
	stmt := &tree.CreateTable{}
	require.NoError(t, attachInheritedSchema(t.Context(), []tree.Statement{stmt}, opts))
	require.Same(t, persisted, stmt.InheritedTableDefault)
	require.Error(t, attachInheritedSchema(t.Context(), []tree.Statement{&tree.Select{}}, opts))
}

func TestRestoredTableForeignKeyCheckSQL(t *testing.T) {
	child := &plan2.TableDef{Cols: []*plan2.ColDef{{ColId: 3, OriginName: "Local B"}, {ColId: 4, OriginName: "a"}}}
	parent := &plan2.TableDef{Cols: []*plan2.ColDef{{ColId: 10, OriginName: "remote_a"}, {ColId: 11, OriginName: "remote_b"}}}
	fk := &plan2.ForeignKeyDef{Cols: []uint64{3, 4}, ForeignCols: []uint64{11, 10}}
	sql, err := restoredTableForeignKeyCheckSQL(t.Context(), "child_db", "c", "parent_db", "p", child, parent, fk)
	require.NoError(t, err)
	require.Equal(t,
		"SELECT 1 FROM `child_db`.`c` AS c WHERE c.`Local B` IS NOT NULL AND c.`a` IS NOT NULL"+
			" AND NOT EXISTS (SELECT 1 FROM `parent_db`.`p` AS p WHERE p.`remote_b` = c.`Local B` AND p.`remote_a` = c.`a`) LIMIT 1", sql)
	fk.ForeignCols[1] = 99
	_, err = restoredTableForeignKeyCheckSQL(t.Context(), "child_db", "c", "parent_db", "p", child, parent, fk)
	require.Error(t, err)
}

func TestRestoredTableForeignKeyStoredValueSQL(t *testing.T) {
	for _, typ := range []plan2.Type{
		{Id: int32(types.T_enum), Enumvalues: "red,blue"},
		{Id: int32(types.T_uint64), Enumvalues: "red,blue"},
	} {
		child := &plan2.TableDef{Cols: []*plan2.ColDef{{ColId: 1, Name: "v", Typ: typ}}}
		parent := &plan2.TableDef{Cols: []*plan2.ColDef{{ColId: 2, Name: "v", Typ: typ}}}
		fk := &plan2.ForeignKeyDef{Cols: []uint64{1}, ForeignCols: []uint64{2}}
		sql, err := restoredTableForeignKeyCheckSQL(t.Context(), "db", "c", "db", "p", child, parent, fk)
		require.NoError(t, err)
		require.Contains(t, sql, "c.`v` IS NOT NULL")
		require.Contains(t, sql, "CAST(p.`v` AS UNSIGNED) = CAST(c.`v` AS UNSIGNED)")
	}
}

func TestRestoredTableForeignKeysByScope(t *testing.T) {
	live, historical := false, true
	for _, tc := range []struct {
		name       string
		level      tree.CloneLevelType
		snapshot   bool
		historical *bool
		outer      *bool
		ignore     *bool
		disable    *bool
		parentDB   string
		disabled   bool
		wantCheck  bool
		wantOrphan bool
	}{
		{name: "restore table", level: tree.RestoreCloneLevelTable, parentDB: "target", wantCheck: true},
		{name: "restore database external", level: tree.RestoreCloneLevelDatabase, parentDB: "outside", wantCheck: true, wantOrphan: true},
		{name: "restore database internal", level: tree.RestoreCloneLevelDatabase, parentDB: "target"},
		{name: "clone snapshot table", level: tree.NormalCloneLevelTable, snapshot: true, parentDB: "target", wantCheck: true, wantOrphan: true},
		{name: "clone snapshot database external", level: tree.NormalCloneLevelDatabase, snapshot: true, parentDB: "outside", wantCheck: true},
		{name: "clone snapshot database internal", level: tree.NormalCloneLevelDatabase, snapshot: true, parentDB: "target"},
		{name: "live table clone", level: tree.NormalCloneLevelTable},
		{name: "live database clone", level: tree.NormalCloneLevelDatabase},
		{name: "live table with pinned read fence", level: tree.NormalCloneLevelTable, snapshot: true, historical: &live},
		{name: "live database with pinned read fence", level: tree.NormalCloneLevelDatabase, snapshot: true, historical: &live},
		{name: "historical table with pinned snapshot", level: tree.NormalCloneLevelTable, snapshot: true, historical: &historical, parentDB: "target", wantCheck: true, wantOrphan: true},
		{name: "historical database with pinned snapshot", level: tree.NormalCloneLevelDatabase, snapshot: true, historical: &historical, parentDB: "outside", wantCheck: true},
		{name: "cyclic clone checks enabled by caller", level: tree.NormalCloneLevelDatabase, snapshot: true, historical: &historical, parentDB: "outside", outer: &historical, disabled: true, wantCheck: true, wantOrphan: true},
		{name: "cyclic clone checks disabled by caller", level: tree.NormalCloneLevelDatabase, snapshot: true, historical: &historical, outer: &live},
		{name: "ignore overrides enabled caller", level: tree.NormalCloneLevelDatabase, snapshot: true, outer: &historical, ignore: &historical},
		{name: "disable overrides enabled caller", level: tree.NormalCloneLevelDatabase, snapshot: true, outer: &historical, disable: &historical},
		{name: "explicit enable overrides disabled caller", level: tree.NormalCloneLevelDatabase, snapshot: true, outer: &live, ignore: &live, parentDB: "outside", wantCheck: true},
		{name: "account restore", level: tree.RestoreCloneLevelAccount, snapshot: true},
		{name: "checks disabled", level: tree.RestoreCloneLevelDatabase, parentDB: "outside", disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			spy := &alterCopyInsertSpyExecutor{}
			c := newAlterCopyPrecheckCompile(t, ctrl, spy)
			c.proc.Ctx = context.WithValue(c.proc.Ctx, tree.CloneLevelCtxKey{}, tc.level)
			if tc.historical != nil {
				c.proc.Ctx = context.WithValue(c.proc.Ctx, tree.CloneHistoricalCtxKey{}, *tc.historical)
			}
			if tc.outer != nil {
				c.proc.Ctx = context.WithValue(c.proc.Ctx, tree.CloneOuterForeignKeyChecksCtxKey{}, *tc.outer)
			}
			if tc.ignore != nil {
				c.proc.Ctx = context.WithValue(c.proc.Ctx, defines.IgnoreForeignKey{}, *tc.ignore)
			}
			if tc.disable != nil {
				c.proc.Ctx = context.WithValue(c.proc.Ctx, defines.DisableFkCheck{}, *tc.disable)
			}
			if tc.disabled {
				c.proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
					if name != "foreign_key_checks" {
						return int64(1), nil
					}
					require.Nil(t, tc.outer, "outer policy should avoid reading the session FK switch")
					return int64(0), nil
				})
			}
			var snapshot *plan2.Snapshot
			if tc.snapshot {
				snapshot = &plan2.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
			}
			if tc.parentDB != "" && (!tc.disabled || tc.wantCheck) {
				child := mock_frontend.NewMockRelation(ctrl)
				parent := mock_frontend.NewMockRelation(ctrl)
				eng := c.e.(*mock_frontend.MockEngine)
				txn := c.proc.GetTxnOperator()
				childDef := &plan2.TableDef{
					Cols: []*plan2.ColDef{{ColId: 1, Name: "fk"}},
					Fkeys: []*plan2.ForeignKeyDef{
						{ForeignTbl: 0}, {ForeignTbl: 10},
						{ForeignTbl: 20, Cols: []uint64{1}, ForeignCols: []uint64{2}},
					},
				}
				eng.EXPECT().GetRelationById(gomock.Any(), txn, uint64(10)).Return("target", "c", child, nil)
				child.EXPECT().GetTableDef(gomock.Any()).Return(childDef)
				eng.EXPECT().GetRelationById(gomock.Any(), txn, uint64(20)).Return(tc.parentDB, "p", parent, nil)
				if tc.wantCheck {
					locked := false
					t.Cleanup(gostub.Stub(&lockTable, func(_ context.Context, _ engine.Engine, proc *process.Process, rel engine.Relation, db string, _ bool) error {
						require.Same(t, parent, rel)
						require.Same(t, txn, proc.GetTxnOperator())
						require.Equal(t, tc.parentDB, db)
						require.Empty(t, spy.executedSQLs)
						locked = true
						return nil
					}).Reset)
					parentDef := &plan2.TableDef{Cols: []*plan2.ColDef{{ColId: 2, Name: "id"}}}
					parent.EXPECT().GetTableDef(gomock.Any()).DoAndReturn(func(context.Context) *plan2.TableDef {
						require.True(t, locked)
						return parentDef
					})
					if tc.wantOrphan {
						sql, err := restoredTableForeignKeyCheckSQL(t.Context(), "target", "c", tc.parentDB, "p", childDef, parentDef, childDef.Fkeys[2])
						require.NoError(t, err)
						result := newAlterCopyFixedResult(t, mpool.MustNewZero(), types.T_int64.ToType(), []int64{1})
						spy.results = map[string]executor.Result{sql: result}
					}
				}
			}
			err := c.checkRestoredTableForeignKeys("target", "c", 10, snapshot)
			if tc.wantOrphan {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFKNoReferencedRow2), "%v", err)
			} else {
				require.NoError(t, err)
			}
			if tc.wantCheck {
				require.Len(t, spy.executedSQLs, 1)
			} else {
				require.Empty(t, spy.executedSQLs)
			}
		})
	}
}

func TestCloneSourceCatalogAccount(t *testing.T) {
	clone := &plan2.CloneTable{}
	require.EqualValues(t, NoAccountId, cloneSourceCatalogAccount(clone))
	clone.ScanSnapshot = &plan2.Snapshot{Tenant: &plan2.SnapshotTenant{TenantID: 23}}
	require.EqualValues(t, 23, cloneSourceCatalogAccount(clone))
	clone.SrcObjDef = &plan2.ObjectRef{PubInfo: &plan2.PubInfo{TenantId: 17}}
	require.EqualValues(t, 17, cloneSourceCatalogAccount(clone))
}

func TestCloneIncomingGeneratedForeignKeysByScope(t *testing.T) {
	for _, tc := range []struct {
		name    string
		level   tree.CloneLevelType
		childDB string
		reject  bool
	}{
		{"standalone", tree.NormalCloneLevelTable, "src", false},
		{"database live child", tree.NormalCloneLevelDatabase, "src", true},
		{"database child outside scope", tree.NormalCloneLevelDatabase, "other_db", false},
		{"account cross-database child", tree.NormalCloneLevelAccount, "other_db", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			c := newAlterCopyPrecheckCompile(t, ctrl, &alterCopyInsertSpyExecutor{})
			c.proc.Ctx = context.WithValue(c.proc.Ctx, tree.CloneLevelCtxKey{}, tc.level)
			source := &plan2.TableDef{TblId: 10, Name: "p", DbName: "src", RefChildTbls: []uint64{20}, Cols: []*plan2.ColDef{
				{ColId: 7, Name: "g", GeneratedCol: &plan2.GeneratedCol{Expr: plan.MakePlan2Int64ConstExprWithType(1)}},
			}}
			clone := &plan2.CloneTable{SrcTableDef: source, ScanSnapshot: &plan2.Snapshot{Tenant: &plan2.SnapshotTenant{TenantID: 23}}}
			alter := &plan2.AlterTable{TableDef: source, CopyTableDef: plan.DeepCopyTableDef(source, true),
				ChangeTblColIdMap: map[uint64]*plan2.ColDef{7: {Name: "g"}}}
			if tc.level != tree.NormalCloneLevelTable {
				child := mock_frontend.NewMockRelation(ctrl)
				c.e.(*mock_frontend.MockEngine).EXPECT().GetRelationById(gomock.Any(), c.proc.GetTxnOperator(), uint64(20)).
					DoAndReturn(func(ctx context.Context, _ client.TxnOperator, _ uint64) (string, string, engine.Relation, error) {
						account, err := defines.GetAccountId(ctx)
						require.NoError(t, err)
						require.EqualValues(t, 23, account)
						return tc.childDB, "c", child, nil
					})
				if tc.reject {
					child.EXPECT().GetTableDef(gomock.Any()).Return(&plan2.TableDef{
						Fkeys: []*plan2.ForeignKeyDef{{Name: "fk", ForeignTbl: 10, ForeignCols: []uint64{7}}},
					})
				}
			}
			err := c.checkRestoreGeneratedForeignKeys(clone, alter, map[string]bool{"g": true})
			if tc.reject {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrForeignKeyColumnCannotChangeChild), "%v", err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestInplaceRenameColumnTrackerReorderedChainedAndUnicode(t *testing.T) {
	def := &plan2.TableDef{
		Cols: []*plan2.ColDef{
			{ColId: 99, Seqnum: 9, Name: "x", Typ: plan2.Type{Id: int32(types.T_int32)}},
			{ColId: 7, Seqnum: 3, Name: "id", Typ: plan2.Type{Id: int32(types.T_uint64), AutoIncr: true}},
			{ColId: 8, Seqnum: 5, Name: "v", Typ: plan2.Type{Id: int32(types.T_int32)}},
		},
	}

	t.Run("chained rename tracks logical slot across clauses", func(t *testing.T) {
		tracker := newInplaceRenameColumnTracker(def)
		idx, auto := tracker.apply("ID", "a")
		require.True(t, auto)
		require.Equal(t, 1, idx)

		idx, auto = tracker.apply("A", "b")
		require.True(t, auto)
		require.Equal(t, 1, idx)

		// Renaming an obsolete name must not match.
		idx, auto = tracker.apply("id", "c")
		require.False(t, auto)
		require.Equal(t, -1, idx)
	})

	t.Run("non-auto swap before auto rename preserves identity", func(t *testing.T) {
		tracker := newInplaceRenameColumnTracker(def)
		idx, auto := tracker.apply("v", "v2")
		require.False(t, auto)
		require.Equal(t, 2, idx)

		idx, auto = tracker.apply("id", "v")
		require.True(t, auto)
		require.Equal(t, 1, idx)

		idx, auto = tracker.apply("v", "k")
		require.True(t, auto)
		require.Equal(t, 1, idx)
	})

	t.Run("unicode dotted I normalization", func(t *testing.T) {
		uDef := &plan2.TableDef{
			Cols: []*plan2.ColDef{
				{ColId: 1, Seqnum: 4, Name: "pad", Typ: plan2.Type{Id: int32(types.T_int32)}},
				{ColId: 2, Seqnum: 1, Name: "id", Typ: plan2.Type{Id: int32(types.T_uint64), AutoIncr: true}},
			},
		}
		tracker := newInplaceRenameColumnTracker(uDef)
		idx, auto := tracker.apply("İD", "NewİD")
		require.True(t, auto)
		require.Equal(t, 1, idx)

		idx, auto = tracker.apply("NEWİD", "final_id")
		require.True(t, auto)
		require.Equal(t, 1, idx)
	})
}

type recordingRenameIncrService struct {
	incrservice.AutoIncrementService
	calls []struct {
		ctx      context.Context
		tableID  uint64
		oldName  string
		newName  string
		colIndex int
	}
	setOffsetCalls []struct {
		ctx     context.Context
		tableID uint64
		colName string
		offset  uint64
	}
}

func (s *recordingRenameIncrService) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	_ client.TxnOperator,
) error {
	s.calls = append(s.calls, struct {
		ctx      context.Context
		tableID  uint64
		oldName  string
		newName  string
		colIndex int
	}{ctx: ctx, tableID: tableID, oldName: oldName, newName: newName, colIndex: colIndex})
	return nil
}

func (s *recordingRenameIncrService) SetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	_ client.TxnOperator,
) error {
	s.setOffsetCalls = append(s.setOffsetCalls, struct {
		ctx     context.Context
		tableID uint64
		colName string
		offset  uint64
	}{ctx: ctx, tableID: tableID, colName: colName, offset: offset})
	return nil
}

func (s *recordingRenameIncrService) DiscardOffsetReset(
	_ context.Context,
	_ uint64,
	_ client.TxnOperator,
) error {
	return nil
}

func TestAlterTableInplaceRenameColumnUsesLogicalIndexAndPhysicalSeqnum(t *testing.T) {
	const sid = "test-alter-inplace-rename-slot"
	moruntime.RunTest(sid, func(_ moruntime.Runtime) {
		ctrl := gomock.NewController(t)
		proc := testutil.NewProcess(t)
		lockSvc := mock_lock.NewMockLockService(ctrl)
		lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: sid}).AnyTimes()
		proc.Base.LockService = lockSvc
		require.Equal(t, sid, proc.GetService())

		rec := &recordingRenameIncrService{}
		setTestAutoIncrementService(t, sid, rec)

		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		proc.Base.TxnOperator = txnOp

		eng := mock_frontend.NewMockEngine(ctrl)
		db := mock_frontend.NewMockDatabase(ctrl)
		rel := mock_frontend.NewMockRelation(ctrl)
		eng.EXPECT().Database(gomock.Any(), "db1", txnOp).Return(db, nil)
		db.EXPECT().GetDatabaseId(gomock.Any()).Return("11")
		db.EXPECT().Relation(gomock.Any(), "t1", nil).Return(rel, nil)
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).AnyTimes()
		rel.EXPECT().GetDBID(gomock.Any()).Return(uint64(11)).AnyTimes()
		rel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

		origDef := &plan2.TableDef{
			TblId:  42,
			DbName: "db1",
			Name:   "t1",
			Cols: []*plan2.ColDef{
				{ColId: 99, Seqnum: 9, Name: "x", OriginName: "x", Typ: plan2.Type{Id: int32(types.T_int32)}},
				{ColId: 7, Seqnum: 3, Name: "id", OriginName: "id", Primary: true, Typ: plan2.Type{Id: int32(types.T_uint64), AutoIncr: true}},
			},
			Pkey: &plan2.PrimaryKeyDef{PkeyColName: "id", Cols: []uint64{7}, Names: []string{"id"}},
		}
		copyDef := plan.DeepCopyTableDef(origDef, true)
		copyDef.Cols[1].Name = "b"
		copyDef.Cols[1].OriginName = "b"
		copyDef.Pkey.PkeyColName = "b"
		copyDef.Pkey.Names = []string{"b"}
		rel.EXPECT().GetTableDef(gomock.Any()).Return(origDef).AnyTimes()

		var capturedReqs []*api.AlterTableReq
		rel.EXPECT().AlterTable(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *engine.ConstraintDef, reqs []*api.AlterTableReq) error {
				capturedReqs = append(capturedReqs, reqs...)
				return nil
			},
		)

		c := &Compile{
			e:    eng,
			proc: proc,
			db:   "db1",
		}
		sc := &Scope{
			Plan: &plan2.Plan{
				Plan: &plan2.Plan_Ddl{
					Ddl: &plan2.DataDefinition{
						DdlType: plan2.DataDefinition_ALTER_TABLE,
						Definition: &plan2.DataDefinition_AlterTable{
							AlterTable: &plan2.AlterTable{
								Database:      "db1",
								TableDef:      origDef,
								CopyTableDef:  copyDef,
								AlgorithmType: plan2.AlterTable_INPLACE,
								Actions: []*plan2.AlterTable_Action{
									{
										Action: &plan2.AlterTable_Action_AlterRenameColumn{
											AlterRenameColumn: &plan2.AlterRenameColumn{
												OldName:     "id",
												NewName:     "a",
												SequenceNum: 3,
											},
										},
									},
									{
										Action: &plan2.AlterTable_Action_AlterRenameColumn{
											AlterRenameColumn: &plan2.AlterRenameColumn{
												OldName:     "a",
												NewName:     "b",
												SequenceNum: 3,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		}

		require.NoError(t, sc.AlterTableInplace(c))

		// Allocator must receive logical slot 1 and advancing catalog epochs (1, 2) for BOTH chained renames.
		wantCtx1 := incrservice.WithAutoIncrementRenameEpoch(proc.Ctx, 0, 1, txnOp)
		wantCtx2 := incrservice.WithAutoIncrementRenameEpoch(proc.Ctx, 1, 2, txnOp)
		require.Len(t, rec.calls, 2)
		require.Equal(t, wantCtx1, rec.calls[0].ctx)
		require.Equal(t, uint64(42), rec.calls[0].tableID)
		require.Equal(t, "id", rec.calls[0].oldName)
		require.Equal(t, "a", rec.calls[0].newName)
		require.Equal(t, 1, rec.calls[0].colIndex)
		require.Equal(t, wantCtx2, rec.calls[1].ctx)
		require.Equal(t, uint64(42), rec.calls[1].tableID)
		require.Equal(t, "a", rec.calls[1].oldName)
		require.Equal(t, "b", rec.calls[1].newName)
		require.Equal(t, 1, rec.calls[1].colIndex)

		// TAE requests must retain physical Seqnum=3.
		var taeRenames []*api.AlterTableReq_RenameCol
		for _, req := range capturedReqs {
			if req.Kind == api.AlterKind_RenameColumn {
				taeRenames = append(taeRenames, req.Operation.(*api.AlterTableReq_RenameCol))
			}
		}
		require.Len(t, taeRenames, 2)
		require.Equal(t, "id", taeRenames[0].RenameCol.OldName)
		require.Equal(t, "a", taeRenames[0].RenameCol.NewName)
		require.Equal(t, uint32(3), taeRenames[0].RenameCol.SequenceNum)
		require.Equal(t, "a", taeRenames[1].RenameCol.OldName)
		require.Equal(t, "b", taeRenames[1].RenameCol.NewName)
		require.Equal(t, uint32(3), taeRenames[1].RenameCol.SequenceNum)
	})
}

func TestAlterTableInplaceRenameColumnPassesAutoIncrementEpoch(t *testing.T) {
	t.Run("standalone_rename_uses_table_def_epoch", func(t *testing.T) {
		const sid = "test-alter-inplace-rename-epoch-standalone"
		moruntime.RunTest(sid, func(_ moruntime.Runtime) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			lockSvc := mock_lock.NewMockLockService(ctrl)
			lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: sid}).AnyTimes()
			proc.Base.LockService = lockSvc

			rec := &recordingRenameIncrService{}
			setTestAutoIncrementService(t, sid, rec)

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{ID: []byte("txn-rename-epoch-5")}).AnyTimes()
			proc.Base.TxnOperator = txnOp

			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db1", txnOp).Return(db, nil)
			db.EXPECT().GetDatabaseId(gomock.Any()).Return("11")
			db.EXPECT().Relation(gomock.Any(), "t1", nil).Return(rel, nil)
			rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).AnyTimes()
			rel.EXPECT().GetDBID(gomock.Any()).Return(uint64(11)).AnyTimes()
			rel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

			origDef := &plan2.TableDef{
				TblId:         42,
				DbName:        "db1",
				Name:          "t1",
				AutoIncrEpoch: 5,
				Cols: []*plan2.ColDef{
					{ColId: 7, Seqnum: 0, Name: "id", OriginName: "id", Primary: true, Typ: plan2.Type{Id: int32(types.T_uint64), AutoIncr: true}},
				},
				Pkey: &plan2.PrimaryKeyDef{PkeyColName: "id", Cols: []uint64{7}, Names: []string{"id"}},
			}
			copyDef := plan.DeepCopyTableDef(origDef, true)
			copyDef.Cols[0].Name = "b"
			copyDef.Cols[0].OriginName = "b"
			copyDef.Pkey.PkeyColName = "b"
			copyDef.Pkey.Names = []string{"b"}
			rel.EXPECT().GetTableDef(gomock.Any()).Return(origDef).AnyTimes()
			rel.EXPECT().AlterTable(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)

			c := &Compile{e: eng, proc: proc, db: "db1"}
			sc := &Scope{
				Plan: &plan2.Plan{
					Plan: &plan2.Plan_Ddl{
						Ddl: &plan2.DataDefinition{
							DdlType: plan2.DataDefinition_ALTER_TABLE,
							Definition: &plan2.DataDefinition_AlterTable{
								AlterTable: &plan2.AlterTable{
									Database:      "db1",
									TableDef:      origDef,
									CopyTableDef:  copyDef,
									AlgorithmType: plan2.AlterTable_INPLACE,
									Actions: []*plan2.AlterTable_Action{
										{Action: &plan2.AlterTable_Action_AlterRenameColumn{
											AlterRenameColumn: &plan2.AlterRenameColumn{OldName: "id", NewName: "a", SequenceNum: 0},
										}},
										{Action: &plan2.AlterTable_Action_AlterRenameColumn{
											AlterRenameColumn: &plan2.AlterRenameColumn{OldName: "a", NewName: "b", SequenceNum: 0},
										}},
									},
								},
							},
						},
					},
				},
			}

			require.NoError(t, sc.AlterTableInplace(c))
			require.Len(t, rec.calls, 2)
			require.Equal(t, incrservice.WithAutoIncrementRenameEpoch(proc.Ctx, 5, 6, txnOp), rec.calls[0].ctx)
			require.Equal(t, incrservice.WithAutoIncrementRenameEpoch(proc.Ctx, 6, 7, txnOp), rec.calls[1].ctx)
		})
	})

	t.Run("rename_after_alter_auto_increment_advances_epoch", func(t *testing.T) {
		const sid = "test-alter-inplace-rename-epoch-after-reset"
		moruntime.RunTest(sid, func(rt moruntime.Runtime) {
			ctrl := gomock.NewController(t)
			resultMP := mpool.MustNewZero()
			maxSQL := "select cast(coalesce(max(case when `id` > 0 then `id` else 0 end), 0) as unsigned) from `db1`.`t1`"
			spyExec := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{
				maxSQL: newAlterCopyFixedResult(t, resultMP, types.T_uint64.ToType(), []uint64{10}),
			}}
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, spyExec)

			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.Buf = buffer.New()
			proc.Base.SessionInfo.TimeZone = time.Local
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			proc.Ctx = ctx
			proc.ReplaceTopCtx(ctx)
			lockSvc := mock_lock.NewMockLockService(ctrl)
			lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: sid}).AnyTimes()
			proc.Base.LockService = lockSvc

			rec := &recordingRenameIncrService{}
			setTestAutoIncrementService(t, sid, rec)

			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{ID: []byte("txn-reset-then-rename")}).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(alterCopyAutoIncrEpochWorkspace{
				Workspace: &Ws{},
				supported: true,
			}).AnyTimes()
			proc.Base.TxnOperator = txnOp

			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db1", txnOp).Return(db, nil)
			db.EXPECT().GetDatabaseId(gomock.Any()).Return("11")
			db.EXPECT().Relation(gomock.Any(), "t1", nil).Return(rel, nil)
			rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).AnyTimes()
			rel.EXPECT().GetDBID(gomock.Any()).Return(uint64(11)).AnyTimes()
			rel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{}).AnyTimes()

			origDef := &plan2.TableDef{
				TblId:         42,
				DbName:        "db1",
				Name:          "t1",
				AutoIncrEpoch: 5,
				Cols: []*plan2.ColDef{
					{ColId: 7, Seqnum: 0, Name: "id", OriginName: "id", Primary: true, Typ: plan2.Type{Id: int32(types.T_uint64), AutoIncr: true}},
				},
				Pkey: &plan2.PrimaryKeyDef{PkeyColName: "id", Cols: []uint64{7}, Names: []string{"id"}},
			}
			copyDef := plan.DeepCopyTableDef(origDef, true)
			copyDef.Cols[0].Name = "a"
			copyDef.Cols[0].OriginName = "a"
			copyDef.Pkey.PkeyColName = "a"
			copyDef.Pkey.Names = []string{"a"}
			rel.EXPECT().GetTableDef(gomock.Any()).Return(origDef).AnyTimes()
			rel.EXPECT().AlterTable(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)

			c := NewCompile("db1", "db1", "alter table t1 auto_increment = 5000, rename column id to a", "", "", eng, proc, nil, false, nil, time.Now())
			sc := &Scope{
				Plan: &plan2.Plan{
					Plan: &plan2.Plan_Ddl{
						Ddl: &plan2.DataDefinition{
							DdlType: plan2.DataDefinition_ALTER_TABLE,
							Definition: &plan2.DataDefinition_AlterTable{
								AlterTable: &plan2.AlterTable{
									Database:      "db1",
									TableDef:      origDef,
									CopyTableDef:  copyDef,
									AlgorithmType: plan2.AlterTable_INPLACE,
									Actions: []*plan2.AlterTable_Action{
										{Action: &plan2.AlterTable_Action_AlterAutoIncrement{
											AlterAutoIncrement: &plan2.AlterTableAutoIncrement{NewOffset: 4999},
										}},
										{Action: &plan2.AlterTable_Action_AlterRenameColumn{
											AlterRenameColumn: &plan2.AlterRenameColumn{OldName: "id", NewName: "a", SequenceNum: 0},
										}},
									},
								},
							},
						},
					},
				},
			}
			c.pn = sc.Plan

			require.NoError(t, sc.AlterTableInplace(c))
			wantResetCtx := incrservice.WithAutoIncrementEpoch(proc.Ctx, 6, txnOp)
			wantRenameCtx := incrservice.WithAutoIncrementRenameEpoch(proc.Ctx, 6, 7, txnOp)
			require.Len(t, rec.setOffsetCalls, 1)
			require.Equal(t, wantResetCtx, rec.setOffsetCalls[0].ctx)
			require.Equal(t, "a", rec.setOffsetCalls[0].colName)
			require.Equal(t, uint64(4999), rec.setOffsetCalls[0].offset)
			require.Len(t, rec.calls, 1)
			require.Equal(t, wantRenameCtx, rec.calls[0].ctx)
			require.Equal(t, "id", rec.calls[0].oldName)
			require.Equal(t, "a", rec.calls[0].newName)
			require.Zero(t, resultMP.CurrNB())
		})
	})
}
