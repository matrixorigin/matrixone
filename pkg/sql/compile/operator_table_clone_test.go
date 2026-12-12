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

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_clone"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	mysqlparser "github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestTableRestoreSourceProvenance(t *testing.T) {
	const account = 3
	ts := timestamp.Timestamp{PhysicalTime: 10, LogicalTime: 5}
	for _, tt := range []struct {
		name          string
		level         tree.CloneLevelType
		adjust        func(*table_clone.TableCloneCtx)
		identity      defines.TableIdentity
		destinationDB string
		lookup        bool
		wrongPhysical bool
		wrongVersion  bool
		extra         *api.SchemaExtra
		wantID        uint64
		wantOriginID  uint64
		wantOriginVer uint32
		wantColumn    api.CopyColumnIdentity
	}{
		{name: "first table restore anchors the exact historical schema without a publication", level: tree.RestoreCloneLevelTable, lookup: true,
			identity: defines.TableIdentity{LogicalID: 40001}, adjust: func(clone *table_clone.TableCloneCtx) { clone.SrcTblDef.Version = 3 },
			wantID: 40001, wantOriginID: 40001, wantOriginVer: 3,
			wantColumn: api.CopyColumnIdentity{PhysicalID: 40001, Sequence: 2, TruncateOrigin: api.TruncateColumnIdentity{PhysicalID: 40001, SchemaVersion: 3, Name: "a"}}},
		{name: "preserve verified legacy truncate root and version", level: tree.RestoreCloneLevelTable, lookup: true,
			identity: defines.TableIdentity{LogicalID: 40000},
			extra:    &api.SchemaExtra{TruncateOriginTableId: 40000, TruncateOriginSchemaVersion: 3, TruncateOriginLogicalId: 40000},
			wantID:   40000, wantOriginID: 40000, wantOriginVer: 3,
			wantColumn: api.CopyColumnIdentity{PhysicalID: 40001, Sequence: 2, UnknownAncestor: true,
				TruncateOrigin: api.TruncateColumnIdentity{PhysicalID: 40000, SchemaVersion: 3, Name: "a"}}},
		{name: "opaque legacy source anchors its own version and remains unknown further back", level: tree.RestoreCloneLevelTable, lookup: true,
			identity: defines.TableIdentity{LogicalID: 40000}, adjust: func(clone *table_clone.TableCloneCtx) { clone.SrcTblDef.Version = 4 },
			extra:  &api.SchemaExtra{TruncateOriginTableId: 40000, TruncateOriginSchemaVersion: 3, TruncateOriginLogicalId: 40000},
			wantID: 40000, wantOriginID: 40001, wantOriginVer: 4,
			wantColumn: api.CopyColumnIdentity{PhysicalID: 40001, Sequence: 2, UnknownAncestor: true,
				TruncateOrigin: api.TruncateColumnIdentity{PhysicalID: 40001, SchemaVersion: 4, Name: "a"}}},
		{name: "preserve the historical table's retained ID and existing original column name", level: tree.RestoreCloneLevelTable, lookup: true,
			identity: defines.TableIdentity{LogicalID: 40001, RestoreSourceLogicalID: 40000},
			extra: &api.SchemaExtra{RestoreSourceLogicalId: 40000, CopyColumnOrigins: &api.CopyColumnOrigins{PhysicalId: 40001, Columns: []*api.CopyColumnOrigin{{
				Sequence: 2, OriginalPhysicalId: 40000, OriginalSequence: 1, UnknownAncestor: true,
				TruncateOriginTableId: 39999, TruncateOriginSchemaVersion: 2, TruncateOriginColumn: "original",
			}}}},
			wantID: 40000, wantOriginID: 40001,
			wantColumn: api.CopyColumnIdentity{PhysicalID: 40000, Sequence: 1, UnknownAncestor: true,
				TruncateOrigin: api.TruncateColumnIdentity{PhysicalID: 39999, SchemaVersion: 2, Name: "original"}}},
		{name: "revalidate the physical table selected in the plan", level: tree.RestoreCloneLevelTable, lookup: true, wrongPhysical: true},
		{name: "revalidate the schema version selected in the plan", level: tree.RestoreCloneLevelTable, lookup: true, wrongVersion: true},
		{name: "new destination database incarnation", level: tree.RestoreCloneLevelTable, destinationDB: "51"},
		{name: "ordinary table clone", level: tree.NormalCloneLevelTable},
		{name: "database restore", level: tree.RestoreCloneLevelDatabase},
		{name: "account restore", level: tree.RestoreCloneLevelAccount},
		{name: "cluster restore", level: tree.RestoreCloneLevelCluster},
		{name: "different account", level: tree.RestoreCloneLevelTable, adjust: func(clone *table_clone.TableCloneCtx) {
			clone.ScanSnapshot.Tenant.TenantID++
		}},
		{name: "different database", level: tree.RestoreCloneLevelTable, adjust: func(clone *table_clone.TableCloneCtx) {
			clone.DstDatabaseName = "other_db"
		}},
		{name: "different table name", level: tree.RestoreCloneLevelTable, adjust: func(clone *table_clone.TableCloneCtx) {
			clone.DstTblName = "other_table"
		}},
		{name: "no historical snapshot", level: tree.RestoreCloneLevelTable, adjust: func(clone *table_clone.TableCloneCtx) {
			clone.ScanSnapshot = nil
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := context.WithValue(defines.AttachAccountId(t.Context(), account), tree.CloneLevelCtxKey{}, tt.level)
			txn := mock_frontend.NewMockTxnOperator(ctrl)
			storage := mock_frontend.NewMockEngine(ctrl)
			target := mock_frontend.NewMockDatabase(ctrl)
			c := &Compile{e: storage, proc: &process.Process{Ctx: ctx, Base: &process.BaseProcess{TxnOperator: txn}}}
			clone := &table_clone.TableCloneCtx{
				SrcTblDef:       &plan.TableDef{Name: "t", DbName: "db", TblId: 40001, DbId: 50, TableType: catalog.SystemOrdinaryRel},
				ScanSnapshot:    &plan.Snapshot{TS: &ts, Tenant: &plan.SnapshotTenant{TenantID: account}},
				DstTblName:      "t",
				DstDatabaseName: "db",
			}
			clone.SrcTblDef.Cols = []*plan.ColDef{{Name: "a", Seqnum: 2, Typ: plan.Type{Id: int32(types.T_int32)}}}
			clone.SrcTblDef.LogicalId = tt.identity.LogicalID
			if tt.adjust != nil {
				tt.adjust(clone)
			}
			if tt.destinationDB != "" {
				target.EXPECT().GetDatabaseId(ctx).Return(tt.destinationDB)
			}
			if tt.lookup {
				historicalTxn := mock_frontend.NewMockTxnOperator(ctrl)
				database := mock_frontend.NewMockDatabase(ctrl)
				relation := mock_frontend.NewMockRelation(ctrl)
				target.EXPECT().GetDatabaseId(ctx).Return("50")
				txn.EXPECT().CloneSnapshotOp(ts).Return(historicalTxn)
				storage.EXPECT().Database(ctx, "db", historicalTxn).Return(database, nil)
				database.EXPECT().Relation(ctx, "t", nil).Return(relation, nil)
				database.EXPECT().GetDatabaseId(ctx).Return("50")
				physical := clone.SrcTblDef.TblId
				if tt.wrongPhysical {
					physical++
				} else {
					actual := *clone.SrcTblDef
					if tt.wrongVersion {
						actual.Version++
					} else {
						relation.EXPECT().GetTableIdentity().Return(tt.identity)
						relation.EXPECT().GetExtraInfo().Return(tt.extra)
					}
					relation.EXPECT().GetTableDef(ctx).Return(&actual)
				}
				relation.EXPECT().GetTableID(ctx).Return(physical)
			}
			got, err := c.queryPublicationTableRestoreSource(clone, target, clone.SrcTblDef)
			if tt.wrongPhysical || tt.wrongVersion {
				require.ErrorContains(t, err, "historical source table")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantID, got.logicalID)
			require.Equal(t, tt.wantOriginID, got.originTableID)
			require.Equal(t, tt.wantOriginVer, got.originVersion)
			if tt.wantID == 0 {
				require.Nil(t, got.columnOrigins)
			} else {
				require.Equal(t, map[string]api.CopyColumnIdentity{"a": tt.wantColumn}, got.columnOrigins)
			}
		})
	}
}

type tableCloneRecordingExecutor struct {
	result executor.Result
	err    error
	run    func(string) (executor.Result, error)
	sql    string
	sqls   []string
	opts   executor.Options
}

func (e *tableCloneRecordingExecutor) Exec(
	ctx context.Context,
	sql string,
	opts executor.Options,
) (executor.Result, error) {
	if err := ctx.Err(); err != nil {
		return executor.Result{}, err
	}
	e.sql = sql
	e.sqls = append(e.sqls, sql)
	e.opts = opts
	if e.run != nil {
		return e.run(sql)
	}
	return e.result, e.err
}

func (e *tableCloneRecordingExecutor) ExecTxn(
	ctx context.Context,
	_ func(executor.TxnExecutor) error,
	_ executor.Options,
) error {
	return ctx.Err()
}

func newTableCloneResult(t *testing.T, mp *mpool.MPool, value uint64) executor.Result {
	t.Helper()
	return newAlterCopyFixedResult(t, mp, types.T_uint64.ToType(), []uint64{value})
}

func newTableCloneOffsetResult(t *testing.T, mp *mpool.MPool, colIdx int32, offset uint64) executor.Result {
	t.Helper()
	memRes := executor.NewMemResult([]types.Type{types.T_int32.ToType(), types.T_uint64.ToType()}, mp)
	memRes.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendFixedRows(memRes, 0, []int32{colIdx}))
	require.NoError(t, executor.AppendFixedRows(memRes, 1, []uint64{offset}))
	return memRes.GetResult()
}

func newTableCloneNamedOffsetResult(t *testing.T, mp *mpool.MPool, colName string, offset uint64) executor.Result {
	t.Helper()
	memRes := executor.NewMemResult([]types.Type{types.T_varchar.ToType(), types.T_uint64.ToType()}, mp)
	memRes.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendStringRows(memRes, 0, []string{colName}))
	require.NoError(t, executor.AppendFixedRows(memRes, 1, []uint64{offset}))
	return memRes.GetResult()
}

func newTableClonePartitionIndexResult(
	t *testing.T,
	mp *mpool.MPool,
	partitionNames, indexNames, tableTypes, tableNames []string,
) executor.Result {
	t.Helper()
	memRes := executor.NewMemResult([]types.Type{
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
		types.T_varchar.ToType(),
	}, mp)
	memRes.NewBatchWithRowCount(len(partitionNames))
	require.NoError(t, executor.AppendStringRows(memRes, 0, partitionNames))
	require.NoError(t, executor.AppendStringRows(memRes, 1, indexNames))
	require.NoError(t, executor.AppendStringRows(memRes, 2, tableTypes))
	require.NoError(t, executor.AppendStringRows(memRes, 3, tableNames))
	return memRes.GetResult()
}

func cloneCreatePlan(dstDef *plan.TableDef) *plan.Plan {
	return &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
		Definition: &plan.DataDefinition_CreateTable{
			CreateTable: &plan.CreateTable{TableDef: dstDef},
		},
	}}}
}

func TestConstructTableCloneReadsAllocatorAndMaximumFromSnapshot(t *testing.T) {
	proc := testutil.NewProcess(t)
	exec := &tableCloneRecordingExecutor{}
	exec.run = func(sql string) (executor.Result, error) {
		if strings.Contains(sql, "mo_catalog.mo_increment_columns") {
			return newTableCloneOffsetResult(t, proc.Mp(), 1, 50), nil
		}
		return newTableCloneResult(t, proc.Mp(), 40), nil
	}
	runtime.ServiceRuntime(proc.GetService()).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

	srcDef := &plan.TableDef{
		TblId:          7,
		DbName:         "db-name",
		Name:           "t`name",
		AutoIncrOffset: 999,
		Cols: []*plan.ColDef{
			{ColId: 1, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
			{ColId: 11, Name: "id`col", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}},
		},
	}
	dstDef := &plan.TableDef{
		AutoIncrOffset: 99,
		Cols: []*plan.ColDef{
			{ColId: 0, Name: "id`col", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}},
			{ColId: 10, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
		},
	}
	snapshot := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: 123},
		Tenant: &plan.SnapshotTenant{TenantID: 17},
	}
	tc, err := constructTableClone(&Compile{proc: proc, pn: &plan.Plan{}}, &plan.CloneTable{
		SrcTableDef:  srcDef,
		SrcObjDef:    &plan.ObjectRef{},
		ScanSnapshot: snapshot,
		CreateTable:  cloneCreatePlan(dstDef),
	})
	require.NoError(t, err)
	t.Cleanup(tc.Release)
	require.Equal(t, uint64(99), tc.Ctx.RequestedAutoIncrOffset)
	require.Equal(t, map[string]uint64{"id`col": 40}, tc.Ctx.SrcAutoIncrMaxValues)
	require.Equal(t, map[string]uint64{"id`col": 50}, tc.Ctx.SrcAutoIncrOffsets)
	require.True(t, exec.opts.HasAccountID())
	require.Equal(t, uint32(17), exec.opts.AccountID())

	col := sqlquote.Ident(srcDef.Cols[1].Name)
	table := sqlquote.QualifiedIdent(srcDef.DbName, srcDef.Name)
	require.Equal(t,
		"select cast(coalesce(max(case when "+col+" > 0 then "+col+" else 0 end), 0) as unsigned) from "+
			table+" {MO_TS = 123}",
		exec.sql,
	)
}

func TestMapCloneAutoIncrColumnsAcrossSchemaChanges(t *testing.T) {
	autoType := plan.Type{Id: int32(types.T_uint64), AutoIncr: true}
	tests := []struct {
		name        string
		src         *plan.TableDef
		dst         *plan.TableDef
		sameIDSpace bool
		want        map[int32]string
	}{
		{
			name: "fresh clone maps by name despite numeric id collision",
			src: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 1, Name: "id", Typ: autoType},
				{ColId: 2, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
			}},
			dst: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 1, Name: "payload", Typ: plan.Type{Id: int32(types.T_int64)}},
				{ColId: 0, Name: "id", Typ: autoType},
			}},
			want: map[int32]string{0: "id"},
		},
		{
			name: "copy alter maps rename and reorder by stable id",
			src: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 10, Name: "dropped", Typ: plan.Type{Id: int32(types.T_int64)}},
				{ColId: 11, Name: "id", Typ: autoType},
				{ColId: 12, Name: "__mo_fake_pk_col", Hidden: true, Typ: autoType},
			}},
			dst: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 13, Name: "added", Typ: plan.Type{Id: int32(types.T_int64)}},
				{ColId: 12, Name: "__mo_fake_pk_col", Hidden: true, Typ: autoType},
				{ColId: 11, Name: "renamed_id", Typ: autoType},
			}},
			sameIDSpace: true,
			want:        map[int32]string{1: "renamed_id", 2: "__mo_fake_pk_col"},
		},
		{
			name: "ambiguous COPY identity does not fall back to a reused name",
			src: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 10, Name: "a", Typ: autoType}, {ColId: 10, Name: "b"},
				{ColId: 11, Name: "c", Typ: autoType},
			}},
			dst: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 12, Name: "a", Typ: autoType}, {ColId: 11, Name: "c", Typ: autoType}, {ColId: 11, Name: "d"},
			}},
			sameIDSpace: true, want: map[int32]string{},
		},
		{
			name: "dropped source does not transfer allocator to reused name",
			src: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 10, Name: "id", Typ: autoType},
			}},
			dst: &plan.TableDef{Cols: []*plan.ColDef{
				{ColId: 12, Name: "id", Typ: autoType},
			}},
			sameIDSpace: true,
			want:        map[int32]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, mapCloneAutoIncrColumns(tt.src, tt.dst, tt.sameIDSpace))
		})
	}
}

func TestConstructTableCloneDoesNotReadHiddenMaximum(t *testing.T) {
	proc := testutil.NewProcess(t)
	wantErr := errors.New("hidden auto-increment column must not be queried")
	exec := &tableCloneRecordingExecutor{}
	exec.run = func(sql string) (executor.Result, error) {
		if strings.Contains(sql, "__mo_fake_pk_col") {
			return executor.Result{}, wantErr
		}
		return newTableCloneOffsetResult(t, proc.Mp(), 0, 40), nil
	}
	runtime.ServiceRuntime(proc.GetService()).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

	tc, err := constructTableClone(&Compile{proc: proc, pn: &plan.Plan{}}, &plan.CloneTable{
		SrcTableDef: &plan.TableDef{
			TblId: 7,
			Cols: []*plan.ColDef{{
				Name:   "__mo_fake_pk_col",
				Hidden: true,
				Typ:    plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
			}},
		},
		SrcObjDef: &plan.ObjectRef{},
	})
	require.NoError(t, err)
	t.Cleanup(tc.Release)
	require.Len(t, exec.sqls, 1)
	require.Equal(t, map[string]uint64{"__mo_fake_pk_col": 40}, tc.Ctx.SrcAutoIncrOffsets)
}

func TestConstructTableCloneCapturesHiddenIndexAllocator(t *testing.T) {
	proc := testutil.NewProcess(t)
	const (
		srcIndexTable = "src'fulltext\\table"
		dstIndexTable = "__mo_index_fulltext_target"
		fakePK        = "__mo_fake_pk_col"
	)
	exec := &tableCloneRecordingExecutor{}
	exec.run = func(sql string) (executor.Result, error) {
		if strings.Contains(sql, "mo_catalog.mo_increment_columns") {
			return newTableCloneNamedOffsetResult(t, proc.Mp(), fakePK, 200), nil
		}
		return newTableCloneResult(t, proc.Mp(), 120), nil
	}
	runtime.ServiceRuntime(proc.GetService()).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

	srcDef := &plan.TableDef{
		TblId:  7,
		DbName: "db'name\\path",
		Name:   "src",
		Indexes: []*plan.IndexDef{{
			IndexName:      "ftidx",
			IndexAlgo:      "fulltext",
			IndexTableName: srcIndexTable,
		}},
	}
	dstDef := &plan.TableDef{
		Name: "dst",
		Indexes: []*plan.IndexDef{{
			IndexName:      "ftidx",
			IndexAlgo:      "fulltext",
			IndexTableName: dstIndexTable,
		}},
	}
	dstIndexDef := &plan.TableDef{
		Name: dstIndexTable,
		Cols: []*plan.ColDef{{
			Name:   fakePK,
			Hidden: true,
			Typ:    plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
		}},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: fakePK},
	}
	createPlan := cloneCreatePlan(dstDef)
	createPlan.GetDdl().GetCreateTable().IndexTables = []*plan.TableDef{dstIndexDef}

	tc, err := constructTableClone(&Compile{proc: proc, pn: &plan.Plan{}}, &plan.CloneTable{
		SrcTableDef: srcDef,
		SrcObjDef:   &plan.ObjectRef{},
		CreateTable: createPlan,
		ScanSnapshot: &plan.Snapshot{
			TS: &timestamp.Timestamp{PhysicalTime: 123},
		},
	})
	require.NoError(t, err)
	t.Cleanup(tc.Release)
	require.Equal(t, table_clone.AutoIncrementState{
		MaxValues: map[string]uint64{fakePK: 120},
		Offsets:   map[string]uint64{fakePK: 200},
	}, tc.Ctx.IndexAutoIncrStates["ftidx."])
	require.Len(t, exec.sqls, 2)
	require.Contains(t, exec.sqls[0], "reldatabase = "+sqlquote.String(srcDef.DbName))
	require.Contains(t, exec.sqls[0], "relname = "+sqlquote.String(srcIndexTable))
	require.Contains(t, exec.sqls[1], "from "+sqlquote.QualifiedIdent(srcDef.DbName, srcIndexTable))
	for _, sql := range exec.sqls {
		_, err := mysqlparser.ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
	}
}

func TestConstructTableCloneCapturesPartitionHiddenIndexAllocators(t *testing.T) {
	proc := testutil.NewProcess(t)
	const fakePK = "__mo_fake_pk_col"
	exec := &tableCloneRecordingExecutor{}
	exec.run = func(sql string) (executor.Result, error) {
		switch {
		case strings.Contains(sql, "mo_partition_tables"):
			return newTableClonePartitionIndexResult(
				t,
				proc.Mp(),
				[]string{"p0", "p1"},
				[]string{"ftidx", "ftidx"},
				[]string{"", ""},
				[]string{"__mo_index_fulltext_src_p0", "__mo_index_fulltext_src_p1"},
			), nil
		case strings.Contains(sql, "mo_increment_columns"):
			return newTableCloneNamedOffsetResult(t, proc.Mp(), fakePK, 200), nil
		default:
			return newTableCloneResult(t, proc.Mp(), 120), nil
		}
	}
	runtime.ServiceRuntime(proc.GetService()).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

	srcDef := &plan.TableDef{
		TblId:       7,
		DbName:      "db",
		Name:        "src",
		FeatureFlag: features.Partitioned,
		Indexes: []*plan.IndexDef{{
			IndexName:      "ftidx",
			IndexAlgo:      "fulltext",
			IndexTableName: "__mo_index_fulltext_src",
		}},
	}
	dstDef := &plan.TableDef{
		Name: "dst",
		Indexes: []*plan.IndexDef{{
			IndexName:      "ftidx",
			IndexAlgo:      "fulltext",
			IndexTableName: "__mo_index_fulltext_dst",
		}},
	}
	dstIndexDef := &plan.TableDef{
		Name: "__mo_index_fulltext_dst",
		Cols: []*plan.ColDef{{
			Name:   fakePK,
			Hidden: true,
			Typ:    plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
		}},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: fakePK},
	}
	createPlan := cloneCreatePlan(dstDef)
	createPlan.GetDdl().GetCreateTable().IndexTables = []*plan.TableDef{dstIndexDef}

	tc, err := constructTableClone(&Compile{proc: proc, pn: &plan.Plan{}}, &plan.CloneTable{
		SrcTableDef: srcDef,
		SrcObjDef:   &plan.ObjectRef{},
		CreateTable: createPlan,
	})
	require.NoError(t, err)
	t.Cleanup(tc.Release)
	want := table_clone.AutoIncrementState{
		MaxValues: map[string]uint64{fakePK: 120},
		Offsets:   map[string]uint64{fakePK: 200},
	}
	require.Equal(t, want, tc.Ctx.IndexAutoIncrStates["p0.ftidx."])
	require.Equal(t, want, tc.Ctx.IndexAutoIncrStates["p1.ftidx."])
	require.Equal(t, want, tc.Ctx.IndexAutoIncrStates["ftidx."])
	require.Len(t, exec.sqls, 7)
	for _, sql := range exec.sqls {
		_, err := mysqlparser.ParseOne(context.Background(), sql, 1)
		require.NoError(t, err, sql)
	}
}

func TestConstructTableCloneHonorsCancellationAndClosesErrorResult(t *testing.T) {
	t.Run("canceled before read", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		ctx, cancel := context.WithCancel(proc.Ctx)
		cancel()
		proc.Ctx = ctx
		exec := &tableCloneRecordingExecutor{result: newTableCloneResult(t, proc.Mp(), 40)}
		runtime.ServiceRuntime(proc.GetService()).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

		_, err := constructTableClone(&Compile{proc: proc, pn: &plan.Plan{}}, &plan.CloneTable{
			SrcTableDef: &plan.TableDef{Cols: []*plan.ColDef{{
				Name: "id", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
			}}},
			SrcObjDef: &plan.ObjectRef{},
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Empty(t, exec.sql)
	})

	t.Run("result returned with error", func(t *testing.T) {
		proc := testutil.NewProcess(t)
		result := newTableCloneResult(t, proc.Mp(), 40)
		resultBatch := result.Batches[0]
		wantErr := errors.New("allocator read failed")
		exec := &tableCloneRecordingExecutor{result: result, err: wantErr}
		runtime.ServiceRuntime(proc.GetService()).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

		_, err := constructTableClone(&Compile{proc: proc, pn: &plan.Plan{}}, &plan.CloneTable{
			SrcTableDef: &plan.TableDef{Cols: []*plan.ColDef{{
				Name: "id", Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
			}}},
			SrcObjDef: &plan.ObjectRef{},
		})
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, resultBatch.Vecs)
	})
}
