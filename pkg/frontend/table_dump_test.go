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

package frontend

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"google.golang.org/protobuf/encoding/protowire"
)

type testTableDumpObjectCopier struct {
	fileservice.FileService
	data       []byte
	copied     bool
	rejectRead bool
}

type testConcurrentTableDumpObjectCopier struct {
	fileservice.FileService
	data        []byte
	release     chan struct{}
	active      atomic.Int32
	maximum     atomic.Int32
	statRelease chan struct{}
	statActive  atomic.Int32
	statMaximum atomic.Int32
}

type testAmbiguousWriteFileService struct {
	fileservice.FileService
}

type tableDumpRequestContextKey struct{}

func (f *testAmbiguousWriteFileService) Write(ctx context.Context, vector fileservice.IOVector) error {
	if err := f.FileService.Write(ctx, vector); err != nil {
		return err
	}
	return errors.New("write response lost after destination was created")
}

func TestLockTableDumpLoadTargetsUsesRequestContext(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
	ses.proc.Base.TxnOperator = txnOp
	eng := mock_frontend.NewMockEngine(ctrl)
	ses.txnHandler.storage = eng

	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).AnyTimes()
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Cols: []*plan.ColDef{{
		Name: "id",
		Typ:  plan.Type{AutoIncr: true},
	}}}).AnyTimes()
	rel.EXPECT().GetPrimaryKeys(gomock.Any()).Return([]*engine.Attribute{{
		Name: "id",
		Type: types.T_int64.ToType(),
	}}, nil)

	staleCtx, cancelStale := context.WithCancel(context.Background())
	cancelStale()
	ses.proc.Ctx = staleCtx
	requestCtx := context.WithValue(context.Background(), tableDumpRequestContextKey{}, "request")

	type lockCall struct {
		tableID   uint64
		changeDef bool
	}
	var locked []lockCall
	stub := gostub.Stub(&lockTableForTableDump, func(
		ctx context.Context,
		_ engine.Engine,
		_ *process.Process,
		tableID uint64,
		_ types.Type,
		changeDef bool,
	) error {
		require.NoError(t, ctx.Err())
		require.Equal(t, "request", ctx.Value(tableDumpRequestContextKey{}))
		locked = append(locked, lockCall{tableID: tableID, changeDef: changeDef})
		return nil
	})
	defer stub.Reset()

	err := lockTableDumpLoadTargets(requestCtx, ses, []tableDumpRelationRef{{relation: rel}}, true)
	require.NoError(t, err)
	require.Equal(t, []lockCall{
		{tableID: 42, changeDef: true},
		{tableID: tableDumpObjectInstallLockTableID, changeDef: false},
	}, locked)
}

func (c *testConcurrentTableDumpObjectCopier) CopyObject(
	ctx context.Context,
	_ fileservice.FileService,
	_ string,
	dstPath string,
) (bool, error) {
	active := c.active.Add(1)
	defer c.active.Add(-1)
	for {
		maximum := c.maximum.Load()
		if active <= maximum || c.maximum.CompareAndSwap(maximum, active) {
			break
		}
	}
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-c.release:
	}
	err := c.FileService.Write(ctx, fileservice.IOVector{
		FilePath: dstPath,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(c.data)), Data: c.data}},
	})
	return true, err
}

func (c *testConcurrentTableDumpObjectCopier) StatFile(
	ctx context.Context,
	filePath string,
) (*fileservice.DirEntry, error) {
	if c.statRelease == nil {
		return c.FileService.StatFile(ctx, filePath)
	}
	active := c.statActive.Add(1)
	defer c.statActive.Add(-1)
	for {
		maximum := c.statMaximum.Load()
		if active <= maximum || c.statMaximum.CompareAndSwap(maximum, active) {
			break
		}
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.statRelease:
	}
	return c.FileService.StatFile(ctx, filePath)
}

func (c *testConcurrentTableDumpObjectCopier) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if c.statRelease == nil {
		return c.FileService.Read(ctx, vector)
	}
	active := c.statActive.Add(1)
	defer c.statActive.Add(-1)
	for {
		maximum := c.statMaximum.Load()
		if active <= maximum || c.statMaximum.CompareAndSwap(maximum, active) {
			break
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.statRelease:
	}
	return c.FileService.Read(ctx, vector)
}

func (c *testTableDumpObjectCopier) CopyObject(
	ctx context.Context,
	_ fileservice.FileService,
	_ string,
	dstPath string,
) (bool, error) {
	c.copied = true
	err := c.FileService.Write(ctx, fileservice.IOVector{
		FilePath: dstPath,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(c.data)), Data: c.data}},
	})
	return true, err
}

func (c *testTableDumpObjectCopier) Read(ctx context.Context, vector *fileservice.IOVector) error {
	if c.rejectRead {
		return errors.New("unexpected destination read after provider-side copy")
	}
	return c.FileService.Read(ctx, vector)
}

func TestOpenLocalTableDump(t *testing.T) {
	_, err := openLocalTableDump("relative/path")
	require.Error(t, err)
	_, err = openLocalTableDump("s3://bucket/path")
	require.Error(t, err)

	fs, err := openLocalTableDump("file://" + t.TempDir())
	require.NoError(t, err)
	fs.Close(context.Background())
}

func TestOpenStageTableDump(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.proc.Base.SessionInfo.Account = sysAccountName
	ses.proc.Base.SessionInfo.Role = moAdminRoleName
	defer ses.Close()
	root := t.TempDir()
	ses.proc.GetStageCache().Set("fixture", stage.StageDef{
		Id: 1, Name: "fixture", Url: &url.URL{Scheme: stage.FILE_PROTOCOL, Path: root},
	})

	fs, closeFS, err := openTableDumpFS(context.Background(), ses, "stage://fixture/tpch100g/lineitem")
	require.NoError(t, err)
	defer closeFS()
	require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{
		FilePath: tableDumpReadyName,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("1")}},
	}))
	_, err = fs.StatFile(context.Background(), tableDumpReadyName)
	require.NoError(t, err)
	_, _, err = openTableDumpFS(context.Background(), ses, "relative/path")
	require.Error(t, err)
}

func TestResolveTableName(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	_, _, err := resolveTableName(ses, nil)
	require.Error(t, err)
	_, _, err = resolveTableName(ses, &tree.TableName{})
	require.Error(t, err)

	table := tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil)
	_, _, err = resolveTableName(ses, table)
	require.Error(t, err)
	ses.SetDatabaseName("tpch")
	dbName, tableName, err := resolveTableName(ses, table)
	require.NoError(t, err)
	require.Equal(t, "tpch", dbName)
	require.Equal(t, "orders", tableName)

	table.ExplicitSchema = true
	table.SchemaName = "archive"
	dbName, tableName, err = resolveTableName(ses, table)
	require.NoError(t, err)
	require.Equal(t, "archive", dbName)
	require.Equal(t, "orders", tableName)
}

func TestTableDumpPrivileges(t *testing.T) {
	table := tree.NewTableName("orders", tree.ObjectNamePrefix{SchemaName: "tpch", ExplicitSchema: true}, nil)
	dump := &tree.DumpTable{Table: table}
	dumpPriv := determinePrivilegeSetOfStatement(dump)
	require.Equal(t, objectTypeNone, dumpPriv.objType)
	require.Equal(t, privilegeKindSpecial, dumpPriv.kind)
	require.Equal(t, specialTagAdmin, dumpPriv.special)
	require.True(t, dumpPriv.writeDatabaseAndTableDirectly)
	require.Equal(t, []string{"tpch"}, dumpPriv.writeDatabaseTargets)
	require.Empty(t, dumpPriv.entries)

	ctrl := gomock.NewController(t)
	ses := newSes(dumpPriv, ctrl)
	defer ses.Close()
	allowed, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, dump)
	require.NoError(t, err)
	require.True(t, allowed)
	ses.GetTenantInfo().SetDefaultRole("readonly")
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, dump)
	require.NoError(t, err)
	require.False(t, allowed)
	ses.SetTenantInfo(&TenantInfo{Tenant: "tenant", DefaultRole: accountAdminRoleName})
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, dump)
	require.NoError(t, err)
	require.True(t, allowed)

	loadPriv := determinePrivilegeSetOfStatement(&tree.LoadTable{Table: table})
	require.Equal(t, objectTypeNone, loadPriv.objType)
	require.Equal(t, privilegeKindSpecial, loadPriv.kind)
	require.Equal(t, specialTagAdmin, loadPriv.special)
	require.True(t, loadPriv.writeDatabaseAndTableDirectly)
	require.Equal(t, []string{"tpch"}, loadPriv.writeDatabaseTargets)
	require.Empty(t, loadPriv.entries)
	load := &tree.LoadTable{Table: table}
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, load)
	require.NoError(t, err)
	require.True(t, allowed)
	ses.GetTenantInfo().SetDefaultRole("readonly")
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, load)
	require.NoError(t, err)
	require.False(t, allowed)
}

func TestExecInFrontendRoutesTableDumpAndLoad(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	for _, stmt := range []tree.Statement{&tree.DumpTable{}, &tree.LoadTable{}} {
		_, err := execInFrontend(ses, &ExecCtx{reqCtx: context.Background(), stmt: stmt})
		require.Error(t, err)
	}
}

func TestGetTableDumpRelations(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	master := mock_frontend.NewMockRelation(ctrl)
	indexRel := mock_frontend.NewMockRelation(ctrl)
	ses.txnHandler.storage = eng
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil).AnyTimes()

	masterDef := &plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{{
			Name: "o_orderkey", Typ: plan.Type{Id: int32(types.T_int64)},
			Default: &plan.Default{},
		}},
		Indexes: []*plan.IndexDef{{IndexName: "idx", IndexTableName: "__idx", IndexAlgoTableType: "regular"}},
	}
	master.EXPECT().GetTableDef(gomock.Any()).Return(masterDef).AnyTimes()
	master.EXPECT().GetTableName().Return("orders")
	db.EXPECT().Relation(gomock.Any(), "__idx", nil).Return(indexRel, nil)
	indexRel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		Name: "__idx",
		Cols: []*plan.ColDef{{
			Name: "index_key", Typ: plan.Type{Id: int32(types.T_varchar)}, Default: &plan.Default{},
		}},
	})

	refs, err := getTableDumpRelations(context.Background(), ses, "tpch", master, master.GetTableDef(context.Background()))
	require.NoError(t, err)
	require.Len(t, refs, 2)
	require.Equal(t, "main", refs[0].Role)
	require.Equal(t, "index", refs[1].Role)
	require.Equal(t, "idx", refs[1].IndexName)
	require.NotEmpty(t, refs[0].SchemaHash)
	require.NotEmpty(t, refs[1].SchemaHash)
	require.Equal(t, tableDumpRelationKey("index", "idx", "regular"), "index\x00idx\x00regular")
}

func TestGetTableDumpRelationsRecoversLegacyTinyTextHashes(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	master := mock_frontend.NewMockRelation(ctrl)
	sourceRel := mock_frontend.NewMockRelation(ctrl)
	indexRel := mock_frontend.NewMockRelation(ctrl)
	ses.txnHandler.storage = eng
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "tinytext_source", nil).Return(sourceRel, nil)
	db.EXPECT().Relation(gomock.Any(), "__idx", nil).Return(indexRel, nil)

	newTinyTextDef := func(name, createSQL string, width int32) *plan.TableDef {
		return &plan.TableDef{
			TblId:     1,
			LogicalId: 1,
			Name:      name,
			TableType: catalog.SystemOrdinaryRel,
			Createsql: createSQL,
			Cols: []*plan.ColDef{{
				Name: "payload",
				Typ:  plan.Type{Id: int32(types.T_text), Width: width},
				Default: &plan.Default{
					NullAbility: true,
				},
			}},
		}
	}
	sourceDef := newTinyTextDef("tinytext_source", "create table tinytext_source(payload tinytext)", 0)
	sourceDef.Cols[0].Seqnum = 0
	sourceRel.EXPECT().GetTableDef(gomock.Any()).Return(sourceDef)
	masterDef := newTinyTextDef("orders", "create table orders like tinytext_source", 0)
	masterDef.Indexes = []*plan.IndexDef{{
		IndexName: "idx", IndexTableName: "__idx", IndexAlgoTableType: "regular",
	}}
	indexDef := newTinyTextDef("__idx", "create table __idx(payload tinytext)", 0)
	master.EXPECT().GetTableDef(gomock.Any()).Return(masterDef)
	master.EXPECT().GetTableName().Return("orders")
	indexRel.EXPECT().GetTableDef(gomock.Any()).Return(indexDef)

	refs, err := getTableDumpRelations(context.Background(), ses, "tpch", master, master.GetTableDef(context.Background()))
	require.NoError(t, err)
	require.Len(t, refs, 2)

	fixedMaster := newTinyTextDef("orders", "create table orders(payload tinytext)", types.MaxTinyTextLen)
	fixedMaster.Indexes = masterDef.Indexes
	fixedMasterHash, err := tableSchemaHash(fixedMaster)
	require.NoError(t, err)
	fixedIndexHash, err := tableSchemaHash(newTinyTextDef("__idx", indexDef.Createsql, types.MaxTinyTextLen))
	require.NoError(t, err)
	require.Equal(t, fixedMasterHash, refs[0].SchemaHash)
	require.Equal(t, fixedIndexHash, refs[1].SchemaHash)
	require.Zero(t, masterDef.Cols[0].Typ.Width)
	require.Zero(t, indexDef.Cols[0].Typ.Width)
}

func TestValidateTableDumpRelationsAcceptsHiddenAutoIncrement(t *testing.T) {
	ctrl := gomock.NewController(t)
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		Name: "__fulltext", Cols: []*plan.ColDef{{
			Name: catalog.FakePrimaryKeyColName,
			Typ:  plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
		}},
	})
	err := validateTableDumpRelations(context.Background(), []tableDumpRelationRef{{relation: rel}})
	require.NoError(t, err)
}

func TestCollectTableDumpAutoIncrementState(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	bh := mock_frontend.NewMockBackgroundExec(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableID(ctx).Return(uint64(42))

	offsets := mock_frontend.NewMockExecResult(ctrl)
	offsets.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
	offsets.EXPECT().GetString(ctx, uint64(0), uint64(0)).Return("hist_id", nil)
	offsets.EXPECT().GetUint64(ctx, uint64(0), uint64(1)).Return(uint64(120), nil)
	maximum := mock_frontend.NewMockExecResult(ctrl)
	maximum.EXPECT().GetRowCount().Return(uint64(1)).AnyTimes()
	maximum.EXPECT().GetUint64(ctx, uint64(0), uint64(0)).Return(uint64(100), nil)

	gomock.InOrder(
		bh.EXPECT().ClearExecResultSet(),
		bh.EXPECT().Exec(ctx, "select col_name, offset from mo_catalog.mo_increment_columns where table_id = 42").Return(nil),
		bh.EXPECT().GetExecResultSet().Return([]interface{}{offsets}),
		bh.EXPECT().ClearExecResultSet(),
		bh.EXPECT().Exec(ctx, "select cast(coalesce(max(case when `hist_id` > 0 then `hist_id` else 0 end), 0) as unsigned) from `tpcc`.`bmsql_history`").Return(nil),
		bh.EXPECT().GetExecResultSet().Return([]interface{}{maximum}),
	)

	state, err := collectTableDumpAutoIncrementStateWithExec(
		ctx,
		bh,
		"tpcc",
		tableDumpRelationRef{
			tableDumpRelation: tableDumpRelation{SourceTable: "bmsql_history"},
			relation:          rel,
		},
		[]incrservice.AutoColumn{{ColName: "hist_id"}},
	)
	require.NoError(t, err)
	require.Equal(t, []tableDumpAutoIncr{{Column: "hist_id", HighWatermark: 120}}, state)
}

func TestValidateAndApplyTableDumpAutoIncrementRestore(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	ses.proc.Base.TxnOperator = txnOp
	autoService := mock_frontend.NewMockAutoIncrementService(ctrl)
	ses.proc.Base.IncrService = autoService

	def := &plan.TableDef{
		DbId:           7,
		TblId:          42,
		Name:           "bmsql_history",
		AutoIncrOffset: 80,
		AutoIdCache:    8,
		Cols: []*plan.ColDef{{
			Name: "hist_id",
			Typ:  plan.Type{Id: int32(types.T_int32), AutoIncr: true},
		}},
	}
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(ctx).Return(def).AnyTimes()
	rel.EXPECT().GetTableID(ctx).Return(uint64(42)).AnyTimes()
	rel.EXPECT().AlterTable(ctx, nil, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ *engine.ConstraintDef, reqs []*api.AlterTableReq) error {
			require.Len(t, reqs, 1)
			require.Equal(t, api.AlterKind_UpdateAutoIncrement, reqs[0].GetKind())
			require.Equal(t, uint64(7), reqs[0].GetDbId())
			require.Equal(t, uint64(42), reqs[0].GetTableId())
			require.Equal(t, uint64(100), reqs[0].GetUpdateAutoIncrement().GetOffset())
			return nil
		},
	)
	autoService.EXPECT().SetOffset(incrservice.WithAutoIDCachePolicy(ctx, def.TblId, def.AutoIdCache), uint64(42), 0, "hist_id", uint64(100), txnOp).Return(nil)

	restores, schemaOffset, err := validateTableDumpAutoIncrementRestore(
		ctx,
		rel,
		[]tableDumpAutoIncr{{Column: "hist_id", HighWatermark: 100}},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(100), schemaOffset)
	require.Equal(t, uint64(100), restores[0].offset)
	installed, err := applyTableDumpAutoIncrementRestore(ctx, ses, rel, restores, schemaOffset)
	require.NoError(t, err)
	require.True(t, installed)
}

func TestApplyTableDumpAutoIncrementRestoreReportsCleanupOnSetOffsetFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	ses.proc.Base.TxnOperator = txnOp
	autoService := mock_frontend.NewMockAutoIncrementService(ctrl)
	ses.proc.Base.IncrService = autoService

	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(ctx).Return(&plan.TableDef{DbId: 7})
	rel.EXPECT().GetTableID(ctx).Return(uint64(42))
	rel.EXPECT().AlterTable(ctx, nil, gomock.Any()).Return(nil)
	wantErr := errors.New("set offset failed")
	autoService.EXPECT().SetOffset(incrservice.WithAutoIDCachePolicy(ctx, 0, 0), uint64(42), 0, "hist_id", uint64(100), txnOp).Return(wantErr)

	installed, err := applyTableDumpAutoIncrementRestore(
		ctx,
		ses,
		rel,
		[]tableDumpAutoIncrRestore{{
			column: incrservice.AutoColumn{ColName: "hist_id"},
			offset: 100,
		}},
		100,
	)
	require.ErrorIs(t, err, wantErr)
	require.True(t, installed)
}

func TestValidateTableDumpAutoIncrementRestore(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	nilDefRel := mock_frontend.NewMockRelation(ctrl)
	nilDefRel.EXPECT().GetTableDef(ctx).Return(nil).Times(2)
	_, _, err := validateTableDumpAutoIncrementRestore(ctx, nilDefRel, nil)
	require.ErrorContains(t, err, "table definition is unavailable")
	_, _, err = validateTableDumpAutoIncrementRestore(
		ctx, nilDefRel, []tableDumpAutoIncr{{Column: "visible", HighWatermark: 100}},
	)
	require.ErrorContains(t, err, "table definition is unavailable")
	plainRel := mock_frontend.NewMockRelation(ctrl)
	plainRel.EXPECT().GetTableDef(ctx).Return(&plan.TableDef{Cols: []*plan.ColDef{{
		Name: "plain", Typ: plan.Type{Id: int32(types.T_int64)},
	}}})
	restores, schemaOffset, err := validateTableDumpAutoIncrementRestore(ctx, plainRel, nil)
	require.NoError(t, err)
	require.Nil(t, restores)
	require.Zero(t, schemaOffset)

	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableName().Return("target").AnyTimes()
	rel.EXPECT().GetTableDef(ctx).Return(&plan.TableDef{
		AutoIncrOffset: 99,
		Cols: []*plan.ColDef{
			{Name: "visible", Typ: plan.Type{Id: int32(types.T_int8), AutoIncr: true}},
			{Name: catalog.FakePrimaryKeyColName, Hidden: true, Typ: plan.Type{Id: int32(types.T_uint64), AutoIncr: true}},
		},
	}).AnyTimes()

	_, _, err = validateTableDumpAutoIncrementRestore(ctx, rel, nil)
	require.ErrorContains(t, err, "does not match")

	restores, schemaOffset, err = validateTableDumpAutoIncrementRestore(ctx, rel, []tableDumpAutoIncr{
		{Column: "visible", HighWatermark: 100},
		{Column: catalog.FakePrimaryKeyColName, HighWatermark: 7},
	})
	require.NoError(t, err)
	require.Equal(t, uint64(100), schemaOffset)
	require.Equal(t, uint64(100), restores[0].offset)
	require.Equal(t, uint64(7), restores[1].offset)

	_, _, err = validateTableDumpAutoIncrementRestore(ctx, rel, []tableDumpAutoIncr{
		{Column: "visible", HighWatermark: 128},
		{Column: catalog.FakePrimaryKeyColName, HighWatermark: 7},
	})
	require.ErrorContains(t, err, "out of range")

	_, _, err = validateTableDumpAutoIncrementRestore(ctx, rel, []tableDumpAutoIncr{
		{Column: "visible", HighWatermark: 100},
	})
	require.ErrorContains(t, err, "does not match")
}

func TestGetTableForDumpErrors(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	_, _, _, err := getTableForDump(context.Background(), ses, nil)
	require.Error(t, err)

	ses.SetDatabaseName("tpch")
	eng := mock_frontend.NewMockEngine(ctrl)
	ses.txnHandler.storage = eng
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(nil, errors.New("database failed"))
	_, _, _, err = getTableForDump(context.Background(), ses, tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil))
	require.Error(t, err)

	db := mock_frontend.NewMockDatabase(ctrl)
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(nil, errors.New("relation failed"))
	_, _, _, err = getTableForDump(context.Background(), ses, tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil))
	require.Error(t, err)

	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(nil)
	_, err = getTableDumpRelations(context.Background(), ses, "tpch", rel, rel.GetTableDef(context.Background()))
	require.Error(t, err)

	def := &plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}}},
	}
	rel = mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def)
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(nil, errors.New("database failed"))
	_, err = getTableDumpRelations(context.Background(), ses, "tpch", rel, rel.GetTableDef(context.Background()))
	require.Error(t, err)

	def.Indexes = []*plan.IndexDef{{IndexName: "idx", IndexTableName: "__idx"}}
	rel = mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def)
	rel.EXPECT().GetTableName().Return("orders")
	db = mock_frontend.NewMockDatabase(ctrl)
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "__idx", nil).Return(nil, errors.New("index relation failed"))
	_, err = getTableDumpRelations(context.Background(), ses, "tpch", rel, rel.GetTableDef(context.Background()))
	require.Error(t, err)
}

func TestGetTableDumpRelationsRejectsDuplicateMapping(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	indexRel := mock_frontend.NewMockRelation(ctrl)
	ses.txnHandler.storage = eng
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "__idx", nil).Return(indexRel, nil)
	indexRel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		Name: "__idx",
		Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}}},
	})
	rel.EXPECT().GetTableName().Return("orders")
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}}},
		Indexes: []*plan.IndexDef{
			{IndexName: "idx", IndexTableName: "__idx", IndexAlgoTableType: "regular"},
			{IndexName: "idx", IndexTableName: "__idx", IndexAlgoTableType: "regular"},
		},
	})
	_, err := getTableDumpRelations(context.Background(), ses, "tpch", rel, rel.GetTableDef(context.Background()))
	require.Error(t, err)
}

func newTableDumpTestObject(t *testing.T, tombstone bool) tableDumpObject {
	id := objectio.NewObjectid()
	stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
	require.NoError(t, objectio.SetObjectStatsBlkCnt(stats, 1))
	require.NoError(t, objectio.SetObjectStatsRowCnt(stats, 1))
	return tableDumpObject{
		Name: stats.ObjectName().String(), Stats: append([]byte(nil), stats.Marshal()...), Tombstone: tombstone,
	}
}

func TestSubmitTableDumpObjects(t *testing.T) {
	ctrl := gomock.NewController(t)
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.FakePrimaryKeyColName},
	}).Times(1)
	rel.EXPECT().Write(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, bat any, attrs []string) error {
		require.NotNil(t, bat)
		require.Equal(t, []string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats}, attrs)
		return nil
	}).Times(1)
	rel.EXPECT().Delete(gomock.Any(), gomock.Any(), []string{catalog.ObjectMeta_ObjectStats}, "").DoAndReturn(func(ctx context.Context, bat any, _ []string, _ string) error {
		require.Equal(t, true, ctx.Value(defines.SkipTransferKey{}))
		require.NotNil(t, bat)
		return nil
	}).Times(1)

	objects := []tableDumpObject{newTableDumpTestObject(t, false), newTableDumpTestObject(t, true)}
	submitted, err := submitTableDumpObjects(context.Background(), rel, objects, mpool.MustNewZero())
	require.NoError(t, err)
	require.ElementsMatch(t, []string{objects[0].Name, objects[1].Name}, submitted)
}

func TestSubmitTableDumpObjectsRejectsInvalidMetadata(t *testing.T) {
	ctrl := gomock.NewController(t)
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(nil).AnyTimes()
	mp := mpool.MustNewZero()

	_, err := submitTableDumpObjects(context.Background(), rel, []tableDumpObject{{Name: "bad", Stats: []byte("short")}}, mp)
	require.Error(t, err)
	item := newTableDumpTestObject(t, false)
	item.Name = "wrong-name"
	_, err = submitTableDumpObjects(context.Background(), rel, []tableDumpObject{item}, mp)
	require.Error(t, err)
	item = newTableDumpTestObject(t, false)
	stats := objectio.ObjectStats(item.Stats)
	objectio.WithAppendable()(&stats)
	item.Stats = stats.Marshal()
	_, err = submitTableDumpObjects(context.Background(), rel, []tableDumpObject{item}, mp)
	require.Error(t, err)
}

func TestHandleLoadTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.proc.Base.SessionInfo.Account = sysAccountName
	ses.proc.Base.SessionInfo.Role = moAdminRoleName
	defer ses.Close()
	ses.SetDatabaseName("tpch")

	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	workspace := newTestWorkspace()
	var targetsLocked atomic.Bool
	ses.txnHandler.storage = eng
	ses.txnHandler.txnOp = txnOp
	eng.EXPECT().Database(gomock.Any(), "tpch", txnOp).Return(db, nil).Times(2)
	db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(rel, nil)

	def := &plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{{
			Name: "o_orderkey", Typ: plan.Type{Id: int32(types.T_int64)},
			Default: &plan.Default{},
		}},
	}
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
	rel.EXPECT().GetTableName().Return("orders")
	rel.EXPECT().Rows(gomock.Any()).DoAndReturn(func(context.Context) (uint64, error) {
		require.True(t, targetsLocked.Load())
		return 0, nil
	})
	rel.EXPECT().Write(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(workspace).AnyTimes()

	object := newTableDumpTestObject(t, false)
	content := []byte("immutable object fixture")
	object.Size = int64(len(content))
	object.SHA256 = fmt.Sprintf("%x", sha256.Sum256(content))
	object.FixturePath = path.Join("objects", object.Name)
	dumpRoot := t.TempDir()
	dumpFS, err := fileservice.NewLocalETLFS("dump", dumpRoot)
	require.NoError(t, err)
	require.NoError(t, dumpFS.Write(context.Background(), fileservice.IOVector{
		FilePath: object.FixturePath,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: object.Size, Data: content}},
	}))
	require.NoError(t, dumpFS.Write(context.Background(), fileservice.IOVector{
		FilePath: tableDumpReadyName,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("1")}},
	}))
	schemaHash, err := tableSchemaHash(def)
	require.NoError(t, err)
	require.NoError(t, writeTableDumpJSON(context.Background(), dumpFS, tableDumpManifestName, &tableDumpManifest{
		Version: tableDumpFormatVersion, SourceDatabase: "tpch", SourceTable: "orders",
		SchemaHash: schemaHash,
		Relations:  []tableDumpRelation{{Role: "main", SourceTable: "orders", SchemaHash: schemaHash, Objects: []tableDumpObject{object}}},
	}))

	targetFS, err := fileservice.NewLocalETLFS("target", t.TempDir())
	require.NoError(t, err)
	stub := gostub.Stub(&GetObjectFSProvider, func(*Session) (fileservice.FileService, error) {
		return targetFS, nil
	})
	defer stub.Reset()
	lockStub := gostub.Stub(&lockTableDumpLoadTargets, func(_ context.Context, _ *Session, refs []tableDumpRelationRef, install bool) error {
		require.Len(t, refs, 1)
		require.True(t, install)
		targetsLocked.Store(true)
		return nil
	})
	defer lockStub.Reset()
	stmt := &tree.LoadTable{Table: tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil), Path: dumpRoot}
	require.NoError(t, handleLoadTable(context.Background(), ses, stmt))
	require.Equal(t, []string{object.Name}, workspace.protectedCloneFiles)
	require.Equal(t, []string{object.Name}, workspace.trackedLoadFiles)
	require.NoError(t, verifyTableDumpObject(context.Background(), targetFS, object.Name, object.Size, object.SHA256))
}

func TestHandleLoadTableRejectsMissingAutoIncrementState(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.proc.Base.SessionInfo.Account = sysAccountName
	ses.proc.Base.SessionInfo.Role = moAdminRoleName
	defer ses.Close()
	ses.SetDatabaseName("tpcc")

	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	workspace := newTestWorkspace()
	ses.txnHandler.storage = eng
	ses.txnHandler.txnOp = txnOp
	eng.EXPECT().Database(gomock.Any(), "tpcc", txnOp).Return(db, nil).Times(2)
	db.EXPECT().Relation(gomock.Any(), "history", nil).Return(rel, nil)

	def := &plan.TableDef{
		Name: "history",
		Cols: []*plan.ColDef{{
			Name: "hist_id", Typ: plan.Type{Id: int32(types.T_int64), AutoIncr: true},
			Default: &plan.Default{},
		}},
	}
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
	rel.EXPECT().GetTableName().Return("history").AnyTimes()
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(workspace).AnyTimes()

	object := newTableDumpTestObject(t, false)
	content := []byte("auto-increment object fixture")
	object.Size = int64(len(content))
	object.SHA256 = fmt.Sprintf("%x", sha256.Sum256(content))
	object.FixturePath = path.Join("objects", object.Name)
	dumpRoot := t.TempDir()
	dumpFS, err := fileservice.NewLocalETLFS("dump", dumpRoot)
	require.NoError(t, err)
	require.NoError(t, dumpFS.Write(context.Background(), fileservice.IOVector{
		FilePath: object.FixturePath,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: object.Size, Data: content}},
	}))
	require.NoError(t, dumpFS.Write(context.Background(), fileservice.IOVector{
		FilePath: tableDumpReadyName,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("1")}},
	}))
	schemaHash, err := tableSchemaHash(def)
	require.NoError(t, err)
	require.NoError(t, writeTableDumpJSON(context.Background(), dumpFS, tableDumpManifestName, &tableDumpManifest{
		Version: tableDumpFormatVersion, SourceDatabase: "tpcc", SourceTable: "history",
		SchemaHash: schemaHash,
		Relations: []tableDumpRelation{{
			Role: "main", SourceTable: "history", SchemaHash: schemaHash,
			Objects: []tableDumpObject{object},
		}},
	}))

	targetFS, err := fileservice.NewLocalETLFS("target", t.TempDir())
	require.NoError(t, err)
	stub := gostub.Stub(&GetObjectFSProvider, func(*Session) (fileservice.FileService, error) {
		return targetFS, nil
	})
	defer stub.Reset()
	lockStub := gostub.Stub(&lockTableDumpLoadTargets, func(
		_ context.Context, _ *Session, refs []tableDumpRelationRef, install bool,
	) error {
		require.Len(t, refs, 1)
		require.True(t, install)
		return nil
	})
	defer lockStub.Reset()

	err = handleLoadTable(context.Background(), ses, &tree.LoadTable{
		Table: tree.NewTableName("history", tree.ObjectNamePrefix{}, nil), Path: dumpRoot,
	})
	require.ErrorContains(t, err, "auto-increment metadata does not match")
	require.Empty(t, workspace.protectedCloneFiles)
	require.Empty(t, workspace.trackedLoadFiles)
	_, err = targetFS.StatFile(context.Background(), object.Name)
	require.Error(t, err)
}

func TestHandleDumpTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.proc.Base.SessionInfo.Account = sysAccountName
	ses.proc.Base.SessionInfo.Role = moAdminRoleName
	defer ses.Close()
	ses.SetDatabaseName("tpch")

	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	reader := mock_frontend.NewMockReader(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	workspace := newTestWorkspace()
	ses.txnHandler.storage = eng
	ses.txnHandler.txnOp = txnOp
	eng.EXPECT().Database(gomock.Any(), "tpch", txnOp).Return(db, nil).Times(2)
	db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(rel, nil)

	def := &plan.TableDef{
		// v4.1 retained this clause in the SQL and accepted violating rows.
		Name: "orders", Createsql: "create table orders(o_orderkey bigint, check (o_orderkey > 0))",
		Cols: []*plan.ColDef{{
			Name: "o_orderkey", Typ: plan.Type{Id: int32(types.T_int64)},
			Default: &plan.Default{},
		}},
	}
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
	rel.EXPECT().GetTableName().Return("orders")
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(workspace).AnyTimes()

	object := newTableDumpTestObject(t, false)
	reader.EXPECT().Read(gomock.Any(), nil, nil, gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
			if len(bat.Vecs) == 2 {
				require.NoError(t, vector.AppendBytes(bat.Vecs[1], object.Stats, false, mp))
			}
			return false, nil
		},
	).Times(2)
	reader.EXPECT().Close().Return(nil)
	readerStub := gostub.Stub(&newImmutableTableMetaReader, func(context.Context, engine.Relation, int) (engine.Reader, error) {
		return reader, nil
	})
	defer readerStub.Reset()

	sourceFS, err := fileservice.NewLocalETLFS("source", t.TempDir())
	require.NoError(t, err)
	content := []byte("immutable object fixture")
	require.NoError(t, sourceFS.Write(context.Background(), fileservice.IOVector{
		FilePath: object.Name,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
	}))
	fsStub := gostub.Stub(&GetObjectFSProvider, func(*Session) (fileservice.FileService, error) {
		return sourceFS, nil
	})
	defer fsStub.Reset()

	dumpRoot := t.TempDir()
	stmt := &tree.DumpTable{Table: tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil), Path: dumpRoot}
	require.NoError(t, handleDumpTable(context.Background(), ses, stmt))
	dumpFS, err := fileservice.NewLocalETLFS("dump", dumpRoot)
	require.NoError(t, err)
	manifest, err := readTableDumpManifest(context.Background(), dumpFS)
	require.NoError(t, err)
	require.NotContains(t, strings.ToUpper(manifest.CreateSQL), "CHECK")
	liveHash, err := tableSchemaHash(def)
	require.NoError(t, err)
	require.Equal(t, liveHash, manifest.SchemaHash)
	require.Len(t, manifest.Relations, 1)
	require.Equal(t, liveHash, manifest.Relations[0].SchemaHash)
	require.Len(t, manifest.Relations[0].Objects, 1)
	require.Equal(t, object.Name, manifest.Relations[0].Objects[0].Name)
	_, err = dumpFS.StatFile(context.Background(), tableDumpReadyName)
	require.NoError(t, err)
}

func TestDumpLoadLegacyTinyTextUpgrade(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.proc.Base.SessionInfo.Account = sysAccountName
	ses.proc.Base.SessionInfo.Role = moAdminRoleName
	defer ses.Close()
	ses.SetDatabaseName("tpch")

	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	source := mock_frontend.NewMockRelation(ctrl)
	target := mock_frontend.NewMockRelation(ctrl)
	reader := mock_frontend.NewMockReader(ctrl)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	workspace := newTestWorkspace()
	ses.txnHandler.storage = eng
	ses.txnHandler.txnOp = txnOp
	eng.EXPECT().Database(gomock.Any(), "tpch", txnOp).Return(db, nil).Times(4)
	db.EXPECT().Relation(gomock.Any(), "source", nil).Return(source, nil)
	db.EXPECT().Relation(gomock.Any(), "source", nil).Return(target, nil)

	const createSQL = "create table source(payload tinytext)"
	legacyDef := &plan.TableDef{
		TblId:     1,
		LogicalId: 1,
		Name:      "source",
		TableType: catalog.SystemOrdinaryRel,
		Createsql: createSQL,
		Cols: []*plan.ColDef{{
			Name: "payload",
			Typ:  plan.Type{Id: int32(types.T_text)},
			Default: &plan.Default{
				NullAbility: true,
			},
		}},
	}
	source.EXPECT().GetTableDef(gomock.Any()).Return(legacyDef).AnyTimes()
	source.EXPECT().GetTableName().Return("source")

	reader.EXPECT().Read(gomock.Any(), nil, nil, gomock.Any(), gomock.Any()).Return(false, nil).Times(2)
	reader.EXPECT().Close().Return(nil)
	readerStub := gostub.Stub(&newImmutableTableMetaReader, func(context.Context, engine.Relation, int) (engine.Reader, error) {
		return reader, nil
	})
	defer readerStub.Reset()

	objectFS, err := fileservice.NewLocalETLFS("object", t.TempDir())
	require.NoError(t, err)
	fsStub := gostub.Stub(&GetObjectFSProvider, func(*Session) (fileservice.FileService, error) {
		return objectFS, nil
	})
	defer fsStub.Reset()

	txnOp.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
	lockStub := gostub.Stub(&lockTableDumpLoadTargets, func(_ context.Context, _ *Session, refs []tableDumpRelationRef, install bool) error {
		require.Len(t, refs, 1)
		require.False(t, install)
		return nil
	})
	defer lockStub.Reset()

	dumpRoot := t.TempDir()
	tableName := tree.NewTableName("source", tree.ObjectNamePrefix{}, nil)
	require.NoError(t, handleDumpTable(ctx, ses, &tree.DumpTable{
		Table: tableName, Path: dumpRoot, MetadataOnly: true,
	}))
	// Hashing must recover metadata on a clone, not rewrite the engine's cached
	// pre-fix definition.
	require.Zero(t, legacyDef.Cols[0].Typ.Width)

	dumpFS, err := fileservice.NewLocalETLFS("dump", dumpRoot)
	require.NoError(t, err)
	manifest, err := readTableDumpManifest(ctx, dumpFS)
	require.NoError(t, err)
	require.Contains(t, manifest.CreateSQL, "COLLATE=utf8mb4_bin")

	// Recreate the target definition from the DDL carried by the manifest. A
	// fixed binary persists the recovered 255-byte TINYTEXT marker.
	stmt, err := mysql.ParseOne(ctx, manifest.CreateSQL, 1)
	require.NoError(t, err)
	defer stmt.Free()
	create, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	require.Len(t, create.Defs, 1)
	column, ok := create.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)
	targetType, err := sqlplan.GetTypeFromAst(ctx, column.Type)
	require.NoError(t, err)
	require.Equal(t, int32(types.MaxTinyTextLen), targetType.Width)
	// The manifest's table-level compatibility collation is applied by CREATE
	// TABLE planning in production. Model that planned target metadata here.
	targetType.Charset = uint32(types.CharsetUTF8MB4Bin)
	targetDef := &plan.TableDef{
		Name:           "source",
		TableType:      catalog.SystemOrdinaryRel,
		Createsql:      manifest.CreateSQL,
		DefaultCharset: uint32(types.CharsetUTF8MB4Bin),
		Cols: []*plan.ColDef{{
			Name: column.Name.ColName(),
			Typ:  targetType,
			Default: &plan.Default{
				NullAbility: true,
			},
		}},
	}
	target.EXPECT().GetTableDef(gomock.Any()).Return(targetDef).AnyTimes()
	target.EXPECT().GetTableName().Return("source")
	target.EXPECT().Rows(gomock.Any()).Return(uint64(0), nil)

	require.NoError(t, handleLoadTable(ctx, ses, &tree.LoadTable{
		Table: tableName, Path: dumpRoot,
	}))
}

func TestHandleDumpTableRejectsUnsupportedSchemas(t *testing.T) {
	for _, tc := range []struct {
		name string
		def  *plan.TableDef
	}{
		{name: "partition", def: &plan.TableDef{Name: "orders", Partition: &plan.Partition{}}},
		{name: "foreign-key", def: &plan.TableDef{Name: "orders", Fkeys: []*plan.ForeignKeyDef{{Name: "fk_parent"}}}},
		{name: "referenced", def: &plan.TableDef{Name: "orders", RefChildTbls: []uint64{42}}},
		{name: "temporary", def: &plan.TableDef{Name: "orders", IsTemporary: true}},
		{name: "external", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemExternalRel}},
		{name: "source", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemSourceRel}},
		{name: "view", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemViewRel}},
		{name: "sequence", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemSequenceRel}},
		{name: "transient", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemTransientRel}},
		{name: "view-sql", def: &plan.TableDef{Name: "orders", ViewSql: &plan.ViewDef{}}},
		{name: "table-function", def: &plan.TableDef{Name: "orders", TblFunc: &plan.TableFunction{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			ses.proc.Base.SessionInfo.Account = sysAccountName
			ses.proc.Base.SessionInfo.Role = moAdminRoleName
			defer ses.Close()
			ses.SetDatabaseName("tpch")
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			ses.txnHandler.storage = eng
			eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
			db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(rel, nil)
			rel.EXPECT().GetTableDef(gomock.Any()).Return(tc.def).Times(2)
			err := handleDumpTable(context.Background(), ses, &tree.DumpTable{
				Table: tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil), Path: t.TempDir(),
			})
			require.ErrorContains(t, err, "DUMP TABLE and LOAD TABLE with")
		})
	}
}

func TestHandleLoadTableRejectsNonObjectBackedRelations(t *testing.T) {
	for _, tc := range []struct {
		name string
		def  *plan.TableDef
	}{
		{name: "temporary", def: &plan.TableDef{Name: "orders", IsTemporary: true}},
		{name: "external", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemExternalRel}},
		{name: "source", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemSourceRel}},
		{name: "view", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemViewRel}},
		{name: "sequence", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemSequenceRel}},
		{name: "transient", def: &plan.TableDef{Name: "orders", TableType: catalog.SystemTransientRel}},
		{name: "view-sql", def: &plan.TableDef{Name: "orders", ViewSql: &plan.ViewDef{}}},
		{name: "table-function", def: &plan.TableDef{Name: "orders", TblFunc: &plan.TableFunction{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			ses.SetDatabaseName("tpch")
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			ses.txnHandler.storage = eng
			eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
			db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(rel, nil)
			rel.EXPECT().GetTableDef(gomock.Any()).Return(tc.def).Times(2)

			err := handleLoadTable(context.Background(), ses, &tree.LoadTable{
				Table: tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil),
				Path:  t.TempDir(),
			})
			require.Error(t, err)
		})
	}
}

func TestHandleLoadTableRejectsInvalidFixture(t *testing.T) {
	for _, tc := range []struct {
		name          string
		writeReady    bool
		wrongHash     bool
		emptyTopology bool
		foreignKey    bool
	}{
		{name: "missing-ready"},
		{name: "schema-mismatch", writeReady: true, wrongHash: true},
		{name: "topology-mismatch", writeReady: true, emptyTopology: true},
		{name: "foreign-key", writeReady: true, foreignKey: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			ses.SetDatabaseName("tpch")
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			ses.txnHandler.storage = eng
			eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil).AnyTimes()
			db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(rel, nil)
			def := &plan.TableDef{Name: "orders", Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}}}}
			if tc.foreignKey {
				def.Fkeys = []*plan.ForeignKeyDef{{Name: "fk_parent"}}
			}
			rel.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
			rel.EXPECT().GetTableName().Return("orders").AnyTimes()
			hash, err := tableSchemaHash(def)
			require.NoError(t, err)
			manifest := &tableDumpManifest{Version: tableDumpFormatVersion, SchemaHash: hash}
			if tc.wrongHash {
				manifest.SchemaHash = "wrong"
			} else if !tc.emptyTopology {
				manifest.Relations = []tableDumpRelation{{Role: "main", SchemaHash: hash}}
			}
			root := t.TempDir()
			fs, err := fileservice.NewLocalETLFS("fixture", root)
			require.NoError(t, err)
			require.NoError(t, writeTableDumpJSON(context.Background(), fs, tableDumpManifestName, manifest))
			if tc.writeReady {
				require.NoError(t, fs.Write(context.Background(), fileservice.IOVector{FilePath: tableDumpReadyName, Entries: []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("1")}}}))
			}
			err = handleLoadTable(context.Background(), ses, &tree.LoadTable{
				Table: tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil), Path: root,
			})
			require.Error(t, err)
		})
	}
}

func TestTableDumpManifestAndCopy(t *testing.T) {
	ctx := context.Background()
	src, err := fileservice.NewLocalETLFS("src", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	fixture, err := fileservice.NewLocalETLFS("fixture", t.TempDir())
	require.NoError(t, err)

	content := []byte("native object bytes")
	require.NoError(t, src.Write(ctx, fileservice.IOVector{
		FilePath: "obj", Entries: []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
	}))
	size, hash, _, err := copyTableDumpFile(ctx, src, fixture, "obj", "objects/obj")
	require.NoError(t, err)
	require.Equal(t, int64(len(content)), size)

	manifest := &tableDumpManifest{Version: tableDumpFormatVersion, Relations: []tableDumpRelation{{
		AutoIncrement: []tableDumpAutoIncr{{Column: "id", HighWatermark: 42}},
		Role:          "main", Objects: []tableDumpObject{{
			Name: "obj", Size: size, SHA256: hash, FixturePath: "objects/obj",
		}},
	}}}
	require.NoError(t, writeTableDumpJSON(ctx, fixture, tableDumpManifestName, manifest))
	read, err := readTableDumpManifest(ctx, fixture)
	require.NoError(t, err)
	require.Equal(t, manifest.Relations, read.Relations)
	created, err := installTableDumpObject(ctx, fixture, dst, read.Relations[0].Objects[0])
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, verifyTableDumpObject(ctx, dst, "obj", size, hash))
	created, err = installTableDumpObject(ctx, fixture, dst, read.Relations[0].Objects[0])
	require.NoError(t, err)
	require.False(t, created)

	streamDst, err := fileservice.NewLocalETLFS("stream-dst", t.TempDir())
	require.NoError(t, err)
	wrongChecksum := read.Relations[0].Objects[0]
	wrongChecksum.SHA256 = strings.Repeat("0", sha256.Size*2)
	created, err = installTableDumpObject(ctx, fixture, streamDst, wrongChecksum)
	require.Error(t, err)
	require.True(t, created)

	serverSideDst, err := fileservice.NewLocalETLFS("server-side-dst", t.TempDir())
	require.NoError(t, err)
	serverSideCopier := &testTableDumpObjectCopier{
		FileService: serverSideDst,
		data:        content,
		rejectRead:  true,
	}
	created, err = installTableDumpObject(ctx, fixture, serverSideCopier, read.Relations[0].Objects[0])
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, verifyTableDumpObject(ctx, serverSideDst, "obj", size, hash))

	badDst, err := fileservice.NewLocalETLFS("bad-dst", t.TempDir())
	require.NoError(t, err)
	badCopier := &testTableDumpObjectCopier{FileService: badDst, data: []byte("corrupt object byte")}
	created, err = installTableDumpObject(ctx, fixture, badCopier, read.Relations[0].Objects[0])
	require.NoError(t, err)
	require.True(t, created)
	_, err = badDst.StatFile(ctx, "obj")
	require.NoError(t, err)
}

func TestReadTableDumpManifestRejectsInvalidInput(t *testing.T) {
	ctx := context.Background()
	fs, err := fileservice.NewLocalETLFS("fixture", t.TempDir())
	require.NoError(t, err)
	_, err = readTableDumpManifest(ctx, fs)
	require.Error(t, err)

	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: tableDumpManifestName,
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("{")}},
	}))
	_, err = readTableDumpManifest(ctx, fs)
	require.Error(t, err)
	require.NoError(t, fs.Delete(ctx, tableDumpManifestName))

	require.NoError(t, writeTableDumpJSON(ctx, fs, tableDumpManifestName, &tableDumpManifest{Version: tableDumpFormatVersion + 1}))
	_, err = readTableDumpManifest(ctx, fs)
	require.Error(t, err)
	require.Error(t, writeTableDumpJSON(ctx, fs, "bad.json", make(chan int)))
}

func TestDecodeTableDumpManifestBoundsCollectionsBeforeMaterializing(t *testing.T) {
	emptyObjects := func(count int) string {
		var builder strings.Builder
		builder.Grow(count*3 + 2)
		builder.WriteByte('[')
		for i := range count {
			if i != 0 {
				builder.WriteByte(',')
			}
			builder.WriteString("{}")
		}
		builder.WriteByte(']')
		return builder.String()
	}

	_, err := decodeTableDumpManifest([]byte(fmt.Sprintf(
		`{"version":%d,"relations":%s}`,
		tableDumpFormatVersion,
		emptyObjects(tableDumpMaxRelations+1),
	)))
	require.ErrorContains(t, err, "more than 4096 relations")

	_, err = decodeTableDumpManifest([]byte(fmt.Sprintf(
		`{"version":%d,"relations":[{"objects":%s}]}`,
		tableDumpFormatVersion,
		emptyObjects(tableDumpMaxObjects+1),
	)))
	require.ErrorContains(t, err, "more than 250000 objects")

	_, err = decodeTableDumpManifest([]byte(fmt.Sprintf(
		`{"version":%d,"relations":[{"auto_increment":%s}]}`,
		tableDumpFormatVersion,
		emptyObjects(tableDumpMaxAutoIncr+1),
	)))
	require.ErrorContains(t, err, "more than 65536 auto_increment entries")

	_, err = decodeTableDumpManifest([]byte(`{"check_ordinals":[` + strings.Repeat("0,", tableDumpMaxChecks) + `1]}`))
	require.ErrorContains(t, err, "more than 16384 check_ordinals entries")
}

func TestDecodeTableDumpManifestUnknownAndMalformedFields(t *testing.T) {
	manifest, err := decodeTableDumpManifest([]byte(`{
		"version": 1,
		"source_database": "db",
		"source_table": "src",
		"create_sql": "create table src (a int)",
		"schema_hash": "main",
		"metadata_only": true,
		"unknown_scalar": 42,
		"unknown_nested": {"array": [1, {"deeper": [true, null]}]},
		"relations": [{
			"role": "main",
			"index_name": "",
			"index_algo_table_type": "",
			"source_table": "src",
			"schema_hash": "relation",
			"logical_schema_hash": "logical-relation",
			"auto_increment": [{"column": "id", "high_watermark": 42}],
			"unknown_relation_field": [{"ignored": true}],
			"objects": [{"name": "object"}]
		}]
	}`))
	require.NoError(t, err)
	require.Equal(t, "db", manifest.SourceDatabase)
	require.Equal(t, "src", manifest.SourceTable)
	require.True(t, manifest.MetadataOnly)
	require.Len(t, manifest.Relations, 1)
	require.Equal(t, "logical-relation", manifest.Relations[0].LogicalSchemaHash)
	require.Equal(t, []tableDumpAutoIncr{{Column: "id", HighWatermark: 42}}, manifest.Relations[0].AutoIncrement)
	require.Len(t, manifest.Relations[0].Objects, 1)

	for _, tc := range []struct {
		name string
		data string
	}{
		{name: "not-object", data: `[]`},
		{name: "invalid-field-type", data: `{"version":"one"}`},
		{name: "relations-not-array", data: `{"relations":{}}`},
		{name: "relation-not-object", data: `{"relations":[[]]}`},
		{name: "objects-not-array", data: `{"relations":[{"objects":{}}]}`},
		{name: "auto-increment-not-array", data: `{"relations":[{"auto_increment":{}}]}`},
		{name: "invalid-auto-increment", data: `{"relations":[{"auto_increment":[1]}]}`},
		{name: "invalid-object", data: `{"relations":[{"objects":[1]}]}`},
		{name: "trailing-data", data: `{} {}`},
		{name: "truncated-unknown-value", data: `{"unknown":[1,`},
		{name: "truncated-relations", data: `{"relations":[`},
		{name: "truncated-relation", data: `{"relations":[{"role":"main"`},
		{name: "truncated-objects", data: `{"relations":[{"objects":[`},
		{name: "truncated-auto-increment", data: `{"relations":[{"auto_increment":[`},
		{name: "duplicate-version", data: `{"version":1,"version":2}`},
		{name: "duplicate-relation-field", data: `{"relations":[{"role":"main","role":"index"}]}`},
		{name: "duplicate-object-field", data: `{"relations":[{"objects":[{"name":"a","name":"b"}]}]}`},
		{name: "duplicate-unknown-field", data: `{"unknown":{"value":1,"value":2}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decodeTableDumpManifest([]byte(tc.data))
			require.Error(t, err)
		})
	}

	manifest, err = decodeTableDumpManifest([]byte(`{"relations":null}`))
	require.NoError(t, err)
	require.Nil(t, manifest.Relations)
	manifest, err = decodeTableDumpManifest([]byte(`{"relations":[{"objects":null}]}`))
	require.NoError(t, err)
	require.Nil(t, manifest.Relations[0].Objects)
	manifest, err = decodeTableDumpManifest([]byte(`{"relations":[{"auto_increment":null}]}`))
	require.NoError(t, err)
	require.Nil(t, manifest.Relations[0].AutoIncrement)
}

func TestCopyTableDumpFilePrefersObjectCopier(t *testing.T) {
	ctx := context.Background()
	src, err := fileservice.NewLocalETLFS("src", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	content := []byte("provider-side object bytes")
	require.NoError(t, src.Write(ctx, fileservice.IOVector{
		FilePath: "obj", Entries: []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
	}))
	copier := &testTableDumpObjectCopier{FileService: dst, data: content, rejectRead: true}

	size, hash, providerCopied, err := copyTableDumpFile(ctx, src, copier, "obj", "objects/obj")
	require.NoError(t, err)
	require.True(t, copier.copied)
	require.Equal(t, int64(len(content)), size)
	require.Empty(t, hash)
	require.True(t, providerCopied)
	require.NoError(t, verifyTableDumpObject(ctx, dst, "objects/obj", size, ""))
}

func TestVerifyTableDumpObjectRejectsMissingAndMismatchedData(t *testing.T) {
	ctx := context.Background()
	fs, err := fileservice.NewLocalETLFS("objects", t.TempDir())
	require.NoError(t, err)
	content := []byte("object bytes")
	require.NoError(t, fs.Write(ctx, fileservice.IOVector{
		FilePath: "object",
		Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
	}))

	require.NoError(t, verifyTableDumpObject(ctx, fs, "object", int64(len(content)), ""))
	require.Error(t, verifyTableDumpObject(ctx, fs, "object", int64(len(content)+1), ""))
	require.Error(t, verifyTableDumpObject(ctx, fs, "object", int64(len(content)), strings.Repeat("0", sha256.Size*2)))
	require.Error(t, verifyTableDumpObject(ctx, fs, "missing", 0, ""))
	require.Error(t, verifyTableDumpObject(ctx, fs, "missing", 0, strings.Repeat("0", sha256.Size*2)))

	_, _, err = hashTableDumpFile(ctx, fs, "missing")
	require.Error(t, err)
	_, _, _, err = copyTableDumpFile(ctx, fs, fs, "missing", "destination")
	require.Error(t, err)
	_, _, err = streamTableDumpFile(ctx, fs, fs, "missing", "destination")
	require.Error(t, err)
}

func TestCopyTableDumpFileRejectsServerSideSizeMismatch(t *testing.T) {
	ctx := context.Background()
	src, err := fileservice.NewLocalETLFS("src", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	require.NoError(t, src.Write(ctx, fileservice.IOVector{
		FilePath: "obj", Entries: []fileservice.IOEntry{{Offset: 0, Size: 3, Data: []byte("src")}},
	}))
	copier := &testTableDumpObjectCopier{FileService: dst, data: []byte("different size")}
	_, _, _, err = copyTableDumpFile(ctx, src, copier, "obj", "objects/obj")
	require.Error(t, err)
}

func TestCopyTableDumpFileTracksAmbiguousWriteOwnership(t *testing.T) {
	ctx := context.Background()
	src, err := fileservice.NewLocalETLFS("src", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	content := []byte("object bytes")
	require.NoError(t, src.Write(ctx, fileservice.IOVector{
		FilePath: "obj", Entries: []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
	}))

	_, _, _, err = copyTableDumpFile(
		ctx, src, &testAmbiguousWriteFileService{FileService: dst}, "obj", "objects/obj",
	)
	require.Error(t, err)
	_, err = dst.StatFile(ctx, "objects/obj")
	require.NoError(t, err)
}

func TestCopyTableDumpObjectsUsesBoundedConcurrency(t *testing.T) {
	ctx := context.Background()
	src, err := fileservice.NewLocalETLFS("src", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	content := []byte("provider-side object bytes")
	objects := make([]tableDumpObject, fileservice.DefaultObjectCopyConcurrency*2)
	for i := range objects {
		name := fmt.Sprintf("obj-%d", i)
		require.NoError(t, src.Write(ctx, fileservice.IOVector{
			FilePath: name,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
		}))
		objects[i] = tableDumpObject{Name: name, FixturePath: path.Join("objects", name)}
	}
	copier := &testConcurrentTableDumpObjectCopier{
		FileService: dst,
		data:        content,
		release:     make(chan struct{}),
	}
	type copyResult struct {
		written []string
		err     error
	}
	resultCh := make(chan copyResult, 1)
	go func() {
		written, err := copyTableDumpObjects(ctx, src, copier, objects)
		resultCh <- copyResult{written: written, err: err}
	}()
	require.Eventually(t, func() bool {
		return copier.maximum.Load() == fileservice.DefaultObjectCopyConcurrency
	}, 5*time.Second, 10*time.Millisecond)
	close(copier.release)
	result := <-resultCh
	require.NoError(t, result.err)
	require.Len(t, result.written, len(objects))
	require.Equal(t, int32(fileservice.DefaultObjectCopyConcurrency), copier.maximum.Load())
	for i := range objects {
		require.Equal(t, int64(len(content)), objects[i].Size)
		require.Equal(t, fmt.Sprintf("%x", sha256.Sum256(content)), objects[i].SHA256)
	}
}

func TestCopyTableDumpObjectsValidatesWithBoundedConcurrency(t *testing.T) {
	ctx := context.Background()
	src, err := fileservice.NewLocalETLFS("src", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	content := []byte("provider-side object bytes")
	objects := make([]tableDumpObject, fileservice.DefaultObjectCopyConcurrency*2)
	for i := range objects {
		name := fmt.Sprintf("obj-%d", i)
		require.NoError(t, src.Write(ctx, fileservice.IOVector{
			FilePath: name,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
		}))
		objects[i] = tableDumpObject{Name: name, FixturePath: path.Join("objects", name)}
	}
	copyRelease := make(chan struct{})
	close(copyRelease)
	copier := &testConcurrentTableDumpObjectCopier{
		FileService: dst,
		data:        content,
		release:     copyRelease,
		statRelease: make(chan struct{}),
	}
	released := false
	defer func() {
		if !released {
			close(copier.statRelease)
		}
	}()
	type copyResult struct {
		written []string
		err     error
	}
	resultCh := make(chan copyResult, 1)
	go func() {
		written, err := copyTableDumpObjects(ctx, src, copier, objects)
		resultCh <- copyResult{written: written, err: err}
	}()
	require.Eventually(t, func() bool {
		return copier.statMaximum.Load() == fileservice.DefaultObjectCopyConcurrency
	}, 5*time.Second, 10*time.Millisecond)
	close(copier.statRelease)
	released = true
	result := <-resultCh
	require.NoError(t, result.err)
	require.Len(t, result.written, len(objects))
	require.Equal(t, int32(fileservice.DefaultObjectCopyConcurrency), copier.statMaximum.Load())
	for i := range objects {
		require.Equal(t, int64(len(content)), objects[i].Size)
		require.Equal(t, fmt.Sprintf("%x", sha256.Sum256(content)), objects[i].SHA256)
	}
}

func TestInstallTableDumpObjectsUsesBoundedConcurrency(t *testing.T) {
	ctx := context.Background()
	fixture, err := fileservice.NewLocalETLFS("fixture", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	content := []byte("provider-side object bytes")
	objects := make([]tableDumpObject, fileservice.DefaultObjectCopyConcurrency*2)
	for i := range objects {
		name := fmt.Sprintf("obj-%d", i)
		fixturePath := path.Join("objects", name)
		require.NoError(t, fixture.Write(ctx, fileservice.IOVector{
			FilePath: fixturePath,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
		}))
		objects[i] = tableDumpObject{Name: name, FixturePath: fixturePath, Size: int64(len(content))}
	}
	copier := &testConcurrentTableDumpObjectCopier{
		FileService: dst,
		data:        content,
		release:     make(chan struct{}),
	}
	released := false
	defer func() {
		if !released {
			close(copier.release)
		}
	}()
	resultCh := make(chan error, 1)
	var tracked atomic.Int32
	go func() {
		resultCh <- installTableDumpObjects(ctx, fixture, copier, objects, func(string) {
			tracked.Add(1)
		})
	}()
	require.Eventually(t, func() bool {
		return copier.maximum.Load() == fileservice.DefaultObjectCopyConcurrency
	}, 5*time.Second, 10*time.Millisecond)
	close(copier.release)
	released = true
	require.NoError(t, <-resultCh)
	require.Equal(t, int32(fileservice.DefaultObjectCopyConcurrency), copier.maximum.Load())
	require.Equal(t, int32(len(objects)), tracked.Load())
	for i := range objects {
		require.NoError(t, verifyTableDumpObject(ctx, copier, objects[i].Name, objects[i].Size, ""))
	}
}

func TestInstallTableDumpObjectsCancelsWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fixture, err := fileservice.NewLocalETLFS("fixture", t.TempDir())
	require.NoError(t, err)
	dst, err := fileservice.NewLocalETLFS("dst", t.TempDir())
	require.NoError(t, err)
	content := []byte("provider-side object bytes")
	objects := make([]tableDumpObject, fileservice.DefaultObjectCopyConcurrency*2)
	for i := range objects {
		name := fmt.Sprintf("obj-%d", i)
		fixturePath := path.Join("objects", name)
		require.NoError(t, fixture.Write(ctx, fileservice.IOVector{
			FilePath: fixturePath,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: int64(len(content)), Data: content}},
		}))
		objects[i] = tableDumpObject{Name: name, FixturePath: fixturePath, Size: int64(len(content))}
	}
	copier := &testConcurrentTableDumpObjectCopier{
		FileService: dst,
		data:        content,
		release:     make(chan struct{}),
	}
	resultCh := make(chan error, 1)
	var tracked atomic.Int32
	go func() {
		resultCh <- installTableDumpObjects(ctx, fixture, copier, objects, func(string) {
			tracked.Add(1)
		})
	}()
	require.Eventually(t, func() bool {
		return copier.maximum.Load() == fileservice.DefaultObjectCopyConcurrency
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-resultCh, context.Canceled)
	require.Positive(t, tracked.Load(), "ambiguous partial copies must be tracked for rollback")
}

func TestTableDumpRestoredExpressionsDoesNotMutateTarget(t *testing.T) {
	boundLiteral := func(value int64) *plan.Expr {
		return &plan.Expr{
			Typ: plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{
				Value: &plan.Literal_I64Val{I64Val: value},
			}},
		}
	}
	target := &plan.TableDef{Cols: []*plan.ColDef{{
		Name: "q", Typ: plan.Type{Id: int32(types.T_int64)},
		Default: &plan.Default{OriginString: "a / b", NullAbility: true, Expr: boundLiteral(4)},
	}}}
	source := sqlplan.DeepCopyTableDef(target, true)
	source.Cols[0].Default.Expr = boundLiteral(10)
	payload, digest, err := tableDumpBoundExpressions(source)
	require.NoError(t, err)
	restored, changed, err := tableDumpRestoredExpressions(target, payload, digest)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, int64(4), target.Cols[0].Default.Expr.GetLit().GetI64Val())
	require.Equal(t, int64(10), restored.Cols[0].Default.Expr.GetLit().GetI64Val())
	require.NotSame(t, target.Cols[0], restored.Cols[0])
}

func TestTableDumpRestoredExpressionsDeclarationMatrix(t *testing.T) {
	boundInt := func(value int64) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: value}},
		}}
	}
	boundBool := func(value bool) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: value}},
		}}
	}
	source := &plan.TableDef{Cols: []*plan.ColDef{
		{Name: "default_col", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{OriginString: "a + b", Expr: boundInt(10)}},
		// Old catalog metadata can carry an on-update expression even when current
		// SQL syntax would not accept this declaration.
		{Name: "update_col", Typ: plan.Type{Id: int32(types.T_int64)}, OnUpdate: &plan.OnUpdate{OriginString: "a + b", Expr: boundInt(11)}},
		{Name: "generated_col", Typ: plan.Type{Id: int32(types.T_int64)}, GeneratedCol: &plan.GeneratedCol{OriginString: "a + b", IsStored: true, Expr: boundInt(12)}},
	}, Checks: []*plan.CheckDef{{Name: "check_div", OriginSql: "a + b > 1", Check: boundBool(true)}}}
	target := proto.Clone(source).(*plan.TableDef)
	target.TblId = 123
	target.Cols[0].Default.Expr = boundInt(1)
	target.Cols[1].OnUpdate.Expr = boundInt(2)
	target.Cols[2].GeneratedCol.Expr = boundInt(3)
	target.Checks[0].Check = boundBool(false)
	before := proto.Clone(target)
	payload, digest, err := tableDumpBoundExpressions(source)
	require.NoError(t, err)
	restored, changed, err := tableDumpRestoredExpressions(target, payload, digest)
	require.NoError(t, err)
	require.True(t, changed)
	require.True(t, proto.Equal(before, target), "restoration must not mutate the target")
	require.Equal(t, target.TblId, restored.TblId)
	require.Equal(t, int64(10), restored.Cols[0].Default.Expr.GetLit().GetI64Val())
	require.Equal(t, int64(11), restored.Cols[1].OnUpdate.Expr.GetLit().GetI64Val())
	require.Equal(t, int64(12), restored.Cols[2].GeneratedCol.Expr.GetLit().GetI64Val())
	require.True(t, restored.Checks[0].Check.GetLit().GetBval())

	// A valid digest does not authorize restoring bindings into a different
	// declaration. Each mismatch must fail before changing catalog state.
	for _, tc := range []struct {
		name   string
		want   string
		change func(*plan.TableDef)
	}{
		{"default origin", "table dump default does not match target schema", func(def *plan.TableDef) { def.Cols[0].Default.OriginString = "a + (b + 1)" }},
		{"on-update origin", "table dump on-update expression does not match target schema", func(def *plan.TableDef) { def.Cols[1].OnUpdate.OriginString = "a + (b + 1)" }},
		{"generated storage", "table dump generated expression does not match target schema", func(def *plan.TableDef) { def.Cols[2].GeneratedCol.IsStored = false }},
		{"generated origin", "table dump generated expression does not match target schema", func(def *plan.TableDef) { def.Cols[2].GeneratedCol.OriginString = "a + (b + 1)" }},
		{"check origin", "table dump checks do not match target schema", func(def *plan.TableDef) { def.Checks[0].OriginSql = "a + b > 2" }},
		{"check name", "table dump checks do not match target schema", func(def *plan.TableDef) { def.Checks[0].Name = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mismatch := proto.Clone(target).(*plan.TableDef)
			tc.change(mismatch)
			unchanged := proto.Clone(mismatch)
			replacement, changed, err := tableDumpRestoredExpressions(mismatch, payload, digest)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, replacement)
			require.False(t, changed)
			require.True(t, proto.Equal(unchanged, mismatch))
		})
	}
}

func TestTableDumpBoundPayloadRejectsExpansionBeforeUnmarshal(t *testing.T) {
	var columns []byte
	for range 16_385 {
		columns = protowire.AppendTag(columns, 4, protowire.BytesType)
		columns = protowire.AppendBytes(columns, nil)
	}
	require.ErrorContains(t, preflightTableDumpBoundPayload(columns), "too many columns")
	producer := &plan.TableDef{Cols: make([]*plan.ColDef, 16_385)}
	for i := range producer.Cols {
		producer.Cols[i] = &plan.ColDef{}
	}
	_, _, err := tableDumpBoundExpressions(producer)
	require.ErrorContains(t, err, "too many columns")

	var expr []byte
	for range 65 {
		var function []byte
		function = protowire.AppendTag(function, 2, protowire.BytesType)
		function = protowire.AppendBytes(function, expr)
		expr = protowire.AppendTag(nil, 7, protowire.BytesType)
		expr = protowire.AppendBytes(expr, function)
	}
	declaration := protowire.AppendTag(nil, 1, protowire.BytesType)
	declaration = protowire.AppendBytes(declaration, expr)
	column := protowire.AppendTag(nil, 7, protowire.BytesType)
	column = protowire.AppendBytes(column, declaration)
	table := protowire.AppendTag(nil, 4, protowire.BytesType)
	table = protowire.AppendBytes(table, column)
	require.ErrorContains(t, preflightTableDumpBoundPayload(table), "nesting exceeds limit")
}

func TestTableDumpBoundPayloadRejectsMalformedWire(t *testing.T) {
	bytesField := func(number protowire.Number, value []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, number, protowire.BytesType), value)
	}
	target := &plan.TableDef{Cols: []*plan.ColDef{{
		Name: "q", Typ: plan.Type{Id: int32(types.T_int64)},
		Default: &plan.Default{OriginString: "1 / 2", Expr: &plan.Expr{
			Typ:  plan.Type{Id: int32(types.T_int64)},
			Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 0}}},
		}},
	}}}
	before := proto.Clone(target)
	payload, digest, err := tableDumpBoundExpressions(target)
	require.NoError(t, err)
	restored, changed, err := tableDumpRestoredExpressions(target, payload, digest)
	require.NoError(t, err)
	require.False(t, changed)
	require.True(t, proto.Equal(target, restored))

	for _, test := range []struct {
		name    string
		payload []byte
		message string
	}{
		{"invalid tag", []byte{0}, "invalid table dump expression wire data"},
		{"truncated bytes", []byte{0x22, 2, 1}, "invalid table dump expression wire data"},
		{"wrong nested wire type", []byte{0x20, 0}, "invalid table dump expression wire type"},
		{"unexpected catalog field", bytesField(1, nil), "unexpected table dump expression metadata"},
		{"truncated scalar", bytesField(4, []byte{0x08, 0x80}), "invalid table dump expression wire data"},
		{"unsupported expression 8", bytesField(4, bytesField(7, bytesField(1, bytesField(8, nil)))), "unsupported table dump expression kind"},
		{"unsupported expression 9", bytesField(4, bytesField(7, bytesField(1, bytesField(9, nil)))), "unsupported table dump expression kind"},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.ErrorContains(t, preflightTableDumpBoundPayload(test.payload), test.message)
			// A matching digest must not let invalid executable metadata reach
			// replacement preparation or mutate the existing catalog definition.
			sum := sha256.Sum256(test.payload)
			restored, changed, err := tableDumpRestoredExpressions(target, test.payload, fmt.Sprintf("%x", sum))
			require.ErrorContains(t, err, test.message)
			require.Nil(t, restored)
			require.False(t, changed)
			require.Equal(t, before, target)
		})
	}
}

func TestTableDumpBoundPayloadFieldAndCheckLimits(t *testing.T) {
	var checks []byte
	for range 16_384 {
		checks = protowire.AppendBytes(protowire.AppendTag(checks, 15, protowire.BytesType), nil)
	}
	require.NoError(t, preflightTableDumpBoundPayload(checks))
	checks = protowire.AppendBytes(protowire.AppendTag(checks, 15, protowire.BytesType), nil)
	require.ErrorContains(t, preflightTableDumpBoundPayload(checks), "too many checks")

	// Repeated scalar fields can expand decoder work without adding columns.
	// Count the enclosing column field as part of the same work budget.
	var column []byte
	for range 99_999 {
		column = protowire.AppendVarint(protowire.AppendTag(column, 1, protowire.VarintType), 0)
	}
	wrap := func() []byte {
		return protowire.AppendBytes(protowire.AppendTag(nil, 4, protowire.BytesType), column)
	}
	require.NoError(t, preflightTableDumpBoundPayload(wrap()))
	column = protowire.AppendVarint(protowire.AppendTag(column, 1, protowire.VarintType), 0)
	require.ErrorContains(t, preflightTableDumpBoundPayload(wrap()), "too many fields")
}

func TestTableDumpV1PowerSchemaFingerprint(t *testing.T) {
	column := func(name string, typ types.T, nullable bool) *plan.ColDef {
		return &plan.ColDef{Name: name, Typ: plan.Type{Id: int32(typ), NotNullable: !nullable},
			Default: &plan.Default{NullAbility: nullable}}
	}
	for _, tc := range []struct {
		name, sql, checkName, origin, hash string
		exponentColumn, dateColumn         bool
	}{
		{"fp", "create table fp (id int primary key, b double, p double, constraint ck_pow check (pow(b,p)>0))",
			"ck_pow", "pow(`b`, `p`) > 0", "a9121361cef78612eb171598e9ec72ebfc423b899c696f06254512980499d92a", true, false},
		{"mp", "create table mp (id int primary key, b double, check (power(b,0.5)>0))",
			"mp_chk_1", "power(`b`, 0.5) > 0", "9dac0a8d3fbcc08e0a42eb070a4e9e71fef211047905d27009c01ff842c06a31", false, false},
		{"stamp", "create table stamp (id int primary key, b double, d date, constraint ck check (power(b,0.5)>0))",
			"ck", "power(`b`, 0.5) > 0", "9242b7a90403698b8361dc5e262423f492ffe839d4025a293ad3aaeb6e2b0b7a", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The hashes came from official v4.2.9 full and metadata-only archives.
			// CHECK origins retain the function spelling authored in CREATE.
			id := column("id", types.T_int32, false)
			id.Primary = true
			def := &plan.TableDef{Name: tc.name, Createsql: tc.sql,
				DefaultCharset: uint32(types.CharsetUTF8),
				Cols:           []*plan.ColDef{id, column("b", types.T_float64, true)},
				Pkey:           &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				Checks:         []*plan.CheckDef{{Name: tc.checkName, OriginSql: tc.origin}}}
			if tc.exponentColumn {
				def.Cols = append(def.Cols, column("p", types.T_float64, true))
			}
			if tc.dateColumn {
				def.Cols = append(def.Cols, column("d", types.T_date, true))
			}
			manifest := &tableDumpManifest{Version: 1, SourceTable: tc.name, CreateSQL: tc.sql, SchemaHash: tc.hash}
			normal, err := tableSchemaHash(def)
			require.NoError(t, err)
			require.NotEqual(t, tc.hash, normal)
			hash, err := tableDumpReleasedSchemaHash(t.Context(), def, manifest, nil, "")
			require.NoError(t, err)
			require.Equal(t, tc.hash, hash)
			require.Equal(t, tc.checkName, def.Checks[0].Name)
			require.Equal(t, uint32(types.CharsetUTF8), def.DefaultCharset)

			for name, change := range map[string]func(*plan.TableDef){
				"changed check": func(def *plan.TableDef) {
					def.Checks[0].OriginSql = strings.Replace(def.Checks[0].OriginSql, "> ", ">= ", 1)
				},
				"changed type":            func(def *plan.TableDef) { def.Cols[1].Typ.Id = int32(types.T_float32) },
				"missing column metadata": func(def *plan.TableDef) { def.Cols[0].Default = nil },
				"missing CHECK declaration": func(def *plan.TableDef) {
					def.Createsql = "create table " + def.Name + " (id int primary key, b double)"
				},
				"missing CHECK metadata": func(def *plan.TableDef) { def.Checks[0] = nil },
				"explicit collation": func(def *plan.TableDef) {
					def.Createsql += " COLLATE=utf8mb4_general_ci"
				},
				"character column": func(def *plan.TableDef) {
					def.Cols = append(def.Cols, column("label", types.T_varchar, true))
				},
				"explicit check name": func(def *plan.TableDef) {
					def.Createsql = strings.Replace(def.Createsql, "constraint ck_pow ", "", 1)
					def.Createsql = strings.Replace(def.Createsql, "check (", "constraint user_name check (", 1)
					def.Checks[0].Name = "user_name"
				},
			} {
				t.Run(name, func(t *testing.T) {
					changed := proto.Clone(def).(*plan.TableDef)
					change(changed)
					hash, err := tableDumpReleasedSchemaHash(t.Context(), changed, manifest, nil, "")
					require.NoError(t, err)
					require.NotEqual(t, tc.hash, hash)
				})
			}
		})
	}
}

func TestTableDumpReleasedPowerBoundMainFingerprint(t *testing.T) {
	// The bound re-dump of v4.2.9 defconst keeps the released DDL hash in
	// the header and in both main relation fields.
	const sql = "create table defconst (id int primary key,g double default (power(2,3)))"
	const releasedHash = "86da098f1e929c4b5d09358fc0af8fe58e72ebba8910de47057724d81d520eac"
	def := &plan.TableDef{
		Name: "defconst", Createsql: sql, DefaultCharset: uint32(types.CharsetUTF8),
		Cols: []*plan.ColDef{
			{Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}, Default: &plan.Default{}},
			{Name: "g", Typ: plan.Type{Id: int32(types.T_float64), Scale: -1},
				Default: &plan.Default{NullAbility: true, OriginString: "(power(2, 3))",
					Expr: &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dval{Dval: 8}}}}}},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
	}
	manifest := tableDumpManifest{
		Version: tableDumpBoundFormatVersion, SourceTable: def.Name, CreateSQL: sql, SchemaHash: releasedHash,
		Relations: []tableDumpRelation{{Role: "main", SourceTable: def.Name, SchemaHash: releasedHash, LogicalSchemaHash: releasedHash}},
	}
	normal, err := tableSchemaHash(def)
	require.NoError(t, err)
	require.NotEqual(t, releasedHash, normal)
	candidate, err := tableDumpReleasedMainHash(t.Context(), def, &manifest, nil, "")
	require.NoError(t, err)
	require.Equal(t, releasedHash, candidate)
	for _, tc := range []struct {
		name string
		edit func(*tableDumpManifest, *plan.TableDef)
	}{
		{"different header", func(m *tableDumpManifest, _ *plan.TableDef) { m.SchemaHash = normal }},
		{"different main relation", func(m *tableDumpManifest, _ *plan.TableDef) { m.Relations[0].SourceTable = "other" }},
		{"different relation fingerprint", func(m *tableDumpManifest, _ *plan.TableDef) { m.Relations[0].SchemaHash = normal }},
		{"different logical fingerprint", func(m *tableDumpManifest, _ *plan.TableDef) { m.Relations[0].LogicalSchemaHash = normal }},
		{"missing logical fingerprint", func(m *tableDumpManifest, _ *plan.TableDef) { m.Relations[0].LogicalSchemaHash = "" }},
		{"explicit source collation", func(m *tableDumpManifest, _ *plan.TableDef) { m.CreateSQL += " COLLATE utf8mb4_general_ci" }},
		{"explicit target collation", func(_ *tableDumpManifest, d *plan.TableDef) { d.Createsql += " COLLATE utf8mb4_general_ci" }},
		{"different column type", func(_ *tableDumpManifest, d *plan.TableDef) { d.Cols[0].Typ.Id = int32(types.T_int64) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := manifest
			m.Relations = append([]tableDumpRelation(nil), manifest.Relations...)
			d := proto.Clone(def).(*plan.TableDef)
			tc.edit(&m, d)
			candidate, err := tableDumpReleasedMainHash(t.Context(), d, &m, nil, "")
			require.NoError(t, err)
			require.Empty(t, candidate)
		})
	}
}

func TestTableDumpV1CollationIndependentExpression(t *testing.T) {
	bind := func(name string, args ...*plan.Expr) *plan.Expr {
		t.Helper()
		expr, err := sqlplan.BindFuncExprImplByPlanExpr(t.Context(), name, args)
		require.NoError(t, err)
		return expr
	}
	decimal := types.New(types.T_decimal64, 2, 1)
	exponent := bind("cast", sqlplan.MakePlan2StringConstExprWithType("0.5"),
		&plan.Expr{Typ: decimal.PlanType(), Expr: &plan.Expr_T{T: &plan.TargetType{}}})
	base := &plan.Expr{Typ: types.T_float64.ToType().PlanType(),
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
	power := bind("pow", base, exponent)
	numericCheck := bind(">", power, sqlplan.MakePlan2Int32ConstExprWithType(0))
	text := sqlplan.MakePlan2StringConstExprWithType("A")
	textColumn := &plan.Expr{Typ: text.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
	textCheck := bind("=", textColumn, text)
	null := &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
	list := func(items ...*plan.Expr) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_List{List: &plan.ExprList{List: items}}}
	}
	for _, tc := range []struct {
		name string
		expr *plan.Expr
		safe bool
	}{
		{"decimal cast from a string token", exponent, true},
		{"ordinary numeric CHECK", numericCheck, true},
		{"native datetime comparison", bind("=", &plan.Expr{Typ: types.T_datetime.ToType().PlanType(),
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}, &plan.Expr{Typ: types.T_datetime.ToType().PlanType(),
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2}}}), true},
		{"string comparison", textCheck, false},
		{"NULL in numeric list", list(base, null), true},
		{"string in list", list(base, text), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.safe, tableDumpV1CollationIndependentExpression(tc.expr))
		})
	}
	def := &plan.TableDef{
		Cols:   []*plan.ColDef{{Name: "b", Typ: base.Typ}},
		Checks: []*plan.CheckDef{{Name: "c", Check: numericCheck}},
	}
	require.True(t, tableDumpV1CollationIndependent(def))
	def.Checks[0].Check = textCheck
	require.False(t, tableDumpV1CollationIndependent(def), "numeric columns do not make a string expression collation-independent")

	t.Run("generated-only schema fingerprint", func(t *testing.T) {
		// SQL and fingerprint are from the v4.2.9 gen_m metadata-only archive.
		const sql = "create table gen_m (id int primary key, b double, g double generated always as (pow(b,0.5)) stored)"
		const want = "b27065f0ec368fdabf2268edc9ab7da6a47b7b7da005f8d64addd9a94a902324"
		manifest := &tableDumpManifest{Version: 1, SourceTable: "gen_m", CreateSQL: sql, SchemaHash: want}
		target := &plan.TableDef{
			Name: "gen_m", Createsql: sql, DefaultCharset: uint32(types.CharsetUTF8),
			Cols: []*plan.ColDef{
				{Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}, Default: &plan.Default{}},
				{Name: "b", Typ: base.Typ, Default: &plan.Default{NullAbility: true}},
				{Name: "g", Typ: base.Typ, Default: &plan.Default{NullAbility: true},
					GeneratedCol: &plan.GeneratedCol{Expr: power, OriginString: "pow(b, 0.5)", IsStored: true}},
			},
		}
		hash, err := tableDumpReleasedSchemaHash(t.Context(), target, manifest, nil, "")
		require.NoError(t, err)
		require.Equal(t, want, hash, "a numeric table with only a generated POW owner can match the released hash")
		require.Equal(t, uint32(types.CharsetUTF8), target.DefaultCharset)
		target.Cols[2].GeneratedCol.IsStored = false
		hash, err = tableDumpReleasedSchemaHash(t.Context(), target, manifest, nil, "")
		require.NoError(t, err)
		require.NotEqual(t, want, hash, "changing STORED to VIRTUAL changes the fingerprint")
	})
}

func TestTableDumpRestoreReleasedAnonymousPowerCheck(t *testing.T) {
	// The upgraded archive contains the original release's auto-generated
	// CHECK name and complete bound tree. The fresh target keeps its own name.
	const sql = "create table ac(id int primary key,b double, check (power(b,0.5)>0))"
	const expectedHash = "9dac0a8d3fbcc08e0a42eb070a4e9e71fef211047905d27009c01ff842c06a31"
	const digest = "2178407bdd62005696361478374e4b3ed307051e5408364d52c588a0672a1637"
	payload, err := base64.StdEncoding.DecodeString("Ih0SAmlkKhUIFhABICAo////////////ATICYWM6ACIaEgFiKhEIHyj///////////8BMgJhYzoCGAEiGhIKX19tb19yb3dpZBgBKggIZRABMgJhYzoAevcBCgpfX21vX2Noa18xEtMBCgIICjrMAQoJIICAgIAgQgE+Eo8BCgIIHzqIAQoOIICAgIDQEkIFcG93ZXISEwoNCB8o////////////ASoCEAESYQoGCB8QASgBOlcKDSCAgICA0AJCBGNhc3QSOgoICCAQASACKAE6LgoNIICAgIDQAkIEY2FzdBIPCgYIPRABIAMSBVoDMC41EgwKCAggEAEgAigBWgASCgoGCB8QASgBWgASLQoECB8QATolCg0ggICAgNACQgRjYXN0EgoKBAgXEAESAigAEggKBAgfEAFaABoTcG93ZXIoYGJgLCAwLjUpID4gMA==")
	require.NoError(t, err)
	var source plan.TableDef
	require.NoError(t, source.Unmarshal(payload))
	require.Equal(t, "__mo_chk_1", source.Checks[0].Name)

	target := proto.Clone(&source).(*plan.TableDef)
	target.Name, target.Createsql = "ac", sql
	target.DefaultCharset = uint32(types.CharsetUTF8)
	target.Cols[0].Primary = true
	target.Pkey = &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}
	target.Checks[0].Name = "ac_chk_1"
	target.Checks[0].Check = sqlplan.MakePlan2Int32ConstExprWithType(0)

	manifest := tableDumpManifest{
		Version: tableDumpBoundFormatVersion, SourceTable: "ac", SourceDatabase: "r33147", CreateSQL: sql, SchemaHash: expectedHash,
		Relations: []tableDumpRelation{{Role: "main", SourceTable: "ac", SchemaHash: expectedHash, LogicalSchemaHash: expectedHash}},
	}
	aliases := make(map[string]string)
	hash, err := tableDumpReleasedMainHash(t.Context(), target, &manifest, aliases, "")
	require.NoError(t, err)
	require.Equal(t, expectedHash, hash)
	require.Equal(t, map[string]string{"ac_chk_1": "__mo_chk_1"}, aliases)
	restored, changed, err := tableDumpRestoredExpressionsWithCheckAliases(target, payload, digest, aliases, false)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, "ac_chk_1", restored.Checks[0].Name)
	require.True(t, proto.Equal(source.Checks[0].Check, restored.Checks[0].Check))
	ctx := sqlplan.NewMockCompilerContext(true, newPlanTestProcess(t))
	releasedPower, err := sqlplan.ProveTableDumpReleasedPower(ctx, target, restored)
	require.NoError(t, err)
	require.True(t, releasedPower)
	_, _, err = tableDumpRestoredExpressionsWithCheckAliases(target, payload, digest, nil, false)
	require.ErrorContains(t, err, "checks do not match target schema")

	show := proto.Clone(target).(*plan.TableDef)
	column := show.Cols[1]
	column.Default = &plan.Default{NullAbility: true, OriginString: "null", Expr: &plan.Expr{Typ: column.Typ,
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}}
	_, _, err = tableDumpRestoredExpressionsWithCheckAliases(show, payload, digest, aliases, false)
	require.ErrorContains(t, err, "default does not match target schema")
	restored, changed, err = tableDumpRestoredExpressionsWithCheckAliases(show, payload, digest, aliases, true)
	require.NoError(t, err)
	require.True(t, changed)
	require.True(t, proto.Equal(column.Default, restored.Cols[1].Default))

	t.Run("rendered generated target name", func(t *testing.T) {
		dst := proto.Clone(target).(*plan.TableDef)
		dst.Checks[0].Name = "ac_chk_3"
		dst.Createsql = strings.Replace(sql, "check (", "constraint ac_chk_3 check (", 1)
		hash, err := tableDumpReleasedMainHash(t.Context(), dst, &manifest, nil, "")
		require.NoError(t, err)
		require.Empty(t, hash, "an explicit generated-looking symbol cannot stand in for an anonymous CHECK")

		dst.Checks[0].GeneratedNameOrdinal = 3
		aliases := make(map[string]string)
		hash, err = tableDumpReleasedMainHash(t.Context(), dst, &manifest, aliases, "")
		require.NoError(t, err)
		require.Equal(t, expectedHash, hash)
		require.Equal(t, map[string]string{"ac_chk_3": "__mo_chk_1"}, aliases)
		restored, _, err := tableDumpRestoredExpressionsWithCheckAliases(dst, payload, digest, aliases, false)
		require.NoError(t, err)
		require.Equal(t, uint32(3), restored.Checks[0].GeneratedNameOrdinal)
		require.Equal(t, "ac_chk_3", restored.Checks[0].Name)
	})

	t.Run("LIKE skeleton without CHECK text", func(t *testing.T) {
		dst := proto.Clone(target).(*plan.TableDef)
		dst.Createsql = "create table ac(id int primary key,b double) collate=utf8mb4_general_ci"
		hash, err := tableDumpReleasedMainHash(t.Context(), dst, &manifest, nil, "")
		require.NoError(t, err)
		require.Empty(t, hash)

		dst.Checks[0].GeneratedNameOrdinal = 1
		hash, err = tableDumpReleasedMainHash(t.Context(), dst, &manifest, nil, "")
		require.NoError(t, err)
		require.Equal(t, expectedHash, hash)

		dst.Name = "renamed"
		dst.Checks[0].Name = "renamed_chk_1"
		hash, err = tableDumpReleasedMainHash(t.Context(), dst, &manifest, nil, "")
		require.NoError(t, err)
		require.Equal(t, expectedHash, hash)
	})

	for _, owner := range []string{"source", "target"} {
		t.Run("explicit "+owner+" name", func(t *testing.T) {
			explicit := strings.Replace(sql, "check (", "constraint __mo_chk_1 check (", 1)
			edited := manifest
			dst := proto.Clone(target).(*plan.TableDef)
			if owner == "source" {
				edited.CreateSQL = explicit
			} else {
				dst.Createsql = explicit
			}
			aliases := make(map[string]string)
			hash, err := tableDumpReleasedMainHash(t.Context(), dst, &edited, aliases, "")
			require.NoError(t, err)
			require.Empty(t, hash)
			require.Empty(t, aliases)
		})
	}
}

func TestTableDumpReleasedPowerNonTextAndCopyFingerprints(t *testing.T) {
	for _, tc := range []struct {
		table, sourceSQL, targetDDL, hash string
		column                            *plan.ColDef
	}{
		{"uid", "create table uid(id int primary key,b double,u uuid, constraint ck check(power(b,0.5)>0))", "create table uid(id int primary key,b double,u uuid, constraint ck check(power(b,0.5)>0))",
			"9712e89c19b201c827d6c04df4dceff632b4b64147e5baeee2846169b127a735", &plan.ColDef{Name: "u", Typ: plan.Type{Id: int32(types.T_uuid)}}},
		{"octets", "create table octets(id int primary key,b double,v varbinary(16), constraint ck check(power(b,0.5)>0))", "create table octets(id int primary key,b double,v varbinary(16), constraint ck check(power(b,0.5)>0))",
			"6c54a9034cb82b8a2e462b91e71f86b69c32d9ed63ac2e40e8b0003721ee2a65", &plan.ColDef{Name: "v", Typ: plan.Type{Id: int32(types.T_varbinary), Width: 16, Charset: uint32(types.CharsetBinary)}}},
		{"ckalt", "CREATE TABLE `r33147`.`ckalt_copy_01a2174a-abc9-7be1-b0fd-9068f52cf709` (\n  `id` int NOT NULL,\n  `b` double DEFAULT NULL,\n  `other` int DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  CONSTRAINT `ck` CHECK (power(`b`, 0.5) > 0)\n)", "create table ckalt(id int primary key,b double,other int, constraint ck check(power(b,0.5)>0))",
			"3428c1496e76706187820a918daba346769e7a949030a54ac2abb445398a845e", &plan.ColDef{Name: "other", Typ: plan.Type{Id: int32(types.T_int32)}}},
	} {
		t.Run(tc.table, func(t *testing.T) {
			tc.column.Default = &plan.Default{NullAbility: true}
			def := &plan.TableDef{
				Name: tc.table, DbName: "target", Createsql: tc.targetDDL, DefaultCharset: uint32(types.CharsetUTF8),
				Cols: []*plan.ColDef{
					{Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}, Default: &plan.Default{}},
					{Name: "b", Typ: plan.Type{Id: int32(types.T_float64), Scale: -1}, Default: &plan.Default{NullAbility: true}},
					tc.column,
				},
				Pkey:   &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				Checks: []*plan.CheckDef{{Name: "ck", OriginSql: "power(`b`, 0.5) > 0"}},
			}
			for _, version := range []int{tableDumpFormatVersion, tableDumpBoundFormatVersion} {
				manifest := &tableDumpManifest{
					Version: version, SourceTable: tc.table, SourceDatabase: "r33147", CreateSQL: tc.sourceSQL, SchemaHash: tc.hash,
					Relations: []tableDumpRelation{{Role: "main", SourceTable: tc.table, SchemaHash: tc.hash, LogicalSchemaHash: tc.hash}},
				}
				hash, err := tableDumpReleasedMainHash(t.Context(), def, manifest, nil, "")
				require.NoError(t, err)
				require.Equal(t, tc.hash, hash)
				changed := proto.Clone(def).(*plan.TableDef)
				changed.Cols[2].Typ = plan.Type{Id: int32(types.T_varchar), Width: 16, Charset: uint32(types.CharsetUTF8)}
				hash, err = tableDumpReleasedMainHash(t.Context(), changed, manifest, nil, "")
				require.NoError(t, err)
				require.Empty(t, hash)
			}
		})
	}
}

func TestTableDumpReleasedPowerRenamedAndNativeColumns(t *testing.T) {
	for _, tc := range []struct {
		name, check, source, target, hash string
		column                            *plan.ColDef
	}{
		{"ren", "ck_ren", "create table orig_case6 (id int primary key,b double,constraint ck_ren check(pow(b,0.5)>0))", "create table ren (id int primary key,b double,constraint ck_ren check(pow(b,0.5)>0))",
			"4aa9c871feb4d13e3dc2003e0b208e16baf4003a84d5f0652d70bd4c25e9991f", nil},
		{"js", "ck_js", "create table js (id int primary key,b double,j json,constraint ck_js check(pow(b,0.5)>0))", "create table js (id int primary key,b double,j json,constraint ck_js check(pow(b,0.5)>0))", "99576b48cc9126c30baec2df826c11db0503e46fc3131896f1f4aea346125341",
			&plan.ColDef{Name: "j", Typ: plan.Type{Id: int32(types.T_json)}}},
		{"vf", "ck_vf", "create table vf (id int primary key,b double,v vecf32(3),constraint ck_vf check(pow(b,0.5)>0))", "create table vf (id int primary key,b double,v vecf32(3),constraint ck_vf check(pow(b,0.5)>0))", "7af90d6fb855727c827b620a0b8e67c2e9ba42b47dfbb1ca45d43715b1979d9c",
			&plan.ColDef{Name: "v", Typ: plan.Type{Id: int32(types.T_array_float32), Width: 3}}},
		{"vd", "ck_vd", "create table vd (id int primary key,b double,v vecf64(2),constraint ck_vd check(pow(b,0.5)>0))", "create table vd (id int primary key,b double,v vecf64(2),constraint ck_vd check(pow(b,0.5)>0))", "67d763f51b7b848221b361f5eff8b6d425b0058b9e52488ab1448b28f7325ebe",
			&plan.ColDef{Name: "v", Typ: plan.Type{Id: int32(types.T_array_float64), Width: 2}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := &plan.TableDef{
				Name: tc.name, DbName: "target", Createsql: tc.target, DefaultCharset: uint32(types.CharsetUTF8),
				Cols: []*plan.ColDef{
					{Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}, Default: &plan.Default{}},
					{Name: "b", Typ: plan.Type{Id: int32(types.T_float64), Scale: -1}, Default: &plan.Default{NullAbility: true}},
				},
				Pkey:   &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
				Checks: []*plan.CheckDef{{Name: tc.check, OriginSql: "pow(`b`, 0.5) > 0"}},
			}
			if tc.column != nil {
				tc.column.Default = &plan.Default{NullAbility: true}
				target.Cols = append(target.Cols, tc.column)
			}
			for _, version := range []int{tableDumpFormatVersion, tableDumpBoundFormatVersion} {
				main := tableDumpRelation{Role: "main", SourceTable: tc.name, SchemaHash: tc.hash}
				if version == tableDumpBoundFormatVersion {
					main.LogicalSchemaHash = tc.hash
				}
				manifest := &tableDumpManifest{Version: version, SourceTable: tc.name, SourceDatabase: "case6",
					CreateSQL: tc.source, SchemaHash: tc.hash, Relations: []tableDumpRelation{main}}
				hash, err := tableDumpReleasedMainHash(t.Context(), target, manifest, nil, "")
				require.NoError(t, err)
				require.Equal(t, tc.hash, hash)

				changed := proto.Clone(target).(*plan.TableDef)
				changed.Checks[0].OriginSql = "pow(`b`, 0.5) >= 0"
				hash, err = tableDumpReleasedMainHash(t.Context(), changed, manifest, nil, "")
				require.NoError(t, err)
				require.Empty(t, hash)
				if tc.column == nil {
					for _, wrong := range []string{
						strings.Replace(tc.source, "orig_case6", "otherdb.orig_case6", 1),
						strings.Replace(tc.source, "orig_case6", "`ren_copy_01a2174a-abc9-4be1-b0fd-9068f52cf709`", 1),
						strings.Replace(tc.source, "b double", "b float", 1),
					} {
						manifest.CreateSQL = wrong
						hash, err = tableDumpReleasedMainHash(t.Context(), target, manifest, nil, "")
						require.NoError(t, err)
						require.Empty(t, hash, "invalid renamed source declaration %s", wrong)
					}
					manifest.CreateSQL = strings.Replace(tc.source, "orig_case6", "sales_copy_log", 1)
					hash, err = tableDumpReleasedMainHash(t.Context(), target, manifest, nil, "")
					require.NoError(t, err)
					require.Equal(t, tc.hash, hash)
					manifest.CreateSQL = tc.source
					show := proto.Clone(target).(*plan.TableDef)
					show.Createsql = "CREATE TABLE `ren` (`id` int NOT NULL, `b` double DEFAULT NULL, PRIMARY KEY (`id`), CONSTRAINT `ck_ren` CHECK (pow(`b`, 0.5) > 0))"
					hash, err = tableDumpReleasedMainHash(t.Context(), show, manifest, nil, "")
					require.NoError(t, err)
					require.Equal(t, tc.hash, hash)
					manifest.CreateSQL = strings.Replace(tc.source, "pow(b,", "pow('b',", 1)
					hash, err = tableDumpReleasedMainHash(t.Context(), show, manifest, nil, "")
					require.NoError(t, err)
					require.Empty(t, hash, "a string argument is not the bound column")
				} else {
					changed.Checks[0].OriginSql = target.Checks[0].OriginSql
					changed.Checks[0].Check = &plan.Expr{Typ: tc.column.Typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2}}}
					require.False(t, tableDumpV1CollationIndependent(changed), "the type is allowed only without expression use")

					show := proto.Clone(target).(*plan.TableDef)
					show.Createsql = strings.Replace(show.Createsql, ",constraint", " DEFAULT NULL,constraint", 1)
					column := show.Cols[2]
					column.Default = &plan.Default{NullAbility: true, OriginString: "NULL",
						Expr: &plan.Expr{Typ: column.Typ, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}}
					hash, err = tableDumpReleasedMainHash(t.Context(), show, manifest, nil, "")
					require.NoError(t, err)
					require.Equal(t, tc.hash, hash, "an explicit native NULL has no sorting dependency")

					column.Default.Expr.GetLit().Src = sqlplan.MakePlan2StringConstExprWithType("converted")
					require.False(t, tableDumpV1CollationIndependent(show), "a folded source is still relevant")
					column.Default.Expr.GetLit().Src = nil
					column.Default.OriginString = "cast('converted' as json)"
					require.False(t, tableDumpV1CollationIndependent(show), "the SQL origin must be NULL itself")
				}
			}
		})
	}
}

func TestTableDumpReleasedPowerPackedIndexFingerprints(t *testing.T) {
	// Types and digests are from the official v4.2.9 index and the
	// upgraded/fresh indexes for the same KEY k_b(b) declaration.
	const targetName = "__mo_index_secondary_01a218bd-a340-7b1f-95d8-ce1d08f0d0f8"
	const releasedName = "__mo_index_secondary_01a21884-98ef-7d67-81b4-cb523d17accc"
	index := &plan.TableDef{Name: targetName, TableType: catalog.SystemIndexRel,
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName, Names: []string{catalog.IndexTableIndexColName}}}
	for _, column := range []struct {
		name, typeBytes string
	}{
		{catalog.IndexTableIndexColName, "003D000100000000000000300001FFFE00000000"},
		{catalog.IndexTablePrimaryColName, "0016000000000000000000080000004000000001"},
		{catalog.Row_ID, "0065000000000000000000300000000000000000"},
	} {
		data, err := hex.DecodeString(column.typeBytes)
		require.NoError(t, err)
		var typ types.Type
		require.NoError(t, typ.Unmarshal(data))
		col := &plan.ColDef{Name: column.name, Typ: typ.PlanType(), Default: &plan.Default{},
			Primary: column.name == catalog.IndexTableIndexColName, Hidden: column.name == catalog.Row_ID}
		col.Typ.NotNullable = true
		index.Cols = append(index.Cols, col)
	}
	master := &plan.TableDef{
		Cols:    []*plan.ColDef{{Name: "id", Typ: index.Cols[1].Typ}, {Name: "b", Typ: plan.Type{Id: int32(types.T_float64), Scale: -1}}},
		Pkey:    &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*plan.IndexDef{{IndexName: "k_b", IndexTableName: index.Name, Parts: []string{"b", catalog.CreateAlias("id")}}},
	}
	fresh := tableDumpRelation{Role: "index", IndexName: "k_b", SourceTable: targetName,
		SchemaHash:        "b523ede81af4cec0718a2935ca7894c9b95123510af5ab93e0a2d96025c60612",
		LogicalSchemaHash: "07df512a4b9282b355ca21dba69d1b503a89c9f38a3e55cc573d176bd98eedd7"}
	physical, err := tableSchemaHash(index)
	require.NoError(t, err)
	require.Equal(t, fresh.SchemaHash, physical)
	logical, err := tableLogicalSchemaHashWithResolver(t.Context(), index, nil)
	require.NoError(t, err)
	require.Equal(t, fresh.LogicalSchemaHash, logical)

	v1 := tableDumpRelation{Role: "index", IndexName: "k_b", SourceTable: releasedName,
		SchemaHash: "cc4b228fb63d97cae51f5628c4a3c08c6fe9c2a72ac24e710107597fc834208e"}
	v3 := tableDumpRelation{Role: "index", IndexName: "k_b", SourceTable: releasedName,
		SchemaHash:        "851c1a3832f3c1d9f5c965f3fd90ad9fbe7911da93bb4b5c52f30efd04e76966",
		LogicalSchemaHash: "e02dab002d27faa1c8316b60a7d5de7335150b1ade69d3ed3d3105294bd2b822"}
	for _, tc := range []struct {
		version  int
		relation tableDumpRelation
	}{
		{tableDumpFormatVersion, v1},
		{tableDumpFormatVersion, v3},
		{tableDumpBoundFormatVersion, v3},
	} {
		match, err := tableDumpReleasedIndexSchemaMatches(t.Context(), master, index, fresh, tc.relation, tc.version)
		require.NoError(t, err)
		require.True(t, match, "complete released index schema for v%d", tc.version)
		require.False(t, tableDumpRelationSchemaMatches(fresh, tc.relation), "this is not a normal match")
	}

	for _, tc := range []struct {
		name string
		edit func(*plan.TableDef, *plan.TableDef, *tableDumpRelation)
	}{
		{"incorrect physical hash", func(_, _ *plan.TableDef, dump *tableDumpRelation) { dump.SchemaHash = fresh.SchemaHash }},
		{"incorrect logical hash", func(_, _ *plan.TableDef, dump *tableDumpRelation) { dump.LogicalSchemaHash = "wrong" }},
		{"current logical and released physical", func(_, _ *plan.TableDef, dump *tableDumpRelation) { dump.LogicalSchemaHash = fresh.LogicalSchemaHash }},
		{"not the released hidden index name", func(_, _ *plan.TableDef, dump *tableDumpRelation) { dump.SourceTable = "user_table" }},
		{"different native key width", func(_, def *plan.TableDef, _ *tableDumpRelation) { def.Cols[0].Typ.Width-- }},
		{"text key cannot prove equivalent tuple bytes", func(m, _ *plan.TableDef, _ *tableDumpRelation) { m.Cols[1].Typ.Id = int32(types.T_varchar) }},
		{"different primary key layout", func(_, def *plan.TableDef, _ *tableDumpRelation) {
			def.Pkey.PkeyColName = catalog.IndexTablePrimaryColName
		}},
		{"different algorithm", func(m, _ *plan.TableDef, _ *tableDumpRelation) { m.Indexes[0].IndexAlgo = "rtree" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, d, dump := proto.Clone(master).(*plan.TableDef), proto.Clone(index).(*plan.TableDef), v3
			tc.edit(m, d, &dump)
			match, err := tableDumpReleasedIndexSchemaMatches(t.Context(), m, d, fresh, dump, tableDumpBoundFormatVersion)
			require.NoError(t, err)
			require.False(t, match)
		})
	}
	currentEquivalent := fresh
	currentEquivalent.SchemaHash = "another-modern-physical-representation"
	match, err := tableDumpReleasedIndexSchemaMatches(t.Context(), master, index, fresh, currentEquivalent, tableDumpBoundFormatVersion)
	require.NoError(t, err)
	require.True(t, match, "a genuinely current logical match does not require equal raw metadata")

	t.Run("explicit and implicit allocators stay out of the carrier", func(t *testing.T) {
		for _, tc := range []struct {
			implicit                   bool
			releasedName, raw, logical string
		}{
			{false, "__mo_index_secondary_01a218c7-76fc-7df0-aa10-96547196a95a", "851c1a3832f3c1d9f5c965f3fd90ad9fbe7911da93bb4b5c52f30efd04e76966", "e02dab002d27faa1c8316b60a7d5de7335150b1ade69d3ed3d3105294bd2b822"},
			{true, "__mo_index_secondary_01a218c7-fcec-76d3-afcf-0e42c95e0aa6", "4c756b6bd500f7255c396e06f83e7657f7ed656856e2600a6f2549b3d6e8b158", "2f169f2666d4c5d87602dbfa43d6cff2ad51e0dbba4ec09f3245f4aa7c5ab26b"},
		} {
			m, d := proto.Clone(master).(*plan.TableDef), proto.Clone(index).(*plan.TableDef)
			m.Cols[0].Typ.AutoIncr = true
			if tc.implicit {
				m.Cols[0].Name, m.Cols[0].Hidden = catalog.FakePrimaryKeyColName, true
				m.Cols[0].Typ.Id, m.Cols[0].Typ.Width, m.Cols[0].Typ.Scale = int32(types.T_uint64), 0, 0
				m.Pkey.PkeyColName, m.Pkey.Names = m.Cols[0].Name, []string{m.Cols[0].Name}
				m.Indexes[0].Parts[1] = catalog.CreateAlias(m.Cols[0].Name)
				d.Cols[1].Typ = m.Cols[0].Typ
				d.Cols[1].Typ.AutoIncr = false
			}
			dump := tableDumpRelation{Role: "index", IndexName: "k_b", SourceTable: tc.releasedName,
				SchemaHash: tc.raw, LogicalSchemaHash: tc.logical}
			match, err := tableDumpReleasedIndexSchemaMatches(t.Context(), m, d, fresh, dump, tableDumpBoundFormatVersion)
			require.NoError(t, err)
			require.True(t, match)
			d.Cols[1].Typ.AutoIncr = true
			match, err = tableDumpReleasedIndexSchemaMatches(t.Context(), m, d, fresh, dump, tableDumpBoundFormatVersion)
			require.NoError(t, err)
			require.False(t, match, "the carrier cannot own the allocator")
		}
	})

	t.Run("composite key carrier", func(t *testing.T) {
		m, d := proto.Clone(master).(*plan.TableDef), proto.Clone(index).(*plan.TableDef)
		m.Pkey.PkeyColName, m.Pkey.Names = catalog.CPrimaryKeyColName, []string{"id", "j"}
		m.Cols = append(m.Cols, &plan.ColDef{Name: "j", Typ: m.Cols[0].Typ},
			&plan.ColDef{Name: catalog.CPrimaryKeyColName, Hidden: true, Typ: d.Cols[0].Typ})
		m.Indexes[0].Parts[1] = catalog.CreateAlias(catalog.CPrimaryKeyColName)
		d.Cols[1].Typ = d.Cols[0].Typ
		for _, tc := range []struct {
			version      int
			raw, logical string
		}{
			{tableDumpFormatVersion, "5933a5c55cab5179cd4d71e8cdc0900e3800c326a9a128b180755a45c9ce5b13", ""},
			{tableDumpBoundFormatVersion, "dba7f04135417ad69029e2afc2059cd48e15d85cd1f9938f3426eb62fe5c4d5e", "4df06598b88127b123c600875866c9d572102e3e0ce4e3e5de2eab2676e74c76"},
		} {
			dump := tableDumpRelation{Role: "index", IndexName: "k_b", SourceTable: "__mo_index_secondary_01a218c9-0324-7817-af11-2bda2ee904d5",
				SchemaHash: tc.raw, LogicalSchemaHash: tc.logical}
			match, err := tableDumpReleasedIndexSchemaMatches(t.Context(), m, d, fresh, dump, tc.version)
			require.NoError(t, err)
			require.True(t, match)
		}
	})

}

func TestTableDumpRenamedCheckWithReleasedCollation(t *testing.T) {
	// Fingerprint from a v4.2.9 table re-dumped after an in-place rename.
	const fingerprint = "e8c4067807fba556a949552cd64999025740f4b81e9b418502a87ee5aad69e06"
	const ddl = "create table renamed(id int not null, n int, primary key(id), constraint __mo_chk_1 check(n > 0))"
	def := &plan.TableDef{
		Name: "copy", Createsql: strings.Replace(ddl, "renamed", "copy", 1), DefaultCharset: uint32(types.CharsetUTF8),
		Cols: []*plan.ColDef{
			{Name: "id", Primary: true, Typ: plan.Type{Id: int32(types.T_int32), NotNullable: true}, Default: &plan.Default{}},
			{Name: "n", Typ: plan.Type{Id: int32(types.T_int32)}, Default: &plan.Default{NullAbility: true}},
		},
		Pkey:   &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Checks: []*plan.CheckDef{{Name: "copy_chk_1", GeneratedNameOrdinal: 1, OriginSql: "`n` > 0"}},
	}
	manifest := tableDumpManifest{
		Version: tableDumpFormatVersion, SourceTable: "renamed", CreateSQL: ddl,
		CheckOrdinals: sqlplan.TableDumpCheckOrdinals{1}, SchemaHash: fingerprint,
		Relations: []tableDumpRelation{{Role: "main", SourceTable: "renamed", SchemaHash: fingerprint, LogicalSchemaHash: fingerprint}},
	}
	match := func(target *plan.TableDef, m *tableDumpManifest) tableDumpSchemaMatch {
		hash, err := tableSchemaHash(target)
		require.NoError(t, err)
		got, err := matchTableDumpMainSchema(t.Context(), target, m, hash, "")
		require.NoError(t, err)
		return got
	}
	got := match(def, &manifest)
	require.Equal(t, fingerprint, got.hash)
	require.Equal(t, "__mo_chk_1", got.checkAliases["copy_chk_1"])
	require.True(t, got.released)
	require.Equal(t, "copy_chk_1", def.Checks[0].Name)

	rendered := proto.Clone(def).(*plan.TableDef)
	rendered.Createsql = strings.Replace(def.Createsql, "__mo_chk_1", "copy_chk_1", 1)
	got = match(rendered, &manifest)
	require.Equal(t, fingerprint, got.hash)
	require.Equal(t, "__mo_chk_1", got.checkAliases["copy_chk_1"])
	require.True(t, got.released)

	explicit := manifest
	explicit.CheckOrdinals = nil
	require.Empty(t, match(def, &explicit).hash)
	changed := proto.Clone(def).(*plan.TableDef)
	changed.Checks[0].OriginSql = "`n` >= 0"
	require.Empty(t, match(changed, &manifest).hash)
	manifest.Relations[0].LogicalSchemaHash = "different"
	require.Empty(t, match(def, &manifest).hash)
}

func TestTableDumpReleasedRenamedAnonymousShow(t *testing.T) {
	// Release RENAME retained the original anonymous CHECK before the KEY.
	// The published SHOW CREATE names the CHECK and prints it after the KEY.
	const source = "create table old_anix(id int,j int,b double,primary key(id), check(pow(b,0.5)>0),key k_b(b))"
	const show = "CREATE TABLE `anix` (`id` int NOT NULL, `j` int DEFAULT NULL, `b` double DEFAULT NULL, PRIMARY KEY (`id`), KEY `k_b` (`b`), CONSTRAINT `__mo_chk_1` CHECK (pow(`b`, 0.5) > 0))"
	const hash = "29189fec0dd23d182d3a6d167e9cfab1d475e75ce0eed04bc45e721a00a9f02e"
	const digest = "136af0aeb87c4bf65880ffe711b4048afbcf61cc3f17749ff1a9969b7e5b8c98"
	payload, err := base64.StdEncoding.DecodeString("Ih8SAmlkKhcIFhABICAo////////////ATIEYW5peDoAIh4SAWoqFQgWICAo////////////ATIEYW5peDoCGAEiHBIBYioTCB8o////////////ATIEYW5peDoCGAEiHBIKX19tb19yb3dpZBgBKgoIZRABMgRhbml4OgB69QEKCl9fbW9fY2hrXzES0wEKAggKOswBCgkggICAgCBCAT4SjwEKAggfOogBCg4ggICAgNASQgVwb3dlchITCg0IHyj///////////8BKgIQAhJhCgYIHxABKAE6VwoNIICAgIDQAkIEY2FzdBI6CggIIBABIAIoATouCg0ggICAgNACQgRjYXN0Eg8KBgg9EAEgAxIFWgMwLjUSDAoICCAQASACKAFaABIKCgYIHxABKAFaABItCgQIHxABOiUKDSCAgICA0AJCBGNhc3QSCgoECBcQARICKAASCAoECB8QAVoAGhFwb3coYGJgLCAwLjUpID4gMA==")
	require.NoError(t, err)
	var archived plan.TableDef
	require.NoError(t, archived.Unmarshal(payload))
	target := proto.Clone(&archived).(*plan.TableDef)
	target.Name, target.Createsql, target.DefaultCharset = "anix", show, uint32(types.CharsetUTF8)
	target.Cols[0].Primary = true
	target.Pkey = &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}
	target.Indexes = []*plan.IndexDef{{IndexName: "k_b", Parts: []string{"b", catalog.CreateAlias("id")}}}
	target.Checks[0].Check = sqlplan.MakePlan2Int32ConstExprWithType(0)

	for _, version := range []int{tableDumpFormatVersion, tableDumpBoundFormatVersion} {
		main := tableDumpRelation{Role: "main", SourceTable: target.Name, SchemaHash: hash}
		if version == tableDumpBoundFormatVersion {
			main.LogicalSchemaHash = hash
		}
		manifest := &tableDumpManifest{Version: version, CreateSQL: source, SourceTable: target.Name, SourceDatabase: "s_anix",
			SchemaHash: hash, Relations: []tableDumpRelation{main}}
		matched, err := tableDumpReleasedMainHash(t.Context(), target, manifest, nil, "")
		require.NoError(t, err)
		require.Equal(t, hash, matched)
		if version == tableDumpBoundFormatVersion {
			restored, changed, err := tableDumpRestoredExpressionsWithCheckAliases(target, payload, digest, nil, true)
			require.NoError(t, err)
			require.True(t, changed)
			require.Equal(t, "__mo_chk_1", restored.Checks[0].Name)
			require.True(t, proto.Equal(archived.Checks[0].Check, restored.Checks[0].Check))
		}
		for _, wrong := range []struct {
			name, source, target, catalogName string
		}{
			{"different catalog name", source, show, "anix_chk_1"},
			{"wrong ordinal", source, strings.ReplaceAll(show, "__mo_chk_1", "__mo_chk_2"), "__mo_chk_2"},
			{"different declaration", source, strings.ReplaceAll(show, "> 0", ">= 0"), "__mo_chk_1"},
			{"different source name", strings.ReplaceAll(source, "check(", "constraint user_check check("), show, "__mo_chk_1"},
			{"different source literal", strings.ReplaceAll(source, "pow(b,", "pow('b',"), show, "__mo_chk_1"},
		} {
			dst := proto.Clone(target).(*plan.TableDef)
			edited := *manifest
			dst.Createsql, dst.Checks[0].Name, edited.CreateSQL = wrong.target, wrong.catalogName, wrong.source
			match, err := tableDumpReleasedMainHash(t.Context(), dst, &edited, nil, "")
			require.NoError(t, err)
			require.Empty(t, match, wrong.name)
		}
	}
}

func TestTableDumpReleasedColumnCheckAndCompositeShow(t *testing.T) {
	for _, tc := range []struct {
		name, database, original, show, hash, payload string
		composite                                     bool
	}{
		{"acol", "relcolcheck6", "create table old_acol(id int primary key,b double check (pow(b,0.5)>0),key k_b(b))", "CREATE TABLE `acol` (\n  `id` int NOT NULL,\n  `b` double DEFAULT NULL,\n  PRIMARY KEY (`id`),\n  KEY `k_b` (`b`),\n  CONSTRAINT `__mo_chk_1` CHECK (pow(`b`, 0.5) > 0)\n)", "39a32bb78f26af1f7fa63c72ba19ea0b81e6bd0874524718a8845e41d24abfef", "Ih8SAmlkKhcIFhABICAo////////////ATIEYWNvbDoAIhwSAWIqEwgfKP///////////wEyBGFjb2w6AhgBIhwSCl9fbW9fcm93aWQYASoKCGUQATIEYWNvbDoAevUBCgpfX21vX2Noa18xEtMBCgIICjrMAQoJIICAgIAgQgE+Eo8BCgIIHzqIAQoOIICAgIDQEkIFcG93ZXISEwoNCB8o////////////ASoCEAESYQoGCB8QASgBOlcKDSCAgICA0AJCBGNhc3QSOgoICCAQASACKAE6LgoNIICAgIDQAkIEY2FzdBIPCgYIPRABIAMSBVoDMC41EgwKCAggEAEgAigBWgASCgoGCB8QASgBWgASLQoECB8QATolCg0ggICAgNACQgRjYXN0EgoKBAgXEAESAigAEggKBAgfEAFaABoRcG93KGBiYCwgMC41KSA+IDA=", false},
		{"ancp", "s_ancp", "create table old_ancp(id int,j int,b double,primary key(id,j), check(pow(b,0.5)>0),key k_b(b))", "CREATE TABLE `ancp` (\n  `id` int NOT NULL,\n  `j` int NOT NULL,\n  `b` double DEFAULT NULL,\n  PRIMARY KEY (`id`,`j`),\n  KEY `k_b` (`b`),\n  CONSTRAINT `__mo_chk_1` CHECK (pow(`b`, 0.5) > 0)\n)", "10c23bb88649f512e1d782ff464045e655151979be4c4751291c3388ef6f12a7", "Ih8SAmlkKhcIFhABICAo////////////ATIEYW5jcDoAIh4SAWoqFwgWEAEgICj///////////8BMgRhbmNwOgAiHBIBYioTCB8o////////////ATIEYW5jcDoCGAEiJBIOX19tb19jcGtleV9jb2wYASoOCD0QASD//wMyBGFuY3A6ACIcEgpfX21vX3Jvd2lkGAEqCghlEAEyBGFuY3A6AHr1AQoKX19tb19jaGtfMRLTAQoCCAo6zAEKCSCAgICAIEIBPhKPAQoCCB86iAEKDiCAgICA0BJCBXBvd2VyEhMKDQgfKP///////////wEqAhACEmEKBggfEAEoATpXCg0ggICAgNACQgRjYXN0EjoKCAggEAEgAigBOi4KDSCAgICA0AJCBGNhc3QSDwoGCD0QASADEgVaAzAuNRIMCggIIBABIAIoAVoAEgoKBggfEAEoAVoAEi0KBAgfEAE6JQoNIICAgIDQAkIEY2FzdBIKCgQIFxABEgIoABIICgQIHxABWgAaEXBvdyhgYmAsIDAuNSkgPiAw", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := base64.StdEncoding.DecodeString(tc.payload)
			require.NoError(t, err)
			var target plan.TableDef
			require.NoError(t, target.Unmarshal(data))
			target.Name, target.Createsql, target.DefaultCharset = tc.name, tc.show, uint32(types.CharsetUTF8)
			target.Pkey = &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}}
			if tc.composite {
				target.Pkey = &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"id", "j"}}
				sqlplan.FindColumn(target.Cols, catalog.CPrimaryKeyColName).Typ.Charset = uint32(types.CharsetBinary)
			} else {
				target.Cols[0].Primary = true
			}
			target.Indexes = []*plan.IndexDef{{IndexName: "k_b", Parts: []string{"b", catalog.CreateAlias(target.Pkey.PkeyColName)}}}
			manifest := &tableDumpManifest{Version: tableDumpFormatVersion, SourceDatabase: tc.database, SourceTable: tc.name,
				CreateSQL: tc.original, SchemaHash: tc.hash,
				Relations: []tableDumpRelation{{Role: "main", SourceTable: tc.name, SchemaHash: tc.hash}}}
			hash, err := tableDumpReleasedMainHash(t.Context(), &target, manifest, nil, "")
			require.NoError(t, err)
			require.Equal(t, tc.hash, hash)
			for _, negative := range []struct {
				name    string
				applies bool
				alter   func(*plan.TableDef, *tableDumpManifest)
			}{
				{"predicate", true, func(_ *plan.TableDef, dump *tableDumpManifest) {
					dump.CreateSQL = strings.ReplaceAll(dump.CreateSQL, ">0", ">=0")
				}},
				{"old column", !tc.composite, func(_ *plan.TableDef, dump *tableDumpManifest) {
					dump.CreateSQL = strings.ReplaceAll(dump.CreateSQL, "primary key,b double check (pow(b,0.5)>0)", "primary key check (pow(b,0.5)>0),b double")
				}},
				{"bound column", !tc.composite, func(def *plan.TableDef, _ *tableDumpManifest) {
					require.NoError(t, plan.VisitExprTree(def.Checks[0].Check, func(expr *plan.Expr) error {
						if ref := expr.GetCol(); ref != nil {
							ref.ColPos = 0
						}
						return nil
					}))
				}},
				{"primary key order", tc.composite, func(def *plan.TableDef, _ *tableDumpManifest) {
					def.Createsql = strings.ReplaceAll(def.Createsql, "(`id`,`j`)", "(`j`,`id`)")
				}},
			} {
				if !negative.applies {
					continue
				}
				edit := *manifest
				dst := proto.Clone(&target).(*plan.TableDef)
				negative.alter(dst, &edit)
				require.False(t, edit.CreateSQL == manifest.CreateSQL && proto.Equal(dst, &target), negative.name)
				hash, err = tableDumpReleasedMainHash(t.Context(), dst, &edit, nil, "")
				require.NoError(t, err)
				require.Empty(t, hash, negative.name)
			}
			if !tc.composite {
				manifest.CreateSQL = strings.ReplaceAll(tc.original, "primary key,b double", "key,b double null")
				hash, err = tableDumpReleasedMainHash(t.Context(), &target, manifest, nil, "")
				require.NoError(t, err)
				require.Equal(t, tc.hash, hash, "inline KEY and written NULL retain the same declaration")
			}
		})
	}
}

func TestTableDumpReleasedConstantColumnCheckShow(t *testing.T) {
	parse := func(sql string) *tree.CreateTable {
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		return stmt.(*tree.CreateTable)
	}
	original := parse("create table old_t (id int, b double check (1 > 0), check (pow(b,0.5) > 0))")
	show := parse("create table t (id int, b double, constraint __mo_chk_1 check (1 > 0), constraint __mo_chk_2 check (pow(b,0.5) > 0))")
	catalogDef := &plan.TableDef{
		Cols: []*plan.ColDef{{Name: "id"}, {Name: "b"}},
		Checks: []*plan.CheckDef{
			{Name: "__mo_chk_1", Check: sqlplan.MakePlan2BoolConstExprWithType(true)},
			{Name: "__mo_chk_2"},
		},
	}
	renderedNames := map[int]bool{0: true, 1: true}
	require.True(t, sameTableDumpRenameDeclaration(original, show, catalogDef, renderedNames))
	otherOwner := parse("create table t (id int check (1 > 0), b double, check (pow(b,0.5) > 0))")
	require.False(t, sameTableDumpRenameDeclaration(original, otherOwner, catalogDef, nil))
	catalogDef.Cols[1].Hidden = true
	require.False(t, sameTableDumpRenameDeclaration(original, show, catalogDef, renderedNames))
	catalogDef.Cols[1].Hidden = false
	catalogDef.Checks[0].Check = nil
	require.False(t, sameTableDumpRenameDeclaration(original, show, catalogDef, renderedNames))
}

func TestTableDumpReleasedExplicitNullToImplicit(t *testing.T) {
	for _, tc := range []struct {
		column, payload, digest string
	}{
		{"j", "Ih0SAmlkKhUIFhABICAo////////////ATICanM6ACIaEgFiKhEIHyj///////////8BMgJqczoCGAEiHxIBaioGCD4yAmpzOhIKCAoCCD4SAggBEgRudWxsGAEiGhIKX19tb19yb3dpZBgBKggIZRABMgJqczoAevABCgVja19qcxLTAQoCCAo6zAEKCSCAgICAIEIBPhKPAQoCCB86iAEKDiCAgICA0BJCBXBvd2VyEhMKDQgfKP///////////wEqAhABEmEKBggfEAEoATpXCg0ggICAgNACQgRjYXN0EjoKCAggEAEgAigBOi4KDSCAgICA0AJCBGNhc3QSDwoGCD0QASADEgVaAzAuNRIMCggIIBABIAIoAVoAEgoKBggfEAEoAVoAEi0KBAgfEAE6JQoNIICAgIDQAkIEY2FzdBIKCgQIFxABEgIoABIICgQIHxABWgAaEXBvdyhgYmAsIDAuNSkgPiAw", "cd8cd2d15d02b2c07d1fb98cefc8d89a3e1f5ab9c9dfee7f5522bbb7e2ca4e76"},
		{"v", "Ih0SAmlkKhUIFhABICAo////////////ATICdmY6ACIaEgFiKhEIHyj///////////8BMgJ2ZjoCGAEiJRIBdioJCOABIAMyAnZmOhUKCwoFCOABIAMSAggBEgRudWxsGAEiGhIKX19tb19yb3dpZBgBKggIZRABMgJ2ZjoAevABCgVja192ZhLTAQoCCAo6zAEKCSCAgICAIEIBPhKPAQoCCB86iAEKDiCAgICA0BJCBXBvd2VyEhMKDQgfKP///////////wEqAhABEmEKBggfEAEoATpXCg0ggICAgNACQgRjYXN0EjoKCAggEAEgAigBOi4KDSCAgICA0AJCBGNhc3QSDwoGCD0QASADEgVaAzAuNRIMCggIIBABIAIoAVoAEgoKBggfEAEoAVoAEi0KBAgfEAE6JQoNIICAgIDQAkIEY2FzdBIKCgQIFxABEgIoABIICgQIHxABWgAaEXBvdyhgYmAsIDAuNSkgPiAw", "ff3068be37856ac8776fc223e2af1a5e62d94d2d332997b29fa9f4f5bccb8a15"},
	} {
		t.Run(tc.column, func(t *testing.T) {
			payload, err := base64.StdEncoding.DecodeString(tc.payload)
			require.NoError(t, err)
			var archived plan.TableDef
			require.NoError(t, archived.Unmarshal(payload))
			target := proto.Clone(&archived).(*plan.TableDef)
			column := sqlplan.FindColumn(target.Cols, tc.column)
			require.True(t, tableDumpDirectNullDefault(column))
			column.Default = &plan.Default{NullAbility: true}
			target.Checks[0].Check = sqlplan.MakePlan2Int32ConstExprWithType(0)
			_, _, err = tableDumpRestoredExpressionsWithCheckAliases(target, payload, tc.digest, nil, false)
			require.ErrorContains(t, err, "default does not match target schema")
			restored, changed, err := tableDumpRestoredExpressionsWithCheckAliases(target, payload, tc.digest, nil, true)
			require.NoError(t, err)
			require.True(t, changed)
			require.True(t, proto.Equal(column.Default, sqlplan.FindColumn(restored.Cols, tc.column).Default))

			implicit := proto.Clone(&archived).(*plan.TableDef)
			sqlplan.FindColumn(implicit.Cols, tc.column).Default = column.Default
			implicitWire, implicitDigest, err := tableDumpBoundExpressions(implicit)
			require.NoError(t, err)
			explicitTarget := proto.Clone(&archived).(*plan.TableDef)
			explicitTarget.Checks[0].Check = target.Checks[0].Check
			restored, changed, err = tableDumpRestoredExpressionsWithCheckAliases(explicitTarget, implicitWire, implicitDigest, nil, true)
			require.NoError(t, err)
			require.True(t, changed)
			require.True(t, proto.Equal(sqlplan.FindColumn(explicitTarget.Cols, tc.column).Default,
				sqlplan.FindColumn(restored.Cols, tc.column).Default))

			mutations := map[string]func(*plan.Default){
				"source":      func(d *plan.Default) { d.Expr.GetLit().Src = sqlplan.MakePlan2StringConstExprWithType("x") },
				"value":       func(d *plan.Default) { d.Expr.GetLit().Value = &plan.Literal_Dval{Dval: 1} },
				"origin":      func(d *plan.Default) { d.OriginString = "cast('x' as json)" },
				"nullability": func(d *plan.Default) { d.Expr.Typ.NotNullable = true },
				"lineage":     func(d *plan.Default) { d.Expr.Typ.Table = "unrelated" },
			}
			if tc.column == "j" {
				mutations["JSON type"] = func(d *plan.Default) { d.Expr.Typ.Id = int32(types.T_int32) }
			} else {
				mutations["vector dimension"] = func(d *plan.Default) { d.Expr.Typ.Width++ }
				mutations["vector family"] = func(d *plan.Default) { d.Expr.Typ.Id = int32(types.T_array_float64) }
			}
			for name, mutate := range mutations {
				t.Run(name, func(t *testing.T) {
					other := proto.Clone(&archived).(*plan.TableDef)
					mutate(sqlplan.FindColumn(other.Cols, tc.column).Default)
					wire, digest, err := tableDumpBoundExpressions(other)
					require.NoError(t, err)
					_, _, err = tableDumpRestoredExpressionsWithCheckAliases(target, wire, digest, nil, true)
					require.ErrorContains(t, err, "default does not match target schema")
					_, _, err = tableDumpRestoredExpressionsWithCheckAliases(other, implicitWire, implicitDigest, nil, true)
					require.ErrorContains(t, err, "default does not match target schema")
				})
			}
		})
	}
}

func TestTableDumpReleasedCompositeShowAnonymousTarget(t *testing.T) {
	// The v3 renderer named the released CHECK but the original target DDL
	// is anonymous. Use the original wire CHECK and authoritative index shape.
	const show = "CREATE TABLE `ancp` (\n  `id` int NOT NULL,\n  `j` int NOT NULL,\n  `b` double DEFAULT NULL,\n  PRIMARY KEY (`id`,`j`),\n  KEY `k_b` (`b`),\n  CONSTRAINT `__mo_chk_1` CHECK (pow(`b`, 0.5) > 0)\n) COLLATE=utf8mb4_bin"
	const digest = "505251a43b750e98b9c936d8fb57fe29f1f29c6b639c01f1d82e07430a04e231"
	const hash = "d4dc7e91fa044169762738a5338078154c92daad64842148f49cab309d673278"
	payload, err := base64.StdEncoding.DecodeString("Ih8SAmlkKhcIFhABICAo////////////ATIEYW5jcDoAIh4SAWoqFwgWEAEgICj///////////8BMgRhbmNwOgAiHBIBYioTCB8o////////////ATIEYW5jcDoCGAEiJBIOX19tb19jcGtleV9jb2wYASoOCD0QASD//wMyBGFuY3A6ACIcEgpfX21vX3Jvd2lkGAEqCghlEAEyBGFuY3A6AHr1AQoKX19tb19jaGtfMRLTAQoCCAo6zAEKCSCAgICAIEIBPhKPAQoCCB86iAEKDiCAgICA0BJCBXBvd2VyEhMKDQgfKP///////////wEqAhACEmEKBggfEAEoATpXCg0ggICAgNACQgRjYXN0EjoKCAggEAEgAigBOi4KDSCAgICA0AJCBGNhc3QSDwoGCD0QASADEgVaAzAuNRIMCggIIBABIAIoAVoAEgoKBggfEAEoAVoAEi0KBAgfEAE6JQoNIICAgIDQAkIEY2FzdBIKCgQIFxABEgIoABIICgQIHxABWgAaEXBvdyhgYmAsIDAuNSkgPiAw")
	require.NoError(t, err)
	var archived plan.TableDef
	require.NoError(t, archived.Unmarshal(payload))
	target := proto.Clone(&archived).(*plan.TableDef)
	target.Name = "ancp"
	target.Createsql = "create table ancp(id int,j int,b double,primary key(id,j),key k_b(b),check(pow(b,0.5)>0))"
	target.DefaultCharset = uint32(types.CharsetUTF8)
	target.Pkey = &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"id", "j"}}
	target.Indexes = []*plan.IndexDef{{IndexName: "k_b", Parts: []string{"b", catalog.CreateAlias(catalog.CPrimaryKeyColName)}}}
	sqlplan.FindColumn(target.Cols, catalog.CPrimaryKeyColName).Typ.Charset = uint32(types.CharsetBinary)
	target.Checks[0].Name = "ancp_chk_1"
	target.Checks[0].Check = sqlplan.MakePlan2Int32ConstExprWithType(0)
	main := tableDumpRelation{Role: "main", SourceTable: "ancp", SchemaHash: hash, LogicalSchemaHash: hash}
	manifest := &tableDumpManifest{Version: tableDumpBoundFormatVersion, CreateSQL: show, SourceTable: "ancp", SourceDatabase: "s_ancp",
		SchemaHash: hash, Relations: []tableDumpRelation{main}}
	aliases := make(map[string]string)
	matched, err := tableDumpReleasedMainHash(t.Context(), target, manifest, aliases, "")
	require.NoError(t, err)
	require.Equal(t, hash, matched)
	require.Equal(t, map[string]string{"ancp_chk_1": "__mo_chk_1"}, aliases)
	restored, changed, err := tableDumpRestoredExpressionsWithCheckAliases(target, payload, digest, aliases, true)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, "ancp_chk_1", restored.Checks[0].Name)
	require.True(t, proto.Equal(archived.Checks[0].Check, restored.Checks[0].Check))

	t.Run("rendered generated target name", func(t *testing.T) {
		dst := proto.Clone(target).(*plan.TableDef)
		dst.Createsql = strings.Replace(dst.Createsql, "check(", "constraint ancp_chk_1 check(", 1)
		dst.Checks[0].GeneratedNameOrdinal = 1
		aliases := make(map[string]string)
		matched, err := tableDumpReleasedMainHash(t.Context(), dst, manifest, aliases, "")
		require.NoError(t, err)
		require.Equal(t, hash, matched)
		require.Equal(t, map[string]string{"ancp_chk_1": "__mo_chk_1"}, aliases)
	})

	t.Run("LIKE skeleton without CHECK text", func(t *testing.T) {
		dst := proto.Clone(target).(*plan.TableDef)
		dst.Createsql = "create table ancp(id int,j int,b double,primary key(id,j),key k_b(b)) collate=utf8mb4_general_ci"
		dst.Checks[0].GeneratedNameOrdinal = 1
		aliases := make(map[string]string)
		matched, err := tableDumpReleasedMainHash(t.Context(), dst, manifest, aliases, "")
		require.NoError(t, err)
		require.Equal(t, hash, matched)
		require.Equal(t, map[string]string{"ancp_chk_1": "__mo_chk_1"}, aliases)
	})

	for _, altered := range []string{
		strings.ReplaceAll(show, "__mo_chk_1", "__mo_chk_2"),
		strings.ReplaceAll(show, "> 0", ">= 0"),
		strings.ReplaceAll(show, "utf8mb4_bin", "utf8mb4_general_ci"),
	} {
		manifest.CreateSQL = altered
		match, err := tableDumpReleasedMainHash(t.Context(), target, manifest, nil, "")
		require.NoError(t, err)
		require.Empty(t, match)
	}
}
func TestTableDumpReleasedCompositeShowDeclaration(t *testing.T) {
	// Both wire payload and schemas come from the official composite-PK
	// fixture and its upgraded v3 DUMP.
	const original = "create table ixcp(id int,j int,b double,primary key(id,j),key k_b(b),constraint ckcp check(pow(b,0.5)>0))"
	const show = "CREATE TABLE `ixcp` (\n  `id` int NOT NULL,\n  `j` int NOT NULL,\n  `b` double DEFAULT NULL,\n  PRIMARY KEY (`id`,`j`),\n  KEY `k_b` (`b`),\n  CONSTRAINT `ckcp` CHECK (pow(`b`, 0.5) > 0)\n) COLLATE=utf8mb4_bin"
	const rawV1 = "c3e282d8d5743a95a6eb7f4678fdd64d21de6f6bef481aae0cdb21c38653a273"
	const rawV3 = "e682d1626060067ff4a8b29fd14bdcea5dec1b91d367dbe5a3d57846dcf64db4"
	const digest = "1acf9c94c9ee431b69622948ff20d938357490b20d5f375b5cdb59632939bdc7"
	payload, err := base64.StdEncoding.DecodeString("Ih8SAmlkKhcIFhABICAo////////////ATIEaXhjcDoAIh4SAWoqFwgWEAEgICj///////////8BMgRpeGNwOgAiHBIBYioTCB8o////////////ATIEaXhjcDoCGAEiJBIOX19tb19jcGtleV9jb2wYASoOCD0QASD//wMyBGl4Y3A6ACIcEgpfX21vX3Jvd2lkGAEqCghlEAEyBGl4Y3A6AHrvAQoEY2tjcBLTAQoCCAo6zAEKCSCAgICAIEIBPhKPAQoCCB86iAEKDiCAgICA0BJCBXBvd2VyEhMKDQgfKP///////////wEqAhACEmEKBggfEAEoATpXCg0ggICAgNACQgRjYXN0EjoKCAggEAEgAigBOi4KDSCAgICA0AJCBGNhc3QSDwoGCD0QASADEgVaAzAuNRIMCggIIBABIAIoAVoAEgoKBggfEAEoAVoAEi0KBAgfEAE6JQoNIICAgIDQAkIEY2FzdBIKCgQIFxABEgIoABIICgQIHxABWgAaEXBvdyhgYmAsIDAuNSkgPiAw")
	require.NoError(t, err)
	var archived plan.TableDef
	require.NoError(t, archived.Unmarshal(payload))
	target := proto.Clone(&archived).(*plan.TableDef)
	target.Name, target.Createsql, target.DefaultCharset = "ixcp", original, uint32(types.CharsetUTF8)
	target.Pkey = &plan.PrimaryKeyDef{PkeyColName: catalog.CPrimaryKeyColName, Names: []string{"id", "j"}}
	target.Indexes = []*plan.IndexDef{{IndexName: "k_b", Parts: []string{"b", catalog.CreateAlias(catalog.CPrimaryKeyColName)}}}
	hidden := sqlplan.FindColumn(target.Cols, catalog.CPrimaryKeyColName)
	require.NotNil(t, hidden)
	hidden.Typ.Charset = uint32(types.CharsetBinary)
	require.True(t, tableDumpNativeCompositePK(target))
	target.Checks[0].Check = sqlplan.MakePlan2Int32ConstExprWithType(0)

	for _, tc := range []struct {
		version   int
		sql, hash string
	}{
		{tableDumpFormatVersion, original, rawV1},
		{tableDumpBoundFormatVersion, show, rawV3},
	} {
		main := tableDumpRelation{Role: "main", SourceTable: "ixcp", SchemaHash: tc.hash}
		if tc.version == tableDumpBoundFormatVersion {
			main.LogicalSchemaHash = tc.hash
		}
		manifest := &tableDumpManifest{Version: tc.version, SourceTable: "ixcp", SourceDatabase: "case6", CreateSQL: tc.sql,
			SchemaHash: tc.hash, Relations: []tableDumpRelation{main}}
		hash, err := tableDumpReleasedMainHash(t.Context(), target, manifest, nil, "")
		require.NoError(t, err)
		require.Equal(t, tc.hash, hash)
	}

	ddl := parseTableDumpCreateDeclaration(t.Context(), show, "")
	require.NotNil(t, ddl)
	defer ddl.Free()
	require.True(t, tableDumpMatchesReleasedCompositeShow(t.Context(), target, ddl))
	changed := parseTableDumpCreateDeclaration(t.Context(), strings.Replace(show, "utf8mb4_bin", "utf8mb4_general_ci", 1), "")
	require.NotNil(t, changed)
	defer changed.Free()
	require.False(t, tableDumpMatchesReleasedCompositeShow(t.Context(), target, changed))
	_, _, err = tableDumpRestoredExpressionsWithCheckAliases(target, payload, digest, nil, false)
	require.ErrorContains(t, err, "column does not match")
	column := sqlplan.FindColumn(target.Cols, "b")
	column.Default = &plan.Default{NullAbility: true, OriginString: "null", Expr: &plan.Expr{Typ: column.Typ,
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}}
	restored, changedBinding, err := tableDumpRestoredExpressionsWithCheckAliases(target, payload, digest, nil, true)
	require.NoError(t, err)
	require.True(t, changedBinding)
	require.True(t, proto.Equal(column.Default, sqlplan.FindColumn(restored.Cols, "b").Default))
	require.Equal(t, uint32(types.CharsetBinary), sqlplan.FindColumn(restored.Cols, catalog.CPrimaryKeyColName).Typ.Charset)
	require.True(t, proto.Equal(archived.Checks[0].Check, restored.Checks[0].Check))
	column.Default.Expr.GetLit().Isnull = false
	_, _, err = tableDumpRestoredExpressionsWithCheckAliases(target, payload, digest, nil, true)
	require.ErrorContains(t, err, "default does not match")
}
func TestTableDumpV1CheckDeclarations(t *testing.T) {
	for _, sql := range []string{
		"create table",
		"select 1",
		"create table t like s",
		"create table t as select 1",
		"create table other (a int)",
	} {
		t.Run(sql, func(t *testing.T) {
			_, _, ok := testTableDumpCheckDeclarations(t.Context(), sql, "", "t")
			require.False(t, ok)
		})
	}
	names, implicitCharset, ok := testTableDumpCheckDeclarations(t.Context(),
		"create table t(a int check (a > 0), constraint named check (a < 10)) character set utf8mb4", "", "t")
	require.True(t, ok)
	require.False(t, implicitCharset)
	require.Equal(t, []string{"", "named"}, names)

	const prefix = "create table "
	const suffix = " (b double, constraint ck check(power(b,0.5)>0))"
	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{"`db`.`t_copy_01a2174a-abc9-7be1-b0fd-9068f52cf709`", true},
		{"`other_db`.`t_copy_01a2174a-abc9-7be1-b0fd-9068f52cf709`", false},
		{"`t_copy_01a2174a-abc9-7be1-b0fd-9068f52cf709`", false},
		{"`db`.`tt_copy_01a2174a-abc9-7be1-b0fd-9068f52cf709`", false},
		{"`db`.`t_copy_01A2174A-ABC9-7BE1-B0FD-9068F52CF709`", false},
		{"`db`.`t_copy_01a2174a-abc9-4be1-b0fd-9068f52cf709`", false},
		{"`db`.`t_copy_01a2174a-abc9-7be1-30fd-9068f52cf709`", false},
		{"`db`.`t_copy_01a2174a-abc9-7be1-b0fd-9068f52cf709_extra`", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			names, _, ok := testTableDumpCheckDeclarations(t.Context(), prefix+tc.name+suffix, "db", "t")
			require.Equal(t, tc.valid, ok)
			if tc.valid {
				require.Equal(t, []string{"ck"}, names)
			}
		})
	}
}

func testTableDumpCheckDeclarations(ctx context.Context, sql, database, name string) ([]string, bool, bool) {
	create := parseTableDumpCreateDeclaration(ctx, sql, "")
	if create == nil {
		return nil, false, false
	}
	defer create.Free()
	if !sqlplan.MatchesCatalogTableName(&create.Table, database, name) {
		return nil, false, false
	}
	names, implicit := sqlplan.TableDumpCheckDeclarations(create)
	return names, implicit, true
}

func TestTableSchemaHashIgnoresIdentity(t *testing.T) {
	left := &plan.TableDef{TblId: 1, DbId: 2, DbName: "a", Name: "t", Createsql: "create table a.t(a int)", Cols: []*plan.ColDef{{Name: "a"}}}
	right := &plan.TableDef{TblId: 9, DbId: 8, DbName: "b", Name: "t2", Createsql: "create table b.t2(a int)", Cols: []*plan.ColDef{{Name: "a"}}}
	leftHash, err := tableSchemaHash(left)
	require.NoError(t, err)
	rightHash, err := tableSchemaHash(right)
	require.NoError(t, err)
	require.Equal(t, leftHash, rightHash)

	right.Createsql = "create table b.t2(b int)"
	rightHash, err = tableSchemaHash(right)
	require.NoError(t, err)
	require.NotEqual(t, leftHash, rightHash)
}

func TestTableSchemaHashExpandsCreateLike(t *testing.T) {
	column := func(typ types.T) *plan.ColDef {
		return &plan.ColDef{
			Name: "a",
			Typ:  plan.Type{Id: int32(typ)},
			Default: &plan.Default{
				NullAbility: false,
			},
		}
	}
	left := &plan.TableDef{Name: "src", Createsql: "create table src(a bigint)", Cols: []*plan.ColDef{column(types.T_int64)}}
	right := &plan.TableDef{Name: "dst", Createsql: "create table dst like src", Cols: []*plan.ColDef{column(types.T_int64)}}
	leftHash, err := tableSchemaHash(left)
	require.NoError(t, err)
	rightHash, err := tableSchemaHash(right)
	require.NoError(t, err)
	require.Equal(t, leftHash, rightHash)

	right.Cols[0] = column(types.T_int32)
	rightHash, err = tableSchemaHash(right)
	require.NoError(t, err)
	require.NotEqual(t, leftHash, rightHash)
}

func TestTableSchemaHashPreservesAlteredLegacyText(t *testing.T) {
	definition := func(
		version uint32,
		tableID uint64,
		logicalID uint64,
		width int32,
		createSQL string,
		seqnum uint32,
	) *plan.TableDef {
		return &plan.TableDef{
			TblId:     tableID,
			LogicalId: logicalID,
			Name:      "source",
			TableType: catalog.SystemOrdinaryRel,
			Createsql: createSQL,
			Version:   version,
			Cols: []*plan.ColDef{{
				Name:   "payload",
				Seqnum: seqnum,
				Typ:    plan.Type{Id: int32(types.T_text), Width: width},
				Default: &plan.Default{
					NullAbility: true,
				},
			}},
		}
	}
	plainTextHash, err := tableSchemaHash(definition(0, 10, 10, 0, "create table source(payload text)", 0))
	require.NoError(t, err)
	tinyTextHash, err := tableSchemaHash(definition(0, 10, 10, types.MaxTinyTextLen, "create table source(payload tinytext)", 0))
	require.NoError(t, err)
	require.NotEqual(t, plainTextHash, tinyTextHash)

	inPlaceHash, err := tableSchemaHash(
		definition(1, 10, 10, 0, "create table source(payload tinytext)", 0),
	)
	require.NoError(t, err)
	require.Equal(t, tinyTextHash, inPlaceHash)

	for _, altered := range []*plan.TableDef{
		definition(0, 11, 10, 0, "create table source(payload tinytext)", 0),
		definition(0, 12, 10, 0, "create table source(payload tinytext)", 1),
	} {
		alteredHash, err := tableSchemaHash(altered)
		require.NoError(t, err)
		require.Equal(t, plainTextHash, alteredHash)
		require.NotEqual(t, tinyTextHash, alteredHash)
	}
}

func TestTableDumpManifestCreateSQLRebuildsAlteredLegacyText(t *testing.T) {
	legacySQL := "CREATE TABLE source(payload TINYTEXT)"
	definition := func(version uint32, tableID, logicalID uint64) *plan.TableDef {
		return &plan.TableDef{
			TblId:     tableID,
			LogicalId: logicalID,
			Name:      "source",
			TableType: catalog.SystemOrdinaryRel,
			Createsql: legacySQL,
			Version:   version,
			Cols: []*plan.ColDef{{
				Name: "payload",
				Typ:  plan.Type{Id: int32(types.T_text)},
				Default: &plan.Default{
					NullAbility: true,
				},
			}},
		}
	}

	createSQL, _, err := tableDumpManifestCreateSQL(t.Context(), definition(0, 10, 10), nil)
	require.NoError(t, err)
	require.Contains(t, strings.ToUpper(createSQL), "`PAYLOAD` TINYTEXT")
	require.Contains(t, createSQL, "COLLATE=utf8mb4_bin")

	partiallyMigrated := definition(0, 10, 10)
	partiallyMigrated.Cols[0].Typ.Charset = uint32(types.CharsetUTF8)
	createSQL, _, err = tableDumpManifestCreateSQL(t.Context(), partiallyMigrated, nil)
	require.NoError(t, err)
	require.Contains(t, createSQL, "COLLATE utf8mb4_general_ci")
	require.Contains(t, createSQL, "COLLATE=utf8mb4_bin")

	createSQL, _, err = tableDumpManifestCreateSQL(t.Context(), definition(1, 10, 10), nil)
	require.NoError(t, err)
	require.Contains(t, strings.ToUpper(createSQL), "`PAYLOAD` TINYTEXT")

	createSQL, _, err = tableDumpManifestCreateSQL(t.Context(), definition(0, 11, 10), nil)
	require.NoError(t, err)
	require.NotContains(t, strings.ToUpper(createSQL), "TINYTEXT")
	require.Contains(t, strings.ToUpper(createSQL), "`PAYLOAD` TEXT")

	_, _, err = tableDumpManifestCreateSQL(t.Context(), nil, nil)
	require.Error(t, err)
}

func TestTableDumpManifestCreateSQLKeepsCheckNamingIntent(t *testing.T) {
	for _, tc := range []struct {
		name, createdAs, declaration, storedName, replayName string
		ordinals                                             sqlplan.TableDumpCheckOrdinals
	}{
		{"current anonymous", "source", "check (id > 0)", "source_chk_1", "", nil},
		{"released anonymous", "source", "check (id > 0)", "__mo_chk_1", "__mo_chk_1", sqlplan.TableDumpCheckOrdinals{1}},
		{"explicit release-like name", "source", "constraint __mo_chk_1 check (id > 0)", "__mo_chk_1", "__mo_chk_1", nil},
		{"renamed before upgrade", "old_source", "check (id > 0)", "__mo_chk_1", "__mo_chk_1", sqlplan.TableDumpCheckOrdinals{1}},
		{"explicit name renamed before upgrade", "old_source", "constraint __mo_chk_1 check (id > 0)", "__mo_chk_1", "__mo_chk_1", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			def := &plan.TableDef{
				Name:      "source",
				TableType: catalog.SystemOrdinaryRel,
				Createsql: "create table " + tc.createdAs + " (id int, " + tc.declaration + ")",
				Cols: []*plan.ColDef{{
					Name: "id", Typ: plan.Type{Id: int32(types.T_int32)},
					Default: &plan.Default{NullAbility: true},
				}},
				Checks: []*plan.CheckDef{{Name: tc.storedName, OriginSql: "`id` > 0"}},
			}
			sql, ordinals, err := tableDumpManifestCreateSQL(t.Context(), def, nil)
			require.NoError(t, err)
			create := parseTableDumpCreateDeclaration(t.Context(), sql, "")
			require.NotNil(t, create)
			defer create.Free()
			names, _ := sqlplan.TableDumpCheckDeclarations(create)
			require.Equal(t, []string{tc.replayName}, names)
			require.Equal(t, tc.ordinals, ordinals)
			require.Equal(t, tc.storedName, def.Checks[0].Name)
		})
	}
}

func TestTableDumpManifestPreservesLegacyEnum(t *testing.T) {
	def := &plan.TableDef{
		Name: "source", TableType: catalog.SystemOrdinaryRel,
		Createsql: "CREATE TABLE source(e ENUM('A','a') COLLATE utf8mb4_bin, v VARCHAR(8), CHECK (e+0 > 0))",
		Cols: []*plan.ColDef{
			{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "A,a"}, Default: &plan.Default{NullAbility: true}},
			{Name: "v", Typ: plan.Type{Id: int32(types.T_varchar), Width: 8}, Default: &plan.Default{NullAbility: true}},
		},
		Checks: []*plan.CheckDef{{Name: "__mo_chk_1", OriginSql: "e+0 > 0"}},
	}
	createSQL, ordinals, err := tableDumpManifestCreateSQL(t.Context(), def, nil)
	require.NoError(t, err)
	require.Contains(t, createSQL, "__mo_enum_legacy_main_v1")
	require.Contains(t, createSQL, "__mo_table_legacy_main_v1")
	require.Contains(t, createSQL, "COLLATE utf8mb4_bin") // historical text normalization
	require.Contains(t, createSQL, "__mo_chk_1")
	require.Equal(t, sqlplan.TableDumpCheckOrdinals{1}, ordinals)
	require.Zero(t, def.Checks[0].GeneratedNameOrdinal)
	require.Zero(t, def.DefaultCharset)
	require.Zero(t, def.Cols[1].Typ.Charset)

	def.Cols[0].Typ.EnumCollation = types.EnumCollationUTF8Bin
	createSQL, _, err = tableDumpManifestCreateSQL(t.Context(), def, nil)
	require.NoError(t, err)
	require.Contains(t, createSQL, "enum('A','a') COLLATE utf8mb4_bin")
	require.Contains(t, createSQL, "__mo_table_legacy_main_v1")

	def.EnumUnsupportedDefault = "utf8mb4_unicode_ci"
	_, _, err = tableDumpManifestCreateSQL(t.Context(), def, nil)
	require.ErrorContains(t, err, "split ENUM")
}

func TestTableDumpManifestCreateSQLPreservesLegacyUnboundedBlob(t *testing.T) {
	def := &plan.TableDef{
		Name:      "source",
		TableType: catalog.SystemOrdinaryRel,
		Createsql: "CREATE TABLE source(payload BLOB)",
		Cols: []*plan.ColDef{{
			Name: "payload",
			Typ:  plan.Type{Id: int32(types.T_blob), Width: 0},
			Default: &plan.Default{
				NullAbility: true,
			},
		}},
	}

	createSQL, _, err := tableDumpManifestCreateSQL(t.Context(), def, nil)
	require.NoError(t, err)
	require.Contains(t, strings.ToUpper(createSQL), "`PAYLOAD` LONGBLOB")
}

func TestTableSchemaHashFallback(t *testing.T) {
	def := &plan.TableDef{
		TblId: 10, DbId: 20, DbName: "db", Name: "table", OriginalName: "old",
		Cols: []*plan.ColDef{{Name: "a"}},
	}
	got, err := tableSchemaHash(def)
	require.NoError(t, err)
	require.NotEmpty(t, got)

	clone := *def
	clone.TblId = 99
	clone.DbId = 88
	clone.DbName = "other"
	clone.Name = "renamed"
	clone.OriginalName = "different"
	want, err := tableSchemaHash(&clone)
	require.NoError(t, err)
	require.Equal(t, want, got)

	_, err = tableSchemaHash(nil)
	require.Error(t, err)
	_, err = tableSchemaHash(&plan.TableDef{Createsql: "select 1", Cols: []*plan.ColDef{{Name: "a"}}})
	require.Error(t, err)
	_, err = tableSchemaHash(&plan.TableDef{Createsql: "not valid sql", Cols: []*plan.ColDef{{Name: "a"}}})
	require.Error(t, err)
}

func TestTableLogicalSchemaHashNormalizesIndexDefaults(t *testing.T) {
	secondaryIndexDef := func(defaultCharset uint32) *plan.TableDef {
		return &plan.TableDef{
			Name:           "__mo_index_secondary_debug",
			TableType:      catalog.SystemIndexRel,
			DefaultCharset: defaultCharset,
			Cols: []*plan.ColDef{
				{
					Name: catalog.IndexTableIndexColName, Primary: true,
					Typ:     plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen, Charset: uint32(types.CharsetBinary)},
					Default: &plan.Default{},
				},
				{
					Name:    catalog.IndexTablePrimaryColName,
					Typ:     plan.Type{Id: int32(types.T_varchar), Width: 255, Charset: uint32(types.CharsetUTF8)},
					Default: &plan.Default{},
				},
			},
			Pkey: &plan.PrimaryKeyDef{
				Names: []string{catalog.IndexTableIndexColName}, PkeyColName: catalog.IndexTableIndexColName,
			},
		}
	}

	source := secondaryIndexDef(uint32(types.CharsetLegacy))
	recreated := secondaryIndexDef(uint32(types.CharsetUTF8))
	sourceLegacyHash, err := tableSchemaHash(source)
	require.NoError(t, err)
	recreatedLegacyHash, err := tableSchemaHash(recreated)
	require.NoError(t, err)
	require.NotEqual(t, sourceLegacyHash, recreatedLegacyHash)

	sourceHash, err := tableLogicalSchemaHashWithResolver(t.Context(), source, nil)
	require.NoError(t, err)
	recreatedHash, err := tableLogicalSchemaHashWithResolver(t.Context(), recreated, nil)
	require.NoError(t, err)
	require.Equal(t, sourceHash, recreatedHash)
	require.Equal(t, uint32(types.CharsetLegacy), source.DefaultCharset, "hashing must not mutate catalog metadata")

	recreated.Cols[1].Typ.Charset = uint32(types.CharsetBinary)
	incompatibleHash, err := tableLogicalSchemaHashWithResolver(t.Context(), recreated, nil)
	require.NoError(t, err)
	require.NotEqual(t, sourceHash, incompatibleHash, "effective index column charset must remain part of the schema")

	legacyColumn := secondaryIndexDef(uint32(types.CharsetLegacy))
	legacyColumn.Cols[1].Typ.Charset = uint32(types.CharsetLegacy)
	replayedColumn := secondaryIndexDef(uint32(types.CharsetUTF8MB4Bin))
	replayedColumn.Cols[1].Typ.Charset = uint32(types.CharsetUTF8MB4Bin)
	legacyColumnHash, err := tableLogicalSchemaHashWithResolver(t.Context(), legacyColumn, nil)
	require.NoError(t, err)
	require.Equal(t, uint32(types.CharsetLegacy), legacyColumn.Cols[1].Typ.Charset,
		"hashing must not mutate catalog column metadata")
	replayedColumnHash, err := tableLogicalSchemaHashWithResolver(t.Context(), replayedColumn, nil)
	require.NoError(t, err)
	require.Equal(t, legacyColumnHash, replayedColumnHash,
		"legacy bytewise index columns and their replay-safe spelling must compare equal")
}

func TestTableLogicalSchemaHashIgnoresIndexDefaultWithoutText(t *testing.T) {
	definition := func(defaultCharset uint32, createSQL string) *plan.TableDef {
		return &plan.TableDef{
			Name:           "__mo_index_secondary_centroids",
			TableType:      catalog.SystemIndexRel,
			DefaultCharset: defaultCharset,
			Createsql:      createSQL,
			Cols: []*plan.ColDef{
				{Name: "version", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "centroid", Typ: plan.Type{Id: int32(types.T_array_float64), Width: 1024}, Default: &plan.Default{NullAbility: true}},
			},
		}
	}

	legacy := definition(uint32(types.CharsetLegacy), "")
	recreated := definition(uint32(types.CharsetUTF8), "create table replayed(version bigint not null, centroid vecf64(1024))")
	legacyStorageHash, err := tableSchemaHash(legacy)
	require.NoError(t, err)
	recreatedStorageHash, err := tableSchemaHash(recreated)
	require.NoError(t, err)
	require.NotEqual(t, legacyStorageHash, recreatedStorageHash,
		"catalog DDL presence historically selected a different hashing representation")
	legacyHash, err := tableLogicalSchemaHashWithResolver(t.Context(), legacy, nil)
	require.NoError(t, err)
	recreatedHash, err := tableLogicalSchemaHashWithResolver(t.Context(), recreated, nil)
	require.NoError(t, err)
	require.Equal(t, legacyHash, recreatedHash)

	ordinary := definition(uint32(types.CharsetLegacy), "")
	ordinary.TableType = catalog.SystemOrdinaryRel
	recreatedOrdinary := definition(uint32(types.CharsetUTF8), "")
	recreatedOrdinary.TableType = catalog.SystemOrdinaryRel
	ordinaryHash, err := tableSchemaHash(ordinary)
	require.NoError(t, err)
	recreatedOrdinaryHash, err := tableSchemaHash(recreatedOrdinary)
	require.NoError(t, err)
	require.NotEqual(t, ordinaryHash, recreatedOrdinaryHash, "user-table defaults must remain part of the schema")
}

func TestTableDumpRelationSchemaMatches(t *testing.T) {
	target := tableDumpRelation{SchemaHash: "legacy", LogicalSchemaHash: "logical"}
	require.True(t, tableDumpRelationSchemaMatches(target, tableDumpRelation{SchemaHash: "legacy"}),
		"manifests created before logical hashes must keep using the legacy hash")
	require.False(t, tableDumpRelationSchemaMatches(target, tableDumpRelation{SchemaHash: "other"}))
	require.True(t, tableDumpRelationSchemaMatches(target, tableDumpRelation{
		SchemaHash: "other", LogicalSchemaHash: "logical",
	}))
	require.False(t, tableDumpRelationSchemaMatches(target, tableDumpRelation{
		SchemaHash: "legacy", LogicalSchemaHash: "other",
	}), "a present logical hash must not fall back to the legacy hash")
}

func TestTableDumpRequiresServerFileAuthority(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "denied")
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.proc.Base.SessionInfo.Account = "tenant"
	ses.proc.Base.SessionInfo.Role = "accountadmin"
	for _, tc := range []struct{ name, prefix, suffix string }{
		{"absolute", "", "/denied"},
		{"file URL", "file://", "/denied"},
		{"service syntax in local name", "", "/unused,remote:x/../denied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			target := tc.prefix + root + tc.suffix
			_, closeFS, err := openTableDumpFS(t.Context(), ses, target)
			if closeFS != nil {
				t.Cleanup(closeFS)
			}
			require.ErrorContains(t, err, "only the sys account moadmin role")
			_, err = os.Stat(filepath.Join(root, "denied"))
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
	require.ErrorContains(t, validateOutputDirPath(t.Context(), ses, dir), "only the sys account moadmin role")
}

func TestReadTableDumpManifestBindingFormats(t *testing.T) {
	ctx := t.Context()
	fs, err := fileservice.NewLocalETLFS("binding-formats", t.TempDir())
	require.NoError(t, err)
	defer fs.Close(ctx)
	payload, digest, err := tableDumpBoundExpressions(&plan.TableDef{Cols: []*plan.ColDef{{Name: "v", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{OriginString: "1", Expr: &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}}}}}})
	require.NoError(t, err)
	for _, version := range []int{tableDumpLegacyBoundFormatVersion, tableDumpBoundFormatVersion, tableDumpBoundFormatVersion + 1} {
		require.NoError(t, writeTableDumpJSON(ctx, fs, tableDumpManifestName, &tableDumpManifest{Version: version, BoundExpressions: payload, ExpressionHash: digest}))
		got, err := readTableDumpManifest(ctx, fs)
		if version == tableDumpBoundFormatVersion+1 {
			require.ErrorContains(t, err, "unsupported table dump format version")
		} else {
			require.NoError(t, err)
			require.Equal(t, version, got.Version)
			require.Equal(t, payload, got.BoundExpressions)
		}
		require.NoError(t, fs.Delete(ctx, tableDumpManifestName))
	}
}

func TestTableDumpDefaultHashesMatchPre31067(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "default_quote_hashes_pre31067.json"))
	require.NoError(t, err)
	var fixtures []struct {
		Name         string
		Definition   []byte
		PhysicalHash string
		LogicalHash  string
	}
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 12)
	for _, f := range fixtures {
		t.Run(f.Name, func(t *testing.T) {
			var def plan.TableDef
			require.NoError(t, def.Unmarshal(f.Definition))
			before := proto.Clone(&def)
			physical, err := tableSchemaHash(&def)
			require.NoError(t, err)
			require.Equal(t, f.PhysicalHash, physical)
			logical, err := tableLogicalSchemaHashWithResolver(t.Context(), &def, nil)
			require.NoError(t, err)
			require.Equal(t, f.LogicalHash, logical)
			require.True(t, proto.Equal(before, &def), "hashing must not rewrite catalog defaults")
		})
	}
}

func TestTableDumpRejectsResolvedInternalIndex(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
		flags      uint64
		deny       bool
		missingDef bool
	}{
		{catalog.SecondaryIndexTableNamePrefix + "0198fa2b-7cc8-7ed1-b7ae-a3d9c29e75fd", "", 0, true, false},
		{"legacy_storage", catalog.SystemIndexRel, 0, true, false},
		{"plugin_storage", "unregistered_index_kind", 0, true, false},
		{"flagged_storage", catalog.SystemOrdinaryRel, features.IndexTable, true, false},
		{"unknown_definition", "", 0, true, true},
		{"ordinary", catalog.SystemOrdinaryRel, 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			ses.SetFromRealUser(true)
			ses.SetTenantInfo(&TenantInfo{Tenant: "tenant", User: "admin", DefaultRole: "accountadmin"})
			ses.SetDatabaseName("app")
			eng := mock_frontend.NewMockEngine(ctrl)
			ses.txnHandler.storage = eng
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			eng.EXPECT().Database(gomock.Any(), "app", gomock.Any()).Return(db, nil)
			db.EXPECT().Relation(gomock.Any(), tc.name, nil).Return(rel, nil)
			var def *plan.TableDef
			if !tc.missingDef {
				def = &plan.TableDef{Name: tc.name, TableType: tc.kind, FeatureFlag: tc.flags}
			}
			rel.EXPECT().GetTableDef(gomock.Any()).Return(def)
			_, _, got, err := getTableForDump(context.Background(), ses, tree.NewTableName(tree.Identifier(tc.name), tree.ObjectNamePrefix{}, nil))
			if !tc.deny {
				require.NoError(t, err)
				require.Same(t, rel, got)
			} else if tc.missingDef {
				require.ErrorContains(t, err, "table definition is unavailable")
				require.Nil(t, got)
			} else {
				require.ErrorContains(t, err, "privilege")
				require.Nil(t, got)
			}
		})
	}
}

// The recovered-binding acceptance reproduces the released v1 manifest's
// fingerprint, and only that fingerprint: a manifest whose schema hash and
// main relation carry the recovered binding's hash accepts; a foreign schema
// hash, a missing main-relation fingerprint, or no recovered binding rejects.
// Nothing bypasses the strict schema gate.
func TestTableDumpRecoveredBindingMainHashAuthenticatesLegacyV1(t *testing.T) {
	// The released v1 family: an optionless archive whose raw CREATE text is
	// never authoritative for collation identity. Only the lossy released
	// fingerprint consults the re-presented default family; the canonical
	// current hash carries DefaultCharset bit-exactly on its own.
	// The retained supported-release family: int32, ENUM and SET members and
	// sized generated varchars, exactly the shape whose released emission
	// reproduces the authentic artifact fingerprint. The committed restore
	// contract re-presents these archives into the current system's default
	// family, receiver-independent.
	def := &plan.TableDef{
		Name: "src",
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Cols: []*plan.ColDef{
			{
				Name: "id", OriginName: "id", Primary: true,
				Typ:     plan.Type{Id: int32(types.T_int32), Scale: -1},
				Default: &plan.Default{NullAbility: false, OriginString: ""},
			},
			{
				Name: "e", OriginName: "e",
				Typ:     plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b"},
				Default: &plan.Default{NullAbility: true, OriginString: "null"},
			},
			{
				Name: "s", OriginName: "s",
				Typ:     plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"},
				Default: &plan.Default{NullAbility: true, OriginString: "null"},
			},
			{
				Name: "ge", OriginName: "ge",
				Typ:     plan.Type{Id: int32(types.T_varchar), Width: 16, Charset: uint32(types.CharsetUTF8MB4Bin)},
				Default: &plan.Default{NullAbility: true, OriginString: "null"},
				GeneratedCol: &plan.GeneratedCol{
					OriginString: "concat(e, '!')", IsStored: true, Expr: &plan.Expr{},
				},
			},
			{
				Name: "gs", OriginName: "gs",
				Typ:     plan.Type{Id: int32(types.T_varchar), Width: 16, Charset: uint32(types.CharsetUTF8MB4Bin)},
				Default: &plan.Default{NullAbility: true, OriginString: "null"},
				GeneratedCol: &plan.GeneratedCol{
					OriginString: "concat(s, '!')", IsStored: true, Expr: &plan.Expr{},
				},
			},
		},
		DefaultCharset: uint32(types.CharsetUTF8MB4Bin),
	}
	releasedHash, err := tableDumpReleasedV1Fingerprint(def)
	require.NoError(t, err)
	require.NotEmpty(t, releasedHash)

	manifest := tableDumpManifest{
		Version:     tableDumpFormatVersion,
		SourceTable: "src",
		SchemaHash:  releasedHash,
		CreateSQL:   "create table drel3.src (id int primary key, e ENUM('a','b'), s SET('a','b'), ge VARCHAR(16) generated always as (concat(e,'!')) stored, gs VARCHAR(16) generated always as (concat(s,'!')) stored)",
		Relations: []tableDumpRelation{{
			Role: "main", SourceTable: "src", SchemaHash: releasedHash,
		}},
	}
	got, err := tableDumpRecoveredBindingMainHash(context.Background(), def, &manifest)
	require.NoError(t, err)
	require.Equal(t, releasedHash, got, "the lossy released fingerprint accepts the measured release-family default, whatever the receiving session")

	gciDefault := proto.Clone(def).(*plan.TableDef)
	gciDefault.DefaultCharset = uint32(types.CharsetUTF8)
	currentHash, err := tableSchemaHash(gciDefault)
	require.NoError(t, err)
	require.NotEmpty(t, currentHash)
	require.NotEqual(t, releasedHash, currentHash, "the canonical current hash must carry the default identity")

	got, err = tableDumpRecoveredBindingMainHash(context.Background(), gciDefault, &manifest)
	require.NoError(t, err)
	require.Empty(t, got, "a general_ci table default would impose an unauthorized comparison regime and rejects on the lossy fingerprint before any write")

	mixedColumns := proto.Clone(def).(*plan.TableDef)
	mixedColumns.Cols[3].Typ.Charset = uint32(types.CharsetUTF8)
	fingerprintRefused, err := tableDumpReleasedV1Fingerprint(mixedColumns)
	require.NoError(t, err)
	require.Empty(t, fingerprintRefused, "an explicitly general_ci generated column refuses the proven clause-less family")
	got, err = tableDumpRecoveredBindingMainHash(context.Background(), mixedColumns, &manifest)
	require.NoError(t, err)
	require.Empty(t, got, "a bin-default target with explicit general_ci columns never reproduces the released fingerprint")

	canonical := tableDumpManifest{
		Version:     tableDumpFormatVersion,
		SourceTable: "src",
		SchemaHash:  currentHash,
		CreateSQL:   manifest.CreateSQL,
		Relations: []tableDumpRelation{{
			Role: "main", SourceTable: "src", SchemaHash: currentHash,
		}},
	}
	got, err = tableDumpRecoveredBindingMainHash(context.Background(), gciDefault, &canonical)
	require.NoError(t, err)
	require.Equal(t, currentHash, got, "a canonically hashed current binding accepts through the current fingerprint that already authenticates DefaultCharset")

	foreign := tableDumpManifest{
		Version:     tableDumpFormatVersion,
		SourceTable: "src",
		SchemaHash:  "e6fd1c0e19cb21fa26d1dcb1cd6fee7b17ab57ef68cf4b9b17f70e1f1f8a4e7",
		CreateSQL:   manifest.CreateSQL,
		Relations: []tableDumpRelation{{
			Role: "main", SourceTable: "src", SchemaHash: releasedHash,
		}},
	}
	got, err = tableDumpRecoveredBindingMainHash(context.Background(), def, &foreign)
	require.NoError(t, err)
	require.Empty(t, got, "a foreign manifest fingerprint rejects without a waiver")

	missingRelation := tableDumpManifest{
		Version:     tableDumpFormatVersion,
		SourceTable: "src",
		SchemaHash:  releasedHash,
		CreateSQL:   manifest.CreateSQL,
	}
	got, err = tableDumpRecoveredBindingMainHash(context.Background(), def, &missingRelation)
	require.NoError(t, err)
	require.Empty(t, got, "a manifest whose main relation does not carry the fingerprint rejects")

	got, err = tableDumpRecoveredBindingMainHash(context.Background(), nil, &manifest)
	require.NoError(t, err)
	require.Empty(t, got, "no recovered binding never waives the strict gate")
}

// The retained supported-release artifact (v4.2.8-hotfix-20261126, ZIP
// SHA-256 da2f83f766..., archive digest 3d989acb..., manifest v1) recorded
// the released fingerprint 52c86213bd12c006b4e4178567945461e0077afa97cbee547be176eb977b81e0.
// The regression pins the deterministic release-emission renderer to the
// measured emission format and that real released fingerprint — not a
// fabricated hash — and pins the restricted-family refusals that keep the
// strict 20301 gate intact: distinct schemas emit distinct text, and
// unproven shapes refuse instead of guessing.
func TestTableDumpReleasedV1FingerprintMatchesReleasedArtifact(t *testing.T) {
	def := &plan.TableDef{
		Name: "src",
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Cols: []*plan.ColDef{
			{
				Name:       "id",
				OriginName: "id",
				Primary:    true,
				// Scale -1 is the live engine's unset marker on int32
				// definitions (confirmed by the instrumented loader probe);
				// it must not refuse the released emission.
				Typ:     plan.Type{Id: int32(types.T_int32), Scale: -1},
				Default: &plan.Default{NullAbility: false, OriginString: ""},
			},
			{
				Name:       "e",
				OriginName: "e",
				Typ:        plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b"},
				Default:    &plan.Default{NullAbility: true, OriginString: "null"},
			},
			{
				Name:       "s",
				OriginName: "s",
				Typ:        plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"},
				Default:    &plan.Default{NullAbility: true, OriginString: "null"},
			},
			{
				Name:       "ge",
				OriginName: "ge",
				Typ:        plan.Type{Id: int32(types.T_varchar), Width: 16, Charset: uint32(types.CharsetUTF8MB4Bin)},
				Default:    &plan.Default{NullAbility: true, OriginString: "null"},
				GeneratedCol: &plan.GeneratedCol{
					OriginString: "concat(e, '!')", IsStored: true, Expr: &plan.Expr{},
				},
			},
			{
				Name:       "gs",
				OriginName: "gs",
				Typ:        plan.Type{Id: int32(types.T_varchar), Width: 16, Charset: uint32(types.CharsetUTF8MB4Bin)},
				Default:    &plan.Default{NullAbility: true, OriginString: "null"},
				GeneratedCol: &plan.GeneratedCol{
					OriginString: "concat(s, '!')", IsStored: true, Expr: &plan.Expr{},
				},
			},
		},
	}
	emission, ok := tableDumpReleasedV1Emission(def)
	require.True(t, ok, "the archived release table family must render")
	require.Equal(t,
		"CREATE TABLE `__table_dump_target__` (\n"+
			"  `id` int NOT NULL,\n"+
			"  `e` enum('a','b') DEFAULT NULL,\n"+
			"  `s` set('a','b') DEFAULT NULL,\n"+
			"  `ge` varchar(16) GENERATED ALWAYS AS (concat(e, '!')) STORED,\n"+
			"  `gs` varchar(16) GENERATED ALWAYS AS (concat(s, '!')) STORED,\n"+
			"  PRIMARY KEY (`id`)\n"+
			")",
		emission)
	hash, err := tableDumpReleasedV1Fingerprint(def)
	require.NoError(t, err)
	require.Equal(t,
		"52c86213bd12c006b4e4178567945461e0077afa97cbee547be176eb977b81e0",
		hash,
		"the deterministic emission must reproduce the measured released fingerprint")

	// Field changes must not collapse distinct target schemas: shifting a
	// member list changes the emitted text.
	shifted := proto.Clone(def).(*plan.TableDef)
	shifted.Cols[1].Typ.Enumvalues = "a,b,c"
	shiftedEmission, ok := tableDumpReleasedV1Emission(shifted)
	require.True(t, ok)
	require.NotEqual(t, emission, shiftedEmission)

	// Unproven shapes refuse instead of guessing: an explicit default, a
	// column comment, a secondary index, and a composite primary key all
	// leave the proven family and keep the strict schema gate applied.
	explicitDefault := proto.Clone(def).(*plan.TableDef)
	explicitDefault.Cols[2].Default.OriginString = "0"
	refused, err := tableDumpReleasedV1Fingerprint(explicitDefault)
	require.NoError(t, err)
	require.Empty(t, refused)

	commented := proto.Clone(def).(*plan.TableDef)
	commented.Cols[0].Comment = "keep"
	refused, err = tableDumpReleasedV1Fingerprint(commented)
	require.NoError(t, err)
	require.Empty(t, refused)

	indexed := proto.Clone(def).(*plan.TableDef)
	indexed.Indexes = []*plan.IndexDef{{IndexName: "idx"}}
	refused, err = tableDumpReleasedV1Fingerprint(indexed)
	require.NoError(t, err)
	require.Empty(t, refused)

	composite := proto.Clone(def).(*plan.TableDef)
	composite.Pkey.Names = []string{"id", "e"}
	composite.Pkey.PkeyColName = catalog.CPrimaryKeyColName
	refused, err = tableDumpReleasedV1Fingerprint(composite)
	require.NoError(t, err)
	require.Empty(t, refused)

	// The discovered collation discriminators, traced to the historic bytes:
	// the release emitted its own bytewise default text clause-less, while
	// the historical explicit utf8mb4_bin declaration carried a scale marker
	// (UTF8MB4BinColumnScale) that no longer exists in current identity
	// bytes — current columns carry only the collation identity, and this
	// system replays the era's bytewise text as utf8mb4_bin. The bin
	// identity therefore remains the proven clause-less family; an explicit
	// general_ci identity would change the comparison regime and refuses
	// instead of collapsing onto the released fingerprint.
	binIdentity := proto.Clone(def).(*plan.TableDef)
	require.True(t, binIdentity.Cols[3].Typ.Charset == uint32(types.CharsetUTF8MB4Bin))
	binEmission, ok := tableDumpReleasedV1Emission(binIdentity)
	require.True(t, ok)
	require.Equal(t, emission, binEmission)
	binHash, err := tableDumpReleasedV1Fingerprint(binIdentity)
	require.NoError(t, err)
	require.Equal(t, hash, binHash,
		"the era-default bytewise identity renders within the proven clause-less family")

	generalCI := proto.Clone(def).(*plan.TableDef)
	generalCI.Cols[3].Typ.Charset = uint32(types.CharsetUTF8)
	fingerprintRefused, err := tableDumpReleasedV1Fingerprint(generalCI)
	require.NoError(t, err)
	require.Empty(t, fingerprintRefused,
		"a general_ci identity never reproduces the released implicit fingerprint")

	unprovedCollation := proto.Clone(def).(*plan.TableDef)
	unprovedCollation.Cols[4].Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
	refused, err = tableDumpReleasedV1Fingerprint(unprovedCollation)
	require.NoError(t, err)
	require.Empty(t, refused)

	// A fenced collation revision with equal Charset bytes is a differing
	// effective revision: the live probe proved the post-ALTER family
	// reachable — the table carried CollationVersion V1 while the columns'
	// Charset bytes stayed equal — and that family took the legacy fallback
	// before the revision pin. Both revision dimensions now refuse.
	fencedTable := proto.Clone(def).(*plan.TableDef)
	fencedTable.CollationVersion = 1
	refused, err = tableDumpReleasedV1Fingerprint(fencedTable)
	require.NoError(t, err)
	require.Empty(t, refused)

	fencedColumn := proto.Clone(def).(*plan.TableDef)
	fencedColumn.Cols[3].Typ.CollationVersion = 1
	refused, err = tableDumpReleasedV1Fingerprint(fencedColumn)
	require.NoError(t, err)
	require.Empty(t, refused)
}
