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
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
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
	rel.EXPECT().GetPrimaryKeys(gomock.Any()).Return([]*engine.Attribute{{
		Name: "id",
		Type: types.T_int64.ToType(),
	}}, nil)

	staleCtx, cancelStale := context.WithCancel(context.Background())
	cancelStale()
	ses.proc.Ctx = staleCtx
	requestCtx := context.WithValue(context.Background(), tableDumpRequestContextKey{}, "request")

	var locked []uint64
	stub := gostub.Stub(&lockTableForTableDump, func(
		ctx context.Context,
		_ engine.Engine,
		_ *process.Process,
		tableID uint64,
		_ types.Type,
		_ bool,
	) error {
		require.NoError(t, ctx.Err())
		require.Equal(t, "request", ctx.Value(tableDumpRequestContextKey{}))
		locked = append(locked, tableID)
		return nil
	})
	defer stub.Reset()

	err := lockTableDumpLoadTargets(requestCtx, ses, []tableDumpRelationRef{{relation: rel}})
	require.NoError(t, err)
	require.Equal(t, []uint64{42, tableDumpObjectInstallLockTableID}, locked)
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
	ses := newSes(ctrl)
	defer ses.Close()
	mockAuthorizationUser(t, ses)
	allowed, _, err := authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, dump, dumpPriv)
	require.NoError(t, err)
	require.True(t, allowed)
	ses.GetTenantInfo().SetDefaultRole("readonly")
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, dump, dumpPriv)
	require.NoError(t, err)
	require.False(t, allowed)
	ses.SetTenantInfo(&TenantInfo{Tenant: "tenant", TenantID: 10, User: "admin", UserID: 2, DefaultRole: accountAdminRoleName, DefaultRoleID: accountAdminRoleID})
	mockAuthorizationUser(t, ses)
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, dump, dumpPriv)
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
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, load, loadPriv)
	require.NoError(t, err)
	require.True(t, allowed)
	ses.GetTenantInfo().SetDefaultRole("readonly")
	allowed, _, err = authenticateUserCanExecuteStatementWithObjectTypeNone(context.Background(), ses, load, loadPriv)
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

	refs, err := getTableDumpRelations(context.Background(), ses, "tpch", master, tableDumpFormatVersion)
	require.NoError(t, err)
	require.Len(t, refs, 2)
	require.Equal(t, "main", refs[0].Role)
	require.Equal(t, "index", refs[1].Role)
	require.Equal(t, "idx", refs[1].IndexName)
	require.NotEmpty(t, refs[0].SchemaHash)
	require.NotEmpty(t, refs[1].SchemaHash)
	require.Equal(t, tableDumpRelationKey("index", "idx", "regular"), "index\x00idx\x00regular")
}

func TestValidateTableDumpRelationsRejectsHiddenAutoIncrement(t *testing.T) {
	ctrl := gomock.NewController(t)
	rel := mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{
		Name: "__fulltext", Cols: []*plan.ColDef{{
			Name: catalog.FakePrimaryKeyColName,
			Typ:  plan.Type{Id: int32(types.T_uint64), AutoIncr: true},
		}},
	})
	err := validateTableDumpRelations(context.Background(), []tableDumpRelationRef{{relation: rel}}, tableDumpFormatVersion)
	require.ErrorContains(t, err, "auto-increment")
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
	_, err = getTableDumpRelations(context.Background(), ses, "tpch", rel, tableDumpFormatVersion)
	require.Error(t, err)

	def := &plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{}}},
	}
	rel = mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def)
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(nil, errors.New("database failed"))
	_, err = getTableDumpRelations(context.Background(), ses, "tpch", rel, tableDumpFormatVersion)
	require.Error(t, err)

	def.Indexes = []*plan.IndexDef{{IndexName: "idx", IndexTableName: "__idx"}}
	rel = mock_frontend.NewMockRelation(ctrl)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(def)
	rel.EXPECT().GetTableName().Return("orders")
	db = mock_frontend.NewMockDatabase(ctrl)
	eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
	db.EXPECT().Relation(gomock.Any(), "__idx", nil).Return(nil, errors.New("index relation failed"))
	_, err = getTableDumpRelations(context.Background(), ses, "tpch", rel, tableDumpFormatVersion)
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
	_, err := getTableDumpRelations(context.Background(), ses, "tpch", rel, tableDumpFormatVersion)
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
	rel.EXPECT().Write(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, bat any) error {
		require.NotNil(t, bat)
		return nil
	}).Times(1)
	rel.EXPECT().Delete(gomock.Any(), gomock.Any(), "").DoAndReturn(func(ctx context.Context, bat any, _ string) error {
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
	def := &plan.TableDef{
		Name: "orders",
		Cols: []*plan.ColDef{{
			Name: "o_orderkey", Typ: plan.Type{Id: int32(types.T_int64)},
			Default: &plan.Default{},
		}},
	}
	t.Run("full", func(t *testing.T) { testHandleLoadTable(t, def, def, false, false, "") })
	t.Run("metadata only", func(t *testing.T) { testHandleLoadTable(t, def, def, false, true, "") })
}

func TestHandleLoadTableExpressionSemantics(t *testing.T) {
	build := func(t *testing.T, sql string) *plan.TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := sqlplan.BuildPlan(sqlplan.NewMockOptimizer(false).CurrentContext(), stmt, false)
		require.NoError(t, err)
		def := built.GetDdl().GetCreateTable().GetTableDef()
		def.Createsql = sql
		return def
	}
	findDate := func(t *testing.T, expr *plan.Expr) *plan.Expr {
		t.Helper()
		for fn := expr.GetF(); fn != nil; fn = expr.GetF() {
			fid, _ := function.DecodeOverloadID(fn.Func.Obj)
			if fid == function.STR_TO_DATE {
				return fn.Args[2]
			}
			expr = fn.Args[0]
		}
		t.Fatal("missing STR_TO_DATE binding")
		return nil
	}
	const ddl = "create table orders (id int primary key, raw varchar(64), " +
		"g date as (str_to_date(raw, '%Y-%m-%d %j')) stored, " +
		"constraint `a'b` check (str_to_date(raw, '%Y-%m-%d %j') = '2024-02-20'))"
	fresh := build(t, ddl)
	legacyGenerated := sqlplan.DeepCopyTableDef(fresh, true)
	legacyCheck := sqlplan.DeepCopyTableDef(fresh, true)
	for _, marker := range []*plan.Expr{
		findDate(t, legacyGenerated.Cols[2].GeneratedCol.Expr),
		findDate(t, legacyCheck.Checks[0].Check),
	} {
		marker.Expr = &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}
	}
	legacy := sqlplan.DeepCopyTableDef(legacyGenerated, true)
	legacy.Checks = legacyCheck.Checks
	oldHash, err := tableSchemaHash(legacy)
	require.NoError(t, err)
	legacyHash, err := tableSchemaHashForVersion(legacy, tableDumpFormatVersion)
	require.NoError(t, err)
	require.Equal(t, oldHash, legacyHash)
	newHash, err := tableSchemaHashForVersion(fresh, tableDumpFormatVersion)
	require.NoError(t, err)
	require.NotEqual(t, legacyHash, newHash)

	repaired := build(t, "create table orders(id int primary key, g int as (`a b` + 1) stored, `a b` int)")
	released := sqlplan.DeepCopyTableDef(repaired, true)
	released.Cols[1].GeneratedCol.OriginString = "(a b + 1)"
	identifier := build(t, "create table orders(id int primary key, `1` int, g int as (`1` + 1) stored)")
	releasedIdentifier := sqlplan.DeepCopyTableDef(identifier, true)
	releasedIdentifier.Cols[2].GeneratedCol.OriginString = "(1 + 1)"
	literal := build(t, "create table orders(id int primary key, `1` int, g int as (1 + 1) stored)")
	checkOnly := build(t, "create table orders(id int primary key, `1` int, constraint pos check (`1` > 0))")
	unrelated := build(t, "create table orders(id int primary key, `1` int, g int as (id) stored)")
	longerNumber := build(t, "create table orders(id int primary key, `1` int, g int as (id + 11) stored)")
	stringLiteral := build(t, "create table orders(id int primary key, `1` int, g varchar(8) as (concat('1', id)) stored)")
	castWidth := build(t, "create table orders(id int primary key, `1` int, g char(1) as (cast(id as char(1))) stored)")
	varcharWidth := build(t, "create table orders(id int primary key, `1` int, g varchar(1) as (cast(id as varchar(1))) stored)")
	decimalScale := build(t, "create table orders(id int primary key, `1` int, `2` int, g decimal(10, 2) as (cast(id as decimal(10, 2))) stored)")
	decimalPrecision := build(t, "create table orders(id int primary key, `10` int, g decimal(10, 2) as (cast(id as decimal(10, 2))) stored)")
	castOperand := build(t, "create table orders(id int primary key, `1` int, g char(1) as (cast(1 + 1 as char(1))) stored)")
	for _, tc := range []struct {
		name           string
		source, target *plan.TableDef
		released       bool
		wantError      string
	}{
		{"released same mode", legacy, legacy, true, ""},
		{"new same mode", fresh, fresh, false, ""},
		{"released to fresh", legacy, fresh, true, "expression bindings do not match"},
		{"new to legacy generated", fresh, legacyGenerated, false, "expression bindings do not match"},
		{"new to legacy check", fresh, legacyCheck, false, "expression bindings do not match"},
		{"released origin to repaired", released, repaired, true, ""},
		{"repaired origin to released", repaired, released, false, ""},
		{"released cast char width", castWidth, castWidth, true, ""},
		{"released cast varchar width", varcharWidth, varcharWidth, true, ""},
		{"released cast decimal scale", decimalScale, decimalScale, true, ""},
		{"released cast decimal precision", decimalPrecision, decimalPrecision, true, ""},
		{"released cast ambiguous operand", castOperand, castOperand, true, "expression bindings do not match"},
		{"unprofiled ambiguous literal", literal, literal, true, "expression bindings do not match"},
		{"unprofiled numeric identifier rejected", releasedIdentifier, identifier, true, "expression bindings do not match"},
		{"unprofiled numeric literal rejected", releasedIdentifier, literal, true, "expression bindings do not match"},
		{"released generated expression with unrelated numeric identifier", unrelated, unrelated, true, ""},
		{"released larger numeric token with unrelated numeric identifier", longerNumber, longerNumber, true, ""},
		{"released string literal with unrelated numeric identifier", stringLiteral, stringLiteral, true, ""},
		{"released check with quoted numeric identifier", checkOnly, checkOnly, true, ""},
		{"profiled numeric identifier preserved", releasedIdentifier, identifier, false, ""},
		{"numeric identifier differs from literal", releasedIdentifier, literal, false, "expression bindings do not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testHandleLoadTable(t, tc.source, tc.target, tc.released, false, tc.wantError)
		})
	}
}

func testHandleLoadTable(t *testing.T, source, target *plan.TableDef, released, metadataOnly bool, wantError string) {
	t.Helper()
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
	ses.proc.Base.TxnOperator = txnOp
	dbCalls := 1
	if wantError == "" {
		dbCalls++
		rel.EXPECT().GetTableName().Return("orders")
		rel.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).AnyTimes()
		rel.EXPECT().GetPrimaryKeys(gomock.Any()).Return([]*engine.Attribute{{Type: types.T_int64.ToType()}}, nil)
		rel.EXPECT().Rows(gomock.Any()).DoAndReturn(func(context.Context) (uint64, error) {
			require.True(t, targetsLocked.Load())
			return 0, nil
		})
		rel.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil)
	}
	eng.EXPECT().Database(gomock.Any(), "tpch", txnOp).Return(db, nil).Times(dbCalls)
	db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(rel, nil)
	rel.EXPECT().GetTableDef(gomock.Any()).Return(target).AnyTimes()
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(workspace).AnyTimes()

	object := newTableDumpTestObject(t, false)
	content := []byte("immutable object fixture")
	object.Size = int64(len(content))
	object.SHA256 = fmt.Sprintf("%x", sha256.Sum256(content))
	object.FixturePath = path.Join("objects", object.Name)
	dumpRoot := t.TempDir()
	dumpFS, err := fileservice.NewLocalETLFS("dump", dumpRoot)
	require.NoError(t, err)
	defer dumpFS.Close(t.Context())
	targetFS, err := fileservice.NewLocalETLFS("target", t.TempDir())
	require.NoError(t, err)
	defer targetFS.Close(t.Context())
	if metadataOnly {
		object.FixturePath = ""
		require.NoError(t, targetFS.Write(t.Context(), fileservice.IOVector{
			FilePath: object.Name,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: object.Size, Data: content}},
		}))
	} else {
		require.NoError(t, dumpFS.Write(context.Background(), fileservice.IOVector{
			FilePath: object.FixturePath,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: object.Size, Data: content}},
		}))
		require.NoError(t, dumpFS.Write(context.Background(), fileservice.IOVector{
			FilePath: tableDumpReadyName,
			Entries:  []fileservice.IOEntry{{Offset: 0, Size: 1, Data: []byte("1")}},
		}))
	}
	var schemaHash, profile string
	if released {
		schemaHash, err = tableSchemaHash(source)
		require.NoError(t, err)
	} else {
		schemaHash, err = tableSchemaHashForVersion(source, tableDumpFormatVersion)
		require.NoError(t, err)
		profile, _, err = tableDumpExpressionSemantics(source)
		require.NoError(t, err)
	}
	require.NoError(t, writeTableDumpJSON(context.Background(), dumpFS, tableDumpManifestName, &tableDumpManifest{
		Version: tableDumpFormatVersion, SourceDatabase: "tpch", SourceTable: "orders",
		SchemaHash: schemaHash, ExpressionSemantics: profile, MetadataOnly: metadataOnly,
		Relations: []tableDumpRelation{{Role: "main", SourceTable: "orders", SchemaHash: schemaHash, Objects: []tableDumpObject{object}}},
	}))

	stub := gostub.Stub(&GetObjectFSProvider, func(*Session) (fileservice.FileService, error) {
		return targetFS, nil
	})
	defer stub.Reset()
	var locked []uint64
	lockStub := gostub.Stub(&lockTableForTableDump, func(
		_ context.Context, _ engine.Engine, _ *process.Process, id uint64, _ types.Type, _ bool,
	) error {
		locked = append(locked, id)
		if id == tableDumpObjectInstallLockTableID {
			targetsLocked.Store(true)
		}
		return nil
	})
	defer lockStub.Reset()
	stmt := &tree.LoadTable{Table: tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil), Path: dumpRoot}
	err = handleLoadTable(context.Background(), ses, stmt)
	if wantError != "" {
		require.ErrorContains(t, err, wantError)
		require.False(t, targetsLocked.Load())
		require.Empty(t, workspace.trackedLoadFiles)
		require.Empty(t, workspace.protectedCloneFiles)
		_, err = targetFS.StatFile(t.Context(), object.Name)
		require.Error(t, err)
		return
	}
	require.NoError(t, err)
	require.Equal(t, []string{object.Name}, workspace.protectedCloneFiles)
	require.Equal(t, []uint64{42, tableDumpObjectInstallLockTableID}, locked)
	if metadataOnly {
		require.Empty(t, workspace.trackedLoadFiles)
	} else {
		require.Equal(t, []string{object.Name}, workspace.trackedLoadFiles)
	}
	require.NoError(t, verifyTableDumpObject(context.Background(), targetFS, object.Name, object.Size, object.SHA256))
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

	const ddl = "create table orders (id int primary key, ts timestamp(0), d datetime(6), constraint different check (ts <> d))"
	create, err := mysql.ParseOne(t.Context(), ddl, 1)
	require.NoError(t, err)
	defer create.Free()
	built, err := sqlplan.BuildPlan(sqlplan.NewMockOptimizer(false).CurrentContext(), create, false)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef()
	check := def.Checks[0].Check.GetF()
	require.True(t, function.IsFullPrecisionTemporalComparison(check.Func.Obj))
	legacy := sqlplan.DeepCopyTableDef(def, true)
	comparison := legacy.Checks[0].Check.GetF()
	comparison.Func.Obj = function.EncodeOverloadID(function.NOT_EQUAL, 0)
	comparison.Args[1].Typ = comparison.Args[0].Typ
	comparison.Args[1].GetF().Args[1].Typ = comparison.Args[0].Typ
	releasedHash, err := tableSchemaHash(legacy)
	require.NoError(t, err)
	legacyHash, err := tableSchemaHashForVersion(legacy, tableDumpFormatVersion)
	require.NoError(t, err)
	require.Equal(t, releasedHash, legacyHash)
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
	require.Len(t, manifest.Relations, 1)
	require.Len(t, manifest.Relations[0].Objects, 1)
	require.Equal(t, object.Name, manifest.Relations[0].Objects[0].Name)
	require.NoError(t, validateTableDumpTarget(def, manifest))
	require.ErrorContains(t, validateTableDumpTarget(legacy, manifest), "expression bindings do not match")
	// The released reader independently compares both hashes and ignores the
	// additive field. The legacy renderer alone hashes the two schemas alike.
	rawHash, err := tableSchemaHash(def)
	require.NoError(t, err)
	require.Equal(t, releasedHash, rawHash)
	require.NotEqual(t, releasedHash, manifest.SchemaHash)
	require.NotEqual(t, releasedHash, manifest.Relations[0].SchemaHash)
	require.Equal(t, manifest.SchemaHash, manifest.Relations[0].SchemaHash)
	_, err = dumpFS.StatFile(context.Background(), tableDumpReadyName)
	require.NoError(t, err)
}

func TestHandleDumpTableRejectsUnsupportedSchemas(t *testing.T) {
	for _, tc := range []struct {
		name string
		def  *plan.TableDef
	}{
		{name: "partition", def: &plan.TableDef{Name: "orders", Partition: &plan.Partition{}}},
		{name: "auto-increment", def: &plan.TableDef{Name: "orders", Cols: []*plan.ColDef{{Typ: plan.Type{AutoIncr: true}}}}},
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
			defer ses.Close()
			ses.SetDatabaseName("tpch")
			eng := mock_frontend.NewMockEngine(ctrl)
			db := mock_frontend.NewMockDatabase(ctrl)
			rel := mock_frontend.NewMockRelation(ctrl)
			ses.txnHandler.storage = eng
			eng.EXPECT().Database(gomock.Any(), "tpch", gomock.Any()).Return(db, nil)
			db.EXPECT().Relation(gomock.Any(), "orders", nil).Return(rel, nil)
			rel.EXPECT().GetTableDef(gomock.Any()).Return(tc.def)
			err := handleDumpTable(context.Background(), ses, &tree.DumpTable{
				Table: tree.NewTableName("orders", tree.ObjectNamePrefix{}, nil), Path: t.TempDir(),
			})
			require.Error(t, err)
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
			rel.EXPECT().GetTableDef(gomock.Any()).Return(tc.def)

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
		Role: "main", Objects: []tableDumpObject{{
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

	require.NoError(t, writeTableDumpJSON(ctx, fs, tableDumpManifestName, &tableDumpManifest{Version: tableDumpDomainVersion + 1}))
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
			"unknown_relation_field": [{"ignored": true}],
			"objects": [{"name": "object"}]
		}]
	}`))
	require.NoError(t, err)
	require.Equal(t, "db", manifest.SourceDatabase)
	require.Equal(t, "src", manifest.SourceTable)
	require.True(t, manifest.MetadataOnly)
	require.Len(t, manifest.Relations, 1)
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
		{name: "invalid-object", data: `{"relations":[{"objects":[1]}]}`},
		{name: "trailing-data", data: `{} {}`},
		{name: "truncated-unknown-value", data: `{"unknown":[1,`},
		{name: "truncated-relations", data: `{"relations":[`},
		{name: "truncated-relation", data: `{"relations":[{"role":"main"`},
		{name: "truncated-objects", data: `{"relations":[{"objects":[`},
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

func TestTableDumpExpressionSemantics(t *testing.T) {
	def := &plan.TableDef{Name: "src", Cols: []*plan.ColDef{
		{Name: "d", Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6}, Default: &plan.Default{NullAbility: true}},
		{Name: "g", Typ: plan.Type{Id: int32(types.T_varchar), Width: 32}, Default: &plan.Default{NullAbility: true}},
	}}
	convert := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{
			Obj: function.EncodeOverloadID(function.CONVERT_TZ, 0), ObjName: "convert_tz",
		}}},
	}
	def.Cols[1].GeneratedCol = &plan.GeneratedCol{
		Expr: convert, IsStored: true, OriginString: "convert_tz(d,'+00:00','+14:01')",
	}
	cmp := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{
		Obj: function.EncodeOverloadID(function.EQUAL, 0), ObjName: "=",
	}}}}
	def.Checks = []*plan.CheckDef{{Name: "ck", Check: cmp, OriginSql: "d = cast('2024-01-02 03:04:05' as timestamp)"}}

	legacy, err := decodeTableDumpManifest([]byte(`{"version":1,"schema_hash":"released"}`))
	require.NoError(t, err)
	require.NoError(t, validateTableDumpExpressionBindings(def, legacy.ExpressionSemantics))
	textHash, err := tableSchemaHash(def)
	require.NoError(t, err)

	convert.Typ = plan.Type{Id: int32(types.T_datetime), Scale: 6}
	freshGen, released, err := tableDumpExpressionSemantics(def)
	require.NoError(t, err)
	require.False(t, released)
	require.True(t, strings.HasPrefix(freshGen, "v2:"))
	require.ErrorContains(t, validateTableDumpExpressionBindings(def, legacy.ExpressionSemantics), "expression bindings")
	convert.Typ.Id = int32(types.T_varchar)
	cmp.GetF().Func.Obj = function.EncodeOverloadID(function.EQUAL, function.TemporalComparisonOverload)
	freshCheck, released, err := tableDumpExpressionSemantics(def)
	require.NoError(t, err)
	require.False(t, released)
	require.True(t, strings.HasPrefix(freshCheck, "v2:"))
	require.NotEqual(t, freshGen, freshCheck)

	data, err := json.Marshal(tableDumpManifest{Version: 1, SchemaHash: textHash, ExpressionSemantics: freshCheck})
	require.NoError(t, err)
	manifest, err := decodeTableDumpManifest(data)
	require.NoError(t, err)
	def.Name = "dst"
	newHash, err := tableSchemaHash(def)
	require.NoError(t, err)
	require.Equal(t, manifest.SchemaHash, newHash)
	require.NoError(t, validateTableDumpExpressionBindings(def, manifest.ExpressionSemantics))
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
	clone.DefaultCharset = types.EnumCollationUTF8Bin
	clone.EnumUnsupportedDefault = &plan.EnumUnsupportedDefault{Charset: "latin1"}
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

func TestTableDumpExpressionBindingStructure(t *testing.T) {
	mock := sqlplan.NewMockOptimizer(false)
	build := func(condition string) *plan.TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), "create table src(id int primary key, `1` int, d datetime(6), "+
			"g datetime(6) generated always as (convert_tz(d,'+00:00',if("+condition+",'+01:00','+00:00'))) stored)", 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := sqlplan.BuildPlan(mock.CurrentContext(), stmt, false)
		require.NoError(t, err)
		return p.GetDdl().GetCreateTable().TableDef
	}
	source, literal := build("`1`"), build("1")
	schemaHash, err := tableSchemaHash(source)
	require.NoError(t, err)
	literalHash, err := tableSchemaHash(literal)
	require.NoError(t, err)
	// Minimal identifier quoting now keeps newly created numeric column names
	// distinct from literals in schema hashes; released v4.2.9 catalogs stored
	// both unquoted and rely on the v2 bound-expression profile.
	require.NotEqual(t, schemaHash, literalHash)
	legacySource := sqlplan.DeepCopyTableDef(source, true)
	sqlplan.FindColumn(legacySource.Cols, "g").GeneratedCol.OriginString =
		sqlplan.FindColumn(literal.Cols, "g").GeneratedCol.OriginString
	legacyHash, err := tableSchemaHash(legacySource)
	require.NoError(t, err)
	require.Equal(t, legacyHash, literalHash)
	legacyVersionedHash, err := tableSchemaHashForVersion(legacySource, tableDumpFormatVersion)
	require.NoError(t, err)
	literalVersionedHash, err := tableSchemaHashForVersion(literal, tableDumpFormatVersion)
	require.NoError(t, err)
	require.NotEqual(t, legacyVersionedHash, literalVersionedHash)
	profile, _, err := tableDumpExpressionSemantics(source)
	require.NoError(t, err)
	legacyProfile, _, err := tableDumpExpressionSemantics(legacySource)
	require.NoError(t, err)
	require.Equal(t, profile, legacyProfile)
	require.ErrorContains(t, validateTableDumpExpressionBindings(literal, profile), "expression bindings")

	for _, condition := range []string{"2", "cast(1 as decimal(8,2))", "cast(1 as char(8))"} {
		t.Run(condition, func(t *testing.T) {
			base, _, err := tableDumpExpressionSemantics(literal)
			require.NoError(t, err)
			require.ErrorContains(t, validateTableDumpExpressionBindings(build(condition), base), "expression bindings")
		})
	}

	// Model a LIKE/recreated table with different physical IDs and an extra
	// hidden column. The bound references still address the visible ordinals.
	recreated := sqlplan.DeepCopyTableDef(source, true)
	recreated.Name, recreated.TblId, recreated.DbId = "dst", 300, 100
	for i, col := range recreated.Cols {
		col.ColId = uint64(100 + i)
	}
	recreated.Cols = append([]*plan.ColDef{{Hidden: true}}, recreated.Cols...)
	gen := sqlplan.FindColumn(recreated.Cols, "g").GeneratedCol
	var moveReferences func(*plan.Expr)
	moveReferences = func(expr *plan.Expr) {
		if ref := expr.GetCol(); ref != nil {
			ref.ColPos++
			ref.Name, ref.TblName, ref.DbName = "dst.col", "dst", "other_db"
		}
		for _, arg := range expr.GetF().GetArgs() {
			moveReferences(arg)
		}
	}
	moveReferences(gen.Expr)
	require.NoError(t, validateTableDumpExpressionBindings(recreated, profile))

	// A literal binding is compatible with the released manifest. A reference
	// to the numeric identifier needs the bound profile to disambiguate it.
	legacy := &plan.TableDef{Cols: []*plan.ColDef{{Name: "1"}, {
		Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: &plan.Expr{Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}},
		}}},
	}}}
	require.NoError(t, validateTableDumpExpressionBindings(legacy, ""))
	legacy.Cols[1].GeneratedCol.Expr = &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}}
	require.ErrorContains(t, validateTableDumpExpressionBindings(legacy, ""), "expression bindings")
}

func TestTableDumpLegacyReferencedIdentifiers(t *testing.T) {
	mock := sqlplan.NewMockOptimizer(false)
	for _, tc := range []struct {
		condition string
		ambiguous string
	}{
		{"id > 0", ""},
		{"`select` > 0", "select > 0"},
		{"`1` > 0", "1 > 0"},
	} {
		t.Run(tc.condition, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "create table src(id int primary key, `select` int, `1` int, check ("+tc.condition+"))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := sqlplan.BuildPlan(mock.CurrentContext(), stmt, false)
			require.NoError(t, err)
			def := p.GetDdl().GetCreateTable().TableDef
			profile, legacyCompatible, err := tableDumpExpressionSemantics(def)
			require.NoError(t, err)
			require.NotEmpty(t, profile)
			require.True(t, legacyCompatible)
			if tc.ambiguous != "" {
				def.Checks[0].OriginSql = tc.ambiguous
				_, legacyCompatible, err := tableDumpExpressionSemantics(def)
				require.NoError(t, err)
				require.False(t, legacyCompatible)
			}
		})
	}
}

func TestTableDumpLegacyTemporalComparisonCompatibility(t *testing.T) {
	mock := sqlplan.NewMockOptimizer(false)
	build := func(ddl string) *plan.TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := sqlplan.BuildPlan(mock.CurrentContext(), stmt, false)
		require.NoError(t, err)
		return p.GetDdl().GetCreateTable().TableDef
	}
	hasSlot2 := func(expr *plan.Expr) bool {
		found := false
		var walk func(*plan.Expr)
		walk = func(e *plan.Expr) {
			if e == nil || found {
				return
			}
			if fn := e.GetF(); fn != nil {
				if fn.GetFunc() != nil && function.IsFullPrecisionTemporalComparison(fn.Func.Obj) {
					found = true
					return
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
		}
		walk(expr)
		return found
	}

	// Model a v4.2.9 unprofiled v1 manifest loaded into an independently
	// recreated candidate table whose CHECK binds slot 2.
	v429Manifest, err := decodeTableDumpManifest([]byte(`{"version":1,"schema_hash":"placeholder"}`))
	require.NoError(t, err)
	require.Empty(t, v429Manifest.ExpressionSemantics)

	for _, tc := range []struct {
		name           string
		ddl            string
		wantCompatible bool
	}{
		{
			name:           "datetime6 exact whole-second literal",
			ddl:            "create table dst(id int primary key, d datetime(6), check (d >= '2024-01-01 00:00:00'))",
			wantCompatible: true,
		},
		{
			name:           "datetime6 fractional literal",
			ddl:            "create table dst(id int primary key, d datetime(6), check (d >= '2024-01-01 00:00:00.123456'))",
			wantCompatible: true,
		},
		{
			name:           "datetime6 reversed operand order and null-safe equal",
			ddl:            "create table dst(id int primary key, d datetime(6), check ('2024-01-01 00:00:00' <=> d))",
			wantCompatible: true,
		},
		{
			name:           "datetime0 lossless whole-second literal",
			ddl:            "create table dst(id int primary key, d datetime(0), check (d >= '2024-01-01 00:00:00'))",
			wantCompatible: true,
		},
		{
			name:           "datetime3 lossless millisecond literal",
			ddl:            "create table dst(id int primary key, d datetime(3), check (d >= '2024-01-01 00:00:00.123000'))",
			wantCompatible: true,
		},
		{
			name:           "datetime6 between non-null literals",
			ddl:            "create table dst(id int primary key, d datetime(6), check (d between '2024-01-01 00:00:00' and '2024-12-31 23:59:59'))",
			wantCompatible: true,
		},
		{
			name:           "negative control: between zero-date lower bound under NO_ZERO_DATE",
			ddl:            "create table dst(id int primary key, d datetime(6), check (d between '0000-00-00 00:00:00' and '2024-12-31 23:59:59'))",
			wantCompatible: false,
		},
		{
			name:           "negative control: between zero-date upper bound under NO_ZERO_DATE",
			ddl:            "create table dst(id int primary key, d datetime(6), check (d between '2024-01-01 00:00:00' and '0000-00-00'))",
			wantCompatible: false,
		},
		{
			name:           "negative control: datetime0 precision-changing literal",
			ddl:            "create table dst(id int primary key, d datetime(0), check (d = '2024-01-01 00:00:00.123456'))",
			wantCompatible: false,
		},
		{
			name:           "negative control: datetime3 precision-changing literal",
			ddl:            "create table dst(id int primary key, d datetime(3), check (d = '2024-01-01 00:00:00.123456'))",
			wantCompatible: false,
		},
		{
			name:           "negative control: datetime0 dynamic varchar column",
			ddl:            "create table dst(id int primary key, d datetime(0), s varchar(32), check (d = s))",
			wantCompatible: false,
		},
		{
			name:           "negative control: mixed datetime6 vs timestamp0",
			ddl:            "create table dst(id int primary key, d datetime(6), check (d = cast('2024-01-01 00:00:00' as timestamp(0))))",
			wantCompatible: false,
		},
		{
			name:           "negative control: nullable between bounds",
			ddl:            "create table dst(id int primary key, d datetime(6), lo varchar(32), hi varchar(32), check (d between lo and hi))",
			wantCompatible: false,
		},
		{
			name:           "negative control: convert_tz inside temporal comparison",
			ddl:            "create table dst(id int primary key, d datetime(6), check (convert_tz(d, '+00:00', '+08:00') < '2025-01-01 00:00:00'))",
			wantCompatible: false,
		},
		{"timestamp6 exact literal", "create table dst(id int primary key, ts timestamp(6), check (ts >= '2024-01-01 00:00:00'))", true},
		{"timestamp0 lossless literal", "create table dst(id int primary key, ts timestamp(0), check (ts >= '2024-01-01 00:00:00'))", true},
		{"negative control: timestamp between zero-date lower bound under NO_ZERO_DATE", "create table dst(id int primary key, ts timestamp(6), check (ts between '0000-00-00 00:00:00' and '2024-12-31 23:59:59'))", false},
		{"negative control: timestamp0 precision-changing literal", "create table dst(id int primary key, ts timestamp(0), check (ts = '2024-01-01 00:00:00.123456'))", false},
		{"negative control: str_to_date inside comparison", "create table dst(id int primary key, d datetime(6), s varchar(32), check (str_to_date(s, '%Y-%m-%d %H:%i:%s') < '2025-01-01 00:00:00'))", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := build(tc.ddl)
			require.Len(t, candidate.Checks, 1)
			require.True(t, hasSlot2(candidate.Checks[0].Check), "expected slot-2 temporal comparison binding")

			// Verify schema hash is identical between a released slot-0 definition
			// and the freshly bound slot-2 candidate definition.
			released := sqlplan.DeepCopyTableDef(candidate, true)
			released.Name = "src"
			releasedHash, err := tableSchemaHashForVersion(released, 1)
			require.NoError(t, err)
			candidateHash, err := tableSchemaHashForVersion(candidate, 1)
			require.NoError(t, err)
			require.Equal(t, releasedHash, candidateHash)

			profile, legacyCompatible, err := tableDumpExpressionSemantics(candidate)
			require.NoError(t, err)
			require.True(t, strings.HasPrefix(profile, "v2:"))
			require.Equal(t, tc.wantCompatible, legacyCompatible)

			err = validateTableDumpExpressionBindings(candidate, v429Manifest.ExpressionSemantics)
			if tc.wantCompatible {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "expression bindings")
			}
			// A v2 profiled manifest with matching bindings always loads cleanly.
			require.NoError(t, validateTableDumpExpressionBindings(candidate, profile))
		})
	}
}
