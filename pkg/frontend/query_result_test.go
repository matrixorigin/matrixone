// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func newLocalETLFS(t *testing.T, fsName string) fileservice.FileService {
	dir := t.TempDir()
	fs, err := fileservice.NewLocalETLFS(fsName, dir)
	assert.Nil(t, err)
	return fs
}

func TestReadSavedLegacyEmptyQueryResult(t *testing.T) {
	ctx := t.Context()
	fs := newLocalETLFS(t, defines.SharedFileServiceName)
	defer fs.Close(ctx)
	owner := &TenantInfo{Tenant: "legacy", TenantID: 7, UserID: 9}
	now := time.Now()
	for _, tc := range []struct {
		name      string
		change    func(*catalog.Meta)
		valueType *plan.Type
		nullCount bool
		caller    *TenantInfo
		wantError bool
	}{
		{name: "verified empty", caller: owner},
		{name: "untyped NULL projection", caller: owner, valueType: &plan.Type{Id: int32(types.T_any)}},
		{name: "out of range column type", caller: owner, valueType: &plan.Type{Id: 256}, wantError: true},
		{name: "missing column type", caller: owner, wantError: true, change: func(m *catalog.Meta) {
			// ResultColDef.resultCols (1) contains a name (2), with no ColDef.typ (5).
			col := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), "untyped")
			m.Columns = string(protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), col))
		}},
		{name: "expired", caller: owner, wantError: true, change: func(m *catalog.Meta) {
			m.ExpiredTime = types.UnixToTimestamp(now.Add(-time.Minute).Unix())
		}},
		{name: "another user", caller: &TenantInfo{Tenant: owner.Tenant, TenantID: 7, UserID: 10}, wantError: true},
		{name: "another account", caller: &TenantInfo{Tenant: owner.Tenant, TenantID: 8, UserID: 9}, wantError: true},
		{name: "mismatched statement id", caller: owner, wantError: true, change: func(m *catalog.Meta) { m.QueryId = uuid.New() }},
		{name: "corrupt columns", caller: owner, wantError: true, change: func(m *catalog.Meta) { m.Columns = "\xff" }},
		{name: "missing columns", caller: owner, wantError: true, change: func(m *catalog.Meta) { m.Columns = "" }},
		{name: "no saved rows with nonempty original result", caller: owner, wantError: true, change: func(m *catalog.Meta) { m.QueryRowCount = 1 }},
		{name: "nonzero saved rows", caller: owner, wantError: true, change: func(m *catalog.Meta) { m.SaveRowCount = 1 }},
		{name: "nonzero size", caller: owner, wantError: true, change: func(m *catalog.Meta) { m.ResultSize = 1 }},
		{name: "null row count", caller: owner, nullCount: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := uuid.New()
			columns := &plan.ResultColDef{ResultCols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64), NotNullable: true}},
				{Name: "value", Typ: plan.Type{Id: int32(types.T_varchar), Width: 4}},
			}}
			if tc.valueType != nil {
				columns.ResultCols[1].Typ = *tc.valueType
			}
			encoded, err := columns.Marshal()
			require.NoError(t, err)
			meta := catalog.Meta{
				QueryId: id, AccountId: owner.TenantID, UserId: owner.UserID, Columns: string(encoded),
				CreateTime:  types.UnixToTimestamp(now.Add(-time.Hour).Unix()),
				ExpiredTime: types.UnixToTimestamp(now.Add(time.Hour).Unix()),
			}
			if tc.change != nil {
				tc.change(&meta)
			}
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			bat, err := buildQueryResultMetaBatch(&meta, mp)
			require.NoError(t, err)
			defer bat.Clean(mp)
			if tc.nullCount {
				bat.Vecs[catalog.SAVED_ROW_COUNT_IDX].SetNull(0)
			}
			writer, err := objectio.NewObjectWriterSpecial(objectio.WriterQueryResult, catalog.BuildQueryResultMetaPath(owner.Tenant, id.String()), fs)
			require.NoError(t, err)
			_, err = writer.Write(bat)
			require.NoError(t, err)
			_, err = writer.WriteEnd(ctx)
			require.NoError(t, err)

			prepared := &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{{
				NodeType:   plan.Node_EXTERNAL_SCAN,
				ExternScan: &plan.ExternScan{Type: int32(plan.ExternType_RESULT_SCAN)},
				TableDef:   &plan.TableDef{Name: id.String(), TableType: "query_result", Createsql: `{"Filepath":""}`},
			}}}}}
			ids, err := isResultQuery(nil, prepared)
			require.NoError(t, err)
			require.Equal(t, []string{id.String()}, ids, "the ordinary saved-result privilege check must see the legacy scan")
			executeErr := revalidatePreparedLegacyResults(ctx, fs, tc.caller, prepared)

			cols, path, err := readSavedQueryResult(ctx, fs, owner.Tenant, tc.caller, id.String())
			if tc.wantError {
				require.Error(t, err)
				require.Error(t, executeErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, executeErr)
			require.Equal(t, columns.ResultCols, cols)
			require.Empty(t, path)
		})
	}
}

func TestDumpLegacyEmptyResultChecksOriginalPlan(t *testing.T) {
	ctx := statistic.ContextWithStatsInfo(t.Context(), &statistic.StatsInfo{})
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	ses.proc.Base.SessionInfo.Account = sysAccountName
	ses.proc.Base.SessionInfo.Role = moAdminRoleName
	id := uuid.New()
	ses.SetStmtId(id)
	ses.createdTime = time.Now()
	ses.expiredTime = ses.createdTime.Add(time.Hour)
	ses.rs = &plan.ResultColDef{ResultCols: []*plan.ColDef{
		{Name: "value", Typ: plan.Type{Id: int32(types.T_varchar)}},
	}}
	// A restricted projection lets us exercise the saved plan's privilege
	// check without a catalog or a role rule. The plan is never executed.
	ses.ast = &tree.Select{}
	ses.p = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{
		StmtType: plan.Query_SELECT,
		Nodes: []*plan.Node{{
			NodeType: plan.Node_PROJECT,
			ProjectList: []*plan.Expr{{Expr: &plan.Expr_F{F: &plan.Function{
				Func: &plan.ObjectRef{ObjName: "mo_ctl"},
			}}}},
		}},
	}}}
	require.NoError(t, saveMeta(ctx, ses))

	cfg := newDiffCSVUserConfig()
	cfg.QueryId = id.String()
	cfg.FilePath = "SHARED:/legacy-header.csv"
	cfg.Header = true
	owner := ses.GetTenantInfo()
	owner.SetDefaultRole(publicRoleName)
	owner.SetDefaultRoleID(publicRoleID)
	require.ErrorContains(t, doDumpQueryResult(ctx, ses, cfg), "do not have privilege")
	fs := getPu(ses.GetService()).FileService
	_, err := fs.StatFile(ctx, cfg.FilePath)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "unexpected output after denial: %v", err)

	owner.SetDefaultRole(moAdminRoleName)
	owner.SetDefaultRoleID(moAdminRoleID)
	require.NoError(t, doDumpQueryResult(ctx, ses, cfg))
	file, err := fs.StatFile(ctx, cfg.FilePath)
	require.NoError(t, err)
	require.Equal(t, int64(len("value\n")), file.Size)
}

func TestSaveUntypedEmptyQueryResultUsesMetadata(t *testing.T) {
	ctx := t.Context()
	ses := newValidateSession(t)
	fs := installReturningAccountingFileService(t, ses)
	owner := &TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID}
	ses.SetTenantInfo(owner)
	id := uuid.New()
	ses.SetStmtId(id)
	ses.limitResultSize = 1
	ses.createdTime = time.Now()
	ses.expiredTime = ses.createdTime.Add(time.Hour)
	ses.rs = &plan.ResultColDef{ResultCols: []*plan.ColDef{
		{Name: "typed", Typ: plan.Type{Id: int32(types.T_int64)}},
		{Name: "untyped", Typ: plan.Type{Id: int32(types.T_any)}},
	}}
	empty := batch.NewWithSize(len(ses.rs.ResultCols))
	for i, col := range ses.rs.ResultCols {
		empty.Vecs[i] = vector.NewVec(vector.ProtoTypeToType(col.Typ))
	}
	defer empty.Clean(ses.GetMemPool())

	require.NoError(t, saveBatch(ctx, ses, empty))
	require.Zero(t, ses.blockIdx)
	require.NoError(t, saveMeta(ctx, ses))
	cols, path, err := readSavedQueryResult(ctx, fs, owner.Tenant, owner, id.String())
	require.NoError(t, err)
	require.Empty(t, path)
	require.Equal(t, ses.rs.ResultCols, cols)
}

// Tests that seed a synthetic role policy can use it without a storage engine
// or a logtail subscription. Empty seeds are meaningful for protocol fixtures.
func stubSeededRoleRuleCache(t *testing.T) {
	t.Helper()
	previous := captureRoleRuleCache
	captureRoleRuleCache = func(ctx context.Context, ses *Session) (*roleRuleCache, error) {
		ses.ruleCacheMu.RLock()
		cache := ses.ruleCache
		ses.ruleCacheMu.RUnlock()
		if cache != nil {
			return cache, nil
		}
		return previous(ctx, ses)
	}
	t.Cleanup(func() { captureRoleRuleCache = previous })
}

func newTestSession(t *testing.T, ctrl *gomock.Controller) *Session {
	stubSeededRoleRuleCache(t)
	var err error
	var testPool *mpool.MPool
	//parameter
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	_, err = toml.DecodeFile("test/system_vars_config.toml", pu.SV)
	assert.Nil(t, err)
	pu.SV.SetDefaultValues()
	pu.SV.SaveQueryResult = "on"
	testPool, err = mpool.NewMPool("testPool", pu.SV.GuestMmuLimitation, mpool.NoFixed)
	if err != nil {
		assert.Nil(t, err)
	}
	//file service
	pu.FileService = newLocalETLFS(t, defines.SharedFileServiceName)
	setPu("", pu)
	setSessionAlloc("", NewLeakCheckAllocator())
	//io session

	ioses, err := NewIOSession(&testConn{}, pu, "")
	assert.Nil(t, err)
	proto := NewMysqlClientProtocol("", 0, ioses, 1024, pu.SV)

	testutil.SetupAutoIncrService("")
	//new session
	ses := NewSession(context.TODO(), "", proto, testPool)
	catalog.SetupDefines("")
	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        rootID,
		DefaultRoleID: moAdminRoleID,
	}
	ses.SetTenantInfo(tenant)
	ses.ruleCache = &roleRuleCache{}

	stubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
	defer stubs.Reset()
	_ = ses.InitSystemVariables(context.TODO(), nil)
	ses.mrs = &MysqlResultSet{}

	return ses
}

func newBatch(ts []types.Type, rows int, proc *process.Process) *batch.Batch {
	bat := batch.NewWithSize(len(ts))
	bat.SetRowCount(rows)
	for i, typ := range ts {
		switch typ.Oid {
		case types.T_int8:
			vec, _ := proc.AllocVectorOfRows(typ, rows, nil)
			vs := vector.MustFixedColWithTypeCheck[int8](vec)
			for j := range vs {
				vs[j] = int8(j)
			}
			bat.Vecs[i] = vec
		default:
			panic("invalid type")
		}
	}
	return bat
}

func TestBuildQueryResultMetaBatchCleansPartialBatchOnAppendFailure(t *testing.T) {
	originalCapLimit := mpool.CapLimit
	mpool.CapLimit = 128
	t.Cleanup(func() { mpool.CapLimit = originalCapLimit })

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	meta := &catalog.Meta{Statement: strings.Repeat("x", 256)}
	result, err := buildQueryResultMetaBatch(meta, mp)
	require.Error(t, err)
	require.Nil(t, result)

	// Retain the helper input so the test can observe Batch.Clean's terminal
	// state directly; 4.2 does not account Go-heap-backed vectors in CurrNB.
	bat := batch.NewWithSize(len(catalog.MetaColTypes))
	_, err = populateQueryResultMetaBatch(bat, meta, mp)
	require.Error(t, err)
	require.Nil(t, bat.Vecs)
	require.Nil(t, bat.Attrs)
}

func TestQueryResultEligibilityBySource(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	require.NoError(t, ses.SetSessionSysVar(t.Context(), "save_query_result", int8(1)))
	ses.ast = &tree.Select{}
	ses.blockIdx = 1 // Eligibility only; configuration initialization is covered separately.
	for _, kind := range []string{"Select", "Show"} {
		for _, source := range []string{constant.ExternSql, constant.CloudUserSql, constant.CloudNoUserSql, constant.InternalSql} {
			t.Run(kind+"/"+source, func(t *testing.T) {
				ses.SetStmtType(kind)
				ses.SetSqlSourceType(source)
				want := source == constant.CloudUserSql || kind == "Show" && source == constant.ExternSql
				require.Equal(t, want, canSaveQueryResult(t.Context(), ses))
			})
		}
	}
}

func Test_saveQueryResultMeta(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			var err error
			var files []resultFileInfo
			//prepare session
			ses := newTestSession(t, ctrl)
			ses.proc.Base.SessionInfo.Account = sysAccountName
			ses.proc.Base.SessionInfo.Role = moAdminRoleName
			_ = ses.SetSessionSysVar(context.TODO(), "save_query_result", int8(1))
			defer ses.Close()

			const blockCnt int = 3

			tenant := &TenantInfo{
				Tenant:   sysAccountName,
				TenantID: sysAccountID,
			}
			ses.SetTenantInfo(tenant)
			proc := testutil.NewProcess(t)
			proc.Base.FileService = getPu("").FileService

			proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
			ses.GetTxnCompileCtx().execCtx = &ExecCtx{
				reqCtx: context.TODO(),
				proc:   proc,
			}

			//three columns
			typs := []types.Type{
				types.T_int8.ToType(),
				types.T_int8.ToType(),
				types.T_int8.ToType(),
			}

			colDefs := make([]*plan.ColDef, len(typs))
			for i, ty := range typs {
				colDefs[i] = &plan.ColDef{
					Name: fmt.Sprintf("a_%d", i),
					Typ: plan.Type{
						Id:    int32(ty.Oid),
						Scale: ty.Scale,
						Width: ty.Width,
					},
				}
			}

			ses.rs = &plan.ResultColDef{
				ResultCols: colDefs,
			}

			testUUID := uuid.NullUUID{}.UUID
			ses.tStmt = &motrace.StatementInfo{
				StatementID: testUUID,
			}

			ctx := context.Background()
			asts, err := parsers.Parse(ctx, dialect.MYSQL, "select a,b,c from t", 1)
			assert.Nil(t, err)

			ses.ast = asts[0]
			ses.p = &plan.Plan{}

			yes := canSaveQueryResult(ctx, ses)
			assert.True(t, yes)

			//result string
			wantResult := "0,0,0\n1,1,1\n2,2,2\n0,0,0\n1,1,1\n2,2,2\n0,0,0\n1,1,1\n2,2,2\n"
			//save blocks

			for i := 0; i < blockCnt; i++ {
				data := newBatch(typs, blockCnt, proc)
				err = saveBatch(ctx, ses, data)
				assert.Nil(t, err)
			}

			//save result meta
			err = saveMeta(ctx, ses)
			assert.Nil(t, err)

			retColDef, path, err := openResultMeta(ctx, ses, testUUID.String())
			assert.Nil(t, err)
			assert.NotNil(t, retColDef)

			files, err = getResultFiles(ctx, proc.Base.FileService, testUUID.String(), path)
			assert.Nil(t, err)
			assert.Equal(t, len(files), blockCnt)
			for i := 0; i < blockCnt; i++ {
				assert.NotEqual(t, files[i].size, int64(0))
				assert.Equal(t, files[i].blockIndex, int64(i+1))
			}

			//dump
			exportFilePath := fileservice.JoinPath(defines.SharedFileServiceName, "/block3.csv")
			ep := &tree.ExportParam{
				Outfile:  true,
				QueryId:  testUUID.String(),
				FilePath: exportFilePath,
				Fields: &tree.Fields{
					Terminated: &tree.Terminated{
						Value: ",",
					},
					EnclosedBy: &tree.EnclosedBy{
						Value: '"',
					},
				},
				Lines: &tree.Lines{
					TerminatedBy: &tree.Terminated{
						Value: "\n",
					},
				},
				MaxFileSize: 0,
				Header:      false,
				ForceQuote:  nil,
			}
			err = doDumpQueryResult(ctx, ses, ep)
			assert.Nil(t, err)

			fs := getPu("").FileService

			//csvBuf := &bytes.Buffer{}
			var r io.ReadCloser
			err = fs.Read(ctx, &fileservice.IOVector{
				FilePath: exportFilePath,
				Entries: []fileservice.IOEntry{
					{
						Offset: 0,
						Size:   -1,
						//WriterForRead: csvBuf,
						ReadCloserForRead: &r,
					},
				},
			})
			assert.Nil(t, err)
			content, err := io.ReadAll(r)
			assert.Nil(t, err)
			assert.Nil(t, r.Close())
			assert.Equal(t, wantResult, string(content))
			//fmt.Println(string(content))
		},
	)
}

func Test_getFileSize(t *testing.T) {
	files := []fileservice.DirEntry{
		{Name: "a", IsDir: false, Size: 1},
	}
	assert.Equal(t, int64(1), getFileSize(files, "a"))
	assert.Equal(t, int64(-1), getFileSize(files, "b"))
}

func Test_checkPrivilege(t *testing.T) {
	convey.Convey("checkPrivilege error test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		uuids := []string{
			"xxxxx#####01",
		}
		ctx := context.Background()
		_, err := checkPrivilege("", uuids, ctx, ses)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestGetQueryResultMetaKeepsOriginCase(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ses := newTestSession(t, ctrl)
			_ = ses.SetSessionSysVar(context.TODO(), "save_query_result", int8(1))
			defer ses.Close()

			tenant := &TenantInfo{
				Tenant:   sysAccountName,
				TenantID: sysAccountID,
			}
			ses.SetTenantInfo(tenant)

			proc := testutil.NewProcess(t)
			proc.Base.FileService = getPu("").FileService
			proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
			ses.GetTxnCompileCtx().execCtx = &ExecCtx{
				reqCtx: context.TODO(),
				proc:   proc,
				ses:    ses,
			}

			colDefs := []*plan.ColDef{
				{Name: "AbC", Typ: plan.Type{Id: int32(types.T_int8)}},
				{Name: "DeF", Typ: plan.Type{Id: int32(types.T_int8)}},
			}
			ses.rs = &plan.ResultColDef{ResultCols: colDefs}

			testUUID := uuid.NullUUID{}.UUID
			ses.tStmt = &motrace.StatementInfo{StatementID: testUUID}

			ctx := context.Background()
			asts, err := parsers.Parse(ctx, dialect.MYSQL, "select 1 as AbC, 2 as DeF", 1)
			assert.Nil(t, err)

			ses.ast = asts[0]
			ses.p = &plan.Plan{}

			require.NoError(t, initQueryResulConfig(ctx, ses))
			err = saveMeta(ctx, ses)
			assert.Nil(t, err)

			retCols, _, err := ses.GetTxnCompileCtx().GetQueryResultMeta(testUUID.String())
			assert.Nil(t, err)
			if assert.Equal(t, 2, len(retCols)) {
				assert.Equal(t, "AbC", retCols[0].Name)
				assert.Equal(t, "DeF", retCols[1].Name)
			}
		})
}

func Test_openResultMeta_NotFound(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ses := newTestSession(t, ctrl)
			defer ses.Close()

			tenant := &TenantInfo{
				Tenant:   sysAccountName,
				TenantID: sysAccountID,
			}
			ses.SetTenantInfo(tenant)

			proc := testutil.NewProcess(t)
			proc.Base.FileService = getPu("").FileService
			proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
			ses.GetTxnCompileCtx().execCtx = &ExecCtx{
				reqCtx: context.TODO(),
				proc:   proc,
			}

			ctx := context.Background()
			// Use a non-existent query id
			nonExistentQueryId := "00000000-0000-0000-0000-000000000000"

			_, _, err := openResultMeta(ctx, ses, nonExistentQueryId)
			assert.NotNil(t, err)
			// Verify the error message contains the query id
			assert.Contains(t, err.Error(), nonExistentQueryId)
			assert.Contains(t, err.Error(), "query id")
		},
	)
}

func Test_getResultFiles_NotFound(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ses := newTestSession(t, ctrl)
			_ = ses.SetSessionSysVar(context.TODO(), "save_query_result", int8(1))
			defer ses.Close()

			tenant := &TenantInfo{
				Tenant:   sysAccountName,
				TenantID: sysAccountID,
			}
			ses.SetTenantInfo(tenant)

			proc := testutil.NewProcess(t)
			proc.Base.FileService = getPu("").FileService
			proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
			ses.GetTxnCompileCtx().execCtx = &ExecCtx{
				reqCtx: context.TODO(),
				proc:   proc,
			}

			// Setup: create a query result first
			typs := []types.Type{
				types.T_int8.ToType(),
			}
			colDefs := []*plan.ColDef{
				{Name: "col1", Typ: plan.Type{Id: int32(types.T_int8)}},
			}
			ses.rs = &plan.ResultColDef{ResultCols: colDefs}

			testUUID := uuid.New()
			ses.tStmt = &motrace.StatementInfo{StatementID: testUUID}
			ses.SetStmtId(testUUID)

			ctx := context.Background()
			asts, err := parsers.Parse(ctx, dialect.MYSQL, "select 1", 1)
			assert.Nil(t, err)
			ses.ast = asts[0]
			ses.p = &plan.Plan{}

			// Save a batch to create result file
			require.NoError(t, initQueryResulConfig(ctx, ses))
			data := newBatch(typs, 1, proc)
			defer data.Clean(proc.Mp())
			err = saveBatch(ctx, ses, data)
			assert.Nil(t, err)

			// Save meta
			err = saveMeta(ctx, ses)
			assert.Nil(t, err)

			// Get the result file path and delete it
			_, str, err := ses.GetTxnCompileCtx().GetQueryResultMeta(testUUID.String())
			require.NoError(t, err)
			require.NotEmpty(t, str)
			fileList := strings.Split(str, ",")
			for _, file := range fileList {
				file = strings.TrimSpace(file)
				if file != "" {
					err = getPu("").FileService.Delete(ctx, file)
					assert.Nil(t, err)
				}
			}

			// Now getResultFiles should return NewResultFileNotFound error
			_, err = getResultFiles(ctx, proc.Base.FileService, testUUID.String(), str)
			require.Error(t, err)
			// Verify the error message contains the query id
			assert.Contains(t, err.Error(), testUUID.String())
			assert.Contains(t, err.Error(), "query id")
		},
	)
}
