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
	"sync/atomic"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func newLocalETLFS(t *testing.T, fsName string) fileservice.FileService {
	dir := t.TempDir()
	fs, err := fileservice.NewLocalETLFS(fsName, dir)
	assert.Nil(t, err)
	return fs
}

// queryResultDeleteFailFS wraps the test FileService with a switchable
// Delete failure, used to prove attempt-cleanup error propagation and
// ownership retention under a failed deletion (#30359 review).
type queryResultDeleteFailFS struct {
	fileservice.FileService
	failDelete atomic.Bool
}

func (fs *queryResultDeleteFailFS) Delete(ctx context.Context, paths ...string) error {
	if fs.failDelete.Load() {
		return moerr.NewInternalError(ctx, "injected query-result delete failure")
	}
	return fs.FileService.Delete(ctx, paths...)
}

// A deletion failure inside the attempt-output discard must surface from
// the callback instead of being hidden, the failed cleanup must keep its
// ownership (cursorResultSaver and the staged bookkeeping) so terminal
// statement cleanup can still reach the surviving files, and no replay is
// rebuilt over them (proven at the compiler level by
// TestCompileRunRetryDiscardOutputErrorPreventsReplay) (#30359 review).
func TestRetryDiscardOutputRetainsSaverOnCleanupFailure(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ses := newTestSession(t, ctrl)
			ses.proc.Base.SessionInfo.Account = sysAccountName
			ses.proc.Base.SessionInfo.Role = moAdminRoleName
			_ = ses.SetSessionSysVar(context.TODO(), "save_query_result", int8(1))
			defer ses.Close()

			ses.SetTenantInfo(&TenantInfo{
				Tenant:        sysAccountName,
				User:          rootName,
				DefaultRole:   moAdminRoleName,
				TenantID:      sysAccountID,
				UserID:        rootID,
				DefaultRoleID: moAdminRoleID,
			})

			proc := testutil.NewProcess(t)
			pu := getPu("")
			injectFS := &queryResultDeleteFailFS{FileService: pu.FileService}
			pu.FileService = injectFS
			defer func() { pu.FileService = injectFS.FileService }()
			proc.Base.FileService = pu.FileService
			proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
			ses.GetTxnCompileCtx().execCtx = &ExecCtx{
				reqCtx: context.TODO(),
				proc:   proc,
				ses:    ses,
			}
			execCtx := ses.GetTxnCompileCtx().execCtx

			ses.rs = &plan.ResultColDef{ResultCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int8)}},
			}}
			testUUID := uuid.NullUUID{}.UUID
			ses.tStmt = &motrace.StatementInfo{StatementID: testUUID}

			ctx := context.Background()
			asts, err := parsers.Parse(ctx, dialect.MYSQL, "select a from orders", 1)
			require.NoError(t, err)
			ses.ast = asts[0]
			ses.p = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN, TableDef: &plan.TableDef{Name: "orders"}},
			}}}}

			// The failed generation stages two result blocks through the
			// production cursor staging path.
			typs := []types.Type{types.T_int8.ToType()}
			crs := &perfcounter.CounterSet{}
			// Stage does not take ownership of the batches: retain them
			// and clean them with their allocating pool (file convention).
			first := newBatch(typs, 2, proc)
			defer first.Clean(proc.Mp())
			second := newBatch(typs, 3, proc)
			defer second.Clean(proc.Mp())
			require.NoError(t, stagePreparedCursorQueryResult(execCtx, crs, first))
			require.NoError(t, stagePreparedCursorQueryResult(execCtx, crs, second))
			saver, ok := execCtx.cursorResultSaver.(*QueryResult)
			require.True(t, ok, "production installs the real QueryResult saver")
			blockPath1 := catalog.BuildQueryResultPath(sysAccountName, testUUID.String(), 1)
			blockPath2 := catalog.BuildQueryResultPath(sysAccountName, testUUID.String(), 2)
			_, err = pu.FileService.StatFile(ctx, blockPath1)
			require.NoError(t, err, "the first staged block exists before the retry transition")
			_, err = pu.FileService.StatFile(ctx, blockPath2)
			require.NoError(t, err, "the second staged block exists before the retry transition")
			require.Equal(t, 2, ses.blockIdx)
			require.Equal(t, uint64(5), ses.savedRowCount)
			stagedSize := ses.curResultSize
			require.NotZero(t, stagedSize)

			// The injected deletion failure must surface from the discard
			// callback instead of being hidden behind the retry.
			injectFS.failDelete.Store(true)
			err = discardPreparedCursorRetryOutput(execCtx)
			require.Error(t, err, "the discard callback reports the attempt-cleanup failure")
			require.Contains(t, err.Error(), "injected query-result delete failure")

			// The failed cleanup keeps its ownership: the saver slot stays
			// armed so terminal cleanup can still reach the surviving
			// files, and the staged bookkeeping still describes them.
			slotSaver, ok := execCtx.cursorResultSaver.(*QueryResult)
			require.True(t, ok, "the failed cleanup keeps the saver owner of the surviving staged files")
			require.Same(t, saver, slotSaver)
			require.False(t, saver.aborted, "a failed deletion never claims the abort completed")
			require.Equal(t, 2, ses.blockIdx, "staged bookkeeping survives a failed deletion")
			require.Equal(t, uint64(5), ses.savedRowCount)
			require.Equal(t, uint64(5), ses.queryRowCount)
			require.Equal(t, stagedSize, ses.curResultSize)
			_, statErr := pu.FileService.StatFile(ctx, blockPath1)
			require.NoError(t, statErr, "no premature cleanup runs on a failed deletion")
			_, statErr = pu.FileService.StatFile(ctx, blockPath2)
			require.NoError(t, statErr)

			// No replay follows a cleanup failure; at statement teardown
			// the retained owner lets terminal cleanup re-attempt and
			// complete the deletion of the surviving files.
			injectFS.failDelete.Store(false)
			execCtx.Close()
			require.Nil(t, execCtx.cursorResultSaver,
				"terminal cleanup consumes the retained owner")
			_, statErr = pu.FileService.StatFile(ctx, blockPath1)
			require.Error(t, statErr, "terminal cleanup deletes the surviving staged blocks")
			_, statErr = pu.FileService.StatFile(ctx, blockPath2)
			require.Error(t, statErr)
			require.True(t, saver.aborted)
			require.Zero(t, ses.blockIdx)
			require.Zero(t, ses.savedRowCount)
			require.Zero(t, ses.queryRowCount)
			require.Zero(t, ses.curResultSize)
		})
}

func newTestSession(t *testing.T, ctrl *gomock.Controller) *Session {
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

	stubs := gostub.StubFunc(&ExeSqlInBgSes, nil, nil)
	defer stubs.Reset()
	_ = ses.InitSystemVariables(context.TODO(), nil)
	seedRewriteRuleCacheProofForTest(ses)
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

func TestCanSaveQueryResultBySQLSource(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ctx := context.Background()
	assert.NoError(t, ses.SetSessionSysVar(ctx, "save_query_result", int8(1)))
	ses.ast = &tree.ShowColumns{}

	tests := []struct {
		name       string
		stmtType   string
		sourceType string
		want       bool
	}{
		{name: "cloud user show", stmtType: "Show Columns", sourceType: constant.CloudUserSql, want: true},
		{name: "cloud user select", stmtType: "Select", sourceType: constant.CloudUserSql, want: true},
		{name: "cloud non-user show", stmtType: "Show Columns", sourceType: constant.CloudNoUserSql, want: false},
		{name: "cloud non-user select", stmtType: "Select", sourceType: constant.CloudNoUserSql, want: false},
		{name: "internal show", stmtType: "Show Columns", sourceType: constant.InternalSql, want: false},
		{name: "external show", stmtType: "Show Columns", sourceType: constant.ExternSql, want: true},
		{name: "external select", stmtType: "Select", sourceType: constant.ExternSql, want: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ses.SetStmtType(test.stmtType)
			ses.SetSqlSourceType(test.sourceType)
			assert.Equal(t, test.want, canSaveQueryResult(ctx, ses))
		})
	}
	// a saved result would be read back without the SELECT check on the table
	for _, stmt := range []tree.Statement{&tree.ShowIndexIgnored{}, &tree.ShowIndexStatus{}} {
		ses.ast = stmt
		ses.SetStmtType("Show Index")
		ses.SetSqlSourceType(constant.ExternSql)
		assert.False(t, canSaveQueryResult(ctx, ses), "%T", stmt)
	}
	ses.ast = &tree.ShowColumns{}
	t.Run("classified qualified statements", func(t *testing.T) {
		// Exercise real profile publication without allocating statement telemetry.
		tracing := motrace.GetTracerProvider().IsEnable()
		motrace.GetTracerProvider().SetEnable(false)
		t.Cleanup(func() { motrace.GetTracerProvider().SetEnable(tracing) })
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		for _, tc := range []struct {
			sql      string
			internal bool
			sources  []string
			save     []bool
		}{
			{"SELECT t.begin, t.rank FROM t; /* save_result */ SELECT 2", false, []string{constant.ExternSql, constant.CloudUserSql}, []bool{false, true}},
			{"SELECT t.begin, t.rank FROM t; /* cloud_nonuser */ SELECT 2", false, []string{constant.ExternSql, constant.CloudNoUserSql}, []bool{false, false}},
			{"SELECT t. /* gap */ begin, t.rank FROM t /* save_result */", false, []string{constant.CloudUserSql}, []bool{true}},
			{"SELECT t.begin, t.rank FROM t; /* save_result */ SELECT 2", true, []string{constant.InternalSql, constant.InternalSql}, []bool{false, false}},
		} {
			t.Run(fmt.Sprintf("internal=%t/%s", tc.internal, tc.sql), func(t *testing.T) {
				execCtx := newTestExecCtx(ctx, ctrl)
				execCtx.ses = ses
				execCtx.input = &UserInput{sql: tc.sql, isInternalInput: tc.internal}
				cws, err := GetComputationWrapper(execCtx, "", "root", nil, proc, ses)
				require.NoError(t, err)
				defer func() {
					for _, cw := range cws {
						cw.Free()
					}
				}()
				require.Len(t, cws, len(tc.sources))
				require.Equal(t, tc.sources, execCtx.input.getSqlSourceTypes())
				for i, cw := range cws {
					_, err = RecordStatement(ctx, ses, proc, cw, time.Now(), "", execCtx.input.getSqlSourceType(i), true)
					require.NoError(t, err)
					require.Equal(t, tc.sources[i], ses.GetSqlSourceType())
					require.Equal(t, "Select", ses.GetStmtType())
					require.Equal(t, tc.save[i], canSaveQueryResult(ctx, ses))
				}
			})
		}
	})
}

func TestBuildQueryResultMetaBatchCleansPartialBatchOnAppendFailure(t *testing.T) {
	originalCapLimit := mpool.CapLimit
	mpool.CapLimit = 128
	t.Cleanup(func() { mpool.CapLimit = originalCapLimit })

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	bat, err := buildQueryResultMetaBatch(&catalog.Meta{
		Statement: strings.Repeat("x", 256),
	}, mp)
	require.Error(t, err)
	require.Nil(t, bat)
}

func Test_saveQueryResultMeta(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()
			var err error
			var retColDef *plan.ResultColDef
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

			retColDef, err = openResultMeta(ctx, ses, testUUID.String())
			assert.Nil(t, err)
			assert.NotNil(t, retColDef)

			files, err = getResultFiles(ctx, ses, testUUID.String())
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

func TestSaveBatchPreservesBroadcastConstantRows(t *testing.T) {
	ioutil.RunPipelineTest(func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()
		stmtID := uuid.New()
		ses.SetStmtId(stmtID)
		require.NoError(t, initQueryResulConfig(context.Background(), ses))

		proc := testutil.NewProcess(t)
		proc.Base.FileService = getPu("").FileService
		proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
		ses.GetTxnCompileCtx().execCtx = &ExecCtx{
			reqCtx: context.Background(),
			proc:   proc,
		}

		constant, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), 1, proc.Mp())
		require.NoError(t, err)
		totals := vector.NewVec(types.T_int64.ToType(), proc.Mp())
		for _, value := range []int64{10, 20, 30} {
			require.NoError(t, vector.AppendFixed(totals, value, false, proc.Mp()))
		}
		data := batch.NewWithSize(2)
		data.SetVector(0, constant)
		data.SetVector(1, totals)
		data.SetRowCount(3)
		defer data.Clean(proc.Mp())

		ctx := context.Background()
		require.NoError(t, saveBatch(ctx, ses, data))
		assert.Equal(t, 1, constant.Length(), "saving must not mutate the executor-owned vector")
		assert.Equal(t, uint64(3), ses.queryRowCount)
		assert.Equal(t, uint64(3), ses.savedRowCount)

		path := catalog.BuildQueryResultPath(sysAccountName, stmtID.String(), 1)
		reader, err := ioutil.NewFileReader(getPu("").FileService, path)
		require.NoError(t, err)
		blocks, err := reader.LoadAllBlocks(ctx, proc.Mp())
		require.NoError(t, err)
		require.Len(t, blocks, 1)
		assert.Equal(t, uint32(3), blocks[0].GetRows())

		loaded, release, err := reader.LoadColumns(
			ctx, []uint16{0}, nil, blocks[0].BlockHeader().BlockID().Sequence(), proc.Mp(),
		)
		require.NoError(t, err)
		defer release()
		assert.Equal(t, 3, loaded.RowCount())
		require.True(t, loaded.Vecs[0].IsConst())
		for row := range loaded.RowCount() {
			assert.Equal(t, int64(7), vector.GetFixedAtWithTypeCheck[int64](loaded.Vecs[0], row))
		}
	})
}

func TestSaveBatchPreservesTrailingFlatNullRows(t *testing.T) {
	ioutil.RunPipelineTest(func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()
		stmtID := uuid.New()
		ses.SetStmtId(stmtID)
		require.NoError(t, initQueryResulConfig(context.Background(), ses))

		proc := testutil.NewProcess(t)
		proc.Base.FileService = getPu("").FileService
		proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
		ses.GetTxnCompileCtx().execCtx = &ExecCtx{
			reqCtx: context.Background(),
			proc:   proc,
		}

		flatNull := vector.NewVec(types.T_varchar.ToType(), proc.Mp())
		flatNull.GetNulls().Add(0)
		data := batch.NewWithSize(1)
		data.SetVector(0, flatNull)
		data.SetRowCount(1)
		defer data.Clean(proc.Mp())

		ctx := context.Background()
		require.NoError(t, saveBatch(ctx, ses, data))
		assert.Zero(t, flatNull.Length(), "saving must not mutate the executor-owned vector")
		assert.Equal(t, uint64(1), ses.queryRowCount)
		assert.Equal(t, uint64(1), ses.savedRowCount)

		path := catalog.BuildQueryResultPath(sysAccountName, stmtID.String(), 1)
		reader, err := ioutil.NewFileReader(getPu("").FileService, path)
		require.NoError(t, err)
		blocks, err := reader.LoadAllBlocks(ctx, proc.Mp())
		require.NoError(t, err)
		require.Len(t, blocks, 1)
		assert.Equal(t, uint32(1), blocks[0].GetRows())

		loaded, release, err := reader.LoadColumns(
			ctx, []uint16{0}, nil, blocks[0].BlockHeader().BlockID().Sequence(), proc.Mp(),
		)
		require.NoError(t, err)
		defer release()
		assert.Equal(t, 1, loaded.RowCount())
		assert.Equal(t, 1, loaded.Vecs[0].Length())
		assert.True(t, loaded.Vecs[0].GetNulls().Contains(0))
	})
}

func TestSaveBatchUsesNormalizedSizeForAdmission(t *testing.T) {
	ioutil.RunPipelineTest(func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()
		ses.SetStmtId(uuid.New())
		require.NoError(t, initQueryResulConfig(context.Background(), ses))
		ses.limitResultSize = 0

		proc := testutil.NewProcess(t)
		proc.Base.FileService = getPu("").FileService
		proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
		ses.GetTxnCompileCtx().execCtx = &ExecCtx{
			reqCtx: context.Background(),
			proc:   proc,
		}

		constantNull := vector.NewConstNull(types.T_varchar.ToType(), 0, proc.Mp())
		data := batch.NewWithSize(1)
		data.SetVector(0, constantNull)
		data.SetRowCount(1)
		defer data.Clean(proc.Mp())
		require.Zero(t, data.Size(), "the source batch reproduces the pre-normalization zero-size case")
		before := proc.Mp().CurrNB()

		require.NoError(t, saveBatch(context.Background(), ses, data))
		assert.Zero(t, constantNull.Length(), "saving must not mutate the executor-owned vector")
		assert.Equal(t, uint64(1), ses.queryRowCount)
		assert.Zero(t, ses.savedRowCount)
		assert.Zero(t, ses.curResultSize)
		assert.Zero(t, ses.blockIdx)
		assert.Equal(t, before, proc.Mp().CurrNB(), "rejected normalized vectors must be released")
	})
}

func TestPrepareQueryResultBatchForWriteMaterializesTrailingNulls(t *testing.T) {
	mp := mpool.MustNewZero()
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	require.NoError(t, vector.AppendBytes(vec, []byte("value"), false, mp))
	vec.GetNulls().Add(1)
	bat := batch.NewWithSize(1)
	bat.SetVector(0, vec)
	bat.SetRowCount(2)

	writeBat, release, err := prepareQueryResultBatchForWrite(bat, mp)
	require.NoError(t, err)
	require.NotNil(t, release)
	require.NotSame(t, bat, writeBat)
	assert.Equal(t, 1, vec.Length(), "normalization must not mutate the source vector")
	require.Len(t, writeBat.Vecs, 1)
	assert.Equal(t, 2, writeBat.Vecs[0].Length())
	assert.Equal(t, "value", string(writeBat.Vecs[0].GetBytesAt(0)))
	assert.True(t, writeBat.Vecs[0].GetNulls().Contains(1))

	release()
	bat.Clean(mp)
	require.Zero(t, mp.CurrNB())
}

func TestPrepareQueryResultBatchForWriteRejectsInvalidFlatCardinality(t *testing.T) {
	for _, test := range []struct {
		name      string
		makeBatch func(*testing.T, *mpool.MPool) *batch.Batch
		errText   string
	}{
		{
			name: "missing non-null row",
			makeBatch: func(t *testing.T, mp *mpool.MPool) *batch.Batch {
				bat := batch.NewWithSize(1)
				bat.SetVector(0, vector.NewVec(types.T_varchar.ToType(), mp))
				bat.SetRowCount(1)
				return bat
			},
			errText: "missing non-null row 0",
		},
		{
			name: "vector longer than batch",
			makeBatch: func(t *testing.T, mp *mpool.MPool) *batch.Batch {
				vec := vector.NewVec(types.T_int64.ToType(), mp)
				require.NoError(t, vector.AppendFixed(vec, int64(1), false, mp))
				bat := batch.NewWithSize(1)
				bat.SetVector(0, vec)
				bat.SetRowCount(0)
				return bat
			},
			errText: "has 1 rows, batch has 0",
		},
		{
			name: "nil vector",
			makeBatch: func(t *testing.T, mp *mpool.MPool) *batch.Batch {
				bat := batch.NewWithSize(1)
				bat.SetRowCount(1)
				return bat
			},
			errText: "column 0 is nil",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			bat := test.makeBatch(t, mp)
			writeBat, release, err := prepareQueryResultBatchForWrite(bat, mp)
			require.ErrorContains(t, err, test.errText)
			require.Nil(t, writeBat)
			require.Nil(t, release)
			bat.Clean(mp)
			require.Zero(t, mp.CurrNB())
		})
	}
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

// Retry-staging abort oracle (#30359 review): a failed cursor generation
// aborts only its own staged saved-result blocks. The session's authorized
// statement plan is statement-lifetime state — computation_wrapper installs
// it once before Run and internal retries never re-send it — so the attempt
// abort must preserve it: the retried generation's publication re-serializes
// the plan and its Plan/Tables provenance, and the result_scan privilege
// consumer (checkPrivilege -> authenticateCanExecuteStatementAndPlan) reads
// that provenance from the saved meta. The terminal Abort keeps clearing
// the plan.
func TestCursorRetryAbortAttemptPreservesPlanForPublication(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ses := newTestSession(t, ctrl)
			ses.proc.Base.SessionInfo.Account = sysAccountName
			ses.proc.Base.SessionInfo.Role = moAdminRoleName
			_ = ses.SetSessionSysVar(context.TODO(), "save_query_result", int8(1))
			defer ses.Close()

			ses.SetTenantInfo(&TenantInfo{
				Tenant:        sysAccountName,
				User:          rootName,
				DefaultRole:   moAdminRoleName,
				TenantID:      sysAccountID,
				UserID:        rootID,
				DefaultRoleID: moAdminRoleID,
			})

			proc := testutil.NewProcess(t)
			proc.Base.FileService = getPu("").FileService
			proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
			ses.GetTxnCompileCtx().execCtx = &ExecCtx{
				reqCtx: context.TODO(),
				proc:   proc,
				ses:    ses,
			}
			execCtx := ses.GetTxnCompileCtx().execCtx

			ses.rs = &plan.ResultColDef{ResultCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int8)}},
			}}
			testUUID := uuid.NullUUID{}.UUID
			ses.tStmt = &motrace.StatementInfo{StatementID: testUUID}

			ctx := context.Background()
			asts, err := parsers.Parse(ctx, dialect.MYSQL, "select a from orders", 1)
			require.NoError(t, err)
			ses.ast = asts[0]
			ses.p = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN, TableDef: &plan.TableDef{Name: "orders"}},
			}}}}
			authorizedPlan := ses.p
			wantPlan, err := ses.p.Marshal()
			require.NoError(t, err)
			require.NotEmpty(t, wantPlan)

			// The failed generation stages one result block through the
			// production cursor staging path.
			typs := []types.Type{types.T_int8.ToType()}
			crs := &perfcounter.CounterSet{}
			// Stage does not take ownership of the batch: retain it and
			// clean it with its allocating pool (file convention).
			stagedBlock := newBatch(typs, 2, proc)
			defer stagedBlock.Clean(proc.Mp())
			require.NoError(t, stagePreparedCursorQueryResult(execCtx, crs, stagedBlock))
			saver, ok := execCtx.cursorResultSaver.(*QueryResult)
			require.True(t, ok, "production installs the real QueryResult saver")
			blockPath := catalog.BuildQueryResultPath(sysAccountName, testUUID.String(), 1)
			_, err = getPu("").FileService.StatFile(ctx, blockPath)
			require.NoError(t, err, "the staged block exists before the retry transition")

			// The compiler's retry transition discards only the attempt's
			// staging: the staged block is deleted and the accounting
			// resets, while the authorized plan and its table provenance
			// survive for the retried generation's publication.
			require.NoError(t, discardPreparedCursorRetryOutput(execCtx))
			require.Nil(t, execCtx.cursorResultSaver)
			require.True(t, saver.aborted)
			_, err = getPu("").FileService.StatFile(ctx, blockPath)
			require.Error(t, err, "the failed generation's staged block is deleted")
			require.Same(t, authorizedPlan, ses.p,
				"internal retries never re-send the plan, so the abort must preserve it")
			gotPlan, err := ses.p.Marshal()
			require.NoError(t, err)
			require.Equal(t, wantPlan, gotPlan)
			require.Equal(t, "orders", getTablesFromPlan(ses.p))

			// The retried generation stages and the statement publishes:
			// the saved meta keeps the plan and table provenance.
			stagedRetryBlock := newBatch(typs, 2, proc)
			defer stagedRetryBlock.Clean(proc.Mp())
			require.NoError(t, stagePreparedCursorQueryResult(execCtx, crs, stagedRetryBlock))
			require.NoError(t, stagePreparedCursorQueryResult(execCtx, crs, nil))
			_, err = getPu("").FileService.StatFile(ctx, blockPath)
			require.Error(t, err, "the retried generation does not write the deleted block's name again")
			retriedPath := catalog.BuildQueryResultPath(sysAccountName, testUUID.String(), 2)
			_, err = getPu("").FileService.StatFile(ctx, retriedPath)
			require.NoError(t, err)
			require.NoError(t, saveMeta(ctx, ses))
			reader, err := ioutil.NewFileReader(getPu("").FileService,
				catalog.BuildQueryResultMetaPath(sysAccountName, testUUID.String()))
			require.NoError(t, err)
			metas, closeCB, err := reader.LoadAllColumns(ctx,
				[]uint16{catalog.PLAN_IDX, catalog.TABLES_IDX, catalog.RESULT_PATH_IDX}, ses.GetMemPool())
			require.NoError(t, err)
			defer func() {
				if closeCB != nil {
					closeCB()
				}
			}()
			require.Equal(t, retriedPath, metas[0].Vecs[2].GetStringAt(0),
				"the meta names exactly the retried generation's block")
			savedPlan := metas[0].Vecs[0].UnsafeGetStringAt(0)
			require.NotEmpty(t, savedPlan, "publication serializes the preserved plan")
			require.Equal(t, "orders", metas[0].Vecs[1].GetStringAt(0))
			restored := &plan.Plan{}
			require.NoError(t, restored.Unmarshal([]byte(savedPlan)))
			require.Equal(t, "orders", getTablesFromPlan(restored))

			// The privilege consumer enforces against the restored
			// provenance saved by the retried generation's publication.
			_, err = checkPrivilege("", []string{testUUID.String()}, ctx, ses)
			require.NoError(t, err)

			// The terminal abort keeps clearing the plan: statement-final
			// semantics are unchanged.
			fresh := &QueryResult{}
			require.NoError(t, fresh.Abort(execCtx))
			require.Nil(t, ses.p)
		})
}

// PERFORM saved-result attempt abort (#30359 review, tier-2 statement
// retry): a failed PERFORM generation persists its batches through the
// session-level defResultSaver (resp_client.saveResultBatch) without
// marking the statement published, so its blocks and row accounting would
// blend into the retried generation's final saved result — stale rows in
// the data files and inflated SaveRowCount/QueryRowCount in the meta. The
// transition-time abort must delete exactly the failed generation's blocks
// and reset the counters while preserving statement metadata (the column
// schema ses.rs and the authorized statement plan ses.p, both installed
// once before Run and never re-sent by an internal retry). The final
// saved result then holds exactly the retried generation's contents.
func TestRetryDiscardOutputAbortsPerformSavedResult(t *testing.T) {
	ioutil.RunPipelineTest(
		func() {
			ctrl := gomock.NewController(t)
			defer ctrl.Finish()

			ses := newTestSession(t, ctrl)
			ses.proc.Base.SessionInfo.Account = sysAccountName
			ses.proc.Base.SessionInfo.Role = moAdminRoleName
			_ = ses.SetSessionSysVar(context.TODO(), "save_query_result", int8(1))
			defer ses.Close()

			ses.SetTenantInfo(&TenantInfo{
				Tenant:        sysAccountName,
				User:          rootName,
				DefaultRole:   moAdminRoleName,
				TenantID:      sysAccountID,
				UserID:        rootID,
				DefaultRoleID: moAdminRoleID,
			})

			proc := testutil.NewProcess(t)
			proc.Base.FileService = getPu("").FileService
			proc.Base.SessionInfo = process.SessionInfo{Account: sysAccountName}
			ses.GetTxnCompileCtx().execCtx = &ExecCtx{
				reqCtx: context.TODO(),
				proc:   proc,
				ses:    ses,
				stmt:   &tree.Select{IsPerform: true},
			}
			execCtx := ses.GetTxnCompileCtx().execCtx

			ses.rs = &plan.ResultColDef{ResultCols: []*plan.ColDef{
				{Name: "a", Typ: plan.Type{Id: int32(types.T_int8)}},
			}}
			testUUID := uuid.NullUUID{}.UUID
			ses.tStmt = &motrace.StatementInfo{StatementID: testUUID}

			ctx := context.Background()
			asts, err := parsers.Parse(ctx, dialect.MYSQL, "perform select a from orders", 1)
			require.NoError(t, err)
			ses.ast = asts[0]
			ses.p = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{Nodes: []*plan.Node{
				{NodeType: plan.Node_TABLE_SCAN, TableDef: &plan.TableDef{Name: "orders"}},
			}}}}
			authorizedPlan := ses.p
			statementResultSet := ses.rs

			// The failed generation persists two rows through the
			// production saved-result writer (the receiver MysqlResp.binWr
			// holds): block on disk, accounting on the session.
			typs := []types.Type{types.T_int8.ToType()}
			crs := &perfcounter.CounterSet{}
			failedBlock := newBatch(typs, 2, proc)
			defer failedBlock.Clean(proc.Mp())
			require.NoError(t, defResultSaver.Write(execCtx, crs, failedBlock))
			blockPath := catalog.BuildQueryResultPath(sysAccountName, testUUID.String(), 1)
			_, err = getPu("").FileService.StatFile(ctx, blockPath)
			require.NoError(t, err, "the failed generation's saved block exists before the retry transition")
			require.Equal(t, uint64(2), ses.savedRowCount)
			require.Equal(t, uint64(2), ses.queryRowCount)
			require.NotZero(t, ses.curResultSize)
			require.Positive(t, ses.blockIdx)

			// The armed transition-time discard aborts exactly that attempt
			// state: the block is deleted and the accounting resets, while
			// statement metadata survives for the retried generation.
			require.NoError(t, abortPerformAttemptSavedResult(execCtx))
			_, err = getPu("").FileService.StatFile(ctx, blockPath)
			require.Error(t, err, "the failed generation's block is deleted")
			require.Zero(t, ses.blockIdx)
			require.Zero(t, ses.savedRowCount)
			require.Zero(t, ses.queryRowCount)
			require.Zero(t, ses.curResultSize)
			require.Same(t, authorizedPlan, ses.p,
				"internal retries never re-send the plan, so the abort must preserve it")
			require.Same(t, statementResultSet, ses.rs,
				"the column schema is installed once before Run and survives the abort")

			// A discard is a safe no-op when the failed generation
			// retained nothing (failure before the first persisted batch).
			require.NoError(t, abortPerformAttemptSavedResult(execCtx))
			require.Same(t, authorizedPlan, ses.p)

			// The retried generation persists three rows and the statement
			// finalizes: the saved result holds exactly the retried
			// generation's contents — one block of three rows and meta
			// counts that never saw the failed generation.
			retriedBlock := newBatch(typs, 3, proc)
			defer retriedBlock.Clean(proc.Mp())
			require.NoError(t, defResultSaver.Write(execCtx, crs, retriedBlock))
			require.NoError(t, defResultSaver.Write(execCtx, crs, nil),
				"finalization writes the meta from the retried generation's counters")
			_, err = getPu("").FileService.StatFile(ctx, blockPath)
			require.Error(t, err, "the retried generation does not write the deleted block's name again")
			retriedPath := catalog.BuildQueryResultPath(sysAccountName, testUUID.String(), 2)
			_, err = getPu("").FileService.StatFile(ctx,
				catalog.BuildQueryResultPath(sysAccountName, testUUID.String(), 3))
			require.Error(t, err, "no stale extra block blends into the saved result")

			metaReader, err := ioutil.NewFileReader(getPu("").FileService,
				catalog.BuildQueryResultMetaPath(sysAccountName, testUUID.String()))
			require.NoError(t, err)
			metas, closeMeta, err := metaReader.LoadAllColumns(ctx,
				[]uint16{catalog.SAVED_ROW_COUNT_IDX, catalog.QUERY_ROW_COUNT_IDX, catalog.RESULT_PATH_IDX}, ses.GetMemPool())
			require.NoError(t, err)
			defer func() {
				if closeMeta != nil {
					closeMeta()
				}
			}()
			require.Equal(t, retriedPath, metas[0].Vecs[2].GetStringAt(0),
				"the meta names exactly the retried generation's block")
			require.Equal(t, uint64(3),
				vector.MustFixedColWithTypeCheck[uint64](metas[0].Vecs[0])[0],
				"SaveRowCount counts exactly the retried generation")
			require.Equal(t, uint64(3),
				vector.MustFixedColWithTypeCheck[uint64](metas[0].Vecs[1])[0],
				"QueryRowCount counts exactly the retried generation")

			dataReader, err := ioutil.NewFileReader(getPu("").FileService, retriedPath)
			require.NoError(t, err)
			data, closeData, err := dataReader.LoadAllColumns(ctx, []uint16{0}, ses.GetMemPool())
			require.NoError(t, err)
			defer func() {
				if closeData != nil {
					closeData()
				}
			}()
			require.Equal(t, []int8{0, 1, 2},
				vector.MustFixedColWithTypeCheck[int8](data[0].Vecs[0]),
				"the saved block holds exactly the retried generation's rows")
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

			_, err := openResultMeta(ctx, ses, nonExistentQueryId)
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
			data := newBatch(typs, 1, proc)
			err = saveBatch(ctx, ses, data)
			assert.Nil(t, err)

			// Save meta
			err = saveMeta(ctx, ses)
			assert.Nil(t, err)

			// Get the result file path and delete it
			_, str, err := ses.GetTxnCompileCtx().GetQueryResultMeta(testUUID.String())
			assert.Nil(t, err)
			fileList := strings.Split(str, ",")
			for _, file := range fileList {
				file = strings.TrimSpace(file)
				if file != "" {
					err = getPu("").FileService.Delete(ctx, file)
					assert.Nil(t, err)
				}
			}

			// Now getResultFiles should return NewResultFileNotFound error
			_, err = getResultFiles(ctx, ses, testUUID.String())
			assert.NotNil(t, err)
			// Verify the error message contains the query id
			assert.Contains(t, err.Error(), testUUID.String())
			assert.Contains(t, err.Error(), "query id")
		},
	)
}
