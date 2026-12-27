// Copyright 2021-2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package process

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	rt "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	txnpb "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type fakeCodecTxnOperator struct {
	client.TxnOperator
	snapshot txnpb.CNTxnSnapshot
}

func (f fakeCodecTxnOperator) Snapshot() (txnpb.CNTxnSnapshot, error) {
	return f.snapshot, nil
}

type fakeCodecTxnClient struct {
	client.TxnClient
	op client.TxnOperator
}

func (f fakeCodecTxnClient) NewWithSnapshot(context.Context, txnpb.CNTxnSnapshot) (client.TxnOperator, func(), error) {
	return f.op, func() {}, nil
}

func newCodecTestProcess(t *testing.T) (*Process, client.TxnOperator) {
	t.Helper()

	txnOp := fakeCodecTxnOperator{snapshot: txnpb.CNTxnSnapshot{
		Txn: txnpb.TxnMeta{ID: []byte("txn1")},
	}}

	ctx := defines.AttachAccountId(context.Background(), 42)
	proc := NewTopProcess(
		ctx,
		mpool.MustNewZero(),
		nil,
		txnOp,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
		nil,
	)
	proc.SetQueryId("query-1")
	proc.Base.UnixTime = 12345
	proc.Base.SessionInfo = SessionInfo{
		Account:                             "acc",
		User:                                "user",
		Host:                                "host",
		Role:                                "role",
		ConnectionID:                        99,
		Database:                            "db1",
		Version:                             "v1",
		TimeZone:                            time.FixedZone("UTC+8", 8*3600),
		LockWaitTimeout:                     7,
		LockWaitTimeoutSet:                  true,
		QueryId:                             []string{"stmt-qid"},
		MatrixOneNativeMode:                 true,
		LogLevel:                            zap.WarnLevel,
		SessionId:                           uuid.MustParse("11111111-2222-3333-4444-555555555555"),
		ExplicitZeroTemporalCastReturnsNull: true,
		SqlMode:                             "STRICT_TRANS_TABLES",
		CNLabels:                            map[string]string{"account": "tp", "role": "tp"},
		QuerySchedulingIntent: schedule.SchedulingIntent{
			Explicit: true, PoolFallback: schedule.PoolFallbackStrict, EmptyWorkerPolicy: schedule.EmptyWorkerFail,
			WorkerSet: schedule.WorkerSetPolicy{
				Mode: schedule.WorkerSetMax, MaxWorkers: 2, SelectionKey: "stmt", AlgorithmVersion: schedule.WorkerSelectionAlgorithmV1,
			},
		},
	}
	sp := NewStmtProfile(uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"))
	sp.SetTxnId([]byte("txn-profile-123456"))
	sp.SetStmtId(uuid.MustParse("cccccccc-cccc-cccc-cccc-cccccccccccc"))
	proc.SetStmtProfile(sp)
	sp.SetStatementRuntimeProfile("Insert", "DML", true)

	vec := vector.NewVec(types.T_text.ToType())
	require.NoError(t, vector.AppendBytes(vec, []byte("a"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(vec, []byte("b"), true, proc.Mp()))
	proc.SetPrepareParamsWithIsBin(vec, []bool{true, false})
	proc.SetAffectedRows(42)
	return proc, txnOp
}

func TestProcessCodecHelpers(t *testing.T) {
	t.Run("limitation conversion", func(t *testing.T) {
		lim := Limitation{Size: 1, BatchRows: 2, BatchSize: 3, PartitionRows: 4, ReaderSize: 5, SpillSize: 6}
		pb := convertToPipelineLimitation(lim)
		require.Equal(t, lim.Size, pb.Size)
		require.Equal(t, lim.BatchRows, pb.BatchRows)
		require.Equal(t, lim.BatchSize, pb.BatchSize)
		require.Equal(t, lim.PartitionRows, pb.PartitionRows)
		require.Equal(t, lim.ReaderSize, pb.ReaderSize)
		require.Equal(t, lim, ConvertToProcessLimitation(pb))
	})

	t.Run("log level mapping", func(t *testing.T) {
		require.Equal(t, pipeline.SessionLoggerInfo_Debug, zapLogLevel2EnumLogLevel(zap.DebugLevel))
		require.Equal(t, pipeline.SessionLoggerInfo_Info, zapLogLevel2EnumLogLevel(zapcore.Level(99)))
		require.Equal(t, zap.WarnLevel, EnumLogLevel2ZapLogLevel(pipeline.SessionLoggerInfo_Warn))
		require.Equal(t, zap.InfoLevel, EnumLogLevel2ZapLogLevel(pipeline.SessionLoggerInfo_LogLevel(99)))
	})

	t.Run("session info conversion", func(t *testing.T) {
		timeBytes, err := time.Now().In(time.UTC).MarshalBinary()
		require.NoError(t, err)
		info, err := ConvertToProcessSessionInfo(pipeline.SessionInfo{
			User:                                "u",
			Host:                                "h",
			Role:                                "r",
			ConnectionId:                        1,
			Database:                            "d",
			Version:                             "v",
			Account:                             "a",
			QueryId:                             []string{"q1"},
			TimeZone:                            timeBytes,
			LockWaitTimeout:                     9,
			LockWaitTimeoutSet:                  true,
			MatrixoneNativeMode:                 true,
			ExplicitZeroTemporalCastReturnsNull: true,
			SqlMode:                             "STRICT_ALL_TABLES",
			CnLabels:                            map[string]string{"role": "tp"},
		})
		require.NoError(t, err)
		require.Equal(t, "u", info.User)
		require.Equal(t, int64(9), info.LockWaitTimeout)
		require.True(t, info.MatrixOneNativeMode)
		require.True(t, info.LockWaitTimeoutSet)
		require.True(t, info.ExplicitZeroTemporalCastReturnsNull)
		require.Equal(t, "STRICT_ALL_TABLES", info.SqlMode)
		require.Equal(t, map[string]string{"role": "tp"}, info.CNLabels)
		require.Equal(t, "UTC", info.TimeZone.String())

		info, err = ConvertToProcessSessionInfo(pipeline.SessionInfo{TimeZone: []byte("bad")})
		require.NoError(t, err)
		require.Nil(t, info.TimeZone)
	})

	t.Run("lock wait timeout resolution", func(t *testing.T) {
		require.Equal(t, int64(0), procSessionLockWaitTimeout(nil))
		require.Equal(t, int64(0), resolveLockWaitTimeoutSeconds(nil))
		require.Equal(t, int64(3), lockWaitTimeoutSeconds(int64(3)))
		require.Equal(t, int64(4), lockWaitTimeoutSeconds(int(4)))
		require.Equal(t, int64(5), lockWaitTimeoutSeconds(uint64(5)))
		require.Equal(t, int64(0), lockWaitTimeoutSeconds(uint64(^uint64(0))))
		require.Equal(t, int64(0), lockWaitTimeoutSeconds("bad"))

		proc := &Process{Base: &BaseProcess{SessionInfo: SessionInfo{LockWaitTimeout: 7}}}
		require.Equal(t, int64(7), resolveLockWaitTimeoutSeconds(proc))

		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			return int64(11), nil
		})
		require.Equal(t, int64(11), resolveLockWaitTimeoutSeconds(proc))

		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			return int64(0), nil
		})
		require.Equal(t, int64(7), resolveLockWaitTimeoutSeconds(proc))

		proc.Base.SessionInfo.LockWaitTimeout = 5
		proc.Base.SessionInfo.LockWaitTimeoutSet = true
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			return int64(11), nil
		})
		require.Equal(t, int64(5), resolveLockWaitTimeoutSeconds(proc),
			"an explicit positive execution timeout must survive remote encoding")

		proc.Base.SessionInfo.LockWaitTimeout = 0
		require.Equal(t, int64(11), resolveLockWaitTimeoutSeconds(proc),
			"an explicit zero clears the txn override and falls back to the resolver")
		proc.SetResolveVariableFunc(nil)
		require.Equal(t, defines.DefaultLockWaitTimeoutSeconds, resolveLockWaitTimeoutSeconds(proc),
			"the legacy wire field must remain positive when an explicit clear is sent to an old peer")
	})

	t.Run("sql mode resolution", func(t *testing.T) {
		require.Equal(t, "", ResolveSQLMode(nil))

		// Resolver present: its value wins.
		proc := &Process{Base: &BaseProcess{SessionInfo: SessionInfo{SqlMode: "STRICT_ALL_TABLES"}}}
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			return "STRICT_TRANS_TABLES", nil
		})
		require.Equal(t, "STRICT_TRANS_TABLES", ResolveSQLMode(proc))

		// Resolver returns explicit empty string -> sentinel (explicitly non-strict).
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			return "", nil
		})
		require.Equal(t, EmptySqlModeSentinel, ResolveSQLMode(proc))

		// Resolver error / non-string -> fall back to captured SessionInfo.SqlMode.
		proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			return nil, moerr.NewInternalErrorNoCtx("boom")
		})
		require.Equal(t, "STRICT_ALL_TABLES", ResolveSQLMode(proc))

		// Resolver is nil (remote CN): fall back to SessionInfo.SqlMode so a second
		// forward preserves the upstream mode instead of defaulting to strict.
		strictProc := &Process{Base: &BaseProcess{SessionInfo: SessionInfo{SqlMode: "STRICT_TRANS_TABLES"}}}
		require.Equal(t, "STRICT_TRANS_TABLES", ResolveSQLMode(strictProc))

		sentinelProc := &Process{Base: &BaseProcess{SessionInfo: SessionInfo{SqlMode: EmptySqlModeSentinel}}}
		require.Equal(t, EmptySqlModeSentinel, ResolveSQLMode(sentinelProc))

		emptyProc := &Process{Base: &BaseProcess{SessionInfo: SessionInfo{}}}
		require.Equal(t, "", ResolveSQLMode(emptyProc))
	})
}

func TestBuildProcessInfoAndMockProcessInfoWithPro(t *testing.T) {
	proc, _ := newCodecTestProcess(t)
	info, err := proc.BuildProcessInfo("select 1")
	require.NoError(t, err)
	require.Equal(t, "query-1", info.Id)
	require.Equal(t, "select 1", info.Sql)
	require.Equal(t, uint32(42), info.AccountId)
	require.Equal(t, int64(2), info.PrepareParams.Length)
	require.Equal(t, []bool{false, true}, info.PrepareParams.Nulls)
	require.Equal(t, []bool{true, false}, info.PrepareParams.IsBin)
	require.Equal(t, int64(42), info.AffectedRows)
	require.True(t, info.StatementRuntimeDml)
	require.True(t, info.StatementRuntimeIgnore)
	require.Equal(t, uint64(99), info.SessionInfo.ConnectionId)
	require.Equal(t, int64(7), info.SessionInfo.LockWaitTimeout)
	require.True(t, info.SessionInfo.MatrixoneNativeMode)
	require.True(t, info.SessionInfo.ExplicitZeroTemporalCastReturnsNull)
	require.Equal(t, "STRICT_TRANS_TABLES", info.SessionInfo.SqlMode)
	require.Equal(t, map[string]string{"account": "tp", "role": "tp"}, info.SessionInfo.CnLabels)
	require.Equal(t, proc.Base.SessionInfo.QuerySchedulingIntent, decodeQuerySchedulingIntent(info.SessionInfo.QuerySchedulingIntent))
	require.True(t, info.SessionInfo.LockWaitTimeoutSet)
	require.Equal(t, pipeline.SessionLoggerInfo_Warn, info.SessionLogger.LogLevel)

	// A rolling-upgrade receiver compiled before LockWaitTimeoutSet ignores the
	// presence bit. It must still see the product fallback in the legacy value
	// field rather than zero, which would revive the reused txn's stale budget.
	proc.SetResolveVariableFunc(nil)
	proc.Base.SessionInfo.LockWaitTimeout = 0
	proc.Base.SessionInfo.LockWaitTimeoutSet = true
	legacyInfo, err := proc.BuildProcessInfo("select legacy")
	require.NoError(t, err)
	require.Equal(t, defines.DefaultLockWaitTimeoutSeconds, legacyInfo.SessionInfo.LockWaitTimeout)
	legacyInfo.SessionInfo.LockWaitTimeoutSet = false // simulate an old decoder
	legacySession, err := ConvertToProcessSessionInfo(legacyInfo.SessionInfo)
	require.NoError(t, err)
	require.False(t, legacySession.LockWaitTimeoutSet)
	require.Equal(t, defines.DefaultLockWaitTimeoutSeconds, legacySession.LockWaitTimeout)

	mockInfo, err := MockProcessInfoWithPro("select 2", proc)
	require.NoError(t, err)
	require.Equal(t, "select 2", mockInfo.Sql)
	require.Equal(t, "UTC", proc.Base.SessionInfo.TimeZone.String())
}

func TestCodecServiceEncodeDecodeAndLookup(t *testing.T) {
	proc, _ := newCodecTestProcess(t)
	proc.Ctx = WithStatementTimeout(proc.Ctx, StatementTimeoutExecution)
	decodedTxn := fakeCodecTxnOperator{}
	txnClient := fakeCodecTxnClient{op: decodedTxn}

	codec := NewCodecService(txnClient, nil, nil, nil, nil, nil, nil, nil)
	svc := codec.(*codecService)
	require.NotNil(t, svc.mp)

	data, err := svc.Encode(proc, "select 3")
	require.NoError(t, err)
	require.NotEmpty(t, data)

	var info pipeline.ProcessInfo
	require.NoError(t, info.Unmarshal(data))
	require.Equal(t, proc.Base.SessionInfo.Account, info.SessionInfo.Account)

	decodedProc, err := svc.Decode(context.Background(), info)
	require.NoError(t, err)
	require.Equal(t, info.Id, decodedProc.QueryId())
	require.Equal(t, info.UnixTime, decodedProc.Base.UnixTime)
	require.Equal(t, info.SessionInfo.User, decodedProc.Base.SessionInfo.User)
	require.Equal(t, info.SessionInfo.Account, decodedProc.Base.SessionInfo.Account)
	require.Equal(t, info.SessionInfo.LockWaitTimeout, decodedProc.Base.SessionInfo.LockWaitTimeout)
	require.Equal(t, info.SessionInfo.MatrixoneNativeMode, decodedProc.Base.SessionInfo.MatrixOneNativeMode)
	require.True(t, decodedProc.Base.SessionInfo.ExplicitZeroTemporalCastReturnsNull)
	require.Equal(t, info.SessionInfo.SqlMode, decodedProc.Base.SessionInfo.SqlMode)
	require.Equal(t, info.SessionInfo.CnLabels, decodedProc.Base.SessionInfo.CNLabels)
	require.Equal(t, proc.Base.SessionInfo.QuerySchedulingIntent, decodedProc.Base.SessionInfo.QuerySchedulingIntent)
	require.Equal(t, info.SessionInfo.LockWaitTimeoutSet, decodedProc.Base.SessionInfo.LockWaitTimeoutSet)
	require.NotNil(t, decodedProc.GetPrepareParams())
	require.Equal(t, 2, decodedProc.GetPrepareParams().Length())
	require.True(t, decodedProc.GetPrepareParams().GetNulls().Contains(1))
	require.True(t, decodedProc.GetPrepareParamIsBin(0))
	require.False(t, decodedProc.GetPrepareParamIsBin(1))
	require.Equal(t, vector.PrepareParamNone, decodedProc.GetPrepareParamKind(0))
	require.Equal(t, vector.PrepareParamNone, decodedProc.GetPrepareParamKind(1))
	require.Equal(t, int64(42), decodedProc.GetAffectedRows())
	require.True(t, decodedProc.GetStmtProfile().GetStatementIgnore())
	require.True(t, decodedProc.IsDataWrite())
	require.False(t, decodedProc.StrictDataWrite())
	require.Equal(t, StatementTimeoutExecution, StatementTimeoutFromContext(decodedProc.GetTopContext()))
	// A remote scope can become the parent of another nested/remote statement.
	// Its second-hop process snapshot must retain an independently owned selector.
	info.SessionInfo.CnLabels["role"] = "ap"
	require.Equal(t, "tp", decodedProc.Base.SessionInfo.CNLabels["role"])
	decodedProc.Ctx = defines.AttachAccountId(decodedProc.Ctx, uint32(42))
	secondHop, err := decodedProc.BuildProcessInfo("select nested")
	require.NoError(t, err)
	require.Equal(t, map[string]string{"account": "tp", "role": "tp"}, secondHop.SessionInfo.CnLabels)
	require.True(t, secondHop.MaxExecutionTimeActive)
	require.True(t, secondHop.StatementRuntimeDml)
	decodedProc.GetStmtProfile().SetRemoteStatementProfile(true, false)
	require.True(t, decodedProc.StrictDataWrite())
	require.Equal(t, proc.Base.SessionInfo.QuerySchedulingIntent, decodeQuerySchedulingIntent(secondHop.SessionInfo.QuerySchedulingIntent))
	secondHop.SessionInfo.CnLabels["account"] = "other"
	require.Equal(t, "tp", decodedProc.Base.SessionInfo.CNLabels["account"])

	decodedParams := decodedProc.GetPrepareParams()
	require.NotPanics(t, decodedProc.Free)
	require.Nil(t, decodedParams.GetData())
	require.Nil(t, decodedParams.GetArea())

	rtSvc := "codec-test-svc"
	runtime := rt.DefaultRuntime()
	rt.SetupServiceBasedRuntime(rtSvc, runtime)
	runtime.SetGlobalVariables(rt.ProcessCodecService, svc)
	require.Same(t, svc, GetCodecService(rtSvc))
}

func TestCodecServiceRoundTripsPreparedRowsFrameParams(t *testing.T) {
	proc, _ := newCodecTestProcess(t)
	frameParams := vector.NewVec(types.T_text.ToType())
	require.NoError(t, vector.AppendBytes(frameParams, []byte("1"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(frameParams, []byte("0"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(frameParams, []byte("true"), false, proc.Mp()))
	require.NoError(t, vector.AppendBytes(frameParams, []byte("1.0000001e+08"), false, proc.Mp()))
	proc.SetPrepareParamsWithMeta(frameParams, []bool{true, false, false, false}, []vector.PrepareParamKind{
		vector.PrepareParamNone,
		vector.PrepareParamDecimal,
		vector.PrepareParamBoolean,
		vector.PrepareParamFloat32,
	})

	svc := NewCodecService(fakeCodecTxnClient{op: fakeCodecTxnOperator{}}, nil, nil, nil, nil, nil, nil, nil)
	payload, err := svc.Encode(proc, "select sum(n) over (order by id rows between ? preceding and ? following)")
	require.NoError(t, err)

	info := pipeline.ProcessInfo{}
	require.NoError(t, info.Unmarshal(payload))
	require.Equal(t, []bool{
		true, false, false, false,
		false, true, false, true,
		false, true, false, false,
		false, false, true, true,
	}, info.PrepareParams.IsBin)
	decodedProc, err := svc.Decode(context.Background(), info)
	require.NoError(t, err)
	defer decodedProc.Free()

	decodedParams := decodedProc.GetPrepareParams()
	require.NotNil(t, decodedParams)
	require.Equal(t, 4, decodedParams.Length())
	require.False(t, decodedParams.GetNulls().Contains(0))
	require.False(t, decodedParams.GetNulls().Contains(1))
	require.False(t, decodedParams.GetNulls().Contains(2))
	require.False(t, decodedParams.GetNulls().Contains(3))
	require.True(t, decodedProc.GetPrepareParamIsBin(0))
	require.False(t, decodedProc.GetPrepareParamIsBin(1))
	require.Equal(t, vector.PrepareParamNone, decodedProc.GetPrepareParamKind(0))
	require.Equal(t, vector.PrepareParamDecimal, decodedProc.GetPrepareParamKind(1))
	require.Equal(t, vector.PrepareParamBoolean, decodedProc.GetPrepareParamKind(2))
	require.Equal(t, vector.PrepareParamFloat32, decodedProc.GetPrepareParamKind(3))
	require.Equal(t, "1", decodedParams.GetStringAt(0))
	require.Equal(t, "0", decodedParams.GetStringAt(1))
	require.Equal(t, "true", decodedParams.GetStringAt(2))
	require.Equal(t, "1.0000001e+08", decodedParams.GetStringAt(3))
}

func TestCodecServiceDecodesLegacyPrepareParamsWithoutBinaryFlags(t *testing.T) {
	proc, _ := newCodecTestProcess(t)
	info, err := proc.BuildProcessInfo("select ?")
	require.NoError(t, err)
	info.PrepareParams.IsBin = nil
	// An old coordinator does not send the new field. Protobuf decodes that
	// absence as false, preserving the prior strict-mode behavior remotely.
	info.StatementRuntimeIgnore = false
	info.StatementRuntimeDml = false

	payload, err := info.Marshal()
	require.NoError(t, err)
	legacyInfo := pipeline.ProcessInfo{}
	require.NoError(t, legacyInfo.Unmarshal(payload))
	require.Empty(t, legacyInfo.PrepareParams.IsBin)

	svc := NewCodecService(fakeCodecTxnClient{op: fakeCodecTxnOperator{}}, nil, nil, nil, nil, nil, nil, nil)
	decodedProc, err := svc.Decode(context.Background(), legacyInfo)
	require.NoError(t, err)
	require.NotNil(t, decodedProc.GetPrepareParams())
	require.Equal(t, 2, decodedProc.GetPrepareParams().Length())
	require.False(t, decodedProc.GetPrepareParamIsBin(0))
	require.False(t, decodedProc.GetPrepareParamIsBin(1))
	require.Equal(t, vector.PrepareParamNone, decodedProc.GetPrepareParamKind(0))
	require.Equal(t, vector.PrepareParamNone, decodedProc.GetPrepareParamKind(1))
	require.False(t, decodedProc.GetStmtProfile().GetStatementIgnore())
	require.False(t, decodedProc.StrictDataWrite())
	require.Equal(t, StatementTimeoutNone, StatementTimeoutFromContext(decodedProc.GetTopContext()))
	decodedProc.Free()
}

func TestGetCodecServicePanicsWhenMissing(t *testing.T) {
	rtSvc := "codec-missing-svc"
	runtime := rt.NewRuntime(metadata.ServiceType_CN, rtSvc, nil)
	rt.SetupServiceBasedRuntime(rtSvc, runtime)
	require.Panics(t, func() {
		_ = GetCodecService(rtSvc)
	})
}

func TestCurrentRoleContextWireRoundTrip(t *testing.T) {
	for _, want := range []CurrentRoleContext{{}, {Mode: 1}, {Mode: 2, AccountID: 42, UserID: 7, PrimaryRoleID: 9, AccountName: "tenant", UserName: "user"}} {
		input := &pipeline.SessionInfo{CurrentRoleContext: encodeCurrentRoleContext(want)}
		data, err := input.Marshal()
		require.NoError(t, err)
		var decoded pipeline.SessionInfo
		require.NoError(t, decoded.Unmarshal(data))
		got, err := ConvertToProcessSessionInfo(decoded)
		require.NoError(t, err)
		require.Equal(t, want, got.CurrentRoleContext)
	}
}

func TestCodecCarriesExecutionBlockEncryptionMode(t *testing.T) {
	proc, _ := newCodecTestProcess(t)
	t.Cleanup(func() {
		proc.GetPrepareParams().Free(proc.Mp())
		proc.Free()
		mpool.DeleteMPool(proc.Mp())
	})
	codec := NewCodecService(fakeCodecTxnClient{op: fakeCodecTxnOperator{}}, nil, nil, nil, nil, nil, nil, nil)
	mode := "aes-128-ecb"
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		if name == "block_encryption_mode" && system && !global {
			return mode, nil
		}
		return nil, nil
	})
	for _, nextMode := range []string{"", "aes-128-cbc", "aes-256-cbc", "aes-128-ecb"} {
		mode = nextMode
		data, err := codec.Encode(proc, "select aes_encrypt('x','k')")
		require.NoError(t, err)
		var info pipeline.ProcessInfo
		require.NoError(t, info.Unmarshal(data))
		decoded, err := codec.Decode(proc.Ctx, info)
		require.NoError(t, err)
		t.Cleanup(decoded.Free)
		require.Nil(t, decoded.GetResolveVariableFunc())
		require.Equal(t, nextMode, ResolveBlockEncryptionMode(decoded))
	}
}
