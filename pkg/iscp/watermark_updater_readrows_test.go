// Copyright 2024 Matrix Origin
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

package iscp

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestGetTableIDCountsRowsAcrossBatches(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	result, mp := newTableIDResult(t, [][]uint64{{10}, {20}}, [][]uint64{{100}, {200}})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	_, _, err := getTableID(context.Background(), "", nil, 0, "db", "tbl")
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid rows 2")
}

func TestMarshalJobSpecPreservesSQLCharacters(t *testing.T) {
	spec, err := MarshalJobSpec(&JobSpec{ConsumerInfo: ConsumerInfo{
		RefreshSQL: "select date_trunc('minute', ts) where status >= 500",
	}})
	require.NoError(t, err)
	require.Contains(t, spec, "status >= 500")
	require.NotContains(t, spec, `\u003e`)

	byteJSON, err := types.ParseStringToByteJson(spec)
	require.NoError(t, err)
	encoded, err := types.EncodeJson(byteJSON)
	require.NoError(t, err)
	decoded, err := UnmarshalJobSpec(encoded)
	require.NoError(t, err)
	require.Equal(t, "select date_trunc('minute', ts) where status >= 500", decoded.RefreshSQL)
}

func TestMaterializedViewJobReferencesSingleAndMultipleSources(t *testing.T) {
	legacy := &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_MaterializedView),
		SrcTable:     TableInfo{TableID: 10},
	}}
	require.True(t, materializedViewJobReferencesSource(legacy, 10))
	require.False(t, materializedViewJobReferencesSource(legacy, 11))

	multi := &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_MaterializedView),
		SrcTables:    []TableInfo{{TableID: 10}, {TableID: 11}},
	}}
	require.True(t, materializedViewJobReferencesSource(multi, 10))
	require.True(t, materializedViewJobReferencesSource(multi, 11))

	indexJob := &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_IndexSync), SrcTable: TableInfo{TableID: 10},
	}}
	require.False(t, materializedViewJobReferencesSource(indexJob, 10))
}

func TestMaterializedViewJobMatchesTargetAvoidsJobNameCollisions(t *testing.T) {
	spec := &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_MaterializedView), DBName: "a_b", TableName: "c",
	}}
	require.True(t, materializedViewJobMatchesTarget(spec, "a_b", "c"))
	require.True(t, materializedViewJobMatchesTarget(spec, "A_B", "C"))
	require.False(t, materializedViewJobMatchesTarget(spec, "a", "b_c"))
	spec.ConsumerType = int8(ConsumerType_IndexSync)
	require.False(t, materializedViewJobMatchesTarget(spec, "a_b", "c"))
}

func TestMarkJobsErrorBySourceTableAllowsMissingISCPLog(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() { ExecWithResult = oldExecWithResult }()

	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(42))
	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return executor.Result{}, moerr.NewNoSuchTableNoCtx("mo_catalog", catalog.MO_ISCP_LOG)
	}
	require.NoError(t, MarkJobsErrorBySourceTable(ctx, "", nil, 10, "source table was dropped"))

	expected := errors.New("executor unavailable")
	ExecWithResult = func(_ context.Context, _ string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		return executor.Result{}, expected
	}
	require.ErrorIs(t, MarkJobsErrorBySourceTable(ctx, "", nil, 10, "source table was dropped"), expected)
}

func TestMarkJobsErrorBySourceTableUpdatesEveryMatchingGeneration(t *testing.T) {
	oldExecWithResult := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExecWithResult })

	matching := encodeMaterializedViewJobSpec(t, &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_MaterializedView),
		SrcTables:    []TableInfo{{TableID: 10}, {TableID: 11}},
	}})
	nonMatching := encodeMaterializedViewJobSpec(t, &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_MaterializedView), SrcTable: TableInfo{TableID: 12},
	}})
	result, mp := newMaterializedViewJobsResult(t,
		[]uint64{100, 101, 102}, []string{"mv'job", "other", "invalid"}, []uint64{1, 2, 3},
		[]string{matching, nonMatching, "not-json"})
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	var updates []string
	calls := 0
	ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator, statementOptions ...executor.StatementOption) (executor.Result, error) {
		calls++
		if calls == 1 {
			return result, nil
		}
		updates = append(updates, sql)
		return executor.Result{}, nil
	}
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(42))
	require.NoError(t, MarkJobsErrorBySourceTable(ctx, "cn", nil, 11, "source's table was dropped"))
	require.Len(t, updates, 1)
	require.Contains(t, updates[0], "table_id = 100")
	require.Contains(t, updates[0], "job_name = 'mv''job'")
	require.Contains(t, updates[0], "source''s table was dropped")
}

func TestUnregisterMaterializedViewUsesTargetIdentity(t *testing.T) {
	oldExecWithResult := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExecWithResult })

	matching := encodeMaterializedViewJobSpec(t, &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_MaterializedView), DBName: "db", TableName: "mv",
	}})
	collision := encodeMaterializedViewJobSpec(t, &JobSpec{ConsumerInfo: ConsumerInfo{
		ConsumerType: int8(ConsumerType_MaterializedView), DBName: "d", TableName: "b_mv",
	}})
	result, mp := newMaterializedViewJobsResult(t,
		[]uint64{100, 101, 102}, []string{"materialized_view_db_mv", "materialized_view_db_mv", "invalid"}, []uint64{1, 2, 3},
		[]string{matching, collision, "not-json"})
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	var updates []string
	calls := 0
	ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator, statementOptions ...executor.StatementOption) (executor.Result, error) {
		calls++
		if calls == 1 {
			return result, nil
		}
		updates = append(updates, sql)
		return executor.Result{}, nil
	}
	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(42))
	require.NoError(t, unregisterMaterializedView(ctx, "cn", nil, "DB", "MV"))
	require.Len(t, updates, 1)
	require.True(t, strings.Contains(strings.ToLower(updates[0]), "update mo_catalog.mo_iscp_log"))
	require.Contains(t, updates[0], "table_id = 100")
}

func encodeMaterializedViewJobSpec(t *testing.T, spec *JobSpec) string {
	t.Helper()
	if spec.ConsumerType == int8(ConsumerType_MaterializedView) && spec.MVReference == nil {
		spec.MVReference = &mvdefinition.Reference{Format: 1, TargetID: 100, Generation: 1, Digest: strings.Repeat("0", 64)}
	}
	raw, err := MarshalJobSpec(spec)
	require.NoError(t, err)
	byteJSON, err := types.ParseStringToByteJson(raw)
	require.NoError(t, err)
	encoded, err := types.EncodeJson(byteJSON)
	require.NoError(t, err)
	return string(encoded)
}

func newMaterializedViewJobsResult(
	t *testing.T,
	tableIDs []uint64,
	names []string,
	jobIDs []uint64,
	specs []string,
) (executor.Result, *mpool.MPool) {
	t.Helper()
	require.Len(t, tableIDs, len(names))
	require.Len(t, tableIDs, len(jobIDs))
	require.Len(t, tableIDs, len(specs))
	mp := mpool.MustNewZero()
	memRes := executor.NewMemResult([]types.Type{
		types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_varchar.ToType(),
	}, mp)
	memRes.NewBatchWithRowCount(len(tableIDs))
	require.NoError(t, executor.AppendFixedRows(memRes, 0, tableIDs))
	require.NoError(t, executor.AppendStringRows(memRes, 1, names))
	require.NoError(t, executor.AppendFixedRows(memRes, 2, jobIDs))
	require.NoError(t, executor.AppendStringRows(memRes, 3, specs))
	return memRes.GetResult(), mp
}

func TestUnregisterJobsByDBNameEscapesDatabaseLiteral(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	mp := mpool.MustNewZero()
	memResult := executor.NewMemResult([]types.Type{types.T_uint64.ToType()}, mp)
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	var capturedSQL string
	ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, statementOptions ...executor.StatementOption) (executor.Result, error) {
		capturedSQL = sql
		return memResult.GetResult(), nil
	}

	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(7))
	err := unregisterJobsByDBName(ctx, "", nil, `db_'name\path`)

	require.NoError(t, err)
	require.Contains(t, capturedSQL, "account_id = 7")
	require.Contains(t, capturedSQL, `reldatabase = 'db_''name\\path'`)
}

func TestRenameSourcePreservesMaterializedViewTargetAndIndexJobIdentity(t *testing.T) {
	oldExec := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExec })
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	rows := executor.NewMemResult([]types.Type{
		types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_varchar.ToType(),
	}, mp)
	rows.NewBatchWithRowCount(3)
	require.NoError(t, executor.AppendStringRows(rows, 0, []string{"first", "materialized_view_100", "last"}))
	require.NoError(t, executor.AppendFixedRows(rows, 1, []uint64{11, 22, 33}))
	specs := make([]string, 0, 3)
	for _, kind := range []ConsumerType{ConsumerType_IndexSync, ConsumerType_MaterializedView, ConsumerType_IndexSync} {
		specs = append(specs, encodeMaterializedViewJobSpec(t, &JobSpec{ConsumerInfo: ConsumerInfo{
			ConsumerType: int8(kind), DBName: "db", TableName: "original",
			SrcTable: TableInfo{DBID: 1, TableID: 10, TableName: "source"},
			SrcTables: []TableInfo{
				{DBID: 1, TableID: 10, TableName: "source"},
				{DBID: 1, TableID: 20, TableName: "other"},
			},
		}}))
	}
	require.NoError(t, executor.AppendStringRows(rows, 2, specs))
	var updates []string
	ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator, statementOptions ...executor.StatementOption) (executor.Result, error) {
		if strings.HasPrefix(sql, "SELECT ") {
			return rows.GetResult(), nil
		}
		updates = append(updates, sql)
		return executor.Result{}, nil
	}
	ctx := defines.AttachAccountId(context.Background(), 42)
	require.NoError(t, renameSrcTable(ctx, "cn", nil, 1, 10, "source", "renamed"))
	require.Len(t, updates, 2)
	for i, name := range []string{"first", "last"} {
		require.Contains(t, updates[i], "job_name = '"+name+"'")
		// Decode the persisted spec: a substring also passed when SrcTables
		// silently retained the old name alongside the renamed legacy anchor.
		statement, err := parsers.ParseOne(t.Context(), dialect.MYSQL, updates[i], 1)
		require.NoError(t, err)
		update := statement.(*tree.Update)
		encoded := update.Exprs[0].Expr.(*tree.NumVal).String()
		require.NotEmpty(t, encoded, updates[i])
		// A catalog JSON column stores ByteJson, not the SQL literal bytes.
		jsonValue, err := types.ParseStringToByteJson(encoded)
		require.NoError(t, err)
		stored, err := types.EncodeJson(jsonValue)
		require.NoError(t, err)
		updated, err := UnmarshalJobSpec(stored)
		statement.Free()
		require.NoError(t, err)
		require.Equal(t, "renamed", updated.SrcTable.TableName)
		require.Equal(t, []TableInfo{
			{DBID: 1, TableID: 10, TableName: "renamed"},
			{DBID: 1, TableID: 20, TableName: "other"},
		}, updated.SourceTableInfos())
		require.NotContains(t, updates[i], "materialized_view_100")
	}
	require.Contains(t, updates[0], "job_id = 11")
	require.Contains(t, updates[1], "job_id = 33")
}

func TestUnregisterJobPropagatesRetryableErrorWithoutLocalRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldExecWithResult := ExecWithResult
		defer func() { ExecWithResult = oldExecWithResult }()

		mp := mpool.MustNewZero()
		defer func() {
			require.Equal(t, int64(0), mp.CurrNB())
			mpool.DeleteMPool(mp)
		}()

		retryErr := moerr.NewTxnNeedRetryNoCtx()
		calls := 0
		ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, statementOptions ...executor.StatementOption) (executor.Result, error) {
			calls++
			switch calls {
			case 1:
				require.Contains(t, sql, "SELECT rel_id")
				result := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
				result.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendFixedRows(result, 0, []uint64{11}))
				require.NoError(t, executor.AppendFixedRows(result, 1, []uint64{12}))
				return result.GetResult(), nil
			case 2:
				require.Contains(t, sql, "SELECT drop_at, job_id")
				result := executor.NewMemResult([]types.Type{types.T_timestamp.ToType(), types.T_uint64.ToType()}, mp)
				result.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendFixedRows(result, 0, []types.Timestamp{0}))
				require.NoError(t, executor.AppendFixedRows(result, 1, []uint64{13}))
				res := result.GetResult()
				res.Batches[0].Vecs[0].SetNull(0)
				return res, nil
			case 3:
				require.Contains(t, sql, "UPDATE mo_catalog.mo_iscp_log SET drop_at = now()")
				return executor.Result{}, retryErr
			default:
				t.Fatalf("unexpected local retry: SQL execution %d: %s", calls, sql)
				return executor.Result{}, nil
			}
		}

		ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(7))
		_, err := UnregisterJob(ctx, "", nil, &JobID{DBName: "db", TableName: "tbl", JobName: "job"})
		require.Same(t, retryErr, err)
		require.Equal(t, 3, calls)
	})
}

func newTableIDResult(t *testing.T, tableIDBatches, dbIDBatches [][]uint64) (executor.Result, *mpool.MPool) {
	t.Helper()
	require.Len(t, tableIDBatches, len(dbIDBatches))

	mp := mpool.MustNewZero()
	memRes := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
	for i := range tableIDBatches {
		require.Len(t, tableIDBatches[i], len(dbIDBatches[i]))
		memRes.NewBatchWithRowCount(len(tableIDBatches[i]))
		require.NoError(t, executor.AppendFixedRows(memRes, 0, tableIDBatches[i]))
		require.NoError(t, executor.AppendFixedRows(memRes, 1, dbIDBatches[i]))
	}
	return memRes.GetResult(), mp
}

func TestJobSpecWritesValidateRowBudget(t *testing.T) {
	oldExecWithResult := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExecWithResult })
	ctx := context.WithValue(t.Context(), defines.TenantIDKey{}, uint32(7))
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	catalogErr := errors.New("catalog lookup stopped")
	calls := 0
	ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
		calls++
		return executor.Result{}, catalogErr
	}
	id := &JobID{DBName: "db", TableName: "tbl", JobName: "job"}
	for _, write := range []struct {
		name string
		call func(context.Context, *JobSpec) error
	}{
		{"register", func(ctx context.Context, spec *JobSpec) error {
			_, err := RegisterJob(ctx, "", nil, spec, id, false)
			return err
		}},
		{"update", func(ctx context.Context, spec *JobSpec) error {
			return UpdateJobSpec(ctx, "", nil, id, spec)
		}},
	} {
		t.Run(write.name, func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				kind  ConsumerType
				job   uint16
				rows  int
				valid bool
			}{
				{"negative index target", ConsumerType_IndexSync, TriggerType_Default, -1, false},
				{"implicit default with target", ConsumerType_CNConsumer, 0, 1, false},
				{"timed ordinary job with target", ConsumerType_CNConsumer, TriggerType_Timed, 1, false},
				{"legacy default", ConsumerType_CNConsumer, 0, 0, true},
				{"default index opt-in", ConsumerType_IndexSync, TriggerType_Default, 1, true},
				{"independent ordinary job", ConsumerType_CNConsumer, TriggerType_AlwaysUpdate, 1, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					spec := JobSpec{
						TriggerSpec:  TriggerSpec{JobType: tc.job, TargetRows: tc.rows},
						ConsumerInfo: ConsumerInfo{ConsumerType: int8(tc.kind), InitSQL: "select 1"},
					}
					original := spec
					calls = 0
					err := write.call(ctx, &spec)
					if tc.valid {
						require.ErrorIs(t, err, catalogErr)
						require.Equal(t, 1, calls)
						return
					}
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "got %v", err)
					require.Zero(t, calls)
					require.Equal(t, original, spec)
					require.ErrorIs(t, write.call(canceledCtx, &spec), context.Canceled)
					require.Zero(t, calls)
				})
			}
		})
	}
}

func TestExecWithResultStatementPolicy(t *testing.T) {
	sid := t.Name()
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, sid, zap.NewNop())
	sqlExec := executortest.NewMockSQLExecutor(gomock.NewController(t))
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
	moruntime.SetupServiceBasedRuntime(sid, rt)
	t.Cleanup(func() { rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec) })
	txn := &iscpTxnForTest{}
	for _, policy := range []lock.WaitPolicy{lock.WaitPolicy_Wait, lock.WaitPolicy_FastFail} {
		sqlExec.EXPECT().Exec(gomock.Any(), "update job", gomock.Any()).DoAndReturn(func(_ context.Context, _ string, opts executor.Options) (executor.Result, error) {
			require.Same(t, txn, opts.Txn())
			require.True(t, opts.DisableIncrStatement())
			require.Equal(t, policy, opts.StatementOption().WaitPolicy())
			return executor.Result{}, nil
		})
		var options []executor.StatementOption
		if policy == lock.WaitPolicy_FastFail {
			options = []executor.StatementOption{executor.StatementOption{}.WithWaitPolicy(policy)}
		}
		result, err := ExecWithResult(context.Background(), "update job", sid, txn, options...)
		require.NoError(t, err)
		result.Close()
	}
}

func TestGetTableIDCountsRowsAcrossBatches(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	result, mp := newTableIDResult(t, [][]uint64{{10}, {20}}, [][]uint64{{100}, {200}})
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	ExecWithResult = func(context.Context, string, string, client.TxnOperator, ...executor.StatementOption) (executor.Result, error) {
		return result, nil
	}

	_, _, err := getTableID(context.Background(), "", nil, 0, "db", "tbl")
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid rows 2")
}

func TestUnregisterJobsByDBNameEscapesDatabaseLiteral(t *testing.T) {
	oldExecWithResult := ExecWithResult
	defer func() {
		ExecWithResult = oldExecWithResult
	}()

	mp := mpool.MustNewZero()
	memResult := executor.NewMemResult([]types.Type{types.T_uint64.ToType()}, mp)
	defer func() {
		require.Equal(t, int64(0), mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()

	var capturedSQL string
	ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		capturedSQL = sql
		return memResult.GetResult(), nil
	}

	ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(7))
	err := unregisterJobsByDBName(ctx, "", nil, `db_'name\path`)

	require.NoError(t, err)
	require.Contains(t, capturedSQL, "account_id = 7")
	require.Contains(t, capturedSQL, `reldatabase = 'db_''name\\path'`)
}

func TestUnregisterJobPropagatesRetryableErrorWithoutLocalRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		oldExecWithResult := ExecWithResult
		defer func() {
			ExecWithResult = oldExecWithResult
		}()

		mp := mpool.MustNewZero()
		defer func() {
			require.Equal(t, int64(0), mp.CurrNB())
			mpool.DeleteMPool(mp)
		}()

		retryErr := moerr.NewTxnNeedRetryNoCtx()
		calls := 0
		ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
			calls++
			switch calls {
			case 1:
				require.Contains(t, sql, "SELECT rel_id")
				result := executor.NewMemResult(
					[]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()},
					mp,
				)
				result.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendFixedRows(result, 0, []uint64{11}))
				require.NoError(t, executor.AppendFixedRows(result, 1, []uint64{12}))
				return result.GetResult(), nil
			case 2:
				require.Contains(t, sql, "SELECT drop_at, job_id")
				result := executor.NewMemResult(
					[]types.Type{types.T_timestamp.ToType(), types.T_uint64.ToType()},
					mp,
				)
				result.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendFixedRows(result, 0, []types.Timestamp{0}))
				require.NoError(t, executor.AppendFixedRows(result, 1, []uint64{13}))
				res := result.GetResult()
				res.Batches[0].Vecs[0].SetNull(0)
				return res, nil
			case 3:
				require.Contains(t, sql, "UPDATE mo_catalog.mo_iscp_log SET drop_at = now()")
				return executor.Result{}, retryErr
			default:
				t.Fatalf("unexpected local retry: SQL execution %d: %s", calls, sql)
				return executor.Result{}, nil
			}
		}

		ctx := context.WithValue(context.Background(), defines.TenantIDKey{}, uint32(7))
		_, err := UnregisterJob(ctx, "", nil, &JobID{
			DBName:    "db",
			TableName: "tbl",
			JobName:   "job",
		})

		require.Same(t, retryErr, err)
		require.Equal(t, 3, calls)
	})
}

func newTableIDResult(t *testing.T, tableIDBatches, dbIDBatches [][]uint64) (executor.Result, *mpool.MPool) {
	t.Helper()
	require.Len(t, tableIDBatches, len(dbIDBatches))

	mp := mpool.MustNewZero()
	memRes := executor.NewMemResult([]types.Type{types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
	for i := range tableIDBatches {
		require.Len(t, tableIDBatches[i], len(dbIDBatches[i]))
		memRes.NewBatchWithRowCount(len(tableIDBatches[i]))
		require.NoError(t, executor.AppendFixedRows(memRes, 0, tableIDBatches[i]))
		require.NoError(t, executor.AppendFixedRows(memRes, 1, dbIDBatches[i]))
	}
	return memRes.GetResult(), mp
}

// A rename changes the vars of the InitSQL template of each job that has not run it, and
// leaves the jobs that did, the jobs without InitSQL and InitSQLs that are not templates
// as they are.
func TestRenamePendingInitSQL(t *testing.T) {
	oldExecWithResult := ExecWithResult
	t.Cleanup(func() { ExecWithResult = oldExecWithResult })
	ctx := context.WithValue(t.Context(), defines.TenantIDKey{}, uint32(7))
	mp := mpool.MustNewZero()

	template := func(table string) string {
		tmpl := compileplugin.NewInitSQLTemplate("db", table, "ivf")
		tmpl.SetColumn("pk", "id")
		tmpl.SetColumn("part", "v")
		tmpl.SetColumnList("include", []string{"a", "b"})
		tmpl.SQL = []string{"SELECT {{ident .columns.pk}} FROM {{qident .db .table}}"}
		payload, err := tmpl.Encode()
		require.NoError(t, err)
		return payload
	}
	type job struct {
		name    string
		index   string
		initSQL string
		stage   int8
	}
	var jobs []job
	newRows := func() executor.Result {
		rows := executor.NewMemResult([]types.Type{
			types.T_varchar.ToType(), types.T_uint64.ToType(), types.T_json.ToType(), types.T_json.ToType(),
		}, mp)
		rows.NewBatchWithRowCount(len(jobs))
		encodeJSON := func(text string) []byte {
			byteJSON, err := types.ParseStringToByteJson(text)
			require.NoError(t, err)
			encoded, err := types.EncodeJson(byteJSON)
			require.NoError(t, err)
			return encoded
		}
		names := make([]string, 0, len(jobs))
		specs := make([][]byte, 0, len(jobs))
		statuses := make([][]byte, 0, len(jobs))
		ids := make([]uint64, 0, len(jobs))
		for i, j := range jobs {
			spec := &JobSpec{ConsumerInfo: ConsumerInfo{IndexName: j.index}}
			if j.initSQL != "" {
				spec.ConsumerInfo.InitSQL = base64.StdEncoding.EncodeToString([]byte(j.initSQL))
			}
			specStr, err := MarshalJobSpec(spec)
			require.NoError(t, err)
			statusStr, err := MarshalJobStatus(&JobStatus{Stage: j.stage})
			require.NoError(t, err)
			names, specs, statuses, ids = append(names, j.name), append(specs, encodeJSON(specStr)), append(statuses, encodeJSON(statusStr)), append(ids, uint64(i+1))
		}
		require.NoError(t, executor.AppendStringRows(rows, 0, names))
		require.NoError(t, executor.AppendFixedRows(rows, 1, ids))
		require.NoError(t, executor.AppendBytesRows(rows, 2, specs))
		require.NoError(t, executor.AppendBytesRows(rows, 3, statuses))
		return rows.GetResult()
	}
	var updates []string
	ExecWithResult = func(_ context.Context, sql string, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		if strings.HasPrefix(sql, "SELECT") {
			require.Contains(t, sql, "account_id = 7 AND table_id = 42 AND drop_at IS NULL")
			return newRows(), nil
		}
		updates = append(updates, sql)
		return executor.Result{}, nil
	}

	jobs = []job{
		{"pending", "ivf", template("t"), JobStage_Init},
		{"built", "ivf2", template("t"), JobStage_Running},
		{"no-init", "hnsw", "", JobStage_Init},
		{"legacy", "ft", "ALTER TABLE `db`.`t` ALTER REINDEX `ft` fulltext2 FORCE_SYNC", JobStage_Init},
		{"stale", "ivf3", template("stale"), JobStage_Init},
	}
	r := compileplugin.InitSQLRename{DbName: "db", OldTable: "t", NewTable: "t2",
		Columns: map[string]string{"id": "pk2", "b": "b2"}}
	require.NoError(t, RenamePendingInitSQL(ctx, "", nil, 42, r))
	require.Len(t, updates, 2)
	require.Contains(t, updates[0], "'pending'")
	require.Contains(t, updates[1], "'stale'")
	want := compileplugin.NewInitSQLTemplate("db", "t2", "ivf")
	want.SetColumn("pk", "pk2")
	want.SetColumn("part", "v")
	want.SetColumnList("include", []string{"a", "b2"})
	want.SQL = []string{"SELECT {{ident .columns.pk}} FROM {{qident .db .table}}"}
	payload, err := want.Encode()
	require.NoError(t, err)
	require.Contains(t, updates[0], base64.StdEncoding.EncodeToString([]byte(payload)))

	updates, jobs = nil, jobs[:1]
	require.NoError(t, RenamePendingInitSQL(ctx, "", nil, 42,
		compileplugin.InitSQLRename{DbName: "db", OldTable: "t", NewTable: "t", Columns: map[string]string{"x": "y"}}))
	require.Empty(t, updates)

	jobs = []job{{"bad", "ivf", "{not json", JobStage_Init}}
	require.Error(t, RenamePendingInitSQL(ctx, "", nil, 42, r))
	require.Empty(t, updates)
}

// initSQLStatements renders a template with the job's names and splits other payloads.
func TestInitSQLStatements(t *testing.T) {
	tmpl := compileplugin.NewInitSQLTemplate("db", "stale", "stale_ix")
	tmpl.SetColumn("pk", "id")
	tmpl.SQL = []string{"ALTER TABLE {{qident .db .table}} ALTER REINDEX {{ident .index}} ivfflat FORCE_SYNC",
		"SELECT {{ident .columns.pk}}"}
	payload, err := tmpl.Encode()
	require.NoError(t, err)
	stmts, err := initSQLStatements(payload, "db", "t`2", "ix")
	require.NoError(t, err)
	require.Equal(t, []string{"ALTER TABLE `db`.`t``2` ALTER REINDEX `ix` ivfflat FORCE_SYNC", "SELECT `id`"}, stmts)

	stmts, err = initSQLStatements(`["SELECT 1","SELECT 2"]`, "db", "t", "ix")
	require.NoError(t, err)
	require.Equal(t, []string{"SELECT 1", "SELECT 2"}, stmts)

	_, err = initSQLStatements(`{"vars":{},"sql":["{{.missing}}"]}`, "db", "t", "ix")
	require.Error(t, err)
}
