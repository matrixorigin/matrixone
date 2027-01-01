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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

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
				return activeIndexJobResult(t, mp, 13), nil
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

func activeIndexJobResult(t *testing.T, mp *mpool.MPool, generation uint64) executor.Result {
	t.Helper()
	result := executor.NewMemResult(
		[]types.Type{types.T_timestamp.ToType(), types.T_uint64.ToType()},
		mp,
	)
	result.NewBatchWithRowCount(1)
	require.NoError(t, executor.AppendFixedRows(result, 0, []types.Timestamp{0}))
	require.NoError(t, executor.AppendFixedRows(result, 1, []uint64{generation}))
	res := result.GetResult()
	res.Batches[0].Vecs[0].SetNull(0)
	return res
}

func TestRenameIndexJobRequiresExclusiveGeneration(t *testing.T) {
	original := ExecWithResult
	defer func() { ExecWithResult = original }()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctx := defines.AttachAccountId(t.Context(), 7)
	for _, cause := range []string{"destination active", "drain canceled", "source retired"} {
		t.Run(cause, func(t *testing.T) {
			var drained bool
			ExecWithResult = func(_ context.Context, sql, _ string, _ client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
				switch {
				case strings.HasPrefix(sql, "SELECT"):
					if strings.Contains(sql, "index_before") || cause == "destination active" {
						return activeIndexJobResult(t, mp, 13), nil
					}
				case strings.HasPrefix(sql, "UPDATE"):
					require.True(t, drained)
					require.Equal(t, "source retired", cause)
					// The conditional retirement lost its row. No successor may be published.
				default:
					t.Fatalf("unexpected write after failed handoff: %s", sql)
				}
				return executor.Result{}, nil
			}
			err := RenameIndexJob(ctx, "", nil, 11, "before", "after", func(key JobRuntimeKey) error {
				require.Equal(t, NewJobRuntimeKey(7, 11, "index_before", 13), key)
				drained = true
				if cause == "drain canceled" {
					return context.Canceled
				}
				return nil
			})
			switch cause {
			case "destination active":
				require.Error(t, err)
				require.False(t, drained)
			case "drain canceled":
				require.ErrorIs(t, err, context.Canceled)
			case "source retired":
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
			}
			require.Zero(t, mp.CurrNB())
		})
	}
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
