// Copyright 2026 Matrix Origin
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

package table_function

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/subscriptionmetadata"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/stretchr/testify/require"
)

func makeSubscriptionCandidateResult(
	t *testing.T,
	mp *mpool.MPool,
	startDatabaseID uint64,
	count int,
	accountList string,
) executor.Result {
	t.Helper()
	columnTypes := []types.Type{
		types.T_uint64.ToType(),
		types.New(types.T_varchar, 5000, 0),
		types.T_uint32.ToType(),
		types.New(types.T_varchar, 300, 0),
		types.T_uint32.ToType(),
		types.New(types.T_varchar, 300, 0),
		types.New(types.T_varchar, 5000, 0),
		types.T_text.ToType(),
		types.T_text.ToType(),
		types.T_uint32.ToType(),
	}
	bat := batch.NewWithSize(len(columnTypes))
	for i := range columnTypes {
		bat.Vecs[i] = vector.NewVec(columnTypes[i], mp)
	}
	for i := 0; i < count; i++ {
		databaseID := startDatabaseID + uint64(i)
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], databaseID, false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[1], []byte(fmt.Sprintf("sub_%d", databaseID)), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[2], uint32(9), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[3], []byte("subscriber"), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[4], uint32(22), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[5], []byte("publisher"), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[6], []byte("source_db"), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[7], []byte("*"), false, mp))
		require.NoError(t, vector.AppendBytes(bat.Vecs[8], []byte(accountList), false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[9], uint32(22), false, mp))
	}
	bat.SetRowCount(count)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
}

func makeSubscriptionAliasResult(t *testing.T, mp *mpool.MPool, start uint64, count int) executor.Result {
	t.Helper()
	result := makeSubscriptionCandidateResult(t, mp, start, count, "all")
	bat := result.Batches[0]
	for _, column := range []int{3, 4, 7, 8, 9} {
		bat.Vecs[column].Free(mp)
	}
	emptyTableList := vector.NewVec(types.T_bool.ToType(), mp)
	for range count {
		require.NoError(t, vector.AppendFixed(emptyTableList, false, false, mp))
	}
	bat.Vecs = []*vector.Vector{bat.Vecs[0], bat.Vecs[1], bat.Vecs[2], bat.Vecs[5], bat.Vecs[6], emptyTableList}
	return result
}

func makeSubscriptionTableSourceResult(
	t *testing.T,
	mp *mpool.MPool,
	accounts []uint32,
	owners []uint32,
) executor.Result {
	t.Helper()
	require.Len(t, owners, len(accounts))
	bat := batch.NewWithSize(len(subscriptionTablesConfig.columnTypes))
	for i, typ := range subscriptionTablesConfig.columnTypes {
		bat.Vecs[i] = vector.NewVec(typ, mp)
	}
	for row := range accounts {
		for column := range bat.Vecs {
			switch column {
			case 0:
				require.NoError(t, vector.AppendFixed(bat.Vecs[column], accounts[row], false, mp))
			case 12:
				require.NoError(t, vector.AppendFixed(bat.Vecs[column], owners[row], false, mp))
			default:
				require.NoError(t, vector.AppendNull(bat.Vecs[column], mp))
			}
		}
	}
	bat.SetRowCount(len(accounts))
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
}

func closedSignal() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func TestSubscriptionMetadataSourceOwnerAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		publisher, source, subscriber uint32
		accounts                      string
		allowed                       bool
	}{
		{"ordinary", 22, 22, 7, "all", true},
		{"system foreign third party", 0, 41, 7, "all", true},
		{"owner-only foreign", 22, 7, 7, "subscriber", true},
		{"duplicate owner names", 22, 7, 7, "subscriber,subscriber", true},
		{"canonical trimmed names", 22, 7, 7, "subscriber, subscriber ", true},
		{"system physical owner", 22, 0, 0, "sys", true},
		{"foreign third party", 22, 41, 7, "subscriber", false},
		{"foreign all targets", 22, 7, 7, "all", false},
		{"foreign wider targets", 22, 7, 7, "subscriber,another", false},
		{"withdrawn membership", 0, 41, 7, "another", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := "subscriber"
			if tc.subscriber == 0 {
				name = "sys"
			}
			require.Equal(t, tc.allowed, subscriptionCandidateAuthorized(subscriptionCandidate{
				subscriberID: tc.subscriber, subscriberName: name,
				publisherID: tc.publisher, publisherName: "publisher", sourceAccountID: tc.source,
				accountList: tc.accounts,
			}))
		})
	}
}

func TestSubscriptionMetadataQueryBuilders(t *testing.T) {
	candidateSQL := buildSubscriptionAliasQuery(17, 91)
	require.Contains(t, candidateSQL, "d.account_id = 17")
	require.Contains(t, candidateSQL, "d.dat_id > 91")
	require.Contains(t, candidateSQL, "d.dat_type = "+sqlquote.String("subscription"))
	require.Contains(t, candidateSQL, "LENGTH(s.pub_tables) = 0")
	require.NotContains(t, candidateSQL, "s.pub_account_id")
	require.NotContains(t, candidateSQL, "s.status", "historical authorization must not filter aliases")
	require.NotContains(t, candidateSQL, "mo_pubs")
	authorized := buildAuthorizedSubscriptionQuery(17, []subscriptionAlias{{id: 99, name: "sub'alias", owner: 8, publisher: "pub'account", publication: "pub'name"}})
	require.Contains(t, authorized, "subscriber.account_id = 17")
	require.Contains(t, authorized, sqlquote.String("pub'account"))
	require.Contains(t, authorized, sqlquote.String("pub'name"))
	require.Contains(t, authorized, "publisher.status <> 'suspend'")
	require.Contains(t, authorized, "source.dat_id = p.database_id AND source.datname = p.database_name")
	require.Contains(t, authorized, "CASE WHEN p.database_id = 0 THEN p.account_id ELSE source.account_id END")
	require.Contains(t, authorized, "p.database_id = 0 OR source.dat_id IS NOT NULL", "a missing persisted source must not fall back to the publisher decoy")
	require.NotContains(t, candidateSQL, "p.all_table")
	require.Contains(t, candidateSQL, "LIMIT 64")

	candidate := subscriptionCandidate{
		subscriberID:      17,
		localDatabaseID:   99,
		localDatabaseName: "sub'alias",
		localOwner:        8,
		publisherID:       23,
		sourceAccountID:   41,
		sourceDatabase:    "source'db",
	}
	tablesSQL := buildSubscriptionTablesQuery(candidate, []string{"orders", "odd'name"})
	require.Contains(t, tablesSQL, "CAST(17 AS INT UNSIGNED) AS account_id")
	require.Contains(t, tablesSQL, "CAST(99 AS BIGINT UNSIGNED) AS reldatabase_id")
	require.Contains(t, tablesSQL, "CAST(8 AS INT UNSIGNED) AS owner")
	require.Contains(t, tablesSQL, "CAST(41 AS INT UNSIGNED) AS publisher_account_id")
	require.NotContains(t, tablesSQL, "CAST(23 AS INT UNSIGNED) AS publisher_account_id")
	require.Contains(t, tablesSQL, "CAST("+sqlquote.String("sub'alias")+" AS VARCHAR(5000))")
	require.Contains(t, tablesSQL, "tbl.reldatabase = "+sqlquote.String("source'db"))
	require.Contains(t, tablesSQL, sqlquote.String("odd'name"))

	columnsSQL := buildSubscriptionColumnsQuery(candidate, []string{"orders"})
	require.Contains(t, columnsSQL, "CAST(17 AS INT UNSIGNED) AS account_id")
	require.Contains(t, columnsSQL, "CAST("+sqlquote.String("sub'alias")+" AS VARCHAR(256))")
	require.Contains(t, columnsSQL, "CAST(mk.key_priority AS BIGINT) AS key_priority")
	require.Contains(t, columnsSQL, "JOIN mo_catalog.mo_tables mt")
	require.Contains(t, columnsSQL, "CAST(8 AS INT UNSIGNED) AS table_owner, mc.att_is_unsigned ")
	require.Contains(t, columnsSQL, "mc.att_relname IN ("+sqlquote.String("orders")+")")
	require.Contains(t, columnsSQL, "kt.relname IN ("+sqlquote.String("orders")+")")
	require.Contains(t, columnsSQL, "pt.relname IN ("+sqlquote.String("orders")+")")
	// Persisted V58 COLUMNS still consumes this producer on a newer CN.
	// Filtering View rows here would hide them until the tenant migration runs.
	require.NotContains(t, columnsSQL, "mt.relkind = 'v'")

	allTablesSQL := buildSubscriptionTablesQuery(candidate, nil)
	require.NotContains(t, allTablesSQL, "tbl.relname IN")
}

func TestSubscriptionMetadataAliasVisibility(t *testing.T) {
	original := subscriptionMetadataRunSQL
	t.Cleanup(func() { subscriptionMetadataRunSQL = original })
	for _, mode := range []string{"visible", "absent", "query failure", "bad type", "missing vector", "short vector", "null identity", "nonadvancing", "oversized"} {
		t.Run(mode, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			data := sqlexec.NewSqlContext(t.Context(), "", nil, 7, nil)
			calls := 0
			subscriptionMetadataRunSQL = func(proc *sqlexec.SqlProcess, query string) (executor.Result, error) {
				calls++
				require.Same(t, data, proc.SqlCtx)
				require.Contains(t, query, "account_id = 7")
				require.Contains(t, query, "dat_id > 11")
				count := 1
				if mode == "absent" {
					count = 0
				}
				if mode == "oversized" {
					count = subscriptionCandidatePageSize + 1
				}
				start := uint64(12)
				if mode == "nonadvancing" {
					start = 11
				}
				result := makeSubscriptionAliasResult(t, mp, start, count)
				bat := result.Batches[0]
				if mode == "bad type" || mode == "short vector" || mode == "null identity" {
					bat.Vecs[0].Free(mp)
					typ := types.T_uint64
					if mode == "bad type" {
						typ = types.T_varchar
					}
					bat.Vecs[0] = vector.NewVec(typ.ToType(), mp)
					if mode == "bad type" {
						require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte("12"), false, mp))
					} else if mode == "null identity" {
						require.NoError(t, vector.AppendFixed(bat.Vecs[0], uint64(12), true, mp))
					}
				}
				if mode == "missing vector" {
					bat.Vecs[5].Free(mp)
					bat.Vecs = bat.Vecs[:5]
				}
				if mode == "query failure" {
					return result, context.Canceled
				}
				return result, nil
			}
			aliases, _, err := readSubscriptionAliases(data, 7, 11)
			require.Equal(t, 1, calls)
			if mode == "visible" || mode == "absent" {
				require.NoError(t, err)
				if mode == "visible" {
					require.Equal(t, "sub_12", aliases[0].name)
				} else {
					require.Empty(t, aliases)
				}
			} else {
				require.Error(t, err)
			}
			require.Zero(t, mp.CurrNB(), "even malformed/failed alias results must be released")
		})
	}
}

type failedSubscriptionAuthorization struct{}

func (failedSubscriptionAuthorization) SubscriptionMetadataSnapshot(context.Context) (*client.SnapshotAdmission, error) {
	return nil, context.DeadlineExceeded
}

func TestSubscriptionMetadataAuthorizationFailureTerminatesProducer(t *testing.T) {
	ctx := context.WithValue(t.Context(), subscriptionmetadata.AuthorizationSnapshotKey{}, failedSubscriptionAuthorization{})
	stream := make(chan executor.Result, 1)
	errors := make(chan error, 1)
	done := make(chan struct{})
	runSubscriptionMetadataProducer(ctx, sqlexec.NewSqlContext(ctx, "", nil, 7, nil), 7, &subscriptionColumnsConfig, stream, errors, done, nil)
	<-done
	_, open := <-stream
	require.False(t, open, "failed admission cannot expose historical success")
	require.ErrorIs(t, <-errors, context.DeadlineExceeded)
}

func TestSubscriptionMetadataCancelWaitsForAuthorizationTransaction(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	queryEntered, rollbackEntered, releaseRollback := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseRollback) })
	ctrl := gomock.NewController(t)
	sqlExec := executortest.NewMockSQLExecutor(ctrl)
	txnExec := executortest.NewMockTxnExecutor(ctrl)
	txnExec.EXPECT().Txn().Return(nil)
	rt := moruntime.ServiceRuntime(proc.GetService())
	previous, existed := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
	t.Cleanup(func() {
		if existed {
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
		}
	})
	var finished atomic.Int32
	sqlExec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, callback func(executor.TxnExecutor) error, opts executor.Options) error {
			if opts.HasExistsTxn() || !opts.HasTxnIsolation() || opts.TxnIsolation() != txn.TxnIsolation_SI {
				return fmt.Errorf("authorization must own an independent SI transaction")
			}
			err := callback(txnExec)
			close(rollbackEntered)
			select {
			case <-releaseRollback:
			case <-ctx.Done():
			}
			finished.Add(1)
			return err
		})
	original := subscriptionMetadataRunSQL
	t.Cleanup(func() { subscriptionMetadataRunSQL = original })
	dataCtx, stopData := context.WithCancel(ctx)
	subscriptionMetadataRunSQL = func(*sqlexec.SqlProcess, string) (executor.Result, error) {
		close(queryEntered)
		<-dataCtx.Done()
		return executor.Result{}, dataCtx.Err()
	}
	state := subscriptionMetadataState{streaming: true, streamCh: make(chan executor.Result, 1), errCh: make(chan error, 1), streamDone: make(chan struct{}), streamCancel: stopData}
	stopped := make(chan struct{})
	startStop := sync.OnceFunc(func() { go func() { state.stopStreaming(); close(stopped) }() })
	t.Cleanup(func() {
		stopData()
		release()
		startStop()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("producer cleanup did not terminate")
		}
	})
	go runSubscriptionMetadataProducer(dataCtx, sqlexec.NewSqlContext(dataCtx, proc.GetService(), nil, 7, nil), 7, &subscriptionColumnsConfig, state.streamCh, state.errCh, state.streamDone, proc.Mp())
	select {
	case <-queryEntered:
	case <-ctx.Done():
		t.Fatal("alias read was not entered")
	}
	startStop()
	select {
	case <-rollbackEntered:
	case <-ctx.Done():
		t.Fatal("authorization cleanup was not entered")
	}
	select {
	case <-stopped:
		t.Fatal("stop returned before authorization transaction cleanup")
	default:
	}
	require.Zero(t, finished.Load())
	release()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("stop did not join producer")
	}
	require.EqualValues(t, 1, finished.Load())
	require.False(t, state.streaming)
	require.Nil(t, state.streamCh)
}

func TestSubscriptionMetadataProducerFailureClosure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		partial bool
	}{
		{name: "complete"},
		{name: "authorization query"},
		{name: "authorization decode"},
		{name: "source before rows"},
		{name: "source after rows", partial: true},
		{name: "executor channel after rows", partial: true},
		{name: "transaction finish after rows", partial: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			proc.Ctx = defines.AttachAccountId(ctx, 7)
			t.Cleanup(cancel)
			mp := mpool.MustNewZero()
			t.Cleanup(func() {
				defer mpool.DeleteMPool(mp)
				require.Zero(t, mp.CurrNB(), "producer and queued Results must be released")
			})
			ctrl := gomock.NewController(t)
			// No Commit/Rollback expectation: neither borrowed operator may be closed here.
			dataTxn := mock_frontend.NewMockTxnOperator(ctrl)
			authorityTxn := mock_frontend.NewMockTxnOperator(ctrl)
			proc.Base.TxnOperator = dataTxn
			sqlExec := executortest.NewMockSQLExecutor(ctrl)
			txnExec := executortest.NewMockTxnExecutor(ctrl)
			txnExec.EXPECT().Txn().Return(authorityTxn)
			rt := moruntime.ServiceRuntime(proc.GetService())
			previous, existed := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
			t.Cleanup(func() {
				if existed {
					rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
				} else {
					rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
				}
			})
			fault := fmt.Errorf("injected subscription metadata failure")
			var finished atomic.Int32
			var callbackErr error
			sqlExec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, callback func(executor.TxnExecutor) error, opts executor.Options) error {
					defer finished.Add(1)
					if opts.HasExistsTxn() || !opts.HasTxnIsolation() || opts.TxnIsolation() != txn.TxnIsolation_SI {
						return fmt.Errorf("authorization must own an independent SI transaction")
					}
					callbackErr = callback(txnExec)
					if callbackErr == nil && tc.name == "transaction finish after rows" {
						return fault
					}
					return callbackErr
				})
			originalSQL, originalStream := subscriptionMetadataRunSQL, subscriptionMetadataRunStreamingSQL
			t.Cleanup(func() {
				subscriptionMetadataRunSQL, subscriptionMetadataRunStreamingSQL = originalSQL, originalStream
			})
			var aliases, authorizations, sources atomic.Int32
			subscriptionMetadataRunSQL = func(p *sqlexec.SqlProcess, sql string) (executor.Result, error) {
				if !strings.Contains(sql, "mo_pubs") {
					if p.SqlCtx.TxnOperator != dataTxn || aliases.Add(1) != 1 {
						return executor.Result{}, fmt.Errorf("aliases must use the original data transaction exactly once")
					}
					return makeSubscriptionAliasResult(t, mp, 1, 1), nil
				}
				authorizations.Add(1)
				if p.SqlCtx.TxnOperator != authorityTxn {
					return executor.Result{}, fmt.Errorf("publication query must use authorization transaction")
				}
				result := makeSubscriptionCandidateResult(t, mp, 1, 1, "all")
				if tc.name == "authorization query" {
					return result, fault // A failed query may still return resources.
				}
				if tc.name == "authorization decode" {
					result.Batches[0].Vecs[0].Free(mp)
					result.Batches[0].Vecs[0] = vector.NewConstNull(types.T_varchar.ToType(), 1, mp)
				}
				return result, nil
			}
			releaseSource := make(chan struct{})
			release := sync.OnceFunc(func() { close(releaseSource) })
			subscriptionMetadataRunStreamingSQL = func(ctx context.Context, p *sqlexec.SqlProcess, _ string, stream chan executor.Result, errors chan error) (executor.Result, error) {
				sources.Add(1)
				if p.SqlCtx.TxnOperator != dataTxn || p.AccountIDOverride == nil || *p.AccountIDOverride != 22 {
					return executor.Result{}, fmt.Errorf("source must retain data T and publisher identity")
				}
				if tc.name == "source before rows" {
					return executor.Result{}, fault
				}
				rows := 1
				if tc.partial {
					rows = subscriptionOutputBatchSize
				}
				// Constant vectors cross the real output boundary without a large fixture.
				bat := batch.NewWithSize(len(subscriptionTablesConfig.columnTypes))
				for i, typ := range subscriptionTablesConfig.columnTypes {
					bat.Vecs[i] = vector.NewConstNull(typ, rows, mp)
				}
				bat.Vecs[0].Free(mp)
				var err error
				bat.Vecs[0], err = vector.NewConstFixed(types.T_uint32.ToType(), uint32(7), rows, mp)
				if err != nil {
					bat.Clean(mp)
					return executor.Result{}, err
				}
				bat.SetRowCount(rows)
				result := executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
				select {
				case stream <- result:
				case <-ctx.Done():
					result.Close()
					return executor.Result{}, ctx.Err()
				}
				if !tc.partial {
					return executor.Result{}, nil
				}
				select {
				case <-releaseSource:
				case <-ctx.Done():
					return executor.Result{}, ctx.Err()
				}
				queued := makeSubscriptionTableSourceResult(t, mp, []uint32{7}, []uint32{9})
				select {
				case stream <- queued:
				case <-ctx.Done():
					queued.Close()
					return executor.Result{}, ctx.Err()
				}
				if tc.name == "executor channel after rows" {
					errors <- fault
					return executor.Result{}, nil
				}
				if tc.name == "transaction finish after rows" {
					return executor.Result{}, nil
				}
				return executor.Result{}, fault
			}
			state := &subscriptionMetadataState{config: &subscriptionTablesConfig}
			t.Cleanup(func() { cancel(); release(); state.free(nil, proc, false, nil) })
			tf := &TableFunction{Attrs: []string{"account_id"}}
			tf.ctr.retSchema = []types.Type{types.T_uint32.ToType()}
			err := state.start(tf, proc, 0, nil)
			if tc.partial || tc.name == "complete" {
				require.NoError(t, err)
				out, callErr := state.call(tf, proc)
				require.NoError(t, callErr)
				expectedRows := 1
				if tc.partial {
					expectedRows = subscriptionOutputBatchSize
				}
				require.Equal(t, expectedRows, out.Batch.RowCount())
				require.Equal(t, uint32(7), vector.GetFixedAtWithTypeCheck[uint32](out.Batch.Vecs[0], 0))
				release()
				select {
				case <-state.streamDone:
				case <-ctx.Done():
					t.Fatal("authorization transaction did not terminate")
				}
				out, err = state.call(tf, proc)
				if tc.name == "complete" {
					require.NoError(t, err)
					require.Nil(t, out.Batch)
				}
			}
			if tc.name == "authorization decode" {
				require.ErrorContains(t, err, "invalid vector")
			} else if tc.name != "complete" {
				require.ErrorIs(t, err, fault, "an error after output must not become successful EOF")
			}
			state.free(nil, proc, false, err)
			require.EqualValues(t, 1, finished.Load())
			require.EqualValues(t, 1, aliases.Load())
			require.EqualValues(t, 1, authorizations.Load())
			if strings.HasPrefix(tc.name, "authorization") {
				require.Zero(t, sources.Load())
			} else {
				require.EqualValues(t, 1, sources.Load())
			}
			if tc.name == "complete" || tc.name == "transaction finish after rows" {
				require.NoError(t, callbackErr)
			} else {
				require.Error(t, callbackErr, "independent transaction owner must observe scan failure")
			}
			require.False(t, state.streaming)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestSubscriptionMetadataRejectsCrossAccountCaller(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.Ctx = defines.AttachAccountId(proc.Ctx, 7)
	state := &subscriptionMetadataState{config: &subscriptionTablesConfig}
	t.Cleanup(func() { state.free(nil, proc, false, nil) })
	tf := &TableFunction{
		Attrs:        []string{"account_id"},
		ScanSnapshot: &planpb.Snapshot{Tenant: &planpb.SnapshotTenant{TenantID: 9}},
	}
	tf.ctr.retSchema = []types.Type{types.T_uint32.ToType()}
	require.ErrorContains(t, state.start(tf, proc, 0, nil), "requires the system account")
	require.False(t, state.streaming)
	require.Nil(t, state.streamDone, "rejection must precede producer admission")
	account, err := defines.GetAccountId(proc.Ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(7), account)
}

func TestPublicationTableChunksAreBounded(t *testing.T) {
	names := make([]string, subscriptionTableFilterSize+2)
	for i := range names {
		names[i] = fmt.Sprintf("t%d", i)
	}
	candidate := subscriptionCandidate{tableList: strings.Join(names, ",")}

	var chunks [][]string
	require.NoError(t, forEachPublicationTableChunk(candidate, func(chunk []string) error {
		chunks = append(chunks, append([]string(nil), chunk...))
		return nil
	}))
	require.Len(t, chunks, 2)
	require.Len(t, chunks[0], subscriptionTableFilterSize)
	require.Len(t, chunks[1], 2)

	candidate.tableList = "valid,,invalid"
	require.ErrorContains(t, forEachPublicationTableChunk(candidate, func([]string) error { return nil }),
		"empty table name")
	candidate.tableList = ""
	require.ErrorContains(t, forEachPublicationTableChunk(candidate, func([]string) error { return nil }),
		"empty table list")

	chunks = nil
	candidate.tableList = "still_scoped"
	require.NoError(t, forEachPublicationTableChunk(candidate, func(chunk []string) error {
		chunks = append(chunks, append([]string(nil), chunk...))
		return nil
	}))
	require.Equal(t, [][]string{{"still_scoped"}}, chunks)

	chunks = nil
	candidate.tableList = pubsub.TableAll
	require.NoError(t, forEachPublicationTableChunk(candidate, func(chunk []string) error {
		chunks = append(chunks, chunk)
		return nil
	}))
	require.Equal(t, [][]string{nil}, chunks)
}

func TestDecodeSubscriptionCandidatesAndAuthorization(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	result := makeSubscriptionCandidateResult(t, mp, 10, 2, "subscriber,other")
	require.NoError(t, vector.SetFixedAtWithTypeCheck(result.Batches[0].Vecs[9], 1, uint32(41)))
	candidates, rows, lastID, err := decodeSubscriptionCandidates(result, 9)
	require.NoError(t, err)
	require.Equal(t, 2, rows)
	require.Equal(t, uint64(11), lastID)
	require.Len(t, candidates, 2)
	require.Equal(t, uint32(22), candidates[1].publisherID)
	require.Equal(t, uint32(41), candidates[1].sourceAccountID)
	require.False(t, subscriptionCandidateAuthorized(candidates[1]))
	require.Equal(t, "sub_10", candidates[0].localDatabaseName)
	require.True(t, subscriptionCandidateAuthorized(candidates[0]))
	result.Close()
	require.Equal(t, "sub_10", candidates[0].localDatabaseName, "decoded strings must outlive the result")
	require.Zero(t, mp.CurrNB())

	candidates[0].accountList = "another"
	require.False(t, subscriptionCandidateAuthorized(candidates[0]))
	candidates[0].accountList = "all"
	require.True(t, subscriptionCandidateAuthorized(candidates[0]))
	candidates[0].publisherName = candidates[0].subscriberName
	require.False(t, subscriptionCandidateAuthorized(candidates[0]))
	for _, mode := range []string{"null", "short", "type"} {
		t.Run(mode, func(t *testing.T) {
			result := makeSubscriptionCandidateResult(t, mp, 1, 1, "all")
			defer result.Close()
			bat := result.Batches[0]
			bat.Vecs[9].Free(mp)
			typ := types.T_uint32
			if mode == "type" {
				typ = types.T_varchar
			}
			bat.Vecs[9] = vector.NewVec(typ.ToType(), mp)
			if mode == "null" {
				require.NoError(t, vector.AppendFixed(bat.Vecs[9], uint32(0), true, mp))
			} else if mode == "type" {
				require.NoError(t, vector.AppendBytes(bat.Vecs[9], []byte("22"), false, mp))
			}
			_, _, _, err := decodeSubscriptionCandidates(result, 0)
			require.Error(t, err, "unknown physical ownership must not become publisher fallback")
		})
		require.Zero(t, mp.CurrNB())
	}
}

func TestSubscriptionMetadataProducerPaginatesAndUsesPhysicalSourceIdentity(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	originalRunSQL := subscriptionMetadataRunSQL
	originalRunStreamingSQL := subscriptionMetadataRunStreamingSQL
	t.Cleanup(func() {
		subscriptionMetadataRunSQL = originalRunSQL
		subscriptionMetadataRunStreamingSQL = originalRunStreamingSQL
	})

	firstPage := makeSubscriptionAliasResult(t, mp, 1, subscriptionCandidatePageSize)
	var mu sync.Mutex
	var candidateQueries []string
	candidateCalls := 0
	subscriptionMetadataRunSQL = func(proc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		if strings.Contains(sql, "mo_pubs") {
			if proc.SqlCtx.CNUuid != "authority" {
				return executor.Result{}, fmt.Errorf("publication eligibility must use A")
			}
			// The final alias has lost current eligibility; pagination must still
			// advance by the full historical alias page, not the admitted rows.
			result := makeSubscriptionCandidateResult(t, mp, 1, subscriptionCandidatePageSize-1, "all")
			// A sys publication now sources account 22. Its publisher must not
			// become the execution identity for the historical catalog scan.
			for row := 0; row < result.Batches[0].RowCount(); row++ {
				require.NoError(t, vector.SetFixedAtWithTypeCheck(result.Batches[0].Vecs[4], row, uint32(0)))
			}
			return result, nil
		}
		if proc.SqlCtx.CNUuid != "data" {
			return executor.Result{}, fmt.Errorf("aliases must use data T")
		}
		mu.Lock()
		defer mu.Unlock()
		candidateQueries = append(candidateQueries, sql)
		candidateCalls++
		if candidateCalls == 1 {
			return firstPage, nil
		}
		return executor.Result{}, nil
	}

	publisherCalls := 0
	subscriptionMetadataRunStreamingSQL = func(
		_ context.Context,
		sqlProcess *sqlexec.SqlProcess,
		sql string,
		_ chan executor.Result,
		_ chan error,
	) (executor.Result, error) {
		if sqlProcess.SqlCtx.CNUuid != "data" {
			return executor.Result{}, fmt.Errorf("source schema must remain at data T")
		}
		if sqlProcess.AccountIDOverride == nil || *sqlProcess.AccountIDOverride != 22 {
			return executor.Result{}, fmt.Errorf("unexpected physical source identity")
		}
		if !strings.Contains(sql, "CAST(7 AS INT UNSIGNED) AS account_id") {
			return executor.Result{}, fmt.Errorf("subscriber identity missing from source query")
		}
		publisherCalls++
		return executor.Result{}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	authority := sqlexec.NewSqlContext(ctx, "authority", nil, 7, nil)
	data := sqlexec.NewSqlContext(ctx, "data", nil, 7, nil)
	streamCh := make(chan executor.Result, subscriptionResultBufferSize)
	errCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(streamCh)
		errCh <- scanSubscriptionMetadata(ctx, authority, data, 7, &subscriptionTablesConfig, streamCh, nil)
	}()
	for result := range streamCh {
		result.Close()
	}
	<-done

	require.Equal(t, subscriptionCandidatePageSize-1, publisherCalls)
	require.Len(t, candidateQueries, 2)
	require.Contains(t, candidateQueries[1], "d.dat_id > 64")
	select {
	case err := <-errCh:
		require.NoError(t, err)
	default:
	}
	require.Zero(t, mp.CurrNB(), "candidate pages must be closed before the producer exits")
}

func TestSubscriptionMetadataStateProjectionAndLimit(t *testing.T) {
	proc := testutil.NewProc(t)
	internalMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(internalMP)

	newState := func(result executor.Result, limited bool) *subscriptionMetadataState {
		output := batch.NewWithSize(2)
		output.Vecs[0] = vector.NewVec(types.T_uint32.ToType(), proc.Mp())
		output.Vecs[1] = vector.NewVec(types.T_uint32.ToType(), proc.Mp())
		streamCh := make(chan executor.Result, 1)
		streamCh <- result
		close(streamCh)
		return &subscriptionMetadataState{
			batch:            output,
			config:           &subscriptionTablesConfig,
			outputSources:    []int{12, 0},
			streaming:        true,
			limited:          limited,
			limit:            1,
			streamCh:         streamCh,
			errCh:            make(chan error, 1),
			streamDone:       closedSignal(),
			streamCancel:     func() {},
			currentResult:    nil,
			currentRowOffset: 0,
		}
	}

	state := newState(makeSubscriptionTableSourceResult(t, internalMP, []uint32{7}, []uint32{9}), false)
	require.NoError(t, state.fillBatch(proc))
	require.Equal(t, []uint32{9}, vector.MustFixedColWithTypeCheck[uint32](state.batch.Vecs[0]))
	require.Equal(t, []uint32{7}, vector.MustFixedColWithTypeCheck[uint32](state.batch.Vecs[1]))
	require.NoError(t, state.end(nil, proc))
	require.Zero(t, internalMP.CurrNB())
	state.free(nil, proc, false, nil)

	state = newState(
		makeSubscriptionTableSourceResult(t, internalMP, []uint32{7, 8}, []uint32{9, 10}),
		true,
	)
	require.NoError(t, state.fillBatch(proc))
	require.Equal(t, 1, state.batch.RowCount())
	require.Equal(t, []uint32{9}, vector.MustFixedColWithTypeCheck[uint32](state.batch.Vecs[0]))
	require.False(t, state.streaming, "reaching the pushed limit must join the producer immediately")
	require.Zero(t, internalMP.CurrNB())
	state.free(nil, proc, false, nil)
}

func TestSubscriptionMetadataClosedStreamPreservesCallerCancellation(t *testing.T) {
	proc := testutil.NewProc(t)
	ctx, cancel := context.WithCancel(proc.Ctx)
	proc.Ctx = ctx
	cancel()

	streamCh := make(chan executor.Result)
	close(streamCh)
	state := &subscriptionMetadataState{
		streamCh: streamCh,
		errCh:    make(chan error, 1),
	}

	for i := 0; i < 100; i++ {
		err := state.readStreamResult(proc)
		require.ErrorIsf(t, err, context.Canceled,
			"iteration %d reported caller cancellation as clean EOF", i)
	}
}

func TestSubscriptionMetadataStateMalformedResultClosesResources(t *testing.T) {
	proc := testutil.NewProc(t)
	internalMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(internalMP)
	malformed := batch.NewWithSize(1)
	malformed.Vecs[0] = vector.NewVec(types.T_uint32.ToType(), internalMP)
	require.NoError(t, vector.AppendFixed(malformed.Vecs[0], uint32(7), false, internalMP))
	malformed.SetRowCount(1)
	result := executor.Result{Mp: internalMP, Batches: []*batch.Batch{malformed}}

	output := batch.NewWithSize(1)
	output.Vecs[0] = vector.NewVec(types.T_uint32.ToType(), proc.Mp())
	streamCh := make(chan executor.Result, 1)
	streamCh <- result
	close(streamCh)
	state := &subscriptionMetadataState{
		batch:         output,
		config:        &subscriptionTablesConfig,
		outputSources: []int{0},
		streaming:     true,
		streamCh:      streamCh,
		errCh:         make(chan error, 1),
		streamDone:    closedSignal(),
		streamCancel:  func() {},
	}

	err := state.fillBatch(proc)
	require.ErrorContains(t, err, "returned 1 columns")
	state.stopStreaming()
	require.Zero(t, internalMP.CurrNB())
	state.free(nil, proc, false, nil)
}

func TestSubscriptionMetadataStopStreamingCancelsAndDrains(t *testing.T) {
	internalMP := mpool.MustNewZero()
	defer mpool.DeleteMPool(internalMP)
	results := make([]executor.Result, 3)
	for i := range results {
		results[i] = makeSubscriptionTableSourceResult(t, internalMP, []uint32{7}, []uint32{9})
	}
	ctx, cancel := context.WithCancel(context.Background())
	streamCh := make(chan executor.Result, 1)
	done := make(chan struct{})
	producerStarted := make(chan struct{})
	go func() {
		defer close(done)
		defer close(streamCh)
		close(producerStarted)
		for i, result := range results {
			select {
			case streamCh <- result:
			case <-ctx.Done():
				for _, remaining := range results[i:] {
					remaining.Close()
				}
				return
			}
		}
	}()
	<-producerStarted

	state := &subscriptionMetadataState{
		streaming:    true,
		streamCh:     streamCh,
		errCh:        make(chan error, 1),
		streamDone:   done,
		streamCancel: cancel,
	}
	state.stopStreaming()
	require.False(t, state.streaming)
	require.Zero(t, internalMP.CurrNB(), "cancel cleanup must close queued and producer-owned results")
}

func TestQueryPublicationMetadataCatalogReadErrorReleasesResult(t *testing.T) {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	injected := fmt.Errorf("injected query publication catalog read error")
	originalRunSQL := subscriptionMetadataRunSQL
	t.Cleanup(func() { subscriptionMetadataRunSQL = originalRunSQL })
	subscriptionMetadataRunSQL = func(*sqlexec.SqlProcess, string) (executor.Result, error) {
		result := makeSubscriptionAliasResult(t, mp, 1, 1)
		require.Positive(t, mp.CurrNB(), "the failed executor call must leave a result to release")
		return result, injected
	}

	matches, err := matchQueryPublicationMetadataPage(
		sqlexec.NewSqlContext(t.Context(), "", nil, 9, nil),
		map[queryPublicationKey]queryPublicationCatalogDefinition{{publisherID: 1, name: "exported"}: {raw: "{}"}},
	)
	require.ErrorIs(t, err, injected)
	require.Empty(t, matches)
	require.Zero(t, mp.CurrNB())
}

func TestSubscriptionMetadataPhysicalRowsRespectHistoricalScope(t *testing.T) {
	originalRunSQL := subscriptionMetadataRunSQL
	originalStreamingSQL := subscriptionMetadataRunStreamingSQL
	t.Cleanup(func() {
		subscriptionMetadataRunSQL = originalRunSQL
		subscriptionMetadataRunStreamingSQL = originalStreamingSQL
	})
	for _, test := range []struct {
		name        string
		catalogCols []string
		predicate   string
		blockedIDs  []uint64
		readError   error
		wantVisible []string
	}{
		{
			name: "current catalog", catalogCols: []string{"scope_kind", "query_definition"},
			predicate:  " AND (p.scope_kind IS NULL OR p.scope_kind <> 0 OR p.query_definition IS NOT NULL)",
			blockedIDs: []uint64{1, 2}, wantVisible: []string{"sub_3", "sub_4", "sub_5"},
		},
		{
			name: "scope column only", catalogCols: []string{"scope_kind"},
			predicate:  " AND (p.scope_kind IS NULL OR p.scope_kind <> 0)",
			blockedIDs: []uint64{1}, wantVisible: []string{"sub_2", "sub_3", "sub_4", "sub_5"},
		},
		{
			name: "definition column only", catalogCols: []string{"query_definition"},
			blockedIDs: []uint64{1, 2, 3}, wantVisible: []string{"sub_4", "sub_5"},
		},
		{name: "legacy catalog", wantVisible: []string{"sub_1", "sub_2", "sub_3", "sub_4", "sub_5"}},
		{
			name: "historical scope read fails", catalogCols: []string{"scope_kind", "query_definition"},
			predicate:  " AND (p.scope_kind IS NULL OR p.scope_kind <> 0 OR p.query_definition IS NOT NULL)",
			blockedIDs: []uint64{1, 2}, readError: context.Canceled,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			ctrl := gomock.NewController(t)
			storage := mock_frontend.NewMockEngine(ctrl)
			catalogDB := mock_frontend.NewMockDatabase(ctrl)
			publications := mock_frontend.NewMockRelation(ctrl)
			dataTxn := mock_frontend.NewMockTxnOperator(ctrl)
			authorityTxn := mock_frontend.NewMockTxnOperator(ctrl)
			ctx := context.WithValue(t.Context(), defines.EngineKey{}, storage)
			data := sqlexec.NewSqlContext(ctx, "data", dataTxn, 7, nil)
			authority := sqlexec.NewSqlContext(ctx, "authority", authorityTxn, 7, nil)
			storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, dataTxn).Return(catalogDB, nil)
			catalogDB.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(publications, nil)
			catalogDef := &planpb.TableDef{Cols: make([]*planpb.ColDef, 0, len(test.catalogCols))}
			for _, name := range test.catalogCols {
				catalogDef.Cols = append(catalogDef.Cols, &planpb.ColDef{Name: name})
			}
			publications.EXPECT().GetTableDef(gomock.Any()).Return(catalogDef)

			var scopeReads int
			subscriptionMetadataRunSQL = func(proc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
				require.NotNil(t, proc.AccountIDOverride)
				require.Equal(t, uint32(catalog.System_Account), *proc.AccountIDOverride)
				switch {
				case strings.Contains(sql, "SELECT d.dat_id FROM"):
					scopeReads++
					require.Same(t, data, proc.SqlCtx)
					require.Contains(t, sql, "p.account_id = s.pub_account_id AND p.pub_name = s.pub_name")
					require.True(t, strings.HasSuffix(sql, "d.account_id = 7 AND d.dat_id IN (1, 2, 3, 4)"+test.predicate), sql)
					blocked := batch.NewWithTypes([]types.Type{types.T_uint64.ToType()}, mp)
					// The historical rows for aliases 1-3 represent QUERY, TABLE
					// with an unexpected definition, and valid TABLE. Alias 4 has
					// no matching publication in any layout.
					for _, id := range test.blockedIDs {
						require.NoError(t, vector.AppendFixed(blocked.Vecs[0], id, false, mp))
					}
					blocked.SetRowCount(len(test.blockedIDs))
					return executor.Result{Mp: mp, Batches: []*batch.Batch{blocked}}, test.readError
				case strings.Contains(sql, "JOIN mo_catalog.mo_pubs p"):
					require.Same(t, authority, proc.SqlCtx)
					result := makeSubscriptionCandidateResult(t, mp, 1, 7, "subscriber")
					b := result.Batches[0]
					// The current system publication uses a foreign physical source.
					for row := range b.RowCount() {
						require.NoError(t, vector.SetFixedAtWithTypeCheck(b.Vecs[4], row, uint32(catalog.System_Account)))
					}
					require.NoError(t, vector.SetStringAt(b.Vecs[8], 5, "other", mp))
					require.NoError(t, vector.SetStringAt(b.Vecs[7], 6, "", mp))
					return result, nil
				default:
					require.Same(t, data, proc.SqlCtx)
					result := makeSubscriptionAliasResult(t, mp, 1, 7)
					for _, row := range []int{0, 1, 2, 3, 5, 6} {
						require.NoError(t, vector.SetFixedAtWithTypeCheck(result.Batches[0].Vecs[5], row, true))
					}
					return result, nil
				}
			}
			var visible []string
			config := subscriptionTablesConfig
			config.buildQuery = func(candidate subscriptionCandidate, _ []string) string {
				return candidate.localDatabaseName
			}
			subscriptionMetadataRunStreamingSQL = func(_ context.Context, proc *sqlexec.SqlProcess, sql string,
				_ chan executor.Result, _ chan error) (executor.Result, error) {
				require.Same(t, data, proc.SqlCtx)
				require.NotNil(t, proc.AccountIDOverride)
				require.Equal(t, uint32(22), *proc.AccountIDOverride)
				visible = append(visible, sql)
				return executor.Result{}, nil
			}
			err := scanSubscriptionMetadata(ctx, authority, data, 7, &config, nil, mp)
			require.ErrorIs(t, err, test.readError)
			if len(test.catalogCols) != 0 {
				require.Equal(t, 1, scopeReads)
			} else {
				require.Zero(t, scopeReads)
			}
			require.Equal(t, test.wantVisible, visible)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestQueryPublicationMetadataValidatesOneQueryPerCandidatePage(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	ctrl := gomock.NewController(t)
	storage := mock_frontend.NewMockEngine(ctrl)
	database := mock_frontend.NewMockDatabase(ctrl)
	publications := mock_frontend.NewMockRelation(ctrl)
	dataTxn := mock_frontend.NewMockTxnOperator(ctrl)
	authorityTxn := mock_frontend.NewMockTxnOperator(ctrl)
	storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, dataTxn).
		Do(func(ctx context.Context, _ string, _ client.TxnOperator) {
			account, err := defines.GetAccountId(ctx)
			require.NoError(t, err)
			require.Equal(t, uint32(catalog.System_Account), account)
		}).Return(database, nil)
	database.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(publications, nil)
	publications.EXPECT().GetTableDef(gomock.Any()).Return(&planpb.TableDef{Cols: []*planpb.ColDef{
		{Name: "scope_kind"}, {Name: "query_definition"},
	}})

	def := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "a678a3c6-ae3a-4830-8841-c1fa95c33dc1", SQL: "select id from t",
		Sources: []pubsub.QueryPublicationSource{{
			Name: "t", LogicalID: 2, PhysicalID: 28,
			Columns: []pubsub.QueryPublicationColumn{{Name: "id", Sequence: 2}},
		}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "id"}},
	}
	encodeDefinition := func(update func(*pubsub.QueryPublicationDefinition)) string {
		updated := def
		source := def.Sources[0]
		source.Columns = []pubsub.QueryPublicationColumn{source.Columns[0]}
		updated.Sources = []pubsub.QueryPublicationSource{source}
		update(&updated)
		raw, err := json.Marshal(updated)
		require.NoError(t, err)
		return string(raw)
	}
	definition := encodeDefinition(func(*pubsub.QueryPublicationDefinition) {})
	copiedSource := func(d *pubsub.QueryPublicationDefinition) {
		d.SQL = "select id from copied_t"
		d.Sources[0].Name = "copied_t"
		d.Sources[0].LogicalID = 3
	}
	afterCopy := encodeDefinition(copiedSource)
	beforeCopy := encodeDefinition(func(old *pubsub.QueryPublicationDefinition) {
		copiedSource(old)
		old.Sources[0].PhysicalID = 26
		old.Sources[0].Columns[0].Sequence = 1
	})
	multiSource := func(column string) string {
		return encodeDefinition(func(d *pubsub.QueryPublicationDefinition) {
			d.SQL = "select t.id from t inner join labels on t.id = labels." + column
			d.Sources = append(d.Sources, pubsub.QueryPublicationSource{
				Name: "labels", LogicalID: 4, PhysicalID: 4,
				Columns: []pubsub.QueryPublicationColumn{{Name: column, Sequence: 2}},
			})
		})
	}
	bindsInData, missingInData := multiSource("old_label"), multiSource("new_label")
	recreated := encodeDefinition(func(old *pubsub.QueryPublicationDefinition) {
		old.ID = "5576358b-008c-4a6b-93db-7cbf99a04784"
	})
	otherLogicalSource := encodeDefinition(func(old *pubsub.QueryPublicationDefinition) {
		old.Sources[0].LogicalID = 3
	})
	unavailable := encodeDefinition(func(old *pubsub.QueryPublicationDefinition) {
		old.Unavailable = true
	})
	makeCandidates := func(start uint64, names []string) executor.Result {
		result := makeSubscriptionCandidateResult(t, mp, start, len(names), "subscriber")
		b := result.Batches[0]
		for _, typ := range []types.T{types.T_uint8, types.T_text, types.T_varchar, types.T_bool, types.T_uint64} {
			b.Vecs = append(b.Vecs, vector.NewVec(typ.ToType(), mp))
		}
		for row, name := range names {
			require.NoError(t, vector.SetBytesAt(b.Vecs[7], row, nil, mp))
			if name == "denied" {
				require.NoError(t, vector.SetBytesAt(b.Vecs[8], row, []byte("other"), mp))
			}
			raw := definition
			switch name {
			case "copied":
				raw = afterCopy
			case "binds_in_data":
				raw = bindsInData
			case "missing_in_data":
				raw = missingInData
			}
			values := []any{uint8(pubsub.PublicationScopeQuery), []byte(raw), []byte(name), false, uint64(41)}
			for col, value := range values {
				require.NoError(t, vector.AppendAny(b.Vecs[col+10], value, false, mp))
			}
		}
		return result
	}
	type dataPublication struct {
		name, definition string
		dbID             uint64
		dbName           string
	}
	makeDataResult := func(rows ...dataPublication) executor.Result {
		b := batch.NewWithTypes([]types.Type{
			types.T_uint32.ToType(), types.T_varchar.ToType(), types.T_text.ToType(), types.T_uint64.ToType(), types.T_varchar.ToType(),
		}, mp)
		for _, row := range rows {
			require.NoError(t, vector.AppendFixed(b.Vecs[0], uint32(22), false, mp))
			require.NoError(t, vector.AppendBytes(b.Vecs[1], []byte(row.name), false, mp))
			require.NoError(t, vector.AppendBytes(b.Vecs[2], []byte(row.definition), false, mp))
			require.NoError(t, vector.AppendFixed(b.Vecs[3], row.dbID, false, mp))
			require.NoError(t, vector.AppendBytes(b.Vecs[4], []byte(row.dbName), false, mp))
		}
		b.SetRowCount(len(rows))
		return executor.Result{Mp: mp, Batches: []*batch.Batch{b}}
	}

	original := subscriptionMetadataRunSQL
	t.Cleanup(func() { subscriptionMetadataRunSQL = original })
	var dataReads []string
	subscriptionMetadataRunSQL = func(proc *sqlexec.SqlProcess, sql string) (executor.Result, error) {
		require.NotNil(t, proc.AccountIDOverride)
		require.Equal(t, uint32(catalog.System_Account), *proc.AccountIDOverride)
		switch {
		case strings.Contains(sql, "FROM mo_catalog.mo_database d JOIN mo_catalog.mo_subs"):
			require.Same(t, dataTxn, proc.SqlCtx.Txn())
			if strings.Contains(sql, "d.dat_id > 0") {
				return makeSubscriptionAliasResult(t, mp, 1, subscriptionCandidatePageSize), nil
			}
			require.Contains(t, sql, "d.dat_id > 64")
			return makeSubscriptionAliasResult(t, mp, 65, 1), nil
		case strings.Contains(sql, "JOIN mo_catalog.mo_pubs"):
			require.Same(t, authorityTxn, proc.SqlCtx.Txn())
			if strings.Contains(sql, "CAST(65 AS BIGINT UNSIGNED)") {
				return makeCandidates(65, []string{"second_page"}), nil
			}
			names := make([]string, subscriptionCandidatePageSize)
			first := []string{"same", "same", "copied", "changed", "physical", "denied", "recreated", "other_source", "unavailable", "other_db_id", "other_db_name", "binds_in_data", "missing_in_data"}
			copy(names, first)
			for i := len(first); i < len(names); i++ {
				names[i] = "missing"
			}
			return makeCandidates(1, names), nil
		default:
			require.Same(t, dataTxn, proc.SqlCtx.Txn())
			require.Contains(t, sql, "SELECT CAST(p.account_id AS INT UNSIGNED), p.pub_name, p.query_definition")
			require.Contains(t, sql, "p.scope_kind = 1 AND p.query_definition IS NOT NULL")
			dataReads = append(dataReads, sql)
			if len(dataReads) == 1 {
				// Physical and missing publications do not match the data SQL predicate.
				return makeDataResult(
					dataPublication{"same", definition, 41, "source_db"},
					dataPublication{"copied", beforeCopy, 41, "source_db"},
					dataPublication{"changed", "{}", 41, "source_db"},
					dataPublication{"recreated", recreated, 41, "source_db"},
					dataPublication{"other_source", otherLogicalSource, 41, "source_db"},
					dataPublication{"unavailable", unavailable, 41, "source_db"},
					dataPublication{"other_db_id", definition, 42, "source_db"},
					dataPublication{"other_db_name", definition, 41, "different_db"},
					dataPublication{"binds_in_data", bindsInData, 41, "source_db"},
					dataPublication{"missing_in_data", missingInData, 41, "source_db"},
				), nil
			}
			return makeDataResult(dataPublication{"second_page", definition, 41, "source_db"}), nil
		}
	}

	expectSourceDatabase := func(txn client.TxnOperator, calls int) *mock_frontend.MockDatabase {
		db := mock_frontend.NewMockDatabase(ctrl)
		storage.EXPECT().Database(gomock.Any(), "source_db", txn).
			Do(func(ctx context.Context, _ string, _ client.TxnOperator) {
				account, err := defines.GetAccountId(ctx)
				require.NoError(t, err)
				require.Equal(t, uint32(22), account)
			}).Return(db, nil).Times(calls)
		db.EXPECT().IsSubscription(gomock.Any()).Return(false).Times(calls)
		db.EXPECT().GetDatabaseId(gomock.Any()).Return("41").Times(calls)
		return db
	}
	expectSource := func(db *mock_frontend.MockDatabase, name, column string, logical, physical uint64, sequence uint32, calls int) {
		relation := mock_frontend.NewMockRelation(ctrl)
		db.EXPECT().Relation(gomock.Any(), name, nil).Return(relation, nil).Times(calls)
		relation.EXPECT().GetTableDef(gomock.Any()).Return(&planpb.TableDef{
			DbId: 41, TableType: catalog.SystemOrdinaryRel, LogicalId: logical, TblId: physical,
			Cols: []*planpb.ColDef{{Name: column, Seqnum: sequence}},
		}).Times(calls)
	}
	// Only the data transaction opens sources. The old label still binds
	// there, while the name from after the rename does not.
	dataDB := expectSourceDatabase(dataTxn, 5)
	expectSource(dataDB, "t", "id", 2, 28, 2, 4)
	expectSource(dataDB, "copied_t", "id", 3, 26, 1, 1)
	expectSource(dataDB, "labels", "old_label", 4, 4, 2, 2)

	ctx := context.WithValue(t.Context(), defines.EngineKey{}, storage)
	authority := sqlexec.NewSqlContext(ctx, "", authorityTxn, 7, nil)
	data := sqlexec.NewSqlContext(ctx, "", dataTxn, 7, nil)
	stream := make(chan executor.Result, subscriptionCandidatePageSize+1)
	require.NoError(t, scanSubscriptionMetadata(ctx, authority, data, 7, &subscriptionTablesConfig, stream, mp))
	close(stream)
	var visible []string
	for result := range stream {
		func() {
			defer result.Close()
			visible = append(visible, result.Batches[0].Vecs[3].GetStringAt(0))
		}()
	}
	require.Equal(t, []string{"sub_1", "sub_2", "sub_3", "sub_12", "sub_65"}, visible)
	require.Len(t, dataReads, 2)
	require.Equal(t, 1, strings.Count(dataReads[0], "p.pub_name = 'same'"))
	require.Equal(t, 1, strings.Count(dataReads[0], "p.pub_name = 'missing'"))
	require.Contains(t, dataReads[0], "p.pub_name = 'physical'")
	require.NotContains(t, dataReads[0], "p.pub_name = 'denied'")
	require.NotContains(t, dataReads[0], "p.pub_name = 'second_page'")
	require.Contains(t, dataReads[1], "p.pub_name = 'second_page'")
	require.NotContains(t, dataReads[1], "p.pub_name = 'same'")
	require.Zero(t, mp.CurrNB())
}

func TestQueryPublicationDataCatalogSupportsHistoricalLayouts(t *testing.T) {
	ctrl := gomock.NewController(t)
	storage := mock_frontend.NewMockEngine(ctrl)
	database := mock_frontend.NewMockDatabase(ctrl)
	publications := mock_frontend.NewMockRelation(ctrl)
	dataTxn := mock_frontend.NewMockTxnOperator(ctrl)
	ctx := context.WithValue(t.Context(), defines.EngineKey{}, storage)
	data := sqlexec.NewSqlContext(ctx, "", dataTxn, 7, nil)
	for _, test := range []struct {
		colNames []string
		want     queryPublicationCatalogLayout
	}{
		{},
		{colNames: []string{"scope_kind"}, want: queryPublicationCatalogLayout{hasScopeKind: true}},
		{colNames: []string{"query_definition"}, want: queryPublicationCatalogLayout{hasQueryDefinition: true}},
		{
			colNames: []string{"scope_kind", "query_definition"},
			want:     queryPublicationCatalogLayout{hasScopeKind: true, hasQueryDefinition: true},
		},
	} {
		def := &planpb.TableDef{Cols: make([]*planpb.ColDef, 0, len(test.colNames))}
		for _, name := range test.colNames {
			def.Cols = append(def.Cols, &planpb.ColDef{Name: name})
		}
		storage.EXPECT().Database(gomock.Any(), catalog.MO_CATALOG, dataTxn).Return(database, nil)
		database.EXPECT().Relation(gomock.Any(), catalog.MO_PUBS, nil).Return(publications, nil)
		publications.EXPECT().GetTableDef(gomock.Any()).Return(def)
		layout, err := readQueryPublicationDataCatalogLayout(data)
		require.NoError(t, err)
		require.Equal(t, test.want, layout)
	}
}

func TestQueryPublicationMetadataBatches(t *testing.T) {
	mp := mpool.MustNewZero()
	c := subscriptionCandidate{
		subscriberID: 9, localDatabaseID: 10, localDatabaseName: "sub", localOwner: 11,
		publicationName: "exported",
		query: &pubsub.QueryPublicationDefinition{Columns: []pubsub.QueryPublicationColumn{
			{Name: "a", Type: planpb.Type{Id: int32(types.T_int32), NotNullable: true}},
			{Name: "B", Type: planpb.Type{Id: int32(types.T_varchar), Width: 25}},
		}},
	}
	for _, config := range []*subscriptionMetadataConfig{&subscriptionTablesConfig, &subscriptionColumnsConfig} {
		out := make(chan executor.Result, 1)
		require.NoError(t, streamQueryPublicationMetadata(context.Background(), c, config, out, mp))
		result := <-out
		func() {
			defer result.Close()
			require.Len(t, result.Batches, 1)
			b := result.Batches[0]
			require.NoError(t, validateSubscriptionSourceBatch(config, b))
			if config == &subscriptionTablesConfig {
				require.Equal(t, 1, b.RowCount())
				require.True(t, b.Vecs[1].IsNull(0))
				require.Equal(t, "q", b.Vecs[5].GetStringAt(0))
				require.True(t, b.Vecs[13].IsNull(0))
			} else {
				require.Equal(t, 2, b.RowCount())
				require.Equal(t, "B", b.Vecs[5].GetStringAt(1))
				require.Equal(t, int32(2), vector.GetFixedAtWithTypeCheck[int32](b.Vecs[7], 1))
				require.Equal(t, int8(0), vector.GetFixedAtWithTypeCheck[int8](b.Vecs[8], 1))
				require.Equal(t, int8(1), vector.GetFixedAtWithTypeCheck[int8](b.Vecs[8], 0))
			}
		}()
		require.Zero(t, mp.CurrNB())

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(t, streamQueryPublicationMetadata(ctx, c, config, out, mp), context.Canceled)
		require.Empty(t, out)
		require.Zero(t, mp.CurrNB())
	}
}

func TestQueryPublicationCandidateScopeAdmission(t *testing.T) {
	mp := mpool.MustNewZero()
	def := pubsub.QueryPublicationDefinition{
		Version: pubsub.QueryPublicationVersion, ID: "a678a3c6-ae3a-4830-8841-c1fa95c33dc1", SQL: "select id from t",
		Sources: []pubsub.QueryPublicationSource{{Name: "t", LogicalID: 2}},
		Columns: []pubsub.QueryPublicationColumn{{Name: "id"}},
	}
	definition, err := json.Marshal(def)
	require.NoError(t, err)
	def.Unavailable = true
	staleDefinition, err := json.Marshal(def)
	require.NoError(t, err)
	result := executor.NewResult(mp)
	defer func() {
		result.Close()
		require.Zero(t, mp.CurrNB())
	}()
	expected := []types.Type{
		types.T_uint64.ToType(), types.T_varchar.ToType(), types.T_uint32.ToType(), types.T_varchar.ToType(),
		types.T_uint32.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_text.ToType(),
		types.T_text.ToType(), types.T_uint32.ToType(), types.T_uint8.ToType(), types.T_text.ToType(),
		types.T_varchar.ToType(), types.T_bool.ToType(), types.T_uint64.ToType(),
	}
	b := batch.NewWithTypes(expected, mp)
	result.Batches = []*batch.Batch{b}
	cases := []struct {
		scope      uint8
		definition []byte
		tables     string
		all        any
	}{
		{0, nil, "*", true},
		{1, definition, "", false},
		{1, staleDefinition, "", false},
		{1, definition, "*", true},
		{1, nil, "", false},
		{1, definition, "", nil},
		{0, definition, "*", true},
		{9, nil, "*", true},
	}
	for i, tc := range cases {
		var raw any
		if tc.definition != nil {
			raw = tc.definition
		}
		values := []any{uint64(i + 1), []byte("sub"), uint32(2), []byte("subscriber"), uint32(1),
			[]byte("publisher"), []byte("db"), []byte(tc.tables), []byte("*"), uint32(1),
			tc.scope, raw, []byte("publication"), tc.all, uint64(41)}
		for j, value := range values {
			require.NoError(t, vector.AppendAny(b.Vecs[j], value, value == nil, mp))
		}
	}
	b.SetRowCount(len(cases))
	candidates, consumed, frontier, err := decodeSubscriptionCandidates(result, 0)
	require.NoError(t, err)
	require.Equal(t, len(cases), consumed)
	require.Equal(t, uint64(len(cases)), frontier)
	require.Len(t, candidates, 2)
	require.Nil(t, candidates[0].query)
	require.Equal(t, "*", candidates[0].tableList)
	require.NotNil(t, candidates[1].query)
	require.Equal(t, "id", candidates[1].query.Columns[0].Name)
}
