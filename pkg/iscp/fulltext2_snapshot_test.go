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

package iscp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fulltext2"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	executortest "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type publicationReadTxn struct{ catalogWriteTestTxn }

func (*publicationReadTxn) UpdateSnapshot(context.Context, timestamp.Timestamp) error { return nil }

func TestIterationReconcilesUncertainPublication(t *testing.T) {
	tests := []struct {
		name                 string
		committed, preempted bool
	}{
		{name: "commit durable with lost acknowledgement", committed: true},
		{name: "commit rolled back"},
		{name: "failure publication loses to durable output", committed: true, preempted: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := (&ISCPTaskExecutor{cnUUID: "cn", daemonTaskID: 17}).withIterationLease(t.Context())
			ackLost := errors.New("commit acknowledgement lost")
			durableState := ISCPJobState_Running
			if tc.preempted {
				durableState = ISCPJobState_Completed
			}
			lsn := uint64(11)
			read := &publicationReadTxn{catalogWriteTestTxn{commit: func() error { return nil }}}
			write := &catalogWriteTestTxn{commit: func() error {
				if tc.committed {
					durableState = ISCPJobState_Completed
				}
				return ackLost
			}}
			txns := 0
			txnClient := catalogWriteTestClient{newTxn: func() client.TxnOperator {
				txns++
				if txns == 1 {
					return write
				}
				return read
			}}
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)
			previous := ExecWithResult
			t.Cleanup(func() { ExecWithResult = previous })
			ExecWithResult = func(_ context.Context, sql, _ string, txn client.TxnOperator) (executor.Result, error) {
				if strings.HasPrefix(sql, "UPDATE") {
					require.Same(t, write, txn)
					if tc.preempted && strings.HasPrefix(sql, "UPDATE mo_catalog.mo_iscp_log") {
						return executor.Result{}, nil
					}
					return executor.Result{AffectedRows: 1}, nil
				}
				require.Same(t, read, txn)
				require.Contains(t, sql, "job_id = 9 AND drop_at IS NULL")
				status, err := MarshalJobStatus(&JobStatus{LSN: lsn})
				require.NoError(t, err)
				value, err := types.ParseStringToByteJson(status)
				require.NoError(t, err)
				raw, err := types.EncodeJson(value)
				require.NoError(t, err)
				bat := batch.NewWithSize(2)
				bat.Vecs[0], err = vector.NewConstBytes(types.T_json.ToType(), raw, 1, mp)
				require.NoError(t, err)
				bat.Vecs[1], err = vector.NewConstFixed(types.T_int8.ToType(), durableState, 1, mp)
				require.NoError(t, err)
				bat.SetRowCount(1)
				return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
			}
			err := FlushJobStatusOnIterationState(ctx, "cn", catalogWriteTestEngine{}, txnClient, catalog.System_Account, 8,
				[]string{"index"}, []uint64{9}, []uint64{lsn}, []*JobStatus{{}}, types.TS{}, ISCPJobState_Completed, []uint64{lsn})
			if tc.preempted {
				require.Equal(t, 1, write.rollbackCount)
			}
			if tc.committed {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ackLost)
			}
			require.Equal(t, 2, txns)
		})
	}
}

type iterationFixtureEngine struct {
	catalogWriteTestEngine
	db engine.Database
}

func (e iterationFixtureEngine) Database(context.Context, string, client.TxnOperator) (engine.Database, error) {
	return e.db, nil
}

type iterationFixtureDB struct {
	engine.Database
	tables map[string]*iterationFixtureTable
}

func (db iterationFixtureDB) Relation(_ context.Context, name string, _ any) (engine.Relation, error) {
	return db.tables[name], nil
}

type iterationFixtureTable struct {
	engine.Relation
	def *plan.TableDef
}

func (r *iterationFixtureTable) CopyTableDef(context.Context) *plan.TableDef { return r.def }
func (r *iterationFixtureTable) GetTableID(context.Context) uint64           { return r.def.TblId }

type testFulltext2Hooks struct{}

func init() {
	Register("fulltext2", testFulltext2Hooks{})
}

func (testFulltext2Hooks) NewSqlWriter(job JobID, info *ConsumerInfo, def *plan.TableDef, idx []*plan.IndexDef) (IndexSqlWriter, error) {
	return NewFulltext2SqlWriter("fulltext2", job, info, def, idx)
}

func (testFulltext2Hooks) Run(c *IndexConsumer, ctx context.Context, errs chan error, r DataRetriever) {
	RunFulltext2(c, ctx, errs, r)
}

type fixtureJob struct {
	status               JobStatus
	state                int8
	cursor               string
	output               string
	metadata, base, tail bool
	version              int
}

type fixtureOutputTxn struct {
	catalogWriteTestTxn
	initial, work map[uint64]fixtureJob
	leaseVersion  int
	leaseWrite    bool
	writeJob      uint64
	storageWrite  bool
}

func (*fixtureOutputTxn) SnapshotTS() timestamp.Timestamp {
	return timestamp.Timestamp{PhysicalTime: 1234, LogicalTime: 1}
}

func (*fixtureOutputTxn) UpdateSnapshot(context.Context, timestamp.Timestamp) error { return nil }

type snapshotFixture struct {
	t         *testing.T
	runtime   *ISCPTaskExecutor
	mp        *mpool.MPool
	opts      map[uint64]*JobSpec
	mu        sync.Mutex
	jobs      map[uint64]fixtureJob
	lease     int
	owner     bool
	readbacks int
	resets    int
	outer     int
	onReset   func() error
	work      func(ctx context.Context, tableID uint64) (engine.ChangesHandle, error)
	loseAck   bool
}

const fixtureCN = "iscp-snapshot-entrypoint-test"

var fixtureFT2Config = fulltext2.TableConfig{DbName: "db", IndexTable: "storage", MetadataTable: "meta"}

func newSnapshotFixture(t *testing.T, algorithms ...string) *snapshotFixture {
	mp := mpool.MustNewZero()
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	})
	db := iterationFixtureDB{tables: map[string]*iterationFixtureTable{
		"storage": {def: &plan.TableDef{TblId: 99}}, "meta": {def: &plan.TableDef{TblId: 98}},
	}}
	f := &snapshotFixture{t: t, mp: mp, opts: make(map[uint64]*JobSpec), jobs: make(map[uint64]fixtureJob), owner: true}
	for i, algo := range algorithms {
		id := uint64(8 + i)
		tableName := "src" + strconv.FormatUint(id, 10)
		f.opts[id] = &JobSpec{ConsumerInfo: ConsumerInfo{IndexName: "ft", DBName: "db", SrcTable: TableInfo{TableID: id, DBName: "db", TableName: tableName}}}
		f.jobs[id] = fixtureJob{status: JobStatus{LSN: 10, Stage: JobStage_Running}, state: ISCPJobState_Completed, cursor: "0-0", tail: true, base: true, metadata: true}
		def := &plan.TableDef{TblId: id, Name: tableName,
			Name2ColIndex: map[string]int32{"id": 0, "body": 1},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "body", Typ: plan.Type{Id: int32(types.T_varchar)}},
				{Name: "commit", Typ: plan.Type{Id: int32(types.T_TS)}},
			}, Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		}
		def.Indexes = []*plan.IndexDef{{IndexName: "ft", IndexAlgo: algo, TableExist: true, Parts: []string{"body"},
			IndexTableName: "storage", IndexAlgoTableType: catalog.FullText2Index_TblType_Storage}}
		if algo == "fulltext2" {
			def.Indexes = append(def.Indexes, &plan.IndexDef{IndexName: "ft", IndexAlgo: algo, TableExist: true, Parts: []string{"body"},
				IndexTableName: "meta", IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata})
		}
		db.tables[tableName] = &iterationFixtureTable{def: def}
	}
	e := iterationFixtureEngine{db: db}
	tc := catalogWriteTestClient{newTxn: f.newTxn}
	var err error
	f.runtime, err = NewISCPTaskExecutor(t.Context(), e, tc, fixtureCN, nil, mp)
	require.NoError(t, err)
	t.Cleanup(f.runtime.terminateLifetime)
	f.runtime.daemonTaskID = 17

	oldCollect, oldExec := CollectChanges, ExecWithResult
	t.Cleanup(func() { CollectChanges, ExecWithResult = oldCollect, oldExec })
	CollectChanges = func(ctx context.Context, rel engine.Relation, _, _ types.TS, _ *mpool.MPool) (engine.ChangesHandle, error) {
		if f.work != nil {
			return f.work(ctx, rel.GetTableID(ctx))
		}
		return nil, nil
	}
	ExecWithResult = func(_ context.Context, sql, _ string, op client.TxnOperator) (executor.Result, error) {
		return f.sql(sql, op.(*fixtureOutputTxn))
	}
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(fixtureCN, rt)
	sqlExec := executortest.NewMockSQLExecutor(gomock.NewController(t))
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExec)
	t.Cleanup(func() { rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, sqlExec) })
	sqlExec.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, sql string, opts executor.Options) (executor.Result, error) {
		return f.sql(sql, opts.Txn().(*fixtureOutputTxn))
	}).AnyTimes()
	sqlExec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
		return fn(fixtureTxnExecutor{f: f, txn: opts.Txn().(*fixtureOutputTxn)})
	}).AnyTimes()
	return f
}

type fixtureTxnExecutor struct {
	executor.TxnExecutor
	f   *snapshotFixture
	txn *fixtureOutputTxn
}

func (x fixtureTxnExecutor) Exec(sql string, _ executor.StatementOption) (executor.Result, error) {
	return x.f.sql(sql, x.txn)
}

func (f *snapshotFixture) newTxn() client.TxnOperator {
	f.mu.Lock()
	defer f.mu.Unlock()
	x := &fixtureOutputTxn{initial: make(map[uint64]fixtureJob), work: make(map[uint64]fixtureJob), leaseVersion: f.lease}
	for id, job := range f.jobs {
		x.initial[id], x.work[id] = job, job
	}
	x.commit = func() error {
		f.mu.Lock()
		defer f.mu.Unlock()
		if x.leaseWrite && f.lease != x.leaseVersion {
			return errors.New("daemon row changed during transaction")
		}
		if id := x.writeJob; id != 0 {
			if f.jobs[id].version != x.initial[id].version {
				return errors.New("job row changed during transaction")
			}
			job := x.work[id]
			job.version++
			f.jobs[id] = job
		}
		if x.storageWrite && f.loseAck {
			f.loseAck = false
			return errors.New("commit acknowledgement lost")
		}
		return nil
	}
	return x
}

func (f *snapshotFixture) sql(sql string, x *fixtureOutputTxn) (executor.Result, error) {
	t := f.t
	const ftID = uint64(8)
	job := x.work[ftID]
	switch {
	case strings.HasPrefix(sql, "UPDATE mo_task.sys_daemon_task"):
		f.mu.Lock()
		defer f.mu.Unlock()
		x.leaseWrite = true
		if f.owner {
			return executor.Result{AffectedRows: 1}, nil
		}
		return executor.Result{}, nil
	case strings.HasPrefix(sql, "SELECT job_name"), strings.HasPrefix(sql, "SELECT job_status"):
		id := fixtureTableID(t, sql)
		status := x.work[id].status
		// The readback runs in a new transaction. Preserve the snapshot captured
		// by that transaction for the row and its state.
		encoded, err := MarshalJobStatus(&status)
		require.NoError(t, err)
		if strings.HasPrefix(sql, "SELECT job_name") {
			spec, err := MarshalJobSpec(f.opts[id])
			require.NoError(t, err)
			result, mp := newISCPLogResult(t, []iscpLogBatch{{
				jobIDs: []uint64{id + 1}, jobNames: []string{"index"}, jobSpecs: []string{spec}, jobStatuss: []string{encoded},
			}})
			t.Cleanup(func() { mpool.DeleteMPool(mp) })
			return result, nil
		}
		f.mu.Lock()
		f.readbacks++
		f.mu.Unlock()
		bat := batch.NewWithSize(2)
		bat.Vecs[0] = fixtureJSON(t, encoded, f.mp)
		bat.Vecs[1], err = vector.NewConstFixed(types.T_int8.ToType(), x.work[id].state, 1, f.mp)
		require.NoError(t, err)
		bat.SetRowCount(1)
		return executor.Result{Mp: f.mp, Batches: []*batch.Batch{bat}}, nil
	case sql == fulltext2.NextTailChunkIdSql(fixtureFT2Config):
		bat := batch.NewWithSize(1)
		var err error
		bat.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(42), 1, f.mp)
		require.NoError(t, err)
		bat.SetRowCount(1)
		return executor.Result{Mp: f.mp, Batches: []*batch.Batch{bat}}, nil
	case sql == fulltext2.DeleteTailSqls(fixtureFT2Config)[0]:
		f.mu.Lock()
		f.resets++
		f.mu.Unlock()
		job.tail = false
	case sql == fulltext2.DeleteAllBasesSqls(fixtureFT2Config)[0]:
		job.base = false
	case sql == fulltext2.DeleteAllBasesSqls(fixtureFT2Config)[1]:
		if f.onReset != nil {
			if err := f.onReset(); err != nil {
				return executor.Result{}, err
			}
		}
		job.metadata = false
	case sql == fulltext2.EmptyTailSQL(fixtureFT2Config, 42):
		job.output = "empty marker"
	case strings.HasPrefix(sql, "INSERT INTO `db`.`storage`"):
		job.output = "new segment"
	case strings.HasPrefix(sql, "UPDATE mo_catalog.mo_iscp_log"):
		id := fixtureTableID(t, sql)
		job := x.work[id]
		var next, expected int8
		var expectLSN uint64
		statusSQL, _, _ := strings.Cut(sql, " WHERE ")
		if !strings.Contains(statusSQL, ",") {
			// Scoped DDL repair changes the state without changing the cursor.
			var lsn uint64
			_, predicate, _ := strings.Cut(sql, "JSON_EXTRACT(job_status, '$.LSN') = ")
			_, err := fmt.Sscanf(predicate, "'%d'", &lsn)
			require.NoError(t, err)
			if job.state != ISCPJobState_Running || job.status.LSN != lsn {
				return executor.Result{}, nil
			}
			job.state = ISCPJobState_Completed
			x.work[id], x.writeJob = job, id
			return executor.Result{AffectedRows: 1}, nil
		}
		_, err := fmt.Sscanf(sql, "UPDATE mo_catalog.mo_iscp_log SET job_state = %d,", &next)
		require.NoError(t, err)
		_, predicate, _ := strings.Cut(sql, "JSON_EXTRACT(job_status, '$.LSN') = ")
		_, err = fmt.Sscanf(predicate, "'%d' AND job_state = %d", &expectLSN, &expected)
		require.NoError(t, err)
		if job.state != expected || job.status.LSN != expectLSN {
			return executor.Result{}, nil
		}
		_, values, _ := strings.Cut(sql, "watermark = '")
		job.cursor, _, _ = strings.Cut(values, "'")
		_, statusJSON, _ := strings.Cut(sql, "job_status = '")
		statusJSON, _, _ = strings.Cut(statusJSON, "' WHERE")
		job.status, err = decodeFixtureStatus(t, statusJSON)
		require.NoError(t, err)
		job.state = next
		x.work[id] = job
		x.writeJob = id
		if next == ISCPJobState_Completed && !x.storageWrite {
			f.mu.Lock()
			f.outer++
			f.mu.Unlock()
		}
		return executor.Result{AffectedRows: 1}, nil
	default:
		t.Fatalf("unexpected SQL %s", sql)
	}
	x.work[ftID] = job
	x.storageWrite = true
	return executor.Result{}, nil
}

func fixtureTableID(t *testing.T, sql string) uint64 {
	t.Helper()
	_, text, ok := strings.Cut(sql, "table_id = ")
	require.True(t, ok, sql)
	var id uint64
	_, err := fmt.Sscanf(text, "%d", &id)
	require.NoError(t, err)
	return id
}

func fixtureJSON(t *testing.T, text string, mp *mpool.MPool) *vector.Vector {
	t.Helper()
	js, err := types.ParseStringToByteJson(text)
	require.NoError(t, err)
	raw, err := types.EncodeJson(js)
	require.NoError(t, err)
	v, err := vector.NewConstBytes(types.T_json.ToType(), raw, 1, mp)
	require.NoError(t, err)
	return v
}

func decodeFixtureStatus(t *testing.T, text string) (JobStatus, error) {
	t.Helper()
	var status JobStatus
	// SQL-quoted JSON may double backslashes in the diagnostic string.
	err := json.Unmarshal([]byte(strings.ReplaceAll(text, "\\\\", "\\")), &status)
	return status, err
}

func fixtureIteration(tableID, lsn uint64) *IterationContext {
	return NewIterationContext(7, tableID, []string{"index"}, []uint64{tableID + 1}, []uint64{lsn}, types.TS{}, types.TS{})
}

func (f *snapshotFixture) execute(tableID, lsn uint64) error {
	return ExecuteIterationWithRuntime(f.t.Context(), f.runtime, fixtureCN, f.runtime.txnEngine, f.runtime.cnTxnClient, fixtureIteration(tableID, lsn), f.mp)
}

func (f *snapshotFixture) oneSnapshotDocument(context.Context, uint64) (engine.ChangesHandle, error) {
	sent := false
	return &iterationChangesHandle{next: func(context.Context, *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
		if sent {
			return nil, nil, engine.ChangesHandle_Snapshot, nil
		}
		sent = true
		b := batch.NewWithSize(3)
		var err error
		b.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(2), 1, f.mp)
		require.NoError(f.t, err)
		b.Vecs[1], err = vector.NewConstBytes(types.T_varchar.ToType(), []byte("replacement row"), 1, f.mp)
		require.NoError(f.t, err)
		b.Vecs[2], err = vector.NewConstFixed(types.T_TS.ToType(), types.BuildTS(100, 0), 1, f.mp)
		require.NoError(f.t, err)
		b.SetRowCount(1)
		return b, nil, engine.ChangesHandle_Snapshot, nil
	}}, nil
}

func TestFulltext2SnapshotThroughIteration(t *testing.T) {
	for _, name := range []string{"empty", "retry", "lost empty commit acknowledgement", "lost populated commit acknowledgement", "heartbeat", "takeover"} {
		t.Run(name, func(t *testing.T) {
			f := newSnapshotFixture(t, "fulltext2")
			original := f.jobs[8]
			if name == "retry" {
				f.onReset = func() error { return errors.New("metadata cleanup interrupted") }
				require.NoError(t, f.execute(8, 11))
				job := f.jobs[8]
				require.Equal(t, ISCPJobState_Completed, job.state)
				require.Equal(t, uint64(11), job.status.LSN)
				require.Equal(t, original.cursor, job.cursor)
				require.True(t, job.tail && job.base && job.metadata)
				f.onReset = nil
				f.work = f.oneSnapshotDocument
				require.NoError(t, f.execute(8, 12))
				require.Equal(t, "new segment", f.jobs[8].output)
				require.Equal(t, 2, f.resets)
			} else {
				lostAck := strings.HasPrefix(name, "lost ")
				f.loseAck = lostAck
				output := "empty marker"
				if name == "lost populated commit acknowledgement" {
					f.work = f.oneSnapshotDocument
					output = "new segment"
				}
				if name == "heartbeat" || name == "takeover" {
					f.onReset = func() error {
						f.mu.Lock()
						defer f.mu.Unlock()
						f.lease++
						if name == "takeover" {
							f.owner = false
							job := f.jobs[8]
							require.Equal(t, uint64(17), job.status.TaskID)
							job.state = ISCPJobState_Completed
							job.version++
							f.jobs[8] = job
						}
						return nil
					}
				}
				require.NoError(t, f.execute(8, 11))
				if name == "takeover" {
					job := f.jobs[8]
					require.Equal(t, original.cursor, job.cursor)
					require.True(t, job.tail && job.base && job.metadata)
					require.Empty(t, job.output)
					return
				}
				require.Equal(t, output, f.jobs[8].output)
				require.Equal(t, 0, f.outer)
				if lostAck {
					require.Positive(t, f.readbacks)
					before := f.jobs[8]
					require.NoError(t, f.execute(8, 11))
					require.Equal(t, 1, f.resets)
					require.Equal(t, before, f.jobs[8])
				}
			}
			job := f.jobs[8]
			require.False(t, job.tail || job.base || job.metadata)
			require.Equal(t, "1234-1", job.cursor)
			require.Equal(t, ISCPJobState_Completed, job.state)
		})
	}
}

func TestLegacySnapshotPublishesFromIteration(t *testing.T) {
	f := newSnapshotFixture(t, "fulltext")
	require.NoError(t, f.execute(8, 11))
	require.Equal(t, 1, f.outer)
	require.Equal(t, ISCPJobState_Completed, f.jobs[8].state)
	require.Equal(t, "1234-1", f.jobs[8].cursor)
	require.Zero(t, f.resets)
}

func TestWorkerKeepsOtherTableRunningWhenJobFenced(t *testing.T) {
	for _, inFlight := range []bool{false, true} {
		t.Run(fmt.Sprintf("inFlight=%t", inFlight), func(t *testing.T) {
			f := newSnapshotFixture(t, "fulltext", "fulltext")
			healthyOpen, fencedOpen := make(chan struct{}), make(chan struct{})
			healthyExit := make(chan struct{})
			f.work = func(_ context.Context, id uint64) (engine.ChangesHandle, error) {
				return &iterationChangesHandle{next: func(ctx context.Context, _ *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
					if id == 9 {
						close(healthyOpen)
						select {
						case <-healthyExit:
						case <-ctx.Done():
						}
					} else {
						close(fencedOpen)
						<-ctx.Done()
					}
					return nil, nil, engine.ChangesHandle_Snapshot, ctx.Err()
				}}, nil
			}
			w := NewWorker(f.runtime, fixtureCN, f.runtime.txnEngine, f.runtime.cnTxnClient, f.mp).(*worker)
			t.Cleanup(w.Stop)
			otherDone, fencedDone := make(chan struct{}), make(chan struct{})
			run := func(tableID uint64, done chan struct{}) {
				w.wg.Add(1)
				go func() {
					defer w.wg.Done()
					defer close(done)
					w.onItem(fixtureIteration(tableID, 11))
				}()
			}
			run(9, otherDone)
			wait := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-time.After(3 * time.Second):
					t.Fatal("worker did not reach expected phase")
				}
			}
			wait(healthyOpen)
			if inFlight {
				run(8, fencedDone)
				wait(fencedOpen)
				// Wait for consumer registration before draining. The producer
				// can enter Next before its consumer goroutine starts.
			} else {
				f.runtime.InstallJobFence(NewJobRuntimeKey(7, 8, "index", 9), time.Minute)
				run(8, fencedDone)
			}
			if inFlight {
				key := NewJobRuntimeKey(7, 8, "index", 9)
				require.Eventually(t, func() bool {
					f.runtime.runtimeMu.Lock()
					defer f.runtime.runtimeMu.Unlock()
					return f.runtime.runningConsumers[key.consumerGroupKey()][9] != nil
				}, 3*time.Second, time.Millisecond)
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				require.NoError(t, f.runtime.CancelAndDrainJobConsumer(ctx, 7, 8, "index", 9))
			}
			wait(fencedDone)
			require.NoError(t, w.ctx.Err())
			close(healthyExit)
			wait(otherDone)
			require.Equal(t, "1234-1", f.jobs[9].cursor)
			require.Equal(t, ISCPJobState_Completed, f.jobs[9].state)
		})
	}
}

func TestWorkerRebuildDiscardsQueuedFenceRepairBeforeLSNReuse(t *testing.T) {
	f := newSnapshotFixture(t, "fulltext")
	exec := f.runtime
	iter := fixtureIteration(8, 11)
	key := NewJobRuntimeKey(7, 8, "index", 9)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	t.Cleanup(exec.Stop)

	loadTable := func() *TableEntry {
		t.Helper()
		f.mu.Lock()
		durable := f.jobs[key.TableID]
		f.mu.Unlock()
		table := NewTableEntry(exec, key.AccountID, 0, key.TableID, "db", "src8")
		require.True(t, table.AddOrUpdateSinker(ctx, key.JobName, f.opts[key.TableID], &durable.status,
			key.JobID, types.StringToTS(durable.cursor), durable.state, 0))
		return table
	}
	startWorker := func() Worker {
		exec.ctx, exec.cancel = context.WithCancel(ctx)
		exec.worker = NewWorker(exec, exec.cnUUID, exec.txnEngine, exec.cnTxnClient, exec.mp)
		exec.running = true
		return exec.worker
	}
	readJob := func() fixtureJob {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.jobs[key.TableID]
	}

	old := startWorker()
	table := loadTable()
	exec.setTable(table)
	require.NoError(t, table.markIterationPending(iter))
	exec.InstallJobFence(key, time.Minute)
	require.NoError(t, old.Submit(iter))
	require.Eventually(t, func() bool {
		exec.runtimeMu.Lock()
		defer exec.runtimeMu.Unlock()
		return exec.fencedRepairs[key] == iter.lsn[0]
	}, time.Second, time.Millisecond)
	require.Equal(t, uint64(10), readJob().status.LSN, "the queued claim never reached storage")

	exec.Stop()
	// Reload the fixture's durable row like startup replay, while the DDL
	// fence is still installed. Its rollback happens after the first scan.
	snapshot := &ISCPTaskExecutor{tables: newISCPTableTree()}
	rebuilt := loadTable()
	snapshot.setTable(rebuilt)
	exec.publishRebuiltState(snapshot, 0, types.TS{})
	exec.repairFencedJobs(ctx)
	require.True(t, exec.IsJobFenced(key), "shutdown must preserve the external DDL fence")
	exec.RemoveJobFence(key)

	outputOpen, release := make(chan struct{}), make(chan struct{})
	f.work = func(context.Context, uint64) (engine.ChangesHandle, error) {
		return &iterationChangesHandle{next: func(ctx context.Context, _ *mpool.MPool) (*batch.Batch, *batch.Batch, engine.ChangesHandle_Hint, error) {
			close(outputOpen)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil, nil, engine.ChangesHandle_Snapshot, ctx.Err()
		}}, nil
	}
	fresh := startWorker()
	candidates, _ := rebuilt.getCandidate()
	require.Len(t, candidates, 1)
	require.Equal(t, iter.lsn, candidates[0].lsn)
	require.NoError(t, rebuilt.markIterationPending(candidates[0]))
	require.NoError(t, fresh.Submit(candidates[0]))
	select {
	case <-outputOpen:
	case <-ctx.Done():
		t.Fatal("rebuilt worker did not publish its Running claim")
	}
	require.Equal(t, ISCPJobState_Running, readJob().state)

	exec.repairFencedJobs(ctx)
	require.Equal(t, ISCPJobState_Running, readJob().state, "old repair cannot release the fresh claim")
	close(release)
	require.Eventually(t, func() bool {
		job := readJob()
		return job.state == ISCPJobState_Completed && job.cursor == "1234-1"
	}, time.Second, time.Millisecond)
}
