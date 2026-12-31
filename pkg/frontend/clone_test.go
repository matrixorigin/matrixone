// Copyright 2025 Matrix Origin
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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
)

func TestWithDataBranchCloneLockContext(t *testing.T) {
	proc := newValidateSession(t).proc
	oldCtx, cancel := context.WithCancel(context.Background())
	cancel()
	proc.Ctx = oldCtx

	lockCtx := context.WithValue(context.Background(), struct{}{}, "current")
	wantErr := errors.New("lock failed")
	err := withDataBranchCloneLockContext(proc, lockCtx, func() error {
		require.Same(t, lockCtx, proc.Ctx)
		require.NoError(t, proc.Ctx.Err())
		return wantErr
	})

	require.ErrorIs(t, err, wantErr)
	require.Same(t, oldCtx, proc.Ctx)
}

func TestDataBranchCloneCatalogLockBatch(t *testing.T) {
	ses := newValidateSession(t)
	mp := ses.proc.Mp()
	baseline := mp.CurrNB()

	bat, err := dataBranchCloneCatalogLockBatch(ses.proc, 7, "db", "tbl")
	require.NoError(t, err)
	require.Len(t, bat.Vecs, 1)
	require.Equal(t, 1, bat.Vecs[0].Length())
	require.NotEmpty(t, bat.Vecs[0].GetBytesAt(0))
	bat.Vecs[0].Free(mp)
	require.Equal(t, baseline, mp.CurrNB())
}

func TestShouldLockDataBranchCloneSource(t *testing.T) {
	timestampSource := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
	}
	namedSnapshotSource := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
		ExtraInfo: &plan.SnapshotExtraInfo{
			Name: "snap",
		},
	}

	require.True(t, shouldLockDataBranchCloneSource(nil))
	require.True(t, shouldLockDataBranchCloneSource(timestampSource))
	require.False(t, shouldLockDataBranchCloneSource(namedSnapshotSource))
}

func TestShouldRevalidateTimestampDataBranchCloneSource(t *testing.T) {
	timestampSource := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	namedSnapshotSource := &plan.Snapshot{
		TS:        &timestamp.Timestamp{PhysicalTime: 42},
		ExtraInfo: &plan.SnapshotExtraInfo{Name: "snap"},
	}

	require.False(t, shouldRevalidateTimestampDataBranchCloneSource(
		context.Background(), timestampSource,
	))
	dataBranchCtx := context.WithValue(
		context.Background(), dataBranchCloneLockCtxKey{}, true,
	)
	require.True(t, shouldRevalidateTimestampDataBranchCloneSource(
		dataBranchCtx, timestampSource,
	))
	require.False(t, shouldRevalidateTimestampDataBranchCloneSource(
		dataBranchCtx, namedSnapshotSource,
	))
}

func TestShouldLockNamedDataBranchCloneSnapshot(t *testing.T) {
	ctx := context.WithValue(context.Background(), dataBranchCloneLockCtxKey{}, true)
	named := &plan.Snapshot{
		TS:        &timestamp.Timestamp{PhysicalTime: 42},
		ExtraInfo: &plan.SnapshotExtraInfo{Name: "snap"},
	}
	require.True(t, shouldLockNamedDataBranchCloneSnapshot(ctx, named))
	require.False(t, shouldLockNamedDataBranchCloneSnapshot(context.Background(), named))
	require.False(t, shouldLockNamedDataBranchCloneSnapshot(ctx,
		&plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}},
	))
}

func TestLockNamedDataBranchCloneSnapshot(t *testing.T) {
	ctx := context.WithValue(context.Background(), dataBranchCloneLockCtxKey{}, true)
	snapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
		ExtraInfo: &plan.SnapshotExtraInfo{
			Name:  "snap",
			Level: "table",
			ObjId: 7,
		},
	}
	lockSQL, err := namedDataBranchCloneSnapshotLockSQL(ctx, "snap")
	require.NoError(t, err)
	require.Equal(t,
		"select * from mo_catalog.mo_snapshots where sname = 'snap' for update",
		lockSQL,
	)
	_, err = namedDataBranchCloneSnapshotLockSQL(ctx, "invalid'snapshot")
	require.Error(t, err)
	require.NoError(t, lockNamedDataBranchCloneSnapshot(
		context.Background(), &backgroundExecTest{}, snapshot,
	))

	t.Run("matching snapshot is locked", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[lockSQL] = newMrsForSnapshotRecord(
			"id", "snap", 42, "table", "acc", "db", "tbl", 7,
		)
		require.NoError(t, lockNamedDataBranchCloneSnapshot(ctx, bh, snapshot))
		require.Equal(t, []string{lockSQL}, bh.executedSQLs)
	})

	for _, tc := range []struct {
		name   string
		record *MysqlResultSet
	}{
		{name: "drop won the row lock", record: newMrsEmpty()},
		{name: "same name was recreated", record: newMrsForSnapshotRecord(
			"new-id", "snap", 43, "table", "acc", "db", "tbl", 7,
		)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[lockSQL] = tc.record
			err := lockNamedDataBranchCloneSnapshot(ctx, bh, snapshot)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
		})
	}
}

func TestValidateNamedDataBranchCloneSnapshotRecordRejectsIdentityDrift(t *testing.T) {
	snapshot := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
		ExtraInfo: &plan.SnapshotExtraInfo{
			Name: "snap", Level: "table", ObjId: 7,
		},
	}
	matching := &snapshotRecord{
		snapshotName: "snap", ts: 42, level: "table", objId: 7,
	}
	require.NoError(t, validateNamedDataBranchCloneSnapshotRecord(snapshot, matching))

	for _, tc := range []struct {
		name     string
		snapshot *plan.Snapshot
		record   *snapshotRecord
	}{
		{name: "missing record", snapshot: snapshot},
		{name: "missing snapshot", record: matching},
		{name: "missing timestamp", snapshot: &plan.Snapshot{ExtraInfo: snapshot.ExtraInfo}, record: matching},
		{name: "missing extra info", snapshot: &plan.Snapshot{TS: snapshot.TS}, record: matching},
		{name: "name changed", snapshot: snapshot, record: &snapshotRecord{snapshotName: "other", ts: 42, level: "table", objId: 7}},
		{name: "level changed", snapshot: snapshot, record: &snapshotRecord{snapshotName: "snap", ts: 42, level: "database", objId: 7}},
		{name: "object changed", snapshot: snapshot, record: &snapshotRecord{snapshotName: "snap", ts: 42, level: "table", objId: 8}},
		{name: "internal branch snapshot", snapshot: snapshot, record: &snapshotRecord{snapshotName: "snap", ts: 42, level: "table", objId: 7, kind: branchSnapshotKind}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateNamedDataBranchCloneSnapshotRecord(tc.snapshot, tc.record)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
		})
	}
}

func TestBranchDAGSelectSQLLocksTimestampValidation(t *testing.T) {
	require.NotContains(t, branchDAGSelectSQL(false), "for update")
	require.Equal(t,
		"select table_id, clone_ts, p_table_id, level, table_deleted from "+
			"mo_catalog.mo_branch_metadata for update",
		branchDAGSelectSQL(true),
	)
}

func TestTimestampDataBranchCloneWaitsForAlterPublication(t *testing.T) {
	timestampSource := &plan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: 42},
	}
	var catalogRow sync.RWMutex
	catalogRow.Lock() // COPY ALTER holds the exclusive publication lock.

	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- withDataBranchCloneSourceLock(timestampSource, func() error {
			close(entered)
			catalogRow.RLock()
			defer catalogRow.RUnlock()
			return validateTimestampDataBranchSourceAfterLock(
				timestampSource,
				func(at *plan.Snapshot) (uint64, error) {
					if at != nil {
						return 1, nil // timestamp selected the old generation
					}
					return 2, nil // ALTER published the new current generation
				},
				func() (*databranchutils.DataBranchDAG, error) {
					return databranchutils.NewDAG(nil), nil
				},
			)
		})
	}()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("timestamp clone did not enter the shared source-lock path")
	}
	select {
	case err := <-done:
		t.Fatalf("timestamp clone bypassed the ALTER publication lock: %v", err)
	default:
	}

	catalogRow.Unlock()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "timestamp source generation is not connected")
	case <-time.After(time.Second):
		t.Fatal("timestamp clone did not resume after ALTER released the lock")
	}
}

func TestValidateTimestampDataBranchSourceIDs(t *testing.T) {
	t.Run("same generation", func(t *testing.T) {
		require.NoError(t, validateTimestampDataBranchSourceIDs(1, 1, nil))
	})

	t.Run("alter first without lineage is rejected", func(t *testing.T) {
		dag := databranchutils.NewDAG(nil)
		err := validateTimestampDataBranchSourceIDs(1, 2, dag)
		require.ErrorContains(t, err, "timestamp source generation is not connected")
	})

	t.Run("preserved alter lineage is accepted", func(t *testing.T) {
		dag := databranchutils.NewDAG([]databranchutils.DataBranchMetadata{
			{TableID: 2, PTableID: 1, LineageOnly: true},
		})
		require.NoError(t, validateTimestampDataBranchSourceIDs(1, 2, dag))
	})
}

func TestValidateTimestampDataBranchSourceAfterLock(t *testing.T) {
	timestampSource := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	var resolved []*plan.Snapshot
	dagLoaded := false
	err := validateTimestampDataBranchSourceAfterLock(
		timestampSource,
		func(at *plan.Snapshot) (uint64, error) {
			resolved = append(resolved, at)
			if at != nil {
				return 1, nil
			}
			return 2, nil
		},
		func() (*databranchutils.DataBranchDAG, error) {
			dagLoaded = true
			return databranchutils.NewDAG([]databranchutils.DataBranchMetadata{
				{TableID: 2, PTableID: 1, LineageOnly: true},
			}), nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []*plan.Snapshot{timestampSource, nil}, resolved)
	require.True(t, dagLoaded)
}

func TestValidateTimestampDataBranchSourceAfterLockFailures(t *testing.T) {
	timestampSource := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	wantErr := errors.New("lookup failed")

	require.NoError(t, validateTimestampDataBranchSourceAfterLock(
		&plan.Snapshot{ExtraInfo: &plan.SnapshotExtraInfo{Name: "named"}},
		func(*plan.Snapshot) (uint64, error) { return 0, wantErr },
		func() (*databranchutils.DataBranchDAG, error) { return nil, wantErr },
	))
	require.ErrorIs(t, validateTimestampDataBranchSourceAfterLock(
		timestampSource,
		func(*plan.Snapshot) (uint64, error) { return 0, wantErr },
		func() (*databranchutils.DataBranchDAG, error) { return nil, nil },
	), wantErr)

	resolveCalls := 0
	require.ErrorIs(t, validateTimestampDataBranchSourceAfterLock(
		timestampSource,
		func(*plan.Snapshot) (uint64, error) {
			resolveCalls++
			if resolveCalls == 2 {
				return 0, wantErr
			}
			return 1, nil
		},
		func() (*databranchutils.DataBranchDAG, error) { return nil, nil },
	), wantErr)

	require.NoError(t, validateTimestampDataBranchSourceAfterLock(
		timestampSource,
		func(*plan.Snapshot) (uint64, error) { return 1, nil },
		func() (*databranchutils.DataBranchDAG, error) {
			t.Fatal("same-generation validation must not load lineage")
			return nil, nil
		},
	))

	resolveCalls = 0
	require.ErrorIs(t, validateTimestampDataBranchSourceAfterLock(
		timestampSource,
		func(*plan.Snapshot) (uint64, error) {
			resolveCalls++
			return uint64(resolveCalls), nil
		},
		func() (*databranchutils.DataBranchDAG, error) { return nil, wantErr },
	), wantErr)
}

func TestTimestampDataBranchDatabaseRevalidatesEveryTableAfterAllLocks(t *testing.T) {
	timestampSource := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	var catalogRows sync.RWMutex
	catalogRows.Lock() // COPY ALTER holds one source row exclusively.

	enteredLockPath := make(chan struct{})
	allLocksHeld := make(chan struct{})
	validated := make(chan string, 2)
	done := make(chan error, 1)
	go func() {
		// Database clone acquires all source locks before revalidating any table.
		close(enteredLockPath)
		catalogRows.RLock()
		close(allLocksHeld)
		defer catalogRows.RUnlock()
		source := cloneDatabaseSource{srcTblInfos: []*tableInfo{
			{dbName: "db", tblName: "t1"},
			{dbName: "db", tblName: "v", typ: view},
			{dbName: "db", tblName: "t2"},
		}}
		done <- forEachCloneDatabaseSourceTable(source.srcTblInfos, func(table *tableInfo) error {
			err := validateTimestampDataBranchSourceAfterLock(
				timestampSource,
				func(at *plan.Snapshot) (uint64, error) {
					if at != nil {
						return 1, nil
					}
					return 1, nil
				},
				func() (*databranchutils.DataBranchDAG, error) {
					return databranchutils.NewDAG(nil), nil
				},
			)
			if err != nil {
				return err
			}
			validated <- table.tblName
			return nil
		})
	}()

	<-enteredLockPath
	select {
	case <-allLocksHeld:
		t.Fatal("database clone acquired all locks before ALTER released its row")
	default:
	}
	catalogRows.Unlock()
	select {
	case <-allLocksHeld:
	case <-time.After(time.Second):
		t.Fatal("database clone did not acquire all source locks")
	}
	require.NoError(t, <-done)
	require.ElementsMatch(t, []string{"t1", "t2"}, []string{<-validated, <-validated})
}

func TestTimestampDataBranchValidationLockCoversPublication(t *testing.T) {
	timestampSource := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	var lineageRows sync.Mutex
	validated := make(chan struct{})
	gcStarted := make(chan struct{})
	gcDone := make(chan struct{})

	lineageRows.Lock() // SELECT ... FOR UPDATE, held until clone transaction commit.
	err := validateTimestampDataBranchSourceAfterLock(
		timestampSource,
		func(at *plan.Snapshot) (uint64, error) {
			if at != nil {
				return 1, nil
			}
			return 2, nil
		},
		func() (*databranchutils.DataBranchDAG, error) {
			return databranchutils.NewDAG([]databranchutils.DataBranchMetadata{
				{TableID: 2, PTableID: 1, LineageOnly: true},
			}), nil
		},
	)
	require.NoError(t, err)
	close(validated)

	go func() {
		close(gcStarted)
		lineageRows.Lock() // Compaction uses the same FOR UPDATE lock.
		lineageRows.Unlock()
		close(gcDone)
	}()

	<-gcStarted
	select {
	case <-gcDone:
		t.Fatal("lineage compaction passed validation before branch publication")
	default:
	}
	<-validated
	// updateBranchMetaTable and createBranchProtectSnapshot run before this
	// transaction commits and releases the lineage-row lock.
	lineageRows.Unlock()
	select {
	case <-gcDone:
	case <-time.After(time.Second):
		t.Fatal("lineage compaction did not resume after branch publication")
	}
}

type failingBeginBackgroundExec struct {
	BackgroundExec
	err        error
	closeCalls int
}

func (b *failingBeginBackgroundExec) ClearExecResultSet() {}

func (b *failingBeginBackgroundExec) Exec(context.Context, string) error {
	return b.err
}

func (b *failingBeginBackgroundExec) Close() {
	b.closeCalls++
}

func TestGetBackExecutorClosesWhenBeginFails(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	t.Cleanup(ses.Close)

	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	ses.proc.Base.TxnOperator = txnOp

	beginErr := errors.New("begin failed")
	backExec := &failingBeginBackgroundExec{err: beginErr}
	stub := gostub.StubFunc(&NewBackgroundExec, backExec)
	t.Cleanup(stub.Reset)

	returned, cleanup, err := getBackExecutor(context.Background(), ses)
	require.ErrorIs(t, err, beginErr)
	require.Nil(t, returned)
	require.Nil(t, cleanup)
	require.Equal(t, 1, backExec.closeCalls)
}

func TestGetBackExecutorUsesSessionTransactionMode(t *testing.T) {
	for _, mode := range []struct {
		name string
		bits uint32
	}{{"begin", OPTION_BEGIN}, {"autocommit_disabled", OPTION_NOT_AUTOCOMMIT}} {
		t.Run(mode.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t, ctrl)
			t.Cleanup(ses.Close)
			staleTxn := mock_frontend.NewMockTxnOperator(ctrl)
			sharedTxn := mock_frontend.NewMockTxnOperator(ctrl)
			sharedTxn.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).AnyTimes()
			ses.proc.Base.TxnOperator = staleTxn
			ses.GetTxnHandler().txnOp = sharedTxn
			ses.GetTxnHandler().SetOptionBits(mode.bits)

			bh, cleanup, err := getBackExecutor(context.Background(), ses)
			require.NoError(t, err)
			require.NotNil(t, cleanup)
			back := bh.(*backExec)
			require.Same(t, sharedTxn, back.backSes.GetTxnHandler().GetTxn())
			require.True(t, back.backSes.GetTxnHandler().IsShareTxn())
			require.Same(t, staleTxn, ses.proc.GetTxnOperator())
			require.NoError(t, cleanup(nil))
		})
	}
}

func Test_prepareCloneSourceSnapshot(t *testing.T) {
	original := &plan.Snapshot{
		Tenant: &plan.SnapshotTenant{TenantID: 1001},
	}

	rewritten := prepareCloneSourceSnapshot(original, timestamp.Timestamp{PhysicalTime: 42})
	require.NotNil(t, rewritten)
	require.NotNil(t, rewritten.TS)
	require.Equal(t, int64(42), rewritten.TS.PhysicalTime)
	require.Equal(t, uint32(1001), rewritten.Tenant.TenantID)
	require.Nil(t, original.TS)

	valid := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: 99},
		Tenant: &plan.SnapshotTenant{TenantID: 2002},
	}
	require.Same(t, valid, prepareCloneSourceSnapshot(valid, timestamp.Timestamp{PhysicalTime: 42}))

	fromNil := prepareCloneSourceSnapshot(nil, timestamp.Timestamp{PhysicalTime: 24})
	require.NotNil(t, fromNil)
	require.NotNil(t, fromNil.TS)
	require.Equal(t, int64(24), fromNil.TS.PhysicalTime)
	require.Nil(t, fromNil.Tenant)

	require.Nil(t, prepareCloneSourceSnapshot(nil, timestamp.Timestamp{PhysicalTime: 0}))
}

func Test_rewriteCloneViewInfos(t *testing.T) {
	fallbackKey := "pub_db#"
	viewMap := map[string]*tableInfo{
		genKey("pub_db", "v1"): {
			dbName:    "pub_db",
			tblName:   "v1",
			typ:       view,
			createSql: "create view `pub_db`.`v1` as select 'pub_db' as marker, a from `pub_db`.`t1`",
		},
		fallbackKey: {
			dbName:    "pub_db",
			tblName:   "legacy_v",
			typ:       view,
			createSql: "create view `pub_db`.`legacy_v` as select 1",
		},
	}
	sortedViews := []string{
		genKey("other_db", "dep_v"),
		fallbackKey,
		genKey("pub_db", "v1"),
	}

	rewrittenViewMap, rewrittenViews, err := rewriteCloneViewInfos(viewMap, sortedViews, "pub_db", "clone_db", 1)
	require.NoError(t, err)
	require.Equal(t, []string{
		genKey("other_db", "dep_v"),
		"clone_db#",
		genKey("clone_db", "v1"),
	}, rewrittenViews)

	info, ok := rewrittenViewMap[genKey("clone_db", "v1")]
	require.True(t, ok)
	require.Equal(t, "clone_db", info.dbName)
	require.Equal(t, "create view `clone_db`.`v1` as select 'pub_db' as `marker`, `a` from `clone_db`.`t1`;", info.createSql)

	fallbackInfo, ok := rewrittenViewMap["clone_db#"]
	require.True(t, ok)
	require.Equal(t, "clone_db", fallbackInfo.dbName)
	require.Equal(t, "create view `clone_db`.`legacy_v` as select 1;", fallbackInfo.createSql)

	require.Equal(t, "pub_db", viewMap[genKey("pub_db", "v1")].dbName)
	require.Equal(t, "create view `pub_db`.`v1` as select 'pub_db' as marker, a from `pub_db`.`t1`", viewMap[genKey("pub_db", "v1")].createSql)
	require.Equal(t, "pub_db", viewMap[fallbackKey].dbName)
	require.Equal(t, "create view `pub_db`.`legacy_v` as select 1", viewMap[fallbackKey].createSql)
}

func TestCloneViewCreationDatabase(t *testing.T) {
	const sourceDB, targetDB, viewName = "pub_db", "clone_db", "v"
	for _, tt := range []struct {
		name, createSQL, viewDef, wantSQL, wantSourceDatabase, wantCloneDatabase, wantMode, wantSecurity string
		wantLegacyRightJoinUsingStar                                                                     bool
		wantLegacyIntegerCast                                                                            bool
	}{
		{
			name:                         "unqualified view uses cloned source",
			createSQL:                    "create view v as select id from t",
			viewDef:                      `{"Stmt":"create view v as select id from t","DefaultDatabase":"pub_db","sql_mode":"","future_field":{"version":2}}`,
			wantSQL:                      "create view v as select id from t",
			wantSourceDatabase:           sourceDB,
			wantCloneDatabase:            targetDB,
			wantMode:                     "",
			wantLegacyRightJoinUsingStar: true,
			wantLegacyIntegerCast:        true,
		},
		{
			name:                         "ANSI_QUOTES and external default survive qualified rewrite",
			createSQL:                    `create view pub_db.v as select "id" from t`,
			viewDef:                      `{"Stmt":"create view pub_db.v as select \"id\" from t","DefaultDatabase":"external_db","sql_mode":"ANSI_QUOTES","security_type":"INVOKER","right_join_using_star_order":true,"integer_cast_diagnostics":true}`,
			wantSQL:                      "create view `clone_db`.`v` as select `id` from `t`;",
			wantSourceDatabase:           "external_db",
			wantCloneDatabase:            "external_db",
			wantMode:                     "ANSI_QUOTES",
			wantSecurity:                 viewSecurityInvoker,
			wantLegacyRightJoinUsingStar: false,
			wantLegacyIntegerCast:        false,
		},
		{
			name:                         "PIPES_AS_CONCAT survives qualified rewrite",
			createSQL:                    "create view pub_db.v as select 'a'||'b' as c",
			viewDef:                      `{"Stmt":"create view pub_db.v as select 'a'||'b' as c","DefaultDatabase":"pub_db","sql_mode":"PIPES_AS_CONCAT"}`,
			wantSQL:                      "create view `clone_db`.`v` as select concat('a', 'b') as `c`;",
			wantSourceDatabase:           sourceDB,
			wantCloneDatabase:            targetDB,
			wantMode:                     "PIPES_AS_CONCAT",
			wantLegacyRightJoinUsingStar: true,
			wantLegacyIntegerCast:        true,
		},
		{
			name:                         "case-distinct default remains external",
			createSQL:                    "create view pub_db.v as select id from t",
			viewDef:                      `{"Stmt":"create view pub_db.v as select id from t","DefaultDatabase":"PUB_DB"}`,
			wantSQL:                      "create view `clone_db`.`v` as select `id` from `t`;",
			wantSourceDatabase:           "PUB_DB",
			wantCloneDatabase:            "PUB_DB",
			wantMode:                     "PIPES_AS_CONCAT",
			wantLegacyRightJoinUsingStar: true,
			wantLegacyIntegerCast:        true,
		},
		{
			name:                         "legacy metadata omits default",
			createSQL:                    "create view v as select id from t",
			viewDef:                      `{"Stmt":"create view v as select id from t"}`,
			wantSQL:                      "create view v as select id from t",
			wantSourceDatabase:           sourceDB,
			wantCloneDatabase:            targetDB,
			wantMode:                     "PIPES_AS_CONCAT",
			wantLegacyRightJoinUsingStar: true,
			wantLegacyIntegerCast:        true,
		},
		{
			name:                         "no metadata",
			createSQL:                    "create view v as select id from t",
			wantSQL:                      "create view v as select id from t",
			wantSourceDatabase:           sourceDB,
			wantCloneDatabase:            targetDB,
			wantMode:                     "PIPES_AS_CONCAT",
			wantLegacyRightJoinUsingStar: true,
			wantLegacyIntegerCast:        true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := &tableInfo{dbName: sourceDB, tblName: viewName, typ: view, viewDef: tt.viewDef}
			if tt.viewDef != "" {
				require.NoError(t, source.loadViewCreation(t.Context()))
				require.Equal(t, tt.createSQL, source.createSql)
			} else {
				source.createSql = tt.createSQL
			}
			original := *source
			sourceKey, targetKey := genKey(sourceDB, viewName), genKey(targetDB, viewName)
			views, order, err := rewriteCloneViewInfos(map[string]*tableInfo{sourceKey: source}, []string{sourceKey}, sourceDB, targetDB, 0)
			require.NoError(t, err)
			require.Equal(t, []string{targetKey}, order)
			require.Contains(t, views, targetKey)
			cloned := views[targetKey]
			require.Equal(t, original, *source)
			require.Equal(t, tt.wantSourceDatabase, source.viewCreationSettings().defaultDatabase)

			bh := &restoreViewDatabaseTestExec{backgroundExecTest: &backgroundExecTest{}, compiler: InitTxnCompilerContext(targetDB)}
			bh.init()
			require.NoError(t, executeViewCreateSQLForRestore(t.Context(), bh, cloned))
			require.Equal(t, tt.wantCloneDatabase, bh.actual)
			require.Equal(t, tt.wantMode, bh.parserSQLMode)
			wantSecurity := tt.wantSecurity
			if wantSecurity == "" {
				wantSecurity = viewSecurityDefiner
			}
			require.Equal(t, wantSecurity, bh.security)
			require.Equal(t, tt.wantLegacyRightJoinUsingStar, bh.bindingMode.LegacyRightJoinUsingStar)
			require.Equal(t, tt.wantLegacyIntegerCast, bh.bindingMode.LegacyIntegerCast)
			require.Equal(t, []string{tt.wantSQL}, bh.executedSQLs)
			require.Equal(t, targetDB, bh.compiler.GetDatabase())
		})
	}
}

func Test_rewriteCloneCreateSQL_RewritesOnlyTableNames(t *testing.T) {
	got, err := rewriteCloneCreateSQL(
		`create view pub_db.v as
				with c as (select * from pub_db.cte_t)
				select pub_db as pub_db,
			       (select max(id) from pub_db.proj_t) as m,
			       case when exists (select 1 from pub_db.case_t) then 1 else 0 end as c,
			       ((select max(id) from pub_db.null_t) is null) as n
			  from c
			  join pub_db.join_t as j on j.id in (select id from pub_db.on_t)
			 where exists (select 1 from pub_db.where_t)
			 group by pub_db
			having count(*) > (select count(*) from pub_db.having_t)`,
		"pub_db",
		"clone_db",
		1,
		"",
	)
	require.NoError(t, err)
	require.Contains(t, got, "create view `clone_db`.`v`")
	require.Contains(t, got, "from `clone_db`.`cte_t`")
	require.Contains(t, got, "from `clone_db`.`proj_t`")
	require.Contains(t, got, "from `clone_db`.`case_t`")
	require.Contains(t, got, "from `clone_db`.`null_t`")
	require.Contains(t, got, "join `clone_db`.`join_t`")
	require.Contains(t, got, "from `clone_db`.`on_t`")
	require.Contains(t, got, "from `clone_db`.`where_t`")
	require.Contains(t, got, "from `clone_db`.`having_t`")
	require.NotContains(t, got, "`pub_db`.`cte_t`")
	require.NotContains(t, got, "`pub_db`.`proj_t`")
	require.NotContains(t, got, "`pub_db`.`case_t`")
	require.NotContains(t, got, "`pub_db`.`null_t`")
	require.NotContains(t, got, "`pub_db`.`join_t`")
	require.NotContains(t, got, "`pub_db`.`on_t`")
	require.NotContains(t, got, "`pub_db`.`where_t`")
	require.NotContains(t, got, "`pub_db`.`having_t`")
	require.NotContains(t, got, "select `clone_db` as")
	require.Contains(t, got, "as `pub_db`")
}

func Test_rewriteCloneCreateSQL_RewritesQualifiedColumnsAndOrderingSubqueries(t *testing.T) {
	got, err := rewriteCloneCreateSQL(
		"create view src.v as select src.t.a from src.t order by (select max(b) from src.u)",
		"src",
		"dst",
		1,
		"",
	)
	require.NoError(t, err)
	require.Contains(t, got, "create view `dst`.`v`")
	require.Contains(t, got, "select `dst`.`t`.`a` from `dst`.`t`")
	require.Contains(t, got, "from `dst`.`u`")
	require.NotContains(t, got, "`src`.`t`.`a`")
	require.NotContains(t, got, "from `src`.`t`")
	require.NotContains(t, got, "from `src`.`u`")
}

func Test_rewriteCloneCreateSQL_PreservesUnqualifiedViewFormat(t *testing.T) {
	got, err := rewriteCloneCreateSQL(
		"create view v1 as select * from t1;",
		"pub_db",
		"clone_db",
		1,
		"",
	)
	require.NoError(t, err)
	require.Equal(t, "create view v1 as select * from t1;", got)
}

func Test_rewriteCloneCreateSQL_QuotesUserViewIdentifiers(t *testing.T) {
	got, err := rewriteCloneCreateSQL(
		"create view `quote'db`.`quote view` as select `quote col` from `quote'db`.`quote table`",
		"quote'db",
		"clone db",
		1,
		"",
	)
	require.NoError(t, err)
	require.Equal(t, "create view `clone db`.`quote view` as select `quote col` from `clone db`.`quote table`;", got)

	_, err = rewriteCloneCreateSQL(got, "clone db", "next db", 1, "")
	require.NoError(t, err)
}

func Test_rewriteCloneCreateSQL_QuotesSystemViewIdentifiers(t *testing.T) {
	got, err := rewriteCloneCreateSQL(
		"create view information_schema.v as select mt.`constraint` from mo_catalog.mo_tables as mt",
		"information_schema",
		"information_schema_new",
		1,
		"",
	)
	require.NoError(t, err)
	require.Contains(t, got, "`mt`.`constraint`")
	require.NotContains(t, got, "mt.constraint")

	_, err = rewriteCloneCreateSQL(got, "information_schema_new", "information_schema_next", 1, "")
	require.NoError(t, err)
}

func Test_rewriteCloneCreateSQL_RoundTripsInformationSchemaTables(t *testing.T) {
	got, err := rewriteCloneCreateSQL(
		sysview.InformationSchemaTablesDDL,
		"information_schema",
		"information_schema_new",
		1,
		"",
	)
	require.NoError(t, err)
	require.NotContains(t, got, " reg_match ")
	require.Contains(t, got, "regexp_like(")

	_, err = rewriteCloneCreateSQL(got, "information_schema_new", "information_schema_next", 1, "")
	require.NoError(t, err)
}

func Test_rewriteCloneCreateSQL_PreservesCaseSensitiveIdentifiers(t *testing.T) {
	got, err := rewriteCloneCreateSQL(
		"create view `SrcDB`.`ViewName` as select `ID` from `SrcDB`.`TableName`",
		"SrcDB",
		"DstDB",
		0,
		"",
	)
	require.NoError(t, err)
	require.Equal(t, "create view `DstDB`.`ViewName` as select `ID` from `DstDB`.`TableName`;", got)
}

func TestTryToIncreaseTxnPhysicalTSUsesWorkspace(t *testing.T) {
	for _, test := range []struct {
		name      string
		tenant    bool
		isolation pbtxn.TxnIsolation
		want      int64
	}{
		{name: "without tenant", isolation: pbtxn.TxnIsolation_RC, want: 1000},
		{name: "RC crosses physical boundary", tenant: true, isolation: pbtxn.TxnIsolation_RC, want: 2000},
		{name: "SI retains original read point", tenant: true, isolation: pbtxn.TxnIsolation_SI, want: 1000},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			ctx := context.Background()
			op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 1000, LogicalTime: 100})
			if test.tenant {
				ctx = defines.AttachAccountId(ctx, 0)
				op.EXPECT().Txn().Return(pbtxn.TxnMeta{Isolation: test.isolation})
				if test.isolation == pbtxn.TxnIsolation_RC {
					ws := mock_frontend.NewMockWorkspace(ctrl)
					gomock.InOrder(
						op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 1000}),
						op.EXPECT().GetWorkspace().Return(ws),
						ws.EXPECT().AdvanceSnapshot(ctx, timestamp.Timestamp{PhysicalTime: 2000}).Return(nil),
						op.EXPECT().SnapshotTS().Return(timestamp.Timestamp{PhysicalTime: 2001}),
					)
				}
			}
			physical, err := tryToIncreaseTxnPhysicalTS(ctx, op)
			require.NoError(t, err)
			require.Equal(t, test.want, physical)
		})
	}
}

func TestTimestampDataBranchOriginsLoadedBeforeDAGLock(t *testing.T) {
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 42}}
	at := types.TimestampToTS(*snapshot.TS)
	for _, test := range []struct {
		name   string
		tables []*tableInfo
		ids    string
	}{
		{"table", []*tableInfo{{tblName: "t1"}}, "1"},
		{"database", []*tableInfo{{tblName: "t1"}, {tblName: "v", typ: view}, {tblName: "t2"}}, "1,2"},
	} {
		t.Run(test.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			query := fmt.Sprintf("select logical_id,root_logical_id,boundary_logical_id from mo_catalog.%s {MO_TS = '%s'} where logical_id in (%s)", catalog.MO_BRANCH_ORIGIN, at.ToString(), test.ids)
			bh.sql2result[query] = newMrsForRestoreStringRows(
				[]string{"logical_id", "root_logical_id", "boundary_logical_id"}, [][]interface{}{{"1", "3", "4"}},
			)
			dag := databranchutils.NewDAG([]databranchutils.DataBranchMetadata{
				{TableID: 11, PTableID: 1, LineageOnly: true},
				{TableID: 12, PTableID: 2, LineageOnly: true},
			})
			var locked int
			prepared, err := prepareTimestampDataBranchCloneSources(context.Background(), bh, snapshot, test.tables,
				func(table *tableInfo, at *plan.Snapshot) (*plan.TableDef, error) {
					id := uint64(1)
					switch table.tblName {
					case "t2":
						id = 2
					case "v":
						t.Fatal("view was sent for branch metadata validation")
					}
					physical := id
					if at == nil {
						physical += 10
					}
					return &plan.TableDef{TblId: physical, LogicalId: id}, nil
				},
				func() (*databranchutils.DataBranchDAG, error) {
					require.Equal(t, []string{query}, bh.executedSQLs)
					locked++
					return dag, nil
				})
			require.NoError(t, err)
			require.Equal(t, len(prepared), locked)
			require.Equal(t, pickRestoreOrigin{root: 3, boundary: 4, present: true}, prepared[restoreTableIdentity{1, 1}])
			if test.name == "database" {
				require.Contains(t, prepared, restoreTableIdentity{2, 2})
			}
			require.Equal(t, []string{query}, bh.executedSQLs)
		})
	}
}
