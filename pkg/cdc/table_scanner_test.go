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

package cdc

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/fault"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mock_executor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableDetectorPerCN(t *testing.T) {
	cn1, cn2 := t.Name()+"-1", t.Name()+"-2"
	runtime.RunTest(cn1, func(rt1 runtime.Runtime) {
		runtime.RunTest(cn2, func(rt2 runtime.Runtime) {
			exec1, exec2 := &mock_executor.MockSQLExecutor{}, &mock_executor.MockSQLExecutor{}
			d1 := InitTableDetector(rt1, exec1)
			d2 := InitTableDetector(rt2, exec2)
			defer d1.Close()
			defer d2.Close()
			require.Same(t, d1, GetTableDetector(cn1))
			require.Same(t, d2, GetTableDetector(cn2))
			require.Same(t, exec1, d1.exec)
			require.Same(t, exec2, d2.exec)
			cb := func(map[uint32]TblMap) error { return nil }
			require.True(t, d1.RegisterIfAbsent("task", 1, nil, nil, cb))
			require.True(t, d2.RegisterIfAbsent("task", 1, nil, nil, cb))
			d1.Close()
			require.Nil(t, GetTableDetector(cn1))
			require.False(t, d1.RegisterIfAbsent("late", 1, nil, nil, cb))
			require.True(t, d2.IsTaskRegistered("task"))

			next := InitTableDetector(rt1, exec2)
			defer next.Close()
			d1.Close()
			require.Same(t, next, GetTableDetector(cn1))
			require.NotSame(t, d1, next)
			require.Same(t, exec2, next.exec)
			require.True(t, next.RegisterIfAbsent("task", 1, nil, nil, cb))
		})
	})
}

func TestApplyTableDetectorOptions(t *testing.T) {
	opts := applyTableDetectorOptions(
		WithTableDetectorSlowThreshold(time.Millisecond),
		WithTableDetectorPrintInterval(2*time.Millisecond),
		WithTableDetectorCleanupPeriod(3*time.Millisecond),
		WithTableDetectorCleanupWarnThreshold(4*time.Millisecond),
	)
	assert.Equal(t, time.Millisecond, opts.SlowThreshold)
	assert.Equal(t, 2*time.Millisecond, opts.PrintInterval)
	assert.Equal(t, 3*time.Millisecond, opts.CleanupPeriod)
	assert.Equal(t, 4*time.Millisecond, opts.CleanupWarnThreshold)

	defaultOpts := applyTableDetectorOptions()
	assert.Equal(t, DefaultSlowThreshold, defaultOpts.SlowThreshold)
	assert.Equal(t, DefaultPrintInterval, defaultOpts.PrintInterval)
	assert.Equal(t, DefaultWatermarkCleanupPeriod, defaultOpts.CleanupPeriod)
	assert.Equal(t, DefaultCleanupWarnThreshold, defaultOpts.CleanupWarnThreshold)
}

func makeConstraintSQLValue(t *testing.T, constraints ...engine.Constraint) string {
	t.Helper()

	if len(constraints) == 0 {
		return ""
	}
	data, err := (&engine.ConstraintDef{Cts: constraints}).MarshalBinary()
	require.NoError(t, err)
	return string(data)
}

func makeForeignKeyConstraintSQLValue(t *testing.T) string {
	t.Helper()

	return makeConstraintSQLValue(t, &engine.ForeignKeyDef{
		Fkeys: []*plan.ForeignKeyDef{
			{
				Name:       "fk_child_parent",
				Cols:       []uint64{2},
				ForeignTbl: 1000,
				ForeignCols: []uint64{
					1,
				},
			},
		},
	})
}

func TestTableHasForeignKeyConstraint(t *testing.T) {
	hasForeignKey, err := tableHasForeignKeyConstraint(nil)
	require.NoError(t, err)
	assert.False(t, hasForeignKey)

	primaryKeyOnly := makeConstraintSQLValue(t, &engine.PrimaryKeyDef{
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id"},
	})
	hasForeignKey, err = tableHasForeignKeyConstraint([]byte(primaryKeyOnly))
	require.NoError(t, err)
	assert.False(t, hasForeignKey)

	foreignKey := makeForeignKeyConstraintSQLValue(t)
	hasForeignKey, err = tableHasForeignKeyConstraint([]byte(foreignKey))
	require.NoError(t, err)
	assert.True(t, hasForeignKey)

	_, err = tableHasForeignKeyConstraint([]byte{byte(engine.ForeignKey)})
	require.Error(t, err)
}

func TestTableScanner1(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	defer proc.Free()

	bat := batch.New([]string{"tblId", "tblName", "dbId", "dbName", "createSql", "accountId", "constraint"})
	bat.Vecs[0] = testutil.MakeUint64Vector([]uint64{1}, nil, proc.Mp())
	bat.Vecs[1] = testutil.MakeVarcharVector([]string{"tblName"}, nil, proc.Mp())
	bat.Vecs[2] = testutil.MakeUint64Vector([]uint64{1}, nil, proc.Mp())
	bat.Vecs[3] = testutil.MakeVarcharVector([]string{"dbName"}, nil, proc.Mp())
	bat.Vecs[4] = testutil.MakeVarcharVector([]string{"createSql"}, nil, proc.Mp())
	bat.Vecs[5] = testutil.MakeUint32Vector([]uint32{1}, nil, proc.Mp())
	bat.Vecs[6] = testutil.MakeVarcharVector([]string{""}, nil, proc.Mp())
	bat.SetRowCount(1)
	res := executor.Result{
		Mp:      proc.Mp(),
		Batches: []*batch.Batch{bat},
	}

	mockSqlExecutor := mock_executor.NewMockSQLExecutor(ctrl)
	mockSqlExecutor.EXPECT().Exec(gomock.Any(), gomock.Any(), gomock.Any()).Return(res, nil)

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 mockSqlExecutor,
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()

	assert.True(t, td.RegisterIfAbsent("id1", 1, []string{"db1"}, []string{"tbl1"}, func(mp map[uint32]TblMap) error { return nil }))
	assert.Equal(t, 1, len(td.Callbacks))
	assert.True(t, td.RegisterIfAbsent("id2", 2, []string{"db2"}, []string{"tbl2"}, func(mp map[uint32]TblMap) error { return nil }))
	assert.Equal(t, 2, len(td.Callbacks))
	assert.Equal(t, 2, len(td.SubscribedAccountIds))

	assert.True(t, td.RegisterIfAbsent("id3", 1, []string{"db1"}, []string{"tbl1"}, func(mp map[uint32]TblMap) error { return nil }))
	assert.Equal(t, 3, len(td.Callbacks))
	assert.Equal(t, 2, len(td.SubscribedAccountIds))
	assert.Equal(t, 2, len(td.SubscribedDbNames["db1"]))
	assert.Equal(t, []string{"id1", "id3"}, td.SubscribedDbNames["db1"])

	td.UnRegister("id1")
	assert.Equal(t, 2, len(td.Callbacks))
	assert.Equal(t, 2, len(td.SubscribedAccountIds))
	assert.Equal(t, 1, len(td.SubscribedDbNames["db1"]))
	assert.Equal(t, []string{"id3"}, td.SubscribedDbNames["db1"])

	td.UnRegister("id2")
	assert.Equal(t, 1, len(td.Callbacks))
	assert.Equal(t, 1, len(td.SubscribedAccountIds))

	td.UnRegister("id3")
	assert.Equal(t, 0, len(td.Callbacks))
	assert.Equal(t, 0, len(td.SubscribedAccountIds))
	assert.Equal(t, 0, len(td.SubscribedDbNames))

	assert.True(t, td.RegisterIfAbsent("id4", 1, []string{"db4"}, []string{"tbl4"}, func(mp map[uint32]TblMap) error { return nil }))
	assert.Equal(t, 1, len(td.Callbacks))
	assert.Equal(t, 1, len(td.SubscribedAccountIds))

	err := td.scanTable(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, 1, len(td.Mp))

	mockSqlExecutor.EXPECT().Exec(
		gomock.Any(),
		CDCSQLBuilder.CollectTableInfoSQL("1", "'db4'", "'tbl4'"),
		executor.Options{}.WithStatementOption(executor.StatementOption{}.WithDisableLog()),
	).Return(executor.Result{}, moerr.NewInternalErrorNoCtx("mock error")).AnyTimes()

	err = td.scanTable(t.Context())
	assert.Error(t, err)
	assert.Equal(t, 1, len(td.Mp))

	td.UnRegister("id4")
	assert.Equal(t, 0, len(td.Callbacks))
	assert.Equal(t, 0, len(td.SubscribedAccountIds))

	err = td.scanTable(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, 0, len(td.Mp))
}

func TestAuditTableScannerSkipsForeignKeyTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	defer proc.Free()

	createSQL := `CREATE TABLE child (
  id BIGINT PRIMARY KEY,
  parent_id BIGINT,
  FOREIGN KEY (parent_id) REFERENCES parent(id)
)`

	bat := batch.New([]string{"tblId", "tblName", "dbId", "dbName", "createSql", "accountId", "constraint"})
	bat.Vecs[0] = testutil.MakeUint64Vector([]uint64{1001}, nil, proc.Mp())
	bat.Vecs[1] = testutil.MakeVarcharVector([]string{"child"}, nil, proc.Mp())
	bat.Vecs[2] = testutil.MakeUint64Vector([]uint64{10}, nil, proc.Mp())
	bat.Vecs[3] = testutil.MakeVarcharVector([]string{"source_db"}, nil, proc.Mp())
	bat.Vecs[4] = testutil.MakeVarcharVector([]string{createSQL}, nil, proc.Mp())
	bat.Vecs[5] = testutil.MakeUint32Vector([]uint32{1}, nil, proc.Mp())
	bat.Vecs[6] = testutil.MakeVarcharVector([]string{makeForeignKeyConstraintSQLValue(t)}, nil, proc.Mp())
	bat.SetRowCount(1)
	res := executor.Result{
		Mp:      proc.Mp(),
		Batches: []*batch.Batch{bat},
	}

	mockSqlExecutor := mock_executor.NewMockSQLExecutor(ctrl)
	mockSqlExecutor.EXPECT().Exec(
		gomock.Any(),
		CDCSQLBuilder.CollectTableInfoSQL("1", "'source_db'", "'child'"),
		gomock.Any(),
	).Return(res, nil)

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 mockSqlExecutor,
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()

	td.mu.Lock()
	td.registerLocked("audit-task", 1, []string{"source_db"}, []string{"child"}, func(mp map[uint32]TblMap) error {
		return nil
	})
	td.mu.Unlock()

	err := td.scanTable(t.Context())
	require.NoError(t, err)
	assert.Empty(t, td.Mp)
}

func TestTableScannerDoesNotSkipForeignKeyTextLiteral(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	defer proc.Free()

	createSQL := "CREATE TABLE child (note VARCHAR(32) DEFAULT 'foreign key')"

	bat := batch.New([]string{"tblId", "tblName", "dbId", "dbName", "createSql", "accountId", "constraint"})
	bat.Vecs[0] = testutil.MakeUint64Vector([]uint64{1001}, nil, proc.Mp())
	bat.Vecs[1] = testutil.MakeVarcharVector([]string{"child"}, nil, proc.Mp())
	bat.Vecs[2] = testutil.MakeUint64Vector([]uint64{10}, nil, proc.Mp())
	bat.Vecs[3] = testutil.MakeVarcharVector([]string{"source_db"}, nil, proc.Mp())
	bat.Vecs[4] = testutil.MakeVarcharVector([]string{createSQL}, nil, proc.Mp())
	bat.Vecs[5] = testutil.MakeUint32Vector([]uint32{1}, nil, proc.Mp())
	bat.Vecs[6] = testutil.MakeVarcharVector([]string{""}, nil, proc.Mp())
	bat.SetRowCount(1)
	res := executor.Result{
		Mp:      proc.Mp(),
		Batches: []*batch.Batch{bat},
	}

	mockSqlExecutor := mock_executor.NewMockSQLExecutor(ctrl)
	mockSqlExecutor.EXPECT().Exec(
		gomock.Any(),
		CDCSQLBuilder.CollectTableInfoSQL("1", "'source_db'", "'child'"),
		gomock.Any(),
	).Return(res, nil)

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 mockSqlExecutor,
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()

	td.mu.Lock()
	td.registerLocked("audit-task", 1, []string{"source_db"}, []string{"child"}, func(mp map[uint32]TblMap) error {
		return nil
	})
	td.mu.Unlock()

	err := td.scanTable(t.Context())
	require.NoError(t, err)
	require.Contains(t, td.Mp, uint32(1))
	assert.Contains(t, td.Mp[1], "source_db.child")
}

func TestTableScannerSkipsForeignKeyMetadataWithoutCreateSQLText(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	defer proc.Free()

	createSQL := "CREATE TABLE child (id BIGINT PRIMARY KEY, parent_id BIGINT)"

	bat := batch.New([]string{"tblId", "tblName", "dbId", "dbName", "createSql", "accountId", "constraint"})
	bat.Vecs[0] = testutil.MakeUint64Vector([]uint64{1001}, nil, proc.Mp())
	bat.Vecs[1] = testutil.MakeVarcharVector([]string{"child"}, nil, proc.Mp())
	bat.Vecs[2] = testutil.MakeUint64Vector([]uint64{10}, nil, proc.Mp())
	bat.Vecs[3] = testutil.MakeVarcharVector([]string{"source_db"}, nil, proc.Mp())
	bat.Vecs[4] = testutil.MakeVarcharVector([]string{createSQL}, nil, proc.Mp())
	bat.Vecs[5] = testutil.MakeUint32Vector([]uint32{1}, nil, proc.Mp())
	bat.Vecs[6] = testutil.MakeVarcharVector([]string{makeForeignKeyConstraintSQLValue(t)}, nil, proc.Mp())
	bat.SetRowCount(1)
	res := executor.Result{
		Mp:      proc.Mp(),
		Batches: []*batch.Batch{bat},
	}

	mockSqlExecutor := mock_executor.NewMockSQLExecutor(ctrl)
	mockSqlExecutor.EXPECT().Exec(
		gomock.Any(),
		CDCSQLBuilder.CollectTableInfoSQL("1", "'source_db'", "'child'"),
		gomock.Any(),
	).Return(res, nil)

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 mockSqlExecutor,
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()

	td.mu.Lock()
	td.registerLocked("audit-task", 1, []string{"source_db"}, []string{"child"}, func(mp map[uint32]TblMap) error {
		return nil
	})
	td.mu.Unlock()

	err := td.scanTable(t.Context())
	require.NoError(t, err)
	assert.Empty(t, td.Mp)
}

func TestTableScannerConstraintDecodeErrorPreservesOldTableMap(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	defer proc.Free()

	bat := batch.New([]string{"tblId", "tblName", "dbId", "dbName", "createSql", "accountId", "constraint"})
	bat.Vecs[0] = testutil.MakeUint64Vector([]uint64{1001, 1002}, nil, proc.Mp())
	bat.Vecs[1] = testutil.MakeVarcharVector([]string{"child", "broken"}, nil, proc.Mp())
	bat.Vecs[2] = testutil.MakeUint64Vector([]uint64{10, 10}, nil, proc.Mp())
	bat.Vecs[3] = testutil.MakeVarcharVector([]string{"source_db", "source_db"}, nil, proc.Mp())
	bat.Vecs[4] = testutil.MakeVarcharVector([]string{
		"CREATE TABLE child (id BIGINT PRIMARY KEY)",
		"CREATE TABLE broken (id BIGINT PRIMARY KEY)",
	}, nil, proc.Mp())
	bat.Vecs[5] = testutil.MakeUint32Vector([]uint32{1, 1}, nil, proc.Mp())
	bat.Vecs[6] = testutil.MakeVarcharVector([]string{"", string([]byte{byte(engine.ForeignKey)})}, nil, proc.Mp())
	bat.SetRowCount(2)
	res := executor.Result{
		Mp:      proc.Mp(),
		Batches: []*batch.Batch{bat},
	}

	mockSqlExecutor := mock_executor.NewMockSQLExecutor(ctrl)
	mockSqlExecutor.EXPECT().Exec(
		gomock.Any(),
		CDCSQLBuilder.CollectTableInfoSQL("1", "'source_db'", "*"),
		gomock.Any(),
	).Return(res, nil)

	oldInfo := &DbTableInfo{
		SourceDbId:      9,
		SourceDbName:    "source_db",
		SourceTblId:     9001,
		SourceTblName:   "child",
		SourceCreateSql: "CREATE TABLE child (old_id BIGINT PRIMARY KEY)",
		IdChanged:       false,
	}
	td := &TableDetector{
		Mp:                   map[uint32]TblMap{1: {GenDbTblKey("source_db", "child"): oldInfo}},
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 mockSqlExecutor,
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()

	td.mu.Lock()
	td.registerLocked("audit-task", 1, []string{"source_db"}, []string{"*"}, func(mp map[uint32]TblMap) error {
		return nil
	})
	td.mu.Unlock()

	err := td.scanTable(t.Context())
	require.Error(t, err)
	require.Contains(t, td.Mp, uint32(1))
	gotInfo := td.Mp[1][GenDbTblKey("source_db", "child")]
	require.Same(t, oldInfo, gotInfo)
	assert.Equal(t, uint64(9), gotInfo.SourceDbId)
	assert.Equal(t, uint64(9001), gotInfo.SourceTblId)
	assert.Equal(t, "CREATE TABLE child (old_id BIGINT PRIMARY KEY)", gotInfo.SourceCreateSql)
	assert.False(t, gotInfo.IdChanged)
	assert.NotContains(t, td.Mp[1], GenDbTblKey("source_db", "broken"))
}

func TestTableDetectorRegisterStartsScanAsync(t *testing.T) {
	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	td.scanTableFn = func(context.Context) error { return nil }
	defer td.Close()

	errCh := make(chan error, 1)
	registered := make(chan struct{})
	go func() {
		if !td.RegisterIfAbsent("async-task", 1, []string{"db"}, []string{"tbl"}, func(map[uint32]TblMap) error { return nil }) {
			errCh <- moerr.NewInternalErrorNoCtx("RegisterIfAbsent failed for async-task")
		}
		close(registered)
	}()

	select {
	case <-registered:
	case <-time.After(2 * time.Second):
		t.Fatalf("register blocked while starting scan loop")
	}

	select {
	case err := <-errCh:
		t.Fatalf("unexpected registration failure: %v", err)
	default:
	}

	td.mu.Lock()
	cancelSet := td.cancel != nil
	td.mu.Unlock()

	if !cancelSet {
		t.Fatalf("expected cancel function to be set after registration")
	}
}

func TestTableDetectorScanLoopSingleInstance(t *testing.T) {
	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectCDCScanTable("fast scan")
	require.NoError(t, err)
	defer func() {
		if rmFn != nil {
			_, _ = rmFn()
		}
	}()

	var scanCalls atomic.Int32
	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	td.scanTableFn = func(context.Context) error {
		scanCalls.Add(1)
		return nil
	}
	defer td.Close()

	if !td.RegisterIfAbsent("task-0", 1, []string{"db"}, []string{"tbl"}, func(map[uint32]TblMap) error { return nil }) {
		t.Fatalf("RegisterIfAbsent failed for first task")
	}

	waitUntil(t, func() bool { return scanCalls.Load() > 0 }, 500*time.Millisecond, "scan loop did not start")

	td.mu.Lock()
	firstLoop := td.loopDone
	td.mu.Unlock()
	require.NotNil(t, firstLoop)

	for i := 1; i < 5; i++ {
		id := fmt.Sprintf("task-%d", i)
		if !td.RegisterIfAbsent(id, uint32(i+1), []string{"db"}, []string{"tbl"}, func(map[uint32]TblMap) error { return nil }) {
			t.Fatalf("RegisterIfAbsent failed for %s", id)
		}
	}

	td.mu.Lock()
	currentLoop := td.loopDone
	td.mu.Unlock()
	require.Equal(t, firstLoop, currentLoop)
	td.Close()
	select {
	case <-firstLoop:
	default:
		t.Fatal("scan loop still running after Close")
	}
}

func TestTableDetectorProcessCallbackNoReentry(t *testing.T) {
	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	defer td.Close()

	block := make(chan struct{})
	release := make(chan struct{})
	var count atomic.Int32

	cb := func(map[uint32]TblMap) error {
		count.Add(1)
		select {
		case <-block:
		default:
			close(block)
		}
		<-release
		return nil
	}

	require.True(t, td.RegisterIfAbsent("task", 1, []string{"db"}, []string{"tbl"}, cb))
	tables := map[uint32]TblMap{
		1: {"db.tbl": {SourceDbName: "db", SourceTblName: "tbl"}},
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		td.processCallback(context.Background(), tables)
	}()

	<-block
	done := make(chan struct{})
	go func() {
		td.processCallback(context.Background(), tables)
		close(done)
	}()

	<-done
	if got := count.Load(); got != 1 {
		t.Fatalf("callback executed %d times", got)
	}

	close(release)
	wg.Wait()
}

func TestTableDetectorRegisterDuringCallback(t *testing.T) {
	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	defer td.Close()

	enter := make(chan struct{})
	release := make(chan struct{})
	var firstCount, secondCount atomic.Int32

	first := func(map[uint32]TblMap) error {
		firstCount.Add(1)
		select {
		case <-enter:
		default:
			close(enter)
		}
		<-release
		return nil
	}

	second := func(map[uint32]TblMap) error {
		secondCount.Add(1)
		return nil
	}

	require.True(t, td.RegisterIfAbsent("task-1", 1, []string{"db"}, []string{"tbl"}, first))

	tables := map[uint32]TblMap{
		1: {"db.tbl": {SourceDbName: "db", SourceTblName: "tbl"}},
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		td.processCallback(context.Background(), tables)
	}()

	<-enter
	regDone := make(chan struct{})
	go func() {
		did := td.RegisterIfAbsent("task-2", 1, []string{"db"}, []string{"tbl"}, second)
		if !did {
			panic("register failed")
		}
		close(regDone)
	}()

	<-regDone
	close(release)
	wg.Wait()

	// Next callback invocation should execute both callbacks.
	td.processCallback(context.Background(), tables)

	if firstCount.Load() != 2 {
		t.Fatalf("unexpected first count: %d", firstCount.Load())
	}
	if secondCount.Load() != 1 {
		t.Fatalf("unexpected second count: %d", secondCount.Load())
	}
}

func TestTableDetectorProcessCallbackErrorResetsState(t *testing.T) {
	d := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	defer d.Close()

	var count atomic.Int32
	cb := func(map[uint32]TblMap) error {
		count.Add(1)
		return moerr.NewInternalErrorNoCtx("boom")
	}

	require.True(t, d.RegisterIfAbsent("task", 1, []string{"db"}, []string{"tbl"}, cb))
	tables := map[uint32]TblMap{1: {"db.tbl": {SourceDbName: "db", SourceTblName: "tbl"}}}

	d.mu.Lock()
	d.lastMp = tables
	d.mu.Unlock()

	d.processCallback(context.Background(), tables)
	d.processCallback(context.Background(), tables)

	if count.Load() != 2 {
		t.Fatalf("callback count %d", count.Load())
	}
	if d.handling {
		t.Fatalf("handling flag not reset")
	}
	if d.lastMp == nil {
		t.Fatalf("lastMp should be retained on error")
	}
}

func TestTableDetectorProcessCallbackPanicHandled(t *testing.T) {
	d := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	defer d.Close()

	require.True(t, d.RegisterIfAbsent("task", 1, []string{"db"}, []string{"tbl"}, func(map[uint32]TblMap) error {
		panic("panic in callback")
	}))

	tables := map[uint32]TblMap{1: {"db.tbl": {SourceDbName: "db", SourceTblName: "tbl"}}}

	func() {
		defer func() { _ = recover() }()
		d.processCallback(context.Background(), tables)
	}()

	if d.handling {
		t.Fatalf("handling flag not reset after panic")
	}
}

func TestTableDetectorCloseWhileCallbackRunning(t *testing.T) {
	d := newTableDetector(nil)
	scanCtx := make(chan context.Context, 1)
	d.scanTableFn = func(ctx context.Context) error {
		select {
		case scanCtx <- ctx:
		default:
		}
		return nil
	}
	defer d.Close()

	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectCDCScanTable("fast scan")
	require.NoError(t, err)
	defer func() {
		if rmFn != nil {
			_, _ = rmFn()
		}
	}()

	block := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()

	require.True(t, d.RegisterIfAbsent("task", 1, []string{"db"}, []string{"tbl"}, func(map[uint32]TblMap) error {
		close(block)
		<-release
		return nil
	}))

	select {
	case <-block:
	case <-time.After(5 * time.Second):
		t.Fatal("callback did not start")
	}
	done := make(chan struct{})
	go func() { d.Close(); close(done) }()
	select {
	case ctx := <-scanCtx:
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("detector did not cancel scan")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("detector did not start scan")
	}
	select {
	case <-done:
		t.Fatal("detector closed before callback returned")
	case <-time.After(50 * time.Millisecond):
	}
	unblock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("detector did not drain callback")
	}
	require.False(t, d.handling)
}

func TestTableDetectorConcurrentRegisterUnregister(t *testing.T) {
	fault.Enable()
	defer fault.Disable()
	rmFn, err := objectio.InjectCDCScanTable("fast scan")
	require.NoError(t, err)
	defer func() {
		if rmFn != nil {
			_, _ = rmFn()
		}
	}()

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	td.scanTableFn = func(context.Context) error { return nil }
	defer td.Close()

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			id := fmt.Sprintf("task-%d", idx)
			if !td.RegisterIfAbsent(id, uint32(idx+1), []string{fmt.Sprintf("db%d", idx)}, []string{fmt.Sprintf("tbl%d", idx)}, func(map[uint32]TblMap) error { return nil }) {
				errCh <- moerr.NewInternalErrorNoCtx(fmt.Sprintf("register failed for %s", id))
				return
			}
			time.Sleep(time.Duration(idx%4) * 5 * time.Millisecond)
			td.UnRegister(id)
		}(i)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("concurrent register/unregister timed out")
	}

	close(errCh)
	for err := range errCh {
		t.Fatalf("unexpected error: %v", err)
	}

	waitUntil(t, func() bool {
		td.mu.Lock()
		defer td.mu.Unlock()
		return len(td.Callbacks) == 0 &&
			len(td.SubscribedAccountIds) == 0 &&
			len(td.SubscribedDbNames) == 0 &&
			len(td.SubscribedTableNames) == 0
	}, 500*time.Millisecond, "callbacks or subscriptions not cleaned up")

	td.Close()
	require.False(t, td.RegisterIfAbsent("late", 1, nil, nil, nil))
}

func waitUntil(t *testing.T, cond func() bool, timeout time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for condition: %s", msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTableDetectorConcurrentRegister(t *testing.T) {
	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cleanupPeriod:        time.Second,
		cleanupWarn:          time.Second,
		nowFn:                time.Now,
	}
	td.scanTableFn = func(context.Context) error { return nil }
	defer td.Close()

	const concurrency = 8
	var wg sync.WaitGroup
	wg.Add(concurrency)
	errCh := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		go func(idx int) {
			defer wg.Done()
			taskID := fmt.Sprintf("task-%d", idx)
			db := fmt.Sprintf("db%d", idx)
			table := fmt.Sprintf("tbl%d", idx)
			if !td.RegisterIfAbsent(taskID, uint32(idx+1), []string{db}, []string{table}, func(map[uint32]TblMap) error {
				return nil
			}) {
				errCh <- moerr.NewInternalErrorNoCtx(fmt.Sprintf("duplicate registration for %s", taskID))
			}
		}(i)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("concurrent register blocked")
	}

	close(errCh)
	for err := range errCh {
		t.Fatalf("unexpected duplicate: %v", err)
	}

	td.mu.Lock()
	defer td.mu.Unlock()
	if len(td.Callbacks) != concurrency {
		t.Fatalf("expected %d callbacks, got %d", concurrency, len(td.Callbacks))
	}
}

func Test_CollectTableInfoSQL(t *testing.T) {
	var builder cdcSQLBuilder
	sql := builder.CollectTableInfoSQL("1,2,3", "*", "*")
	_, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	sql = strings.ToUpper(sql)
	t.Log(sql)
	expected := "SELECT  TBL.REL_ID,  TBL.RELNAME,  TBL.RELDATABASE_ID,  " +
		"TBL.RELDATABASE,  TBL.REL_CREATESQL,  TBL.ACCOUNT_ID,  TBL.`CONSTRAINT` " +
		"FROM `MO_CATALOG`.`MO_TABLES` TBL " +
		"WHERE  TBL.ACCOUNT_ID IN (1,2,3)  AND TBL.RELKIND = 'R'  " +
		"AND TBL.RELDATABASE NOT IN ('INFORMATION_SCHEMA','MO_CATALOG','MO_DEBUG','MO_TASK','MYSQL','SYSTEM','SYSTEM_METRICS')"
	assert.Equal(t, expected, sql)

	sql = builder.CollectTableInfoSQL("0", "'source_db'", "'orders'")
	_, err = parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	expected = "SELECT  TBL.REL_ID,  TBL.RELNAME,  TBL.RELDATABASE_ID,  TBL.RELDATABASE,  TBL.REL_CREATESQL,  TBL.ACCOUNT_ID,  TBL.`CONSTRAINT` FROM `MO_CATALOG`.`MO_TABLES` TBL WHERE  TBL.ACCOUNT_ID IN (0)  AND TBL.RELDATABASE IN ('SOURCE_DB')  AND TBL.RELNAME IN ('ORDERS')  AND TBL.RELKIND = 'R'  AND TBL.RELDATABASE NOT IN ('INFORMATION_SCHEMA','MO_CATALOG','MO_DEBUG','MO_TASK','MYSQL','SYSTEM','SYSTEM_METRICS')"
	assert.Equal(t, strings.ToUpper(expected), strings.ToUpper(sql))
}

func TestScanAndProcess(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 nil,
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()

	tables := map[uint32]TblMap{
		1: {
			"db1.tbl1": &DbTableInfo{
				SourceDbId:      1,
				SourceDbName:    "db1",
				SourceTblId:     1001,
				SourceTblName:   "tbl1",
				SourceCreateSql: "create table tbl1 (a int)",
				IdChanged:       false,
			},
		},
	}
	scanCount := 0
	td.scanTableFn = func(context.Context) error {
		td.mu.Lock()
		if scanCount%5 == 0 {
			td.lastMp = tables
		} else {
			td.lastMp = nil
		}
		td.mu.Unlock()
		scanCount++
		return nil
	}

	fault.Enable()
	objectio.SimpleInject(objectio.FJ_CDCScanTableErr)
	rm, _ := objectio.InjectCDCScanTable("fast scan")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	defer func() { cancel(); <-done }()
	go func() { defer close(done); td.scanTableLoop(ctx) }()
	time.Sleep(200 * time.Millisecond)
	defer rm()
	fault.Disable()
}

func TestProcessCallBack(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 nil,
		lastMp:               make(map[uint32]TblMap),
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()

	tables := map[uint32]TblMap{
		1: {
			"db1.tbl1": &DbTableInfo{
				SourceDbId:      1,
				SourceDbName:    "db1",
				SourceTblId:     1001,
				SourceTblName:   "tbl1",
				SourceCreateSql: "create table tbl1 (a int)",
				IdChanged:       false,
			},
		},
	}
	assert.True(t, td.RegisterIfAbsent("id1", 1, []string{"db1"}, []string{"tbl1"}, func(mp map[uint32]TblMap) error { return moerr.NewInternalErrorNoCtx("ERR") }))
	assert.Equal(t, 1, len(td.Callbacks))
	td.mu.Lock()
	td.lastMp = tables
	td.mu.Unlock()

	td.processCallback(context.Background(), tables)

	td.mu.Lock()
	defer td.mu.Unlock()

	assert.False(t, td.handling, "handling should be reset to false")

	assert.NotNil(t, td.lastMp, "lastMp should not be cleared on error")
	assert.Equal(t, tables, td.lastMp, "lastMp should remain unchanged")
}

func TestTableDetectorCleanupWatermarks(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockExec := mock_executor.NewMockSQLExecutor(ctrl)
	td := newTableDetector(
		mockExec,
		WithTableDetectorCleanupWarnThreshold(time.Millisecond),
	)
	defer td.Close()

	td.SubscribedAccountIds[1] = []string{"task1"}

	mockExec.EXPECT().
		Exec(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
			assert.Contains(t, sql, "DELETE w FROM")
			assert.Contains(t, sql, "account_id")
			return executor.Result{AffectedRows: 5}, nil
		}).
		Times(1)

	td.cleanupOrphanWatermarks(context.Background())
}

func TestTableDetectorCleanupWatermarksNoAccounts(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockExec := mock_executor.NewMockSQLExecutor(ctrl)
	td := newTableDetector(
		mockExec,
		WithTableDetectorCleanupPeriod(time.Hour),
	)
	defer td.Close()

	mockExec.EXPECT().
		Exec(gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
			assert.Contains(t, sql, "DELETE w FROM")
			assert.NotContains(t, sql, "WHERE w.account_id IN")
			return executor.Result{AffectedRows: 0}, nil
		}).
		Times(1)

	td.cleanupOrphanWatermarks(context.Background())
}

func TestTableScanner_UpdateTableInfo(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	defer proc.Free()

	bat1 := batch.New([]string{"tblId", "tblName", "dbId", "dbName", "createSql", "accountId", "constraint"})
	bat1.Vecs[0] = testutil.MakeUint64Vector([]uint64{1001}, nil, proc.Mp())
	bat1.Vecs[1] = testutil.MakeVarcharVector([]string{"tbl1"}, nil, proc.Mp())
	bat1.Vecs[2] = testutil.MakeUint64Vector([]uint64{1}, nil, proc.Mp())
	bat1.Vecs[3] = testutil.MakeVarcharVector([]string{"db1"}, nil, proc.Mp())
	bat1.Vecs[4] = testutil.MakeVarcharVector([]string{"create table tbl1 (a int)"}, nil, proc.Mp())
	bat1.Vecs[5] = testutil.MakeUint32Vector([]uint32{1}, nil, proc.Mp())
	bat1.Vecs[6] = testutil.MakeVarcharVector([]string{""}, nil, proc.Mp())
	bat1.SetRowCount(1)
	res1 := executor.Result{
		Mp:      proc.Mp(),
		Batches: []*batch.Batch{bat1},
	}

	bat2 := batch.New([]string{"tblId", "tblName", "dbId", "dbName", "createSql", "accountId", "constraint"})
	bat2.Vecs[0] = testutil.MakeUint64Vector([]uint64{1002}, nil, proc.Mp())
	bat2.Vecs[1] = testutil.MakeVarcharVector([]string{"tbl1"}, nil, proc.Mp())
	bat2.Vecs[2] = testutil.MakeUint64Vector([]uint64{1}, nil, proc.Mp())
	bat2.Vecs[3] = testutil.MakeVarcharVector([]string{"db1"}, nil, proc.Mp())
	bat2.Vecs[4] = testutil.MakeVarcharVector([]string{"create table tbl1 (a int)"}, nil, proc.Mp())
	bat2.Vecs[5] = testutil.MakeUint32Vector([]uint32{1}, nil, proc.Mp())
	bat2.Vecs[6] = testutil.MakeVarcharVector([]string{""}, nil, proc.Mp())
	bat2.SetRowCount(1)
	res2 := executor.Result{
		Mp:      proc.Mp(),
		Batches: []*batch.Batch{bat2},
	}

	mockSqlExecutor := mock_executor.NewMockSQLExecutor(ctrl)

	mockSqlExecutor.EXPECT().Exec(
		gomock.Any(),
		CDCSQLBuilder.CollectTableInfoSQL("1", "'db1'", "'tbl1'"),
		gomock.Any(),
	).Return(res1, nil)

	mockSqlExecutor.EXPECT().Exec(
		gomock.Any(),
		CDCSQLBuilder.CollectTableInfoSQL("1", "'db1'", "'tbl1'"),
		gomock.Any(),
	).Return(res2, nil)

	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		exec:                 mockSqlExecutor,
		cdcStateManager:      NewCDCStateManager(),
		cleanupPeriod:        time.Hour,
		cleanupWarn:          DefaultCleanupWarnThreshold,
	}
	defer td.Close()
	assert.True(t, td.RegisterIfAbsent("test-task", 1, []string{"db1"}, []string{"tbl1"}, func(mp map[uint32]TblMap) error {
		return nil
	}))

	err := td.scanTable(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, 1, len(td.Mp))

	accountMap, ok := td.Mp[1]
	assert.True(t, ok)

	tblInfo, ok := accountMap["db1.tbl1"]
	assert.True(t, ok)
	assert.Equal(t, uint64(1001), tblInfo.SourceTblId)
	require.Same(t, td.cdcStateManager, tblInfo.Clone().runnerState)
	assert.False(t, tblInfo.IdChanged)

	err = td.scanTable(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, 1, len(td.Mp))

	accountMap = td.Mp[1]
	tblInfo = accountMap["db1.tbl1"]
	assert.Equal(t, uint64(1002), tblInfo.SourceTblId)
	// The detector reports facts; the executor compares them with the checkpoint.
	assert.False(t, tblInfo.IdChanged)
}

func TestTableScanner_PrintActiveRunners(t *testing.T) {
	cdcStateManager := NewCDCStateManager()
	tableInfo := &DbTableInfo{
		SourceDbId:      1,
		SourceDbName:    "db1",
		SourceTblId:     1001,
		SourceTblName:   "tbl1",
		SourceCreateSql: "create table tbl1 (a int)",
		IdChanged:       false,
	}
	cdcStateManager.AddActiveRunner(tableInfo)
	cdcStateManager.PrintActiveRunners(0)
	cdcStateManager.UpdateActiveRunner(tableInfo, types.BuildTS(1, 1), types.BuildTS(2, 2), true)
	cdcStateManager.PrintActiveRunners(0)
	cdcStateManager.UpdateActiveRunner(tableInfo, types.BuildTS(1, 1), types.BuildTS(2, 2), false)
	cdcStateManager.PrintActiveRunners(0)
	assert.Equal(t, 1, len(cdcStateManager.activeRunners))
}

func TestTableScanner_PrintActiveRunners_NilReceiver(t *testing.T) {
	var cdcStateManager *CDCStateManager
	assert.NotPanics(t, func() {
		cdcStateManager.PrintActiveRunners(0)
	})
}

func TestTableDetectorCloseDrainsCleanup(t *testing.T) {
	exec := mock_executor.NewMockSQLExecutor(gomock.NewController(t))
	d := newTableDetector(exec, WithTableDetectorCleanupPeriod(time.Millisecond))
	entered, rollingBack, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var finishRollback sync.Once
	defer finishRollback.Do(func() { close(release) })
	exec.EXPECT().Exec(gomock.Any(), CDCSQLBuilder.DeleteOrphanWatermarkSQL(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ string, _ executor.Options) (executor.Result, error) {
			close(entered)
			<-ctx.Done()
			close(rollingBack)
			<-release
			return executor.Result{}, ctx.Err()
		})
	require.True(t, d.RegisterIfAbsent("task", 1, nil, nil, nil))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup did not start")
	}
	d.UnRegister("task")
	done := make(chan struct{})
	go func() { d.Close(); close(done) }()
	select {
	case <-rollingBack:
	case <-time.After(time.Second):
		t.Fatal("cleanup was not canceled")
	}
	select {
	case <-done:
		t.Fatal("detector closed before cleanup returned from rollback")
	case <-time.After(50 * time.Millisecond):
	}
	finishRollback.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("close did not finish after rollback")
	}
}

func TestTableDetectorRegisterRacingClose(t *testing.T) {
	for range 50 {
		d := newTableDetector(nil)
		start, registered := make(chan struct{}), make(chan bool, 1)
		go func() {
			<-start
			registered <- d.RegisterIfAbsent("task", 1, nil, nil, func(map[uint32]TblMap) error { return nil })
		}()
		close(start)
		d.Close()
		if <-registered {
			select {
			case <-d.loopDone:
			default:
				t.Fatal("close missed a concurrently registered loop")
			}
		}
		require.False(t, d.RegisterIfAbsent("late", 1, nil, nil, nil))
	}
}
