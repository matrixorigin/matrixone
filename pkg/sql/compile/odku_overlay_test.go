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

package compile

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/odkuoverlay"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type testOdkuOverlayRel struct {
	engine.Relation
	def *plan.TableDef
}

func (r *testOdkuOverlayRel) GetTableDef(context.Context) *plan.TableDef {
	return r.def
}

type testOdkuOverlayEngine struct {
	engine.Engine
	frontier     timestamp.Timestamp
	barrierCalls int
	versions     map[uint64]uint32
	missing      map[uint64]bool
}

func (e *testOdkuOverlayEngine) AcquireLogtailReadBarrier(context.Context) (timestamp.Timestamp, error) {
	e.barrierCalls++
	return e.frontier, nil
}

func (e *testOdkuOverlayEngine) GetRelationById(
	ctx context.Context,
	_ client.TxnOperator,
	tableId uint64,
) (string, string, engine.Relation, error) {
	if e.missing[tableId] {
		return "", "", nil, moerr.NewNoSuchTable(ctx, "db", "missing")
	}
	v := e.versions[tableId]
	return "db", "t", &testOdkuOverlayRel{def: &plan.TableDef{TblId: tableId, Version: v}}, nil
}

func TestLockOdkuOverlayTablesRealLockServiceAndColdStartDDL(t *testing.T) {
	moruntime.RunTest("", func(rt moruntime.Runtime) {
		moruntime.SetupServiceBasedRuntime("s1", rt)
		lockservice.RunLockServicesForTest(
			zapcore.DebugLevel,
			[]string{"s1"},
			time.Second,
			func(_ lockservice.LockTableAllocator, services []lockservice.LockService) {
				rt.SetGlobalVariables(moruntime.LockService, services[0])
				rt.SetGlobalVariables(moruntime.MOProtocolVersion, int64(defines.MORPCVersion39))

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				sender, err := rpc.NewSender(rpc.Config{}, rt)
				require.NoError(t, err)

				txnClient := client.NewTxnClient(
					"s1",
					sender,
					client.WithLockService(services[0]),
					client.WithTimestampWaiter(advancingLoadTimestampWaiter{}),
				)
				txnClient.Resume()
				defer func() { require.NoError(t, txnClient.Close()) }()

				newProcAndTxn := func(iso txn.TxnIsolation) (*process.Process, client.TxnOperator) {
					t.Helper()
					txnOp, tErr := txnClient.New(
						ctx,
						timestamp.Timestamp{},
						client.WithTxnMode(txn.TxnMode_Pessimistic),
						client.WithTxnIsolation(iso),
						client.WithBeginAutoCommit(false, true),
						client.WithTxnLockWaitTimeout(5*time.Second),
					)
					require.NoError(t, tErr)
					proc := process.NewTopProcess(
						ctx,
						mpool.MustNewZero(),
						txnClient,
						txnOp,
						nil,
						services[0],
						nil,
						nil,
						nil,
						nil,
						nil,
					)
					return proc, txnOp
				}

				intPK := plan.Type{Id: int32(types.T_int64), Width: 64}
				varPK := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}

				// 1. RC: locks both base (10) and UK (20) exclusively, acquires logtail barrier,
				// advances SnapshotTS past frontier, and blocks concurrent point writer on UK table.
				t.Run("rc_locks_barrier_and_blocks_writer", func(t *testing.T) {
					proc, txnOp := newProcAndTxn(txn.TxnIsolation_RC)
					rolledBack := false
					defer func() {
						if !rolledBack {
							require.NoError(t, txnOp.Rollback(ctx))
						}
					}()

					eng := &testOdkuOverlayEngine{
						frontier: timestamp.Timestamp{PhysicalTime: 50},
						versions: map[uint64]uint32{10: 1, 20: 2},
					}
					c := &Compile{
						proc: proc,
						e:    eng,
						// Unsorted on purpose; lockOdkuOverlayTables must sort ascending.
						odkuOverlayLockTargets: []odkuOverlayLockTarget{
							{tableID: 20, pkType: varPK, expectedVersion: 2},
							{tableID: 10, pkType: intPK, expectedVersion: 1},
						},
					}
					require.NoError(t, c.lockOdkuOverlayTables())
					require.True(t, txnOp.HasLockTable(10))
					require.True(t, txnOp.HasLockTable(20))
					require.Equal(t, 1, eng.barrierCalls)
					require.True(t, txnOp.Txn().SnapshotTS.Greater(eng.frontier))

					fullRange, pointKey := loadHiddenLockRows(t)
					writerTxn := []byte("odku-uk-writer")
					writerDone := make(chan error, 1)
					go func() {
						_, lErr := services[0].Lock(ctx, 20, [][]byte{pointKey}, writerTxn, lockpb.LockOptions{
							Granularity:     lockpb.Granularity_Row,
							Mode:            lockpb.LockMode_Exclusive,
							Policy:          lockpb.WaitPolicy_Wait,
							LockWaitTimeout: 5,
						})
						writerDone <- lErr
					}()
					require.NoError(t, lockservice.WaitWaiters(services[0], 0, 20, fullRange[0], 1))

					require.NoError(t, txnOp.Rollback(ctx))
					rolledBack = true
					select {
					case lErr := <-writerDone:
						require.NoError(t, lErr)
					case <-ctx.Done():
						t.Fatal("writer did not wake after rollback")
					}
					require.NoError(t, services[0].Unlock(ctx, writerTxn, timestamp.Timestamp{}))
				})

				// 2. RC cold-start DDL mismatch -> ErrTxnNeedRetryWithDefChanged.
				t.Run("rc_ddl_version_mismatch_retries", func(t *testing.T) {
					proc, txnOp := newProcAndTxn(txn.TxnIsolation_RC)
					defer func() { require.NoError(t, txnOp.Rollback(ctx)) }()

					eng := &testOdkuOverlayEngine{
						frontier: timestamp.Timestamp{PhysicalTime: 60},
						versions: map[uint64]uint32{10: 1, 20: 99},
					}
					c := &Compile{
						proc: proc,
						e:    eng,
						odkuOverlayLockTargets: []odkuOverlayLockTarget{
							{tableID: 10, pkType: intPK, expectedVersion: 1},
							{tableID: 20, pkType: varPK, expectedVersion: 2},
						},
					}
					err := c.lockOdkuOverlayTables()
					require.Error(t, err)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged), "got: %v", err)
				})

				// 3. SI cold-start DDL mismatch (or dropped index table) -> ErrTxnWWConflict (no RC barrier).
				t.Run("si_ddl_version_mismatch_ww_conflict", func(t *testing.T) {
					proc, txnOp := newProcAndTxn(txn.TxnIsolation_SI)
					defer func() { require.NoError(t, txnOp.Rollback(ctx)) }()

					eng := &testOdkuOverlayEngine{
						frontier: timestamp.Timestamp{PhysicalTime: 70},
						versions: map[uint64]uint32{10: 1},
						missing:  map[uint64]bool{20: true},
					}
					c := &Compile{
						proc: proc,
						e:    eng,
						odkuOverlayLockTargets: []odkuOverlayLockTarget{
							{tableID: 10, pkType: intPK, expectedVersion: 1},
							{tableID: 20, pkType: varPK, expectedVersion: 2},
						},
					}
					err := c.lockOdkuOverlayTables()
					require.Error(t, err)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnWWConflict), "got: %v", err)
					require.Equal(t, 0, eng.barrierCalls, "SI must not advance snapshot via RC logtail barrier")
				})

				// 4. Unsupported PK type for table lock -> explicit NotSupported.
				t.Run("unsupported_pk_type_rejected", func(t *testing.T) {
					proc, txnOp := newProcAndTxn(txn.TxnIsolation_RC)
					defer func() { require.NoError(t, txnOp.Rollback(ctx)) }()

					c := &Compile{
						proc: proc,
						e:    &testOdkuOverlayEngine{},
						odkuOverlayLockTargets: []odkuOverlayLockTarget{
							{tableID: 10, pkType: plan.Type{Id: int32(types.T_json)}, expectedVersion: 1},
						},
					}
					err := c.lockOdkuOverlayTables()
					require.Error(t, err)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
				})
			},
			nil,
		)
	})
}

func TestRemoterunRejectsOdkuOverlay(t *testing.T) {
	op := odkuoverlay.NewArgument()
	_, _, err := convertToPipelineInstruction(op, nil, nil, 0)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
	require.Contains(t, err.Error(), "coordinator")
}
