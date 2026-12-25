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

package lockop

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	mock_lock "github.com/matrixorigin/matrixone/pkg/frontend/test/mock_lock"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestNoWaitSetsFastFailExactRowsAndBypassLocalProxy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mode     lock.LockMode
		forShare bool
	}{
		{"for-update-nowait", lock.LockMode_Exclusive, false},
		{"for-share-nowait", lock.LockMode_Shared, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockOpTest(t, func(proc *process.Process) {
				recorder := &sharedRequestRecorder{LockService: proc.GetLockService()}
				proc.Base.LockService = recorder
				defer func() { require.NoError(t, proc.GetTxnOperator().Rollback(proc.Ctx)) }()

				bat := batch.NewWithSize(1)
				defer bat.Clean(proc.Mp())
				bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
				bat.SetRowCount(2)

				src := NewArgument()
				defer src.Release()
				src.NoWait = true
				src.AddLockTargetWithMode(31, nil, tc.mode, 0, types.T_int32.ToType(), -1, -1, nil, false)
				src.RequireExactRows(31)
				if tc.forShare {
					src.MarkForShare(0)
				}

				arg := NewArgumentByEngine(nil)
				defer arg.Release()
				defer arg.Free(proc, false, nil)
				arg.CopyTargetsFrom(src)
				require.True(t, arg.NoWait)
				resetChildren(arg, bat)
				require.NoError(t, arg.Prepare(proc))
				arg.ctr.hasNewVersionInRange = testFunc

				res, err := vm.Exec(arg, proc)
				require.NoError(t, err)
				require.NotNil(t, res.Batch)
				require.Equal(t, 2, res.Batch.RowCount())

				eof, err := vm.Exec(arg, proc)
				require.NoError(t, err)
				require.Nil(t, eof.Batch)

				require.Len(t, recorder.options, 1)
				require.Equal(t, lock.WaitPolicy_FastFail, recorder.options[0].Policy)
				require.Equal(t, tc.mode, recorder.options[0].Mode)
				require.True(t, recorder.options[0].ExactRows)
				require.True(t, recorder.options[0].BypassLocalProxy)
			})
		})
	}
}

func TestNoWaitMultiBatchAtomicNoPartialGrantAndSuccess(t *testing.T) {
	const tableID = uint64(32)
	encodeInt32 := func(v int32) []byte {
		p := types.NewPacker()
		defer p.Close()
		p.EncodeInt32(v)
		return append([]byte(nil), p.Bytes()...)
	}

	t.Run("ConflictAcrossTwoBatchesLeaksZeroLocks", func(t *testing.T) {
		runLockOpTest(t, func(proc *process.Process) {
			defer func() { require.NoError(t, proc.GetTxnOperator().Rollback(proc.Ctx)) }()

			owner := []byte("holder-owner")
			_, err := proc.GetLockService().Lock(proc.Ctx, tableID, [][]byte{encodeInt32(2)}, owner, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				ExactRows:   true,
			})
			require.NoError(t, err)
			defer func() { require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, owner, timestamp.Timestamp{})) }()

			bat1 := batch.NewWithSize(1)
			bat1.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
			bat1.SetRowCount(1)
			defer bat1.Clean(proc.Mp())

			bat2 := batch.NewWithSize(1)
			bat2.Vecs[0] = testutil.MakeInt32Vector([]int32{2}, nil, proc.Mp())
			bat2.SetRowCount(1)
			defer bat2.Clean(proc.Mp())

			arg := NewArgumentByEngine(nil)
			defer arg.Release()
			defer arg.Free(proc, false, nil)
			arg.NoWait = true
			arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
			arg.RequireExactRows(tableID)
			arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1, bat2}))
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			res, err := vm.Exec(arg, proc)
			require.Nil(t, res.Batch)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNowait), "got: %v", err)

			// Third transaction must acquire row 1 immediately -> zero leaked partial grant from bat1.
			other := []byte("probe-row1")
			_, err = proc.GetLockService().Lock(proc.Ctx, tableID, [][]byte{encodeInt32(1)}, other, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				Policy:      lock.WaitPolicy_FastFail,
				ExactRows:   true,
			})
			require.NoError(t, err)
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, other, timestamp.Timestamp{}))
		})
	})

	t.Run("MultiBatchSuccessAndRefreshTSDistribution", func(t *testing.T) {
		runLockOpTest(t, func(proc *process.Process) {
			defer func() { require.NoError(t, proc.GetTxnOperator().Rollback(proc.Ctx)) }()

			bat1 := batch.NewWithSize(2)
			bat1.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
			bat1.Vecs[1] = vector.NewVec(types.T_TS.ToType())
			bat1.SetRowCount(2)
			defer bat1.Clean(proc.Mp())

			bat2 := batch.NewWithSize(2)
			bat2.Vecs[0] = testutil.MakeInt32Vector([]int32{3}, nil, proc.Mp())
			bat2.Vecs[1] = vector.NewVec(types.T_TS.ToType())
			bat2.SetRowCount(1)
			defer bat2.Clean(proc.Mp())

			arg := NewArgumentByEngine(nil)
			defer arg.Release()
			defer arg.Free(proc, false, nil)
			arg.NoWait = true
			arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, 1, nil, false)
			arg.RequireExactRows(tableID)
			arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1, bat2}))
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			r1, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.NotNil(t, r1.Batch)
			require.Equal(t, []int32{1, 2}, vector.MustFixedColWithTypeCheck[int32](r1.Batch.GetVector(0)))
			require.Equal(t, 2, r1.Batch.GetVector(1).Length())

			r2, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.NotNil(t, r2.Batch)
			require.Equal(t, []int32{3}, vector.MustFixedColWithTypeCheck[int32](r2.Batch.GetVector(0)))
			require.Equal(t, 1, r2.Batch.GetVector(1).Length())

			eof, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.Nil(t, eof.Batch)
		}, client.WithEnableRefreshExpression())
	})

	t.Run("EarlyResetFreesRemainingBufferedBatches", func(t *testing.T) {
		runLockOpTest(t, func(proc *process.Process) {
			defer func() { require.NoError(t, proc.GetTxnOperator().Rollback(proc.Ctx)) }()

			bat1 := batch.NewWithSize(1)
			bat1.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
			bat1.SetRowCount(1)
			defer bat1.Clean(proc.Mp())

			bat2 := batch.NewWithSize(1)
			bat2.Vecs[0] = testutil.MakeInt32Vector([]int32{2}, nil, proc.Mp())
			bat2.SetRowCount(1)
			defer bat2.Clean(proc.Mp())

			arg := NewArgumentByEngine(nil)
			defer arg.Release()
			defer arg.Free(proc, false, nil)
			arg.NoWait = true
			arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
			arg.RequireExactRows(tableID)
			arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1, bat2}))
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			r1, err := vm.Exec(arg, proc)
			require.NoError(t, err)
			require.NotNil(t, r1.Batch)
			arg.Reset(proc, false, nil)
			require.Nil(t, arg.ctr.noWaitOutput)
			require.Nil(t, arg.ctr.noWaitBatches)
		})
	})

	t.Run("RejectsRowsExceedingMaxLockRowCountBeforeAnyGrant", func(t *testing.T) {
		runLockOpTest(t, func(proc *process.Process) {
			defer func() { require.NoError(t, proc.GetTxnOperator().Rollback(proc.Ctx)) }()

			// Earlier lock held by the same txn on row 0 must survive rejected NOWAIT statements.
			_, err := proc.GetLockService().Lock(proc.Ctx, tableID, [][]byte{encodeInt32(0)}, proc.GetTxnOperator().Txn().ID, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				ExactRows:   true,
			})
			require.NoError(t, err)

			// Another txn holds row 2 and row 3.
			owner := []byte("other-holder")
			_, err = proc.GetLockService().Lock(proc.Ctx, tableID, [][]byte{encodeInt32(2), encodeInt32(3)}, owner, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				ExactRows:   true,
			})
			require.NoError(t, err)
			defer func() { require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, owner, timestamp.Timestamp{})) }()

			recorder := &boundedConfigLockService{
				LockService:     proc.GetLockService(),
				maxLockRowCount: 1,
			}
			proc.Base.LockService = recorder

			mkBat := func(vals ...int32) *batch.Batch {
				b := batch.NewWithSize(1)
				b.Vecs[0] = testutil.MakeInt32Vector(vals, nil, proc.Mp())
				b.SetRowCount(len(vals))
				return b
			}
			b1 := mkBat(1)
			bEmpty := mkBat()
			b2 := mkBat(2)
			b123 := mkBat(1, 2, 3)
			defer b1.Clean(proc.Mp())
			defer bEmpty.Clean(proc.Mp())
			defer b2.Clean(proc.Mp())
			defer b123.Clean(proc.Mp())

			// Case 1: multi-batch [1], empty, [2] with MaxLockRowCount=1 must reject before acquiring row 1.
			arg := NewArgumentByEngine(nil)
			defer arg.Release()
			defer arg.Free(proc, false, nil)
			arg.NoWait = true
			arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
			arg.RequireExactRows(tableID)
			arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{b1, bEmpty, b2}))
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			res, err := vm.Exec(arg, proc)
			require.Nil(t, res.Batch)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
			require.Empty(t, recorder.rowCounts, "must fail before issuing any lock request")

			// Probe row 1 from a third txn: must succeed immediately (zero leaked grant).
			probe := []byte("third-txn-probe")
			_, err = recorder.LockService.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(1)}, probe, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				Policy:      lock.WaitPolicy_FastFail,
				ExactRows:   true,
			})
			require.NoError(t, err)
			require.NoError(t, recorder.LockService.Unlock(proc.Ctx, probe, timestamp.Timestamp{}))

			// Case 2: single oversized batch [1, 2, 3] with MaxLockRowCount=2 must reject before acquiring 1 or 2.
			recorder.maxLockRowCount = 2
			arg.Reset(proc, false, nil)
			arg.SetChildren([]vm.Operator{colexec.NewMockOperator().WithBatchs([]*batch.Batch{b123})})
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			res, err = vm.Exec(arg, proc)
			require.Nil(t, res.Batch)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
			require.Empty(t, recorder.rowCounts, "must fail before issuing any lock request")

			// Probe row 1 again and verify earlier row 0 is still held by proc's txn.
			_, err = recorder.LockService.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(1)}, probe, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				Policy:      lock.WaitPolicy_FastFail,
				ExactRows:   true,
			})
			require.NoError(t, err)
			require.NoError(t, recorder.LockService.Unlock(proc.Ctx, probe, timestamp.Timestamp{}))

			_, err = recorder.LockService.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(0)}, probe, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				Policy:      lock.WaitPolicy_FastFail,
				ExactRows:   true,
			})
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "earlier lock on row 0 must remain held, got: %v", err)

			// Case 3: direct doLock with keys > maxCountPerLock must reject without chunking.
			parker := types.NewPacker()
			defer parker.Close()
			dOpts := DefaultLockOptions(parker).
				WithLockMode(lock.LockMode_Exclusive).
				WithFetchLockRowsFunc(GetFetchRowsFunc(types.T_int32.ToType())).
				WithMaxBytesPerLock(2)
			dOpts.noWait = true
			dOpts.requireExactRows = true
			_, _, _, err = doLock(proc.Ctx, nil, nil, nil, tableID, proc, b123, 0, types.T_int32.ToType(), -1, dOpts)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
			require.Empty(t, recorder.rowCounts)
		})
	})

	t.Run("PropagatesChildErrorAndSnapshotRetryError", func(t *testing.T) {
		tw := client.NewTimestampWaiter(runtime.GetLogger(""))
		defer tw.Close()
		baseNS := time.Now().UTC().UnixNano() + int64(time.Minute)
		tw.NotifyLatestCommitTS(timestamp.Timestamp{PhysicalTime: baseNS})
		runLockOpTest(t, func(proc *process.Process) {
			origOp := proc.GetTxnOperator()
			defer func() { require.NoError(t, origOp.Rollback(proc.Ctx)) }()

			wantErr := moerr.NewInternalError(proc.Ctx, "child scan failed")
			arg := NewArgumentByEngine(nil)
			defer arg.Release()
			defer arg.Free(proc, false, nil)
			arg.NoWait = true
			arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
			arg.RequireExactRows(tableID)
			arg.AppendChild(&errMockOperator{MockOperator: *colexec.NewMockOperator(), err: wantErr})
			require.NoError(t, arg.Prepare(proc))
			_, err := vm.Exec(arg, proc)
			require.ErrorIs(t, err, wantErr)

			// Advance tableCommittedAt past SnapshotTS so RC lock read invokes
			// hasNewVersionInRange and surfaces ErrTxnNeedRetry without publishing rows.
			rcOp, err := proc.Base.TxnClient.New(proc.Ctx, timestamp.Timestamp{}, client.WithTxnIsolation(txn.TxnIsolation_RC))
			require.NoError(t, err)
			defer func() { require.NoError(t, rcOp.Rollback(proc.Ctx)) }()
			proc.Base.TxnOperator = rcOp

			other := []byte("prior-committer")
			_, err = proc.GetLockService().Lock(proc.Ctx, tableID, [][]byte{encodeInt32(10)}, other, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				ExactRows:   true,
			})
			require.NoError(t, err)
			commitTS := timestamp.Timestamp{PhysicalTime: baseNS + int64(time.Second)}
			tw.NotifyLatestCommitTS(timestamp.Timestamp{PhysicalTime: baseNS + int64(2*time.Second)})
			require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, other, commitTS))

			bat := batch.NewWithSize(1)
			bat.Vecs[0] = testutil.MakeInt32Vector([]int32{10}, nil, proc.Mp())
			bat.SetRowCount(1)
			defer bat.Clean(proc.Mp())

			arg.Reset(proc, false, nil)
			arg.SetChildren([]vm.Operator{colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})})
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = func(
				_ *process.Process, _ engine.Relation, _ process.Analyzer, _ uint64,
				_ engine.Engine, _ *batch.Batch, _ int32, _ int32, _, to timestamp.Timestamp,
			) (bool, error) {
				tw.NotifyLatestCommitTS(to.Next())
				return true, nil
			}
			res, err := vm.Exec(arg, proc)
			require.Nil(t, res.Batch)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "got: %v", err)
		}, client.WithTimestampWaiter(tw))
	})

	// Explicit RC snapshot-refresh contract (aligned with upstream/main c7bd2e7c1d):
	// After a competing session commits a newer row version so round 1 grants
	// row 10 and triggers ErrTxnNeedRetry, and round 2 fails with 3572
	// (ErrLockNowait) or row-count overflow (ErrNotSupported):
	//  - round-2 uncontested candidate keys are NOT partially granted,
	//  - prior statement locks AND round-1's attempt grant remain
	//    transaction-owned while the explicit transaction stays open, and
	//  - both are cleanly released when the transaction ends (Rollback or Commit).
	t.Run("RCRetryRetainsRound1GrantUntilTxnEnd", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mode   string
			commit bool
		}{
			{name: "round2-conflict-3572-rollback", mode: "round2-conflict-3572", commit: false},
			{name: "round2-conflict-3572-commit", mode: "round2-conflict-3572", commit: true},
			{name: "round2-overflow-notsupported-rollback", mode: "round2-overflow-notsupported", commit: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tw := client.NewTimestampWaiter(runtime.GetLogger(""))
				defer tw.Close()
				baseNS := time.Now().UTC().UnixNano() + int64(time.Minute)
				tw.NotifyLatestCommitTS(timestamp.Timestamp{PhysicalTime: baseNS})

				runLockOpTest(t, func(proc *process.Process) {
					origOp := proc.GetTxnOperator()
					defer func() { require.NoError(t, origOp.Rollback(proc.Ctx)) }()

					rcOp, err := proc.Base.TxnClient.New(proc.Ctx, timestamp.Timestamp{}, client.WithTxnIsolation(txn.TxnIsolation_RC))
					require.NoError(t, err)
					rcDone := false
					defer func() {
						if !rcDone {
							require.NoError(t, rcOp.Rollback(proc.Ctx))
						}
					}()
					proc.Base.TxnOperator = rcOp

					rawLS := proc.GetLockService()
					recorder := &boundedConfigLockService{
						LockService:     rawLS,
						maxLockRowCount: 10,
					}
					if tc.mode == "round2-overflow-notsupported" {
						recorder.maxLockRowCount = 1
					}
					proc.Base.LockService = recorder

					// Simulate an earlier statement in the same explicit txn holding row 90.
					_, err = rawLS.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(90)}, rcOp.Txn().ID, lock.LockOptions{
						Granularity: lock.Granularity_Row,
						Mode:        lock.LockMode_Exclusive,
						ExactRows:   true,
					})
					require.NoError(t, err)

					// Advance tableCommittedAt past SnapshotTS so round 1 triggers ErrTxnNeedRetry.
					committer := []byte("rc-prior-committer")
					_, err = rawLS.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(10)}, committer, lock.LockOptions{
						Granularity: lock.Granularity_Row,
						Mode:        lock.LockMode_Exclusive,
						ExactRows:   true,
					})
					require.NoError(t, err)
					commitTS := timestamp.Timestamp{PhysicalTime: baseNS + int64(time.Second)}
					tw.NotifyLatestCommitTS(timestamp.Timestamp{PhysicalTime: baseNS + int64(2*time.Second)})
					require.NoError(t, rawLS.Unlock(proc.Ctx, committer, commitTS))

					// Round 1: LockOp acquires row 10, observes newer committed version, returns ErrTxnNeedRetry.
					bat1 := batch.NewWithSize(1)
					bat1.Vecs[0] = testutil.MakeInt32Vector([]int32{10}, nil, proc.Mp())
					bat1.SetRowCount(1)
					defer bat1.Clean(proc.Mp())

					arg1 := NewArgumentByEngine(nil)
					defer arg1.Release()
					defer arg1.Free(proc, false, nil)
					arg1.NoWait = true
					arg1.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
					arg1.RequireExactRows(tableID)
					arg1.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat1}))
					require.NoError(t, arg1.Prepare(proc))
					arg1.ctr.hasNewVersionInRange = func(
						_ *process.Process, _ engine.Relation, _ process.Analyzer, _ uint64,
						_ engine.Engine, _ *batch.Batch, _ int32, _ int32, _, to timestamp.Timestamp,
					) (bool, error) {
						tw.NotifyLatestCommitTS(to.Next())
						return true, nil
					}
					res1, err := vm.Exec(arg1, proc)
					require.Nil(t, res1.Batch)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetry), "got: %v", err)
					require.Equal(t, []int{1}, recorder.rowCounts)

					// Round 2: Fresh LockOp on the same explicit RC transaction after snapshot refresh.
					var holder []byte
					bat2 := batch.NewWithSize(1)
					if tc.mode == "round2-conflict-3572" {
						holder = []byte("rc-round2-holder")
						_, err = rawLS.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(20)}, holder, lock.LockOptions{
							Granularity: lock.Granularity_Row,
							Mode:        lock.LockMode_Exclusive,
							ExactRows:   true,
						})
						require.NoError(t, err)
						defer func() { require.NoError(t, rawLS.Unlock(proc.Ctx, holder, timestamp.Timestamp{})) }()
						bat2.Vecs[0] = testutil.MakeInt32Vector([]int32{15, 20}, nil, proc.Mp())
						bat2.SetRowCount(2)
					} else {
						bat2.Vecs[0] = testutil.MakeInt32Vector([]int32{15, 20}, nil, proc.Mp())
						bat2.SetRowCount(2)
					}
					defer bat2.Clean(proc.Mp())

					arg2 := NewArgumentByEngine(nil)
					defer arg2.Release()
					defer arg2.Free(proc, false, nil)
					arg2.NoWait = true
					arg2.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
					arg2.RequireExactRows(tableID)
					arg2.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat2}))
					require.NoError(t, arg2.Prepare(proc))
					arg2.ctr.hasNewVersionInRange = testFunc

					res2, err := vm.Exec(arg2, proc)
					require.Nil(t, res2.Batch)
					if tc.mode == "round2-conflict-3572" {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNowait), "got: %v", err)
						require.Equal(t, []int{1, 2}, recorder.rowCounts)
					} else {
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)
						// Overflow fails before issuing any round-2 Lock call.
						require.Equal(t, []int{1}, recorder.rowCounts)
					}

					// Third-party probe while rcOp remains open:
					// - round-2 uncontested row 15 MUST be free (zero round-2 partial grant),
					// - earlier row 90 AND round-1 attempt grant on row 10 remain transaction-owned.
					probe := []byte("rc-probe")
					probeOpts := lock.LockOptions{
						Granularity: lock.Granularity_Row,
						Mode:        lock.LockMode_Exclusive,
						Policy:      lock.WaitPolicy_FastFail,
						ExactRows:   true,
					}
					_, err = rawLS.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(15)}, probe, probeOpts)
					require.NoError(t, err, "round-2 uncontested row 15 must not be partially granted")
					require.NoError(t, rawLS.Unlock(proc.Ctx, probe, timestamp.Timestamp{}))

					_, err = rawLS.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(90)}, probe, probeOpts)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "earlier txn lock 90 must survive")
					_, err = rawLS.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(10)}, probe, probeOpts)
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockConflict), "round-1 grant 10 remains transaction-owned until txn end")

					// Ending the explicit transaction (Commit or Rollback) cleanly releases BOTH row 10 and row 90.
					if tc.commit {
						require.NoError(t, rcOp.Commit(proc.Ctx))
					} else {
						require.NoError(t, rcOp.Rollback(proc.Ctx))
					}
					rcDone = true

					_, err = rawLS.Lock(proc.Ctx, tableID, [][]byte{encodeInt32(10), encodeInt32(90)}, probe, probeOpts)
					require.NoError(t, err, "transaction end must release both round-1 grant 10 and earlier lock 90")
					require.NoError(t, rawLS.Unlock(proc.Ctx, probe, timestamp.Timestamp{}))
				}, client.WithTimestampWaiter(tw))
			})
		}
	})
}

type errMockOperator struct {
	colexec.MockOperator
	err error
}

func (e *errMockOperator) Call(_ *process.Process) (vm.CallResult, error) {
	return vm.CallResult{}, e.err
}

type boundedConfigLockService struct {
	lockservice.LockService
	maxLockRowCount int
	rowCounts       []int
}

func (b *boundedConfigLockService) GetConfig() lockservice.Config {
	cfg := b.LockService.GetConfig()
	cfg.MaxLockRowCount = toml.ByteSize(b.maxLockRowCount)
	return cfg
}

func (b *boundedConfigLockService) Lock(
	ctx context.Context,
	tableID uint64,
	rows [][]byte,
	txnID []byte,
	options lock.LockOptions,
) (lock.Result, error) {
	b.rowCounts = append(b.rowCounts, len(rows))
	return b.LockService.Lock(ctx, tableID, rows, txnID, options)
}

func TestNoWaitTranslatesOnlyDirectLockConflict(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name         string
		lockErr      error
		wantNoWait   bool
		wantSameCode uint16
	}{
		{"direct-sentinel-conflict", lockservice.ErrLockConflict, true, moerr.ErrLockNowait},
		{"direct-fresh-conflict", moerr.NewLockConflict(ctx), true, moerr.ErrLockNowait},
		{"joined-conflict-and-bind-changed", errors.Join(lockservice.ErrLockConflict, lockservice.ErrLockTableBindChanged), false, 0},
		{"bind-changed", lockservice.ErrLockTableBindChanged, false, moerr.ErrLockTableBindChanged},
		{"fenced-bind-changed", moerr.NewLockTableBindChangedForFencedTxnNoCtx(), false, moerr.ErrLockTableBindChanged},
		{"lock-table-not-found", lockservice.ErrLockTableNotFound, false, moerr.ErrLockTableNotFound},
		{"deadlock", lockservice.ErrDeadLockDetected, false, moerr.ErrDeadLockDetected},
		{"need-upgrade", moerr.NewLockNeedUpgradeNoCtx(), false, moerr.ErrLockNeedUpgrade},
		{"wait-timeout", lockservice.ErrLockTimeout, false, moerr.ErrLockWaitTimeout},
		{"remote-wait-timeout", lockservice.ErrRemoteLockWaitTimeout, false, moerr.ErrRemoteLockWaitTimeout},
		{"backend-closed", moerr.NewBackendClosedNoCtx(), false, moerr.ErrBackendClosed},
		{"context-canceled", context.Canceled, false, 0},
		{"context-deadline", context.DeadlineExceeded, false, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			lockSvc := mock_lock.NewMockLockService(ctrl)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)

			txnMeta := txn.TxnMeta{
				ID:          []byte("nowait-err-txn"),
				Mode:        txn.TxnMode_Pessimistic,
				Isolation:   txn.TxnIsolation_RC,
				LockService: "s1",
			}
			txnOp.EXPECT().Txn().Return(txnMeta).AnyTimes()
			txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			txnOp.EXPECT().CreateTS().Return(timestamp.Timestamp{}).AnyTimes()
			txnOp.EXPECT().NextSequence().Return(uint64(1)).AnyTimes()
			txnOp.EXPECT().AddWaitLock(gomock.Any(), gomock.Any(), gomock.Any()).Return(uint64(1)).AnyTimes()
			txnOp.EXPECT().RemoveWaitLock(uint64(1)).AnyTimes()
			txnOp.EXPECT().HasLockTable(gomock.Any()).Return(false).AnyTimes()

			lockSvc.EXPECT().GetServiceID().Return("s1").AnyTimes()
			lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: "s1", MaxLockRowCount: 100}).AnyTimes()
			lockSvc.EXPECT().Lock(gomock.Any(), uint64(50), gomock.Any(), txnMeta.ID, gomock.Any()).
				Return(lock.Result{}, tc.lockErr).Times(1)

			proc := testutil.NewProc(t)
			proc.Base.TxnOperator = txnOp
			proc.Base.LockService = lockSvc

			bat := batch.NewWithSize(1)
			bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
			bat.SetRowCount(1)
			defer bat.Clean(proc.Mp())

			parker := types.NewPacker()
			defer parker.Close()
			opts := DefaultLockOptions(parker).
				WithLockMode(lock.LockMode_Exclusive).
				WithFetchLockRowsFunc(GetFetchRowsFunc(types.T_int32.ToType()))
			opts.noWait = true
			opts.requireExactRows = true

			_, _, _, err := doLock(ctx, nil, nil, nil, 50, proc, bat, 0, types.T_int32.ToType(), -1, opts)
			require.Error(t, err)
			if tc.wantNoWait {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNowait), "expected ErrLockNowait, got %v", err)
				me := err.(*moerr.Error)
				require.Equal(t, moerr.ER_LOCK_NOWAIT, me.MySQLCode())
				require.Equal(t, "HY000", me.SqlState())
			} else {
				require.False(t, moerr.IsMoErrCode(err, moerr.ErrLockNowait), "must not misclassify %v as ErrLockNowait", tc.lockErr)
				if tc.wantSameCode != 0 {
					require.True(t, moerr.IsMoErrCode(err, tc.wantSameCode), "expected code %d, got %v", tc.wantSameCode, err)
				} else {
					require.ErrorIs(t, err, tc.lockErr)
				}
			}
		})
	}
}

func TestNoWaitLockWithRetryImmediateOwnerChangeAndNoBackendSleep(t *testing.T) {
	t.Run("ImmediateRetryOnOwnerChangeWhenNotHeld", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		lockSvc := mock_lock.NewMockLockService(ctrl)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		ctx := context.Background()
		txnID := []byte("nowait-owner-change")
		opts := lock.LockOptions{Policy: lock.WaitPolicy_FastFail, ExactRows: true}

		txnOp.EXPECT().HasLockTable(uint64(60)).Return(false)
		gomock.InOrder(
			lockSvc.EXPECT().Lock(ctx, uint64(60), gomock.Nil(), txnID, opts).
				Return(lock.Result{}, lockservice.ErrLockTableOwnerChanged),
			lockSvc.EXPECT().Lock(ctx, uint64(60), gomock.Nil(), txnID, opts).
				Return(lock.Result{NewLockAdd: true}, nil),
		)
		res, err := lockWithRetry(ctx, lockSvc, 60, nil, txnID, opts, txnOp, nil, nil, LockOptions{noWait: true, requireExactRows: true}, types.Type{})
		require.NoError(t, err)
		require.True(t, res.NewLockAdd)
	})

	t.Run("NoBackendRetrySleep", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		lockSvc := mock_lock.NewMockLockService(ctrl)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		ctx := context.Background()
		txnID := []byte("nowait-backend-fail")
		opts := lock.LockOptions{Policy: lock.WaitPolicy_FastFail, ExactRows: true}

		lockSvc.EXPECT().Lock(ctx, uint64(61), gomock.Nil(), txnID, opts).
			Return(lock.Result{}, moerr.NewBackendClosedNoCtx()).Times(1)
		start := time.Now()
		_, err := lockWithRetry(ctx, lockSvc, 61, nil, txnID, opts, txnOp, nil, nil, LockOptions{noWait: true, requireExactRows: true}, types.Type{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBackendClosed))
		require.Less(t, time.Since(start), 500*time.Millisecond)
	})
}

func TestNoWaitGuardsAndEmptyInputLockRows(t *testing.T) {
	t.Run("RejectsOptimisticAndNonExactTargets", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		optTxn := mock_frontend.NewMockTxnOperator(ctrl)
		optTxn.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Optimistic}).AnyTimes()
		proc := testutil.NewProc(t)
		proc.Base.TxnOperator = optTxn

		arg := NewArgumentByEngine(nil)
		defer arg.Release()
		arg.NoWait = true
		arg.AddLockTargetWithMode(70, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
		arg.RequireExactRows(70)
		require.True(t, moerr.IsMoErrCode(arg.Prepare(proc), moerr.ErrNotSupported))
		_, err := arg.Call(proc)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		pessTxn := mock_frontend.NewMockTxnOperator(ctrl)
		pessTxn.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
		proc.Base.TxnOperator = pessTxn

		// Missing LockService must fail closed in Prepare and Call even for a valid exact target.
		argNoSvc := NewArgumentByEngine(nil)
		defer argNoSvc.Release()
		argNoSvc.NoWait = true
		argNoSvc.AddLockTargetWithMode(70, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
		argNoSvc.RequireExactRows(70)
		require.True(t, moerr.IsMoErrCode(argNoSvc.Prepare(proc), moerr.ErrNotSupported))
		_, err = argNoSvc.Call(proc)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		lockSvc := mock_lock.NewMockLockService(ctrl)
		lockSvc.EXPECT().GetConfig().Return(lockservice.Config{ServiceID: "s1", MaxLockRowCount: 100}).AnyTimes()
		proc.Base.LockService = lockSvc

		// Non-exact target must fail closed in Prepare.
		argBad := NewArgumentByEngine(nil)
		defer argBad.Release()
		argBad.NoWait = true
		argBad.AddLockTargetWithMode(70, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
		require.True(t, moerr.IsMoErrCode(argBad.Prepare(proc), moerr.ErrNotSupported))

		// Multi-target NOWAIT LockOp must fail closed in Prepare before any grant.
		argMulti := NewArgumentByEngine(nil)
		defer argMulti.Release()
		argMulti.NoWait = true
		argMulti.AddLockTargetWithMode(70, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
		argMulti.AddLockTargetWithMode(71, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
		argMulti.RequireExactRows(70)
		argMulti.RequireExactRows(71)
		require.True(t, moerr.IsMoErrCode(argMulti.Prepare(proc), moerr.ErrNotSupported))
	})

	t.Run("EmptyInputUsesLockRows", func(t *testing.T) {
		const tableID = uint64(71)
		runLockOpTest(t, func(proc *process.Process) {
			defer func() { require.NoError(t, proc.GetTxnOperator().Rollback(proc.Ctx)) }()

			p := types.NewPacker()
			p.EncodeInt32(99)
			key99 := append([]byte(nil), p.Bytes()...)
			p.Close()

			owner := []byte("uncommitted-insert-owner")
			_, err := proc.GetLockService().Lock(proc.Ctx, tableID, [][]byte{key99}, owner, lock.LockOptions{
				Granularity: lock.Granularity_Row,
				Mode:        lock.LockMode_Exclusive,
				ExactRows:   true,
			})
			require.NoError(t, err)
			defer func() { require.NoError(t, proc.GetLockService().Unlock(proc.Ctx, owner, timestamp.Timestamp{})) }()

			lockRowsExpr := &plan.Expr{
				Typ: plan.Type{Id: int32(types.T_int32)},
				Expr: &plan.Expr_Lit{
					Lit: &plan.Literal{
						Value: &plan.Literal_I32Val{I32Val: 99},
					},
				},
			}
			arg := NewArgumentByEngine(nil)
			defer arg.Release()
			defer arg.Free(proc, false, nil)
			arg.NoWait = true
			arg.AddLockTargetWithMode(tableID, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, lockRowsExpr, false)
			arg.RequireExactRows(tableID)
			arg.AppendChild(colexec.NewMockOperator().WithBatchs(nil))
			require.NoError(t, arg.Prepare(proc))
			arg.ctr.hasNewVersionInRange = testFunc

			_, err = vm.Exec(arg, proc)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrLockNowait), "got: %v", err)
		})
	})

	t.Run("RejectsLockSkippedOptimisticDoLockAndRangeGranularity", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		txnOp := mock_frontend.NewMockTxnOperator(ctrl)
		txnOp.EXPECT().Txn().Return(txn.TxnMeta{
			ID:        []byte("nowait-skip-txn"),
			Mode:      txn.TxnMode_Pessimistic,
			Isolation: txn.TxnIsolation_RC,
		}).AnyTimes()
		txnOp.EXPECT().LockSkipped(uint64(72), lock.LockMode_Exclusive).Return(true).Times(1)

		proc := testutil.NewProc(t)
		proc.Base.TxnOperator = txnOp
		lockSvcSkip := mock_lock.NewMockLockService(ctrl)
		lockSvcSkip.EXPECT().GetConfig().Return(lockservice.Config{MaxLockRowCount: 100}).AnyTimes()
		proc.Base.LockService = lockSvcSkip

		bat := batch.NewWithSize(1)
		bat.Vecs[0] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
		bat.SetRowCount(1)
		defer bat.Clean(proc.Mp())

		arg := NewArgumentByEngine(nil)
		defer arg.Release()
		defer arg.Free(proc, false, nil)
		arg.NoWait = true
		arg.AddLockTargetWithMode(72, nil, lock.LockMode_Exclusive, 0, types.T_int32.ToType(), -1, -1, nil, false)
		arg.RequireExactRows(72)
		arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat}))
		require.NoError(t, arg.Prepare(proc))
		_, err := vm.Exec(arg, proc)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got: %v", err)

		// Direct doLock with optimistic txn rejects NOWAIT.
		optTxn := mock_frontend.NewMockTxnOperator(ctrl)
		optTxn.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Optimistic}).AnyTimes()
		proc.Base.TxnOperator = optTxn
		parker := types.NewPacker()
		defer parker.Close()
		opts := DefaultLockOptions(parker)
		opts.noWait = true
		_, _, _, err = doLock(context.Background(), nil, nil, nil, 72, proc, bat, 0, types.T_int32.ToType(), -1, opts)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))

		// Direct doLock with non-row granularity rejects NOWAIT.
		pessTxn := mock_frontend.NewMockTxnOperator(ctrl)
		pessTxn.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
		pessTxn.EXPECT().NextSequence().Return(uint64(1)).AnyTimes()
		lockSvc := mock_lock.NewMockLockService(ctrl)
		lockSvc.EXPECT().GetConfig().Return(lockservice.Config{MaxLockRowCount: 100}).AnyTimes()
		proc.Base.TxnOperator = pessTxn
		proc.Base.LockService = lockSvc
		opts = DefaultLockOptions(parker).WithLockTable(true, false)
		opts.noWait = true
		_, _, _, err = doLock(context.Background(), nil, nil, nil, 72, proc, bat, 0, types.T_int32.ToType(), -1, opts)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	})
}
