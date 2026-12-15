// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package db

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/wal"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/require"
)

func TestReplayRejectsLegacyMultiTNTransaction(t *testing.T) {
	replayer := &WalReplayer{}
	cmd := txnbase.NewTxnCmd()
	cmd.Participants = []uint64{1, 2}

	require.PanicsWithError(t,
		moerr.NewNotSupportedNoCtxf(
			"replay of a transaction spanning %d TN shards", len(cmd.Participants),
		).Error(),
		func() {
			replayer.OnReplayTxn(cmd, 1)
		},
	)
}

type testReplayCommitter struct {
	err error
}

func (c testReplayCommitter) Commit(context.Context) error {
	return c.err
}

func TestCommitReplayTxn(t *testing.T) {
	require.NotPanics(t, func() {
		commitReplayTxn(context.Background(), testReplayCommitter{})
	})

	err := errors.New("commit failed")
	require.PanicsWithError(t, err.Error(), func() {
		commitReplayTxn(context.Background(), testReplayCommitter{err: err})
	})
}

func TestWalReplayPanicJoinsTxnWorker(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value any
	}{
		{name: "error", value: errors.New("WAL replay failed")},
		{name: "nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				first := replayTxnPayload(t, "first", 1)
				second := replayTxnPayload(t, "second", 2)
				entered, release, panicking := make(chan struct{}), make(chan struct{}), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(release) })

				c := catalog.MockCatalog(nil)
				defer c.Close()
				mgr := txnbase.NewTxnManager(nil, nil, types.NewMockHLCClock(1), txnbase.WithReplayMode)
				mgr.CommitListener.AddTxnCommitListener(&blockedReplayCommit{entered: entered, release: release})
				mgr.Start(ctx)
				defer mgr.Stop()
				opts := &options.Options{Ctx: ctx}
				db := &DB{
					Catalog: c,
					TxnMgr:  mgr,
					Runtime: &dbutils.Runtime{Options: opts},
					Opts:    opts,
					Wal: replayPanicWAL{replay: func(h wal.ApplyHandle) {
						h(wal.GroupUserTxn, 1, first, 0, nil)
						<-entered
						h(wal.GroupUserTxn, 2, second, 0, nil)
						close(panicking)
						panic(tc.value)
					}},
				}
				r := newWalReplayer(db, types.TS{}, 0)
				released := 0
				r.releaseCheckpointReplay = func() { released++ }
				onDone := false
				ctl := newReplayCtl(r, driver.ReplayMode_ReplayForWrite, func() { onDone = true })
				exited := make(chan struct{})
				var returned bool
				var recovered any
				go func() {
					defer func() {
						recovered = recover()
						close(exited)
					}()
					r.runReplay(ctx, ctl)
					returned = true
				}()
				defer func() {
					unblock()
					<-exited
				}()

				<-panicking
				synctest.Wait()
				select {
				case <-ctl.doneCh:
					t.Fatal("replay published completion while a transaction was blocked")
				default:
				}
				require.Zero(t, released)
				unblock()

				require.ErrorContains(t, ctl.Wait(), "WAL replay panicked")
				require.EqualValues(t, 2, ctl.MaxLSN())
				require.Equal(t, 2, r.applyCount)
				require.False(t, onDone)
				require.Equal(t, 1, released)
				<-exited
				require.False(t, returned)
				if tc.value != nil {
					require.Same(t, tc.value, recovered)
				}
			})
		})
	}
}

func replayTxnPayload(t *testing.T, id string, ts int64) []byte {
	t.Helper()
	cmd := txnbase.NewTxnCmd()
	cmd.ID = id
	cmd.StartTS = types.BuildTS(ts, 0)
	cmd.PrepareTS = types.BuildTS(ts, 1)
	payload, err := cmd.MarshalBinary()
	require.NoError(t, err)
	return payload
}

type replayPanicWAL struct {
	wal.Store
	replay func(wal.ApplyHandle)
}

func (w replayPanicWAL) Replay(_ context.Context, h wal.ApplyHandle, _ func() driver.ReplayMode, _ *driver.ReplayOption) error {
	w.replay(h)
	return nil
}

type blockedReplayCommit struct {
	txnbase.NoopCommitListener
	entered chan<- struct{}
	release <-chan struct{}
}

func (l *blockedReplayCommit) OnEndPrepareWAL(txn txnif.AsyncTxn) {
	if txn.IsReplay() && txn.GetID() == "first" {
		close(l.entered)
		<-l.release
	}
}
