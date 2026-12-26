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
	"testing"
	"testing/synctest"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/driver"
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

func TestPromotionWaitsForReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		replay := newReplayCtl(nil, driver.ReplayMode_ReplayForever, nil)
		db := &DB{ReplayCtl: replay}
		WithTxnMode(DBTxnMode_Replay)(db)
		ctl := &Controller{db: db}
		ctx, cancel := context.WithCancel(t.Context())
		cmd := newControlCmd(ctx, ControlCmd_ToWriteMode, "")
		go ctl.handleToWriteCmd(cmd)
		synctest.Wait()
		require.Equal(t, driver.ReplayMode_ReplayForWrite, replay.GetMode())
		cancel()
		cmd.WaitDone()
		require.ErrorIs(t, cmd.Error(), context.Canceled)
		require.Same(t, replay, db.ReplayCtl)

		// A failed replay must stop the retry before it enables writes.
		failure := errors.New("replay failed")
		replay.Done(failure)
		cmd = newControlCmd(t.Context(), ControlCmd_ToWriteMode, "")
		ctl.handleToWriteCmd(cmd)
		require.ErrorIs(t, cmd.Error(), failure)
		require.True(t, db.IsReplayMode())
	})
}
