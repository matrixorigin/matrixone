// Copyright 2026 Matrix Origin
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
package disttae

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

type replayTerminalProbe struct {
	client.TxnOperator
	finish func(context.Context, bool)
}

func (p replayTerminalProbe) Rollback(ctx context.Context) error { p.finish(ctx, true); return nil }
func (p replayTerminalProbe) Commit(ctx context.Context) error   { p.finish(ctx, false); return nil }

func TestFinishReplayTransactionContext(t *testing.T) {
	type contextKey struct{}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), contextKey{}, "trace"))
	cancel()
	called := false
	probe := replayTerminalProbe{finish: func(cleanup context.Context, rollback bool) {
		called = true
		require.True(t, rollback)
		require.NoError(t, cleanup.Err())
		require.Equal(t, "trace", cleanup.Value(contextKey{}))
		_, ok := cleanup.Deadline()
		require.True(t, ok)
	}}
	finishReplayTransaction(ctx, time.Second, probe, context.Canceled)
	require.True(t, called)

	called = false
	probe.finish = func(commit context.Context, rollback bool) {
		called = true
		require.False(t, rollback)
		require.ErrorIs(t, commit.Err(), context.Canceled)
	}
	finishReplayTransaction(ctx, time.Second, probe, nil)
	require.True(t, called)
}
