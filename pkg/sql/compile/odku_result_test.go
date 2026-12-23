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

package compile

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/preinsertunique"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestODKUAttemptResultPublication(t *testing.T) {
	for _, rows := range []util.ODKURows{{}, {Records: 7, Changed: 3, Unchanged: 2}} {
		result := &odkuAttemptResult{}
		_, err := result.result()
		require.Error(t, err, "absence of EOF cannot masquerade as zero affected rows")
		start, done := make(chan struct{}), make(chan error, 1)
		go func() { <-start; done <- result.publish(rows) }()
		close(start)
		// Publication and reads can overlap. An incomplete result stays an error.
		if got, err := result.result(); err == nil {
			require.Equal(t, rows, got)
		}
		require.NoError(t, <-done)
		got, err := result.result()
		require.NoError(t, err)
		require.Equal(t, rows, got)
		require.Error(t, result.publish(util.ODKURows{Records: rows.Records + 1}))
		got, err = result.result()
		require.NoError(t, err)
		require.Equal(t, rows, got, "duplicate publication cannot replace the result")
	}
}

func TestODKUAttemptResultBindingAndRetry(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	owner := preinsertunique.NewArgument()
	scope := newScope(Normal)
	scope.Proc, scope.RootOp, scope.NodeInfo.Addr, scope.NodeInfo.Mcpu = proc, owner, "local", 1
	defer scope.release()
	owner.PreInsertCtx = odkuProtocolLayout()
	c := &Compile{proc: proc, addr: "local", scopes: []*Scope{scope}}
	c.SetClientFoundRows(true)
	boundOwner, err := c.preflightODKU()
	require.NoError(t, err)
	require.Same(t, owner, boundOwner)
	require.NoError(t, c.bindODKUPriorData(boundOwner))
	first, delayed := c.odkuResult, owner.PublishODKURows
	require.NotNil(t, first)
	require.NoError(t, c.closeODKUPriorData())
	require.Nil(t, owner.PublishODKURows)
	require.NoError(t, c.bindODKUPriorData(boundOwner))
	require.NotSame(t, first, c.odkuResult)
	// Even an old callback cannot publish into a prepared/retried generation.
	require.NoError(t, delayed(util.ODKURows{Records: 11}))
	_, err = c.odkuResult.result()
	require.Error(t, err)
	require.NoError(t, owner.PublishODKURows(util.ODKURows{Records: 3, Changed: 2, Unchanged: 1}))
	got, err := c.odkuResult.result()
	require.NoError(t, err)
	require.Equal(t, util.ODKURows{Records: 3, Changed: 2, Unchanged: 1}, got)
	require.NoError(t, c.closeODKUPriorData())
	scope.NodeInfo.Mcpu = 2
	_, err = c.preflightODKU()
	require.ErrorContains(t, err, "ODKU action owner must execute on the coordinator")
}

func TestODKUMissingEOFFinalizesAttemptAndAbortsSink(t *testing.T) {
	c, registry := newRunLifecycleCompile(t)
	t.Cleanup(c.Release)
	view := &lifecycleStatementView{}
	owner := &allocationLifecycleOwnerOperator{MockOperator: colexec.NewMockOperator()}
	owner.WithEndOfDataCallback(func() {
		// Inject a missing owner completion at the existing source seam. The
		// result guard must own the same cleanup as any other terminal error.
		c.odkuResult = &odkuAttemptResult{}
		c.odkuViews = []engine.StatementKeyView{view}
	})
	scope := newScope(Normal)
	scope.Proc, scope.RootOp = c.proc.NewNoContextChildProc(0), owner
	c.scopes = []*Scope{scope}
	sink := &generationCheckingResultSink{}
	c.resultSink = sink
	_, err := c.Run(0)
	require.ErrorContains(t, err, "ODKU action owner did not reach EOF")
	require.Equal(t, 1, view.closed)
	require.Empty(t, c.odkuViews)
	require.Nil(t, owner.account)
	require.Nil(t, c.allocationAttempt)
	require.Zero(t, registry.LiveAllocationMetadata())
	require.Equal(t, []string{"begin:0", "abort:0"}, sink.events)
}
