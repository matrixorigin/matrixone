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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

func TestODKUAttemptResultPublication(t *testing.T) {
	for _, rows := range []uint64{0, 7} {
		result := &odkuAttemptResult{}
		_, err := result.result()
		require.Error(t, err, "absence of EOF cannot masquerade as zero affected rows")
		start, done := make(chan struct{}), make(chan error, 1)
		go func() { <-start; done <- result.publish(rows, rows, 0) }()
		close(start)
		// Publication and reads can overlap. An incomplete result stays an error.
		if got, err := result.result(); err == nil {
			require.Equal(t, rows, got)
		}
		require.NoError(t, <-done)
		got, err := result.result()
		require.NoError(t, err)
		require.Equal(t, rows, got)
		require.Error(t, result.publish(rows+1, rows+1, 0))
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
	c.stmt = &tree.Insert{Rows: &tree.Select{Select: &tree.ValuesClause{}}}
	c.SetClientFoundRows(true)
	boundOwner, err := c.preflightODKU()
	require.NoError(t, err)
	require.Same(t, owner, boundOwner)
	require.NoError(t, c.bindODKUPriorData(boundOwner))
	first, delayed := c.odkuResult, owner.PublishAffectedRows
	require.NotNil(t, first)
	require.True(t, owner.CountMatchedNoops)
	require.True(t, owner.CountMatchedNoopsAsDuplicates)
	require.NoError(t, c.closeODKUPriorData())
	require.Nil(t, owner.PublishAffectedRows)
	require.False(t, owner.CountMatchedNoops)
	require.False(t, owner.CountMatchedNoopsAsDuplicates)
	require.NoError(t, c.bindODKUPriorData(boundOwner))
	require.NotSame(t, first, c.odkuResult)
	require.True(t, owner.CountMatchedNoops)
	require.True(t, owner.CountMatchedNoopsAsDuplicates)
	// Even an old callback cannot publish into a prepared/retried generation.
	require.NoError(t, delayed(11, 11, 0))
	_, err = c.odkuResult.result()
	require.Error(t, err)
	require.NoError(t, owner.PublishAffectedRows(3, 2, 2))
	got, err := c.odkuResult.result()
	require.NoError(t, err)
	require.Equal(t, uint64(3), got)
	require.EqualValues(t, 2, c.odkuResult.insert.Records)
	require.EqualValues(t, 2, c.odkuResult.insert.Duplicates)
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
