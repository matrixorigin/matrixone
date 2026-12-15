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
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/stretchr/testify/require"
)

// A retry restores the LAST_INSERT_ID the statement started with, not the value
// captured when the COM_QUERY began: an earlier statement of the same COM_QUERY
// may have generated one since (#29903).
func TestRetryRestoresStatementStartLastInsertID(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	_, txnOp := newTestTxnClientAndOp(ctrl)

	c := NewMockCompile(t)
	c.proc.Base.TxnOperator = txnOp
	c.proc.Base.SessionInfo.LastInsertID = 0 // the COM_QUERY began with no value
	c.proc.SetLastInsertID(7)                // an earlier statement generated 7
	c.lastInsertIDBaseline = c.proc.GetLastInsertID()

	// the failed attempt generated 42
	c.proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 40, Last: 42})

	var wait time.Duration
	require.NoError(t, c.prepareRetryTransition(&wait, c.proc.Sequence().Checkpoint()))
	require.Equal(t, uint64(7), c.proc.GetLastInsertID())
	require.Zero(t, c.proc.GetStatementLastInsertID())
	require.Zero(t, c.proc.GetStatementFirstGeneratedID())
}

func TestSequenceResetForRetry(t *testing.T) {
	ctrl := gomock.NewController(t)
	_, txnOp := newTestTxnClientAndOp(ctrl)
	c := NewMockCompile(t)
	proc := c.proc
	proc.Base.TxnOperator = txnOp
	proc.InitSeq(map[uint64]string{1: "10"}, "10")
	state := proc.Sequence()
	start := state.Checkpoint()
	state.RecordValue(1, "99")
	state.SetLastValue("99")
	state.MarkDeleted(1)
	var wait time.Duration
	require.NoError(t, c.prepareRetryTransition(&wait, start))
	value, ok := state.Value(1)
	require.True(t, ok)
	require.Equal(t, "10", value)
	require.Equal(t, "10", state.LastValue())
	require.Empty(t, state.AddedValues())
	require.Empty(t, state.DeletedKeys())

	// A successful earlier statement in the same COM_QUERY advanced
	// sequence 1, initialized sequence 2 and dropped sequence 3.
	state.RecordValue(1, "11")
	state.RecordValue(2, "20")
	state.MarkDeleted(3)
	state.SetLastValue("20")
	checkpoint := state.Checkpoint()
	for range 2 {
		state.RecordValue(1, "12")
		state.RecordValue(4, "40")
		state.SetLastValue("40")
		state.MarkDeleted(2)
		require.NoError(t, c.prepareRetryTransition(&wait, checkpoint))
		require.Equal(t, map[uint64]string{1: "11", 2: "20"}, state.AddedValues())
		require.Equal(t, []uint64{3}, state.DeletedKeys())
		require.Equal(t, "20", state.LastValue())
	}
}
