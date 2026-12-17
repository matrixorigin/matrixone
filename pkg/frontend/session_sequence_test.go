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

package frontend

import (
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestSessionSequenceInitializesSuccessiveStatements(t *testing.T) {
	ses := &Session{seqCurValues: make(map[uint64]string)}
	proc := &process.Process{Base: &process.BaseProcess{}}
	state := proc.Sequence()

	proc.Base.SessionInfo = process.SessionInfo{Database: "first"}
	ses.initSequence(proc)
	proc.Sequence().RecordValue(7, "first")
	proc.Sequence().SetLastValue("first")
	ses.AddSeqValues(proc)
	ses.SetSeqLastValue(proc)

	// doComQuery replaces SessionInfo for each statement, but the process
	// base and its synchronization owner remain the same.
	proc.Base.SessionInfo = process.SessionInfo{Database: "second"}
	ses.initSequence(proc)
	require.Same(t, state, proc.Sequence())
	value, ok := proc.Sequence().Value(7)
	require.True(t, ok)
	require.Equal(t, "first", value)
	require.Equal(t, "first", proc.Sequence().LastValue())
	require.Empty(t, proc.Sequence().AddedValues())
}

func TestSequenceDDLTransactionOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		want map[uint64]string
	}{
		{"commit", map[uint64]string{9: "7"}},
		{"autocommit on", map[uint64]string{9: "7"}},
		{"rollback", map[uint64]string{7: "3"}},
		{"commit failed", map[uint64]string{7: "3"}},
		{"commit unknown", map[uint64]string{7: "3", 8: "5", 9: "7"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := defines.AttachAccountId(t.Context(), sysAccountID)
			ses := newTestSession(t, ctrl)
			defer ses.Close()
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
			op := newTestTxnOp()
			th := ses.GetTxnHandler()
			th.storage, th.txnOp, th.txnCtx, th.shareTxn = eng, op, ctx, false
			th.initAutocommit(false)
			proc := &process.Process{Base: &process.BaseProcess{}}
			ec := &ExecCtx{reqCtx: ctx, ses: ses, stmt: &tree.AlterSequence{}, proc: proc}
			// The first ID is in the request snapshot. Later observations
			// would be republished by a subsequent response unless retired.
			ses.seqCurValues[7] = "3"
			ses.initSequence(proc)
			state := proc.Sequence()
			for i, value := range []string{"5", "7"} {
				id := uint64(i + 7)
				state.RecordDDL(id, id+1)
				require.NoError(t, finishTxnFunc(ses, nil, ec))
				require.Zero(t, op.commitCalls)
				state.RecordValue(id+1, value)
				ses.AddSeqValues(proc)
			}
			state.SetLastValue("7")
			require.Len(t, ses.seqCurValues, 3)
			ec.stmt = nil
			switch tc.name {
			case "rollback":
				ec.txnOpt.byRollback = true
				require.NoError(t, finishTxnFunc(ses, nil, ec))
			case "autocommit on":
				require.NoError(t, th.SetAutocommit(ec, false, true))
			default:
				ec.txnOpt.byCommit = true
				if tc.name == "commit failed" {
					op.commitErr = moerr.NewInternalError(ctx, "commit failed")
				} else if tc.name == "commit unknown" {
					op.commitErr = moerr.NewTxnUnknown(ctx, "unknown")
				}
				err := finishTxnFunc(ses, nil, ec)
				if op.commitErr == nil {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
			}
			require.Equal(t, tc.want, ses.seqCurValues)
			ses.AddSeqValues(proc)
			require.Equal(t, tc.want, ses.seqCurValues)
			for _, id := range []uint64{7, 8, 9} {
				value, ok := state.Value(id)
				want, exists := tc.want[id]
				require.Equal(t, exists, ok)
				require.Equal(t, want, value)
			}
			require.Equal(t, "7", state.LastValue())
			require.Empty(t, th.sequenceDDL)
		})
	}
}
