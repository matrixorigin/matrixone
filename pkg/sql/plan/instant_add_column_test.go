// Copyright 2023 Matrix Origin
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

package plan

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestInstantAddTxnAdmission(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mode       txn.TxnMode
		isolation  txn.TxnIsolation
		begin      bool
		autocommit bool
		writes     uint64
		explicit   bool
		allowed    bool
	}{
		{name: "pessimistic RC", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, autocommit: true, allowed: true},
		{name: "pessimistic SI", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_SI, autocommit: true},
		{name: "optimistic RC", mode: txn.TxnMode_Optimistic, isolation: txn.TxnIsolation_RC, autocommit: true},
		{name: "BEGIN", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, begin: true, autocommit: true},
		{name: "autocommit off", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC},
		{name: "uncommitted writes", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, autocommit: true, writes: 1},
		{name: "implicit commit from BEGIN", mode: txn.TxnMode_Pessimistic, isolation: txn.TxnIsolation_RC, autocommit: true, explicit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			workspace := mock_frontend.NewMockWorkspace(ctrl)
			workspace.EXPECT().WriteOffset().Return(tc.writes).AnyTimes()
			op.EXPECT().TxnOptions().Return(txn.TxnOptions{ByBegin: tc.begin, Autocommit: tc.autocommit})
			op.EXPECT().GetWorkspace().Return(workspace)
			op.EXPECT().Txn().Return(txn.TxnMeta{Mode: tc.mode, Isolation: tc.isolation}).AnyTimes()
			ctx := context.WithValue(t.Context(), defines.ImplicitCommitFromExplicitTxn{}, tc.explicit)
			require.Equal(t, tc.allowed, InstantAddTxnAllowed(ctx, op))
		})
	}
}

func TestInstantAddLockAdmission(t *testing.T) {
	for _, lock := range []string{"NONE", "DEFAULT", "SHARED", "EXCLUSIVE"} {
		t.Run(lock, func(t *testing.T) {
			opts := []tree.AlterTableOption{&tree.AlterOptionLock{Type: lock}}
			err := resolveAndValidateLock(t.Context(), opts, plan.AlterTable_INSTANT)
			if lock == "NONE" {
				require.ErrorContains(t, err, "INSTANT algorithm requires an exclusive table lock")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
