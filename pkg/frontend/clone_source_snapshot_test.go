// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

type cloneHintCompilerContext struct {
	*sqlplan.MockCompilerContext
	snapshot *plan.Snapshot
}

func (c *cloneHintCompilerContext) GetContext() context.Context { return context.Background() }
func (c *cloneHintCompilerContext) GetSnapshot() *plan.Snapshot { return c.snapshot }

func TestCloneSourceSnapshotRoundTrip(t *testing.T) {
	physical := time.Now().Add(-time.Minute).UnixNano()
	callerTS := timestamp.Timestamp{PhysicalTime: physical, LogicalTime: 7}
	ownerTS := timestamp.Timestamp{PhysicalTime: physical + 100, LogicalTime: 9}
	for _, test := range []struct {
		name       string
		dataBranch bool
		optionBits uint32
		want       timestamp.Timestamp
	}{
		{name: "SI autocommit retains logical source boundary", want: callerTS},
		{name: "SI BEGIN retains shared workspace", optionBits: OPTION_BEGIN},
		{name: "SI autocommit disabled retains shared workspace", optionBits: OPTION_NOT_AUTOCOMMIT},
		{name: "DATA BRANCH retains RC owner fence", dataBranch: true, want: timestamp.Timestamp{PhysicalTime: ownerTS.PhysicalTime}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			caller, owner := mock_frontend.NewMockTxnOperator(ctrl), mock_frontend.NewMockTxnOperator(ctrl)
			caller.EXPECT().Txn().Return(pbtxn.TxnMeta{Isolation: pbtxn.TxnIsolation_SI}).AnyTimes()
			caller.EXPECT().SnapshotTS().Return(callerTS).AnyTimes()
			owner.EXPECT().Txn().Return(pbtxn.TxnMeta{Isolation: pbtxn.TxnIsolation_RC}).AnyTimes()
			owner.EXPECT().SnapshotTS().Return(ownerTS).AnyTimes()
			ses := newFeatureLimitTestSession(t)
			ses.proc.Base.TxnOperator = caller
			ses.txnHandler = &TxnHandler{optionBits: test.optionBits}
			bh := &backExec{backSes: &backSession{
				feSessionImpl:      feSessionImpl{txnHandler: &TxnHandler{txnOp: owner}},
				forcePessimisticRC: true, cloneSnapshotUsesBackgroundTxn: true,
			}}
			ctx := context.WithValue(context.Background(), dataBranchCloneLockCtxKey{}, test.dataBranch)
			readTS, err := readCloneSourceSnapshot(ctx, ses, bh)
			require.NoError(t, err)
			restoreTS := generatedCloneRestoreSnapshotTS(ses, readTS)
			require.Equal(t, test.want, restoreTS)
			original, err := parsers.ParseOne(ctx, dialect.MYSQL, "create table target.copy_t clone source.src", 1)
			require.NoError(t, err)
			defer original.Free()
			rendered := cloneTableRestoreSQL(original.(*tree.CloneTable), restoreTS)
			parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, rendered, 1)
			require.NoError(t, err)
			defer parsed.Free()
			hint := parsed.(*tree.CloneTable).SrcTable.AtTsExpr
			if restoreTS.IsEmpty() {
				require.Nil(t, hint, "shared source reads must not create a separate snapshot operator")
				return
			}
			compiler := &cloneHintCompilerContext{
				MockCompilerContext: sqlplan.NewMockCompilerContext(false, newPlanTestProcess(t)),
				snapshot:            &plan.Snapshot{TS: &restoreTS, Tenant: &plan.SnapshotTenant{TenantID: 17}},
			}
			resolved, err := sqlplan.NewQueryBuilder(plan.Query_INSERT, compiler, false, true).ResolveTsHint(hint)
			require.NoError(t, err)
			require.Equal(t, test.want, *resolved.TS)
			require.Equal(t, uint32(17), resolved.Tenant.TenantID)
		})
	}
}
