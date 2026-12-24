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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/updateunique"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCompileClearResetsClientFoundRows(t *testing.T) {
	proc := testutil.NewProcess(t)
	c := NewCompile("test", "test", "", "", "", newStubEngine(), proc, nil, false, nil, time.Now())
	c.SetClientFoundRows(true)
	require.True(t, c.clientFoundRows)
	c.clear()
	require.False(t, c.clientFoundRows)
	require.Nil(t, c.updateChanged)
}

func TestCompileMultiTargetLockUpdateChangedAccumulates(t *testing.T) {
	proc := testutil.NewProcess(t)
	c := NewCompile("cn0", "test", "", "", "", newStubEngine(), proc, nil, false, nil, time.Now())
	txnOp := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
	txnOp.EXPECT().GetWorkspace().Return(nil).AnyTimes()
	c.proc.Base.TxnOperator = txnOp
	c.pn = &plan.Plan{Plan: &plan.Plan_Query{Query: &plan.Query{}}}
	c.anal = newAnalyzeModule()
	c.lockTables = make(map[uint64]*plan.LockTarget)
	t.Cleanup(c.Release)

	makeLockNode := func(tableID uint64, colPos int32, childID int32) *plan.Node {
		return &plan.Node{
			NodeType: plan.Node_LOCK_OP,
			Children: []int32{childID},
			LockTargets: []*plan.LockTarget{{
				TableId:            tableID,
				PrimaryColIdxInBat: 0,
				PrimaryColTyp:      plan.Type{Id: int32(types.T_int64)},
				RefreshTsIdxInBat:  -1,
			}},
			UpdateCountCtx: &plan.UpdateCountCtx{Column: colPos},
		}
	}
	valNode := func() *plan.Node {
		return &plan.Node{
			NodeType: plan.Node_VALUE_SCAN,
		}
	}
	nodes := []*plan.Node{
		valNode(),
		makeLockNode(101, 0, 0),
		valNode(),
		makeLockNode(102, 0, 2),
	}
	c.anal.qry = &plan.Query{Nodes: nodes}

	ss1, err := c.compilePlanScope(0, 1, nodes)
	require.NoError(t, err)
	require.Len(t, ss1, 1)
	cnt1, ok := ss1[0].RootOp.(*updateunique.Count)
	require.True(t, ok)

	ss2, err := c.compilePlanScope(1, 3, nodes)
	require.NoError(t, err)
	require.Len(t, ss2, 1)
	cnt2, ok := ss2[0].RootOp.(*updateunique.Count)
	require.True(t, ok)

	runCount := func(cnt *updateunique.Count, weights ...uint64) {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_uint64.ToType())
		for _, w := range weights {
			require.NoError(t, vector.AppendFixed(bat.Vecs[0], w, false, proc.Mp()))
		}
		bat.SetRowCount(len(weights))
		child := colexec.NewMockOperator().WithBatchs([]*batch.Batch{bat})
		cnt.ResetChildren()
		cnt.AppendChild(child)
		require.NoError(t, cnt.Prepare(proc))
		for {
			res, err := cnt.Call(proc)
			require.NoError(t, err)
			if res.Batch == nil {
				break
			}
		}
		cnt.Free(proc, false, nil)
		child.Free(proc, false, nil)
		bat.Clean(proc.Mp())
	}

	runCount(cnt1, 1, 0, 1) // target 1: 2 changed out of 3
	runCount(cnt2, 0, 1)    // target 2: 1 changed out of 2
	require.NotNil(t, c.updateChanged)
	require.Equal(t, uint64(3), c.updateChanged.Load())

	ss1[0].release()
	ss2[0].release()
}
