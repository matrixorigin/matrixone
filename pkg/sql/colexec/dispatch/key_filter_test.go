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

package dispatch

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestKeyFilterPrefix(t *testing.T) {
	for _, tc := range []struct {
		name     string
		batches  [][]int64
		null     bool
		limit    int32
		budget   uint64
		wantType int32
		wantRows []int64
		wantKeys []int64
	}{
		{name: "empty", limit: 2, budget: 1 << 20, wantType: message.RuntimeFilter_DROP},
		{name: "complete", batches: [][]int64{{3, 1}, {2}}, limit: 3, budget: 1 << 20,
			wantType: message.RuntimeFilter_IN, wantRows: []int64{3, 1, 2}, wantKeys: []int64{1, 2, 3}},
		{name: "null", batches: [][]int64{{0}}, null: true, limit: 2, budget: 1 << 20,
			wantType: message.RuntimeFilter_DROP, wantRows: []int64{0}},
		{name: "overflow", batches: [][]int64{{1}, {2, 3}}, limit: 2, budget: 1 << 20,
			wantType: message.RuntimeFilter_PASS, wantRows: []int64{1, 2, 3}},
		{name: "optional allocation failure", batches: [][]int64{{1, 2}}, limit: 2, budget: 8,
			wantType: message.RuntimeFilter_PASS, wantRows: []int64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			board := message.NewMessageBoard()
			proc.SetMessageBoard(board)
			registry, err := mpool.NewAllocationAccountRegistry(1, 64)
			require.NoError(t, err)
			account, err := registry.Open(tc.budget)
			require.NoError(t, err)
			var batches []*batch.Batch
			var d *Dispatch
			defer func() {
				board.CloseAndDrain()
				if d != nil {
					d.ctr = nil
					require.NoError(t, d.ClearAllocationAccount(account))
					d.Release()
				}
				for _, bat := range batches {
					bat.Clean(proc.Mp())
				}
				require.Zero(t, account.Seal().Used)
				_, err := registry.Finalize(account)
				require.NoError(t, err)
			}()

			for _, values := range tc.batches {
				input := batch.NewOffHeapWithSize(1)
				input.Vecs[0] = vector.NewOffHeapVecWithType(types.T_int64.ToType())
				batches = append(batches, input)
				for _, value := range values {
					require.NoError(t, vector.AppendFixed(input.Vecs[0], value, tc.null, proc.Mp()))
				}
				input.SetRowCount(len(values))
			}

			typ := plan.Type{Id: int32(types.T_int64)}
			spec := &plan.RuntimeFilterSpec{
				Tag: 1, UpperLimit: tc.limit, ProbeType: &typ,
				BuildExpr:   &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
				KeyEncoding: plan.RuntimeFilterKeyEncoding_RUNTIME_FILTER_KEY_RAW_V1,
			}
			d = NewArgument()
			d.KeyFilterSpecs = []*plan.RuntimeFilterSpec{spec}
			require.NoError(t, d.SetAllocationAccount(account))
			d.OpAnalyzer = process.NewAnalyzer(0, false, false, "key filter")
			var rows []int64
			d.ctr = &container{sendFunc: func(bat *batch.Batch, _ *Dispatch, _ *process.Process) (bool, error) {
				rows = append(rows, vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])...)
				return false, nil
			}}
			d.AppendChild(colexec.NewMockOperator().WithBatchs(batches))

			result, err := d.readKeyFilterPrefix(proc)
			require.NoError(t, err)
			if result.Batch != nil {
				rows = append(rows, vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])...)
			}
			require.Equal(t, tc.wantRows, rows)
			receiver := message.NewMessageReceiver([]int32{spec.Tag}, message.AddrBroadCastOnCurrentCN(), board)
			msgs, _, err := receiver.ReceiveMessage(false, proc.Ctx)
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			filter := msgs[0].(message.RuntimeFilterMessage)
			require.Equal(t, tc.wantType, filter.Typ)
			if tc.wantKeys != nil {
				keys := vector.NewVec(types.T_any.ToType())
				defer keys.Free(proc.Mp())
				require.NoError(t, keys.UnmarshalBinary(filter.Data))
				require.Equal(t, tc.wantKeys, vector.MustFixedColNoTypeCheck[int64](keys))
			}
		})
	}
}
