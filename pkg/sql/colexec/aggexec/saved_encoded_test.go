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

package aggexec

import (
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// An encoder must append exactly the bytes its Size says, and its errors
// stop both the preflight and Step before anything is saved.
func TestSavedEncoderContract(t *testing.T) {
	failed := errors.New("encoder failed")
	cases := []struct {
		name string
		enc  RowEncoder
		want error
	}{
		{"short entry", RowEncoder{
			Size:   func(int) (int, error) { return 3, nil },
			Append: func(dst []byte, _ int) ([]byte, error) { return append(dst, 1), nil },
		}, mpool.ErrAllocationAccountInvariant},
		{"size error", RowEncoder{
			Size: func(int) (int, error) { return 0, failed },
		}, failed},
		{"append error", RowEncoder{
			Size:   func(int) (int, error) { return 1, nil },
			Append: func([]byte, int) ([]byte, error) { return nil, failed },
		}, failed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			registry, account, allocation := newTestAggregateAllocation(t)
			def := &AggregateDef{
				Name:   "encoded",
				Args:   []types.Type{types.T_int64.ToType()},
				Result: types.T_int64.ToType(),
				State: []StateColumn{{Kind: StateSavedArgs, Encode: func([]*vector.Vector) (RowEncoder, error) {
					return tc.enc, nil
				}}},
				Step:  SaveEncoded,
				Final: func(*States, int, *vector.Vector) error { return nil },
			}
			exec, err := newGroupAggExec(mp, 1, def, false)
			require.NoError(t, err)
			require.NoError(t, exec.SetAllocationAccount(allocation))
			require.NoError(t, exec.GroupGrow(1))
			arg := vector.NewVec(types.T_int64.ToType(), mp)
			require.NoError(t, vector.AppendFixed(arg, int64(7), false, mp))
			args := []*vector.Vector{arg}

			require.ErrorIs(t, exec.PreflightBatchFill(0, []uint64{1}, args), tc.want)
			require.ErrorIs(t, exec.BatchFill(0, []uint64{1}, args), tc.want)
			require.Zero(t, exec.states.SavedRows(0, 0))

			arg.Free(mp)
			exec.Free()
			require.NoError(t, exec.ClearAllocationAccount(allocation))
			finishTestAggregateAllocation(t, registry, account)
			require.Zero(t, mp.CurrNB())
		})
	}
}
