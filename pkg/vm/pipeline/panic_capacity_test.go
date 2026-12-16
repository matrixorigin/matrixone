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

package pipeline

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// A DICT vector expanded for a SQL column panics when the allocation account
// rejects the expansion. The recovered pipeline error must still be a
// retryable capacity rejection, not an unclassified internal panic (#34851).
// FLAT and DICT columns, each with too little and enough budget.
func TestRecoveredFlattenKeepsCapacityError(t *testing.T) {
	const rows = 8192
	cache := mpool.MustNewZero()
	query := mpool.MustNewZero()
	typ := types.T_int32.ToType()
	src := vector.NewVec(typ, cache)
	for i := 0; i < rows; i++ {
		require.NoError(t, vector.AppendFixed(src, int32(i%7), false, cache))
	}
	dict := vector.NewVec(typ, cache)
	ok, err := vector.EncodeDict(dict, src, cache)
	require.NoError(t, err)
	require.True(t, ok)

	for _, tc := range []struct {
		name   string
		input  *vector.Vector
		limit  uint64
		reject bool
	}{
		{"flat small budget", src, 16 << 10, false},
		{"flat enough budget", src, 64 << 10, false},
		{"dict small budget", dict, 16 << 10, true},
		{"dict enough budget", dict, 64 << 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bs, err := tc.input.MarshalBinary()
			require.NoError(t, err)
			reg, err := mpool.NewAllocationAccountRegistry(1, 64)
			require.NoError(t, err)
			account, err := reg.Open(tc.limit)
			require.NoError(t, err)
			q, err := query.WithAccount(account, mpool.AllocationOwnerSelection, 1, mpool.AllocationCapacityClassDefault)
			require.NoError(t, err)

			var v vector.Vector
			require.NoError(t, v.UnmarshalBinary(bs))
			v.ChargeFlattenTo(q)
			err = RunWithPanicRecovery(context.Background(), func() error {
				vector.NewSQLColumn(&v)
				return nil
			})
			if tc.reject {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity))
				require.True(t, mpool.IsRetryableAllocationCapacity(err))
				require.ErrorContains(t, err, mpool.ErrAllocationAccountCapacity.Error())
				// Flatten, which has an error result, returns the rejection.
				require.ErrorIs(t, v.Flatten(), mpool.ErrAllocationAccountCapacity)
				require.True(t, v.IsDict())
			} else {
				require.NoError(t, err)
				col := vector.MustFixedColNoTypeCheck[int32](&v)
				require.Len(t, col, rows)
				for i, x := range col {
					require.Equal(t, int32(i%7), x)
				}
				if tc.input == dict {
					v.Free(q)
				}
			}
			require.Zero(t, query.CurrNB())
			account.Seal()
			_, err = reg.Finalize(account)
			require.NoError(t, err)
		})
	}
	src.Free(cache)
	dict.Free(cache)
	require.Zero(t, cache.CurrNB())
}
