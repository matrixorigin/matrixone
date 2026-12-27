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

package materialized

import (
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

func makeRetirementTestBatch(t *testing.T, mp *mpool.MPool, val int64) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	vec := vector.NewVec(types.T_int64.ToType(), mp)
	require.NoError(t, vector.AppendFixed(vec, val, false, mp))
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	return bat
}

func TestSourceOnAllReadersReleasedAndSkipAppend(t *testing.T) {
	mp := mpool.MustNewZero()
	defer func() { require.Equal(t, int64(0), mp.CurrNB()) }()

	src := NewSource(2)
	var notifyCount atomic.Int32
	var bytesInCallback int64
	src.SetOnAllReadersReleased(func() {
		notifyCount.Add(1)
		// Must not deadlock when calling a locking Source method inside the callback.
		bytesInCallback = src.CurrentBytes()
	})

	// Generation 1
	require.NoError(t, src.Begin(mp))
	bat := makeRetirementTestBatch(t, mp, 10)
	require.NoError(t, src.Append(bat))
	bat.Clean(mp)
	require.Greater(t, src.CurrentBytes(), int64(0))

	src.ReleaseReader(0)
	require.Equal(t, int32(0), notifyCount.Load())

	// Idempotent duplicate release on reader 0 must not trigger callback.
	src.ReleaseReader(0)
	require.Equal(t, int32(0), notifyCount.Load())

	src.ReleaseReader(1)
	require.Equal(t, int32(1), notifyCount.Load())
	require.Greater(t, bytesInCallback, int64(0))

	// AppendWithStats after all readers released skips cloning/spilling.
	bat2 := makeRetirementTestBatch(t, mp, 20)
	beforeBytes := src.CurrentBytes()
	stats, err := src.AppendWithStats(bat2)
	bat2.Clean(mp)
	require.NoError(t, err)
	require.Equal(t, beforeBytes, stats.RetainedBytes)
	require.Equal(t, int64(0), stats.SpilledBytes)

	src.Finish(nil)
	src.Close()
	require.Equal(t, int64(0), mp.CurrNB())

	// Generation 2: Begin resets allReadersNotified for prepared-statement reuse.
	require.NoError(t, src.Begin(mp))
	require.NoError(t, src.ShareReader(0, 2))
	src.ReleaseReader(0)
	require.Equal(t, int32(1), notifyCount.Load())
	src.ReleaseReader(1)
	require.Equal(t, int32(1), notifyCount.Load())
	src.ReleaseReader(0)
	require.Equal(t, int32(2), notifyCount.Load())

	src.Finish(nil)
	src.Close()
}
