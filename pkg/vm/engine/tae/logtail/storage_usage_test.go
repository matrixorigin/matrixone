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

package logtail

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/stretchr/testify/require"
)

func TestCompactedUsageAcrossBatches(t *testing.T) {
	meta := NewSnapshotMeta()
	meta.tableIDIndex[42] = &tableInfo{accountID: 1, dbID: 2, tid: 42}
	snapshots := NewSnapshotInfo()
	snapshots.tables[42] = []types.TS{types.BuildTS(5, 0)}
	usage := NewCompactedUsage(meta, snapshots, NewPitrInfo())
	memo := NewTNUsageMemo(nil)
	key := UsageData{AccId: 1, DbId: 2, TblId: 42, Size: 123, SnapshotSize: 7}
	memo.Replace(key)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	data := ckputil.NewObjectListBatch()
	defer data.Clean(mp)
	packer := types.NewPacker()
	defer packer.Close()
	add := func(id objectio.ObjectId, size uint32, drop int64) {
		t.Helper()
		stats := objectio.NewObjectStatsWithObjectID(&id, false, false, false)
		require.NoError(t, objectio.SetObjectStatsSize(stats, size))
		require.NoError(t, appendValToBatch(1, 2, 42, ckputil.ObjectType_Data, *stats,
			types.BuildTS(1, 0), types.BuildTS(drop, 0), packer, data, mp))
	}
	id := objectio.NewObjectid()
	add(id, 11, 10)
	usage.Collect(data)
	data.CleanOnlyData()
	add(id, 11, 10)
	add(id.Copy(1), 23, 8) // Same segment, different file number.
	add(objectio.NewObjectid(), 100, 5)
	usage.Collect(data)
	before, ok := memo.Get(key)
	require.True(t, ok)
	require.Equal(t, key, before)
	usage.Apply(memo)
	after, ok := memo.Get(key)
	require.True(t, ok)
	key.SnapshotSize = 34
	require.Equal(t, key, after)
	NewCompactedUsage(meta, snapshots, NewPitrInfo()).Apply(memo)
	after, ok = memo.Get(key)
	require.True(t, ok)
	require.Zero(t, after.SnapshotSize)
}
