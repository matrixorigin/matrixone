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

package checkpoint

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func TestSortAndDedupEntries(t *testing.T) {
	entry := func(start, end int64) *CheckpointEntry {
		return &CheckpointEntry{start: types.BuildTS(start, 0), end: types.BuildTS(end, 0)}
	}
	// A repeated range whose copies have another range of the same end between
	// them.
	got := sortAndDedupEntries([]*CheckpointEntry{
		entry(6, 9), entry(0, 5), entry(3, 5), entry(0, 5), entry(6, 9), entry(1, 2),
	})
	ranges := make([][2]int64, 0, len(got))
	for _, e := range got {
		ranges = append(ranges, [2]int64{e.start.Physical(), e.end.Physical()})
	}
	require.Equal(t, [][2]int64{{1, 2}, {0, 5}, {3, 5}, {6, 9}}, ranges)
	require.Empty(t, sortAndDedupEntries(nil))
}
