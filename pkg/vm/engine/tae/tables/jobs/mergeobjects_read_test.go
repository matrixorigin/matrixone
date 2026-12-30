// Copyright 2021 Matrix Origin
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

package jobs

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/stretchr/testify/require"
)

type mergePolicyProbe struct {
	handle.Object
	policy fileservice.Policy
}

func (p *mergePolicyProbe) Scan(ctx context.Context, _ **batch.BatchWithDeletes, _ uint16, _ []int, _ *mpool.MPool) error {
	p.policy = fileservice.GetFileServicePolicy(ctx)
	return context.Canceled
}

func (p *mergePolicyProbe) HybridScan(ctx context.Context, _ **batch.BatchWithDeletes, _ uint16, _ []int, _ *mpool.MPool) error {
	p.policy = fileservice.GetFileServicePolicy(ctx)
	return context.Canceled
}

func TestMergeObjectsBlockReadPolicy(t *testing.T) {
	db := catalog.NewSystemDBEntry(&catalog.Catalog{})
	probe := &mergePolicyProbe{}
	task := &mergeObjectsTask{
		tableEntry:       catalog.NewSystemTableEntry(db, 100, catalog.MockSchema(5, 0)),
		mergedObjs:       []*catalog.ObjectEntry{nil},
		mergedObjsHandle: []handle.Object{probe},
		tnDataBats:       make([]*batch.BatchWithDeletes, 1),
		nMergedBlk:       []int{0},
		blkCnt:           []int{1},
	}
	for _, tombstone := range []bool{false, true} {
		task.isTombstone = tombstone
		_, _, _, err := task.LoadNextBatch(t.Context(), 0, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, task.nMergedBlk[0])
		require.Equal(t, fileservice.Policy(fileservice.SkipAllCache), probe.policy&fileservice.SkipAllCache)
		require.Equal(t, !tombstone, probe.policy.Any(fileservice.SplitExpensiveRanges))
	}
}
