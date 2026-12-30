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

package jobs

import (
	"context"
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/handle"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/mergesort"
	"github.com/stretchr/testify/require"
)

type mergeDropProbe struct{ handle.Object }

func (*mergeDropProbe) HybridScan(context.Context, **containers.Batch, uint16, []int, *mpool.MPool) error {
	return context.Canceled // indicates that the scan was reached
}

func TestMergeObjectsStopOnlyAfterCommittedDrop(t *testing.T) {
	for _, target := range []string{"table", "database"} {
		t.Run(target, func(t *testing.T) {
			db := catalog.NewSystemDBEntry(&catalog.Catalog{})
			tbl := catalog.NewSystemTableEntry(db, 100, catalog.MockSchema(1, 0))
			task := &mergeObjectsTask{
				tableEntry:       tbl,
				mergedObjs:       []*catalog.ObjectEntry{nil},
				mergedObjsHandle: []handle.Object{&mergeDropProbe{}},
				tnDataBats:       make([]*containers.Batch, 1),
				nMergedBlk:       []int{1},
				blkCnt:           []int{2},
			}
			drop := &tbl.GetLatestCommittedNodeLocked().DeletedAt
			if target == "database" {
				drop = &db.GetLatestCommittedNodeLocked().DeletedAt
			}
			// Simulate the catalog's deletion timestamp through intent, rollback
			// and commit. Only the committed drop may short-circuit the scan.
			for _, ts := range []types.TS{{}, txnif.UncommitTS, {}} {
				*drop = ts
				_, _, _, err := task.LoadNextBatch(context.Background(), 0, nil)
				require.ErrorIs(t, err, context.Canceled)
			}
			*drop = types.SystemDBTS.Next()
			for _, tombstone := range []bool{false, true} {
				task.isTombstone = tombstone
				_, _, _, err := task.LoadNextBatch(context.Background(), 0, nil)
				require.ErrorIs(t, err, mergesort.ErrMergeTargetDropped)
				require.NotErrorIs(t, err, mergesort.ErrNoMoreBlocks)
				require.Equal(t, 1, task.nMergedBlk[0])
			}
			// DROP after the last write but before transaction registration.
			transfer := &mergesort.TransferTable{BlockActive: []bool{true}}
			task.SetTransferTable(transfer)
			require.ErrorIs(t, task.checkMergeTarget(), mergesort.ErrMergeTargetDropped)
			require.Nil(t, transfer.BlockActive)
			require.Nil(t, task.transferTable)
		})
	}
}

func TestMergeObjectsPrepareNewWriterSequenceWrap(t *testing.T) {
	dataSchema := catalog.MockSchema(1, 0)
	for _, tc := range []struct {
		name        string
		schema      *catalog.Schema
		isTombstone bool
	}{
		{name: "data", schema: dataSchema},
		{name: "tombstone", schema: catalog.GetTombstoneSchema(dataSchema), isTombstone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &mergeObjectsTask{
				rt:          &dbutils.Runtime{}, // Preparing a writer does not access storage.
				schema:      tc.schema,
				isTombstone: tc.isTombstone,
				segmentID:   objectio.NewSegmentid(),
			}

			var writerNames []string
			for i, wantNum := range []uint16{0, math.MaxUint16, 0, 1} {
				if i == 1 {
					// Keep the first real name so a wrap in the same segment collides.
					task.num = math.MaxUint16
				}
				name := task.PrepareNewWriter().GetName()
				require.Equal(t, wantNum, name.Num(), "writer %d sequence", i)
				require.NotContains(t, writerNames, name.String(), "writer %d reused an output name", i)
				writerNames = append(writerNames, name.String())
				require.Equal(t, writerNames, task.createdOutputNames, "writer %d cleanup registration", i)
			}
		})
	}
}
