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

package table_scan

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/stretchr/testify/require"
)

// stalledContext holds up its caller in the second call of Err: a fill makes
// the first one while it reads the keys and the second after its announcement.
type stalledContext struct {
	context.Context
	calls            atomic.Int32
	stalled, release chan struct{}
}

func (c *stalledContext) Err() error {
	if c.calls.Add(1) == 2 {
		close(c.stalled)
		<-c.release
	}
	return c.Context.Err()
}

// A scan that meets a stalled fill waits for it. It must not read a block
// without the filter: the block's payload does not fit the memory, the rows that
// pass do.
func TestScanWaitsForAStalledFill(t *testing.T) {
	const rows, members, blocks = 8192, 40, 3
	for _, cancel := range []bool{false, true} {
		mp, err := mpool.NewMPool("stalled_fill", 5<<20, mpool.NoFixed)
		require.NoError(t, err)
		proc := domainOnlyProcessWithPool(t, mp)
		setup := domainOnlyProcess(t)
		fs := testutil.NewSharedFS()
		reader := &storedBlocksReader{fs: fs, columns: 3, blocks: make([]objectio.BlockInfo, blocks)}
		for block := range reader.blocks {
			reader.blocks[block] = writeStoredBlock(t, fs, setup.Mp(), rows, func(i int) (int32, int32, []byte) {
				return int32(i), int32(i), bytes.Repeat([]byte{'a'}, 1024)
			})
		}
		scan, domain := domainOnlyScan(t, proc, 3, members)
		t.Cleanup(scan.Release)
		t.Cleanup(domain.Close)
		domain.PlanBitmap()
		scan.Reader = reader
		require.NoError(t, scan.Prepare(proc))

		build := batch.NewWithSize(1)
		build.Vecs[0] = vector.NewVec(types.T_int32.ToType(), setup.Mp())
		probe := vector.NewVec(types.T_int32.ToType(), setup.Mp())
		defer probe.Free(setup.Mp())
		for i := range rows {
			if i < members {
				require.NoError(t, vector.AppendFixed(build.Vecs[0], int32(i), false, setup.Mp()))
			}
			require.NoError(t, vector.AppendFixed(probe, int32(i), false, setup.Mp()))
		}
		build.SetRowCount(members)
		table := message.NewJoinMap(message.GroupSels{}, nil, nil, nil, []*batch.Batch{build}, setup.Mp())
		table.IncRef(1)
		defer table.Free()
		domain.AddProbeRows(1 << 28)
		domain.OfferTable(table, 0, members)
		bloom, _, err := domain.Wait(proc.Ctx)
		require.NoError(t, err)

		ctx := &stalledContext{Context: context.Background(), stalled: make(chan struct{}), release: make(chan struct{})}
		filler := domain.NewProbe(bloom)
		var wg sync.WaitGroup
		wg.Go(func() {
			mask := make([]uint8, rows)
			for i := range int64(5) { // the counts of four batches decide before the fifth
				filler.Test(ctx, probe, mask, (i+1)*rows, nil)
			}
		})
		<-ctx.stalled
		if cancel {
			var stop context.CancelFunc
			proc.Ctx, stop = context.WithCancel(proc.Ctx)
			time.AfterFunc(20*time.Millisecond, stop)
			_, err := vm.Exec(scan, proc)
			require.ErrorIs(t, err, context.Canceled)
			close(ctx.release)
		} else {
			time.AfterFunc(20*time.Millisecond, func() { close(ctx.release) })
			kept := 0
			for {
				result, err := vm.Exec(scan, proc)
				require.NoError(t, err)
				if result.Batch == nil {
					break
				}
				kept += result.Batch.RowCount()
			}
			require.GreaterOrEqual(t, kept, blocks*members)
			require.Less(t, kept, rows/10)
			require.Equal(t, blocks, reader.members)
			require.Zero(t, reader.plain)
		}
		wg.Wait()
		scan.Free(proc, false, nil)
	}
}
