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

package table_scan

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// The tests in this file run on synctest's fake clock, so each sleep below is
// the only elapsed time.

const (
	testStorageWait = 2 * time.Second
	testDecodeTime  = 3 * time.Second
)

// storageTestReader serves one batch. It blocks on storage for testStorageWait,
// reported as the file service does, and then decodes for testDecodeTime.
type storageTestReader struct {
	lateMaterializationTestReader
	filtered bool
}

func (r *storageTestReader) load(ctx context.Context, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
	r.reads++
	if r.reads > 1 {
		return true, nil
	}
	wait := fileservice.ReadWaitTrackerFromContext(ctx)
	start := wait.Start()
	time.Sleep(testStorageWait)
	wait.Stop(start)
	time.Sleep(testDecodeTime)
	bat.SetRowCount(4)
	return false, vector.AppendFixedList(bat.Vecs[0], []int32{0, 1, 2, 3}, nil, mp)
}

func (r *storageTestReader) Read(ctx context.Context, _ []string, _ *pbplan.Expr, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
	return r.load(ctx, mp, bat)
}

func (r *storageTestReader) ReadWithFilter(ctx context.Context, _ []string, early []int, filter *engine.ReaderFilterRequest, mp *mpool.MPool, bat *batch.Batch) (bool, error) {
	r.filtered = true
	end, err := r.load(ctx, mp, bat)
	if end || err != nil {
		return end, err
	}
	_, err = filter.Apply(bat, early)
	return false, err
}

// Only the time blocked on storage is a scan's wait. Decoding is its work.
func TestScanSeparatesStorageWaitFromDecode(t *testing.T) {
	intType := types.T_int32.ToType()
	for _, tc := range []struct {
		name    string
		filters []*pbplan.Expr
		rows    int
	}{
		{"whole batch", nil, 4},
		{"filter in the reader", []*pbplan.Expr{lateTestCompare(t, ">", 0, 1)}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProc(t)
			reader := &storageTestReader{}
			scan := &TableScan{
				Reader:      reader,
				Attrs:       []string{"k"},
				Types:       []pbplan.Type{plan.MakePlan2Type(&intType)},
				FilterExprs: tc.filters,
			}
			t.Cleanup(func() {
				scan.Free(proc, false, nil)
				proc.Free()
				require.Zero(t, proc.GetMPool().CurrNB())
			})
			require.NoError(t, scan.Prepare(proc))

			synctest.Test(t, func(t *testing.T) {
				result, err := vm.Exec(scan, proc)
				require.NoError(t, err)
				require.Equal(t, tc.rows, result.Batch.RowCount())
				result, err = vm.Exec(scan, proc)
				require.NoError(t, err)
				require.Nil(t, result.Batch)
			})
			require.Equal(t, len(tc.filters) > 0, reader.filtered)

			stats := scan.OpAnalyzer.GetOpStats()
			require.Equal(t, int64(testStorageWait), stats.ResourceWaitNS[resource.WaitFilesystem])
			require.Equal(t, int64(testStorageWait), stats.WaitTimeConsumed)
			require.Equal(t, int64(testDecodeTime), stats.TimeConsumed)
			require.Zero(t, stats.ResourceQuality)
			scan.Reset(proc, false, nil)
		})
	}
}

// A scan is idle until the build side publishes its runtime filter.
func TestScanRecordsLocalDomainWait(t *testing.T) {
	parent := testutil.NewProc(t)
	defer parent.Free()
	synctest.Test(t, func(t *testing.T) {
		// The contexts and channels a goroutine blocks on must belong to the
		// bubble for its clock to advance.
		proc := parent.NewNoContextChildProc(0)
		proc.BuildPipelineContext(parent.GetTopContext())
		defer proc.Cancel(nil)
		domain, _ := runtimefilter.NewLocalDomain(types.T_int32, 1000, 1, 1, 1000)
		defer domain.Close()
		scan := &TableScan{}
		scan.OpAnalyzer = process.NewAnalyzer(0, false, false, opName)
		scan.ctr.domainProbes = []localDomainProbeState{{domain: domain}}

		time.AfterFunc(time.Second, domain.Disable)
		for range 2 { // the second call finds the filter decided
			scan.OpAnalyzer.Start()
			require.NoError(t, scan.waitLocalDomains(proc))
			scan.OpAnalyzer.Stop()
		}

		stats := scan.OpAnalyzer.GetOpStats()
		require.Equal(t, int64(time.Second), stats.WaitTimeConsumed)
		require.Equal(t, int64(time.Second), stats.ResourceWaitNS[resource.WaitOther])
		require.Zero(t, stats.TimeConsumed)
	})
}
