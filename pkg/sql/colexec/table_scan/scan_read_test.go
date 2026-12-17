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
	"encoding/json"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type diagnosticReader struct {
	lateMaterializationTestReader
	read func(*perfcounter.ScanReadStats) error
}

func (r *diagnosticReader) Read(ctx context.Context, _ []string, _ *pbplan.Expr, _ *mpool.MPool, _ *batch.Batch) (bool, error) {
	return true, r.read(perfcounter.ScanReads(ctx))
}

func TestScanReadStatsExport(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	reader := &diagnosticReader{}
	scan := &TableScan{Reader: reader}
	require.NoError(t, scan.Prepare(proc))
	defer scan.Free(proc, false, nil)
	var first *perfcounter.ScanReadStats
	reader.read = func(s *perfcounter.ScanReadStats) error {
		first = s
		s.RecordEviction(11, 3)
		s.Add(perfcounter.DiskCacheReadNS, 17)
		return nil
	}
	_, err := vm.Exec(scan, proc)
	require.NoError(t, err)
	failure := errors.New("read failure")
	reader.read = func(s *perfcounter.ScanReadStats) error {
		first.Add(perfcounter.S3ReadNS, 1000)
		s.RecordEviction(2, 7)
		s.Add(perfcounter.DiskCacheReadNS, 5)
		return failure
	}
	_, err = vm.Exec(scan, proc)
	require.ErrorIs(t, err, failure)
	stats := scan.OpAnalyzer.GetOpStats()
	op := models.PhyOperator{OpName: "TableScan", OpStats: stats.CloneForExport()}
	encoded, err := json.Marshal(op)
	require.NoError(t, err)
	var decoded models.PhyOperator
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, map[string]int64{
		"DiskCacheReadNS": 22, "EvictionLockCount": 2, "EvictionLockWaitNS": 13, "EvictionLockWaitMaxNS": 11, "EvictionWorkNS": 10,
	}, decoded.OpStats.ExtraStats)
	scan.Reset(proc, false, nil)
	require.NoError(t, scan.Prepare(proc))
	require.Empty(t, scan.OpAnalyzer.GetOpStats().ExtraStats)
}

func BenchmarkScanReadStats(b *testing.B) {
	ctx := b.Context()
	var op process.OperatorStats
	b.ReportAllocs()
	for b.Loop() {
		rctx, s := perfcounter.WithScanReadStats(ctx)
		reads := perfcounter.ScanReads(rctx)
		reads.End(perfcounter.MemoryCacheReadNS, reads.Start())
		s.Export(&op)
	}
}
