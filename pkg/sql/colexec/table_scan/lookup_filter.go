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
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// AllowLookupFilterRetirement is for a prepared scan feeding a lookup
// join. Its single runtime IN filter is redundant with the join equality.
// A skewed key list can select almost the entire table. Stop testing it
// when the scan has returned at least three quarters of the rows tested.
// The next Prepare starts over. Other scans keep their usual executors.
func (tableScan *TableScan) AllowLookupFilterRetirement() {
	if len(tableScan.ctr.runtimeFilterExecutors) != 1 || len(tableScan.ctr.allFilterExecutors) != 1 {
		return
	}
	tableScan.ctr.allFilterExecutors[0] = &lookupFilter{
		ExpressionExecutor: tableScan.ctr.runtimeFilterExecutors[0],
		scan:               tableScan,
		before:             tableScan.OpAnalyzer.GetOpStats().OutputRows,
	}
}

type lookupFilter struct {
	colexec.ExpressionExecutor
	scan           *TableScan
	before, tested int64
}

func (f *lookupFilter) Eval(proc *process.Process, batches []*batch.Batch, sel *bitmap.Bitmap) (*vector.Vector, error) {
	// Output counts only completed calls. Batches still buffered by
	// the scan can delay retirement, never overstate the hit rate.
	if f.tested >= colexec.DefaultBatchSize && f.scan.OpAnalyzer.GetOpStats().OutputRows-f.before >= f.tested-f.tested/4 {
		// Finish the current batch. Only the evaluation list changes:
		// runtimeFilterExecutors still owns the executor until Reset.
		f.scan.ctr.allFilterExecutors = nil
	}
	f.tested += int64(batches[0].RowCount())
	return f.ExpressionExecutor.Eval(proc, batches, sel)
}
