// Copyright 2024 Matrix Origin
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

package colexec

import (
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// FlushAggregate publishes cuts from a successful flush to the current
// attempt. Compile discards that attempt's diagnostics if it retries.
func FlushAggregate(proc *process.Process, agg aggexec.AggFuncExec) ([]*vector.Vector, error) {
	warnings := proc.GetWarningDiagnosticBatch()
	if warnings == nil {
		return aggexec.FlushWithContext(proc.Ctx, agg)
	}
	vecs, cuts, err := aggexec.FlushWithGroupConcatWarnings(proc.Ctx, agg, warnings.RetentionLimit())
	if err != nil {
		return nil, err
	}
	for _, row := range cuts.Rows {
		warnings.AddWarning(moerr.ER_CUT_VALUE_GROUP_CONCAT, func() string {
			return fmt.Sprintf("Row %d was cut by GROUP_CONCAT()", row)
		})
	}
	if omitted := cuts.Count - uint64(len(cuts.Rows)); omitted > 0 {
		warnings.AppendBatch(omitted, nil)
	}
	return vecs, nil
}
