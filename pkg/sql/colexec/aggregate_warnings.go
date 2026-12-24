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
	if agg.AggID() != aggexec.AggIdOfGroupConcat {
		return aggexec.FlushWithContext(proc.Ctx, agg)
	}
	warnings := proc.GetWarningDiagnosticBatch()
	strict := proc.GroupConcatAttempt()
	// A strict write always needs the first cut, even with no warning
	// batch or max_error_count = 0.
	limit := 1
	if strict == nil {
		if warnings == nil {
			return aggexec.FlushWithContext(proc.Ctx, agg)
		}
		limit = warnings.RetentionLimit()
	}
	vecs, cuts, err := aggexec.FlushWithGroupConcatWarnings(proc.Ctx, agg, limit)
	if err != nil || cuts.Count == 0 {
		return vecs, err
	}
	if strict != nil {
		// Let downstream assignment errors take precedence. The operator
		// still owns the result vectors and their allocation pool.
		strict.Report(cuts.Rows[0], true)
		return vecs, nil
	}
	for _, row := range cuts.Rows {
		warnings.AddWarning(moerr.ER_CUT_VALUE_GROUP_CONCAT, func() string {
			return fmt.Sprintf("Row %d was cut by GROUP_CONCAT()", row)
		})
	}
	if omitted := cuts.Count - uint64(len(cuts.Rows)); omitted > 0 {
		warnings.AppendRemoteWarnings(omitted, nil, nil, omitted)
	}
	return vecs, nil
}
