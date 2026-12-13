// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aggexec

import "github.com/matrixorigin/matrixone/pkg/container/vector"

// StarCounter returns a read-only view of the live counts of agg when it
// is a COUNT(*) (Props.RowsOnly) that is not DISTINCT. The view takes the
// one-based id of a published Group.BatchFill, not a global index, and does
// not include a statistics partial result.
func StarCounter(agg AggFuncExec) (func(id uint64) int64, bool) {
	exec, ok := agg.(*groupAggExec)
	if !ok || !exec.def.Props.RowsOnly || exec.IsDistinct() {
		return nil, false
	}
	return func(id uint64) int64 {
		chunk, row := exec.getXY(id - 1)
		return vector.MustFixedColNoTypeCheck[int64](exec.state[chunk].vecs[0])[row]
	}, true
}
