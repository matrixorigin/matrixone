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

package compile

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// Unlike an expanded rollup, the ordered aggregate can emit grouping-marked
// NULLs with every plan flag active. This is a local equality-domain check,
// not an additional wire protocol requirement.
func queryMayProduceGroupingSentinels(q *plan.Query) bool {
	return slices.ContainsFunc(q.GetNodes(), func(n *plan.Node) bool {
		if n == nil {
			return false
		}
		_, expanded := plan2.DecodeGroupingSetExpandOption(n.ExtraOptions)
		return expanded || slices.Contains(n.GroupingFlag, false) || plan2.IsSortRollupOption(n.ExtraOptions)
	})
}
