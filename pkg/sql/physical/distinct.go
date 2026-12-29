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

package physical

// DistinctOwners sizes an already legal coordinator repartition. Repartition
// is not justified when even the estimated complete output fits in the
// smallest useful hash owner. Do not assume the estimate is a memory bound.
func DistinctOwners(lanes int, output, batch Quantity, threshold, floor, available uint64) int {
	if lanes < 2 || floor == 0 || threshold/floor < 3 ||
		!output.valid() || output.Value < float64(floor) || !batch.valid() || batch.Value <= 0 {
		return 1
	}
	// One threshold for DISTINCT and one for its parent, including the final
	// merge. Leave half the snapshot for recovery and the other live stages.
	// Two feeders each need a routing batch and a handoff batch per owner.
	if threshold > available/4 {
		return 1
	}
	lanes = int(min(uint64(lanes), threshold/floor-1))
	queueBudget := float64(available/2 - 2*threshold)
	if maxByQueue := queueBudget / (4 * batch.Value); maxByQueue < float64(lanes) {
		return max(1, int(maxByQueue))
	}
	return lanes
}
