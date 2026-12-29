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

// PreferLocalStreams compares retaining independent senders with coalescing
// them before a local repartition. Each sender has a routing tail per bucket
// and a spool with one slot per receiver. Require enough projected data for
// at least one turn of those buffers. Charge each input at most a quarter of
// the remaining query budget, leaving half for the join and upstream work.
// This is a placement bound; actual allocations still require admission.
func PreferLocalStreams(payload, batch Quantity, streams, buckets int, available uint64) bool {
	if streams < 2 || streams > buckets || !payload.valid() || !batch.valid() || batch.Value <= 0 {
		return false
	}
	queues := 2 * float64(streams) * float64(buckets) * batch.Value
	return queues <= float64(available/4) && payload.Value >= queues
}
