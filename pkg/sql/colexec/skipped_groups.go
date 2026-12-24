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

package colexec

import "github.com/matrixorigin/matrixone/pkg/container/vector"

// A scan can drop the rows of groups that fail the HAVING above it. The
// aggregation still has to know how many groups that were, because it chooses
// between a direct index and a hash table by the number of groups. The operator
// that dropped or routed them keeps the number, and its parent asks for it.

// SkippedGroupCounter is implemented by operators that can sit directly below
// an aggregation and leave out groups.
type SkippedGroupCounter interface {
	// TakeSkippedGroups returns the number of groups left out since the last
	// call. After a Call it covers every group left out before the rows of the
	// returned batch. Groups left out after the last batch may never be taken.
	TakeSkippedGroups() int64
}

// SkippedGroupKeys is implemented by operators that can sit directly below a
// local shuffle, which has to count the groups for each of its buckets.
type SkippedGroupKeys interface {
	// TakeSkippedGroupKeys returns the keys of the groups left out of the batch
	// that the last Call returned, or nil. The caller frees the vector, from
	// the vector's own pool, before it allocates memory for the batch.
	TakeSkippedGroupKeys() *vector.Vector
}
