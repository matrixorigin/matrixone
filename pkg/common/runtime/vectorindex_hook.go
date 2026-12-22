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

package runtime

import (
	"time"
)

// vectorIndexStaleCheckIntervalSetter overrides the vector/fulltext2 index cache's cross-CN
// freshness sweep cadence. It is a dependency-inversion hook: the cache registers its setter here
// at init and the query-service handler (mo_ctl SetVectorIndexFreshnessInterval) invokes it,
// so the query service does not import pkg/vectorindex/cache -- that edge closes a test import
// cycle through catalog/fileservice. nil until the cache package is linked into the binary.
var vectorIndexStaleCheckIntervalSetter func(time.Duration)

// RegisterVectorIndexStaleCheckIntervalSetter is called once by the cache package's init.
func RegisterVectorIndexStaleCheckIntervalSetter(fn func(time.Duration)) {
	vectorIndexStaleCheckIntervalSetter = fn
}

// SetVectorIndexStaleCheckInterval applies the override if the cache is linked; reports false otherwise
// (e.g. a component built without the cache). d<=0 restores the default cadence.
func SetVectorIndexStaleCheckInterval(d time.Duration) bool {
	if vectorIndexStaleCheckIntervalSetter != nil {
		vectorIndexStaleCheckIntervalSetter(d)
		return true
	}
	return false
}
