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

package engine

import "context"

type collectChangesKeepTrailingDeletesKey struct{}

// WithCollectChangesKeepTrailingDeletes requests that CollectChanges retain the
// trailing DELETE for a primary key whose operations inside the requested range
// start with an INSERT and end with a DELETE.
//
// Coalescing this pair is only sound when the consumer's materialized state
// matches the table at the range start. CDC can replay a range after its sink
// transaction committed but before the durable watermark was published, so
// the sink may already contain the INSERT. An index copied by DATA BRANCH can
// likewise hold the key before the clone's own INSERT enters the range.
// Keeping the final DELETE lets both consumers converge.
func WithCollectChangesKeepTrailingDeletes(ctx context.Context) context.Context {
	if ctx == nil {
		return nil
	}
	return context.WithValue(ctx, collectChangesKeepTrailingDeletesKey{}, true)
}

// CollectChangesKeepTrailingDeletesFromContext reports whether CollectChanges
// must retain the trailing DELETE of an insert-then-delete primary key.
func CollectChangesKeepTrailingDeletesFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	keep, _ := ctx.Value(collectChangesKeepTrailingDeletesKey{}).(bool)
	return keep
}
