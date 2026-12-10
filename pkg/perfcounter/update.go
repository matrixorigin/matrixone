// Copyright 2023 Matrix Origin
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

package perfcounter

import (
	"context"
)

// Update applies fn to every counter set an update under ctx counts toward:
// the sets of whoever requested the work (requesters), the sets attached to
// ctx, extraCounterSets, and the global set. Under a context bound to a Batch,
// the requester sets are still updated at once, and the rest is deferred to
// the batch's next flush.
func Update(ctx context.Context, fn func(*CounterSet), extraCounterSets ...*CounterSet) {
	if b, _ := ctx.Value(ctxKeyBinding{}).(*binding); b != nil {
		b.update(fn, extraCounterSets)
		return
	}
	for _, set := range requesters(ctx) {
		if set != nil {
			fn(set)
		}
	}
	counterSets, _ := ctx.Value(CtxKeyCounters).(CounterSets)
	updateShared(counterSets, fn, extraCounterSets)
}

// requesters returns the sets that account for whoever requested work under
// ctx: a plan-building or background request set, and the S3 request set.
func requesters(ctx context.Context) (sets [2]*CounterSet) {
	// Check if InternalExecutorKey is present in the context.
	// No action is taken when InternalExecutorKey is present.
	if ctx.Value(TxnExecutorKey{}) != nil {
		return
	}
	if ctx.Value(BackgroundExecutorKey{}) != nil {
		// Handling the usage of S3 resources when calling a function
		if counter, ok := ctx.Value(S3RequestKey{}).(*CounterSet); ok && counter != nil {
			sets[1] = counter
		}
		return
	}
	// If the InternalExecutorKey does not exist, it means that you are using a generic executor.
	if counter1, ok := ctx.Value(ExecPipelineMarkKey{}).(*CounterSet); ok && counter1 != nil {
		// No code here; At this stage, independent functions are used to statistically analyze S3 requests
	} else if counter2, ok := ctx.Value(CompilePlanMarkKey{}).(*CounterSet); ok && counter2 != nil {
		sets[0] = counter2
	} else if counter3, ok := ctx.Value(BuildPlanMarkKey{}).(*CounterSet); ok && counter3 != nil {
		sets[0] = counter3
	}
	// Handling the usage of S3 resources when calling a function
	if counter, ok := ctx.Value(S3RequestKey{}).(*CounterSet); ok && counter != nil {
		sets[1] = counter
	}
	return
}

// updateShared applies fn to the sets attached to a context (counterSets),
// then to each extra set not among them, then to the global set unless it is
// among them.
func updateShared(counterSets CounterSets, fn func(*CounterSet), extraCounterSets []*CounterSet) {
	for set := range counterSets {
		fn(set)
	}
	for _, set := range extraCounterSets {
		if set == nil {
			continue
		}
		if _, ok := counterSets[set]; ok {
			continue
		}
		fn(set)
	}
	if _, ok := counterSets[globalCounterSet]; !ok {
		fn(globalCounterSet)
	}

	// per table TODO
}
