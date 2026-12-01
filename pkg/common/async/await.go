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

package async

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/samber/lo"
)

// Await runs already-admitted work that may outlive the caller. Work always
// runs, with the caller's cancellation and deadline but without query-owned
// values. The worker discards unclaimed results before releasing admission.
// The worker owns the mandatory release and optional discard callbacks.
func Await[T any](ctx context.Context, release func(), work func(context.Context) (T, error), discard func(T)) (T, error) {
	var workerCtx context.Context
	var cancel context.CancelFunc
	if deadline, ok := ctx.Deadline(); ok {
		workerCtx, cancel = context.WithDeadlineCause(context.Background(), deadline, context.DeadlineExceeded)
	} else {
		workerCtx, cancel = context.WithCancel(context.Background())
	}
	defer cancel()
	if ctx.Err() != nil {
		cancel()
	}

	type result struct {
		value T
		err   error
	}
	ready := make(chan result)
	var accepted chan bool
	if discard != nil {
		accepted = make(chan bool, 1)
	}
	go func() {
		defer release()
		var out result
		if p, ok := lo.TryWithErrorValue(func() error {
			out.value, out.err = work(workerCtx)
			return nil
		}); !ok {
			out.err = moerr.ConvertPanicError(workerCtx, p)
		}
		// When the worker's timer fires first, leave the SQL error to the
		// caller's timer and its statement-specific cancellation cause.
		if workerCtx.Err() == nil {
			select {
			case ready <- out:
				if accepted == nil || <-accepted {
					return
				}
			case <-workerCtx.Done():
			}
		}
		if discard != nil {
			discard(out.value)
		}
	}()

	var zero T
	select {
	case out := <-ready:
		if err := ctx.Err(); err != nil {
			out.err = err
		}
		if accepted != nil {
			accepted <- out.err == nil
		}
		if out.err != nil {
			return zero, out.err
		}
		return out.value, nil
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}
