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

package process

import (
	"context"
	"errors"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// IsCancellation reports whether every leaf is a cancellation or deadline.
func IsCancellation(err error) bool {
	return IsCancellationFrom(err, nil)
}

// IsCancellationFrom requires every leaf to match the context error. A nil
// target accepts either context error. QueryInterrupted carries no narrower
// distinction on the wire. A substantive sibling always survives a join.
func IsCancellationFrom(err, target error) bool {
	switch e := err.(type) {
	case nil:
		return false
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		for _, child := range children {
			if !IsCancellationFrom(child, target) {
				return false
			}
		}
		return len(children) != 0
	case interface{ Unwrap() error }:
		if child := e.Unwrap(); child != nil {
			return IsCancellationFrom(child, target)
		}
	}
	if moerr.IsMoErrCode(err, moerr.ErrQueryInterrupted) {
		return true
	}
	if target != nil {
		return errors.Is(err, target)
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// ResolvePipelineError classifies cancellation before cleanup changes the
// contexts. The bool reports whether the error was attributed to a context.
// A nil result with true denotes a local stop while the query is still live.
func ResolvePipelineError(err error, pipelineCtx, queryCtx context.Context) (error, bool) {
	if err == nil || pipelineCtx == nil || pipelineCtx.Err() == nil {
		return err, false
	}
	if queryCtx != nil && queryCtx.Err() != nil {
		// A query timeout's cause is diagnostic. Preserve DeadlineExceeded
		// even when a child only observed cancellation.
		if queryCtx.Err() == context.DeadlineExceeded {
			if IsCancellation(err) {
				return context.DeadlineExceeded, true
			}
			return err, false
		}
		if !IsCancellationFrom(err, queryCtx.Err()) {
			return err, false
		}
		return context.Cause(queryCtx), true
	}
	if !IsCancellationFrom(err, pipelineCtx.Err()) {
		return err, false
	}
	cause := context.Cause(pipelineCtx)
	if IsCancellation(cause) && queryCtx != nil && queryCtx.Err() == nil {
		return nil, true
	}
	return cause, true
}
