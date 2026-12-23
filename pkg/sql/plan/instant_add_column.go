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

package plan

import (
	"context"
	"errors"
	"fmt"
)

type forceCopyAddColumnContextKey struct{}

// ForceCopyAddColumn returns a context instructing the ALTER TABLE planner to
// bypass the implicit INSTANT ADD COLUMN path and build a COPY plan instead.
// The frontend whole-transaction fallback controller attaches this flag to T2
// after T1 rolls back cleanly on ErrInstantAddCopyFallback.
func ForceCopyAddColumn(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, forceCopyAddColumnContextKey{}, true)
}

// ForceCopyAddColumnRequested reports whether ctx requests forcing COPY mode
// for ALTER TABLE ... ADD COLUMN.
func ForceCopyAddColumnRequested(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	requested, _ := ctx.Value(forceCopyAddColumnContextKey{}).(bool)
	return requested
}

// ErrInstantAddCopyFallback is an internal sentinel returned when an implicit
// INSTANT ADD COLUMN attempt (T1) is disqualified at execution time and must be
// restarted cleanly in a brand-new COPY transaction (T2) by the frontend.
//
// Contract:
//   - pkg/sql/compile MUST NOT intercept this error into a statement-level
//     RollbackLastStatement retry; it must propagate out to frontend so T1
//     performs a full transaction rollback and releases all locks.
//   - pkg/frontend MUST NEVER leak this raw internal sentinel to SQL clients.
var ErrInstantAddCopyFallback = errors.New("instant add column requires whole-transaction copy fallback")

type instantAddCopyFallbackError struct {
	reason string
}

func (e *instantAddCopyFallbackError) Error() string {
	if e.reason == "" {
		return ErrInstantAddCopyFallback.Error()
	}
	return fmt.Sprintf("%s: %s", ErrInstantAddCopyFallback.Error(), e.reason)
}

func (e *instantAddCopyFallbackError) Unwrap() error {
	return ErrInstantAddCopyFallback
}

// NewInstantAddCopyFallback constructs an internal fallback sentinel error
// optionally annotated with a diagnostic reason explaining why the implicit
// INSTANT ADD attempt was disqualified.
func NewInstantAddCopyFallback(reason string) error {
	if reason == "" {
		return ErrInstantAddCopyFallback
	}
	return &instantAddCopyFallbackError{reason: reason}
}

// IsInstantAddCopyFallback reports whether err is or wraps
// ErrInstantAddCopyFallback.
func IsInstantAddCopyFallback(err error) bool {
	return errors.Is(err, ErrInstantAddCopyFallback)
}
