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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestForceCopyAddColumnContext(t *testing.T) {
	require.False(t, ForceCopyAddColumnRequested(nil))
	require.False(t, ForceCopyAddColumnRequested(context.Background()))

	fromNil := ForceCopyAddColumn(nil)
	require.NotNil(t, fromNil)
	require.True(t, ForceCopyAddColumnRequested(fromNil))

	type testKey struct{}
	parent := context.WithValue(context.Background(), testKey{}, "kept")
	forced := ForceCopyAddColumn(parent)
	require.False(t, ForceCopyAddColumnRequested(parent))
	require.True(t, ForceCopyAddColumnRequested(forced))
	require.Equal(t, "kept", forced.Value(testKey{}))

	child, cancel := context.WithCancel(forced)
	defer cancel()
	require.True(t, ForceCopyAddColumnRequested(child))
}

func TestInstantAddCopyFallbackError(t *testing.T) {
	require.False(t, IsInstantAddCopyFallback(nil))
	require.False(t, IsInstantAddCopyFallback(errors.New("unrelated")))

	require.True(t, IsInstantAddCopyFallback(ErrInstantAddCopyFallback))
	require.Same(t, ErrInstantAddCopyFallback, NewInstantAddCopyFallback(""))
	require.NoError(t, errors.Unwrap(ErrInstantAddCopyFallback))
	require.EqualError(t, ErrInstantAddCopyFallback, "instant add column requires whole-transaction copy fallback")

	annotated := NewInstantAddCopyFallback("concurrent publication")
	require.True(t, IsInstantAddCopyFallback(annotated))
	require.ErrorIs(t, annotated, ErrInstantAddCopyFallback)
	require.Contains(t, annotated.Error(), "concurrent publication")

	wrapped := fmt.Errorf("alter failed: %w", annotated)
	require.True(t, IsInstantAddCopyFallback(wrapped))

	joined := errors.Join(errors.New("secondary"), annotated)
	require.True(t, IsInstantAddCopyFallback(joined))
}
