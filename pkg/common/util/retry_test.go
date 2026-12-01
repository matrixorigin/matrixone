// Copyright 2021 Matrix Origin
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

package util

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetryWithInterval(t *testing.T) {
	ctx := context.Background()
	errOp := errors.New("op")
	for _, stopAt := range []int{1, 3} {
		for _, want := range []error{nil, errOp} {
			n := 0
			err := RetryWithInterval(ctx, func() (bool, error) {
				n++
				if n < stopAt {
					return false, errors.New("retried")
				}
				return true, want
			}, time.Millisecond)
			require.Equal(t, want, err)
			require.Equal(t, stopAt, n)
		}
	}

	cause := errors.New("cause")
	cancelled, cancel := context.WithCancelCause(ctx)
	cancel(cause)
	err := RetryWithInterval(cancelled, func() (bool, error) { return false, nil }, time.Hour)
	require.Equal(t, cause, err)
}

func TestIdAllocator(t *testing.T) {
	require.Panics(t, func() { NewIdAllocator(0) })
	a := NewIdAllocator(10)
	require.Equal(t, uint64(9), a.Get())
	require.Equal(t, uint64(10), a.Alloc())
	a.AdvanceTo(20)
	require.Equal(t, uint64(21), a.Alloc())
	a.AdvanceTo(5) // never goes back
	require.Equal(t, uint64(21), a.Get())
	a.SetStart(5)
	require.Equal(t, uint64(6), a.Alloc())
}
