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
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExponentialBackoffOverflow(t *testing.T) {
	const maxDelay = time.Duration(math.MaxInt64)
	const capDelay = 30 * time.Second
	jitter := func(time.Duration) time.Duration { return time.Millisecond }

	require.Equal(t, maxDelay-1, ExponentialBackoff(1, maxDelay-1, 2, 0, 0, nil))
	require.Equal(t, 2*time.Second, ExponentialBackoff(2, time.Second, math.NaN(), 0, 0, nil))
	for _, attempt := range []int{36, 37, 1025} {
		got := ExponentialBackoff(attempt, 200*time.Millisecond, 2, capDelay, 2*time.Millisecond, jitter)
		require.Equal(t, capDelay+time.Millisecond, got, "attempt %d", attempt)
	}
	require.Equal(t, maxDelay, ExponentialBackoff(64, time.Nanosecond, 2, 0, 0, nil))
	require.Equal(t, maxDelay, ExponentialBackoff(64, time.Nanosecond, 2, maxDelay-1, 2*time.Millisecond, jitter))
}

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
