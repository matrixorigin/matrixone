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

package util

import (
	"math"
	"time"
)

// ExponentialBackoff computes the delay for a one-based attempt. Non-positive initial
// delays default to 100ms, and multipliers that are not greater than one default to two.
// A positive maximum caps the delay before jitter is added. Unrepresentable
// delays saturate at the largest time.Duration. When random is nil,
// jitter uses the current time; callers may inject it for deterministic tests.
func ExponentialBackoff(attempt int, initial time.Duration, multiplier float64, maximum, jitter time.Duration, random func(time.Duration) time.Duration) time.Duration {
	result := initial
	if result <= 0 {
		result = 100 * time.Millisecond
	}

	if attempt > 1 {
		if multiplier <= 1 || math.IsNaN(multiplier) {
			multiplier = 2
		}
		delay := float64(result) * math.Pow(multiplier, float64(attempt-1))
		// Converting an out-of-range float can produce a negative duration,
		// which retry policies interpret as no wait.
		if delay >= float64(math.MaxInt64) {
			result = math.MaxInt64
		} else {
			result = time.Duration(delay)
		}
	}
	if maximum > 0 && result > maximum {
		result = maximum
	}

	if jitter > 0 {
		randFn := random
		if randFn == nil {
			randFn = func(max time.Duration) time.Duration {
				if max <= 0 {
					return 0
				}
				return time.Duration(time.Now().UnixNano() % int64(max))
			}
		}
		extra := randFn(jitter)
		if extra > math.MaxInt64-result {
			return math.MaxInt64
		}
		result += extra
	}
	return result
}
