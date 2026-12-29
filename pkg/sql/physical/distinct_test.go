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

package physical

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDistinctOwners(t *testing.T) {
	// With a 400-byte threshold, three partials and the final merge
	// each have one 100-byte share. Queues consume 4 * 10 per owner.
	plan := func(output, batch Quantity, threshold, available uint64) int {
		return DistinctOwners(8, output, batch, threshold, 100, available)
	}
	require.Equal(t, 3, plan(Known(500), Known(10), 400, 1840))
	require.Equal(t, 2, plan(Known(500), Known(10), 400, 1839))
	require.Equal(t, 1, plan(Known(500), Known(10), 400, 1599))
	require.Equal(t, 1, plan(Known(500), Known(10), 299, 2000))
	require.Equal(t, 1, plan(Known(99), Known(10), 400, 2000))
	require.Equal(t, 1, plan(Quantity{}, Known(10), 400, 2000))
	require.Equal(t, 1, plan(Known(500), Quantity{}, 400, 2000))
}
