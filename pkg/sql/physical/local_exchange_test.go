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
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPreferLocalStreams(t *testing.T) {
	// Two senders to four buckets: 16 buffers at 10 bytes each.
	const available = 4 * 160
	require.True(t, PreferLocalStreams(Known(160), Known(10), 2, 4, available))
	require.False(t, PreferLocalStreams(Known(159), Known(10), 2, 4, available))
	require.False(t, PreferLocalStreams(Known(160), Known(10), 2, 4, available-1))
	require.False(t, PreferLocalStreams(Known(1e9), Known(10), 4, 2, 1<<30))
	for _, invalid := range []Quantity{{}, Known(0), Known(math.NaN()), Known(math.Inf(1))} {
		require.False(t, PreferLocalStreams(Known(160), invalid, 2, 4, available))
		require.False(t, PreferLocalStreams(invalid, Known(10), 2, 4, available))
	}
}
