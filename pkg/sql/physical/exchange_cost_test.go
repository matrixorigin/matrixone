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

func TestPreferBuildDelivery(t *testing.T) {
	probe, build, resident, cap := Known(120), Known(40), Known(90), Known(100)
	require.True(t, PreferBuildDelivery(probe, build, resident, cap, 2))
	require.False(t, PreferBuildDelivery(probe, build, resident, cap, 3)) // equal traffic
	require.False(t, PreferBuildDelivery(probe, build, cap, cap, 2))
	require.False(t, PreferBuildDelivery(probe, Quantity{}, resident, cap, 2))
}

func TestExchangeNeedsKnownSavingsAndCapacity(t *testing.T) {
	ref := Transfer{Known(100), Known(250)}
	less := Transfer{Known(80), Known(230)}
	limit := Known(64)
	require.True(t, less.PreferTo(ref, limit, limit))
	for _, bad := range []Transfer{
		{Known(80), Known(250)}, {Known(110), Known(230)},
		{Quantity{}, Known(0)}, {Known(0), Known(math.MaxFloat64).Scale(2)},
		{Known(-1), Known(0)},
	} {
		require.False(t, bad.PreferTo(ref, Known(1), limit))
	}
	require.False(t, less.PreferTo(ref, Quantity{}, limit))
	require.False(t, less.PreferTo(ref, Known(65), limit))
	require.False(t, less.PreferTo(ref, Known(0), Known(0)))
}
