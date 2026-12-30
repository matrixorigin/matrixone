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

func TestJoinDistributionCost(t *testing.T) {
	// Width = 8 bytes in a dense vector, 12 with retention.
	in := JoinInputs{Probe: Transfer{Known(800), Known(1200)}, ProbeRows: Known(100),
		Build: Transfer{Known(80), Known(120)}, BuildRows: Known(10)}
	budget, resident := Known(1000), Known(100)
	shuffle := in.Shuffle(.5, .5, resident)
	broadcast := in.Broadcast(2, resident)
	gather := in.Gather(.5, 0, resident)
	require.Equal(t, Known(55), shuffle.WorkRows)
	require.Equal(t, Known(20), broadcast.WorkRows)
	require.Equal(t, Known(150), gather.WorkRows)
	costs := JoinAlternatives{Shuffle: shuffle, Broadcast: broadcast, Gather: gather}
	require.Equal(t, Broadcast, costs.Choose(Shuffle, budget))
	require.Equal(t, Broadcast, costs.Choose(Gather, budget))
	require.Equal(t, Shuffle, costs.Choose(Shuffle, Known(200)), "all copies must fit strictly")
	costs[Broadcast] = in.Broadcast(8, resident)
	require.Equal(t, Shuffle, costs.Choose(Shuffle, budget), "serial merge or too many copies")
	costs[Gather] = in.Gather(0, .5, resident)
	require.Equal(t, Gather, costs.Choose(Shuffle, budget))
	costs[Shuffle] = in.Shuffle(0, .01, resident)
	require.Equal(t, Shuffle, costs.Choose(Shuffle, budget), "already aligned")
	in.BuildRows = Quantity{}
	costs = JoinAlternatives{Shuffle: shuffle, Broadcast: in.Broadcast(2, resident), Gather: in.Gather(1.1, 0, resident)}
	require.Equal(t, Shuffle, costs.Choose(Shuffle, budget), "unknown work or invalid share")
	// Each beats shuffle but the smaller transfer does more work.
	gather = JoinCost{Remote: Transfer{Known(40), Known(60)}, WorkRows: Known(21), Resident: resident}
	costs = JoinAlternatives{Shuffle: shuffle, Broadcast: broadcast, Gather: gather}
	require.Equal(t, Shuffle, costs.Choose(Shuffle, budget))
	costs[Gather].WorkRows = Known(19)
	require.Equal(t, Gather, costs.Choose(Shuffle, budget))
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
