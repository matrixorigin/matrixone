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

package ivfflat

import (
	"testing"

	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/stretchr/testify/require"
)

func TestIterativeFilterNextLists(t *testing.T) {
	req := searchplugin.Request{CandidateBudget: 30}
	stats := searchplugin.SearchStats{Lists: 12, Probed: 5}
	next, more := iterativeFilterNextLists(req, stats, 10, 5)
	require.True(t, more)
	require.EqualValues(t, 5, next, "the same step, not doubled")
	stats.Probed = 10
	next, more = iterativeFilterNextLists(req, stats, 20, 5)
	require.True(t, more)
	require.EqualValues(t, 2, next, "the last lists")
	stats.Probed = 12
	_, more = iterativeFilterNextLists(req, stats, 25, 5)
	require.False(t, more, "every list probed")
	stats.Probed = 5
	_, more = iterativeFilterNextLists(req, stats, 30, 5)
	require.False(t, more, "the page is full")
	req.MaxNprobe = 8
	next, more = iterativeFilterNextLists(req, stats, 10, 5)
	require.True(t, more)
	require.EqualValues(t, 3, next, "max_nprobe caps the lists")
}
