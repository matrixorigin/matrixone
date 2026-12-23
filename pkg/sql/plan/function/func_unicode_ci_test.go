// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestUnicodeCIWeightStrings(t *testing.T) {
	for _, pair := range [][2]string{{"café", "CAFE"}, {"café", "Café"}, {"straße", "STRASSE"}} {
		require.Equal(t, unicodeCI.WeightString(nil, []byte(pair[0]), 0), unicodeCI.WeightString(nil, []byte(pair[1]), 0))
	}
	require.NotEqual(t, unicodeCI.WeightString(nil, []byte("tea"), 0), unicodeCI.WeightString(nil, []byte("café"), 0))
	require.True(t, unicodeCI.Wildcard([]byte("CAFE"), 0, 0, 0).Match([]byte("café")))
}
