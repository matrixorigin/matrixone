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

package collation

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUTF8BinComparisonAndEqualityKey(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		want        int
	}{
		{"", " ", 0}, {"a", "a  ", 0}, {"A", "a", -1},
		{"a", "a\x00", 1}, {"a", "a\t", 1}, {"a", "a b", -1},
		{"a", "á", -1}, {"字", "字 ", 0},
	} {
		got := CompareUTF8Bin(tc.left, tc.right)
		require.Equal(t, tc.want, got, "%q / %q", tc.left, tc.right)
		require.Equal(t, -got, CompareUTF8Bin(tc.right, tc.left))
		require.Equal(t, got == 0, strings.TrimRight(tc.left, " ") == strings.TrimRight(tc.right, " "))
	}
}
