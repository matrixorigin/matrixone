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

package collation

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGeneralCIComparisonAndKeys(t *testing.T) {
	for _, tc := range []struct {
		left, right string
		want        int
	}{
		{"a", "A ", 0}, {"é", "E", 0}, {"ß", "s", 0},
		{"a", "a\t", 1}, {"a\x00", "a", -1}, {"a", "a b", -1},
		{"a", "z", -1}, {"\xff", "z", 1},
	} {
		got := CompareGeneralCI(tc.left, tc.right)
		require.Equal(t, tc.want, got, "%q / %q", tc.left, tc.right)
		require.Equal(t, -got, CompareGeneralCI(tc.right, tc.left))
		leftKey := AppendGeneralCIKey(nil, strings.TrimRight(tc.left, " "))
		rightKey := AppendGeneralCIKey(nil, strings.TrimRight(tc.right, " "))
		require.Equal(t, got == 0, bytes.Equal(leftKey, rightKey))
	}
}
