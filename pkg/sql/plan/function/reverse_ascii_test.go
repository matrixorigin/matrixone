// Copyright 2026 Matrix Origin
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

package function

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func reverseWithRunesForTest(value string) string {
	runes := []rune(value)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return string(runes)
}

func TestReverseStringCompatibility(t *testing.T) {
	for _, test := range []struct {
		name  string
		input string
		ascii bool
	}{
		{name: "empty", input: "", ascii: true},
		{name: "ASCII", input: "abc123", ascii: true},
		{name: "multi-byte", input: "你好🙂", ascii: false},
		{name: "mixed ASCII and multi-byte", input: "abé中🙂12", ascii: false},
		{name: "invalid UTF-8", input: string([]byte{'a', 0xff, 'b', 0xc0, 0xaf, 'c'}), ascii: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.ascii, isASCIIString(test.input))
			require.Equal(t, reverseWithRunesForTest(test.input), reverse(test.input))
		})
	}
	require.Equal(t, "321cba", reverse("abc123"))
}
