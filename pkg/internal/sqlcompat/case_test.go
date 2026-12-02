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

package sqlcompat

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/regexp"
	"github.com/stretchr/testify/require"
)

func TestReleasedCaseMappings(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
		upper string
		lower string
	}{
		{"upper ASCII", "MO", "MO", "mo"},
		{"lower ASCII", "mo", "MO", "mo"},
		{"Unicode 15", "ɤꟋΚ", "ɤꟋΚ", "ɤꟋκ"},
		{"UTF-8 width change", "Ⱥ", "Ⱥ", "ⱥ"},
		{"empty", "", "", ""},
		{"invalid UTF-8", "\xffx", "�X", "�x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.upper, string(ToUpperBytes([]byte(tc.input))))
			require.Equal(t, tc.lower, string(ToLowerBytes([]byte(tc.input))))
			require.Equal(t, tc.upper, ToUpper(tc.input))
			require.Equal(t, tc.lower, ToLower(tc.input))
		})
	}
}

func TestReleasedRegexpFoldsAndProperties(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		input   string
		match   bool
	}{
		{pattern: "(?i)^Ɤ$", input: "ɤ"},
		{pattern: "(?i)^[À-ÖΣ]$", input: "ς", match: true},
		{pattern: `^\p{L}$`, input: "Ᲊ"}, // U+1C89 was assigned in Unicode 16.
		{pattern: `^\p{Greek}$`, input: "Σ", match: true},
		{pattern: `^\p{^L}$`, input: "Ᲊ", match: true},
	} {
		re, err := regexp.Compile(tc.pattern)
		require.NoError(t, err)
		require.Equal(t, tc.match, re.MatchString(tc.input), "%s on %q", tc.pattern, tc.input)
	}
	_, err := regexp.Compile(`\p{Tulu_Tigalari}`)
	require.Error(t, err)
}

func TestReleasedFoldEquivalence(t *testing.T) {
	for _, tc := range []struct {
		left  string
		right string
		equal bool
	}{
		{"Mo", "MO", true},
		{"x", "xy", false},
		{"A", "B", false},
		{"K", "K", true},
		{"ς", "Σ", true},
		{"ɤ", "Ɤ", false},
		{"\xff", "�", true},
	} {
		require.Equal(t, tc.equal, EqualFold(tc.left, tc.right), "%q and %q", tc.left, tc.right)
		require.Equal(t, tc.equal, FoldKey(tc.left) == FoldKey(tc.right), "%q and %q", tc.left, tc.right)
	}
}
