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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnicodeCICharacterLike(t *testing.T) {
	for _, tc := range []struct {
		value, pattern string
		want           bool
	}{
		{"ß", "s%", false}, {"ß", "ss", false}, {"ss", "ß", false},
		{"S", "s%", true}, {"ß", "_", true}, {"ß", "__", false},
		{"ßßÉ", "%ße", true}, {"ßé", "%se", false}, {"É_", "e!_", true},
		{"e1", "E!_", false}, {"e ", "E", false}, {"", "%%", true},
		{"!", "!", true}, {"é%", "E!%", true}, {"aaab", "%a_ab", true},
	} {
		got, err := matchUnicodeCI(t.Context(), []byte(tc.value), []byte(tc.pattern), '!', true)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, "%q LIKE %q", tc.value, tc.pattern)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := matchUnicodeCI(ctx, []byte("a"), []byte("%"), '!', false)
	require.ErrorIs(t, err, context.Canceled)
}

func TestUnicodeCIWeightStrings(t *testing.T) {
	for _, pair := range [][2]string{{"café", "CAFE"}, {"café", "Café"}, {"straße", "STRASSE"}} {
		require.Equal(t, unicodeCI.WeightString(nil, []byte(pair[0]), 0), unicodeCI.WeightString(nil, []byte(pair[1]), 0))
	}
	require.NotEqual(t, unicodeCI.WeightString(nil, []byte("tea"), 0), unicodeCI.WeightString(nil, []byte("café"), 0))
	require.True(t, unicodeCI.Wildcard([]byte("CAFE"), 0, 0, 0).Match([]byte("café")))
}

func TestLike0900Weights(t *testing.T) {
	for _, tc := range []struct {
		subject, pattern string
		ai, as           bool
	}{
		{"malaga 100%_🐬", "%Málaga 100\\%\\_🐬%", true, false},
		{"Málaga 100%_🐟", "%Málaga 100\\%\\_🐬%", false, false},
		{"Málaga 100%_🐬", "%Málaga 100\\%\\_🐬%", true, true},
		{"🐬", "_", true, true},
	} {
		ai, err := matchUnicodeWeights(t.Context(), []byte(tc.subject), []byte(tc.pattern), '\\', true, ai0900)
		require.NoError(t, err)
		require.Equal(t, tc.ai, ai)
		sensitive, err := matchUnicodeWeights(t.Context(), []byte(tc.subject), []byte(tc.pattern), '\\', true, as0900)
		require.NoError(t, err)
		require.Equal(t, tc.as, sensitive)
	}
}
