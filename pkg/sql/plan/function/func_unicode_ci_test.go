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
	"bytes"
	"context"
	"sync"
	"testing"
	"unicode/utf8"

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

func TestUnicodeCIKeyWeights(t *testing.T) {
	check := func(value []byte) {
		// Compare before PAD SPACE trimming, including any existing destination prefix.
		want := unicodeCI.WeightString([]byte{0xff, 0, 1}, value, 0)
		dst := [32]byte{0xff, 0, 1}
		got := unicodeCIKeyWeights(dst[:3], value)
		if !bytes.Equal(got, want) {
			t.Fatalf("value %q: got %x, want %x", value, got, want)
		}
	}
	for i := range 256 {
		check([]byte{byte(i)})
	}
	for i := range 128 {
		for j := range 128 {
			check([]byte{byte(i), byte(j)})
		}
	}
	// Exercise concurrent first access to one CJK page before the BMP sweep.
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 8 {
		wg.Go(func() {
			value := []byte(string(rune(0x4e00 + i)))
			want := unicodeCI.WeightString(nil, value, 0)
			<-start
			if got := unicodeCIKeyWeights(nil, value); !bytes.Equal(got, want) {
				t.Errorf("value %q: got %x, want %x", value, got, want)
			}
		})
	}
	close(start)
	wg.Wait()

	for r := rune(0); r <= 0xffff; r++ {
		if utf8.ValidRune(r) {
			check([]byte("A" + string(r) + "z "))
		}
	}
	for _, s := range []string{
		"", "   ", "Name0125", "abc\x00\t\r\n\x7fZ  ", "aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789 ",
		"Maß", "Straße  ", "Cafe\u0301", "éA\u0301ß", "a中文B日本語C한글 ", "abc😀def", "x\xffy",
	} {
		check([]byte(s))
	}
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
