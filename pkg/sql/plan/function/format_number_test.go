// Copyright 2022 Matrix Origin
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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFormatNormalizesNumericPrefixesAndRoundsSafely(t *testing.T) {
	tests := []struct {
		name   string
		number string
		scale  string
		want   string
	}{
		{name: "leading whitespace", number: " 1234.56", scale: "2", want: "1,234.56"},
		{name: "leading plus", number: "+1234.56", scale: "2", want: "1,234.56"},
		{name: "leading zeroes", number: "000123.4500", scale: "2", want: "123.45"},
		{name: "round zero decimals", number: "1.5", scale: "0", want: "2"},
		{name: "round negative zero decimals", number: "-1.5", scale: "0", want: "-2"},
		{name: "round negative fraction approximate", number: "-1.25", scale: "1", want: "-1.2"},
		{name: "scale whitespace", number: "1.2", scale: " 2", want: "1.20"},
		{name: "scale plus", number: "1.2", scale: "+2", want: "1.20"},
		{name: "empty scale", number: "1.2", scale: "", want: "1"},
		{name: "lone minus", number: "-", scale: "2", want: "0.00"},
		{name: "lone dot", number: ".", scale: "2", want: "0.00"},
		{name: "negative dot", number: "-.", scale: "2", want: "0.00"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := formatENUSWithMode(test.number, test.scale, formatRoundHalfEven)
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}

	got, err := formatENUSWithMode("-1.25", "1", formatRoundHalfUp)
	require.NoError(t, err)
	require.Equal(t, "-1.3", got)
	for _, tc := range []struct {
		number string
		scale  string
		want   string
	}{
		{number: "1.25", scale: "1", want: "1.2"},
		{number: "1.35", scale: "1", want: "1.4"},
		{number: "2.5", scale: "0", want: "2"},
	} {
		got, err := formatENUSWithMode(tc.number, tc.scale, formatRoundHalfEven)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
	for _, tc := range []struct {
		number string
		want   string
	}{
		{number: "0.545", want: "0.55"},
		{number: "1.015", want: "1.01"},
		{number: "-0.545", want: "-0.55"},
		{number: "-1.015", want: "-1.01"},
	} {
		got, err := formatENUSWithMode(tc.number, "2", formatRoundHalfEven)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
}

func TestFormatCapsScaleAndHandlesScientificOverflow(t *testing.T) {
	got, err := formatENUSWithMode("1.5", "100", formatRoundHalfEven)
	require.NoError(t, err)
	require.Equal(t, "1.500000000000000200000000000000", got)

	got, err = formatENUSWithMode("1e309", "2", formatRoundHalfEven)
	require.NoError(t, err)
	require.Contains(t, got, "179,769,313")
	require.True(t, strings.HasSuffix(got, ".00"))
}

func TestFormatLocaleLookupIsCaseInsensitiveAndUsesIndianGrouping(t *testing.T) {
	for _, locale := range []string{"de_de", "DE_DE", "De_dE"} {
		got, err := lookupFormatLocale(locale)("1234.56", "2", formatRoundHalfEven)
		require.NoError(t, err)
		require.Equal(t, "1.234,56", got)
	}
	for _, locale := range []string{"en_IN", "EN_in", "Ta_In", "te_IN"} {
		got, err := lookupFormatLocale(locale)("123456789.12", "2", formatRoundHalfEven)
		require.NoError(t, err)
		require.Equal(t, "12,34,56,789.12", got)
	}
	for _, tc := range []struct {
		locale string
		want   string
	}{
		{locale: "fr_FR", want: "1234,56"},
		{locale: "IT_ch", want: "1'234,56"},
	} {
		got, err := lookupFormatLocale(tc.locale)("1234.56", "2", formatRoundHalfEven)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
}

func TestExactFormatHandlesScientificAndRoundingBoundaries(t *testing.T) {
	for _, tc := range []struct {
		number string
		scale  string
		want   string
	}{
		{number: "not-a-number", scale: "2", want: "0.00"},
		{number: "1.25e1", scale: "1", want: "12.5"},
		{number: "1e-400", scale: "2", want: "0.00"},
	} {
		got, err := formatENUSWithMode(tc.number, tc.scale, formatRoundHalfUp)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}

	positiveOverflow, err := formatENUSWithMode("1e309", "0", formatRoundHalfUp)
	require.NoError(t, err)
	require.Contains(t, positiveOverflow, "179,769,313")
	negativeOverflow, err := formatENUSWithMode("-1e309", "0", formatRoundHalfUp)
	require.NoError(t, err)
	require.Contains(t, negativeOverflow, "-179,769,313")

	for _, tc := range []struct {
		number string
		want   string
	}{
		{number: "1.25", want: "1.2"},
		{number: "1.35", want: "1.4"},
		{number: "1.251", want: "1.3"},
	} {
		got, err := formatENUSWithMode(tc.number, "1", formatRoundHalfEven)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
	}
}

func TestApproximateFormatConvertsThroughFloat64(t *testing.T) {
	tests := []struct {
		name   string
		number string
		scale  string
		want   string
	}{
		{name: "binary tie from long decimal", number: "1.25000000000000001", scale: "1", want: "1.2"},
		{name: "integer beyond float precision", number: "9007199254740993", scale: "0", want: "9,007,199,254,740,992"},
		{name: "double rounding", number: "2.675", scale: "2", want: "2.68"},
		{name: "binary scale up", number: "0.545", scale: "2", want: "0.55"},
		{name: "binary scale down", number: "1.015", scale: "2", want: "1.01"},
		{name: "subnormal scale up", number: "0.00000000000000009", scale: "16", want: "0.0000000000000001"},
		{name: "negative subnormal scale up", number: "-0.00000000000000009", scale: "16", want: "-0.0000000000000001"},
		{name: "post-division double at high scale", number: "1.5", scale: "30", want: "1.500000000000000200000000000000"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := formatENUSWithMode(tc.number, tc.scale, formatRoundHalfEven)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
	plain, err := formatENUSWithMode(strings.Repeat("9", 400), "2", formatRoundHalfEven)
	require.NoError(t, err)
	scientific, err := formatENUSWithMode("1e309", "2", formatRoundHalfEven)
	require.NoError(t, err)
	require.Equal(t, scientific, plain)
}

func TestFormatLocaleRendering(t *testing.T) {
	cases := []struct {
		name, number, scale string
		want                [5]string
	}{
		{"TEST01", "12332.2", "2", [5]string{"12,332.20", "12332.20", "12.332,20", "12 332,20", "12'332.20"}},
		{"TEST02", "12332.123456", "4", [5]string{"12,332.1235", "12332.1235", "12.332,1235", "12 332,1235", "12'332.1235"}},
		{"TEST03", "12332.1", "4", [5]string{"12,332.1000", "12332.1000", "12.332,1000", "12 332,1000", "12'332.1000"}},
		{"TEST04", "12332.2", "0", [5]string{"12,332", "12332", "12.332", "12 332", "12'332"}},
		{"TEST05", "-.12334.2", "2", [5]string{"-0.12", "-0.12", "-0,12", "-0,12", "-0.12"}},
		{"TEST06", "19999999.999999999", "4", [5]string{"20,000,000.0000", "20000000.0000", "20.000.000,0000", "20 000 000,0000", "20'000'000.0000"}},
	}
	for i, locale := range []string{"en_US", "ar_SA", "be_BY", "bg_BG", "de_CH"} {
		t.Run(locale, func(t *testing.T) {
			format := lookupFormatLocale(locale)
			require.NotNil(t, format)
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					got, err := format(tc.number, tc.scale, formatRoundHalfEven)
					require.NoError(t, err)
					require.Equal(t, tc.want[i], got)
				})
			}
		})
	}
}

func TestSupportedLocaleValidation(t *testing.T) {
	for locale, format := range localeToFormatFunction {
		want, err := format("12345678.9", "2", formatRoundHalfEven)
		require.NoError(t, err)
		for bits := range 16 {
			key := []byte(locale)
			for bit, pos := range []int{0, 1, 3, 4} {
				if bits&(1<<bit) != 0 {
					key[pos] ^= 'a' - 'A'
				}
			}
			fn := lookupFormatLocale(string(key))
			require.NotNil(t, fn, string(key))
			got, err := fn("12345678.9", "2", formatRoundHalfEven)
			require.NoError(t, err)
			require.Equal(t, want, got, string(key))
		}
	}
	for _, locale := range []string{"", "NULL", "zz_ZZ", "en_US_extra", strings.Repeat("X", 129)} {
		require.Nil(t, lookupFormatLocale(locale), locale)
	}
}
