// Copyright 2021 Matrix Origin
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

package types

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEnumAssignmentParsing(t *testing.T) {
	const domain = "l01,l02,l03,l04,l05,l06,l07,l08,l09,l10"
	lookup, err := NewEnumLookup(EnumMembers(strings.Split(domain, ",")), EnumCollationGeneralCI, false)
	require.NoError(t, err)
	for _, tc := range []struct {
		input     string
		want      Enum
		truncated bool
	}{
		{"l01 ", 1, false}, {"L01", 1, false}, {" l01", 0, true},
		{"08", 8, false}, {"010", 10, false}, {"+2", 2, false}, {" 2", 2, false},
		{"2 ", 2, false}, {"00002", 2, false}, {"000002", 0, true},
		{"00002  ", 2, false}, {" 00002", 0, true},
		{"0", 0, false}, {"00", 0, false}, {"+0", 0, false}, {"-0", 0, false},
		{"-1", 0, true}, {"11", 0, true}, {"1_0", 0, true}, {"0x2", 0, true},
		{"0b10", 0, true}, {"0o2", 0, true}, {"2e0", 0, true}, {"2.0", 0, true},
		{"", 0, true}, {" ", 0, true}, {"18446744073709551615", 0, true},
		{"18446744073709551616", 0, true},
	} {
		t.Run(tc.input, func(t *testing.T) {
			got, truncated, err := lookup.Assign(tc.input)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.truncated, truncated)

		})
	}
	for _, prefix := range []string{" ", "\t", "\n", "\r", "\v", "\f"} {
		got, truncated, err := lookup.Assign(prefix + "2")
		require.NoError(t, err)
		require.False(t, truncated)
		require.Equal(t, Enum(2), got)
		if prefix != " " {
			_, truncated, err = lookup.Assign("2" + prefix)
			require.NoError(t, err)
			require.True(t, truncated)
		}
	}
	for _, input := range []string{"\u00a02", "2\u00a0", "l01\t", "\nl01"} {
		_, truncated, err := lookup.Assign(input)
		require.NoError(t, err)
		require.True(t, truncated)
	}
	for _, tc := range []struct {
		number    uint64
		want      Enum
		truncated bool
	}{
		{0, 0, true}, {1, 1, false}, {10, 10, false}, {11, 0, true},
		{65537, 0, true}, {^uint64(0), 0, true},
	} {
		got, truncated, err := ParseEnumNumberAssignment(domain, tc.number)
		require.NoError(t, err)
		require.Equal(t, tc.want, got)
		require.Equal(t, tc.truncated, truncated)
	}
	invalid := strings.Repeat("x,", MaxEnumLen)
	_, err = NewEnumLookup(EnumMembers(strings.Split(invalid, ",")), EnumCollationGeneralCI, false)
	require.Error(t, err)
	_, _, err = ParseEnumNumberAssignment(invalid, 1)
	require.Error(t, err)
	for _, count := range []int{0, MaxEnumLen + 1} {
		_, truncated, err := ParseEnumNumericText("1", count)
		require.Error(t, err)
		require.False(t, truncated)
	}
}

func TestDecodeEnumMembers(t *testing.T) {
	// Neither commas nor multibyte UTF-8 inside a framed label are separators.
	for _, tc := range []struct {
		payload  string
		encoding uint32
		want     EnumMembers
	}{
		{"3#3:a,b3:中0:", EnumEncodingFramed, EnumMembers{"a,b", "中", ""}},
		{"1#1:a,b", EnumEncodingLegacy, EnumMembers{"1#1:a", "b"}},
	} {
		members, err := DecodeEnumMembers(tc.payload, tc.encoding)
		require.NoError(t, err)
		require.Equal(t, tc.want, members)
	}
	for _, payload := range []string{"0#", "65536#", "2#0:", "1#01:a", "1#x:a", "1#4294967296:", "1#2:a", "1#1:ab"} {
		_, err := DecodeEnumMembers(payload, EnumEncodingFramed)
		require.Error(t, err, payload)
	}
	_, err := DecodeEnumMembers("a", 2)
	require.Error(t, err)
}

func TestEncodeEnumMembers(t *testing.T) {
	for _, tc := range []struct {
		members EnumMembers
		encoded string
	}{
		{EnumMembers{""}, "1#0:"},
		{EnumMembers{"a,b", "中", "", "\x00:#\\"}, "4#3:a,b3:中0:4:\x00:#\\"},
	} {
		encoded, tag, err := EncodeEnumMembers(tc.members)
		require.NoError(t, err)
		require.Equal(t, EnumEncodingFramed, tag)
		require.Equal(t, tc.encoded, encoded)
		decoded, err := DecodeEnumMembers(encoded, tag)
		require.NoError(t, err)
		require.Equal(t, tc.members, decoded)
	}
	_, _, err := EncodeEnumMembers(nil)
	require.Error(t, err)
	_, _, err = EncodeEnumMembers(make([]string, MaxEnumLen+1))
	require.Error(t, err)
}

func TestCountEnumMembers(t *testing.T) {
	framed, encoding, err := EncodeEnumMembers([]string{"a", "", "b,c"})
	require.NoError(t, err)
	for _, test := range []struct {
		payload  string
		encoding uint32
		count    int
	}{{framed, encoding, 3}, {"a,b", EnumEncodingLegacy, 2}, {"", EnumEncodingLegacy, 1}} {
		count, err := CountEnumMembers(test.payload, test.encoding)
		require.NoError(t, err)
		require.Equal(t, test.count, count)
		members, err := DecodeEnumMembers(test.payload, test.encoding)
		require.NoError(t, err)
		require.Len(t, members, count)
	}
	for _, payload := range []string{"", "a,b", "3", "65536#"} {
		_, err := CountEnumMembers(payload, EnumEncodingFramed)
		require.Error(t, err, payload)
	}
	_, err = CountEnumMembers("a", 2)
	require.Error(t, err)
}
