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

package types

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEnumCollationMemberLookup(t *testing.T) {
	for _, tc := range []struct {
		name      string
		members   EnumMembers
		input     string
		collation uint32
		want      Enum
		fail      bool
	}{
		{"binary upper", EnumMembers{"a", "A"}, "A", EnumCollationUTF8Bin, 2, false},
		{"binary unmatched", EnumMembers{"a", "b"}, "A", EnumCollationUTF8Bin, 0, true},
		{"invalid UTF-8", EnumMembers{"\xff", "�", "\xfe"}, "\xfe", EnumCollationGeneralCI, 3, false},
		{"supplementary weight", EnumMembers{"a", "😀"}, "😃", EnumCollationGeneralCI, 2, false},
		{"long weight key", EnumMembers{strings.Repeat("á", 80)}, strings.Repeat("A", 80), EnumCollationGeneralCI, 1, false},
		{"noncanonical padded", EnumMembers{"a", "Á "}, "a ", EnumCollationGeneralCI, 2, false},
		{"combining mark", EnumMembers{"é"}, "e\u0301", EnumCollationGeneralCI, 0, true},
		{"binary pad", EnumMembers{"a", "b"}, "a ", EnumCollationUTF8Bin, 1, false},
		{"case and accent", EnumMembers{"a", "b"}, "Á", EnumCollationGeneralCI, 1, false},
		{"first equal", EnumMembers{"a", "A"}, "A", EnumCollationGeneralCI, 1, false},
		{"nbsp not pad", EnumMembers{"a"}, "a\u00a0", EnumCollationGeneralCI, 0, true},
		{"padded label", EnumMembers{"a ", "a"}, "a ", EnumCollationUTF8Bin, 1, false},
		{"unpadded label", EnumMembers{"a ", "a"}, "a", EnumCollationUTF8Bin, 2, false},
		{"trimmed input", EnumMembers{"a ", "a"}, "a  ", EnumCollationUTF8Bin, 2, false},
		{"numeric", EnumMembers{"a", "b"}, "2", EnumCollationUTF8Bin, 2, false},
		{"legacy folded", EnumMembers{"a", "A"}, "A", EnumCollationLegacy, 1, false},
		{"legacy Unicode 15 exact", EnumMembers{"xɤ", "xꟋ"}, "xꟋ", EnumCollationLegacy, 2, false},
		{"legacy Unicode 15 folded", EnumMembers{"xɤ", "xꟋ"}, "XꟋ", EnumCollationLegacy, 2, false},
		{"legacy ASCII Kelvin fold", EnumMembers{"K"}, "k", EnumCollationLegacy, 1, false},
		{"legacy ASCII long S fold", EnumMembers{"ſ"}, "s", EnumCollationLegacy, 1, false},
		{"legacy long ASCII fold", EnumMembers{strings.Repeat("a", 65)}, strings.Repeat("A", 65), EnumCollationLegacy, 1, false},
		{"unknown collation", EnumMembers{"a"}, "a", 257, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.members.ParseCollated(tc.input, tc.collation)
			if ValidateEnumCollation(tc.collation) == nil {
				indexed, buildErr := NewEnumLookup(tc.members, tc.collation, true)
				require.NoError(t, buildErr)
				indexedGot, indexedErr := indexed.Parse(tc.input)
				require.Equal(t, err == nil, indexedErr == nil)
				require.Equal(t, got, indexedGot)
			}
			if tc.fail {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCollatedEnumNumericOverflowBeforeNarrowing(t *testing.T) {
	for _, identity := range []uint32{EnumCollationUTF8Bin, EnumCollationGeneralCI} {
		members := EnumMembers{"a", "b"}
		index, err := NewEnumLookup(members, identity, true)
		require.NoError(t, err)
		for _, input := range []string{"65535", "65535 ", "65536", "65536 ", "65537", "65537 ", "18446744073709551615", "18446744073709551616 "} {
			_, err := members.ParseCollated(input, identity)
			require.Error(t, err, "identity=%d input=%q", identity, input)
			_, err = index.Parse(input)
			require.Error(t, err, "indexed identity=%d input=%q", identity, input)
		}
		for _, input := range []string{"1", "1 ", "2", "2 "} {
			linear, err := members.ParseCollated(input, identity)
			require.NoError(t, err)
			indexed, err := index.Parse(input)
			require.NoError(t, err)
			require.Equal(t, linear, indexed)
		}
		labelMembers := EnumMembers{"65537", "a"}
		labelIndex, err := NewEnumLookup(labelMembers, identity, true)
		require.NoError(t, err)
		linear, err := labelMembers.ParseCollated("65537 ", identity)
		require.NoError(t, err)
		indexed, err := labelIndex.Parse("65537 ")
		require.NoError(t, err)
		require.Equal(t, Enum(1), linear)
		require.Equal(t, linear, indexed)
	}

	// A full legal domain still accepts its largest representable ordinal.
	members := make(EnumMembers, MaxEnumLen)
	for i := range members {
		members[i] = fmt.Sprintf("item_%d", i)
	}
	index, err := NewEnumLookup(members, EnumCollationUTF8Bin, true)
	require.NoError(t, err)
	for _, input := range []string{"65535", "65535 "} {
		linear, err := members.ParseCollated(input, EnumCollationUTF8Bin)
		require.NoError(t, err)
		indexed, err := index.Parse(input)
		require.NoError(t, err)
		require.Equal(t, Enum(MaxEnumLen), linear)
		require.Equal(t, linear, indexed)
	}
	_, err = members.ParseCollated("65536 ", EnumCollationUTF8Bin)
	require.Error(t, err)
	_, err = index.Parse("65537 ")
	require.Error(t, err)

	// A new assignment to a released domain cannot wrap an out-of-range ordinal.
	legacy := EnumMembers{"a", "b"}
	lookup, err := NewEnumLookup(legacy, EnumCollationLegacy, false)
	require.NoError(t, err)
	_, err = lookup.Parse("65537")
	require.Error(t, err)
	_, err = legacy.ParseCollated("65537 ", EnumCollationLegacy)
	require.Error(t, err)
}

func TestEnumNumericTextUsesDecimalOrdinal(t *testing.T) {
	members := EnumMembers{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	for _, identity := range []uint32{EnumCollationLegacy, EnumCollationUTF8Bin, EnumCollationGeneralCI} {
		indexed, err := NewEnumLookup(members, identity, true)
		require.NoError(t, err)
		for _, tc := range []struct {
			text string
			want Enum
			bad  bool
		}{
			{"1", 1, false}, {"01", 1, false}, {"08", 8, false}, {"+1", 1, false},
			{" 1 ", 1, false}, {"    1", 1, false}, {"     1", 0, true},
			{"0", 0, false}, {"-0", 0, false}, {"00000", 0, false},
			{"-0000", 0, false}, {"+0000", 0, false},
			{"000001", 0, true}, {"1\t", 0, true}, {"\t1", 1, false},
			{"0x1", 0, true}, {"0x8", 0, true}, {"0b1", 0, true},
			{"1_0", 0, true}, {"1.0", 0, true}, {"1e0", 0, true},
			{"+", 0, true}, {"  ", 0, true}, {"1 2", 0, true}, {"1\n", 0, true},
			{"\u00a01", 0, true}, {"００１", 0, true}, {"65537", 0, true}, {"99999", 0, true},
		} {
			got, err := members.ParseCollated(tc.text, identity)
			indexedGot, indexedErr := indexed.Parse(tc.text)
			withoutError, ok := indexed.TryParse(tc.text)
			require.Equal(t, !tc.bad, ok, "try identity=%d input=%q", identity, tc.text)
			if tc.bad {
				require.Error(t, err, "identity=%d input=%q", identity, tc.text)
				require.Error(t, indexedErr, "indexed identity=%d input=%q", identity, tc.text)
			} else {
				require.NoError(t, err, "identity=%d input=%q", identity, tc.text)
				require.Equal(t, tc.want, got, "identity=%d input=%q", identity, tc.text)
				require.NoError(t, indexedErr, "indexed identity=%d input=%q", identity, tc.text)
				require.Equal(t, tc.want, indexedGot, "indexed identity=%d input=%q", identity, tc.text)
				require.Equal(t, tc.want, withoutError, "try identity=%d input=%q", identity, tc.text)
			}
		}
	}
}

// Include index construction in every batch, as the expression evaluator does.
func BenchmarkEnumCollatedAssignment(b *testing.B) {
	for _, tc := range []struct {
		rows, labels int
	}{{1, 8}, {16, 8}, {1024, 64}} {
		members := make(EnumMembers, tc.labels)
		inputs := make([]string, tc.labels)
		for i := range members {
			members[i] = fmt.Sprintf("café_%d", i)
			inputs[i] = fmt.Sprintf("CAFE_%d", i)
		}
		b.Run(fmt.Sprintf("rows%d/labels%d", tc.rows, tc.labels), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				lookup, err := NewEnumLookup(members, EnumCollationGeneralCI, tc.rows >= 64)
				if err != nil {
					b.Fatal(err)
				}
				for row := range tc.rows {
					i := (tc.labels - 1) - row%tc.labels
					ordinal, err := lookup.Parse(inputs[i])
					if err != nil || int(ordinal) != i+1 {
						b.Fatalf("input %q returned %d, %v", inputs[i], ordinal, err)
					}
				}
			}
		})
	}
}
