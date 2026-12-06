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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEnumLookup(t *testing.T) {
	for _, tc := range []struct {
		name      string
		members   EnumMembers
		identity  uint32
		input     string
		want      Enum
		truncated bool
	}{
		{"binary-case", EnumMembers{"a", "A"}, EnumCollationUTF8Bin, "A", 2, false},
		{"binary-trailing-space", EnumMembers{"a", "b"}, EnumCollationUTF8Bin, "a  ", 1, false},
		{"binary-all-space", EnumMembers{"", "a"}, EnumCollationUTF8Bin, "  ", 1, false},
		{"binary-miss", EnumMembers{"a", "b"}, EnumCollationUTF8Bin, "A", 0, true},
		{"general-accent", EnumMembers{"a", "b"}, EnumCollationGeneralCI, "Á ", 1, false},
		{"general-supplementary", EnumMembers{"😀", "b"}, EnumCollationGeneralCI, "😃", 1, false},
		{"invalid-byte", EnumMembers{"\xff", "\xfe"}, EnumCollationGeneralCI, "\xfe", 2, false},
		{"empty-member", EnumMembers{"", "a"}, EnumCollationGeneralCI, "", 1, false},
		{"numeric-label", EnumMembers{"2", "a"}, EnumCollationGeneralCI, "2", 1, false},
		{"numeric-ordinal", EnumMembers{"a", "b"}, EnumCollationGeneralCI, "2", 2, false},
		{"numeric-zero", EnumMembers{"a", "b"}, EnumCollationGeneralCI, "0", 0, false},
		{"bad-value", EnumMembers{"a", "b"}, EnumCollationGeneralCI, "x", 0, true},
		{"first-duplicate", EnumMembers{"a", "A"}, EnumCollationGeneralCI, "A", 1, false},
		{"unicode-ci", EnumMembers{"é", "b"}, EnumCollationUTF8MB4UnicodeCI, "E", 1, false},
	} {
		for _, indexed := range []bool{false, true} {
			t.Run(tc.name, func(t *testing.T) {
				lookup, err := NewEnumLookup(tc.members, tc.identity, indexed)
				require.NoError(t, err)
				got, truncated, err := lookup.Assign(tc.input)
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
				require.Equal(t, tc.truncated, truncated)
			})
		}
	}
	_, err := NewEnumLookup(EnumMembers{"a"}, 257, true)
	require.Error(t, err)
	_, err = NewEnumLookup(nil, EnumCollationUTF8Bin, false)
	require.Error(t, err)
}

func BenchmarkEnumLookup(b *testing.B) {
	for _, size := range []int{1, 4, 64} {
		members := make(EnumMembers, size)
		for i := range members {
			members[i] = fmt.Sprintf("label-%03d", i)
		}
		for _, identity := range []uint32{EnumCollationUTF8Bin, EnumCollationGeneralCI} {
			b.Run(fmt.Sprintf("members=%d/collation=%d", size, identity), func(b *testing.B) {
				lookup, err := NewEnumLookup(members, identity, size >= 16)
				if err != nil {
					b.Fatal(err)
				}
				input := members[size-1]
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					_, _, err = lookup.Assign(input)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkEnumSingleAssignment(b *testing.B) {
	payload, encoding, err := EncodeEnumMembers([]string{"one", "two", "three", "four"})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		members, err := DecodeEnumMembers(payload, encoding)
		if err != nil {
			b.Fatal(err)
		}
		lookup, err := NewEnumLookup(members, EnumCollationGeneralCI, false)
		if err != nil {
			b.Fatal(err)
		}
		_, _, err = lookup.Assign("four")
		if err != nil {
			b.Fatal(err)
		}
	}
}
