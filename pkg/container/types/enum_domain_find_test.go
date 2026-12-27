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

package types

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFindEnumMember checks FindEnumMember and ValidateEnumMembers against
// DecodeEnumMembers.
func TestFindEnumMember(t *testing.T) {
	framed, _, err := EncodeEnumMembers([]string{"red", "", "a,b", "gr\u00fcn"})
	require.NoError(t, err)
	tooMany := strings.Repeat(",", MaxEnumLen)
	for _, payload := range []string{framed, framed + "x", framed[:len(framed)-1], "red,,a", "red", "", tooMany, "0#", "1#", "2#3:red", "1#3:red0:", "1#x:red", "1#03:red", "9#0:0:", "#"} {
		for _, encoding := range []uint32{EnumEncodingLegacy, EnumEncodingFramed, 9} {
			members, want := DecodeEnumMembers(payload, encoding)
			require.Equal(t, want, ValidateEnumMembers(payload, encoding))
			for ordinal := range len(members) + 3 {
				text, found, err := FindEnumMember(payload, encoding, ordinal)
				require.Equal(t, want, err)
				require.Equal(t, ordinal > 0 && ordinal <= len(members), found)
				if found {
					require.Equal(t, members[ordinal-1], text)
				}
			}
		}
	}
	require.Zero(t, testing.AllocsPerRun(10, func() { _ = ValidateEnumMembers(framed, EnumEncodingFramed) }))
}
