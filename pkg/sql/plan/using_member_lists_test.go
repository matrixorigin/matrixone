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

package plan

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func sameNumbering(left, right []*plan.Type) bool {
	var lists memberLists
	return lists.sameNumbering(left, right)
}

func TestSameMemberNumbering(t *testing.T) {
	enum := func(members string, identity uint32) plan.Type {
		return plan.Type{Id: int32(types.T_enum), Enumvalues: members, EnumCollation: identity}
	}
	set := func(members string) plan.Type {
		return plan.Type{Id: int32(types.T_uint64), Enumvalues: members}
	}
	const ci, bin = types.EnumCollationGeneralCI, types.EnumCollationUTF8Bin
	for _, tc := range []struct {
		name        string
		left, right plan.Type
		want        bool
	}{
		{"same enum", enum("a,b", ci), enum("a,b", ci), true},
		{"enum without a recorded collation", enum("a,b", 0), enum("A,b", ci), true},
		{"enum with members appended", enum("a,b", ci), enum("a,b,c", ci), true},
		{"enum with a member inserted", enum("a,b", ci), enum("c,a,b", ci), false},
		{"enum in another order", enum("a,b", ci), enum("b,a", ci), false},
		{"enum with other last members", enum("a,b", ci), enum("a,c", ci), false},
		{"enum in another case", enum("a,b", ci), enum("A,B", ci), true},
		{"binary enum in another case", enum("a,b", bin), enum("A,B", bin), false},
		{"one binary enum in another case", enum("a,b", ci), enum("A,B", bin), false},
		{"same set", set("a,b"), set("a,b"), true},
		{"set with members appended", set("a,b"), set("a,b,c"), true},
		{"set in another order", set("a,b"), set("b,a"), false},
		{"enum against set", enum("a,b", ci), set("b,a"), true},
		{"enum against text", enum("a,b", ci), plan.Type{Id: int32(types.T_varchar)}, true},
		{"set against a number", set("a,b"), plan.Type{Id: int32(types.T_uint64)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sameNumbering([]*plan.Type{&tc.left}, []*plan.Type{&tc.right}))
			require.Equal(t, tc.want, sameNumbering([]*plan.Type{&tc.right}, []*plan.Type{&tc.left}))
		})
	}
}

// The longest list of a side must give the same answer as all its lists.
func TestSameMemberNumberingsOfMergedColumns(t *testing.T) {
	var columns []*plan.Type
	add := func(members []string) {
		framed, encoding, err := types.EncodeEnumMembers(members)
		require.NoError(t, err)
		legacy := strings.Join(members, ",")
		set := legacy
		if legacy == "" {
			set = "," // as EncodeSetValues keeps one empty member
		}
		columns = append(columns,
			&plan.Type{Id: int32(types.T_enum), Enumvalues: framed, Charset: encoding, EnumCollation: types.EnumCollationGeneralCI},
			&plan.Type{Id: int32(types.T_enum), Enumvalues: legacy, EnumCollation: types.EnumCollationGeneralCI},
			&plan.Type{Id: int32(types.T_enum), Enumvalues: framed, Charset: encoding, EnumCollation: types.EnumCollationUTF8Bin},
			&plan.Type{Id: int32(types.T_uint64), Enumvalues: set})
	}
	// Lists that cannot be read, as short and as long as any other, and a number.
	columns = append(columns,
		&plan.Type{Id: int32(types.T_enum), Enumvalues: "2#1:a", Charset: types.EnumEncodingFramed},
		&plan.Type{Id: int32(types.T_enum), Enumvalues: strings.Repeat(",", types.MaxEnumLen)},
		&plan.Type{Id: int32(types.T_enum), Enumvalues: "9#1:a", Charset: types.EnumEncodingFramed, EnumCollation: types.EnumCollationUTF8Bin},
		&plan.Type{Id: int32(types.T_int64)})
	labels := []string{"a", "A", "b", ""}
	for _, first := range labels {
		add([]string{first})
		for _, second := range labels {
			add([]string{first, second})
			for _, third := range labels {
				add([]string{first, second, third})
			}
		}
	}
	var lists memberLists
	allPairs := func(left, right []*plan.Type) bool {
		for _, l := range left {
			for _, r := range right {
				if isEnumOrSetPlanType(l) && isEnumOrSetPlanType(r) && !lists.pairHasSameNumbering(l, r) {
					return false
				}
			}
		}
		return true
	}
	rng := rand.New(rand.NewSource(1))
	// A side holds only columns that its own joins accepted.
	side := func(kinds int) []*plan.Type {
		var arms []*plan.Type
		size, kind := 1+rng.Intn(4), rng.Intn(4)
		for tries := 0; len(arms) < size && tries < 200; tries++ {
			next := columns[rng.Intn(len(columns)/4)*4+(kind+rng.Intn(kinds))%4]
			if allPairs(arms, []*plan.Type{next}) {
				arms = append(arms, next)
			}
		}
		return arms
	}
	accepted, rejected := 0, 0
	for i := range 100000 {
		left, right := side(1+i%4), side(1+i%4)
		want := allPairs(left, right)
		require.Equal(t, want, sameNumbering(left, right), "left %v right %v", left, right)
		if want {
			accepted++
		} else {
			rejected++
		}
	}
	require.Greater(t, accepted, 1000)
	require.Greater(t, rejected, 1000)
}

func TestSameMemberNumberingsOfSetWithEmptyMember(t *testing.T) {
	set := func(members ...string) *plan.Type {
		values, err := types.EncodeSetValues(members)
		require.NoError(t, err)
		return &plan.Type{Id: int32(types.T_uint64), Enumvalues: values}
	}
	short, red, blue := set(""), set("", "red"), set("", "blue")
	for _, left := range [][]*plan.Type{{short, red}, {red, short}} {
		require.False(t, sameNumbering(left, []*plan.Type{blue}))
		require.False(t, sameNumbering([]*plan.Type{blue}, left))
		require.True(t, sameNumbering(left, []*plan.Type{red}))
		require.True(t, sameNumbering([]*plan.Type{red}, left))
	}
}

func TestSameMemberNumberingsInMixedCollations(t *testing.T) {
	enum := func(members string, identity uint32) *plan.Type {
		return &plan.Type{Id: int32(types.T_enum), Enumvalues: members, EnumCollation: identity}
	}
	const ci, bin = types.EnumCollationGeneralCI, types.EnumCollationUTF8Bin
	left := []*plan.Type{enum("red", ci), enum("Red,blue", ci)}
	require.True(t, sameNumbering(left, []*plan.Type{enum("RED", ci)}))
	require.False(t, sameNumbering(left, []*plan.Type{enum("Red", bin)}), "the shorter list differs in utf8mb4_bin")
	require.True(t, sameNumbering(left[1:], []*plan.Type{enum("Red", bin)}))
}

func TestPlainLabelsCompareLikeTheirKeys(t *testing.T) {
	const chars = "abzABZ019_ -\u00e9"
	labels := make([]string, 0, (1+len(chars))*len(chars))
	for _, first := range chars {
		labels = append(labels, string(first))
		for _, second := range chars {
			labels = append(labels, string(first)+string(second))
		}
	}
	for _, identity := range []uint32{types.EnumCollationGeneralCI, types.EnumCollationUTF8MB4UnicodeCI, types.EnumCollationUTF8Bin} {
		for _, left := range labels {
			leftKey, err := types.EnumMemberKey(identity, left)
			require.NoError(t, err)
			for _, right := range labels {
				rightKey, err := types.EnumMemberKey(identity, right)
				require.NoError(t, err)
				require.Equal(t, leftKey == rightKey, sameLabelIn(identity, left, right), "%q and %q in collation %d", left, right, identity)
			}
		}
	}
}

func TestSameMembersInTwoCollationsAreNotDecoded(t *testing.T) {
	var lists memberLists
	left := &plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b", EnumCollation: types.EnumCollationGeneralCI}
	right := &plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b", EnumCollation: types.EnumCollationUTF8Bin}
	require.True(t, lists.sameNumbering([]*plan.Type{left}, []*plan.Type{right}))
	require.Empty(t, lists)
}
