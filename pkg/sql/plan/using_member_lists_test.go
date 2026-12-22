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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func TestSameLabelsForStoredValues(t *testing.T) {
	enum := func(members string, identity uint32) plan.Type {
		return plan.Type{Id: int32(types.T_enum), Enumvalues: members, EnumCollation: identity}
	}
	set := func(members string) plan.Type {
		return plan.Type{Id: int32(types.T_uint64), Enumvalues: members}
	}
	framed := func(members ...string) plan.Type {
		payload, encoding, err := types.EncodeEnumMembers(members)
		require.NoError(t, err)
		typ := enum(payload, types.EnumCollationGeneralCI)
		typ.Charset = encoding
		return typ
	}
	text := plan.Type{Id: int32(types.T_varchar)}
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
		{"two enum members against a set", enum("a,b", ci), set("a,b,c"), true},
		{"three enum members against a set", enum("a,b,c", ci), set("a,b,c"), false},
		{"third enum member is the first two of a set", framed("a", "b", "a,b"), set("a,b"), true},
		{"enum with a duplicate label", enum("a", ci), enum("a,A", ci), false},
		{"same enum with a duplicate label", enum("a,A", ci), enum("a,A", ci), false},
		{"binary enum with labels in two cases", enum("a,A", bin), enum("a,A", bin), true},
		{"enum against text", enum("a,b", ci), text, false},
		{"enum of digits in another order against text", enum("2,1", ci), text, false},
		{"enum of its own ordinals against text", enum("1,2", ci), text, true},
		{"set of its own bitmaps against text", set("1,2,4"), text, true},
		{"set against text", set("2,1"), text, false},
		{"enum against a number", enum("a,b", ci), plan.Type{Id: int32(types.T_int64)}, true},
		{"text against text", text, text, true},
		{"three enum members against a set of one", enum("a,b,c", ci), set("a"), true},
		{"enum against a set in another order", enum("a,b", ci), set("b,a"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sameLabelsForStoredValues(&tc.left, &tc.right))
			require.Equal(t, tc.want, sameLabelsForStoredValues(&tc.right, &tc.left))
		})
	}
}
