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

func TestSameMySQLSpecialMemberNumbering(t *testing.T) {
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
		{"two enum members against a set", enum("a,b", ci), set("a,b,c"), true},
		{"three enum members against a set", enum("a,b,c", ci), set("a,b,c"), false},
		{"three enum members against a set of one", enum("a,b,c", ci), set("a"), true},
		{"enum against a set in another order", enum("a,b", ci), set("b,a"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, sameMySQLSpecialMemberNumbering(&tc.left, &tc.right))
			require.Equal(t, tc.want, sameMySQLSpecialMemberNumbering(&tc.right, &tc.left))
		})
	}
}
