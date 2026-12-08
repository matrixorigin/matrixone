// Copyright 2024 Matrix Origin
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

package external

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestHiveBoundPartitionComparison(t *testing.T) {
	for _, tc := range []struct {
		name         string
		oid          types.T
		charset      uint8
		raw, literal string
		want         MatchResult
	}{
		{"leading zero", types.T_text, types.CharsetLegacy, "01", "1", MatchFalse},
		{"text trailing space", types.T_varchar, types.CharsetLegacy, "a ", "a", MatchFalse},
		{"char pad", types.T_char, types.CharsetLegacy, "a ", "a", MatchTrue},
		{"unicode equality", types.T_text, types.CharsetUTF8MB4UnicodeCI, "CAFÉ", "cafe", MatchTrue},
		{"unicode mismatch", types.T_text, types.CharsetUTF8MB4UnicodeCI, "cat", "cafe", MatchFalse},
		{"alternate date spelling", types.T_date, 0, "20240229", "2024-02-29", MatchTrue},
		{"invalid date", types.T_date, 0, "2024-02-30", "2024-02-29", MatchUnknown},
		{"leap boundary", types.T_date, 0, "2024-03-01", "2024-02-29", MatchFalse},
		{"default null", types.T_text, 0, HiveDefaultPartition, "x", MatchFalse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, lit := makeColExpr(0, "k"), makeLitString(tc.literal)
			col.Typ = plan.Type{Id: int32(tc.oid), Charset: uint32(tc.charset)}
			lit.Typ = col.Typ
			if tc.oid == types.T_date {
				d, e := types.ParseDateCast(tc.literal)
				require.NoError(t, e)
				lit.Expr = &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Dateval{Dateval: int32(d)}}}
			}
			def := &plan.TableDef{Cols: []*plan.ColDef{{Name: "k", Typ: col.Typ}}}
			hint := ExtractPartitionPruneExprFromExprs(def, []*plan.Expr{makeEqExpr(col, lit)}, map[string]bool{"k": true})
			require.NotNil(t, hint)
			typ := tree.HivePartColType{Id: col.Typ.Id, Charset: col.Typ.Charset, NullAbility: true}
			require.Equal(t, tc.want, hint.EvalPartial(map[string]string{"k": tc.raw}, map[string]tree.HivePartColType{"k": typ}))
		})
	}
}
