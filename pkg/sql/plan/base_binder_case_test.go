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

package plan

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestDateFallbackValueDomain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		other types.T
		want  types.T
		width int32
	}{
		{"coalesce", types.T_varbinary, types.T_varbinary, 3},
		{"coalesce", types.T_varbinary, types.T_varbinary, 32},
		{"case", types.T_varbinary, types.T_varbinary, 3},
		{"if", types.T_varbinary, types.T_varbinary, 32},
		{"case", types.T_varchar, types.T_varchar, 32},
		{"if", types.T_char, types.T_varchar, 3},
		{"coalesce", types.T_date, types.T_date, 0},
	} {
		for _, reverse := range []bool{false, true} {
			col := func(oid types.T, pos int32) *Expr {
				typ := oid.ToType()
				if oid != types.T_date {
					typ.Width = tc.width
				}
				return &Expr{Typ: makePlan2Type(&typ), Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: pos}}}
			}
			args := []*Expr{col(types.T_date, 0), col(tc.other, 1)}
			if tc.other == types.T_varchar {
				args[1].Typ.EnumEncoding = types.EnumCollationGeneralCI
			}
			if reverse {
				args[0], args[1] = args[1], args[0]
			}
			if tc.name != "coalesce" {
				args = append([]*Expr{makePlan2BoolConstExprWithType(false)}, args...)
			}
			got, err := BindFuncExprImplByPlanExpr(t.Context(), tc.name, args)
			require.NoError(t, err, tc.name)
			require.Equal(t, tc.want, types.T(got.Typ.Id), "%s %s reverse=%t", tc.name, tc.other, reverse)
			if tc.want != types.T_date {
				require.Equal(t, max(int32(10), tc.width), got.Typ.Width, tc.name)
				if tc.other == types.T_varchar {
					require.Equal(t, uint32(types.EnumCollationGeneralCI), got.Typ.EnumEncoding, tc.name)
				} else {
					require.Equal(t, types.CharsetType(tc.want), makeTypeByPlan2Expr(got).Charset, tc.name)
				}
			}
		}
	}
	for _, other := range []types.T{types.T_datetime, types.T_blob, types.T_int64, types.T_any} {
		// In particular, a parameter is not the same as a literal NULL.
		args := []*Expr{{}, {}, {}}
		_, ok := dateFallbackType("coalesce", args, []types.Type{
			types.T_date.ToType(), types.T_varbinary.ToType(), other.ToType(),
		})
		require.False(t, ok, other)
	}
	binaryText := types.T_varchar.ToType()
	binaryText.Charset = types.CharsetBinary
	_, ok := dateFallbackType("case", []*Expr{{}, {}, {}}, []types.Type{
		types.T_bool.ToType(), types.T_date.ToType(), binaryText,
	})
	require.False(t, ok)
}

func TestBindFuncExprImplByPlanExpr_CaseDifferentDecimalScale(t *testing.T) {
	ctx := context.Background()

	condExpr := makePlan2BoolConstExprWithType(false)
	thenExpr := makeDecimal128ConstExpr("-58140.00", 23, 2)
	elseExpr := makeDecimal128ConstExpr("-408180.5580000", 38, 7)

	result, err := BindFuncExprImplByPlanExpr(ctx, "case", []*planpb.Expr{condExpr, thenExpr, elseExpr})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Equal(t, int32(types.T_decimal128), result.Typ.Id)
	require.Equal(t, int32(38), result.Typ.Width)
	require.Equal(t, int32(7), result.Typ.Scale)

	funcExpr := result.GetF()
	require.NotNil(t, funcExpr)
	require.Len(t, funcExpr.Args, 3)

	arg1 := funcExpr.Args[1]
	require.True(t, isCastExpr(arg1), "THEN value should be cast when CASE decimal branch scales differ")
	require.Equal(t, int32(types.T_decimal128), arg1.Typ.Id)
	require.Equal(t, int32(38), arg1.Typ.Width)
	require.Equal(t, int32(7), arg1.Typ.Scale)
	require.False(t, isCastExpr(funcExpr.Args[2]), "ELSE value already has the common decimal scale")
}
