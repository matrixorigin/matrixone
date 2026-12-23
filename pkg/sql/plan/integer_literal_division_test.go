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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestIntegerLiteralDivisionRoundsAtOutputScale(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		scale int32
		want  string
	}{
		{"select 50/101", 4, "0.4950"},
		{"select 1/32", 4, "0.0313"},
		{"select +2/3", 4, "0.6667"},
		{"select -2/3", 4, "-0.6667"},
		{"select 2/(-3)", 4, "-0.6667"},
		{"select -2/-3", 4, "0.6667"},
		{"select -(-(+1))/(-2)", 0, "0"},
		{"select -9223372036854775808/1", 4, "-9223372036854775808.0000"},
		{"select -18446744073709551615/+1", 4, "-18446744073709551615.0000"},
		{"select 2/-3", 30, "-0.666666666666666666666666666667"},
		{"select 50/101", 0, "0"},
		{"select 1/2", 0, "0"},
		{"select -5/3", 0, "-1"},
		{"select 2/3", 8, "0.66666667"},
		{"select 2/3", 9, "0.666666666"},
		{"select 2/3", 10, "0.6666666667"},
		{"select -2/3", 18, "-0.666666666666666666"},
		{"select 2/3", 27, "0.666666666666666666666666666"},
		{"select 50/101", 8, "0.49504950"},
		{"select 1/100000", 19, "0.0000100000000000000"},
		{"select 2/3", 30, "0.666666666666666666666666666667"},
		{"select 18446744073709551615/18446744073709551615", 30, "1.000000000000000000000000000000"},
		{"select 18446744073709551615/1", 18, "18446744073709551615.000000000000000000"},
		{"select 9223372036854775808/18446744073709551615", 18, "0.500000000000000000"},
	} {
		t.Run(tc.sql+"/"+tc.want, func(t *testing.T) {
			ctx := NewMockCompilerContext(true)
			ctx.ResolveVariableFunc = func(name string, system, global bool) (any, error) {
				if name == "div_precision_increment" && system && !global {
					return int64(tc.scale), nil
				}
				return (&MockCompilerContext{}).ResolveVariable(name, system, global)
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr
			builder := &QueryBuilder{compCtx: ctx}
			binder := NewDefaultBinder(t.Context(), builder, NewBindContext(builder, nil), planpb.Type{}, nil)
			bound, err := binder.BindExpr(expr, 0, false)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_decimal128), bound.Typ.Id)
			require.Equal(t, tc.scale, bound.Typ.Scale)
			require.Equal(t, min(int32(38), 20+tc.scale), bound.Typ.Width)
			require.True(t, builder.hasUntrackedSessionDependency)

			folded, err := ConstantFold(batch.EmptyForConstFoldBatch, bound, ctx.GetProcess(), false, true)
			require.NoError(t, err)
			dec := folded.GetLit().GetDecimal128Val()
			require.NotNil(t, dec)
			actual := types.Decimal128{B0_63: uint64(dec.A), B64_127: uint64(dec.B)}
			require.Equal(t, tc.want, actual.Format(tc.scale))
		})
	}
}
