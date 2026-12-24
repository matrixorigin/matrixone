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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestEnumLikeRespectsBinaryOperands(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  uint32
	}{
		{"select e like 'l%' from enum_order_t", types.EnumCollationGeneralCI},
		{"select e like binary 'l%' from enum_order_t", uint32(types.CharsetBinary)},
		{"select e like cast('l%' as binary) from enum_order_t", uint32(types.CharsetBinary)},
		{"select e like 'l#_%' escape binary '#' from enum_order_t", uint32(types.CharsetBinary)},
	} {
		t.Run(tc.query, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumCollation = types.EnumCollationGeneralCI
			p, err := runOneStmt(mock, t, tc.query)
			require.NoError(t, err)
			var found []*planpb.Expr
			for _, n := range p.GetQuery().Nodes {
				for _, expr := range n.ProjectList {
					walkPlanExpr(expr, func(e *planpb.Expr) {
						if f := e.GetF(); f != nil && f.Func != nil && f.Func.ObjName == "like" {
							found = append(found, e)
						}
					})
				}
			}
			require.Len(t, found, 1)
			require.Equal(t, tc.want, found[0].GetF().Args[0].Typ.EnumEncoding)
		})
	}
}

func TestEnumInUsesBinaryCollationForTheWholeList(t *testing.T) {
	for _, query := range []string{
		"select e in (binary 'none', 'LOW') from enum_order_t",
		"select e not in ('LOW', binary 'none') from enum_order_t",
		"select e in (binary 'none', 'LOW', 1) from enum_order_t",
	} {
		t.Run(query, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumCollation = types.EnumCollationGeneralCI
			p, err := runOneStmt(mock, t, query)
			require.NoError(t, err)
			require.Empty(t, groupedNumericFunctions(p, "_enum_general_ci_key"))
		})
	}
}

func TestEnumLiteralSubqueryComparisonUsesStoredOrdinal(t *testing.T) {
	for _, query := range []string{
		"select 'missing' in (select e from enum_order_t)",
		"select 'LOW' in (select e from enum_order_t)",
		"select 'missing' not in (select e from enum_order_t)",
		"select 'missing' = any (select e from enum_order_t)",
		"select 'missing' in (select distinct e from enum_order_t)",
	} {
		t.Run(query, func(t *testing.T) {
			mock := newMySQLSpecialOrderMock()
			mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumCollation = types.EnumCollationGeneralCI
			p, err := runOneStmt(mock, t, query)
			require.NoError(t, err)
			require.Empty(t, groupedNumericFunctions(p, "_enum_general_ci_key"))
		})
	}

	// Empty display values can denote both ordinal zero and an empty member.
	mock := newMySQLSpecialOrderMock()
	typ := &mock.ctxt.tables["enum_order_t"].Cols[1].Typ
	var err error
	typ.Enumvalues, typ.EnumEncoding, err = types.EncodeEnumMembers([]string{"", "low"})
	require.NoError(t, err)
	typ.EnumCollation = types.EnumCollationGeneralCI
	p, err := runOneStmt(mock, t, "select '' in (select e from enum_order_t)")
	require.NoError(t, err)
	require.Empty(t, groupedNumericFunctions(p, "_enum_general_ci_key"))
}

func TestRegexpSubjectCastPreservesCollation(t *testing.T) {
	for _, name := range []string{"reg_match", "not_reg_match"} {
		for _, oid := range []types.T{types.T_char, types.T_text} {
			for _, identity := range []uint32{types.EnumCollationGeneralCI, types.EnumCollationUTF8Bin} {
				t.Run(name+"/"+oid.String(), func(t *testing.T) {
					col := &Expr{Typ: Type{Id: int32(oid), Width: 5}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
					(stringCollation{identity: identity, rank: 2}).apply(&col.Typ)
					pattern := makePlan2StringConstExprWithType("^alice$")
					bound, err := BindFuncExprImplByPlanExpr(t.Context(), name, []*Expr{col, pattern})
					require.NoError(t, err)
					subject := bound.GetF().Args[0]
					require.Equal(t, "cast", subject.GetF().Func.ObjName)
					require.Equal(t, int32(types.T_varchar), subject.Typ.Id)
					require.Equal(t, identity, subject.Typ.EnumEncoding)
					require.Equal(t, identity, subject.GetF().Args[1].Typ.EnumEncoding)
				})
			}
		}
	}
}

func TestExplicitCollationConflicts(t *testing.T) {
	for _, sql := range []string{
		"select 'b' between 'a' collate utf8mb4_bin and 'c' collate utf8mb4_unicode_ci",
		"select 'b' not between 'a' collate utf8mb4_bin and 'c' collate utf8mb4_unicode_ci",
		"select 'b' not between lower('A' collate utf8mb4_bin) and upper('c' collate utf8mb4_unicode_ci)",
		"select 'straße' collate utf8mb4_unicode_ci = 'STRASSE' collate utf8mb4_general_ci",
		"select 'STRASSE' collate utf8mb4_general_ci = 'straße' collate utf8mb4_unicode_ci",
		"select 'a' collate utf8mb4_bin like 'A' collate utf8mb4_unicode_ci",
		"select regexp_like('a' collate utf8mb4_general_ci, 'A' collate utf8mb4_bin, 'i')",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := runOneStmt(newMySQLSpecialOrderMock(), t, sql)
			require.ErrorContains(t, err, "Illegal mix of collations")
			var mix *moerr.Error
			require.ErrorAs(t, err, &mix)
			require.Equal(t, moerr.ER_CANT_AGGREGATE_2COLLATIONS, mix.MySQLCode())
		})
	}
}

func TestCollatedRangeEvaluatesSubjectOnce(t *testing.T) {
	for _, op := range []string{"between", "not between"} {
		for _, bound := range []string{"'0' collate utf8mb4_unicode_ci", "lower('0' collate utf8mb4_unicode_ci)"} {
			sql := "select cast(rand() as char) " + op + " " + bound + " and v from enum_order_t"
			p, err := runOneStmt(newMySQLSpecialOrderMock(), t, sql)
			require.NoError(t, err, sql)
			require.Len(t, groupedNumericFunctions(p, "rand"), 1, sql)
		}
	}
}

func TestUnicodeCILiteralComparisonKeys(t *testing.T) {
	for _, op := range []string{"=", "<>", "<=>"} {
		left := makePlan2StringConstExprWithType("straße")
		right := makePlan2StringConstExprWithType("STRASSE")
		(stringCollation{identity: unicodeCILiteralCollation, rank: 0}).apply(&right.Typ)
		args, err := rewriteEnumTextComparison(t.Context(), op, []*Expr{left, right}, nil, nil)
		require.NoError(t, err)
		require.Len(t, args, 2)
		for _, arg := range args {
			require.NotNil(t, arg.GetF())
			require.Equal(t, "_unicode_ci_key", arg.GetF().Func.ObjName)
		}
	}
}
