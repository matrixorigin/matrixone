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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func newEnumComparisonMock(t *testing.T) *MockOptimizer {
	t.Helper()
	mock := newMySQLSpecialOrderMock()
	cleanupMockProcess(t, mock.ctxt.GetProcess())
	return mock
}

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
			mock := newEnumComparisonMock(t)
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

func TestEnumLiteralListUsesStoredOrdinals(t *testing.T) {
	for _, tc := range []struct {
		sql, op   string
		collation uint32
		want      []types.Enum
	}{
		{"select e in ('high', 'low ') from enum_order_t", "in", types.EnumCollationUTF8Bin, []types.Enum{1, 3}},
		{"select e not in ('LOW', 'mid', 'low') from enum_order_t", "not_in", types.EnumCollationGeneralCI, []types.Enum{1, 2}},
	} {
		t.Run(tc.op, func(t *testing.T) {
			mock := newEnumComparisonMock(t)
			mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumCollation = tc.collation
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			found := groupedNumericFunctions(p, tc.op)
			require.Len(t, found, 1)
			args := found[0].GetF().Args
			require.NotNil(t, args[0].GetCol())
			require.Equal(t, int32(types.T_enum), args[0].Typ.Id)
			list, err := ConstantFold(nil, args[1], mock.ctxt.GetProcess(), false, true)
			require.NoError(t, err)
			require.NotNil(t, list.GetVec())
			keys := vector.NewVec(types.T_any.ToType())
			require.NoError(t, keys.UnmarshalBinary(list.GetVec().Data))
			require.Equal(t, tc.want, vector.MustFixedColWithTypeCheck[types.Enum](keys))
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
			mock := newEnumComparisonMock(t)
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
			mock := newEnumComparisonMock(t)
			mock.ctxt.tables["enum_order_t"].Cols[1].Typ.EnumCollation = types.EnumCollationGeneralCI
			p, err := runOneStmt(mock, t, query)
			require.NoError(t, err)
			require.Empty(t, groupedNumericFunctions(p, "_enum_general_ci_key"))
		})
	}

	// Empty display values can denote both ordinal zero and an empty member.
	mock := newEnumComparisonMock(t)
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
		"select regexp_instr('a' collate utf8mb4_general_ci, 'A' collate utf8mb4_bin, 1, 1, 0, 'u')",
		"select regexp_substr('a' collate utf8mb4_general_ci, 'A' collate utf8mb4_bin, 1, 1, 'u')",
		"select regexp_replace('a' collate utf8mb4_general_ci, 'A' collate utf8mb4_bin, 'X', 1, 0, 'u')",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := runOneStmt(newEnumComparisonMock(t), t, sql)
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
			p, err := runOneStmt(newEnumComparisonMock(t), t, sql)
			require.NoError(t, err, sql)
			require.Len(t, groupedNumericFunctions(p, "rand"), 1, sql)
		}
		for _, subject := range []string{"cast(rand() as char)", "cast(rand() as binary)"} {
			mock := newEnumComparisonMock(t)
			mock.ctxt.tables["enum_order_t"].Cols[3].Typ.EnumEncoding = types.EnumCollationGeneralCI
			sql := "select " + subject + " " + op + " v and binary v from enum_order_t"
			p, err := runOneStmt(mock, t, sql)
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

func TestRegexpMatchTypeBindPreservesOperandCollationAndBinaryMetadata(t *testing.T) {
	ctx := t.Context()
	makeArgs := func(name string, subject, pattern *Expr, withMatchType bool) []*Expr {
		one := makePlan2Int64ConstExprWithType(1)
		zero := makePlan2Int64ConstExprWithType(0)
		flag := makePlan2StringConstExprWithType("u")
		switch name {
		case "regexp_substr":
			args := []*Expr{subject, pattern, one, one}
			if withMatchType {
				args = append(args, flag)
			}
			return args
		case "regexp_instr":
			args := []*Expr{subject, pattern, one, one, zero}
			if withMatchType {
				args = append(args, flag)
			}
			return args
		case "regexp_replace":
			args := []*Expr{subject, pattern, makePlan2StringConstExprWithType("X"), one, zero}
			if withMatchType {
				args = append(args, flag)
			}
			return args
		default:
			t.Fatalf("unexpected function %s", name)
			return nil
		}
	}

	// 1. Implicit CHAR/TEXT -> VARCHAR subject casts and BINARY/VARBINARY/BLOB -> VARCHAR
	// pattern casts preserve collation/binary identity on the three new match_type arities,
	// while legacy arities keep their historical cast target.
	for _, name := range []string{"regexp_substr", "regexp_instr", "regexp_replace"} {
		for _, oid := range []types.T{types.T_char, types.T_text} {
			t.Run(name+"/subject_"+oid.String(), func(t *testing.T) {
				col := &Expr{Typ: Type{Id: int32(oid), Width: 7}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
				(stringCollation{identity: types.EnumCollationGeneralCI, rank: 2}).apply(&col.Typ)
				pat := makePlan2StringConstExprWithType("abc")

				bound, err := BindFuncExprImplByPlanExpr(ctx, name, makeArgs(name, col, pat, true))
				require.NoError(t, err)
				subj := bound.GetF().Args[0]
				require.Equal(t, "cast", subj.GetF().Func.ObjName)
				require.Equal(t, int32(types.T_varchar), subj.Typ.Id)
				require.Equal(t, types.EnumCollationGeneralCI, subj.Typ.EnumEncoding)

				legacy, err := BindFuncExprImplByPlanExpr(ctx, name, makeArgs(name, DeepCopyExpr(col), DeepCopyExpr(pat), false))
				require.NoError(t, err)
				require.Equal(t, uint32(0), legacy.GetF().Args[0].Typ.EnumEncoding)
			})
		}

		for _, oid := range []types.T{types.T_binary, types.T_varbinary, types.T_blob} {
			t.Run(name+"/pattern_"+oid.String(), func(t *testing.T) {
				subj := &Expr{Typ: Type{Id: int32(types.T_varchar), Width: 40}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
				(stringCollation{identity: types.EnumCollationGeneralCI, rank: 2}).apply(&subj.Typ)
				pat := &Expr{Typ: Type{Id: int32(oid), Width: 3}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}

				bound, err := BindFuncExprImplByPlanExpr(ctx, name, makeArgs(name, subj, pat, true))
				require.NoError(t, err)
				gotPat := bound.GetF().Args[1]
				require.Equal(t, "cast", gotPat.GetF().Func.ObjName)
				require.Equal(t, int32(types.T_varchar), gotPat.Typ.Id)
				require.Equal(t, uint32(types.CharsetBinary), gotPat.Typ.EnumEncoding)
			})
		}

		// Runtime prepared parameter ? (T_text) is decoded directly as T_varchar without a cast.
		t.Run(name+"/prepared_param_pattern", func(t *testing.T) {
			subj := &Expr{Typ: Type{Id: int32(types.T_varchar), Width: 40}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
			(stringCollation{identity: types.EnumCollationGeneralCI, rank: 2}).apply(&subj.Typ)
			param := &Expr{Typ: Type{Id: int32(types.T_text)}, Expr: &planpb.Expr_P{P: &planpb.ParamRef{Pos: 0}}}

			bound, err := BindFuncExprImplByPlanExpr(ctx, name, makeArgs(name, subj, param, true))
			require.NoError(t, err)
			require.NotNil(t, bound.GetF().Args[1].GetP())
			require.Equal(t, int32(types.T_varchar), bound.GetF().Args[1].Typ.Id)
		})
	}

	// 2. rewriteEnumTextComparison resolves explicit COLLATE (both directions + unicode_ci +
	// unsupported legacy explicit), binary pattern on general-CI subject, utf8mb4_bin column
	// pattern on general-CI subject, general-CI column pattern on plain literal subject, and
	// leaves plain/unmatched cases untouched.
	mkCol := func(oid types.T, identity uint32, scale int32) *Expr {
		e := &Expr{Typ: Type{Id: int32(oid), Width: 40, Scale: scale}, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{}}}
		if identity != 0 {
			(stringCollation{identity: identity, rank: 2}).apply(&e.Typ)
		}
		return e
	}
	mkExplicitLit := func(val string, identity uint32) *Expr {
		e := makePlan2StringConstExprWithType(val)
		(stringCollation{identity: identity, rank: 0}).apply(&e.Typ)
		return e
	}

	for _, tc := range []struct {
		name         string
		subject      *Expr
		pattern      *Expr
		wantEncoding uint32
	}{
		{
			name:         "ci_col_with_explicit_bin_pat",
			subject:      mkCol(types.T_varchar, types.EnumCollationGeneralCI, 0),
			pattern:      mkExplicitLit("abc", types.EnumCollationUTF8Bin),
			wantEncoding: types.EnumCollationUTF8Bin,
		},
		{
			name:         "plain_lit_with_explicit_ci_pat",
			subject:      makePlan2StringConstExprWithType("Abc abc"),
			pattern:      mkExplicitLit("abc", types.EnumCollationGeneralCI),
			wantEncoding: types.EnumCollationGeneralCI,
		},
		{
			name:         "plain_lit_with_explicit_unicode_ci_pat",
			subject:      makePlan2StringConstExprWithType("Abc abc"),
			pattern:      mkExplicitLit("abc", unicodeCILiteralCollation),
			wantEncoding: types.EnumCollationGeneralCI,
		},
		{
			name:         "explicit_legacy_0900_untouched",
			subject:      mkExplicitLit("Abc abc", types.EnumCollationLegacy),
			pattern:      makePlan2StringConstExprWithType("abc"),
			wantEncoding: types.EnumCollationLegacy,
		},
		{
			name:         "ci_col_with_binary_col_pat",
			subject:      mkCol(types.T_varchar, types.EnumCollationGeneralCI, 0),
			pattern:      mkCol(types.T_binary, 0, 0),
			wantEncoding: uint32(types.CharsetBinary),
		},
		{
			name:         "ci_col_with_utf8mb4_bin_col_pat",
			subject:      mkCol(types.T_varchar, types.EnumCollationGeneralCI, 0),
			pattern:      mkCol(types.T_varchar, 0, types.UTF8MB4BinColumnScale),
			wantEncoding: types.EnumCollationUTF8Bin,
		},
		{
			name:         "plain_lit_with_ci_col_pat",
			subject:      makePlan2StringConstExprWithType("Abc abc"),
			pattern:      mkCol(types.T_varchar, types.EnumCollationGeneralCI, 0),
			wantEncoding: types.EnumCollationGeneralCI,
		},
		{
			name:         "plain_lit_with_plain_lit_untouched",
			subject:      makePlan2StringConstExprWithType("Abc abc"),
			pattern:      makePlan2StringConstExprWithType("abc"),
			wantEncoding: types.EnumCollationLegacy,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rewritten, err := rewriteEnumTextComparison(ctx, "regexp_instr", makeArgs("regexp_instr", tc.subject, tc.pattern, true), nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.wantEncoding, rewritten[0].Typ.EnumEncoding)
		})
	}

	// 3. Value-returning 5-arg REGEXP_SUBSTR and 6-arg REGEXP_REPLACE must preserve
	// the resolved collation identity AND explicit coercibility rank (0) on their output
	// Expr.Typ so downstream consumers (REGEXP_LIKE, =, views) observe the selected derivation.
	for _, fn := range []string{"regexp_substr", "regexp_replace"} {
		for _, tc := range []struct {
			name         string
			subject      *Expr
			pattern      *Expr
			wantEncoding uint32
			wantRank     uint32
		}{
			{
				name:         "explicit_ci_subj_vs_plain_col_pat",
				subject:      mkExplicitLit("Abc abc", types.EnumCollationGeneralCI),
				pattern:      mkCol(types.T_varchar, 0, 0),
				wantEncoding: types.EnumCollationGeneralCI,
				wantRank:     0,
			},
			{
				name:         "explicit_ci_subj_vs_bin_col_pat",
				subject:      mkExplicitLit("Abc abc", types.EnumCollationGeneralCI),
				pattern:      mkCol(types.T_varchar, 0, types.UTF8MB4BinColumnScale),
				wantEncoding: types.EnumCollationGeneralCI,
				wantRank:     0,
			},
			{
				name:         "ci_col_subj_vs_explicit_bin_pat",
				subject:      mkCol(types.T_varchar, types.EnumCollationGeneralCI, 0),
				pattern:      mkExplicitLit("abc", types.EnumCollationUTF8Bin),
				wantEncoding: types.EnumCollationUTF8Bin,
				wantRank:     0,
			},
			{
				name:         "plain_col_subj_vs_explicit_ci_pat",
				subject:      mkCol(types.T_varchar, 0, 0),
				pattern:      mkExplicitLit("abc", types.EnumCollationGeneralCI),
				wantEncoding: types.EnumCollationGeneralCI,
				wantRank:     0,
			},
			{
				name:         "plain_lit_subj_vs_ci_col_pat",
				subject:      makePlan2StringConstExprWithType("Abc abc"),
				pattern:      mkCol(types.T_varchar, types.EnumCollationGeneralCI, 0),
				wantEncoding: types.EnumCollationGeneralCI,
				wantRank:     2,
			},
		} {
			t.Run(fn+"/result_"+tc.name, func(t *testing.T) {
				rewritten, err := rewriteEnumTextComparison(ctx, fn, makeArgs(fn, tc.subject, tc.pattern, true), nil, nil)
				require.NoError(t, err)
				require.Equal(t, tc.wantEncoding, rewritten[0].Typ.EnumEncoding)
				require.True(t, rewritten[0].Typ.CollationCoercibilitySet)
				require.Equal(t, tc.wantRank, rewritten[0].Typ.CollationCoercibility)

				bound, err := BindFuncExprImplByPlanExpr(ctx, fn, rewritten)
				require.NoError(t, err)
				require.Equal(t, tc.wantEncoding, bound.Typ.EnumEncoding)
				require.True(t, bound.Typ.CollationCoercibilitySet)
				require.Equal(t, tc.wantRank, bound.Typ.CollationCoercibility)
			})
		}

		// Legacy arity control (4-arg SUBSTR, 5-arg REPLACE): output keeps legacy behavior.
		t.Run(fn+"/legacy_result_control", func(t *testing.T) {
			subj := mkCol(types.T_varchar, types.EnumCollationGeneralCI, 0)
			pat := mkCol(types.T_varchar, 0, 0)
			rewritten, err := rewriteEnumTextComparison(ctx, fn, makeArgs(fn, subj, pat, false), nil, nil)
			require.NoError(t, err)
			bound, err := BindFuncExprImplByPlanExpr(ctx, fn, rewritten)
			require.NoError(t, err)
			require.Equal(t, uint32(0), bound.Typ.EnumEncoding)
		})
	}
}
