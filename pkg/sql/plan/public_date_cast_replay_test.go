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
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestPublicDateCastReplayTimestampAssignment(t *testing.T) {
	for _, tc := range []struct {
		name, source string
		hours        int
	}{
		{"direct_positive_offset", "'990101'", 8},
		{"concat_negative_offset", "concat('99','0101')", -3},
		{"direct_utc", "'990101'", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			ctx.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
				switch name {
				case "explicit_defaults_for_timestamp":
					return true, nil
				case "sql_mode":
					return "STRICT_TRANS_TABLES,NO_ZERO_DATE", nil
				default:
					return nil, nil
				}
			}
			session := ctx.GetProcess().GetSessionInfo()
			session.SqlMode = "STRICT_TRANS_TABLES,NO_ZERO_DATE"
			creation := time.FixedZone("creation", tc.hours*3600)
			session.TimeZone = creation
			def := tableDumpDDLCreate(t, ctx, "create table t (id int primary key,d timestamp null default (cast("+tc.source+" as date)))")
			col := tableDumpDDLColumn(t, def, "d")
			require.Equal(t, int32(types.T_timestamp), col.Typ.Id)
			require.True(t, col.Default.NullAbility)
			require.True(t, isGeneratedExpressionDefault(col.Default))
			lit := col.Default.Expr.GetLit()
			require.NotNil(t, lit)
			require.False(t, lit.GetIsnull())
			require.IsType(t, &plan.Literal_Timestampval{}, lit.GetValue())
			midnight := time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
			require.Equal(t, midnight-int64(tc.hours*3600), types.Timestamp(lit.GetTimestampval()).Unix())
			t.Run("creation_zone", func(t *testing.T) {
				requirePublicDateReplayRejection(t, ctx, def, "default for column d")
				require.Same(t, creation, session.TimeZone)
			})
			t.Run("different_zone", func(t *testing.T) {
				show := time.FixedZone("show", 3*3600)
				session.TimeZone = show
				requirePublicDateReplayRejection(t, ctx, def, "default for column d")
				require.Same(t, show, session.TimeZone)
			})
		})
	}
}

func TestPublicDateCastReplayTimestampControls(t *testing.T) {
	for _, tc := range []struct{ name, ddl string }{
		{"ordinary_source", "create table t (id int primary key,d timestamp null default (cast('19990101' as date)))"},
		{"executable_source", "create table t (id int primary key,v varchar(12),d timestamp null default (cast(v as date)))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			ctx.GetProcess().GetSessionInfo().TimeZone = time.UTC
			def := tableDumpDDLCreate(t, ctx, tc.ddl)
			want := tableDumpDDLColumn(t, def, "d").Default
			if tc.name == "executable_source" {
				require.NotNil(t, want.Expr.GetF())
			}
			for _, withContext := range []bool{true, false} {
				rebuilt := publicDateReplayRoundTrip(t, ctx, def, withContext)
				got := tableDumpDDLColumn(t, rebuilt, "d").Default
				require.Equal(t, want.NullAbility, got.NullAbility)
				require.True(t, sameTableDumpBoundExpression(want.Expr, got.Expr))
			}
		})
	}
}

func TestPublicDateCastReplayMixedCheck(t *testing.T) {
	const ddl = "create table t (id int primary key,v varchar(64),w varchar(64)%s,constraint ck check (%s))"
	for _, tc := range []struct {
		name, expression string
		explicit         int
		mixed            bool
	}{
		{"explicit_left", "cast(v as date) = w", 0, true},
		{"explicit_right", "w = cast(v as date)", 1, true},
		{"only_explicit", "cast(v as date) = d", 0, false},
		{"only_implicit", "d = w", -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			extra := ""
			if !tc.mixed {
				extra = ",d date"
			}
			def := tableDumpDDLCreate(t, ctx, fmt.Sprintf(ddl, extra, tc.expression))
			require.Len(t, def.Checks, 1)
			check := def.Checks[0]
			require.NotEmpty(t, check.OriginSql)
			args := check.Check.GetF().GetArgs()
			require.Len(t, args, 2)
			if tc.explicit >= 0 {
				cast := args[tc.explicit]
				require.True(t, isTextDateCast(cast, function.CompactDateCastOverload))
				require.True(t, cast.GetF().GetSyntaxExplicitCast())
				require.EqualValues(t, 1, cast.GetF().Args[0].GetCol().GetColPos())
			}
			if tc.mixed || tc.explicit == -1 {
				implicit := 1
				if tc.explicit == 1 {
					implicit = 0
				}
				cast := args[implicit]
				require.True(t, isTextDateCast(cast, 0))
				require.False(t, cast.GetF().GetSyntaxExplicitCast())
				require.EqualValues(t, 2, cast.GetF().Args[0].GetCol().GetColPos())
			}
			before := proto.Clone(def).(*plan.TableDef)
			for _, entry := range []struct {
				name        string
				withContext bool
			}{{"with_context", true}, {"direct", false}} {
				t.Run(entry.name, func(t *testing.T) {
					rebuilt := publicDateReplayRoundTrip(t, ctx, def, entry.withContext)
					require.Len(t, rebuilt.Checks, 1)
					require.Equal(t, check.Name, rebuilt.Checks[0].Name)
					require.True(t, sameTableDumpBoundExpression(check.Check, rebuilt.Checks[0].Check))
					require.True(t, proto.Equal(before, def))
				})
			}
		})
	}
}

func TestPublicDateCastReplayMixedCheckUnproved(t *testing.T) {
	const ddl = "create table t (id int primary key,v varchar(64),w varchar(64),constraint ck check (cast(v as date) = w))"
	ctx := newTestCompiler(t, false)
	current := tableDumpDDLCreate(t, ctx, ddl)
	missing := proto.Clone(current).(*plan.TableDef)
	missing.Checks[0].Check = nil
	requirePublicDateReplayRejection(t, ctx, missing, "CHECK constraint ck")

	// The same text authored by the legacy binding policy is a separate
	// decision from the current statement. Release bytes are checked separately.
	binding := ctx.GetContext()
	ctx.SetContext(context.WithValue(binding, dateCastBindingKey{}, dateCastBinding{legacy: true}))
	legacy := tableDumpDDLCreate(t, ctx, ddl)
	ctx.SetContext(binding)
	legacyCast := legacy.Checks[0].Check.GetF().Args[0]
	require.True(t, isTextDateCast(legacyCast, 0))
	requirePublicDateReplayRejection(t, ctx, legacy, "CHECK constraint ck")
	legacyCast.GetF().SyntaxExplicitCast = false
	requirePublicDateReplayRejection(t, ctx, legacy, "CHECK constraint ck")

	// A current explicit CAST in one position does not prove the other
	// operand can be reconstructed from the declaration.
	changed := proto.Clone(current).(*plan.TableDef)
	changed.Checks[0].Check.GetF().Args[1].GetF().Args[0].GetCol().ColPos = 1
	requirePublicDateReplayRejection(t, ctx, changed, "CHECK constraint ck")
}

func TestPublicDateCastReplayMixedCheckUnknown(t *testing.T) {
	const ddl = "create table t (id int primary key,v varchar(64),w varchar(64),constraint ck check (%s))"
	for _, cmp := range []struct {
		name, sql string
		explicit  int
	}{
		{"left", "cast(v as date) = w", 0},
		{"right", "w = cast(v as date)", 1},
	} {
		for _, tc := range []struct{ name, unknown, null string }{
			{"or_unknown", "or (w is unknown)", "or (w is null)"},
			{"and_not_unknown", "and (w is not unknown)", "and (w is not null)"},
		} {
			t.Run(cmp.name+"/"+tc.name, func(t *testing.T) {
				ctx := newTestCompiler(t, false)
				control := tableDumpDDLCreate(t, ctx, fmt.Sprintf(ddl, "("+cmp.sql+") "+tc.null))
				subject := tableDumpDDLCreate(t, ctx, fmt.Sprintf(ddl, "("+cmp.sql+") "+tc.unknown))
				require.Len(t, subject.Checks, 1)
				require.Len(t, control.Checks, 1)
				saved := subject.Checks[0]
				require.Contains(t, strings.ToLower(saved.OriginSql), "unknown")
				require.True(t, sameTableDumpBoundExpression(control.Checks[0].Check, saved.Check))
				logical := saved.Check.GetF().GetArgs()
				require.Len(t, logical, 2)
				operands := logical[0].GetF().GetArgs()
				require.Len(t, operands, 2)
				explicit, implicit := operands[cmp.explicit], operands[1-cmp.explicit]
				require.True(t, isTextDateCast(explicit, function.CompactDateCastOverload))
				require.True(t, explicit.GetF().GetSyntaxExplicitCast())
				require.EqualValues(t, 1, explicit.GetF().Args[0].GetCol().GetColPos())
				require.True(t, isTextDateCast(implicit, 0))
				require.False(t, implicit.GetF().GetSyntaxExplicitCast())
				require.EqualValues(t, 2, implicit.GetF().Args[0].GetCol().GetColPos())
				for _, candidate := range []struct {
					name string
					def  *plan.TableDef
				}{{"null", control}, {"unknown", subject}} {
					snapshot := proto.Clone(candidate.def).(*plan.TableDef)
					for _, entry := range []struct {
						name        string
						withContext bool
					}{{"with_context", true}, {"direct", false}} {
						t.Run(candidate.name+"/"+entry.name, func(t *testing.T) {
							rebuilt := publicDateReplayRoundTrip(t, ctx, candidate.def, entry.withContext)
							require.Len(t, rebuilt.Checks, 1)
							require.Equal(t, saved.Name, rebuilt.Checks[0].Name)
							require.True(t, sameTableDumpBoundExpression(saved.Check, rebuilt.Checks[0].Check))
							require.True(t, proto.Equal(snapshot, candidate.def))
						})
					}
				}
			})
		}
	}
}

func TestPublicDateCastReplayMixedCheckUnknownUnproved(t *testing.T) {
	const ddl = "create table t (id int primary key,v varchar(64),w varchar(64),constraint ck check (%s))"
	const mixed = "(cast(v as date) = w) or (w is unknown)"
	ctx := newTestCompiler(t, false)
	current := tableDumpDDLCreate(t, ctx, fmt.Sprintf(ddl, mixed))
	missing := proto.Clone(current).(*plan.TableDef)
	missing.Checks[0].Check = nil
	requirePublicDateReplayRejection(t, ctx, missing, "CHECK constraint ck")
	changed := proto.Clone(current).(*plan.TableDef)
	comparison := changed.Checks[0].Check.GetF().Args[0]
	comparison.GetF().Args[1].GetF().Args[0].GetCol().ColPos = 1
	requirePublicDateReplayRejection(t, ctx, changed, "CHECK constraint ck")

	binding := ctx.GetContext()
	ctx.SetContext(context.WithValue(binding, dateCastBindingKey{}, dateCastBinding{legacy: true}))
	legacy := tableDumpDDLCreate(t, ctx, fmt.Sprintf(ddl, mixed))
	ctx.SetContext(binding)
	cast := legacy.Checks[0].Check.GetF().Args[0].GetF().Args[0]
	require.True(t, isTextDateCast(cast, 0))
	requirePublicDateReplayRejection(t, ctx, legacy, "CHECK constraint ck")
	cast.GetF().SyntaxExplicitCast = false
	requirePublicDateReplayRejection(t, ctx, legacy, "CHECK constraint ck")

	for _, expression := range []string{
		"(cast(v as date) = w) or (abs(id) is unknown)",
		"(cast(v as date) = w) and (@@session.time_zone is not unknown)",
		"(cast(v as date) = w) or (abs(id) is unknown) or (cast(w as date) is null)",
	} {
		t.Run(expression, func(t *testing.T) {
			stmt, ast, _, err := parseTableDumpExpression(binding, expression, "")
			require.NoError(t, err)
			defer stmt.Free()
			_, err = rebindPublicDateCheck(binding, current, ast)
			require.ErrorContains(t, err, "session-independent DATE comparisons")
		})
	}
}

const publicDateBooleanCheckDDL = "create table t (id int primary key,v varchar(64),w varchar(64),flag boolean null,constraint ck check (%s))"

func TestPublicDateCastReplayMixedCheckBoolean(t *testing.T) {
	for _, predicate := range []struct{ function, sql string }{
		{"istrue", "flag is true"},
		{"isfalse", "flag is false"},
		{"isnottrue", "flag is not true"},
		{"isnotfalse", "flag is not false"},
	} {
		for _, shape := range []struct {
			logic, expression string
			explicit          int
		}{
			{"or", "(cast(v as date) = w) or (%s)", 0},
			{"and", "(w = cast(v as date)) and (%s)", 1},
		} {
			t.Run(predicate.function+"/"+shape.logic, func(t *testing.T) {
				checkPublicDateBooleanReplay(t, fmt.Sprintf(shape.expression, predicate.sql),
					predicate.sql, shape.logic, predicate.function, 0, shape.explicit)
			})
		}
	}
	t.Run("predicate_left_not", func(t *testing.T) {
		checkPublicDateBooleanReplay(t, "(not (flag is true)) or (cast(v as date) = w)",
			"flag is true", "or", "istrue", 1, 0)
	})
	t.Run("null_guard_control", func(t *testing.T) {
		checkPublicDateBooleanReplay(t, "(cast(v as date) = w) or (flag is not null and flag)",
			"flag is not null", "or", "", 0, 0)
	})
}

func checkPublicDateBooleanReplay(t *testing.T, expression, origin, root, predicate string, comparison, explicit int) {
	t.Helper()
	for _, entry := range []struct {
		name        string
		withContext bool
	}{{"with_context", true}, {"direct", false}} {
		t.Run(entry.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			def := tableDumpDDLCreate(t, ctx, fmt.Sprintf(publicDateBooleanCheckDDL, expression))
			require.Len(t, def.Checks, 1)
			saved := def.Checks[0]
			require.Equal(t, "ck", saved.Name)
			require.Zero(t, saved.GeneratedNameOrdinal)
			require.Contains(t, strings.ReplaceAll(strings.ToLower(saved.OriginSql), "`", ""), origin)
			logic := saved.Check.GetF()
			require.Equal(t, root, logic.GetFunc().GetObjName())
			require.Len(t, logic.GetArgs(), 2)
			equality := logic.Args[comparison].GetF()
			require.Equal(t, "=", equality.GetFunc().GetObjName())
			require.Len(t, equality.GetArgs(), 2)
			explicitCast, implicitCast := equality.Args[explicit], equality.Args[1-explicit]
			require.True(t, isTextDateCast(explicitCast, function.CompactDateCastOverload))
			require.True(t, explicitCast.GetF().GetSyntaxExplicitCast())
			require.EqualValues(t, 1, explicitCast.GetF().Args[0].GetCol().GetColPos())
			require.True(t, isTextDateCast(implicitCast, 0))
			require.False(t, implicitCast.GetF().GetSyntaxExplicitCast())
			require.EqualValues(t, 2, implicitCast.GetF().Args[0].GetCol().GetColPos())
			if predicate != "" {
				bound := logic.Args[1-comparison].GetF()
				if comparison == 1 {
					require.Equal(t, "not", bound.GetFunc().GetObjName())
					require.Len(t, bound.GetArgs(), 1)
					bound = bound.Args[0].GetF()
				}
				require.Equal(t, predicate, bound.GetFunc().GetObjName())
				require.Len(t, bound.GetArgs(), 1)
				flag := bound.Args[0]
				require.NotNil(t, flag.GetCol())
				require.EqualValues(t, 3, flag.GetCol().GetColPos())
				require.EqualValues(t, types.T_bool, flag.Typ.Id)
				require.False(t, flag.Typ.NotNullable)
			}
			before := proto.Clone(def).(*plan.TableDef)
			rebuilt := publicDateReplayRoundTrip(t, ctx, def, entry.withContext)
			require.Len(t, rebuilt.Checks, 1)
			require.True(t, proto.Equal(saved, rebuilt.Checks[0]))
			require.True(t, proto.Equal(before, def))
		})
	}
}

func TestPublicDateCastReplayMixedCheckBooleanUnproved(t *testing.T) {
	const mixed = "(cast(v as date) = w) or (flag is true)"
	for _, tc := range []struct {
		name string
		edit func(*plan.CheckDef)
	}{
		{"missing_binding", func(check *plan.CheckDef) { check.Check = nil }},
		{"invalid_sql", func(check *plan.CheckDef) { check.OriginSql = "cast(v as date) =" }},
		{"missing_column", func(check *plan.CheckDef) {
			check.OriginSql = "(cast(v as date) = w) or (missing_flag is true)"
		}},
		{"wrong_column_position", func(check *plan.CheckDef) {
			check.Check.GetF().Args[0].GetF().Args[1].GetF().Args[0].GetCol().ColPos = 1
		}},
		{"changed_predicate", func(check *plan.CheckDef) {
			check.OriginSql = "(cast(v as date) = w) or (flag is false)"
		}},
		{"changed_root", func(check *plan.CheckDef) {
			check.OriginSql = "(cast(v as date) = w) and (flag is true)"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			def := tableDumpDDLCreate(t, ctx, fmt.Sprintf(publicDateBooleanCheckDDL, mixed))
			require.Len(t, def.Checks, 1)
			tc.edit(def.Checks[0])
			requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint ck")
		})
	}
	t.Run("legacy_binding", func(t *testing.T) {
		ctx := newTestCompiler(t, false)
		binding := ctx.GetContext()
		ctx.SetContext(context.WithValue(binding, dateCastBindingKey{}, dateCastBinding{legacy: true}))
		defer ctx.SetContext(binding)
		legacy := tableDumpDDLCreate(t, ctx, fmt.Sprintf(publicDateBooleanCheckDDL, mixed))
		ctx.SetContext(binding)
		require.Len(t, legacy.Checks, 1)
		cast := legacy.Checks[0].Check.GetF().Args[0].GetF().Args[0]
		require.True(t, isTextDateCast(cast, 0))
		require.True(t, cast.GetF().GetSyntaxExplicitCast())
		requirePublicDateReplayRejection(t, ctx, legacy, "CHECK constraint ck")
		unmarked := proto.Clone(legacy).(*plan.TableDef)
		unmarked.Checks[0].Check.GetF().Args[0].GetF().Args[0].GetF().SyntaxExplicitCast = false
		requirePublicDateReplayRejection(t, ctx, unmarked, "CHECK constraint ck")
	})
}

func TestPublicDateCastReplayMixedCheckBooleanSyntaxBoundary(t *testing.T) {
	for _, tc := range []struct{ name, expression string }{
		{"true_function", "(cast(v as date) = w) or (abs(id) is true)"},
		{"false_variable", "(cast(v as date) = w) or (@@session.time_zone is false)"},
		{"not_true_function", "(cast(v as date) = w) or (abs(id) is not true)"},
		{"not_false_variable", "(cast(v as date) = w) or (@@session.time_zone is not false)"},
		{"unsupported_sibling", "((cast(v as date) = w) or (flag is true)) and (abs(id) = 1)"},
		{"unsupported_earlier_sibling", "(abs(id) = 1) and ((cast(v as date) = w) or (flag is false))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			def := tableDumpDDLCreate(t, ctx, fmt.Sprintf(publicDateBooleanCheckDDL, "(cast(v as date) = w) or (flag is true)"))
			stmt, ast, _, err := parseTableDumpExpression(ctx.GetContext(), tc.expression, "")
			require.NoError(t, err)
			defer stmt.Free()
			_, err = rebindPublicDateCheck(ctx.GetContext(), def, ast)
			require.ErrorContains(t, err, "session-independent DATE comparisons")

			def.Checks[0].OriginSql = tc.expression
			requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint ck")
		})
	}
}

func requirePublicDateReplayRejection(t *testing.T, ctx CompilerContext, def *plan.TableDef, owner string) {
	t.Helper()
	before := proto.Clone(def).(*plan.TableDef)
	sql, stmt, parents, database, err := ConstructCreateTableSQLWithDependencies(ctx, def, nil)
	if stmt != nil {
		stmt.Free()
	}
	require.ErrorContains(t, err, owner)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Empty(t, sql)
	require.Nil(t, stmt)
	require.Nil(t, parents)
	require.Nil(t, database)

	sql, stmt, err = ConstructCreateTableSQL(nil, def, nil, false, nil)
	if stmt != nil {
		stmt.Free()
	}
	require.ErrorContains(t, err, owner)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Empty(t, sql)
	require.Nil(t, stmt)
	require.True(t, proto.Equal(before, def))
}

func publicDateReplayRoundTrip(t *testing.T, ctx CompilerContext, def *plan.TableDef, withContext bool) *plan.TableDef {
	t.Helper()
	var sql string
	var stmt tree.Statement
	var err error
	if withContext {
		sql, stmt, _, _, err = ConstructCreateTableSQLWithDependencies(ctx, def, nil)
	} else {
		sql, stmt, err = ConstructCreateTableSQL(nil, def, nil, false, nil)
	}
	require.NoError(t, err)
	if stmt != nil {
		defer stmt.Free()
	}
	require.NotEmpty(t, sql)
	t.Logf("standalone SQL with-context=%t hex=%x", withContext, sql)
	return tableDumpDDLCreate(t, ctx, sql)
}

func TestPublicDateCastReplayCurrent(t *testing.T) {
	for _, tc := range []struct {
		name, ddl   string
		contextOnly bool
	}{
		{"direct compact", "create table t (id int primary key,d date default (cast(' 990101 ' as date)))", false},
		{"direct ordinary", "create table t (id int primary key,d date default (cast('19990101' as date)))", false},
		{"varchar compact target", "create table t (id int primary key,d varchar(20) default (cast('990101' as date)))", false},
		{"datetime compact target", "create table t (id int primary key,d datetime default (cast('990101' as date)))", true},
		{"int compact target", "create table t (id int primary key,d int default (cast('990101' as date)))", true},
		{"char compact target", "create table t (id int primary key,d char(20) default (cast('990101' as date)))", true},
		{"datetime ordinary target", "create table t (id int primary key,d datetime default (cast('19990101' as date)))", false},
		{"int ordinary target", "create table t (id int primary key,d int default (cast('19990101' as date)))", false},
		{"char ordinary target", "create table t (id int primary key,d char(20) default (cast('19990101' as date)))", false},
		{"direct invalid", "create table t (id int primary key,d date default (cast('010229' as date)))", false},
		{"literal text", "create table t (id int primary key,d varchar(60) default 'cast(''990101'' as date)')", false},
		{"varchar coerced integer", "create table t (id int primary key,d varchar(20) default (cast(990101 as date)))", false},
		{"varchar ordinary integer", "create table t (id int primary key,d varchar(20) default (cast(19990101 as date)))", false},
		{"datetime source", "create table t (id int primary key,d date default (cast(cast('1999-01-01 00:00:00' as datetime) as date)))", false},
		{"variables", "create table t (id int primary key,v varchar(64) default @@time_zone,w varchar(64) default (@@time_zone),z varchar(64) default '@@time_zone')", false},
		{"nested year", "create table t (id int primary key,d int default (year(cast('990101' as date))))", true},
		{"nested compact", "create table t (id int primary key,d date default (cast(concat('99','0101') as date)))", true},
		{"ordinary nested", "create table t (id int primary key,d int default (year(cast('1999-01-01' as date))))", false},
		{"bound default", "create table t (id int primary key,v varchar(12),d date default (cast(v as date)))", false},
		{"partially folded", "create table t (id int primary key,v varchar(12),d varchar(24) default (concat(v,cast('990101' as date))))", true},
		{"checks", "create table t (id int primary key,v varchar(12), constraint ck check (cast(v as date) is null),check (id > 0))", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			def := tableDumpDDLCreate(t, ctx, tc.ddl)
			withContexts := []bool{true}
			if !tc.contextOnly {
				withContexts = append(withContexts, false)
			}
			for _, withContext := range withContexts {
				rebuilt := publicDateReplayRoundTrip(t, ctx, def, withContext)
				for _, col := range def.Cols {
					if col.Default == nil || col.Default.Expr == nil {
						continue
					}
					got := tableDumpDDLColumn(t, rebuilt, col.Name).Default
					require.Equal(t, col.Default.NullAbility, got.NullAbility)
					require.Equal(t, isGeneratedExpressionDefault(col.Default), isGeneratedExpressionDefault(got))
					require.True(t, sameTableDumpBoundExpression(col.Default.Expr, got.Expr))
				}
				require.Len(t, rebuilt.Checks, len(def.Checks))
				for i, check := range def.Checks {
					require.Equal(t, check.Name, rebuilt.Checks[i].Name)
					require.True(t, sameTableDumpBoundExpression(check.Check, rebuilt.Checks[i].Check))
				}
			}
			if tc.contextOnly {
				sql, stmt, err := ConstructCreateTableSQL(nil, def, nil, false, nil)
				if stmt != nil {
					stmt.Free()
				}
				require.ErrorContains(t, err, "default for column d")
				require.Empty(t, sql)
				require.Nil(t, stmt)
			}
		})
	}
}

func TestPublicDateCastReplayLegacyBinding(t *testing.T) {
	// The legacy planner policy produces marked casts and allows column
	// references in DEFAULT on this binary. Release wire fixtures exercise
	// the independently produced v4.2.9 definitions.
	for _, tc := range []struct{ name, ddl, owner string }{
		{"marked CHECK", "create table t (v varchar(12),check (v is null or v <> ''),constraint ck check (cast(v as date) is null))", "CHECK constraint ck"},
		{"bound default", "create table t (v varchar(12), d date default (cast(v as date)))", "default for column d"},
		{"trimmed DEFAULT", "create table t (d date default (cast(' 990101 ' as date)))", "default for column d"},
		{"nested DEFAULT", "create table t (d int default (year(cast('990101' as date))))", "default for column d"},
		{"partially folded", "create table t (v varchar(12),d varchar(24) default (concat(v,cast('990101' as date))))", "default for column d"},
		{"varchar coerced integer", "create table t (d varchar(20) default (cast(990101 as date)))", "default for column d"},
		{"variable sibling", "create table t (d varchar(64) default (concat(@@time_zone,cast('990101' as date))))", "default for column d"},
		{"nested compact zero", "create table t (d date default (cast(concat('00','0000') as date)))", "default for column d"},
		{"mixed defaults", "create table t (p date default (cast('1999-01-01' as date)), d date default (cast('990101' as date)))", "default for column d"},
		{"datetime compact target", "create table t (d datetime default (cast('990101' as date)))", "default for column d"},
		{"int compact target", "create table t (d int default (cast('990101' as date)))", "default for column d"},
		{"char compact target", "create table t (d char(20) default (cast('990101' as date)))", "default for column d"},
		{"zero default", "create table t (d date default (cast('000000' as date)))", "default for column d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			current := ctx.GetContext()
			ctx.SetContext(context.WithValue(current, dateCastBindingKey{}, dateCastBinding{legacy: true}))
			def := tableDumpDDLCreate(t, ctx, tc.ddl)
			ctx.SetContext(current)
			requirePublicDateReplayRejection(t, ctx, def, tc.owner)
			_, err := ConstructCreateTableSQLForDump(def)
			require.NoError(t, err)
		})
	}
}

func TestPublicDateCastReplayCheckFromCreateSQL(t *testing.T) {
	const ddl = "create table t (id int primary key, v varchar(12), check(id >= 0), constraint ck check (cast(v as date) is null))"
	ctx := newTestCompiler(t, false)
	def := tableDumpDDLCreate(t, ctx, ddl)
	def.Createsql = ddl
	def.Checks = nil
	requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint ck")

	def.Createsql = "create table t (id int primary key, v varchar(12), check (id >= 0), check (cast('1999-01-01' as date) is not null))"
	rebuilt := publicDateReplayRoundTrip(t, ctx, def, false)
	require.Len(t, rebuilt.Checks, 2)

	def.Createsql = "create table t (id int primary key, v varchar(12), check (cast(v as date) is null))"
	requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint #1")

	def.Createsql = ddl
	def.Checks = []*plan.CheckDef{nil, {OriginSql: "cast(v as date) is null"}}
	requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint #2")
}

func TestPublicDateCastReplayNestedZeroModes(t *testing.T) {
	for _, mode := range []string{"STRICT_TRANS_TABLES", "STRICT_TRANS_TABLES,NO_ZERO_DATE"} {
		t.Run(mode, func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			proc := compiler.GetProcess()
			proc.GetSessionInfo().SqlMode = mode
			resolve := proc.GetResolveVariableFunc()
			proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
				if name == "sql_mode" && system && !global {
					return mode, nil
				}
				if resolve != nil {
					return resolve(name, system, global)
				}
				return nil, nil
			})
			def := tableDumpDDLCreate(t, compiler, "create table t (d date default (cast(concat('00','0000') as date)))")
			requirePublicDateReplayRejection(t, compiler, def, "default for column d")
		})
	}
}
