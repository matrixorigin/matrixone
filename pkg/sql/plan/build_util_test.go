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

package plan

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func Test_replaceFuncId(t *testing.T) {
	case1 := &Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &ObjectRef{
					ObjName: "current_timestamp",
					Obj:     function.CURRENT_TIMESTAMP,
				},
				Args: []*Expr{
					{
						Expr: &plan.Expr_Col{
							Col: &plan.ColRef{
								RelPos: 1,
								ColPos: 10,
								Name:   "a",
							},
						},
					},
				},
			},
		},
	}

	err := replaceFuncId(context.Background(), case1)
	assert.NoError(t, err)

	case1ColDef := &plan.ColDef{
		Default: &plan.Default{
			Expr: case1,
		},
	}
	case1Expr, err := getDefaultExpr(context.Background(), case1ColDef, "")
	assert.NoError(t, err)
	assert.NotNil(t, case1Expr)
}

// The fixture contains mo_columns.att_default bytes from the official v4.2.9
// binary (6c05e42) for both framed and comma-separated ENUMs.
func TestReleasedEnumColumnDefaults(t *testing.T) {
	raw, err := os.ReadFile("testdata/enum_defaults_v4.2.9.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(raw, &fixtures))

	check := func(t *testing.T, def *plan.Default, wantType types.T, want uint16) {
		t.Helper()
		proc := testutil.NewProcess(t)
		table := &plan.TableDef{Cols: []*plan.ColDef{{Default: def}}}
		require.NoError(t, MigrateLegacyCatalogTableDef(proc.Ctx, proc, table))
		expr, err := getDefaultExpr(proc.Ctx, table.Cols[0], "db")
		require.NoError(t, err)
		result, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
		require.NoError(t, err)
		defer free()
		require.Equal(t, wantType, result.GetType().Oid)
		require.False(t, result.IsNull(0))
		if wantType == types.T_int32 {
			require.Equal(t, int32(want), vector.GetFixedAtWithTypeCheck[int32](result, 0))
		} else {
			require.Equal(t, types.Enum(want), vector.GetFixedAtWithTypeCheck[types.Enum](result, 0))
		}
	}

	for _, tc := range []struct {
		name string
		typ  types.T
		want uint16
	}{
		{"DEFAULT 'c'", types.T_enum, 2}, {"DEFAULT 2", types.T_enum, 2}, // ENUM('a,b','c')
		{"hex ordinal", types.T_enum, 2}, {"octal ordinal", types.T_enum, 8}, {"narrowed ordinal", types.T_enum, 2},
		{"literal numeric label", types.T_enum, 1}, // '0x2' is itself the first member
		{"computed domain", types.T_int32, 2}, {"computed operands", types.T_int32, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var def plan.Default
			require.NotEmpty(t, fixtures[tc.name])
			require.NoError(t, def.Unmarshal(fixtures[tc.name]))
			check(t, &def, tc.typ, tc.want)
		})
	}

	t.Run("new decimal ordinal", func(t *testing.T) {
		// Both versions persist a two-argument converter for this DDL. They
		// disagree on the numeric spelling even when both accept the value.
		proc := testutil.NewProcess(t)
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
			"create table t(e enum('a','b','c','d','e','f','g','h','i','j') default '010')", 1)
		require.NoError(t, err)
		defer stmt.Free()
		col := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
		typ := plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,c,d,e,f,g,h,i,j"}
		def, err := buildDefaultExpr(proc.Ctx, col, typ, proc)
		require.NoError(t, err)
		// Ordinary authored defaults already carry enough text provenance.
		// Keep their catalog bytes compatible with earlier main binaries.
		require.False(t, def.Expr.GetF().MysqlEnumConversion)
		check(t, def, types.T_enum, 10)
	})
}

// Source bytes are mo_columns.attr_generated from v4.2.9 (6c05e42) and main
// (3a1d7780c7). Both tables include a text assignment, and main also persisted
// two wide ordinal overloads and uuid_extract_version at their previous IDs.
func generatedFunctionFixtures(t *testing.T) map[string][]byte {
	t.Helper()
	raw, err := os.ReadFile("testdata/generated_function_calls.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(raw, &fixtures))
	return fixtures
}

func TestStoredGeneratedFunctionIdentities(t *testing.T) {
	fixtures := generatedFunctionFixtures(t)
	proc := testutil.NewProcess(t)
	input := batch.NewWithSize(5)
	defer input.Clean(proc.Mp())
	var err error
	input.Vecs[0], err = vector.NewConstFixed(types.T_int32.ToType(), int32(1), 1, proc.Mp())
	require.NoError(t, err)
	input.Vecs[1], err = vector.NewConstBytes(types.T_varchar.ToType(), []byte("010"), 1, proc.Mp())
	require.NoError(t, err)
	input.Vecs[2], err = vector.NewConstFixed(types.T_int64.ToType(), int64(2), 1, proc.Mp())
	require.NoError(t, err)
	input.Vecs[3], err = vector.NewConstFixed(types.T_uint64.ToType(), uint64(3), 1, proc.Mp())
	require.NoError(t, err)
	uuid, err := types.ParseUuid("550e8400-e29b-41d4-a716-446655440000")
	require.NoError(t, err)
	input.Vecs[4], err = vector.NewConstFixed(types.T_uuid.ToType(), uuid, 1, proc.Mp())
	require.NoError(t, err)
	input.SetRowCount(1)
	for _, tc := range []struct {
		name string
		want uint16
	}{
		{"v4.2.9 text", 8}, {"main text", 10}, {"main signed", 2}, {"main unsigned", 3}, {"main UUID version", 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stored plan.GeneratedCol
			require.NotEmpty(t, fixtures[tc.name])
			require.NoError(t, stored.Unmarshal(fixtures[tc.name]))
			source := &plan.TableDef{Cols: []*plan.ColDef{{GeneratedCol: &stored}}}
			table := CloneTableDefForPlan(source, true)
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.Ctx, proc, table))
			expr := table.Cols[0].GeneratedCol.Expr
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{input})
			require.NoError(t, err)
			defer free()
			require.False(t, result.IsNull(0))
			if tc.name == "main UUID version" {
				require.Equal(t, int16(tc.want), vector.GetFixedAtWithTypeCheck[int16](result, 0))
			} else {
				require.Equal(t, types.Enum(tc.want), vector.GetFixedAtWithTypeCheck[types.Enum](result, 0))
			}
			after, err := stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, fixtures[tc.name], after, "shared catalog bytes must stay immutable")
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.Ctx, proc, table))
			require.Same(t, expr, table.Cols[0].GeneratedCol.Expr, "already normalized calls are reused")
		})
	}
}

// The same SMALLINT UNSIGNED assignment was persisted by both writers.
// 4.2 only adjusts an invalid ordinal for IGNORE; main also uses sql_mode.
func TestStoredSmallintEnumConversion(t *testing.T) {
	fixtures := generatedFunctionFixtures(t)
	for _, tc := range []struct {
		name, writer, mode string
		input, want        uint16
		ignore             bool
		err                string
	}{
		{"release valid", "v4.2.9", process.EmptySqlModeSentinel, 2, 2, false, ""},
		{"release non-strict", "v4.2.9", process.EmptySqlModeSentinel, 3, 0, false, "overflow enum boundary"},
		{"release strict", "v4.2.9", "STRICT_TRANS_TABLES", 3, 0, false, "overflow enum boundary"},
		{"release ignore", "v4.2.9", "STRICT_TRANS_TABLES", 3, 0, true, ""},
		{"main non-strict", "main", process.EmptySqlModeSentinel, 3, 0, false, ""},
		{"main strict", "main", "STRICT_TRANS_TABLES", 3, 0, false, "Data truncated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.SqlMode = tc.mode
			proc.Base.StmtProfile = &process.StmtProfile{}
			proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", tc.ignore)
			var col plan.GeneratedCol
			data := fixtures[tc.writer+" small unsigned"]
			require.NotEmpty(t, data)
			require.NoError(t, col.Unmarshal(data))
			table := &plan.TableDef{Cols: []*plan.ColDef{{GeneratedCol: &col}}}
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.Ctx, proc, table))

			input := batch.NewWithSize(2)
			defer input.Clean(proc.Mp())
			var err error
			input.Vecs[1], err = vector.NewConstFixed(types.T_uint16.ToType(), tc.input, 1, proc.Mp())
			require.NoError(t, err)
			input.SetRowCount(1)
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, table.Cols[0].GeneratedCol.Expr, []*batch.Batch{input})
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			defer free()
			require.False(t, result.IsNull(0))
			require.Equal(t, types.Enum(tc.want), vector.GetFixedAtWithTypeCheck[types.Enum](result, 0))
		})
	}
}

// DUMP verifies a source table against itself. LOAD verifies the received
// declarations against a newly bound target. Historical IDs must pass both
// comparisons without changing either definition.
func TestArchiveWithPreviousMainFunctionIDs(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, `create table g (
		id int primary key, t varchar(20), n bigint, u bigint unsigned, f uuid,
		a enum('a','b','c','d','e','f','g','h','i','j') generated always as (t) stored,
		sn enum('a','b','c') generated always as (n) stored,
		un enum('a','b','c') generated always as (u) stored,
		ver smallint generated always as (uuid_extract_version(f)) stored)`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	bound, err := BuildPlan(compiler, stmt, false, nil)
	require.NoError(t, err)
	target := bound.GetDdl().GetCreateTable().GetTableDef()
	source := DeepCopyTableDef(target, true)
	fixtures := generatedFunctionFixtures(t)
	for name, fixture := range map[string]string{"a": "main text", "sn": "main signed", "un": "main unsigned", "ver": "main UUID version"} {
		var generated plan.GeneratedCol
		require.NoError(t, generated.Unmarshal(fixtures[fixture]))
		FindColumn(source.Cols, name).GeneratedCol = &generated
	}
	before, err := source.Marshal()
	require.NoError(t, err)
	_, err = AnalyzeTableDumpBindings(compiler, source, source)
	require.NoError(t, err)
	_, err = AnalyzeTableDumpBindings(compiler, target, source)
	require.NoError(t, err)
	// Signed and unsigned assignments have the same function name and ENUM
	// result. The previous registry still distinguishes their input domains.
	storedSigned := FindColumn(source.Cols, "sn").GeneratedCol.Expr
	require.False(t, sameProjectedBoundExpression(storedSigned, FindColumn(target.Cols, "un").GeneratedCol.Expr, boundExpressionPreviousMainRegistry))
	after, err := source.Marshal()
	require.NoError(t, err)
	require.Equal(t, before, after)
}

// Computed domains and operands need not carry any writer metadata. Exercise
// the current conversions after the binder and catalog round trip.
func TestStoredEnumConversionsWithUnannotatedOperands(t *testing.T) {
	for _, tc := range []struct {
		name, domain string
		operand      types.T
		want         types.Enum
	}{
		{"cast_value_to_index", "a,b,c,d,e,f,g,h,i,j", types.T_varchar, 10},
		{"cast_index_value_to_index", "a,b", types.T_uint16, 0},
		{"cast_index_to_value", "", types.T_enum, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.Base.SessionInfo.SqlMode = process.EmptySqlModeSentinel
			col := func(pos int32, typ types.T) *Expr {
				return &Expr{Typ: plan.Type{Id: int32(typ)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
			}
			expr, err := BindFuncExprImplByPlanExpr(proc.Ctx, tc.name, []*Expr{col(0, types.T_varchar), col(1, tc.operand)})
			require.NoError(t, err)
			raw, err := (&plan.Default{Expr: expr}).Marshal()
			require.NoError(t, err)
			var saved plan.Default
			require.NoError(t, saved.Unmarshal(raw))
			table := &plan.TableDef{Cols: []*plan.ColDef{{Default: &saved}}}
			require.NoError(t, MigrateLegacyCatalogTableDef(proc.Ctx, proc, table))
			restored, err := getDefaultExpr(proc.Ctx, table.Cols[0], "db")
			require.NoError(t, err)

			input := batch.NewWithSize(2)
			defer input.Clean(proc.Mp())
			input.Vecs[0], err = vector.NewConstBytes(types.T_varchar.ToType(), []byte(tc.domain), 1, proc.Mp())
			require.NoError(t, err)
			switch tc.operand {
			case types.T_varchar:
				input.Vecs[1], err = vector.NewConstBytes(tc.operand.ToType(), []byte("010"), 1, proc.Mp())
			case types.T_uint16:
				input.Vecs[1], err = vector.NewConstFixed(tc.operand.ToType(), uint16(3), 1, proc.Mp())
			case types.T_enum:
				input.Vecs[1], err = vector.NewConstFixed(tc.operand.ToType(), types.Enum(1), 1, proc.Mp())
			}
			require.NoError(t, err)
			input.SetRowCount(1)
			result, free, err := colexec.GetReadonlyResultFromExpression(proc, restored, []*batch.Batch{input})
			require.NoError(t, err)
			defer free()
			require.False(t, result.IsNull(0))
			if tc.operand == types.T_enum {
				require.Empty(t, result.GetStringAt(0))
			} else {
				require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[types.Enum](result, 0))
			}
		})
	}
}

func makeSequenceFuncExpr(t *testing.T, name string, fid, overloadIdx int32, args ...*Expr) *Expr {
	t.Helper()
	return &Expr{
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &ObjectRef{
					ObjName: name,
					Obj:     function.EncodeOverloadID(fid, overloadIdx),
				},
				Args: args,
			},
		},
	}
}

func requireSequencePin(t *testing.T, expr *Expr, wantFid, wantOverloadIdx int32, wantArgs int) {
	t.Helper()
	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Len(t, fn.Args, wantArgs)
	require.Equal(t, function.EncodeOverloadID(wantFid, wantOverloadIdx), fn.Func.Obj)
	dbArg := fn.Args[wantArgs-1]
	require.Equal(t, "owner_db", dbArg.GetLit().GetSval())
	require.Equal(t, int32(types.T_varchar), dbArg.Typ.Id)
}

func TestPinSequenceFunctionsToOwnerDb(t *testing.T) {
	nextvalOf := func() *Expr {
		return makeSequenceFuncExpr(t, "nextval", function.NEXTVAL, 0, makePlan2StringConstExprWithType("s"))
	}

	t.Run("nextval one arg is pinned", func(t *testing.T) {
		expr := nextvalOf()
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		requireSequencePin(t, expr, function.NEXTVAL, 1, 2)
		require.Equal(t, "s", expr.GetF().Args[0].GetLit().GetSval())
	})

	t.Run("currval one arg is pinned", func(t *testing.T) {
		expr := makeSequenceFuncExpr(t, "currval", function.CURRVAL, 0, makePlan2StringConstExprWithType("s"))
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		requireSequencePin(t, expr, function.CURRVAL, 1, 2)
	})

	t.Run("qualified nextval keeps its database", func(t *testing.T) {
		expr := makeSequenceFuncExpr(t, "nextval", function.NEXTVAL, 1,
			makePlan2StringConstExprWithType("s"), makePlan2StringConstExprWithType("other_db"))
		before := DeepCopyExpr(expr)
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		require.Equal(t, before, expr)
	})

	t.Run("setval two args gains is_called and database", func(t *testing.T) {
		expr := makeSequenceFuncExpr(t, "setval", function.SETVAL, 0,
			makePlan2StringConstExprWithType("s"), makePlan2StringConstExprWithType("50"))
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		requireSequencePin(t, expr, function.SETVAL, 2, 4)
		isCalled := expr.GetF().Args[2]
		require.True(t, isCalled.GetLit().GetBval())
		require.Equal(t, int32(types.T_bool), isCalled.Typ.Id)
	})

	t.Run("setval three args gains only the database", func(t *testing.T) {
		expr := makeSequenceFuncExpr(t, "setval", function.SETVAL, 1,
			makePlan2StringConstExprWithType("s"), makePlan2StringConstExprWithType("50"),
			makePlan2BoolConstExprWithType(false))
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		requireSequencePin(t, expr, function.SETVAL, 2, 4)
		require.False(t, expr.GetF().Args[2].GetLit().GetBval())
	})

	t.Run("setval four args is untouched", func(t *testing.T) {
		expr := makeSequenceFuncExpr(t, "setval", function.SETVAL, 2,
			makePlan2StringConstExprWithType("s"), makePlan2StringConstExprWithType("50"),
			makePlan2BoolConstExprWithType(true), makePlan2StringConstExprWithType("other_db"))
		before := DeepCopyExpr(expr)
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		require.Equal(t, before, expr)
	})

	t.Run("nested sequence calls inside wrappers are pinned", func(t *testing.T) {
		expr := makeSequenceFuncExpr(t, "coalesce", function.COALESCE, 0,
			nextvalOf(), makePlan2StringConstExprWithType("x"))
		before := DeepCopyExpr(expr)
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		requireSequencePin(t, expr.GetF().Args[0], function.NEXTVAL, 1, 2)
		require.Equal(t, before.GetF().Args[1], expr.GetF().Args[1])
		require.Equal(t, before.GetF().Func, expr.GetF().Func, "coalesce itself must stay untouched")
	})

	t.Run("unrelated functions are untouched", func(t *testing.T) {
		expr := makeSequenceFuncExpr(t, "abs", function.ABS, 0, makePlan2Int64ConstExprWithType(1))
		before := DeepCopyExpr(expr)
		pinSequenceFunctionsToOwnerDb(expr, "owner_db")
		require.Equal(t, before, expr)
	})

	t.Run("empty owner database is a no-op", func(t *testing.T) {
		expr := nextvalOf()
		before := DeepCopyExpr(expr)
		pinSequenceFunctionsToOwnerDb(expr, "")
		require.Equal(t, before, expr)
	})
}

func TestGetDefaultExprPinsSequenceToOwnerDb(t *testing.T) {
	colDef := &plan.ColDef{
		Name: "seq_col",
		Typ:  plan.Type{Id: int32(types.T_varchar), Width: 64},
		Default: &plan.Default{
			Expr: makeSequenceFuncExpr(t, "nextval", function.NEXTVAL, 0, makePlan2StringConstExprWithType("s")),
		},
	}

	expr, err := getDefaultExpr(context.Background(), colDef, "owner_db")
	require.NoError(t, err)
	requireSequencePin(t, expr, function.NEXTVAL, 1, 2)

	// The catalog default must remain unpinned and immutable.
	stored := colDef.Default.Expr.GetF()
	require.Len(t, stored.Args, 1)
	require.Equal(t, function.EncodeOverloadID(function.NEXTVAL, 0), stored.Func.Obj)

	// Without an owner database the restored default stays caller-resolved.
	expr, err = getDefaultExpr(context.Background(), colDef, "")
	require.NoError(t, err)
	require.Len(t, expr.GetF().Args, 1)
}

func TestForeignKeyDetectionSQLQuotesIdentifiers(t *testing.T) {
	t.Run("external reference", func(t *testing.T) {
		foreignKey := &plan.ForeignKeyDef{
			Cols:        []uint64{1},
			ForeignCols: []uint64{2},
		}
		sql, err := genSqlForCheckFKConstraints(
			context.Background(),
			foreignKey,
			"child`db",
			"child`table",
			[]*plan.ColDef{{ColId: 1, Name: "child`column"}},
			"parent`db",
			"parent`table",
			[]*plan.ColDef{{ColId: 2, Name: "parent`column"}},
		)
		require.NoError(t, err)
		require.Contains(t, sql, "select distinct `child``table`.`child``column`")
		require.Contains(t, sql, "from `child``db`.`child``table`")
		require.Contains(t, sql, "where `child``table`.`child``column` is not null")
		require.Contains(t, sql, "select distinct `parent``table`.`parent``column` from `parent``db`.`parent``table`")

		statements, err := mysql.Parse(context.Background(), sql, 1)
		require.NoError(t, err)
		require.Len(t, statements, 1)
	})

	t.Run("self reference", func(t *testing.T) {
		foreignKey := &plan.ForeignKeyDef{
			Cols:        []uint64{1},
			ForeignCols: []uint64{2},
		}
		sqls, err := genSqlsForCheckFKSelfRefer(
			context.Background(),
			"self`db",
			"self`table",
			[]*plan.ColDef{
				{ColId: 1, Name: "child`column"},
				{ColId: 2, Name: "parent`column"},
			},
			[]*plan.ForeignKeyDef{foreignKey},
		)
		require.NoError(t, err)
		require.Len(t, sqls, 1)
		require.Contains(t, sqls[0], "from `self``db`.`self``table`")
		require.Contains(t, sqls[0], "select distinct `self``table`.`child``column`")
		require.Contains(t, sqls[0], "select distinct `self``table`.`parent``column`")

		statements, err := mysql.Parse(context.Background(), sqls[0], 1)
		require.NoError(t, err)
		require.Len(t, statements, 1)
	})
}

// TestRewriteCountNotNullColToStarcount ensures plan-level rewrite sets both ObjName and Obj
// so runtime uses countStarExec; regression test for count(not_null_col) performance fix.
func TestRewriteCountNotNullColToStarcount(t *testing.T) {
	wantObj := function.EncodeOverloadID(int32(function.STARCOUNT), 0)

	node := &plan.Node{
		AggList: []*plan.Expr{
			{
				Expr: &plan.Expr_F{
					F: &plan.Function{
						Func: &plan.ObjectRef{ObjName: "count"},
						Args: []*plan.Expr{
							{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}}},
						},
					},
				},
			},
		},
	}
	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{NotNullable: true}},
		},
	}

	RewriteCountNotNullColToStarcount(node, tableDef)

	agg := node.AggList[0].GetF()
	require.NotNil(t, agg)
	require.NotNil(t, agg.Func)
	assert.Equal(t, "starcount", agg.Func.ObjName, "ObjName must be starcount so compile treats as single starcount")
	assert.Equal(t, wantObj, agg.Func.Obj, "Obj must be CountStar overload so runtime uses countStarExec")
}

func TestConvertCharBinaryTypeResolution(t *testing.T) {
	cases := []struct {
		sql   string
		oid   types.T
		width int32
		scale int32
	}{
		{
			sql:   "select convert(12345, char)",
			oid:   types.T_varchar,
			width: types.MaxVarcharLen,
		},
		{
			sql:   "select convert('ABCDE', char)",
			oid:   types.T_varchar,
			width: types.MaxVarcharLen,
		},
		{
			sql:   "select convert(12345, char(3))",
			oid:   types.T_char,
			width: 3,
		},
		{
			sql:   "select convert('AZ', binary)",
			oid:   types.T_binary,
			width: -1,
			scale: -1,
		},
		{
			sql:   "select convert('AZ', binary(1))",
			oid:   types.T_binary,
			width: 1,
			scale: -1,
		},
		{
			sql:   "select convert(12345, binary(3))",
			oid:   types.T_binary,
			width: 3,
			scale: -1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, tc.sql)
			require.NoError(t, err)
			require.NotNil(t, logicPlan.GetQuery())

			var expr *plan.Expr
			for _, node := range logicPlan.GetQuery().Nodes {
				if node.NodeType == plan.Node_PROJECT && len(node.ProjectList) > 0 {
					expr = node.ProjectList[0]
					break
				}
			}
			require.NotNil(t, expr)
			require.Equal(t, int32(tc.oid), expr.Typ.Id)
			require.Equal(t, tc.width, expr.Typ.Width)
			require.Equal(t, tc.scale, expr.Typ.Scale)
		})
	}
}

func TestGetTypeFromAstAssignsExplicitStringCharset(t *testing.T) {
	testCases := []struct {
		definition  string
		wantOID     types.T
		wantCharset uint32
	}{
		{definition: "char(10)", wantOID: types.T_char, wantCharset: uint32(types.CharsetUTF8)},
		{definition: "varchar(10)", wantOID: types.T_varchar, wantCharset: uint32(types.CharsetUTF8)},
		{definition: "text", wantOID: types.T_text, wantCharset: uint32(types.CharsetUTF8)},
		{definition: "binary(10)", wantOID: types.T_binary, wantCharset: uint32(types.CharsetBinary)},
		{definition: "varbinary(10)", wantOID: types.T_varbinary, wantCharset: uint32(types.CharsetBinary)},
		{definition: "blob", wantOID: types.T_blob, wantCharset: uint32(types.CharsetBinary)},
	}

	for _, testCase := range testCases {
		t.Run(testCase.definition, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(),
				"create table t (v "+testCase.definition+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			column := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			typ, err := getTypeFromAst(context.Background(), column.Type)
			require.NoError(t, err)
			require.Equal(t, int32(testCase.wantOID), typ.Id)
			require.Equal(t, testCase.wantCharset, typ.Charset)
		})
	}
}

// TestGetTypeFromAstLowPrecFloat covers getTypeFromAst's disambiguation of the scalar
// low-precision float types (#20567): they share MYSQL_TYPE_FLOAT and are resolved by
// FamilyString, carrying no width/scale.
func TestGetTypeFromAstLowPrecFloat(t *testing.T) {
	for _, tc := range []struct {
		def  string
		want types.T
	}{
		{"bf16", types.T_bf16},
		{"float16", types.T_float16},
		{"float8", types.T_float8},
		{"float4", types.T_float4},
	} {
		t.Run(tc.def, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t (v "+tc.def+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			column := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			typ, err := getTypeFromAst(context.Background(), column.Type)
			require.NoError(t, err)
			require.Equal(t, int32(tc.want), typ.Id)
			require.Equal(t, int32(-1), typ.Scale)
		})
	}
}

func TestGetTypeFromAstVectorTypes(t *testing.T) {
	for _, tc := range []struct {
		def   string
		want  types.T
		width int32
	}{
		{"vecf32(3)", types.T_array_float32, 3},
		{"vecf64(3)", types.T_array_float64, 3},
		{"vecbf16(3)", types.T_array_bf16, 3},
		{"vecf16(3)", types.T_array_float16, 3},
		{"vecint8(3)", types.T_array_int8, 3},
		{"vecuint8(3)", types.T_array_uint8, 3},
		{"vecf8(3)", types.T_array_float8, 3},
		{"vecf4(1024)", types.T_array_float4, 1024},
		{"vecf8", types.T_array_float8, types.MaxArrayDimension},
		{"vecf4(65535)", types.T_array_float4, types.MaxArrayDimension},
	} {
		t.Run(tc.def, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t (v "+tc.def+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			column := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			typ, err := getTypeFromAst(context.Background(), column.Type)
			require.NoError(t, err)
			require.Equal(t, int32(tc.want), typ.Id)
			require.Equal(t, tc.width, typ.Width)
		})
	}
	for _, def := range []string{"vecf8(65536)", "vecf4(0)"} {
		t.Run(def, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t (v "+def+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			column := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			_, err = getTypeFromAst(context.Background(), column.Type)
			require.Error(t, err)
		})
	}
}

func TestGetTypeFromAstCharCastCharset(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		charset   string
		id        types.T
		width     int32
		charsetID uint32
	}{
		{charset: "utf8mb4", id: types.T_char, width: 3, charsetID: uint32(types.CharsetUTF8)},
		{charset: "utf8", id: types.T_char, width: 3, charsetID: uint32(types.CharsetUTF8)},
		{charset: "utf8mb3", id: types.T_char, width: 3, charsetID: uint32(types.CharsetUTF8)},
		{charset: "binary", id: types.T_varbinary, width: 3, charsetID: uint32(types.CharsetBinary)},
	} {
		t.Run(tc.charset, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx,
				"select cast('abc' as char(3) character set "+tc.charset+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			selectStmt := stmt.(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			cast := selectClause.Exprs[0].Expr.(*tree.CastExpr)
			typ, err := getTypeFromAst(ctx, cast.Type)
			require.NoError(t, err)
			require.Equal(t, int32(tc.id), typ.Id)
			require.Equal(t, tc.width, typ.Width)
			require.Equal(t, tc.charsetID, typ.Charset)
			if tc.charset == "utf8mb4" || tc.charset == "utf8" || tc.charset == "utf8mb3" {
				identity, ok := collation.ResolveCharset(tc.charset)
				require.True(t, ok)
				require.Equal(t, collation.UTF8MB4GeneralCIIdentity, identity)
			}
		})
	}
}

func TestGetTypeFromAstCharCastCharsetRejectsUnsupportedCharsets(t *testing.T) {
	ctx := context.Background()
	for _, charset := range []string{"", "ascii", "latin1", "unknown_charset"} {
		t.Run(charset, func(t *testing.T) {
			charsetSQL := charset
			if charsetSQL == "" {
				charsetSQL = "''"
			}
			stmt, err := mysql.ParseOne(ctx,
				"select cast('abc' as char(3) character set "+charsetSQL+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			selectStmt := stmt.(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			cast := selectClause.Exprs[0].Expr.(*tree.CastExpr)
			_, err = getTypeFromAst(ctx, cast.Type)
			require.ErrorContains(t, err, "unsupported character set '"+charset+"' for CHAR cast")
		})
	}
}

func TestGetTypeFromAstBuildsMediumIntAliases(t *testing.T) {
	testCases := []struct {
		definition string
		wantOID    types.T
		wantWidth  int32
	}{
		{definition: "mediumint", wantOID: types.T_int32, wantWidth: 24},
		{definition: "mediumint unsigned", wantOID: types.T_uint32, wantWidth: 24},
		{definition: "int3", wantOID: types.T_int32, wantWidth: 24},
		{definition: "int3 unsigned", wantOID: types.T_uint32, wantWidth: 24},
		{definition: "mediumint zerofill", wantOID: types.T_uint32, wantWidth: 24},
		// Integer display width is not physical width and must not make INT(24)
		// acquire MEDIUMINT semantics.
		{definition: "int(24)", wantOID: types.T_int32, wantWidth: 32},
		{definition: "int(24) unsigned", wantOID: types.T_uint32, wantWidth: 32},
	}

	for _, testCase := range testCases {
		t.Run(testCase.definition, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(),
				"create table t (v "+testCase.definition+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			column := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
			typ, err := getTypeFromAst(context.Background(), column.Type)
			require.NoError(t, err)
			require.Equal(t, int32(testCase.wantOID), typ.Id)
			require.Equal(t, testCase.wantWidth, typ.Width)
		})
	}
}

func TestBuildCastToMediumIntIsRejected(t *testing.T) {
	_, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, "SELECT CAST(1 AS MEDIUMINT)")
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), err)
	require.Contains(t, strings.ToLower(err.Error()), "mediumint")
}

func TestGetTypeFromAstGeometrySubtype(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "create table t (g point)", 1)
	require.NoError(t, err)

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	require.Len(t, createTable.Defs, 1)

	colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err := getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_geometry), typ.Id)
	require.Equal(t, "POINT", geometrySubtypeName(&typ))
	require.NoError(t, applyColumnAttributesToType(context.Background(), &typ, colDef.Attributes))
	require.Equal(t, "POINT", geometrySubtypeName(&typ))
	_, sridDefined := geometrySRIDValue(&typ)
	require.False(t, sridDefined)

	stmt, err = mysql.ParseOne(context.Background(), "create table t (g geometry)", 1)
	require.NoError(t, err)
	createTable, ok = stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok = createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err = getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_geometry), typ.Id)
	require.Equal(t, "", geometrySubtypeName(&typ))
	_, sridDefined = geometrySRIDValue(&typ)
	require.False(t, sridDefined)

	stmt, err = mysql.ParseOne(context.Background(), "create table t (g point srid 4326)", 1)
	require.NoError(t, err)
	createTable, ok = stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok = createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err = getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)
	require.NoError(t, applyColumnAttributesToType(context.Background(), &typ, colDef.Attributes))
	require.Equal(t, "POINT", geometrySubtypeName(&typ))
	srid, sridDefined := geometrySRIDValue(&typ)
	require.True(t, sridDefined)
	require.Equal(t, uint32(4326), srid)

	stmt, err = mysql.ParseOne(context.Background(), "create table t (g geometry srid 0)", 1)
	require.NoError(t, err)
	createTable, ok = stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok = createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err = getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)
	require.NoError(t, applyColumnAttributesToType(context.Background(), &typ, colDef.Attributes))
	require.Equal(t, "", geometrySubtypeName(&typ))
	srid, sridDefined = geometrySRIDValue(&typ)
	require.True(t, sridDefined)
	require.Equal(t, uint32(0), srid)
}

func TestGetTypeFromAstGeometryAliases(t *testing.T) {
	cases := []struct {
		col         string
		wantOid     types.T
		wantSubtype string
		wantSRID    uint32
		sridDefined bool
	}{
		{"point", types.T_geometry, "POINT", 0, false},
		{"geometry32", types.T_geometry32, "", 0, false},
		{"point32", types.T_geometry32, "POINT", 0, false},
		{"geography", types.T_geometry, "", 4326, true},
		{"geography32", types.T_geometry32, "", 4326, true},
		{"multipolygon32", types.T_geometry32, "MULTIPOLYGON", 0, false},
	}
	for _, c := range cases {
		t.Run(c.col, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t (g "+c.col+")", 1)
			require.NoError(t, err)
			createTable := stmt.(*tree.CreateTable)
			colDef := createTable.Defs[0].(*tree.ColumnTableDef)

			typ, err := getTypeFromAst(context.Background(), colDef.Type)
			require.NoError(t, err)
			require.Equal(t, int32(c.wantOid), typ.Id)
			require.Equal(t, c.wantSubtype, geometrySubtypeName(&typ))
			srid, defined := geometrySRIDValue(&typ)
			require.Equal(t, c.sridDefined, defined)
			if c.sridDefined {
				require.Equal(t, c.wantSRID, srid)
			}
		})
	}
}

func TestGetTypeFromAstLongStringAliases(t *testing.T) {
	tests := []struct {
		typeSQL string
		want    types.T
	}{
		{typeSQL: "long varchar", want: types.T_text},
		{typeSQL: "long varbinary", want: types.T_blob},
	}

	for _, test := range tests {
		t.Run(test.typeSQL, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t (value "+test.typeSQL+")", 1)
			require.NoError(t, err)
			defer stmt.Free()

			createTable, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)
			require.Len(t, createTable.Defs, 1)
			colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
			require.True(t, ok)

			typ, err := getTypeFromAst(context.Background(), colDef.Type)
			require.NoError(t, err)
			require.Equal(t, int32(test.want), typ.Id)
		})
	}
}

func TestGetTypeFromAstArrayAsJson(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "create table t (tags array(varchar(20)))", 1)
	require.NoError(t, err)

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	require.Len(t, createTable.Defs, 1)
	colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err := getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_json), typ.Id)
	require.Equal(t, "array(varchar(20))", typ.Enumvalues)
}

func TestGetTypeFromAstTinyTextPreservesByteLimit(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "create table t (value tinytext)", 1)
	require.NoError(t, err)

	createTable := stmt.(*tree.CreateTable)
	colDef := createTable.Defs[0].(*tree.ColumnTableDef)
	typ, err := getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_text), typ.Id)
	require.Equal(t, int32(types.MaxTinyTextLen), typ.Width)
}

func TestGetTypeFromAstPreservesTextFamilyCapacity(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sql   string
		width int32
	}{
		{name: "text", sql: "text", width: 0},
		{name: "mediumtext", sql: "mediumtext", width: types.MaxMediumTextLen},
		{name: "longtext", sql: "longtext", width: types.MaxLongTextLen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t (value "+tc.sql+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			createTable := stmt.(*tree.CreateTable)
			colDef := createTable.Defs[0].(*tree.ColumnTableDef)
			typ, err := getTypeFromAst(context.Background(), colDef.Type)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_text), typ.Id)
			require.Equal(t, tc.width, typ.Width)
		})
	}
}

func TestGetTypeFromAstPreservesBlobFamilyCapacity(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sql   string
		width int32
	}{
		{name: "tinyblob", sql: "tinyblob", width: types.MaxTinyTextLen},
		{name: "blob", sql: "blob", width: types.MaxStringSize},
		{name: "mediumblob", sql: "mediumblob", width: types.MaxMediumTextLen},
		{name: "longblob", sql: "longblob", width: types.MaxLongTextLen},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t (value "+tc.sql+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			createTable := stmt.(*tree.CreateTable)
			colDef := createTable.Defs[0].(*tree.ColumnTableDef)
			typ, err := getTypeFromAst(context.Background(), colDef.Type)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_blob), typ.Id)
			require.Equal(t, tc.width, typ.Width)
		})
	}
}

func TestGetTypeFromAstArrayValidatesElementType(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "create table t (tags array(varchar(16777217)))", 1)
	require.NoError(t, err)

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	_, err = getTypeFromAst(context.Background(), colDef.Type)
	require.Error(t, err)
	require.Contains(t, err.Error(), "typeLen is over the MaxVarcharLen")
}

func TestGetTypeFromAstArrayRejectsUnsupportedElementType(t *testing.T) {
	tests := []string{
		"create table t (tags array(bit))",
		"create table t (tags array(enum('a','b')))",
		"create table t (tags array(vecf32(3)))",
		"create table t (tags array(array(bit)))",
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)

			createTable, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)
			colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
			require.True(t, ok)

			_, err = getTypeFromAst(context.Background(), colDef.Type)
			require.Error(t, err)
			require.Contains(t, err.Error(), "unsupported ARRAY element type")
		})
	}
}

func TestApplyColumnAttributesToTypeRejectsNonGeometrySRID(t *testing.T) {
	tests := []string{
		"create table t (a int srid 4326)",
		"create table t (a varchar(20) srid 4326)",
		"create table t (a decimal(10,2) srid 4326)",
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)

			createTable, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)
			colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
			require.True(t, ok)

			typ, err := getTypeFromAst(context.Background(), colDef.Type)
			require.NoError(t, err)
			err = applyColumnAttributesToType(context.Background(), &typ, colDef.Attributes)
			require.Error(t, err)
			require.Contains(t, err.Error(), "SRID is only supported for GEOMETRY columns")
		})
	}
}

func TestBuildDefaultExprGeometryDisallowsNonNullDefault(t *testing.T) {
	proc := testutil.NewProcess(t)

	stmt, err := mysql.ParseOne(context.Background(), "create table t (g geometry default 'POINT(1 1)')", 1)
	require.NoError(t, err)

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err := getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)

	_, err = buildDefaultExpr(proc.Ctx, colDef, typ, proc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "GEOMETRY column 'g' cannot have default value")
}

func TestBuildDefaultExprGeometryAllowsNullDefault(t *testing.T) {
	proc := testutil.NewProcess(t)

	stmt, err := mysql.ParseOne(context.Background(), "create table t (g geometry default null)", 1)
	require.NoError(t, err)

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err := getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)

	def, err := buildDefaultExpr(proc.Ctx, colDef, typ, proc)
	require.NoError(t, err)
	require.NotNil(t, def)
}

func TestBuildDefaultExprJSONExpressionDefaults(t *testing.T) {
	proc := testutil.NewProcess(t)

	tests := []struct {
		name       string
		sql        string
		wantOrigin string
		wantErr    string
	}{
		{
			name:       "json array expression",
			sql:        "create table t (j json default (json_array()))",
			wantOrigin: "(json_array())",
		},
		{
			name:       "parenthesized object literal",
			sql:        `create table t (j json default ('{"source":"default"}'))`,
			wantOrigin: `('{"source":"default"}')`,
		},
		{
			name:       "null literal",
			sql:        "create table t (j json default null)",
			wantOrigin: "null",
		},
		{
			name:       "parenthesized null",
			sql:        "create table t (j json default (null))",
			wantOrigin: "(null)",
		},
		{
			name:    "bare non-null literal",
			sql:     `create table t (j json default '{"source":"default"}')`,
			wantErr: "JSON column 'j' cannot have default value",
		},
		{
			name:    "malformed json expression",
			sql:     `create table t (j json default ('{"source":'))`,
			wantErr: "invalid input",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), tt.sql, 1)
			require.NoError(t, err)

			createTable, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)
			colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
			require.True(t, ok)

			typ, err := getTypeFromAst(context.Background(), colDef.Type)
			require.NoError(t, err)

			def, err := buildDefaultExpr(proc.Ctx, colDef, typ, proc)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, def)
			require.NotNil(t, def.Expr)
			require.Equal(t, int32(types.T_json), def.Expr.Typ.Id)
			require.Equal(t, tt.wantOrigin, def.OriginString)
		})
	}
}

func TestBuildDefaultExprParenthesizedNullMatchesNullDefault(t *testing.T) {
	proc := testutil.NewProcess(t)

	tests := []struct {
		name    string
		sql     string
		wantErr string
	}{
		{
			name:    "not null rejects parenthesized null",
			sql:     "create table t (a int not null default (null))",
			wantErr: "invalid default value for column 'a'",
		},
		{
			name: "json allows parenthesized null",
			sql:  "create table t (j json default (null))",
		},
		{
			name: "geometry allows parenthesized null",
			sql:  "create table t (g geometry default (null))",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), tt.sql, 1)
			require.NoError(t, err)

			createTable, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)
			colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
			require.True(t, ok)

			typ, err := getTypeFromAst(context.Background(), colDef.Type)
			require.NoError(t, err)

			def, err := buildDefaultExpr(proc.Ctx, colDef, typ, proc)
			if tt.wantErr != "" {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, def)
		})
	}
}

func TestBuildDefaultExprAllowsParenthesizedUuidForStringDefault(t *testing.T) {
	proc := testutil.NewProcess(t)

	stmt, err := mysql.ParseOne(context.Background(), "create table t (id varchar(191) not null default (uuid()))", 1)
	require.NoError(t, err)

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err := getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)

	def, err := buildDefaultExpr(proc.Ctx, colDef, typ, proc)
	require.NoError(t, err)
	require.NotNil(t, def)
	require.NotNil(t, def.Expr)
	require.Equal(t, "(uuid())", def.OriginString)
}

func TestBuildDefaultExprKeepsBareUuidTypeGuard(t *testing.T) {
	proc := testutil.NewProcess(t)

	stmt, err := mysql.ParseOne(context.Background(), "create table t (a int default uuid())", 1)
	require.NoError(t, err)

	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	colDef, ok := createTable.Defs[0].(*tree.ColumnTableDef)
	require.True(t, ok)

	typ, err := getTypeFromAst(context.Background(), colDef.Type)
	require.NoError(t, err)

	_, err = buildDefaultExpr(proc.Ctx, colDef, typ, proc)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid default value for column 'a'")
}

// Column DEFAULT / ON UPDATE validation must use the strict assignment cast for
// width-constrained string targets: an over-length value is rejected, not silently truncated.
func TestBuildDefaultAndOnUpdateRejectOversizedCharVarchar(t *testing.T) {
	proc := testutil.NewProcess(t)

	for _, oid := range []types.T{types.T_varchar, types.T_char} {
		typ := plan.Type{Id: int32(oid), Width: 3}

		defaultCol := tree.NewColumnTableDef(
			tree.NewUnresolvedColName("a"),
			nil,
			[]tree.ColumnAttribute{
				&tree.AttributeDefault{Expr: tree.NewNumVal("abcdef", "abcdef", false, tree.P_char)},
			},
		)
		_, err := buildDefaultExpr(proc.Ctx, defaultCol, typ, proc)
		require.Error(t, err, "oversized DEFAULT for %v(3) must be rejected", oid)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault))

		onUpdateCol := tree.NewColumnTableDef(
			tree.NewUnresolvedColName("a"),
			nil,
			[]tree.ColumnAttribute{
				&tree.AttributeOnUpdate{Expr: tree.NewNumVal("abcdef", "abcdef", false, tree.P_char)},
			},
		)
		_, err = buildOnUpdate(proc.Ctx, onUpdateCol, typ, proc)
		require.Error(t, err, "oversized ON UPDATE for %v(3) must be rejected", oid)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault))
	}
}

func TestBuildDefaultExprRejectsOversizedTinyText(t *testing.T) {
	proc := testutil.NewProcess(t)
	value := strings.Repeat("a", types.MaxTinyTextLen+1)
	defaultCol := tree.NewColumnTableDef(
		tree.NewUnresolvedColName("a"),
		nil,
		[]tree.ColumnAttribute{
			&tree.AttributeDefault{Expr: tree.NewNumVal(value, value, false, tree.P_char)},
		},
	)

	_, err := buildDefaultExpr(proc.Ctx, defaultCol, plan.Type{
		Id: int32(types.T_text), Width: types.MaxTinyTextLen,
	}, proc)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault))
}

// A value that fits the CHAR/VARCHAR width is accepted as a column DEFAULT.
func TestBuildDefaultExprFitsVarchar(t *testing.T) {
	proc := testutil.NewProcess(t)

	defaultCol := tree.NewColumnTableDef(
		tree.NewUnresolvedColName("a"),
		nil,
		[]tree.ColumnAttribute{
			&tree.AttributeDefault{Expr: tree.NewNumVal("abc", "abc", false, tree.P_char)},
		},
	)
	defaultValue, err := buildDefaultExpr(proc.Ctx, defaultCol, plan.Type{Id: int32(types.T_varchar), Width: 3}, proc)
	require.NoError(t, err)
	require.Equal(t, "abc", defaultValue.Expr.GetLit().GetSval())
}

func TestBuildZeroTemporalDefaultRespectsSQLMode(t *testing.T) {
	for _, tc := range []struct {
		name       string
		mode       string
		wantReject bool
	}{
		{name: "empty"},
		{name: "strict only", mode: "STRICT_TRANS_TABLES"},
		{name: "no zero date only", mode: "NO_ZERO_DATE"},
		{name: "strict and no zero date", mode: "STRICT_TRANS_TABLES,NO_ZERO_DATE", wantReject: true},
		{name: "strict all and no zero date", mode: "STRICT_ALL_TABLES,NO_ZERO_DATE", wantReject: true},
		{name: "traditional", mode: "TRADITIONAL", wantReject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
				if name == "sql_mode" {
					return tc.mode, nil
				}
				return "", nil
			})
			for _, target := range []struct {
				name      string
				typ       types.T
				canonical string
			}{
				{name: "date", typ: types.T_date, canonical: "0000-00-00"},
				{name: "datetime", typ: types.T_datetime, canonical: "0000-00-00 00:00:00"},
				{name: "timestamp", typ: types.T_timestamp, canonical: "0000-00-00 00:00:00"},
			} {
				t.Run(target.name, func(t *testing.T) {
					for _, source := range []struct {
						name string
						expr tree.Expr
						text string
					}{
						{name: "numeric", expr: tree.NewNumVal(int64(0), "0", false, tree.P_int64), text: "0"},
						{name: "canonical string", expr: tree.NewNumVal(target.canonical, target.canonical, false, tree.P_char), text: "'" + target.canonical + "'"},
					} {
						t.Run(source.name, func(t *testing.T) {
							col := tree.NewColumnTableDef(tree.NewUnresolvedColName("zero_col"), nil,
								[]tree.ColumnAttribute{&tree.AttributeDefault{Expr: source.expr}})
							def, err := buildDefaultExpr(proc.Ctx, col, plan.Type{Id: int32(target.typ)}, proc)
							if tc.wantReject {
								require.Error(t, err)
								require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidDefault), "%v", err)
								return
							}
							require.NoError(t, err)
							require.Equal(t, source.text, def.OriginString)
							require.NotNil(t, def.Expr.GetLit())
							switch target.typ {
							case types.T_date:
								require.Equal(t, int32(types.ZeroDate), def.Expr.GetLit().GetDateval())
							case types.T_datetime:
								require.Equal(t, int64(types.ZeroDatetime), def.Expr.GetLit().GetDatetimeval())
							case types.T_timestamp:
								require.Equal(t, int64(types.ZeroTimestamp), def.Expr.GetLit().GetTimestampval())
							}
						})
					}
				})
			}
		})
	}
}

func TestBuildPlanFencesHexDefaultBeforeConstantFold(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	proc := mock.CurrentContext().GetProcess()
	rt := moruntime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	const ddl = "create table t(v varchar(16) default (hex(cast(15.5 as double))))"

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion73)
	_, err := buildSingleStmt(mock, t, ddl)
	require.ErrorContains(t, err, "protocol version 85")

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion84)
	_, err = buildSingleStmt(mock, t, ddl)
	require.ErrorContains(t, err, "protocol version 85")

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion85)
	built, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	def := built.GetDdl().GetCreateTable().GetTableDef().GetCols()[0].GetDefault()
	require.Equal(t, "F", def.Expr.GetLit().GetSval())
	require.NotNil(t, def.Expr.GetLit().GetSrc())
}

func TestMigrateLegacyHexDoesNotReparseFoldedDefault(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion85)

	stmt, err := mysql.ParseOneWithSQLMode(t.Context(),
		"create table t(v varchar(16) default (hex(cast(16777215.9 as real))))", 1, "REAL_AS_FLOAT")
	require.NoError(t, err)
	defer stmt.Free()
	col := stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef)
	def, err := buildDefaultExpr(proc.Ctx, col, plan.Type{Id: int32(types.T_varchar), Width: 16}, proc)
	require.NoError(t, err)
	require.Equal(t, "1000000", def.Expr.GetLit().GetSval())

	tableDef := &plan.TableDef{Cols: []*plan.ColDef{{
		Name: "v", Typ: plan.Type{Id: int32(types.T_varchar), Width: 16}, Default: def,
	}}}
	wire, err := tableDef.Marshal()
	require.NoError(t, err)
	loaded := new(plan.TableDef)
	require.NoError(t, loaded.Unmarshal(wire))
	require.NotNil(t, loaded.Cols[0].Default.Expr.GetLit().Src)
	for range 2 {
		require.NoError(t, MigrateLegacyHexTableDef(proc, loaded))
		require.Equal(t, "1000000", loaded.Cols[0].Default.Expr.GetLit().GetSval())
	}
	// Removing provenance models an old mode-sensitive catalog: the lexical
	// whitelist must still refuse REAL rather than guess DOUBLE.
	loaded.Cols[0].Default.Expr.GetLit().Src = nil
	require.NoError(t, MigrateLegacyHexTableDef(proc, loaded))
	require.Equal(t, "1000000", loaded.Cols[0].Default.Expr.GetLit().GetSval())
}

func TestMigrateLegacyHexFoldedDefaultWhitelist(t *testing.T) {
	// Legacy negative FLOAT-to-uint conversion is platform-dependent. Produce
	// its historical value at runtime; the corrected decimal oracle is exact.
	negativeReal, err := strconv.ParseFloat("-9007199254740993", 64)
	require.NoError(t, err)
	negativeLegacy := fmt.Sprintf("%X", uint64(math.Round(negativeReal)))
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	for _, tc := range []struct{ name, sql, old, want string }{
		{"double", "(hex(cast(15.5 as double)))", "10", "F"},
		{"decimal", "(hex(cast(9007199254740993 as decimal(38,0))))", "20000000000000", "20000000000001"},
		{"negative_decimal", "(hex(cast(-9007199254740993 as decimal(38,0))))", negativeLegacy, "FFDFFFFFFFFFFFFF"},
		{"bool_true", "(hex(true))", "31", "1"},
		{"bool_false", "(hex(false))", "30", "0"},
		{"already_new", "(hex(cast(15.5 as double)))", "F", "F"},
		{"unrelated_value", "(hex(true))", "wrong", "wrong"},
		{"real_ambiguous", "(hex(cast(16777215.9 as real)))", "1000000", "1000000"},
		{"quoted_operand", "(hex(cast('15.5' as double)))", "10", "10"},
		{"nested_expression", "(hex(cast(15 + 0.5 as double)))", "10", "10"},
		{"explicit_string", "(hex(cast(true as varchar)))", "31", "31"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := &plan.TableDef{Cols: []*plan.ColDef{{Name: "v",
				Typ:     plan.Type{Id: int32(types.T_varchar), Width: 32},
				Default: &plan.Default{OriginString: tc.sql, Expr: MakePlan2StringConstExprWithType(tc.old)},
			}}}
			wire, err := catalog.Marshal()
			require.NoError(t, err)
			loaded := new(plan.TableDef)
			require.NoError(t, loaded.Unmarshal(wire))
			execution := CloneTableDefForPlan(loaded, true)
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion73)
			require.NoError(t, MigrateLegacyHexTableDef(proc, execution))
			require.Equal(t, tc.old, execution.Cols[0].Default.Expr.GetLit().GetSval())
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion74)
			for range 2 {
				require.NoError(t, MigrateLegacyHexTableDef(proc, execution))
				require.Equal(t, tc.want, execution.Cols[0].Default.Expr.GetLit().GetSval())
				features, err := plan.RequiredRemoteExpressionFeatures(execution)
				require.NoError(t, err)
				require.False(t, features.IntegerParameterCoercion, "v74 catalog repair must not publish a v85 private cast")
			}
			after, err := loaded.Marshal()
			require.NoError(t, err)
			require.Equal(t, wire, after, "catalog owner must not be mutated")
		})
	}
}

func TestMapDDLAssignmentCastErrorOnlyMapsStringWidthFailures(t *testing.T) {
	ctx := t.Context()
	invalidInput := moerr.NewInvalidInput(ctx, "bad default")
	require.Same(t, invalidInput, mapDDLAssignmentCastError(
		ctx,
		plan.Type{Id: int32(types.T_varchar), Width: 3},
		"a",
		invalidInput,
	))

	internal := moerr.NewInternalError(ctx, "cast failed")
	require.Same(t, internal, mapDDLAssignmentCastError(
		ctx,
		plan.Type{Id: int32(types.T_int64)},
		"a",
		internal,
	))
}

// makePlan2AssignmentCastExpr routes assignment-only targets through cast_strict,
// while explicit casts via makePlan2CastExpr keep the lenient generic cast.
func TestMakePlan2AssignmentCastExprUsesStrictForAssignmentTargets(t *testing.T) {
	ctx := context.Background()
	srcText := &Expr{Typ: plan.Type{Id: int32(types.T_text)}}

	targets := []plan.Type{
		{Id: int32(types.T_varchar), Width: 3},
		{Id: int32(types.T_char), Width: 3},
		{Id: int32(types.T_text), Width: types.MaxStringSize},
		{Id: int32(types.T_blob), Width: types.MaxStringSize},
		{Id: int32(types.T_date), Width: 3},
		{Id: int32(types.T_time), Scale: 6},
		{Id: int32(types.T_datetime), Width: 3},
		{Id: int32(types.T_timestamp), Width: 3},
		{Id: int32(types.T_year), Width: 4},
	}
	for _, target := range targets {

		strictExpr, err := makePlan2AssignmentCastExpr(ctx, DeepCopyExpr(srcText), target)
		require.NoError(t, err)
		require.Equal(t, "cast_strict", strictExpr.GetF().GetFunc().GetObjName())

		genericExpr, err := makePlan2CastExpr(ctx, DeepCopyExpr(srcText), target)
		require.NoError(t, err)
		require.Equal(t, "cast", genericExpr.GetF().GetFunc().GetObjName())
	}

	// Non-string targets stay on the generic cast even for assignment.
	intExpr, err := makePlan2AssignmentCastExpr(ctx, DeepCopyExpr(srcText), plan.Type{Id: int32(types.T_int64)})
	require.NoError(t, err)
	require.Equal(t, "cast", intExpr.GetF().GetFunc().GetObjName())
}

func TestExportedAssignmentCastUsesRuntimeSQLModeSemantics(t *testing.T) {
	ctx := context.Background()
	srcText := &Expr{Typ: plan.Type{Id: int32(types.T_text)}}

	for _, target := range []plan.Type{
		{Id: int32(types.T_varchar), Width: 3},
		{Id: int32(types.T_text), Width: types.MaxStringSize},
		{Id: int32(types.T_blob), Width: types.MaxStringSize},
		{Id: int32(types.T_year), Width: 4},
		{Id: int32(types.T_time), Scale: 6},
	} {
		expr, err := MakePlan2AssignmentCastExpr(ctx, DeepCopyExpr(srcText), target)
		require.NoError(t, err)
		require.Equal(t, "cast_assign", expr.GetF().GetFunc().GetObjName())
	}

	dateExpr, err := MakePlan2AssignmentCastExpr(
		ctx,
		DeepCopyExpr(srcText),
		plan.Type{Id: int32(types.T_date)},
	)
	require.NoError(t, err)
	require.Equal(t, "cast_assign", dateExpr.GetF().GetFunc().GetObjName())
}

func TestForceAssignmentCastExprUsesAssignmentSemantics(t *testing.T) {
	ctx := context.Background()
	srcText := &Expr{Typ: plan.Type{Id: int32(types.T_text)}}

	targets := []plan.Type{
		{Id: int32(types.T_varchar), Width: 3},
		{Id: int32(types.T_char), Width: 3},
		{Id: int32(types.T_text), Width: types.MaxStringSize},
		{Id: int32(types.T_blob), Width: types.MaxStringSize},
		{Id: int32(types.T_date), Width: 3},
		{Id: int32(types.T_time), Scale: 6},
		{Id: int32(types.T_datetime), Width: 3},
		{Id: int32(types.T_timestamp), Width: 3},
		{Id: int32(types.T_year), Width: 4},
	}
	for _, target := range targets {
		strictExpr, err := forceAssignmentCastExpr(ctx, DeepCopyExpr(srcText), target)
		require.NoError(t, err)
		want := "cast_strict"
		if useSqlModeAssignmentCast(target) {
			want = "cast_assign"
		}
		require.Equal(t, want, strictExpr.GetF().GetFunc().GetObjName())

		genericExpr, err := forceCastExpr(ctx, DeepCopyExpr(srcText), target)
		require.NoError(t, err)
		require.Equal(t, "cast", genericExpr.GetF().GetFunc().GetObjName())
	}
}

func TestForceAssignmentCastExprPreservesSameTypeTimeBoundary(t *testing.T) {
	ctx := context.Background()
	timeType := plan.Type{Id: int32(types.T_time), Scale: 6}
	source := &Expr{Typ: timeType}

	assignment, err := forceAssignmentCastExpr(ctx, source, timeType)
	require.NoError(t, err)
	require.Equal(t, "cast_assign", assignment.GetF().GetFunc().GetObjName())

	expression, err := forceCastExpr(ctx, source, timeType)
	require.NoError(t, err)
	require.Same(t, source, expression)
}

func TestTinyTextSameTypeAssignmentStillValidates(t *testing.T) {
	ctx := context.Background()
	tinyText := plan.Type{Id: int32(types.T_text), Width: types.MaxTinyTextLen}
	source := &Expr{Typ: tinyText}

	for _, funcName := range []string{"cast_assign", "cast_ignore", "cast_strict"} {
		casted, err := forceAssignmentCastExprWithName(ctx, DeepCopyExpr(source), tinyText, funcName)
		require.NoError(t, err)
		require.Equal(t, funcName, casted.GetF().GetFunc().GetObjName())
	}

	// Generic casts retain the ordinary same-type no-op behavior. Only a
	// constrained assignment boundary must revalidate recovered legacy rows.
	generic, err := forceCastExprWithName(ctx, DeepCopyExpr(source), tinyText, "cast")
	require.NoError(t, err)
	require.Nil(t, generic.GetF())

	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	target := &plan.Expr{Typ: tinyText, Expr: &plan.Expr_T{T: &plan.TargetType{}}}
	for _, test := range []struct {
		version int64
		ignore  bool
		want    string
	}{
		{version: defines.MORPCVersion4, want: "cast_strict"},
		{version: defines.MORPCVersion4, ignore: true, want: "cast"},
		{version: defines.MORPCVersion5, want: "cast_assign"},
		{version: defines.MORPCVersion5, ignore: true, want: "cast_ignore"},
	} {
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.version)
		casted, err := forceCastExpr2WithProcess(
			ctx,
			DeepCopyExpr(source),
			makeTypeByPlan2Type(tinyText),
			DeepCopyExpr(target),
			test.ignore,
			proc,
		)
		require.NoError(t, err)
		require.Equal(t, test.want, casted.GetF().GetFunc().GetObjName())

		casted, err = forceAssignmentCastExprWithProcess(
			ctx,
			DeepCopyExpr(source),
			tinyText,
			test.ignore,
			proc,
		)
		require.NoError(t, err)
		require.Equal(t, test.want, casted.GetF().GetFunc().GetObjName())
	}
}

func TestAssignmentCastPreservesNestedExplicitTemporalCast(t *testing.T) {
	ctx := context.Background()
	target := plan.Type{Id: int32(types.T_date)}
	srcText := &Expr{Typ: plan.Type{Id: int32(types.T_text)}}

	explicit, err := forceCastExpr(ctx, srcText, target)
	require.NoError(t, err)
	require.Equal(t, "cast", explicit.GetF().GetFunc().GetObjName())

	assignment, err := forceAssignmentCastExpr(ctx, explicit, target)
	require.NoError(t, err)
	require.Same(t, explicit, assignment)
	require.Equal(t, "cast", assignment.GetF().GetFunc().GetObjName())
}

// A generated CHAR/VARCHAR column is materialized as a real column write, so
// buildGeneratedExpr must wrap its expression with the strict assignment cast
// (cast_strict): an over-length value is rejected, not silently truncated.
func TestBuildGeneratedExprUsesStrictForCharVarchar(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	original, hadOriginal := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadOriginal {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, original)
		} else {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})
	rt.SetGlobalVariables(
		moruntime.MOProtocolVersion,
		defines.MORPCVersion5,
	)
	stmt, err := mysql.ParseOne(context.Background(),
		"create table t (t text, g varchar(1) generated always as (coalesce(t, '')) stored)", 1)
	require.NoError(t, err)
	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)

	var genCol *tree.ColumnTableDef
	for _, def := range createTable.Defs {
		if cd, ok := def.(*tree.ColumnTableDef); ok && cd.Name.ColNameOrigin() == "g" {
			genCol = cd
		}
	}
	require.NotNil(t, genCol)

	existingCols := []*ColDef{{Name: "t", Typ: plan.Type{Id: int32(types.T_text)}}}
	gen, err := buildGeneratedExpr(proc.Ctx, genCol, plan.Type{Id: int32(types.T_varchar), Width: 1}, existingCols, proc)
	require.NoError(t, err)
	require.NotNil(t, gen)
	require.Equal(t, "cast_strict", gen.Expr.GetF().GetFunc().GetObjName())
	fid, _ := function.DecodeOverloadID(gen.Expr.GetF().GetFunc().GetObj())
	require.Equal(t, int32(function.CAST_STRICT), fid)
	require.Equal(t, int32(types.T_varchar), gen.Expr.Typ.Id) // type still resolves to the column type

	// A non-CHAR/VARCHAR generated target keeps the generic cast.
	genInt, err := buildGeneratedExpr(proc.Ctx, genCol, plan.Type{Id: int32(types.T_int64)}, existingCols, proc)
	require.NoError(t, err)
	require.Equal(t, "cast", genInt.Expr.GetF().GetFunc().GetObjName())
}

func TestBuildGeneratedExprFunctionsAreDeterministic(t *testing.T) {
	proc := testutil.NewProcess(t)
	cases := []struct {
		name             string
		expr             string
		baseColumn       string
		baseSQLType      string
		baseType         plan.Type
		generatedSQLType string
		generatedType    plan.Type
	}{
		{name: "bit_count_text", expr: "bit_count(v)", baseColumn: "v", baseSQLType: "varchar(16)", baseType: plan.Type{Id: int32(types.T_varchar), Width: 16}, generatedSQLType: "bigint unsigned", generatedType: plan.Type{Id: int32(types.T_uint64)}},
		{name: "bit_count_numeric", expr: "bit_count(v)", baseColumn: "v", baseSQLType: "int", baseType: plan.Type{Id: int32(types.T_int32)}, generatedSQLType: "bigint unsigned", generatedType: plan.Type{Id: int32(types.T_uint64)}},
		{name: "bit_count_binary", expr: "bit_count(v)", baseColumn: "v", baseSQLType: "varbinary(16)", baseType: plan.Type{Id: int32(types.T_varbinary), Width: 16}, generatedSQLType: "bigint unsigned", generatedType: plan.Type{Id: int32(types.T_uint64)}},
		{name: "inet_aton", expr: "inet_aton(ip_text)", baseColumn: "ip_text", baseSQLType: "varchar(39)", baseType: plan.Type{Id: int32(types.T_varchar), Width: 39}, generatedSQLType: "bigint unsigned", generatedType: plan.Type{Id: int32(types.T_uint64)}},
		{name: "inet_ntoa", expr: "inet_ntoa(ip_number)", baseColumn: "ip_number", baseSQLType: "bigint unsigned", baseType: plan.Type{Id: int32(types.T_uint64)}, generatedSQLType: "varchar(39)", generatedType: plan.Type{Id: int32(types.T_varchar), Width: 39}},
		{name: "inet6_aton", expr: "inet6_aton(ip_text)", baseColumn: "ip_text", baseSQLType: "varchar(39)", baseType: plan.Type{Id: int32(types.T_varchar), Width: 39}, generatedSQLType: "varbinary(16)", generatedType: plan.Type{Id: int32(types.T_varbinary), Width: 16}},
		{name: "inet6_ntoa", expr: "inet6_ntoa(ip_binary)", baseColumn: "ip_binary", baseSQLType: "varbinary(16)", baseType: plan.Type{Id: int32(types.T_varbinary), Width: 16}, generatedSQLType: "varchar(39)", generatedType: plan.Type{Id: int32(types.T_varchar), Width: 39}},
		{name: "is_ipv4", expr: "is_ipv4(ip_text)", baseColumn: "ip_text", baseSQLType: "varchar(39)", baseType: plan.Type{Id: int32(types.T_varchar), Width: 39}, generatedSQLType: "bigint", generatedType: plan.Type{Id: int32(types.T_int64)}},
		{name: "is_ipv6", expr: "is_ipv6(ip_text)", baseColumn: "ip_text", baseSQLType: "varchar(39)", baseType: plan.Type{Id: int32(types.T_varchar), Width: 39}, generatedSQLType: "bigint", generatedType: plan.Type{Id: int32(types.T_int64)}},
		{name: "is_ipv4_compat", expr: "is_ipv4_compat(ip_binary)", baseColumn: "ip_binary", baseSQLType: "varbinary(16)", baseType: plan.Type{Id: int32(types.T_varbinary), Width: 16}, generatedSQLType: "bigint", generatedType: plan.Type{Id: int32(types.T_int64)}},
		{name: "is_ipv4_mapped", expr: "is_ipv4_mapped(ip_binary)", baseColumn: "ip_binary", baseSQLType: "varbinary(16)", baseType: plan.Type{Id: int32(types.T_varbinary), Width: 16}, generatedSQLType: "bigint", generatedType: plan.Type{Id: int32(types.T_int64)}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sql := fmt.Sprintf(
				"create table t (%s %s, g %s generated always as (%s) stored)",
				tc.baseColumn, tc.baseSQLType, tc.generatedSQLType, tc.expr,
			)
			stmt, err := mysql.ParseOne(context.Background(), sql, 1)
			require.NoError(t, err)
			createTable, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)

			var genCol *tree.ColumnTableDef
			for _, def := range createTable.Defs {
				if cd, ok := def.(*tree.ColumnTableDef); ok && cd.Name.ColNameOrigin() == "g" {
					genCol = cd
				}
			}
			require.NotNil(t, genCol)

			gen, err := buildGeneratedExpr(proc.Ctx, genCol, tc.generatedType, []*ColDef{{Name: tc.baseColumn, Typ: tc.baseType}}, proc)
			require.NoError(t, err)
			require.NotNil(t, gen)
		})
	}

	stmt, err := mysql.ParseOne(context.Background(),
		"create table t (ip_text varchar(39), g bigint unsigned generated always as (inet_aton(uuid())) stored)", 1)
	require.NoError(t, err)
	createTable, ok := stmt.(*tree.CreateTable)
	require.True(t, ok)
	var genCol *tree.ColumnTableDef
	for _, def := range createTable.Defs {
		if cd, ok := def.(*tree.ColumnTableDef); ok && cd.Name.ColNameOrigin() == "g" {
			genCol = cd
		}
	}
	require.NotNil(t, genCol)
	_, err = buildGeneratedExpr(proc.Ctx,
		genCol,
		plan.Type{Id: int32(types.T_uint64)},
		[]*ColDef{{Name: "ip_text", Typ: plan.Type{Id: int32(types.T_varchar), Width: 39}}},
		proc,
	)
	require.ErrorContains(t, err, "non-deterministic function 'uuid'")
}

func TestApplyGeneratedColumnAssignmentCastCompatibility(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	proc := builder.compCtx.GetProcess()
	rt := moruntime.ServiceRuntime(proc.GetService())
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion5)
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	source := &Expr{Typ: plan.Type{Id: int32(types.T_text)}}
	target := plan.Type{Id: int32(types.T_varchar), Width: 3}

	for _, storedName := range []string{"cast_strict", "cast_assign"} {
		stored, err := forceCastExprWithName(context.Background(), DeepCopyExpr(source), target, storedName)
		require.NoError(t, err)

		normal, err := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(stored), false)
		require.NoError(t, err)
		require.Equal(t, "cast_assign", normal.GetF().GetFunc().GetObjName())

		ignore, err := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(stored), true)
		require.NoError(t, err)
		require.Equal(t, "cast_ignore", ignore.GetF().GetFunc().GetObjName())
	}

	unchanged, err := builder.applyGeneratedColumnAssignmentCast(nil, false)
	require.NoError(t, err)
	require.Nil(t, unchanged)
	plain := &Expr{Typ: plan.Type{Id: int32(types.T_int32)}}
	unchanged, err = builder.applyGeneratedColumnAssignmentCast(plain, false)
	require.NoError(t, err)
	require.Same(t, plain, unchanged)

	tinyText := plan.Type{Id: int32(types.T_text), Width: types.MaxTinyTextLen}
	missingAssignment := &Expr{Typ: tinyText, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
	normal, err := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(missingAssignment), false)
	require.NoError(t, err)
	require.Equal(t, "cast_assign", normal.GetF().GetFunc().GetObjName())
	require.Equal(t, tinyText, normal.Typ)
	ignore, err := builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(missingAssignment), true)
	require.NoError(t, err)
	require.Equal(t, "cast_ignore", ignore.GetF().GetFunc().GetObjName())

	explicit, err := forceCastExprWithName(context.Background(),
		&Expr{Typ: plan.Type{Id: int32(types.T_varchar), Width: 1024}}, tinyText, "cast")
	require.NoError(t, err)
	preserved, err := builder.applyGeneratedColumnAssignmentCast(explicit, false)
	require.NoError(t, err)
	require.Equal(t, "cast_assign", preserved.GetF().GetFunc().GetObjName())
	require.Equal(t, "cast", preserved.GetF().GetArgs()[0].GetF().GetFunc().GetObjName())

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion4)
	stored, err := forceCastExprWithName(context.Background(), DeepCopyExpr(source), target, "cast_assign")
	require.NoError(t, err)
	normal, err = builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(stored), false)
	require.NoError(t, err)
	require.Equal(t, "cast_strict", normal.GetF().GetFunc().GetObjName())
	ignore, err = builder.applyGeneratedColumnAssignmentCast(DeepCopyExpr(stored), true)
	require.NoError(t, err)
	require.Equal(t, "cast", ignore.GetF().GetFunc().GetObjName())
}

func TestAssignmentCastProtocolGate(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	target := plan.Type{Id: int32(types.T_varchar), Width: 3}

	tests := []struct {
		version int64
		ignore  bool
		want    string
	}{
		{version: defines.MORPCVersion4, want: "cast_strict"},
		{version: defines.MORPCVersion4, ignore: true, want: "cast"},
		{version: defines.MORPCVersion5, want: "cast_assign"},
		{version: defines.MORPCVersion5, ignore: true, want: "cast_ignore"},
	}
	for _, test := range tests {
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, test.version)
		require.Equal(t, test.want, assignmentCastFunctionName(target, test.ignore, proc))
		blobTarget := plan.Type{Id: int32(types.T_blob), Width: types.MaxStringSize}
		require.Equal(t, test.want, assignmentCastFunctionName(blobTarget, test.ignore, proc))
		require.Equal(t, test.want, assignmentCastFunctionName(
			plan.Type{Id: int32(types.T_year), Width: 4}, test.ignore, proc,
		))

		source := makePlan2Int64ConstExprWithType(1)
		targetType := &plan.Expr{
			Typ:  target,
			Expr: &plan.Expr_T{T: &plan.TargetType{}},
		}
		casted, err := forceCastExpr2WithProcess(
			t.Context(),
			source,
			makeTypeByPlan2Type(target),
			targetType,
			test.ignore,
			proc,
		)
		require.NoError(t, err)
		require.Equal(t, test.want, casted.GetF().GetFunc().GetObjName())
		binaryWant := "cast_assign"
		if test.ignore {
			binaryWant = "cast_ignore"
		}
		for _, oid := range []types.T{types.T_binary, types.T_varbinary} {
			binaryTarget := plan.Type{Id: int32(oid), Width: 1}
			require.True(t, useAssignmentStrictCast(binaryTarget))
			require.True(t, useSqlModeStringAssignmentCast(binaryTarget))
			require.True(t, needsSameTypeAssignmentCast(binaryTarget))
			require.Equal(t, binaryWant, assignmentCastFunctionName(binaryTarget, test.ignore, proc))
			same := MakePlan2StringConstExprWithType(string([]byte{0xc3, 0xa9}))
			same.Typ = binaryTarget
			projected, err := forceCastExpr2WithProcess(t.Context(), DeepCopyExpr(same), makeTypeByPlan2Type(binaryTarget),
				&plan.Expr{Typ: binaryTarget, Expr: &plan.Expr_T{T: &plan.TargetType{}}}, test.ignore, proc)
			require.NoError(t, err)
			require.Equal(t, binaryWant, projected.GetF().GetFunc().GetObjName())
			forced, err := forceAssignmentCastExprWithProcess(t.Context(), DeepCopyExpr(same), binaryTarget, test.ignore, proc)
			require.NoError(t, err)
			require.Equal(t, binaryWant, forced.GetF().GetFunc().GetObjName())
			ddl, err := makePlan2AssignmentCastExpr(t.Context(), DeepCopyExpr(same), binaryTarget)
			require.NoError(t, err)
			require.Equal(t, "cast_strict", ddl.GetF().GetFunc().GetObjName())
			stored, err := MakePlan2AssignmentCastExpr(t.Context(), DeepCopyExpr(same), binaryTarget)
			require.NoError(t, err)
			require.Equal(t, "cast_assign", stored.GetF().GetFunc().GetObjName())
		}
		blobTargetType := &plan.Expr{
			Typ:  blobTarget,
			Expr: &plan.Expr_T{T: &plan.TargetType{}},
		}
		blobCasted, err := forceCastExpr2WithProcess(
			t.Context(),
			makePlan2Int64ConstExprWithType(1),
			makeTypeByPlan2Type(blobTarget),
			blobTargetType,
			test.ignore,
			proc,
		)
		require.NoError(t, err)
		require.Equal(t, test.want, blobCasted.GetF().GetFunc().GetObjName())
	}
	require.Equal(t, "cast_assign", assignmentCastFunctionName(plan.Type{Id: int32(types.T_int64)}, false, proc))
	require.Equal(t, "cast_assign", assignmentCastFunctionName(plan.Type{
		Id: int32(types.T_text), Width: types.MaxTinyTextLen,
	}, false, proc))
	require.Equal(t, "cast_ignore", assignmentCastFunctionName(plan.Type{
		Id: int32(types.T_text), Width: types.MaxTinyTextLen,
	}, true, proc))
	require.Equal(t, "cast_assign", assignmentCastFunctionName(plan.Type{
		Id: int32(types.T_text), Width: types.MaxStringSize,
	}, false, proc))
	require.Equal(t, "cast_assign", assignmentCastFunctionName(plan.Type{
		Id: int32(types.T_blob), Width: types.MaxStringSize,
	}, false, proc))
	require.Equal(t, "cast_assign", assignmentCastFunctionName(plan.Type{Id: int32(types.T_text)}, false, proc))
}

func TestIgnoreConversionAssignmentCastTargets(t *testing.T) {
	proc := testutil.NewProcess(t)
	rt := moruntime.ServiceRuntime(proc.GetService())
	defer rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)

	targets := []struct {
		name string
		typ  types.Type
		text string
	}{
		{name: "signed integer", typ: types.T_int32.ToType(), text: "abc"},
		{name: "unsigned integer", typ: types.T_uint32.ToType(), text: "-1"},
		{name: "decimal", typ: types.New(types.T_decimal64, 10, 2), text: "abc"},
		{name: "date", typ: types.T_date.ToType(), text: "2024-02-30"},
		{name: "datetime", typ: types.T_datetime.ToTypeWithScale(6), text: "2024-02-30 25:00:00"},
		{name: "timestamp", typ: types.T_timestamp.ToTypeWithScale(6), text: "2024-02-30 25:00:00"},
	}

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion5)
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			targetPlanType := makePlan2Type(&target.typ)
			require.Equal(t, "cast_ignore", assignmentCastFunctionName(targetPlanType, true, proc))

			expr, err := MakeInsertValueConstExpr(
				proc,
				tree.NewNumVal(target.text, target.text, false, tree.P_char),
				&target.typ,
				true,
			)
			require.NoError(t, err)
			require.Equal(t, "cast_ignore", expr.GetF().GetFunc().GetObjName())
			require.Equal(t, int32(types.T_varchar), expr.GetF().GetArgs()[0].Typ.Id)
		})
	}

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion4)
	for _, target := range targets {
		want := "cast_ignore"
		if target.typ.Oid == types.T_datetime || target.typ.Oid == types.T_timestamp {
			want = "cast_strict"
		}
		require.Equal(t, want, assignmentCastFunctionName(makePlan2Type(&target.typ), true, proc), target.name)
	}
}

func TestSubstituteColRefsInExprPreservesAggregateConfig(t *testing.T) {
	source := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: NameGroupConcat},
			Args: []*plan.Expr{{
				Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 0}},
			}},
			AggConfig:     []byte{1, 2, 3},
			AggConfigType: plan.AggregateConfigType_AGG_CONFIG_GROUP_CONCAT_ORDER,
		}},
	}

	rewritten := substituteColRefsInExpr(
		source,
		[]*plan.Expr{makePlan2Int64ConstExprWithType(7)},
		0,
	)
	require.Equal(t, int64(7), rewritten.GetF().Args[0].GetLit().GetI64Val())
	require.Equal(t, source.GetF().AggConfig, rewritten.GetF().AggConfig)
	require.Equal(t, source.GetF().AggConfigType, rewritten.GetF().AggConfigType)

	rewritten.GetF().AggConfig[0] = 9
	require.Equal(t, byte(1), source.GetF().AggConfig[0])
}

func TestDefaultBlobTextAssignmentPolicy(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
	proc := builder.compCtx.GetProcess()
	for _, oid := range []types.T{types.T_blob, types.T_text} {
		target := plan.Type{Id: int32(oid), Width: types.MaxTinyTextLen}
		source := &Expr{Typ: plan.Type{Id: int32(oid), Width: types.MaxStringSize},
			Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
		for _, root := range []string{"unwrapped", "cast", "cast_strict", "cast_assign", "cast_ignore"} {
			t.Run(fmt.Sprintf("%s/%s", oid, root), func(t *testing.T) {
				stored := DeepCopyExpr(source)
				if root != "unwrapped" {
					var err error
					stored, err = forceAssignmentCastExprWithName(proc.Ctx, stored, target, root)
					require.NoError(t, err)
				}
				col := &plan.ColDef{Typ: target, Default: &plan.Default{Expr: stored}}
				before := DeepCopyExpr(stored)
				for _, ignore := range []bool{false, true} {
					got, err := getDefaultExprForAssignment(proc.Ctx, col, "", proc, ignore)
					require.NoError(t, err)
					want := "cast_assign"
					if ignore {
						want = "cast_ignore"
					}
					require.Equal(t, want, got.GetF().GetFunc().GetObjName())
					require.Equal(t, target, got.Typ)
					inner := got.GetF().Args[0]
					if root == "cast" {
						require.Equal(t, "cast", inner.GetF().GetFunc().GetObjName())
						inner = inner.GetF().Args[0]
					}
					require.Equal(t, int32(1), inner.GetCol().GetColPos())
					require.Equal(t, before, stored, "catalog default must remain immutable")
				}
			})
		}
		sameType := DeepCopyExpr(source)
		sameType.Typ = target
		ddl, err := makePlan2AssignmentCastExpr(proc.Ctx, sameType, target)
		require.NoError(t, err)
		require.Equal(t, "cast_strict", ddl.GetF().GetFunc().GetObjName())
		null, err := getDefaultExprForAssignment(proc.Ctx, &plan.ColDef{Typ: target}, "", proc, true)
		require.NoError(t, err)
		require.True(t, null.GetLit().GetIsnull())
	}
}

func TestEmptyDomainTypeReplay(t *testing.T) {
	for _, tc := range []struct {
		ddl               string
		oid               types.T
		domain, formatted string
	}{
		{"enum('')", types.T_enum, "", "ENUM('')"}, {"set('')", types.T_uint64, ",", "SET('')"}, {"set('   ')", types.T_uint64, ",", "SET('')"}, {"bigint unsigned", types.T_uint64, "", "BIGINT UNSIGNED"},
		// ENUM labels lose trailing (not leading) spaces at CREATE, as in MySQL.
		{"enum('   ')", types.T_enum, "", "ENUM('')"},
		{"enum('a  ','  B ','c')", types.T_enum, "a,  B,c", "ENUM('a','  B','c')"},
	} {
		t.Run(tc.ddl, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t(v "+tc.ddl+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			typ, err := getTypeFromAst(context.Background(), stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef).Type)
			require.NoError(t, err)
			require.Equal(t, int32(tc.oid), typ.Id)
			require.Equal(t, tc.domain, typ.Enumvalues)
			require.Equal(t, tc.formatted, FormatColType(typ))
			encoded, err := typ.Marshal()
			require.NoError(t, err)
			var recovered plan.Type
			require.NoError(t, recovered.Unmarshal(encoded))
			require.Equal(t, typ, recovered)
			replay, err := mysql.ParseOne(context.Background(), "create table replay(v "+FormatColType(recovered)+")", 1)
			require.NoError(t, err)
			defer replay.Free()
			replayType, err := getTypeFromAst(context.Background(), replay.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef).Type)
			require.NoError(t, err)
			require.Equal(t, typ, replayType)
		})
	}
}

func TestEnumDDLRejectsMembersEqualAfterTrim(t *testing.T) {
	for _, ddl := range []string{
		"enum(' ','red','')", "enum('a','a ')", "enum('a','A')", "enum('x  ','X')",
	} {
		t.Run(ddl, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), "create table t(v "+ddl+")", 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = getTypeFromAst(context.Background(), stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef).Type)
			require.ErrorContains(t, err, "duplicate enum member")
		})
	}
	// Leading spaces are significant, so these are distinct members.
	stmt, err := mysql.ParseOne(context.Background(), "create table t(v enum(' a','a'))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	typ, err := getTypeFromAst(context.Background(), stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef).Type)
	require.NoError(t, err)
	require.Equal(t, " a,a", typ.Enumvalues)
}

// Catalogs written before CREATE-time trimming may store ENUM domains that new
// DDL rejects. LIKE/CLONE/COPY replay of such an unchanged column must keep the
// stored labels and ordinals; a changed or new declaration is still normalized.
func TestEnumReplayPreservesLegacyDomain(t *testing.T) {
	legacy := &plan.TableDef{
		Name: "t",
		Cols: []*plan.ColDef{{ColId: 1, Name: "v", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: " ,red,"}}},
	}
	replayCtx := WithPersistedDDLReplay(context.Background(), legacy, legacy)
	replay := ddlReplayForTable(replayCtx, "t")
	require.NotNil(t, replay)

	column := func(ddl string) (*tree.ColumnTableDef, func()) {
		stmt, err := mysql.ParseOne(context.Background(), "create table t(v "+ddl+")", 1)
		require.NoError(t, err)
		return stmt.(*tree.CreateTable).Defs[0].(*tree.ColumnTableDef), func() { stmt.Free() }
	}

	col, free := column("enum(' ','red','')")
	defer free()
	typ, err := getColumnTypeFromAst(replayCtx, col, uint32(types.CharsetUTF8), replay)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_enum), typ.Id)
	require.Equal(t, " ,red,", typ.Enumvalues)

	// The same declaration outside replay is a new domain.
	_, err = getColumnTypeFromAst(context.Background(), col, uint32(types.CharsetUTF8), nil)
	require.ErrorContains(t, err, "duplicate enum member")

	// A changed declaration during replay is normalized as new metadata.
	changed, freeChanged := column("enum('red  ','blue')")
	defer freeChanged()
	typ, err = getColumnTypeFromAst(replayCtx, changed, uint32(types.CharsetUTF8), replay)
	require.NoError(t, err)
	require.Equal(t, "red,blue", typ.Enumvalues)
}

func TestExternalRoutineTypeRejectsUnrepresentableDecimalAttributes(t *testing.T) {
	for _, suffix := range []string{"", " unsigned", " zerofill"} {
		t.Run(suffix, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "create function f(x decimal(8,2)"+suffix+") returns decimal(8,2)"+suffix+" language python as 'def f(ctx, x): return x' handler 'f'", 1)
			require.NoError(t, err)
			defer stmt.Free()
			cf := stmt.(*tree.CreateFunction)
			for _, ref := range []tree.ResolvableTypeReference{cf.Args[0].(*tree.FunctionArgDecl).Type, cf.ReturnType.Type} {
				typ, err := GetFunctionTypeFromAst(ref)
				if suffix == "" {
					require.NoError(t, err)
					require.Equal(t, types.T_decimal64, typ.Oid)
					require.Equal(t, int32(8), typ.Width)
					require.Equal(t, int32(2), typ.Scale)
				} else {
					require.ErrorContains(t, err, "attributed DECIMAL")
				}
			}
		})
	}
}
