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

package external

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util/csvparser"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// foreignQueryTestNode builds a FOREIGN_TB scan node whose last column is the
// hidden __mo_query column, with physical columns before it.
func foreignQueryTestNode(physicalCols ...string) *plan.Node {
	cols := make([]*plan.ColDef, 0, len(physicalCols)+1)
	positions := make(map[string]int32, len(physicalCols))
	for i, name := range physicalCols {
		cols = append(cols, &plan.ColDef{
			ColId: uint64(i + 1),
			Name:  name,
			Typ:   plan.Type{Id: int32(types.T_varchar)},
		})
		positions[name] = int32(i)
	}
	cols = append(cols, &plan.ColDef{
		ColId: catalog.ExternalQueryColId,
		Name:  catalog.ExternalQuery,
		Typ:   plan.Type{Id: int32(types.T_varchar)},
	})
	return &plan.Node{
		NodeType: plan.Node_EXTERNAL_SCAN,
		TableDef: &plan.TableDef{Cols: cols},
		ExternScan: &plan.ExternScan{
			Type:           int32(plan.ExternType_FOREIGN_TB),
			TbColToDataCol: positions,
		},
	}
}

func foreignQueryFn(name string, id int64, args ...*plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_F{F: &plan.Function{
			Func: &plan.ObjectRef{ObjName: name, Obj: id},
			Args: args,
		}},
	}
}

func foreignQueryExprList(items ...*plan.Expr) *plan.Expr {
	return &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_tuple)},
		Expr: &plan.Expr_List{List: &plan.ExprList{List: items}},
	}
}

func TestDeriveForeignQueryList(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := context.Background()
	node := foreignQueryTestNode("id", "name")
	// __mo_query is the last column: position 2
	queryCol := filePruningColumn(2, catalog.ExternalQuery)
	physCol := filePruningColumn(0, "id")
	lit := filePruningStringLiteral

	eqID := int64(function.EQUAL) << 32
	inID := int64(function.IN) << 32
	orID := int64(function.OR) << 32

	eq := func(l, r *plan.Expr) *plan.Expr { return foreignQueryFn("=", eqID, l, r) }

	// = with the column on either side
	node.FilterList = []*plan.Expr{eq(queryCol, lit("q1"))}
	got, err := DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Equal(t, []string{"q1"}, got)

	node.FilterList = []*plan.Expr{eq(lit("q1"), queryCol)}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Equal(t, []string{"q1"}, got)

	// IN with an expression list; duplicates removed
	node.FilterList = []*plan.Expr{
		foreignQueryFn("in", inID, queryCol, foreignQueryExprList(lit("q1"), lit("q2"), lit("q1"))),
	}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Equal(t, []string{"q1", "q2"}, got)

	// OR of two equalities -> union
	node.FilterList = []*plan.Expr{
		foreignQueryFn("or", orID, eq(queryCol, lit("q1")), eq(queryCol, lit("q2"))),
	}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Equal(t, []string{"q1", "q2"}, got)

	// two separate conjuncts both generate (their intersection is applied
	// later by FilterFileList; derivation itself is a union of candidates)
	node.FilterList = []*plan.Expr{eq(queryCol, lit("q1")), eq(queryCol, lit("q2"))}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Equal(t, []string{"q1", "q2"}, got)

	// a row-level conjunct (physical column) generates nothing
	node.FilterList = []*plan.Expr{eq(physCol, lit("x"))}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// = against another column is not a generator
	node.FilterList = []*plan.Expr{eq(queryCol, physCol)}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// OR with one non-generating branch generates nothing at all
	node.FilterList = []*plan.Expr{
		foreignQueryFn("or", orID, eq(queryCol, lit("q1")), eq(physCol, lit("x"))),
	}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// NULL literal is skipped (NULL never equals anything)
	nullLit := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_varchar)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}},
	}
	node.FilterList = []*plan.Expr{eq(queryCol, nullLit)}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// empty filter list -> no candidates (caller falls back to 'query' option)
	node.FilterList = nil
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// self-referential predicates are query-level but must NOT be evaluated on
	// the const-fold batch (regression: index-out-of-range panic). They
	// generate nothing and prune later in FilterFileList.
	node.FilterList = []*plan.Expr{eq(queryCol, queryCol)}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	node.FilterList = []*plan.Expr{
		foreignQueryFn("in", inID, queryCol, foreignQueryExprList(lit("q1"), queryCol)),
	}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// A diagnostic integer CAST inside a column-free __mo_query predicate
	// still constructs the foreign query input while FilterFileList keeps it
	// out of pre-execution file pruning.
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
	castType := plan.Type{Id: int32(types.T_int64)}
	cast := &plan.Expr{Typ: castType, Expr: &plan.Expr_F{F: &plan.Function{
		Func:               &plan.ObjectRef{ObjName: "cast", Obj: function.EncodeOverloadID(function.CAST, 1)},
		SyntaxExplicitCast: true,
		Args: []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "2x"}}}},
			{Typ: castType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		},
	}}}
	textCastType := plan.Type{Id: int32(types.T_varchar), Width: 20}
	textCast := &plan.Expr{Typ: textCastType, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "cast", Obj: function.EncodeOverloadID(function.CAST, 0)},
		Args: []*plan.Expr{
			cast,
			{Typ: textCastType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		},
	}}}
	concat, err := function.GetFunctionByName(ctx, "concat", []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()})
	require.NoError(t, err)
	queryText := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "concat", Obj: concat.GetEncodedOverloadID()},
		Args: []*plan.Expr{lit("select id from src where id = "), textCast},
	}}}
	pred := eq(queryCol, queryText)
	node.FilterList = []*plan.Expr{pred}
	require.False(t, isFileLevelFilter(node, pred))
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Equal(t, []string{"select id from src where id = 2"}, got)
}

func TestDeriveForeignQueryListSkipsDiagnosticOrWithRowSibling(t *testing.T) {
	proc := testutil.NewProcess(t)
	ctx := context.Background()
	node := foreignQueryTestNode("id", "name")
	queryCol := filePruningColumn(2, catalog.ExternalQuery)
	physCol := filePruningColumn(0, "id")
	lit := filePruningStringLiteral

	eqID := int64(function.EQUAL) << 32
	orID := int64(function.OR) << 32
	likeFn, err := function.GetFunctionByName(ctx, "like", []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()})
	require.NoError(t, err)
	eq := func(l, r *plan.Expr) *plan.Expr { return foreignQueryFn("=", eqID, l, r) }

	castType := plan.Type{Id: int32(types.T_int64)}
	diagCast := &plan.Expr{Typ: castType, Expr: &plan.Expr_F{F: &plan.Function{
		Func:               &plan.ObjectRef{ObjName: "cast", Obj: function.EncodeOverloadID(function.CAST, 1)},
		SyntaxExplicitCast: true,
		Args: []*plan.Expr{
			{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Sval{Sval: "5x"}}}},
			{Typ: castType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		},
	}}}
	textCastType := plan.Type{Id: int32(types.T_varchar), Width: 20}
	textCast := &plan.Expr{Typ: textCastType, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "cast", Obj: function.EncodeOverloadID(function.CAST, 0)},
		Args: []*plan.Expr{
			diagCast,
			{Typ: textCastType, Expr: &plan.Expr_T{T: &plan.TargetType{}}},
		},
	}}}
	concat, err := function.GetFunctionByName(ctx, "concat", []types.Type{types.T_varchar.ToType(), types.T_varchar.ToType()})
	require.NoError(t, err)
	diagQueryText := &plan.Expr{Typ: plan.Type{Id: int32(types.T_varchar)}, Expr: &plan.Expr_F{F: &plan.Function{
		Func: &plan.ObjectRef{ObjName: "concat", Obj: concat.GetEncodedOverloadID()},
		Args: []*plan.Expr{lit("select id from src where id = "), textCast},
	}}}
	diagBranch := eq(queryCol, diagQueryText)

	// Under STRICT_ALL_TABLES INSERT, an OR containing a non-generating sibling
	// (physical column or LIKE) must be rejected before evaluating any earlier
	// diagnostic CAST branch, so the scan falls back to its default query.
	proc.SetStmtProfile(&process.StmtProfile{})
	proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
	proc.Base.SessionInfo.SqlMode = "STRICT_ALL_TABLES"

	node.FilterList = []*plan.Expr{
		foreignQueryFn("or", orID, diagBranch, eq(physCol, lit("1"))),
	}
	got, err := DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	likeBranch := foreignQueryFn("like", likeFn.GetEncodedOverloadID(), queryCol, lit("select%"))
	node.FilterList = []*plan.Expr{
		foreignQueryFn("or", orID, diagBranch, likeBranch),
	}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// Nested OR with a row-dependent branch also skips evaluation cleanly.
	node.FilterList = []*plan.Expr{
		foreignQueryFn("or", orID,
			foreignQueryFn("or", orID, diagBranch, eq(queryCol, lit("select 2"))),
			eq(physCol, lit("1")),
		),
	}
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Empty(t, got)

	// Positive controls: a complete column-free OR still evaluates its inputs
	// (failing with 1292 under strict INSERT and deriving both queries under SELECT).
	node.FilterList = []*plan.Expr{
		foreignQueryFn("or", orID, diagBranch, eq(queryCol, lit("select 2"))),
	}
	_, err = DeriveForeignQueryList(ctx, node, proc)
	require.ErrorContains(t, err, "Truncated incorrect INTEGER value: '5x'")

	proc.GetStmtProfile().SetStatementRuntimeProfile("Select", "DQL", false)
	got, err = DeriveForeignQueryList(ctx, node, proc)
	require.NoError(t, err)
	require.Equal(t, []string{"select id from src where id = 5", "select 2"}, got)
}

// TestForeignQueryIsFileLevel proves the generalized classifier accepts
// __mo_query as the file-level column of a FOREIGN_TB scan.
func TestForeignQueryIsFileLevel(t *testing.T) {
	node := foreignQueryTestNode("id")
	queryCol := &plan.ColRef{ColPos: 1, Name: catalog.ExternalQuery}
	require.True(t, isFileLevelColumn(node, queryCol))
	// wrong position
	require.False(t, isFileLevelColumn(node, &plan.ColRef{ColPos: 0, Name: "id"}))
	// wrong ColId for the name
	badNode := foreignQueryTestNode("id")
	badNode.TableDef.Cols[1].ColId = 42
	require.False(t, isFileLevelColumn(badNode, queryCol))
}

func TestNormalizeISO8601Zulu(t *testing.T) {
	// UTC location: wall clock unchanged, Z dropped, instant preserved.
	require.Equal(t, "2026-01-15 10:20:30.123", normalizeISO8601Zulu("2026-01-15T10:20:30.123Z", time.UTC))
	require.Equal(t, "2026-01-15 10:20:30", normalizeISO8601Zulu("2026-01-15T10:20:30Z", time.UTC))
	// non-UTC session: the SAME instant, rewritten as that zone's wall clock.
	sh := time.FixedZone("Asia/Shanghai", 8*3600)
	require.Equal(t, "2026-01-15 18:20:30.123", normalizeISO8601Zulu("2026-01-15T10:20:30.123Z", sh))
	// nil location falls back to UTC.
	require.Equal(t, "2026-01-15 10:20:30", normalizeISO8601Zulu("2026-01-15T10:20:30Z", nil))
	// non-ISO shapes pass through untouched (data, or ordinary parse errors).
	require.Equal(t, "abc Z", normalizeISO8601Zulu("abc Z", time.UTC))
	require.Equal(t, "2026-01-15 10:20:30", normalizeISO8601Zulu("2026-01-15 10:20:30", time.UTC))
	require.Equal(t, "notTa-dateZ", normalizeISO8601Zulu("notTa-dateZ", time.UTC))
	require.Equal(t, "", normalizeISO8601Zulu("", time.UTC))
}

// TestEvalQueryTextsRejectsNonString proves a non-string candidate expression
// errors instead of silently deriving garbage.
func TestEvalQueryTextsRejectsNonString(t *testing.T) {
	proc := testutil.NewProcess(t)
	node := foreignQueryTestNode("id")
	queryCol := filePruningColumn(1, catalog.ExternalQuery)
	intLit := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_int64)},
		Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 7}}},
	}
	node.FilterList = []*plan.Expr{
		foreignQueryFn("=", int64(function.EQUAL)<<32, queryCol, intLit),
	}
	_, err := DeriveForeignQueryList(context.Background(), node, proc)
	require.ErrorContains(t, err, "must compare against a string value")
}

// TestGetFieldFromLineScopedToForeignScans: a real __mo_query DATA column in a
// generic external table reads source data; only a foreign scan synthesizes
// the query text.
func TestGetFieldFromLineScopedToForeignScans(t *testing.T) {
	line := []csvparser.Field{{Val: "data-value"}}
	generic := &ExternalParam{}
	generic.Fileparam = &ExFileparam{Filepath: "/some/file.csv"}
	got := getFieldFromLine(line, catalog.ExternalQuery, 0, generic, 0)
	require.Equal(t, "data-value", got.Val, "generic scan must read the real column")

	foreign := &ExternalParam{}
	foreign.ForeignScan = &plan.ForeignScan{Kind: "sql"}
	foreign.Fileparam = &ExFileparam{Filepath: "select 1"}
	got = getFieldFromLine(line, catalog.ExternalQuery, 0, foreign, 0)
	require.Equal(t, "select 1", got.Val, "foreign scan synthesizes the query text")

	// __mo_filepath keeps its pre-existing name-based behavior everywhere
	got = getFieldFromLine(line, catalog.ExternalFilePath, 0, generic, 0)
	require.Equal(t, "/some/file.csv", got.Val)
}
