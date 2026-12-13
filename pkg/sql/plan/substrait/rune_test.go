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

package substrait

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func runePlanType(t *testing.T, n int32, varchar bool) planpb.Type {
	typ, ok := types.NewRuneType(n, varchar, types.CharsetUTF8)
	require.True(t, ok)
	return planpb.Type{Id: int32(typ.Oid), Width: typ.Width, Scale: typ.Scale, Charset: uint32(typ.Charset)}
}

func boundCall(t *testing.T, name string, out planpb.Type, args ...*planpb.Expr) *planpb.Expr {
	argTypes := make([]types.Type, len(args))
	for i, arg := range args {
		argTypes[i] = types.New(types.T(arg.Typ.Id), arg.Typ.Width, arg.Typ.Scale)
	}
	bound, err := function.GetFunctionByName(t.Context(), name, argTypes)
	require.NoError(t, err)
	ref := &planpb.ObjectRef{ObjName: name, Obj: bound.GetEncodedOverloadID()}
	if name != "cast" {
		out.NotNullable = function.DeduceNotNullable(ref.Obj, args)
	}
	return &planpb.Expr{Typ: out, Expr: &planpb.Expr_F{F: &planpb.Function{Func: ref, Args: args}}}
}

func runeCast(t *testing.T, source *planpb.Expr, target planpb.Type) *planpb.Expr {
	return boundCall(t, "cast", target, source, &planpb.Expr{Typ: target, Expr: &planpb.Expr_T{T: &planpb.TargetType{}}})
}

func textLiteral(s string) *planpb.Expr {
	return &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar), Width: int32(len(s)), NotNullable: true},
		Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Sval{Sval: s}}}}
}

func typedCol(typ planpb.Type, pos int32) *planpb.Expr {
	return &planpb.Expr{Typ: typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: pos}}}
}

// RuneX columns travel as the text of the CHAR(N) / VARCHAR(N) they stand
// for: the read binding and the plan see that type, a cast literal is packed
// as MO packs it, and the MO result contract keeps the RuneX types.
func TestEmbeddedRuneColumnsTravelAsText(t *testing.T) {
	flag := runePlanType(t, 1, false) // CHAR(1)
	pair := runePlanType(t, 2, true)  // VARCHAR(2)
	flag.NotNullable = true
	scan := &planpb.Node{
		NodeId: 0, NodeType: planpb.Node_TABLE_SCAN,
		ObjRef: &planpb.ObjectRef{DbName: "db", ObjName: "t", Obj: 42},
		TableDef: &planpb.TableDef{DbId: 7, TblId: 42, DbName: "db", Name: "t", TableType: "r", Cols: []*planpb.ColDef{
			{Name: "f", ColId: 11, Seqnum: 1, Typ: flag},
			{Name: "p", ColId: 22, Seqnum: 2, Typ: pair},
		}},
		ProjectList: []*planpb.Expr{typedCol(flag, 0), typedCol(pair, 1)},
	}
	// A CHAR literal drops its trailing spaces when packed, as the cast does.
	equal := boundCall(t, "=", boolType(), typedCol(flag, 0), runeCast(t, textLiteral("R "), flag))
	filter := &planpb.Node{NodeId: 1, NodeType: planpb.Node_FILTER, Children: []int32{0}, FilterList: []*planpb.Expr{equal}}
	query := &planpb.Query{StmtType: planpb.Query_SELECT, Steps: []int32{1}, Headings: []string{"f", "p"}, Nodes: []*planpb.Node{scan, filter}}

	candidate, err := ExportEmbeddedMO(query, NewEmbeddedExportProfile(31))
	require.NoError(t, err)
	require.Equal(t, []planpb.Type{flag, pair}, candidate.OutputTypes(), "the MO result contract keeps RuneX")
	reads, err := candidate.EmbeddedMOReads()
	require.NoError(t, err)
	require.Len(t, reads, 1)
	char1 := planpb.Type{Id: int32(types.T_char), Width: 1, NotNullable: true, Charset: flag.Charset}
	varchar2 := planpb.Type{Id: int32(types.T_varchar), Width: 2, Charset: pair.Charset}
	require.Equal(t, char1, reads[0].Columns[0].Type)
	require.Equal(t, varchar2, reads[0].Columns[1].Type)
	require.Equal(t, char1, SiriusType(flag))
	require.Equal(t, varchar2, SiriusType(pair))
	require.Equal(t, i64Type(), SiriusType(i64Type()))

	plan := embeddedPlan(t, mustBuildEmbedded(t, candidate))
	rel := plan.Relations[0].GetRoot().Input.GetFilter()
	require.NotNil(t, rel)
	read := rel.Input.GetRead()
	require.Equal(t, int32(1), read.BaseSchema.Struct.Types[0].GetVarchar().GetLength())
	require.Equal(t, int32(2), read.BaseSchema.Struct.Types[1].GetVarchar().GetLength())
	comparison := rel.Condition.GetScalarFunction()
	require.Equal(t, "equal", scalarFunctionName(plan, comparison.FunctionReference))
	require.Equal(t, "R", comparison.Arguments[1].GetValue().GetLiteral().GetVarChar().GetValue())
}

func mustBuildEmbedded(t *testing.T, candidate *Candidate) []byte {
	wire, err := candidate.BuildEmbedded(testReadBindings(candidate))
	require.NoError(t, err)
	return wire
}

// A cast to a RuneX exports only where its text is known: a text literal the
// type holds, or a RuneX of the same kind widened.
func TestRuneCastExport(t *testing.T) {
	char1, char2 := runePlanType(t, 1, false), runePlanType(t, 2, false)
	varchar2 := runePlanType(t, 2, true)
	null := &planpb.Expr{Typ: planpb.Type{Id: int32(types.T_varchar), Width: 1}, Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Isnull: true}}}
	for _, tc := range []struct {
		name    string
		cast    *planpb.Expr
		literal string // the exported text literal, or "" for a field
		null    bool
		err     bool
	}{
		{name: "varchar literal keeps spaces", cast: runeCast(t, textLiteral("a "), varchar2), literal: "a "},
		{name: "char literal drops spaces", cast: runeCast(t, textLiteral("a  "), char1), literal: "a"},
		{name: "NULL literal", cast: runeCast(t, null, char1), null: true},
		{name: "widening keeps the text", cast: runeCast(t, typedCol(char1, 0), char2)},
		{name: "literal too long", cast: runeCast(t, textLiteral("ab"), char1), err: true},
		{name: "text column", cast: runeCast(t, typedCol(planpb.Type{Id: int32(types.T_varchar), Width: 1}, 0), char1), err: true},
		{name: "kind changes", cast: runeCast(t, typedCol(char1, 0), varchar2), err: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := exporter{profile: NewEmbeddedExportProfile(31)}
			wire, err := e.expr(tc.cast, []int{1})
			if tc.err {
				require.True(t, IsNotEligible(err), "%v", err)
				return
			}
			require.NoError(t, err)
			switch {
			case tc.null:
				require.NotNil(t, wire.GetLiteral().GetNull().GetVarchar())
			case tc.literal != "":
				require.Equal(t, tc.literal, wire.GetLiteral().GetVarChar().GetValue())
			default:
				require.NotNil(t, wire.GetSelection(), "a widened RuneX is its field")
			}
		})
	}
}
