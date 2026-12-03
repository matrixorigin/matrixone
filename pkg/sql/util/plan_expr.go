// Copyright 2022 Matrix Origin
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

package util

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

type FormatOption struct {
	ExpandVec       bool
	ExpandVecMaxLen int

	// <=0 means no limit
	MaxDepth int
}

func FormatExprs(exprs []*plan.Expr, option FormatOption) string {
	var w bytes.Buffer
	for _, expr := range exprs {
		w.WriteString(FormatExpr(expr, option))
		w.WriteByte('\n')
	}
	return w.String()
}

func FormatExpr(expr *plan.Expr, option FormatOption) string {
	var w bytes.Buffer
	doFormatExpr(expr, &w, 0, option)
	return w.String()
}

func doFormatExpr(expr *plan.Expr, out *bytes.Buffer, depth int, option FormatOption) {
	out.WriteByte('\n')
	prefix := strings.Repeat("\t", depth)
	if depth >= option.MaxDepth && option.MaxDepth > 0 {
		out.WriteString(fmt.Sprintf("%s...", prefix))
		return
	}
	switch t := expr.Expr.(type) {
	case *plan.Expr_Col:
		out.WriteString(fmt.Sprintf("%sExpr_Col(%s.%d)", prefix, t.Col.Name, t.Col.ColPos))
	case *plan.Expr_Lit:
		out.WriteString(fmt.Sprintf("%sExpr_C(%s)", prefix, t.Lit.String()))
	case *plan.Expr_F:
		out.WriteString(fmt.Sprintf("%sExpr_F(\n%s\tFunc[\"%s\"](nargs=%d)", prefix, prefix, t.F.Func.ObjName, len(t.F.Args)))
		for _, arg := range t.F.Args {
			doFormatExpr(arg, out, depth+1, option)
		}
		out.WriteString(fmt.Sprintf("\n%s)", prefix))
	case *plan.Expr_P:
		out.WriteString(fmt.Sprintf("%sExpr_P(%d)", prefix, t.P.Pos))
	case *plan.Expr_T:
		out.WriteString(fmt.Sprintf("%sExpr_T(%s)", prefix, t.T.String()))
	case *plan.Expr_Vec:
		if option.ExpandVec {
			expandVecMaxLen := option.ExpandVecMaxLen
			if expandVecMaxLen <= 0 {
				expandVecMaxLen = 1
			}
			var (
				vecStr string
				vec    vector.Vector
			)
			if err := vec.UnmarshalBinary(t.Vec.Data); err != nil {
				vecStr = fmt.Sprintf("error: %s", err.Error())
			} else {
				vecStr = vector.MoVectorToString(&vec, expandVecMaxLen)
			}
			out.WriteString(fmt.Sprintf("%sExpr_Vec(%s)", prefix, vecStr))
		} else {
			out.WriteString(fmt.Sprintf("%sExpr_Vec(len=%d)", prefix, t.Vec.Len))
		}
	case *plan.Expr_Fold:
		out.WriteString(fmt.Sprintf("%sExpr_Fold(id=%d)", prefix, t.Fold.Id))
	case *plan.Expr_List:
		out.WriteString(fmt.Sprintf("%sExpr_List(len=%d)", prefix, len(t.List.List)))
		for _, arg := range t.List.List {
			doFormatExpr(arg, out, depth+1, option)
		}
	default:
		out.WriteString(fmt.Sprintf("%sExpr_Unknown(%s)", prefix, expr.String()))
	}
}

func MakeInExpr(ctx context.Context, left *plan.Expr, length int32, data []byte, matchPrefix bool) *plan.Expr {
	rightArg := &plan.Expr{
		Typ: left.Typ,
		Expr: &plan.Expr_Vec{
			Vec: &plan.LiteralVec{
				Len:  length,
				Data: data,
			},
		},
	}

	funcID := function.InFunctionEncodedID
	funcName := function.InFunctionName
	if matchPrefix {
		funcID = function.PrefixInFunctionEncodedID
		funcName = function.PrefixInFunctionName
	}
	args := []types.Type{types.MustTypeFromPlan(left.Typ), types.MustTypeFromPlan(rightArg.Typ)}
	fGet, err := function.GetFunctionByName(ctx, funcName, args)
	if err == nil {
		funcID = fGet.GetEncodedOverloadID()
	}
	inExpr := &plan.Expr{
		Typ: plan.Type{
			Id:          int32(types.T_bool),
			NotNullable: left.Typ.NotNullable,
		},
		Expr: &plan.Expr_F{
			F: &plan.Function{
				Func: &plan.ObjectRef{
					Obj:     funcID,
					ObjName: funcName,
				},
				Args: []*plan.Expr{
					left,
					rightArg,
				},
			},
		},
	}
	return inExpr
}
