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
	"context"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	spb "github.com/substrait-io/substrait-protobuf/go/substraitpb"
)

// The planner finishes AVG(x) as _avg_from_sum(SUM(x), count, NULL of x's
// type) when its aggregate already counts x. For a decimal or BIGINT x, MO
// finishes AVG with decAvg: SUM's exact sum divided by the count, rounded once
// to AVG's result type. Sirius's exact AVG finishes the same way: it divides
// its sum state by the count straight into the result type. Its scalar
// mo_decimal_divide runs that division into the declared result type, so the
// export sends _avg_from_sum as
//
//	mo_decimal_divide(sum, mo_decimal_cast(count AS DECIMAL128(19,0)))
//
// typed as AVG's result. The planner splits no other AVG; without the exact
// decimal profile the export declines the call.

// avgCountType holds every BIGINT count, as the exact cast requires.
var avgCountType = planpb.Type{Id: int32(types.T_decimal128), Width: 19}

func isSplitAvg(f *planpb.Function) bool {
	if f.Func == nil {
		return false
	}
	id, _ := function.DecodeOverloadID(f.Func.Obj)
	return id == function.AVG_FROM_SUM
}

// lowersSplitAvg reports whether the export sends the _avg_from_sum call f,
// with result type out, as a division.
func lowersSplitAvg(profile EmbeddedExportProfile, f *planpb.Function, out *planpb.Type) bool {
	if !profile.exactDecimalV1 || len(f.Args) != 3 || f.Args[0] == nil || f.Args[1] == nil || f.Args[2] == nil {
		return false
	}
	arg, sum, count := &f.Args[2].Typ, &f.Args[0].Typ, &f.Args[1].Typ
	if exactDecimalBits(arg) == 0 && types.T(arg.Id) != types.T_int64 {
		// Narrower integers and floats finish AVG another way.
		return false
	}
	// The exact division's domain: a result at least as wide as both operands.
	return types.T(count.Id) == types.T_int64 && exactDecimalBits(sum) >= 128 &&
		exactDecimalBits(out) >= exactDecimalBits(sum) && out.Width <= 65 && out.Scale <= function.MaxDecimalDivisionScale
}

// avgFromSumExpr exports x, an _avg_from_sum call that lowersSplitAvg
// accepts, as the exact division of its sum by its count.
func (e *exporter) avgFromSumExpr(x *planpb.Expr, f *planpb.Function, inputs []int) (*spb.Expression, error) {
	sum, count := f.Args[0], f.Args[1]
	countType := avgCountType
	countType.NotNullable = count.Typ.NotNullable
	castRef, err := functionRef("cast", count.Typ, countType)
	if err != nil {
		return nil, err
	}
	cast := &planpb.Expr{Typ: countType, Expr: &planpb.Expr_F{F: &planpb.Function{Func: castRef, Args: []*planpb.Expr{
		count, {Typ: countType, Expr: &planpb.Expr_T{T: &planpb.TargetType{}}},
	}}}}
	divRef, err := functionRef("/", sum.Typ, countType)
	if err != nil {
		return nil, err
	}
	// The division keeps the call's nullable type: MO's division is never
	// NOT NULL, since it is NULL for a zero divisor.
	return e.exactScalarExpr(&planpb.Expr{Typ: x.Typ}, &planpb.Function{Func: divRef, Args: []*planpb.Expr{sum, cast}}, inputs)
}

// splitAvgNotNullable reports whether the _avg_from_sum call f is never
// NULL: when its sum and count are not, as for the AVG it replaced. The
// planner types the call nullable everywhere, but the functions over it in a
// filter or sort key were bound to that AVG's type; semanticNotNullable
// checks them against this.
func splitAvgNotNullable(f *planpb.Function) bool {
	return len(f.Args) == 3 && f.Args[0] != nil && f.Args[1] != nil &&
		f.Args[0].Typ.NotNullable && f.Args[1].Typ.NotNullable
}

func functionRef(name string, args ...planpb.Type) (*planpb.ObjectRef, error) {
	inputs := make([]types.Type, len(args))
	for i, arg := range args {
		inputs[i] = types.New(types.T(arg.Id), arg.Width, arg.Scale)
	}
	resolved, err := function.GetFunctionByName(context.Background(), name, inputs)
	if err != nil {
		return nil, err
	}
	return &planpb.ObjectRef{Obj: resolved.GetEncodedOverloadID(), ObjName: name}, nil
}
