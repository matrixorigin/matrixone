// Copyright 2022 Matrix Origin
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

package readutil

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// ReplayInt32Equal is an execution-local necessary condition, never a
// uniqueness proof. The scan still owns the entire SQL residual.
type ReplayInt32Equal struct {
	Seq   uint16
	Name  string
	Value int32
}

type replayFilterSource interface {
	HasReplayRows() bool
	SetReplayPredicate(ReplayInt32Equal)
}

func replayInt32(t plan.Type) bool {
	return t.Id == int32(types.T_int32) && (t.Scale == -1 || t.Scale == 0) &&
		t.Charset == 0 && !t.PadSpace && t.NumericAttributes == 0 && t.CollationVersion == 0 &&
		!t.CollationMergeConflict && !t.CollationCoercibilitySet
}

func bindReplayInt32(expr *plan.Expr, def *plan.TableDef) (ReplayInt32Equal, bool) {
	var pred ReplayInt32Equal
	f := expr.GetF()
	if f == nil || f.Func == nil || f.Func.ObjName != "=" || len(f.Args) != 2 || expr.GetCandidateFilter() ||
		expr.Typ.Id != int32(types.T_bool) {
		return pred, false
	}
	fid, overload := function.DecodeOverloadID(f.Func.Obj)
	if fid != function.EQUAL || overload != 0 {
		return pred, false
	}
	col, val := f.Args[0], f.Args[1]
	if val.GetCol() != nil {
		col, val = val, col
	}
	c := candidateColumnDefinition(col, def)
	if c == nil || c.Hidden || c.Primary || c.Name == "" || c.Seqnum >= objectio.SEQNUM_UPPER ||
		val == nil || !replayInt32(c.Typ) || !replayInt32(col.Typ) || !replayInt32(val.Typ) {
		return pred, false
	}
	name := col.GetCol().Name
	if name != c.Name && name != def.Name+"."+c.Name {
		return pred, false
	}
	// Prepared parameters are scalar folds. A NULL has no value bytes.
	if fold := val.GetFold(); fold != nil && fold.IsConst && len(fold.Data) == 4 {
		pred.Value = types.DecodeInt32(fold.Data)
	} else if lit := val.GetLit(); lit != nil && !lit.Isnull {
		v, ok := lit.Value.(*plan.Literal_I32Val)
		if !ok {
			return pred, false
		}
		pred.Value = v.I32Val
	} else {
		return pred, false
	}
	pred.Seq = uint16(c.Seqnum)
	pred.Name = c.Name
	return pred, true
}
