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
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

func hasFloatPart(t *plan.TableDef, parts []string) bool {
	for _, name := range parts {
		if pos, ok := t.Name2ColIndex[catalog.ResolveAlias(name)]; ok && types.T(t.Cols[pos].Typ.Id).IsFloat() {
			return true
		}
	}
	return false
}

// constraintKey is for admission only. Stored keys and lookups of a specific
// existing row must still distinguish both encodings in pre-upgrade tables.
func constraintKey(t *plan.TableDef, parts []string, e *plan.Expr) *plan.Expr {
	return foldConstraintKey(e, len(parts) > 1 && hasFloatPart(t, parts))
}

// LOAD normally relies on physical storage deduplication. That cannot see
// two distinct encodings of a SQL-equal floating key.
func hasFloatingConstraint(t *plan.TableDef) bool {
	if t.Pkey != nil && hasFloatPart(t, t.Pkey.Names) {
		return true
	}
	for _, idx := range t.Indexes {
		if idx.Unique && hasFloatPart(t, idx.Parts) {
			return true
		}
	}
	return false
}

func foldConstraintKey(e *plan.Expr, packed bool) *plan.Expr {
	var overload int32
	switch types.T(e.Typ.Id) {
	case types.T_float32:
	case types.T_float64:
		overload = 1
	case types.T_varchar, types.T_varbinary:
		if !packed {
			return e
		}
		overload = 2
		if types.T(e.Typ.Id) == types.T_varbinary {
			overload = 3
		}
	default:
		return e
	}
	ref := &plan.ObjectRef{Obj: function.EncodeOverloadID(function.CONSTRAINT_KEY, overload), ObjName: "_constraint_key"}
	return &plan.Expr{Typ: e.Typ, Expr: &plan.Expr_F{F: &plan.Function{
		Func: ref, Args: []*plan.Expr{e},
	}}}
}

// REPLACE exclusions and row locks refer to slots, not expressions. Keep the
// physical slot intact for delete/insert and add a comparison slot only for
// packed floating keys. Scalar locks fold zeros in their typed row encoder.
func constraintPos(t *plan.TableDef, parts []string, projs *[]*plan.Expr, pos int32) int32 {
	if len(parts) < 2 {
		return pos
	}
	e := (*projs)[pos]
	key := constraintKey(t, parts, e)
	if key == e {
		return pos
	}
	pos = int32(len(*projs))
	*projs = append(*projs, DeepCopyExpr(key))
	return pos
}
