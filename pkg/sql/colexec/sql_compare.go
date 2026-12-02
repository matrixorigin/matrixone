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

package colexec

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// OrderFlags resolves the direction and NULL placement of an ORDER BY key.
// NULLs lead an ascending key and trail a descending one unless the flag says
// otherwise; NULLS FIRST wins over NULLS LAST.
func OrderFlags(flag plan.OrderBySpec_OrderByFlag) (desc, nullsLast bool) {
	desc = flag&plan.OrderBySpec_DESC != 0
	nullsLast = flag&plan.OrderBySpec_NULLS_FIRST == 0 &&
		(flag&plan.OrderBySpec_NULLS_LAST != 0 || desc)
	return desc, nullsLast
}

// NewSQLCompares returns the ORDER BY order of specs (see
// vector.NewSQLCompare).
func NewSQLCompares(specs []*plan.OrderBySpec) (vector.SQLCompares, error) {
	return newSQLCompares(specs, vector.NewSQLCompare)
}

// NewSQLIdentityCompares returns the PARTITION BY order of specs (see
// vector.NewSQLIdentityCompare).
func NewSQLIdentityCompares(specs []*plan.OrderBySpec) (vector.SQLCompares, error) {
	return newSQLCompares(specs, vector.NewSQLIdentityCompare)
}

func newSQLCompares(
	specs []*plan.OrderBySpec,
	newCompare func(typ types.Type, desc, nullsLast bool) (vector.SQLCompare, error),
) (vector.SQLCompares, error) {
	compares := make(vector.SQLCompares, len(specs))
	for i, spec := range specs {
		desc, nullsLast := OrderFlags(spec.Flag)
		var err error
		compares[i], err = newCompare(types.MustTypeFromPlan(spec.Expr.Typ), desc, nullsLast)
		if err != nil {
			return nil, err
		}
	}
	return compares, nil
}
