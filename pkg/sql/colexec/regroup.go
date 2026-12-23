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
	"slices"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// maxRegroupRowBytes bounds a full batch of regrouped rows to 16 MiB.
const maxRegroupRowBytes = 2048

// CanRegroupRows reports whether the expressions give each row the same value
// and the same diagnostics whatever batch it comes in.
func CanRegroupRows(exprs []*plan.Expr) bool {
	return !slices.ContainsFunc(exprs, func(expr *plan.Expr) bool { return !RepeatableExpression(expr) })
}

// NarrowRows reports whether rows of these types are so small by their declared
// width that a full batch of them needs little memory. TEXT and the like have no
// such width.
func NarrowRows(typs []types.Type) bool {
	size := 0
	for _, typ := range typs {
		size += typ.TypeSize()
		switch {
		case !typ.IsVarlen():
		case typ.Oid == types.T_char || typ.Oid == types.T_varchar:
			if typ.Width <= 0 || typ.Width > maxRegroupRowBytes {
				return false
			}
			size += 4 * int(typ.Width) // bytes of a character
		default:
			return false
		}
	}
	return size <= maxRegroupRowBytes
}
