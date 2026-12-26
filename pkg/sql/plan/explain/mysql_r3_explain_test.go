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

package explain

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestMySQLRoutineR3ExplainVariables(t *testing.T) {
	for _, tc := range []struct {
		ref  *plan.VarRef
		want string
	}{
		{&plan.VarRef{Name: plan2.ProcedureUserVariablePrefix + "sink"}, "@sink"},
		{&plan.VarRef{Name: "local_var"}, "@local_var"},
		{&plan.VarRef{Name: "autocommit", System: true}, "@@session.autocommit"},
		{&plan.VarRef{Name: "autocommit", System: true, Global: true}, "@@global.autocommit"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			expr := &plan.Expr{Expr: &plan.Expr_V{V: tc.ref}}
			var out bytes.Buffer
			require.NoError(t, describeExpr(t.Context(), expr, NewExplainDefaultOptions(), &out))
			require.Equal(t, tc.want, out.String())
		})
	}
}
