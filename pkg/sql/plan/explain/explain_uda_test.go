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

package explain

import (
	"bytes"
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

// A user-defined aggregate shows its own name, not the aggregate running it.
func TestExplainUdaName(t *testing.T) {
	def, err := (&plan.UdaDefinition{Name: "db1.my_sum"}).Marshal()
	require.NoError(t, err)
	call := func(definition []byte) string {
		f := &plan.Function{
			Func: &plan.ObjectRef{Obj: function.EncodeOverloadID(function.UDA, 0), ObjName: function.UdaFunctionName},
			Args: []*plan.Expr{{
				Typ:  plan.Type{Id: int32(types.T_int64)},
				Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: "t.a"}},
			}},
			AggConfig: &plan.AggregateConfig{Kind: &plan.AggregateConfig_Uda{Uda: &plan.UdaConfig{Definition: definition}}},
		}
		var buf bytes.Buffer
		require.NoError(t, funcExprExplain(context.Background(), f, &plan.Type{Id: int32(types.T_int64)}, nil, &buf))
		return buf.String()
	}
	require.Equal(t, "db1.my_sum(t.a)", call(def))
	// A definition that does not decode shows the running aggregate.
	require.Equal(t, "__mo_uda(t.a)", call([]byte{0xff}))
}
