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

package frontend

import (
	"context"
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestMySQLRoutineR3OutputTypes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		source types.T
		want   types.T
		value  any
	}{
		{"binary", types.T_binary, types.T_varbinary, "A\x00B"},
		{"varbinary", types.T_varbinary, types.T_varbinary, "A\x00B"},
		{"blob", types.T_blob, types.T_varbinary, "A\x00B"},
		{"decimal64", types.T_decimal64, types.T_decimal64, "1.25"},
		{"decimal128", types.T_decimal128, types.T_decimal128, "1.25"},
		{"decimal256", types.T_decimal256, types.T_decimal256, "123456789012345678901234567890123456789.25"},
		{"null_binary", types.T_varbinary, types.T_varbinary, nil},
		{"null_decimal", types.T_decimal256, types.T_decimal256, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestSession(t, gomock.NewController(t))
			defer client.Close()
			scope := &procedureExecutionScope{diagnostics: client}
			tcc := client.GetTxnCompileCtx()
			ctx := context.WithValue(t.Context(), procedureSQLModeKey{}, scope)
			tcc.execCtx = &ExecCtx{reqCtx: ctx, proc: testutil.NewProcess(t), ses: client}
			require.NoError(t, client.SetUserDefinedVar("v", "old", ""))
			param := plan.Type{Id: int32(tc.source), Width: 8}
			binary := tc.want == types.T_varbinary
			if !binary {
				param.Scale = 2
				param.Width = map[types.T]int32{types.T_decimal64: 16, types.T_decimal128: 38, types.T_decimal256: 50}[tc.source]
			}
			in := &Interpreter{
				ctx: ctx, ses: client, procedure: scope,
				varScope: &[]map[string]any{{"p": tc.value}},
				argsMap:  map[string]tree.Expr{"p": &tree.VarExpr{Name: "v"}},
				argsAttr: map[string]tree.InOutArgType{"p": tree.TYPE_INOUT},
				argsType: map[string]plan.Type{"p": param},
			}
			check := func(v *UserDefinedVar) {
				t.Helper()
				require.NotNil(t, v)
				require.Equal(t, tc.value, v.Value)
				require.Equal(t, tc.want, v.Type.Oid)
				isBin, err := tcc.ResolveVariableIsBin("v", false, false)
				require.NoError(t, err)
				require.Equal(t, binary, isBin)
				kind, err := tcc.ResolveVariablePrepareParamKind("v", false, false)
				require.NoError(t, err)
				if binary {
					require.Equal(t, vector.PrepareParamBinaryString, kind)
					require.Equal(t, uint8(types.CharsetBinary), v.Type.Charset)
				} else {
					require.Equal(t, vector.PrepareParamDecimal, kind)
					require.Equal(t, param.Width, v.Type.Width)
					require.Equal(t, param.Scale, v.Type.Scale)
				}
			}
			rollback := errors.New("outer CALL failed")
			for _, outcome := range []error{rollback, nil} {
				err := in.withProcedureOutputs(false, func() error {
					require.NoError(t, in.FlushParam())
					check(scope.output("v"))
					old, err := client.GetUserDefinedVar("v")
					require.NoError(t, err)
					require.Equal(t, "old", old.Value)
					return outcome
				})
				require.ErrorIs(t, err, outcome)
				require.Nil(t, scope.output("v"))
				v, err := client.GetUserDefinedVar("v")
				require.NoError(t, err)
				if outcome != nil {
					require.Equal(t, "old", v.Value)
					require.Equal(t, types.T_text, v.Type.Oid)
				} else {
					check(v)
				}
			}
		})
	}
}
