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

package compile

import (
	"encoding/json"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/apply"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/table_function"
	"github.com/matrixorigin/matrixone/pkg/sql/jsonvalue"
	"github.com/stretchr/testify/require"
)

func TestJSONTableApplyConditionsRoundTrip(t *testing.T) {
	condition := &plan.Expr{
		Typ: plan.Type{Id: int32(types.T_bool)},
		Expr: &plan.Expr_Lit{
			Lit: &plan.Literal{Value: &plan.Literal_Bval{Bval: true}},
		},
	}
	raw, err := proto.Marshal(condition)
	require.NoError(t, err)

	param, err := json.Marshal(jsonvalue.TableSpec{
		Version:         jsonvalue.TableSpecApplyVersion,
		RootPath:        "$[*]",
		ApplyConditions: [][]byte{raw},
	})
	require.NoError(t, err)

	conditions, err := decodeJSONTableApplyConditions(param, 0)
	require.NoError(t, err)
	require.Len(t, conditions, 1)
	require.True(t, proto.Equal(condition, conditions[0]))
}

func TestJSONTableApplyConditionsRejectsUnknownVersion(t *testing.T) {
	param, err := json.Marshal(jsonvalue.TableSpec{
		Version:         jsonvalue.TableSpecApplyVersion + 1,
		ApplyConditions: [][]byte{{1}},
	})
	require.NoError(t, err)

	_, err = decodeJSONTableApplyConditions(param, 0)
	require.Error(t, err)
}

func TestJSONTableApplyConditionsValidateInputs(t *testing.T) {
	boolType := plan.Type{Id: int32(types.T_bool)}
	col := func(rel, pos int32) *plan.Expr {
		return &plan.Expr{Typ: boolType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: pos}}}
	}
	nested := func(arg *plan.Expr) *plan.Expr {
		return &plan.Expr{Typ: boolType, Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{ObjName: "not"}, Args: []*plan.Expr{arg}}}}
	}
	for _, tc := range []struct {
		name    string
		expr    *plan.Expr
		wantErr string
	}{
		{"last left column", col(0, 2), ""},
		{"last right column", col(1, 0), ""},
		{"integer predicate", &plan.Expr{Typ: plan.Type{Id: int32(types.T_int64)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_I64Val{I64Val: 1}}}}, "must be boolean"},
		{"unknown relation", col(2, 0), "column outside input"},
		{"negative relation", col(-1, 0), "column outside input"},
		{"negative column", col(1, -1), "column outside input"},
		{"nested left overflow", nested(col(0, 3)), "column outside input"},
		{"nested right overflow", nested(col(1, 1)), "column outside input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := tc.expr.Marshal()
			require.NoError(t, err)
			param, err := json.Marshal(jsonvalue.TableSpec{Version: jsonvalue.TableSpecApplyVersion, ApplyLeftWidth: 3, ApplyConditions: [][]byte{raw}})
			require.NoError(t, err)
			got, err := decodeJSONTableApplyConditions(param, 1)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.True(t, proto.Equal(tc.expr, got[0]))
		})
	}
}

func TestJSONTableApplyInstructionRoundTrip(t *testing.T) {
	// The filter uses a left column omitted from the output projection.
	condition := &plan.Expr{Typ: plan.Type{Id: int32(types.T_bool)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: 0, ColPos: 2}}}
	raw, err := condition.Marshal()
	require.NoError(t, err)
	param, err := json.Marshal(jsonvalue.TableSpec{Version: jsonvalue.TableSpecApplyVersion, ApplyLeftWidth: 3, ApplyConditions: [][]byte{raw}})
	require.NoError(t, err)
	arg := apply.NewArgument()
	defer arg.Release()
	arg.ApplyType = apply.OUTER
	arg.Conditions = []*plan.Expr{condition}
	arg.TableFunction = table_function.NewArgument()
	arg.TableFunction.FuncName = "json_table"
	arg.TableFunction.Params = param
	_, instruction, err := convertToPipelineInstruction(arg, nil, nil, 0)
	require.NoError(t, err)
	wire, err := instruction.Marshal()
	require.NoError(t, err)
	var received pipeline.Instruction
	require.NoError(t, received.Unmarshal(wire))
	op, err := convertToVmOperator(&received, nil, nil)
	require.NoError(t, err)
	defer op.Release()
	got := op.(*apply.Apply).Conditions
	require.Len(t, got, 1)
	require.True(t, proto.Equal(condition, got[0]))
}

func TestJSONTableApplyConditionsRequireVersion(t *testing.T) {
	param, err := json.Marshal(jsonvalue.TableSpec{Version: jsonvalue.TableSpecVersion})
	require.NoError(t, err)
	conditions, err := decodeJSONTableApplyConditions(param, 0)
	require.NoError(t, err)
	require.Empty(t, conditions)

	param, err = json.Marshal(jsonvalue.TableSpec{
		Version: jsonvalue.TableSpecVersion, ApplyConditions: [][]byte{{1}},
	})
	require.NoError(t, err)
	_, err = decodeJSONTableApplyConditions(param, 0)
	require.ErrorContains(t, err, "require the versioned payload")
}
