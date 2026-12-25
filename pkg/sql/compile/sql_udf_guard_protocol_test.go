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
	"context"
	"fmt"
	"testing"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestSQLUDFGuardedLiteralProtocol(t *testing.T) {
	ctx := context.Background()
	proc := testutil.NewProcess(t)
	body := plan2.MakePlan2StringConstExprWithType("1")
	body.GetLit().IsBin = true
	body.GetLit().LiteralForm = planpb.StringLiteralForm_STRING_LITERAL_HEX
	condition := &planpb.Expr{Typ: types.T_bool.ToType().PlanType(), Expr: &planpb.Expr_Lit{Lit: &planpb.Literal{Value: &planpb.Literal_Bval{Bval: true}}}}
	guard, err := plan2.BindFuncExprImplByPlanExpr(ctx, "case", []*planpb.Expr{condition, body})
	require.NoError(t, err)
	ordinary, err := planpb.RequiredRemoteExpressionFeatures(guard)
	require.NoError(t, err)
	require.False(t, ordinary.GuardedLiteralCase)
	guard.GetF().Func.Obj = function.EncodeOverloadID(function.CASE, planpb.GuardedLiteralCaseOverload)
	data, err := guard.Marshal()
	require.NoError(t, err)
	var decoded planpb.Expr
	require.NoError(t, decoded.Unmarshal(data))
	features, err := planpb.RequiredRemoteExpressionFeatures(&decoded)
	require.NoError(t, err)
	require.True(t, features.GuardedLiteralCase)
	floor, err := plan2.RequiredPersistedExpressionProtocolVersion(&decoded)
	require.NoError(t, err)
	require.Equal(t, defines.MORPCVersion135, floor)
	for _, version := range []int64{defines.MORPCVersion134, defines.MORPCVersion135} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			restoreRuntimeVariableForTest(t, proc.GetService(), moruntime.MOProtocolVersion, version)
			err := validateRemoteExpressionFeatures(proc, features)
			if version == defines.MORPCVersion134 {
				require.ErrorContains(t, err, "protocol version 135")
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, validateRemoteExpressionFeatures(proc, ordinary))
		})
	}
}
