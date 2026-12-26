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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineR7AccountMarkers(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnv(t, 114)
	defer prepared.Close()
	defer cw.proc.SetPrepareParams(nil)
	assign := func(value any) {
		ses.mu.Lock()
		defer ses.mu.Unlock()
		ses.userDefinedVars["s"] = &UserDefinedVar{Value: value, Type: types.T_uint64.ToType(), SetMembers: ",a"}
	}
	assign(uint64(3))
	execute := &plan.Execute{Args: []*plan.Expr{{
		Typ:  plan.Type{Id: int32(types.T_uint64), Enumvalues: ",a"},
		Expr: &plan.Expr_V{V: &plan.VarRef{Name: "s"}},
	}}}

	// Account handlers consume strings directly. Only bind the arguments here.
	for _, tc := range []struct {
		name string
		stmt tree.Statement
		want string
	}{
		{"create", &tree.CreateAccount{}, "a"},
		{"alter", &tree.AlterAccount{}, "a"},
		{"drop", &tree.DropAccount{}, "a"},
		{"select", &tree.Select{}, "3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ps := &PrepareStmt{PrepareStmt: tc.stmt}
			ps.setParamDomains = executeSetDomains(ps, execute)
			require.NoError(t, bindExecutePreparedParams(execCtx.reqCtx, cw, ps, execute, 1))
			binder := strParamBinder{ctx: execCtx.reqCtx, params: cw.proc.GetPrepareParams()}
			got := binder.bind(&tree.ParamExpr{Offset: 1})
			require.NoError(t, binder.err)
			require.Equal(t, tc.want, got)
		})
	}
	t.Run("null", func(t *testing.T) {
		assign(nil)
		ps := &PrepareStmt{PrepareStmt: &tree.DropAccount{}}
		require.NoError(t, bindExecutePreparedParams(execCtx.reqCtx, cw, ps, execute, 1))
		require.True(t, cw.proc.GetPrepareParams().IsNull(0))
	})
	t.Run("mismatched_type", func(t *testing.T) {
		// A stale domain must never turn an ordinary value into an account name.
		assign("3")
		ps := &PrepareStmt{PrepareStmt: &tree.DropAccount{}}
		require.ErrorContains(t, bindExecutePreparedParams(execCtx.reqCtx, cw, ps, execute, 1), "invalid SET bitmap")
	})
	t.Run("invalid_bitmap", func(t *testing.T) {
		assign(uint64(4))
		ps := &PrepareStmt{PrepareStmt: &tree.DropAccount{}}
		require.ErrorContains(t, bindExecutePreparedParams(execCtx.reqCtx, cw, ps, execute, 1), "overflow set boundary")
	})
}
