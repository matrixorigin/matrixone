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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestMySQLRoutineR7CompileRetry(t *testing.T) {
	ses, prepared, cw, execCtx := newPreparedExecuteEnvForSQL(t, 113, "select ?, ?")
	defer prepared.Close()
	execCtx.prepareStmt, execCtx.cw = prepared, cw
	cw.hasPreparedSchedulingSQLMode = true
	prepared.setParamDomains = map[int]plan2.SetParameterDomain{
		2: {Members: ",a", Collation: types.EnumCollationUTF8Bin},
	}
	ctx := execCtx.reqCtx
	prepared.parameters = &tree.ParameterRange{First: 1, Count: 1}
	_, err := buildCurrentPlanForCompileRetry(ctx, ses, prepared.PrepareStmt, false)
	require.ErrorContains(t, err, "parameter marker does not belong to the prepared statement")
	require.Same(t, ctx, ses.GetTxnCompileCtx().GetContext())

	prepared.parameters = &tree.ParameterRange{First: 1, Count: 2}
	t.Run("request_context_fallback", func(t *testing.T) {
		compiler := ses.GetTxnCompileCtx()
		compiler.SetContext(nil)
		defer compiler.SetContext(ctx)
		_, err := buildPlanForCompileRetry(ctx, ses, compiler, prepared.PrepareStmt, false, prepared)
		require.NoError(t, err)
		require.Nil(t, compiler.GetContext())
	})
	retry, err := buildCurrentPlanForCompileRetry(ctx, ses, prepared.PrepareStmt, false)
	require.NoError(t, err)
	require.Same(t, ctx, ses.GetTxnCompileCtx().GetContext())

	// Identical parameter bytes, but only the second marker denotes SET bitmap 1.
	params := vector.NewVec(types.T_text.ToType())
	defer params.Free(cw.proc.Mp())
	for range 2 {
		require.NoError(t, vector.AppendBytes(params, []byte("1"), false, cw.proc.Mp()))
	}
	cw.proc.SetPrepareParams(params)
	defer cw.proc.SetPrepareParams(nil)
	query := retry.GetQuery()
	root := query.Nodes[query.Steps[len(query.Steps)-1]]
	require.Len(t, root.ProjectList, 2)
	for i, want := range []string{"1", ""} {
		result, free, err := colexec.GetReadonlyResultFromNoColumnExpression(cw.proc, root.ProjectList[i])
		require.NoError(t, err)
		defer free()
		require.False(t, result.IsNull(0))
		require.Equal(t, want, result.GetStringAt(0))
	}
}
