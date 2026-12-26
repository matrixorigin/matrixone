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
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineR3StarlarkTransaction(t *testing.T) {
	commitErr := errors.New("injected Starlark commit failure")
	for _, tc := range []struct {
		name      string
		body      string
		commitErr error
		wantEnd   []string
		wantValue int64
	}{
		{"success", "out_v = 9", nil, []string{"commit;"}, 9},
		{"commit_failure", "out_v = 9", commitErr, []string{"commit;", "rollback;"}, 5},
		{"conversion_failure", "out_v = 9\nout_bad = {}", nil, []string{"rollback;"}, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestSession(t, gomock.NewController(t))
			defer client.Close()
			require.NoError(t, client.SetUserDefinedVar("n", int64(5), ""))
			exec := &backgroundExecTest{}
			exec.init()
			exec.sql2err["commit;"] = tc.commitErr
			outer := &Interpreter{
				ctx: t.Context(), ses: client, bh: exec,
				procedure: &procedureExecutionScope{diagnostics: client},
				argsOrder: []string{"v", "bad"},
				argsMap: map[string]tree.Expr{
					"v":   tree.NewVarExpr("n", false, false, nil),
					"bad": tree.NewVarExpr("other", false, false, nil),
				},
				argsAttr:    map[string]tree.InOutArgType{"v": tree.TYPE_OUT, "bad": tree.TYPE_OUT},
				outParamMap: make(map[string]any),
			}
			err := outer.ExecuteStarlark(tc.body, "db", false)
			switch {
			case tc.commitErr != nil:
				require.ErrorIs(t, err, tc.commitErr)
			case tc.wantEnd[0] == "rollback;":
				require.ErrorContains(t, err, "not a supported starlark type")
			default:
				require.NoError(t, err)
			}
			require.Equal(t, append([]string{"begin;"}, tc.wantEnd...), exec.executedSQLs[1:])
			require.Nil(t, outer.procedure.outputs)
			value, err := client.GetUserDefinedVar("n")
			require.NoError(t, err)
			require.Equal(t, tc.wantValue, value.Value)
		})
	}
}

func TestMySQLRoutineR3StarlarkConfigLookup(t *testing.T) {
	client := newTestSession(t, gomock.NewController(t))
	defer client.Close()
	require.NoError(t, client.SetUserDefinedVar("llm_model", "old", ""))
	scope := &procedureExecutionScope{diagnostics: client, outputs: &setVariableOverlay{
		user: map[string]*UserDefinedVar{"llm_model": {Value: "pending"}},
	}}
	si := &starlarkInterpreter{interp: &Interpreter{ctx: t.Context(), ses: client, procedure: scope}}
	require.Equal(t, "explicit", si.llmGetVar("llm_model", "explicit"))
	require.Equal(t, "pending", si.llmGetVar("LLM_MODEL", ""))
	scope.supersedeOutput("llm_model")
	require.Equal(t, "old", si.llmGetVar("llm_model", ""))
	require.Empty(t, si.llmGetVar("missing_option", ""))
}

// A Starlark caller can handle a mo.sql error and keep running. Only
// successful child CALLs contribute OUT values to the parent.
func TestMySQLRoutineR3HandledChildError(t *testing.T) {
	client := newTestSession(t, gomock.NewController(t))
	defer client.Close()
	parent := &procedureExecutionScope{diagnostics: client}
	caller := &backSession{procedure: parent}
	caller.upstream = client
	outer := &Interpreter{ctx: t.Context(), ses: client, procedure: parent}
	inner := &Interpreter{ctx: t.Context(), ses: caller, procedure: &procedureExecutionScope{diagnostics: client}}
	failure := errors.New("handled child error")
	err := outer.withProcedureOutputs(false, func() error {
		require.NoError(t, outer.assignOutput("n", int64(5)))
		require.NoError(t, outer.assignOutput("superseded", int64(6)))
		err := inner.withProcedureOutputs(true, func() error {
			require.Equal(t, int64(5), inner.procedure.output("n").Value)
			require.NoError(t, inner.assignOutput("n", int64(7)))
			require.NoError(t, inner.assignOutput("new", int64(9)))
			require.NoError(t, client.SetUserDefinedVar("superseded", int64(11), ""))
			inner.procedure.supersedeOutput("superseded")
			return failure
		})
		require.ErrorIs(t, err, failure)
		require.Nil(t, parent.output("superseded"))
		require.Equal(t, int64(5), parent.output("n").Value)
		require.Nil(t, parent.output("new"))
		return nil
	})
	require.NoError(t, err)
	value, err := client.GetUserDefinedVar("n")
	require.NoError(t, err)
	require.Equal(t, int64(5), value.Value)
	_, err = client.GetUserDefinedVar("new")
	require.Error(t, err)
}
