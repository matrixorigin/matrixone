// Copyright 2024 Matrix Origin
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

	"github.com/stretchr/testify/require"
)

func TestExecCtxWithRootSQLRestoresScopedValues(t *testing.T) {
	ses := &Session{}
	ses.SetSql("session SQL")
	execCtx := &ExecCtx{ses: ses, input: &UserInput{useParserSQLMode: true}}
	tcc := &TxnCompilerContext{execCtx: execCtx}
	wantErr := errors.New("stop")
	mode, explicit := tcc.GetRootSQLMode()
	require.True(t, explicit)
	require.Empty(t, mode)

	require.NoError(t, execCtx.withRootSQL("outer SQL", "ANSI_QUOTES", func() error {
		require.Equal(t, "outer SQL", tcc.GetRootSql())
		mode, explicit = tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Equal(t, "ANSI_QUOTES", mode)
		require.ErrorIs(t, execCtx.withRootSQL("inner SQL", "", func() error {
			require.Equal(t, "inner SQL", tcc.GetRootSql())
			mode, explicit = tcc.GetRootSQLMode()
			require.True(t, explicit)
			require.Empty(t, mode)
			return wantErr
		}), wantErr)
		require.Equal(t, "outer SQL", tcc.GetRootSql())
		mode, explicit = tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Equal(t, "ANSI_QUOTES", mode)
		return nil
	}))
	require.Equal(t, "session SQL", tcc.GetRootSql())
	mode, explicit = tcc.GetRootSQLMode()
	require.True(t, explicit)
	require.Empty(t, mode)
}

func TestExecCtxWithRootSQLRestoresAfterPanic(t *testing.T) {
	ses := &Session{}
	ses.SetSql("session SQL")
	execCtx := &ExecCtx{ses: ses}
	tcc := &TxnCompilerContext{execCtx: execCtx}

	require.PanicsWithValue(t, "boom", func() {
		_ = execCtx.withRootSQL("prepared SQL", "ANSI_QUOTES", func() error {
			require.Equal(t, "prepared SQL", tcc.GetRootSql())
			panic("boom")
		})
	})
	require.Equal(t, "session SQL", tcc.GetRootSql())
}

func TestExecCtxCloseClearsRootSQLOverride(t *testing.T) {
	rootSQL := rootSQLSource{text: "prepared SQL", mode: "ANSI_QUOTES"}
	execCtx := &ExecCtx{rootSQLOverride: &rootSQL}
	execCtx.Close()
	require.Nil(t, execCtx.rootSQLOverride)
}

func TestPreparedPlanningContextRestoresCallerOnFailure(t *testing.T) {
	ses := &Session{}
	ses.SetSql("execute s")
	execCtx := &ExecCtx{ses: ses, input: &UserInput{useParserSQLMode: true, parserSQLMode: "caller mode"}}
	tcc := &TxnCompilerContext{execCtx: execCtx, dbName: "caller_db"}
	prepared := &PrepareStmt{Sql: "create view v as select 1", schedulingSQLMode: "", defaultDatabase: "prepare_db"}
	wantErr := context.Canceled
	checkPrepared := func() {
		require.Equal(t, prepared.Sql, tcc.GetRootSql())
		mode, explicit := tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Empty(t, mode)
		require.Equal(t, "prepare_db", tcc.GetDatabase())
	}
	checkCaller := func() {
		require.Equal(t, "execute s", tcc.GetRootSql())
		mode, explicit := tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Equal(t, "caller mode", mode)
		require.Equal(t, "caller_db", tcc.GetDatabase())
	}
	require.ErrorIs(t, withPreparedPlanningContext(execCtx, tcc, prepared, func() error {
		checkPrepared()
		return wantErr
	}), wantErr)
	checkCaller()
	require.PanicsWithValue(t, "boom", func() {
		_ = withPreparedPlanningContext(execCtx, tcc, prepared, func() error {
			checkPrepared()
			panic("boom")
		})
	})
	checkCaller()
}

func TestGetConfig(t *testing.T) {
	tcc := &TxnCompilerContext{
		execCtx: &ExecCtx{
			ses: &Session{},
		},
	}

	tests := []struct {
		varName   string
		dbName    string
		tblName   string
		expected  string
		expectErr bool
	}{
		{
			varName:   "unique_check_on_autoincr",
			dbName:    "test_db",
			tblName:   "test_tbl",
			expected:  "None",
			expectErr: true,
		},
		{
			varName:  "unique_check_on_autoincr",
			dbName:   "mo_catalog",
			tblName:  "test_tbl",
			expected: "Check",
		},
		{
			varName:   "invalid_var",
			dbName:    "test_db",
			tblName:   "test_tbl",
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.varName, func(t *testing.T) {
			val, err := tcc.GetConfig(tt.varName, tt.dbName, tt.tblName)
			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, val)
			}
			require.True(t, len(tcc.GetAccountName()) > 0)
		})
	}
}
