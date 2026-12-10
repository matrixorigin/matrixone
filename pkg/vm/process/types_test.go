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

package process

import (
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// Status polling runs concurrently with statement execution and session reuse.
func TestStmtProfileConcurrentSQLSource(t *testing.T) {
	sp := &StmtProfile{}
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, action := range []func(){
		func() { sp.SetSqlSourceType("external") },
		func() { sp.Clear() },
		func() {
			value := sp.GetSqlSourceType()
			if value != "" && value != "external" {
				t.Errorf("unexpected SQL source %q", value)
			}
		},
	} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			for range 1000 {
				action()
			}
		}()
	}
	close(start)
	workers.Wait()
	sp.SetSqlSourceType("external")
	require.Equal(t, "external", sp.GetSqlSourceType())
	sp.Clear()
	require.Empty(t, sp.GetSqlSourceType())
}

func TestStmtProfileStatementRuntimeProfileCompatibility(t *testing.T) {
	sp := &StmtProfile{}

	sp.SetStatementRuntimeProfile("Insert", "DML", true)
	stmtType, queryType, ignore := sp.GetStatementRuntimeProfile()
	require.Equal(t, "Insert", stmtType)
	require.Equal(t, "DML", queryType)
	require.True(t, ignore)
	require.True(t, sp.GetStatementIgnore())

	stmtType, queryType, ignore = sp.GetDivByZeroRuntimeProfile()
	require.Equal(t, "Insert", stmtType)
	require.Equal(t, "DML", queryType)
	require.True(t, ignore)
	require.True(t, sp.GetDivByZeroIgnore())

	sp.SetDivByZeroRuntimeProfile("Update", "DML", false)
	stmtType, queryType, ignore = sp.GetStatementRuntimeProfile()
	require.Equal(t, "Update", stmtType)
	require.Equal(t, "DML", queryType)
	require.False(t, ignore)
	require.False(t, sp.GetStatementIgnore())
}

func TestIsStrictNoZeroDateMode(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode any
		want bool
	}{
		{name: "strict trans tables", mode: "STRICT_TRANS_TABLES,NO_ZERO_DATE", want: true},
		{name: "strict all tables lowercase", mode: "strict_all_tables,no_zero_date", want: true},
		{name: "traditional", mode: "TRADITIONAL", want: true},
		{name: "missing strict", mode: "NO_ZERO_DATE"},
		{name: "missing no zero date", mode: "STRICT_TRANS_TABLES"},
		{name: "non string", mode: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, IsStrictNoZeroDateMode(tc.mode))
		})
	}
}

// Huge pages are on only when the session's variable is on; any other
// answer, or no resolver at all, means the default: off.
func TestHugePagesEnabled(t *testing.T) {
	require.False(t, (*Process)(nil).HugePagesEnabled())
	proc := &Process{Base: &BaseProcess{}}
	require.False(t, proc.HugePagesEnabled())
	for _, tc := range []struct {
		value any
		err   error
		want  bool
	}{
		{int8(1), nil, true},
		{int64(1), nil, true},
		{true, nil, true},
		{int8(0), nil, false},
		{int64(0), nil, false},
		{false, nil, false},
		{"on", nil, false},
		{int8(1), errors.New("unknown variable"), false},
	} {
		proc.SetResolveVariableFunc(func(name string, isSystem, isGlobal bool) (interface{}, error) {
			require.Equal(t, EnableHugePagesVariable, name)
			require.True(t, isSystem)
			require.False(t, isGlobal)
			return tc.value, tc.err
		})
		require.Equal(t, tc.want, proc.HugePagesEnabled(), "%+v", tc)
	}
}
