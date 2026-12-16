// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestLoginVariablesUseOneAccountSnapshot(t *testing.T) {
	ctx := context.Background()
	account := &SystemVariables{mp: make(map[string]interface{})}

	login := func() *Session {
		t.Helper()
		session := &Session{}
		session.txnHandler = InitTxnHandler("", nil, ctx, nil)
		t.Cleanup(session.txnHandler.Close)
		require.NoError(t, session.initializeLoginVariables(ctx, account, account.Clone()))
		return session
	}
	assertMode := func(session *Session, on bool) {
		t.Helper()
		value, err := session.GetSessionSysVar("autocommit")
		require.NoError(t, err)
		got, err := valueIsBoolTrue(value)
		require.NoError(t, err)
		require.Equal(t, on, got)
		handler := session.GetTxnHandler()
		require.Equal(t, on, handler.GetServerStatus()&SERVER_STATUS_AUTOCOMMIT != 0)
		require.Equal(t, !on, handler.InMultiStmtTransactionMode())
		require.Zero(t, handler.GetServerStatus()&SERVER_STATUS_IN_TRANS)
		require.False(t, handler.InActiveTxn())
	}
	assertZone := func(session *Session, value string, offset int) {
		t.Helper()
		setting, err := session.GetSessionSysVar("time_zone")
		require.NoError(t, err)
		require.Equal(t, value, setting)
		_, got := time.Unix(0, 0).In(session.GetTimeZone()).Zone()
		require.Equal(t, offset, got)
	}

	previous := login()
	assertMode(previous, true)
	require.Same(t, time.Local, previous.GetTimeZone())
	require.NoError(t, previous.SetSessionSysVar(ctx, "time_zone", "+02:00"))

	account.Set("autocommit", int8(0))
	account.Set("time_zone", "+03:00")
	newBorrower := login()
	assertMode(newBorrower, false)
	assertZone(newBorrower, "+03:00", 3*60*60)
	assertMode(previous, true)
	assertZone(previous, "+02:00", 2*60*60)

	account.Set("autocommit", int8(1))
	account.Set("time_zone", "UTC")
	another := login()
	assertMode(another, true)
	require.Same(t, time.UTC, another.GetTimeZone())
	assertZone(another, "UTC", 0)
	assertMode(newBorrower, false)
	assertZone(newBorrower, "+03:00", 3*60*60)
}
