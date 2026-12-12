// Copyright 2021 Matrix Origin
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

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/stretchr/testify/require"
)

func TestMultiStatementOptionAdmission(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	t.Cleanup(ses.Close)
	proto := ses.GetResponser().MysqlRrWr()
	const base = CLIENT_PROTOCOL_41 | CLIENT_MULTI_RESULTS
	proto.SetU32(CAPABILITY, base)
	ctx := &ExecCtx{reqCtx: t.Context(), ses: ses}
	external := &UserInput{}
	internal := &UserInput{isInternalInput: true}

	// The helper receives the already classified query. No SQL or database is used.
	ses.sentRows.Store(4)
	require.NoError(t, checkMultiStatementQuery(ses, ctx, internal))
	require.NotZero(t, ses.sentRows.Load())
	require.True(t, moerr.IsMoErrCode(checkMultiStatementQuery(ses, ctx, external), moerr.ErrParseError))
	require.Zero(t, ses.sentRows.Load())

	require.NoError(t, handleSetOption(ses, ctx, []byte{0, 0}))
	require.EqualValues(t, base|CLIENT_MULTI_STATEMENTS, proto.GetU32(CAPABILITY))
	require.NoError(t, checkMultiStatementQuery(ses, ctx, external))
	require.NoError(t, handleSetOption(ses, ctx, []byte{1, 0}))
	require.EqualValues(t, base, proto.GetU32(CAPABILITY))
	require.True(t, moerr.IsMoErrCode(checkMultiStatementQuery(ses, ctx, external), moerr.ErrParseError))
}

func TestMultiStatementOptionOnMigrationAndCacheReset(t *testing.T) {
	for _, test := range []struct {
		name string
		bit  uint32
	}{
		{"login option enabled", CLIENT_MULTI_STATEMENTS},
		{"login option disabled", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			ses := newTestSession(t, gomock.NewController(t))
			var routine *Routine
			t.Cleanup(func() {
				if routine == nil {
					ses.Close()
				}
			})
			rm, err := NewRoutineManager(t.Context(), "")
			require.NoError(t, err)
			t.Cleanup(rm.cancelCtx)
			rm.sessionManager = queryservice.NewSessionManager()

			proto := ses.GetResponser().MysqlRrWr().(*MysqlProtocolImpl)
			proto.SetEstablished()
			proto.loginMultiStatements = test.bit
			const base = CLIENT_PROTOCOL_41 | CLIENT_MULTI_RESULTS
			initial := base | test.bit
			proto.SetU32(CAPABILITY, initial^CLIENT_MULTI_STATEMENTS)
			routine = NewRoutine(t.Context(), proto, &config.FrontendParameters{})
			t.Cleanup(routine.cancelRoutineFunc)
			ses.setRoutineManager(rm)
			ses.setRoutine(routine)
			routine.setSession(ses)
			rm.sessionManager.AddSession(ses)
			t.Cleanup(func() {
				current := routine.getSession()
				rm.sessionManager.RemoveSession(current)
				current.Close()
			})

			blocked := &query.MigrateConnFromResponse{}
			require.ErrorIs(t, routine.migrateConnectionFrom(blocked), moerr.GetOkExpectedNotSafeToStartTransfer())
			require.Nil(t, blocked.RoleState)
			proto.SetU32(CAPABILITY, initial)
			restored := &query.MigrateConnFromResponse{}
			require.NoError(t, routine.migrateConnectionFrom(restored))
			require.NotNil(t, restored.RoleState)

			proto.SetU32(CAPABILITY, initial^CLIENT_MULTI_STATEMENTS)
			require.NoError(t, routine.resetSession("", &query.ResetSessionResponse{}))
			require.Equal(t, initial, proto.GetU32(CAPABILITY))
			require.NotSame(t, ses, routine.getSession())
			require.Equal(t, ses.GetUUIDString(), routine.getSession().GetUUIDString())
		})
	}
}
