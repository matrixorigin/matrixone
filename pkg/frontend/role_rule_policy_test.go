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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
)

func TestDoUserVariablesSurviveConnectionMigration(t *testing.T) {
	source := newTestSession(t, gomock.NewController(t))
	t.Cleanup(source.Close)
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(source)
	runtime := moruntime.ServiceRuntime(source.proc.GetService())
	old, ok := runtime.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if ok {
			runtime.SetGlobalVariables(moruntime.MOProtocolVersion, old)
		} else if current, exists := runtime.GetGlobalVariables(moruntime.MOProtocolVersion); exists {
			runtime.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, current)
		}
	})
	require.NoError(t, source.setUserDefinedVar("id", uint32(47), "do @id := connection_id()", false))
	source.hasDoAssignments.Store(true)
	runtime.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion21)
	require.ErrorIs(t, rt.migrateConnectionFrom(&query.MigrateConnFromResponse{}), moerr.GetOkExpectedNotSafeToStartTransfer())
	runtime.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
	resp := &query.MigrateConnFromResponse{}
	require.NoError(t, rt.migrateConnectionFrom(resp))
	require.True(t, resp.UserDefinedVarsExported)
	require.False(t, resp.UserDefinedVarsReplayable)
	require.Len(t, resp.UserDefinedVars, 1)
	restored, err := decodeUserDefinedVars(t.Context(), resp.UserDefinedVars, resp.UserDefinedVarsReplayable)
	require.NoError(t, err)
	require.Equal(t, uint32(47), restored["id"].Value)
	require.False(t, restored["id"].Replayable)
	dst := newTestSession(t, gomock.NewController(t))
	t.Cleanup(dst.Close)
	otherRole := *resp.Principal
	otherRole.PrimaryRoleID++
	require.ErrorIs(t, Migrate(t.Context(), dst, &query.MigrateConnToRequest{
		Principal: &otherRole, LastInsertIDExported: true,
		UserDefinedVars: resp.UserDefinedVars, UserDefinedVarsExported: true,
	}), moerr.GetOkExpectedNotSafeToStartTransfer())
	require.Empty(t, dst.userDefinedVars)
}

func TestMigrationReplaysSafeSystemVariableSet(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	t.Cleanup(ses.Close)
	for _, sql := range []string{
		"set @x = get_lock('migration-set-test', 0), session block_encryption_mode = cast('aes-128-cbc' as char)",
		"set session time_zone = concat('+00', ':00')",
	} {
		func() {
			set, err := migrationSystemSet(t.Context(), ses, sql)
			require.NoError(t, err)
			defer set.Free()
			require.Len(t, set.Assignments, 1)
			require.True(t, set.Assignments[0].System)
		}()
	}
	for _, value := range []string{
		"coalesce(@x, '+00:00')", "concat((select '+00'), ':00')",
		"concat(get_lock('migration-set-test', 0), ':00')", "cast(nextval('migration_set_test') as char)",
		"setval('migration_set_test', 1)", "sleep(0)", "rand()",
	} {
		_, err := migrationSystemSet(t.Context(), ses, "set session time_zone = "+value)
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer(), value)
	}
}
