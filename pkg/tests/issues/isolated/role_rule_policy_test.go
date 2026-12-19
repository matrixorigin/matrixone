// Copyright 2026 Matrix Origin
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

package isolated

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/stretchr/testify/require"
)

func TestMandatoryRoleRulesAcrossConnections(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "tcp-only")
	require.NoError(t, os.WriteFile(socket, nil, 0600))
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2),
		embed.WithPreStart(func(service embed.ServiceOperator) {
			if service.ServiceType() == metadata.ServiceType_CN {
				service.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.Frontend.Host = "127.0.0.1"
					cfg.CN.Frontend.UnixSocketAddress = socket
					cfg.CN.Frontend.SkipCheckUser = false
					cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				})
			}
		}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	connect := func(cnIndex int, user string) *sql.Conn {
		t.Helper()
		cn, err := cluster.GetCNService(cnIndex)
		require.NoError(t, err)
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd = user, "111"
		cfg.Net = "tcp"
		cfg.MultiStatements = true
		cfg.Addr = fmt.Sprintf("127.0.0.1:%d", cn.GetServiceConfig().CN.Frontend.Port)
		db, err := sql.Open("mysql", cfg.FormatDSN())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		require.Eventually(t, func() bool {
			pingCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			return db.PingContext(pingCtx) == nil
		}, 30*time.Second, 100*time.Millisecond)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		return conn
	}
	exec := func(conn *sql.Conn, statement string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err)
	}
	admin := connect(0, "dump")
	for _, statement := range []string{
		"create database policy_fixture",
		"create table policy_fixture.docs(id int primary key, tenant int)",
		"insert into policy_fixture.docs values (1,1),(2,2)",
		"create role policy_reader",
		"create user policy_test_user identified by '111' default role policy_reader",
		"grant policy_reader to policy_test_user",
		"grant connect on account * to policy_reader",
		"grant select on table policy_fixture.docs to policy_reader",
		"select mo_ctl('cn','synccommit','')",
	} {
		exec(admin, statement)
	}
	const readerLogin = "sys#policy_test_user#policy_reader"
	reader := connect(1, readerLogin)
	connectionID := func(conn *sql.Conn) uint32 {
		t.Helper()
		var id uint32
		require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&id))
		return id
	}
	sourceCN, err := cluster.GetCNService(1)
	require.NoError(t, err)
	targetCN, err := cluster.GetCNService(0)
	require.NoError(t, err)
	clusterView := clusterservice.GetMOCluster(sourceCN.ServiceID())
	queryAddress := func(cn embed.ServiceOperator) string {
		t.Helper()
		var address string
		require.Eventually(t, func() bool {
			clusterView.GetCNService(clusterservice.NewSelector().SelectByServiceID(cn.ServiceID()), func(service metadata.CNService) bool {
				address = service.QueryAddress
				return false
			})
			return address != ""
		}, 15*time.Second, 100*time.Millisecond)
		return address
	}
	sourceAddress, targetAddress := queryAddress(sourceCN), queryAddress(targetCN)
	rpc, err := qclient.NewQueryClient(sourceCN.ServiceID(), morpc.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rpc.Close()) })
	const read = "select id from policy_fixture.docs where id >= ? order by id"
	exec(reader, "prepare move_doc from '"+read+"'")
	native, err := reader.PrepareContext(ctx, read)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, native.Close()) })
	var id int
	require.NoError(t, native.QueryRowContext(ctx, 1).Scan(&id))
	require.Equal(t, 1, id)

	// The source's connection ID cannot be recreated by evaluating the SQL
	// again on the target. Check the typed value and the role on both handles.
	exec(reader, "do @move_doc_id := 1, @origin := connection_id(), @bytes := unhex('0041')")
	exec(reader, "set session time_zone = concat('+02', ':00')")
	sourceID := connectionID(reader)
	export := rpc.NewRequest(query.CmdMethod_MigrateConnFrom)
	export.MigrateConnFromRequest = &query.MigrateConnFromRequest{
		ConnID:                             sourceID,
		TempTableMigrationSupported:        true,
		LastInsertIDMigrationSupported:     true,
		PreparedStatementProtocolSupported: true,
	}
	exported, err := rpc.SendMessage(ctx, sourceAddress, export)
	require.NoError(t, err)
	defer rpc.Release(exported)
	snapshot := exported.MigrateConnFromResponse
	require.NotNil(t, snapshot)
	require.Len(t, snapshot.PrepareStmts, 2)
	require.True(t, snapshot.UserDefinedVarsExported)
	require.False(t, snapshot.UserDefinedVarsReplayable)
	require.NotEmpty(t, snapshot.UserDefinedVars)
	require.True(t, snapshot.SystemVariablesExported)

	// Main rejects migration of already materialized rewrite hints. Publish
	// the rule after export so the target must apply its own current policy
	// when it prepares both of the original, unhinted statements.
	exec(admin, "alter role policy_reader add rule 'select id, tenant from policy_fixture.docs where tenant=2' on table policy_fixture.docs")
	exec(admin, "select mo_ctl('cn','synccommit','')")
	migrationTarget := connect(0, readerLogin)
	replay := func(conn *sql.Conn, verifyOnly bool) error {
		t.Helper()
		call := rpc.NewRequest(query.CmdMethod_MigrateConnTo)
		call.MigrateConnToRequest = &query.MigrateConnToRequest{
			ConnID:                    connectionID(conn),
			Principal:                 snapshot.Principal,
			VerifyPrincipalOnly:       verifyOnly,
			LastInsertID:              snapshot.LastInsertID,
			LastInsertIDExported:      snapshot.LastInsertIDExported,
			PrepareStmts:              snapshot.PrepareStmts,
			UserDefinedVars:           snapshot.UserDefinedVars,
			UserDefinedVarsExported:   snapshot.UserDefinedVarsExported,
			UserDefinedVarsReplayable: snapshot.UserDefinedVarsReplayable,
			SystemVariables:           snapshot.SystemVariables,
			SystemVariablesExported:   snapshot.SystemVariablesExported,
			SystemVariablesReplayable: snapshot.SystemVariablesReplayable,
		}
		resp, err := rpc.SendMessage(ctx, targetAddress, call)
		if resp != nil {
			defer rpc.Release(resp)
		}
		if err == nil {
			ack := resp.GetMigrateConnToResponse()
			require.NotNil(t, ack)
			require.True(t, ack.Success && ack.PrincipalVerified)
		}
		return err
	}
	require.True(t, moerr.IsMoErrCode(replay(admin, true), moerr.OkExpectedNotSafeToStartTransfer))
	require.NoError(t, replay(migrationTarget, true))
	require.NoError(t, replay(migrationTarget, false))
	var origin uint32
	var binaryValue, zone string
	require.NoError(t, migrationTarget.QueryRowContext(ctx, "select @origin, hex(@bytes), @@session.time_zone").Scan(&origin, &binaryValue, &zone))
	require.Equal(t, sourceID, origin)
	require.Equal(t, "0041", binaryValue)
	require.Equal(t, "+02:00", zone)
	for _, stmt := range snapshot.PrepareStmts {
		func() {
			rows, err := migrationTarget.QueryContext(ctx, fmt.Sprintf("execute %s using @move_doc_id", stmt.Name))
			require.NoError(t, err)
			defer rows.Close()
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&id))
			require.Equal(t, 2, id)
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}()
	}
}
