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

package multicn

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTemporaryTableGCProtectsOriginalConnections(t *testing.T) {
	cluster := startPrivateMultiCNCluster(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	local, err := cluster.GetCNService(0)
	require.NoError(t, err)
	peer, err := cluster.GetCNService(1)
	require.NoError(t, err)
	const schema = "temp_gc_multicn"
	localConn := openTempGCConnection(t, ctx, local, "dump")
	peerConn := openTempGCConnection(t, ctx, peer, "dump")
	exec := func(conn *sql.Conn, statement string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	exec(localConn, "create database "+schema)
	exec(localConn, "use "+schema)
	exec(localConn, "create table permanent_t(v int)")
	exec(localConn, "insert into permanent_t values (303)")
	exec(localConn, "create temporary table live_t(id int primary key, v int)")
	exec(localConn, "insert into live_t values (1, 101)")
	localSession, _ := tempGCOwner(t, ctx, local, localConn)
	localTable, ok := localSession.GetTempTable(schema, "live_t")
	require.True(t, ok)

	waitTempGCCommit(t, ctx, local, peer)
	exec(peerConn, "use "+schema)
	exec(peerConn, "create temporary table live_t(id int primary key, v int, index ix_v(v))")
	exec(peerConn, "insert into live_t values (1, 202)")
	peerSession, _ := tempGCOwner(t, ctx, peer, peerConn)
	peerTable, ok := peerSession.GetTempTable(schema, "live_t")
	require.True(t, ok)
	require.NotEqual(t, localTable, peerTable)
	checkOwner := func(name string, cn embed.ServiceOperator, session *frontend.Session) {
		t.Helper()
		service, id, valid := defines.ParseTempTableOwner(schema, name)
		require.True(t, valid, name)
		require.Equal(t, cn.ServiceID(), service)
		require.Equal(t, session.GetUUIDString(), id.String())
	}
	checkOwner(localTable, local, localSession)
	checkOwner(peerTable, peer, peerSession)
	waitTempGCCommit(t, ctx, peer, local)

	// Leave two committed physical tables behind when their real SQL session
	// closes by removing its cleanup aliases after the CREATEs commit.
	exec(localConn, "set global lower_case_table_names = 0")
	orphanConn := openTempGCConnection(t, ctx, local, "dump")
	var caseMode int
	require.NoError(t, orphanConn.QueryRowContext(ctx, "select @@lower_case_table_names").Scan(&caseMode))
	require.Zero(t, caseMode)
	exec(orphanConn, "use "+schema)
	orphanSession, manager := tempGCOwner(t, ctx, local, orphanConn)
	orphanID := orphanSession.GetUUIDString()
	orphanNames := make([]string, 0, 2)
	for _, alias := range []string{"orphan_t", "Orphan`T"} {
		exec(orphanConn, "create temporary table "+sqlquote.Ident(alias)+"(v int)")
		physical, exists := orphanSession.GetTempTable(schema, alias)
		require.True(t, exists, alias)
		orphanNames = append(orphanNames, physical)
		orphanSession.RemoveTempTable(schema, alias)
	}
	require.Contains(t, orphanNames[1], "Orphan`T")
	require.NoError(t, orphanConn.Close())
	waitTempGCOwnerGone(t, manager, orphanID)

	before := readTempGCCatalog(t, ctx, local, schema)
	for _, name := range []string{localTable, peerTable, orphanNames[0], orphanNames[1]} {
		require.Contains(t, before, name)
		require.Equal(t, "temporary_table", before[name].kind, name)
	}
	require.Contains(t, before, "permanent_t")
	var peerIndexes []string
	for name := range before {
		if strings.HasPrefix(name, defines.TempTableNamePrefix+strings.ReplaceAll(peerSession.GetUUIDString(), "-", "")+"_") &&
			strings.Contains(name, catalog.SecondaryIndexTableNamePrefix) {
			checkOwner(name, peer, peerSession)
			peerIndexes = append(peerIndexes, name)
		}
	}
	require.Len(t, peerIndexes, 1, "peer's physical secondary index")

	require.NoError(t, frontend.RunTempTableGC(local.ServiceID()))

	after := readTempGCCatalog(t, ctx, local, schema)
	for _, name := range orphanNames {
		assert.NotContains(t, after, name, "GC should remove orphan catalog relation")
	}
	for _, name := range []string{localTable, peerTable, peerIndexes[0], "permanent_t"} {
		if assert.Contains(t, after, name) {
			assert.Equal(t, before[name], after[name], "GC should retain the original catalog relation %s", name)
		}
	}
	waitTempGCCommit(t, ctx, local, peer)
	readValue := func(conn *sql.Conn, statement string, want int) {
		t.Helper()
		var got int
		if assert.NoError(t, conn.QueryRowContext(ctx, statement).Scan(&got), statement) {
			assert.Equal(t, want, got, statement)
		}
	}
	readValue(localConn, "select v from live_t where id = 1", 101)
	readValue(peerConn, "select v from live_t where v = 202", 202)
	readValue(peerConn, "select v from permanent_t", 303)
}

func openTempGCConnection(t *testing.T, ctx context.Context, cn embed.ServiceOperator, user string) *sql.Conn {
	t.Helper()
	db, err := sql.Open("mysql", fmt.Sprintf("%s:111@tcp(127.0.0.1:%d)/", user, cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	db.SetMaxIdleConns(0)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := conn.Close(); err != sql.ErrConnDone {
			assert.NoError(t, err)
		}
	})
	return conn
}

func tempGCOwner(t *testing.T, ctx context.Context, cn embed.ServiceOperator, conn *sql.Conn) (*frontend.Session, *queryservice.SessionManager) {
	t.Helper()
	var connID uint32
	require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&connID))
	manager := cn.RawService().(frontend.BaseService).SessionMgr()
	for _, session := range manager.GetAllSessions() {
		if s, ok := session.(*frontend.Session); ok && s.GetConnectionID() == connID {
			return s, manager
		}
	}
	t.Fatalf("SQL connection %d is missing from CN %s", connID, cn.ServiceID())
	return nil, nil
}

func waitTempGCCommit(t *testing.T, ctx context.Context, writer, reader embed.ServiceOperator) {
	t.Helper()
	frontier := writer.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
	require.False(t, frontier.IsEmpty())
	waitCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	_, err := reader.RawService().(cnservice.Service).GetTxnClient().WaitLogTailAppliedAt(waitCtx, frontier)
	require.NoError(t, err)
}

type tempGCCatalogRelation struct {
	id   uint64
	kind string
}

func readTempGCCatalog(t *testing.T, ctx context.Context, cn embed.ServiceOperator, schema string) map[string]tempGCCatalogRelation {
	t.Helper()
	internal := cn.RawService().(cnservice.Service).GetSQLExecutor()
	ctx = defines.AttachTemporaryTableAccess(ctx)
	res, err := internal.Exec(ctx,
		"select relname, rel_id, relkind from mo_catalog.mo_tables where reldatabase = "+sqlquote.String(schema),
		executor.Options{}.WithAccountID(0))
	require.NoError(t, err)
	defer res.Close()
	out := make(map[string]tempGCCatalogRelation)
	res.ReadRows(func(_ int, cols []*vector.Vector) bool {
		names := executor.GetStringRows(cols[0])
		ids := executor.GetFixedRows[uint64](cols[1])
		kinds := executor.GetStringRows(cols[2])
		for i, name := range names {
			require.NotContains(t, out, name)
			out[name] = tempGCCatalogRelation{id: ids[i], kind: kinds[i]}
		}
		return true
	})
	return out
}

func waitTempGCOwnerGone(t *testing.T, manager *queryservice.SessionManager, orphanID string) {
	t.Helper()
	require.Eventually(t, func() bool {
		for _, session := range manager.GetAllSessions() {
			if session.GetUUIDString() == orphanID {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "orphan creator must be gone before GC")
}
