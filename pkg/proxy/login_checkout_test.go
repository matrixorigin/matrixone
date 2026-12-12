// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/stretchr/testify/require"
)

type checkoutReply struct {
	command MySQLCmd
	sql     string
	status  uint16
	fails   bool
}

type checkoutBackend struct {
	*shortHandshakeServerConn
	t       *testing.T
	replies []checkoutReply
}

func (backend *checkoutBackend) ExecStmt(stmt internalStmt, _ chan<- []byte) (bool, error) {
	backend.t.Helper()
	require.NotEmpty(backend.t, backend.replies, "unexpected checkout command")
	reply := backend.replies[0]
	backend.replies = backend.replies[1:]
	require.Equal(backend.t, reply.command, stmt.cmdType)
	require.Equal(backend.t, reply.sql, stmt.s)
	require.True(backend.t, stmt.captureLoginOK)
	if reply.fails {
		return false, nil
	}

	backend.connResponse = checkoutOK(reply.status)[4:]
	return true, nil
}

func checkoutOK(status uint16) []byte {
	ok := makeOKPacket(8)
	binary.LittleEndian.PutUint16(ok[7:9], status)
	return ok
}

type checkoutClientWriter struct {
	net.Conn
	data bytes.Buffer
}

func (writer *checkoutClientWriter) Write(data []byte) (int, error) {
	return writer.data.Write(data)
}

func TestCachedLoginFinishesOnlyItsOwnDatabaseSelection(t *testing.T) {
	const database = "selected_db"
	const on = frontend.SERVER_STATUS_AUTOCOMMIT
	const off = frontend.SERVER_STATUS_NO_BACKSLASH_ESCAPES
	const active = frontend.SERVER_STATUS_IN_TRANS

	for _, test := range []struct {
		name     string
		database string
		initial  uint16
		replies  []checkoutReply
		final    uint16
		fallback bool
	}{
		{name: "no_database", initial: off, final: off},
		{
			name: "selected_on", database: database, initial: on, final: on,
			replies: []checkoutReply{{command: cmdInitDB, sql: database, status: on}},
		},
		{
			name: "selected_off_finishes_catalog_read", database: database, initial: off, final: off,
			replies: []checkoutReply{
				{command: cmdInitDB, sql: database, status: off | active},
				{command: cmdQuery, sql: "rollback", status: off},
			},
		},
		{
			name: "failed_catalog_cleanup_uses_fresh_login", database: database, initial: off, final: off, fallback: true,
			replies: []checkoutReply{
				{command: cmdInitDB, sql: database, status: off | active},
				{command: cmdQuery, sql: "rollback", fails: true},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			connectionFixture, cleanup := createNewClientConn(t)
			t.Cleanup(cleanup)
			client := connectionFixture.(*clientConn)
			client.mysqlProto.SetDatabaseName(test.database)

			local, remote := net.Pipe()
			t.Cleanup(func() {
				_ = local.Close()
				_ = remote.Close()
			})
			writer := &checkoutClientWriter{Conn: local}
			client.mysqlProto.UseConn(writer)

			cached := &checkoutBackend{
				shortHandshakeServerConn: &shortHandshakeServerConn{
					mockServerConn: newMockServerConn(nil),
					connResponse:   checkoutOK(test.initial)[4:],
				},
				t:       t,
				replies: test.replies,
			}
			fresh := &shortHandshakeServerConn{mockServerConn: newMockServerConn(nil)}
			client.connCache = &mockConnCache{popFn: func(cacheKey, uint32, []byte, []byte) ServerConn {
				return cached
			}}
			client.router = &shortHandshakeRouter{response: checkoutOK(test.final), sc: fresh}

			connection, err := client.connectToBackend("")
			require.NoError(t, err)
			require.Empty(t, cached.replies)
			if test.fallback {
				require.Same(t, fresh, connection)
				require.Equal(t, 1, cached.closeCount)
			} else {
				require.Same(t, cached, connection)
				require.Same(t, client.tun, cached.rebound)
				require.Zero(t, cached.closeCount)
			}
			require.Len(t, writer.data.Bytes(), len(checkoutOK(test.final)))
			require.Equal(t, test.final, binary.LittleEndian.Uint16(writer.data.Bytes()[7:9]))
		})
	}
}
