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
	"context"
	"encoding/binary"
	"net"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/stretchr/testify/require"
)

type databaseCheckoutCache struct {
	mockConnCache
	backend  ServerConn
	database string
}

func (c *databaseCheckoutCache) Pop(_ context.Context, _ cacheKey, _ uint32, _, _ []byte, client clientInfo) ServerConn {
	c.database = client.database
	return c.backend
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

func TestCachedLoginUsesDatabaseAndStatusFromReauthentication(t *testing.T) {
	const database = "selected_db"
	const on = frontend.SERVER_STATUS_AUTOCOMMIT
	const off = frontend.SERVER_STATUS_NO_BACKSLASH_ESCAPES
	for _, test := range []struct {
		name     string
		database string
		final    uint16
		fallback bool
	}{
		{name: "no_database", final: off},
		{name: "selected_on", database: database, final: on},
		{name: "selected_off", database: database, final: off},
		{name: "reauth_failed_uses_fresh_login", database: database, final: on, fallback: true},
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

			cached := &shortHandshakeServerConn{
				mockServerConn: newMockServerConn(nil),
				connResponse:   checkoutOK(test.final)[4:],
			}
			fresh := &shortHandshakeServerConn{mockServerConn: newMockServerConn(nil)}
			cache := &databaseCheckoutCache{}
			if !test.fallback {
				cache.backend = cached
			}
			client.connCache = cache
			client.router = &shortHandshakeRouter{response: checkoutOK(test.final), sc: fresh}

			connection, err := client.connectToBackend("")
			require.NoError(t, err)
			require.Equal(t, test.database, cache.database)
			if test.fallback {
				require.Same(t, fresh, connection)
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
