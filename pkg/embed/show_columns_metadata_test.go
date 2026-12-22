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

package embed

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/stretchr/testify/require"
)

type showColumnsCaptureConn struct {
	net.Conn
	reader io.Reader
}

func (c *showColumnsCaptureConn) Read(p []byte) (int, error) {
	return c.reader.Read(p)
}

func TestTemporaryCTASShowColumnsWireMetadata(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx := t.Context()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)

		var wire bytes.Buffer
		network := t.Name()
		mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return &showColumnsCaptureConn{Conn: conn, reader: io.TeeReader(conn, &wire)}, nil
		})
		defer mysql.DeregisterDialContext(network)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/", network, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "CREATE DATABASE show_columns_wire")
		require.NoError(t, err)
		defer func() {
			_, err := conn.ExecContext(ctx, "DROP DATABASE show_columns_wire")
			require.NoError(t, err)
		}()
		_, err = conn.ExecContext(ctx, "USE show_columns_wire")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "CREATE TEMPORARY TABLE temp_ctas AS SELECT 1 AS n")
		require.NoError(t, err)
		defer func() {
			_, err := conn.ExecContext(ctx, "DROP TEMPORARY TABLE temp_ctas")
			require.NoError(t, err)
		}()
		for _, show := range []struct {
			sql     string
			columns uint16
		}{
			{"SHOW COLUMNS FROM temp_ctas", 6},
			{"DESCRIBE temp_ctas", 6},
			{"SHOW FULL COLUMNS FROM temp_ctas", 9},
		} {
			t.Run(show.sql, func(t *testing.T) {
				wire.Reset()
				rows, err := conn.QueryContext(ctx, show.sql)
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next(), "SHOW COLUMNS must resolve the temporary table")
				require.False(t, rows.Next(), "CTAS defines one visible column")
				require.NoError(t, rows.Err())
				queryHeader := nextShowColumnsPacket(t, &wire)
				require.Equal(t, []byte{byte(show.columns)}, queryHeader)
				queryField := bytes.Clone(nextShowColumnsPacket(t, &wire))
				requireShowFieldType(t, queryField)

				wire.Reset()
				stmt, err := conn.PrepareContext(ctx, show.sql)
				require.NoError(t, err)
				defer stmt.Close()
				prepareHeader := nextShowColumnsPacket(t, &wire)
				require.GreaterOrEqual(t, len(prepareHeader), 9)
				require.Zero(t, prepareHeader[0])
				require.Equal(t, show.columns, binary.LittleEndian.Uint16(prepareHeader[5:7]))
				require.Zero(t, binary.LittleEndian.Uint16(prepareHeader[7:9]))
				prepareField := nextShowColumnsPacket(t, &wire)
				requireShowFieldType(t, prepareField)
				require.Equal(t, queryField, prepareField)
			})
		}
	})
}

func nextShowColumnsPacket(t *testing.T, wire *bytes.Buffer) []byte {
	t.Helper()
	header := wire.Next(4)
	require.Len(t, header, 4)
	n := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	packet := wire.Next(n)
	require.Len(t, packet, n)
	return packet
}

func requireShowFieldType(t *testing.T, packet []byte) {
	t.Helper()
	// Skip the six length-encoded strings of the Column Definition packet.
	for field := range 6 {
		require.NotEmpty(t, packet)
		n := int(packet[0])
		require.Less(t, n, 251)
		require.GreaterOrEqual(t, len(packet), n+1)
		if field == 4 {
			require.Equal(t, "Field", string(packet[1:n+1]))
		}
		packet = packet[n+1:]
	}
	require.Len(t, packet, 13)
	require.Equal(t, byte(12), packet[0])
	require.Equal(t, byte(defines.MYSQL_TYPE_STRING), packet[7])
}
