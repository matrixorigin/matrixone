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
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

type showMetaPacketField struct {
	name     string
	length   uint32
	typ      byte
	flags    uint16
	decimals byte
}

// Use the same CN and catalog as TestShowMetaWire. The Go driver intentionally
// omits display lengths from ColumnTypes, so inspect the actual server replies.
func testShowMetaPackets(t *testing.T, port int64) {
	t.Helper()
	runShowMetaCase(t, "packets", func(t *testing.T, ctx context.Context) {
		var wire bytes.Buffer
		network := strings.ReplaceAll(t.Name(), "/", "_")
		mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return &showColumnsCaptureConn{Conn: conn, reader: io.TeeReader(conn, &wire)}, nil
		})
		defer mysql.DeregisterDialContext(network)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/?collation=utf8mb4_general_ci", network, port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		mustExecAll(t, ctx, conn, "create database show_packet", "use show_packet")
		defer mustExecAll(t, ctx, conn, "drop database show_packet")
		mustExecAll(t, ctx, conn, "create user 'wire_packet'@'Client.Test' identified by 'wire-secret'")
		defer mustExecAll(t, ctx, conn, "drop user 'wire_packet'@'Client.Test'")
		mustExecAll(t, ctx, conn, "set sql_mode = 'PIPES_AS_CONCAT'",
			"create procedure p() 'begin select 1; end'", "set sql_mode = ''",
			"create procedure big_p() 'begin select 1;"+strings.Repeat(" ", 23000)+"end'")

		// The long DDL crosses MySQL Item_empty_string's internal utf8mb3
		// VARCHAR limit. Its metadata is MEDIUMTEXT, still in utf8mb4.
		var name, mode, ddl, charset, collation, databaseCollation string
		err = conn.QueryRowContext(ctx, "show create procedure big_p").Scan(
			&name, &mode, &ddl, &charset, &collation, &databaseCollation)
		require.NoError(t, err)
		require.Greater(t, len(ddl), 23000)
		require.Empty(t, mode)
		procedure := []showMetaPacketField{
			{"Procedure", 256, 0xfd, 1, 31},
			{"sql_mode", 60, 0xfd, 1, 31},
			{"Create Procedure", 4096, 0xfd, 0, 31},
			{"character_set_client", 128, 0xfd, 1, 31},
			{"collation_connection", 128, 0xfd, 1, 31},
			{"Database Collation", 128, 0xfd, 1, 31},
		}
		longProcedure := append([]showMetaPacketField(nil), procedure...)
		longProcedure[1].length = 0
		longProcedure[2].typ = 0xfa
		longProcedure[2].length = uint32(12 * len(ddl))
		for _, tc := range []struct {
			sql     string
			columns []showMetaPacketField
		}{
			{"show engines", []showMetaPacketField{
				{"Engine", 256, 0xfd, 1, 0}, {"Support", 32, 0xfd, 1, 0},
				{"Comment", 320, 0xfd, 1, 0}, {"Transactions", 12, 0xfd, 0, 0},
				{"XA", 12, 0xfd, 0, 0}, {"Savepoints", 12, 0xfd, 0, 0},
			}},
			{"show privileges", []showMetaPacketField{
				{"Privilege", 40, 0xfd, 1, 31}, {"Context", 60, 0xfd, 1, 31}, {"Comment", 256, 0xfd, 1, 31},
			}},
			{"show create procedure p", procedure},
			{"show create procedure show_packet.big_p", longProcedure},
			{"show create user 'wire_packet'@'client.test'", []showMetaPacketField{
				{"CREATE USER for wire_packet@Client.Test", 1024, 0xfd, 1, 31},
			}},
			{"show create user current_user()", []showMetaPacketField{
				{"CREATE USER for dump@localhost", 1024, 0xfd, 1, 31},
			}},
		} {
			t.Run(tc.sql, func(t *testing.T) {
				checkRows := func(query string, stmt *sql.Stmt) {
					t.Helper()
					wire.Reset()
					var rows *sql.Rows
					var err error
					if stmt == nil {
						rows, err = conn.QueryContext(ctx, query)
					} else {
						rows, err = stmt.QueryContext(ctx)
					}
					require.NoError(t, err)
					defer rows.Close()
					require.True(t, rows.Next())
					values := make([]any, len(tc.columns))
					for i := range values {
						values[i] = new(string)
					}
					require.NoError(t, rows.Scan(values...))
					require.NoError(t, rows.Close())
					require.NoError(t, rows.Err())
					require.Equal(t, []byte{byte(len(tc.columns))}, nextShowColumnsPacket(t, &wire))
					requireShowMetaPackets(t, &wire, tc.columns)
				}

				checkRows(tc.sql, nil)
				mustExecAll(t, ctx, conn, "prepare packet_ps from '"+strings.ReplaceAll(tc.sql, "'", "''")+"'")
				defer mustExecAll(t, ctx, conn, "deallocate prepare packet_ps")
				checkRows("execute packet_ps", nil)

				wire.Reset()
				ps, err := conn.PrepareContext(ctx, tc.sql)
				require.NoError(t, err)
				defer ps.Close()
				header := nextShowColumnsPacket(t, &wire)
				require.GreaterOrEqual(t, len(header), 9)
				require.Zero(t, header[0])
				require.Equal(t, uint16(len(tc.columns)), binary.LittleEndian.Uint16(header[5:7]))
				require.Zero(t, binary.LittleEndian.Uint16(header[7:9]))
				requireShowMetaPackets(t, &wire, tc.columns)

				checkRows("", ps)
			})
		}
	})
}

func requireShowMetaPackets(t *testing.T, wire *bytes.Buffer, columns []showMetaPacketField) {
	t.Helper()
	for _, want := range columns {
		packet := nextShowColumnsPacket(t, wire)
		for i := range 6 {
			n, size, ok := readLenEncInt(packet)
			require.True(t, ok)
			require.LessOrEqual(t, n, uint64(len(packet)-size))
			if i == 4 {
				require.Equal(t, want.name, string(packet[size:size+int(n)]))
			}
			packet = packet[size+int(n):]
		}
		require.Len(t, packet, 13)
		require.Equal(t, byte(12), packet[0])
		require.Equal(t, uint16(45), binary.LittleEndian.Uint16(packet[1:3]), want.name)
		require.Equal(t, want.length, binary.LittleEndian.Uint32(packet[3:7]), want.name)
		require.Equal(t, want.typ, packet[7], want.name)
		require.Equal(t, want.flags, binary.LittleEndian.Uint16(packet[8:10]), want.name)
		require.Equal(t, want.decimals, packet[10], want.name)
		require.Zero(t, binary.LittleEndian.Uint16(packet[11:13]))
	}
}
