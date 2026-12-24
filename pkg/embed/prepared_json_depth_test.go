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
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/stretchr/testify/require"
)

// jsonDepthExecuteConn only rewrites the small, single-parameter EXECUTE
// packets in this test. The driver sends STRING for both string and []byte,
// so BLOB and DATE cases supply the intended wire type and DATE payload.
// Reuse cases remove the type vector, exercising the server's cached types.
type jsonDepthExecuteConn struct {
	net.Conn
	mu            sync.Mutex
	armed         bool
	reuse         bool
	wantType      byte
	wantNull      bool
	statementID   uint32
	haveStatement bool
	cachedType    byte
	observed      bool
}

func (c *jsonDepthExecuteConn) Write(data []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(data) < 5 || data[4] != 0x17 {
		return c.Conn.Write(data)
	}
	if !c.armed {
		return 0, fmt.Errorf("unexpected JSON_DEPTH EXECUTE")
	}
	// Four-byte packet header, command, statement ID, flags, iteration count,
	// one-byte NULL bitmap, and new-parameters-bound flag.
	if len(data) < 16 || int(data[0])|int(data[1])<<8|int(data[2])<<16 != len(data)-4 {
		return 0, fmt.Errorf("expected one complete JSON_DEPTH EXECUTE packet")
	}
	packet := append([]byte(nil), data...)
	id := binary.LittleEndian.Uint32(packet[5:9])
	if c.haveStatement && id != c.statementID {
		return 0, fmt.Errorf("prepared statement changed")
	}
	isNull := packet[14]&1 != 0
	if isNull != c.wantNull {
		return 0, fmt.Errorf("unexpected NULL bitmap")
	}
	if packet[15] != 0 {
		if len(packet) < 18 {
			return 0, fmt.Errorf("missing parameter type")
		}
		actual := packet[16]
		if !isNull {
			if c.wantType == byte(defines.MYSQL_TYPE_DATE) && actual == byte(defines.MYSQL_TYPE_STRING) {
				packet[16] = c.wantType
				packet = append(packet[:18], 4, 0xe8, 0x07, 2, 29) // 2024-02-29
			} else if actual == byte(defines.MYSQL_TYPE_STRING) && (c.wantType == byte(defines.MYSQL_TYPE_BLOB) || c.wantType == byte(defines.MYSQL_TYPE_TIME) ||
				c.wantType == byte(defines.MYSQL_TYPE_NEWDECIMAL) || c.wantType == byte(defines.MYSQL_TYPE_DECIMAL)) {
				// Short TIME payloads and these strings use the driver's length-encoded string payload.
				packet[16] = c.wantType
			} else if actual != c.wantType {
				return 0, fmt.Errorf("unexpected parameter type %d", actual)
			}
			if packet[17] != 0 {
				return 0, fmt.Errorf("unexpected unsigned parameter")
			}
		}
		if c.reuse {
			if !c.haveStatement || c.cachedType != c.wantType {
				return 0, fmt.Errorf("no matching cached type")
			}
			packet[15] = 0
			packet = append(packet[:16], packet[18:]...)
		}
	} else if !c.reuse || !c.haveStatement || c.cachedType != c.wantType {
		return 0, fmt.Errorf("unexpected cached-type EXECUTE")
	}
	if (packet[15] == 0) != c.reuse {
		return 0, fmt.Errorf("incorrect transmitted reuse flag")
	}
	size := len(packet) - 4
	packet[0], packet[1], packet[2] = byte(size), byte(size>>8), byte(size>>16)
	n, err := c.Conn.Write(packet)
	if err != nil {
		return 0, err
	}
	if n != len(packet) {
		return 0, io.ErrShortWrite
	}
	c.statementID, c.haveStatement = id, true
	c.cachedType = c.wantType
	c.armed, c.observed = false, true
	return len(data), nil
}

func withJSONExecuteConn(t *testing.T, check func(context.Context, *sql.Conn, *jsonDepthExecuteConn)) {
	t.Helper()
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		connections := make(chan *jsonDepthExecuteConn, 1)
		network := "json-depth-" + t.Name()
		mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			wrapped := &jsonDepthExecuteConn{Conn: conn}
			select {
			case connections <- wrapped:
				return wrapped, nil
			default:
				_ = conn.Close()
				return nil, fmt.Errorf("unexpected reconnect")
			}
		})
		defer mysql.DeregisterDialContext(network)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/?interpolateParams=false", network, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		var wire *jsonDepthExecuteConn
		select {
		case wire = <-connections:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		check(ctx, conn, wire)
	})
}

func TestPreparedMemberOfTimeOverMySQLProtocol(t *testing.T) {
	withJSONExecuteConn(t, func(ctx context.Context, conn *sql.Conn, wire *jsonDepthExecuteConn) {
		stmt, err := conn.PrepareContext(ctx, "SELECT ? MEMBER OF (JSON_ARRAY(CAST('25:00:00' AS TIME), CAST('00:00:00' AS TIME), CAST('10:20:30' AS TIME), CAST('-25:00:00.123456' AS TIME(6))))")
		require.NoError(t, err)
		defer stmt.Close()
		for _, tc := range []struct {
			typ   byte
			value string
			want  int64
		}{
			{byte(defines.MYSQL_TYPE_TIME), "", 1},
			{byte(defines.MYSQL_TYPE_TIME), string([]byte{0, 1, 0, 0, 0, 1, 0, 0}), 1},
			{byte(defines.MYSQL_TYPE_TIME), string([]byte{0, 0, 0, 0, 0, 10, 20, 30}), 1},
			{byte(defines.MYSQL_TYPE_TIME), string([]byte{1, 1, 0, 0, 0, 1, 0, 0, 0x40, 0xe2, 1, 0}), 1},
			{byte(defines.MYSQL_TYPE_TIME), string([]byte{0, 0, 0, 0, 0, 1, 0, 0}), 0},
			{byte(defines.MYSQL_TYPE_STRING), "25:00:00", 0},
		} {
			wire.mu.Lock()
			wire.armed, wire.observed, wire.wantType = true, false, tc.typ
			wire.mu.Unlock()
			var got int64
			require.NoError(t, stmt.QueryRowContext(ctx, tc.value).Scan(&got))
			require.Equal(t, tc.want, got, "%x", tc.value)
		}
	})
}

func TestPreparedMemberOfDateOverMySQLProtocol(t *testing.T) {
	withJSONExecuteConn(t, func(ctx context.Context, conn *sql.Conn, wire *jsonDepthExecuteConn) {
		stmt, err := conn.PrepareContext(ctx, "SELECT ? MEMBER OF ('[\"2024-02-29\"]')")
		require.NoError(t, err)
		defer stmt.Close()
		for _, tc := range []struct {
			typ   byte
			value string
			want  int64
		}{
			{byte(defines.MYSQL_TYPE_DATE), "2024-02-29", 0},
			{byte(defines.MYSQL_TYPE_STRING), "2024-02-29", 1},
			{byte(defines.MYSQL_TYPE_DATE), "2024-02-29", 0},
		} {
			wire.mu.Lock()
			wire.armed, wire.observed, wire.wantType = true, false, tc.typ
			wire.mu.Unlock()
			var got int64
			require.NoError(t, stmt.QueryRowContext(ctx, tc.value).Scan(&got))
			wire.mu.Lock()
			observed := wire.observed
			wire.mu.Unlock()
			require.True(t, observed)
			require.Equal(t, tc.want, got, tc.value)
		}
	})
}

func TestPreparedMemberOfDecimalOverMySQLProtocol(t *testing.T) {
	withJSONExecuteConn(t, func(ctx context.Context, conn *sql.Conn, wire *jsonDepthExecuteConn) {
		stmt, err := conn.PrepareContext(ctx, "SELECT ? MEMBER OF ('[9007199254740993,0.5]')")
		require.NoError(t, err)
		defer stmt.Close()
		for _, tc := range []struct {
			typ   byte
			value string
			want  int64
		}{
			{byte(defines.MYSQL_TYPE_NEWDECIMAL), "9007199254740993.0", 1},
			{byte(defines.MYSQL_TYPE_DECIMAL), "9007199254740992.0", 0},
			{byte(defines.MYSQL_TYPE_DECIMAL), "0.50", 1},
			{byte(defines.MYSQL_TYPE_STRING), "0.50", 0},
		} {
			wire.mu.Lock()
			wire.armed, wire.observed, wire.wantType = true, false, tc.typ
			wire.mu.Unlock()
			var got int64
			require.NoError(t, stmt.QueryRowContext(ctx, tc.value).Scan(&got))
			wire.mu.Lock()
			observed := wire.observed
			wire.mu.Unlock()
			require.True(t, observed)
			require.Equal(t, tc.want, got, tc.value)
		}
	})
}

func TestPreparedJsonDepthOverMySQLProtocol(t *testing.T) {
	withJSONExecuteConn(t, func(ctx context.Context, conn *sql.Conn, wire *jsonDepthExecuteConn) {
		for _, tc := range []struct {
			query string
			code  uint16
		}{
			{"SELECT JSON_DEPTH(1)", 3146},
			{"SELECT JSON_DEPTH(CAST('1' AS BINARY))", 3144},
			{"SELECT JSON_DEPTH(CAST('2024-02-29' AS DATE))", 3146},
			{"SELECT JSON_DEPTH('not-json')", 3141},
		} {
			t.Run(tc.query, func(t *testing.T) {
				var mysqlErr *mysql.MySQLError
				err := conn.QueryRowContext(ctx, tc.query).Scan(new(int64))
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, tc.code, mysqlErr.Number)
				require.Equal(t, "22032", string(mysqlErr.SQLState[:]))
			})
		}

		stmt, err := conn.PrepareContext(ctx, "SELECT JSON_DEPTH(?) AS result")
		require.NoError(t, err)
		defer stmt.Close()
		cases := []struct {
			name      string
			value     any
			typ       byte
			reuse     bool
			depth     int64
			null      bool
			errorCode uint16
			errorText string
		}{
			{"text", `{"a":[1]}`, byte(defines.MYSQL_TYPE_STRING), false, 3, false, 0, ""},
			{"text-reuse", `[]`, byte(defines.MYSQL_TYPE_STRING), true, 1, false, 0, ""},
			{"integer", int64(42), byte(defines.MYSQL_TYPE_LONGLONG), false, 0, false, 3146, "Invalid data type for JSON data"},
			{"integer-reuse", int64(43), byte(defines.MYSQL_TYPE_LONGLONG), true, 0, false, 3146, "Invalid data type for JSON data"},
			{"blob", []byte(`{"a":[1]}`), byte(defines.MYSQL_TYPE_BLOB), false, 0, false, 3144, "CHARACTER SET 'binary'"},
			{"blob-reuse", []byte(`[]`), byte(defines.MYSQL_TYPE_BLOB), true, 0, false, 3144, "CHARACTER SET 'binary'"},
			{"null-with-cached-blob", nil, byte(defines.MYSQL_TYPE_BLOB), true, 0, true, 0, ""},
			{"blob-after-null", []byte(`{}`), byte(defines.MYSQL_TYPE_BLOB), true, 0, false, 3144, "CHARACTER SET 'binary'"},
			{"date", "2024-02-29", byte(defines.MYSQL_TYPE_DATE), false, 0, false, 3146, "Invalid data type for JSON data"},
			{"date-reuse", "2024-02-29", byte(defines.MYSQL_TYPE_DATE), true, 0, false, 3146, "Invalid data type for JSON data"},
			{"malformed-text", `not-json`, byte(defines.MYSQL_TYPE_STRING), false, 0, false, 3141, "Invalid JSON text in argument 1 to function json_depth"},
			{"text-recovery", `{"a":{"b":[1]}}`, byte(defines.MYSQL_TYPE_STRING), true, 4, false, 0, ""},
		}
		for _, tc := range cases {
			// Stop the sequence on failure: subsequent steps depend on cached types.
			if !t.Run(tc.name, func(t *testing.T) {
				wire.mu.Lock()
				wire.armed, wire.observed = true, false
				wire.reuse, wire.wantType, wire.wantNull = tc.reuse, tc.typ, tc.null
				wire.mu.Unlock()
				rows, err := stmt.QueryContext(ctx, tc.value)
				if rows != nil {
					defer rows.Close()
				}
				wire.mu.Lock()
				observed := wire.observed
				wire.mu.Unlock()
				require.True(t, observed, "expected EXECUTE packet was not sent")
				if tc.errorCode != 0 {
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, err, &mysqlErr)
					require.Contains(t, mysqlErr.Message, tc.errorText)
					require.Equal(t, tc.errorCode, mysqlErr.Number)
					require.Equal(t, "22032", string(mysqlErr.SQLState[:]))
					return
				}
				require.NoError(t, err)
				columns, err := rows.ColumnTypes()
				require.NoError(t, err)
				require.Len(t, columns, 1)
				require.Equal(t, "result", columns[0].Name())
				require.Equal(t, "BIGINT", columns[0].DatabaseTypeName())
				require.True(t, rows.Next())
				var result sql.NullInt64
				require.NoError(t, rows.Scan(&result))
				require.Equal(t, !tc.null, result.Valid)
				if !tc.null {
					require.Equal(t, tc.depth, result.Int64)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
				require.False(t, rows.NextResultSet())
				require.NoError(t, rows.Err())
			}) {
				return
			}
		}
	})
}
