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
	"math"
	"net"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/stretchr/testify/require"
)

// jsonArrayInsertFloatConn sends the final parameter of the four-parameter
// INSERT test as MYSQL_TYPE_FLOAT. The Go driver only sends DOUBLE.
type jsonArrayInsertFloatConn struct {
	net.Conn
}

func (c jsonArrayInsertFloatConn) Write(data []byte) (int, error) {
	const (
		executeCommand = 0x17
		typeFlag       = 15
		lastType       = 22 // Two bytes per parameter, starting at byte 16.
	)
	if len(data) < 5 || data[4] != executeCommand {
		return c.Conn.Write(data)
	}
	if len(data) < lastType+2+8 || int(data[0])|int(data[1])<<8|int(data[2])<<16 != len(data)-4 ||
		data[typeFlag] != 1 || data[lastType] != byte(defines.MYSQL_TYPE_DOUBLE) || data[lastType+1] != 0 {
		return 0, fmt.Errorf("expected a complete COM_STMT_EXECUTE packet with a final DOUBLE")
	}
	doubleOffset := len(data) - 8
	value := math.Float64frombits(binary.LittleEndian.Uint64(data[doubleOffset:]))
	packet := append([]byte(nil), data[:doubleOffset]...)
	packet = binary.LittleEndian.AppendUint32(packet, math.Float32bits(float32(value)))
	packet[lastType] = byte(defines.MYSQL_TYPE_FLOAT)
	size := len(packet) - 4
	packet[0], packet[1], packet[2] = byte(size), byte(size>>8), byte(size>>16)
	n, err := c.Conn.Write(packet)
	if err != nil {
		return 0, err
	}
	if n != len(packet) {
		return 0, io.ErrShortWrite
	}
	return len(data), nil
}

func TestJSONArrayInsert(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		network := "json-array-insert-float"
		mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return jsonArrayInsertFloatConn{conn}, nil
		})
		defer mysql.DeregisterDialContext(network)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/", network, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		for _, tc := range []struct {
			name, expr, want string
			null             bool
		}{
			{"sequential", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 3, '$[1]', 4)`, `[3, 4, 1, 2]`, false},
			{"relative", `JSON_ARRAY_INSERT('[1,2]', '$[last]', 3, '$[last-2]', 4)`, `[4, 1, 3, 2]`, false},
			{"reverse-underflow", `JSON_ARRAY_INSERT('[1]', '$[last-10]', 2)`, `[2, 1]`, false},
			{"past-end", `JSON_ARRAY_INSERT('[1]', '$[10]', 2)`, `[1, 2]`, false},
			{"missing-parent", `JSON_ARRAY_INSERT('{"a":[]}', '$.b[0]', 1)`, `{"a": []}`, false},
			{"non-array-parent", `JSON_ARRAY_INSERT('{"a":1}', '$.a[0]', 2)`, `{"a": 1}`, false},
			{"no-object-autowrap", `JSON_ARRAY_INSERT('{"a":[]}', '$[last].a[0]', 1)`, `{"a": []}`, false},
			{"sql-null-value", `JSON_ARRAY_INSERT('[1]', '$[0]', 2, '$[1]', NULL)`, `[2, null, 1]`, false},
			{"sql-null-doc", `JSON_ARRAY_INSERT(NULL, '$[0]', 1)`, "", true},
			{"null-doc-invalid-terminal", `JSON_ARRAY_INSERT(NULL, '$.a', 1)`, "", true},
			{"null-doc-malformed-path", `JSON_ARRAY_INSERT(NULL, '$[', 1)`, "", true},
			{"null-doc-wildcard", `JSON_ARRAY_INSERT(NULL, '$[*]', 1)`, "", true},
			{"sql-null-path", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 0, NULL, 9)`, "", true},
			{"null-path-before-terminal", `JSON_ARRAY_INSERT('[1,2]', NULL, 9, '$.a', 1)`, "", true},
			{"valid-pair-null-before-terminal", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 0, NULL, 9, '$.a', 1)`, "", true},
			{"null-path-before-malformed", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 0, NULL, 9, '$[', 1)`, "", true},
			{"null-path-before-wildcard", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 0, NULL, 9, '$**[0]', 1)`, "", true},
			{"json-null-doc", `JSON_ARRAY_INSERT(CAST('null' AS JSON), '$[0]', 1)`, "null", false},
			{"append-control", `JSON_ARRAY_APPEND('[]', '$', NULL, '$', 3)`, `[null, 3]`, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got sql.NullString
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT "+tc.expr).Scan(&got))
				require.Equal(t, sql.NullString{String: tc.want, Valid: !tc.null}, got)
			})
		}
		for _, tc := range []struct {
			name, expr string
			code       uint16
			state      string
		}{
			{"wildcard", `JSON_ARRAY_INSERT('[]', '$[*]', NULL)`, 3149, "42000"},
			{"recursive-wildcard", `JSON_ARRAY_INSERT('[]', '$**[0]', 1)`, 3149, "42000"},
			{"member-wildcard", `JSON_ARRAY_INSERT('{}', '$.*', 1)`, 3149, "42000"},
			{"range", `JSON_ARRAY_INSERT('[]', '$[0 to 2]', NULL)`, 3149, "42000"},
			{"malformed-path", `JSON_ARRAY_INSERT('[1,2]', '$[', 1)`, 3143, "42000"},
			{"invalid-terminal", `JSON_ARRAY_INSERT('{}', '$.a', 1)`, 3165, "42000"},
			{"invalid-root-terminal", `JSON_ARRAY_INSERT('{}', '$', NULL)`, 3165, "42000"},
			{"invalid-terminal-before-null", `JSON_ARRAY_INSERT('{}', '$.a', 1, NULL, 2)`, 3165, "42000"},
			{"valid-pair-invalid-terminal-before-null", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 0, '$.a', 1, NULL, 2)`, 3165, "42000"},
			{"malformed-before-null", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 0, '$[', 1, NULL, 2)`, 3143, "42000"},
			{"wildcard-before-null", `JSON_ARRAY_INSERT('[1,2]', '$[0]', 0, '$**[0]', 1, NULL, 2)`, 3149, "42000"},
			{"invalid-document-before-null", `JSON_ARRAY_INSERT('not-json', NULL, 1)`, 3141, "22032"},
			{"invalid-document-before-malformed", `JSON_ARRAY_INSERT('not-json', '$[', 1)`, 3141, "22032"},
			{"invalid-document-before-terminal", `JSON_ARRAY_INSERT('not-json', '$.a', 1)`, 3141, "22032"},
			{"invalid-document-before-wildcard", `JSON_ARRAY_INSERT('not-json', '$[*]', 1)`, 3141, "22032"},
			{"invalid-document", `JSON_ARRAY_INSERT('not-json', '$[0]', NULL)`, 3141, "22032"},
			{"insufficient-arguments", `JSON_ARRAY_INSERT('[]')`, 1582, "42000"},
			{"unpaired-argument", `JSON_ARRAY_INSERT('[]', '$[0]', 1, '$[0]')`, 1582, "42000"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got sql.NullString
				var mysqlErr *mysql.MySQLError
				err := conn.QueryRowContext(ctx, "SELECT "+tc.expr).Scan(&got)
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, tc.code, mysqlErr.Number, mysqlErr.Message)
				require.Equal(t, tc.state, string(mysqlErr.SQLState[:]))
				if tc.code == 3165 {
					require.Equal(t, "A path expression is not a path to a cell in an array.", mysqlErr.Message)
				}
			})
		}

		t.Run("nullable-column-update", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "CREATE DATABASE json_array_insert_test")
			require.NoError(t, err)
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
				defer cancel()
				_, err := conn.ExecContext(cleanupCtx, "DROP DATABASE json_array_insert_test")
				require.NoError(t, err)
			}()
			_, err = conn.ExecContext(ctx, "CREATE TABLE json_array_insert_test.docs (id INT PRIMARY KEY, doc JSON NOT NULL, value INT NULL)")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO json_array_insert_test.docs VALUES (1, '[1]', 9), (2, '[1]', NULL), (3, '[1]', 8)")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "UPDATE json_array_insert_test.docs SET doc = JSON_ARRAY_INSERT(doc, '$[0]', value)")
			require.NoError(t, err)

			_, err = conn.ExecContext(ctx, "UPDATE json_array_insert_test.docs SET doc = JSON_ARRAY_INSERT('not-json', '$[0]', value) WHERE id = 2")
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 3141, mysqlErr.Number)
			rows, err := conn.QueryContext(ctx, "SELECT doc FROM json_array_insert_test.docs ORDER BY id")
			require.NoError(t, err)
			defer rows.Close()
			for _, want := range []string{"[9, 1]", "[null, 1]", "[8, 1]"} {
				require.True(t, rows.Next())
				var got string
				require.NoError(t, rows.Scan(&got))
				require.Equal(t, want, got)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})

		t.Run("prepared-binary", func(t *testing.T) {
			stmt, err := conn.PrepareContext(ctx, "SELECT JSON_ARRAY_INSERT('[0]', ?, ?, ?, ?)")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				name  string
				value any
				want  string
			}{
				{"string", "text", `["text", 0.10000000149011612, 0]`},
				{"null", nil, `[null, 0.10000000149011612, 0]`},
				{"integer", int64(2), `[2, 0.10000000149011612, 0]`},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var got string
					require.NoError(t, stmt.QueryRowContext(ctx, "$[0]", tc.value, "$[last]", 0.1).Scan(&got))
					require.Equal(t, tc.want, got)
				})
			}
		})
	})
}
