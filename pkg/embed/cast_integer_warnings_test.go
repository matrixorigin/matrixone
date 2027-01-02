// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

const (
	wireClientDeprecateEOF uint32 = 1 << 24
	wireComQuery           byte   = 0x03
	wireComStmtExecute     byte   = 0x17
	wireComStmtClose       byte   = 0x19
)

type castWarningRow struct {
	Level   string
	Code    uint16
	Message string
}

// castWarningWireConn inspects MySQL server packets to assert wire warning_count
// directly on result-set EOF/OK terminators and DML OK packets.
type castWarningWireConn struct {
	net.Conn
	mu            sync.Mutex
	handshakeSeen bool
	deprecateEOF  bool
	readBuf       []byte
	packets       [][]byte
	stmtCloses    int
}

func (c *castWarningWireConn) Write(data []byte) (int, error) {
	c.mu.Lock()
	if !c.handshakeSeen && len(data) >= 8 && data[3] == 1 {
		flags := binary.LittleEndian.Uint32(data[4:8])
		c.deprecateEOF = flags&wireClientDeprecateEOF != 0
		c.handshakeSeen = true
	} else if len(data) >= 5 {
		switch data[4] {
		case wireComQuery, wireComStmtExecute:
			c.readBuf = c.readBuf[:0]
			c.packets = c.packets[:0]
		case wireComStmtClose:
			c.stmtCloses++
		}
	}
	c.mu.Unlock()
	return c.Conn.Write(data)
}

func (c *castWarningWireConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.mu.Lock()
		c.readBuf = append(c.readBuf, b[:n]...)
		for len(c.readBuf) >= 4 {
			pktLen := int(c.readBuf[0]) | int(c.readBuf[1])<<8 | int(c.readBuf[2])<<16
			if len(c.readBuf) < 4+pktLen {
				break
			}
			payload := append([]byte(nil), c.readBuf[4:4+pktLen]...)
			c.packets = append(c.packets, payload)
			c.readBuf = c.readBuf[4+pktLen:]
		}
		c.mu.Unlock()
	}
	return n, err
}

func skipWireLenEncInt(b []byte, pos int) (int, bool) {
	if pos >= len(b) {
		return 0, false
	}
	switch b[pos] {
	case 0xfc:
		if pos+3 > len(b) {
			return 0, false
		}
		return pos + 3, true
	case 0xfd:
		if pos+4 > len(b) {
			return 0, false
		}
		return pos + 4, true
	case 0xfe:
		if pos+9 > len(b) {
			return 0, false
		}
		return pos + 9, true
	case 0xfb:
		return 0, false
	default:
		return pos + 1, true
	}
}

func (c *castWarningWireConn) LastWarningCount(t *testing.T) uint16 {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.NotEmpty(t, c.packets, "expected at least one MySQL response packet")
	pkt := c.packets[len(c.packets)-1]
	require.NotEmpty(t, pkt, "empty MySQL response packet")
	switch {
	case pkt[0] == 0xfe && len(pkt) < 9 && !c.deprecateEOF:
		require.GreaterOrEqual(t, len(pkt), 5)
		return binary.LittleEndian.Uint16(pkt[1:3])
	case pkt[0] == 0x00 || (pkt[0] == 0xfe && c.deprecateEOF):
		pos, ok := skipWireLenEncInt(pkt, 1)
		require.True(t, ok, "invalid affected_rows length-encoded int")
		pos, ok = skipWireLenEncInt(pkt, pos)
		require.True(t, ok, "invalid last_insert_id length-encoded int")
		require.GreaterOrEqual(t, len(pkt), pos+4, "truncated OK/EOF packet")
		return binary.LittleEndian.Uint16(pkt[pos+2 : pos+4])
	default:
		t.Fatalf("unexpected MySQL terminator packet header 0x%02x (len=%d)", pkt[0], len(pkt))
		return 0
	}
}

func (c *castWarningWireConn) StmtCloseCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stmtCloses
}

func readShowWarnings(t *testing.T, ctx context.Context, conn *sql.Conn) []castWarningRow {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "SHOW WARNINGS")
	require.NoError(t, err)
	defer rows.Close()
	var out []castWarningRow
	for rows.Next() {
		var row castWarningRow
		require.NoError(t, rows.Scan(&row.Level, &row.Code, &row.Message))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}

const castWarningTimeout = 3 * time.Minute

func withCastWarningConn(t *testing.T, fn func(context.Context, ServiceOperator, string, *sql.Conn, *castWarningWireConn)) {
	t.Helper()
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), castWarningTimeout)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		wireCh := make(chan *castWarningWireConn, 1)
		network := fmt.Sprintf("cast-warn-%d", time.Now().UnixNano())
		mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			wrapped := &castWarningWireConn{Conn: raw}
			select {
			case wireCh <- wrapped:
				return wrapped, nil
			default:
				_ = raw.Close()
				return nil, fmt.Errorf("unexpected extra connection")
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

		var wire *castWarningWireConn
		select {
		case wire = <-wireCh:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		const dbName = "cast_integer_warnings_test"
		_, err = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName)
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "CREATE DATABASE "+dbName)
		require.NoError(t, err)
		defer func() {
			cleanup, stop := context.WithTimeout(t.Context(), castWarningTimeout)
			defer stop()
			if _, err := conn.ExecContext(cleanup, "DROP DATABASE IF EXISTS "+dbName); err != nil {
				t.Errorf("drop cast warning database: %v", err)
			}
		}()
		_, err = conn.ExecContext(ctx, "USE "+dbName)
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
		require.NoError(t, err)

		fn(ctx, cn, dbName, conn, wire)
	})
}

func TestCastIntegerTruncationWarnings(t *testing.T) {
	withCastWarningConn(t, func(ctx context.Context, cn ServiceOperator, dbName string, conn *sql.Conn, wire *castWarningWireConn) {
		t.Run("LiteralUnsignedAndSigned", func(t *testing.T) {
			t.Run("Cast5xUnsigned", func(t *testing.T) {
				var u uint64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('5x' AS UNSIGNED)").Scan(&u))
				require.EqualValues(t, 5, u)
				wc := wire.LastWarningCount(t)
				warns := readShowWarnings(t, ctx, conn)
				t.Logf("SELECT CAST('5x' AS UNSIGNED) => value=%d wire_warning_count=%d show_warnings=%v", u, wc, warns)
				require.EqualValues(t, 1, wc)
				require.Equal(t, []castWarningRow{{
					Level:   "Warning",
					Code:    1292,
					Message: "Truncated incorrect INTEGER value: '5x'",
				}}, warns)
			})

			t.Run("Cast12abcSigned", func(t *testing.T) {
				var s int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('12abc' AS SIGNED)").Scan(&s))
				require.EqualValues(t, 12, s)
				wc := wire.LastWarningCount(t)
				warns := readShowWarnings(t, ctx, conn)
				t.Logf("SELECT CAST('12abc' AS SIGNED) => value=%d wire_warning_count=%d show_warnings=%v", s, wc, warns)
				require.EqualValues(t, 1, wc)
				require.Equal(t, []castWarningRow{{
					Level:   "Warning",
					Code:    1292,
					Message: "Truncated incorrect INTEGER value: '12abc'",
				}}, warns)
			})

			t.Run("CastAndConvertMulti", func(t *testing.T) {
				var u2 uint64
				var s2 int64
				require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('5x' AS UNSIGNED), CONVERT('-7z', SIGNED)").Scan(&u2, &s2))
				require.EqualValues(t, 5, u2)
				require.EqualValues(t, -7, s2)
				wc := wire.LastWarningCount(t)
				warns := readShowWarnings(t, ctx, conn)
				require.EqualValues(t, 2, wc)
				require.Equal(t, []castWarningRow{
					{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '5x'"},
					{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '-7z'"},
				}, warns)
			})
		})

		t.Run("CleanControlsAndEdgeCases", func(t *testing.T) {
			var u uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('5' AS UNSIGNED)").Scan(&u))
			require.EqualValues(t, 5, u)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))

			var s int64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('  -12  ' AS SIGNED)").Scan(&s))
			require.EqualValues(t, -12, s)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))

			var nu, ns sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST(NULL AS UNSIGNED), CAST(NULL AS SIGNED)").Scan(&nu, &ns))
			require.False(t, nu.Valid)
			require.False(t, ns.Valid)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('-1' AS UNSIGNED)").Scan(&u))
			require.EqualValues(t, uint64(math.MaxUint64), u)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('-1x' AS UNSIGNED)").Scan(&u))
			require.EqualValues(t, uint64(math.MaxUint64), u)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '-1x'",
			}}, readShowWarnings(t, ctx, conn))

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CAST('99999999999999999999999x' AS UNSIGNED)").Scan(&u))
			require.EqualValues(t, uint64(math.MaxUint64), u)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '99999999999999999999999x'",
			}}, readShowWarnings(t, ctx, conn))

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT CASE WHEN FALSE THEN CAST('1x' AS SIGNED) ELSE CAST('  42 ' AS SIGNED) END").Scan(&s))
			require.EqualValues(t, 42, s)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))

			require.NoError(t, conn.QueryRowContext(ctx, "VALUES ROW(CAST('5x' AS SIGNED))").Scan(&s))
			require.EqualValues(t, 5, s)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '5x'",
			}}, readShowWarnings(t, ctx, conn))
		})

		t.Run("ColumnVectorEval", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "CREATE TABLE t_cast (id INT PRIMARY KEY, s VARCHAR(64))")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO t_cast VALUES (1, '5x'), (2, '  42  '), (3, NULL), (4, '12abc'), (5, '-1x'), (6, '0')")
			require.NoError(t, err)

			// Runtime vector CAST AS UNSIGNED
			var uRows []struct {
				id int
				v  sql.NullString
			}
			func() {
				rows, err := conn.QueryContext(ctx, "SELECT id, CAST(s AS UNSIGNED) FROM t_cast ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var id int
					var v sql.NullString
					require.NoError(t, rows.Scan(&id, &v))
					uRows = append(uRows, struct {
						id int
						v  sql.NullString
					}{id, v})
				}
				require.NoError(t, rows.Err())
			}()
			require.Equal(t, []struct {
				id int
				v  sql.NullString
			}{
				{1, sql.NullString{String: "5", Valid: true}},
				{2, sql.NullString{String: "42", Valid: true}},
				{3, sql.NullString{Valid: false}},
				{4, sql.NullString{String: "12", Valid: true}},
				{5, sql.NullString{String: "18446744073709551615", Valid: true}},
				{6, sql.NullString{String: "0", Valid: true}},
			}, uRows)
			require.EqualValues(t, 3, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '5x'"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '12abc'"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '-1x'"},
			}, readShowWarnings(t, ctx, conn))

			// Runtime vector CAST AS SIGNED
			var sRows []struct {
				id int
				v  sql.NullInt64
			}
			func() {
				rows, err := conn.QueryContext(ctx, "SELECT id, CAST(s AS SIGNED) FROM t_cast ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				for rows.Next() {
					var id int
					var v sql.NullInt64
					require.NoError(t, rows.Scan(&id, &v))
					sRows = append(sRows, struct {
						id int
						v  sql.NullInt64
					}{id, v})
				}
				require.NoError(t, rows.Err())
			}()
			require.Equal(t, []struct {
				id int
				v  sql.NullInt64
			}{
				{1, sql.NullInt64{Int64: 5, Valid: true}},
				{2, sql.NullInt64{Int64: 42, Valid: true}},
				{3, sql.NullInt64{Valid: false}},
				{4, sql.NullInt64{Int64: 12, Valid: true}},
				{5, sql.NullInt64{Int64: -1, Valid: true}},
				{6, sql.NullInt64{Int64: 0, Valid: true}},
			}, sRows)
			require.EqualValues(t, 3, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '5x'"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '12abc'"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '-1x'"},
			}, readShowWarnings(t, ctx, conn))

			// Clean + NULL rows only -> 0 warnings
			func() {
				rows, err := conn.QueryContext(ctx, "SELECT id, CAST(s AS SIGNED) FROM t_cast WHERE id IN (2, 3, 6) ORDER BY id")
				require.NoError(t, err)
				defer rows.Close()
				count := 0
				for rows.Next() {
					var id int
					var v sql.NullInt64
					require.NoError(t, rows.Scan(&id, &v))
					count++
				}
				require.NoError(t, rows.Err())
				require.Equal(t, 3, count)
			}()
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))
		})

		t.Run("PreparedStatements", func(t *testing.T) {
			beforeCloses := wire.StmtCloseCount()
			func() {
				stmtU, err := conn.PrepareContext(ctx, "SELECT CAST(? AS UNSIGNED)")
				require.NoError(t, err)
				defer func() { require.NoError(t, stmtU.Close()) }()
				var u uint64
				require.NoError(t, stmtU.QueryRowContext(ctx, "5x").Scan(&u))
				require.EqualValues(t, 5, u)
				require.EqualValues(t, 1, wire.LastWarningCount(t))
			}()
			require.Greater(t, wire.StmtCloseCount(), beforeCloses)
			// COM_STMT_CLOSE must preserve the previous EXECUTE diagnostics.
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '5x'",
			}}, readShowWarnings(t, ctx, conn))

			stmtS, err := conn.PrepareContext(ctx, "SELECT CAST(? AS SIGNED)")
			require.NoError(t, err)
			defer stmtS.Close()
			var s int64
			require.NoError(t, stmtS.QueryRowContext(ctx, "  42  ").Scan(&s))
			require.EqualValues(t, 42, s)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))

			require.NoError(t, stmtS.QueryRowContext(ctx, "12abc").Scan(&s))
			require.EqualValues(t, 12, s)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '12abc'",
			}}, readShowWarnings(t, ctx, conn))

			// Prepared DML executor reuse across strict -> non-strict sql_mode switch.
			_, err = conn.ExecContext(ctx, "CREATE TABLE prep_dst (v BIGINT)")
			require.NoError(t, err)
			prepIns, err := conn.PrepareContext(ctx, "INSERT INTO prep_dst VALUES (CAST(? AS UNSIGNED))")
			require.NoError(t, err)
			defer prepIns.Close()

			_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
			require.NoError(t, err)
			_, err = prepIns.ExecContext(ctx, "5x")
			var me *mysql.MySQLError
			require.True(t, errors.As(err, &me), "expected MySQLError, got %v", err)
			require.EqualValues(t, 1292, me.Number)
			require.Contains(t, me.Message, "'5x'")

			_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = ''")
			require.NoError(t, err)
			_, err = prepIns.ExecContext(ctx, "5x")
			require.NoError(t, err)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '5x'",
			}}, readShowWarnings(t, ctx, conn))
			_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
			require.NoError(t, err)
		})

		t.Run("StrictAndNonStrictDML", func(t *testing.T) {
			assertErr1292 := func(t *testing.T, err error, substr string) {
				t.Helper()
				var me *mysql.MySQLError
				require.True(t, errors.As(err, &me), "expected MySQLError, got %v", err)
				require.EqualValues(t, 1292, me.Number)
				require.Contains(t, me.Message, substr)
			}

			_, err := conn.ExecContext(ctx, "CREATE TABLE dst (v BIGINT)")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO dst VALUES (9)")
			require.NoError(t, err)

			_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO dst VALUES (CAST('5x' AS UNSIGNED))")
			assertErr1292(t, err, "'5x'")
			_, err = conn.ExecContext(ctx, "INSERT INTO dst SELECT CAST('12abc' AS SIGNED)")
			assertErr1292(t, err, "'12abc'")
			_, err = conn.ExecContext(ctx, "UPDATE dst SET v = CAST('5x' AS SIGNED)")
			assertErr1292(t, err, "'5x'")
			_, err = conn.ExecContext(ctx, "DELETE FROM dst WHERE v = CAST('9x' AS SIGNED)")
			assertErr1292(t, err, "'9x'")
			_, err = conn.ExecContext(ctx, "CREATE TABLE dst_ctas AS SELECT CAST('5x' AS UNSIGNED) AS v")
			assertErr1292(t, err, "'5x'")

			// IGNORE downgrades strict error to warning 1292.
			_, err = conn.ExecContext(ctx, "INSERT IGNORE INTO dst VALUES (CAST('5x' AS UNSIGNED))")
			require.NoError(t, err)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '5x'",
			}}, readShowWarnings(t, ctx, conn))

			_, err = conn.ExecContext(ctx, "UPDATE IGNORE dst SET v = CAST('12abc' AS SIGNED) WHERE v = 9")
			require.NoError(t, err)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '12abc'",
			}}, readShowWarnings(t, ctx, conn))

			// dst currently holds 2 rows ((12), (5)); evaluating the volatile cast
			// predicate for each scanned row emits 1 truncation warning per row.
			_, err = conn.ExecContext(ctx, "DELETE IGNORE FROM dst WHERE v = CAST('99x' AS SIGNED)")
			require.NoError(t, err)
			require.EqualValues(t, 2, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '99x'"},
				{Level: "Warning", Code: 1292, Message: "Truncated incorrect INTEGER value: '99x'"},
			}, readShowWarnings(t, ctx, conn))

			// Non-strict mode downgrades DML truncation to warning 1292.
			_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = ''")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO dst SELECT CAST('5x' AS UNSIGNED)")
			require.NoError(t, err)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '5x'",
			}}, readShowWarnings(t, ctx, conn))
		})

		t.Run("GroupConcat1260RegressionControl", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "SET SESSION group_concat_max_len = 4")
			require.NoError(t, err)
			var cut string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT GROUP_CONCAT(s ORDER BY id) FROM t_cast WHERE id IN (1, 4)").Scan(&cut))
			require.Equal(t, "5x,1", cut)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1260,
				Message: "Row 2 was cut by GROUP_CONCAT()",
			}}, readShowWarnings(t, ctx, conn))
		})

		t.Run("ReleasedAndFreshViewExpansion", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_ALL_TABLES'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CREATE TABLE src_v (s VARCHAR(8))")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO src_v VALUES ('5x')")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CREATE TABLE dst_v (n BIGINT)")
			require.NoError(t, err)

			// Persist a pre-upgrade released view (no integer_cast_diagnostics marker).
			const legacyBody = "SELECT CAST(s AS SIGNED) AS n, s FROM src_v"
			legacyDDL := "CREATE VIEW v_legacy AS " + legacyBody
			legacyRaw, err := json.Marshal(sqlplan.ViewData{
				Stmt:            legacyDDL,
				DefaultDatabase: dbName,
				SecurityType:    "DEFINER",
			})
			require.NoError(t, err)
			require.NotContains(t, string(legacyRaw), "integer_cast_diagnostics")
			createStoredTestView(t, ctx, cn, dbName, "v_legacy", legacyDDL, legacyRaw, []*plan.ColDef{
				{Name: "n", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_int64)}, Default: &plan.Default{NullAbility: true}},
				{Name: "s", Alg: plan.CompressType_Lz4, Typ: plan.Type{Id: int32(types.T_varchar), Width: 8}, Default: &plan.Default{NullAbility: true}},
			})

			// Create a freshly authored view on HEAD (opts in via integer_cast_diagnostics).
			_, err = conn.ExecContext(ctx, "CREATE VIEW v_fresh AS "+legacyBody)
			require.NoError(t, err)

			// Released view stays in legacy mode: SELECT emits 0 warnings and strict INSERT succeeds.
			var n int64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n FROM v_legacy").Scan(&n))
			require.EqualValues(t, 5, n)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))

			_, err = conn.ExecContext(ctx, "INSERT INTO dst_v SELECT n FROM v_legacy")
			require.NoError(t, err)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n FROM dst_v").Scan(&n))
			require.EqualValues(t, 5, n)

			// An outer freshly authored CAST over the released view still emits 1292.
			var u uint64
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n, CAST(s AS UNSIGNED) FROM v_legacy").Scan(&n, &u))
			require.EqualValues(t, 5, n)
			require.EqualValues(t, 5, u)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '5x'",
			}}, readShowWarnings(t, ctx, conn))

			// Freshly authored view opts in: SELECT emits 1292 and strict INSERT fails with 1292.
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n FROM v_fresh").Scan(&n))
			require.EqualValues(t, 5, n)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			require.Equal(t, []castWarningRow{{
				Level:   "Warning",
				Code:    1292,
				Message: "Truncated incorrect INTEGER value: '5x'",
			}}, readShowWarnings(t, ctx, conn))

			_, err = conn.ExecContext(ctx, "INSERT INTO dst_v SELECT n FROM v_fresh")
			var me *mysql.MySQLError
			require.True(t, errors.As(err, &me), "expected MySQLError 1292, got %v", err)
			require.EqualValues(t, 1292, me.Number)
			require.Contains(t, me.Message, "'5x'")

			// Database clone preserves legacy mode for v_legacy and diagnostic mode for v_fresh.
			const cloneDB = "cast_integer_warnings_clone"
			_, err = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+cloneDB)
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, fmt.Sprintf("DATA BRANCH CREATE DATABASE %s FROM %s", cloneDB, dbName))
			require.NoError(t, err)
			defer func() {
				_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+cloneDB)
			}()

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n FROM "+cloneDB+".v_legacy").Scan(&n))
			require.EqualValues(t, 5, n)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))
			_, err = conn.ExecContext(ctx, "INSERT INTO "+cloneDB+".dst_v SELECT n FROM "+cloneDB+".v_legacy")
			require.NoError(t, err)
			require.EqualValues(t, 0, wire.LastWarningCount(t))

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n FROM "+cloneDB+".v_fresh").Scan(&n))
			require.EqualValues(t, 5, n)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			_, err = conn.ExecContext(ctx, "INSERT INTO "+cloneDB+".dst_v SELECT n FROM "+cloneDB+".v_fresh")
			me = nil
			require.True(t, errors.As(err, &me), "expected MySQLError 1292 on cloned fresh view, got %v", err)
			require.EqualValues(t, 1292, me.Number)

			// Account snapshot restore preserves legacy mode for v_legacy and diagnostic mode for v_fresh.
			const snapName = "sp_cast_view_compat"
			_, err = conn.ExecContext(ctx, "DROP SNAPSHOT IF EXISTS "+snapName)
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CREATE SNAPSHOT "+snapName+" FOR ACCOUNT sys")
			require.NoError(t, err)
			defer func() {
				_, _ = conn.ExecContext(ctx, "DROP SNAPSHOT IF EXISTS "+snapName)
			}()
			_, err = conn.ExecContext(ctx, "DROP VIEW v_legacy")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "DROP VIEW v_fresh")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, fmt.Sprintf("RESTORE DATABASE %s{snapshot='%s'}", dbName, snapName))
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "USE "+dbName)
			require.NoError(t, err)

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n FROM v_legacy").Scan(&n))
			require.EqualValues(t, 5, n)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))
			_, err = conn.ExecContext(ctx, "INSERT INTO dst_v SELECT n FROM v_legacy")
			require.NoError(t, err)
			require.EqualValues(t, 0, wire.LastWarningCount(t))

			require.NoError(t, conn.QueryRowContext(ctx, "SELECT n FROM v_fresh").Scan(&n))
			require.EqualValues(t, 5, n)
			require.EqualValues(t, 1, wire.LastWarningCount(t))
			_, err = conn.ExecContext(ctx, "INSERT INTO dst_v SELECT n FROM v_fresh")
			me = nil
			require.True(t, errors.As(err, &me), "expected MySQLError 1292 on restored fresh view, got %v", err)
			require.EqualValues(t, 1292, me.Number)
		})

		t.Run("SQLOnlyLegacyCheckLikeRecovery", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_ALL_TABLES'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CREATE TABLE src_c_template (s VARCHAR(8))")
			require.NoError(t, err)

			// Persist a v4.1.6-style table whose CHECK exists only in rel_createsql (TableDef.Checks empty).
			const legacyCheckSQL = "CREATE TABLE src_c (s VARCHAR(8), CONSTRAINT c CHECK (CAST(s AS SIGNED) > 0))"
			createStoredLegacyCheckTable(t, ctx, cn, dbName, "src_c_template", "src_c", legacyCheckSQL)

			_, err = conn.ExecContext(ctx, "CREATE TABLE dst_c LIKE src_c")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO dst_c VALUES ('5x')")
			require.NoError(t, err)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))
			var gotS string
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT s FROM dst_c").Scan(&gotS))
			require.Equal(t, "5x", gotS)

			// The recovered CHECK still enforces its predicate (`0 > 0` fails).
			_, err = conn.ExecContext(ctx, "INSERT INTO dst_c VALUES ('0x')")
			require.Error(t, err)
			var me *mysql.MySQLError
			if errors.As(err, &me) {
				require.NotEqualValues(t, 1292, me.Number)
			}

			// Freshly authored CHECK keeps diagnostic provenance across LIKE and rejects '5x' with 1292.
			_, err = conn.ExecContext(ctx, "CREATE TABLE src_c_fresh (s VARCHAR(8), CONSTRAINT c CHECK (CAST(s AS SIGNED) > 0))")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "CREATE TABLE dst_c_fresh LIKE src_c_fresh")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO dst_c_fresh VALUES ('5x')")
			me = nil
			require.True(t, errors.As(err, &me), "expected MySQLError 1292 on fresh CHECK LIKE target, got %v", err)
			require.EqualValues(t, 1292, me.Number)
			require.Contains(t, me.Message, "'5x'")
		})

		t.Run("ExternalTableFilePruningDiagnosticCast", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
			require.NoError(t, err)
			dir := t.TempDir()
			keepPath := filepath.Join(dir, "keep.csv")
			emptyPath := filepath.Join(dir, "empty.csv")
			dropPath := filepath.Join(dir, "drop.csv")
			require.NoError(t, os.WriteFile(keepPath, []byte("1\n2\n"), 0600))
			require.NoError(t, os.WriteFile(emptyPath, []byte(""), 0600))
			require.NoError(t, os.WriteFile(dropPath, []byte("99\n"), 0600))

			createExt := func(name, path string) {
				t.Helper()
				escapedPath := strings.ReplaceAll(strings.ReplaceAll(path, `\`, `\\`), `'`, `''`)
				ddl := "CREATE EXTERNAL TABLE " + name + " (id INT) INFILE{'filepath'='" + escapedPath + "','format'='csv'} FIELDS TERMINATED BY ',' LINES TERMINATED BY '\n'"
				_, err := conn.ExecContext(ctx, ddl)
				require.NoError(t, err)
			}
			createExt("ext_multi", keepPath)
			createExt("ext_empty", emptyPath)
			createExt("ext_glob", filepath.Join(dir, "*.csv"))

			readIDs := func(query string) []int {
				t.Helper()
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				var ids []int
				for rows.Next() {
					var id int
					require.NoError(t, rows.Scan(&id))
					ids = append(ids, id)
				}
				require.NoError(t, rows.Err())
				return ids
			}

			// Single candidate file with multiple rows: residual evaluates once per row.
			ids := readIDs("SELECT id FROM ext_multi WHERE CAST(CONCAT('5x', __mo_filepath) AS SIGNED) = 5 ORDER BY id")
			require.Equal(t, []int{1, 2}, ids)
			require.EqualValues(t, 2, wire.LastWarningCount(t))
			warns := readShowWarnings(t, ctx, conn)
			require.Len(t, warns, 2)
			for _, w := range warns {
				require.Equal(t, "Warning", w.Level)
				require.EqualValues(t, 1292, w.Code)
				require.Contains(t, w.Message, "Truncated incorrect INTEGER value: '5x")
			}

			// Empty candidate file: residual evaluates 0 rows -> 0 warnings and no strict DML error.
			ids = readIDs("SELECT id FROM ext_empty WHERE CAST(CONCAT('5x', __mo_filepath) AS SIGNED) = 5")
			require.Empty(t, ids)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			require.Empty(t, readShowWarnings(t, ctx, conn))
			_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_ALL_TABLES'")
			require.NoError(t, err)
			_, err = conn.ExecContext(ctx, "INSERT INTO dst_v SELECT id FROM ext_empty WHERE CAST(CONCAT('5x', __mo_filepath) AS SIGNED) = 5")
			require.NoError(t, err)
			require.EqualValues(t, 0, wire.LastWarningCount(t))
			_, err = conn.ExecContext(ctx, "SET SESSION sql_mode = 'STRICT_TRANS_TABLES'")
			require.NoError(t, err)

			// Combined pure + diagnostic predicate: pure LIKE prunes drop.csv/empty.csv,
			// diagnostic CAST runs on keep.csv's 2 rows.
			ids = readIDs("SELECT id FROM ext_glob WHERE __mo_filepath LIKE '%keep.csv' AND CAST(CONCAT('5x', __mo_filepath) AS SIGNED) = 5 ORDER BY id")
			require.Equal(t, []int{1, 2}, ids)
			require.EqualValues(t, 2, wire.LastWarningCount(t))
			warns = readShowWarnings(t, ctx, conn)
			require.Len(t, warns, 2)
			for _, w := range warns {
				require.EqualValues(t, 1292, w.Code)
			}

			// Combined pure OR diagnostic predicate stays in residual and returns rows from both files.
			ids = readIDs("SELECT id FROM ext_glob WHERE __mo_filepath LIKE '%drop.csv' OR CAST(CONCAT('5x', __mo_filepath) AS SIGNED) = 5 ORDER BY id")
			require.Equal(t, []int{1, 2, 99}, ids)
		})
	})
}

func createStoredLegacyCheckTable(t *testing.T, ctx context.Context, cn ServiceOperator, database, templateName, tableName, legacyCreateSQL string) {
	t.Helper()
	svc := cn.RawService().(cnservice.Service)
	txnCtx := defines.AttachAccountId(ctx, 0)
	txnOp, err := svc.GetTxnClient().New(txnCtx, svc.GetTxnClient().GetLatestCommitTS())
	require.NoError(t, err)
	committed := false
	defer func() {
		if !committed {
			_ = txnOp.Rollback(txnCtx)
		}
	}()
	require.NoError(t, svc.GetEngine().New(txnCtx, txnOp))
	dbHandle, err := svc.GetEngine().Database(txnCtx, database, txnOp)
	require.NoError(t, err)
	rel, err := dbHandle.Relation(txnCtx, templateName, nil)
	require.NoError(t, err)
	tableDef := sqlplan.DeepCopyTableDef(rel.CopyTableDef(txnCtx), true)
	tableDef.TblId = 0
	tableDef.Name = tableName
	tableDef.Checks = nil
	tableDef.Createsql = legacyCreateSQL
	replacedCreateSQL := false
	for _, def := range tableDef.Defs {
		if props := def.GetProperties(); props != nil {
			for _, prop := range props.Properties {
				if prop.Key == catalog.SystemRelAttr_CreateSQL {
					prop.Value = legacyCreateSQL
					replacedCreateSQL = true
				}
			}
		}
	}
	if !replacedCreateSQL {
		tableDef.Defs = append(tableDef.Defs, &plan.TableDef_DefType{
			Def: &plan.TableDef_DefType_Properties{
				Properties: &plan.PropertiesDef{
					Properties: []*plan.Property{
						{Key: catalog.SystemRelAttr_CreateSQL, Value: legacyCreateSQL},
					},
				},
			},
		})
	}
	exeCols := engine.PlanColsToExeCols(tableDef.Cols)
	exeDefs, _, err := engine.PlanDefsToExeDefs(tableDef)
	require.NoError(t, err)
	createCtx := context.WithValue(txnCtx, defines.SqlKey{}, legacyCreateSQL)
	require.NoError(t, dbHandle.Create(createCtx, tableName, append(exeCols, exeDefs...)))
	require.NoError(t, txnOp.Commit(txnCtx))
	committed = true
	_, err = svc.GetTxnClient().WaitLogTailAppliedAt(txnCtx, txnOp.Txn().CommitTS)
	require.NoError(t, err)
}
