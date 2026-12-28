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

package issues

import (
	"context"
	"fmt"
	"math"
	"net"
	"sync"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
)

// issue26725BitTypeConn rewrites one prepared execute packet after the driver
// has encoded it. This keeps the test on the real COM_STMT_EXECUTE path while
// forcing the second parameter to use MYSQL_TYPE_BIT, which the driver does
// not normally emit for an int64 binding.
type issue26725BitTypeConn struct {
	net.Conn

	mu         sync.Mutex
	rewriteBit bool
	rewritten  bool
}

func (c *issue26725BitTypeConn) rewriteNextBitExecute() {
	c.mu.Lock()
	c.rewriteBit = true
	c.rewritten = false
	c.mu.Unlock()
}

func (c *issue26725BitTypeConn) wasRewritten() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rewritten
}

func (c *issue26725BitTypeConn) Write(data []byte) (int, error) {
	c.mu.Lock()
	if c.rewriteBit {
		modified := append([]byte(nil), data...)
		if issue26725RewriteSecondParamAsBit(modified) {
			data = modified
			c.rewriteBit = false
			c.rewritten = true
		}
	}
	c.mu.Unlock()
	return c.Conn.Write(data)
}

func issue26725RewriteSecondParamAsBit(data []byte) bool {
	const (
		packetHeaderSize = 4
		stmtExecute      = 0x17
		paramCount       = 2
	)

	for pos := 0; pos+packetHeaderSize <= len(data); {
		payloadLen := int(data[pos]) | int(data[pos+1])<<8 | int(data[pos+2])<<16
		end := pos + packetHeaderSize + payloadLen
		if end > len(data) {
			return false
		}
		payload := data[pos+packetHeaderSize : end]
		const nullBitmapLen = (paramCount + 7) / 8
		const executeHeaderLen = 1 + 4 + 1 + 4
		newTypesFlagPos := executeHeaderLen + nullBitmapLen
		typesStart := newTypesFlagPos + 1
		secondTypePos := typesStart + 2
		if len(payload) > secondTypePos &&
			payload[0] == stmtExecute &&
			payload[newTypesFlagPos] == 1 &&
			payload[secondTypePos] == byte(defines.MYSQL_TYPE_LONGLONG) {
			payload[secondTypePos] = byte(defines.MYSQL_TYPE_BIT)
			return true
		}
		pos = end
	}
	return false
}

// TestIssue26725PreparedBit64Numeric exercises the same binary prepared
// statement path used by numeric client bindings, including the legacy
// flink-cdc sink's PreparedStatement.setLong() BIT(64) payloads.
func TestIssue26725PreparedBit64Numeric(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		cn := testutils.RequireCN(t, c, 0)
		port := cn.GetServiceConfig().CN.Frontend.Port
		var connMu sync.Mutex
		var bitConn *issue26725BitTypeConn
		mysqlDriver.RegisterDialContext("issue26725bit", func(ctx context.Context, addr string) (net.Conn, error) {
			conn, dialErr := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if dialErr != nil {
				return nil, dialErr
			}
			wrapped := &issue26725BitTypeConn{Conn: conn}
			connMu.Lock()
			bitConn = wrapped
			connMu.Unlock()
			return wrapped, nil
		})
		db := testutils.OpenMySQL(t, fmt.Sprintf(
			"dump:111@issue26725bit(127.0.0.1:%d)/?interpolateParams=false", port))
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		defer db.Close()

		const dbName = "issue_26725_prepared_bit64"
		execSQLMaybe(t, ctx, db, "drop database if exists "+dbName)
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cleanupCancel()
			execSQLMaybe(t, cleanupCtx, db, "drop database if exists "+dbName)
		}()
		testutils.RequireExec(t, ctx, db, "create database "+dbName)
		testutils.RequireExec(t, ctx, db,
			"create table "+dbName+".t64(id bigint primary key, b bit(64))")
		testutils.RequireExec(t, ctx, db,
			"create table "+dbName+".sql_prepare_t64(id bigint primary key, b bit(64))")
		testutils.RequireExec(t, ctx, db,
			"prepare issue26725_sql_prepare from 'insert into "+dbName+".sql_prepare_t64 values (?, ?)' ")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 9, @issue26725_bit = 5.0")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_sql_prepare using @issue26725_id, @issue26725_bit")
		defer execSQLMaybe(t, context.Background(), db, "deallocate prepare issue26725_sql_prepare")
		var sqlPrepareBitValue string
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(b as unsigned) from "+dbName+".sql_prepare_t64 where id = 9").Scan(&sqlPrepareBitValue))
		require.Equal(t, "5", sqlPrepareBitValue)

		stmt := testutils.RequirePrepare(t, ctx, db, "insert into "+dbName+".t64(id, b) values (?, ?), (?, ?), (?, ?), (?, ?), (?, ?)")
		defer stmt.Close()
		_, err := stmt.ExecContext(ctx,
			int64(1), int64(-6109877384019645241),
			int64(2), int64(-1),
			int64(3), int64(5),
			int64(4), uint64(5),
			int64(5), uint64(math.MaxUint64))
		require.NoError(t, err)

		rows, err := db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 order by id")
		require.NoError(t, err)
		defer rows.Close()
		for _, expected := range []string{
			"12336866689689906375", "18446744073709551615", "5", "5", "18446744073709551615",
		} {
			require.True(t, rows.Next())
			var actual string
			require.NoError(t, rows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())

		singleStmt := testutils.RequirePrepare(t, ctx, db, "insert into "+dbName+".t64(id, b) values (?, ?)")
		defer singleStmt.Close()
		_, err = singleStmt.ExecContext(ctx, int64(6), "5")
		require.NoError(t, err)
		var stringValue string
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id = 6").Scan(&stringValue))
		require.Equal(t, "53", stringValue)

		// Specializing the integer assignment must not materialize the sibling
		// BIT parameter as a metadata-free TEXT literal.
		_, err = singleStmt.ExecContext(ctx, int64(99), float64(5.0))
		require.NoError(t, err)
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id = 99").Scan(&stringValue))
		require.Equal(t, "5", stringValue)
		connMu.Lock()
		capturedConn := bitConn
		connMu.Unlock()
		require.NotNil(t, capturedConn)
		capturedConn.rewriteNextBitExecute()
		_, err = singleStmt.ExecContext(ctx, int64(7), int64(5))
		require.NoError(t, err)
		require.True(t, capturedConn.wasRewritten(), "test did not send MYSQL_TYPE_BIT on COM_STMT_EXECUTE")
		var wireBitValue string
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id = 7").Scan(&wireBitValue))
		require.Equal(t, "5", wireBitValue)
		// The driver still believes the parameter type is LONGLONG, so this
		// execution sends new_params_bound_flag=0. The server must reuse the
		// cached MYSQL_TYPE_BIT metadata from the previous packet.
		_, err = singleStmt.ExecContext(ctx, int64(8), int64(6))
		require.NoError(t, err)
		var reusedWireBitValue string
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id = 8").Scan(&reusedWireBitValue))
		require.Equal(t, "6", reusedWireBitValue)
		_, err = singleStmt.ExecContext(ctx, int64(33), "-6109877384019645241")
		require.ErrorContains(t, err, "data out of range")

		// Rebinding the same statement as DOUBLE must refresh string provenance
		// and use numeric rather than ASCII byte semantics.
		_, err = singleStmt.ExecContext(ctx, int64(40), float64(5))
		require.NoError(t, err)
		var floatValue string
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id = 40").Scan(&floatValue))
		require.Equal(t, "5", floatValue)

		// SQL PREPARE/EXECUTE must preserve the numeric type of user variables too.
		testutils.RequireExec(t, ctx, db,
			"prepare issue26725_sql from 'insert into "+dbName+".t64(id, b) values (?, ?)'")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 9, @issue26725_bit = 5.0")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_sql using @issue26725_id, @issue26725_bit")
		var sqlPrepareValue string
		require.NoError(t, db.QueryRowContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id = 9").Scan(&sqlPrepareValue))
		require.Equal(t, "5", sqlPrepareValue)

		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 10, @issue26725_bit = 5")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_sql using @issue26725_id, @issue26725_bit")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 11, @issue26725_bit = '5'")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_sql using @issue26725_id, @issue26725_bit")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 12, @issue26725_bit = true")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_sql using @issue26725_id, @issue26725_bit")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 13, @issue26725_bit = b'101'")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_sql using @issue26725_id, @issue26725_bit")
		rows, err = db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id between 10 and 13 order by id")
		require.NoError(t, err)
		defer rows.Close()
		for _, expected := range []string{"5", "53", "1", "5"} {
			require.True(t, rows.Next())
			var actual string
			require.NoError(t, rows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		testutils.RequireExec(t, ctx, db, "deallocate prepare issue26725_sql")

		// Direct user-variable expressions use a different executor from
		// EXECUTE USING and must preserve the same source conversion semantics.
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 14, @issue26725_bit = 5.0")
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) values (@issue26725_id, @issue26725_bit)")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 15, @issue26725_bit = '5'")
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) values (@issue26725_id, @issue26725_bit)")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 16, @issue26725_bit = true")
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) values (@issue26725_id, @issue26725_bit)")
		rows, err = db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id between 14 and 16 order by id")
		require.NoError(t, err)
		defer rows.Close()
		for _, expected := range []string{"5", "53", "1"} {
			require.True(t, rows.Next())
			var actual string
			require.NoError(t, rows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())

		// Prepared multi-assignment SET uses an evaluate/apply transaction in the
		// frontend. Each assignment must retain its own source category across that
		// staging step, including when the same statement is rebound to text.
		setStmt := testutils.RequirePrepare(t, ctx, db, "set @issue26725_id = ?, @issue26725_bit = ?")
		defer setStmt.Close()
		_, err = setStmt.ExecContext(ctx, int64(17), float64(5))
		require.NoError(t, err)
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) values (@issue26725_id, @issue26725_bit)")
		rollbackStmt := testutils.RequirePrepare(t, ctx, db, "set @issue26725_bit = ?, @issue26725_failure = "+
			"(select id from "+dbName+".t64 where id in (1, 2))")
		defer rollbackStmt.Close()
		_, err = rollbackStmt.ExecContext(ctx, "5")
		require.Error(t, err)
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) values (19, @issue26725_bit)")
		_, err = setStmt.ExecContext(ctx, int64(18), "5")
		require.NoError(t, err)
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) values (@issue26725_id, @issue26725_bit)")
		rows, err = db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id between 17 and 19 order by id")
		require.NoError(t, err)
		defer rows.Close()
		for _, expected := range []string{"5", "53", "5"} {
			require.True(t, rows.Next())
			var actual string
			require.NoError(t, rows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())

		// Transparent SELECT/derived-table shapes must not erase provenance, while
		// an explicit cast to CHAR must deliberately switch back to byte semantics.
		derivedStmt := testutils.RequirePrepare(t, ctx, db, "insert into "+dbName+".t64(id, b) select ?, x from (select ? as x) d")
		defer derivedStmt.Close()
		_, err = derivedStmt.ExecContext(ctx, int64(20), float64(5))
		require.NoError(t, err)
		_, err = derivedStmt.ExecContext(ctx, int64(21), "5")
		require.NoError(t, err)
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 22, @issue26725_bit = 5.0")
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) select id, x from "+
				"(select @issue26725_id as id, @issue26725_bit as x) d")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 23, @issue26725_bit = '5'")
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) select id, x from "+
				"(select @issue26725_id as id, @issue26725_bit as x) d")
		castSetStmt := testutils.RequirePrepare(t, ctx, db, "set @issue26725_id = ?, @issue26725_bit = cast(? as char)")
		defer castSetStmt.Close()
		_, err = castSetStmt.ExecContext(ctx, int64(24), float64(5))
		require.NoError(t, err)
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) values (@issue26725_id, @issue26725_bit)")
		rows, err = db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id between 20 and 24 order by id")
		require.NoError(t, err)
		defer rows.Close()
		for _, expected := range []string{"5", "53", "5", "53", "53"} {
			require.True(t, rows.Next())
			var actual string
			require.NoError(t, rows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())

		// Derived VALUES and ON DUPLICATE KEY UPDATE bind assignment markers
		// through separate numeric-context entry points. Reusing each statement
		// across source domains must keep the same BIT assignment semantics.
		testutils.RequireExec(t, ctx, db, "insert into "+dbName+".t64(id, b) values (933, 0)")
		upsertStmt, err := db.PrepareContext(ctx,
			"insert into "+dbName+".t64(id, b) values (?, 0) on duplicate key update b = ?")
		require.NoError(t, err)
		defer upsertStmt.Close()
		for _, tc := range []struct {
			value any
			want  string
		}{
			{value: float64(5), want: "5"},
			{value: "5", want: "53"},
			{value: float64(6), want: "6"},
		} {
			_, err = upsertStmt.ExecContext(ctx, int64(933), tc.value)
			require.NoError(t, err)
			var actual string
			require.NoError(t, db.QueryRowContext(ctx,
				"select cast(b as unsigned) from "+dbName+".t64 where id = 933").Scan(&actual))
			require.Equal(t, tc.want, actual)
		}
		derivedValuesStmt, err := db.PrepareContext(ctx,
			"insert into "+dbName+".t64(id, b) select ?, x from (values row(?)) as d(x)")
		require.NoError(t, err)
		defer derivedValuesStmt.Close()
		for _, tc := range []struct {
			id    int64
			value any
			want  string
		}{
			{id: 930, value: float64(5), want: "5"},
			{id: 931, value: "5", want: "53"},
			{id: 932, value: float64(6), want: "6"},
		} {
			_, err = derivedValuesStmt.ExecContext(ctx, tc.id, tc.value)
			require.NoError(t, err)
			var actual string
			require.NoError(t, db.QueryRowContext(ctx,
				"select cast(b as unsigned) from "+dbName+".t64 where id = ?", tc.id).Scan(&actual))
			require.Equal(t, tc.want, actual)
		}

		// Aggregates materialize a new result vector. Aggregates that return an
		// unchanged input value must preserve numeric-vs-string source semantics
		// across that boundary for both protocol and SQL prepared statements.
		materializedStmt := testutils.RequirePrepare(t, ctx, db, "insert into "+dbName+".t64(id, b) select ?, min(?) from "+dbName+".t64")
		defer materializedStmt.Close()
		_, err = materializedStmt.ExecContext(ctx, int64(25), float64(5))
		require.NoError(t, err)
		_, err = materializedStmt.ExecContext(ctx, int64(26), "5")
		require.NoError(t, err)
		windowStmt := testutils.RequirePrepare(t, ctx, db, "insert into "+dbName+".t64(id, b) select ?, min(?) over() from "+dbName+".t64 limit 1")
		defer windowStmt.Close()
		_, err = windowStmt.ExecContext(ctx, int64(27), float64(5))
		require.NoError(t, err)
		_, err = windowStmt.ExecContext(ctx, int64(28), "5")
		require.NoError(t, err)

		testutils.RequireExec(t, ctx, db,
			"prepare issue26725_agg from 'insert into "+dbName+
				".t64(id, b) select ?, min(?) from "+dbName+".t64'")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 29, @issue26725_bit = 5.0")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_agg using @issue26725_id, @issue26725_bit")
		testutils.RequireExec(t, ctx, db, "set @issue26725_id = 30, @issue26725_bit = '5'")
		testutils.RequireExec(t, ctx, db,
			"execute issue26725_agg using @issue26725_id, @issue26725_bit")
		testutils.RequireExec(t, ctx, db, "deallocate prepare issue26725_agg")
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) select 31, min(5.0) from "+dbName+".t64")
		testutils.RequireExec(t, ctx, db,
			"insert into "+dbName+".t64(id, b) select 32, min('5') from "+dbName+".t64")

		rows, err = db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id between 25 and 32 order by id")
		require.NoError(t, err)
		defer rows.Close()
		for _, expected := range []string{"5", "53", "5", "53", "5", "53", "5", "53"} {
			require.True(t, rows.Next())
			var actual string
			require.NoError(t, rows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		// Stored-procedure locals are string-backed at runtime for DECIMAL and
		// YEAR, so EXECUTE USING must use the declaration from the same scope.
		testutils.RequireExec(t, ctx, db,
			"create procedure "+dbName+".issue26725_local_types() 'begin "+
				"declare d decimal(10,2) default 5.00; "+
				"declare y year default 2024; "+
				"declare s varchar(8) default ''5''; "+
				"prepare issue26725_local from ''insert into "+dbName+
				".t64(id, b) values (33, ?), (34, ?), (35, ?)''; "+
				"execute issue26725_local using @d, @y, @s; "+
				"deallocate prepare issue26725_local; end'")
		testutils.RequireExec(t, ctx, db, "call "+dbName+".issue26725_local_types()")
		rows, err = db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t64 where id between 33 and 35 order by id")
		require.NoError(t, err)
		defer rows.Close()
		for _, expected := range []string{"5", "2024", "53"} {
			require.True(t, rows.Next())
			var actual string
			require.NoError(t, rows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())

		testutils.RequireExec(t, ctx, db,
			"create table "+dbName+".t63(id bigint primary key, b bit(63))")
		narrowStmt := testutils.RequirePrepare(t, ctx, db, "insert into "+dbName+".t63(id, b) values (?, ?)")
		defer narrowStmt.Close()
		_, err = narrowStmt.ExecContext(ctx, int64(1), int64(-1))
		require.ErrorContains(t, err, "data out of range")

		testutils.RequireExec(t, ctx, db,
			"create table "+dbName+".t3(id bigint primary key, b bit(3))")
		ignoreStmt := testutils.RequirePrepare(t, ctx, db, "insert ignore into "+dbName+".t3(id, b) values (?, ?), (?, ?)")
		defer ignoreStmt.Close()
		_, err = ignoreStmt.ExecContext(ctx,
			int64(1), int64(8),
			int64(2), int64(-1))
		require.NoError(t, err)

		ignoreRows, err := db.QueryContext(ctx,
			"select cast(b as unsigned) from "+dbName+".t3 order by id")
		require.NoError(t, err)
		defer ignoreRows.Close()
		for _, expected := range []string{"7", "0"} {
			require.True(t, ignoreRows.Next())
			var actual string
			require.NoError(t, ignoreRows.Scan(&actual))
			require.Equal(t, expected, actual)
		}
		require.False(t, ignoreRows.Next())
		require.NoError(t, ignoreRows.Err())
		require.NoError(t, ignoreRows.Close())
	})
}
