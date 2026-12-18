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
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

type insertOKConn struct {
	net.Conn
	packet *bytes.Buffer
}

func (c *insertOKConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.packet != nil {
		c.packet.Write(p[:n])
	}
	return n, err
}

func checkInsertOK(t *testing.T, ctx context.Context, conn *sql.Conn, wire *insertOKConn, stmt, info string, affectedRows, warnings int) {
	t.Helper()
	var packet bytes.Buffer
	wire.packet = &packet
	result, err := conn.ExecContext(ctx, stmt)
	wire.packet = nil
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, affectedRows, affected)
	payload := packet.Bytes()
	// The small affected-row count and zero insert ID each occupy one byte.
	require.GreaterOrEqual(t, len(payload), 11)
	require.Equal(t, len(payload)-4, int(payload[0])|int(payload[1])<<8|int(payload[2])<<16)
	require.Equal(t, []byte{0, byte(affectedRows), 0}, payload[4:7])
	require.EqualValues(t, warnings, binary.LittleEndian.Uint16(payload[9:11]))
	if len(payload) == 11 {
		require.Empty(t, info)
	} else {
		require.Len(t, payload, 12+len(info))
		require.EqualValues(t, len(info), payload[11])
		require.Equal(t, info, string(payload[12:]))
	}
}

func TestInsertIgnoreWireDiagnostics(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		cfg := mysql.NewConfig()
		cfg.User, cfg.Passwd = "dump", "111"
		cfg.Net = "insert_ignore_wire"
		cfg.Addr = fmt.Sprintf("127.0.0.1:%d", cn.GetServiceConfig().CN.Frontend.Port)
		var wire *insertOKConn
		mysql.RegisterDialContext(cfg.Net, func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			wire = &insertOKConn{Conn: conn}
			return wire, nil
		})
		defer mysql.DeregisterDialContext(cfg.Net)
		db, err := sql.Open("mysql", cfg.FormatDSN())
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, "%s", stmt)
		}
		exec(t, "create database insert_ignore_wire")
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			_, err := conn.ExecContext(cleanup, "drop database insert_ignore_wire")
			require.NoError(t, err)
		}()
		for _, stmt := range []string{
			"use insert_ignore_wire",
			"set foreign_key_checks = 1",
			"create table parent (id int primary key)",
			"insert into parent values (1)",
			"create table child (id int primary key, pid int, foreign key(pid) references parent(id))",
			"create table ordered_child (id int primary key, pid int, v int unique, key idx_pid(pid), foreign key(pid) references parent(id))",
			"insert into ordered_child values (1,1,10)",
			"create table target (id int primary key, v bigint)",
			"insert into target values (1,0)",
			"create table source (id int primary key, v varchar(10))",
			"insert into source values (1,'0'),(2,'5x'),(3,'6y')",
			"create table checked (id int primary key, v int not null check(v >= 0))",
			"create table checked_child (id int primary key, pid int, v int check(v > 0), foreign key(pid) references parent(id))",
		} {
			exec(t, stmt)
		}

		for _, limit := range []int{64, 0} {
			t.Run(fmt.Sprintf("failed duplicate max_error_count=%d", limit), func(t *testing.T) {
				exec(t, fmt.Sprintf("set max_error_count = %d", limit))
				_, err := conn.ExecContext(ctx, "insert into target values (1,0)")
				var duplicate *mysql.MySQLError
				require.ErrorAs(t, err, &duplicate)
				require.EqualValues(t, 1062, duplicate.Number)
				var total int
				require.NoError(t, conn.QueryRowContext(ctx, "select @@warning_count").Scan(&total))
				require.Equal(t, 1, total)
			})
		}

		for _, tc := range []struct {
			name, stmt, info       string
			limit, affected, total int
			codes                  []int
		}{
			{"FK", "insert ignore into child values (15,1),(11,2)", "Records: 2  Duplicates: 1  Warnings: 1", 64, 1, 1, []int{1452}},
			{"PK and FK", "insert ignore into child values (12,1),(10,1),(11,2)", "Records: 3  Duplicates: 2  Warnings: 2", 64, 1, 2, []int{1062, 1452}},
			{"same row PK and FK", "insert ignore into ordered_child values (1,999,20)", "", 64, 0, 1, []int{1062}},
			{"same row unique and FK", "insert ignore into ordered_child values (2,999,10)", "", 64, 0, 1, []int{1062}},
			{"FK rejection leaves its keys available", "insert ignore into ordered_child values (2,999,20),(2,1,20),(2,999,30)", "Records: 3  Duplicates: 2  Warnings: 2", 64, 1, 2, []int{1452, 1062}},

			{"single CHECK before FK", "insert ignore into checked_child values (1,1,-1)", "", 64, 0, 1, []int{3819}},
			{"single FK", "insert ignore into child values (11,2)", "", 64, 0, 1, []int{1452}},
			{"CHECK before write", "insert ignore into checked values (1,-1),(2,1)", "Records: 1  Duplicates: 0  Warnings: 1", 64, 1, 1, []int{3819}},
			{"earlier duplicate", "insert ignore into target values (1,0),(2,cast('5x' as signed))", "Records: 2  Duplicates: 1  Warnings: 2", 1, 1, 2, []int{1062}},
			{"earlier CAST", "insert ignore into target values (2,cast('5x' as signed)),(1,0)", "Records: 2  Duplicates: 1  Warnings: 2", 1, 1, 2, []int{1292}},
			{"same row", "insert ignore into target values (1,cast('5x' as signed))", "", 1, 0, 2, []int{1292}},
			{"full order", "insert ignore into target values (1,0),(2,cast('5x' as signed))", "Records: 2  Duplicates: 1  Warnings: 2", 64, 1, 2, []int{1062, 1292}},
			{"across VALUES batches", "insert ignore into target values " + strings.Repeat("(1,0),", 8192) + "(2,cast('5x' as signed))", "Records: 8193  Duplicates: 8192  Warnings: 8193", 1, 1, 8193, []int{1062}},
			{"earlier FK", "insert ignore into child values (13,2),(14,cast('1x' as signed))", "Records: 2  Duplicates: 1  Warnings: 2", 1, 1, 2, []int{1452}},
			{"zero retained", "insert ignore into target values (1,0),(2,cast('5x' as signed))", "Records: 2  Duplicates: 1  Warnings: 2", 0, 1, 2, nil},
			{"SELECT ascending", "insert ignore into target select id,cast(v as signed) from source order by id", "Records: 3  Duplicates: 1  Warnings: 3", 64, 2, 3, []int{1062, 1292, 1292}},
			{"SELECT descending", "insert ignore into target select id,cast(v as signed) from source order by id desc", "Records: 3  Duplicates: 1  Warnings: 3", 64, 2, 3, []int{1292, 1292, 1062}},
			{"SELECT sequence", "insert ignore into seq_target select id,nextval('s'),cast(concat(currval('s'),v) as signed) from source where id <= 2 order by id", "Records: 2  Duplicates: 1  Warnings: 2", 1, 1, 2, []int{1062}},
			{"SELECT conditional", "insert ignore into target select id,if(id=1,0,cast(v as signed)) from source order by id", "Records: 3  Duplicates: 1  Warnings: 3", 64, 2, 3, []int{1062, 1292, 1292}},
			{"plain INSERT", "insert into target values (2,2),(3,3)", "Records: 2  Duplicates: 0  Warnings: 0", 64, 2, 0, nil},
			{"ODKU", "insert into target values (1,2),(2,3) on duplicate key update v=values(v)", "Records: 2  Duplicates: 1  Warnings: 0", 64, 3, 0, nil},
			{"ODKU SELECT unchanged", "insert into target select id,0 from source where id=1 on duplicate key update v=0", "Records: 1  Duplicates: 0  Warnings: 0", 64, 0, 0, nil},
			{"ODKU VALUES unchanged", "insert into target values (1,0),(1,0) on duplicate key update v=0", "Records: 2  Duplicates: 0  Warnings: 0", 64, 0, 0, nil},
			{"REPLACE", "replace into target values (1,2),(2,3)", "Records: 2  Duplicates: 1  Warnings: 0", 64, 3, 0, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				exec(t, "delete from target")
				exec(t, "insert into target values (1,0)")
				switch tc.name {
				case "PK and FK":
					exec(t, "insert into child values (10,1)")
				case "SELECT sequence":
					exec(t, "create sequence s")
					exec(t, "create table seq_target (id int primary key, seq bigint, v bigint)")
					exec(t, "insert into seq_target values (1,0,0)")
				}
				exec(t, fmt.Sprintf("set max_error_count = %d", tc.limit))
				checkInsertOK(t, ctx, conn, wire, tc.stmt, tc.info, tc.affected, tc.total)
				rows, err := conn.QueryContext(ctx, "show warnings")
				require.NoError(t, err)
				defer rows.Close()
				var codes []int
				for rows.Next() {
					var level, message string
					var code int
					require.NoError(t, rows.Scan(&level, &code, &message))
					require.Equal(t, "Warning", level)
					codes = append(codes, code)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, tc.codes, codes)
				var total int
				require.NoError(t, conn.QueryRowContext(ctx, "select @@warning_count").Scan(&total))
				require.Equal(t, tc.total, total)
			})
		}

		t.Run("rejected row does not reserve primary key", func(t *testing.T) {
			exec(t, "create table ordered_unique (i int primary key, v int unique)")
			exec(t, "set max_error_count = 64")
			checkInsertOK(t, ctx, conn, wire, "insert ignore into ordered_unique values (1,10),(2,10),(2,20)",
				"Records: 3  Duplicates: 1  Warnings: 1", 2, 1)
			func() {
				warnings, err := conn.QueryContext(ctx, "show warnings")
				require.NoError(t, err)
				defer warnings.Close()
				require.True(t, warnings.Next())
				var level, message string
				var code int
				require.NoError(t, warnings.Scan(&level, &code, &message))
				require.Equal(t, "Warning", level)
				require.Equal(t, 1062, code)
				require.Contains(t, message, "'10'")
				require.Contains(t, message, "'v'")
				require.False(t, warnings.Next())
				require.NoError(t, warnings.Err())
			}()
			func() {
				rows, err := conn.QueryContext(ctx, "select i,v from ordered_unique order by i")
				require.NoError(t, err)
				defer rows.Close()
				for _, want := range [][2]int{{1, 10}, {2, 20}} {
					require.True(t, rows.Next())
					var i, v int
					require.NoError(t, rows.Scan(&i, &v))
					require.Equal(t, want, [2]int{i, v})
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}()

			// The existing v=10 must reject the first candidate without
			// reserving i=3 for the later candidate.
			checkInsertOK(t, ctx, conn, wire, "insert ignore into ordered_unique values (3,10),(3,30)",
				"Records: 2  Duplicates: 1  Warnings: 1", 1, 1)
			var v int
			require.NoError(t, conn.QueryRowContext(ctx, "select v from ordered_unique where i = 3").Scan(&v))
			require.Equal(t, 30, v)
		})

		t.Run("ODKU CLIENT_FOUND_ROWS", func(t *testing.T) {
			foundCfg := cfg.Clone()
			foundCfg.DBName = "insert_ignore_wire"
			foundCfg.ClientFoundRows = true
			foundDB, err := sql.Open("mysql", foundCfg.FormatDSN())
			require.NoError(t, err)
			defer foundDB.Close()
			foundConn, err := foundDB.Conn(ctx)
			require.NoError(t, err)
			defer foundConn.Close()
			exec(t, "delete from target")
			exec(t, "insert into target values (1,0),(2,0)")
			checkInsertOK(t, ctx, foundConn, wire,
				"insert into target select id,0 from source where id=1 on duplicate key update v=0",
				"Records: 1  Duplicates: 0  Warnings: 0", 1, 0)
			checkInsertOK(t, ctx, foundConn, wire,
				"insert into target values (1,0) on duplicate key update v=0",
				"", 1, 0)
			checkInsertOK(t, ctx, foundConn, wire,
				"insert into target values (1,0),(1,0) on duplicate key update v=0",
				"Records: 2  Duplicates: 2  Warnings: 0", 2, 0)
			checkInsertOK(t, ctx, foundConn, wire,
				"insert into target select id,0 from source order by id on duplicate key update v=if(target.id=1,0,7)",
				"Records: 3  Duplicates: 1  Warnings: 0", 4, 0)
		})
	})
}
