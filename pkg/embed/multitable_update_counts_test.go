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
	"math"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

type capturedOKPacket struct {
	affected uint64
	warnings uint16
	info     string
	seen     bool
}

type okPacketCaptureConn struct {
	net.Conn
	mu    sync.Mutex
	armed bool
	buf   []byte
	last  capturedOKPacket
}

func (c *okPacketCaptureConn) arm() {
	c.mu.Lock()
	c.armed = true
	c.buf = c.buf[:0]
	c.last = capturedOKPacket{}
	c.mu.Unlock()
}

func (c *okPacketCaptureConn) take() capturedOKPacket {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.last
	c.armed = false
	c.buf = c.buf[:0]
	return out
}

func (c *okPacketCaptureConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.mu.Lock()
		if c.armed {
			c.buf = append(c.buf, p[:n]...)
			if len(c.buf) >= 4 {
				pktLen := int(c.buf[0]) | int(c.buf[1])<<8 | int(c.buf[2])<<16
				if len(c.buf) >= 4+pktLen {
					payload := c.buf[4 : 4+pktLen]
					if pkt, ok := parseMySQLOKPacket(payload); ok {
						c.last = pkt
					}
					c.armed = false
					c.buf = c.buf[:0]
				}
			}
		}
		c.mu.Unlock()
	}
	return n, err
}

func readLenEncInt(b []byte) (uint64, int, bool) {
	if len(b) == 0 {
		return 0, 0, false
	}
	switch b[0] {
	case 0xfc:
		if len(b) < 3 {
			return 0, 0, false
		}
		return uint64(binary.LittleEndian.Uint16(b[1:3])), 3, true
	case 0xfd:
		if len(b) < 4 {
			return 0, 0, false
		}
		return uint64(b[1]) | uint64(b[2])<<8 | uint64(b[3])<<16, 4, true
	case 0xfe:
		if len(b) < 9 {
			return 0, 0, false
		}
		return binary.LittleEndian.Uint64(b[1:9]), 9, true
	default:
		if b[0] >= 0xfb {
			return 0, 0, false
		}
		return uint64(b[0]), 1, true
	}
}

func parseMySQLOKPacket(payload []byte) (capturedOKPacket, bool) {
	if len(payload) < 7 || payload[0] != 0x00 {
		return capturedOKPacket{}, false
	}
	pos := 1
	affected, n, ok := readLenEncInt(payload[pos:])
	if !ok {
		return capturedOKPacket{}, false
	}
	pos += n
	_, n, ok = readLenEncInt(payload[pos:]) // last_insert_id
	if !ok {
		return capturedOKPacket{}, false
	}
	pos += n
	if len(payload) < pos+4 {
		return capturedOKPacket{}, false
	}
	pos += 2 // status_flags
	warnings := binary.LittleEndian.Uint16(payload[pos : pos+2])
	pos += 2
	info := ""
	if pos < len(payload) {
		strLen, n, ok := readLenEncInt(payload[pos:])
		if ok && pos+n+int(strLen) <= len(payload) {
			info = string(payload[pos+n : pos+n+int(strLen)])
		} else {
			info = string(payload[pos:])
		}
	}
	return capturedOKPacket{
		affected: affected,
		warnings: warnings,
		info:     info,
		seen:     true,
	}, true
}

func openCapturedConn(t *testing.T, ctx context.Context, port int64, network string, foundRows bool) (*sql.Conn, *okPacketCaptureConn) {
	t.Helper()
	conns := make(chan *okPacketCaptureConn, 1)
	mysql.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
		raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		wrapped := &okPacketCaptureConn{Conn: raw}
		select {
		case conns <- wrapped:
			return wrapped, nil
		default:
			_ = raw.Close()
			return nil, fmt.Errorf("unexpected extra dial on %s", network)
		}
	})
	t.Cleanup(func() { mysql.DeregisterDialContext(network) })

	dsn := fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/?interpolateParams=false&clientFoundRows=%t", network, port, foundRows)
	db, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	t.Cleanup(func() { _ = db.Close() })

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	var wire *okPacketCaptureConn
	select {
	case wire = <-conns:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	return conn, wire
}

func execCapture(t *testing.T, ctx context.Context, conn *sql.Conn, wire *okPacketCaptureConn, query string) (int64, capturedOKPacket, int64) {
	t.Helper()
	wire.arm()
	res, err := conn.ExecContext(ctx, query)
	require.NoError(t, err, "query=%s", query)
	pkt := wire.take()
	require.True(t, pkt.seen, "expected OK packet for %s", query)
	affected, err := res.RowsAffected()
	require.NoError(t, err, "RowsAffected for %s", query)
	require.Equal(t, int64(pkt.affected), affected, "driver vs wire affected_rows for %s", query)

	var rowCount int64
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT ROW_COUNT()").Scan(&rowCount), "ROW_COUNT() after %s", query)
	return affected, pkt, rowCount
}

func execStmtCapture(t *testing.T, ctx context.Context, conn *sql.Conn, wire *okPacketCaptureConn, stmt *sql.Stmt, args ...any) (int64, capturedOKPacket, int64) {
	t.Helper()
	wire.arm()
	res, err := stmt.ExecContext(ctx, args...)
	require.NoError(t, err)
	pkt := wire.take()
	require.True(t, pkt.seen, "expected OK packet for prepared execute")
	affected, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(pkt.affected), affected)

	var rowCount int64
	require.NoError(t, conn.QueryRowContext(ctx, "SELECT ROW_COUNT()").Scan(&rowCount))
	return affected, pkt, rowCount
}

func mustExecAll(t *testing.T, ctx context.Context, conn *sql.Conn, stmts ...string) {
	t.Helper()
	for _, s := range stmts {
		_, err := conn.ExecContext(ctx, s)
		require.NoError(t, err, "stmt=%s", s)
	}
}

func assertUpdateOutcome(t *testing.T, ctx context.Context, conn *sql.Conn, wire *okPacketCaptureConn, query string, foundRows bool, wantMatched, wantChanged int64) {
	t.Helper()
	wantAff := wantChanged
	if foundRows {
		wantAff = wantMatched
	}
	wantInfo := fmt.Sprintf("Rows matched: %d  Changed: %d  Warnings: 0", wantMatched, wantChanged)
	aff, pkt, rc := execCapture(t, ctx, conn, wire, query)
	require.Equal(t, wantAff, aff, "affected_rows query=%s foundRows=%t", query, foundRows)
	require.Equal(t, wantAff, rc, "ROW_COUNT() query=%s foundRows=%t", query, foundRows)
	require.Equal(t, wantInfo, pkt.info, "OK info query=%s foundRows=%t", query, foundRows)
}

func TestMultiTableUpdateLeftHandColdRepro(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port

		for _, tc := range []struct {
			name      string
			foundRows bool
			wantRows  []int64
			wantInfos []string
		}{
			{
				name:      "default_changed_rows",
				foundRows: false,
				wantRows:  []int64{1, 0, 0, 0},
				wantInfos: []string{
					"Rows matched: 4  Changed: 1  Warnings: 0",
					"Rows matched: 4  Changed: 0  Warnings: 0",
					"Rows matched: 2  Changed: 0  Warnings: 0",
					"Rows matched: 2  Changed: 0  Warnings: 0",
				},
			},
			{
				name:      "client_found_rows",
				foundRows: true,
				wantRows:  []int64{4, 4, 2, 2},
				wantInfos: []string{
					"Rows matched: 4  Changed: 1  Warnings: 0",
					"Rows matched: 4  Changed: 0  Warnings: 0",
					"Rows matched: 2  Changed: 0  Warnings: 0",
					"Rows matched: 2  Changed: 0  Warnings: 0",
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				conn, wire := openCapturedConn(t, ctx, port, "mt-upd-"+tc.name, tc.foundRows)
				dbName := "mt_upd_repro_" + tc.name
				mustExecAll(t, ctx, conn, "DROP DATABASE IF EXISTS "+dbName, "CREATE DATABASE "+dbName, "USE "+dbName,
					"SET SESSION mo_update_changed_rows = 1")
				defer func() {
					_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName)
				}()

				mustExecAll(t, ctx, conn,
					"create table a (id int primary key, b int, c varchar(5))",
					"create table s (id int primary key, b int, c varchar(5))",
					"insert into a values (1,1,'x'),(2,2,'y'),(3,null,null),(4,4,'w')",
					"insert into s values (1,1,'x'),(2,20,'y'),(3,null,null),(4,4,'w')",
				)

				queries := []string{
					"update a join s on a.id = s.id set a.b = s.b, a.c = s.c",
					"update a join s on a.id = s.id set a.b = s.b, a.c = s.c",
					"update a, s set a.b = s.b where a.id = s.id and a.id <= 2",
					"update a set b = b where id <= 2",
				}
				gotRows := make([]int64, 0, len(queries))
				gotRowCounts := make([]int64, 0, len(queries))
				gotInfos := make([]string, 0, len(queries))
				for _, q := range queries {
					aff, pkt, rc := execCapture(t, ctx, conn, wire, q)
					gotRows = append(gotRows, aff)
					gotRowCounts = append(gotRowCounts, rc)
					gotInfos = append(gotInfos, pkt.info)
				}
				t.Logf("foundRows=%t gotRows=%v gotRowCounts=%v gotInfos=%q", tc.foundRows, gotRows, gotRowCounts, gotInfos)
				require.Equal(t, tc.wantRows, gotRows)
				require.Equal(t, tc.wantRows, gotRowCounts)
				require.Equal(t, tc.wantInfos, gotInfos)
			})
		}
	})
}

func TestMultiTableUpdateEdgeCases(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()

		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port

		for _, foundRows := range []bool{false, true} {
			modeName := "default"
			if foundRows {
				modeName = "found_rows"
			}
			t.Run(modeName, func(t *testing.T) {
				conn, wire := openCapturedConn(t, ctx, port, "mt-edge-"+modeName, foundRows)
				dbName := "mt_upd_edge_" + modeName
				mustExecAll(t, ctx, conn, "DROP DATABASE IF EXISTS "+dbName, "CREATE DATABASE "+dbName, "USE "+dbName,
					"SET SESSION mo_update_changed_rows = 1")
				defer func() {
					_, _ = conn.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName)
				}()

				// 1. Multi-target update (both tables), LEFT JOIN, NULL transitions, aliases, reversed comma-join.
				mustExecAll(t, ctx, conn,
					"create table a (id int primary key, b int, c varchar(10))",
					"create table s (id int primary key, b int, c varchar(10))",
					"insert into a values (1, 1, 'x'), (2, null, 'y'), (3, 3, null), (4, 4, 'only_a')",
					"insert into s values (1, 1, 'x'), (2, 20, 'y'), (3, null, null)",
				)
				// Both tables updated: a changes rows 2 (null->20) & 3 (3->null) = 2; s changes row 1 (1->100) = 1. Total matched=6, changed=3.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update a as t1 join s as t2 on t1.id = t2.id set t1.b = t2.b, t1.c = t2.c, t2.b = if(t2.id = 1, 100, t2.b)",
					foundRows, 6, 3)
				// Repeat exact same update (NULL->NULL on row 3, 20->20 on row 2, etc.): a changes row 1 (1->100), s changes 0 -> matched=6, changed=1.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update a as t1 join s as t2 on t1.id = t2.id set t1.b = t2.b, t1.c = t2.c, t2.b = if(t2.id = 1, 100, t2.b)",
					foundRows, 6, 1)
				// Third time: complete no-op -> matched=6, changed=0.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update a as t1 join s as t2 on t1.id = t2.id set t1.b = t2.b, t1.c = t2.c, t2.b = if(t2.id = 1, 100, t2.b)",
					foundRows, 6, 0)
				// LEFT JOIN updating both tables: row 4 has no match in s (unmatched NULL row in s must not count).
				// a matches 4 (changes row 4: 'only_a'->'z'), s matches 3 (changes 0) -> matched=7, changed=1.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update a left join s on a.id = s.id set a.c = if(a.id = 4, 'z', a.c), s.c = s.c",
					foundRows, 7, 1)
				// Reversed comma-join target order (updated table is second in FROM list).
				assertUpdateOutcome(t, ctx, conn, wire,
					"update s, a set a.b = s.b where a.id = s.id",
					foundRows, 3, 0)
				// Zero-match multi-table update.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update a join s on a.id = s.id set a.b = 999 where a.id = 999",
					foundRows, 0, 0)

				// 2. Duplicate join matches (JOIN and comma-join) deduplicate per target row.
				mustExecAll(t, ctx, conn,
					"create table dup_t (id int primary key, v int)",
					"create table dup_s (id int, v int)",
					"insert into dup_t values (1, 10), (2, 20)",
					"insert into dup_s values (1, 10), (1, 10), (2, 99), (2, 99)",
				)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update dup_t join dup_s on dup_t.id = dup_s.id set dup_t.v = dup_s.v",
					foundRows, 2, 1)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update dup_t, dup_s set dup_t.v = dup_s.v where dup_t.id = dup_s.id",
					foundRows, 2, 0)

				// 3. Self-join: single updated alias AND repeated target (both aliases updated).
				mustExecAll(t, ctx, conn,
					"create table self_t (id int primary key, v int)",
					"insert into self_t values (1, 10), (2, 20)",
				)
				// Single updated alias in self-join (no-op).
				assertUpdateOutcome(t, ctx, conn, wire,
					"update self_t t1 join self_t t2 on t1.id = t2.id set t1.v = t2.v",
					foundRows, 2, 0)
				// Both aliases updated (no-op): matched=4 (2 rows x 2 aliases), changed=0.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update self_t t1 join self_t t2 on t1.id = t2.id set t1.v = t1.v, t2.v = t2.v",
					foundRows, 4, 0)
				// Both aliases updated: t1 changes row 1 (10->15), t2 leaves row 1 at 15 and row 2 unchanged -> matched=4, changed=1.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update self_t t1 join self_t t2 on t1.id = t2.id set t1.v = if(t1.id = 1, 15, t1.v), t2.v = if(t2.id = 1, 15, t2.v)",
					foundRows, 4, 1)

				// 4. Fake PK (no explicit PK), composite PK, unique + secondary indexes, partitioned table.
				mustExecAll(t, ctx, conn,
					"create table nopk_t (k int, v varchar(10))",
					"create table nopk_s (k int, v varchar(10))",
					"insert into nopk_t values (1, 'a'), (2, 'b')",
					"insert into nopk_s values (1, 'a'), (2, 'bb')",
				)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update nopk_t join nopk_s on nopk_t.k = nopk_s.k set nopk_t.v = nopk_s.v",
					foundRows, 2, 1)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update nopk_t join nopk_s on nopk_t.k = nopk_s.k set nopk_t.v = nopk_s.v",
					foundRows, 2, 0)

				mustExecAll(t, ctx, conn,
					"create table cpk_t (k1 int, k2 int, u int, s int, primary key(k1, k2), unique key uk_u(u), key idx_s(s))",
					"create table cpk_src (k1 int, k2 int, nu int, ns int)",
					"insert into cpk_t values (1, 1, 10, 100), (1, 2, 20, 200)",
					"insert into cpk_src values (1, 1, 10, 100), (1, 2, 25, 250)",
				)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update cpk_t join cpk_src on cpk_t.k1 = cpk_src.k1 and cpk_t.k2 = cpk_src.k2 set cpk_t.u = cpk_src.nu, cpk_t.s = cpk_src.ns",
					foundRows, 2, 1)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update cpk_t join cpk_src on cpk_t.k1 = cpk_src.k1 and cpk_t.k2 = cpk_src.k2 set cpk_t.u = cpk_src.nu, cpk_t.s = cpk_src.ns",
					foundRows, 2, 0)

				mustExecAll(t, ctx, conn,
					"create table part_t (id int primary key, v int) partition by hash(id) partitions 2",
					"create table part_s (id int primary key, v int)",
					"insert into part_t values (1, 10), (2, 20), (3, 30), (4, 40)",
					"insert into part_s values (1, 10), (2, 200), (3, 30), (4, 400)",
				)
				// Updates across both partitions via JOIN and comma-join.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update part_t join part_s on part_t.id = part_s.id set part_t.v = part_s.v",
					foundRows, 4, 2)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update part_t join part_s on part_t.id = part_s.id set part_t.v = part_s.v",
					foundRows, 4, 0)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update part_t, part_s set part_t.v = part_s.v where part_t.id = part_s.id",
					foundRows, 4, 0)
				// Verify persisted partition rows are intact after multi-partition delete+insert.
				var sumVal int64
				require.NoError(t, conn.QueryRowContext(ctx, "select sum(v) from part_t").Scan(&sumVal))
				require.Equal(t, int64(640), sumVal)

				// 5. Diverse column types (DECIMAL, DATE/DATETIME/TIMESTAMP, FLOAT/DOUBLE, BOOL, BINARY/VARBINARY, CHAR/VARCHAR, ENUM, SET, JSON).
				mustExecAll(t, ctx, conn,
					"create table typ_t ("+
						"id int primary key, "+
						"vc varchar(16), ch char(8), dec_c decimal(10,2), "+
						"d date, dt datetime, ts timestamp, "+
						"f float, db double, bo bool, "+
						"bi binary(4), vbi varbinary(8), "+
						"en enum('x','y'), st set('a','b'), js json)",
					"create table typ_s ("+
						"id int primary key, "+
						"vc varchar(16), ch char(8), dec_c decimal(10,2), "+
						"d date, dt datetime, ts timestamp, "+
						"f float, db double, bo bool, "+
						"bi binary(4), vbi varbinary(8), "+
						"en enum('x','y'), st set('a','b'), js json)",
					"insert into typ_t values "+
						"(1, 'abc', 'hi', 12.34, '2026-01-02', '2026-01-02 03:04:05', '2026-01-02 03:04:05', 1.5, 2.25, true, 'ab', 'xy', 'x', 'a,b', '{\"a\":1,\"b\":2}'), "+
						"(2, null, null, null, null, null, null, null, null, null, null, null, null, null, null)",
					"insert into typ_s values "+
						"(1, 'abc', 'hi  ', 12.34, '2026-01-02', '2026-01-02 03:04:05', '2026-01-02 03:04:05', 1.5, 2.25, true, 'ab', 'xy', 'x', 'b,a', '{\"b\":2,\"a\":1}'), "+
						"(2, null, null, null, null, null, null, null, null, null, null, null, null, null, null)",
				)
				// All columns match stored values (including CHAR trailing space, SET member order, JSON key order, NULLs) -> 0 changed.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update typ_t t join typ_s s on t.id = s.id set "+
						"t.vc=s.vc, t.ch=s.ch, t.dec_c=s.dec_c, t.d=s.d, t.dt=s.dt, t.ts=s.ts, "+
						"t.f=s.f, t.db=s.db, t.bo=s.bo, t.bi=s.bi, t.vbi=s.vbi, t.en=s.en, t.st=s.st, t.js=s.js",
					foundRows, 2, 0)
				// Change a single value on row 1 (ENUM 'x'->'y') and NULL->value on row 2 -> 2 changed.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update typ_t t join typ_s s on t.id = s.id set t.en = 'y'",
					foundRows, 2, 2)

				// 6. Prepared multi-table UPDATE executed multiple times via COM_STMT_EXECUTE.
				mustExecAll(t, ctx, conn,
					"create table prep_a (id int primary key, b int)",
					"create table prep_s (id int primary key, b int)",
					"insert into prep_a values (1, 1), (2, 2), (3, 3)",
					"insert into prep_s values (1, 1), (2, 20), (3, 3)",
				)
				stmt, err := conn.PrepareContext(ctx, "update prep_a join prep_s on prep_a.id = prep_s.id set prep_a.b = prep_s.b where prep_a.id <= ?")
				require.NoError(t, err)
				defer func() { _ = stmt.Close() }()

				wantFirst := int64(1)
				wantSecond := int64(0)
				if foundRows {
					wantFirst = 3
					wantSecond = 3
				}
				aff, pkt, rc := execStmtCapture(t, ctx, conn, wire, stmt, 3)
				require.Equal(t, wantFirst, aff)
				require.Equal(t, wantFirst, rc)
				require.Equal(t, "Rows matched: 3  Changed: 1  Warnings: 0", pkt.info)

				aff, pkt, rc = execStmtCapture(t, ctx, conn, wire, stmt, 3)
				require.Equal(t, wantSecond, aff)
				require.Equal(t, wantSecond, rc)
				require.Equal(t, "Rows matched: 3  Changed: 0  Warnings: 0", pkt.info)

				// 7. Residual dml_ok_info check: multi-row REPLACE VALUES OK-packet info.
				mustExecAll(t, ctx, conn,
					"create table rep_t (id int primary key, v int)",
					"insert into rep_t values (1, 10)",
				)
				aff, pkt, rc = execCapture(t, ctx, conn, wire, "replace into rep_t values (1, 11), (2, 20)")
				require.Equal(t, int64(3), aff)
				require.Equal(t, int64(3), rc)
				require.Equal(t, "Records: 2  Duplicates: 1  Warnings: 0", pkt.info)

				// 8. FLOAT and DOUBLE signed-zero (-0.0 <-> +0.0) transitions, each width on its own
				// (JOIN, comma-join, single-table, and binary prepared execute), plus same-sign no-ops.
				mustExecAll(t, ctx, conn,
					"create table fz_a (id int primary key, f float)",
					"create table fz_s (id int primary key, f float)",
					"insert into fz_a values (1, '-0.0'), (2, '-0.0'), (3, null)",
					"insert into fz_s values (1, '0.0'), (2, '-0.0'), (3, null)",
				)
				// Row 1: -0.0 -> +0.0 (changed); Row 2: -0.0 -> -0.0 (no-op); Row 3: NULL -> NULL (no-op).
				assertUpdateOutcome(t, ctx, conn, wire,
					"update fz_a join fz_s on fz_a.id = fz_s.id set fz_a.f = fz_s.f",
					foundRows, 3, 1)
				// Re-run: all same-sign / NULL -> 0 changed.
				assertUpdateOutcome(t, ctx, conn, wire,
					"update fz_a join fz_s on fz_a.id = fz_s.id set fz_a.f = fz_s.f",
					foundRows, 3, 0)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update fz_a, fz_s set fz_a.f = fz_s.f where fz_a.id = fz_s.id",
					foundRows, 3, 0)
				// Binary prepared update: +0.0 -> -0.0 (changed), then -0.0 -> -0.0 (no-op).
				fStmt, err := conn.PrepareContext(ctx, "update fz_a join fz_s on fz_a.id = fz_s.id set fz_a.f = ? where fz_a.id = 1")
				require.NoError(t, err)
				defer func() { _ = fStmt.Close() }()
				negZero32 := float32(math.Copysign(0, -1))
				wantSignFlip := int64(1)
				wantSameSign := int64(0)
				if foundRows {
					wantSameSign = 1
				}
				aff, pkt, rc = execStmtCapture(t, ctx, conn, wire, fStmt, negZero32)
				require.Equal(t, wantSignFlip, aff)
				require.Equal(t, wantSignFlip, rc)
				require.Equal(t, "Rows matched: 1  Changed: 1  Warnings: 0", pkt.info)
				aff, pkt, rc = execStmtCapture(t, ctx, conn, wire, fStmt, negZero32)
				require.Equal(t, wantSameSign, aff)
				require.Equal(t, wantSameSign, rc)
				require.Equal(t, "Rows matched: 1  Changed: 0  Warnings: 0", pkt.info)
				// Single-table update: -0.0 -> +0.0 (changed), then +0.0 -> +0.0 (no-op).
				assertUpdateOutcome(t, ctx, conn, wire,
					"update fz_a set f = '0.0' where id = 1",
					foundRows, 1, 1)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update fz_a set f = '0.0' where id = 1",
					foundRows, 1, 0)
				// SQL <=> must still equate -0.0 (row 2) and +0.0 (row 1).
				var fEq int
				require.NoError(t, conn.QueryRowContext(ctx, "select (select f from fz_a where id = 2) <=> (select f from fz_a where id = 1)").Scan(&fEq))
				require.Equal(t, 1, fEq)

				mustExecAll(t, ctx, conn,
					"create table dz_a (id int primary key, d double)",
					"create table dz_s (id int primary key, d double)",
					"insert into dz_a values (1, '-0.0'), (2, '-0.0'), (3, null)",
					"insert into dz_s values (1, '0.0'), (2, '-0.0'), (3, null)",
				)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update dz_a join dz_s on dz_a.id = dz_s.id set dz_a.d = dz_s.d",
					foundRows, 3, 1)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update dz_a join dz_s on dz_a.id = dz_s.id set dz_a.d = dz_s.d",
					foundRows, 3, 0)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update dz_a, dz_s set dz_a.d = dz_s.d where dz_a.id = dz_s.id",
					foundRows, 3, 0)
				dStmt, err := conn.PrepareContext(ctx, "update dz_a join dz_s on dz_a.id = dz_s.id set dz_a.d = ? where dz_a.id = 1")
				require.NoError(t, err)
				defer func() { _ = dStmt.Close() }()
				negZero64 := math.Copysign(0, -1)
				aff, pkt, rc = execStmtCapture(t, ctx, conn, wire, dStmt, negZero64)
				require.Equal(t, wantSignFlip, aff)
				require.Equal(t, wantSignFlip, rc)
				require.Equal(t, "Rows matched: 1  Changed: 1  Warnings: 0", pkt.info)
				aff, pkt, rc = execStmtCapture(t, ctx, conn, wire, dStmt, negZero64)
				require.Equal(t, wantSameSign, aff)
				require.Equal(t, wantSameSign, rc)
				require.Equal(t, "Rows matched: 1  Changed: 0  Warnings: 0", pkt.info)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update dz_a set d = '0.0' where id = 1",
					foundRows, 1, 1)
				assertUpdateOutcome(t, ctx, conn, wire,
					"update dz_a set d = '0.0' where id = 1",
					foundRows, 1, 0)
				var dEq int
				require.NoError(t, conn.QueryRowContext(ctx, "select (select d from dz_a where id = 2) <=> (select d from dz_a where id = 1)").Scan(&dEq))
				require.Equal(t, 1, dEq)
			})
		}
	})
}
