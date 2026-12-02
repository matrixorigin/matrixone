// Copyright 2021 - 2026 Matrix Origin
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
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
)

const issue27332FloatValue = 100000008

// go-sql-driver does not send MYSQL_TYPE_FLOAT or MYSQL_TYPE_BIT parameters.
// Encode the tests' single parameters using those wire types.
type issue27332ParamConn struct {
	net.Conn
	sentFloat *atomic.Bool
	sentBit   *atomic.Bool
}

func (c issue27332ParamConn) Write(packet []byte) (int, error) {
	const commandOffset, typeOffset, valueOffset = 4, 16, 18
	const stmtExecute = 0x17
	if len(packet) != valueOffset+8 || packet[commandOffset] != stmtExecute {
		return c.Conn.Write(packet)
	}

	valueBits := binary.LittleEndian.Uint64(packet[valueOffset:])
	// The BIT test's unsigned 2 already has the eight-byte BIT value layout.
	if packet[typeOffset] == byte(defines.MYSQL_TYPE_LONGLONG) &&
		packet[typeOffset+1] == 0x80 && valueBits == 2 {
		bitPacket := [valueOffset + 8]byte(packet)
		bitPacket[typeOffset] = byte(defines.MYSQL_TYPE_BIT)
		n, err := c.Conn.Write(bitPacket[:])
		if err == nil && n == len(bitPacket) {
			c.sentBit.Store(true)
		}
		return n, err
	}

	if packet[typeOffset] != byte(defines.MYSQL_TYPE_DOUBLE) {
		return c.Conn.Write(packet)
	}
	value := math.Float64frombits(valueBits)
	if value != issue27332FloatValue && value != 1.2 {
		return c.Conn.Write(packet)
	}
	var floatPacket [valueOffset + 4]byte
	copy(floatPacket[:valueOffset], packet[:valueOffset])
	floatPacket[0] = byte(len(floatPacket) - commandOffset)
	floatPacket[typeOffset] = byte(defines.MYSQL_TYPE_FLOAT)
	binary.LittleEndian.PutUint32(floatPacket[valueOffset:], math.Float32bits(float32(value)))
	n, err := c.Conn.Write(floatPacket[:])
	if err != nil {
		return n, err
	}
	if n != len(floatPacket) {
		return n, io.ErrShortWrite
	}
	c.sentFloat.Store(true)
	return len(packet), nil
}

func TestIssue27332PreparedEnumSetUpdate(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		const network = "issue27332-tcp"
		var sentFloat, sentBit atomic.Bool
		mysqlDriver.RegisterDialContext(network, func(ctx context.Context, addr string) (net.Conn, error) {
			raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return issue27332ParamConn{Conn: raw, sentFloat: &sentFloat, sentBit: &sentBit}, nil
		})
		defer mysqlDriver.DeregisterDialContext(network)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@%s(127.0.0.1:%d)/?interpolateParams=false", network, port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		name := testutils.GetDatabaseName(t)
		mustExec(t, ctx, conn, "create database "+name)
		mustExec(t, ctx, conn, "use "+name)
		defer func() {
			mustExec(t, ctx, conn, "use mo_catalog")
			mustExec(t, ctx, conn, "drop database "+name)
		}()
		mustExec(t, ctx, conn, "set session sql_mode='STRICT_ALL_TABLES'")
		mustExec(t, ctx, conn, `create table t (
			id int primary key, e enum('2','y','z'),
			b enum('A','a','a,b','2') collate utf8mb4_bin,
			s set('x','y','2'), n int
		)`)
		mustExec(t, ctx, conn, "insert into t values (1,'y','A','x',11),(2,'y','A','x',22)")
		const read = "select id, e, e+0, b, b+0, s, s+0, n from t order by id"
		const update = "update t set e=?, b=(?), s=?, n=? where id<=?"
		type row struct {
			id, n          int
			enum, bin, set sql.NullString
			e, b, s        sql.NullInt64
		}
		readRows := func(t *testing.T) []row {
			t.Helper()
			rows, err := conn.QueryContext(ctx, read)
			require.NoError(t, err)
			defer rows.Close()
			var result []row
			for rows.Next() {
				var r row
				require.NoError(t, rows.Scan(&r.id, &r.enum, &r.e, &r.bin, &r.b, &r.set, &r.s, &r.n))
				result = append(result, r)
			}
			require.NoError(t, rows.Err())
			return result
		}
		wantRows := func(e string, en int64, b string, bn int64, s string, sn int64, n int) []row {
			r := row{1, n, sql.NullString{String: e, Valid: true}, sql.NullString{String: b, Valid: true},
				sql.NullString{String: s, Valid: true}, sql.NullInt64{Int64: en, Valid: true},
				sql.NullInt64{Int64: bn, Valid: true}, sql.NullInt64{Int64: sn, Valid: true}}
			r2 := r
			r2.id = 2
			return []row{r, r2}
		}

		mustExec(t, ctx, conn, "update t set e='z',b='A',s='y',n=10")
		require.Equal(t, wantRows("z", 3, "A", 1, "y", 2, 10), readRows(t))
		mustExec(t, ctx, conn, "prepare plain from 'update t set n=? where id=?'")
		mustExec(t, ctx, conn, "set @n=10,@id=1")
		mustExec(t, ctx, conn, "execute plain using @n,@id")
		mustExec(t, ctx, conn, "deallocate prepare plain")

		type decimalLiteral string
		for _, protocol := range []string{"text", "binary"} {
			t.Run(protocol, func(t *testing.T) {
				var execute func(e, b, s any, n int, begin bool) error
				if protocol == "text" {
					mustExec(t, ctx, conn, "prepare assignment from '"+update+"'")
					defer mustExec(t, ctx, conn, "deallocate prepare assignment")
					execute = func(e, b, s any, n int, begin bool) error {
						literal := func(v any) string {
							switch v := v.(type) {
							case nil:
								return "null"
							case int:
								return strconv.Itoa(v)
							case float64:
								return strconv.FormatFloat(v, 'e', -1, 64)
							case bool:
								return strconv.FormatBool(v)
							case decimalLiteral:
								return string(v)
							case string:
								return "'" + v + "'"
							default:
								t.Fatalf("unsupported test parameter %T", v)
								return ""
							}
						}
						mustExec(t, ctx, conn, fmt.Sprintf("set @e=%s,@b=%s,@s=%s,@n=%d,@id=2",
							literal(e), literal(b), literal(s), n))
						if begin {
							mustExec(t, ctx, conn, "begin")
						}
						_, err := conn.ExecContext(ctx, "execute assignment using @e,@b,@s,@n,@id")
						return err
					}
				} else {
					stmt, err := conn.PrepareContext(ctx, update)
					require.NoError(t, err)
					defer stmt.Close()
					execPrepared := stmt.ExecContext
					execute = func(e, b, s any, n int, begin bool) error {
						if begin {
							mustExec(t, ctx, conn, "begin")
						}
						_, err := execPrepared(ctx, e, b, s, n, 2)
						return err
					}
				}

				require.NoError(t, execute("z", "a,b", "x,y", 30, false))
				require.Equal(t, wantRows("z", 3, "a,b", 3, "x,y", 3, 30), readRows(t))
				require.NoError(t, execute("2", "2", "2", 31, false))
				require.Equal(t, wantRows("2", 1, "2", 4, "2", 4, 31), readRows(t))
				require.NoError(t, execute(2, 2, 2, 32, false))
				want := wantRows("y", 2, "a", 2, "y", 2, 32)
				require.Equal(t, want, readRows(t))

				require.NoError(t, execute(true, true, true, 32, false))
				require.Equal(t, wantRows("2", 1, "A", 1, "x", 1, 32), readRows(t))
				require.NoError(t, execute(2.9, 2.9, 2.9, 32, false))
				require.Equal(t, want, readRows(t))
				if protocol == "text" {
					edge := decimalLiteral("cast(1.9999999999999999 as decimal(17,16))")
					require.NoError(t, execute(edge, edge, edge, 32, false))
					require.Equal(t, want, readRows(t))

					v := decimalLiteral("2.90")
					require.NoError(t, execute(v, v, v, 32, false))
					require.Equal(t, want, readRows(t))
				}
				for _, vals := range [][3]any{
					{"bad", "A", "x"}, {"z", "bad", "x"}, {"z", "A", "bad"},
					{65537, 1, 1}, {"z", "A", -1},
				} {
					require.Error(t, execute(vals[0], vals[1], vals[2], 39, false))
					require.Equal(t, want, readRows(t))
				}
				require.NoError(t, execute(nil, nil, nil, 33, false))
				require.Equal(t, []row{{id: 1, n: 33}, {id: 2, n: 33}}, readRows(t))

				defer conn.ExecContext(ctx, "rollback")
				require.NoError(t, execute("2", "A", "x", 34, true))
				require.Equal(t, wantRows("2", 1, "A", 1, "x", 1, 34), readRows(t))
				mustExec(t, ctx, conn, "rollback")
				require.Equal(t, []row{{id: 1, n: 33}, {id: 2, n: 33}}, readRows(t))
				require.NoError(t, execute("z", "a", "y", 35, false))
				require.Equal(t, wantRows("z", 3, "a", 2, "y", 2, 35), readRows(t))

				const ignore = "update ignore t set s=? where id<=?"
				var executeIgnore func(int)
				if protocol == "text" {
					mustExec(t, ctx, conn, "prepare masked from '"+ignore+"'")
					defer mustExec(t, ctx, conn, "deallocate prepare masked")
					executeIgnore = func(mask int) {
						mustExec(t, ctx, conn, "set @s="+strconv.Itoa(mask)+",@id=2")
						mustExec(t, ctx, conn, "execute masked using @s,@id")
					}
				} else {
					stmt, err := conn.PrepareContext(ctx, ignore)
					require.NoError(t, err)
					defer stmt.Close()
					execPrepared := stmt.ExecContext
					executeIgnore = func(mask int) {
						_, err := execPrepared(ctx, mask, 2)
						require.NoError(t, err)
					}
				}
				executeIgnore(-1)
				require.Equal(t, wantRows("z", 3, "a", 2, "x,y,2", 7, 35), readRows(t))
				executeIgnore(-2)
				require.Equal(t, wantRows("z", 3, "a", 2, "y,2", 6, 35), readRows(t))
			})
		}

		mustExec(t, ctx, conn, "update t set b='A',n=36")
		t.Run("text_bit_member_collision", func(t *testing.T) {
			mustExec(t, ctx, conn, "prepare bit_assignment from 'update t set e=?,s=?'")
			defer mustExec(t, ctx, conn, "deallocate prepare bit_assignment")

			mustExec(t, ctx, conn, "set @v=cast(2 as bit(8))")
			mustExec(t, ctx, conn, "execute bit_assignment using @v,@v")
			require.Equal(t, wantRows("y", 2, "A", 1, "y", 2, 36), readRows(t))

			mustExec(t, ctx, conn, "set @v='2'")
			mustExec(t, ctx, conn, "execute bit_assignment using @v,@v")
			require.Equal(t, wantRows("2", 1, "A", 1, "2", 4, 36), readRows(t))
		})
		t.Run("binary_bit_member_collision", func(t *testing.T) {
			enumStmt, err := conn.PrepareContext(ctx, "update t set e=?")
			require.NoError(t, err)
			defer enumStmt.Close()
			setStmt, err := conn.PrepareContext(ctx, "update t set s=?")
			require.NoError(t, err)
			defer setStmt.Close()

			for _, stmt := range []*sql.Stmt{enumStmt, setStmt} {
				sentBit.Store(false)
				_, err := stmt.ExecContext(ctx, uint64(2))
				require.NoError(t, err)
				require.True(t, sentBit.Load(), "expected an outgoing MYSQL_TYPE_BIT parameter")
			}
			require.Equal(t, wantRows("y", 2, "A", 1, "y", 2, 36), readRows(t))

			for _, stmt := range []*sql.Stmt{enumStmt, setStmt} {
				_, err := stmt.ExecContext(ctx, "2")
				require.NoError(t, err)
			}
			require.Equal(t, wantRows("2", 1, "A", 1, "2", 4, 36), readRows(t))
		})

		members := make([]string, 64)
		for i := range members {
			members[i] = fmt.Sprintf("'m%d'", i)
		}
		mustExec(t, ctx, conn, "create table wide_set (v set("+strings.Join(members, ",")+"))")
		mustExec(t, ctx, conn, "insert into wide_set values ('m0')")
		const wideUpdate = "update wide_set set v=?"
		assertBitmap := func(t *testing.T, want uint64) {
			t.Helper()
			var got uint64
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(v as unsigned) from wide_set").Scan(&got))
			require.Equal(t, want, got)
		}

		mustExec(t, ctx, conn, "prepare wide from '"+wideUpdate+"'")
		defer mustExec(t, ctx, conn, "deallocate prepare wide")
		for _, tc := range []struct {
			value string
			want  uint64
		}{
			{"cast(100000008 as float)", 100000008},
			{"cast(100000010 as double)", 100000010},
			{"cast(9007199254740993.0 as decimal(17,1))", 9007199254740992},
			{"cast(9223372036854775806.9 as decimal(20,1))", 9223372036854775807},
			{"cast(9223372036854775808.0 as decimal(20,1))", 9223372036854775807},
		} {
			mustExec(t, ctx, conn, "set @bitmap="+tc.value)
			mustExec(t, ctx, conn, "execute wide using @bitmap")
			assertBitmap(t, tc.want)
		}

		stmt, err := conn.PrepareContext(ctx, wideUpdate)
		require.NoError(t, err)
		defer stmt.Close()
		t.Run("binary_float_precision", func(t *testing.T) {
			_, err := stmt.ExecContext(ctx, float64(100000010))
			require.NoError(t, err)
			assertBitmap(t, 100000010)

			sentFloat.Store(false)
			_, err = stmt.ExecContext(ctx, float64(issue27332FloatValue))
			require.NoError(t, err)
			require.True(t, sentFloat.Load(), "expected an outgoing MYSQL_TYPE_FLOAT parameter")
			assertBitmap(t, issue27332FloatValue)
		})

		mustExec(t, ctx, conn, "create table float_text (v varchar(3))")
		mustExec(t, ctx, conn, "insert into float_text values ('')")
		const textUpdate = "update float_text set v=?"
		checkText := func(t *testing.T) {
			t.Helper()
			var value string
			require.NoError(t, conn.QueryRowContext(ctx, "select v from float_text").Scan(&value))
			require.Equal(t, "1.2", value)
		}
		t.Run("text_float_varchar", func(t *testing.T) {
			mustExec(t, ctx, conn, "prepare update_text from '"+textUpdate+"'")
			defer mustExec(t, ctx, conn, "deallocate prepare update_text")
			mustExec(t, ctx, conn, "set @v=cast(1.2 as float)")
			mustExec(t, ctx, conn, "execute update_text using @v")
			checkText(t)
		})
		t.Run("binary_float_varchar", func(t *testing.T) {
			mustExec(t, ctx, conn, "update float_text set v=''")
			textStmt, err := conn.PrepareContext(ctx, textUpdate)
			require.NoError(t, err)
			defer textStmt.Close()
			sentFloat.Store(false)
			_, err = textStmt.ExecContext(ctx, float64(1.2))
			require.True(t, sentFloat.Load(), "expected an outgoing MYSQL_TYPE_FLOAT parameter")
			require.NoError(t, err)
			checkText(t)
		})
	})
}
