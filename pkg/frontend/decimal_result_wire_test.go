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

package frontend

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// TestWriteDecimalResult sends decimals of every width, NULLs and a constant
// through Write, as text and binary rows. Encoding a decimal cell must not
// allocate, nor must Write allocate for every row.
func TestWriteDecimalResult(t *testing.T) {
	const rows = 512
	for _, tc := range []struct {
		name string
		cmd  CommandType
		head []byte // of a row packet: the OK byte and the NULL bitmap
		null []byte
		// The binary encoder allocates once for each row, for its first byte.
		allocsPerRow float64
	}{
		{name: "text", cmd: COM_QUERY, null: []byte{0xfb}},
		{name: "binary", cmd: COM_STMT_EXECUTE, head: []byte{0, 0}, allocsPerRow: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sv, err := getSystemVariables("test/system_vars_config.toml")
			require.NoError(t, err)
			pu := config.NewParameterUnit(sv, nil, nil, nil)
			pu.SV.SkipCheckUser = true
			pu.SV.KillRountinesInterval = 0
			setSessionAlloc("", NewLeakCheckAllocator())
			setPu("", pu)
			conn := &prepareResponseCaptureConn{}
			allocator := NewLeakCheckAllocator()
			t.Cleanup(func() { require.True(t, allocator.CheckBalance()) })
			ioses, err := NewIOSessionWithOptions(conn, pu, "", WithIOSessionAllocator(allocator))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, ioses.Close()) })
			proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
			t.Cleanup(proto.Close)
			ses := NewSession(context.Background(), "", proto, nil)
			t.Cleanup(ses.Close)
			ses.SetCmd(tc.cmd)
			proto.ses = ses

			mp := mpool.MustNewZero()
			colTypes := []types.Type{
				types.New(types.T_decimal64, 12, 2),
				types.New(types.T_decimal128, 38, 3),
				types.New(types.T_decimal256, 65, 2),
				types.New(types.T_decimal256, 65, 4),
			}
			mrs := &MysqlResultSet{}
			bat := batch.NewWithSize(len(colTypes))
			t.Cleanup(func() {
				bat.Clean(mp)
				require.Zero(t, mp.CurrNB())
				mpool.DeleteMPool(mp)
			})
			for i, typ := range colTypes {
				col := new(MysqlColumn)
				require.NoError(t, setMysqlColumnTypeInfo(context.Background(), typ, col))
				mrs.AddColumn(col)
				if i < len(colTypes)-1 {
					bat.Vecs[i] = vector.NewVec(typ, mp)
				}
			}
			ses.SetMysqlResultSet(mrs)
			wide, err := types.ParseDecimal256("-12345678901234567890000000000000000000012.05", 65, 2)
			require.NoError(t, err)
			for row := range rows {
				null := row == 1
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], types.Decimal64(5), null, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.Decimal128{B64_127: 1}, null, mp))
				require.NoError(t, vector.AppendFixed(bat.Vecs[2], wide, null, mp))
			}
			bat.Vecs[3], err = vector.NewConstFixed(colTypes[3], types.Decimal256{B0_63: 10000}, rows, mp)
			require.NoError(t, err)
			bat.SetRowCount(rows)

			execCtx := &ExecCtx{reqCtx: context.Background(), ses: ses}
			require.NoError(t, proto.Write(execCtx, nil, bat))
			require.NoError(t, proto.tcpConn.Flush())
			packets := splitProtocolPackets(t, conn.writes)
			require.Len(t, packets, rows)
			cells := func(texts ...string) []byte {
				packet := append([]byte(nil), tc.head...)
				for _, text := range texts {
					packet = append(append(packet, byte(len(text))), text...)
				}
				return packet
			}
			full := cells("0.05", "18446744073709551.616",
				"-12345678901234567890000000000000000000012.05", "1.0000")
			nulls := append([]byte(nil), tc.head...)
			if tc.cmd == COM_STMT_EXECUTE {
				nulls[1] = 0b111 << 2 // the bitmap of a binary row starts at bit 2
			}
			for range 3 {
				nulls = append(nulls, tc.null...)
			}
			nulls = append(append(nulls, 6), "1.0000"...)
			for row, packet := range packets {
				if row == 1 {
					require.Equal(t, nulls, packet)
				} else {
					require.Equal(t, full, packet)
				}
			}

			allocs := testing.AllocsPerRun(5, func() {
				if err := proto.Write(execCtx, nil, bat); err != nil {
					t.Error(err)
				}
			})
			require.Less(t, allocs, rows*(tc.allocsPerRow+0.5))
		})
	}
}
