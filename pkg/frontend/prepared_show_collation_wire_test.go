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
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// TestShowCollationPrepareWireMetadataMatchesDirectExecution pins the wire
// contract for prepared SHOW COLLATION. The review's red constraint: the
// COM_STMT_PREPARE response advertised plan-converted metadata (charset 45 with
// lengths 4096/64/32) while direct execution and COM_STMT_EXECUTE sent the
// frontend owner's zero charset/length defaults, so prepare-time clients read a
// different schema than execution emits. The shared showCollationWireMetadata
// owner makes every path -- initial SendPrepareResponse, cached ColDefData,
// prepared-metadata rebuilds, and doShowCollation -- emit the same seven
// definitions, byte for byte.
func TestShowCollationPrepareWireMetadataMatchesDirectExecution(t *testing.T) {
	want := []struct {
		name string
		typ  byte
	}{
		{"Collation", uint8(defines.MYSQL_TYPE_VAR_STRING)},
		{"Charset", uint8(defines.MYSQL_TYPE_VAR_STRING)},
		{"Id", uint8(defines.MYSQL_TYPE_LONGLONG)},
		{"Default", uint8(defines.MYSQL_TYPE_VAR_STRING)},
		{"Compiled", uint8(defines.MYSQL_TYPE_VAR_STRING)},
		{"Sortlen", uint8(defines.MYSQL_TYPE_LONG)},
		{"Pad_attribute", uint8(defines.MYSQL_TYPE_VAR_STRING)},
	}

	carrier := &planpb.Plan{Plan: &planpb.Plan_Ddl{Ddl: &planpb.DataDefinition{
		DdlType: planpb.DataDefinition_SHOW_COLLATION,
	}}}
	cw := &TxnComputationWrapper{stmt: &tree.ShowCollation{}, plan: carrier}

	// The executor-side columns and the plan's result-count carrier agree on
	// the seven-column shape.
	columns, err := cw.GetColumns(t.Context())
	require.NoError(t, err)
	require.Len(t, columns, 7)

	proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
	conn := &prepareResponseCaptureConn{}
	wire, _, prepared := newBinaryPrepareProtocolTestCaseWithConn(t, "select 1", conn)
	wire.capability &^= CLIENT_DEPRECATE_EOF
	prepared.PrepareStmt = cw.stmt
	prepared.PreparePlan.GetDcl().GetPrepare().Plan = cw.plan
	defs := plan2.GetResultColumnsFromPlan(cw.plan)
	require.Len(t, defs, 7)

	cached, err := makeStatementColumnDefData(t.Context(), wire, cw.stmt, defs)
	require.NoError(t, err)
	require.Len(t, cached, 7)

	responses := make([][][]byte, 0, 2)
	for _, cache := range [][][]byte{nil, cached} {
		prepared.ColDefData = cache
		conn.writes = nil
		require.NoError(t, wire.SendPrepareResponse(t.Context(), prepared))
		packets := splitProtocolPackets(t, conn.writes)
		require.Len(t, packets, 9) // prepare-ok + 7 column definitions + EOF
		require.Equal(t, uint16(7), binary.LittleEndian.Uint16(packets[0][5:]))
		require.Equal(t, uint16(0), binary.LittleEndian.Uint16(packets[0][7:]))
		responses = append(responses, packets[1:8])
	}

	for i, expected := range want {
		col := columns[i].(*MysqlColumn)
		// The direct execution payload and the prepare payload are identical:
		// zero charset, zero length, zero flags, zero decimals included.
		for _, command := range []int{int(COM_QUERY), int(COM_STMT_PREPARE)} {
			packet := proto.makeColumnDefinition41Payload(col, command)
			got := parsePrepareColumnDefinition(t, packet[HeaderOffset:])
			require.Equal(t, expected.name, got.name)
			require.Equal(t, defines.MysqlType(expected.typ), got.typ)
			require.Equal(t, uint32(0), got.length)
			require.Equal(t, uint16(0), got.flags)
			require.Equal(t, uint16(0), got.charset)
			require.Zero(t, got.decimals)
		}
		for _, response := range responses {
			got := parsePrepareColumnDefinition(t, response[i])
			require.Equal(t, expected.name, got.name)
			require.Equal(t, defines.MysqlType(expected.typ), got.typ)
			require.Equal(t, uint32(0), got.length)
			require.Equal(t, uint16(0), got.flags)
			require.Equal(t, uint16(0), got.charset)
			require.Zero(t, got.decimals)
			require.Equal(t, cached[i][HeaderOffset:], response[i])
		}
	}

	// getPreparedResultColumns must keep the statement-specific columns: the
	// initial prepare response uses ColDefData built from the same owner
	// instead of the generic plan-column conversion.
	again, err := cw.GetColumns(t.Context())
	require.NoError(t, err)
	require.Equal(t, columns, again)
	require.NotSame(t, columns[0], again[0])
}
