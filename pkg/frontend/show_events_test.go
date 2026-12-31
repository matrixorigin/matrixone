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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/require"
)

func TestShowEventsWireMetadata(t *testing.T) {
	base := plan.NewMockCompilerContext(false, testutil.NewPlanProcess(t))
	ddl, err := mysql.ParseOne(t.Context(), sysview.InformationSchemaEventsDDL, 1)
	require.NoError(t, err)
	defer ddl.Free()
	p, err := plan.BuildPlan(base, ddl, false, nil)
	require.NoError(t, err)
	ctx := &limitZeroFrontendCatalogContext{MockCompilerContext: base, tableDef: p.GetDdl().GetCreateTable().GetTableDef()}
	stmt, err := mysql.ParseOne(t.Context(), "show events", 1)
	require.NoError(t, err)
	defer stmt.Free()
	show, err := plan.BuildPlan(ctx, stmt, false, nil)
	require.NoError(t, err)
	proto := &MysqlProtocolImpl{io: NewIOPackage(true)}
	cols := plan.GetResultColumnsFromPlan(show)
	want := []struct {
		name  string
		typ   defines.MysqlType
		width uint32
	}{
		{"Db", defines.MYSQL_TYPE_VAR_STRING, 64},
		{"Name", defines.MYSQL_TYPE_VAR_STRING, 64},
		{"Definer", defines.MYSQL_TYPE_VAR_STRING, 288},
		{"Time zone", defines.MYSQL_TYPE_VAR_STRING, 64},
		{"Type", defines.MYSQL_TYPE_VAR_STRING, 9},
		{"Execute at", defines.MYSQL_TYPE_DATETIME, 19},
		{"Interval value", defines.MYSQL_TYPE_VAR_STRING, 256},
		{"Interval field", defines.MYSQL_TYPE_STRING, 18},
		{"Starts", defines.MYSQL_TYPE_DATETIME, 19},
		{"Ends", defines.MYSQL_TYPE_DATETIME, 19},
		{"Status", defines.MYSQL_TYPE_VAR_STRING, 21},
		{"Originator", defines.MYSQL_TYPE_LONG, 10},
		{"character_set_client", defines.MYSQL_TYPE_VAR_STRING, 64},
		{"collation_connection", defines.MYSQL_TYPE_VAR_STRING, 64},
		{"Database Collation", defines.MYSQL_TYPE_VAR_STRING, 64},
	}
	require.Len(t, cols, len(want))
	for i, w := range want {
		col, err := colDef2MysqlColumn(t.Context(), cols[i])
		require.NoError(t, err)
		packet := proto.makeColumnDefinition41Payload(col, int(COM_QUERY))
		got := parsePrepareColumnDefinition(t, packet[HeaderOffset:])
		require.Equal(t, w.name, got.name)
		require.Equal(t, w.typ, got.typ, w.name)
		if w.typ == defines.MYSQL_TYPE_LONG {
			require.NotZero(t, got.flags&uint16(defines.UNSIGNED_FLAG))
		} else if w.typ == defines.MYSQL_TYPE_STRING {
			require.NotZero(t, got.flags&uint16(defines.ENUM_FLAG))
		}
		require.GreaterOrEqual(t, got.length, w.width, w.name)
	}
}
