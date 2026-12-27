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
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

// Exercise the statement discriminator. SELECT with an identical alias and
// VARCHAR cast must retain its normal protocol behavior.
func TestShowMetaDisplayColumns(t *testing.T) {
	for _, tc := range []struct {
		sql    string
		name   string
		length uint32
	}{
		{"show engines", "Engine", 256},
		{"show privileges", "Privilege", 40},
		{"show create procedure db.p", "Procedure", 256},
		{"show create user 'reader'@'client.test'", "CREATE USER for reader@client.test", 1024},
		{"select cast('x' as varchar(64)) as `Engine`", "Engine", math.MaxUint32},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			compiler := plan.NewMockOptimizer(false).CurrentContext()
			ctx := compiler.GetContext()
			stmt, err := mysql.ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := plan.BuildPlan(compiler, stmt, false)
			require.NoError(t, err)
			cw := &TxnComputationWrapper{stmt: stmt, plan: p}
			columns, err := cw.GetColumns(ctx)
			require.NoError(t, err)
			require.NotEmpty(t, columns)
			col := columns[0].(*MysqlColumn)
			require.Equal(t, tc.name, col.Name())
			require.Equal(t, defines.MYSQL_TYPE_VAR_STRING, col.ColumnType())
			require.Equal(t, tc.length, col.Length())
		})
	}
}
