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

package mysql

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestCreateSnapshotObjectInfoPreservesQuotedDots(t *testing.T) {
	tests := []struct {
		sql string
		db  string
		tbl string
	}{
		{
			sql: "create snapshot dot_table_sp for table mo_dot_scope `table.dot`",
			db:  "mo_dot_scope",
			tbl: "table.dot",
		},
		{
			sql: "create snapshot dot_db_table_sp for table `mo.dot.scope` t",
			db:  "mo.dot.scope",
			tbl: "t",
		},
		{
			sql: "create snapshot dot_pub_sp for table `mo.dot.scope` `table.dot` from acc publication pub",
			db:  "mo.dot.scope",
			tbl: "table.dot",
		},
	}

	for _, tc := range tests {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			create, ok := stmt.(*tree.CreateSnapShot)
			require.True(t, ok)
			require.Equal(t, tree.Identifier(tc.db), create.Object.DatabaseName)
			require.Equal(t, tree.Identifier(tc.tbl), create.Object.TableName)

			formatted := tree.String(stmt, dialect.MYSQL)
			reparsed, err := ParseOne(t.Context(), formatted, 1)
			require.NoError(t, err, formatted)
			roundTrip := reparsed.(*tree.CreateSnapShot)
			require.Equal(t, create.Object.DatabaseName, roundTrip.Object.DatabaseName, formatted)
			require.Equal(t, create.Object.TableName, roundTrip.Object.TableName, formatted)
		})
	}
}
