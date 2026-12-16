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

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestSnapshotTableIdentifiersPreserveQuotedDots(t *testing.T) {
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
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
		require.NoError(t, err, tc.sql)
		create, ok := stmt.(*tree.CreateSnapShot)
		require.True(t, ok, tc.sql)
		db, tbl, err := snapshotTableIdentifiers(t.Context(), create.Object)
		require.NoError(t, err, tc.sql)
		require.Equal(t, tc.db, db, tc.sql)
		require.Equal(t, tc.tbl, tbl, tc.sql)
	}
}

func TestSnapshotTableIdentifiersLegacyObject(t *testing.T) {
	db, tbl, err := snapshotTableIdentifiers(t.Context(), tree.ObjectInfo{ObjName: "db.tbl"})
	require.NoError(t, err)
	require.Equal(t, "db", db)
	require.Equal(t, "tbl", tbl)

	_, _, err = snapshotTableIdentifiers(t.Context(), tree.ObjectInfo{ObjName: "db.table.dot"})
	require.Error(t, err)
}
