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

package mysql

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLFormat(t *testing.T) {
	for _, sql := range []string{
		"select a.id from db.t partition (p1, p2) as a use index(k)",
		"select * from t partition (p0) inner join t partition (p1) as b on t.i = b.i",
		"alter table t drop partition all",
		"alter table t drop partition p1, p2",
		"alter table t truncate partition all",
		"alter table t truncate partition p1, p2",
		"alter table t coalesce partition 2",
		"alter table t add partition partitions 3",
		"alter table t add partition (partition p1 values less than (20))",
		"alter table t add partition (partition p2 values in (1, 2))",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			formatted := tree.String(stmt, dialect.MYSQL)
			require.Equal(t, sql, formatted)
			round, err := ParseOne(t.Context(), formatted, 1)
			require.NoError(t, err)
			defer round.Free()
			require.Equal(t, formatted, tree.String(round, dialect.MYSQL))
		})
	}
	for _, sql := range []string{"select * from t partition ()", "select * from t partition (p0,)", "select * from t partition p0"} {
		_, err := ParseOne(t.Context(), sql, 1)
		require.Error(t, err, sql)
	}
}
