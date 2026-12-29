// Copyright 2021 Matrix Origin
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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestAlterPartitionCountRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"alter table t add partition partitions 2",
		"alter table t add partition partitions 0",
		"alter table t add partition partitions 18446744073709551615",
		"alter table t coalesce partition 1",
		"alter table t coalesce partition 0",
		"alter table t coalesce partition 18446744073709551615",
	} {
		t.Run(sql, func(t *testing.T) {
			first, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer first.Free()
			formatted := tree.String(first, dialect.MYSQL)
			require.Equal(t, sql, strings.Join(strings.Fields(formatted), " "))
			second, err := ParseOne(t.Context(), formatted, 1)
			require.NoError(t, err)
			defer second.Free()
			require.Equal(t, formatted, tree.String(second, dialect.MYSQL))
		})
	}
}

func TestAlterPartitionCountSyntax(t *testing.T) {
	for _, sql := range []string{
		"alter table t add partition partitions -1",
		"alter table t coalesce partition -1",
		"alter table t coalesce partition partitions 2",
		"alter table t coalesce partition",
	} {
		_, err := ParseOne(t.Context(), sql, 1)
		require.Error(t, err, sql)
	}
	stmt, err := ParseOne(t.Context(), "alter table t add partition (partition p1 values less than (20))", 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.Len(t, stmt.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionAddPartitionClause).Partitions, 1)
}
