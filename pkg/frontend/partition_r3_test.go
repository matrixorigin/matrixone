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

package frontend

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

func TestPartitionDDLR3PreparedRefresh(t *testing.T) {
	for _, clause := range []string{
		"add partition (partition p1 values less than (20))", "add partition partitions 1",
		"drop partition p1", "truncate partition all", "coalesce partition 1", "add column v int",
	} {
		t.Run(clause, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), "alter table t "+clause, 1)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, clause != "add column v int", preparedDDLNeedsCatalogRefresh(stmt))
		})
	}
}
