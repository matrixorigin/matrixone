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

package parsers

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestRenameIndexSyntax(t *testing.T) {
	for _, sql := range []string{
		"alter table d.t rename index a to b, rename key b to c, algorithm=inplace, lock=none",
		"alter table t rename key `odd`` name` to `select`",
		"alter table t rename index `a'b` to `X.y`, rename column x to y",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			formatted := tree.String(stmt, dialect.MYSQL)
			again, err := ParseOne(t.Context(), dialect.MYSQL, formatted, 1)
			require.NoError(t, err, formatted)
			defer again.Free()
			require.Equal(t, formatted, tree.String(again, dialect.MYSQL))
			require.Equal(t, stmt.(*tree.AlterTable).Options[0], again.(*tree.AlterTable).Options[0])
		})
	}
	for _, sql := range []string{"rename index a b", "rename key a to", "rename index primary to b", "rename key a to primary"} {
		_, err := ParseOne(t.Context(), dialect.MYSQL, "alter table t "+sql, 1)
		require.Error(t, err, sql)
	}
}
