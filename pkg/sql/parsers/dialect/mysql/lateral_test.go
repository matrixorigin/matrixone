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

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestLateralFormat(t *testing.T) {
	for _, input := range []string{
		"select * from a, lateral (select a.i) x(v)",
		"select * from a inner join lateral (select a.i as v) x on x.v=a.i",
		"select * from a cross join lateral (select a.i) as x(v)",
		"select * from a join lateral (select a.i) x(v) on true left outer join lateral (select a.i+x.v) as y(w) on true",
		"select * from lateral (select 1) x",
	} {
		t.Run(input, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), input, 1)
			require.NoError(t, err)
			defer stmt.Free()
			sql := tree.String(stmt, dialect.MYSQL)
			require.Contains(t, sql, "lateral (select")
			require.Contains(t, sql, ") as x")
			again, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err, sql)
			defer again.Free()
			require.Equal(t, sql, tree.String(again, dialect.MYSQL))
		})
	}
}
