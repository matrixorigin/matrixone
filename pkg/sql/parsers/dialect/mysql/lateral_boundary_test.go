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

func TestLateralBoundaryNames(t *testing.T) {
	for _, sql := range []string{
		"insert into lateral (select 1)",
		"select lateral((1))",
		"select 1, lateral((2))",
		"select ifnull(lateral((1)), 0)",
		"create view vl as select lateral((7)) as v",
		"select * from p join lateral (table c) x on true",
		"select x.k from p join lateral (table c union all select p.k) x on true",
		"select * from p, lateral ((select p.k)) x",
		"select * from p straight_join lateral (select p.k) x on true",
		"select * from {oj lateral (select 1) x}",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			s := tree.String(stmt, dialect.MYSQL)
			again, err := ParseOne(t.Context(), s, 1)
			require.NoError(t, err, s)
			defer again.Free()
			require.Equal(t, s, tree.String(again, dialect.MYSQL))
		})
	}
}
