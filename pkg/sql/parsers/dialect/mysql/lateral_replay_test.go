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

func TestLateralReplayNames(t *testing.T) {
	for _, s := range []string{
		"select t.lateral from t",
		"select t.lateral from db.lateral t",
		"drop function db.lateral()",
		"create view v as select lateral from t",
		"create view v as select t.lateral from t",
		"select * from t, lateral (select 1) as `lateral`(c)",
		"select * from t join lateral (select t.i) x(`lateral`) on true",
		"select * from t join (lateral (select t.i) x) on true",
		"select * from lateral (with c as (select 1) select * from c) x",
		"select * from t, lateral (values row(t.k)) v(a)",
	} {
		t.Run(s, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), s, 1)
			require.NoError(t, err)
			defer stmt.Free()
			formatted := tree.String(stmt, dialect.MYSQL)
			again, err := ParseOne(t.Context(), formatted, 1)
			require.NoError(t, err, formatted)
			defer again.Free()
			require.Equal(t, formatted, tree.String(again, dialect.MYSQL))
		})
	}
}
