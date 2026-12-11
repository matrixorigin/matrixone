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

func TestHiveCatalogSQL(t *testing.T) {
	for _, sql := range []string{
		"create hive catalog if not exists wh with (metastore_uri='thrift://localhost:9083',storage_stage='lake')",
		"drop hive catalog if exists wh",
		"show hive catalogs",
		"show hive databases in catalog wh",
		"show hive tables in database sales in catalog wh",
		"create external table if not exists events from hive catalog wh database sales table orders",
		"select hive from hive",
	} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			text := tree.String(stmt, dialect.MYSQL)
			next, err := ParseOne(t.Context(), text, 1)
			require.NoError(t, err, text)
			require.Equal(t, text, tree.String(next, dialect.MYSQL))
			if s, ok := stmt.(*tree.CreateTable); ok {
				require.Equal(t, &tree.HiveTableRef{Catalog: "wh", Database: "sales", Table: "orders"}, s.Param.HiveTable)
			}
		})
	}
}
