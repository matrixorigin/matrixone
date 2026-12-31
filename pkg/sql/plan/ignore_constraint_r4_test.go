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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR4LegacyCheckOrdinal(t *testing.T) {
	mock := NewMockOptimizer(true)
	registerCreateTableWithIndexesForTest(t, mock, "CREATE TABLE cr1_legacy(id INT PRIMARY KEY,n INT,CONSTRAINT ck_n CHECK(n>0))", 92300)
	ctx := mock.CurrentContext()
	stmt, err := parsers.ParseOne(ctx.GetContext(), dialect.MYSQL, "UPDATE IGNORE cr1_legacy SET n=n-1 ORDER BY id", 1)
	require.NoError(t, err)
	defer stmt.Free()
	result, err := buildTableUpdate(stmt.(*tree.Update), ctx, false)
	require.NoError(t, err)
	found := false
	for _, node := range result.GetQuery().Nodes {
		for _, filter := range node.FilterList {
			fn := filter.GetF()
			if fn == nil || fn.GetFunc().GetObjName() != "_check_constraint_assert" {
				continue
			}
			found = true
			require.Len(t, fn.Args, 4, "legacy CHECK receives the statement ordinal")
			require.NotNil(t, fn.Args[3].GetCol())
		}
	}
	require.True(t, found)
}
