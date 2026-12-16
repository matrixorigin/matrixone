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

package tree_test

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPartitionCheckFormatting(t *testing.T) {
	check := tree.NewCheckIndex(tree.NewUnresolvedColName("flag"), false)
	defer check.Free()
	require.Equal(t, "check (flag) not enforced", tree.String(check, dialect.MYSQL))
	check.Enforced = true
	require.Equal(t, "check (flag) enforced", tree.String(check, dialect.MYSQL))
}

func TestCheckNamesRoundTrip(t *testing.T) {
	sql := "create table t(v int constraint `my check` check (v > 0), " +
		"constraint `a``b` check (v < 10), constraint `select` check (v <> 3), " +
		"constraint `a-b` check (v <> 4), constraint cx check (v <> 5))"
	stmt, err := mysql.ParseOne(t.Context(), sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	formatted := tree.String(stmt, dialect.MYSQL)
	require.Contains(t, formatted, "constraint `my check` check")
	require.Contains(t, formatted, "constraint `a``b` check")
	require.Contains(t, formatted, "constraint `select` check")
	require.Contains(t, formatted, "constraint `a-b` check")
	require.Contains(t, formatted, "constraint cx check")
	require.Contains(t, tree.StringWithOpts(stmt, dialect.MYSQL, tree.WithQuoteIdentifier()), "constraint `cx` check")
	roundTrip, err := mysql.ParseOne(t.Context(), formatted, 1)
	require.NoError(t, err)
	defer roundTrip.Free()
	defs := roundTrip.(*tree.CreateTable).Defs
	require.Equal(t, "my check", defs[0].(*tree.ColumnTableDef).Attributes[0].(*tree.AttributeCheckConstraint).Name)
	require.Equal(t, "a`b", defs[1].(*tree.CheckIndex).ConstraintSymbol)
	require.Equal(t, "select", defs[2].(*tree.CheckIndex).ConstraintSymbol)
	require.Equal(t, "a-b", defs[3].(*tree.CheckIndex).ConstraintSymbol)
	require.Equal(t, "cx", defs[4].(*tree.CheckIndex).ConstraintSymbol)
}
