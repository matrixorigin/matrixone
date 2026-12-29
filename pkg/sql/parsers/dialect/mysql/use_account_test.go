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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestUseAccount(t *testing.T) {
	for _, sql := range []string{"use account sys", "use account ua_one", "use account `ua-two`"} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err)
		u := stmt.(*tree.Use)
		require.NotEmpty(t, u.Account)
		require.False(t, u.IsUseRole())
		again, err := ParseOne(context.Background(), tree.String(u, dialect.MYSQL), 1)
		require.NoError(t, err)
		require.Equal(t, u.Account, again.(*tree.Use).Account)
		again.Free()
		stmt.Free()
	}
	for _, sql := range []string{"use account 42", "use account 'other'", "use account ?", "use account a.b"} {
		_, err := ParseOne(context.Background(), sql, 1)
		require.Error(t, err, sql)
	}
	stmt, err := ParseOne(context.Background(), "use account", 1)
	require.NoError(t, err)
	defer stmt.Free()
	require.Empty(t, stmt.(*tree.Use).Account)
	require.Equal(t, "account", stmt.(*tree.Use).Name.Compare())
}
