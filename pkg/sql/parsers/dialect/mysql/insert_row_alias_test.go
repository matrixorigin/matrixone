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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestInsertRowAliasRoundTrip(t *testing.T) {
	for _, sql := range []string{
		"insert into t(i,v) values (1,2) as new on duplicate key update v=new.v",
		"insert into t(v,i) values (1,2),(3,4) as r(x,y) on duplicate key update v=x",
		"insert into t set i=1,v=2 as r on duplicate key update v=r.v",
	} {
		stmt, err := ParseOne(context.Background(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		ins := stmt.(*tree.Insert)
		require.NotNil(t, ins.RowAlias)
		formatted := tree.String(stmt, dialect.MYSQL)
		again, err := ParseOne(context.Background(), formatted, 1)
		require.NoError(t, err, formatted)
		defer again.Free()
		require.Equal(t, ins.RowAlias, again.(*tree.Insert).RowAlias)
	}
}
