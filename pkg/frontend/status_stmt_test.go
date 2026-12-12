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

package frontend

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestDropsPersistentTable(t *testing.T) {
	ses := &Session{
		tempTables:    make(map[string]string),
		tempTablesRev: make(map[string]string),
	}
	ses.AddTempTable("db1", "shadowed", "__mo_temp_shadowed")

	prefix := tree.ObjectNamePrefix{SchemaName: tree.Identifier("db1"), ExplicitSchema: true}
	shadowed := tree.NewTableName(tree.Identifier("shadowed"), prefix, nil)
	persistent := tree.NewTableName(tree.Identifier("persistent"), prefix, nil)

	t.Run("ordinary drop resolves shadowed target as temporary", func(t *testing.T) {
		st := &tree.DropTable{Names: tree.TableNames{shadowed}}
		require.False(t, dropsPersistentTable(ses, st, ""))
	})

	t.Run("explicit temporary drop has no persistent targets", func(t *testing.T) {
		st := &tree.DropTable{Temporary: true, Names: tree.TableNames{shadowed}}
		require.False(t, dropsPersistentTable(ses, st, ""))
	})

	t.Run("prepared default database overrides execute-time temporary alias", func(t *testing.T) {
		unqualified := tree.NewTableName(tree.Identifier("shadowed"), tree.ObjectNamePrefix{}, nil)
		st := &tree.DropTable{Names: tree.TableNames{unqualified}}
		require.True(t, dropsPersistentTable(ses, st, "db2"))
	})

	t.Run("mixed drop requires persistent admission", func(t *testing.T) {
		st := &tree.DropTable{Names: tree.TableNames{shadowed, persistent}}
		require.True(t, dropsPersistentTable(ses, st, ""))
	})
}

func TestExecCtxCloseClearsPreparedDatabase(t *testing.T) {
	execCtx := &ExecCtx{effectiveTxnDefaultDatabase: "prepare_db"}
	execCtx.Close()
	require.Empty(t, execCtx.effectiveTxnDefaultDatabase)
}
