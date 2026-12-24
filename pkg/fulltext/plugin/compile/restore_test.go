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

package compile

import (
	"testing"

	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRestoreInitSQLClearsCopiedPostingsBeforeSnapshot(t *testing.T) {
	ctx := &asyncAdmissionContext{table: &plan.TableDef{Name: "leaf"}}
	defs := map[string]*plan.IndexDef{"": {IndexName: "fx", IndexTableName: "hidden`fx"}}
	fromNow, payload, err := (Hooks{}).RestoreInitSQL(ctx, defs)
	require.NoError(t, err)
	require.False(t, fromNow, "flushed clone objects require a full initial snapshot")
	tmpl, ok, err := compileplugin.DecodeInitSQLTemplate(payload)
	require.NoError(t, err)
	require.True(t, ok)
	stmts, err := tmpl.Render()
	require.NoError(t, err)
	require.Equal(t, []string{"DELETE FROM `db``name`.`hidden``fx` WHERE TRUE"}, stmts)
}

func TestRestoreInitSQLRejectsMissingHiddenTable(t *testing.T) {
	for _, defs := range []map[string]*plan.IndexDef{nil, {"": nil}, {"": {}}, {"a": {}, "b": {}}} {
		_, _, err := (Hooks{}).RestoreInitSQL(nil, defs)
		require.Error(t, err)
	}
}
