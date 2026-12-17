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

package plan

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
)

// SHOW PLUGINS reports MySQL's five columns instead of a bogus column "1"
// with no rows (#34280).
func TestShowPluginsColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	logicPlan, err := runOneStmt(mock, t, "show plugins")
	require.NoError(t, err)
	query := logicPlan.GetQuery()
	require.NotNil(t, query)
	names := query.Headings
	require.Equal(t, []string{"Name", "Status", "Type", "Library", "License"}, names)
}

func buildShowPluginsPlan(t *testing.T, sql string, prepare bool) (*Plan, error) {
	t.Helper()
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	ctx := mock.CurrentContext()
	stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
	require.NoError(t, err)
	defer stmts[0].Free()
	return BuildPlan(ctx, stmts[0], prepare, nil)
}

// SHOW PLUGINS is a metadata result: the session's sql_select_limit must not
// cap it (with sql_select_limit=0 the storage engine capability row would vanish).
func TestShowPluginsIgnoresSessionSelectLimit(t *testing.T) {
	for _, sql := range []string{
		"show plugins",
		"show plugins like 'T%'",
		"show plugins where Name = 'Tae'",
	} {
		p, err := buildShowPluginsPlan(t, sql, false)
		require.NoError(t, err, sql)
		require.NotNil(t, p.GetQuery(), sql)
		require.False(t, p.GetQuery().ApplySqlSelectLimit, sql)
		require.Equal(t, []string{"Name", "Status", "Type", "Library", "License"}, p.GetQuery().Headings, sql)
	}
}

// A native prepare of SHOW PLUGINS with a bound filter keeps prepare mode so
// the ? marker is accepted (PDO prepares SHOW PLUGINS WHERE Name = ?).
func TestShowPluginsFilterKeepsPrepareMode(t *testing.T) {
	for _, sql := range []string{
		"show plugins where Name = ?",
		"show plugins like ?",
	} {
		p, err := buildShowPluginsPlan(t, sql, true)
		require.NoError(t, err, sql)
		require.NotNil(t, p.GetQuery(), sql)
		require.False(t, p.GetQuery().ApplySqlSelectLimit, sql)
	}
}

// The owner decided that SHOW PLUGINS reports the engine MatrixOne actually
// runs (Tae, the name SHOW TABLE STATUS reports) instead of advertising
// InnoDB. The Tae row reports its Apache 2.0 license; the compatibility
// authentication row keeps its existing GPL label.
func TestShowPluginsReportsTaeStorageEngine(t *testing.T) {
	for _, sql := range []string{
		"show plugins",
		"show plugins where Type = 'STORAGE ENGINE'",
		"show plugins like 'T%'",
	} {
		p, err := buildShowPluginsPlan(t, sql, false)
		require.NoError(t, err, sql)
		wire, err := p.Marshal()
		require.NoError(t, err)
		require.True(t, bytes.Contains(wire, []byte("Tae")), "%s: plan does not report Tae", sql)
		require.False(t, bytes.Contains(wire, []byte("InnoDB")), "%s: plan still advertises InnoDB", sql)
	}
	require.Contains(t, showPluginsSQL, "SELECT 'Tae' AS `Name`, 'ACTIVE' AS `Status`, 'STORAGE ENGINE' AS `Type`")
	require.Contains(t, showPluginsSQL, "CAST(NULL AS VARCHAR(64)) AS `Library`, 'Apache 2.0' AS `License`")
	require.Contains(t, showPluginsSQL, "CAST(NULL AS VARCHAR(64)), 'GPL')")
}
