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

package frontend

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestSessionOnlyFullGroupByToggleClearsPlanCache(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	setPu("", config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil))

	ses := NewSession(ctx, "", &testMysqlWriter{}, nil)
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))

	stmt := &trackedStatement{}
	ses.cacheTestPlan("cached-group-by", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.True(t, ses.planCache.isCached("cached-group-by"))

	// Enabling ONLY_FULL_GROUP_BY must invalidate the session plan cache.
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES,ONLY_FULL_GROUP_BY"))
	require.False(t, ses.planCache.isCached("cached-group-by"))
	require.Equal(t, 1, stmt.freed)

	// Disabling ONLY_FULL_GROUP_BY must also invalidate the session plan cache.
	stmt = &trackedStatement{}
	ses.cacheTestPlan("cached-group-by", []tree.Statement{stmt}, []*plan.Plan{{}})
	require.NoError(t, ses.SetSessionSysVar(ctx, "sql_mode", "STRICT_TRANS_TABLES"))
	require.False(t, ses.planCache.isCached("cached-group-by"))
	require.Equal(t, 1, stmt.freed)
}

func TestPreparedPlanRebuildsWhenOnlyFullGroupByTogglesViaSQL(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 118)
	scalarSQL(t, ses, wire, "set session sql_mode = ''")
	scalarSQL(t, ses, wire, "prepare p_ofgb from 'select 1'")
	prepareStmt, err := ses.GetPrepareStmt(t.Context(), "p_ofgb")
	require.NoError(t, err)
	initialPlan := prepareStmt.PreparePlan

	scalarSQL(t, ses, wire, "set session sql_mode = 'ONLY_FULL_GROUP_BY'")
	requireScalarText(t, scalarSQL(t, ses, wire, "execute p_ofgb"), "1")
	require.NotSame(t, initialPlan, prepareStmt.PreparePlan)

	rebuiltPlan := prepareStmt.PreparePlan
	scalarSQL(t, ses, wire, "set session sql_mode = 'ONLY_FULL_GROUP_BY,MATRIXONE_NATIVE'")
	requireScalarText(t, scalarSQL(t, ses, wire, "execute p_ofgb"), "1")
	require.NotSame(t, rebuiltPlan, prepareStmt.PreparePlan)

	nativePlan := prepareStmt.PreparePlan
	scalarSQL(t, ses, wire, "set session sql_mode = ''")
	requireScalarText(t, scalarSQL(t, ses, wire, "execute p_ofgb"), "1")
	require.NotSame(t, nativePlan, prepareStmt.PreparePlan)
}
